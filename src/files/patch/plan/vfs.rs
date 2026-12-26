//! Virtual filesystem state, destination anchors, path resolution, and source loading for Phase 1.

use super::budget::{MapInsertCharge, leased_hashmap_insert, leased_vec_push};
use super::io::{SectionPos, open_no_follow, split_parent_and_leaf, with_path_lease};
use super::key::{
    DirPolicy, DirTrie, VirtualKey, build_ambiguous_key, build_virtual_path_parts,
    fold_component_peak_bytes, is_windows_reparse_point, query_dir_policy,
};
use crate::files::encoding::{DecodeError, validate_strict};
use crate::files::path::{FileId, canonical_target, dir_identity, target_memory_error};
use crate::files::write::{
    EditSource, file_identity, measure_dir_default_metadata_scratch, measure_file_metadata_scratch,
};
use crate::lease::{BytePool, Lease, Owned, Owner};
use encoding_rs::Encoding;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

/// Phase-1 destination ancestor anchor carried into Phase 2 so symlink retargets between
/// precheck and commit fail before creating directories, saving a move source, or publishing.
pub(crate) struct DestAnchor {
    pub(crate) named_ancestor: PathBuf,
    pub(crate) canonical_ancestor: PathBuf,
    pub(crate) ancestor_id: FileId,
    /// Relative missing directory components beneath `canonical_ancestor`; empty iff the
    /// destination parent already existed in Phase 1.
    pub(crate) missing_tail: PathBuf,
    pub(crate) policy: DirPolicy,
}

impl DestAnchor {
    pub(crate) fn heap_bytes(&self) -> usize {
        self.named_ancestor
            .capacity()
            .saturating_add(self.canonical_ancestor.capacity())
            .saturating_add(self.missing_tail.capacity())
    }

    pub(crate) fn canonical_parent_len(&self) -> usize {
        let anc = self.canonical_ancestor.as_os_str().as_encoded_bytes().len();
        let tail = self.missing_tail.as_os_str().as_encoded_bytes().len();
        if tail == 0 {
            anc
        } else {
            anc.saturating_add(1).saturating_add(tail)
        }
    }
}

pub(crate) struct LiveFile {
    pub(crate) verified_target: Owned<PathBuf>,
    pub(crate) parent_id: FileId,
    pub(crate) file_id: FileId,
    /// Open initial handle from Phase 1; dropped before Delete/Move and cleared after first save.
    pub(crate) pinned_handle: Option<File>,
    /// Exact raw bytes expected on disk, with its own BytePool Lease.
    pub(crate) raw: Owned<Vec<u8>>,
    /// Measured metadata preservation scratch (`xattr` / Windows ACL / FreeBSD extattr).
    pub(crate) meta_scratch: usize,
}

pub(crate) enum PlannedStep {
    Add {
        pos: SectionPos,
        key: VirtualKey,
        resolved: PathBuf,
        anchor: DestAnchor,
        canonical_len: usize,
        dir_default_scratch: usize,
        bytes: Owned<Vec<u8>>,
    },
    Update {
        pos: SectionPos,
        key: VirtualKey,
        resolved: PathBuf,
        bytes: Owned<Vec<u8>>,
    },
    Delete {
        pos: SectionPos,
        key: VirtualKey,
        resolved: PathBuf,
    },
    Move {
        pos: SectionPos,
        src_key: VirtualKey,
        src_resolved: PathBuf,
        dest_key: VirtualKey,
        dest_resolved: PathBuf,
        dest_anchor: DestAnchor,
        dest_canonical_len: usize,
        updated_bytes: Option<Owned<Vec<u8>>>,
    },
}

pub(crate) fn step_heap_bytes(step: &PlannedStep) -> usize {
    match step {
        PlannedStep::Add {
            key,
            resolved,
            anchor,
            ..
        } => key
            .capacity()
            .saturating_add(resolved.capacity())
            .saturating_add(anchor.heap_bytes()),
        PlannedStep::Update { key, resolved, .. } | PlannedStep::Delete { key, resolved, .. } => {
            key.capacity().saturating_add(resolved.capacity())
        }
        PlannedStep::Move {
            src_key,
            src_resolved,
            dest_key,
            dest_resolved,
            dest_anchor,
            ..
        } => src_key
            .capacity()
            .saturating_add(src_resolved.capacity())
            .saturating_add(dest_key.capacity())
            .saturating_add(dest_resolved.capacity())
            .saturating_add(dest_anchor.heap_bytes()),
    }
}

pub(crate) struct CommitPlan {
    pub(crate) origins: HashMap<VirtualKey, LiveFile>,
    pub(crate) steps: Vec<PlannedStep>,
    /// Reserved from the global `BytePool` in Phase 1 to back Phase 2's private `commit_pool`.
    pub(crate) commit_lease: Lease,
}

#[derive(Clone)]
pub(crate) enum BytesSource {
    Origin(VirtualKey),
    Step(usize),
}

#[derive(Clone)]
pub(crate) struct LiveState {
    /// Exact unfolded canonical path of this entry when introduced into the virtual filesystem.
    pub(crate) canonical_path: PathBuf,
    /// On-disk `FileId` while backed by an existing on-disk path (`Origin` or in-place `Update`).
    /// `None` for newly `Add`ed or `Move`d destinations not yet created on disk.
    pub(crate) disk_file_id: Option<FileId>,
    pub(crate) bytes_source: BytesSource,
}

#[derive(Clone)]
pub(crate) enum VirtualEntry {
    Live(LiveState),
    Deleted {
        canonical_path: PathBuf,
        disk_file_id: Option<FileId>,
    },
}

pub(crate) struct VirtualTarget {
    pub(crate) key: VirtualKey,
    pub(crate) canonical_path: PathBuf,
    pub(crate) leaf: OsString,
    pub(crate) anchor: DestAnchor,
    pub(crate) parent_exists_on_disk: bool,
    pub(crate) verified_target: Option<Owned<PathBuf>>,
    /// Present only when `anchor.policy` has unknown case sensitivity for ambiguity checks.
    pub(crate) ambiguous_key: Option<VirtualKey>,
    /// Covers transient heap buffers held in this `VirtualTarget` until consumed or dropped.
    _transient_lease: Lease,
}

pub(crate) struct VirtualFs {
    pub(crate) entries: HashMap<VirtualKey, VirtualEntry>,
    pub(crate) origins: HashMap<VirtualKey, LiveFile>,
    pub(crate) opened_ids: HashMap<FileId, VirtualKey>,
    pub(crate) dir_trie: DirTrie,
    /// Conservative case-insensitive directory trie populated only when `DirPolicy` has unknown
    /// case sensitivity so `Add a/child` then `Add A` fails closed in Phase 1.
    pub(crate) unknown_dir_trie: DirTrie,
    /// Tracks case-folded keys only when directory case sensitivity is unknown.
    pub(crate) unknown_case_folded: HashMap<VirtualKey, VirtualKey>,
    pub(crate) dir_default_cache: HashMap<PathBuf, usize>,
    pub(crate) steps: Vec<PlannedStep>,
}

impl VirtualFs {
    pub(crate) fn new() -> Self {
        Self {
            entries: HashMap::new(),
            origins: HashMap::new(),
            opened_ids: HashMap::new(),
            dir_trie: DirTrie::new(),
            unknown_dir_trie: DirTrie::new(),
            unknown_case_folded: HashMap::new(),
            dir_default_cache: HashMap::new(),
            steps: Vec::new(),
        }
    }

    pub(crate) fn current_bytes(&self, key: &VirtualKey) -> &[u8] {
        match &self.entries[key] {
            VirtualEntry::Live(state) => match &state.bytes_source {
                BytesSource::Origin(orig_key) => &self.origins[orig_key].raw.value,
                BytesSource::Step(step_idx) => match &self.steps[*step_idx] {
                    PlannedStep::Add { bytes, .. } | PlannedStep::Update { bytes, .. } => {
                        &bytes.value
                    }
                    PlannedStep::Move {
                        updated_bytes: Some(bytes),
                        ..
                    } => &bytes.value,
                    _ => unreachable!("Live step entry must reference bytes-producing step"),
                },
            },
            VirtualEntry::Deleted { .. } => unreachable!("cannot read deleted entry"),
        }
    }
}

#[cfg(test)]
pub(crate) type BeforeOpenHook<'a> = &'a (dyn Fn(usize, &Path) + Send + Sync);

pub(crate) struct PlanCtx<'a> {
    pub(crate) encoding: &'static Encoding,
    pub(crate) vfs: VirtualFs,
    pub(crate) work_used: usize,
    pub(crate) work_limit: usize,
    pub(crate) pool: &'a Arc<BytePool>,
    pub(crate) work_lease: &'a mut Lease,
    pub(crate) meta_retained: usize,
    pub(crate) cancel: Option<&'a CancellationToken>,
    #[cfg(test)]
    pub(crate) before_open: Option<BeforeOpenHook<'a>>,
    #[cfg(test)]
    pub(crate) policy_override: Option<DirPolicy>,
}

fn entry_val_heap_bytes(entry: &VirtualEntry) -> usize {
    match entry {
        VirtualEntry::Live(state) => {
            let src_bytes = match &state.bytes_source {
                BytesSource::Origin(k) => k.capacity(),
                BytesSource::Step(_) => 0,
            };
            state.canonical_path.capacity().saturating_add(src_bytes)
        }
        VirtualEntry::Deleted { canonical_path, .. } => canonical_path.capacity(),
    }
}

impl PlanCtx<'_> {
    pub(crate) fn record_entry(&mut self, key: VirtualKey, entry: VirtualEntry) -> io::Result<()> {
        let val_heap = entry_val_heap_bytes(&entry);
        let (new_heap, replaced_heap) = if let Some(prev) = self.vfs.entries.get(&key) {
            (val_heap, entry_val_heap_bytes(prev))
        } else {
            (key.capacity().saturating_add(val_heap), 0)
        };
        leased_hashmap_insert(
            &mut self.vfs.entries,
            key,
            entry,
            MapInsertCharge {
                new_heap,
                replaced_heap,
            },
            self.work_lease,
            &mut self.meta_retained,
            self.pool.limit(),
        )?;
        Ok(())
    }

    pub(crate) fn record_unknown_case(
        &mut self,
        ambiguous: Option<VirtualKey>,
        exact_key: &VirtualKey,
    ) -> io::Result<()> {
        let Some(amb) = ambiguous else {
            return Ok(());
        };
        if let Some(existing) = self.vfs.unknown_case_folded.get(&amb) {
            if existing != exact_key {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ambiguous path alias under unknown directory case sensitivity",
                ));
            }
            return Ok(());
        }
        let cloned = exact_key.clone();
        let new_heap = amb.capacity().saturating_add(cloned.capacity());
        leased_hashmap_insert(
            &mut self.vfs.unknown_case_folded,
            amb,
            cloned,
            MapInsertCharge {
                new_heap,
                replaced_heap: 0,
            },
            self.work_lease,
            &mut self.meta_retained,
            self.pool.limit(),
        )?;
        Ok(())
    }

    pub(crate) fn dir_default_scratch(&mut self, canonical_anc: &Path) -> io::Result<usize> {
        if let Some(&cached) = self.vfs.dir_default_cache.get(canonical_anc) {
            return Ok(cached);
        }
        let scratch = measure_dir_default_metadata_scratch(canonical_anc, self.pool)?;
        let anc_buf = canonical_anc.to_path_buf();
        let new_heap = anc_buf.capacity();
        leased_hashmap_insert(
            &mut self.vfs.dir_default_cache,
            anc_buf,
            scratch,
            MapInsertCharge {
                new_heap,
                replaced_heap: 0,
            },
            self.work_lease,
            &mut self.meta_retained,
            self.pool.limit(),
        )?;
        Ok(scratch)
    }

    pub(crate) fn push_step(&mut self, step: PlannedStep) -> io::Result<()> {
        let heap = step_heap_bytes(&step);
        leased_vec_push(
            &mut self.vfs.steps,
            step,
            heap,
            self.work_lease,
            &mut self.meta_retained,
            self.pool.limit(),
        )?;
        Ok(())
    }
}

pub(crate) fn resolve_virtual_path(
    resolved: &Path,
    vfs: &VirtualFs,
    pool: &Arc<BytePool>,
    #[cfg(test)] policy_override: Option<DirPolicy>,
) -> io::Result<VirtualTarget> {
    let (parent, leaf) = split_parent_and_leaf(resolved)?;
    // Reject `..` traversing a non-existent (or non-directory) segment before calling
    // `symlink_metadata` on the full parent, since Win32 path normalization lexically folds
    // `missing\..` before hitting NTFS.
    for anc_path in parent.ancestors() {
        if anc_path.components().next_back() == Some(Component::ParentDir) {
            let Some(before) = anc_path.parent().filter(|p| !p.as_os_str().is_empty()) else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "path cannot traverse '..' through a non-existent directory",
                ));
            };
            let ok = match std::fs::symlink_metadata(before) {
                Ok(m) if m.is_dir() => true,
                Ok(m) if m.file_type().is_symlink() || is_windows_reparse_point(&m) => {
                    std::fs::metadata(before).is_ok_and(|t| t.is_dir())
                }
                _ => false,
            };
            if !ok {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "path cannot traverse '..' through a non-existent directory",
                ));
            }
        }
    }

    let max_components = parent.components().count();
    let tail_vec_bytes = max_components
        .checked_mul(std::mem::size_of::<&OsStr>())
        .ok_or_else(|| target_memory_error(pool))?;
    let mut transient_lease = pool
        .try_acquire(tail_vec_bytes)
        .ok_or_else(|| target_memory_error(pool))?;
    let mut missing_tail_rev: Vec<&OsStr> = Vec::new();
    missing_tail_rev
        .try_reserve_exact(max_components)
        .map_err(|_| target_memory_error(pool))?;

    let mut cur: &Path = parent;
    let anc: &Path = loop {
        match std::fs::symlink_metadata(cur) {
            Err(err)
                if err.kind() == io::ErrorKind::NotFound
                    || err.kind() == io::ErrorKind::NotADirectory =>
            {
                match cur.components().next_back() {
                    Some(Component::ParentDir) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "path cannot traverse '..' through a non-existent directory",
                        ));
                    }
                    Some(Component::Normal(name)) => {
                        missing_tail_rev.push(name);
                        cur = match cur.parent() {
                            Some(p) if !p.as_os_str().is_empty() => p,
                            _ => return Err(err),
                        };
                    }
                    Some(Component::CurDir) => {
                        cur = match cur.parent() {
                            Some(p) if !p.as_os_str().is_empty() => p,
                            _ => return Err(err),
                        };
                    }
                    Some(Component::RootDir | Component::Prefix(_)) | None => return Err(err),
                }
            }
            Err(err) => return Err(err),
            Ok(meta) => {
                if meta.file_type().is_symlink() || is_windows_reparse_point(&meta) {
                    if std::fs::metadata(cur).is_ok_and(|target_meta| target_meta.is_dir()) {
                        break cur;
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "a parent component is not a directory",
                    ));
                }
                if meta.is_dir() {
                    break cur;
                }
                if meta.is_file() {
                    let Some(Component::Normal(name)) = cur.components().next_back() else {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            "a parent component is not a directory",
                        ));
                    };
                    let (anc_parent, anc_leaf) = split_parent_and_leaf(cur)?;
                    let verified_anc_parent = canonical_target(anc_parent, pool)?;
                    // Reserve for `query_dir_policy` CString, `exact`, `key_buf` including
                    // APFS NFD reallocation doubling, and `fold_component` temporaries.
                    let deleted_base = verified_anc_parent
                        .value
                        .as_os_str()
                        .as_encoded_bytes()
                        .len()
                        .checked_add(anc_leaf.as_encoded_bytes().len())
                        .and_then(|n| n.checked_add(2))
                        .ok_or_else(|| target_memory_error(pool))?;
                    let deleted_check_est = deleted_base
                        .checked_mul(5)
                        .and_then(|n| n.checked_add(fold_component_peak_bytes(anc_leaf)))
                        .and_then(|n| n.checked_add(tail_vec_bytes))
                        .ok_or_else(|| target_memory_error(pool))?;
                    if !transient_lease.try_resize(deleted_check_est) {
                        return Err(target_memory_error(pool));
                    }
                    #[cfg(test)]
                    let parent_policy = policy_override
                        .unwrap_or_else(|| query_dir_policy(&verified_anc_parent.value));
                    #[cfg(not(test))]
                    let parent_policy = query_dir_policy(&verified_anc_parent.value);
                    let (anc_exact, anc_key, _) = build_virtual_path_parts(
                        &verified_anc_parent.value,
                        &[],
                        anc_leaf,
                        parent_policy,
                    );
                    let deleted_here = match vfs.entries.get(&anc_key) {
                        Some(VirtualEntry::Deleted {
                            canonical_path,
                            disk_file_id,
                        }) => {
                            if Path::new(&anc_exact) == canonical_path.as_path() {
                                true
                            } else if let Some(deleted_id) = disk_file_id {
                                open_no_follow(Path::new(&anc_exact))
                                    .and_then(|f| file_identity(&f))
                                    .is_ok_and(|id| id == *deleted_id)
                            } else {
                                false
                            }
                        }
                        _ => false,
                    };
                    if deleted_here {
                        drop(anc_exact);
                        drop(anc_key);
                        transient_lease.shrink_to(tail_vec_bytes);
                        missing_tail_rev.push(name);
                        cur = anc_parent;
                        continue;
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "a parent component is not a directory",
                    ));
                }
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "a parent component is not a directory",
                ));
            }
        }
    };

    missing_tail_rev.reverse();
    let verified_anc = canonical_target(anc, pool)?;
    let anc_id = dir_identity(&verified_anc.value)?;

    let anc_bytes = verified_anc.value.as_os_str().as_encoded_bytes().len();
    let tail_bytes: usize = missing_tail_rev
        .iter()
        .map(|c| c.as_encoded_bytes().len() + 1)
        .sum();
    let leaf_bytes = leaf.as_encoded_bytes().len();
    let est_path_bytes = anc_bytes
        .saturating_add(tail_bytes)
        .saturating_add(leaf_bytes)
        .saturating_add(2);
    let resolved_bytes = resolved.as_os_str().as_encoded_bytes().len();
    // Transfer-clone scratch kept alive in `_transient_lease` until `plan_*` / `load_source`
    // finishes transferring all permanent key/path clones into `ctx.work_lease`.
    let transfer_scratch = est_path_bytes
        .saturating_add(resolved_bytes)
        .saturating_mul(4)
        .saturating_add(128);
    let fold_scratch = est_path_bytes.saturating_mul(8).saturating_add(64);
    // Reserve upfront for `query_dir_policy` CString, `exact`, `key` (including NFD doubling),
    // `rel_tail`, `named_ancestor`, `canonical_ancestor`, `leaf`, optional `ambiguous_key`,
    // folding temporaries, and transfer-clone scratch.
    let target_buf_est = est_path_bytes
        .checked_mul(5)
        .and_then(|n| n.checked_add(anc.as_os_str().as_encoded_bytes().len()))
        .and_then(|n| n.checked_add(leaf_bytes))
        .and_then(|n| n.checked_add(tail_vec_bytes))
        .and_then(|n| n.checked_add(fold_scratch))
        .and_then(|n| n.checked_add(transfer_scratch))
        .ok_or_else(|| target_memory_error(pool))?;
    if !transient_lease.try_resize(target_buf_est) {
        return Err(target_memory_error(pool));
    }
    #[cfg(test)]
    let policy = policy_override.unwrap_or_else(|| query_dir_policy(&verified_anc.value));
    #[cfg(not(test))]
    let policy = query_dir_policy(&verified_anc.value);

    let (exact_os, key, rel_tail_os) =
        build_virtual_path_parts(&verified_anc.value, &missing_tail_rev, leaf, policy);
    let ambiguous_key = policy.has_unknown_case().then(|| {
        build_ambiguous_key(
            &verified_anc.value,
            &missing_tail_rev,
            leaf,
            policy.normalization_insensitive,
        )
    });
    let parent_exists_on_disk = missing_tail_rev.is_empty();
    drop(missing_tail_rev);

    let canonical_path = PathBuf::from(exact_os);
    let anchor = DestAnchor {
        named_ancestor: anc.to_path_buf(),
        canonical_ancestor: verified_anc.value.clone(),
        ancestor_id: anc_id,
        missing_tail: PathBuf::from(rel_tail_os),
        policy,
    };
    let leaf_owned = leaf.to_os_string();
    let verified_target = parent_exists_on_disk
        .then(|| with_path_lease(canonical_path.clone(), verified_anc.owner, pool))
        .transpose()?;

    let retained_transient = key
        .capacity()
        .saturating_add(canonical_path.capacity())
        .saturating_add(leaf_owned.capacity())
        .saturating_add(anchor.heap_bytes())
        .saturating_add(ambiguous_key.as_ref().map_or(0, VirtualKey::capacity))
        .saturating_add(transfer_scratch);
    transient_lease.shrink_to(retained_transient);

    Ok(VirtualTarget {
        key,
        canonical_path,
        leaf: leaf_owned,
        anchor,
        parent_exists_on_disk,
        verified_target,
        ambiguous_key,
        _transient_lease: transient_lease,
    })
}

pub(crate) fn assert_absent(
    target: &VirtualTarget,
    vfs: &VirtualFs,
    label: &str,
) -> io::Result<()> {
    if let Some(amb) = &target.ambiguous_key {
        if let Some(existing) = vfs.unknown_case_folded.get(amb)
            && existing != &target.key
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ambiguous path alias under unknown directory case sensitivity",
            ));
        }
        // Reject `Add a` then `Add A/child` (an uncertain ancestor prefix matching an earlier file).
        for amb_anc in Path::new(amb.as_os_str()).ancestors().skip(1) {
            if amb_anc.as_os_str().is_empty() {
                break;
            }
            if let Some(existing) = vfs.unknown_case_folded.get(amb_anc.as_os_str())
                && matches!(vfs.entries.get(existing), Some(VirtualEntry::Live(_)))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ambiguous path alias under unknown directory case sensitivity",
                ));
            }
        }
        // Reject `Add a/child` then `Add A` (a file colliding with an uncertain created directory).
        if vfs.unknown_dir_trie.contains_path(
            target.anchor.canonical_ancestor.as_os_str(),
            &target.anchor.missing_tail,
            target.leaf.as_os_str(),
            target.anchor.policy.conservative_insensitive(),
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ambiguous path alias under unknown directory case sensitivity",
            ));
        }
    }
    if matches!(vfs.entries.get(&target.key), Some(VirtualEntry::Live(_))) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{label} already exists"),
        ));
    }
    if vfs.dir_trie.contains_path(
        target.anchor.canonical_ancestor.as_os_str(),
        &target.anchor.missing_tail,
        target.leaf.as_os_str(),
        target.anchor.policy,
    ) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{label} already exists"),
        ));
    }
    for anc in Path::new(target.key.as_os_str()).ancestors().skip(1) {
        if anc.as_os_str().is_empty() {
            break;
        }
        if matches!(
            vfs.entries.get(anc.as_os_str()),
            Some(VirtualEntry::Live(_))
        ) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a parent component is not a directory",
            ));
        }
    }
    if let Some(VirtualEntry::Deleted {
        canonical_path,
        disk_file_id,
    }) = vfs.entries.get(&target.key)
    {
        if target.canonical_path == *canonical_path {
            return Ok(());
        }
        // Folded hit against a deleted entry: verify no distinct on-disk file occupies
        // this alternate spelling before treating the slot as absent.
        if target.parent_exists_on_disk
            && let Some(deleted_id) = disk_file_id
        {
            match open_no_follow(&target.canonical_path) {
                Ok(file) => {
                    if file_identity(&file)? != *deleted_id {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            format!("{label} already exists"),
                        ));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        return Ok(());
    }
    if target.parent_exists_on_disk {
        let verified = target
            .verified_target
            .as_ref()
            .expect("parent_exists_on_disk implies verified_target");
        match std::fs::symlink_metadata(&verified.value) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{label} already exists"),
                ));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

pub(crate) fn load_source(
    pos: SectionPos,
    resolved: &Path,
    target: &mut VirtualTarget,
    ctx: &mut PlanCtx<'_>,
) -> io::Result<VirtualKey> {
    if let Some(amb) = &target.ambiguous_key
        && let Some(existing) = ctx.vfs.unknown_case_folded.get(amb)
        && existing != &target.key
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "ambiguous path alias under unknown directory case sensitivity",
        ));
    }
    match ctx.vfs.entries.get(&target.key) {
        Some(VirtualEntry::Live(state)) => {
            if target.canonical_path != state.canonical_path {
                // Folded hit with an alternate leaf/path spelling: prove identity before reusing.
                if let Some(expected_id) = state.disk_file_id {
                    let file = open_no_follow(&target.canonical_path)?;
                    if file_identity(&file)? != expected_id {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "ambiguous path alias resolves to a different file",
                        ));
                    }
                } else if target.anchor.policy.has_unknown_case() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "ambiguous path alias under unknown directory case sensitivity",
                    ));
                }
            }
            return Ok(target.key.clone());
        }
        Some(VirtualEntry::Deleted {
            canonical_path,
            disk_file_id,
        }) => {
            if target.canonical_path != *canonical_path
                && target.parent_exists_on_disk
                && let Some(deleted_id) = disk_file_id
                && let Ok(file) = open_no_follow(&target.canonical_path)
                && file_identity(&file)? != *deleted_id
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "ambiguous path alias resolves to a different file",
                ));
            }
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "the target file was deleted by an earlier patch section",
            ));
        }
        None => {}
    }

    if !target.parent_exists_on_disk {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "the target file does not exist",
        ));
    }

    let verified_target = target
        .verified_target
        .take()
        .expect("parent_exists_on_disk implies verified_target");

    #[cfg(test)]
    if let Some(hook) = ctx.before_open {
        hook(pos.section, &verified_target.value);
    }
    #[cfg(not(test))]
    let _ = pos;

    let file = open_no_follow(&verified_target.value)?;
    let file_id = file_identity(&file)?;
    if let Some(existing_key) = ctx.vfs.opened_ids.get(&file_id).cloned() {
        drop(file);
        let existing_parent = ctx.vfs.origins[&existing_key]
            .verified_target
            .value
            .parent()
            .unwrap_or_else(|| Path::new(""));
        let this_parent = verified_target
            .value
            .parent()
            .unwrap_or_else(|| Path::new(""));
        if this_parent != existing_parent {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot edit the same file through different mount paths in one patch",
            ));
        }
        return match ctx.vfs.entries.get(&existing_key) {
            Some(VirtualEntry::Live(_)) => Ok(existing_key),
            Some(VirtualEntry::Deleted { .. }) => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "the target file was deleted by an earlier patch section",
            )),
            None => unreachable!("opened_ids entry must be tracked in entries"),
        };
    }

    let verified_parent = verified_target
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    let parent_id = dir_identity(verified_parent)?;
    let meta_scratch = measure_file_metadata_scratch(&file, ctx.pool)?;
    let source = EditSource::from_opened(
        resolved.to_path_buf(),
        verified_target,
        parent_id,
        file,
        ctx.pool,
    )?;
    if source.raw.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the file contains NUL bytes",
        ));
    }
    if let Err(DecodeError::Malformed(enc)) = validate_strict(&source.raw, ctx.encoding) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            DecodeError::malformed_message(enc),
        ));
    }

    let (_, verified_target, file, raw, raw_lease, parent_id_opt) = source.into_parts();
    let canonical_for_entry = verified_target.value.clone();
    let live = LiveFile {
        verified_target,
        parent_id: parent_id_opt.expect("from_opened sets parent_id"),
        file_id,
        pinned_handle: Some(file),
        raw: Owned::new(raw, Owner::new(raw_lease)),
        meta_scratch,
    };

    let opened_key = target.key.clone();
    let opened_heap = opened_key.capacity();
    leased_hashmap_insert(
        &mut ctx.vfs.opened_ids,
        file_id,
        opened_key,
        MapInsertCharge {
            new_heap: opened_heap,
            replaced_heap: 0,
        },
        ctx.work_lease,
        &mut ctx.meta_retained,
        ctx.pool.limit(),
    )?;
    let origin_key = target.key.clone();
    let origin_heap = origin_key.capacity();
    leased_hashmap_insert(
        &mut ctx.vfs.origins,
        origin_key,
        live,
        MapInsertCharge {
            new_heap: origin_heap,
            replaced_heap: 0,
        },
        ctx.work_lease,
        &mut ctx.meta_retained,
        ctx.pool.limit(),
    )?;
    ctx.record_unknown_case(target.ambiguous_key.take(), &target.key)?;
    ctx.record_entry(
        target.key.clone(),
        VirtualEntry::Live(LiveState {
            canonical_path: canonical_for_entry,
            disk_file_id: Some(file_id),
            bytes_source: BytesSource::Origin(target.key.clone()),
        }),
    )?;
    Ok(target.key.clone())
}
