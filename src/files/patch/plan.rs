//! Two-phase patch planning: domain types, pre-lock preparation, and in-memory simulation.

mod key;

pub(super) use self::key::VirtualKey;
#[cfg(all(test, target_os = "macos"))]
pub(super) use self::key::fold_macos_one_to_one;
#[cfg(all(test, windows))]
pub(super) use self::key::fold_virtual_key;
use self::key::{is_windows_reparse_point, virtual_key_under};
use super::super::FileError;
use super::super::encoding::{
    DecodeError, EncodeError, encode_strict_into, extend_leased, resolve_text_encoding,
    validate_strict,
};
use super::super::path::{
    FileId, append_path, bounded_path_hint, canonical_target, dir_identity, display_path,
    ends_in_directory, native_path_bytes, path_workspace_bytes, resolve, target_memory_error,
    target_workspace_bytes,
};
use super::super::write::{EditSource, file_identity, single_link};
use super::apply::{ApplyBudget, ApplyError, ApplyErrorKind, apply_update_blocks};
use super::parse::{ParseError, ParseErrorKind, ParsedPatch, PatchOp, parse_patch};
use crate::env::LaunchContext;
use crate::lease::{BytePool, Lease, Owned, Owner};
use encoding_rs::Encoding;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(super) const DIAGNOSTIC_RESERVE: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PatchData {
    pub applied: usize,
    pub added: usize,
    pub updated: usize,
    pub deleted: usize,
    pub moved: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchReceipt {
    pub applied: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub section: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub source_updated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchError {
    pub error: FileError,
    pub receipt: PatchReceipt,
    pub edit_failed: bool,
    pub move_failed: bool,
}

impl PatchError {
    pub fn new(error: FileError, receipt: PatchReceipt) -> Self {
        Self {
            error,
            receipt,
            edit_failed: false,
            move_failed: false,
        }
    }

    pub fn edit_failed(message: impl Into<String>, receipt: PatchReceipt) -> Self {
        Self {
            error: FileError::Validation(message.into()),
            receipt,
            edit_failed: true,
            move_failed: false,
        }
    }

    pub(super) fn for_move(mut self) -> Self {
        self.move_failed = true;
        self
    }

    pub fn code(&self) -> &'static str {
        if self.edit_failed {
            return "EDIT_FAILED";
        }
        self.error.code()
    }

    pub fn message(&self) -> &str {
        self.error.message()
    }
}

impl fmt::Display for PatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl From<ParseError> for PatchError {
    fn from(err: ParseError) -> Self {
        let error = match err.kind {
            ParseErrorKind::Validation => FileError::Validation(err.message),
            ParseErrorKind::Limit => FileError::Limit(err.message),
            ParseErrorKind::Overload => FileError::Overload(err.message),
        };
        Self::new(
            error,
            PatchReceipt {
                applied: 0,
                section: err.section,
                line: err.line,
                source_updated: false,
            },
        )
    }
}

pub(super) fn empty_receipt() -> PatchReceipt {
    PatchReceipt {
        applied: 0,
        section: None,
        line: None,
        source_updated: false,
    }
}

pub struct PatchOutcome {
    pub result: Result<PatchData, PatchError>,
    pub(crate) reserve: Lease,
}

#[derive(Clone, Copy)]
pub(super) struct SectionPos {
    pub(super) section: usize,
    pub(super) line: usize,
}

pub(super) struct ResolvedSection {
    pub(super) path: PathBuf,
    pub(super) move_to: Option<PathBuf>,
}

pub(super) struct PreparedPatch<'a> {
    pub(super) encoding: &'static Encoding,
    pub(super) parsed: ParsedPatch<'a>,
    pub(super) resolved: Vec<ResolvedSection>,
}

pub(super) struct LiveFile {
    pub(super) verified_target: Owned<PathBuf>,
    pub(super) parent_id: FileId,
    pub(super) file_id: FileId,
    /// Open initial handle from Phase 1; dropped before Delete/Move and cleared after first save.
    pub(super) pinned_handle: Option<File>,
    /// Exact raw bytes expected on disk, with its own BytePool Lease.
    pub(super) raw: Owned<Vec<u8>>,
}

pub(super) enum PlannedStep {
    Add {
        pos: SectionPos,
        key: VirtualKey,
        resolved: PathBuf,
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
        updated_bytes: Option<Owned<Vec<u8>>>,
    },
}

pub(super) struct CommitPlan {
    pub(super) origins: HashMap<VirtualKey, LiveFile>,
    pub(super) steps: Vec<PlannedStep>,
}

#[derive(Clone, PartialEq, Eq)]
enum VirtualEntry {
    Origin(VirtualKey),
    Present(usize),
    Deleted,
}

struct VirtualTarget {
    key: VirtualKey,
    parent_exists_on_disk: bool,
    verified_target: Option<Owned<PathBuf>>,
    created_ancestor_keys: Vec<VirtualKey>,
}

struct VirtualFs {
    entries: HashMap<VirtualKey, VirtualEntry>,
    origins: HashMap<VirtualKey, LiveFile>,
    opened_ids: HashMap<FileId, VirtualKey>,
    created_dirs: HashSet<VirtualKey>,
    steps: Vec<PlannedStep>,
}

impl VirtualFs {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            origins: HashMap::new(),
            opened_ids: HashMap::new(),
            created_dirs: HashSet::new(),
            steps: Vec::new(),
        }
    }

    fn current_bytes(&self, key: &VirtualKey) -> &[u8] {
        match &self.entries[key] {
            VirtualEntry::Origin(orig_key) => &self.origins[orig_key].raw.value,
            VirtualEntry::Present(step_idx) => match &self.steps[*step_idx] {
                PlannedStep::Add { bytes, .. } | PlannedStep::Update { bytes, .. } => &bytes.value,
                PlannedStep::Move {
                    updated_bytes: Some(bytes),
                    ..
                } => &bytes.value,
                _ => unreachable!("Present entry must reference bytes-producing step"),
            },
            VirtualEntry::Deleted => unreachable!("cannot read deleted entry"),
        }
    }
}

pub(super) fn prepare<'a>(
    patch: &'a str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(PreparedPatch<'a>, Lease, Lease), (PatchError, Lease)> {
    let pool = launch.memory();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err((
            PatchError::new(
                FileError::Cancelled("Cancelled before applying patch.".into()),
                empty_receipt(),
            ),
            Lease::empty(pool),
        ));
    }

    if !launch.patch_enabled() {
        return Err((
            PatchError::new(
                FileError::Validation("Patch mode is disabled; set FASTEXEC_PATCH=on.".into()),
                empty_receipt(),
            ),
            Lease::empty(pool),
        ));
    }

    let memory_limit = pool.limit();
    let mut reserve = Lease::empty(pool);
    if !reserve.try_grow(DIAGNOSTIC_RESERVE) {
        return Err((
            PatchError::new(
                FileError::Overload(format!(
                    "Server active memory budget ({memory_limit} bytes) is full while preparing patch."
                )),
                empty_receipt(),
            ),
            reserve,
        ));
    }

    let encoding = match resolve_text_encoding(encoding_label) {
        Ok(enc) => enc,
        Err(err) => return Err((PatchError::new(err, empty_receipt()), reserve)),
    };

    let mut work_lease = Lease::empty(pool);
    let parsed = match parse_patch(patch, &mut work_lease, memory_limit) {
        Ok(parsed) => parsed,
        Err(err) => {
            drop(work_lease);
            return Err((err.into(), reserve));
        }
    };

    let resolved = match resolve_all_sections(&parsed, launch, &mut work_lease, memory_limit) {
        Ok(resolved) => resolved,
        Err(err) => {
            drop(parsed);
            drop(work_lease);
            return Err((err, reserve));
        }
    };

    Ok((
        PreparedPatch {
            encoding,
            parsed,
            resolved,
        },
        work_lease,
        reserve,
    ))
}

#[cfg(test)]
pub(super) type BeforeOpenHook<'a> = &'a (dyn Fn(usize, &Path) + Send + Sync);

struct PlanCtx<'a> {
    encoding: &'static Encoding,
    vfs: VirtualFs,
    work_used: usize,
    work_limit: usize,
    pool: &'a Arc<BytePool>,
    work_lease: &'a mut Lease,
    #[cfg(test)]
    before_open: Option<BeforeOpenHook<'a>>,
}

pub(super) fn build_plan(
    prepared: PreparedPatch<'_>,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    pool: &Arc<BytePool>,
    work_lease: &mut Lease,
    #[cfg(test)] before_open: Option<BeforeOpenHook<'_>>,
) -> Result<CommitPlan, PatchError> {
    let memory_limit = pool.limit();
    let mut ctx = PlanCtx {
        encoding: prepared.encoding,
        vfs: VirtualFs::new(),
        work_used: 0,
        work_limit,
        pool,
        work_lease,
        #[cfg(test)]
        before_open,
    };

    for (idx, (section, paths)) in prepared
        .parsed
        .sections
        .iter()
        .zip(&prepared.resolved)
        .enumerate()
    {
        let pos = SectionPos {
            section: idx + 1,
            line: section.line,
        };
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(PatchError::new(
                FileError::Cancelled("Cancelled before section.".into()),
                PatchReceipt {
                    applied: 0,
                    section: Some(pos.section),
                    line: Some(pos.line),
                    source_updated: false,
                },
            ));
        }
        match &section.op {
            PatchOp::Add { lines, .. } => {
                plan_add(&mut ctx, pos, &paths.path, lines)?;
            }
            PatchOp::Update {
                move_to: None,
                blocks,
                ..
            } => {
                plan_update(&mut ctx, pos, &paths.path, blocks)?;
            }
            PatchOp::Delete { .. } => {
                plan_delete(&mut ctx, pos, &paths.path)?;
            }
            PatchOp::Update {
                move_to: Some(_),
                blocks,
                ..
            } => {
                let dest = paths
                    .move_to
                    .as_deref()
                    .expect("move section resolved destination path");
                plan_move(&mut ctx, pos, &paths.path, dest, blocks)
                    .map_err(PatchError::for_move)?;
            }
        }
    }

    drop(prepared);
    let VirtualFs {
        entries,
        origins,
        opened_ids,
        created_dirs,
        steps,
    } = ctx.vfs;
    drop(entries);
    drop(opened_ids);
    drop(created_dirs);

    let mut plan_meta_bytes = origins
        .capacity()
        .saturating_mul(std::mem::size_of::<(VirtualKey, LiveFile)>() + 16)
        .saturating_add(
            steps
                .capacity()
                .saturating_mul(std::mem::size_of::<PlannedStep>()),
        );
    for key in origins.keys() {
        plan_meta_bytes = plan_meta_bytes.saturating_add(key.0.as_encoded_bytes().len());
    }
    for step in &steps {
        let step_bytes = match step {
            PlannedStep::Add { key, resolved, .. }
            | PlannedStep::Update { key, resolved, .. }
            | PlannedStep::Delete { key, resolved, .. } => key
                .0
                .as_encoded_bytes()
                .len()
                .saturating_add(resolved.capacity()),
            PlannedStep::Move {
                src_key,
                src_resolved,
                dest_key,
                dest_resolved,
                ..
            } => src_key
                .0
                .as_encoded_bytes()
                .len()
                .saturating_add(src_resolved.capacity())
                .saturating_add(dest_key.0.as_encoded_bytes().len())
                .saturating_add(dest_resolved.capacity()),
        };
        plan_meta_bytes = plan_meta_bytes.saturating_add(step_bytes);
    }

    let mut error_workspace_bytes = 0usize;
    let mut max_native_path = native_path_bytes(Path::new("")).unwrap_or(1152);
    let mut account_path = |p: &Path| -> Result<(), PatchError> {
        let ws = target_workspace_bytes(p)
            .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
        error_workspace_bytes = error_workspace_bytes.max(ws);
        let np =
            native_path_bytes(p).ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
        max_native_path = max_native_path.max(np);
        Ok(())
    };
    for live in origins.values() {
        account_path(&live.verified_target.value)?;
    }
    for step in &steps {
        match step {
            PlannedStep::Add { key, resolved, .. } => {
                account_path(resolved)?;
                account_path(Path::new(&key.0))?;
            }
            PlannedStep::Update { resolved, .. } | PlannedStep::Delete { resolved, .. } => {
                account_path(resolved)?;
            }
            PlannedStep::Move {
                src_resolved,
                dest_key,
                dest_resolved,
                ..
            } => {
                account_path(src_resolved)?;
                account_path(dest_resolved)?;
                account_path(Path::new(&dest_key.0))?;
            }
        }
    }

    let transient_commit_scratch_bytes = (16 * 1024usize)
        .checked_add(max_native_path)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let retained_phase2 = plan_meta_bytes
        .checked_add(error_workspace_bytes)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let peak_phase2 = retained_phase2
        .checked_add(transient_commit_scratch_bytes)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if !work_lease.try_resize(peak_phase2) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    work_lease.shrink_to(retained_phase2);

    Ok(CommitPlan { origins, steps })
}

pub(super) fn path_hint(path: &Path) -> String {
    let shown = display_path(path);
    bounded_path_hint(&shown).into_owned()
}

pub(super) fn acquire_extra_path_lease(
    cap: usize,
    owner: &Owner,
    pool: &Arc<BytePool>,
) -> io::Result<Option<Lease>> {
    let covered = owner.get::<Lease>().map_or(0, Lease::bytes);
    if cap > covered {
        let extra = pool
            .try_acquire(cap - covered)
            .ok_or_else(|| target_memory_error(pool))?;
        Ok(Some(extra))
    } else {
        Ok(None)
    }
}

pub(super) fn with_path_lease(
    path: PathBuf,
    owner: Owner,
    pool: &Arc<BytePool>,
) -> io::Result<Owned<PathBuf>> {
    let extra = acquire_extra_path_lease(path.capacity(), &owner, pool)?;
    let owner = match extra {
        Some(extra) => Owner::new((owner, extra)),
        None => owner,
    };
    Ok(Owned::new(path, owner))
}

fn plan_add(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    resolved: &Path,
    lines: &[&str],
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_err = |err: io::Error| map_source_io_error(err, 0, pos, &hint);

    let target = resolve_virtual_path(resolved, &ctx.vfs, ctx.pool).map_err(map_err)?;
    assert_absent(&target, &ctx.vfs, "target path").map_err(map_err)?;

    let memory_limit = ctx.pool.limit();
    let baseline = ctx.work_lease.bytes();
    let mut retained = baseline;
    let mut bytes = Vec::new();
    for (idx, &line) in lines.iter().enumerate() {
        let line_no = pos.line + 1 + idx;
        if let Err(err) = encode_strict_into(
            line,
            ctx.encoding,
            &mut bytes,
            ctx.work_lease,
            &mut retained,
            memory_limit,
        ) {
            drop(bytes);
            ctx.work_lease.shrink_to(baseline);
            return Err(map_add_encode_error(err, pos.section, line_no, &hint));
        }
        if let Err(err) = extend_leased(
            &mut bytes,
            b"\n",
            ctx.work_lease,
            &mut retained,
            memory_limit,
        ) {
            drop(bytes);
            ctx.work_lease.shrink_to(baseline);
            return Err(map_add_encode_error(err, pos.section, line_no, &hint));
        }
    }

    let cap = bytes.capacity();
    let payload_lease = ctx.work_lease.split_off(cap);
    ctx.work_lease.shrink_to(baseline);
    let owned_bytes = Owned::new(bytes, Owner::new(payload_lease));

    let step_idx = ctx.vfs.steps.len();
    for dir_key in target.created_ancestor_keys {
        ctx.vfs.created_dirs.insert(dir_key);
    }
    ctx.vfs
        .entries
        .insert(target.key.clone(), VirtualEntry::Present(step_idx));
    ctx.vfs.steps.push(PlannedStep::Add {
        pos,
        key: target.key,
        resolved: resolved.to_path_buf(),
        bytes: owned_bytes,
    });
    Ok(())
}

fn map_add_encode_error(err: EncodeError, section: usize, line: usize, hint: &str) -> PatchError {
    let receipt = PatchReceipt {
        applied: 0,
        section: Some(section),
        line: Some(line),
        source_updated: false,
    };
    match err {
        EncodeError::Overload(limit) => PatchError::new(
            FileError::Overload(format!(
                "Server active memory budget ({limit} bytes) is full while applying patch."
            )),
            receipt,
        ),
        EncodeError::Unmappable { encoding, ch } => PatchError::new(
            FileError::Validation(format!(
                "Cannot encode text in {} ({hint}): character U+{:04X} is not representable.",
                encoding.name(),
                ch as u32
            )),
            receipt,
        ),
    }
}

fn plan_update(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'_>],
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_src = |err: io::Error| map_source_io_error(err, 0, pos, &hint);

    let mut target = resolve_virtual_path(resolved, &ctx.vfs, ctx.pool).map_err(map_src)?;
    let key = load_source(pos, resolved, &mut target, ctx).map_err(map_src)?;

    let baseline = ctx.work_lease.bytes();
    let updated = {
        let current_raw = ctx.vfs.current_bytes(&key);
        let mut budget = ApplyBudget {
            work_used: &mut ctx.work_used,
            work_limit: ctx.work_limit,
            lease: ctx.work_lease,
            memory_limit: ctx.pool.limit(),
        };
        apply_update_blocks(
            current_raw,
            ctx.encoding,
            blocks,
            false,
            pos.line,
            &hint,
            &mut budget,
        )
        .map_err(|err| map_apply_error(err, 0, pos))?
    };

    let cap = updated.capacity();
    let payload_lease = ctx.work_lease.split_off(cap);
    ctx.work_lease.shrink_to(baseline);
    let owned_bytes = Owned::new(updated, Owner::new(payload_lease));

    let step_idx = ctx.vfs.steps.len();
    ctx.vfs
        .entries
        .insert(key.clone(), VirtualEntry::Present(step_idx));
    ctx.vfs.steps.push(PlannedStep::Update {
        pos,
        key,
        resolved: resolved.to_path_buf(),
        bytes: owned_bytes,
    });
    Ok(())
}

fn plan_delete(ctx: &mut PlanCtx<'_>, pos: SectionPos, resolved: &Path) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let map_src = |err: io::Error| map_source_io_error(err, 0, pos, &hint);

    let mut target = resolve_virtual_path(resolved, &ctx.vfs, ctx.pool).map_err(map_src)?;
    let key = load_source(pos, resolved, &mut target, ctx).map_err(map_src)?;

    ctx.vfs.entries.insert(key.clone(), VirtualEntry::Deleted);
    ctx.vfs.steps.push(PlannedStep::Delete {
        pos,
        key,
        resolved: resolved.to_path_buf(),
    });
    Ok(())
}

fn plan_move(
    ctx: &mut PlanCtx<'_>,
    pos: SectionPos,
    src_resolved: &Path,
    dest_resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'_>],
) -> Result<(), PatchError> {
    let hint_src = path_hint(src_resolved);
    let map_src = |err: io::Error| map_source_io_error(err, 0, pos, &hint_src);

    let mut src_target = resolve_virtual_path(src_resolved, &ctx.vfs, ctx.pool).map_err(map_src)?;
    let src_key = load_source(pos, src_resolved, &mut src_target, ctx).map_err(map_src)?;

    let dest_pos = SectionPos {
        line: pos.line + 1,
        ..pos
    };
    let hint_dest = path_hint(dest_resolved);
    let map_dest = |err: io::Error| map_source_io_error(err, 0, dest_pos, &hint_dest);

    let dest_target = resolve_virtual_path(dest_resolved, &ctx.vfs, ctx.pool).map_err(map_dest)?;
    if dest_target.key == src_key {
        return Err(map_dest(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "move destination resolves to the source file",
        )));
    }
    assert_absent(&dest_target, &ctx.vfs, "move destination").map_err(map_dest)?;

    let updated_bytes = if blocks.is_empty() {
        None
    } else {
        let before_apply_baseline = ctx.work_lease.bytes();
        let (result, changed) = {
            let current_raw = ctx.vfs.current_bytes(&src_key);
            let mut budget = ApplyBudget {
                work_used: &mut ctx.work_used,
                work_limit: ctx.work_limit,
                lease: ctx.work_lease,
                memory_limit: ctx.pool.limit(),
            };
            let result = apply_update_blocks(
                current_raw,
                ctx.encoding,
                blocks,
                true,
                pos.line,
                &hint_src,
                &mut budget,
            )
            .map_err(|err| map_apply_error(err, 0, pos))?;
            let changed = result.as_slice() != current_raw;
            (result, changed)
        };
        if changed {
            let cap = result.capacity();
            let payload_lease = ctx.work_lease.split_off(cap);
            ctx.work_lease.shrink_to(before_apply_baseline);
            Some(Owned::new(result, Owner::new(payload_lease)))
        } else {
            drop(result);
            ctx.work_lease.shrink_to(before_apply_baseline);
            None
        }
    };

    let step_idx = ctx.vfs.steps.len();
    let moved_entry = if updated_bytes.is_some() {
        VirtualEntry::Present(step_idx)
    } else {
        ctx.vfs.entries[&src_key].clone()
    };
    ctx.vfs
        .entries
        .insert(src_key.clone(), VirtualEntry::Deleted);
    ctx.vfs.entries.insert(dest_target.key.clone(), moved_entry);
    for dir_key in dest_target.created_ancestor_keys {
        ctx.vfs.created_dirs.insert(dir_key);
    }
    ctx.vfs.steps.push(PlannedStep::Move {
        pos,
        src_key,
        src_resolved: src_resolved.to_path_buf(),
        dest_key: dest_target.key,
        dest_resolved: dest_resolved.to_path_buf(),
        updated_bytes,
    });
    Ok(())
}

fn resolve_virtual_path(
    resolved: &Path,
    vfs: &VirtualFs,
    pool: &Arc<BytePool>,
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
    let mut missing_tail: Vec<OsString> = Vec::new();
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
                        missing_tail.push(name.to_os_string());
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
                    let anc_canonical =
                        append_path(&verified_anc_parent.value, Path::new(anc_leaf));
                    let anc_key = virtual_key_under(&anc_canonical, &verified_anc_parent.value);
                    if vfs.entries.get(&anc_key) == Some(&VirtualEntry::Deleted) {
                        missing_tail.push(name.to_os_string());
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

    let verified_anc = canonical_target(anc, pool)?;
    let mut canonical_path = verified_anc.value.clone();
    let mut created_ancestor_keys = Vec::with_capacity(missing_tail.len());
    for dir_name in missing_tail.iter().rev() {
        canonical_path = append_path(&canonical_path, Path::new(dir_name));
        created_ancestor_keys.push(virtual_key_under(&canonical_path, &verified_anc.value));
    }
    canonical_path = append_path(&canonical_path, Path::new(leaf));
    let key = virtual_key_under(&canonical_path, &verified_anc.value);
    let parent_exists_on_disk = missing_tail.is_empty();
    let verified_target = parent_exists_on_disk
        .then(|| with_path_lease(canonical_path, verified_anc.owner, pool))
        .transpose()?;

    Ok(VirtualTarget {
        key,
        parent_exists_on_disk,
        verified_target,
        created_ancestor_keys,
    })
}

fn assert_absent(target: &VirtualTarget, vfs: &VirtualFs, label: &str) -> io::Result<()> {
    if matches!(
        vfs.entries.get(&target.key),
        Some(VirtualEntry::Origin(_) | VirtualEntry::Present(_))
    ) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{label} already exists"),
        ));
    }
    if vfs.created_dirs.contains(&target.key) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{label} already exists"),
        ));
    }
    for anc in Path::new(&target.key.0).ancestors().skip(1) {
        if anc.as_os_str().is_empty() {
            break;
        }
        let anc_key = VirtualKey(anc.as_os_str().to_os_string());
        if matches!(
            vfs.entries.get(&anc_key),
            Some(VirtualEntry::Origin(_) | VirtualEntry::Present(_))
        ) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a parent component is not a directory",
            ));
        }
    }
    if matches!(vfs.entries.get(&target.key), Some(VirtualEntry::Deleted)) {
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

fn load_source(
    pos: SectionPos,
    resolved: &Path,
    target: &mut VirtualTarget,
    ctx: &mut PlanCtx<'_>,
) -> io::Result<VirtualKey> {
    match ctx.vfs.entries.get(&target.key) {
        Some(VirtualEntry::Origin(_) | VirtualEntry::Present(_)) => {
            return Ok(target.key.clone());
        }
        Some(VirtualEntry::Deleted) => {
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
            Some(VirtualEntry::Origin(_) | VirtualEntry::Present(_)) => Ok(existing_key),
            Some(VirtualEntry::Deleted) => Err(io::Error::new(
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
    let live = LiveFile {
        verified_target,
        parent_id: parent_id_opt.expect("from_opened sets parent_id"),
        file_id,
        pinned_handle: Some(file),
        raw: Owned::new(raw, Owner::new(raw_lease)),
    };
    ctx.vfs.opened_ids.insert(file_id, target.key.clone());
    ctx.vfs.origins.insert(target.key.clone(), live);
    ctx.vfs
        .entries
        .insert(target.key.clone(), VirtualEntry::Origin(target.key.clone()));
    Ok(target.key.clone())
}

fn resolve_all_sections(
    parsed: &ParsedPatch<'_>,
    launch: &LaunchContext,
    lease: &mut Lease,
    memory_limit: usize,
) -> Result<Vec<ResolvedSection>, PatchError> {
    let mut retained = lease.bytes();
    let count = parsed.sections.len();
    let vec_bytes = count
        .checked_mul(std::mem::size_of::<ResolvedSection>())
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let peak = retained
        .checked_add(vec_bytes)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    let mut out = Vec::new();
    out.try_reserve_exact(count)
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    retained = retained
        .checked_add(
            out.capacity()
                .checked_mul(std::mem::size_of::<ResolvedSection>())
                .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?,
        )
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if retained > lease.bytes() && !lease.try_resize(retained) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    lease.shrink_to(retained);

    for (idx, section) in parsed.sections.iter().enumerate() {
        let pos = SectionPos {
            section: idx + 1,
            line: section.line,
        };
        let (raw_path, raw_move) = match &section.op {
            PatchOp::Add { path, .. } | PatchOp::Delete { path } => (*path, None),
            PatchOp::Update { path, move_to, .. } => (*path, *move_to),
        };
        let path = resolve_one(raw_path, launch, lease, &mut retained, pos, memory_limit).map_err(
            |err| {
                if raw_move.is_some() {
                    err.for_move()
                } else {
                    err
                }
            },
        )?;
        let move_to = match raw_move {
            Some(dest) => Some(
                resolve_one(
                    dest,
                    launch,
                    lease,
                    &mut retained,
                    SectionPos {
                        section: pos.section,
                        line: pos.line + 1,
                    },
                    memory_limit,
                )
                .map_err(PatchError::for_move)?,
            ),
            None => None,
        };
        out.push(ResolvedSection { path, move_to });
    }
    Ok(out)
}

fn bound_resolve_cause(cause: &str, raw: &str, hint: &str) -> String {
    const MAX_CAUSE_BYTES: usize = 256;
    let replaced = cause.replace(raw, hint);
    bound_utf8(&replaced, MAX_CAUSE_BYTES).into_owned()
}

fn resolve_one(
    raw: &str,
    launch: &LaunchContext,
    lease: &mut Lease,
    retained: &mut usize,
    pos: SectionPos,
    memory_limit: usize,
) -> Result<PathBuf, PatchError> {
    let hint = bounded_path_hint(raw);
    let workspace = path_workspace_bytes(raw, launch, 0);
    let peak = retained
        .checked_add(workspace)
        .ok_or_else(|| overload_at(0, Some(pos.section), Some(pos.line), false, memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(overload_at(
            0,
            Some(pos.section),
            Some(pos.line),
            false,
            memory_limit,
        ));
    }
    let resolved = match resolve(raw, launch) {
        Ok(path) => path,
        Err(cause) => {
            let bounded = bound_resolve_cause(&cause, raw, &hint);
            drop(cause);
            lease.shrink_to(*retained);
            return Err(section_error(
                FileError::Validation,
                &bounded,
                0,
                pos,
                &hint,
                false,
            ));
        }
    };
    *retained = retained
        .checked_add(resolved.capacity())
        .ok_or_else(|| overload_at(0, Some(pos.section), Some(pos.line), false, memory_limit))?;
    if *retained > lease.bytes() && !lease.try_resize(*retained) {
        return Err(overload_at(
            0,
            Some(pos.section),
            Some(pos.line),
            false,
            memory_limit,
        ));
    }
    lease.shrink_to(*retained);
    Ok(resolved)
}

pub(super) fn split_parent_and_leaf(path: &Path) -> io::Result<(&Path, &OsStr)> {
    if ends_in_directory(path) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path requires a directory, not a regular file",
        ));
    }
    let leaf = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"))?;
    if leaf == OsStr::new(".") || leaf == OsStr::new("..") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path must end with a file name",
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Ok((parent, leaf))
}

pub(super) fn open_no_follow(path: &Path) -> io::Result<File> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "symbolic links are not allowed",
        ));
    }
    if is_windows_reparse_point(&meta) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "reparse points are not allowed",
        ));
    }
    if meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::IsADirectory,
            "it is a directory",
        ));
    }
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "it is not a regular file",
        ));
    }

    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, SECURITY_ANONYMOUS, SECURITY_SQOS_PRESENT,
        };
        options
            .security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_DISK, GetFileType};
        // SAFETY: `file` owns this live handle. Reject named pipes and consoles before reading.
        if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "it is not a regular file",
            ));
        }
        super::super::write::windows_file_identity(&file)?;
    }
    let handle_meta = file.metadata()?;
    if !handle_meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "it is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if handle_meta.dev() != meta.dev() || handle_meta.ino() != meta.ino() {
            return Err(io::Error::other("the target changed while opening"));
        }
    }
    #[cfg(windows)]
    super::super::write::unchanged_windows_target(&file, path)?;
    single_link(&file)?;
    Ok(file)
}

fn bound_utf8(text: &str, max_bytes: usize) -> std::borrow::Cow<'_, str> {
    if text.len() <= max_bytes {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut end = max_bytes.saturating_sub(3);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}...", &text[..end]))
}

pub(super) fn sanitize_cause(raw: &str) -> String {
    const RECOVERY_MARKER: &str = "; the original file is preserved at ";
    // A backup is a sibling with a generated name. Only bound the explanation.
    if let Some((prefix, recovery)) = raw.split_once(RECOVERY_MARKER) {
        let prefix = bound_utf8(prefix, 256);
        return format!("{prefix}{RECOVERY_MARKER}{recovery}");
    }
    let cause = raw
        .trim_end_matches('.')
        .trim_end_matches("; nothing was changed")
        .trim_end_matches("; the original file was not replaced")
        .trim_end_matches("; the file operation was not dispatched")
        .trim_end_matches("; read it again and retry the edit");
    bound_utf8(cause, 512).into_owned()
}

pub(super) fn section_error(
    make_error: fn(String) -> FileError,
    cause: &str,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
    source_updated: bool,
) -> PatchError {
    let cause = sanitize_cause(cause);
    let message = if path_hint.is_empty() || cause.contains(path_hint) {
        format!("{cause}.")
    } else {
        format!("{cause} ({path_hint}).")
    };
    PatchError::new(
        make_error(message),
        PatchReceipt {
            applied,
            section: Some(pos.section),
            line: Some(pos.line),
            source_updated,
        },
    )
}

fn overload_at(
    applied: usize,
    section: Option<usize>,
    line: Option<usize>,
    source_updated: bool,
    memory_limit: usize,
) -> PatchError {
    PatchError::new(
        FileError::Overload(format!(
            "Server active memory budget ({memory_limit} bytes) is full while applying patch."
        )),
        PatchReceipt {
            applied,
            section,
            line,
            source_updated,
        },
    )
}

pub(super) fn map_source_io_error(
    err: io::Error,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
) -> PatchError {
    let make_error = match err.kind() {
        io::ErrorKind::NotFound => FileError::NotFound,
        io::ErrorKind::OutOfMemory => FileError::Overload,
        _ => FileError::Io,
    };
    section_error(make_error, &err.to_string(), applied, pos, path_hint, false)
}

pub(super) fn map_commit_io_error(
    err: io::Error,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
    source_updated: bool,
) -> PatchError {
    let make_error = match err.kind() {
        io::ErrorKind::OutOfMemory => FileError::Overload,
        _ => FileError::Io,
    };
    section_error(
        make_error,
        &err.to_string(),
        applied,
        pos,
        path_hint,
        source_updated,
    )
}

fn map_apply_error(err: ApplyError, applied: usize, pos: SectionPos) -> PatchError {
    let fail_line = err.line.unwrap_or(pos.line);
    let receipt = PatchReceipt {
        applied,
        section: Some(pos.section),
        line: Some(fail_line),
        source_updated: false,
    };
    let msg = err.message;
    match err.kind {
        ApplyErrorKind::Validation => PatchError::new(FileError::Validation(msg), receipt),
        ApplyErrorKind::EditFailed => PatchError::edit_failed(msg, receipt),
        ApplyErrorKind::Limit => PatchError::new(FileError::Limit(msg), receipt),
        ApplyErrorKind::Overload => PatchError::new(FileError::Overload(msg), receipt),
        ApplyErrorKind::Io => PatchError::new(FileError::Io(msg), receipt),
    }
}
