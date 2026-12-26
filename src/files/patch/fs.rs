//! Phase-2 ordered disk commit engine for pre-planned Codex patches.

use super::super::FileError;
use super::super::path::{
    FileId, append_path, canonical_target, dir_identity, native_path_bytes, target_memory_error,
};
use super::super::write::{
    EditSource, ExpectedTarget, Staged, file_identity, preserve_new_defaults, publish,
    rename_no_replace, revalidate_named_parent, save_target_id, verify_raw_content,
};
use super::plan::{
    CommitPlan, DestAnchor, LiveFile, PatchData, PatchError, PatchOutcome, PatchReceipt,
    PlannedStep, SectionPos, acquire_extra_path_lease, build_plan, empty_receipt,
    is_windows_reparse_point, map_commit_io_error, open_no_follow, path_hint, prepare,
    split_parent_and_leaf, tail_matches_policy, with_path_lease,
};
use crate::env::LaunchContext;
use crate::lease::{BytePool, Owned, Owner};
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

#[cfg(test)]
type PathHook = Box<dyn Fn(usize, &Path) + Send + Sync>;
#[cfg(test)]
type MoveHook = Box<dyn Fn(usize, &Path, &Path) + Send + Sync>;
#[cfg(test)]
type RenameHook = Box<dyn Fn(usize, &Path, &Path) -> Option<io::Result<()>> + Send + Sync>;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct TestHooks {
    pub(crate) before_open: Option<PathHook>,
    pub(crate) before_commit: Option<PathHook>,
    pub(crate) before_move_recheck: Option<MoveHook>,
    pub(crate) rename_override: Option<RenameHook>,
    pub(crate) policy_override: Option<DirPolicy>,
}

#[cfg(not(test))]
struct TestHooks;

pub(super) fn execute_patch(
    patch: &str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
) -> Owned<PatchOutcome> {
    execute_patch_inner(patch, encoding_label, launch, cancel, work_limit, None)
}

#[cfg(test)]
pub(super) fn execute_patch_for_test(
    patch: &str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    hooks: Option<&TestHooks>,
) -> Owned<PatchOutcome> {
    execute_patch_inner(patch, encoding_label, launch, cancel, work_limit, hooks)
}

fn execute_patch_inner(
    patch: &str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    hooks: Option<&TestHooks>,
) -> Owned<PatchOutcome> {
    let pool = launch.memory();
    let (prepared, mut work_lease, mut reserve) =
        match prepare(patch, encoding_label, launch, cancel) {
            Ok(parts) => parts,
            Err((err, reserve)) => {
                return Owned::new(
                    PatchOutcome {
                        result: Err(err),
                        reserve,
                    },
                    Default::default(),
                );
            }
        };

    let _guard = super::super::lock();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        drop(prepared);
        drop(work_lease);
        return Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Cancelled("Cancelled before applying patch.".into()),
                    empty_receipt(),
                )),
                reserve,
            },
            Default::default(),
        );
    }

    #[cfg(test)]
    let before_open = hooks.and_then(|h| h.before_open.as_deref());
    #[cfg(test)]
    let policy_override = hooks.and_then(|h| h.policy_override);
    let plan = match build_plan(
        prepared,
        cancel,
        work_limit,
        pool,
        &mut work_lease,
        #[cfg(test)]
        before_open,
        #[cfg(test)]
        policy_override,
    ) {
        Ok(plan) => plan,
        Err(err) => {
            drop(work_lease);
            return Owned::new(
                PatchOutcome {
                    result: Err(err),
                    reserve,
                },
                Default::default(),
            );
        }
    };

    let CommitPlan {
        origins: mut live,
        steps,
        commit_lease,
    } = plan;
    let commit_pool = BytePool::new(commit_lease.bytes().max(1));
    let mut ctx = CommitCtx {
        live: &mut live,
        applied: 0,
        pool: &commit_pool,
        memory_limit: pool.limit(),
        hooks,
    };
    let mut added = 0usize;
    let mut updated = 0usize;
    let mut deleted = 0usize;
    let mut moved = 0usize;
    let mut failure = None;

    let mut iter = steps.into_iter();
    while let Some(step) = iter.next() {
        let pos = step_pos(&step);
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            failure = Some(PatchError::new(
                FileError::Cancelled("Cancelled before section.".into()),
                PatchReceipt {
                    applied: ctx.applied,
                    section: Some(pos.section),
                    line: Some(pos.line),
                    source_updated: false,
                },
            ));
            break;
        }
        let rest = iter.as_slice();
        let outcome = match step {
            PlannedStep::Add {
                pos,
                key,
                resolved,
                anchor,
                bytes,
                ..
            } => {
                let keep_live = has_later_consumer(rest, &key);
                commit_add(&mut ctx, pos, key, &resolved, anchor, bytes, keep_live)
                    .map(|()| added += 1)
            }
            PlannedStep::Update {
                pos,
                key,
                resolved,
                bytes,
            } => {
                let keep_live = has_later_consumer(rest, &key);
                commit_update(&mut ctx, pos, key, &resolved, bytes, keep_live)
                    .map(|()| updated += 1)
            }
            PlannedStep::Delete { pos, key, resolved } => {
                commit_delete(&mut ctx, pos, key, &resolved).map(|()| deleted += 1)
            }
            PlannedStep::Move {
                pos,
                src_key,
                src_resolved,
                dest_key,
                dest_resolved,
                dest_anchor,
                updated_bytes,
                ..
            } => {
                let keep_dest = has_later_consumer(rest, &dest_key);
                commit_move(
                    &mut ctx,
                    MoveCommit {
                        pos,
                        src_key,
                        src_resolved,
                        dest_key,
                        dest_resolved,
                        dest_anchor,
                        updated_bytes,
                        keep_dest,
                    },
                )
                .map_err(PatchError::for_move)
                .map(|()| moved += 1)
            }
        };
        match outcome {
            Ok(()) => ctx.applied += 1,
            Err(err) => {
                failure = Some(err);
                break;
            }
        }
    }

    let applied = ctx.applied;
    drop(iter);
    drop(live);
    debug_assert_eq!(commit_pool.used(), 0);
    drop(commit_lease);

    let result = match failure {
        Some(err) => {
            // Long Windows recovery paths can outgrow the fixed receipt budget.
            // Keep part of the existing target workspace for formatting and delivery.
            let peak = err.message().len().saturating_mul(4).saturating_add(1024);
            if peak > reserve.bytes() {
                work_lease.shrink_to(peak);
                reserve = work_lease;
            }
            Err(err)
        }
        None => Ok(PatchData {
            applied,
            added,
            updated,
            deleted,
            moved,
        }),
    };
    Owned::new(PatchOutcome { result, reserve }, Default::default())
}

fn step_pos(step: &PlannedStep) -> SectionPos {
    match step {
        PlannedStep::Add { pos, .. }
        | PlannedStep::Update { pos, .. }
        | PlannedStep::Delete { pos, .. }
        | PlannedStep::Move { pos, .. } => *pos,
    }
}

fn has_later_consumer(rest: &[PlannedStep], key: &super::plan::VirtualKey) -> bool {
    rest.iter().any(|step| match step {
        PlannedStep::Update { key: k, .. } | PlannedStep::Delete { key: k, .. } => k == key,
        PlannedStep::Move { src_key, .. } => src_key == key,
        PlannedStep::Add { .. } => false,
    })
}

struct CommitCtx<'a> {
    live: &'a mut HashMap<super::plan::VirtualKey, LiveFile>,
    applied: usize,
    pool: &'a Arc<BytePool>,
    memory_limit: usize,
    hooks: Option<&'a TestHooks>,
}

struct MoveCommit {
    pos: SectionPos,
    src_key: super::plan::VirtualKey,
    src_resolved: std::path::PathBuf,
    dest_key: super::plan::VirtualKey,
    dest_resolved: std::path::PathBuf,
    dest_anchor: DestAnchor,
    updated_bytes: Option<Owned<Vec<u8>>>,
    keep_dest: bool,
}

fn verify_dest_anchor(anchor: &DestAnchor, pool: &Arc<BytePool>) -> io::Result<()> {
    revalidate_named_parent(
        &anchor.named_ancestor,
        &anchor.canonical_ancestor,
        anchor.ancestor_id,
        pool,
    )
}

fn ensure_real_dir(path: &Path) -> io::Result<()> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() || is_windows_reparse_point(&meta) || !meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a parent component is not a directory",
        ));
    }
    Ok(())
}

/// Verifies the Phase-1 destination ancestor anchor before creating any missing tail directories
/// directly beneath the canonical ancestor, then returns the verified canonical destination parent.
fn resolve_and_verify_dest_parent(
    dest_resolved: &Path,
    dest_parent: &Path,
    anchor: &DestAnchor,
    pool: &Arc<BytePool>,
) -> io::Result<(Owned<PathBuf>, FileId)> {
    verify_dest_anchor(anchor, pool)?;
    if anchor.missing_tail.as_os_str().is_empty() {
        let verified_parent = canonical_target(dest_parent, pool)?;
        if verified_parent.value != anchor.canonical_ancestor {
            return Err(EditSource::changed());
        }
        let parent_id = dir_identity(&verified_parent.value)?;
        if parent_id != anchor.ancestor_id {
            return Err(EditSource::changed());
        }
        return Ok((verified_parent, parent_id));
    }

    let mkdir_bytes = native_path_bytes(dest_resolved).ok_or_else(|| target_memory_error(pool))?;
    let mkdir_lease = pool
        .try_acquire(mkdir_bytes)
        .ok_or_else(|| target_memory_error(pool))?;
    let mut cur = anchor.canonical_ancestor.clone();
    for comp in anchor.missing_tail.components() {
        let std::path::Component::Normal(name) = comp else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a parent component is not a directory",
            ));
        };
        cur.push(name);
        match std::fs::symlink_metadata(&cur) {
            Ok(_) => ensure_real_dir(&cur)?,
            Err(err) if err.kind() == io::ErrorKind::NotFound => match std::fs::create_dir(&cur) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => ensure_real_dir(&cur)?,
                Err(e) => return Err(e),
            },
            Err(err) => return Err(err),
        }
    }
    drop(mkdir_lease);

    verify_dest_anchor(anchor, pool)?;
    let verified_parent = canonical_target(dest_parent, pool)?;
    let Ok(rel) = verified_parent
        .value
        .strip_prefix(&anchor.canonical_ancestor)
    else {
        return Err(EditSource::changed());
    };
    if !tail_matches_policy(rel, &anchor.missing_tail, anchor.policy) {
        return Err(EditSource::changed());
    }
    let parent_id = dir_identity(&verified_parent.value)?;
    Ok((verified_parent, parent_id))
}

fn commit_add(
    ctx: &mut CommitCtx<'_>,
    pos: SectionPos,
    key: super::plan::VirtualKey,
    resolved: &Path,
    anchor: DestAnchor,
    bytes: Owned<Vec<u8>>,
    keep_live: bool,
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let memory_limit = ctx.memory_limit;
    let map_err =
        |err: io::Error| map_commit_io_error(err, ctx.applied, pos, &hint, false, memory_limit);
    let pool = ctx.pool;

    let (parent, leaf) = split_parent_and_leaf(resolved).map_err(map_err)?;
    let (verified_parent, parent_id) =
        resolve_and_verify_dest_parent(resolved, parent, &anchor, pool).map_err(map_err)?;
    let target_path = append_path(&verified_parent.value, Path::new(leaf));
    let verified_target =
        with_path_lease(target_path, verified_parent.owner, pool).map_err(map_err)?;

    match std::fs::symlink_metadata(&verified_target.value) {
        Ok(_) => {
            return Err(map_err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "target path already exists",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_err(err)),
    }

    let mut staged = Staged::new(&verified_parent.value, true).map_err(map_err)?;
    let file_id = {
        let file = staged.file.as_mut().expect("a new staging file is open");
        file.write_all(&bytes.value).map_err(map_err)?;
        preserve_new_defaults(&verified_parent.value, file, pool).map_err(map_err)?;
        file.sync_all().map_err(map_err)?;
        file_identity(file).map_err(map_err)?
    };
    drop(staged.file.take());

    #[cfg(test)]
    if let Some(hook) = ctx.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &verified_target.value);
    }

    verify_dest_anchor(&anchor, pool).map_err(map_err)?;
    revalidate_named_parent(parent, &verified_parent.value, parent_id, pool).map_err(map_err)?;
    match std::fs::symlink_metadata(&verified_target.value) {
        Ok(_) => {
            return Err(map_err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "target path was created before publication",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_err(err)),
    }

    publish(&staged.path, &verified_target.value, false).map_err(map_err)?;
    if keep_live {
        debug_assert!(ctx.live.len() < ctx.live.capacity() || ctx.live.contains_key(&key));
        ctx.live.insert(
            key,
            LiveFile {
                verified_target,
                parent_id,
                file_id,
                pinned_handle: None,
                raw: bytes,
                meta_scratch: 0,
            },
        );
    }
    Ok(())
}

fn commit_update(
    ctx: &mut CommitCtx<'_>,
    pos: SectionPos,
    key: super::plan::VirtualKey,
    resolved: &Path,
    bytes: Owned<Vec<u8>>,
    keep_live: bool,
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let memory_limit = ctx.memory_limit;
    let map_err =
        |err: io::Error| map_commit_io_error(err, ctx.applied, pos, &hint, false, memory_limit);

    let entry = ctx.live.get_mut(&key).expect("update target in live");
    #[cfg(test)]
    if let Some(hook) = ctx.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &entry.verified_target.value);
    }

    let expected = ExpectedTarget {
        path: resolved,
        target: &entry.verified_target.value,
        parent_id: Some(entry.parent_id),
        file_id: entry.file_id,
        raw: &entry.raw.value,
    };
    let saved_id = save_target_id(
        &entry.verified_target.value,
        &bytes.value,
        Some(&expected),
        ctx.pool,
    )
    .map_err(map_err)?;

    if keep_live {
        entry.pinned_handle = None;
        entry.file_id = saved_id;
        entry.raw = bytes;
    } else {
        ctx.live.remove(&key);
    }
    Ok(())
}

fn commit_delete(
    ctx: &mut CommitCtx<'_>,
    pos: SectionPos,
    key: super::plan::VirtualKey,
    resolved: &Path,
) -> Result<(), PatchError> {
    let hint = path_hint(resolved);
    let memory_limit = ctx.memory_limit;
    let map_err =
        |err: io::Error| map_commit_io_error(err, ctx.applied, pos, &hint, false, memory_limit);

    let mut entry = ctx.live.remove(&key).expect("delete target in live");
    #[cfg(test)]
    if let Some(hook) = ctx.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &entry.verified_target.value);
    }

    let (parent, leaf) = split_parent_and_leaf(resolved).map_err(map_err)?;
    let verified_parent = entry
        .verified_target
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    revalidate_named_parent(parent, verified_parent, entry.parent_id, ctx.pool).map_err(map_err)?;
    let requested_target = append_path(verified_parent, Path::new(leaf));
    let mut current = open_no_follow(&requested_target).map_err(map_err)?;
    if file_identity(&current).map_err(map_err)? != entry.file_id {
        return Err(map_err(EditSource::changed()));
    }
    verify_raw_content(&mut current, &entry.raw.value).map_err(map_err)?;
    drop(current);
    drop(entry.pinned_handle.take());
    drop(entry.raw);

    std::fs::remove_file(&requested_target).map_err(map_err)?;
    Ok(())
}

fn commit_move(ctx: &mut CommitCtx<'_>, mv: MoveCommit) -> Result<(), PatchError> {
    let MoveCommit {
        pos,
        src_key,
        src_resolved,
        dest_key,
        dest_resolved,
        dest_anchor,
        updated_bytes,
        keep_dest,
    } = mv;
    let hint_src = path_hint(&src_resolved);
    let dest_pos = SectionPos {
        line: pos.line + 1,
        ..pos
    };
    let hint_dest = path_hint(&dest_resolved);
    let memory_limit = ctx.memory_limit;
    let dest_error = |err, saved| {
        map_commit_io_error(err, ctx.applied, dest_pos, &hint_dest, saved, memory_limit)
    };
    let map_dest = |err| dest_error(err, false);
    let pool = ctx.pool;

    let (src_parent, src_leaf) = split_parent_and_leaf(&src_resolved).map_err(|err| {
        map_commit_io_error(err, ctx.applied, pos, &hint_src, false, memory_limit)
    })?;
    let (dest_parent, dest_leaf) = split_parent_and_leaf(&dest_resolved).map_err(map_dest)?;

    let (verified_dest_parent, dest_parent_id) =
        resolve_and_verify_dest_parent(&dest_resolved, dest_parent, &dest_anchor, pool)
            .map_err(map_dest)?;
    let dest_target_path = append_path(&verified_dest_parent.value, Path::new(dest_leaf));
    let dest_extra_lease = if keep_dest {
        acquire_extra_path_lease(
            dest_target_path.capacity(),
            &verified_dest_parent.owner,
            pool,
        )
        .map_err(map_dest)?
    } else {
        None
    };

    {
        let src_entry = ctx.live.get(&src_key).expect("move source in live");
        if dest_target_path == src_entry.verified_target.value {
            return Err(map_dest(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination resolves to the source file",
            )));
        }
    }
    match std::fs::symlink_metadata(&dest_target_path) {
        Ok(_) => {
            return Err(map_dest(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination already exists",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_dest(err)),
    }

    let mut source_updated = false;
    if let Some(new_bytes) = updated_bytes {
        let entry = ctx.live.get_mut(&src_key).expect("move source in live");
        let expected = ExpectedTarget {
            path: &src_resolved,
            target: &entry.verified_target.value,
            parent_id: Some(entry.parent_id),
            file_id: entry.file_id,
            raw: &entry.raw.value,
        };
        let saved_id = save_target_id(
            &entry.verified_target.value,
            &new_bytes.value,
            Some(&expected),
            pool,
        )
        .map_err(|err| {
            map_commit_io_error(err, ctx.applied, pos, &hint_src, false, memory_limit)
        })?;
        source_updated = true;
        entry.pinned_handle = None;
        entry.file_id = saved_id;
        entry.raw = new_bytes;
    }

    let map_post = |err: io::Error| {
        map_commit_io_error(
            err,
            ctx.applied,
            pos,
            &hint_src,
            source_updated,
            memory_limit,
        )
    };
    let mut entry = ctx.live.remove(&src_key).expect("move source in live");

    #[cfg(test)]
    if let Some(hook) = ctx.hooks.and_then(|h| h.before_move_recheck.as_ref()) {
        hook(pos.section, &entry.verified_target.value, &dest_target_path);
    }

    let verified_src_parent = entry
        .verified_target
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    revalidate_named_parent(src_parent, verified_src_parent, entry.parent_id, pool)
        .map_err(map_post)?;
    let requested_src = append_path(verified_src_parent, Path::new(src_leaf));
    let mut current_src = open_no_follow(&requested_src).map_err(map_post)?;
    if file_identity(&current_src).map_err(map_post)? != entry.file_id {
        return Err(map_post(EditSource::changed()));
    }
    verify_raw_content(&mut current_src, &entry.raw.value).map_err(map_post)?;
    drop(current_src);
    drop(entry.pinned_handle.take());

    let map_dest_post = |err| dest_error(err, source_updated);
    verify_dest_anchor(&dest_anchor, pool).map_err(map_dest_post)?;
    revalidate_named_parent(
        dest_parent,
        &verified_dest_parent.value,
        dest_parent_id,
        pool,
    )
    .map_err(map_dest_post)?;
    match std::fs::symlink_metadata(&dest_target_path) {
        Ok(_) => {
            return Err(map_dest_post(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination appeared before rename",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_dest_post(err)),
    }

    rename_exclusive(pos.section, &requested_src, &dest_target_path, ctx.hooks)
        .map_err(map_post)?;

    if keep_dest {
        let dest_owner = match dest_extra_lease {
            Some(extra) => Owner::new((verified_dest_parent.owner, extra)),
            None => verified_dest_parent.owner,
        };
        let dest_target = Owned::new(dest_target_path, dest_owner);
        debug_assert!(ctx.live.len() < ctx.live.capacity() || ctx.live.contains_key(&dest_key));
        ctx.live.insert(
            dest_key,
            LiveFile {
                verified_target: dest_target,
                parent_id: dest_parent_id,
                file_id: entry.file_id,
                pinned_handle: None,
                raw: entry.raw,
                meta_scratch: 0,
            },
        );
    }
    Ok(())
}

fn rename_exclusive(
    section: usize,
    from: &Path,
    to: &Path,
    hooks: Option<&TestHooks>,
) -> io::Result<()> {
    #[cfg(test)]
    if let Some(result) = hooks
        .and_then(|h| h.rename_override.as_ref())
        .and_then(|hook| hook(section, from, to))
    {
        return result;
    }
    #[cfg(not(test))]
    let _ = (section, hooks);

    rename_no_replace(from, to)
}

#[cfg(test)]
pub(crate) fn supports_exclusive_rename(dir: &Path) -> bool {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let src = dir.join(format!(".fx-rename-probe-src-{pid}-{id}"));
        let dst = dir.join(format!(".fx-rename-probe-dst-{pid}-{id}"));
        let Ok(_file) = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&src)
        else {
            return true;
        };
        let c_src = CString::new(src.as_os_str().as_bytes()).expect("probe src path");
        let c_dst = CString::new(dst.as_os_str().as_bytes()).expect("probe dst path");
        // SAFETY: both C strings are NUL-terminated; RENAME_NOREPLACE probes kernel/seccomp support.
        let moved = unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD,
                c_src.as_ptr(),
                libc::AT_FDCWD,
                c_dst.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        let err = (moved != 0).then(io::Error::last_os_error);
        let _ = std::fs::remove_file(&src);
        let _ = std::fs::remove_file(&dst);
        !matches!(
            err.and_then(|e| e.raw_os_error()),
            Some(libc::ENOSYS | libc::EINVAL | libc::ENOTSUP)
        )
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        let _ = dir;
        true
    }
}
#[cfg(test)]
use super::plan::DirPolicy;
