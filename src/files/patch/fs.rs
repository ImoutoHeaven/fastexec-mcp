//! Safe, ordered filesystem execution engine for parsed Codex patches.

use super::super::FileError;
use super::super::path::{
    FileId, bounded_path_hint, canonical_target, dir_identity, display_path, ends_in_directory,
    path_workspace_bytes, reserve_target_workspace, resolve,
};
use super::super::write::{
    EditSource, Staged, create_target_directories, file_identity, preserve_new_defaults, publish,
    rename_no_replace, revalidate_named_parent, single_link, verify_raw_content,
};
use super::apply::{ApplyBudget, ApplyError, ApplyErrorKind, apply_update_blocks};
use super::parse::{ParseError, ParseErrorKind, ParsedPatch, PatchOp, parse_patch};
use crate::env::LaunchContext;
use crate::lease::{BytePool, Lease, Owned};
use serde::Serialize;
use std::ffi::OsStr;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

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

    fn for_move(mut self) -> Self {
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

const DIAGNOSTIC_RESERVE: usize = 4096;
const ADD_STAGE_BUFFER: usize = 8192;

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
}

#[cfg(not(test))]
struct TestHooks;

struct ResolvedSection {
    path: PathBuf,
    move_to: Option<PathBuf>,
}

struct ExecState<'a> {
    applied: usize,
    work_used: usize,
    work_limit: usize,
    pool: &'a Arc<BytePool>,
    lease: &'a mut Lease,
    hooks: Option<&'a TestHooks>,
}

#[derive(Clone, Copy)]
struct SectionPos {
    section: usize,
    line: usize,
}

pub(super) fn execute_patch(
    patch: &str,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
) -> Owned<PatchOutcome> {
    execute_patch_inner(patch, launch, cancel, work_limit, None)
}

#[cfg(test)]
pub(super) fn execute_patch_for_test(
    patch: &str,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    hooks: Option<&TestHooks>,
) -> Owned<PatchOutcome> {
    execute_patch_inner(patch, launch, cancel, work_limit, hooks)
}

fn execute_patch_inner(
    patch: &str,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
    work_limit: usize,
    hooks: Option<&TestHooks>,
) -> Owned<PatchOutcome> {
    let pool = launch.memory();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Cancelled("Cancelled before applying patch.".into()),
                    empty_receipt(),
                )),
                reserve: Lease::empty(pool),
            },
            Default::default(),
        );
    }

    if !launch.patch_enabled() {
        return Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Validation("Patch mode is disabled; set FASTEXEC_PATCH=on.".into()),
                    empty_receipt(),
                )),
                reserve: Lease::empty(pool),
            },
            Default::default(),
        );
    }

    let memory_limit = pool.limit();
    let mut reserve = Lease::empty(pool);
    if !reserve.try_grow(DIAGNOSTIC_RESERVE) {
        return Owned::new(
            PatchOutcome {
                result: Err(PatchError::new(
                    FileError::Overload(format!(
                        "Server active memory budget ({memory_limit} bytes) is full while preparing patch."
                    )),
                    empty_receipt(),
                )),
                reserve,
            },
            Default::default(),
        );
    }

    let mut work_lease = Lease::empty(pool);
    let parsed = match parse_patch(patch, &mut work_lease, memory_limit) {
        Ok(parsed) => parsed,
        Err(err) => {
            drop(work_lease);
            return Owned::new(
                PatchOutcome {
                    result: Err(err.into()),
                    reserve,
                },
                Default::default(),
            );
        }
    };

    let resolved = match resolve_all_sections(&parsed, launch, &mut work_lease, memory_limit) {
        Ok(resolved) => resolved,
        Err(err) => {
            drop(parsed);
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

    let _guard = super::super::lock();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        drop(resolved);
        drop(parsed);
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

    let baseline = work_lease.bytes();
    let mut state = ExecState {
        applied: 0,
        work_used: 0,
        work_limit,
        pool,
        lease: &mut work_lease,
        hooks,
    };
    let mut added = 0usize;
    let mut updated = 0usize;
    let mut deleted = 0usize;
    let mut moved = 0usize;
    let mut failure = None;

    for (idx, (section, paths)) in parsed.sections.iter().zip(&resolved).enumerate() {
        let pos = SectionPos {
            section: idx + 1,
            line: section.line,
        };
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            failure = Some(PatchError::new(
                FileError::Cancelled("Cancelled before section.".into()),
                PatchReceipt {
                    applied: state.applied,
                    section: Some(pos.section),
                    line: Some(pos.line),
                    source_updated: false,
                },
            ));
            break;
        }
        let outcome = match &section.op {
            PatchOp::Add { lines, .. } => {
                execute_add(pos, &paths.path, lines, &mut state).map(|()| added += 1)
            }
            PatchOp::Update {
                move_to: None,
                blocks,
                ..
            } => execute_update(pos, &paths.path, blocks, &mut state).map(|()| updated += 1),
            PatchOp::Delete { .. } => {
                execute_delete(pos, &paths.path, &mut state).map(|()| deleted += 1)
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
                execute_move(pos, &paths.path, dest, blocks, &mut state)
                    .map_err(PatchError::for_move)
                    .map(|()| moved += 1)
            }
        };
        match outcome {
            Ok(()) => {
                state.lease.shrink_to(baseline);
                state.applied += 1;
            }
            Err(err) => {
                failure = Some(err);
                break;
            }
        }
    }

    let applied = state.applied;
    drop(resolved);
    drop(parsed);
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
    if replaced.len() <= MAX_CAUSE_BYTES {
        return replaced;
    }
    let mut end = MAX_CAUSE_BYTES - 3;
    while !replaced.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &replaced[..end])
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

fn reserve_section_workspace(
    path: &Path,
    pos: SectionPos,
    state: &mut ExecState<'_>,
) -> Result<String, PatchError> {
    if let Err(err) = reserve_target_workspace(path, state.lease, state.pool) {
        let fallback = path.to_string_lossy();
        let hint = bounded_path_hint(&fallback);
        return Err(map_source_io_error(err, state.applied, pos, &hint));
    }
    let shown = display_path(path);
    Ok(bounded_path_hint(&shown).into_owned())
}

fn execute_add(
    pos: SectionPos,
    resolved: &Path,
    lines: &[&str],
    state: &mut ExecState<'_>,
) -> Result<(), PatchError> {
    let hint = reserve_section_workspace(resolved, pos, state)?;
    let map_err = |err: io::Error| map_commit_io_error(err, state.applied, pos, &hint, false);

    let (parent, leaf) = split_parent_and_leaf(resolved).map_err(map_err)?;

    match std::fs::symlink_metadata(resolved) {
        Ok(_) => {
            return Err(map_err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "target path already exists",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_err(err)),
    }

    if !state.lease.try_grow(ADD_STAGE_BUFFER) {
        return Err(map_err(target_memory_error_io(state.pool)));
    }

    let verified_parent = match canonical_target(parent, state.pool) {
        Ok(verified) => verified,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            create_target_directories(resolved, state.pool).map_err(map_err)?;
            canonical_target(parent, state.pool).map_err(map_err)?
        }
        Err(err) => return Err(map_err(err)),
    };
    let parent_id = dir_identity(&verified_parent.value).map_err(map_err)?;
    let verified_target = verified_parent.value.join(leaf);
    reserve_target_workspace(&verified_target, state.lease, state.pool).map_err(map_err)?;

    match std::fs::symlink_metadata(&verified_target) {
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
    {
        let file = staged.file.as_mut().expect("a new staging file is open");
        let mut writer = BufWriter::with_capacity(ADD_STAGE_BUFFER, file);
        for item in lines {
            writer.write_all(item.as_bytes()).map_err(map_err)?;
            writer.write_all(b"\n").map_err(map_err)?;
        }
        writer.flush().map_err(map_err)?;
    }
    {
        let file = staged.file.as_ref().expect("a new staging file is open");
        preserve_new_defaults(&verified_parent.value, file, state.pool).map_err(map_err)?;
        file.sync_all().map_err(map_err)?;
    }

    #[cfg(test)]
    if let Some(hook) = state.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &verified_target);
    }

    revalidate_named_parent(parent, &verified_parent.value, parent_id, state.pool)
        .map_err(map_err)?;
    match std::fs::symlink_metadata(&verified_target) {
        Ok(_) => {
            return Err(map_err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "target path was created before publication",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_err(err)),
    }

    drop(staged.file.take());
    publish(&staged.path, &verified_target, false).map_err(map_err)?;
    Ok(())
}

fn execute_update<'a>(
    pos: SectionPos,
    resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'a>],
    state: &mut ExecState<'_>,
) -> Result<(), PatchError> {
    let hint = reserve_section_workspace(resolved, pos, state)?;
    let (source, _) =
        open_patch_source(pos.section, resolved, state.pool, state.lease, state.hooks)
            .map_err(|err| map_source_io_error(err, state.applied, pos, &hint))?;
    let content = source
        .as_utf8()
        .map_err(|err| map_source_io_error(err, state.applied, pos, &hint))?;

    let mut budget = ApplyBudget {
        work_used: &mut state.work_used,
        work_limit: state.work_limit,
        lease: state.lease,
        memory_limit: state.pool.limit(),
    };
    let updated = apply_update_blocks(content, blocks, false, pos.line, &hint, &mut budget)
        .map_err(|err| map_apply_error(err, state.applied, pos))?;

    #[cfg(test)]
    if let Some(hook) = state.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &source.target.value);
    }

    source
        .save_with_id(updated.as_bytes(), state.pool)
        .map_err(|err| map_commit_io_error(err, state.applied, pos, &hint, false))?;
    Ok(())
}

fn execute_delete(
    pos: SectionPos,
    resolved: &Path,
    state: &mut ExecState<'_>,
) -> Result<(), PatchError> {
    let hint = reserve_section_workspace(resolved, pos, state)?;
    let map_source = |err: io::Error| map_source_io_error(err, state.applied, pos, &hint);
    let map_commit = |err: io::Error| map_commit_io_error(err, state.applied, pos, &hint, false);

    let (parent, _) = split_parent_and_leaf(resolved).map_err(map_source)?;
    let (source, parent_id) =
        open_patch_source(pos.section, resolved, state.pool, state.lease, state.hooks)
            .map_err(map_source)?;
    let original_id = file_identity(&source.file).map_err(map_source)?;

    #[cfg(test)]
    if let Some(hook) = state.hooks.and_then(|h| h.before_commit.as_ref()) {
        hook(pos.section, &source.target.value);
    }

    let verified_parent = source
        .target
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    revalidate_named_parent(parent, verified_parent, parent_id, state.pool).map_err(map_commit)?;
    let mut current = open_no_follow(&source.target.value).map_err(map_commit)?;
    if file_identity(&current).map_err(map_commit)? != original_id {
        return Err(map_commit(EditSource::changed()));
    }
    source
        .expected()
        .map_err(map_commit)?
        .verify_content(&mut current)
        .map_err(map_commit)?;
    drop(current);
    let (_, target, file, raw, raw_lease, _) = source.into_parts();
    drop((file, raw, raw_lease));

    std::fs::remove_file(&target.value).map_err(map_commit)?;
    Ok(())
}

fn execute_move<'a>(
    pos: SectionPos,
    src_resolved: &Path,
    dest_resolved: &Path,
    blocks: &[super::parse::UpdateBlock<'a>],
    state: &mut ExecState<'_>,
) -> Result<(), PatchError> {
    let hint_src = reserve_section_workspace(src_resolved, pos, state)?;
    let map_src = |err: io::Error| map_source_io_error(err, state.applied, pos, &hint_src);

    let (src_parent, _) = split_parent_and_leaf(src_resolved).map_err(map_src)?;
    let (source, src_parent_id) = open_patch_source(
        pos.section,
        src_resolved,
        state.pool,
        state.lease,
        state.hooks,
    )
    .map_err(map_src)?;
    let content = source.as_utf8().map_err(map_src)?;

    let updated = if blocks.is_empty() {
        None
    } else {
        let mut budget = ApplyBudget {
            work_used: &mut state.work_used,
            work_limit: state.work_limit,
            lease: state.lease,
            memory_limit: state.pool.limit(),
        };
        Some(
            apply_update_blocks(content, blocks, true, pos.line, &hint_src, &mut budget)
                .map_err(|err| map_apply_error(err, state.applied, pos))?,
        )
    };

    let dest_pos = SectionPos {
        line: pos.line + 1,
        ..pos
    };
    let hint_dest = reserve_section_workspace(dest_resolved, dest_pos, state)?;
    let dest_error =
        |err, saved| map_commit_io_error(err, state.applied, dest_pos, &hint_dest, saved);
    let map_dest = |err| dest_error(err, false);
    let (dest_parent, dest_leaf) = split_parent_and_leaf(dest_resolved).map_err(map_dest)?;

    match std::fs::symlink_metadata(dest_resolved) {
        Ok(_) => {
            return Err(map_dest(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination already exists",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_dest(err)),
    }

    let verified_dest_parent = match canonical_target(dest_parent, state.pool) {
        Ok(parent) => parent,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            create_target_directories(dest_resolved, state.pool).map_err(map_dest)?;
            canonical_target(dest_parent, state.pool).map_err(map_dest)?
        }
        Err(err) => return Err(map_dest(err)),
    };
    let dest_parent_id = dir_identity(&verified_dest_parent.value).map_err(map_dest)?;
    let dest_target = verified_dest_parent.value.join(dest_leaf);

    if dest_target == source.target.value {
        return Err(map_dest(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "move destination resolves to the source file",
        )));
    }
    match std::fs::symlink_metadata(&dest_target) {
        Ok(_) => {
            return Err(map_dest(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination already exists",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_dest(err)),
    }
    reserve_target_workspace(&dest_target, state.lease, state.pool).map_err(map_dest)?;

    let needs_save = updated.as_deref().is_some_and(|text| text != content);
    let mut source_updated = false;
    let expected_id = if needs_save {
        let text = updated.as_deref().expect("updated text present");
        let saved_id = source
            .save_with_id(text.as_bytes(), state.pool)
            .map_err(|err| map_commit_io_error(err, state.applied, pos, &hint_src, false))?;
        source_updated = true;
        saved_id
    } else {
        file_identity(&source.file)
            .map_err(|err| map_commit_io_error(err, state.applied, pos, &hint_src, false))?
    };

    let map_post =
        |err: io::Error| map_commit_io_error(err, state.applied, pos, &hint_src, source_updated);

    #[cfg(test)]
    if let Some(hook) = state.hooks.and_then(|h| h.before_move_recheck.as_ref()) {
        hook(pos.section, &source.target.value, &dest_target);
    }

    let verified_src_parent = source
        .target
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    revalidate_named_parent(src_parent, verified_src_parent, src_parent_id, state.pool)
        .map_err(map_post)?;
    let mut current_src = open_no_follow(&source.target.value).map_err(map_post)?;
    if file_identity(&current_src).map_err(map_post)? != expected_id {
        return Err(map_post(EditSource::changed()));
    }
    let expected_bytes = updated
        .as_deref()
        .map_or(source.raw.as_slice(), str::as_bytes);
    verify_raw_content(&mut current_src, expected_bytes).map_err(map_post)?;
    drop(current_src);
    let (_, src_target, file, raw, raw_lease, _) = source.into_parts();
    drop((file, raw, raw_lease));

    let map_dest_post = |err| dest_error(err, source_updated);
    revalidate_named_parent(
        dest_parent,
        &verified_dest_parent.value,
        dest_parent_id,
        state.pool,
    )
    .map_err(map_dest_post)?;
    match std::fs::symlink_metadata(&dest_target) {
        Ok(_) => {
            return Err(map_dest_post(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "move destination appeared before rename",
            )));
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(map_dest_post(err)),
    }

    rename_exclusive(pos.section, &src_target.value, &dest_target, state.hooks)
        .map_err(map_post)?;
    Ok(())
}

fn open_patch_source(
    section: usize,
    resolved: &Path,
    pool: &Arc<BytePool>,
    lease: &mut Lease,
    hooks: Option<&TestHooks>,
) -> io::Result<(EditSource, FileId)> {
    let (parent, leaf) = split_parent_and_leaf(resolved)?;
    let verified_parent = canonical_target(parent, pool)?;
    let parent_id = dir_identity(&verified_parent.value)?;
    let leaf_path = verified_parent.value.join(leaf);
    let verified_target = Owned::new(leaf_path, verified_parent.owner);

    #[cfg(test)]
    if let Some(hook) = hooks.and_then(|h| h.before_open.as_ref()) {
        hook(section, &verified_target.value);
    }
    #[cfg(not(test))]
    let _ = (section, hooks);

    let file = open_no_follow(&verified_target.value)?;
    let source = EditSource::from_opened(
        resolved.to_path_buf(),
        verified_target,
        parent_id,
        file,
        pool,
    )?;
    if source.raw.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the file contains NUL bytes",
        ));
    }
    let _ = source.as_utf8()?;
    reserve_target_workspace(&source.target.value, lease, pool)?;
    Ok((source, parent_id))
}

fn split_parent_and_leaf(path: &Path) -> io::Result<(&Path, &OsStr)> {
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

fn open_no_follow(path: &Path) -> io::Result<File> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "symbolic links are not allowed",
        ));
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "reparse points are not allowed",
            ));
        }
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

fn target_memory_error_io(pool: &BytePool) -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        format!(
            "Server active memory budget ({} bytes) is full while staging patch section.",
            pool.limit()
        ),
    )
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

fn section_error(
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

fn map_source_io_error(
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

fn map_commit_io_error(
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
        ApplyErrorKind::EditFailed => PatchError::edit_failed(msg, receipt),
        ApplyErrorKind::Limit => PatchError::new(FileError::Limit(msg), receipt),
        ApplyErrorKind::Overload => PatchError::new(FileError::Overload(msg), receipt),
        ApplyErrorKind::Io => PatchError::new(FileError::Io(msg), receipt),
    }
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
        let Ok(_file) = OpenOptions::new().write(true).create_new(true).open(&src) else {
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
