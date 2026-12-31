//! Parallel deterministic `glob` implementation backed by `WalkParallel`.

use super::types::{
    CANCEL_VISITED_INTERVAL, GlobKind, GlobRequest, GlobResult, LEASE_BATCH_BYTES,
    MAX_GLOB_RESULTS, MAX_GLOB_VISITED,
};
use super::walk::{
    ERROR_SAMPLE_BYTES, WalkTelemetry, WorkerGrant, build_parallel_walker, build_positive_matcher,
    check_cancelled, format_search_entry_path, rel_forward_slash, trim_shown_dir,
    validate_walk_options,
};
use crate::env::LaunchContext;
use crate::files::fs_ops::{FsError, FsErrorKind, map_io_error, resolve_fs_path};
use crate::files::path::{display_path, with_path_workspace};
use crate::lease::Lease;
use ignore::overrides::Override;
use ignore::{DirEntry, Error as IgnoreError, ParallelVisitor, ParallelVisitorBuilder, WalkState};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

struct GlobShared {
    paths: Vec<String>,
    lease: Lease,
    telemetry: WalkTelemetry,
    max_visited_hit: bool,
}

struct GlobContext<'a> {
    walk_root: &'a Path,
    cwd: &'a Path,
    kind: GlobKind,
    follow_symlinks: bool,
    pos_matcher: Option<&'a Override>,
    cancel: Option<&'a CancellationToken>,
    visited: AtomicUsize,
    cancelled: AtomicBool,
    overloaded: AtomicBool,
    shared: Mutex<GlobShared>,
}

struct GlobWorker<'a> {
    ctx: &'a GlobContext<'a>,
    paths: Vec<String>,
    telemetry: WalkTelemetry,
    local_credit: usize,
}

impl GlobWorker<'_> {
    fn charge(&mut self, cost: usize) -> bool {
        if self.local_credit >= cost {
            self.local_credit -= cost;
            return true;
        }
        let need = cost.saturating_sub(self.local_credit);
        let grant = need.max(LEASE_BATCH_BYTES);
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        let ok = shared.lease.try_grow(grant);
        if ok {
            self.local_credit = grant - need;
        }
        ok
    }
}

impl Drop for GlobWorker<'_> {
    fn drop(&mut self) {
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.telemetry.merge(std::mem::take(&mut self.telemetry));
        let mut refund = self.local_credit;
        if shared.paths.is_empty() {
            shared.paths = std::mem::take(&mut self.paths);
        } else if !self.paths.is_empty() {
            let old = shared.paths.capacity();
            let combined = shared.paths.len() + self.paths.len();
            if combined > old {
                if !shared.lease.try_grow(combined * size_of::<String>()) {
                    self.ctx.overloaded.store(true, Ordering::Release);
                    return;
                }
                shared.paths.reserve_exact(self.paths.len());
                refund += old * size_of::<String>();
            }
            shared.paths.append(&mut self.paths);
            refund += self.paths.capacity() * size_of::<String>();
            self.paths = Vec::new();
        }
        let retained = shared.lease.bytes() - refund;
        shared.lease.shrink_to(retained);
    }
}

impl ParallelVisitor for GlobWorker<'_> {
    fn visit(&mut self, result: Result<DirEntry, IgnoreError>) -> WalkState {
        let count = self.ctx.visited.fetch_add(1, Ordering::Relaxed);
        if count.is_multiple_of(CANCEL_VISITED_INTERVAL)
            && self.ctx.cancel.is_some_and(CancellationToken::is_cancelled)
        {
            self.ctx.cancelled.store(true, Ordering::Release);
            return WalkState::Quit;
        }
        if count >= MAX_GLOB_VISITED {
            let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
            shared.max_visited_hit = true;
            return WalkState::Quit;
        }
        let entry = match result {
            Ok(e) => e,
            Err(err) => {
                self.telemetry.record_error(err.to_string());
                return WalkState::Continue;
            }
        };
        if let Some(err) = entry.error() {
            self.telemetry.record_error(err.to_string());
        }
        if entry.depth() == 0 {
            return WalkState::Continue;
        }
        let rel = rel_forward_slash(self.ctx.walk_root, entry.path());
        if rel.is_none() {
            self.telemetry.skipped_non_utf8 += 1;
        }
        let Some(ft) = entry.file_type() else {
            return WalkState::Continue;
        };
        let is_symlink = ft.is_symlink() && !self.ctx.follow_symlinks;
        let is_dir = ft.is_dir();
        let is_file = ft.is_file();
        let is_special = !is_file && !is_dir && !ft.is_symlink();
        if self.ctx.kind != GlobKind::Any {
            if is_symlink {
                self.telemetry.skipped_symlinks += 1;
                return WalkState::Continue;
            }
            if is_special {
                self.telemetry.skipped_non_regular += 1;
                return WalkState::Continue;
            }
        }
        let kind_ok = match self.ctx.kind {
            GlobKind::File => is_file,
            GlobKind::Dir => is_dir,
            GlobKind::Any => true,
        };
        if !kind_ok {
            return WalkState::Continue;
        }
        let Some(rel) = rel else {
            return WalkState::Continue;
        };
        if let Some(matcher) = self.ctx.pos_matcher
            && !matcher.matched(&rel, is_dir).is_whitelist()
        {
            return WalkState::Continue;
        }
        let emitted = format_search_entry_path(self.ctx.cwd, entry.path());
        let old = self.paths.capacity();
        let grow = self.paths.len() == old;
        let next = if grow { (old * 2).max(4) } else { 0 };
        if !self.charge(emitted.capacity() + next * size_of::<String>()) {
            self.ctx.overloaded.store(true, Ordering::Release);
            return WalkState::Quit;
        }
        if grow {
            self.paths.reserve_exact(next - old);
            self.local_credit += old * size_of::<String>();
        }
        self.paths.push(emitted);
        WalkState::Continue
    }
}

struct GlobBuilder<'a> {
    ctx: &'a GlobContext<'a>,
}

impl<'s> ParallelVisitorBuilder<'s> for GlobBuilder<'s> {
    fn build(&mut self) -> Box<dyn ParallelVisitor + 's> {
        Box::new(GlobWorker {
            ctx: self.ctx,
            paths: Vec::new(),
            telemetry: WalkTelemetry::default(),
            local_credit: 0,
        })
    }
}

pub(super) fn finish_paths(
    paths: &mut Vec<String>,
    limit: usize,
    incomplete: bool,
) -> Option<&'static str> {
    paths.sort_unstable();
    let over_limit = paths.len() > limit;
    paths.truncate(limit);
    // Only a complete walk guarantees the same first N paths on every run.
    if incomplete {
        Some("max_visited")
    } else {
        over_limit.then_some("max_results")
    }
}

pub(crate) fn glob(
    req: &GlobRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(GlobResult, Lease), FsError> {
    check_cancelled(cancel, "while listing files")?;
    validate_walk_options(&req.walk)?;
    if req.max_results == 0 || req.max_results > MAX_GLOB_RESULTS {
        return Err(FsError::validation(format!(
            "maxResults must be between 1 and {MAX_GLOB_RESULTS}."
        )));
    }
    if req.kind == GlobKind::Dir && (!req.walk.types.is_empty() || !req.walk.types_not.is_empty()) {
        return Err(FsError::validation(
            "types and typesNot filters cannot be used with kind \"dir\".",
        ));
    }

    let root_raw = req.path.as_deref().unwrap_or(".");
    let pool_limit = launch.memory().limit();
    let prepared = with_path_workspace(root_raw, launch, 0, |workspace| {
        let resolved = resolve_fs_path(root_raw, launch)?;
        let shown = trim_shown_dir(display_path(&resolved));
        if !workspace.try_resize(resolved.capacity() + shown.capacity()) {
            return Err(FsError::overload(pool_limit, "while listing files"));
        }
        // The walk root stays with prepared.owner. Only its display string leaves with the result.
        let lease = workspace.split_off(shown.capacity());
        Ok((lease, resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (mut initial_lease, root, shown_root) = prepared.value?;

    let meta = std::fs::metadata(&root).map_err(|err| map_io_error("list", &shown_root, err))?;
    if !meta.is_dir() {
        return Err(FsError::new(
            FsErrorKind::NotDir,
            format!("Cannot list {shown_root}: not a directory."),
        ));
    }

    let mut pos_globs = Vec::new();
    if let Some(pats) = req.pattern.as_deref() {
        for pat in pats {
            if pat.starts_with('!') {
                return Err(FsError::validation(format!(
                    "glob pattern {pat:?} must not start with '!'; use exclude for negations."
                )));
            }
            if !pat.is_empty() {
                pos_globs.push(pat.clone());
            }
        }
    }
    // Apply positive globs via pos_matcher rather than WalkBuilder::overrides because
    // ignore crate overrides take precedence over .gitignore and hidden filters.
    let pos_matcher = build_positive_matcher(&root, &pos_globs)?;

    let grant = WorkerGrant::acquire();
    if !initial_lease.try_grow((grant.count() + 1) * ERROR_SAMPLE_BYTES) {
        return Err(FsError::overload(pool_limit, "while listing files"));
    }

    let walker = build_parallel_walker(
        &root,
        &req.walk,
        grant.count(),
        &pos_globs,
        req.kind == GlobKind::File,
    )?;

    let ctx = GlobContext {
        walk_root: &root,
        cwd: &launch.cwd,
        kind: req.kind,
        follow_symlinks: req.walk.follow_symlinks,
        pos_matcher: pos_matcher.as_ref(),
        cancel,
        visited: AtomicUsize::new(0),
        cancelled: AtomicBool::new(false),
        overloaded: AtomicBool::new(false),
        shared: Mutex::new(GlobShared {
            paths: Vec::new(),
            lease: initial_lease,
            telemetry: WalkTelemetry::default(),
            max_visited_hit: false,
        }),
    };
    let mut builder = GlobBuilder { ctx: &ctx };
    walker.visit(&mut builder);

    if ctx.cancelled.load(Ordering::Acquire) {
        return Err(FsError::cancelled("while listing files"));
    }
    if ctx.overloaded.load(Ordering::Acquire) {
        return Err(FsError::overload(pool_limit, "while listing files"));
    }

    let GlobShared {
        mut paths,
        mut lease,
        telemetry,
        max_visited_hit,
    } = ctx.shared.into_inner().unwrap_or_else(|e| e.into_inner());

    let truncated_reason = finish_paths(&mut paths, req.max_results, max_visited_hit);
    let truncated = truncated_reason.is_some();
    let retained = shown_root.capacity()
        + paths.capacity() * size_of::<String>()
        + paths.iter().map(String::capacity).sum::<usize>()
        + telemetry.error_bytes();
    lease.shrink_to(retained);

    Ok((
        GlobResult {
            root: shown_root,
            paths,
            truncated,
            truncated_reason,
            walk_errors: telemetry.walk_errors,
            skipped_non_utf8: telemetry.skipped_non_utf8,
            skipped_symlinks: telemetry.skipped_symlinks,
            skipped_non_regular: telemetry.skipped_non_regular,
            errors: telemetry.errors,
        },
        lease,
    ))
}
