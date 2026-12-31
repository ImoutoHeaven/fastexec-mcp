//! Shared parallel walker, worker budget, prefix pruning, and traversal telemetry.

use super::types::{MAX_DEPTH_LIMIT, MAX_ERROR_BYTES, MAX_ERROR_SAMPLES, WalkOptions};
use crate::files::fs_ops::FsError;
use crate::files::path::display_path;
use ignore::overrides::{Override, OverrideBuilder};
use ignore::types::{Types, TypesBuilder};
use ignore::{WalkBuilder, WalkParallel};
use std::path::{Component, Path};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

pub(super) const ERROR_SAMPLE_BYTES: usize =
    MAX_ERROR_SAMPLES * (size_of::<String>() + MAX_ERROR_BYTES);

static ACTIVE_WALK_WORKERS: AtomicUsize = AtomicUsize::new(0);

fn detected_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

fn global_max_workers() -> usize {
    detected_parallelism().clamp(2, 16)
}

fn call_max_workers() -> usize {
    detected_parallelism().clamp(1, 8)
}

/// RAII worker-slot reservation against the process-wide walker cap. Always grants at least 1
/// worker so callers make progress under heavy concurrency.
pub(super) struct WorkerGrant {
    count: usize,
    claimed: usize,
}

impl WorkerGrant {
    pub(super) fn acquire() -> Self {
        let global = global_max_workers();
        let cap = call_max_workers();
        let mut current = ACTIVE_WALK_WORKERS.load(Ordering::Acquire);
        loop {
            let avail = global.saturating_sub(current);
            if avail == 0 {
                return Self {
                    count: 1,
                    claimed: 0,
                };
            }
            let want = cap.min(avail);
            match ACTIVE_WALK_WORKERS.compare_exchange_weak(
                current,
                current + want,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Self {
                        count: want,
                        claimed: want,
                    };
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub(super) fn count(&self) -> usize {
        self.count
    }
}

impl Drop for WorkerGrant {
    fn drop(&mut self) {
        if self.claimed > 0 {
            ACTIVE_WALK_WORKERS.fetch_sub(self.claimed, Ordering::AcqRel);
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct WalkTelemetry {
    pub(super) walk_errors: usize,
    pub(super) errors: Vec<String>,
    pub(super) skipped_non_utf8: usize,
    pub(super) skipped_symlinks: usize,
    pub(super) skipped_non_regular: usize,
}

impl WalkTelemetry {
    pub(super) fn record_error(&mut self, msg: String) {
        self.walk_errors += 1;
        self.keep_sample(truncate_prefix_utf8(&msg, MAX_ERROR_BYTES));
    }

    fn keep_sample(&mut self, sample: String) {
        let index = self.errors.partition_point(|e| e < &sample);
        if index < MAX_ERROR_SAMPLES {
            if self.errors.len() == MAX_ERROR_SAMPLES {
                self.errors.pop();
            }
            self.errors.insert(index, sample);
        }
    }

    pub(super) fn error_bytes(&self) -> usize {
        self.errors.capacity() * size_of::<String>()
            + self.errors.iter().map(String::capacity).sum::<usize>()
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.walk_errors = self.walk_errors.saturating_add(other.walk_errors);
        self.skipped_non_utf8 = self.skipped_non_utf8.saturating_add(other.skipped_non_utf8);
        self.skipped_symlinks = self.skipped_symlinks.saturating_add(other.skipped_symlinks);
        self.skipped_non_regular = self
            .skipped_non_regular
            .saturating_add(other.skipped_non_regular);
        for sample in other.errors {
            self.keep_sample(sample);
        }
    }
}

pub(super) fn check_cancelled(
    cancel: Option<&CancellationToken>,
    context: &str,
) -> Result<(), FsError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(FsError::cancelled(context));
    }
    Ok(())
}

pub(super) fn truncate_prefix_utf8(line: &str, max_bytes: usize) -> String {
    if line.len() <= max_bytes {
        return line.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !line.is_char_boundary(end) {
        end -= 1;
    }
    line[..end].to_owned()
}

pub(super) fn rel_forward_slash(root: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    if rel.as_os_str().is_empty() {
        return None;
    }
    // Keep the original path for filesystem calls, including symlink-sensitive '..'.
    let mut depth = 0usize;
    for component in rel.components() {
        match component {
            Component::Normal(_) => depth += 1,
            Component::ParentDir => depth = depth.checked_sub(1)?,
            _ => {}
        }
    }
    let text = rel.to_str()?;
    #[cfg(windows)]
    {
        Some(text.replace('\\', "/"))
    }
    #[cfg(not(windows))]
    {
        Some(text.to_owned())
    }
}

pub(super) fn format_search_entry_path(cwd: &Path, entry_path: &Path) -> String {
    match rel_forward_slash(cwd, entry_path) {
        // Keep a literal first component from expanding to the session home on reuse.
        Some(rel) if rel == "~" || rel.starts_with("~/") => format!("./{rel}"),
        Some(rel) => rel,
        None => display_path(entry_path),
    }
}

pub(super) fn trim_shown_dir(mut shown: String) -> String {
    while shown.ends_with('/') {
        if shown.len() == 1 {
            break;
        }
        let bytes = shown.as_bytes();
        if bytes.len() == 3 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            break;
        }
        if shown
            .strip_prefix("//?/Volume{")
            .and_then(|rest| rest.strip_suffix("}/"))
            .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        {
            break;
        }
        shown.pop();
    }
    shown
}

pub(super) fn validate_walk_options(opts: &WalkOptions) -> Result<(), FsError> {
    if let Some(depth) = opts.max_depth
        && (depth == 0 || depth > MAX_DEPTH_LIMIT)
    {
        return Err(FsError::validation(format!(
            "maxDepth must be between 1 and {MAX_DEPTH_LIMIT}."
        )));
    }
    for pat in &opts.exclude {
        if pat.starts_with('!') {
            return Err(FsError::validation(format!(
                "exclude pattern {pat:?} must not start with '!'; exclude patterns are negated automatically."
            )));
        }
    }
    Ok(())
}

pub(super) fn build_types(
    types: &[String],
    types_not: &[String],
) -> Result<Option<Types>, FsError> {
    if types.is_empty() && types_not.is_empty() {
        return Ok(None);
    }
    let mut builder = TypesBuilder::new();
    builder.add_defaults();
    for t in types {
        builder.select(t);
    }
    for t in types_not {
        builder.negate(t);
    }
    builder
        .build()
        .map(Some)
        .map_err(|err| FsError::validation(format!("Invalid file type filter: {err}")))
}

fn rooted_glob(pattern: &str) -> std::borrow::Cow<'_, str> {
    if pattern.starts_with("./") {
        format!("/{}", pattern.trim_start_matches("./")).into()
    } else {
        pattern.into()
    }
}

pub(super) fn build_positive_matcher(
    root: &Path,
    patterns: &[String],
) -> Result<Option<Override>, FsError> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let mut builder = OverrideBuilder::new(root);
    for pat in patterns {
        builder
            .add(&rooted_glob(pat))
            .map_err(|err| FsError::validation(format!("Invalid glob pattern {pat:?}: {err}")))?;
    }
    builder
        .build()
        .map(Some)
        .map_err(|err| FsError::validation(format!("Invalid glob pattern: {err}")))
}

pub(super) fn build_overrides(root: &Path, exclude: &[String]) -> Result<Override, FsError> {
    let mut builder = OverrideBuilder::new(root);
    for pat in exclude {
        builder
            .add(&format!("!{}", rooted_glob(pat)))
            .map_err(|err| FsError::validation(format!("Invalid exclude glob {pat:?}: {err}")))?;
    }
    builder
        .build()
        .map_err(|err| FsError::validation(format!("Invalid glob overrides: {err}")))
}

fn has_glob_meta(seg: &str) -> bool {
    seg.bytes()
        .any(|b| matches!(b, b'*' | b'?' | b'[' | b']' | b'{' | b'}'))
}

/// Extracts root-anchored literal directory prefixes for conservative subtree pruning.
/// Returns `None` if any glob cannot safely prune subdirectories.
pub(super) fn extract_anchored_prefixes(
    globs: &[String],
    drop_file_segment: bool,
) -> Option<Vec<Vec<String>>> {
    if globs.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(globs.len());
    for raw in globs {
        // Rule 1: strip leading `./` repeatedly before checking for `.`/`..` segments.
        let mut p = raw.as_str();
        while let Some(rest) = p.strip_prefix("./") {
            p = rest;
        }
        // Rule 2: disable on escape/Windows separator ambiguity or `.`/`..` segments.
        if raw.contains('\\') || p.split(['/', '\\']).any(|s| s == "." || s == "..") {
            return None;
        }
        // Rule 3: root-anchored iff raw starts with `/` or trimmed p contains `/`.
        let anchored = raw.starts_with('/') || p.trim_end_matches('/').contains('/');
        if !anchored {
            return None;
        }
        // Rule 4: extract leading non-empty, non-wildcard literal directory segments.
        let trailing_slash = p.ends_with('/');
        let stripped = p.trim_start_matches('/');
        let mut prefix = Vec::new();
        let mut saw_wildcard = false;
        for seg in stripped.split('/') {
            if seg.is_empty() {
                continue;
            }
            if has_glob_meta(seg) {
                saw_wildcard = true;
                break;
            }
            prefix.push(seg.to_owned());
        }
        if drop_file_segment && !trailing_slash && !saw_wildcard {
            prefix.pop();
        }
        // Rule 5: disable on case-folding platforms for non-ASCII prefix segments.
        #[cfg(any(windows, target_os = "macos"))]
        if prefix.iter().any(|s| !s.is_ascii()) {
            return None;
        }
        // Rule 6: if any positive glob yields an empty prefix, disable pruning.
        if prefix.is_empty() {
            return None;
        }
        out.push(prefix);
    }
    Some(out)
}

fn seg_eq(a: &str, b: &str) -> bool {
    #[cfg(any(windows, target_os = "macos"))]
    {
        a.eq_ignore_ascii_case(b)
    }
    #[cfg(not(any(windows, target_os = "macos")))]
    {
        a == b
    }
}

fn dir_allowed_by_prefixes(rel: &Path, prefixes: &[Vec<String>]) -> bool {
    let mut comps = Vec::new();
    for c in rel.components() {
        match c {
            Component::Normal(s) => match s.to_str() {
                Some(t) => comps.push(t),
                None => return true,
            },
            _ => return true,
        }
    }
    if comps.is_empty() {
        return true;
    }
    prefixes.iter().any(|p| {
        let min_len = comps.len().min(p.len());
        (0..min_len).all(|i| seg_eq(comps[i], &p[i]))
    })
}

pub(super) fn build_parallel_walker(
    root: &Path,
    opts: &WalkOptions,
    threads: usize,
    pruning_globs: &[String],
    drop_file_segment: bool,
) -> Result<WalkParallel, FsError> {
    let overrides = build_overrides(root, &opts.exclude)?;
    let types = build_types(&opts.types, &opts.types_not)?;
    let prefixes = extract_anchored_prefixes(pruning_globs, drop_file_segment);
    let allow_dot_git = opts.hidden && !opts.gitignore;
    let root_for_filter = root.to_path_buf();

    let mut builder = WalkBuilder::new(root);
    // Anchor ignore resolution to the walked root instead of daemon cwd.
    builder
        .current_dir(root)
        .hidden(!opts.hidden)
        .git_ignore(opts.gitignore)
        .git_global(opts.gitignore)
        .git_exclude(opts.gitignore)
        .ignore(opts.gitignore)
        .follow_links(opts.follow_symlinks)
        .threads(threads.max(1))
        .overrides(overrides)
        .filter_entry(move |entry| {
            if entry.depth() == 0 {
                return true;
            }
            if !allow_dot_git && entry.file_name() == ".git" {
                return false;
            }
            // A type whitelist on WalkBuilder would override its hidden-file check.
            if let Some(types) = &types
                && !entry.file_type().is_some_and(|ft| ft.is_dir())
                && types.matched(entry.path(), false).is_ignore()
            {
                return false;
            }
            if let Some(ref ps) = prefixes
                && entry.file_type().is_some_and(|ft| ft.is_dir())
                && let Ok(rel) = entry.path().strip_prefix(&root_for_filter)
            {
                return dir_allowed_by_prefixes(rel, ps);
            }
            true
        });
    if let Some(depth) = opts.max_depth {
        builder.max_depth(Some(depth));
    }
    Ok(builder.build_parallel())
}
