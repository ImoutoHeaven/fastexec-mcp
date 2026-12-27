//! `.gitignore`-aware file listing (`glob`) and `regex-automata` content search (`grep`).

use super::encoding::{self, DecodeError};
use super::fs_ops::{FsError, FsErrorKind, map_io_error, resolve_fs_path};
use super::path::{display_path, open_regular, with_path_workspace};
use crate::env::LaunchContext;
use crate::lease::{Lease, Owned, Owner};
use ignore::WalkBuilder;
use ignore::overrides::{Override, OverrideBuilder};
use regex_automata::meta::Regex;
use regex_automata::util::syntax;
use serde::Serialize;
use std::io::{self, Read};
use std::path::Path;
use tokio_util::sync::CancellationToken;

pub(crate) const MAX_DEPTH_LIMIT: usize = 64;
pub(crate) const DEFAULT_GLOB_MAX_RESULTS: usize = 2_000;
pub(crate) const MAX_GLOB_RESULTS: usize = 20_000;
pub(crate) const MAX_GLOB_VISITED: usize = 200_000;
pub(crate) const DEFAULT_GREP_MAX_MATCHES: usize = 500;
pub(crate) const MAX_GREP_MATCHES: usize = 10_000;
pub(crate) const DEFAULT_GREP_MAX_FILE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_GREP_FILE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_GREP_CONTEXT: usize = 10;
pub(crate) const MAX_SCAN_BYTES: u64 = 256 * 1024 * 1024;
pub(crate) const MAX_LINE_BYTES: usize = 4096;
const BINARY_SNIFF_BYTES: usize = 8 * 1024;
const READ_CHUNK_BYTES: usize = 64 * 1024;
const CANCEL_VISITED_INTERVAL: usize = 256;
const MAX_REGEX_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct WalkOptions {
    pub(crate) gitignore: bool,
    pub(crate) hidden: bool,
    pub(crate) follow_symlinks: bool,
    pub(crate) max_depth: Option<usize>,
    pub(crate) include: Vec<String>,
    pub(crate) exclude: Vec<String>,
}

impl Default for WalkOptions {
    fn default() -> Self {
        Self {
            gitignore: true,
            hidden: false,
            follow_symlinks: false,
            max_depth: None,
            include: Vec::new(),
            exclude: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GlobKind {
    File,
    Dir,
    Any,
}

impl GlobKind {
    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, FsError> {
        match raw.unwrap_or("file") {
            "file" => Ok(Self::File),
            "dir" => Ok(Self::Dir),
            "any" => Ok(Self::Any),
            other => Err(FsError::validation(format!(
                "Invalid kind {other:?}; expected \"file\", \"dir\", or \"any\"."
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct GlobRequest {
    pub(crate) pattern: Option<String>,
    pub(crate) root: Option<String>,
    pub(crate) kind: GlobKind,
    pub(crate) max_results: usize,
    pub(crate) walk: WalkOptions,
}

impl Default for GlobRequest {
    fn default() -> Self {
        Self {
            pattern: None,
            root: None,
            kind: GlobKind::File,
            max_results: DEFAULT_GLOB_MAX_RESULTS,
            walk: WalkOptions::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct GlobResult {
    pub(crate) root: String,
    pub(crate) paths: Vec<String>,
    pub(crate) truncated: bool,
}

#[derive(Debug, Clone)]
pub(crate) struct GrepRequest {
    pub(crate) pattern: String,
    pub(crate) fixed_strings: bool,
    pub(crate) case_insensitive: bool,
    pub(crate) path: Option<String>,
    pub(crate) walk: WalkOptions,
    pub(crate) encoding: Option<String>,
    pub(crate) context: usize,
    pub(crate) max_matches: usize,
    pub(crate) max_file_bytes: usize,
}

impl GrepRequest {
    pub(crate) fn new(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            fixed_strings: false,
            case_insensitive: false,
            path: None,
            walk: WalkOptions::default(),
            encoding: None,
            context: 0,
            max_matches: DEFAULT_GREP_MAX_MATCHES,
            max_file_bytes: DEFAULT_GREP_MAX_FILE_BYTES,
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrepMatch {
    pub(crate) path: String,
    pub(crate) line: usize,
    pub(crate) column: usize,
    pub(crate) text: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) before: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) after: Vec<String>,
    #[serde(skip_serializing_if = "is_false")]
    pub(crate) line_truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrepResult {
    pub(crate) matches: Vec<GrepMatch>,
    pub(crate) files_matched: usize,
    pub(crate) files_scanned: usize,
    pub(crate) truncated: bool,
    pub(crate) skipped_binary: usize,
    pub(crate) skipped_large: usize,
    pub(crate) skipped_encoding: usize,
}

fn check_cancelled(cancel: Option<&CancellationToken>, context: &str) -> Result<(), FsError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(FsError::cancelled(context));
    }
    Ok(())
}

fn validate_walk_options(opts: &WalkOptions) -> Result<(), FsError> {
    if let Some(depth) = opts.max_depth
        && (depth == 0 || depth > MAX_DEPTH_LIMIT)
    {
        return Err(FsError::validation(format!(
            "maxDepth must be between 1 and {MAX_DEPTH_LIMIT}."
        )));
    }
    for pat in &opts.include {
        if pat.starts_with('!') {
            return Err(FsError::validation(format!(
                "include pattern {pat:?} must not start with '!'; use exclude for negations."
            )));
        }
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

fn build_overrides(
    root: &Path,
    include: &[String],
    exclude: &[String],
) -> Result<Override, FsError> {
    let mut builder = OverrideBuilder::new(root);
    for pat in include {
        builder
            .add(pat)
            .map_err(|err| FsError::validation(format!("Invalid include glob {pat:?}: {err}")))?;
    }
    for pat in exclude {
        builder
            .add(&format!("!{pat}"))
            .map_err(|err| FsError::validation(format!("Invalid exclude glob {pat:?}: {err}")))?;
    }
    builder
        .build()
        .map_err(|err| FsError::validation(format!("Invalid glob overrides: {err}")))
}

fn build_walker(root: &Path, opts: &WalkOptions) -> Result<ignore::Walk, FsError> {
    let overrides = build_overrides(root, &opts.include, &opts.exclude)?;
    let allow_dot_git = opts.hidden && !opts.gitignore;
    let mut builder = WalkBuilder::new(root);
    builder
        .hidden(!opts.hidden)
        // WalkBuilder defaults to require_git(true): .gitignore applies in git repos, .ignore everywhere (rg parity).
        .git_ignore(opts.gitignore)
        .git_global(opts.gitignore)
        .git_exclude(opts.gitignore)
        .ignore(opts.gitignore)
        .follow_links(opts.follow_symlinks)
        .overrides(overrides)
        .sort_by_file_name(|a, b| a.cmp(b))
        .filter_entry(move |entry| {
            entry.depth() == 0 || allow_dot_git || entry.file_name() != ".git"
        });
    if let Some(depth) = opts.max_depth {
        builder.max_depth(Some(depth));
    }
    // shortcut: single-threaded deterministic ignore::Walk inside spawn_blocking (one IO permit
    // per call); upgrade to bounded parallel WalkParallel only if multi-hundred-MB monorepo grep
    // latency becomes a measured bottleneck.
    Ok(builder.build())
}

fn rel_forward_slash(root: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    if rel.as_os_str().is_empty() {
        return None;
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

pub(crate) fn glob(
    req: &GlobRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<Owned<GlobResult>, FsError> {
    check_cancelled(cancel, "while listing files")?;
    validate_walk_options(&req.walk)?;
    if req.max_results == 0 || req.max_results > MAX_GLOB_RESULTS {
        return Err(FsError::validation(format!(
            "maxResults must be between 1 and {MAX_GLOB_RESULTS}."
        )));
    }

    let root_raw = req.root.as_deref().unwrap_or(".");
    let prepared = with_path_workspace(root_raw, launch, 0, |_| {
        let resolved = resolve_fs_path(root_raw, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (root, shown_root) = prepared.value?;

    let meta = std::fs::metadata(&root).map_err(|err| map_io_error("list", &shown_root, err))?;
    if !meta.is_dir() {
        return Err(FsError::new(
            FsErrorKind::NotDir,
            format!("Cannot list {shown_root}: not a directory."),
        ));
    }

    let matcher = match req.pattern.as_deref() {
        None | Some("**/*") | Some("") => None,
        Some(pat) => {
            if pat.starts_with('!') {
                return Err(FsError::validation(format!(
                    "glob pattern {pat:?} must not start with '!'; use exclude for negations."
                )));
            }
            let mut ob = OverrideBuilder::new(&root);
            ob.add(pat).map_err(|err| {
                FsError::validation(format!("Invalid glob pattern {pat:?}: {err}"))
            })?;
            Some(ob.build().map_err(|err| {
                FsError::validation(format!("Invalid glob pattern {pat:?}: {err}"))
            })?)
        }
    };

    let walker = build_walker(&root, &req.walk)?;
    let pool = launch.memory();
    let mut lease = Lease::empty(pool);
    let mut retained = shown_root.capacity();
    if !lease.try_resize(retained) {
        return Err(FsError::overload(pool.limit(), "while listing files"));
    }
    let mut paths = Vec::new();
    let mut visited = 0usize;
    let mut truncated = false;

    for result in walker {
        if visited.is_multiple_of(CANCEL_VISITED_INTERVAL) {
            check_cancelled(cancel, "while listing files")?;
        }
        visited += 1;
        if visited > MAX_GLOB_VISITED {
            truncated = true;
            break;
        }
        let Ok(entry) = result else {
            continue;
        };
        if entry.depth() == 0 {
            continue;
        }
        let Some(ft) = entry.file_type() else {
            continue;
        };
        let is_dir = ft.is_dir();
        let is_file = ft.is_file();
        let kind_ok = match req.kind {
            GlobKind::File => is_file,
            GlobKind::Dir => is_dir,
            GlobKind::Any => true,
        };
        if !kind_ok {
            continue;
        }
        let Some(rel) = rel_forward_slash(&root, entry.path()) else {
            continue;
        };
        if let Some(ref m) = matcher
            && !m.matched(&rel, is_dir).is_whitelist()
        {
            continue;
        }
        if paths.len() >= req.max_results {
            truncated = true;
            break;
        }
        let cost = std::mem::size_of::<String>()
            .saturating_add(rel.capacity())
            .saturating_add(16);
        let next = retained.saturating_add(cost);
        if !lease.try_resize(next) {
            return Err(FsError::overload(pool.limit(), "while listing files"));
        }
        retained = next;
        paths.push(rel);
    }

    paths.sort_unstable();
    lease.shrink_to(retained);
    Ok(Owned::new(
        GlobResult {
            root: shown_root,
            paths,
            truncated,
        },
        Owner::new(lease),
    ))
}

fn escape_regex_literal(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if matches!(
            ch,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn compile_grep_regex(req: &GrepRequest) -> Result<Regex, FsError> {
    if req.pattern.is_empty() {
        return Err(FsError::validation("pattern must not be empty."));
    }
    let source = if req.fixed_strings {
        escape_regex_literal(&req.pattern)
    } else {
        req.pattern.clone()
    };
    let mut config = Regex::config();
    config = config
        .nfa_size_limit(Some(MAX_REGEX_BYTES))
        .dfa_size_limit(Some(MAX_REGEX_BYTES));
    let syn = syntax::Config::new()
        .case_insensitive(req.case_insensitive)
        .multi_line(false);
    Regex::builder()
        .configure(config)
        .syntax(syn)
        .build(&source)
        .map_err(|err| FsError::validation(format!("Invalid regex pattern: {err}")))
}

fn truncate_prefix_utf8(line: &str, max_bytes: usize) -> String {
    if line.len() <= max_bytes {
        return line.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !line.is_char_boundary(end) {
        end -= 1;
    }
    line[..end].to_owned()
}

fn window_match_line(line: &str, start: usize, end: usize, max_bytes: usize) -> (String, bool) {
    if line.len() <= max_bytes {
        return (line.to_owned(), false);
    }
    let center = start.saturating_add(end) / 2;
    let half = max_bytes / 2;
    let mut w_start = center.saturating_sub(half);
    let mut w_end = w_start.saturating_add(max_bytes);
    if w_end > line.len() {
        w_end = line.len();
        w_start = w_end.saturating_sub(max_bytes);
    }
    while w_start < line.len() && !line.is_char_boundary(w_start) {
        w_start += 1;
    }
    while w_end > w_start && !line.is_char_boundary(w_end) {
        w_end -= 1;
    }
    (line[w_start..w_end].to_owned(), true)
}

fn read_regular_bounded(
    file: &mut std::fs::File,
    initial_len: u64,
    max_file_bytes: usize,
    cancel: Option<&CancellationToken>,
    pool: &std::sync::Arc<crate::lease::BytePool>,
    pool_limit: usize,
) -> Result<Option<(Vec<u8>, Lease)>, FsError> {
    if initial_len > max_file_bytes as u64 {
        return Ok(None);
    }
    let initial_cap = (initial_len as usize).min(max_file_bytes).saturating_add(1);
    let mut lease = Lease::empty(pool);
    let mut raw = Vec::new();
    let mut retained = 0usize;
    if encoding::reserve_leased(&mut raw, initial_cap, &mut lease, &mut retained, pool_limit)
        .is_err()
    {
        return Err(FsError::overload(pool_limit, "while searching files"));
    }
    let mut chunk = [0u8; READ_CHUNK_BYTES];
    while raw.len() <= max_file_bytes {
        check_cancelled(cancel, "while searching files")?;
        let want = (max_file_bytes + 1 - raw.len()).min(chunk.len());
        let read = match file.read(&mut chunk[..want]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                return Err(FsError::new(
                    FsErrorKind::Io,
                    format!("Cannot read file during grep: {err}."),
                ));
            }
        };
        encoding::extend_leased(
            &mut raw,
            &chunk[..read],
            &mut lease,
            &mut retained,
            pool_limit,
        )
        .map_err(|_| FsError::overload(pool_limit, "while searching files"))?;
    }
    if raw.len() > max_file_bytes {
        return Ok(None);
    }
    Ok(Some((raw, lease)))
}

struct GrepState<'a> {
    regex: &'a Regex,
    enc: &'static encoding_rs::Encoding,
    req: &'a GrepRequest,
    cancel: Option<&'a CancellationToken>,
    pool: &'a std::sync::Arc<crate::lease::BytePool>,
    lease: Lease,
    retained: usize,
    pool_limit: usize,
    scanned_bytes: u64,
    result: GrepResult,
}

impl GrepState<'_> {
    fn charge(&mut self, bytes: usize) -> Result<(), FsError> {
        let next = self.retained.saturating_add(bytes);
        if !self.lease.try_resize(next) {
            return Err(FsError::overload(self.pool_limit, "while searching files"));
        }
        self.retained = next;
        Ok(())
    }

    fn scan_file(&mut self, abs_path: &Path, display_rel: &str) -> Result<bool, FsError> {
        check_cancelled(self.cancel, "while searching files")?;
        let (mut file, meta) = match open_regular(abs_path) {
            Ok(pair) => pair,
            Err(_) => return Ok(false),
        };
        let Some((raw, raw_lease)) = read_regular_bounded(
            &mut file,
            meta.len(),
            self.req.max_file_bytes,
            self.cancel,
            self.pool,
            self.pool_limit,
        )?
        else {
            self.result.skipped_large += 1;
            return Ok(false);
        };
        let sniff_len = raw.len().min(BINARY_SNIFF_BYTES);
        if raw[..sniff_len].contains(&0) {
            self.result.skipped_binary += 1;
            return Ok(false);
        }
        if self.scanned_bytes.saturating_add(raw.len() as u64) > MAX_SCAN_BYTES {
            self.result.truncated = true;
            return Ok(true);
        }
        self.scanned_bytes = self.scanned_bytes.saturating_add(raw.len() as u64);
        self.result.files_scanned += 1;

        let mut decode_lease = Lease::empty(self.pool);
        let mut decode_retained = 0usize;
        let text = match encoding::decode_strict_leased(
            &raw,
            self.enc,
            &mut decode_lease,
            &mut decode_retained,
            self.pool_limit,
        ) {
            Ok(t) => t,
            Err(DecodeError::Malformed(_)) => {
                self.result.skipped_encoding += 1;
                return Ok(false);
            }
            Err(DecodeError::Overload(limit)) => {
                return Err(FsError::overload(limit, "while decoding file during grep"));
            }
        };
        drop((raw, raw_lease));

        let lines: Vec<&str> = text
            .split('\n')
            .map(|l| l.strip_suffix('\r').unwrap_or(l))
            .collect();
        let line_count = lines.len();
        let mut file_matched = false;
        let mut bytes_since_check = 0usize;

        for (idx, line) in lines.iter().enumerate() {
            bytes_since_check = bytes_since_check.saturating_add(line.len().saturating_add(1));
            if bytes_since_check >= READ_CHUNK_BYTES {
                check_cancelled(self.cancel, "while searching files")?;
                bytes_since_check = 0;
            }
            let Some(m) = self.regex.find(*line) else {
                continue;
            };
            if self.result.matches.len() >= self.req.max_matches {
                self.result.truncated = true;
                if file_matched {
                    self.result.files_matched += 1;
                }
                return Ok(true);
            }
            file_matched = true;
            let column = line[..m.start()].chars().count() + 1;
            let (windowed, line_truncated) =
                window_match_line(line, m.start(), m.end(), MAX_LINE_BYTES);
            let ctx = self.req.context;
            let before = if ctx > 0 {
                let start = idx.saturating_sub(ctx);
                lines[start..idx]
                    .iter()
                    .map(|l| truncate_prefix_utf8(l, MAX_LINE_BYTES))
                    .collect()
            } else {
                Vec::new()
            };
            let after = if ctx > 0 {
                let end = (idx + 1).saturating_add(ctx).min(line_count);
                lines[idx + 1..end]
                    .iter()
                    .map(|l| truncate_prefix_utf8(l, MAX_LINE_BYTES))
                    .collect()
            } else {
                Vec::new()
            };
            let cost = std::mem::size_of::<GrepMatch>()
                .saturating_add(display_rel.len())
                .saturating_add(windowed.capacity())
                .saturating_add(before.iter().map(|s| s.capacity() + 24).sum::<usize>())
                .saturating_add(after.iter().map(|s| s.capacity() + 24).sum::<usize>());
            self.charge(cost)?;
            self.result.matches.push(GrepMatch {
                path: display_rel.to_owned(),
                line: idx + 1,
                column,
                text: windowed,
                before,
                after,
                line_truncated,
            });
        }

        if file_matched {
            self.result.files_matched += 1;
        }
        Ok(false)
    }
}

pub(crate) fn grep(
    req: &GrepRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<Owned<GrepResult>, FsError> {
    check_cancelled(cancel, "while searching files")?;
    validate_walk_options(&req.walk)?;
    if req.context > MAX_GREP_CONTEXT {
        return Err(FsError::validation(format!(
            "context must be between 0 and {MAX_GREP_CONTEXT}."
        )));
    }
    if req.max_matches == 0 || req.max_matches > MAX_GREP_MATCHES {
        return Err(FsError::validation(format!(
            "maxMatches must be between 1 and {MAX_GREP_MATCHES}."
        )));
    }
    if req.max_file_bytes == 0 || req.max_file_bytes > MAX_GREP_FILE_BYTES {
        return Err(FsError::validation(format!(
            "maxFileBytes must be between 1 and {MAX_GREP_FILE_BYTES}."
        )));
    }

    let enc = encoding::resolve_text_encoding(req.encoding.as_deref())
        .map_err(|err| FsError::validation(err.into_message()))?;
    let regex = compile_grep_regex(req)?;

    let raw_target = req.path.as_deref().unwrap_or(".");
    let prepared = with_path_workspace(raw_target, launch, 0, |_| {
        let resolved = resolve_fs_path(raw_target, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (target, shown_target) = prepared.value?;

    let meta =
        std::fs::metadata(&target).map_err(|err| map_io_error("search", &shown_target, err))?;
    let pool = launch.memory();
    let mut state = GrepState {
        regex: &regex,
        enc,
        req,
        cancel,
        pool,
        lease: Lease::empty(pool),
        retained: 0,
        pool_limit: pool.limit(),
        scanned_bytes: 0,
        result: GrepResult {
            matches: Vec::new(),
            files_matched: 0,
            files_scanned: 0,
            truncated: false,
            skipped_binary: 0,
            skipped_large: 0,
            skipped_encoding: 0,
        },
    };

    if !meta.is_dir() {
        if !meta.is_file() {
            return Err(FsError::new(
                FsErrorKind::Io,
                format!("Cannot search {shown_target}: it is not a regular file."),
            ));
        }
        state.scan_file(&target, &shown_target)?;
    } else {
        let walker = build_walker(&target, &req.walk)?;
        for (visited, result) in walker.enumerate() {
            if visited.is_multiple_of(CANCEL_VISITED_INTERVAL) {
                check_cancelled(cancel, "while searching files")?;
            }
            let Ok(entry) = result else {
                continue;
            };
            if entry.depth() == 0 {
                continue;
            }
            let Some(ft) = entry.file_type() else {
                continue;
            };
            if !ft.is_file() {
                continue;
            }
            let Some(rel) = rel_forward_slash(&target, entry.path()) else {
                continue;
            };
            if state.scan_file(entry.path(), &rel)? {
                break;
            }
        }
    }

    let GrepState {
        mut lease,
        retained,
        result,
        ..
    } = state;
    lease.shrink_to(retained);
    Ok(Owned::new(result, Owner::new(lease)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "fastexec-search-{name}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn launch_in(dir: &Path) -> Arc<LaunchContext> {
        Arc::new(LaunchContext::new(dir.to_path_buf(), Vec::new()))
    }

    #[test]
    fn glob_respects_gitignore_hidden_and_exclude_precedence() {
        let dir = temp_dir("glob-ignore");
        let launch = launch_in(&dir);
        fs::create_dir_all(dir.join(".git")).unwrap();
        fs::create_dir_all(dir.join("src/fixtures")).unwrap();
        fs::write(dir.join(".gitignore"), "ignored.rs\n").unwrap();
        fs::write(dir.join(".secret.rs"), "fn s() {}").unwrap();
        fs::write(dir.join("ignored.rs"), "fn i() {}").unwrap();
        fs::write(dir.join("src/lib.rs"), "fn l() {}").unwrap();
        fs::write(dir.join("src/fixtures/f.rs"), "fn f() {}").unwrap();

        let mut req = GlobRequest {
            pattern: Some("**/*.rs".into()),
            ..Default::default()
        };
        let res = glob(&req, &launch, None).unwrap();
        assert_eq!(res.value.paths, vec!["src/fixtures/f.rs", "src/lib.rs"]);

        req.walk.exclude = vec!["**/fixtures/**".into()];
        let res = glob(&req, &launch, None).unwrap();
        assert_eq!(res.value.paths, vec!["src/lib.rs"]);

        req.walk.gitignore = false;
        req.walk.hidden = true;
        let res = glob(&req, &launch, None).unwrap();
        assert_eq!(
            res.value.paths,
            vec![".secret.rs", "ignored.rs", "src/lib.rs"]
        );

        assert_eq!(GlobKind::parse(None).unwrap(), GlobKind::File);
        assert_eq!(GlobKind::parse(Some("dir")).unwrap(), GlobKind::Dir);
        assert_eq!(GlobKind::parse(Some("any")).unwrap(), GlobKind::Any);
        assert_eq!(
            GlobKind::parse(Some("bogus")).unwrap_err().kind,
            FsErrorKind::Validation
        );
        let dir_req = GlobRequest {
            kind: GlobKind::Dir,
            ..Default::default()
        };
        let dir_res = glob(&dir_req, &launch, None).unwrap();
        assert!(dir_res.value.paths.iter().any(|p| p == "src"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn grep_binary_skip_gbk_encoding_context_and_fixed_case() {
        let dir = temp_dir("grep-basic");
        let launch = launch_in(&dir);
        fs::write(dir.join("a.txt"), "before line\nTODO: fix\nafter line\n").unwrap();
        fs::write(dir.join("bin.dat"), b"hello\x00world TODO").unwrap();
        // "中文 TODO" in GBK
        fs::write(
            dir.join("gbk.txt"),
            [0xD6, 0xD0, 0xCE, 0xC4, b' ', b'T', b'O', b'D', b'O'],
        )
        .unwrap();

        let mut req = GrepRequest::new("todo");
        req.case_insensitive = true;
        req.context = 1;
        let res = grep(&req, &launch, None).unwrap();
        assert_eq!(res.value.skipped_binary, 1);
        assert_eq!(res.value.skipped_encoding, 1);
        assert_eq!(res.value.files_matched, 1);
        let m = &res.value.matches[0];
        assert_eq!(m.path, "a.txt");
        assert_eq!(m.line, 2);
        assert_eq!(m.column, 1);
        assert_eq!(m.before, vec!["before line"]);
        assert_eq!(m.after, vec!["after line"]);

        // Explicit GBK encoding reads gbk.txt cleanly.
        let mut gbk_req = GrepRequest::new("TODO");
        gbk_req.path = Some("gbk.txt".into());
        gbk_req.encoding = Some("gbk".into());
        let gbk_res = grep(&gbk_req, &launch, None).unwrap();
        assert_eq!(gbk_res.value.matches.len(), 1);
        assert_eq!(gbk_res.value.matches[0].column, 4);

        // fixed_strings matches regex metacharacters literally.
        fs::write(dir.join("meta.txt"), "a.b\naXb\n").unwrap();
        let mut fixed = GrepRequest::new("a.b");
        fixed.path = Some("meta.txt".into());
        fixed.fixed_strings = true;
        let fixed_res = grep(&fixed, &launch, None).unwrap();
        assert_eq!(fixed_res.value.matches.len(), 1);
        assert_eq!(fixed_res.value.matches[0].text, "a.b");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn grep_centers_long_line_window_and_enforces_limits() {
        let dir = temp_dir("grep-limits");
        let launch = launch_in(&dir);
        let long = format!("{}NEEDLE{}", "a".repeat(3000), "b".repeat(3000));
        fs::write(dir.join("min.js"), &long).unwrap();
        fs::write(dir.join("many.txt"), "x\nx\nx\nx\n").unwrap();

        let mut req = GrepRequest::new("NEEDLE");
        req.path = Some("min.js".into());
        let res = grep(&req, &launch, None).unwrap();
        assert_eq!(res.value.matches.len(), 1);
        let m = &res.value.matches[0];
        assert!(m.line_truncated);
        assert!(m.text.len() <= MAX_LINE_BYTES);
        assert!(m.text.contains("NEEDLE"));
        assert_eq!(m.column, 3001);

        let mut capped = GrepRequest::new("x");
        capped.path = Some("many.txt".into());
        capped.max_matches = 2;
        let capped_res = grep(&capped, &launch, None).unwrap();
        assert!(capped_res.value.truncated);
        assert_eq!(capped_res.value.matches.len(), 2);

        let mut small_limit = GrepRequest::new("NEEDLE");
        small_limit.path = Some("min.js".into());
        small_limit.max_file_bytes = 100;
        let large_res = grep(&small_limit, &launch, None).unwrap();
        assert_eq!(large_res.value.skipped_large, 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn grep_leases_raw_buffer_against_byte_pool() {
        let dir = temp_dir("grep-pool");
        fs::write(dir.join("big.txt"), "needle\n".repeat(512)).unwrap();
        let tiny = LaunchContext::new(dir.clone(), Vec::new())
            .with_memory(crate::lease::BytePool::new(256));
        let req = GrepRequest::new("needle");
        let err = grep(&req, &tiny, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Overload);
        assert_eq!(tiny.memory().used(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validation_and_cancellation() {
        let dir = temp_dir("cancel");
        let launch = launch_in(&dir);
        fs::write(dir.join("a.txt"), "hit\n").unwrap();

        let mut bad_inc = GlobRequest::default();
        bad_inc.walk.include = vec!["!foo".into()];
        assert_eq!(
            glob(&bad_inc, &launch, None).unwrap_err().kind,
            FsErrorKind::Validation
        );

        let mut bad_depth = GlobRequest::default();
        bad_depth.walk.max_depth = Some(0);
        assert_eq!(
            glob(&bad_depth, &launch, None).unwrap_err().kind,
            FsErrorKind::Validation
        );

        let cancel = CancellationToken::new();
        cancel.cancel();
        assert_eq!(
            glob(&GlobRequest::default(), &launch, Some(&cancel))
                .unwrap_err()
                .kind,
            FsErrorKind::Cancelled
        );
        assert_eq!(
            grep(&GrepRequest::new("hit"), &launch, Some(&cancel))
                .unwrap_err()
                .kind,
            FsErrorKind::Cancelled
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_loop_and_fifo_are_safe() {
        use std::os::unix::fs::symlink;
        let dir = temp_dir("unix");
        let launch = launch_in(&dir);
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/ok.txt"), "needle\n").unwrap();
        symlink(dir.join("sub"), dir.join("sub/loop")).unwrap();

        let fifo = dir.join("pipe");
        let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path in our temp directory.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);

        let mut g_req = GlobRequest::default();
        g_req.walk.follow_symlinks = true;
        let g_res = glob(&g_req, &launch, None).unwrap();
        assert!(g_res.value.paths.iter().any(|p| p == "sub/ok.txt"));

        let mut req = GrepRequest::new("needle");
        req.walk.follow_symlinks = true;
        let res = grep(&req, &launch, None).unwrap();
        assert_eq!(res.value.matches.len(), 1);
        assert_eq!(res.value.matches[0].path, "sub/ok.txt");

        let single_fifo = GrepRequest {
            path: Some("pipe".into()),
            ..GrepRequest::new("needle")
        };
        assert_eq!(
            grep(&single_fifo, &launch, None).unwrap_err().kind,
            FsErrorKind::Io
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
