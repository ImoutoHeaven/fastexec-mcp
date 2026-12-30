//! Shared constants and request/response types for `glob` and `grep`.

use crate::files::fs_ops::FsError;
use serde::Serialize;

pub(crate) const MAX_DEPTH_LIMIT: usize = 64;
pub(crate) const DEFAULT_GLOB_MAX_RESULTS: usize = 2_000;
pub(crate) const MAX_GLOB_RESULTS: usize = 20_000;
pub(crate) const MAX_GLOB_VISITED: usize = 200_000;
pub(crate) const DEFAULT_GREP_MAX_MATCHES: usize = 500;
pub(crate) const MAX_GREP_MATCHES: usize = 10_000;
pub(crate) const MAX_GREP_VISITED: usize = 500_000;
pub(crate) const DEFAULT_GREP_MAX_FILE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_GREP_FILE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_GREP_CONTEXT: usize = 10;
pub(crate) const MAX_GREP_MAX_COUNT: usize = 10_000;
pub(crate) const MAX_SCAN_BYTES: u64 = 256 * 1024 * 1024;
pub(crate) const MAX_LINE_BYTES: usize = 4096;
pub(crate) const MAX_ERROR_SAMPLES: usize = 8;
pub(crate) const MAX_ERROR_BYTES: usize = 256;

pub(super) const INITIAL_SNIFF_BYTES: usize = 8 * 1024;
pub(super) const READ_CHUNK_BYTES: usize = 64 * 1024;
pub(super) const LEASE_BATCH_BYTES: usize = 64 * 1024;
pub(super) const CANCEL_VISITED_INTERVAL: usize = 256;
pub(super) const MAX_REGEX_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct WalkOptions {
    pub(crate) gitignore: bool,
    pub(crate) hidden: bool,
    pub(crate) follow_symlinks: bool,
    pub(crate) max_depth: Option<usize>,
    pub(crate) exclude: Vec<String>,
    pub(crate) types: Vec<String>,
    pub(crate) types_not: Vec<String>,
}

impl Default for WalkOptions {
    fn default() -> Self {
        Self {
            gitignore: true,
            hidden: false,
            follow_symlinks: false,
            max_depth: None,
            exclude: Vec::new(),
            types: Vec::new(),
            types_not: Vec::new(),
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
    pub(crate) pattern: Option<Vec<String>>,
    pub(crate) path: Option<String>,
    pub(crate) kind: GlobKind,
    pub(crate) max_results: usize,
    pub(crate) walk: WalkOptions,
}

impl Default for GlobRequest {
    fn default() -> Self {
        Self {
            pattern: None,
            path: None,
            kind: GlobKind::File,
            max_results: DEFAULT_GLOB_MAX_RESULTS,
            walk: WalkOptions::default(),
        }
    }
}

pub(super) fn is_false(v: &bool) -> bool {
    !*v
}

pub(super) fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GlobResult {
    pub(crate) root: String,
    pub(crate) paths: Vec<String>,
    pub(crate) truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) truncated_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) walk_errors: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_non_utf8: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_symlinks: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_non_regular: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) errors: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum GrepMode {
    #[default]
    Content,
    FilesWithMatches,
    FilesWithoutMatch,
    Count,
}

impl GrepMode {
    pub(crate) fn parse(raw: Option<&str>) -> Result<Self, FsError> {
        match raw.unwrap_or("content") {
            "content" => Ok(Self::Content),
            "files_with_matches" | "files" | "filesWithMatches" => Ok(Self::FilesWithMatches),
            "files_without_match" | "filesWithoutMatch" => Ok(Self::FilesWithoutMatch),
            "count" => Ok(Self::Count),
            other => Err(FsError::validation(format!(
                "Invalid mode {other:?}; expected \"content\", \"files_with_matches\", \"files_without_match\", or \"count\"."
            ))),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct GrepRequest {
    pub(crate) pattern: String,
    pub(crate) paths: Vec<String>,
    pub(crate) fixed_strings: bool,
    pub(crate) case_insensitive: bool,
    pub(crate) smart_case: bool,
    pub(crate) word: bool,
    pub(crate) multiline: bool,
    pub(crate) mode: GrepMode,
    pub(crate) include: Vec<String>,
    pub(crate) walk: WalkOptions,
    pub(crate) encoding: Option<String>,
    pub(crate) context: usize,
    pub(crate) max_matches: usize,
    pub(crate) max_count: Option<usize>,
    pub(crate) max_file_bytes: usize,
}

impl GrepRequest {
    pub(crate) fn new(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            paths: vec![".".into()],
            fixed_strings: false,
            case_insensitive: false,
            smart_case: false,
            word: false,
            multiline: false,
            mode: GrepMode::Content,
            include: Vec::new(),
            walk: WalkOptions::default(),
            encoding: None,
            context: 0,
            max_matches: DEFAULT_GREP_MAX_MATCHES,
            max_count: None,
            max_file_bytes: DEFAULT_GREP_MAX_FILE_BYTES,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrepMatch {
    pub(crate) path: String,
    pub(crate) line: usize,
    pub(crate) column: usize,
    pub(crate) text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) end_line: Option<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) before: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) after: Vec<String>,
    #[serde(skip_serializing_if = "is_false")]
    pub(crate) line_truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrepFileCount {
    pub(crate) path: String,
    pub(crate) count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrepResult {
    pub(crate) matches: Vec<GrepMatch>,
    pub(crate) files_matched: usize,
    pub(crate) files_scanned: usize,
    pub(crate) bytes_read: u64,
    pub(crate) truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) truncated_reason: Option<&'static str>,
    pub(crate) skipped_binary: usize,
    pub(crate) skipped_large: usize,
    pub(crate) skipped_encoding: usize,
    pub(crate) walk_errors: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_non_utf8: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_symlinks: usize,
    #[serde(skip_serializing_if = "is_zero_usize")]
    pub(crate) skipped_non_regular: usize,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) errors: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) files: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) counts: Option<Vec<GrepFileCount>>,
}
