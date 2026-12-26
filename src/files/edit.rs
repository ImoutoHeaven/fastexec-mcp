mod fuzzy;
mod splice;

pub(crate) use self::fuzzy::normalize_to_lf;
pub(super) use self::fuzzy::{
    detect_line_ending, mapped_character, normalize_for_fuzzy_match, restore_line_endings,
};
#[cfg(test)]
pub(super) use self::fuzzy::{mapped, nfkc, trimmed_form, units_of};

use self::fuzzy::{FuzzyMap, LfText, exact_survives_fuzzy, fuzzy_boundary_context};
use super::encoding::{decode_strict_leased, resolve_text_encoding};
use super::path::{display_path, reserve_target_workspace, resolve, with_path_workspace};
use super::read::TEXT_BLOCK;
use super::write::EditSource;
use super::{EditRequest, FileError, lock};
use crate::env::LaunchContext;
use crate::lease::Lease;
use serde::Serialize;
use std::fmt;
use std::io;
use std::sync::Arc;
use unicode_normalization::char::canonical_combining_class;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EditMatch {
    /// 1-based line of the first replacement for this edit entry.
    pub line: usize,
    pub fuzzy: bool,
    /// Total replacements performed by this edit entry (present iff `replaceAll` was true).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count: Option<usize>,
    /// Up to 20 unique 1-based starting lines touched, in ascending order (present iff `replaceAll` was true).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lines: Option<Vec<usize>>,
    /// Count of additional unique touched lines omitted beyond `lines` (present iff > 0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub more: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEditData {
    pub path: String,
    pub replacements: usize,
    pub edits: Vec<EditMatch>,
}

impl FileEditData {
    // The domain result stays live while the renderer fills its output buffer.
    pub(crate) fn text_capacity(&self) -> Option<usize> {
        let header = self.path.len().checked_add(64)?;
        self.edits.iter().try_fold(header, |bytes, item| {
            // A listed line needs at most 20 digits and a separator.
            let entry = match &item.lines {
                None => 72,
                Some(lines) => 128usize.checked_add(lines.len().checked_mul(22)?)?,
            };
            bytes.checked_add(entry)
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EditProblem {
    Ambiguous,
    NotFound,
    Overlap,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EditFailure {
    pub index: usize,
    pub problem: EditProblem,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lines: Option<Vec<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub with: Option<Vec<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub more: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EditError {
    pub error: FileError,
    pub path: Option<String>,
    pub failures: Option<Vec<EditFailure>>,
}

impl EditError {
    pub fn message(&self) -> &str {
        self.error.message()
    }
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl From<FileError> for EditError {
    fn from(error: FileError) -> Self {
        Self {
            error,
            path: None,
            failures: None,
        }
    }
}

/// Applies targeted replacements to one file, returning pure domain results without MCP or JSON wrappers.
pub async fn edit_core(
    request: EditRequest,
    launch: Arc<LaunchContext>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    input_owner: crate::lease::Owner,
) -> crate::lease::Owned<Result<FileEditData, EditError>> {
    let input = crate::lease::Owned::new((request, permit), input_owner);
    match tokio::task::spawn_blocking(move || {
        input.flat_map(|(request, _permit)| edit_blocking(&request, &launch))
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => crate::lease::Owned::new(
            Err(FileError::Io(format!("the file operation did not finish: {error}")).into()),
            Default::default(),
        ),
    }
}

fn edit_sum(parts: &[usize]) -> Option<usize> {
    parts
        .iter()
        .try_fold(0usize, |sum, &part| sum.checked_add(part))
}

/// Four logical lengths cover geometric capacity growth and the old allocation
/// while its replacement is live. The floor covers small Vec/String capacities.
pub(super) fn edit_growth(items: usize, item_bytes: usize) -> Option<usize> {
    items
        .checked_add(8)?
        .checked_mul(item_bytes)?
        .checked_mul(4)
}

fn edit_memory_error(limit: usize) -> EditError {
    FileError::Overload(format!(
        "Server active memory budget ({limit} bytes) is full while editing the file; nothing was changed."
    ))
    .into()
}

pub(super) struct EditWorkspace<'a> {
    lease: &'a mut Lease,
    retained: usize,
    scratch: usize,
    limit: usize,
}

impl<'a> EditWorkspace<'a> {
    pub(super) fn new(lease: &'a mut Lease, limit: usize) -> Self {
        let retained = lease.bytes();
        Self {
            lease,
            retained,
            scratch: 0,
            limit,
        }
    }

    fn retain(&mut self, bytes: Option<usize>) -> Result<(), EditError> {
        let retained = bytes
            .and_then(|bytes| self.retained.checked_add(bytes))
            .ok_or_else(|| edit_memory_error(self.limit))?;
        let total = retained
            .checked_add(self.scratch)
            .ok_or_else(|| edit_memory_error(self.limit))?;
        if !self.lease.try_resize(total) {
            return Err(edit_memory_error(self.limit));
        }
        self.retained = retained;
        Ok(())
    }

    fn temporary(&mut self, bytes: Option<usize>) -> Result<(), EditError> {
        let scratch = bytes
            .ok_or_else(|| edit_memory_error(self.limit))?
            .max(self.scratch);
        let total = self
            .retained
            .checked_add(scratch)
            .ok_or_else(|| edit_memory_error(self.limit))?;
        if !self.lease.try_resize(total) {
            return Err(edit_memory_error(self.limit));
        }
        self.scratch = scratch;
        Ok(())
    }

    fn diagnostics(&mut self, edits: usize, path: &str, failed: bool) -> Result<(), EditError> {
        // Each failure shows at most 20 line/entry numbers. This covers its
        // bullet, joined message, JSON copy and temporary number/label strings.
        let per_edit = if failed { 16 * 1024 } else { 1024 };
        self.retain(edits.checked_mul(per_edit).and_then(|bytes| {
            edit_sum(&[
                bytes,
                path.len().checked_mul(16)?,
                4096,
                if failed { 0 } else { TEXT_BLOCK },
            ])
        }))
    }

    fn clear_scratch(&mut self) {
        self.scratch = 0;
        self.lease.shrink_to(self.retained);
    }

    fn splice_parts(&mut self) -> (&mut Lease, &mut usize, usize) {
        (self.lease, &mut self.retained, self.limit)
    }
}

/// Count the dependency's fully decomposed characters without constructing text.
/// NFKC composition cannot increase that character count; UTF-8 needs at most 4
/// bytes per character. ASCII stays unchanged.
#[derive(Clone, Copy)]
pub(super) struct EditNormalization {
    chars: usize,
    pub(super) decomposed: usize,
    pub(super) bytes: usize,
    lines: usize,
    segment: usize,
}

impl EditNormalization {
    pub(super) fn count(text: &str) -> Option<Self> {
        let mut chars = Some(0usize);
        let mut decomposed = Some(0usize);
        let mut lines = Some(1usize);
        let mut run = Some(0usize);
        let mut longest = 0usize;
        let mut burst = 0usize;
        for ch in text.chars() {
            chars = chars.and_then(|n| n.checked_add(1));
            let mut parts = Some(0usize);
            unicode_normalization::char::decompose_compatible(ch, |part| {
                decomposed = decomposed.and_then(|n| n.checked_add(1));
                parts = parts.and_then(|n| n.checked_add(1));
                if matches!(part, '\r' | '\n') {
                    lines = lines.and_then(|n| n.checked_add(1));
                }
                run = if canonical_combining_class(part) == 0 {
                    Some(1)
                } else {
                    run.and_then(|n| n.checked_add(1))
                };
                if let Some(run) = run {
                    longest = longest.max(run);
                }
            });
            burst = burst.max(parts?);
        }
        let decomposed = decomposed?;
        Some(Self {
            chars: chars?,
            decomposed,
            bytes: if text.is_ascii() {
                text.len()
            } else {
                decomposed.checked_mul(4)?
            },
            lines: lines?,
            segment: longest.checked_add(burst)?,
        })
    }

    fn normalizer(self) -> Option<usize> {
        // unicode-normalization 0.1.26: decomposition TinyVec<(u8,char)>,
        // recomposition TinyVec<char>, and stable-sort scratch.
        edit_sum(&[
            edit_growth(self.segment, std::mem::size_of::<(u8, char)>())?,
            edit_growth(self.segment, std::mem::size_of::<char>())?,
            self.segment
                .checked_mul(std::mem::size_of::<(u8, char)>())?,
        ])
    }

    fn form(self) -> Option<usize> {
        edit_sum(&[
            self.normalizer()?,
            edit_growth(self.bytes, 1)?.checked_mul(3)?,
            edit_growth(self.lines, std::mem::size_of::<&str>())?,
        ])
    }

    fn mapping(self) -> Option<usize> {
        edit_sum(&[
            edit_growth(self.chars, std::mem::size_of::<(usize, usize)>())?,
            edit_growth(
                self.chars,
                std::mem::size_of::<(usize, usize, usize, usize)>(),
            )?,
            edit_growth(self.bytes, 1)?.checked_mul(2)?,
            edit_growth(self.bytes, std::mem::size_of::<usize>())?,
        ])
    }

    fn tagged(self) -> Option<usize> {
        edit_sum(&[
            self.normalizer()?,
            edit_growth(self.decomposed, std::mem::size_of::<(char, bool)>())?.checked_mul(2)?,
            edit_growth(self.decomposed, std::mem::size_of::<(char, usize)>())?,
            self.decomposed.checked_mul(
                std::mem::size_of::<(char, bool)>() + std::mem::size_of::<(char, usize)>(),
            )?,
            edit_growth(self.bytes, 1)?,
        ])
    }
}

fn prepare_edit_workspace(
    content: &str,
    request: &EditRequest,
    workspace: &mut EditWorkspace<'_>,
) -> Result<EditNormalization, EditError> {
    let size =
        EditNormalization::count(content).ok_or_else(|| edit_memory_error(workspace.limit))?;
    let mut input_bytes = 0usize;
    let mut new_bytes = 0usize;
    let mut needle_bytes = 0usize;
    let mut search_bytes = 0usize;
    let mut scratch = size
        .form()
        .ok_or_else(|| edit_memory_error(workspace.limit))?;
    for edit in &request.edits {
        input_bytes = edit_sum(&[input_bytes, edit.old_text.len(), edit.new_text.len()])
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        new_bytes = new_bytes
            .checked_add(edit.new_text.len())
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        let old = EditNormalization::count(&edit.old_text)
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        needle_bytes = needle_bytes.max(old.bytes);
        search_bytes = search_bytes.max(
            edit.old_text
                .len()
                .checked_add(old.bytes)
                .ok_or_else(|| edit_memory_error(workspace.limit))?,
        );
        scratch = scratch.max(
            old.form()
                .ok_or_else(|| edit_memory_error(workspace.limit))?,
        );
    }
    let crlf = content
        .match_indices("\r\n")
        .try_fold(0usize, |n, _| n.checked_add(1));
    let raw_lines = content
        .bytes()
        .filter(|&ch| ch == b'\n')
        .try_fold(0usize, |n, _| n.checked_add(1));
    let entry_bytes = std::mem::size_of::<(String, String)>()
        + std::mem::size_of::<String>()
        + std::mem::size_of::<Option<EntryProblem>>()
        + std::mem::size_of::<MatchedIdx>()
        + std::mem::size_of::<EditMatch>();
    let retained = (|| {
        edit_sum(&[
            edit_growth(content.len(), 1)?.checked_mul(2)?,
            edit_growth(crlf?, std::mem::size_of::<usize>())?,
            edit_growth(raw_lines?, std::mem::size_of::<usize>())?,
            edit_growth(input_bytes, 1)?.checked_mul(2)?,
            edit_growth(new_bytes.checked_mul(2)?, 1)?,
            edit_growth(request.edits.len(), entry_bytes)?,
            edit_growth(
                request.edits.len().checked_mul(MAX_REPORTED_ITEMS)?,
                std::mem::size_of::<usize>(),
            )?,
            edit_growth(size.bytes, 1)?,
            edit_growth(
                size.lines,
                std::mem::size_of::<usize>() + std::mem::size_of::<bool>(),
            )?,
            edit_growth(needle_bytes, 1)?,
        ])
    })();
    workspace.retain(retained)?;
    workspace.temporary((|| {
        edit_sum(&[
            scratch,
            edit_growth(search_bytes, std::mem::size_of::<usize>())?,
            edit_growth(MAX_REPORTED_ITEMS * 8, std::mem::size_of::<usize>())?,
        ])
    })())?;
    Ok(size)
}

/// One replacement matched against the content it is applied to.
struct MatchedIdx {
    /// The edit's position in the request, which names it in errors and in the result.
    index: usize,
    /// Where it matched in the content, and how long the matched text there is.
    at: usize,
    len: usize,
    same_as_original: bool,
}

struct MatchedPlan {
    inserted: Vec<String>,
    matched: Vec<MatchedIdx>,
    edit_matches: Vec<EditMatch>,
}

const MAX_REPORTED_ITEMS: usize = 20;

enum EntryProblem {
    Ambiguous { count: usize, lines: Vec<usize> },
    NotFound { lines: Vec<usize>, more: usize },
}

fn edit_retained_bytes(result: &Result<FileEditData, EditError>) -> Option<usize> {
    match result {
        Ok(data) => {
            let lines_bytes = data.edits.iter().try_fold(0usize, |sum, item| {
                let lines = item.lines.as_ref().map_or(Some(0), |v| {
                    v.capacity().checked_mul(std::mem::size_of::<usize>())
                })?;
                sum.checked_add(lines)
            })?;
            edit_sum(&[
                data.path.capacity(),
                data.edits
                    .capacity()
                    .checked_mul(std::mem::size_of::<EditMatch>())?,
                lines_bytes,
                data.text_capacity()?,
            ])
        }
        Err(err) => {
            let failures_bytes = err.failures.as_ref().map_or(Some(0), |failures| {
                let items = failures
                    .capacity()
                    .checked_mul(std::mem::size_of::<EditFailure>())?;
                let vecs = failures.iter().try_fold(0usize, |sum, item| {
                    let lines = item.lines.as_ref().map_or(Some(0), |v| {
                        v.capacity().checked_mul(std::mem::size_of::<usize>())
                    })?;
                    let with = item.with.as_ref().map_or(Some(0), |v| {
                        v.capacity().checked_mul(std::mem::size_of::<usize>())
                    })?;
                    edit_sum(&[sum, lines, with])
                })?;
                items.checked_add(vecs)
            })?;
            edit_sum(&[
                err.message().len(),
                err.path.as_ref().map_or(0, String::capacity),
                failures_bytes,
            ])
        }
    }
}

pub(crate) fn edit_blocking(
    request: &EditRequest,
    launch: &LaunchContext,
) -> crate::lease::Owned<Result<FileEditData, EditError>> {
    with_path_workspace(&request.path, launch, 0, |lease| {
        let path_bytes = lease.bytes();
        let result = edit_outcome_reserved(request, launch, lease);
        if let Some(retained) = edit_retained_bytes(&result) {
            debug_assert!(retained <= lease.bytes());
            lease.shrink_to(path_bytes.max(retained));
        }
        result
    })
    .unwrap_or_else(|message| {
        crate::lease::Owned::new(Err(FileError::Overload(message).into()), Default::default())
    })
}

/// Applies every edit to one file: exact matches first, and the fuzzy form when any edit needs it.
pub(super) fn edit_outcome_reserved(
    request: &EditRequest,
    launch: &LaunchContext,
    lease: &mut Lease,
) -> Result<FileEditData, EditError> {
    if request.edits.is_empty() {
        return Err(FileError::Validation(
            "Edit tool input is invalid. edits must contain at least one replacement.".to_owned(),
        )
        .into());
    }
    for (index, edit) in request.edits.iter().enumerate() {
        if edit.old_text.is_empty() {
            return Err(FileError::Validation(format!(
                "edits[{index}].oldText must not be empty."
            ))
            .into());
        }
        if edit.start_line == Some(0) {
            return Err(FileError::Validation(format!(
                "edits[{index}].startLine must be at least 1."
            ))
            .into());
        }
        if edit.end_line == Some(0) {
            return Err(FileError::Validation(format!(
                "edits[{index}].endLine must be at least 1."
            ))
            .into());
        }
        if let (Some(start), Some(end)) = (edit.start_line, edit.end_line)
            && start > end
        {
            return Err(FileError::Validation(format!(
                "edits[{index}].startLine ({start}) must not exceed endLine ({end})."
            ))
            .into());
        }
    }
    let encoding = resolve_text_encoding(request.encoding.as_deref())?;
    let resolved = resolve(&request.path, launch).map_err(FileError::Validation)?;
    let shown_path = display_path(&resolved);
    let map_io = |error: io::Error| -> EditError {
        let message = format!("Could not edit file: {shown_path}. {error}.");
        match error.kind() {
            io::ErrorKind::NotFound => FileError::NotFound(message).into(),
            io::ErrorKind::OutOfMemory => FileError::Overload(message).into(),
            _ => FileError::Io(message).into(),
        }
    };
    let _guard = lock();
    let source = EditSource::read(resolved, launch.memory()).map_err(map_io)?;
    reserve_target_workspace(&source.target.value, lease, launch.memory()).map_err(map_io)?;
    let (out_bytes, replacements, edits, mut workspace) = if encoding == encoding_rs::UTF_8 {
        let content = source.as_utf8().map_err(map_io)?;
        let mut workspace = EditWorkspace::new(lease, launch.memory().limit());
        let AppliedEdits {
            mut written,
            replacements,
            edits,
        } = apply_edits_budgeted(content, request, &shown_path, &mut workspace)?;
        if content.starts_with('\u{feff}') && !written.starts_with('\u{feff}') {
            written.insert(0, '\u{feff}');
        }
        if written == content {
            return Err(edit_no_change(&shown_path));
        }
        (written.into_bytes(), replacements, edits, workspace)
    } else {
        let limit = launch.memory().limit();
        let mut lease_retained = lease.bytes();
        let decoded =
            decode_strict_leased(&source.raw, encoding, lease, &mut lease_retained, limit)
                .map_err(|err| EditError::from(err.into_edit_error(&shown_path)))?;
        let mut workspace = EditWorkspace::new(lease, limit);
        let matched_plan = match_edits_budgeted(&decoded, request, &shown_path, &mut workspace)?;
        workspace.clear_scratch();
        let is_active = |m: &MatchedIdx| -> bool {
            !m.same_as_original && matched_plan.inserted[m.index] != decoded[m.at..m.at + m.len]
        };
        let span_count = matched_plan.matched.iter().filter(|m| is_active(m)).count();
        if span_count == 0 {
            return Err(edit_no_change(&shown_path));
        }
        let (ws_lease, ws_retained, ws_limit) = workspace.splice_parts();
        let span_bytes = span_count
            .checked_mul(std::mem::size_of::<splice::SpliceSpan<'_>>())
            .ok_or_else(|| edit_memory_error(ws_limit))?;
        let with_spans = ws_retained
            .checked_add(span_bytes)
            .ok_or_else(|| edit_memory_error(ws_limit))?;
        if !ws_lease.try_resize(with_spans) {
            return Err(edit_memory_error(ws_limit));
        }
        let mut spans = Vec::new();
        if spans.try_reserve_exact(span_count).is_err() {
            ws_lease.shrink_to(*ws_retained);
            return Err(edit_memory_error(ws_limit));
        }
        let Some(spans_cap_bytes) = spans
            .capacity()
            .checked_mul(std::mem::size_of::<splice::SpliceSpan<'_>>())
        else {
            drop(spans);
            ws_lease.shrink_to(*ws_retained);
            return Err(edit_memory_error(ws_limit));
        };
        let Some(retained_with_spans) = ws_retained.checked_add(spans_cap_bytes) else {
            drop(spans);
            ws_lease.shrink_to(*ws_retained);
            return Err(edit_memory_error(ws_limit));
        };
        if retained_with_spans > ws_lease.bytes() && !ws_lease.try_resize(retained_with_spans) {
            drop(spans);
            ws_lease.shrink_to(*ws_retained);
            return Err(edit_memory_error(ws_limit));
        }
        *ws_retained = retained_with_spans;
        for m in &matched_plan.matched {
            if is_active(m) {
                spans.push(splice::SpliceSpan {
                    at: m.at,
                    len: m.len,
                    replacement: matched_plan.inserted[m.index].as_str(),
                });
            }
        }
        let splice_res = splice::splice_non_utf8_lines(
            &source.raw,
            &decoded,
            &spans,
            encoding,
            ws_lease,
            ws_retained,
            ws_limit,
        );
        drop(spans);
        *ws_retained -= spans_cap_bytes;
        ws_lease.shrink_to(*ws_retained);
        let out_bytes = match splice_res {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return Err(edit_no_change(&shown_path)),
            Err(err) => return Err(err.into_edit_error(&shown_path).into()),
        };
        let replacements = matched_plan.matched.len();
        let edits = matched_plan.edit_matches;
        drop(decoded);
        drop(matched_plan.inserted);
        drop(matched_plan.matched);
        (out_bytes, replacements, edits, workspace)
    };
    workspace.diagnostics(request.edits.len(), &shown_path, false)?;
    source.save(&out_bytes, launch.memory()).map_err(map_io)?;
    Ok(FileEditData {
        path: shown_path,
        replacements,
        edits,
    })
}

fn edit_no_change(path: &str) -> EditError {
    let error = format!(
        "Cannot edit {path}; nothing was changed: the replacement produced identical content."
    );
    EditError {
        error: FileError::Validation(error),
        path: Some(path.to_owned()),
        failures: Some(Vec::new()),
    }
}

#[derive(Debug)]
pub(super) struct AppliedEdits {
    pub(super) written: String,
    pub(super) replacements: usize,
    pub(super) edits: Vec<EditMatch>,
}

struct ReplaceAllSummary {
    count: usize,
    lines: Vec<usize>,
    last_line: Option<usize>,
    unique_lines: usize,
}

impl ReplaceAllSummary {
    fn new() -> Self {
        Self {
            count: 0,
            lines: Vec::new(),
            last_line: None,
            unique_lines: 0,
        }
    }

    fn record(&mut self, line: usize) {
        self.count += 1;
        if self.last_line != Some(line) {
            self.last_line = Some(line);
            self.unique_lines += 1;
            if self.lines.len() < MAX_REPORTED_ITEMS {
                if self.lines.len() == self.lines.capacity() {
                    let next = (self.lines.capacity() * 2).clamp(4, MAX_REPORTED_ITEMS);
                    self.lines.reserve_exact(next - self.lines.len());
                }
                self.lines.push(line);
            }
        }
    }

    fn into_edit_match(self, fuzzy: bool) -> EditMatch {
        let line = self.lines[0];
        let more = self
            .unique_lines
            .checked_sub(MAX_REPORTED_ITEMS)
            .filter(|&m| m > 0);
        EditMatch {
            line,
            fuzzy,
            count: Some(self.count),
            lines: Some(self.lines),
            more,
        }
    }
}

fn push_matched(
    matched: &mut Vec<MatchedIdx>,
    item: MatchedIdx,
    workspace: &mut EditWorkspace<'_>,
) -> Result<(), EditError> {
    let old_cap = matched.capacity();
    if matched.len() == old_cap {
        let new_cap = old_cap
            .checked_mul(2)
            .map(|cap| cap.max(16))
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        let delta = new_cap
            .checked_sub(old_cap)
            .and_then(|n| n.checked_mul(std::mem::size_of::<MatchedIdx>()))
            .and_then(|bytes| bytes.checked_mul(4));
        workspace.retain(delta)?;
        matched.reserve_exact(new_cap - matched.len());
    }
    matched.push(item);
    Ok(())
}

fn record_overlap(
    partners: &mut Vec<usize>,
    partner: usize,
    workspace: &mut EditWorkspace<'_>,
) -> Result<(), EditError> {
    let Err(pos) = partners.binary_search(&partner) else {
        return Ok(());
    };
    if partners.len() == partners.capacity() {
        let old_cap = partners.capacity();
        let new_cap = if old_cap == 0 {
            4
        } else {
            old_cap
                .checked_mul(2)
                .ok_or_else(|| edit_memory_error(workspace.limit))?
        };
        let delta = new_cap
            .checked_sub(old_cap)
            .and_then(|n| n.checked_mul(std::mem::size_of::<usize>()))
            .and_then(|bytes| bytes.checked_mul(4));
        workspace.retain(delta)?;
        partners.reserve_exact(new_cap - partners.len());
    }
    partners.insert(pos, partner);
    Ok(())
}

type LazyFuzzy = (String, Vec<usize>, std::cell::OnceCell<Option<FuzzyMap>>);

fn get_or_init_fuzzy<'a>(
    lazy_fuzzy: &'a mut Option<LazyFuzzy>,
    normalized: &LfText,
    content: &str,
) -> &'a LazyFuzzy {
    lazy_fuzzy.get_or_insert_with(|| {
        let h = normalize_for_fuzzy_match(&normalized.text);
        // Every `\n` in `normalized.text` maps 1-to-1 in order to `h`; keep only those
        // that came from a real `\n` (or `\r\n`) rather than a lone `\r` in `content`.
        let norm_real_flags: Vec<bool> = normalized
            .text
            .bytes()
            .enumerate()
            .filter(|&(_, b)| b == b'\n')
            .map(|(norm_pos, _)| {
                let raw = normalized.original(norm_pos);
                content.as_bytes().get(raw) == Some(&b'\n')
                    || content.as_bytes().get(raw..raw + 2) == Some(b"\r\n")
            })
            .collect();
        let nls = h
            .bytes()
            .enumerate()
            .filter(|&(_, b)| b == b'\n')
            .zip(norm_real_flags)
            .filter_map(|((i, _), is_real)| is_real.then_some(i))
            .collect();
        (h, nls, std::cell::OnceCell::new())
    })
}

struct OutsideSearch<'a> {
    normalized: &'a LfText,
    old: &'a str,
    out_starts: &'a [usize],
    out_count: usize,
    same_form: bool,
    fuzzy_out_count: usize,
    haystack: &'a str,
    needle: &'a str,
    map: &'a std::cell::OnceCell<Option<FuzzyMap>>,
}

fn build_not_found_outside(
    ctx: OutsideSearch<'_>,
    line_at_norm: impl Fn(usize) -> usize,
    line_at_fuzzy: impl Fn(usize) -> usize,
    in_line_range: impl Fn(usize) -> bool,
) -> EntryProblem {
    let mut lines: Vec<_> = ctx
        .out_starts
        .iter()
        .map(|&pos| line_at_norm(pos))
        .collect();
    let mut count = ctx.out_count;
    if !ctx.same_form
        && ctx.fuzzy_out_count != 0
        && let Some(m) = ctx
            .map
            .get_or_init(|| FuzzyMap::new(&ctx.normalized.text))
            .as_ref()
    {
        // Every exact start is editable. Add only whole-unit fuzzy spans with a
        // separate source occurrence. Trimming can move a fuzzy boundary inside the
        // exact span. Both searches advance in source order.
        let mut exact_starts = matching_starts(&ctx.normalized.text, ctx.old).peekable();
        let mut extra = 0;
        for pos in matching_starts(ctx.haystack, ctx.needle) {
            let line = line_at_fuzzy(pos);
            if in_line_range(line) {
                continue;
            }
            let Some((start, len)) = m.span(pos, pos + ctx.needle.len()) else {
                continue;
            };
            while exact_starts
                .next_if(|&exact| exact + ctx.old.len() < start + len)
                .is_some()
            {}
            if exact_starts.peek().is_some_and(|&exact| exact <= start) {
                continue;
            }
            if extra < MAX_REPORTED_ITEMS {
                lines.push(line);
            }
            extra += 1;
        }
        count += extra;
        lines.sort_unstable();
        lines.truncate(MAX_REPORTED_ITEMS);
    }
    EntryProblem::NotFound {
        lines,
        more: count.saturating_sub(MAX_REPORTED_ITEMS),
    }
}

/// Matches in LF-normalized text, collects every entry failure (ambiguous, not_found, overlap),
/// and replaces the corresponding original byte ranges when every entry succeeds.
pub(super) fn apply_edits_budgeted(
    content: &str,
    request: &EditRequest,
    path: &str,
    workspace: &mut EditWorkspace<'_>,
) -> Result<AppliedEdits, EditError> {
    let plan = match_edits_budgeted(content, request, path, workspace)?;
    let mut removed = 0usize;
    let mut added = 0usize;
    for edit in &plan.matched {
        let new_len = if edit.same_as_original {
            edit.len
        } else {
            plan.inserted[edit.index].len()
        };
        removed = removed
            .checked_add(edit.len)
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        added = added
            .checked_add(new_len)
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
    }
    let bom_extra = if content.starts_with('\u{feff}') {
        3
    } else {
        0
    };
    let final_len = content
        .len()
        .checked_sub(removed)
        .and_then(|base| base.checked_add(added))
        .and_then(|len| len.checked_add(bom_extra))
        .ok_or_else(|| edit_memory_error(workspace.limit))?;
    workspace.retain(final_len.checked_add(16))?;
    let replaced = replace(content, &plan.matched, &plan.inserted, final_len);
    if replaced == content {
        return Err(edit_no_change(path));
    }
    Ok(AppliedEdits {
        written: replaced,
        replacements: plan.matched.len(),
        edits: plan.edit_matches,
    })
}

fn match_edits_budgeted(
    content: &str,
    request: &EditRequest,
    path: &str,
    workspace: &mut EditWorkspace<'_>,
) -> Result<MatchedPlan, EditError> {
    let size = prepare_edit_workspace(content, request, workspace)?;
    let total = request.edits.len();
    let normalized = LfText::new(content);
    let ending = detect_line_ending(content);
    let raw_newlines: Vec<usize> = content
        .bytes()
        .enumerate()
        .filter_map(|(i, b)| (b == b'\n').then_some(i))
        .collect();
    let line_at_raw = |raw_pos: usize| 1 + raw_newlines.partition_point(|&nl| nl < raw_pos);
    let line_at_norm = |norm_pos: usize| line_at_raw(normalized.original(norm_pos));

    let mut lazy_fuzzy: Option<LazyFuzzy> = None;
    let edits: Vec<(String, String)> = request
        .edits
        .iter()
        .map(|edit| {
            (
                normalize_to_lf(&edit.old_text),
                normalize_to_lf(&edit.new_text),
            )
        })
        .collect();
    let inserted: Vec<String> = edits
        .iter()
        .map(|(_, new)| restore_line_endings(new, ending))
        .collect();

    let mut problems: Vec<Option<EntryProblem>> = (0..total).map(|_| None).collect();
    let mut matched: Vec<MatchedIdx> = Vec::with_capacity(total);
    let mut edit_matches: Vec<EditMatch> = vec![
        EditMatch {
            line: 0,
            fuzzy: false,
            count: None,
            lines: None,
            more: None,
        };
        total
    ];

    for (index, (old, new)) in edits.iter().enumerate() {
        let edit_spec = &request.edits[index];
        let min_line = edit_spec.start_line.unwrap_or(1);
        let max_line = edit_spec.end_line.unwrap_or(u64::MAX);
        let in_line_range = |line: usize| (line as u64) >= min_line && (line as u64) <= max_line;
        let mut last_raw_end = 0;
        let mut record_match = |at: usize,
                                len: usize,
                                workspace: &mut EditWorkspace<'_>|
         -> Result<usize, EditError> {
            let raw_at = normalized.original(at);
            let raw_end = normalized.original(at + len);
            debug_assert!(raw_at >= last_raw_end);
            last_raw_end = raw_end;
            let same_as_original = normalized.text[at..at + len] == *new;
            push_matched(
                &mut matched,
                MatchedIdx {
                    index,
                    at: raw_at,
                    len: raw_end - raw_at,
                    same_as_original,
                },
                workspace,
            )?;
            Ok(raw_at)
        };

        if edit_spec.replace_all {
            let mut summary = ReplaceAllSummary::new();
            let mut next_allowed = 0usize;
            let mut out_count = 0usize;
            let mut out_starts = Vec::new();
            for at in matching_starts(&normalized.text, old) {
                let line = line_at_norm(at);
                if !in_line_range(line) {
                    out_count += 1;
                    if out_starts.len() < MAX_REPORTED_ITEMS {
                        out_starts.push(at);
                    }
                    continue;
                }
                if at < next_allowed {
                    continue;
                }
                next_allowed = at + old.len();
                record_match(at, old.len(), workspace)?;
                summary.record(line);
            }
            if summary.count >= 1 {
                edit_matches[index] = summary.into_edit_match(false);
                continue;
            }
            let needle = normalize_for_fuzzy_match(old);
            if needle.is_empty() {
                let out_lines = out_starts.iter().map(|&at| line_at_norm(at)).collect();
                problems[index] = Some(EntryProblem::NotFound {
                    lines: out_lines,
                    more: out_count.saturating_sub(MAX_REPORTED_ITEMS),
                });
                continue;
            }
            let (haystack, haystack_newlines, map) =
                get_or_init_fuzzy(&mut lazy_fuzzy, &normalized, content);
            let line_at_fuzzy =
                |fuzzy_pos: usize| 1 + haystack_newlines.partition_point(|&nl| nl < fuzzy_pos);
            let same_form = *haystack == normalized.text && needle == *old;
            if same_form {
                let out_lines = out_starts.iter().map(|&at| line_at_norm(at)).collect();
                problems[index] = Some(EntryProblem::NotFound {
                    lines: out_lines,
                    more: out_count.saturating_sub(MAX_REPORTED_ITEMS),
                });
                continue;
            }
            let fuzzy = starts_positions_filtered(haystack, &needle, |pos| {
                in_line_range(line_at_fuzzy(pos))
            });
            if map.get().is_none() && (fuzzy.in_count >= 1 || fuzzy.out_count != 0) {
                workspace.retain(size.mapping())?;
            }
            let not_found_outside = || {
                build_not_found_outside(
                    OutsideSearch {
                        normalized: &normalized,
                        old,
                        out_starts: &out_starts,
                        out_count,
                        same_form,
                        fuzzy_out_count: fuzzy.out_count,
                        haystack,
                        needle: &needle,
                        map,
                    },
                    line_at_norm,
                    line_at_fuzzy,
                    in_line_range,
                )
            };
            if fuzzy.in_count == 0 {
                problems[index] = Some(not_found_outside());
                continue;
            }
            let Some(m) = map.get_or_init(|| FuzzyMap::new(&normalized.text)).as_ref() else {
                problems[index] = Some(not_found_outside());
                continue;
            };
            let mut next_fuzzy_allowed = 0usize;
            for pos in matching_starts(haystack, &needle) {
                if !in_line_range(line_at_fuzzy(pos)) || pos < next_fuzzy_allowed {
                    continue;
                }
                let Some((at, len)) = m.span(pos, pos + needle.len()) else {
                    continue;
                };
                let raw_at = record_match(at, len, workspace)?;
                next_fuzzy_allowed = pos + needle.len();
                summary.record(line_at_raw(raw_at));
            }
            if summary.count == 0 {
                problems[index] = Some(not_found_outside());
                continue;
            }
            edit_matches[index] = summary.into_edit_match(true);
            continue;
        }

        let exact =
            starts_positions_filtered(&normalized.text, old, |at| in_line_range(line_at_norm(at)));
        if exact.in_count > 1 {
            let lines = exact.in_starts.iter().map(|&at| line_at_norm(at)).collect();
            problems[index] = Some(EntryProblem::Ambiguous {
                count: exact.in_count,
                lines,
            });
            continue;
        }
        let needle = normalize_for_fuzzy_match(old);
        if needle.is_empty() {
            if let Some(&at) = exact.in_starts.first() {
                edit_matches[index].line = line_at_raw(record_match(at, old.len(), workspace)?);
            } else {
                let out_lines = exact
                    .out_starts
                    .iter()
                    .map(|&at| line_at_norm(at))
                    .collect();
                problems[index] = Some(EntryProblem::NotFound {
                    lines: out_lines,
                    more: exact.out_count.saturating_sub(MAX_REPORTED_ITEMS),
                });
            }
            continue;
        }

        let (haystack, haystack_newlines, map) =
            get_or_init_fuzzy(&mut lazy_fuzzy, &normalized, content);
        let line_at_fuzzy =
            |fuzzy_pos: usize| 1 + haystack_newlines.partition_point(|&nl| nl < fuzzy_pos);

        let same_form = *haystack == normalized.text && needle == *old;
        let fuzzy = if same_form {
            exact.clone()
        } else {
            starts_positions_filtered(haystack, &needle, |pos| in_line_range(line_at_fuzzy(pos)))
        };

        if let Some(&exact_at) = exact.in_starts.first() {
            if fuzzy.in_count > 0
                && !same_form
                && let Some((_, context)) =
                    fuzzy_boundary_context(&normalized.text, exact_at, old.len())
            {
                workspace.temporary(
                    EditNormalization::count(context).and_then(EditNormalization::tagged),
                )?;
            }
            let separate = fuzzy.in_count > 0
                && !same_form
                && !exact_survives_fuzzy(&normalized.text, exact_at, old.len(), &needle);
            let count = fuzzy.in_count + usize::from(separate);
            if count > 1 {
                let mut lines: Vec<_> = fuzzy
                    .in_starts
                    .iter()
                    .map(|&pos| line_at_fuzzy(pos))
                    .collect();
                if separate {
                    let line = line_at_norm(exact_at);
                    lines.insert(lines.partition_point(|&other| other < line), line);
                    lines.truncate(MAX_REPORTED_ITEMS);
                }
                problems[index] = Some(EntryProblem::Ambiguous { count, lines });
                continue;
            }
            edit_matches[index].line = line_at_raw(record_match(exact_at, old.len(), workspace)?);
            continue;
        }

        if map.get().is_none()
            && (fuzzy.in_count == 1 || (fuzzy.in_count == 0 && !same_form && fuzzy.out_count != 0))
        {
            workspace.retain(size.mapping())?;
        }

        let not_found_outside = || {
            build_not_found_outside(
                OutsideSearch {
                    normalized: &normalized,
                    old,
                    out_starts: &exact.out_starts,
                    out_count: exact.out_count,
                    same_form,
                    fuzzy_out_count: fuzzy.out_count,
                    haystack,
                    needle: &needle,
                    map,
                },
                line_at_norm,
                line_at_fuzzy,
                in_line_range,
            )
        };
        if fuzzy.in_count == 0 {
            problems[index] = Some(not_found_outside());
            continue;
        }
        if fuzzy.in_count > 1 {
            let lines = fuzzy
                .in_starts
                .iter()
                .map(|&pos| line_at_fuzzy(pos))
                .collect();
            problems[index] = Some(EntryProblem::Ambiguous {
                count: fuzzy.in_count,
                lines,
            });
            continue;
        }
        let Some((at, len)) = map
            .get_or_init(|| FuzzyMap::new(&normalized.text))
            .as_ref()
            .and_then(|m| m.span(fuzzy.in_starts[0], fuzzy.in_starts[0] + needle.len()))
        else {
            problems[index] = Some(not_found_outside());
            continue;
        };
        edit_matches[index].line = line_at_raw(record_match(at, len, workspace)?);
        edit_matches[index].fuzzy = true;
    }

    matched.sort_by_key(|edit| (edit.at, edit.index));
    workspace.retain(edit_growth(total, std::mem::size_of::<Vec<usize>>()))?;
    let mut overlaps: Vec<Vec<usize>> = vec![Vec::new(); total];
    for i in 0..matched.len() {
        let a = matched[i].index;
        let end_i = matched[i]
            .at
            .checked_add(matched[i].len)
            .ok_or_else(|| edit_memory_error(workspace.limit))?;
        for later in &matched[i + 1..] {
            if later.at >= end_i {
                break;
            }
            let b = later.index;
            debug_assert_ne!(a, b);
            record_overlap(&mut overlaps[a], b, workspace)?;
            record_overlap(&mut overlaps[b], a, workspace)?;
        }
    }

    if problems.iter().any(Option::is_some) || overlaps.iter().any(|p| !p.is_empty()) {
        workspace.diagnostics(total, path, true)?;
        let mut bullets = Vec::new();
        let mut failures = Vec::new();
        for index in 0..total {
            if let Some(problem) = &problems[index] {
                match problem {
                    EntryProblem::Ambiguous { count, lines } => {
                        let shown = &lines[..lines.len().min(MAX_REPORTED_ITEMS)];
                        let more = count.saturating_sub(MAX_REPORTED_ITEMS);
                        let list = shown
                            .iter()
                            .map(usize::to_string)
                            .collect::<Vec<_>>()
                            .join(", ");
                        let extra = if more > 0 {
                            format!(" (and {more} more)")
                        } else {
                            String::new()
                        };
                        bullets.push(format!(
                            "- edits[{index}]: oldText occurs {count} times, starting at lines {list}{extra}; add surrounding text to make it unique."
                        ));
                        failures.push(EditFailure {
                            index,
                            problem: EditProblem::Ambiguous,
                            lines: Some(shown.to_vec()),
                            with: None,
                            more: (more > 0).then_some(more),
                        });
                    }
                    EntryProblem::NotFound { lines, more } => {
                        if lines.is_empty() {
                            bullets.push(format!(
                                "- edits[{index}]: oldText was not found, even ignoring trailing whitespace, Unicode compatibility forms, curly quotes, dashes, and special spaces."
                            ));
                            failures.push(EditFailure {
                                index,
                                problem: EditProblem::NotFound,
                                lines: None,
                                with: None,
                                more: None,
                            });
                        } else {
                            let shown = &lines[..lines.len().min(MAX_REPORTED_ITEMS)];
                            let list = shown
                                .iter()
                                .map(usize::to_string)
                                .collect::<Vec<_>>()
                                .join(", ");
                            let extra = if *more > 0 {
                                format!(" (and {more} more)")
                            } else {
                                String::new()
                            };
                            bullets.push(format!(
                                "- edits[{index}]: oldText was not found in the requested line range (it occurs outside that range, starting at lines {list}{extra})."
                            ));
                            failures.push(EditFailure {
                                index,
                                problem: EditProblem::NotFound,
                                lines: Some(shown.to_vec()),
                                with: None,
                                more: (*more > 0).then_some(*more),
                            });
                        }
                    }
                }
            } else if !overlaps[index].is_empty() {
                let partners = &overlaps[index];
                let shown = &partners[..partners.len().min(MAX_REPORTED_ITEMS)];
                let more = partners.len().saturating_sub(MAX_REPORTED_ITEMS);
                let labels = shown
                    .iter()
                    .map(|partner| format!("edits[{partner}]"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let extra = if more > 0 {
                    format!(" (and {more} more)")
                } else {
                    String::new()
                };
                bullets.push(format!(
                    "- edits[{index}] overlaps {labels}{extra}; merge them into one edit or target disjoint regions."
                ));
                failures.push(EditFailure {
                    index,
                    problem: EditProblem::Overlap,
                    lines: None,
                    with: Some(shown.to_vec()),
                    more: (more > 0).then_some(more),
                });
            }
        }
        let error = format!(
            "Cannot edit {path}; nothing was changed:\n{}",
            bullets.join("\n")
        );
        return Err(EditError {
            error: FileError::Validation(error),
            path: Some(path.to_owned()),
            failures: Some(failures),
        });
    }

    Ok(MatchedPlan {
        inserted,
        matched,
        edit_matches,
    })
}

#[cfg(test)]
pub(super) fn apply_edits(
    content: &str,
    request: &EditRequest,
    path: &str,
) -> Result<(String, Vec<EditMatch>), EditError> {
    let pool = crate::lease::process_pool();
    let mut lease = Lease::empty(pool);
    let applied = apply_edits_budgeted(
        content,
        request,
        path,
        &mut EditWorkspace::new(&mut lease, pool.limit()),
    )?;
    Ok((applied.written, applied.edits))
}

#[derive(Clone, Default)]
struct FilteredStarts {
    in_count: usize,
    in_starts: Vec<usize>,
    out_count: usize,
    out_starts: Vec<usize>,
}

/// Counts overlapping occurrences in one pass, partitioning in-range and out-of-range starts.
fn starts_positions_filtered(
    haystack: &str,
    needle: &str,
    mut in_range: impl FnMut(usize) -> bool,
) -> FilteredStarts {
    let mut out = FilteredStarts::default();
    for pos in matching_starts(haystack, needle) {
        let (count, starts) = if in_range(pos) {
            (&mut out.in_count, &mut out.in_starts)
        } else {
            (&mut out.out_count, &mut out.out_starts)
        };
        *count += 1;
        if starts.len() < MAX_REPORTED_ITEMS {
            starts.push(pos);
        }
    }
    out
}

/// Overlapping matches in ascending byte order, in linear time.
fn matching_starts<'a>(haystack: &'a str, needle: &'a str) -> impl Iterator<Item = usize> + 'a {
    let needle = needle.as_bytes();
    let mut table = vec![0usize; needle.len()];
    let mut matched = 0;
    for at in 1..needle.len() {
        while matched > 0 && needle[at] != needle[matched] {
            matched = table[matched - 1];
        }
        if needle[at] == needle[matched] {
            matched += 1;
        }
        table[at] = matched;
    }
    matched = 0;
    let haystack = if needle.is_empty() { "" } else { haystack };
    haystack.bytes().enumerate().filter_map(move |(idx, byte)| {
        while matched > 0 && byte != needle[matched] {
            matched = table[matched - 1];
        }
        if byte == needle[matched] {
            matched += 1;
        }
        if matched == needle.len() {
            matched = table[matched - 1];
            Some(idx + 1 - needle.len())
        } else {
            None
        }
    })
}

/// Applies non-overlapping matches in a single forward copy into a pre-sized buffer.
fn replace(content: &str, matched: &[MatchedIdx], inserted: &[String], capacity: usize) -> String {
    let mut result = String::with_capacity(capacity);
    let mut cursor = 0usize;
    for edit in matched {
        result.push_str(&content[cursor..edit.at]);
        if edit.same_as_original {
            result.push_str(&content[edit.at..edit.at + edit.len]);
        } else {
            result.push_str(&inserted[edit.index]);
        }
        cursor = edit.at + edit.len;
    }
    result.push_str(&content[cursor..]);
    result
}
