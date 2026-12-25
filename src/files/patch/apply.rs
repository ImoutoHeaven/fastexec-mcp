//! Pure in-memory matching and exact byte reconstruction for patch updates.

use super::super::edit::mapped_character;
use super::super::path::bounded_path_hint;
use super::parse::{Anchor, PatchLine, UpdateBlock};
use crate::lease::Lease;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyErrorKind {
    EditFailed,
    Limit,
    Overload,
    Io,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApplyError {
    pub(crate) kind: ApplyErrorKind,
    pub(crate) message: String,
    pub(crate) line: Option<usize>,
}

impl ApplyError {
    fn edit_failed(line: usize, message: impl Into<String>) -> Self {
        Self {
            kind: ApplyErrorKind::EditFailed,
            message: message.into(),
            line: Some(line),
        }
    }

    fn limit(line: usize, message: impl Into<String>) -> Self {
        Self {
            kind: ApplyErrorKind::Limit,
            message: message.into(),
            line: Some(line),
        }
    }

    fn overload(line: usize, memory_limit: usize) -> Self {
        Self {
            kind: ApplyErrorKind::Overload,
            message: format!(
                "Server active memory budget ({memory_limit} bytes) is full while applying patch."
            ),
            line: Some(line),
        }
    }

    fn io(line: usize, message: impl Into<String>) -> Self {
        Self {
            kind: ApplyErrorKind::Io,
            message: message.into(),
            line: Some(line),
        }
    }
}

pub(crate) struct ApplyBudget<'a> {
    pub(crate) work_used: &'a mut usize,
    pub(crate) work_limit: usize,
    pub(crate) lease: &'a mut Lease,
    pub(crate) memory_limit: usize,
}

#[derive(Clone, Copy)]
struct TargetInfo<'a> {
    header_line: usize,
    shown_path: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Eol {
    Lf,
    CrLf,
    Cr,
}

impl Eol {
    fn as_str(self) -> &'static str {
        match self {
            Self::Lf => "\n",
            Self::CrLf => "\r\n",
            Self::Cr => "\r",
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct OrigLine<'a> {
    text: &'a str,
    sep: Option<Eol>,
    start_byte: usize,
}

enum ApplyOp<'a, 'b> {
    Insert {
        at: usize,
        block: &'b UpdateBlock<'a>,
    },
    Replace {
        start: usize,
        len: usize,
        block: &'b UpdateBlock<'a>,
    },
}

#[derive(Clone, Copy)]
struct OutLine<'a> {
    text: &'a str,
    copied_sep: Option<Eol>,
}

fn reserve_bytes(
    lease: &mut Lease,
    retained: usize,
    extra: Option<usize>,
    line: usize,
    memory_limit: usize,
) -> Result<usize, ApplyError> {
    let total = extra
        .and_then(|n| retained.checked_add(n))
        .ok_or_else(|| ApplyError::overload(line, memory_limit))?;
    if !lease.try_resize(total) {
        return Err(ApplyError::overload(line, memory_limit));
    }
    Ok(total)
}

fn reserve_exact_vec<T>(
    len: usize,
    lease: &mut Lease,
    retained: usize,
    line: usize,
    memory_limit: usize,
) -> Result<(Vec<T>, usize), ApplyError> {
    let bytes = len.checked_mul(std::mem::size_of::<T>());
    let peak = reserve_bytes(lease, retained, bytes, line, memory_limit)?;
    let mut vec = Vec::new();
    if len > 0 {
        vec.try_reserve_exact(len)
            .map_err(|_| ApplyError::overload(line, memory_limit))?;
        let actual = vec
            .capacity()
            .checked_mul(std::mem::size_of::<T>())
            .and_then(|n| retained.checked_add(n))
            .ok_or_else(|| ApplyError::overload(line, memory_limit))?;
        if actual > peak && !lease.try_resize(actual) {
            return Err(ApplyError::overload(line, memory_limit));
        }
        return Ok((vec, actual));
    }
    Ok((vec, peak))
}

fn charge_work(
    budget: &mut ApplyBudget<'_>,
    amount: usize,
    line: usize,
    shown_path: &str,
) -> Result<(), ApplyError> {
    let next = budget
        .work_used
        .checked_add(amount)
        .filter(|&sum| sum <= budget.work_limit)
        .ok_or_else(|| {
            ApplyError::limit(
                line,
                format!(
                    "Patch search work limit ({} bytes) exceeded in {shown_path}.",
                    budget.work_limit
                ),
            )
        })?;
    *budget.work_used = next;
    Ok(())
}

pub(crate) fn apply_update_blocks<'a>(
    original: &'a str,
    blocks: &[UpdateBlock<'a>],
    has_move: bool,
    header_line: usize,
    shown_path: &str,
    budget: &mut ApplyBudget<'_>,
) -> Result<String, ApplyError> {
    let baseline = budget.lease.bytes();
    let shown_hint = bounded_path_hint(shown_path);
    let target = TargetInfo {
        header_line,
        shown_path: &shown_hint,
    };
    let res = apply_update_blocks_inner(original, blocks, has_move, target, budget, baseline);
    match &res {
        Ok(output) => budget
            .lease
            .shrink_to(baseline.saturating_add(output.capacity())),
        Err(_) => budget.lease.shrink_to(baseline),
    }
    res
}

fn count_logical_lines(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    let mut count = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\r' => {
                count += 1;
                if bytes.get(i + 1) == Some(&b'\n') {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            b'\n' => {
                count += 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    if !matches!(bytes.last().copied(), Some(b'\r' | b'\n')) {
        count += 1;
    }
    count
}

fn index_original_lines<'a>(
    body: &'a str,
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(Vec<OrigLine<'a>>, bool, Eol), ApplyError> {
    let bytes = body.as_bytes();
    let line_count = count_logical_lines(bytes);
    let (mut lines, new_retained) =
        reserve_exact_vec::<OrigLine<'a>>(line_count, lease, *retained, header_line, memory_limit)?;
    *retained = new_retained;
    if bytes.is_empty() {
        return Ok((lines, false, Eol::Lf));
    }

    let mut i = 0usize;
    let mut line_start = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\r' => {
                let sep = if bytes.get(i + 1) == Some(&b'\n') {
                    Eol::CrLf
                } else {
                    Eol::Cr
                };
                lines.push(OrigLine {
                    text: &body[line_start..i],
                    sep: Some(sep),
                    start_byte: line_start,
                });
                i += if sep == Eol::CrLf { 2 } else { 1 };
                line_start = i;
            }
            b'\n' => {
                lines.push(OrigLine {
                    text: &body[line_start..i],
                    sep: Some(Eol::Lf),
                    start_byte: line_start,
                });
                i += 1;
                line_start = i;
            }
            _ => i += 1,
        }
    }

    let had_final_newline = if line_start < bytes.len() {
        lines.push(OrigLine {
            text: &body[line_start..],
            sep: None,
            start_byte: line_start,
        });
        false
    } else {
        true
    };
    let default_eol = lines.first().and_then(|l| l.sep).unwrap_or(Eol::Lf);
    Ok((lines, had_final_newline, default_eol))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MatchMode {
    Exact,
    TrimEnd,
    TrimEndPunct,
    Trim,
    TrimPunct,
}

const ANCHOR_MODES: &[MatchMode] = &[
    MatchMode::Exact,
    MatchMode::TrimEnd,
    MatchMode::TrimEndPunct,
    MatchMode::Trim,
    MatchMode::TrimPunct,
];

const BODY_MODES: &[MatchMode] = &[
    MatchMode::Exact,
    MatchMode::TrimEnd,
    MatchMode::TrimEndPunct,
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum TrimLevel {
    Raw,
    TrimEnd,
    Trim,
}

fn trim_level(mode: MatchMode) -> TrimLevel {
    match mode {
        MatchMode::Exact => TrimLevel::Raw,
        MatchMode::TrimEnd | MatchMode::TrimEndPunct => TrimLevel::TrimEnd,
        MatchMode::Trim | MatchMode::TrimPunct => TrimLevel::Trim,
    }
}

fn trim_for_mode(s: &str, mode: MatchMode) -> &str {
    match mode {
        MatchMode::Exact => s,
        MatchMode::TrimEnd | MatchMode::TrimEndPunct => s.trim_end(),
        MatchMode::Trim | MatchMode::TrimPunct => s.trim(),
    }
}

fn trimmed_equal(a: &str, b: &str, mode: MatchMode) -> bool {
    match mode {
        MatchMode::Exact | MatchMode::TrimEnd | MatchMode::Trim => a == b,
        MatchMode::TrimEndPunct | MatchMode::TrimPunct => a
            .chars()
            .map(mapped_character)
            .eq(b.chars().map(mapped_character)),
    }
}

#[derive(Clone, Copy)]
struct MatchContext<'a, 'b> {
    lines: &'b [OrigLine<'a>],
    body_len: usize,
    shown_path: &'b str,
}

struct BlockScratch<'a> {
    old_count: usize,
    old_lines: Option<Vec<&'a str>>,
    old_lines_trim: TrimLevel,
    lps: Option<Vec<usize>>,
    retained: usize,
}

impl<'a> BlockScratch<'a> {
    fn prepare_old_lines(
        &mut self,
        block: &UpdateBlock<'a>,
        mode: MatchMode,
        budget: &mut ApplyBudget<'_>,
    ) -> Result<(), ApplyError> {
        let want = trim_level(mode);
        match &mut self.old_lines {
            None => {
                let (mut old_lines, new_retained) = reserve_exact_vec::<&'a str>(
                    self.old_count,
                    budget.lease,
                    self.retained,
                    block.line,
                    budget.memory_limit,
                )?;
                for line in &block.lines {
                    match *line {
                        PatchLine::Context(text) | PatchLine::Remove(text) => {
                            old_lines.push(trim_for_mode(text, mode));
                        }
                        PatchLine::Add(_) => {}
                    }
                }
                self.retained = new_retained;
                self.old_lines = Some(old_lines);
                self.old_lines_trim = want;
            }
            Some(lines) if self.old_lines_trim != want => {
                match (self.old_lines_trim, want) {
                    (TrimLevel::Raw, TrimLevel::TrimEnd | TrimLevel::Trim)
                    | (TrimLevel::TrimEnd, TrimLevel::Trim) => {
                        for line in lines.iter_mut() {
                            *line = trim_for_mode(line, mode);
                        }
                    }
                    _ => {
                        // Refill from original patch slices when Phase 2 returns to Exact.
                        lines.clear();
                        for line in &block.lines {
                            match *line {
                                PatchLine::Context(text) | PatchLine::Remove(text) => {
                                    lines.push(trim_for_mode(text, mode));
                                }
                                PatchLine::Add(_) => {}
                            }
                        }
                    }
                }
                self.old_lines_trim = want;
            }
            Some(_) => {}
        }
        Ok(())
    }

    fn ensure_lps(&mut self, line: usize, budget: &mut ApplyBudget<'_>) -> Result<(), ApplyError> {
        if self.lps.is_some() {
            return Ok(());
        }
        let (mut lps, new_retained) = reserve_exact_vec::<usize>(
            self.old_count,
            budget.lease,
            self.retained,
            line,
            budget.memory_limit,
        )?;
        lps.resize(self.old_count, 0);
        self.retained = new_retained;
        self.lps = Some(lps);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FirstAnchor {
    Unmatched,
    Exact,
    Fuzzy,
}

struct BodyMiss {
    err: ApplyError,
    probe_cursor: usize,
    can_probe: bool,
}

enum BlockResolveError {
    AnchorNotFound(ApplyError),
    BodyNotFound(BodyMiss),
    AnchorAmbiguous(ApplyError),
    SkippedSameCursor,
    Hard(ApplyError),
}

fn find_unique_anchor(
    ctx: MatchContext<'_, '_>,
    cursor: usize,
    anchor: Anchor<'_>,
    budget: &mut ApplyBudget<'_>,
) -> Result<(usize, MatchMode), BlockResolveError> {
    let shown_path = ctx.shown_path;
    if cursor >= ctx.lines.len() {
        return Err(BlockResolveError::AnchorNotFound(ApplyError::edit_failed(
            anchor.line,
            format!("Anchor not found in {shown_path}."),
        )));
    }
    let scan_bytes = ctx.body_len - ctx.lines[cursor].start_byte;
    for &mode in ANCHOR_MODES {
        charge_work(budget, scan_bytes, anchor.line, shown_path)
            .map_err(BlockResolveError::Hard)?;
        let needle = trim_for_mode(anchor.text, mode);
        let mut found = None;
        let mut count = 0usize;
        for (offset, orig) in ctx.lines[cursor..].iter().enumerate() {
            if trimmed_equal(trim_for_mode(orig.text, mode), needle, mode) {
                if found.is_none() {
                    found = Some(cursor + offset);
                }
                count += 1;
                if count >= 2 {
                    break;
                }
            }
        }
        match count {
            0 => continue,
            1 => return Ok((found.expect("single anchor"), mode)),
            _ => {
                return Err(BlockResolveError::AnchorAmbiguous(ApplyError::edit_failed(
                    anchor.line,
                    format!("Anchor matched multiple lines in {shown_path}."),
                )));
            }
        }
    }
    Err(BlockResolveError::AnchorNotFound(ApplyError::edit_failed(
        anchor.line,
        format!("Anchor not found in {shown_path}."),
    )))
}

fn kmp_search(
    lines: &[OrigLine<'_>],
    cursor: usize,
    old_lines: &[&str],
    lps: &mut [usize],
    mode: MatchMode,
    stop_at: usize,
) -> (Option<usize>, usize) {
    debug_assert_eq!(lps.len(), old_lines.len());
    debug_assert!(!old_lines.is_empty());

    // Recompute LPS for the active tier so looser equivalence never skips overlapping matches.
    lps[0] = 0;
    let mut matched = 0usize;
    for i in 1..old_lines.len() {
        while matched > 0 && !trimmed_equal(old_lines[i], old_lines[matched], mode) {
            matched = lps[matched - 1];
        }
        if trimmed_equal(old_lines[i], old_lines[matched], mode) {
            matched += 1;
        }
        lps[i] = matched;
    }

    matched = 0;
    let mut first_match = None;
    let mut match_count = 0usize;
    for (rel_idx, orig_line) in lines[cursor..].iter().enumerate() {
        let cur = trim_for_mode(orig_line.text, mode);
        while matched > 0 && !trimmed_equal(cur, old_lines[matched], mode) {
            matched = lps[matched - 1];
        }
        if trimmed_equal(cur, old_lines[matched], mode) {
            matched += 1;
        }
        if matched == old_lines.len() {
            let cand_start = cursor + rel_idx + 1 - old_lines.len();
            if first_match.is_none() {
                first_match = Some(cand_start);
            }
            match_count += 1;
            if match_count >= stop_at {
                break;
            }
            matched = lps[matched - 1];
        }
    }
    (first_match, match_count)
}

fn find_unique_pattern<'a>(
    ctx: MatchContext<'a, '_>,
    cursor: usize,
    block: &UpdateBlock<'a>,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> Result<usize, BlockResolveError> {
    let shown_path = ctx.shown_path;
    let block_line = block.line;
    let old_count = scratch.old_count;
    if block.is_eof {
        let Some(start) = ctx
            .lines
            .len()
            .checked_sub(old_count)
            .filter(|&s| s >= cursor)
        else {
            return Err(BlockResolveError::BodyNotFound(BodyMiss {
                err: ApplyError::edit_failed(
                    block_line,
                    format!("Patch context not found before end of file in {shown_path}."),
                ),
                probe_cursor: cursor,
                can_probe: false,
            }));
        };
        let scan_bytes = ctx.body_len - ctx.lines[start].start_byte;
        for &mode in BODY_MODES {
            charge_work(budget, scan_bytes, block_line, shown_path)
                .map_err(BlockResolveError::Hard)?;
            scratch
                .prepare_old_lines(block, mode, budget)
                .map_err(BlockResolveError::Hard)?;
            let old_lines = scratch.old_lines.as_deref().expect("old_lines initialized");
            if ctx.lines[start..]
                .iter()
                .zip(old_lines)
                .all(|(orig, &pat)| trimmed_equal(trim_for_mode(orig.text, mode), pat, mode))
            {
                return Ok(start);
            }
        }
        return Err(BlockResolveError::BodyNotFound(BodyMiss {
            err: ApplyError::edit_failed(
                block_line,
                format!("Patch context did not match at end of file in {shown_path}."),
            ),
            probe_cursor: cursor,
            can_probe: true,
        }));
    }

    if old_count > ctx.lines.len().saturating_sub(cursor) {
        return Err(BlockResolveError::BodyNotFound(BodyMiss {
            err: ApplyError::edit_failed(
                block_line,
                format!("Patch context not found in {shown_path}."),
            ),
            probe_cursor: cursor,
            can_probe: false,
        }));
    }

    let scan_bytes = ctx.body_len - ctx.lines[cursor].start_byte;
    for &mode in BODY_MODES {
        charge_work(budget, scan_bytes, block_line, shown_path).map_err(BlockResolveError::Hard)?;
        scratch
            .prepare_old_lines(block, mode, budget)
            .map_err(BlockResolveError::Hard)?;
        scratch
            .ensure_lps(block_line, budget)
            .map_err(BlockResolveError::Hard)?;
        let old_lines = scratch.old_lines.as_deref().expect("old_lines initialized");
        let lps = scratch.lps.as_deref_mut().expect("lps initialized");
        let (first_match, match_count) = kmp_search(ctx.lines, cursor, old_lines, lps, mode, 2);
        match match_count {
            0 => continue,
            1 => return Ok(first_match.expect("single match")),
            _ => {
                return Err(BlockResolveError::Hard(ApplyError::edit_failed(
                    block_line,
                    format!(
                        "Patch context matched multiple locations in {shown_path}; add more context."
                    ),
                )));
            }
        }
    }

    Err(BlockResolveError::BodyNotFound(BodyMiss {
        err: ApplyError::edit_failed(
            block_line,
            format!("Patch context not found in {shown_path}."),
        ),
        probe_cursor: cursor,
        can_probe: true,
    }))
}

fn resolve_block<'a, 'b>(
    ctx: MatchContext<'a, '_>,
    start_cursor: usize,
    block: &'b UpdateBlock<'a>,
    skip_body_at_cursor: Option<usize>,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> Result<(ApplyOp<'a, 'b>, usize), (BlockResolveError, FirstAnchor)> {
    let mut local_cursor = start_cursor;
    let mut first_anchor = FirstAnchor::Unmatched;

    for (idx, &anchor) in block.anchors.iter().enumerate() {
        let (pos, mode) = find_unique_anchor(ctx, local_cursor, anchor, budget)
            .map_err(|err| (err, first_anchor))?;
        if idx == 0 {
            first_anchor = if mode == MatchMode::Exact {
                FirstAnchor::Exact
            } else {
                FirstAnchor::Fuzzy
            };
        }
        local_cursor = pos + 1;
    }

    if scratch.old_count == 0 {
        return if !block.anchors.is_empty() {
            if block.is_eof && local_cursor != ctx.lines.len() {
                return Err((
                    BlockResolveError::Hard(ApplyError::edit_failed(
                        block.line,
                        format!(
                            "EOF insertion anchor is not at end of file in {}.",
                            ctx.shown_path
                        ),
                    )),
                    first_anchor,
                ));
            }
            Ok((
                ApplyOp::Insert {
                    at: local_cursor,
                    block,
                },
                local_cursor,
            ))
        } else {
            Ok((
                ApplyOp::Insert {
                    at: ctx.lines.len(),
                    block,
                },
                ctx.lines.len(),
            ))
        };
    }

    if skip_body_at_cursor == Some(local_cursor) {
        return Err((BlockResolveError::SkippedSameCursor, first_anchor));
    }

    let match_start = find_unique_pattern(ctx, local_cursor, block, budget, scratch)
        .map_err(|err| (err, first_anchor))?;
    Ok((
        ApplyOp::Replace {
            start: match_start,
            len: scratch.old_count,
            block,
        },
        match_start + scratch.old_count,
    ))
}

fn maybe_probe_indentation<'a>(
    ctx: MatchContext<'a, '_>,
    block: &UpdateBlock<'a>,
    miss: BodyMiss,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> ApplyError {
    if !miss.can_probe {
        return miss.err;
    }
    scratch
        .prepare_old_lines(block, MatchMode::TrimPunct, budget)
        .expect("old_lines already leased for probe");
    let old_lines = scratch
        .old_lines
        .as_deref()
        .expect("old_lines initialized for probe");
    let eof_start = block.is_eof.then(|| ctx.lines.len() - old_lines.len());
    let scan_bytes = match eof_start {
        Some(start) => {
            debug_assert!(start >= miss.probe_cursor);
            ctx.body_len - ctx.lines[start].start_byte
        }
        None => ctx.body_len - ctx.lines[miss.probe_cursor].start_byte,
    };
    // An optional diagnostic hint must never turn EDIT_FAILED into LIMIT.
    if scan_bytes > budget.work_limit.saturating_sub(*budget.work_used) {
        return miss.err;
    }
    *budget.work_used += scan_bytes;
    let hit = match eof_start {
        Some(start) => ctx.lines[start..]
            .iter()
            .zip(old_lines)
            .all(|(orig, &pat)| {
                trimmed_equal(
                    trim_for_mode(orig.text, MatchMode::TrimPunct),
                    pat,
                    MatchMode::TrimPunct,
                )
            }),
        None => {
            let lps = scratch
                .lps
                .as_deref_mut()
                .expect("lps initialized for probe");
            let (_, count) = kmp_search(
                ctx.lines,
                miss.probe_cursor,
                old_lines,
                lps,
                MatchMode::TrimPunct,
                1,
            );
            count >= 1
        }
    };
    if hit {
        let shown_path = ctx.shown_path;
        let message = if block.is_eof {
            format!(
                "Patch context did not match at end of file in {shown_path} (matched when ignoring leading indentation; check indentation)."
            )
        } else {
            format!(
                "Patch context not found in {shown_path} (matched when ignoring leading indentation; check indentation)."
            )
        };
        return ApplyError::edit_failed(block.line, message);
    }
    miss.err
}

fn sort_and_check_overlaps(
    ops: &mut [ApplyOp<'_, '_>],
    shown_path: &str,
) -> Result<(), ApplyError> {
    ops.sort_unstable_by_key(|op| match *op {
        ApplyOp::Insert { at, block } => (at, false, block.line),
        ApplyOp::Replace { start, block, .. } => (start, true, block.line),
    });

    // Retain the latest Replace across intervening Inserts so an unanchored EOF append cannot
    // hide an anchored Insert whose anchor line was consumed by that Replace.
    let mut last_replace: Option<(usize, usize, usize)> = None;
    for op in ops.iter() {
        match *op {
            ApplyOp::Replace { start, len, block } => {
                if let Some((_, prev_end, prev_line)) = last_replace
                    && start < prev_end
                {
                    return Err(ApplyError::edit_failed(
                        prev_line.max(block.line),
                        format!("Patch blocks overlap in {shown_path}."),
                    ));
                }
                last_replace = Some((start, start + len, block.line));
            }
            ApplyOp::Insert { at, block } => {
                if let Some((s, e, prev_line)) = last_replace {
                    let overlaps = if block.anchors.is_empty() {
                        s < at && at < e
                    } else {
                        s < at && at <= e
                    };
                    if overlaps {
                        return Err(ApplyError::edit_failed(
                            prev_line.max(block.line),
                            format!("Patch blocks overlap in {shown_path}."),
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

fn match_all_blocks<'a, 'b>(
    lines: &[OrigLine<'a>],
    body_len: usize,
    blocks: &'b [UpdateBlock<'a>],
    target: TargetInfo<'_>,
    budget: &mut ApplyBudget<'_>,
    retained: &mut usize,
) -> Result<Vec<ApplyOp<'a, 'b>>, ApplyError> {
    let ctx = MatchContext {
        lines,
        body_len,
        shown_path: target.shown_path,
    };
    let (mut ops, new_retained) = reserve_exact_vec::<ApplyOp<'a, 'b>>(
        blocks.len(),
        budget.lease,
        *retained,
        target.header_line,
        budget.memory_limit,
    )?;
    *retained = new_retained;
    let mut cursor = 0usize;

    for block in blocks {
        let old_count = block
            .lines
            .iter()
            .filter(|line| matches!(line, PatchLine::Context(_) | PatchLine::Remove(_)))
            .count();
        let mut scratch = BlockScratch {
            old_count,
            old_lines: None,
            old_lines_trim: TrimLevel::Raw,
            lps: None,
            retained: *retained,
        };

        let resolved = match resolve_block(ctx, cursor, block, None, budget, &mut scratch) {
            Ok(ok) => Ok(ok),
            Err((BlockResolveError::AnchorAmbiguous(err) | BlockResolveError::Hard(err), _)) => {
                Err(err)
            }
            Err((BlockResolveError::SkippedSameCursor, _)) => {
                unreachable!("Phase 1 passes skip_body_at_cursor = None")
            }
            Err((BlockResolveError::AnchorNotFound(err), first_anchor)) => {
                if cursor == 0 || first_anchor == FirstAnchor::Exact {
                    Err(err)
                } else {
                    match resolve_block(ctx, 0, block, None, budget, &mut scratch) {
                        Ok(ok) => Ok(ok),
                        Err((BlockResolveError::BodyNotFound(miss), _)) => Err(
                            maybe_probe_indentation(ctx, block, miss, budget, &mut scratch),
                        ),
                        Err((
                            BlockResolveError::AnchorAmbiguous(p2_err)
                            | BlockResolveError::AnchorNotFound(p2_err),
                            _,
                        )) => {
                            if first_anchor == FirstAnchor::Fuzzy {
                                Err(err)
                            } else {
                                Err(p2_err)
                            }
                        }
                        Err((BlockResolveError::Hard(p2_err), _)) => Err(p2_err),
                        Err((BlockResolveError::SkippedSameCursor, _)) => {
                            unreachable!(
                                "AnchorNotFound fallback passes skip_body_at_cursor = None"
                            )
                        }
                    }
                }
            }
            Err((BlockResolveError::BodyNotFound(p1_miss), first_anchor)) => {
                let skip_phase2 = cursor == 0
                    || first_anchor == FirstAnchor::Exact
                    || (block.anchors.is_empty()
                        && block.is_eof
                        && (lines.len() < old_count || lines.len() - old_count >= cursor));
                if skip_phase2 {
                    Err(maybe_probe_indentation(
                        ctx,
                        block,
                        p1_miss,
                        budget,
                        &mut scratch,
                    ))
                } else {
                    let skip_body = (!block.anchors.is_empty()).then_some(p1_miss.probe_cursor);
                    match resolve_block(ctx, 0, block, skip_body, budget, &mut scratch) {
                        Ok(ok) => Ok(ok),
                        Err((
                            BlockResolveError::SkippedSameCursor
                            | BlockResolveError::AnchorAmbiguous(_)
                            | BlockResolveError::AnchorNotFound(_),
                            _,
                        )) => Err(maybe_probe_indentation(
                            ctx,
                            block,
                            p1_miss,
                            budget,
                            &mut scratch,
                        )),
                        Err((BlockResolveError::BodyNotFound(p2_miss), _)) => Err(
                            maybe_probe_indentation(ctx, block, p2_miss, budget, &mut scratch),
                        ),
                        Err((BlockResolveError::Hard(p2_err), _)) => Err(p2_err),
                    }
                }
            }
        };

        drop(scratch);
        budget.lease.shrink_to(*retained);

        let (op, next_cursor) = resolved?;
        ops.push(op);
        cursor = next_cursor;
    }

    sort_and_check_overlaps(&mut ops, ctx.shown_path)?;
    Ok(ops)
}

fn assemble_output_lines<'a>(
    lines: &[OrigLine<'a>],
    ops: &[ApplyOp<'a, '_>],
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<Vec<OutLine<'a>>, ApplyError> {
    let mut removed = 0usize;
    let mut added = 0usize;
    for op in ops {
        match op {
            ApplyOp::Insert { block, .. } => {
                added = added
                    .checked_add(block.lines.len())
                    .ok_or_else(|| ApplyError::overload(header_line, memory_limit))?;
            }
            ApplyOp::Replace { len, block, .. } => {
                removed = removed
                    .checked_add(*len)
                    .ok_or_else(|| ApplyError::overload(header_line, memory_limit))?;
                for line in &block.lines {
                    match line {
                        PatchLine::Context(_) | PatchLine::Add(_) => {
                            added = added
                                .checked_add(1)
                                .ok_or_else(|| ApplyError::overload(header_line, memory_limit))?;
                        }
                        PatchLine::Remove(_) => {}
                    }
                }
            }
        }
    }
    let out_len = lines
        .len()
        .checked_sub(removed)
        .and_then(|n| n.checked_add(added))
        .ok_or_else(|| ApplyError::overload(header_line, memory_limit))?;
    let (mut out, new_retained) =
        reserve_exact_vec::<OutLine<'a>>(out_len, lease, *retained, header_line, memory_limit)?;
    *retained = new_retained;
    let mut orig_idx = 0usize;
    for op in ops {
        let op_pos = match *op {
            ApplyOp::Insert { at, .. } => at,
            ApplyOp::Replace { start, .. } => start,
        };
        for orig in &lines[orig_idx..op_pos] {
            out.push(OutLine {
                text: orig.text,
                copied_sep: orig.sep,
            });
        }
        orig_idx = op_pos;
        match *op {
            ApplyOp::Insert { block, .. } => {
                for line in &block.lines {
                    if let PatchLine::Add(text) = *line {
                        out.push(OutLine {
                            text,
                            copied_sep: None,
                        });
                    }
                }
            }
            ApplyOp::Replace { len, block, .. } => {
                let mut consume = orig_idx;
                for line in &block.lines {
                    match *line {
                        PatchLine::Context(_) => {
                            let orig = lines[consume];
                            consume += 1;
                            out.push(OutLine {
                                text: orig.text,
                                copied_sep: orig.sep,
                            });
                        }
                        PatchLine::Remove(_) => {
                            consume += 1;
                        }
                        PatchLine::Add(text) => {
                            out.push(OutLine {
                                text,
                                copied_sep: None,
                            });
                        }
                    }
                }
                debug_assert_eq!(consume, orig_idx + len);
                orig_idx = consume;
            }
        }
    }
    for orig in &lines[orig_idx..] {
        out.push(OutLine {
            text: orig.text,
            copied_sep: orig.sep,
        });
    }
    Ok(out)
}

fn line_separator(
    index: usize,
    out_len: usize,
    item: OutLine<'_>,
    prev_sep: Option<Eol>,
    had_final_newline: bool,
    originally_empty: bool,
    default_eol: Eol,
) -> Option<Eol> {
    let base =
        if index + 1 < out_len || had_final_newline || originally_empty || item.text.is_empty() {
            Some(item.copied_sep.unwrap_or(default_eol))
        } else {
            None
        };
    match (prev_sep, base) {
        (Some(Eol::Cr), Some(Eol::Lf)) if item.text.is_empty() => Some(Eol::CrLf),
        _ => base,
    }
}

fn apply_update_blocks_inner<'a>(
    original: &'a str,
    blocks: &[UpdateBlock<'a>],
    has_move: bool,
    target: TargetInfo<'_>,
    budget: &mut ApplyBudget<'_>,
    baseline: usize,
) -> Result<String, ApplyError> {
    let header_line = target.header_line;
    let shown_path = target.shown_path;
    if original.as_bytes().contains(&0) {
        return Err(ApplyError::io(
            header_line,
            format!("Cannot update {shown_path}: file contains NUL bytes."),
        ));
    }

    let (has_bom, body) = match original.strip_prefix('\u{feff}') {
        Some(rest) => (true, rest),
        None => (false, original),
    };
    let originally_empty = body.is_empty();
    let mut retained = baseline;

    let (lines, had_final_newline, default_eol) = index_original_lines(
        body,
        header_line,
        budget.lease,
        &mut retained,
        budget.memory_limit,
    )?;

    let ops = match_all_blocks(&lines, body.len(), blocks, target, budget, &mut retained)?;

    let out = assemble_output_lines(
        &lines,
        &ops,
        header_line,
        budget.lease,
        &mut retained,
        budget.memory_limit,
    )?;

    let bom_len = if has_bom { "\u{feff}".len() } else { 0 };
    let mut byte_len = Some(bom_len);
    let mut prev_sep = None;
    for (idx, &item) in out.iter().enumerate() {
        let sep = line_separator(
            idx,
            out.len(),
            item,
            prev_sep,
            had_final_newline,
            originally_empty,
            default_eol,
        );
        byte_len = byte_len
            .and_then(|n| n.checked_add(item.text.len()))
            .and_then(|n| n.checked_add(sep.map_or(0, |s| s.as_str().len())));
        prev_sep = sep;
    }

    let total_bytes =
        byte_len.ok_or_else(|| ApplyError::overload(header_line, budget.memory_limit))?;
    let peak = reserve_bytes(
        budget.lease,
        retained,
        Some(total_bytes),
        header_line,
        budget.memory_limit,
    )?;

    let mut result = String::new();
    if total_bytes > 0 {
        result
            .try_reserve_exact(total_bytes)
            .map_err(|_| ApplyError::overload(header_line, budget.memory_limit))?;
        let actual = retained
            .checked_add(result.capacity())
            .ok_or_else(|| ApplyError::overload(header_line, budget.memory_limit))?;
        if actual > peak && !budget.lease.try_resize(actual) {
            return Err(ApplyError::overload(header_line, budget.memory_limit));
        }
    }
    if has_bom {
        result.push('\u{feff}');
    }
    let mut prev_sep = None;
    for (idx, &item) in out.iter().enumerate() {
        let sep = line_separator(
            idx,
            out.len(),
            item,
            prev_sep,
            had_final_newline,
            originally_empty,
            default_eol,
        );
        result.push_str(item.text);
        if let Some(sep) = sep {
            result.push_str(sep.as_str());
        }
        prev_sep = sep;
    }

    drop(out);
    drop(ops);
    drop(lines);

    if result == original && !has_move {
        return Err(ApplyError::edit_failed(
            header_line,
            format!("Patch produced no changes in {shown_path}."),
        ));
    }

    Ok(result)
}
