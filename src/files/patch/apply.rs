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

impl TrimLevel {
    fn trim(self, s: &str) -> &str {
        match self {
            Self::Raw => s,
            Self::TrimEnd => s.trim_end(),
            Self::Trim => s.trim(),
        }
    }
}

fn trim_level(mode: MatchMode) -> TrimLevel {
    match mode {
        MatchMode::Exact => TrimLevel::Raw,
        MatchMode::TrimEnd | MatchMode::TrimEndPunct => TrimLevel::TrimEnd,
        MatchMode::Trim | MatchMode::TrimPunct => TrimLevel::Trim,
    }
}

fn trim_for_mode(s: &str, mode: MatchMode) -> &str {
    trim_level(mode).trim(s)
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
                    if let PatchLine::Context(text) | PatchLine::Remove(text) = *line {
                        old_lines.push(trim_for_mode(text, mode));
                    }
                }
                self.retained = new_retained;
                self.old_lines = Some(old_lines);
                self.old_lines_trim = want;
            }
            Some(lines) if self.old_lines_trim != want => {
                debug_assert!(
                    matches!(
                        (self.old_lines_trim, want),
                        (TrimLevel::Raw, TrimLevel::TrimEnd | TrimLevel::Trim)
                            | (TrimLevel::TrimEnd, TrimLevel::Trim)
                    ),
                    "BlockScratch trim level must only widen monotonically"
                );
                for line in lines.iter_mut() {
                    *line = want.trim(line);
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

#[derive(Clone, Copy)]
enum BodyMissKind {
    EofBeforeEnd,
    EofMismatch,
    NotFound,
}

impl BodyMissKind {
    fn into_error(self, line: usize, shown_path: &str, indent_hint: bool) -> ApplyError {
        let suffix = if indent_hint {
            " (matched when ignoring leading indentation; check indentation)."
        } else {
            "."
        };
        let message = match self {
            Self::EofBeforeEnd => {
                format!("Patch context not found before end of file in {shown_path}{suffix}")
            }
            Self::EofMismatch => {
                format!("Patch context did not match at end of file in {shown_path}{suffix}")
            }
            Self::NotFound => format!("Patch context not found in {shown_path}{suffix}"),
        };
        ApplyError::edit_failed(line, message)
    }
}

fn range_bytes(ctx: MatchContext<'_, '_>, start: usize, end: usize) -> usize {
    if start >= end {
        return 0;
    }
    let end_byte = if end >= ctx.lines.len() {
        ctx.body_len
    } else {
        ctx.lines[end].start_byte
    };
    end_byte - ctx.lines[start].start_byte
}

fn scan_anchor_range(
    ctx: MatchContext<'_, '_>,
    start: usize,
    end: usize,
    anchor: Anchor<'_>,
    mode: MatchMode,
    budget: &mut ApplyBudget<'_>,
) -> Result<Option<usize>, ApplyError> {
    if start >= end {
        return Ok(None);
    }
    charge_work(
        budget,
        range_bytes(ctx, start, end),
        anchor.line,
        ctx.shown_path,
    )?;
    let needle = trim_for_mode(anchor.text, mode);
    let mut found = None;
    let mut count = 0usize;
    for (offset, orig) in ctx.lines[start..end].iter().enumerate() {
        if trimmed_equal(trim_for_mode(orig.text, mode), needle, mode) {
            if found.is_none() {
                found = Some(start + offset);
            }
            count += 1;
            if count >= 2 {
                return Err(ApplyError::edit_failed(
                    anchor.line,
                    format!("Anchor matched multiple lines in {}.", ctx.shown_path),
                ));
            }
        }
    }
    Ok(found)
}

fn find_unique_anchor(
    ctx: MatchContext<'_, '_>,
    cursor: usize,
    anchor: Anchor<'_>,
    allow_prefix: bool,
    budget: &mut ApplyBudget<'_>,
) -> Result<usize, ApplyError> {
    let len = ctx.lines.len();
    if len == 0 || (!allow_prefix && cursor >= len) {
        return Err(ApplyError::edit_failed(
            anchor.line,
            format!("Anchor not found in {}.", ctx.shown_path),
        ));
    }
    let prefix_end = if allow_prefix { cursor.min(len) } else { 0 };
    for &mode in ANCHOR_MODES {
        if let Some(pos) = scan_anchor_range(ctx, cursor, len, anchor, mode, budget)? {
            return Ok(pos);
        }
        if let Some(pos) = scan_anchor_range(ctx, 0, prefix_end, anchor, mode, budget)? {
            return Ok(pos);
        }
    }
    Err(ApplyError::edit_failed(
        anchor.line,
        format!("Anchor not found in {}.", ctx.shown_path),
    ))
}

fn build_lps(old_lines: &[&str], lps: &mut [usize], mode: MatchMode) {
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
}

fn kmp_search(
    lines: &[OrigLine<'_>],
    start: usize,
    end: usize,
    old_lines: &[&str],
    lps: &[usize],
    mode: MatchMode,
    stop_at: usize,
) -> (Option<usize>, usize) {
    let mut matched = 0usize;
    let mut first_match = None;
    let mut match_count = 0usize;
    for (rel_idx, orig_line) in lines[start..end].iter().enumerate() {
        let cur = trim_for_mode(orig_line.text, mode);
        while matched > 0 && !trimmed_equal(cur, old_lines[matched], mode) {
            matched = lps[matched - 1];
        }
        if trimmed_equal(cur, old_lines[matched], mode) {
            matched += 1;
        }
        if matched == old_lines.len() {
            let cand_start = start + rel_idx + 1 - old_lines.len();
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
    allow_prefix: bool,
    block: &UpdateBlock<'a>,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> Result<usize, ApplyError> {
    let shown_path = ctx.shown_path;
    let block_line = block.line;
    let old_count = scratch.old_count;
    let len = ctx.lines.len();
    let min_cursor = if allow_prefix { 0 } else { cursor };
    if block.is_eof {
        let Some(start) = len.checked_sub(old_count).filter(|&s| s >= min_cursor) else {
            return Err(BodyMissKind::EofBeforeEnd.into_error(block_line, shown_path, false));
        };
        let scan_bytes = range_bytes(ctx, start, len);
        for &mode in BODY_MODES {
            charge_work(budget, scan_bytes, block_line, shown_path)?;
            scratch.prepare_old_lines(block, mode, budget)?;
            let old_lines = scratch.old_lines.as_deref().expect("old_lines initialized");
            if ctx.lines[start..]
                .iter()
                .zip(old_lines)
                .all(|(orig, &pat)| trimmed_equal(trim_for_mode(orig.text, mode), pat, mode))
            {
                return Ok(start);
            }
        }
        return Err(maybe_probe_indentation(
            ctx,
            block,
            BodyMissKind::EofMismatch,
            start,
            budget,
            scratch,
        ));
    }

    if old_count > len.saturating_sub(min_cursor) {
        return Err(BodyMissKind::NotFound.into_error(block_line, shown_path, false));
    }

    let has_forward = old_count <= len.saturating_sub(cursor);
    let prefix_end = if allow_prefix && cursor > 0 {
        cursor.saturating_add(old_count - 1).min(len)
    } else {
        0
    };
    let has_prefix = prefix_end >= old_count;
    debug_assert!(has_forward || has_prefix);

    for &mode in BODY_MODES {
        let mut prepared = false;
        for (start, end) in [
            (cursor, if has_forward { len } else { cursor }),
            (0, if has_prefix { prefix_end } else { 0 }),
        ] {
            if start >= end {
                continue;
            }
            charge_work(budget, range_bytes(ctx, start, end), block_line, shown_path)?;
            if !prepared {
                scratch.prepare_old_lines(block, mode, budget)?;
                scratch.ensure_lps(block_line, budget)?;
                let old_lines = scratch.old_lines.as_deref().expect("old_lines initialized");
                let lps = scratch.lps.as_deref_mut().expect("lps initialized");
                build_lps(old_lines, lps, mode);
                prepared = true;
            }
            let old_lines = scratch.old_lines.as_deref().expect("old_lines initialized");
            let lps = scratch.lps.as_deref().expect("lps initialized");
            let (first_match, match_count) =
                kmp_search(ctx.lines, start, end, old_lines, lps, mode, 2);
            match match_count {
                0 => {}
                1 => return Ok(first_match.expect("single match")),
                _ => {
                    return Err(ApplyError::edit_failed(
                        block_line,
                        format!(
                            "Patch context matched multiple locations in {shown_path}; add more context."
                        ),
                    ));
                }
            }
        }
    }

    Err(maybe_probe_indentation(
        ctx,
        block,
        BodyMissKind::NotFound,
        min_cursor,
        budget,
        scratch,
    ))
}

fn resolve_block<'a, 'b>(
    ctx: MatchContext<'a, '_>,
    cursor: usize,
    block: &'b UpdateBlock<'a>,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> Result<(ApplyOp<'a, 'b>, usize), ApplyError> {
    let mut local_cursor = cursor;

    for (idx, &anchor) in block.anchors.iter().enumerate() {
        let pos = find_unique_anchor(ctx, local_cursor, anchor, idx == 0, budget)?;
        local_cursor = pos + 1;
    }

    if scratch.old_count == 0 {
        return if !block.anchors.is_empty() {
            if block.is_eof && local_cursor != ctx.lines.len() {
                return Err(ApplyError::edit_failed(
                    block.line,
                    format!(
                        "EOF insertion anchor is not at end of file in {}.",
                        ctx.shown_path
                    ),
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

    let match_start = find_unique_pattern(
        ctx,
        local_cursor,
        block.anchors.is_empty(),
        block,
        budget,
        scratch,
    )?;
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
    kind: BodyMissKind,
    probe_cursor: usize,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> ApplyError {
    let eof_start = block.is_eof.then(|| ctx.lines.len() - scratch.old_count);
    let scan_bytes = match eof_start {
        Some(start) => {
            debug_assert_eq!(start, probe_cursor);
            range_bytes(ctx, start, ctx.lines.len())
        }
        None => range_bytes(ctx, probe_cursor, ctx.lines.len()),
    };
    // An optional diagnostic hint must never turn EDIT_FAILED into LIMIT.
    if scan_bytes > budget.work_limit.saturating_sub(*budget.work_used) {
        return kind.into_error(block.line, ctx.shown_path, false);
    }
    *budget.work_used += scan_bytes;
    scratch
        .prepare_old_lines(block, MatchMode::TrimPunct, budget)
        .expect("old_lines already leased for probe");
    let old_lines = scratch
        .old_lines
        .as_deref()
        .expect("old_lines initialized for probe");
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
            build_lps(old_lines, lps, MatchMode::TrimPunct);
            let (_, count) = kmp_search(
                ctx.lines,
                probe_cursor,
                ctx.lines.len(),
                old_lines,
                lps,
                MatchMode::TrimPunct,
                1,
            );
            count >= 1
        }
    };
    kind.into_error(block.line, ctx.shown_path, hit)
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

        let resolved = resolve_block(ctx, cursor, block, budget, &mut scratch);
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
