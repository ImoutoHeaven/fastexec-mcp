//! Pure in-memory matching and exact byte reconstruction for patch updates.

use super::super::edit::mapped_character;
use super::super::encoding::{
    DecodeError, EncodeError, Eol, decode_strict_leased, encode_strict_into, extend_leased,
    split_lines_lockstep,
};
use super::super::path::bounded_path_hint;
use super::diag::{self, MatchHits, OutOfRangeKind};
use super::parse::{Anchor, PatchLine, UpdateBlock};
use crate::lease::Lease;
use encoding_rs::Encoding;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyErrorKind {
    Validation,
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
    fn validation(line: usize, message: impl Into<String>) -> Self {
        Self {
            kind: ApplyErrorKind::Validation,
            message: message.into(),
            line: Some(line),
        }
    }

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

#[derive(Debug, Clone, Copy)]
struct OrigLine<'orig, 'text> {
    text: &'text str,
    raw: &'orig [u8],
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
enum OutLine<'orig, 'patch> {
    Orig {
        raw: &'orig [u8],
        copied_sep: Option<Eol>,
    },
    Added {
        text: &'patch str,
        line: usize,
    },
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

pub(crate) fn apply_update_blocks(
    original_raw: &[u8],
    encoding: &'static Encoding,
    blocks: &[UpdateBlock<'_>],
    has_move: bool,
    header_line: usize,
    shown_path: &str,
    budget: &mut ApplyBudget<'_>,
) -> Result<Vec<u8>, ApplyError> {
    let baseline = budget.lease.bytes();
    let shown_hint = bounded_path_hint(shown_path);
    let target = TargetInfo {
        header_line,
        shown_path: &shown_hint,
    };
    let res = apply_update_blocks_inner(
        original_raw,
        encoding,
        blocks,
        has_move,
        target,
        budget,
        baseline,
    );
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

fn index_original_lines<'orig, 'text>(
    raw_body: &'orig [u8],
    utf8_body: &'text str,
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(Vec<OrigLine<'orig, 'text>>, bool, Eol), ApplyError> {
    let line_count = count_logical_lines(raw_body);
    let (mut lines, new_retained) = reserve_exact_vec::<OrigLine<'orig, 'text>>(
        line_count,
        lease,
        *retained,
        header_line,
        memory_limit,
    )?;
    *retained = new_retained;
    if raw_body.is_empty() {
        return Ok((lines, false, Eol::Lf));
    }

    for item in split_lines_lockstep(raw_body, utf8_body) {
        lines.push(OrigLine {
            text: &utf8_body[item.utf8_start..item.utf8_end],
            raw: &raw_body[item.raw_start..item.raw_end],
            sep: item.sep,
            start_byte: item.utf8_start,
        });
    }

    let had_final_newline = lines.last().is_some_and(|l| l.sep.is_some());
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
struct MatchContext<'orig, 'text, 'b> {
    lines: &'b [OrigLine<'orig, 'text>],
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
    fn prefix(self, shown_path: &str) -> String {
        match self {
            Self::EofBeforeEnd => {
                format!("Patch context not found before end of file in {shown_path}")
            }
            Self::EofMismatch => {
                format!("Patch context did not match at end of file in {shown_path}")
            }
            Self::NotFound => format!("Patch context not found in {shown_path}"),
        }
    }

    fn into_plain_error(self, line: usize, shown_path: &str) -> ApplyError {
        ApplyError::edit_failed(line, format!("{}.", self.prefix(shown_path)))
    }
}

fn range_bytes(ctx: MatchContext<'_, '_, '_>, start: usize, end: usize) -> usize {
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

fn anchor_not_found_error(anchor: Anchor<'_>, shown_path: &str) -> ApplyError {
    ApplyError::edit_failed(
        anchor.line,
        diag::format_anchor_not_found(anchor.text, shown_path),
    )
}

fn scan_anchor_range(
    ctx: MatchContext<'_, '_, '_>,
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
    let mut hits = MatchHits::default();
    for (offset, orig) in ctx.lines[start..end].iter().enumerate() {
        if trimmed_equal(trim_for_mode(orig.text, mode), needle, mode) {
            if found.is_none() {
                found = Some(start + offset);
            }
            hits.push(start + offset + 1);
        }
    }
    if hits.total >= 2 {
        return Err(ApplyError::edit_failed(
            anchor.line,
            diag::format_ambiguous_anchor(ctx.shown_path, &hits),
        ));
    }
    Ok(found)
}

fn find_unique_anchor(
    ctx: MatchContext<'_, '_, '_>,
    cursor: usize,
    anchor: Anchor<'_>,
    allow_prefix: bool,
    budget: &mut ApplyBudget<'_>,
) -> Result<usize, ApplyError> {
    let len = ctx.lines.len();
    if len == 0 || (!allow_prefix && cursor >= len) {
        return Err(anchor_not_found_error(anchor, ctx.shown_path));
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
    Err(anchor_not_found_error(anchor, ctx.shown_path))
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
    lines: &[OrigLine<'_, '_>],
    start: usize,
    end: usize,
    old_lines: &[&str],
    lps: &[usize],
    mode: MatchMode,
    stop_at: usize,
) -> MatchHits {
    let mut matched = 0usize;
    let mut hits = MatchHits::default();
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
            hits.push(cand_start + 1);
            if hits.total >= stop_at {
                break;
            }
            matched = lps[matched - 1];
        }
    }
    hits
}

fn find_unique_pattern<'a>(
    ctx: MatchContext<'_, '_, '_>,
    cursor: usize,
    allow_prefix: bool,
    anchor_file_line: Option<usize>,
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
            return Err(maybe_probe_miss(
                ctx,
                block,
                BodyMissKind::EofBeforeEnd,
                min_cursor,
                anchor_file_line,
                budget,
                scratch,
            ));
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
        return Err(maybe_probe_miss(
            ctx,
            block,
            BodyMissKind::EofMismatch,
            start,
            anchor_file_line,
            budget,
            scratch,
        ));
    }

    if old_count > len.saturating_sub(min_cursor) {
        return Err(maybe_probe_miss(
            ctx,
            block,
            BodyMissKind::NotFound,
            min_cursor,
            anchor_file_line,
            budget,
            scratch,
        ));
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
            let hits = kmp_search(ctx.lines, start, end, old_lines, lps, mode, usize::MAX);
            match hits.total {
                0 => {}
                1 => return Ok(hits.lines[0] - 1),
                _ => {
                    return Err(ApplyError::edit_failed(
                        block_line,
                        diag::format_ambiguous_context(shown_path, &hits),
                    ));
                }
            }
        }
    }

    Err(maybe_probe_miss(
        ctx,
        block,
        BodyMissKind::NotFound,
        min_cursor,
        anchor_file_line,
        budget,
        scratch,
    ))
}

fn resolve_block<'a, 'b>(
    ctx: MatchContext<'_, '_, '_>,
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

    let anchor_file_line = (!block.anchors.is_empty()).then_some(local_cursor);
    let match_start = find_unique_pattern(
        ctx,
        local_cursor,
        block.anchors.is_empty(),
        anchor_file_line,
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

fn probe_out_of_range<'a>(
    ctx: MatchContext<'_, '_, '_>,
    block: &UpdateBlock<'a>,
    out_end: usize,
    out_kind: OutOfRangeKind,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> Option<ApplyError> {
    if scratch.old_count == 0 || out_end < scratch.old_count {
        return None;
    }
    let scan_bytes = range_bytes(ctx, 0, out_end);
    for mode in [MatchMode::TrimEnd, MatchMode::TrimEndPunct] {
        // Optional diagnostic hints must never turn EDIT_FAILED into LIMIT or OVERLOAD.
        if scan_bytes > budget.work_limit.saturating_sub(*budget.work_used) {
            return None;
        }
        if scratch.prepare_old_lines(block, mode, budget).is_err()
            || scratch.ensure_lps(block.line, budget).is_err()
        {
            return None;
        }
        *budget.work_used += scan_bytes;
        let old_lines = scratch.old_lines.as_deref()?;
        let lps = scratch.lps.as_deref_mut()?;
        build_lps(old_lines, lps, mode);
        let hits = kmp_search(ctx.lines, 0, out_end, old_lines, lps, mode, usize::MAX);
        if hits.total >= 1 {
            return Some(ApplyError::edit_failed(
                block.line,
                diag::format_out_of_range_miss(out_kind, ctx.shown_path, &hits),
            ));
        }
    }
    None
}

fn maybe_probe_miss<'a>(
    ctx: MatchContext<'_, '_, '_>,
    block: &UpdateBlock<'a>,
    kind: BodyMissKind,
    probe_cursor: usize,
    anchor_file_line: Option<usize>,
    budget: &mut ApplyBudget<'_>,
    scratch: &mut BlockScratch<'a>,
) -> ApplyError {
    let len = ctx.lines.len();
    let old_count = scratch.old_count;
    let in_range_viable = match kind {
        BodyMissKind::EofBeforeEnd => false,
        BodyMissKind::EofMismatch => true,
        BodyMissKind::NotFound => old_count <= len.saturating_sub(probe_cursor),
    };

    if !block.anchors.is_empty() || block.is_eof {
        let out_probe = match kind {
            BodyMissKind::NotFound => anchor_file_line.map(|anchor_line| {
                let out_end = if in_range_viable {
                    probe_cursor.saturating_add(old_count - 1).min(len)
                } else {
                    len
                };
                (
                    out_end,
                    OutOfRangeKind::NotFound {
                        anchor_file_line: anchor_line,
                    },
                )
            }),
            BodyMissKind::EofMismatch => Some((len.saturating_sub(1), OutOfRangeKind::EofMismatch)),
            BodyMissKind::EofBeforeEnd => {
                Some((len, OutOfRangeKind::EofBeforeEnd { anchor_file_line }))
            }
        };
        if let Some((out_end, out_kind)) = out_probe
            && let Some(err) = probe_out_of_range(ctx, block, out_end, out_kind, budget, scratch)
        {
            return err;
        }
    }

    if !in_range_viable {
        return kind.into_plain_error(block.line, ctx.shown_path);
    }

    let scan_bytes = range_bytes(ctx, probe_cursor, len);
    if scan_bytes > budget.work_limit.saturating_sub(*budget.work_used) {
        return kind.into_plain_error(block.line, ctx.shown_path);
    }
    if scratch
        .prepare_old_lines(block, MatchMode::TrimPunct, budget)
        .is_err()
        || (!block.is_eof && scratch.ensure_lps(block.line, budget).is_err())
    {
        return kind.into_plain_error(block.line, ctx.shown_path);
    }
    *budget.work_used += scan_bytes;

    let old_lines = scratch
        .old_lines
        .as_deref()
        .expect("old_lines initialized for probe");
    let first_match = if block.is_eof {
        ctx.lines[probe_cursor..]
            .iter()
            .zip(old_lines)
            .all(|(orig, &pat)| {
                trimmed_equal(
                    trim_for_mode(orig.text, MatchMode::TrimPunct),
                    pat,
                    MatchMode::TrimPunct,
                )
            })
            .then_some(probe_cursor)
    } else {
        let lps = scratch
            .lps
            .as_deref_mut()
            .expect("lps initialized for probe");
        build_lps(old_lines, lps, MatchMode::TrimPunct);
        let hits = kmp_search(
            ctx.lines,
            probe_cursor,
            len,
            old_lines,
            lps,
            MatchMode::TrimPunct,
            1,
        );
        (hits.total >= 1).then(|| hits.lines[0] - 1)
    };

    let Some(first_match) = first_match else {
        return kind.into_plain_error(block.line, ctx.shown_path);
    };

    let pat_lines = block.lines.iter().filter_map(|line| match *line {
        PatchLine::Context(text) | PatchLine::Remove(text) => Some(text),
        PatchLine::Add(_) => None,
    });
    let pairs = ctx.lines[first_match..]
        .iter()
        .map(|orig| orig.text)
        .zip(pat_lines);
    let message = diag::format_indent_miss(&kind.prefix(ctx.shown_path), first_match + 1, pairs);
    ApplyError::edit_failed(block.line, message)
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
                    let hi = prev_line.max(block.line);
                    let lo = prev_line.min(block.line);
                    return Err(ApplyError::edit_failed(
                        hi,
                        diag::format_replace_overlap(
                            shown_path,
                            hi,
                            lo,
                            start + 1,
                            prev_end.min(start + len),
                        ),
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
                        let hi = prev_line.max(block.line);
                        return Err(ApplyError::edit_failed(
                            hi,
                            diag::format_insert_overlap(
                                shown_path,
                                block.line,
                                prev_line,
                                at,
                                s + 1,
                                e,
                            ),
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

fn match_all_blocks<'a, 'b>(
    lines: &[OrigLine<'_, '_>],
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

fn assemble_output_lines<'orig, 'text, 'patch>(
    lines: &[OrigLine<'orig, 'text>],
    ops: &[ApplyOp<'patch, '_>],
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<Vec<OutLine<'orig, 'patch>>, ApplyError> {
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
    let (mut out, new_retained) = reserve_exact_vec::<OutLine<'orig, 'patch>>(
        out_len,
        lease,
        *retained,
        header_line,
        memory_limit,
    )?;
    *retained = new_retained;
    let mut orig_idx = 0usize;
    for op in ops {
        let op_pos = match *op {
            ApplyOp::Insert { at, .. } => at,
            ApplyOp::Replace { start, .. } => start,
        };
        for orig in &lines[orig_idx..op_pos] {
            out.push(OutLine::Orig {
                raw: orig.raw,
                copied_sep: orig.sep,
            });
        }
        orig_idx = op_pos;
        match *op {
            ApplyOp::Insert { block, .. } => {
                for line in &block.lines {
                    if let PatchLine::Add(text) = *line {
                        out.push(OutLine::Added {
                            text,
                            line: block.line,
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
                            out.push(OutLine::Orig {
                                raw: orig.raw,
                                copied_sep: orig.sep,
                            });
                        }
                        PatchLine::Remove(_) => {
                            consume += 1;
                        }
                        PatchLine::Add(text) => {
                            out.push(OutLine::Added {
                                text,
                                line: block.line,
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
        out.push(OutLine::Orig {
            raw: orig.raw,
            copied_sep: orig.sep,
        });
    }
    Ok(out)
}

fn line_separator(
    index: usize,
    out_len: usize,
    item: OutLine<'_, '_>,
    prev_sep: Option<Eol>,
    had_final_newline: bool,
    originally_empty: bool,
    default_eol: Eol,
) -> Option<Eol> {
    let is_empty = match item {
        OutLine::Orig { raw, .. } => raw.is_empty(),
        OutLine::Added { text, .. } => text.is_empty(),
    };
    let copied_sep = match item {
        OutLine::Orig { copied_sep, .. } => copied_sep,
        OutLine::Added { .. } => None,
    };
    let base = if index + 1 < out_len || had_final_newline || originally_empty || is_empty {
        Some(copied_sep.unwrap_or(default_eol))
    } else {
        None
    };
    match (prev_sep, base) {
        (Some(Eol::Cr), Some(Eol::Lf)) if is_empty => Some(Eol::CrLf),
        _ => base,
    }
}

fn map_encode_error(err: EncodeError, line: usize, shown_path: &str) -> ApplyError {
    match err {
        EncodeError::Overload(limit) => ApplyError::overload(line, limit),
        EncodeError::Unmappable { encoding, ch } => ApplyError::validation(
            line,
            format!(
                "Cannot encode text in {} ({shown_path}): character U+{:04X} is not representable.",
                encoding.name(),
                ch as u32
            ),
        ),
    }
}

fn apply_update_blocks_inner(
    original_raw: &[u8],
    encoding: &'static Encoding,
    blocks: &[UpdateBlock<'_>],
    has_move: bool,
    target: TargetInfo<'_>,
    budget: &mut ApplyBudget<'_>,
    baseline: usize,
) -> Result<Vec<u8>, ApplyError> {
    let header_line = target.header_line;
    let shown_path = target.shown_path;
    if original_raw.contains(&0) {
        return Err(ApplyError::io(
            header_line,
            format!("Cannot update {shown_path}: file contains NUL bytes."),
        ));
    }

    let mut retained = baseline;
    let mut decoded_storage = None;
    let (has_bom, raw_body, body): (bool, &[u8], &str) = if encoding == encoding_rs::UTF_8 {
        let original = std::str::from_utf8(original_raw).map_err(|_| {
            ApplyError::io(
                header_line,
                format!(
                    "Cannot update {shown_path}: {}.",
                    DecodeError::malformed_message(encoding)
                ),
            )
        })?;
        match original.strip_prefix('\u{feff}') {
            Some(rest) => (true, &original_raw[3..], rest),
            None => (false, original_raw, original),
        }
    } else {
        let decoded = decode_strict_leased(
            original_raw,
            encoding,
            budget.lease,
            &mut retained,
            budget.memory_limit,
        )
        .map_err(|err| match err {
            DecodeError::Malformed(enc) => ApplyError::io(
                header_line,
                format!(
                    "Cannot update {shown_path}: {}.",
                    DecodeError::malformed_message(enc)
                ),
            ),
            DecodeError::Overload(limit) => ApplyError::overload(header_line, limit),
        })?;
        let slot = decoded_storage.insert(decoded);
        (false, original_raw, slot.as_str())
    };
    let originally_empty = raw_body.is_empty();

    let (lines, had_final_newline, default_eol) = index_original_lines(
        raw_body,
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

    let bom_len: usize = if has_bom { 3 } else { 0 };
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
        let item_bytes = match item {
            OutLine::Orig { raw, .. } => raw.len(),
            OutLine::Added { text, .. } => text.len(),
        };
        byte_len = byte_len
            .and_then(|n| n.checked_add(item_bytes))
            .and_then(|n| n.checked_add(sep.map_or(0, Eol::len)));
        prev_sep = sep;
    }

    let total_bytes =
        byte_len.ok_or_else(|| ApplyError::overload(header_line, budget.memory_limit))?;

    // Release `ops`, `lines`, and temporary `decoded_storage` before allocating `result`.
    let ops_bytes = ops.capacity() * std::mem::size_of::<ApplyOp<'_, '_>>();
    let lines_bytes = lines.capacity() * std::mem::size_of::<OrigLine<'_, '_>>();
    drop(ops);
    drop(lines);
    retained -= ops_bytes + lines_bytes;
    if let Some(decoded) = decoded_storage.take() {
        let cap = decoded.capacity();
        drop(decoded);
        retained -= cap;
    }
    budget.lease.shrink_to(retained);

    let mut result = Vec::new();
    if total_bytes > 0 {
        let peak = reserve_bytes(
            budget.lease,
            retained,
            Some(total_bytes),
            header_line,
            budget.memory_limit,
        )?;
        result
            .try_reserve_exact(total_bytes)
            .map_err(|_| ApplyError::overload(header_line, budget.memory_limit))?;
        let actual = retained
            .checked_add(result.capacity())
            .ok_or_else(|| ApplyError::overload(header_line, budget.memory_limit))?;
        if actual > peak && !budget.lease.try_resize(actual) {
            return Err(ApplyError::overload(header_line, budget.memory_limit));
        }
        retained = actual;
        budget.lease.shrink_to(retained);
    }

    if has_bom {
        extend_leased(
            &mut result,
            b"\xef\xbb\xbf",
            budget.lease,
            &mut retained,
            budget.memory_limit,
        )
        .map_err(|err| map_encode_error(err, header_line, shown_path))?;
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
        match item {
            OutLine::Orig { raw, .. } => {
                extend_leased(
                    &mut result,
                    raw,
                    budget.lease,
                    &mut retained,
                    budget.memory_limit,
                )
                .map_err(|err| map_encode_error(err, header_line, shown_path))?;
            }
            OutLine::Added { text, line } => {
                encode_strict_into(
                    text,
                    encoding,
                    &mut result,
                    budget.lease,
                    &mut retained,
                    budget.memory_limit,
                )
                .map_err(|err| map_encode_error(err, line, shown_path))?;
            }
        }
        if let Some(sep) = sep {
            let line = match item {
                OutLine::Added { line, .. } => line,
                OutLine::Orig { .. } => header_line,
            };
            extend_leased(
                &mut result,
                sep.as_bytes(),
                budget.lease,
                &mut retained,
                budget.memory_limit,
            )
            .map_err(|err| map_encode_error(err, line, shown_path))?;
        }
        prev_sep = sep;
    }

    drop(out);

    if result == original_raw && !has_move {
        return Err(ApplyError::edit_failed(
            header_line,
            format!("Patch produced no changes in {shown_path}."),
        ));
    }

    Ok(result)
}
