//! Pure in-memory matching and exact byte reconstruction for patch updates.

use super::super::path::bounded_path_hint;
use super::parse::{PatchLine, UpdateBlock};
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
    section: usize,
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
    section: usize,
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
                    "Patch search work limit ({} bytes) exceeded in {shown_path} at section {section}, line {line}.",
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
    section: usize,
    header_line: usize,
    shown_path: &str,
    budget: &mut ApplyBudget<'_>,
) -> Result<String, ApplyError> {
    let baseline = budget.lease.bytes();
    let shown_hint = bounded_path_hint(shown_path);
    let target = TargetInfo {
        section,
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

fn find_unique_pattern<'a>(
    lines: &[OrigLine<'a>],
    cursor: usize,
    old_lines: &[&'a str],
    block: &UpdateBlock<'a>,
    target: TargetInfo<'_>,
    budget: &mut ApplyBudget<'_>,
    retained: usize,
) -> Result<usize, ApplyError> {
    let section = target.section;
    let shown_path = target.shown_path;
    let block_line = block.line;
    if block.is_eof {
        let Some(start) = lines
            .len()
            .checked_sub(old_lines.len())
            .filter(|&s| s >= cursor)
        else {
            return Err(ApplyError::edit_failed(
                block_line,
                format!(
                    "Patch context not found before end of file in {shown_path} at section {section}, line {block_line}."
                ),
            ));
        };
        if lines[start..]
            .iter()
            .zip(old_lines)
            .all(|(orig, &pat)| orig.text == pat)
        {
            return Ok(start);
        }
        return Err(ApplyError::edit_failed(
            block_line,
            format!(
                "Patch context did not match at end of file in {shown_path} at section {section}, line {block_line}."
            ),
        ));
    }

    if old_lines.len() > lines.len().saturating_sub(cursor) {
        return Err(ApplyError::edit_failed(
            block_line,
            format!(
                "Patch context not found in {shown_path} at section {section}, line {block_line}."
            ),
        ));
    }

    let (mut lps, _) = reserve_exact_vec::<usize>(
        old_lines.len(),
        budget.lease,
        retained,
        block_line,
        budget.memory_limit,
    )?;
    lps.resize(old_lines.len(), 0);

    let mut matched = 0usize;
    for i in 1..old_lines.len() {
        while matched > 0 && old_lines[i] != old_lines[matched] {
            matched = lps[matched - 1];
        }
        if old_lines[i] == old_lines[matched] {
            matched += 1;
        }
        lps[i] = matched;
    }

    matched = 0;
    let mut first_match = None;
    let mut match_count = 0usize;
    for (rel_idx, orig_line) in lines[cursor..].iter().enumerate() {
        while matched > 0 && orig_line.text != old_lines[matched] {
            matched = lps[matched - 1];
        }
        if orig_line.text == old_lines[matched] {
            matched += 1;
        }
        if matched == old_lines.len() {
            let cand_start = cursor + rel_idx + 1 - old_lines.len();
            if first_match.is_none() {
                first_match = Some(cand_start);
            }
            match_count += 1;
            if match_count >= 2 {
                break;
            }
            matched = lps[matched - 1];
        }
    }

    match match_count {
        0 => Err(ApplyError::edit_failed(
            block_line,
            format!(
                "Patch context not found in {shown_path} at section {section}, line {block_line}."
            ),
        )),
        1 => Ok(first_match.expect("single match")),
        _ => Err(ApplyError::edit_failed(
            block_line,
            format!(
                "Patch context matched multiple locations in {shown_path} at section {section}, line {block_line}; add more context."
            ),
        )),
    }
}

fn match_all_blocks<'a, 'b>(
    lines: &[OrigLine<'a>],
    body_len: usize,
    blocks: &'b [UpdateBlock<'a>],
    target: TargetInfo<'_>,
    budget: &mut ApplyBudget<'_>,
    retained: &mut usize,
) -> Result<Vec<ApplyOp<'a, 'b>>, ApplyError> {
    let section = target.section;
    let shown_path = target.shown_path;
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
        for anchor in &block.anchors {
            let remaining = if cursor >= lines.len() {
                0
            } else {
                body_len - lines[cursor].start_byte
            };
            charge_work(budget, remaining, section, anchor.line, shown_path)?;
            let mut found = None;
            let mut count = 0usize;
            for (offset, orig) in lines[cursor..].iter().enumerate() {
                if orig.text == anchor.text {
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
                0 => {
                    return Err(ApplyError::edit_failed(
                        anchor.line,
                        format!(
                            "Anchor not found in {shown_path} at section {section}, line {}.",
                            anchor.line
                        ),
                    ));
                }
                1 => {
                    cursor = found.expect("single anchor") + 1;
                }
                _ => {
                    return Err(ApplyError::edit_failed(
                        anchor.line,
                        format!(
                            "Anchor matched multiple lines in {shown_path} at section {section}, line {}.",
                            anchor.line
                        ),
                    ));
                }
            }
        }

        let old_count = block
            .lines
            .iter()
            .filter(|line| matches!(line, PatchLine::Context(_) | PatchLine::Remove(_)))
            .count();

        if old_count == 0 {
            let at = if !block.anchors.is_empty() {
                if block.is_eof && cursor != lines.len() {
                    return Err(ApplyError::edit_failed(
                        block.line,
                        format!(
                            "EOF insertion anchor is not at end of file in {shown_path} at section {section}, line {}.",
                            block.line
                        ),
                    ));
                }
                cursor
            } else {
                cursor = lines.len();
                lines.len()
            };
            ops.push(ApplyOp::Insert { at, block });
            continue;
        }

        let remaining = if cursor >= lines.len() {
            0
        } else {
            body_len - lines[cursor].start_byte
        };
        charge_work(budget, remaining, section, block.line, shown_path)?;

        let (mut old_lines, scratch_base) = reserve_exact_vec::<&'a str>(
            old_count,
            budget.lease,
            *retained,
            block.line,
            budget.memory_limit,
        )?;
        for line in &block.lines {
            match *line {
                PatchLine::Context(text) | PatchLine::Remove(text) => old_lines.push(text),
                PatchLine::Add(_) => {}
            }
        }

        let match_start = find_unique_pattern(
            lines,
            cursor,
            &old_lines,
            block,
            target,
            budget,
            scratch_base,
        )?;
        drop(old_lines);
        budget.lease.shrink_to(*retained);

        ops.push(ApplyOp::Replace {
            start: match_start,
            len: old_count,
            block,
        });
        cursor = match_start + old_count;
    }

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
                        PatchLine::Context(text) => {
                            let sep = lines[consume].sep;
                            consume += 1;
                            out.push(OutLine {
                                text,
                                copied_sep: sep,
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
    let section = target.section;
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
            format!("Patch produced no changes in {shown_path} at section {section}."),
        ));
    }

    Ok(result)
}
