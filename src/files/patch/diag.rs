//! Pure agent-native diagnostic formatting for patch matching failures.

use super::super::edit::mapped_character;
use std::fmt::Write;

pub(super) const MAX_REPORTED_LOCATIONS: usize = 20;

#[derive(Default)]
pub(super) struct MatchHits {
    pub(super) lines: [usize; MAX_REPORTED_LOCATIONS],
    pub(super) shown: usize,
    pub(super) total: usize,
}

impl MatchHits {
    pub(super) fn push(&mut self, one_based_line: usize) {
        if self.shown < MAX_REPORTED_LOCATIONS {
            self.lines[self.shown] = one_based_line;
            self.shown += 1;
        }
        self.total += 1;
    }
}

fn format_hits(hits: &MatchHits) -> (String, String) {
    let mut list = String::new();
    for (idx, &line) in hits.lines[..hits.shown].iter().enumerate() {
        if idx > 0 {
            list.push_str(", ");
        }
        let _ = write!(list, "{line}");
    }
    let extra = if hits.total > hits.shown {
        format!(" (and {} more)", hits.total - hits.shown)
    } else {
        String::new()
    };
    (list, extra)
}

fn skip_hunk_range(s: &str) -> Option<&str> {
    let digits = s.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    let rest = &s[digits..];
    if let Some(after_comma) = rest.strip_prefix(',') {
        let len_digits = after_comma.bytes().take_while(u8::is_ascii_digit).count();
        if len_digits == 0 {
            return None;
        }
        return Some(&after_comma[len_digits..]);
    }
    Some(rest)
}

pub(super) fn looks_like_unified_hunk_header(text: &str) -> bool {
    let trimmed = text.trim();
    if !trimmed.contains("@@") {
        return false;
    }
    let Some(rest) = trimmed.strip_prefix('-') else {
        return false;
    };
    let Some(rest) = skip_hunk_range(rest) else {
        return false;
    };
    let after_ws = rest.trim_start();
    if after_ws.len() == rest.len() {
        return false;
    }
    let Some(rest) = after_ws.strip_prefix('+') else {
        return false;
    };
    let Some(rest) = skip_hunk_range(rest) else {
        return false;
    };
    rest.trim_start().starts_with("@@")
}

pub(super) fn format_anchor_not_found(anchor_text: &str, shown_path: &str) -> String {
    if looks_like_unified_hunk_header(anchor_text) {
        format!(
            "Anchor not found in {shown_path} (looks like a unified-diff hunk header; Codex patch uses bare `@@` or `@@ <literal line>` without line numbers)."
        )
    } else {
        format!("Anchor not found in {shown_path}.")
    }
}

pub(super) fn format_ambiguous_anchor(shown_path: &str, hits: &MatchHits) -> String {
    let (list, extra) = format_hits(hits);
    format!(
        "Anchor matched multiple lines in {shown_path} (lines {list}{extra}; chain another `@@ <anchor>` or add more context)."
    )
}

pub(super) fn format_ambiguous_context(shown_path: &str, hits: &MatchHits) -> String {
    let (list, extra) = format_hits(hits);
    format!(
        "Patch context matched multiple locations in {shown_path} (lines {list}{extra}; add more context or a `@@ <anchor>` header)."
    )
}

#[derive(Clone, Copy)]
pub(super) enum OutOfRangeKind {
    NotFound { anchor_file_line: usize },
    EofBeforeEnd { anchor_file_line: Option<usize> },
    EofMismatch,
}

pub(super) fn format_out_of_range_miss(
    kind: OutOfRangeKind,
    shown_path: &str,
    hits: &MatchHits,
) -> String {
    let line_label = if hits.total == 1 { "line" } else { "lines" };
    let (list, extra) = format_hits(hits);
    match kind {
        OutOfRangeKind::NotFound { anchor_file_line } => format!(
            "Patch context not found in {shown_path} (found at {line_label} {list}{extra}, at or before `@@` anchor at line {anchor_file_line}; move or remove the `@@` anchor)."
        ),
        OutOfRangeKind::EofBeforeEnd {
            anchor_file_line: Some(anchor_line),
        } => format!(
            "Patch context not found before end of file in {shown_path} (found at {line_label} {list}{extra}, at or before `@@` anchor at line {anchor_line}; move or remove the `@@` anchor)."
        ),
        OutOfRangeKind::EofBeforeEnd {
            anchor_file_line: None,
        } => format!(
            "Patch context not found before end of file in {shown_path} (found at {line_label} {list}{extra}; remove `*** End of File` or update context)."
        ),
        OutOfRangeKind::EofMismatch => format!(
            "Patch context did not match at end of file in {shown_path} (found at {line_label} {list}{extra}, not at EOF; remove `*** End of File` or update context)."
        ),
    }
}

fn trim_end_punct_equal(a: &str, b: &str) -> bool {
    a.trim_end()
        .chars()
        .map(mapped_character)
        .eq(b.trim_end().chars().map(mapped_character))
}

fn leading_ws(s: &str) -> &str {
    &s[..s.len() - s.trim_start().len()]
}

pub(super) fn describe_indent(ws: &str) -> String {
    if ws.is_empty() {
        return "no indent".to_owned();
    }
    if ws.chars().any(|ch| ch != ' ' && ch != '\t') {
        return "Unicode whitespace".to_owned();
    }
    let tabs = ws.bytes().take_while(|&b| b == b'\t').count();
    let spaces = ws[tabs..].bytes().take_while(|&b| b == b' ').count();
    if tabs + spaces != ws.len() {
        return "mixed tabs/spaces".to_owned();
    }
    match (tabs, spaces) {
        (t, s) if t > 0 && s > 0 => format!(
            "{t} {} + {s} {}",
            if t == 1 { "tab" } else { "tabs" },
            if s == 1 { "space" } else { "spaces" }
        ),
        (t, 0) => format!("{t} {}", if t == 1 { "tab" } else { "tabs" }),
        (0, s) => format!("{s} {}", if s == 1 { "space" } else { "spaces" }),
        _ => "mixed tabs/spaces".to_owned(),
    }
}

pub(super) fn format_indent_miss<'a>(
    prefix: &str,
    file_line: usize,
    pairs: impl Iterator<Item = (&'a str, &'a str)>,
) -> String {
    for (k, (orig, pat)) in pairs.enumerate() {
        if trim_end_punct_equal(orig, pat) {
            continue;
        }
        let actual_ws = leading_ws(orig);
        let expected_ws = leading_ws(pat);
        if actual_ws != expected_ws {
            let diff_line = file_line + k;
            let actual = describe_indent(actual_ws);
            let expected = describe_indent(expected_ws);
            return format!(
                "{prefix} (matched when ignoring leading indentation; check indentation: line {file_line}, file line {diff_line} has {actual}, patch has {expected})."
            );
        }
    }
    format!(
        "{prefix} (matched when ignoring leading indentation; check indentation: line {file_line})."
    )
}

pub(super) fn format_replace_overlap(
    shown_path: &str,
    hi: usize,
    lo: usize,
    i_start: usize,
    i_end: usize,
) -> String {
    format!(
        "Patch blocks overlap in {shown_path} (patch line {hi} overlaps patch line {lo} at file lines {i_start}..={i_end}; merge them into one block)."
    )
}

pub(super) fn format_insert_overlap(
    shown_path: &str,
    insert_line: usize,
    replace_line: usize,
    at: usize,
    s1: usize,
    e1: usize,
) -> String {
    format!(
        "Patch blocks overlap in {shown_path} (patch line {insert_line} inserts at file line {at}, inside patch line {replace_line} covering file lines {s1}..={e1}; merge them into one block)."
    )
}
