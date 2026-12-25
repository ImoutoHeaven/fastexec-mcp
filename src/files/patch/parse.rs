//! Zero-copy Codex patch parser with upfront memory-lease accounting.

use super::super::path::{bounded_path_hint, validate_patch_path_syntax};
use crate::lease::Lease;

pub const MAX_SECTIONS: usize = 64;

const BEGIN_PATCH: &str = "*** Begin Patch";
const END_PATCH: &str = "*** End Patch";
const ADD_FILE_PREFIX: &str = "*** Add File: ";
const DELETE_FILE_PREFIX: &str = "*** Delete File: ";
const UPDATE_FILE_PREFIX: &str = "*** Update File: ";
const MOVE_TO_PREFIX: &str = "*** Move to: ";
const END_OF_FILE: &str = "*** End of File";
const HUNK_BARE: &str = "@@";
const HUNK_NAMED_PREFIX: &str = "@@ ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParseErrorKind {
    Validation,
    Limit,
    Overload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParseError {
    pub(crate) kind: ParseErrorKind,
    pub(crate) message: String,
    pub(crate) section: Option<usize>,
    pub(crate) line: Option<usize>,
}

impl ParseError {
    fn validation(section: Option<usize>, line: Option<usize>, message: impl Into<String>) -> Self {
        Self {
            kind: ParseErrorKind::Validation,
            message: message.into(),
            section,
            line,
        }
    }

    fn limit(section: Option<usize>, line: Option<usize>, message: impl Into<String>) -> Self {
        Self {
            kind: ParseErrorKind::Limit,
            message: message.into(),
            section,
            line,
        }
    }

    fn overload(section: Option<usize>, line: Option<usize>, limit: usize) -> Self {
        Self {
            kind: ParseErrorKind::Overload,
            message: format!(
                "Server active memory budget ({limit} bytes) is full while parsing patch."
            ),
            section,
            line,
        }
    }

    fn in_body(mut self, scanner: &RecordScanner<'_>, section: usize, path: &str) -> Self {
        if self.section.is_none() {
            // A lexical error leaves pos at the start of the bad record. Lookahead
            // can reach the next header or end marker while parsing this body.
            let record = &scanner.src[scanner.pos..];
            if record.starts_with(ADD_FILE_PREFIX)
                || record.starts_with(DELETE_FILE_PREFIX)
                || record.starts_with(UPDATE_FILE_PREFIX)
                || record.strip_prefix(END_PATCH).is_some_and(|rest| {
                    rest.is_empty() || matches!(rest.as_bytes()[0], b'\0' | b'\r' | b'\n')
                })
            {
                return self;
            }
            self.section = Some(section);
        }
        self.message = format!(
            "{} ({}).",
            self.message.trim_end_matches('.'),
            bounded_path_hint(path)
        );
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedPatch<'a> {
    pub(crate) sections: Vec<PatchSection<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PatchSection<'a> {
    pub(crate) line: usize,
    pub(crate) op: PatchOp<'a>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PatchOp<'a> {
    Add {
        path: &'a str,
        lines: Vec<&'a str>,
    },
    Delete {
        path: &'a str,
    },
    Update {
        path: &'a str,
        move_to: Option<&'a str>,
        blocks: Vec<UpdateBlock<'a>>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateBlock<'a> {
    pub(crate) line: usize,
    pub(crate) anchors: Vec<Anchor<'a>>,
    pub(crate) lines: Vec<PatchLine<'a>>,
    pub(crate) is_eof: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Anchor<'a> {
    pub(crate) line: usize,
    pub(crate) text: &'a str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PatchLine<'a> {
    Context(&'a str),
    Remove(&'a str),
    Add(&'a str),
}

#[derive(Debug, Clone, Copy)]
struct Record<'a> {
    line: usize,
    text: &'a str,
}

struct RecordScanner<'a> {
    src: &'a str,
    pos: usize,
    next_line: usize,
    last_line: usize,
    peeked: Option<Record<'a>>,
}

impl<'a> RecordScanner<'a> {
    fn new(src: &'a str) -> Self {
        Self {
            src,
            pos: 0,
            next_line: 1,
            last_line: 1,
            peeked: None,
        }
    }

    fn read_raw(&mut self) -> Result<Option<Record<'a>>, ParseError> {
        let bytes = self.src.as_bytes();
        if self.pos >= bytes.len() {
            return Ok(None);
        }
        let start = self.pos;
        let cur_line = self.next_line;
        self.last_line = cur_line;
        let mut i = start;
        while i < bytes.len() {
            match bytes[i] {
                b'\0' => {
                    return Err(ParseError::validation(
                        None,
                        Some(cur_line),
                        "Patch text must not contain NUL bytes.",
                    ));
                }
                b'\r' => {
                    if bytes.get(i + 1) == Some(&b'\n') {
                        self.pos = i + 2;
                        self.next_line = cur_line + 1;
                        return Ok(Some(Record {
                            line: cur_line,
                            text: &self.src[start..i],
                        }));
                    }
                    return Err(ParseError::validation(
                        None,
                        Some(cur_line),
                        "Patch text must not contain bare CR line endings.",
                    ));
                }
                b'\n' => {
                    self.pos = i + 1;
                    self.next_line = cur_line + 1;
                    return Ok(Some(Record {
                        line: cur_line,
                        text: &self.src[start..i],
                    }));
                }
                _ => i += 1,
            }
        }
        self.pos = bytes.len();
        self.next_line = cur_line + 1;
        Ok(Some(Record {
            line: cur_line,
            text: &self.src[start..],
        }))
    }

    fn peek(&mut self) -> Result<Option<Record<'a>>, ParseError> {
        if self.peeked.is_none() {
            self.peeked = self.read_raw()?;
        }
        Ok(self.peeked)
    }

    fn next_record(&mut self) -> Result<Option<Record<'a>>, ParseError> {
        if let Some(rec) = self.peeked.take() {
            return Ok(Some(rec));
        }
        self.read_raw()
    }
}

fn lease_push<T>(
    vec: &mut Vec<T>,
    item: T,
    lease: &mut Lease,
    retained: &mut usize,
) -> Result<(), ()> {
    if vec.len() == vec.capacity() {
        let old_cap = vec.capacity();
        let next_cap = if old_cap == 0 {
            4
        } else {
            old_cap.checked_mul(2).ok_or(())?
        };
        let old_bytes = old_cap.checked_mul(std::mem::size_of::<T>()).ok_or(())?;
        let new_bytes = next_cap.checked_mul(std::mem::size_of::<T>()).ok_or(())?;
        let peak = retained.checked_add(new_bytes).ok_or(())?;
        if !lease.try_resize(peak) {
            return Err(());
        }
        vec.try_reserve_exact(next_cap - old_cap).map_err(|_| ())?;
        let actual_bytes = vec
            .capacity()
            .checked_mul(std::mem::size_of::<T>())
            .ok_or(())?;
        let new_retained = retained
            .saturating_sub(old_bytes)
            .checked_add(actual_bytes)
            .ok_or(())?;
        if actual_bytes > new_bytes && !lease.try_resize(new_retained) {
            return Err(());
        }
        *retained = new_retained;
        lease.shrink_to(*retained);
    }
    vec.push(item);
    Ok(())
}

fn is_section_boundary(text: &str) -> bool {
    text == END_PATCH
        || text.starts_with(ADD_FILE_PREFIX)
        || text.starts_with(DELETE_FILE_PREFIX)
        || text.starts_with(UPDATE_FILE_PREFIX)
}

fn is_block_terminator(text: &str) -> bool {
    is_section_boundary(text)
        || text == END_OF_FILE
        || text == HUNK_BARE
        || text
            .strip_prefix(HUNK_NAMED_PREFIX)
            .is_some_and(|rest| !rest.is_empty())
}

fn parse_header_path<'a>(
    record: Record<'a>,
    prefix: &str,
    section: usize,
) -> Result<&'a str, ParseError> {
    let raw = &record.text[prefix.len()..];
    validate_patch_path_syntax(raw)
        .map_err(|msg| ParseError::validation(Some(section), Some(record.line), msg))?;
    Ok(raw)
}

pub(crate) fn parse_patch<'a>(
    patch: &'a str,
    lease: &mut Lease,
    memory_limit: usize,
) -> Result<ParsedPatch<'a>, ParseError> {
    let baseline = lease.bytes();
    let mut retained = baseline;
    let res = parse_patch_inner(patch, lease, &mut retained, memory_limit);
    if res.is_err() {
        lease.shrink_to(baseline);
    }
    res
}

fn parse_patch_inner<'a>(
    patch: &'a str,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<ParsedPatch<'a>, ParseError> {
    let mut scanner = RecordScanner::new(patch);
    let first = scanner.next_record()?.ok_or_else(|| {
        ParseError::validation(None, Some(1), "Patch must begin with '*** Begin Patch'.")
    })?;
    if first.text != BEGIN_PATCH {
        return Err(ParseError::validation(
            None,
            Some(first.line),
            "Patch must begin with '*** Begin Patch' on line 1.",
        ));
    }

    let mut sections: Vec<PatchSection<'a>> = Vec::new();
    loop {
        let cur_section = sections.len() + 1;
        let rec = scanner.next_record()?.ok_or_else(|| {
            ParseError::validation(
                None,
                Some(scanner.last_line),
                "Patch must end with '*** End Patch'.",
            )
        })?;
        if rec.text == END_PATCH {
            if sections.is_empty() {
                return Err(ParseError::validation(
                    None,
                    Some(rec.line),
                    "Patch must contain at least one file section.",
                ));
            }
            if let Some(extra) = scanner.next_record()? {
                return Err(ParseError::validation(
                    None,
                    Some(extra.line),
                    "Unexpected content after '*** End Patch'.",
                ));
            }
            return Ok(ParsedPatch { sections });
        }

        if is_section_boundary(rec.text) && cur_section > MAX_SECTIONS {
            return Err(ParseError::limit(
                Some(cur_section),
                Some(rec.line),
                format!("Patch exceeds the maximum of {MAX_SECTIONS} file sections."),
            ));
        }

        let op = if rec.text.starts_with(ADD_FILE_PREFIX) {
            let path = parse_header_path(rec, ADD_FILE_PREFIX, cur_section)?;
            let lines = parse_add_body(
                &mut scanner,
                cur_section,
                rec.line,
                lease,
                retained,
                memory_limit,
            )
            .map_err(|err| err.in_body(&scanner, cur_section, path))?;
            PatchOp::Add { path, lines }
        } else if rec.text.starts_with(DELETE_FILE_PREFIX) {
            let path = parse_header_path(rec, DELETE_FILE_PREFIX, cur_section)?;
            if let Some(next) = scanner
                .peek()
                .map_err(|err| err.in_body(&scanner, cur_section, path))?
                && !is_section_boundary(next.text)
            {
                return Err(ParseError::validation(
                    Some(cur_section),
                    Some(next.line),
                    "Delete file section must not contain body lines.",
                )
                .in_body(&scanner, cur_section, path));
            }
            PatchOp::Delete { path }
        } else if rec.text.starts_with(UPDATE_FILE_PREFIX) {
            let path = parse_header_path(rec, UPDATE_FILE_PREFIX, cur_section)?;
            let (move_to, blocks) = parse_update_body(
                &mut scanner,
                cur_section,
                rec.line,
                lease,
                retained,
                memory_limit,
            )
            .map_err(|err| err.in_body(&scanner, cur_section, path))?;
            PatchOp::Update {
                path,
                move_to,
                blocks,
            }
        } else if rec.text.starts_with(MOVE_TO_PREFIX) {
            return Err(ParseError::validation(
                None,
                Some(rec.line),
                "'*** Move to: ' is only allowed immediately after '*** Update File: '.",
            ));
        } else {
            return Err(ParseError::validation(
                None,
                Some(rec.line),
                "Expected a patch file section header or '*** End Patch'.",
            ));
        };

        lease_push(
            &mut sections,
            PatchSection { line: rec.line, op },
            lease,
            retained,
        )
        .map_err(|()| ParseError::overload(Some(cur_section), Some(rec.line), memory_limit))?;
    }
}

fn parse_add_body<'a>(
    scanner: &mut RecordScanner<'a>,
    section: usize,
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<Vec<&'a str>, ParseError> {
    let mut lines = Vec::new();
    while let Some(rec) = scanner.peek()? {
        if is_section_boundary(rec.text) {
            break;
        }
        let rec = scanner.next_record()?.expect("peeked record");
        let Some(content) = rec.text.strip_prefix('+') else {
            return Err(ParseError::validation(
                Some(section),
                Some(rec.line),
                "Add file section lines must start with '+'.",
            ));
        };
        lease_push(&mut lines, content, lease, retained)
            .map_err(|()| ParseError::overload(Some(section), Some(rec.line), memory_limit))?;
    }
    if lines.is_empty() {
        return Err(ParseError::validation(
            Some(section),
            Some(header_line),
            "Add file section must contain at least one '+' line.",
        ));
    }
    Ok(lines)
}

fn parse_update_body<'a>(
    scanner: &mut RecordScanner<'a>,
    section: usize,
    header_line: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(Option<&'a str>, Vec<UpdateBlock<'a>>), ParseError> {
    let move_to = if let Some(rec) = scanner.peek()?
        && rec.text.starts_with(MOVE_TO_PREFIX)
    {
        let rec = scanner.next_record()?.expect("peeked record");
        Some(parse_header_path(rec, MOVE_TO_PREFIX, section)?)
    } else {
        None
    };

    let mut blocks: Vec<UpdateBlock<'a>> = Vec::new();
    while let Some(rec) = scanner.peek()? {
        if is_section_boundary(rec.text) {
            break;
        }
        if rec.text.starts_with(MOVE_TO_PREFIX) {
            return Err(ParseError::validation(
                Some(section),
                Some(rec.line),
                "'*** Move to: ' is only allowed immediately after '*** Update File: '.",
            ));
        }

        let block_line = rec.line;
        let mut anchors = Vec::new();
        if rec.text == HUNK_BARE {
            scanner.next_record()?;
            let Some(next) = scanner.peek()? else {
                return Err(ParseError::validation(
                    Some(section),
                    Some(rec.line),
                    "Bare '@@' must be followed by change block lines.",
                ));
            };
            if is_section_boundary(next.text) {
                return Err(ParseError::validation(
                    Some(section),
                    Some(rec.line),
                    "Bare '@@' must be followed by change block lines.",
                ));
            }
            if next.text == HUNK_BARE || next.text.starts_with(HUNK_NAMED_PREFIX) {
                return Err(ParseError::validation(
                    Some(section),
                    Some(next.line),
                    "Adjacent '@@' markers without a change body are not allowed.",
                ));
            }
            if next.text.starts_with(HUNK_BARE) {
                return Err(ParseError::validation(
                    Some(section),
                    Some(next.line),
                    "Invalid '@@' marker; expected '@@' or '@@ <anchor>'.",
                ));
            }
        } else if rec.text.starts_with(HUNK_NAMED_PREFIX) {
            let mut last_anchor_line = rec.line;
            while let Some(anchor_rec) = scanner.peek()? {
                if !anchor_rec.text.starts_with(HUNK_NAMED_PREFIX) {
                    break;
                }
                let anchor_rec = scanner.next_record()?.expect("peeked anchor record");
                let text = &anchor_rec.text[HUNK_NAMED_PREFIX.len()..];
                if text.is_empty() {
                    return Err(ParseError::validation(
                        Some(section),
                        Some(anchor_rec.line),
                        "Named '@@ ' anchor must not be empty.",
                    ));
                }
                last_anchor_line = anchor_rec.line;
                lease_push(
                    &mut anchors,
                    Anchor {
                        line: anchor_rec.line,
                        text,
                    },
                    lease,
                    retained,
                )
                .map_err(|()| {
                    ParseError::overload(Some(section), Some(anchor_rec.line), memory_limit)
                })?;
            }
            let Some(after) = scanner.peek()? else {
                return Err(ParseError::validation(
                    Some(section),
                    Some(last_anchor_line),
                    "Dangling '@@ ' anchor without a change body.",
                ));
            };
            if is_section_boundary(after.text) {
                return Err(ParseError::validation(
                    Some(section),
                    Some(last_anchor_line),
                    "Dangling '@@ ' anchor without a change body.",
                ));
            }
            if after.text == HUNK_BARE {
                return Err(ParseError::validation(
                    Some(section),
                    Some(after.line),
                    "Bare '@@' cannot follow a named '@@ ' anchor without a body.",
                ));
            }
            if after.text.starts_with(HUNK_BARE) {
                return Err(ParseError::validation(
                    Some(section),
                    Some(after.line),
                    "Invalid '@@' marker; expected '@@' or '@@ <anchor>'.",
                ));
            }
        } else if rec.text.starts_with(HUNK_BARE) {
            return Err(ParseError::validation(
                Some(section),
                Some(rec.line),
                "Invalid '@@' marker; expected '@@' or '@@ <anchor>'.",
            ));
        } else if !blocks.is_empty() {
            return Err(ParseError::validation(
                Some(section),
                Some(rec.line),
                "Expected '@@', a section header, or '*** End Patch'.",
            ));
        }

        let mut lines = Vec::new();
        let mut has_change = false;
        while let Some(body_rec) = scanner.peek()? {
            let text = body_rec.text;
            let line_op = match text.as_bytes().first().copied() {
                Some(b' ') => PatchLine::Context(&text[1..]),
                None => PatchLine::Context(""),
                Some(b'-') => {
                    has_change = true;
                    PatchLine::Remove(&text[1..])
                }
                Some(b'+') => {
                    has_change = true;
                    PatchLine::Add(&text[1..])
                }
                _ if is_block_terminator(text) => break,
                _ if text.starts_with(MOVE_TO_PREFIX) => {
                    return Err(ParseError::validation(
                        Some(section),
                        Some(body_rec.line),
                        "'*** Move to: ' is only allowed immediately after '*** Update File: '.",
                    ));
                }
                _ if text == HUNK_NAMED_PREFIX => {
                    return Err(ParseError::validation(
                        Some(section),
                        Some(body_rec.line),
                        "Named '@@ ' anchor must not be empty.",
                    ));
                }
                _ if text.starts_with(HUNK_BARE) => {
                    return Err(ParseError::validation(
                        Some(section),
                        Some(body_rec.line),
                        "Invalid '@@' marker; expected '@@' or '@@ <anchor>'.",
                    ));
                }
                _ => {
                    return Err(ParseError::validation(
                        Some(section),
                        Some(body_rec.line),
                        "Unexpected line in update change block; lines must start with ' ', '-', or '+' (or be empty for blank context).",
                    ));
                }
            };
            let body_rec = scanner.next_record()?.expect("peeked body record");
            lease_push(&mut lines, line_op, lease, retained).map_err(|()| {
                ParseError::overload(Some(section), Some(body_rec.line), memory_limit)
            })?;
        }

        if lines.is_empty() {
            let err_line = scanner.peek()?.map_or(block_line, |r| r.line);
            return Err(ParseError::validation(
                Some(section),
                Some(err_line),
                "Update change block must contain prefixed (' ', '-', '+') lines.",
            ));
        }
        if !has_change {
            return Err(ParseError::validation(
                Some(section),
                Some(block_line),
                "Update change block must contain at least one '+' or '-' line.",
            ));
        }

        let is_eof = if let Some(eof_rec) = scanner.peek()?
            && eof_rec.text == END_OF_FILE
        {
            scanner.next_record()?;
            true
        } else {
            false
        };

        lease_push(
            &mut blocks,
            UpdateBlock {
                line: block_line,
                anchors,
                lines,
                is_eof,
            },
            lease,
            retained,
        )
        .map_err(|()| ParseError::overload(Some(section), Some(block_line), memory_limit))?;
    }

    if blocks.is_empty() && move_to.is_none() {
        return Err(ParseError::validation(
            Some(section),
            Some(header_line),
            "Update file section without '*** Move to: ' must contain at least one change block.",
        ));
    }

    Ok((move_to, blocks))
}
