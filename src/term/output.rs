//! Model-facing output: streaming terminal cleaning and byte-budgeted line windows.
//!
//! The ANSI CSI/OSC state machine follows FastCtx `src/shell/normalize.rs` and the head/tail
//! split follows FastCtx `src/shell/output.rs` (Apache-2.0, Copyright 2026 yc-duan), modified for fastexec.

use crate::lease::{BytePool, Lease};
use encoding_rs::Encoding;
use regex_automata::{Input, meta::Regex};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;

pub(crate) const MATCH_SCAN_BYTES: usize = 64 * 1024;
pub(crate) const MATCH_REGEX_LINE_BYTES: usize = 64 * 1024;
/// Maximum non-ASCII sample fed to `chardetng` during automatic encoding detection.
pub(crate) const DETECT_SAMPLE_BYTES: usize = 32 * 1024;
pub(crate) const REGEX_SIZE_LIMIT: usize = 512 * 1024;
pub(crate) const REGEX_DFA_SIZE_LIMIT: usize = 256 * 1024;

pub(crate) fn compile_regex(pattern: &str) -> Result<Regex, String> {
    let config = Regex::config()
        .nfa_size_limit(Some(REGEX_SIZE_LIMIT))
        .hybrid_cache_capacity(REGEX_DFA_SIZE_LIMIT);
    Regex::builder()
        .configure(config)
        .build(pattern)
        .map_err(|error| {
            if let Some(limit) = error.size_limit() {
                format!("Compiled regex exceeds size limit of {limit} bytes.")
            } else if let Some(syntax) = error.syntax_error() {
                syntax.to_string()
            } else {
                error.to_string()
            }
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchHit {
    Literal(usize),
    Regex(usize),
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Serialize, schemars::JsonSchema, PartialEq, Eq,
)]
#[serde(rename_all = "snake_case")]
pub enum Truncate {
    /// First lines and last lines with the middle omitted.
    #[default]
    HeadTail,
    /// First lines only.
    Head,
    /// Last lines only.
    Tail,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum EscState {
    #[default]
    Text,
    Esc,
    Intermediate,
    Csi,
    Osc,
    DcsEntry,
    DcsParam,
    DcsIntermediate,
    DcsPayload,
    ControlString,
}

/// Per-task cleaning state carried between windows so sequences split across reads stay intact.
#[derive(Clone, Debug, Default)]
pub struct Cleaner {
    escape: EscState,
    pending_cr: bool,
    /// The previous window ended inside a line; an empty remainder of it is not shown again.
    continued: bool,
}

/// What one output byte does to the cleaned line, after clearing it when `Cleaner::step` says so.
pub(crate) enum Step {
    Nothing,
    /// The byte is text.
    Append,
    /// A control byte: it starts the line without adding text.
    Control,
    EndLine,
}

impl Cleaner {
    /// Consumes escape syntax. Text and executable C0 controls go to the line cleaner.
    fn escape(&mut self, byte: u8) -> bool {
        self.escape = match (self.escape, byte) {
            (_, 0x1b) => EscState::Esc, // ST ends a string via ESC followed by a backslash.
            (EscState::Text, _) => return false,
            (_, 0x18 | 0x1a) => EscState::Text, // CAN and SUB cancel the sequence.
            (EscState::Esc, b'[') => EscState::Csi,
            (EscState::Esc, b']') => EscState::Osc,
            (EscState::Esc, b'P') => EscState::DcsEntry,
            (EscState::Esc, b'X' | b'^' | b'_') => EscState::ControlString,
            (EscState::Esc | EscState::Intermediate | EscState::Csi, 0x00..=0x1f) => return false,
            (EscState::Esc | EscState::Intermediate, 0x20..=0x2f) => EscState::Intermediate,
            (EscState::Esc | EscState::Intermediate, 0x30..=0x7e) => EscState::Text,
            (EscState::Esc | EscState::Intermediate, 0x80..=0xff) => {
                // A malformed selector must not eat the first byte of encoded log text.
                self.escape = EscState::Text;
                return false;
            }
            (EscState::Csi, 0x40..=0x7e) | (EscState::Osc, 0x07) => EscState::Text,
            (EscState::DcsEntry, 0x30..=0x3f) => EscState::DcsParam,
            (EscState::DcsEntry | EscState::DcsParam, 0x20..=0x2f) => EscState::DcsIntermediate,
            (EscState::DcsParam, 0x3c..=0x3f) | (EscState::DcsIntermediate, 0x30..=0x3f) => {
                EscState::ControlString
            }
            (EscState::DcsEntry | EscState::DcsParam | EscState::DcsIntermediate, 0x40..=0x7e) => {
                EscState::DcsPayload
            }
            // vte accepts eight-bit ST only after a valid DCS header.
            (EscState::DcsPayload, 0x9c) => EscState::Text,
            _ => return true,
        };
        true
    }

    /// Cleans one byte: returns whether the line is cleared first, and what the byte does.
    pub(crate) fn step(&mut self, byte: u8, keep_nul: bool) -> (bool, Step) {
        let erase = self.escape == EscState::Csi && matches!(byte, b'K' | b'J');
        if self.escape(byte) {
            return (erase && std::mem::take(&mut self.pending_cr), Step::Nothing);
        }
        let step = match byte {
            b'\n' => {
                self.pending_cr = false;
                Step::EndLine
            }
            b'\r' => {
                // A Unix PTY can send CR CR LF.
                return if std::mem::replace(&mut self.pending_cr, true) {
                    (false, Step::Nothing)
                } else {
                    (false, Step::Control)
                };
            }
            b'\t' => Step::Append,
            0x00 if keep_nul => Step::Append,
            0x00..=0x1f | 0x7f => return (false, Step::Nothing),
            _ => Step::Append,
        };
        (std::mem::take(&mut self.pending_cr), step)
    }
}

pub(crate) enum MatchMode {
    Clean { keep_nul: bool },
    Verbatim,
}

/// Finds literal texts and/or Rust regexes in output as windows show it, fed in pieces of any
/// size. Cleaned output counts every state before carriage-return rewrites and trailing-space
/// trimming. Otherwise, only LF ends a line and every other byte is matched unchanged.
pub struct Matcher {
    /// The literal texts sought, any of which ends the search.
    needles: Vec<String>,
    /// Pre-compiled regex patterns sought, checked after literal needles in precedence.
    regexes: Vec<(String, Regex)>,
    /// The lowest index of a literal needle found so far.
    best_literal: Option<usize>,
    /// The lowest index of a regex pattern found so far.
    best_regex: Option<usize>,
    /// The longest literal needle, in bytes.
    longest: usize,
    /// True once the current physical line exceeded `MATCH_REGEX_LINE_BYTES`; regex evaluation
    /// is skipped for the remainder of the line while literal matching continues.
    regex_overflow: bool,
    had_decode_error: bool,
    line_decode_error: bool,
    line_has_non_ascii: bool,
    rewrote_non_ascii: bool,
    has_c1_controls: bool,
    encoding: &'static Encoding,
    cleaner: Cleaner,
    mode: MatchMode,
    decoder: encoding_rs::Decoder,
    /// The decoded current line (or its tail when no regex is active or the line overflowed).
    line: String,
    /// Text bytes of the current line not decoded yet.
    pending: Vec<u8>,
    _lease: Lease,
}

impl Matcher {
    /// Admits copies, regex engines, and the scan/decode peak before a caller sends input or
    /// resizes a task.
    pub fn reserve(
        needles: &[String],
        regex_patterns: &[String],
        memory: &Arc<BytePool>,
    ) -> Option<Lease> {
        Self::workspace_bytes(needles, regex_patterns).and_then(|bytes| memory.try_acquire(bytes))
    }

    pub(crate) fn workspace_bytes(needles: &[String], regex_patterns: &[String]) -> Option<usize> {
        let needle_slots = needles.len().checked_mul(std::mem::size_of::<String>())?;
        let needle_copies = needles
            .iter()
            .try_fold(needle_slots, |sum, text| sum.checked_add(text.len()))?;
        let regex_slots = regex_patterns
            .len()
            .checked_mul(std::mem::size_of::<(String, Regex)>())?;
        let per_regex_engine = REGEX_SIZE_LIMIT.checked_add(REGEX_DFA_SIZE_LIMIT)?;
        let regex_copies = regex_patterns.iter().try_fold(regex_slots, |sum, pat| {
            sum.checked_add(pat.len())?.checked_add(per_regex_engine)
        })?;
        let tail = needles
            .iter()
            .map(String::len)
            .max()
            .unwrap_or(0)
            .checked_add(3)?;
        let retained = if regex_patterns.is_empty() {
            tail
        } else {
            MATCH_REGEX_LINE_BYTES.max(tail)
        };
        // encoding_rs 0.8.42 has at most seven pending bytes; all decoders fit 3*(C+8).
        let decoded = MATCH_SCAN_BYTES.checked_add(8)?.checked_mul(3)?;
        // Both the old capacity and its replacement can remain live during doubling.
        let growth = |bytes: usize| bytes.checked_add(8)?.checked_mul(4);
        needle_copies
            .checked_add(regex_copies)?
            .checked_add(MATCH_SCAN_BYTES)?
            .checked_add(growth(MATCH_SCAN_BYTES)?)?
            .checked_add(growth(retained.checked_add(decoded)?)?)?
            .checked_add(DETECT_SAMPLE_BYTES)?
            .checked_add(4 * 1024)
    }

    /// Continues the line state where output starts.
    pub fn new(
        needles: &[String],
        regexes: Vec<(String, Regex)>,
        encoding: &'static Encoding,
        cleaner: Cleaner,
        mode: MatchMode,
        lease: Lease,
    ) -> Self {
        debug_assert!({
            let pats: Vec<String> = regexes.iter().map(|(pat, _)| pat.clone()).collect();
            Self::workspace_bytes(needles, &pats).is_some_and(|bytes| lease.bytes() >= bytes)
        });
        Self {
            needles: needles.to_vec(),
            regexes,
            best_literal: None,
            best_regex: None,
            longest: needles.iter().map(String::len).max().unwrap_or(0),
            regex_overflow: false,
            had_decode_error: false,
            line_decode_error: false,
            line_has_non_ascii: false,
            rewrote_non_ascii: false,
            has_c1_controls: false,
            encoding,
            cleaner,
            mode,
            decoder: encoding.new_decoder_without_bom_handling(),
            line: String::new(),
            pending: Vec::new(),
            _lease: lease,
        }
    }

    /// Moves the winning text or pattern into the wait result with its own retained capacity.
    pub fn into_match(mut self, hit: MatchHit) -> (String, Lease) {
        let text = match hit {
            MatchHit::Literal(index) => std::mem::take(&mut self.needles[index]),
            MatchHit::Regex(index) => std::mem::take(&mut self.regexes[index].0),
        };
        let lease = self._lease.split_off(text.capacity());
        drop(self);
        (text, lease)
    }

    /// Returns whether retained output contains an invalid byte sequence.
    pub fn had_decode_error(&self) -> bool {
        self.had_decode_error || self.line_decode_error
    }

    /// Returns whether any decoded single-byte output fell in the C1 control range U+0080..=U+009F.
    pub(crate) fn has_c1_controls(&self) -> bool {
        self.has_c1_controls
    }

    pub(crate) fn take_rewrote_non_ascii(&mut self) -> bool {
        std::mem::take(&mut self.rewrote_non_ascii)
    }

    /// Resets scan state to replay from `cleaner` under `encoding`, keeping needles, compiled
    /// regexes, and the `BytePool` lease intact.
    pub fn reset(&mut self, encoding: &'static Encoding, cleaner: Cleaner) {
        self.encoding = encoding;
        self.cleaner = cleaner;
        self.decoder = encoding.new_decoder_without_bom_handling();
        self.best_literal = None;
        self.best_regex = None;
        self.regex_overflow = false;
        self.had_decode_error = false;
        self.line_decode_error = false;
        self.line_has_non_ascii = false;
        self.rewrote_non_ascii = false;
        self.has_c1_controls = false;
        self.line.clear();
        self.pending.clear();
    }

    /// Returns true once no subsequent output can improve `best()`.
    pub fn is_saturated(&self) -> bool {
        self.best_literal == Some(0) || (self.needles.is_empty() && self.best_regex == Some(0))
    }

    /// Feeds the next output bytes; returns the highest-precedence match found so far.
    /// Reading stops early only once `is_saturated()` holds.
    pub fn push(&mut self, bytes: &[u8]) -> Option<MatchHit> {
        if self.is_saturated() {
            return self.best();
        }
        for chunk in bytes.chunks(MATCH_SCAN_BYTES) {
            self.push_chunk(chunk);
            if self.is_saturated() {
                return self.best();
            }
        }
        if bytes.is_empty() {
            self.found(false, false);
        }
        self.best()
    }

    fn push_chunk(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            let (clear, step) = match self.mode {
                MatchMode::Clean { keep_nul } => self.cleaner.step(byte, keep_nul),
                MatchMode::Verbatim if byte == b'\n' => (false, Step::EndLine),
                MatchMode::Verbatim => (false, Step::Append),
            };
            if clear {
                self.rewrote_non_ascii |= self.line_has_non_ascii;
                self.found(true, false);
                self.new_line();
            }
            match step {
                Step::Append => {
                    self.line_has_non_ascii |= byte >= 0x80;
                    self.pending.push(byte);
                }
                Step::EndLine => {
                    self.found(true, !self.cleaner.continued);
                    self.had_decode_error |= self.line_decode_error;
                    self.cleaner.continued = false;
                    self.new_line();
                }
                Step::Nothing | Step::Control => {}
            }
            if self.is_saturated() {
                return;
            }
        }
        self.found(false, false);
    }

    /// The highest-precedence match found so far (`outputContains` before `outputMatches`).
    pub fn best(&self) -> Option<MatchHit> {
        self.best_literal
            .map(MatchHit::Literal)
            .or_else(|| self.best_regex.map(MatchHit::Regex))
    }

    /// Evaluates regex patterns against an unterminated partial line after draining available
    /// output. A match must stay within the current line under non-word, ASCII word, and
    /// non-ASCII Unicode word continuations.
    pub fn flush_partial(&mut self) -> Option<MatchHit> {
        if self.line.is_empty()
            || self.regex_overflow
            || self.regexes.is_empty()
            || self.best_literal.is_some()
            || self.is_saturated()
        {
            return self.best();
        }
        let orig_len = self.line.len();
        let before_re = self.best_regex.unwrap_or(self.regexes.len());
        for (index, (_, re)) in self.regexes[..before_re].iter().enumerate() {
            let stable = ['\0', 'a', 'é'].into_iter().all(|suffix| {
                self.line.push(suffix);
                // Boundary assertions can see the suffix, but greedy matches cannot consume it.
                let within_line = re.is_match(Input::new(&self.line).span(0..orig_len));
                self.line.pop();
                within_line
            });
            if stable {
                self.best_regex = Some(index);
                break;
            }
        }
        self.best()
    }

    /// Ends the output: an unfinished last line ends as a window shows it. Returns the
    /// highest-precedence match found.
    pub fn finish(&mut self) -> Option<MatchHit> {
        self.found(true, false);
        self.had_decode_error |= self.line_decode_error;
        self.new_line();
        self.best()
    }

    fn new_line(&mut self) {
        self.line_decode_error = false;
        self.line_has_non_ascii = false;
        self.line.clear();
        self.pending.clear();
        self.regex_overflow = false;
        self.decoder = self.encoding.new_decoder_without_bom_handling();
    }

    /// Decodes the pending bytes and searches the line, then keeps only the end of the line
    /// that a later match could start in when no regex is active or the line overflowed. `last`
    /// ends the line's text, so an unfinished character decodes as the replacement character a
    /// window shows.
    fn found(&mut self, last: bool, allow_empty: bool) {
        let pending = std::mem::take(&mut self.pending);
        if let Some(room) = self.decoder.max_utf8_buffer_length(pending.len()) {
            self.line.reserve(room);
        }
        let prev_len = self.line.len();
        let (_, _, had_errors) = self
            .decoder
            .decode_to_string(&pending, &mut self.line, last);
        self.line_decode_error |= had_errors;
        if self.encoding.is_single_byte()
            && !self.has_c1_controls
            && contains_c1_control(&self.line[prev_len..])
        {
            self.has_c1_controls = true;
        }
        if !self.regexes.is_empty() && self.line.len() > MATCH_REGEX_LINE_BYTES {
            self.regex_overflow = true;
        }
        // Only needles before the best one found can improve it.
        let before = self.best_literal.unwrap_or(self.needles.len());
        if let Some(found) = self.needles[..before]
            .iter()
            .position(|needle| self.line.contains(needle.as_str()))
        {
            self.best_literal = Some(found);
        }
        if last
            && !self.regex_overflow
            && self.best_literal.is_none()
            && (allow_empty || !self.line.is_empty())
        {
            let before_re = self.best_regex.unwrap_or(self.regexes.len());
            if let Some(found) = self.regexes[..before_re]
                .iter()
                .position(|(_, re)| re.is_match(&self.line))
            {
                self.best_regex = Some(found);
            }
        }
        if self.regexes.is_empty() || self.regex_overflow {
            let mut cut = self.line.len().saturating_sub(self.longest);
            while !self.line.is_char_boundary(cut) {
                cut -= 1;
            }
            self.line.drain(..cut);
        }
    }
}

/// One candidate line retained while streaming: its UTF-8 prefix (up to `spec.budget` bytes)
/// and how many decoded UTF-8 bytes followed that prefix.
struct Candidate {
    /// Inclusive physical log lines. An OSC can span LF bytes without a displayed line break.
    first: u64,
    last: u64,
    prefix: String,
    dropped: usize,
}

#[derive(Clone, Copy)]
pub struct WindowSpec {
    pub truncate: Truncate,
    /// Byte budget for the window body.
    pub budget: usize,
    pub raw: bool,
    pub clean: bool,
    pub keep_nul: bool,
    /// When true, injects omission/cut markers; when false, emits decoded text without markers.
    pub include_markers: bool,
    pub encoding: &'static Encoding,
    /// What the line numbers count, named in the omission marker: "log" or "transcript".
    pub source: &'static str,
}

pub struct Window {
    pub text: String,
    pub cut_lines: u64,
    /// Inclusive line range left out of the window.
    pub omitted: Option<(u64, u64)>,
    /// Lines that held byte sequences invalid in the selected encoding.
    pub bad_lines: u64,
    pub encoding: &'static Encoding,
    /// True when this window was decoded using an automatically detected non-UTF-8 encoding.
    pub auto_detected: bool,
    /// True when any decoded code point across the full read range fell in U+0080..=U+009F.
    pub has_c1_controls: bool,
    /// What the line numbers count: log or transcript.
    pub source: &'static str,
    /// LF bytes consumed, for the caller's line cursor.
    pub newlines: u64,
    empty: bool,
}

impl Window {
    pub fn is_empty(&self) -> bool {
        self.empty
    }

    pub fn truncated(&self) -> bool {
        self.omitted.is_some() || self.cut_lines > 0
    }
}

fn format_marker(source: &str, first: u64, last: u64) -> String {
    let count = last - first + 1;
    format!("... [{count} lines omitted: {source} lines {first}-{last}] ...")
}

/// A large line is decoded in chunks. Only its UTF-8 prefix up to `budget` is retained;
/// the full decoded length accounts for transcoding, invalid bytes and trailing padding.
struct DecodedLine {
    decoder: encoding_rs::Decoder,
    prefix: String,
    bytes: usize,
    had_errors: bool,
    has_c1_controls: bool,
}

pub(crate) fn contains_c1_control(text: &str) -> bool {
    !text.is_ascii() && text.chars().any(|c| matches!(c, '\u{0080}'..='\u{009F}'))
}

impl DecodedLine {
    fn new(encoding: &'static Encoding) -> Self {
        Self {
            decoder: encoding.new_decoder_without_bom_handling(),
            prefix: String::new(),
            bytes: 0,
            had_errors: false,
            has_c1_controls: false,
        }
    }

    fn push(&mut self, mut input: &[u8], last: bool, budget: usize) {
        let mut output = [0; 4096];
        loop {
            let (state, read, written, errors) =
                self.decoder.decode_to_utf8(input, &mut output, last);
            self.had_errors |= errors;
            let chunk = std::str::from_utf8(&output[..written]).expect("decoder emits UTF-8");
            if !self.has_c1_controls && contains_c1_control(chunk) {
                self.has_c1_controls = true;
            }
            if self.prefix.len() == self.bytes && self.bytes < budget {
                let mut keep = written.min(budget - self.bytes);
                while !chunk.is_char_boundary(keep) {
                    keep -= 1;
                }
                self.prefix.push_str(&chunk[..keep]);
            }
            self.bytes += written;
            input = &input[read..];
            if state == encoding_rs::CoderResult::InputEmpty {
                break;
            }
        }
    }
}

/// Turns a byte range of the log into a bounded window. Feed chunks, then call `finish`.
pub struct WindowBuilder<'a> {
    spec: WindowSpec,
    cleaner: &'a mut Cleaner,
    first_line: u64,
    line_start: u64,
    last_displayed: u64,
    newlines: u64,
    total_lines: u64,
    line: Vec<u8>,
    decoded: Option<DecodedLine>,
    trailing_spaces: usize,
    line_started: bool,
    head: Vec<Candidate>,
    head_bytes: usize,
    head_open: bool,
    tail: VecDeque<Candidate>,
    tail_bytes: usize,
    bad_lines: u64,
    has_c1_controls: bool,
}

impl<'a> WindowBuilder<'a> {
    fn line_capacity(spec: WindowSpec, max_lines: u64) -> usize {
        usize::try_from(max_lines)
            .unwrap_or(usize::MAX)
            .min(spec.budget.saturating_add(1))
    }

    /// Holds both candidate arrays until decoding and assembly finish. Text buffers use the
    /// caller's separate workspace; the line count comes from the frozen input range.
    pub fn reserve_lines(
        spec: WindowSpec,
        max_lines: u64,
        workspace: &mut Lease,
    ) -> std::io::Result<Lease> {
        let arrays = if spec.truncate == Truncate::Head {
            1
        } else {
            2
        };
        let bytes = Self::line_capacity(spec, max_lines)
            .checked_mul(std::mem::size_of::<Candidate>())
            .and_then(|bytes| bytes.checked_mul(arrays));
        let bytes = bytes
            .filter(|&bytes| workspace.try_grow(bytes))
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::OutOfMemory,
                    "output line workspace is full",
                )
            })?;
        Ok(workspace.split_off(bytes))
    }

    /// `first_line` is the starting log line; `max_lines` bounds lines in the frozen input.
    pub fn new(
        spec: WindowSpec,
        cleaner: &'a mut Cleaner,
        first_line: u64,
        max_lines: u64,
    ) -> Self {
        if !spec.include_markers {
            debug_assert_ne!(spec.truncate, Truncate::HeadTail);
        }
        let capacity = Self::line_capacity(spec, max_lines);
        let tail_capacity = if spec.truncate == Truncate::Head {
            0
        } else {
            capacity
        };
        let head = Vec::with_capacity(capacity);
        let tail = VecDeque::with_capacity(tail_capacity);
        debug_assert_eq!(head.capacity(), capacity);
        debug_assert_eq!(tail.capacity(), tail_capacity);
        Self {
            spec,
            cleaner,
            first_line,
            line_start: first_line,
            last_displayed: first_line,
            newlines: 0,
            total_lines: 0,
            line: Vec::new(),
            decoded: None,
            trailing_spaces: 0,
            line_started: false,
            head,
            head_bytes: 0,
            head_open: true,
            tail,
            tail_bytes: 0,
            bad_lines: 0,
            has_c1_controls: false,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if !self.spec.clean {
                if byte == b'\n' {
                    self.end_line(true);
                } else {
                    self.append(byte);
                }
            } else if self.spec.raw {
                self.raw_byte(byte);
            } else {
                self.clean_byte(byte);
            }
        }
    }

    fn raw_byte(&mut self, byte: u8) {
        // Advance the full cleaning state for later windows, ignoring only its rendering decision.
        let _ = self.cleaner.step(byte, self.spec.keep_nul);
        if byte == b'\n' {
            self.end_line(true);
        } else {
            self.append(byte);
        }
    }

    fn clean_byte(&mut self, byte: u8) {
        let (clear, step) = self.cleaner.step(byte, self.spec.keep_nul);
        if clear {
            if let Some(mut decoded) = self.decoded.take() {
                if !self.has_c1_controls {
                    decoded.push(&self.line, true, 0);
                    self.has_c1_controls |= decoded.has_c1_controls;
                }
            } else if !self.has_c1_controls && !self.line.is_empty() {
                let (decoded, _) = self.spec.encoding.decode_without_bom_handling(&self.line);
                if contains_c1_control(&decoded) {
                    self.has_c1_controls = true;
                }
            }
            self.line.clear();
            self.trailing_spaces = 0;
        }
        match step {
            Step::Nothing => self.newlines += u64::from(byte == b'\n'),
            Step::Append => {
                self.trailing_spaces = if byte == b' ' {
                    self.trailing_spaces + 1
                } else {
                    0
                };
                self.append(byte);
            }
            Step::Control => self.line_started = true,
            Step::EndLine => self.end_line(true),
        }
    }

    fn append(&mut self, byte: u8) {
        self.line_started = true;
        if self.line.len() == 8192 {
            self.decoded
                .get_or_insert_with(|| DecodedLine::new(self.spec.encoding))
                .push(&self.line, false, self.spec.budget);
            self.line.clear();
        }
        self.line.push(byte);
    }

    fn end_line(&mut self, terminated: bool) {
        if terminated && self.spec.raw && !self.spec.include_markers {
            self.append(b'\n');
        }
        let last = self.first_line + self.newlines;
        self.newlines += u64::from(terminated);
        let first = std::mem::replace(&mut self.line_start, self.first_line + self.newlines);
        let bytes = std::mem::take(&mut self.line);
        self.line_started = false;
        if std::mem::take(&mut self.cleaner.continued) && bytes.is_empty() && self.decoded.is_none()
        {
            return;
        }
        let trailing_spaces = std::mem::take(&mut self.trailing_spaces);
        let limit = self.spec.budget;
        let (mut prefix, mut dropped, had_errors) = if let Some(mut decoded) = self.decoded.take() {
            decoded.push(&bytes, true, limit);
            self.has_c1_controls |= decoded.has_c1_controls;
            let dropped = decoded.bytes - decoded.prefix.len();
            (decoded.prefix, dropped, decoded.had_errors)
        } else {
            let (decoded, errors) = self.spec.encoding.decode_without_bom_handling(&bytes);
            if !self.has_c1_controls && contains_c1_control(&decoded) {
                self.has_c1_controls = true;
            }
            let mut text = decoded.into_owned();
            let full = text.len();
            if full > limit {
                let mut keep = limit;
                while !text.is_char_boundary(keep) {
                    keep -= 1;
                }
                text.truncate(keep);
            }
            let dropped = full - text.len();
            (text, dropped, errors)
        };
        if had_errors {
            self.bad_lines += 1;
        }
        // Spaces before omitted text are significant. Trim only the actual end of the line,
        // including terminal padding beyond the retained prefix.
        let stored_padding = trailing_spaces.saturating_sub(dropped);
        prefix.truncate(prefix.len() - stored_padding);
        prefix = prefix.into_boxed_str().into_string();
        dropped = dropped.saturating_sub(trailing_spaces);
        self.last_displayed = last;
        self.place(Candidate {
            first,
            last,
            prefix,
            dropped,
        });
    }

    fn place(&mut self, cand: Candidate) {
        if self.head.capacity() == 0 {
            return;
        }
        self.total_lines += 1;
        let separator = usize::from(!self.spec.raw || self.spec.include_markers);
        let total = self.spec.budget.saturating_add(separator);
        if self.head_open {
            if cand.dropped == 0 {
                let cost = cand.prefix.len().saturating_add(separator);
                if self.head_bytes.saturating_add(cost) <= total
                    && self.head.len() < self.head.capacity()
                {
                    self.head_bytes += cost;
                    debug_assert!(self.head.len() < self.head.capacity());
                    self.head.push(cand);
                    return;
                }
            }
            self.head_open = false;
            if self.head.is_empty() {
                self.head_bytes = cand.prefix.len().saturating_add(separator);
                debug_assert!(self.head.len() < self.head.capacity());
                self.head.push(cand);
                return;
            }
        }
        if self.spec.truncate == Truncate::Head {
            return;
        }
        if cand.dropped > 0 {
            self.tail.clear();
            self.tail_bytes = cand.prefix.len().saturating_add(separator);
            debug_assert!(self.tail.len() < self.tail.capacity());
            self.tail.push_back(cand);
            return;
        }
        if self.tail.back().is_some_and(|back| back.dropped > 0) {
            self.tail.clear();
            self.tail_bytes = 0;
        }
        let cost = cand.prefix.len().saturating_add(separator);
        while !self.tail.is_empty()
            && (self.tail_bytes.saturating_add(cost) > total
                || self.tail.len() == self.tail.capacity())
        {
            let dropped = self.tail.pop_front().expect("tail is nonempty");
            self.tail_bytes -= dropped.prefix.len().saturating_add(separator);
        }
        self.tail_bytes = self.tail_bytes.saturating_add(cost);
        debug_assert!(self.tail.len() < self.tail.capacity());
        self.tail.push_back(cand);
    }

    pub fn finish(mut self) -> Window {
        if self.line_started || !self.line.is_empty() {
            // Deliver the fragment now. Keep the escape and CR parser states for the next read.
            self.end_line(false);
            self.cleaner.continued = true;
        }
        let budget = self.spec.budget;
        let empty = self.total_lines == 0;
        let (text, cut_lines, omitted) = self.assemble();
        debug_assert!(
            text.len() <= budget,
            "window body {} exceeds budget {budget}",
            text.len()
        );
        Window {
            text,
            cut_lines,
            omitted,
            bad_lines: self.bad_lines,
            encoding: self.spec.encoding,
            auto_detected: false,
            has_c1_controls: self.has_c1_controls,
            source: self.spec.source,
            newlines: self.newlines,
            empty,
        }
    }

    fn assemble(&mut self) -> (String, u64, Option<(u64, u64)>) {
        let budget = self.spec.budget;
        let separator = if self.spec.raw && !self.spec.include_markers {
            ""
        } else {
            "\n"
        };
        if self.total_lines == 0 {
            return (String::new(), 0, None);
        }
        if self.head_open {
            let text = join_lines(self.head.iter().map(|cand| cand.prefix.as_str()), separator);
            return (text, 0, None);
        }
        let first_num = self.head[0].first;
        let last_num = self.last_displayed;
        if self.total_lines == 1 {
            if budget == 0 {
                return (String::new(), 0, Some((first_num, last_num)));
            }
            let mut text = self.head[0].prefix.clone();
            if self.spec.include_markers {
                cut_line_to_budget(&mut text, budget, self.head[0].dropped);
            }
            if text.is_empty() {
                return (String::new(), 0, Some((first_num, last_num)));
            }
            return (text, 1, None);
        }

        let source = self.spec.source;
        let fallback_all = || {
            let mut marker = format_marker(source, first_num, last_num);
            cut_to(&mut marker, budget.saturating_add(1));
            (marker, 0, Some((first_num, last_num)))
        };

        if self.spec.truncate == Truncate::Head {
            let first = &self.head[0];
            if first.dropped > 0 {
                let mut text = first.prefix.clone();
                if self.spec.include_markers {
                    cut_line_to_budget(&mut text, budget, first.dropped);
                }
                if text.is_empty() {
                    return (text, 0, Some((first_num, last_num)));
                }
                return (text, 1, Some((first.last + 1, last_num)));
            }
            let text = join_lines(self.head.iter().map(|cand| cand.prefix.as_str()), separator);
            return (
                text,
                0,
                Some((
                    self.head.last().expect("head includes the first line").last + 1,
                    last_num,
                )),
            );
        }

        // Suffix lines after line 0, ordered from the last line backwards.
        let contiguous = self.head.len() as u64 + self.tail.len() as u64 == self.total_lines;
        let suffix_head = if contiguous { &self.head[1..] } else { &[] };
        let suffix_len = self.tail.len() + suffix_head.len();
        let suffix_rev = self.tail.iter().rev().chain(suffix_head.iter().rev());

        if self.spec.truncate == Truncate::Tail {
            let mut tail_used = 0usize;
            let mut t = 0usize;
            for cand in suffix_rev.clone() {
                let next_used = tail_used + cand.prefix.len() + separator.len();
                if cand.dropped > 0 || next_used > budget.saturating_add(separator.len()) {
                    break;
                }
                tail_used = next_used;
                t += 1;
            }
            if t > 0 {
                let text = join_lines(
                    suffix_rev
                        .clone()
                        .rev()
                        .skip(suffix_len - t)
                        .map(|cand| cand.prefix.as_str()),
                    separator,
                );
                let first = suffix_rev.clone().nth(t - 1).expect("selected tail exists");
                return (text, 0, Some((first_num, first.first - 1)));
            }
            let last = suffix_rev.clone().next().expect("overflow has a suffix");
            let mut text = last.prefix.clone();
            if self.spec.include_markers {
                cut_line_to_budget(&mut text, budget, last.dropped);
            }
            if text.is_empty() {
                return (text, 0, Some((first_num, last_num)));
            }
            return (text, 1, Some((first_num, last.first - 1)));
        }

        debug_assert!(self.spec.include_markers);

        // Truncate::HeadTail multi-line overflow (Rule 5).
        let max_marker_len = format!(
            "... [{} lines omitted: {source} lines {last_num}-{last_num}] ...",
            last_num - first_num + 1
        )
        .len();
        if budget <= max_marker_len + 2 {
            return fallback_all();
        }
        let head_reserve = budget / 10;
        let after_marker = budget - max_marker_len;
        let tail_budget = after_marker.saturating_sub(head_reserve);
        if tail_budget <= 1 {
            return fallback_all();
        }

        let mut tail_count = 0usize;
        let mut tail_used = 0usize;
        for cand in suffix_rev.clone() {
            if cand.dropped > 0 {
                break;
            }
            let cost = cand.prefix.len() + 1;
            if tail_used + cost <= tail_budget {
                tail_used += cost;
                tail_count += 1;
            } else {
                break;
            }
        }
        let mut cut_tail = None;
        if tail_count == 0 {
            let last_cand = suffix_rev.clone().next().expect("overflow has a suffix");
            let mut last_text = last_cand.prefix.clone();
            cut_line_to_budget(&mut last_text, tail_budget - 1, last_cand.dropped);
            if !last_text.is_empty() {
                tail_used = last_text.len() + 1;
                cut_tail = Some(last_text);
            }
        }
        let tail_cuts = u64::from(cut_tail.is_some());
        let kept_count = tail_count + usize::from(cut_tail.is_some());
        let tail_lines = || {
            suffix_rev
                .clone()
                .rev()
                .skip(suffix_len - tail_count)
                .map(|cand| cand.prefix.as_str())
                .chain(cut_tail.iter().map(String::as_str))
        };
        let first_tail_num = kept_count.checked_sub(1).map_or(last_num + 1, |index| {
            suffix_rev
                .clone()
                .nth(index)
                .expect("selected tail exists")
                .first
        });
        let before_tail = self.total_lines as usize - kept_count;
        let mut head_used = 0usize;
        let mut h = 0usize;
        for cand in self.head.iter().take(before_tail) {
            if cand.dropped > 0 {
                break;
            }
            let next_used = head_used + cand.prefix.len() + 1;
            let rem = before_tail - (h + 1);
            let fits = if rem == 0 {
                next_used + tail_used <= budget + 1
            } else {
                let m_len = format_marker(source, cand.last + 1, first_tail_num - 1).len();
                next_used + m_len + tail_used <= budget
            };
            if fits {
                head_used = next_used;
                h += 1;
            } else {
                break;
            }
        }

        if h == before_tail {
            return (
                join_lines(
                    self.head[..h]
                        .iter()
                        .map(|c| c.prefix.as_str())
                        .chain(tail_lines()),
                    "\n",
                ),
                tail_cuts,
                None,
            );
        }
        if h > 0 {
            let omitted = (self.head[h - 1].last + 1, first_tail_num - 1);
            let marker = format_marker(source, omitted.0, omitted.1);
            return (
                join_lines(
                    self.head[..h]
                        .iter()
                        .map(|c| c.prefix.as_str())
                        .chain(std::iter::once(marker.as_str()))
                        .chain(tail_lines()),
                    "\n",
                ),
                tail_cuts,
                Some(omitted),
            );
        }

        if before_tail == 1 && kept_count > 0 {
            let avail = budget.saturating_sub(tail_used);
            if avail > 0 {
                let mut line0 = self.head[0].prefix.clone();
                cut_line_to_budget(&mut line0, avail, self.head[0].dropped);
                if !line0.is_empty() {
                    return (
                        join_lines(std::iter::once(line0.as_str()).chain(tail_lines()), "\n"),
                        1 + tail_cuts,
                        None,
                    );
                }
            }
            let marker = format_marker(source, first_num, self.head[0].last);
            if marker.len() + tail_used <= budget {
                return (
                    join_lines(std::iter::once(marker.as_str()).chain(tail_lines()), "\n"),
                    tail_cuts,
                    Some((first_num, self.head[0].last)),
                );
            }
            return fallback_all();
        }

        let omitted = (self.head[0].last + 1, first_tail_num - 1);
        let marker = format_marker(source, omitted.0, omitted.1);
        if budget > marker.len() + tail_used + 1 {
            let avail = budget - marker.len() - tail_used - 1;
            let mut line0 = self.head[0].prefix.clone();
            cut_line_to_budget(&mut line0, avail, self.head[0].dropped);
            if !line0.is_empty() {
                return (
                    join_lines(
                        [line0.as_str(), marker.as_str()]
                            .into_iter()
                            .chain(tail_lines()),
                        "\n",
                    ),
                    1 + tail_cuts,
                    Some(omitted),
                );
            }
        }
        let omitted_all = (first_num, first_tail_num - 1);
        let marker_all = format_marker(source, omitted_all.0, omitted_all.1);
        if kept_count > 0 && marker_all.len() + tail_used <= budget {
            return (
                join_lines(
                    std::iter::once(marker_all.as_str()).chain(tail_lines()),
                    "\n",
                ),
                tail_cuts,
                Some(omitted_all),
            );
        }
        fallback_all()
    }
}

fn join_lines<'a>(lines: impl Iterator<Item = &'a str> + Clone, separator: &str) -> String {
    let (bytes, count) = lines.clone().fold((0, 0usize), |(bytes, count), line| {
        (bytes + line.len(), count + 1)
    });
    let mut text = String::with_capacity(bytes + separator.len() * count.saturating_sub(1));
    for (index, line) in lines.enumerate() {
        if index > 0 {
            text.push_str(separator);
        }
        text.push_str(line);
    }
    text
}

/// A byte count for a note: `64 KiB`, or `999 bytes` below a kibibyte.
fn brief_bytes(bytes: usize) -> String {
    if bytes >= 1024 && bytes.is_multiple_of(1024) {
        format!("{} KiB", bytes >> 10)
    } else {
        format!("{bytes} bytes")
    }
}

/// Cuts `text` on a character boundary so `text` and its `… [line cut at <budget>; <n> more
/// bytes]` marker fit within `limit` bytes together, falling back to `cut_to` when `limit` is too
/// small to hold the full marker.
fn cut_line_to_budget(text: &mut String, limit: usize, already_dropped: usize) {
    let budget_label = brief_bytes(limit);
    let max_dropped = already_dropped + text.len();
    let max_marker = format!(" … [line cut at {budget_label}; {max_dropped} more bytes]");
    if limit < max_marker.len() {
        if already_dropped == 0 && text.len() <= limit {
            return;
        }
        if limit < 2 * MARK.len() {
            let mut end = limit.min(text.len());
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            text.truncate(end);
            return;
        }
        let mut end = (limit - MARK.len()).min(text.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        text.push_str(MARK);
        return;
    }
    let mut keep = (limit - max_marker.len()).min(text.len());
    while !text.is_char_boundary(keep) {
        keep -= 1;
    }
    let dropped = already_dropped + (text.len() - keep);
    let mut marker = format!(" … [line cut at {budget_label}; {dropped} more bytes]");
    if marker.len() < max_marker.len() {
        let mut alt_keep = (limit - marker.len()).min(text.len());
        while !text.is_char_boundary(alt_keep) {
            alt_keep -= 1;
        }
        if alt_keep > keep {
            let alt_dropped = already_dropped + (text.len() - alt_keep);
            let alt_marker = format!(" … [line cut at {budget_label}; {alt_dropped} more bytes]");
            if alt_keep + alt_marker.len() <= limit {
                keep = alt_keep;
                marker = alt_marker;
            }
        }
    }
    text.truncate(keep);
    text.push_str(&marker);
}

/// Shortens `text` to at most `budget - 1` bytes, with a cut marker when it fits, on a char
/// boundary. Returns whether it cut anything.
pub fn cut_to(text: &mut String, budget: usize) -> bool {
    if text.len() < budget {
        return false;
    }
    let limit = budget.saturating_sub(1);
    if limit < 2 * MARK.len() {
        // Too little room for a marker: keep only what fits.
        let mut end = limit;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
        return true;
    }
    let keep = limit - MARK.len();
    let mut end = keep;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str(MARK);
    true
}

/// What a cut line ends with when the full byte-count note cannot fit.
const MARK: &str = " … [cut]";

/// Fits PTY screen rows into `room` bytes by dropping top rows first, then cutting the remaining
/// bottom row if needed. Returns `(body, omitted_rows, line_cut)`.
pub fn fit_screen_rows(
    rows: &[String],
    room: usize,
    include_markers: bool,
) -> (String, usize, bool) {
    let mut body = rows.join("\n");
    let mut omitted = 0;
    while body.len() > room && omitted + 1 < rows.len() {
        omitted += 1;
        body = if include_markers {
            format!(
                "... [{omitted} top rows omitted] ...\n{}",
                rows[omitted..].join("\n")
            )
        } else {
            rows[omitted..].join("\n")
        };
    }
    let line_cut = if include_markers {
        cut_to(&mut body, room.saturating_add(1))
    } else if body.len() > room {
        let mut end = room;
        while !body.is_char_boundary(end) {
            end -= 1;
        }
        body.truncate(end);
        true
    } else {
        false
    };
    (body, omitted, line_cut)
}

/// Length of an incomplete UTF-8 sequence at the end of `tail` (the last 1..=3 bytes).
pub fn incomplete_utf8_suffix(tail: &[u8]) -> usize {
    let suffix = &tail[tail.len().saturating_sub(3)..];
    let Some(lead) = suffix.iter().rposition(|&b| b & 0xc0 != 0x80) else {
        return 0;
    };
    let candidate = &suffix[lead..];
    match std::str::from_utf8(candidate) {
        Err(error) if error.error_len().is_none() => candidate.len(),
        _ => 0,
    }
}

/// Raw bytes to leave for the next poll, starting at the first byte of an unfinished
/// character. Escape syntax between or after its bytes counts toward the raw distance.
pub(crate) fn incomplete_suffix_reader(
    mut reader: impl std::io::Read,
    encoding: &'static Encoding,
    mut clean: Option<(Cleaner, bool)>,
) -> std::io::Result<u64> {
    let mut decoder = encoding.new_decoder_without_bom_handling();
    let mut source = [0; 4096];
    let mut decoded = [0; 4096];
    let mut raw = 0_u64;
    // encoding_rs can report up to six consumed bytes for an unfinished sequence.
    let mut offsets = [0_u64; 8];
    let mut next = 0;
    loop {
        let count = match reader.read(&mut source) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            other => other?,
        };
        if count == 0 {
            break;
        }
        let visible = if let Some((cleaner, keep_nul)) = &mut clean {
            let mut len = 0;
            let mut reset = false;
            for i in 0..count {
                let byte = source[i];
                let (clear, step) = cleaner.step(byte, *keep_nul);
                if clear || matches!(step, Step::EndLine) {
                    len = 0;
                    reset = true;
                }
                if matches!(step, Step::Append) {
                    offsets[next] = raw + i as u64;
                    next = (next + 1) % offsets.len();
                    source[len] = byte;
                    len += 1;
                }
            }
            if reset {
                decoder = encoding.new_decoder_without_bom_handling();
            }
            len
        } else {
            count
        };
        raw += count as u64;
        let mut input = &source[..visible];
        loop {
            let (result, consumed, _, _) = decoder.decode_to_utf8(input, &mut decoded, false);
            input = &input[consumed..];
            if result == encoding_rs::CoderResult::InputEmpty {
                break;
            }
        }
    }
    Ok(
        match decoder
            .decode_to_utf8_without_replacement(&[], &mut decoded, true)
            .0
        {
            encoding_rs::DecoderResult::Malformed(len, after) => {
                if clean.is_some() {
                    let held = usize::from(len) + usize::from(after);
                    raw - offsets[(next + offsets.len() - held) % offsets.len()]
                } else {
                    u64::from(len)
                }
            }
            _ => 0,
        },
    )
}

#[cfg(test)]
fn incomplete_legacy_suffix(line: &[u8], encoding: &'static Encoding) -> usize {
    incomplete_suffix_reader(line, encoding, None).unwrap() as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    const LARGE_BUDGET: usize = 4 << 20;

    fn matcher(
        needles: &[String],
        encoding: &'static Encoding,
        cleaner: Option<Cleaner>,
    ) -> Matcher {
        regex_matcher(needles, &[], encoding, cleaner)
    }

    fn regex_matcher(
        needles: &[String],
        patterns: &[&str],
        encoding: &'static Encoding,
        cleaner: Option<Cleaner>,
    ) -> Matcher {
        let pat_strings: Vec<String> = patterns.iter().map(|p| (*p).to_owned()).collect();
        let compiled = pat_strings
            .iter()
            .map(|p| (p.clone(), compile_regex(p).unwrap()))
            .collect();
        let lease = Matcher::reserve(needles, &pat_strings, crate::lease::process_pool()).unwrap();
        let mode = if cleaner.is_some() {
            MatchMode::Clean { keep_nul: false }
        } else {
            MatchMode::Verbatim
        };
        Matcher::new(
            needles,
            compiled,
            encoding,
            cleaner.unwrap_or_default(),
            mode,
            lease,
        )
    }

    fn window(chunks: &[&[u8]], truncate: Truncate, budget: usize, raw: bool) -> Window {
        let mut cleaner = Cleaner::default();
        let spec = WindowSpec {
            truncate,
            budget,
            raw,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
        for chunk in chunks {
            builder.push(chunk);
        }
        builder.finish()
    }

    #[test]
    fn retained_lines_release_capacity_after_padding_and_prefix_cuts() {
        for truncate in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            let mut cleaner = Cleaner::default();
            let spec = WindowSpec {
                truncate,
                budget: 64,
                raw: false,
                clean: true,
                keep_nul: false,
                include_markers: true,
                encoding: encoding_rs::UTF_8,
                source: "log",
            };
            let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
            for line in [
                format!("x{}\n", " ".repeat(1024)),
                format!("{}\n", "y".repeat(1024)),
            ] {
                builder.push(line.as_bytes());
                for retained in builder.head.iter().chain(builder.tail.iter()) {
                    assert_eq!(retained.prefix.capacity(), retained.prefix.len());
                }
            }
            assert!(builder.finish().text.len() <= 64);
        }
    }

    #[test]
    fn legacy_suffix_streams_across_short_reads_without_losing_decoder_state() {
        struct ShortReads<'a> {
            bytes: &'a [u8],
            size: usize,
            interrupt: bool,
        }
        impl std::io::Read for ShortReads<'_> {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                if std::mem::take(&mut self.interrupt) {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                let count = buffer.len().min(self.size).min(self.bytes.len());
                buffer[..count].copy_from_slice(&self.bytes[..count]);
                self.bytes = &self.bytes[count..];
                Ok(count)
            }
        }
        let mut text = vec![b'a'; 4095];
        text.extend_from_slice(&[0x81, 0x30, 0x81, 0x30]);
        for held in 0..4 {
            let mut input = text.clone();
            input.extend_from_slice(&[0x81, 0x30, 0x81][..held]);
            for size in [1, 2, 3, 4096] {
                let reader = ShortReads {
                    bytes: &input,
                    size,
                    interrupt: true,
                };
                assert_eq!(
                    incomplete_suffix_reader(reader, encoding_rs::GB18030, None).unwrap(),
                    held as u64
                );
            }
        }
    }

    #[test]
    fn window_line_reservation_covers_fixed_capacities_and_control_budget() {
        for truncate in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            let spec = WindowSpec {
                truncate,
                budget: 64 << 10,
                raw: false,
                clean: true,
                keep_nul: false,
                include_markers: true,
                encoding: encoding_rs::UTF_8,
                source: "log",
            };
            let memory = BytePool::new(crate::lease::CONTROL_LIMIT);
            let bytes = crate::service::core::text_workspace_bytes(spec.budget);
            let mut workspace = memory.try_acquire(bytes).unwrap();
            let lines = 150_000;
            let slots = WindowBuilder::reserve_lines(spec, lines, &mut workspace).unwrap();
            let mut cleaner = Cleaner::default();
            let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, lines);
            let capacities = (builder.head.capacity(), builder.tail.capacity());
            assert_eq!(
                slots.bytes(),
                (capacities.0 + capacities.1) * std::mem::size_of::<Candidate>()
            );
            for _ in 0..lines {
                builder.push(b"\n");
            }
            assert_eq!(
                (builder.head.capacity(), builder.tail.capacity()),
                capacities
            );
            assert_eq!(builder.total_lines, lines);
            let window = builder.finish();
            assert!(window.text.len() <= spec.budget);
            assert!(window.omitted.is_some());
            drop(slots);
            assert_eq!(memory.used(), bytes);
            drop(window);
            drop(workspace);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn window_line_reservations_preserve_eight_small_default_program_reads() {
        let memory = BytePool::new(crate::lease::DEFAULT_LIMIT);
        let spec = WindowSpec {
            truncate: Truncate::Head,
            budget: 4 << 20,
            raw: false,
            clean: true,
            keep_nul: true,
            include_markers: false,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut held = Vec::new();
        for _ in 0..8 {
            let mut workspace = memory
                .try_acquire(crate::service::core::text_workspace_bytes(spec.budget))
                .unwrap();
            let slots = WindowBuilder::reserve_lines(spec, 5, &mut workspace).unwrap();
            let mut cleaner = Cleaner::default();
            let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, 5);
            assert_eq!(builder.head.capacity(), 5);
            assert_eq!(builder.tail.capacity(), 0);
            builder.push(b"one\ntwo\nthree\nfour\n");
            let window = builder.finish();
            assert_eq!(window.text, "one\ntwo\nthree\nfour");
            held.push((window, slots, workspace));
        }
        assert!(memory.used() < crate::lease::DEFAULT_LIMIT);
        drop(held);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn cleaning_strips_escapes_and_keeps_text_after_the_last_carriage_return() {
        let out = window(
            &[
                b"\x1b[32mok\x1b[0m\r\r\n",
                b"10%\r50%\r\x1b[",
                b"2K100%\n",
                b"\x1b]0;title\x07done",
            ],
            Truncate::HeadTail,
            LARGE_BUDGET,
            false,
        );
        assert_eq!(out.text, "ok\n100%\ndone");
        assert_eq!(out.newlines, 2);
    }

    // The winpty replay's widenedEdit puts the cursor back on an open line.
    const WIDENED_EDIT: &[u8] =
        b"\x1b[0;37;40mONE\x1b[0m\x1b[?25l\x1b[1;1H\r\x1b[2K\x1b[0;37;40mTWO\x1b[0m";

    #[test]
    fn carriage_returns_survive_non_erasing_escapes() {
        for (input, expected) in [
            (WIDENED_EDIT, "TWO"),
            (&b"kept\r\x1b[0m\nNEXT\n"[..], "kept\nNEXT"),
            (&b"kept\r\x1b[?25l\x1b[?25h\n"[..], "kept"),
            (&b"kept\r\x1b]0;title\x07\n"[..], "kept"),
            (&b"old\r\x1b[32mnew\n"[..], "new"),
            (&b"old\r\x1b[2K\n"[..], ""),
            (&b"kept\r\x07\x7f\n"[..], "kept"),
        ] {
            for chunks in [vec![input], input.chunks(1).collect()] {
                let out = window(&chunks, Truncate::HeadTail, LARGE_BUDGET, false);
                assert_eq!(out.text, expected, "{input:?}");
            }
        }
    }

    #[test]
    fn utf8_split_across_chunks_decodes_cleanly() {
        let input = "中文😀\n".as_bytes();
        let out = window(
            &[&input[..2], &input[2..5], &input[5..]],
            Truncate::HeadTail,
            LARGE_BUDGET,
            false,
        );
        assert_eq!(out.text, "中文😀");
        assert_eq!(out.bad_lines, 0);
    }

    #[test]
    fn raw_mode_keeps_escapes_and_carriage_returns() {
        let out = window(
            &[b"\x1b[1mA\r\nB\rC\n"],
            Truncate::HeadTail,
            LARGE_BUDGET,
            true,
        );
        assert_eq!(out.text, "\x1b[1mA\r\nB\rC");
        let mut cleaner = Cleaner::default();
        let spec = |raw| WindowSpec {
            truncate: Truncate::HeadTail,
            budget: LARGE_BUDGET,
            raw,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut first = WindowBuilder::new(spec(true), &mut cleaner, 1, u64::MAX);
        first.push(b"x\x1b[");
        first.finish();
        let mut second = WindowBuilder::new(spec(false), &mut cleaner, 1, u64::MAX);
        second.push(b"31mRED\n");
        assert_eq!(second.finish().text, "RED");
    }

    #[test]
    fn raw_windows_consume_pending_crlf_state() {
        let mut cleaner = Cleaner::default();
        let spec = |raw| WindowSpec {
            truncate: Truncate::HeadTail,
            budget: LARGE_BUDGET,
            raw,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut first = WindowBuilder::new(spec(false), &mut cleaner, 1, u64::MAX);
        first.push(b"first\r");
        assert_eq!(first.finish().text, "first");
        let mut raw = WindowBuilder::new(spec(true), &mut cleaner, 1, u64::MAX);
        raw.push(b"RAW\n");
        assert_eq!(raw.finish().text, "RAW");
        let mut last = WindowBuilder::new(spec(false), &mut cleaner, 2, u64::MAX);
        last.push(b"\nnext\n");
        let out = last.finish();
        assert_eq!(out.text, "\nnext");
        assert_eq!(out.newlines, 2);

        let mut raw = WindowBuilder::new(spec(true), &mut cleaner, 4, u64::MAX);
        raw.push(b"raw\r");
        assert_eq!(raw.finish().text, "raw\r");
        let mut last = WindowBuilder::new(spec(false), &mut cleaner, 4, u64::MAX);
        last.push(b"\nnext\n");
        let out = last.finish();
        assert_eq!(out.text, "next");
        assert_eq!(out.newlines, 2);
    }

    #[test]
    fn keep_nul_preserves_nul_only_when_requested() {
        let sample = b"a b\0c\nd\0";
        for (keep_nul, expected) in [(false, "a bc\nd"), (true, "a b\0c\nd\0")] {
            let mut cleaner = Cleaner::default();
            let mut builder = WindowBuilder::new(
                WindowSpec {
                    truncate: Truncate::Head,
                    budget: LARGE_BUDGET,
                    raw: false,
                    clean: true,
                    keep_nul,
                    include_markers: true,
                    encoding: encoding_rs::UTF_8,
                    source: "log",
                },
                &mut cleaner,
                1,
                u64::MAX,
            );
            builder.push(sample);
            let out = builder.finish();
            assert_eq!(out.text, expected, "keep_nul={keep_nul}");
        }
    }

    #[test]
    fn windows_respect_the_budget_and_name_the_omitted_log_lines() {
        let input: String = (1..=100).map(|n| format!("line{n:03}\n")).collect();
        for (mode, budget) in [
            (Truncate::HeadTail, 200),
            (Truncate::Head, 200),
            (Truncate::Tail, 200),
        ] {
            let out = window(&[input.as_bytes()], mode, budget, false);
            let (first, last) = out.omitted.expect("lines must be omitted");
            assert!(out.text.len() <= budget, "{mode:?}: {}", out.text.len());
            let shown: Vec<&str> = out.text.lines().filter(|l| l.starts_with("line")).collect();
            assert_eq!(shown.len() as u64 + (last - first + 1), 100, "{mode:?}");
            match mode {
                Truncate::Head => assert_eq!((shown[0], last), ("line001", 100)),
                Truncate::Tail => assert_eq!((first, *shown.last().unwrap()), (1, "line100")),
                Truncate::HeadTail => {
                    assert_eq!((shown[0], *shown.last().unwrap()), ("line001", "line100"));
                }
            }
            assert_eq!(
                out.text.contains(&format!("log lines {first}-{last}")),
                mode == Truncate::HeadTail
            );
        }
    }

    #[test]
    fn lines_split_between_windows_yield_no_phantom_lines() {
        let mut cleaner = Cleaner::default();
        let spec = || WindowSpec {
            truncate: Truncate::HeadTail,
            budget: LARGE_BUDGET,
            raw: false,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut first = WindowBuilder::new(spec(), &mut cleaner, 1, u64::MAX);
        first.push(b"Password:\r");
        assert_eq!(first.finish().text, "Password:");
        let mut second = WindowBuilder::new(spec(), &mut cleaner, 1, u64::MAX);
        second.push(b"\nnext\n");
        let out = second.finish();
        assert_eq!(out.text, "next");
        assert_eq!(out.newlines, 2);
    }

    #[test]
    fn physical_log_ranges_survive_split_lines_and_multiline_escapes() {
        let spec = |truncate| WindowSpec {
            truncate,
            budget: 180,
            raw: false,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut cleaner = Cleaner::default();
        for prefix in [b"partial".as_slice(), b"partial\r"] {
            let mut first = WindowBuilder::new(spec(Truncate::Head), &mut cleaner, 1, u64::MAX);
            first.push(prefix);
            assert_eq!(first.finish().text, "partial");
            let mut second = WindowBuilder::new(spec(Truncate::Head), &mut cleaner, 1, u64::MAX);
            second.push(b"\n\n");
            second.push(&[b'x'; 175]);
            second.push(b"\ndropped\n");
            let result = second.finish();
            assert_eq!(result.text, format!("\n{}", "x".repeat(175)));
            assert_eq!(result.omitted, Some((4, 4)));
            assert_eq!(result.newlines, 4);
        }

        let row = "a".repeat(100);
        let body = format!("{row}\n{row}\x1b]0;title\nsecond\nthird\x07\n{row}\n");
        for (truncate, omitted) in [
            (Truncate::Head, (2, 5)),
            (Truncate::Tail, (1, 4)),
            (Truncate::HeadTail, (2, 4)),
        ] {
            let mut builder = WindowBuilder::new(spec(truncate), &mut cleaner, 1, u64::MAX);
            builder.push(body.as_bytes());
            let result = builder.finish();
            assert_eq!(result.newlines, 5);
            assert_eq!(result.omitted, Some(omitted), "{:?}", result.text);
        }
        let mut inside = WindowBuilder::new(spec(Truncate::Head), &mut cleaner, 1, u64::MAX);
        inside.push(b"\x1b]title\nmore\n");
        let hidden = inside.finish();
        assert!(hidden.is_empty());
        assert_eq!(hidden.newlines, 2);
        let mut next = WindowBuilder::new(spec(Truncate::Head), &mut cleaner, 3, u64::MAX);
        next.push(b"title\x07A\n");
        next.push(&[b'x'; 200]);
        assert_eq!(next.finish().omitted, Some((4, 4)));
    }

    #[test]
    fn charset_and_control_strings_stay_hidden_across_reads() {
        for sequence in [
            b"\x1b(B\x1b[m".as_slice(),
            b"\x1b$(B",
            b"\x1b(\x7fB",
            b"\x1b(\x07B",
            b"\x1b\x07(\x7fB",
            b"\x1bPqhidden\x9c",
            b"\x1bP?2;3$qhidden\x9c",
            b"\x1bP\x9c12qhidden\x1b\\",
            b"\x1bP1?qhidden\x9chidden\x1b\\",
            b"\x1bP 0qhidden\x9chidden\x1b\\",
            b"\x1b]hidden\x9chidden\x07",
            b"\x1b^hidden\x9chidden\x1b\\",
            b"\x1bPqhidden\x07more\x1b\\",
            b"\x1bXhidden\x1b\\",
            b"\x1b^hidden\x1b\\",
            b"\x1b_hidden\x1b\\",
        ] {
            let bytes = [sequence, b"ready"].concat();
            let chunks: Vec<_> = bytes.chunks(1).collect();
            assert_eq!(
                window(&chunks, Truncate::Head, LARGE_BUDGET, false).text,
                "ready"
            );
            assert_eq!(
                window(&chunks, Truncate::Head, LARGE_BUDGET, true).text,
                String::from_utf8_lossy(&bytes)
            );
            for split in 1..sequence.len() {
                let mut cleaner = Cleaner::default();
                let spec = WindowSpec {
                    truncate: Truncate::Head,
                    budget: LARGE_BUDGET,
                    raw: false,
                    clean: true,
                    keep_nul: false,
                    include_markers: true,
                    encoding: encoding_rs::UTF_8,
                    source: "log",
                };
                let mut first = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
                first.push(&bytes[..split]);
                assert!(first.finish().is_empty());
                let mut m = regex_matcher(
                    &["hidden".to_owned(), "Bready".to_owned()],
                    &["^ready$"],
                    encoding_rs::UTF_8,
                    Some(cleaner),
                );
                m.push(&bytes[split..]);
                assert_eq!(m.finish(), Some(MatchHit::Regex(0)));
            }
        }
    }

    #[test]
    fn c0_controls_keep_escape_sequences_open() {
        for prefix in [b"\x1b".as_slice(), b"\x1b(", b"\x1b["] {
            let chunks = [
                b"saved\r".as_slice(),
                prefix,
                b"\x07\x7fB\n",
                b"col",
                prefix,
                b"\tBtwo",
                prefix,
                b"\nBold",
                prefix,
                b"\rBnew",
            ];
            assert_eq!(
                window(&chunks, Truncate::Head, LARGE_BUDGET, false).text,
                "saved\ncol\ttwo\nnew"
            );
            let mut matcher = regex_matcher(
                &["Btwo".into()],
                &[r"^col\ttwo$"],
                encoding_rs::UTF_8,
                Some(Cleaner::default()),
            );
            for chunk in chunks {
                matcher.push(chunk);
            }
            assert_eq!(matcher.finish(), Some(MatchHit::Regex(0)));
        }
    }

    #[test]
    fn an_incomplete_escape_does_not_split_an_encoded_character() {
        for (encoding, glyph) in [
            (encoding_rs::UTF_8, "Ü"),
            (encoding_rs::BIG5, "一"),
            (encoding_rs::GBK, "丂"),
            (encoding_rs::SHIFT_JIS, "表"),
        ] {
            let (encoded, _, errors) = encoding.encode(glyph);
            assert!(!errors);
            for prefix in [b"".as_slice(), b"\x1b", b"\x1b("] {
                let bytes = [encoded.as_ref(), b"\x1b(\x07B", prefix, &encoded].concat();
                let expected = glyph.repeat(2);
                let mut cleaner = Cleaner::default();
                let spec = WindowSpec {
                    raw: false,
                    encoding,
                    ..raw_program_spec(Truncate::Head, 128)
                };
                let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
                let mut matcher = matcher(
                    std::slice::from_ref(&expected),
                    encoding,
                    Some(Cleaner::default()),
                );
                for chunk in bytes.chunks(1) {
                    builder.push(chunk);
                    matcher.push(chunk);
                }
                let out = builder.finish();
                assert_eq!(out.text, expected, "{} {prefix:?}", encoding.name());
                assert_eq!(out.bad_lines, 0);
                assert_eq!(matcher.finish(), Some(MatchHit::Literal(0)));
            }
        }
    }

    #[test]
    fn interrupted_ansi_sequences_release_following_text_in_windows_and_matches() {
        for prefix in [
            b"\x1b]title".as_slice(),
            b"\x1b[123;",
            b"\x1b(",
            b"\x1bPqdata",
        ] {
            for terminator in [b"\x18".as_slice(), b"\x1a", b"\x1b[31m", b"\x1b\\"] {
                let chunks = [prefix, terminator, b"visible"];
                let clean = window(&chunks, Truncate::Head, LARGE_BUDGET, false);
                assert_eq!(clean.text, "visible");
                let raw = window(&chunks, Truncate::Head, LARGE_BUDGET, true);
                assert_eq!(raw.text.as_bytes(), chunks.concat());
                let mut matcher = matcher(
                    &["visible".to_owned()],
                    encoding_rs::UTF_8,
                    Some(Cleaner::default()),
                );
                for chunk in chunks {
                    matcher.push(chunk);
                }
                assert_eq!(matcher.finish(), Some(MatchHit::Literal(0)));
            }
        }
    }

    #[test]
    fn matcher_reserves_the_peak_and_moves_the_winning_text() {
        let needles = ["first".to_owned(), "second 世界".to_owned()];
        let needed = Matcher::workspace_bytes(&needles, &[]).unwrap();
        for limit in [needed - 1, needed, needed + 1] {
            let memory = BytePool::new(limit);
            let lease = Matcher::reserve(&needles, &[], &memory);
            if limit < needed {
                assert!(lease.is_none());
                assert_eq!(memory.used(), 0);
                continue;
            }
            let mut matcher = Matcher::new(
                &needles,
                Vec::new(),
                encoding_rs::UTF_8,
                Cleaner::default(),
                MatchMode::Clean { keep_nul: false },
                lease.unwrap(),
            );
            let pointer = matcher.needles[1].as_ptr();
            assert_eq!(memory.used(), needed);
            assert_eq!(
                matcher.push("second 世界".as_bytes()),
                Some(MatchHit::Literal(1))
            );
            let (text, lease) = matcher.into_match(MatchHit::Literal(1));
            assert_eq!(text, "second 世界");
            assert_eq!(text.as_ptr(), pointer, "the matched text is moved");
            assert_eq!(memory.used(), text.capacity());
            assert_eq!(lease.bytes(), text.capacity());
            drop(text);
            drop(lease);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn matcher_bounds_large_pushes_without_resetting_the_decoder_or_priority() {
        let needles = ["界first".to_owned(), "second".to_owned()];
        for encoding in [encoding_rs::UTF_8, encoding_rs::GBK] {
            let mut text = "x".repeat(MATCH_SCAN_BYTES - 1);
            text.push_str("界first\nsecond");
            let bytes = encoding.encode(&text).0;
            let mut matcher = matcher(&needles, encoding, Some(Cleaner::default()));
            assert_eq!(matcher.push(&bytes), Some(MatchHit::Literal(0)));
            assert!(
                matcher.line.capacity()
                    <= 4 * (needles[0].len() + 3 + 3 * (MATCH_SCAN_BYTES + 8) + 8)
            );
            assert!(matcher.pending.capacity() <= 4 * (MATCH_SCAN_BYTES + 8));
        }
    }

    #[tokio::test]
    async fn a_running_matcher_keeps_its_workspace_after_the_waiter_cancels() {
        let needles = ["ready 世界".to_owned()];
        let needed = Matcher::workspace_bytes(&needles, &[]).unwrap();
        let memory = BytePool::new(needed);
        let mut matcher = Matcher::new(
            &needles,
            Vec::new(),
            encoding_rs::UTF_8,
            Cleaner::default(),
            MatchMode::Verbatim,
            Matcher::reserve(&needles, &[], &memory).unwrap(),
        );
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let (finished, done) = tokio::sync::oneshot::channel();
        let worker = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            held.recv().unwrap();
            assert_eq!(
                matcher.push("ready 世界".as_bytes()),
                Some(MatchHit::Literal(0))
            );
            drop(matcher);
            finished.send(()).unwrap();
        });
        started.await.unwrap();
        worker.abort();
        drop(worker);
        assert_eq!(
            memory.used(),
            needed,
            "abort does not stop a running blocking worker"
        );
        release.send(()).unwrap();
        done.await.unwrap();
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn matcher_finds_text_in_cleaned_output_however_it_is_split() {
        let utf8 = encoding_rs::UTF_8;
        type Case<'a> = (&'a [u8], &'a [&'a str], &'static Encoding, Option<MatchHit>);
        let cases: [Case; 10] = [
            (WIDENED_EDIT, &["ONETWO"], utf8, None),
            (
                b"\x1b[32mServer\x1b[0m listening\r\n",
                &["Server listening"],
                utf8,
                Some(MatchHit::Literal(0)),
            ),
            (
                b"10%\r50%\r100%\r\x1b[Kdone",
                &["100%"],
                utf8,
                Some(MatchHit::Literal(0)),
            ),
            (
                b"Password: ",
                &["Password: "],
                utf8,
                Some(MatchHit::Literal(0)),
            ),
            (b"SERVER READY", &["server ready"], utf8, None),
            (
                b"boot\nerror: port in use",
                &["ready", "error: port"],
                utf8,
                Some(MatchHit::Literal(1)),
            ),
            (
                b"\xd6\xd0\xce\xc4 ok",
                &["\u{4e2d}\u{6587} ok"],
                encoding_rs::GBK,
                Some(MatchHit::Literal(0)),
            ),
            (b"ab\ncd", &["bc"], utf8, None),
            (b"\xe2\n", &["\u{fffd}"], utf8, Some(MatchHit::Literal(0))),
            (b"\xe2", &["\u{fffd}"], utf8, Some(MatchHit::Literal(0))),
        ];
        for (output, needles, encoding, expected) in cases {
            let needles: Vec<String> = needles.iter().map(|needle| needle.to_string()).collect();
            let matcher = || matcher(&needles, encoding, Some(Cleaner::default()));
            for split in 0..=output.len() {
                let mut two = matcher();
                let found = two
                    .push(&output[..split])
                    .or_else(|| two.push(&output[split..]))
                    .or_else(|| two.finish());
                assert_eq!(found, expected, "{needles:?} split at {split}");
            }
            let mut bytes = matcher();
            let found = output
                .iter()
                .find_map(|byte| bytes.push(&[*byte]))
                .or_else(|| bytes.finish());
            assert_eq!(found, expected, "{needles:?} byte by byte");
        }
        let needles = ["first".to_string(), "second".to_string()];
        let mut matcher = matcher(&needles, utf8, Some(Cleaner::default()));
        assert_eq!(matcher.push(b"second\nfirst\n"), Some(MatchHit::Literal(0)));
    }

    #[test]
    fn matcher_preserves_codemode_control_bytes_at_every_chunk_boundary() {
        for (output, needle, expected) in [
            (
                "\x1b[31mready\n",
                "\x1b[31mready",
                Some(MatchHit::Literal(0)),
            ),
            ("left\x1b[31mright\n", "leftright", None),
            (
                "first\rsecond  \n",
                "first\rsecond  ",
                Some(MatchHit::Literal(0)),
            ),
            ("first\nsecond\n", "firstsecond", None),
        ] {
            let needles = [needle.to_owned()];
            for split in 0..=output.len() {
                let mut matcher = matcher(&needles, encoding_rs::UTF_8, None);
                let found = matcher
                    .push(&output.as_bytes()[..split])
                    .or_else(|| matcher.push(&output.as_bytes()[split..]))
                    .or_else(|| matcher.finish());
                assert_eq!(found, expected, "{needle:?} split at {split}");
            }
        }
    }

    #[test]
    fn regex_matcher_chunk_split_immunity_and_partial_prompt() {
        // Anchored and word-boundary regexes must never falsely match on partial chunks.
        for pattern in [r"^DONE$", r"^DONE\s*$", r"(?m)^DONE$", r"^DONE\b"] {
            let mut m = regex_matcher(
                &[],
                &[pattern],
                encoding_rs::UTF_8,
                Some(Cleaner::default()),
            );
            assert_eq!(m.push(b"DONE"), None, "{pattern}");
            assert_eq!(m.flush_partial(), None, "{pattern} on partial DONE");
            assert_eq!(m.push(b"_MORE\n"), None, "{pattern} after _MORE");
            assert_eq!(m.flush_partial(), None, "{pattern} after newline");
            assert_eq!(
                m.push(b"DONE\n"),
                Some(MatchHit::Regex(0)),
                "{pattern} on terminated DONE"
            );
        }

        // Exact 64 KiB boundary split inside a single line does not fire `$`.
        let mut m = regex_matcher(
            &[],
            &[r"^a+DONE$"],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        let prefix = "a".repeat(MATCH_SCAN_BYTES - 4);
        let full = format!("{prefix}DONE_EXTRA\n");
        assert_eq!(m.push(full.as_bytes()), None);
        assert_eq!(m.finish(), None);

        // Partial interactive prompt without trailing newline matches immediately via flush_partial.
        let mut m = regex_matcher(
            &[],
            &[r"^.*[$#] "],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        assert_eq!(m.push(b"user@host:~$ "), None);
        assert_eq!(m.flush_partial(), Some(MatchHit::Regex(0)));
    }

    #[test]
    fn regex_matcher_partial_prompt_with_greedy_or_optional_suffix() {
        for (pattern, matches) in [
            (r"^READY.*", true),
            (r"^READY>a?", true),
            (r"^READY>a|^READY>", true),
            (r"READY>a|READY>|POST", true),
            (r"^READY>.", false),
            (r"^READY>$", false),
        ] {
            let mut matcher = regex_matcher(
                &[],
                &[pattern],
                encoding_rs::UTF_8,
                Some(Cleaner::default()),
            );
            assert_eq!(matcher.push(b"READY>"), None);
            assert_eq!(
                matcher.flush_partial(),
                matches.then_some(MatchHit::Regex(0)),
                "{pattern}"
            );
        }
    }

    #[test]
    fn regex_matcher_partial_line_with_mixed_word_boundaries() {
        let mut matcher = regex_matcher(
            &[],
            &[r"^DONE(?:\b|(?-u:\B))"],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        assert_eq!(matcher.push(b"DONE"), None);
        assert_eq!(matcher.flush_partial(), None);
        assert_eq!(matcher.push("é\n".as_bytes()), None);
        assert_eq!(matcher.push(b"DONE\n"), Some(MatchHit::Regex(0)));
    }

    #[test]
    fn regex_matcher_continues_delivered_lines_without_inventing_blank_lines() {
        for clean in [true, false] {
            for prefix in [b"working".as_slice(), b"Password:\r"] {
                let mut cleaner = Cleaner::default();
                let spec = WindowSpec {
                    truncate: Truncate::Head,
                    budget: 100,
                    raw: false,
                    clean,
                    keep_nul: false,
                    include_markers: true,
                    encoding: encoding_rs::UTF_8,
                    source: "log",
                };
                let mut window = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
                window.push(prefix);
                assert!(!window.finish().is_empty());
                let mut matcher = regex_matcher(&[], &[r"^$"], encoding_rs::UTF_8, Some(cleaner));
                if !clean {
                    matcher.mode = MatchMode::Verbatim;
                }
                assert_eq!(matcher.push(b"\n"), None, "{clean}: {prefix:?}");
                assert_eq!(matcher.flush_partial(), None);
                assert_eq!(matcher.push(b"\n"), Some(MatchHit::Regex(0)));
            }
        }
        let inherited = Cleaner {
            pending_cr: true,
            continued: true,
            ..Cleaner::default()
        };
        let mut erased = regex_matcher(&[], &[r"^$"], encoding_rs::UTF_8, Some(inherited));
        assert_eq!(erased.push(b"\x1b[K\n"), None);
        assert_eq!(erased.push(b"\n"), Some(MatchHit::Regex(0)));
        let mut rewritten =
            regex_matcher(&[], &[r"^$"], encoding_rs::UTF_8, Some(Cleaner::default()));
        assert_eq!(rewritten.push(b"\rready\r\x1b[Kdone\n"), None);
        assert_eq!(rewritten.flush_partial(), None);
        assert_eq!(rewritten.finish(), None);
    }

    #[test]
    fn regex_matcher_nonempty_continuations_keep_window_fragment_semantics() {
        let cleaner = Cleaner {
            continued: true,
            ..Cleaner::default()
        };
        let mut matcher = regex_matcher(&[], &[r"^DONE$"], encoding_rs::UTF_8, Some(cleaner));
        assert_eq!(matcher.push(b"DONE\n"), Some(MatchHit::Regex(0)));
    }

    #[test]
    fn regex_matcher_empty_line_zero_width_guard() {
        for pattern in [r"^", r".*", r"^$"] {
            let mut m = regex_matcher(
                &[],
                &[pattern],
                encoding_rs::UTF_8,
                Some(Cleaner::default()),
            );
            // After a non-matching line? Wait: `^` and `.*` match "hello", so test `^$` on "hello\n".
            if pattern == r"^$" {
                assert_eq!(m.push(b"hello\n"), None);
                assert_eq!(m.flush_partial(), None);
                assert_eq!(m.finish(), None, "EOF after newline must not match ^$");
            }
            // Empty buffer with no bytes pushed must not match in flush_partial.
            let mut empty = regex_matcher(
                &[],
                &[pattern],
                encoding_rs::UTF_8,
                Some(Cleaner::default()),
            );
            assert_eq!(empty.flush_partial(), None, "{pattern} on empty buffer");
        }
        // An actual blank line "\n" DOES match `^$`.
        let mut blank = regex_matcher(&[], &[r"^$"], encoding_rs::UTF_8, Some(Cleaner::default()));
        assert_eq!(blank.push(b"hello\n\n"), Some(MatchHit::Regex(0)));
    }

    #[test]
    fn regex_matcher_overflow_skips_regex_but_keeps_output_contains_lossless() {
        let needles = ["TAIL_NEEDLE".to_owned()];
        let patterns = [r"^a+$".to_owned()];
        let needed = Matcher::workspace_bytes(&needles, &patterns).unwrap();
        let memory = BytePool::new(needed);
        let lease = Matcher::reserve(&needles, &patterns, &memory).unwrap();
        let compiled = vec![(patterns[0].clone(), compile_regex(&patterns[0]).unwrap())];
        let mut m = Matcher::new(
            &needles,
            compiled,
            encoding_rs::UTF_8,
            Cleaner::default(),
            MatchMode::Clean { keep_nul: false },
            lease,
        );
        // Line > 64 KiB of 'a' followed by TAIL_NEEDLE and 'b': regex must NOT fire at 64 KiB cut,
        // and literal needle past 64 KiB MUST still be found.
        let mut line = vec![b'a'; MATCH_REGEX_LINE_BYTES + 1024];
        line.extend_from_slice(b"TAIL_NEEDLEb\n");
        assert_eq!(m.push(&line), Some(MatchHit::Literal(0)));
        assert_eq!(m.best(), Some(MatchHit::Literal(0)));
        assert!(m.is_saturated());

        // Without the literal needle, a >64 KiB line of all 'a's does not falsely match `^a+$`,
        // and regex matching resumes cleanly on the next line.
        let mut m2 = regex_matcher(
            &[],
            &[r"^a+$"],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        let mut over = vec![b'a'; MATCH_REGEX_LINE_BYTES + 128];
        over.push(b'\n');
        assert_eq!(m2.push(&over), None);
        assert_eq!(m2.flush_partial(), None);
        assert_eq!(m2.push(b"aaa\n"), Some(MatchHit::Regex(0)));
    }

    #[test]
    fn regex_matcher_precedence_and_is_saturated() {
        let needles = ["L0".to_owned(), "L1".to_owned()];
        let mut m = regex_matcher(
            &needles,
            &[r"^R0$", r"^R1$"],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        assert_eq!(m.push(b"R0\n"), Some(MatchHit::Regex(0)));
        assert!(
            !m.is_saturated(),
            "Regex(0) must not saturate while outputContains needles are configured"
        );
        // A higher-precedence literal later in the same scan overrides Regex(0).
        assert_eq!(m.push(b"L1\n"), Some(MatchHit::Literal(1)));
        assert!(!m.is_saturated());
        assert_eq!(m.push(b"L0\n"), Some(MatchHit::Literal(0)));
        assert!(m.is_saturated());

        // Without literal needles, Regex(0) DOES saturate.
        let mut only_re = regex_matcher(
            &[],
            &[r"^R0$", r"^R1$"],
            encoding_rs::UTF_8,
            Some(Cleaner::default()),
        );
        assert_eq!(only_re.push(b"R1\n"), Some(MatchHit::Regex(1)));
        assert!(!only_re.is_saturated());
        assert_eq!(only_re.push(b"R0\n"), Some(MatchHit::Regex(0)));
        assert!(only_re.is_saturated());
    }

    #[test]
    fn regex_matcher_reserves_budget_and_splits_lease_on_match() {
        let patterns = [r"^__DONE__$".to_owned()];
        let needed = Matcher::workspace_bytes(&[], &patterns).unwrap();
        for limit in [needed - 1, needed, needed + 1] {
            let memory = BytePool::new(limit);
            let lease = Matcher::reserve(&[], &patterns, &memory);
            if limit < needed {
                assert!(lease.is_none());
                assert_eq!(memory.used(), 0);
                continue;
            }
            let compiled = vec![(patterns[0].clone(), compile_regex(&patterns[0]).unwrap())];
            let mut m = Matcher::new(
                &[],
                compiled,
                encoding_rs::UTF_8,
                Cleaner::default(),
                MatchMode::Clean { keep_nul: false },
                lease.unwrap(),
            );
            assert_eq!(memory.used(), needed);
            assert_eq!(m.push(b"__DONE__\n"), Some(MatchHit::Regex(0)));
            let (pat, lease) = m.into_match(MatchHit::Regex(0));
            assert_eq!(pat, r"^__DONE__$");
            assert_eq!(memory.used(), pat.capacity());
            assert_eq!(lease.bytes(), pat.capacity());
            drop(pat);
            drop(lease);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn incomplete_utf8_suffix_detects_only_unfinished_sequences() {
        let emoji = "😀".as_bytes();
        assert_eq!(incomplete_utf8_suffix(&emoji[..3]), 3);
        assert_eq!(incomplete_utf8_suffix(emoji), 0);
        assert_eq!(incomplete_utf8_suffix(b"ab"), 0);
        assert_eq!(incomplete_utf8_suffix(&"中".as_bytes()[..1]), 1);
    }

    #[test]
    fn live_windows_hold_only_prefixes_that_more_bytes_can_complete() {
        for invalid in [
            &[0xc0][..],
            &[0xf5],
            &[0xe0, 0x80],
            &[0xf4, 0x90],
            &[0xed, 0xa0],
        ] {
            assert_eq!(incomplete_utf8_suffix(invalid), 0, "{invalid:x?}");
        }
        assert_eq!(incomplete_utf8_suffix(&[0xff, 0xf0, 0x90]), 2);
        assert_eq!(incomplete_legacy_suffix(&[0xff], encoding_rs::BIG5), 0);
        assert_eq!(
            incomplete_legacy_suffix(&[0xff, 0xa4], encoding_rs::BIG5),
            1
        );
        for len in 1..4 {
            let prefix = [0xff, 0x81, 0x30, 0x81, 0x30];
            assert_eq!(
                incomplete_legacy_suffix(&prefix[..=len], encoding_rs::GB18030),
                len
            );
        }
        assert_eq!(
            incomplete_legacy_suffix(&[0x81, 0x30, 0x81, 0x30], encoding_rs::GB18030),
            0
        );
    }

    #[test]
    fn head_and_tail_keep_complete_endpoint_lines_with_the_full_budget() {
        for raw in [false, true] {
            for mode in [Truncate::Head, Truncate::Tail] {
                for endpoint in [
                    "x".repeat(90),
                    "中".repeat(30),
                    "x".repeat(100),
                    "x".repeat(101),
                ] {
                    let input = match mode {
                        Truncate::Head => format!("{endpoint}\n{}\n", "other".repeat(30)),
                        Truncate::Tail => format!("{}\n{endpoint}\n", "other".repeat(30)),
                        Truncate::HeadTail => unreachable!(),
                    };
                    let out = window(&[input.as_bytes()], mode, 100, raw);
                    assert_eq!(
                        out.omitted,
                        Some(if mode == Truncate::Head {
                            (2, 2)
                        } else {
                            (1, 1)
                        })
                    );
                    if endpoint.len() <= 100 {
                        assert_eq!(out.text, endpoint, "{mode:?}, raw={raw}");
                        assert_eq!(out.cut_lines, 0);
                    } else {
                        assert_eq!(out.text.len(), 100);
                        assert!(out.text.contains("line cut at 100 bytes;"));
                        assert_eq!(out.cut_lines, 1);
                    }
                }
                let selected = format!("{}\n{}", "a".repeat(49), "b".repeat(50));
                let input = if mode == Truncate::Head {
                    format!("{selected}\nc")
                } else {
                    format!("c\n{selected}")
                };
                let out = window(&[input.as_bytes()], mode, 100, raw);
                assert_eq!(out.text, selected);
                assert_eq!(out.cut_lines, 0);
            }
        }
    }

    #[test]
    fn unified_window_rules_cover_all_five_cases_and_exact_boundaries() {
        let json_10k = format!("{{\"payload\":\"{}\"}}", "a".repeat(9_986));
        assert_eq!(json_10k.len(), 10_000);
        for mode in [Truncate::HeadTail, Truncate::Head, Truncate::Tail] {
            let out = window(&[json_10k.as_bytes(), b"\n"], mode, 16_384, false);
            assert_eq!(out.text, json_10k);
            assert_eq!(out.cut_lines, 0);
            assert_eq!(out.omitted, None);
        }

        let exact_180 = format!("{}\n", "E".repeat(180));
        let over_181 = format!("{}\n", "E".repeat(181));
        for mode in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            let fit = window(&[exact_180.as_bytes()], mode, 180, false);
            assert_eq!(fit.text.len(), 180);
            assert_eq!(fit.cut_lines, 0);
            assert_eq!(fit.omitted, None);

            let cut = window(&[over_181.as_bytes()], mode, 180, false);
            assert_eq!(cut.text.len(), 180);
            assert_eq!(cut.cut_lines, 1);
            assert_eq!(cut.omitted, None);
            assert!(cut.text.contains("line cut at 180 bytes;"), "{}", cut.text);
        }

        let two_exact = b"aaa\nbbb\n";
        for mode in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            let fit = window(&[two_exact], mode, 7, false);
            assert_eq!(fit.text, "aaa\nbbb");
            assert_eq!(fit.cut_lines, 0);
            assert_eq!(fit.omitted, None);
        }

        let multi_200k = format!("{}\n", "🚀中".repeat(30_000));
        assert!(multi_200k.len() > 200 * 1024);
        for mode in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            let out = window(&[multi_200k.as_bytes()], mode, 16_384, false);
            assert!(out.text.len() <= 16_384);
            assert_eq!(out.cut_lines, 1);
            assert_eq!(out.omitted, None);
            assert!(out.text.contains("line cut at 16 KiB;"), "{}", out.text);
        }

        let head_over = format!("{}\nsecond\nthird\n", "H".repeat(300));
        let out_h = window(&[head_over.as_bytes()], Truncate::Head, 150, false);
        assert!(out_h.text.len() <= 150);
        assert_eq!(out_h.cut_lines, 1);
        assert_eq!(out_h.omitted, Some((2, 3)));
        assert_eq!(out_h.text.len(), 150);
        assert!(out_h.text.contains("line cut at 150 bytes;"));
        assert!(!out_h.text.contains("lines omitted:"));

        let tail_over = format!("first\nsecond\n{}\n", "T".repeat(300));
        let out_t = window(&[tail_over.as_bytes()], Truncate::Tail, 150, false);
        assert!(out_t.text.len() <= 150);
        assert_eq!(out_t.cut_lines, 1);
        assert_eq!(out_t.omitted, Some((1, 2)));
        assert_eq!(out_t.text.len(), 150);
        assert!(out_t.text.contains("line cut at 150 bytes;"));
        assert!(!out_t.text.contains("lines omitted:"));

        let err_tail = format!("{}\nERROR: final line\n", "x".repeat(20_000));
        let out_ht = window(&[err_tail.as_bytes()], Truncate::HeadTail, 16_384, false);
        assert!(out_ht.text.len() <= 16_384);
        assert!(
            out_ht.text.ends_with("\nERROR: final line"),
            "{}",
            out_ht.text
        );
        assert_eq!(out_ht.cut_lines, 1);
        assert_eq!(out_ht.omitted, None);

        let mid_omit = format!(
            "{}\n{}\nEND-LINE-IMPORTANT\nRET\n",
            "x".repeat(20_000),
            "M".repeat(20_000)
        );
        let out_mid = window(&[mid_omit.as_bytes()], Truncate::HeadTail, 16_384, false);
        assert!(out_mid.text.len() <= 16_384);
        assert_eq!(out_mid.omitted, Some((2, 2)));
        assert_eq!(out_mid.cut_lines, 1);
        assert!(
            out_mid
                .text
                .contains("... [1 lines omitted: log lines 2-2] ...")
        );
        assert!(out_mid.text.ends_with("\nEND-LINE-IMPORTANT\nRET"));

        let ret_line = format!("{{\"tail\":\"{}\",\"done\":\"END\"}}", "V".repeat(12_000));
        let script2 = format!("{}\n{ret_line}\n", "H".repeat(15_000));
        let out_s2 = window(&[script2.as_bytes()], Truncate::HeadTail, 16_384, false);
        assert!(out_s2.text.len() <= 16_384);
        assert!(out_s2.text.ends_with(&format!("\n{ret_line}")));
        assert_eq!(out_s2.cut_lines, 1);
        assert_eq!(out_s2.omitted, None);
    }

    #[test]
    fn cleaned_and_transcoded_windows_count_omitted_display_bytes() {
        let budget = 250;
        let build = |input: &[u8], raw: bool, encoding| {
            let mut cleaner = Cleaner::default();
            let mut window = WindowBuilder::new(
                WindowSpec {
                    truncate: Truncate::HeadTail,
                    budget,
                    raw,
                    clean: true,
                    keep_nul: false,
                    include_markers: true,
                    encoding,
                    source: "log",
                },
                &mut cleaner,
                1,
                u64::MAX,
            );
            window.push(input);
            window.finish()
        };
        for count in [500, 16000] {
            let mut padded = b"AB".to_vec();
            padded.resize(2 + count, b' ');
            let trimmed = build(&padded, false, encoding_rs::UTF_8);
            assert_eq!(
                (trimmed.text.as_str(), trimmed.cut_lines, trimmed.omitted),
                ("AB", 0, None)
            );

            padded.push(b'Z');
            let mut single_byte = vec![0xe9; count];
            single_byte.push(b'Z');
            for (line, raw, encoding, shown) in [
                (
                    &padded,
                    false,
                    encoding_rs::UTF_8,
                    String::from_utf8(padded.clone()).unwrap(),
                ),
                (
                    &single_byte,
                    true,
                    encoding_rs::WINDOWS_1252,
                    format!("{}Z", "é".repeat(count)),
                ),
            ] {
                let out = build(line, raw, encoding);
                let (kept, marker) = out.text.split_once(" … [").unwrap();
                assert!(shown.starts_with(kept));
                assert!(kept.len() + 50 > budget, "{}", out.text);
                assert_eq!(
                    marker,
                    format!(
                        "line cut at {budget} bytes; {} more bytes]",
                        shown.len() - kept.len()
                    )
                );
                assert_eq!((out.cut_lines, out.omitted), (1, None));
            }
        }

        let reset = format!("{}\rOK  \n", "x".repeat(16000));
        let out = build(reset.as_bytes(), false, encoding_rs::UTF_8);
        assert_eq!(
            (out.text.as_str(), out.cut_lines, out.omitted),
            ("OK", 0, None)
        );

        // When a multi-byte character crosses a small budget (< max_marker.len()),
        // prefix.len() < budget while dropped > 0: the cut marker must still appear.
        let mut cleaner = Cleaner::default();
        let mut small = WindowBuilder::new(
            WindowSpec {
                truncate: Truncate::Head,
                budget: 25,
                raw: false,
                clean: true,
                keep_nul: false,
                include_markers: true,
                encoding: encoding_rs::UTF_8,
                source: "log",
            },
            &mut cleaner,
            1,
            u64::MAX,
        );
        small.push(format!("{}🦀\n", "a".repeat(24)).as_bytes());
        let small_out = small.finish();
        assert_eq!(small_out.cut_lines, 1);
        assert!(small_out.text.ends_with(MARK), "{:?}", small_out.text);
        assert!(small_out.text.len() <= 25);
    }

    fn program_window(input: &[u8], truncate: Truncate, budget: usize, keep_nul: bool) -> Window {
        let mut cleaner = Cleaner::default();
        let spec = WindowSpec {
            truncate,
            budget,
            raw: false,
            clean: true,
            keep_nul,
            include_markers: false,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, u64::MAX);
        builder.push(input);
        builder.finish()
    }

    fn assert_no_markers(text: &str) {
        assert!(!text.contains("lines omitted:"), "marker leaked: {text:?}");
        assert!(!text.contains("line cut at"), "marker leaked: {text:?}");
        assert!(
            !text.contains("top rows omitted"),
            "marker leaked: {text:?}"
        );
        assert!(!text.contains("[cut]"), "marker leaked: {text:?}");
    }

    #[test]
    fn program_window_emits_raw_data_without_markers_across_edge_cases() {
        for mode in [Truncate::Head, Truncate::Tail] {
            let empty = program_window(b"", mode, 100, false);
            assert!(empty.is_empty());
            assert_eq!(empty.text, "");
            assert_eq!(empty.omitted, None);
            assert_eq!(empty.cut_lines, 0);
            assert_eq!(empty.bad_lines, 0);
            assert!(!empty.truncated());

            let exact = program_window(b"aaa\nbbb\n", mode, 7, false);
            assert_eq!(exact.text, "aaa\nbbb");
            assert_eq!(exact.omitted, None);
            assert_eq!(exact.cut_lines, 0);
            assert!(!exact.truncated());

            // Single-line overflow takes the raw UTF-8 prefix with zero cut marker.
            let single = format!("{}\n", "X".repeat(200));
            let out = program_window(single.as_bytes(), mode, 120, false);
            assert_eq!(out.text, "X".repeat(120));
            assert_eq!(out.cut_lines, 1);
            assert_eq!(out.omitted, None);
            assert!(out.truncated());
            assert_no_markers(&out.text);

            // Multi-byte UTF-8 boundary on single-line overflow (3-byte CJK + 4-byte emoji).
            let utf8_line = format!("{}😀\n", "中".repeat(10));
            let out = program_window(utf8_line.as_bytes(), mode, 32, false);
            assert_eq!(out.text, "中".repeat(10));
            assert_eq!(out.text.len(), 30);
            assert_eq!(out.cut_lines, 1);
            assert_eq!(out.omitted, None);
            assert!(out.truncated());
            assert_no_markers(&out.text);

            // Budget too small for even the first multi-byte char omits the line cleanly.
            let tiny = program_window("😀\n".as_bytes(), mode, 2, false);
            assert_eq!(tiny.text, "");
            assert_eq!(tiny.cut_lines, 0);
            assert_eq!(tiny.omitted, Some((1, 1)));
            assert!(tiny.truncated());
        }

        // Multi-line Head overflow: complete lines and overflowing first line.
        let head_lines = b"line1\nline2\nline3\nline4\n";
        let out = program_window(head_lines, Truncate::Head, 11, false);
        assert_eq!(out.text, "line1\nline2");
        assert_eq!(out.omitted, Some((3, 4)));
        assert_eq!(out.cut_lines, 0);
        assert!(out.truncated());
        assert_no_markers(&out.text);

        let head_over = format!("{}😀\nsecond\nthird\n", "a".repeat(20));
        let out = program_window(head_over.as_bytes(), Truncate::Head, 22, false);
        assert_eq!(out.text, "a".repeat(20));
        assert_eq!(out.cut_lines, 1);
        assert_eq!(out.omitted, Some((2, 3)));
        assert!(out.truncated());
        assert_no_markers(&out.text);

        // Multi-line Tail overflow: complete lines and overflowing last line.
        let out = program_window(head_lines, Truncate::Tail, 11, false);
        assert_eq!(out.text, "line3\nline4");
        assert_eq!(out.omitted, Some((1, 2)));
        assert_eq!(out.cut_lines, 0);
        assert!(out.truncated());
        assert_no_markers(&out.text);

        let tail_over = format!("first\nsecond\n{}😀\n", "b".repeat(20));
        let out = program_window(tail_over.as_bytes(), Truncate::Tail, 22, false);
        assert_eq!(out.text, "b".repeat(20));
        assert_eq!(out.cut_lines, 1);
        assert_eq!(out.omitted, Some((1, 2)));
        assert!(out.truncated());
        assert_no_markers(&out.text);

        // Invalid UTF-8 counts bad_lines accurately alongside truncation.
        let bad = [b"ok\n".as_slice(), &[0xff, b'x', b'\n'], b"tail\n"].concat();
        let out = program_window(&bad, Truncate::Head, 8, false);
        assert_eq!(out.bad_lines, 1);
        assert_eq!(out.omitted, Some((3, 3)));
        assert!(out.truncated());
        assert_no_markers(&out.text);

        // NUL delimiters survive even between the intermediate and final selector bytes.
        let nul_input = b"\x1b[32ma\x1b(\0Bb\x1b[0m\nc\0d\ne\0f\n";
        let out = program_window(nul_input, Truncate::Head, 7, true);
        assert_eq!(out.text, "a\0b\nc\0d");
        assert_eq!(out.omitted, Some((3, 3)));
        assert_eq!(out.cut_lines, 0);
        assert!(out.truncated());
        assert_no_markers(&out.text);
    }

    fn raw_program_spec(truncate: Truncate, budget: usize) -> WindowSpec {
        WindowSpec {
            truncate,
            budget,
            raw: true,
            clean: true,
            keep_nul: true,
            include_markers: false,
            encoding: encoding_rs::UTF_8,
            source: "log",
        }
    }

    #[test]
    fn program_raw_windows_preserve_line_terminators() {
        let mut samples = vec![
            Vec::new(),
            b"\n".to_vec(),
            b"\n\n".to_vec(),
            b"a\n".to_vec(),
            b"a\r\n".to_vec(),
            b"a\nb\n".to_vec(),
            b"a\nb".to_vec(),
            b"\x1b[31ma\0b\x1b[0m\r\n".to_vec(),
            "中\n😀\n".as_bytes().to_vec(),
        ];
        samples.push(format!("{}\r\n", "x".repeat(8192)).into_bytes());
        for mode in [Truncate::Head, Truncate::Tail] {
            for input in &samples {
                let mut cleaner = Cleaner::default();
                let mut builder = WindowBuilder::new(
                    raw_program_spec(mode, input.len()),
                    &mut cleaner,
                    1,
                    u64::MAX,
                );
                for chunk in input.chunks(7) {
                    builder.push(chunk);
                }
                let out = builder.finish();
                assert_eq!(out.text.as_bytes(), input, "{mode:?}");
                assert_eq!(out.is_empty(), input.is_empty());
                assert_eq!(
                    out.newlines,
                    input.iter().filter(|&&byte| byte == b'\n').count() as u64
                );
                assert!(!out.truncated());
                assert_eq!(out.bad_lines, 0);
                assert_no_markers(&out.text);
            }
        }
    }

    #[test]
    fn program_raw_windows_count_terminators_in_the_byte_budget() {
        for mode in [Truncate::Head, Truncate::Tail] {
            let head = mode == Truncate::Head;
            for (input, budget, expected, omitted, cut_lines) in [
                ("abc\n", 3, "abc", None, 1),
                ("😀\n", 4, "😀", None, 1),
                ("😀\n", 2, "", Some((1, 1)), 0),
                ("\n", 0, "", Some((1, 1)), 0),
                (
                    "a\nb\n",
                    3,
                    if head { "a\n" } else { "b\n" },
                    Some(if head { (2, 2) } else { (1, 1) }),
                    0,
                ),
                ("\n\n", 1, "\n", Some(if head { (2, 2) } else { (1, 1) }), 0),
                (
                    "aaa\nb",
                    4,
                    if head { "aaa\n" } else { "b" },
                    Some(if head { (2, 2) } else { (1, 1) }),
                    0,
                ),
                (
                    "first\nabcdef\n",
                    4,
                    if head { "firs" } else { "abcd" },
                    Some(if head { (2, 2) } else { (1, 1) }),
                    1,
                ),
            ] {
                let mut cleaner = Cleaner::default();
                let mut builder =
                    WindowBuilder::new(raw_program_spec(mode, budget), &mut cleaner, 1, u64::MAX);
                builder.push(input.as_bytes());
                let out = builder.finish();
                assert_eq!(out.text, expected, "{mode:?}, {input:?}, {budget}");
                assert_eq!(out.omitted, omitted);
                assert_eq!(out.cut_lines, cut_lines);
                assert!(out.truncated());
                assert!(out.text.len() <= budget);
                assert_no_markers(&out.text);
            }
        }
    }

    #[test]
    fn program_raw_windows_preserve_bytes_and_cleaner_state_across_polls() {
        let sequences: &[&[(bool, &[u8], &str)]] = &[
            &[(true, b"a", "a"), (true, b"\n", "\n")],
            &[(false, b"\x07\x7f", ""), (false, b"\nnext", "\nnext")],
            &[
                (false, b"first\r", "first"),
                (true, b"\n", "\n"),
                (false, b"\nnext\n", "\nnext"),
            ],
            &[(true, b"x\x1b[", "x\x1b["), (false, b"31mRED\n", "RED")],
            &[
                (true, b"\x1b(\x07\x7f", "\x1b(\x07\x7f"),
                (false, b"Bready", "ready"),
            ],
            &[
                (false, b"old\x1b[", "old"),
                (true, b"31mRAW\n", "31mRAW\n"),
                (false, b"\nnext\n", "\nnext"),
            ],
            &[(true, b"raw\r", "raw\r"), (false, b"\nnext\n", "next")],
        ];
        for sequence in sequences {
            let mut cleaner = Cleaner::default();
            let mut first_line = 1;
            for &(raw, input, expected) in *sequence {
                let mut spec = raw_program_spec(Truncate::Head, 100);
                spec.raw = raw;
                let mut builder = WindowBuilder::new(spec, &mut cleaner, first_line, u64::MAX);
                builder.push(input);
                let out = builder.finish();
                assert_eq!(out.text, expected, "raw={raw}, input={input:?}");
                assert!(!out.truncated());
                first_line += out.newlines;
            }
        }
    }

    #[test]
    fn fit_screen_rows_separates_agent_markers_from_raw_program_slicing() {
        let empty: Vec<String> = Vec::new();
        assert_eq!(
            fit_screen_rows(&empty, 100, false),
            (String::new(), 0, false)
        );
        assert_eq!(
            fit_screen_rows(&empty, 100, true),
            (String::new(), 0, false)
        );

        let rows: Vec<String> = vec!["top-1".into(), "top-2".into(), "bottom".into()];
        assert_eq!(
            fit_screen_rows(&rows, 18, false),
            ("top-1\ntop-2\nbottom".into(), 0, false)
        );
        assert_eq!(
            fit_screen_rows(&rows, 12, false),
            ("top-2\nbottom".into(), 1, false)
        );
        assert_eq!(
            fit_screen_rows(&rows, 6, false),
            ("bottom".into(), 2, false)
        );

        // Program mode drops top rows without markers and slices UTF-8 cleanly with zero [cut].
        let utf8_rows: Vec<String> = vec!["top-1".into(), "top-2".into(), "中文😀tail".into()];
        let (body, omitted, line_cut) = fit_screen_rows(&utf8_rows, 8, false);
        assert_eq!(body, "中文");
        assert_eq!(omitted, 2);
        assert!(line_cut);
        assert_no_markers(&body);

        // Agent mode keeps the top-row omission marker and [cut] suffix.
        let long_rows: Vec<String> = vec!["top-1".into(), "top-2".into(), "bottom-".repeat(30)];
        let (body, omitted, line_cut) = fit_screen_rows(&long_rows, 100, true);
        assert_eq!(omitted, 2);
        assert!(line_cut);
        assert!(
            body.starts_with("... [2 top rows omitted] ...\nbottom-"),
            "{body}"
        );
        assert!(body.ends_with(MARK), "{body}");
        assert!(body.len() <= 100);

        let (body, omitted, line_cut) = fit_screen_rows(&rows, 100, true);
        assert_eq!(body, "top-1\ntop-2\nbottom");
        assert_eq!(omitted, 0);
        assert!(!line_cut);
    }

    #[test]
    fn window_builder_stays_within_reserved_line_capacity_when_log_adds_newlines() {
        for truncate in [Truncate::Head, Truncate::Tail, Truncate::HeadTail] {
            for max_lines in [0, 1, 2] {
                let mut cleaner = Cleaner::default();
                let spec = WindowSpec {
                    truncate,
                    budget: 256,
                    raw: false,
                    clean: true,
                    keep_nul: false,
                    include_markers: true,
                    encoding: encoding_rs::UTF_8,
                    source: "log",
                };
                let mut builder = WindowBuilder::new(spec, &mut cleaner, 1, max_lines);
                let head_cap = builder.head.capacity();
                let tail_cap = builder.tail.capacity();
                builder.push(b"alpha\nbeta\ngamma\ndelta\n");
                assert!(builder.head.capacity() == head_cap);
                assert!(builder.tail.capacity() == tail_cap);
                let out = builder.finish();
                assert_eq!(out.newlines, 4);
                if max_lines == 0 {
                    assert!(out.text.is_empty());
                } else {
                    assert!(!out.text.is_empty());
                }
            }
        }
    }
}
