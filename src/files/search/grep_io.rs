//! Matcher compilation, smart-case analysis, physical I/O budget, and leased worker scratches.

use super::types::{GrepRequest, MAX_REGEX_BYTES, MAX_SCAN_BYTES};
use crate::files::encoding;
use crate::files::fs_ops::FsError;
use crate::lease::{BytePool, Lease};
use encoding_rs::{Decoder, DecoderResult, Encoding};
use memchr::memmem::Finder;
use regex_automata::Input;
use regex_automata::meta::Regex;
use regex_automata::util::syntax;
use std::collections::VecDeque;
use std::io::{self, Read};
use std::sync::{Arc, Condvar, Mutex};
use tokio_util::sync::CancellationToken;

pub(super) const SCRATCH_BASE_BYTES: usize = 128 * 1024;
const SCRATCH_SHRINK_THRESHOLD: usize = 256 * 1024;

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

/// Scans a regex pattern for any literal uppercase character while ignoring regex escape
/// specifiers, `\p{...}`/`\x{...}`/`\u{...}`/`\U...` sequences, and `(?...)` group headers.
pub(super) fn regex_has_literal_uppercase(pattern: &str) -> bool {
    let mut chars = pattern.chars().peekable();
    let mut in_quoted = false;
    while let Some(ch) = chars.next() {
        if in_quoted {
            if ch == '\\' && chars.peek() == Some(&'E') {
                chars.next();
                in_quoted = false;
                continue;
            }
            if ch.is_uppercase() {
                return true;
            }
            continue;
        }
        if ch == '\\' {
            let Some(next) = chars.next() else {
                break;
            };
            match next {
                'Q' => in_quoted = true,
                'p' | 'P' => {
                    if chars.peek() == Some(&'{') {
                        for c in chars.by_ref() {
                            if c == '}' {
                                break;
                            }
                        }
                    } else {
                        chars.next();
                    }
                }
                'x' => {
                    if chars.peek() == Some(&'{') {
                        for c in chars.by_ref() {
                            if c == '}' {
                                break;
                            }
                        }
                    } else {
                        let _ = chars.next();
                        let _ = chars.next();
                    }
                }
                'u' => {
                    if chars.peek() == Some(&'{') {
                        for c in chars.by_ref() {
                            if c == '}' {
                                break;
                            }
                        }
                    } else {
                        for _ in 0..4 {
                            if chars.peek().is_some_and(|c| c.is_ascii_hexdigit()) {
                                chars.next();
                            } else {
                                break;
                            }
                        }
                    }
                }
                'U' => {
                    for _ in 0..8 {
                        if chars.peek().is_some_and(|c| c.is_ascii_hexdigit()) {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                }
                'A' | 'B' | 'D' | 'G' | 'H' | 'R' | 'S' | 'V' | 'W' | 'X' | 'Z' => {}
                other => {
                    if other.is_uppercase() {
                        return true;
                    }
                }
            }
            continue;
        }
        if ch == '(' && chars.peek() == Some(&'?') {
            chars.next();
            match chars.peek().copied() {
                Some('P') => {
                    chars.next();
                    if chars.peek() == Some(&'<') {
                        for c in chars.by_ref() {
                            if c == '>' {
                                break;
                            }
                        }
                    }
                }
                Some('<') => {
                    chars.next();
                    for c in chars.by_ref() {
                        if c == '>' {
                            break;
                        }
                    }
                }
                Some(c) if c.is_ascii_alphabetic() || c == '-' => {
                    for c in chars.by_ref() {
                        if c == ':' || c == ')' {
                            break;
                        }
                    }
                }
                _ => {}
            }
            continue;
        }
        if ch.is_uppercase() {
            return true;
        }
    }
    false
}

pub(super) enum CompiledMatcher {
    FixedLiteral(Box<Finder<'static>>),
    NeverMatch,
    Regex(Regex),
}

impl CompiledMatcher {
    pub(super) fn compile(req: &GrepRequest, worker_count: usize) -> Result<Self, FsError> {
        if req.pattern.is_empty() {
            return Err(FsError::validation("pattern must not be empty."));
        }
        let effective_ci = if req.case_insensitive {
            true
        } else if req.smart_case {
            if req.fixed_strings {
                !req.pattern.chars().any(char::is_uppercase)
            } else {
                !regex_has_literal_uppercase(&req.pattern)
            }
        } else {
            false
        };

        if req.fixed_strings && !effective_ci && !req.multiline {
            if req.pattern.contains(['\r', '\n']) {
                return Ok(Self::NeverMatch);
            }
            let finder = Finder::new(req.pattern.as_bytes()).into_owned();
            return Ok(Self::FixedLiteral(Box::new(finder)));
        }

        let source = if req.fixed_strings {
            escape_regex_literal(&req.pattern)
        } else {
            req.pattern.clone()
        };
        let mut config = Regex::config()
            .nfa_size_limit(Some(MAX_REGEX_BYTES))
            .dfa_size_limit(Some(MAX_REGEX_BYTES))
            .pool_capacity(worker_count.max(1));
        if !req.multiline {
            config = config.line_terminator(b'\n');
        }
        let syn = syntax::Config::new()
            .case_insensitive(effective_ci)
            .multi_line(true)
            .crlf(true)
            .dot_matches_new_line(false);
        let re = Regex::builder()
            .configure(config)
            .syntax(syn)
            .build(&source)
            .map_err(|err| FsError::validation(format!("Invalid regex pattern: {err}")))?;
        Ok(Self::Regex(re))
    }

    pub(super) fn find_at(&self, haystack: &str, start: usize) -> Option<(usize, usize)> {
        if start > haystack.len() {
            return None;
        }
        match self {
            Self::NeverMatch => None,
            Self::FixedLiteral(finder) => finder
                .find(&haystack.as_bytes()[start..])
                .map(|off| (start + off, start + off + finder.needle().len())),
            Self::Regex(re) => {
                let input = Input::new(haystack).span(start..haystack.len());
                re.find(input).map(|m| (m.start(), m.end()))
            }
        }
    }
}

fn is_word_char(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

pub(super) fn is_word_match(haystack: &str, start: usize, end: usize) -> bool {
    let before_ok = match haystack[..start].chars().next_back() {
        None | Some('\r' | '\n') => true,
        Some(c) => !is_word_char(c),
    };
    let after_ok = match haystack[end..].chars().next() {
        None | Some('\r' | '\n') => true,
        Some(c) => !is_word_char(c),
    };
    before_ok && after_ok
}

pub(super) fn next_char_boundary(s: &str, pos: usize) -> usize {
    if pos >= s.len() {
        return s.len() + 1;
    }
    let ch = s[pos..].chars().next().expect("valid utf-8 boundary");
    pos + ch.len_utf8()
}

pub(super) fn window_match_line(
    line: &str,
    start: usize,
    end: usize,
    max_bytes: usize,
) -> (String, bool) {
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

struct IoBudgetInner {
    reserved: u64,
    actual_read: u64,
}

pub(super) struct IoBudget {
    inner: Mutex<IoBudgetInner>,
    cvar: Condvar,
}

pub(super) enum IoGrant<'a> {
    Granted(IoReservation<'a>),
    Exhausted,
}

pub(super) struct IoReservation<'a> {
    budget: &'a IoBudget,
    pub(super) granted: u64,
    committed: bool,
}

impl IoBudget {
    pub(super) fn new() -> Self {
        Self {
            inner: Mutex::new(IoBudgetInner {
                reserved: 0,
                actual_read: 0,
            }),
            cvar: Condvar::new(),
        }
    }

    pub(super) fn reserve(&self, want: u64) -> IoGrant<'_> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        while guard.reserved >= MAX_SCAN_BYTES && guard.actual_read < MAX_SCAN_BYTES {
            guard = self.cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        if guard.actual_read >= MAX_SCAN_BYTES || guard.reserved >= MAX_SCAN_BYTES {
            return IoGrant::Exhausted;
        }
        let avail = MAX_SCAN_BYTES - guard.reserved;
        let granted = avail.min(want.max(1));
        guard.reserved += granted;
        IoGrant::Granted(IoReservation {
            budget: self,
            granted,
            committed: false,
        })
    }

    pub(super) fn actual_read(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .actual_read
    }
}

impl IoReservation<'_> {
    pub(super) fn commit(mut self, bytes_read: u64) {
        {
            let mut guard = self.budget.inner.lock().unwrap_or_else(|e| e.into_inner());
            let used = bytes_read.min(self.granted);
            guard.actual_read += used;
            guard.reserved -= self.granted - used;
            self.committed = true;
        }
        self.budget.cvar.notify_all();
    }
}

impl Drop for IoReservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            {
                let mut guard = self.budget.inner.lock().unwrap_or_else(|e| e.into_inner());
                guard.reserved -= self.granted;
            }
            self.budget.cvar.notify_all();
        }
    }
}

pub(super) enum ChunkRead {
    Bytes(usize),
    Eof,
    BudgetExhausted,
}

pub(super) fn read_chunk_with_budget(
    file: &mut std::fs::File,
    buf: &mut [u8],
    want: usize,
    budget: &IoBudget,
    cancel: Option<&CancellationToken>,
) -> io::Result<Option<ChunkRead>> {
    loop {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Ok(None);
        }
        let res = match budget.reserve(want as u64) {
            IoGrant::Granted(r) => r,
            IoGrant::Exhausted => {
                // Probe 1 byte to distinguish exact EOF from remaining unread data.
                let mut probe = [0u8; 1];
                loop {
                    match file.read(&mut probe) {
                        Ok(0) => return Ok(Some(ChunkRead::Eof)),
                        Ok(_) => return Ok(Some(ChunkRead::BudgetExhausted)),
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
        };
        let to_read = (res.granted as usize).min(want).min(buf.len());
        match file.read(&mut buf[..to_read]) {
            Ok(0) => {
                res.commit(0);
                return Ok(Some(ChunkRead::Eof));
            }
            Ok(n) => {
                res.commit(n as u64);
                return Ok(Some(ChunkRead::Bytes(n)));
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                drop(res);
                continue;
            }
            Err(e) => {
                drop(res);
                return Err(e);
            }
        }
    }
}

pub(super) struct WorkerScratch {
    lease: Lease,
    retained: usize,
    pool_limit: usize,
    pub(super) raw_buf: Vec<u8>,
    pub(super) decode_buf: Vec<u8>,
    pub(super) before_ring: VecDeque<String>,
    needs_decode_buf: bool,
}

impl WorkerScratch {
    pub(super) fn acquire(
        pool: &Arc<BytePool>,
        enc: &'static Encoding,
        context: usize,
    ) -> Option<Self> {
        let needs_decode_buf = enc != encoding_rs::UTF_8;
        let mut lease = Lease::empty(pool);
        let mut retained = 0usize;
        let pool_limit = pool.limit();
        let mut raw_buf = Vec::new();
        encoding::reserve_leased(
            &mut raw_buf,
            SCRATCH_BASE_BYTES,
            &mut lease,
            &mut retained,
            pool_limit,
        )
        .ok()?;
        raw_buf.resize(SCRATCH_BASE_BYTES, 0);
        let mut decode_buf = Vec::new();
        if needs_decode_buf {
            if encoding::reserve_leased(
                &mut decode_buf,
                SCRATCH_BASE_BYTES,
                &mut lease,
                &mut retained,
                pool_limit,
            )
            .is_err()
            {
                return None;
            }
            decode_buf.resize(SCRATCH_BASE_BYTES, 0);
        }
        Some(Self {
            lease,
            retained,
            pool_limit,
            raw_buf,
            decode_buf,
            before_ring: VecDeque::with_capacity(context),
            needs_decode_buf,
        })
    }

    pub(super) fn reserve_raw(&mut self, exact_cap: usize) -> Result<(), FsError> {
        let decode_cap = self.decode_buf.capacity();
        let mut raw_retained = self.retained.saturating_sub(decode_cap);
        encoding::reserve_leased(
            &mut self.raw_buf,
            exact_cap,
            &mut self.lease,
            &mut raw_retained,
            self.pool_limit,
        )
        .map_err(|_| FsError::overload(self.pool_limit, "while searching files"))?;
        self.raw_buf.resize(exact_cap, 0);
        self.retained = raw_retained.saturating_add(decode_cap);
        Ok(())
    }

    pub(super) fn reserve_decode(&mut self, exact_cap: usize) -> Result<(), FsError> {
        let raw_cap = self.raw_buf.capacity();
        let mut decode_retained = self.retained.saturating_sub(raw_cap);
        encoding::reserve_leased(
            &mut self.decode_buf,
            exact_cap,
            &mut self.lease,
            &mut decode_retained,
            self.pool_limit,
        )
        .map_err(|_| FsError::overload(self.pool_limit, "while decoding file during grep"))?;
        self.decode_buf.resize(exact_cap, 0);
        self.retained = raw_cap.saturating_add(decode_retained);
        Ok(())
    }

    /// Decodes `self.raw_buf[..raw_len]` directly into `self.decode_buf` using split field
    /// borrows so non-UTF-8 reads never allocate an unleased intermediate buffer.
    pub(super) fn decode_raw_into(
        &mut self,
        decoder: &mut Decoder,
        raw_len: usize,
        decoded_len: &mut usize,
        last: bool,
    ) -> Result<bool, FsError> {
        let mut pos = 0usize;
        loop {
            if *decoded_len == self.decode_buf.len() {
                let next_cap = (self.decode_buf.len() * 2).max(SCRATCH_BASE_BYTES);
                self.reserve_decode(next_cap)?;
            }
            let (res, read, written) = decoder.decode_to_utf8_without_replacement(
                &self.raw_buf[pos..raw_len],
                &mut self.decode_buf[*decoded_len..],
                last,
            );
            pos += read;
            *decoded_len += written;
            match res {
                DecoderResult::InputEmpty => return Ok(true),
                DecoderResult::OutputFull => {
                    let next_cap = (self.decode_buf.len() * 2).max(SCRATCH_BASE_BYTES);
                    self.reserve_decode(next_cap)?;
                }
                DecoderResult::Malformed(_, _) => return Ok(false),
            }
        }
    }

    pub(super) fn reset_after_file(&mut self) {
        self.before_ring.clear();
        if self.raw_buf.capacity() > SCRATCH_SHRINK_THRESHOLD {
            // Drop the oversized buffer before allocating 128 KiB to avoid a transient peak.
            self.raw_buf = Vec::new();
            self.raw_buf.resize(SCRATCH_BASE_BYTES, 0);
        } else if self.raw_buf.len() < SCRATCH_BASE_BYTES {
            self.raw_buf.resize(SCRATCH_BASE_BYTES, 0);
        }
        if self.needs_decode_buf {
            if self.decode_buf.capacity() > SCRATCH_SHRINK_THRESHOLD {
                self.decode_buf = Vec::new();
                self.decode_buf.resize(SCRATCH_BASE_BYTES, 0);
            } else if self.decode_buf.len() < SCRATCH_BASE_BYTES {
                self.decode_buf.resize(SCRATCH_BASE_BYTES, 0);
            }
        }
        self.retained = self
            .raw_buf
            .capacity()
            .saturating_add(self.decode_buf.capacity());
        self.lease.shrink_to(self.retained);
    }
}
