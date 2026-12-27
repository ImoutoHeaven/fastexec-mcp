//! Streaming roll-buffer SIMD `grep` engine with physical I/O budgeting.

use super::grep_io::{
    ChunkRead, CompiledMatcher, IoBudget, SCRATCH_BASE_BYTES, WorkerScratch, is_word_match,
    next_char_boundary, read_chunk_with_budget, window_match_line,
};
use super::types::{
    CANCEL_VISITED_INTERVAL, GrepFileCount, GrepMatch, GrepMode, GrepRequest, GrepResult,
    INITIAL_SNIFF_BYTES, LEASE_BATCH_BYTES, MAX_GREP_CONTEXT, MAX_GREP_FILE_BYTES,
    MAX_GREP_MATCHES, MAX_GREP_MAX_COUNT, MAX_GREP_VISITED, MAX_LINE_BYTES, READ_CHUNK_BYTES,
};
use super::walk::{
    WalkTelemetry, WorkerGrant, build_parallel_walker, check_cancelled, rel_forward_slash,
    truncate_prefix_utf8, validate_walk_options,
};
use crate::env::LaunchContext;
use crate::files::encoding;
use crate::files::fs_ops::{FsError, FsErrorKind, map_io_error, resolve_fs_path};
use crate::files::path::{display_path, open_regular, with_path_workspace};
use crate::lease::Lease;
use encoding_rs::{Decoder, DecoderResult, Encoding};
use ignore::overrides::{Override, OverrideBuilder};
use ignore::{DirEntry, Error as IgnoreError, ParallelVisitor, ParallelVisitorBuilder, WalkState};
use std::collections::{HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio_util::sync::CancellationToken;

struct FileScanOutcome {
    matches: Vec<GrepMatch>,
    count: usize,
    matched: bool,
    scanned: bool,
    skipped_binary: bool,
    skipped_large: bool,
    skipped_encoding: bool,
    budget_exhausted: bool,
}

impl FileScanOutcome {
    fn empty() -> Self {
        Self {
            matches: Vec::new(),
            count: 0,
            matched: false,
            scanned: false,
            skipped_binary: false,
            skipped_large: false,
            skipped_encoding: false,
            budget_exhausted: false,
        }
    }
}

fn match_cost(m: &GrepMatch) -> usize {
    std::mem::size_of::<GrepMatch>()
        .saturating_add(m.path.capacity())
        .saturating_add(m.text.capacity())
        .saturating_add(m.before.iter().map(|s| s.capacity() + 24).sum::<usize>())
        .saturating_add(m.after.iter().map(|s| s.capacity() + 24).sum::<usize>())
}

struct LineBlockState<'a> {
    ctx: &'a GrepContext<'a>,
    display_path: &'a str,
    base_line: usize,
    pending_after: Vec<(usize, usize, usize)>,
    file_matches: Vec<GrepMatch>,
    file_match_count: usize,
    file_matched: bool,
    max_count_reached: bool,
}

impl LineBlockState<'_> {
    fn drain_pending_after(&mut self, line_block: &str) {
        if self.pending_after.is_empty() {
            return;
        }
        let max_needed = self
            .pending_after
            .iter()
            .map(|(_, next_ln, rem)| next_ln.saturating_add(rem.saturating_sub(1)))
            .max()
            .unwrap_or(0);
        for (line_num, raw_line) in (self.base_line..).zip(line_block.split('\n')) {
            if line_num > max_needed {
                break;
            }
            let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
            for (match_idx, next_ln, rem) in &mut self.pending_after {
                if *rem > 0 && line_num == *next_ln {
                    self.file_matches[*match_idx]
                        .after
                        .push(truncate_prefix_utf8(line, MAX_LINE_BYTES));
                    *next_ln += 1;
                    *rem -= 1;
                }
            }
        }
        self.pending_after.retain(|(_, _, rem)| *rem > 0);
    }

    fn push_before_ring(&mut self, before_ring: &mut VecDeque<String>, line_block: &str) {
        let ctx_lines = self.ctx.req.context;
        if ctx_lines == 0 {
            return;
        }
        let mut lines: Vec<&str> = line_block
            .rsplit('\n')
            .take(ctx_lines)
            .map(|l| l.strip_suffix('\r').unwrap_or(l))
            .collect();
        lines.reverse();
        for l in lines {
            if before_ring.len() == ctx_lines {
                before_ring.pop_front();
            }
            before_ring.push_back(truncate_prefix_utf8(l, MAX_LINE_BYTES));
        }
    }

    /// Processes a complete `\n`-delimited block without its trailing `\n`.
    /// Returns `Ok(true)` if the caller should early-exit reading the file.
    fn process_block(
        &mut self,
        before_ring: &mut VecDeque<String>,
        line_block: &str,
        eof: bool,
    ) -> Result<bool, FsError> {
        self.drain_pending_after(line_block);
        if self.max_count_reached {
            return Ok(self.pending_after.is_empty() || eof);
        }

        let mut search_pos = 0usize;
        let mut bytes_since_check = 0usize;
        let mut line_num_cursor = self.base_line;
        let mut line_num_pos = 0usize;

        while let Some((m_start, m_end)) = self.ctx.matcher.find_at(line_block, search_pos) {
            bytes_since_check =
                bytes_since_check.saturating_add(m_start.saturating_sub(search_pos));
            if bytes_since_check >= READ_CHUNK_BYTES {
                check_cancelled(self.ctx.cancel, "while searching files")?;
                bytes_since_check = 0;
            }
            if self.ctx.req.word && !is_word_match(line_block, m_start, m_end) {
                search_pos = next_char_boundary(line_block, m_start);
                if search_pos > line_block.len() {
                    break;
                }
                continue;
            }
            self.file_matched = true;

            match self.ctx.req.mode {
                GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch => return Ok(true),
                GrepMode::Count => {
                    self.file_match_count += 1;
                    if self.ctx.req.max_count == Some(self.file_match_count) {
                        return Ok(true);
                    }
                    let line_end_nl = memchr::memchr(b'\n', &line_block.as_bytes()[m_start..])
                        .map_or(line_block.len(), |off| m_start + off);
                    if line_end_nl >= line_block.len() {
                        break;
                    }
                    search_pos = line_end_nl + 1;
                }
                GrepMode::Content => {
                    let line_start = memchr::memrchr(b'\n', &line_block.as_bytes()[..m_start])
                        .map_or(0, |off| off + 1);
                    let line_end_nl = memchr::memchr(b'\n', &line_block.as_bytes()[m_start..])
                        .map_or(line_block.len(), |off| m_start + off);
                    line_num_cursor += memchr::memchr_iter(
                        b'\n',
                        &line_block.as_bytes()[line_num_pos..line_start],
                    )
                    .count();
                    line_num_pos = line_start;
                    let line_num = line_num_cursor;

                    let raw_line = &line_block[line_start..line_end_nl];
                    let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
                    let col_byte = m_start.saturating_sub(line_start).min(line.len());
                    let column = line[..col_byte].chars().count() + 1;
                    let (windowed, line_truncated) = window_match_line(
                        line,
                        col_byte,
                        m_end.saturating_sub(line_start).min(line.len()),
                        MAX_LINE_BYTES,
                    );

                    let ctx_lines = self.ctx.req.context;
                    let before = if ctx_lines > 0 {
                        let mut prev_in_block: Vec<&str> = Vec::new();
                        let mut scan_end = line_start;
                        while prev_in_block.len() < ctx_lines && scan_end > 0 {
                            let prev_nl = scan_end - 1;
                            let prev_start =
                                memchr::memrchr(b'\n', &line_block.as_bytes()[..prev_nl])
                                    .map_or(0, |off| off + 1);
                            let pl = line_block[prev_start..prev_nl]
                                .strip_suffix('\r')
                                .unwrap_or(&line_block[prev_start..prev_nl]);
                            prev_in_block.push(pl);
                            scan_end = prev_start;
                        }
                        let mut b = Vec::with_capacity(ctx_lines);
                        let need_from_ring = ctx_lines.saturating_sub(prev_in_block.len());
                        if need_from_ring > 0 {
                            let ring_skip = before_ring.len().saturating_sub(need_from_ring);
                            b.extend(before_ring.iter().skip(ring_skip).cloned());
                        }
                        for pl in prev_in_block.into_iter().rev() {
                            b.push(truncate_prefix_utf8(pl, MAX_LINE_BYTES));
                        }
                        b
                    } else {
                        Vec::new()
                    };

                    let mut after = Vec::new();
                    let mut remaining_after = 0usize;
                    if ctx_lines > 0 {
                        let mut taken = 0usize;
                        let mut a_pos = line_end_nl;
                        while taken < ctx_lines && a_pos < line_block.len() {
                            let a_start = a_pos + 1;
                            let a_end = memchr::memchr(b'\n', &line_block.as_bytes()[a_start..])
                                .map_or(line_block.len(), |off| a_start + off);
                            let al = line_block[a_start..a_end]
                                .strip_suffix('\r')
                                .unwrap_or(&line_block[a_start..a_end]);
                            after.push(truncate_prefix_utf8(al, MAX_LINE_BYTES));
                            taken += 1;
                            a_pos = a_end;
                        }
                        remaining_after = ctx_lines - taken;
                    }

                    let match_idx = self.file_matches.len();
                    self.file_matches.push(GrepMatch {
                        path: self.display_path.to_owned(),
                        line: line_num,
                        column,
                        text: windowed,
                        end_line: None,
                        before,
                        after,
                        line_truncated,
                    });
                    if remaining_after > 0 && !eof {
                        let first_needed = line_num + self.file_matches[match_idx].after.len() + 1;
                        self.pending_after
                            .push((match_idx, first_needed, remaining_after));
                    }

                    if self.ctx.req.max_count == Some(self.file_matches.len()) {
                        self.max_count_reached = true;
                        return Ok(self.pending_after.is_empty() || eof);
                    }
                    if line_end_nl >= line_block.len() {
                        break;
                    }
                    search_pos = line_end_nl + 1;
                }
            }
        }

        if !eof {
            self.push_before_ring(before_ring, line_block);
        }
        Ok(false)
    }

    fn finish(self) -> FileScanOutcome {
        FileScanOutcome {
            matches: self.file_matches,
            count: self.file_match_count,
            matched: self.file_matched,
            scanned: true,
            skipped_binary: false,
            skipped_large: false,
            skipped_encoding: false,
            budget_exhausted: false,
        }
    }
}

fn split_complete_lines(buf: &[u8], eof: bool) -> Option<(usize, &[u8])> {
    if eof {
        if buf.is_empty() {
            return Some((0, b""));
        }
        let mut block = buf;
        if block.ends_with(b"\n") {
            block = &block[..block.len() - 1];
            if block.ends_with(b"\r") {
                block = &block[..block.len() - 1];
            }
        }
        return Some((buf.len(), block));
    }
    let last_nl = memchr::memrchr(b'\n', buf)?;
    let mut block = &buf[..last_nl];
    if block.ends_with(b"\r") {
        block = &block[..block.len() - 1];
    }
    Some((last_nl + 1, block))
}

struct GrepShared {
    matches: Vec<GrepMatch>,
    files: Vec<String>,
    counts: Vec<GrepFileCount>,
    files_matched: usize,
    files_scanned: usize,
    skipped_binary: usize,
    skipped_large: usize,
    skipped_encoding: usize,
    telemetry: WalkTelemetry,
    lease: Lease,
    retained: usize,
    truncated_reason: Option<&'static str>,
}

struct GrepContext<'a> {
    matcher: &'a CompiledMatcher,
    enc: &'static Encoding,
    req: &'a GrepRequest,
    budget: &'a IoBudget,
    cancel: Option<&'a CancellationToken>,
    visited: AtomicUsize,
    committed_items: AtomicUsize,
    cancelled: AtomicBool,
    overloaded: AtomicBool,
    scratches: Vec<Mutex<Option<WorkerScratch>>>,
    next_scratch: AtomicUsize,
    shared: Mutex<GrepShared>,
}

impl GrepContext<'_> {
    fn new_line_block<'a>(&'a self, display_path: &'a str) -> LineBlockState<'a> {
        LineBlockState {
            ctx: self,
            display_path,
            base_line: 1,
            pending_after: Vec::new(),
            file_matches: Vec::new(),
            file_match_count: 0,
            file_matched: false,
            max_count_reached: false,
        }
    }

    fn read_next_chunk(
        &self,
        file: &mut std::fs::File,
        dst: &mut [u8],
        first_read: &mut bool,
        file_bytes_read: &mut usize,
        display_path: &str,
        outcome: &mut FileScanOutcome,
    ) -> Result<Option<usize>, FsError> {
        let step = if *first_read {
            INITIAL_SNIFF_BYTES
        } else {
            READ_CHUNK_BYTES
        };
        *first_read = false;
        let want = step
            .min((self.req.max_file_bytes + 1).saturating_sub(*file_bytes_read))
            .min(dst.len());
        if want == 0 {
            outcome.skipped_large = true;
            return Ok(None);
        }
        let chunk = read_chunk_with_budget(file, dst, want, self.budget, self.cancel)
            .map_err(|err| map_io_error("search", display_path, err))?
            .ok_or_else(|| FsError::cancelled("while searching files"))?;
        match chunk {
            ChunkRead::BudgetExhausted => {
                outcome.budget_exhausted = true;
                Ok(None)
            }
            ChunkRead::Eof => Ok(Some(0)),
            ChunkRead::Bytes(n) => {
                *file_bytes_read += n;
                if memchr::memchr(0, &dst[..n]).is_some() {
                    outcome.skipped_binary = true;
                    return Ok(None);
                }
                if *file_bytes_read > self.req.max_file_bytes {
                    outcome.skipped_large = true;
                    return Ok(None);
                }
                Ok(Some(n))
            }
        }
    }

    fn decode_into_scratch(
        decoder: &mut Decoder,
        src: &[u8],
        scratch: &mut WorkerScratch,
        decoded_len: &mut usize,
        last: bool,
    ) -> Result<bool, FsError> {
        let mut pos = 0usize;
        loop {
            if *decoded_len == scratch.decode_buf.len() {
                let next_cap = (scratch.decode_buf.len() * 2).max(SCRATCH_BASE_BYTES);
                scratch.reserve_decode(next_cap)?;
            }
            let (res, read, written) = decoder.decode_to_utf8_without_replacement(
                &src[pos..],
                &mut scratch.decode_buf[*decoded_len..],
                last,
            );
            pos += read;
            *decoded_len += written;
            match res {
                DecoderResult::InputEmpty => return Ok(true),
                DecoderResult::OutputFull => {
                    let next_cap = (scratch.decode_buf.len() * 2).max(SCRATCH_BASE_BYTES);
                    scratch.reserve_decode(next_cap)?;
                }
                DecoderResult::Malformed(_, _) => return Ok(false),
            }
        }
    }

    fn drain_complete_lines(
        buf: &mut [u8],
        filled: &mut usize,
        eof: bool,
        validate_utf8: bool,
        lb: &mut LineBlockState<'_>,
        before_ring: &mut VecDeque<String>,
        outcome: &mut FileScanOutcome,
    ) -> Result<bool, FsError> {
        let Some((next_offset, raw_block)) = split_complete_lines(&buf[..*filled], eof) else {
            return Ok(false);
        };
        if !(eof && *filled == 0) {
            let line_block = if validate_utf8 {
                let Ok(s) = simdutf8::basic::from_utf8(raw_block) else {
                    outcome.skipped_encoding = true;
                    return Ok(true);
                };
                s
            } else {
                std::str::from_utf8(raw_block).expect("decoder emits valid UTF-8")
            };
            if lb.process_block(before_ring, line_block, eof)? {
                return Ok(true);
            }
            lb.base_line += memchr::memchr_iter(b'\n', &buf[..next_offset]).count();
        }
        if next_offset > 0 && next_offset < *filled {
            buf.copy_within(next_offset..*filled, 0);
            *filled -= next_offset;
        } else if next_offset >= *filled {
            *filled = 0;
        }
        Ok(false)
    }

    fn scan_utf8_streaming(
        &self,
        file: &mut std::fs::File,
        scratch: &mut WorkerScratch,
        display_path: &str,
    ) -> Result<FileScanOutcome, FsError> {
        let mut outcome = FileScanOutcome::empty();
        let mut file_bytes_read = 0usize;
        let mut filled = 0usize;
        let mut first_read = true;
        let mut eof = false;
        let mut lb = self.new_line_block(display_path);

        loop {
            if !eof {
                if filled == scratch.raw_buf.len() {
                    if filled > self.req.max_file_bytes {
                        outcome.skipped_large = true;
                        return Ok(outcome);
                    }
                    let next_cap = (scratch.raw_buf.len() * 2).min(self.req.max_file_bytes + 1);
                    scratch.reserve_raw(next_cap)?;
                }
                let Some(n) = self.read_next_chunk(
                    file,
                    &mut scratch.raw_buf[filled..],
                    &mut first_read,
                    &mut file_bytes_read,
                    display_path,
                    &mut outcome,
                )?
                else {
                    return Ok(outcome);
                };
                if n == 0 {
                    eof = true;
                } else {
                    filled += n;
                }
            }

            if Self::drain_complete_lines(
                &mut scratch.raw_buf,
                &mut filled,
                eof,
                true,
                &mut lb,
                &mut scratch.before_ring,
                &mut outcome,
            )? {
                return Ok(if outcome.skipped_encoding {
                    outcome
                } else {
                    lb.finish()
                });
            }

            if eof && filled == 0 {
                break;
            }
        }
        Ok(lb.finish())
    }

    fn scan_encoded_streaming(
        &self,
        file: &mut std::fs::File,
        scratch: &mut WorkerScratch,
        display_path: &str,
    ) -> Result<FileScanOutcome, FsError> {
        let mut outcome = FileScanOutcome::empty();
        let mut decoder = self.enc.new_decoder_without_bom_handling();
        let mut file_bytes_read = 0usize;
        let mut decode_filled = 0usize;
        let mut first_read = true;
        let mut eof = false;
        let mut lb = self.new_line_block(display_path);

        loop {
            if !eof {
                let Some(raw_len) = self.read_next_chunk(
                    file,
                    &mut scratch.raw_buf,
                    &mut first_read,
                    &mut file_bytes_read,
                    display_path,
                    &mut outcome,
                )?
                else {
                    return Ok(outcome);
                };
                if raw_len == 0 {
                    eof = true;
                }
                let src = scratch.raw_buf[..raw_len].to_vec();
                if !Self::decode_into_scratch(&mut decoder, &src, scratch, &mut decode_filled, eof)?
                {
                    outcome.skipped_encoding = true;
                    return Ok(outcome);
                }
            }

            if Self::drain_complete_lines(
                &mut scratch.decode_buf,
                &mut decode_filled,
                eof,
                false,
                &mut lb,
                &mut scratch.before_ring,
                &mut outcome,
            )? {
                return Ok(lb.finish());
            }

            if eof && decode_filled == 0 {
                break;
            }
        }
        Ok(lb.finish())
    }

    fn scan_multiline(
        &self,
        file: &mut std::fs::File,
        scratch: &mut WorkerScratch,
        display_path: &str,
    ) -> Result<FileScanOutcome, FsError> {
        let mut outcome = FileScanOutcome::empty();
        let mut file_bytes_read = 0usize;
        let mut filled = 0usize;
        let mut first_read = true;
        loop {
            if filled == scratch.raw_buf.len() {
                if filled > self.req.max_file_bytes {
                    outcome.skipped_large = true;
                    return Ok(outcome);
                }
                let next_cap = (scratch.raw_buf.len() * 2).min(self.req.max_file_bytes + 1);
                scratch.reserve_raw(next_cap)?;
            }
            let Some(n) = self.read_next_chunk(
                file,
                &mut scratch.raw_buf[filled..],
                &mut first_read,
                &mut file_bytes_read,
                display_path,
                &mut outcome,
            )?
            else {
                return Ok(outcome);
            };
            if n == 0 {
                break;
            }
            filled += n;
        }

        let text: &str = if self.enc == encoding_rs::UTF_8 {
            match simdutf8::basic::from_utf8(&scratch.raw_buf[..filled]) {
                Ok(s) => s,
                Err(_) => {
                    outcome.skipped_encoding = true;
                    return Ok(outcome);
                }
            }
        } else {
            let mut decoder = self.enc.new_decoder_without_bom_handling();
            let mut decoded_len = 0usize;
            let src = scratch.raw_buf[..filled].to_vec();
            if !Self::decode_into_scratch(&mut decoder, &src, scratch, &mut decoded_len, true)? {
                outcome.skipped_encoding = true;
                return Ok(outcome);
            }
            std::str::from_utf8(&scratch.decode_buf[..decoded_len])
                .expect("decoder emits valid UTF-8")
        };

        let mut search_pos = 0usize;
        let mut bytes_since_check = 0usize;
        while let Some((m_start, m_end)) = self.matcher.find_at(text, search_pos) {
            bytes_since_check =
                bytes_since_check.saturating_add(m_start.saturating_sub(search_pos));
            if bytes_since_check >= READ_CHUNK_BYTES {
                check_cancelled(self.cancel, "while searching files")?;
                bytes_since_check = 0;
            }
            if self.req.word && !is_word_match(text, m_start, m_end) {
                search_pos = next_char_boundary(text, m_start);
                if search_pos > text.len() {
                    break;
                }
                continue;
            }
            outcome.matched = true;
            match self.req.mode {
                GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch => break,
                GrepMode::Count => {
                    outcome.count += 1;
                    if self.req.max_count == Some(outcome.count) {
                        break;
                    }
                }
                GrepMode::Content => {
                    let inner = text[m_start..m_end]
                        .strip_suffix('\n')
                        .unwrap_or(&text[m_start..m_end]);
                    let line_num =
                        1 + memchr::memchr_iter(b'\n', &text.as_bytes()[..m_start]).count();
                    let end_line_num =
                        line_num + memchr::memchr_iter(b'\n', inner.as_bytes()).count();
                    let line_start = memchr::memrchr(b'\n', &text.as_bytes()[..m_start])
                        .map_or(0, |off| off + 1);
                    let line_end_nl = memchr::memchr(b'\n', &text.as_bytes()[m_start..])
                        .map_or(text.len(), |off| m_start + off);
                    let raw_line = &text[line_start..line_end_nl];
                    let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
                    let col_byte = m_start.saturating_sub(line_start).min(line.len());
                    let column = line[..col_byte].chars().count() + 1;
                    let (windowed, line_truncated) = window_match_line(
                        line,
                        col_byte,
                        m_end.saturating_sub(line_start).min(line.len()),
                        MAX_LINE_BYTES,
                    );
                    outcome.matches.push(GrepMatch {
                        path: display_path.to_owned(),
                        line: line_num,
                        column,
                        text: windowed,
                        end_line: (end_line_num > line_num).then_some(end_line_num),
                        before: Vec::new(),
                        after: Vec::new(),
                        line_truncated,
                    });
                    if self.req.max_count == Some(outcome.matches.len()) {
                        break;
                    }
                }
            }
            let inner_end = text[m_start..m_end]
                .strip_suffix('\n')
                .map_or(m_end, |s| m_start + s.len());
            let end_nl = memchr::memchr(b'\n', &text.as_bytes()[inner_end..])
                .map_or(text.len(), |off| inner_end + off);
            if m_start == m_end {
                search_pos = next_char_boundary(text, m_end);
            } else if end_nl < text.len() {
                search_pos = end_nl + 1;
            } else {
                break;
            }
            if search_pos > text.len() {
                break;
            }
        }
        outcome.scanned = true;
        Ok(outcome)
    }

    fn scan_one_file(
        &self,
        abs_path: &Path,
        display_path: &str,
        is_single_file_target: bool,
        scratch: &mut WorkerScratch,
        telemetry: &mut WalkTelemetry,
    ) -> Result<FileScanOutcome, FsError> {
        check_cancelled(self.cancel, "while searching files")?;
        let (mut file, meta) = match open_regular(abs_path) {
            Ok(pair) => pair,
            Err(err) => {
                if is_single_file_target {
                    return Err(map_io_error("search", display_path, err));
                }
                if matches!(
                    err.kind(),
                    io::ErrorKind::Unsupported | io::ErrorKind::IsADirectory
                ) {
                    telemetry.skipped_non_regular += 1;
                } else {
                    telemetry.record_error(format!("{display_path}: {err}"));
                }
                return Ok(FileScanOutcome::empty());
            }
        };
        if meta.len() > self.req.max_file_bytes as u64 {
            let mut o = FileScanOutcome::empty();
            o.skipped_large = true;
            return Ok(o);
        }

        let res = if self.req.multiline {
            self.scan_multiline(&mut file, scratch, display_path)
        } else if self.enc == encoding_rs::UTF_8 {
            self.scan_utf8_streaming(&mut file, scratch, display_path)
        } else {
            self.scan_encoded_streaming(&mut file, scratch, display_path)
        };
        scratch.reset_after_file();
        match res {
            Ok(o) => Ok(o),
            Err(err) => {
                if is_single_file_target
                    || err.kind == FsErrorKind::Cancelled
                    || err.kind == FsErrorKind::Overload
                {
                    Err(err)
                } else {
                    telemetry.record_error(err.message);
                    Ok(FileScanOutcome::empty())
                }
            }
        }
    }
}

struct GrepWorker<'a> {
    ctx: &'a GrepContext<'a>,
    root: &'a Path,
    format_cwd: Option<&'a Path>,
    pos_matcher: Option<&'a Override>,
    scratch: Option<WorkerScratch>,
    matches: Vec<GrepMatch>,
    files: Vec<String>,
    counts: Vec<GrepFileCount>,
    files_matched: usize,
    files_scanned: usize,
    skipped_binary: usize,
    skipped_large: usize,
    skipped_encoding: usize,
    telemetry: WalkTelemetry,
    local_credit: usize,
}

impl GrepWorker<'_> {
    fn charge(&mut self, cost: usize) -> bool {
        if self.local_credit >= cost {
            self.local_credit -= cost;
            return true;
        }
        let grant = cost
            .saturating_sub(self.local_credit)
            .max(LEASE_BATCH_BYTES);
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        let ok = shared.lease.try_grow(grant);
        if ok {
            shared.retained = shared.retained.saturating_add(grant);
            self.local_credit += grant - cost;
        }
        ok
    }

    fn set_truncated(&self, reason: &'static str) {
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.truncated_reason.get_or_insert(reason);
    }

    fn commit_outcome(&mut self, disp: &str, outcome: FileScanOutcome) -> bool {
        if outcome.skipped_binary {
            self.skipped_binary += 1;
            return true;
        }
        if outcome.skipped_large {
            self.skipped_large += 1;
            return true;
        }
        if outcome.skipped_encoding {
            self.skipped_encoding += 1;
            return true;
        }
        if !outcome.scanned {
            return true;
        }
        self.files_scanned += 1;
        if outcome.matched {
            self.files_matched += 1;
        }
        match self.ctx.req.mode {
            GrepMode::Content => {
                let n = outcome.matches.len();
                if n > 0 {
                    let cost: usize = outcome.matches.iter().map(match_cost).sum();
                    if !self.charge(cost) {
                        self.ctx.overloaded.store(true, Ordering::Release);
                        return false;
                    }
                    self.matches.extend(outcome.matches);
                    if self.ctx.committed_items.fetch_add(n, Ordering::Relaxed) + n
                        >= self.ctx.req.max_matches
                    {
                        self.set_truncated("max_matches");
                        return false;
                    }
                }
            }
            GrepMode::FilesWithMatches if outcome.matched => {
                return self.push_file(disp.to_owned());
            }
            GrepMode::FilesWithoutMatch if !outcome.matched => {
                return self.push_file(disp.to_owned());
            }
            GrepMode::Count if outcome.count > 0 => {
                let s = disp.to_owned();
                let cost = std::mem::size_of::<GrepFileCount>()
                    .saturating_add(s.capacity())
                    .saturating_add(16);
                if !self.charge(cost) {
                    self.ctx.overloaded.store(true, Ordering::Release);
                    return false;
                }
                self.counts.push(GrepFileCount {
                    path: s,
                    count: outcome.count,
                });
                if self.ctx.committed_items.fetch_add(1, Ordering::Relaxed) + 1
                    >= self.ctx.req.max_matches
                {
                    self.set_truncated("max_matches");
                    return false;
                }
            }
            _ => {}
        }
        true
    }

    fn push_file(&mut self, s: String) -> bool {
        let cost = std::mem::size_of::<String>()
            .saturating_add(s.capacity())
            .saturating_add(16);
        if !self.charge(cost) {
            self.ctx.overloaded.store(true, Ordering::Release);
            return false;
        }
        self.files.push(s);
        if self.ctx.committed_items.fetch_add(1, Ordering::Relaxed) + 1 >= self.ctx.req.max_matches
        {
            self.set_truncated("max_matches");
            return false;
        }
        true
    }
}

impl Drop for GrepWorker<'_> {
    fn drop(&mut self) {
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.matches.append(&mut self.matches);
        shared.files.append(&mut self.files);
        shared.counts.append(&mut self.counts);
        shared.files_matched = shared.files_matched.saturating_add(self.files_matched);
        shared.files_scanned = shared.files_scanned.saturating_add(self.files_scanned);
        shared.skipped_binary = shared.skipped_binary.saturating_add(self.skipped_binary);
        shared.skipped_large = shared.skipped_large.saturating_add(self.skipped_large);
        shared.skipped_encoding = shared
            .skipped_encoding
            .saturating_add(self.skipped_encoding);
        shared.telemetry.merge(std::mem::take(&mut self.telemetry));
        if self.local_credit > 0 {
            shared.retained = shared.retained.saturating_sub(self.local_credit);
            let target = shared.retained;
            shared.lease.shrink_to(target);
        }
        drop(shared);
        if let Some(scratch) = self.scratch.take() {
            for slot in &self.ctx.scratches {
                let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
                if guard.is_none() {
                    *guard = Some(scratch);
                    break;
                }
            }
        }
    }
}

impl ParallelVisitor for GrepWorker<'_> {
    fn visit(&mut self, result: Result<DirEntry, IgnoreError>) -> WalkState {
        let count = self.ctx.visited.fetch_add(1, Ordering::Relaxed);
        if count.is_multiple_of(CANCEL_VISITED_INTERVAL)
            && self.ctx.cancel.is_some_and(CancellationToken::is_cancelled)
        {
            self.ctx.cancelled.store(true, Ordering::Release);
            return WalkState::Quit;
        }
        if count >= MAX_GREP_VISITED {
            self.set_truncated("max_visited");
            return WalkState::Quit;
        }
        if self.ctx.committed_items.load(Ordering::Relaxed) >= self.ctx.req.max_matches {
            self.set_truncated("max_matches");
            return WalkState::Quit;
        }
        let entry = match result {
            Ok(e) => e,
            Err(err) => {
                self.telemetry.record_error(err.to_string());
                return WalkState::Continue;
            }
        };
        if let Some(err) = entry.error() {
            self.telemetry.record_error(err.to_string());
        }
        if entry.depth() == 0 {
            return WalkState::Continue;
        }
        let Some(ft) = entry.file_type() else {
            return WalkState::Continue;
        };
        if ft.is_symlink() && !self.ctx.req.walk.follow_symlinks {
            self.telemetry.skipped_symlinks += 1;
            return WalkState::Continue;
        }
        if !ft.is_file() {
            if !ft.is_dir() && !ft.is_symlink() {
                self.telemetry.skipped_non_regular += 1;
            }
            return WalkState::Continue;
        }
        let Some(rel) = rel_forward_slash(self.root, entry.path()) else {
            self.telemetry.skipped_non_utf8 += 1;
            return WalkState::Continue;
        };
        if let Some(matcher) = self.pos_matcher
            && !matcher.matched(&rel, false).is_whitelist()
        {
            return WalkState::Continue;
        }
        let disp = match self.format_cwd {
            Some(cwd) => {
                rel_forward_slash(cwd, entry.path()).unwrap_or_else(|| display_path(entry.path()))
            }
            None => rel,
        };
        if let Ok(meta) = entry.metadata()
            && meta.len() > self.ctx.req.max_file_bytes as u64
        {
            self.skipped_large += 1;
            return WalkState::Continue;
        }
        let Some(scratch) = self.scratch.as_mut() else {
            self.ctx.overloaded.store(true, Ordering::Release);
            return WalkState::Quit;
        };
        match self
            .ctx
            .scan_one_file(entry.path(), &disp, false, scratch, &mut self.telemetry)
        {
            Ok(outcome) => {
                if outcome.budget_exhausted {
                    self.set_truncated("max_scan_bytes");
                    return WalkState::Quit;
                }
                if !self.commit_outcome(&disp, outcome) {
                    return WalkState::Quit;
                }
            }
            Err(err) if err.kind == FsErrorKind::Cancelled => {
                self.ctx.cancelled.store(true, Ordering::Release);
                return WalkState::Quit;
            }
            Err(err) if err.kind == FsErrorKind::Overload => {
                self.ctx.overloaded.store(true, Ordering::Release);
                return WalkState::Quit;
            }
            Err(err) => {
                self.telemetry.record_error(err.message);
            }
        }
        WalkState::Continue
    }
}

struct GrepBuilder<'a> {
    ctx: &'a GrepContext<'a>,
    root: &'a Path,
    format_cwd: Option<&'a Path>,
    pos_matcher: Option<&'a Override>,
}

impl<'s> ParallelVisitorBuilder<'s> for GrepBuilder<'s> {
    fn build(&mut self) -> Box<dyn ParallelVisitor + 's> {
        let idx = self.ctx.next_scratch.fetch_add(1, Ordering::Relaxed);
        let mut scratch = None;
        for offset in 0..self.ctx.scratches.len() {
            let slot = &self.ctx.scratches[(idx + offset) % self.ctx.scratches.len()];
            let mut guard = slot.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(s) = guard.take() {
                scratch = Some(s);
                break;
            }
        }
        Box::new(GrepWorker {
            ctx: self.ctx,
            root: self.root,
            format_cwd: self.format_cwd,
            pos_matcher: self.pos_matcher,
            scratch,
            matches: Vec::new(),
            files: Vec::new(),
            counts: Vec::new(),
            files_matched: 0,
            files_scanned: 0,
            skipped_binary: 0,
            skipped_large: 0,
            skipped_encoding: 0,
            telemetry: WalkTelemetry::default(),
            local_credit: 0,
        })
    }
}

fn validate_grep_request(req: &GrepRequest) -> Result<(), FsError> {
    validate_walk_options(&req.walk)?;
    if req.paths.is_empty() {
        return Err(FsError::validation("path must not be empty."));
    }
    if req.context > MAX_GREP_CONTEXT {
        return Err(FsError::validation(format!(
            "context must be between 0 and {MAX_GREP_CONTEXT}."
        )));
    }
    if req.max_matches == 0 || req.max_matches > MAX_GREP_MATCHES {
        return Err(FsError::validation(format!(
            "maxMatches must be between 1 and {MAX_GREP_MATCHES}."
        )));
    }
    if let Some(mc) = req.max_count
        && (mc == 0 || mc > MAX_GREP_MAX_COUNT)
    {
        return Err(FsError::validation(format!(
            "maxCount must be between 1 and {MAX_GREP_MAX_COUNT}."
        )));
    }
    if req.max_file_bytes == 0 || req.max_file_bytes > MAX_GREP_FILE_BYTES {
        return Err(FsError::validation(format!(
            "maxFileBytes must be between 1 and {MAX_GREP_FILE_BYTES}."
        )));
    }
    Ok(())
}

pub(crate) fn grep(
    req: &GrepRequest,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(GrepResult, Lease), FsError> {
    check_cancelled(cancel, "while searching files")?;
    validate_grep_request(req)?;
    let enc = encoding::resolve_text_encoding(req.encoding.as_deref())
        .map_err(|err| FsError::validation(err.into_message()))?;

    let mut targets: Vec<(PathBuf, String, bool)> = Vec::with_capacity(req.paths.len());
    for raw_target in &req.paths {
        let prepared = with_path_workspace(raw_target, launch, 0, |_| {
            let resolved = resolve_fs_path(raw_target, launch)?;
            let shown = display_path(&resolved);
            Ok::<_, FsError>((resolved, shown))
        })
        .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
        let (target, shown_target) = prepared.value?;
        let meta =
            std::fs::metadata(&target).map_err(|err| map_io_error("search", &shown_target, err))?;
        if !meta.is_dir() && !meta.is_file() {
            return Err(FsError::new(
                FsErrorKind::Io,
                format!("Cannot search {shown_target}: it is not a regular file."),
            ));
        }
        targets.push((target, shown_target, meta.is_dir()));
    }

    let multi_root = targets.len() > 1;
    let has_dir = targets.iter().any(|(_, _, is_dir)| *is_dir);
    let pool = launch.memory();
    let pool_limit = pool.limit();
    let grant = if has_dir {
        Some(WorkerGrant::acquire())
    } else {
        None
    };
    let max_workers = grant.as_ref().map_or(1, WorkerGrant::count);

    let first_scratch = WorkerScratch::acquire(pool, enc, req.context)
        .ok_or_else(|| FsError::overload(pool_limit, "while searching files"))?;
    let mut scratches = Vec::with_capacity(max_workers);
    scratches.push(Mutex::new(Some(first_scratch)));
    // Reserve headroom so extra worker scratches never starve GrepShared::lease or line growth.
    let headroom = pool.try_acquire(SCRATCH_BASE_BYTES);
    if headroom.is_some() {
        for _ in 1..max_workers {
            match WorkerScratch::acquire(pool, enc, req.context) {
                Some(s) => scratches.push(Mutex::new(Some(s))),
                None => break,
            }
        }
    }
    drop(headroom);
    let worker_count = scratches.len();
    let matcher = CompiledMatcher::compile(req, worker_count)?;
    let budget = IoBudget::new();

    let ctx = GrepContext {
        matcher: &matcher,
        enc,
        req,
        budget: &budget,
        cancel,
        visited: AtomicUsize::new(0),
        committed_items: AtomicUsize::new(0),
        cancelled: AtomicBool::new(false),
        overloaded: AtomicBool::new(false),
        scratches,
        next_scratch: AtomicUsize::new(0),
        shared: Mutex::new(GrepShared {
            matches: Vec::new(),
            files: Vec::new(),
            counts: Vec::new(),
            files_matched: 0,
            files_scanned: 0,
            skipped_binary: 0,
            skipped_large: 0,
            skipped_encoding: 0,
            telemetry: WalkTelemetry::default(),
            lease: Lease::empty(pool),
            retained: 0,
            truncated_reason: None,
        }),
    };

    for (target, shown_target, is_dir) in &targets {
        if ctx.cancelled.load(Ordering::Acquire) {
            return Err(FsError::cancelled("while searching files"));
        }
        if ctx.overloaded.load(Ordering::Acquire) {
            return Err(FsError::overload(pool_limit, "while searching files"));
        }
        if ctx.committed_items.load(Ordering::Relaxed) >= req.max_matches {
            ctx.shared
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .truncated_reason
                .get_or_insert("max_matches");
            break;
        }
        if !*is_dir {
            let disp = if multi_root {
                rel_forward_slash(&launch.cwd, target).unwrap_or_else(|| shown_target.clone())
            } else {
                shown_target.clone()
            };
            let mut scratch = ctx.scratches[0]
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .ok_or_else(|| FsError::overload(pool_limit, "while searching files"))?;
            let mut telemetry = WalkTelemetry::default();
            let outcome = ctx.scan_one_file(target, &disp, true, &mut scratch, &mut telemetry);
            *ctx.scratches[0].lock().unwrap_or_else(|e| e.into_inner()) = Some(scratch);
            let outcome = outcome?;
            let mut worker = GrepWorker {
                ctx: &ctx,
                root: target,
                format_cwd: None,
                pos_matcher: None,
                scratch: None,
                matches: Vec::new(),
                files: Vec::new(),
                counts: Vec::new(),
                files_matched: 0,
                files_scanned: 0,
                skipped_binary: 0,
                skipped_large: 0,
                skipped_encoding: 0,
                telemetry,
                local_credit: 0,
            };
            if outcome.budget_exhausted {
                worker.set_truncated("max_scan_bytes");
                break;
            }
            worker.commit_outcome(&disp, outcome);
        } else {
            // Apply positive globs via pos_matcher after .gitignore/hidden filtering, matching glob.rs.
            let pos_matcher: Option<Override> =
                if !req.walk.include.is_empty() {
                    let mut ob = OverrideBuilder::new(target);
                    for pat in &req.walk.include {
                        ob.add(pat).map_err(|err| {
                            FsError::validation(format!("Invalid include glob {pat:?}: {err}"))
                        })?;
                    }
                    Some(ob.build().map_err(|err| {
                        FsError::validation(format!("Invalid glob pattern: {err}"))
                    })?)
                } else {
                    None
                };
            let walker = build_parallel_walker(
                target,
                &req.walk,
                worker_count,
                &[],
                &req.walk.include,
                true,
            )?;
            let mut builder = GrepBuilder {
                ctx: &ctx,
                root: target,
                format_cwd: multi_root.then_some(launch.cwd.as_path()),
                pos_matcher: pos_matcher.as_ref(),
            };
            walker.visit(&mut builder);
            if ctx
                .shared
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .truncated_reason
                == Some("max_scan_bytes")
            {
                break;
            }
        }
    }

    if ctx.cancelled.load(Ordering::Acquire) {
        return Err(FsError::cancelled("while searching files"));
    }
    if ctx.overloaded.load(Ordering::Acquire) {
        return Err(FsError::overload(pool_limit, "while searching files"));
    }

    let GrepShared {
        mut matches,
        mut files,
        mut counts,
        mut files_matched,
        files_scanned,
        skipped_binary,
        skipped_large,
        skipped_encoding,
        mut telemetry,
        mut lease,
        retained,
        mut truncated_reason,
    } = ctx.shared.into_inner().unwrap_or_else(|e| e.into_inner());

    drop(ctx.scratches);

    match req.mode {
        GrepMode::Content => {
            matches.sort_unstable_by(|a, b| {
                (&a.path, a.line, a.column).cmp(&(&b.path, b.line, b.column))
            });
            if matches.len() > req.max_matches {
                matches.truncate(req.max_matches);
                truncated_reason.get_or_insert("max_matches");
            }
            let distinct: HashSet<&str> = matches.iter().map(|m| m.path.as_str()).collect();
            files_matched = distinct.len();
        }
        GrepMode::FilesWithMatches => {
            files.sort_unstable();
            if files.len() > req.max_matches {
                files.truncate(req.max_matches);
                truncated_reason.get_or_insert("max_matches");
            }
            files_matched = files.len();
        }
        GrepMode::FilesWithoutMatch => {
            files.sort_unstable();
            if files.len() > req.max_matches {
                files.truncate(req.max_matches);
                truncated_reason.get_or_insert("max_matches");
            }
        }
        GrepMode::Count => {
            counts.sort_unstable_by(|a, b| a.path.cmp(&b.path));
            if counts.len() > req.max_matches {
                counts.truncate(req.max_matches);
                truncated_reason.get_or_insert("max_matches");
            }
            files_matched = counts.len();
        }
    }

    telemetry.finalize_errors();
    lease.shrink_to(retained);

    Ok((
        GrepResult {
            matches,
            files_matched,
            files_scanned,
            bytes_read: budget.actual_read(),
            truncated: truncated_reason.is_some(),
            truncated_reason,
            skipped_binary,
            skipped_large,
            skipped_encoding,
            walk_errors: telemetry.walk_errors,
            skipped_non_utf8: telemetry.skipped_non_utf8,
            skipped_symlinks: telemetry.skipped_symlinks,
            skipped_non_regular: telemetry.skipped_non_regular,
            errors: telemetry.errors,
            files,
            counts,
        },
        lease,
    ))
}
