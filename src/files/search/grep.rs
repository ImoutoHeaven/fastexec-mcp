//! Streaming roll-buffer SIMD `grep` engine with physical I/O budgeting.

use super::grep_io::{
    ChunkRead, CompiledMatcher, IoBudget, MatchCursor, SCRATCH_BASE_BYTES, WorkerScratch,
    next_char_boundary, read_chunk_with_budget, window_match_line,
};
use super::types::{
    CANCEL_VISITED_INTERVAL, GrepFileCount, GrepMatch, GrepMode, GrepRequest, GrepResult,
    INITIAL_SNIFF_BYTES, MAX_GREP_CONTEXT, MAX_GREP_FILE_BYTES, MAX_GREP_MATCHES,
    MAX_GREP_MAX_COUNT, MAX_GREP_VISITED, MAX_LINE_BYTES, READ_CHUNK_BYTES,
};
use super::walk::{
    WalkTelemetry, WorkerGrant, build_parallel_walker, build_types, check_cancelled,
    rel_forward_slash, truncate_prefix_utf8, validate_walk_options,
};
use crate::env::LaunchContext;
use crate::files::encoding;
use crate::files::fs_ops::{FsError, FsErrorKind, map_io_error, resolve_fs_path};
use crate::files::path::{display_path, open_regular, with_path_workspace};
use crate::lease::{BytePool, Lease};
use encoding_rs::Encoding;
use ignore::overrides::Override;
use ignore::{DirEntry, Error as IgnoreError, ParallelVisitor, ParallelVisitorBuilder, WalkState};
use std::collections::VecDeque;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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
    lease: Lease,
}

impl FileScanOutcome {
    fn empty(pool: &Arc<BytePool>) -> Self {
        Self {
            matches: Vec::new(),
            count: 0,
            matched: false,
            scanned: false,
            skipped_binary: false,
            skipped_large: false,
            skipped_encoding: false,
            budget_exhausted: false,
            lease: Lease::empty(pool),
        }
    }
}

fn reserve_items<T>(items: &mut Vec<T>, additional: usize, lease: &mut Lease) -> bool {
    let old = items.capacity();
    let needed = items.len() + additional;
    if needed <= old {
        return true;
    }
    let cap = (old * 2).max(needed).max(4);
    let retained = lease.bytes();
    if !lease.try_grow(cap * size_of::<T>()) || items.try_reserve_exact(cap - items.len()).is_err()
    {
        return false;
    }
    lease.try_resize(retained + (items.capacity() - old) * size_of::<T>())
}

fn push_context<'a>(
    lines: impl Iterator<Item = &'a str>,
    dst: &mut Vec<String>,
    lease: &mut Lease,
    limit: usize,
) -> Result<(), FsError> {
    for raw in lines.take(dst.capacity() - dst.len()) {
        let line = raw.strip_suffix('\r').unwrap_or(raw);
        let text = &line[..line.floor_char_boundary(MAX_LINE_BYTES)];
        if !lease.try_grow(text.len()) {
            return Err(FsError::overload(limit, "while collecting search context"));
        }
        dst.push(text.to_owned());
    }
    Ok(())
}

struct LineBlockState<'a> {
    ctx: &'a GrepContext<'a>,
    display_path: &'a str,
    base_line: usize,
    file: FileScanOutcome,
}

impl LineBlockState<'_> {
    fn needs_context(&self) -> bool {
        self.file
            .matches
            .last()
            .is_some_and(|m| m.after.len() < self.ctx.req.context)
    }

    fn drain_pending_after(&mut self, line_block: &str) -> Result<(), FsError> {
        for m in self.file.matches.iter_mut().rev() {
            if m.after.len() == self.ctx.req.context {
                break;
            }
            push_context(
                line_block.split('\n'),
                &mut m.after,
                &mut self.file.lease,
                self.ctx.pool.limit(),
            )?;
        }
        Ok(())
    }

    fn push_before_ring(&self, before_ring: &mut VecDeque<String>, line_block: &str) {
        let ctx_lines = self.ctx.req.context;
        if ctx_lines == 0 {
            return;
        }
        let mut tail = [""; MAX_GREP_CONTEXT];
        let mut count = 0;
        for line in line_block.rsplit('\n').take(ctx_lines) {
            tail[count] = line;
            count += 1;
        }
        for &raw in tail[..count].iter().rev() {
            if before_ring.len() == ctx_lines {
                before_ring.pop_front();
            }
            let line = raw.strip_suffix('\r').unwrap_or(raw);
            before_ring.push_back(truncate_prefix_utf8(line, MAX_LINE_BYTES));
        }
    }

    fn stage_match(
        &mut self,
        lines: &str,
        before_ring: &VecDeque<String>,
        span: std::ops::Range<usize>,
        line_num: usize,
        last_nl: usize,
    ) -> Result<(), FsError> {
        let line_start =
            memchr::memrchr(b'\n', &lines.as_bytes()[..span.start]).map_or(0, |off| off + 1);
        let first_nl = memchr::memchr(b'\n', &lines.as_bytes()[span.start..])
            .map_or(lines.len(), |off| span.start + off);
        let raw_line = &lines[line_start..first_nl];
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let col_byte = (span.start - line_start).min(line.len());
        let (windowed, line_truncated) = window_match_line(
            line,
            col_byte,
            (span.end - line_start).min(line.len()),
            MAX_LINE_BYTES,
        );
        let context = self.ctx.req.context;
        let limit = self.ctx.pool.limit();
        let lease = &mut self.file.lease;
        let cost = self.display_path.len() + windowed.len() + 2 * context * size_of::<String>();
        if !reserve_items(&mut self.file.matches, 1, lease) || !lease.try_grow(cost) {
            return Err(FsError::overload(limit, "while collecting search matches"));
        }
        let mut before = Vec::with_capacity(context);
        let mut after = Vec::with_capacity(context);
        if context > 0 {
            let preceding = lines[..line_start]
                .split_terminator('\n')
                .rev()
                .chain(before_ring.iter().rev().map(String::as_str));
            push_context(preceding, &mut before, lease, limit)?;
            before.reverse();
            if last_nl < lines.len() {
                let tail = &lines[last_nl + 1..];
                if self.ctx.req.multiline {
                    push_context(tail.split_terminator('\n'), &mut after, lease, limit)?;
                } else {
                    push_context(tail.split('\n'), &mut after, lease, limit)?;
                }
            }
        }
        let end_line = if self.ctx.req.multiline {
            let inner = &lines[span.clone()];
            let inner = inner.strip_suffix('\n').unwrap_or(inner);
            let n = memchr::memchr_iter(b'\n', inner.as_bytes()).count();
            (n > 0).then_some(line_num + n)
        } else {
            None
        };
        self.file.matches.push(GrepMatch {
            path: self.display_path.to_owned(),
            line: line_num,
            column: line[..col_byte].chars().count() + 1,
            text: windowed.to_owned(),
            end_line,
            before,
            after,
            line_truncated,
        });
        Ok(())
    }

    fn process_block(
        &mut self,
        before_ring: &mut VecDeque<String>,
        lines: &str,
        eof: bool,
    ) -> Result<bool, FsError> {
        let req = self.ctx.req;
        self.drain_pending_after(lines)?;
        if req.max_count == Some(self.file.count) {
            return Ok(!self.needs_context() || eof);
        }
        // A later read can still disqualify this file as binary or malformed.
        if self.file.matches.len() == req.max_matches && req.max_count.is_none() {
            return Ok(false);
        }
        let mut cursor = MatchCursor::new(self.ctx.matcher, lines, req, self.ctx.cancel);
        let mut search_pos = 0;
        let mut line_num = self.base_line;
        let mut line_num_pos = 0;
        let mut reported_until = 0;

        while let Some((start, end)) = cursor.find(search_pos)? {
            if req.multiline && start == lines.len() && (lines.is_empty() || lines.ends_with('\n'))
            {
                break;
            }
            if start < reported_until {
                search_pos = if start == end {
                    next_char_boundary(lines, end)
                } else {
                    reported_until
                };
                continue;
            }
            self.file.matched = true;
            if matches!(
                req.mode,
                GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch
            ) {
                return Ok(true);
            }
            self.file.count += 1;
            let inner_end = if req.multiline && lines[start..end].ends_with('\n') {
                end - 1
            } else {
                end
            };
            let last_nl = memchr::memchr(b'\n', &lines.as_bytes()[inner_end..])
                .map_or(lines.len(), |off| inner_end + off);
            if req.mode == GrepMode::Content && self.file.matches.len() < req.max_matches {
                line_num +=
                    memchr::memchr_iter(b'\n', &lines.as_bytes()[line_num_pos..start]).count();
                line_num_pos = start;
                self.stage_match(lines, before_ring, start..end, line_num, last_nl)?;
            }
            if req.max_count == Some(self.file.count) {
                return Ok(!self.needs_context() || eof);
            }
            if (self.file.matches.len() == req.max_matches && req.max_count.is_none())
                || last_nl == lines.len()
            {
                break;
            }
            reported_until = last_nl + 1;
            search_pos = if req.multiline && start == end {
                next_char_boundary(lines, end)
            } else {
                reported_until
            };
        }

        check_cancelled(self.ctx.cancel, "while searching files")?;
        if !eof && req.mode == GrepMode::Content && self.file.matches.len() < req.max_matches {
            self.push_before_ring(before_ring, lines);
        }
        Ok(false)
    }

    fn finish(mut self) -> FileScanOutcome {
        self.file.scanned = true;
        self.file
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
    truncated_reason: Option<&'static str>,
}

struct GrepContext<'a> {
    pool: &'a Arc<BytePool>,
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
            file: FileScanOutcome::empty(self.pool),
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
        let mut outcome = FileScanOutcome::empty(self.pool);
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
        let mut outcome = FileScanOutcome::empty(self.pool);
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
                if !scratch.decode_raw_into(&mut decoder, raw_len, &mut decode_filled, eof)? {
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
        expected_len: usize,
        scratch: &mut WorkerScratch,
        display_path: &str,
    ) -> Result<FileScanOutcome, FsError> {
        let mut outcome = FileScanOutcome::empty(self.pool);
        let mut file_bytes_read = 0usize;
        let mut filled = 0usize;
        let mut first_read = true;
        loop {
            if filled == scratch.raw_buf.len() {
                if filled > self.req.max_file_bytes {
                    outcome.skipped_large = true;
                    return Ok(outcome);
                }
                let next_cap = if expected_len >= filled {
                    expected_len + 1
                } else {
                    (filled * 2).min(self.req.max_file_bytes + 1)
                };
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
            if !scratch.decode_raw_into(&mut decoder, filled, &mut decoded_len, true)? {
                outcome.skipped_encoding = true;
                return Ok(outcome);
            }
            std::str::from_utf8(&scratch.decode_buf[..decoded_len])
                .expect("decoder emits valid UTF-8")
        };

        let mut lb = self.new_line_block(display_path);
        lb.process_block(&mut scratch.before_ring, text, true)?;
        Ok(lb.finish())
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
                return Ok(FileScanOutcome::empty(self.pool));
            }
        };
        if meta.len() > self.req.max_file_bytes as u64 {
            let mut o = FileScanOutcome::empty(self.pool);
            o.skipped_large = true;
            return Ok(o);
        }

        let res = if self.req.multiline {
            self.scan_multiline(&mut file, meta.len() as usize, scratch, display_path)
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
                    Ok(FileScanOutcome::empty(self.pool))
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
    files_matched: usize,
    files_scanned: usize,
    skipped_binary: usize,
    skipped_large: usize,
    skipped_encoding: usize,
    telemetry: WalkTelemetry,
}

impl GrepWorker<'_> {
    fn set_truncated(&self, reason: &'static str) {
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.truncated_reason.get_or_insert(reason);
    }

    fn commit_outcome(&mut self, disp: &str, mut outcome: FileScanOutcome) -> bool {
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
        let mode = self.ctx.req.mode;
        let emit = match mode {
            GrepMode::FilesWithoutMatch => !outcome.matched,
            _ => outcome.matched,
        };
        if !emit {
            return true;
        }
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        let GrepShared {
            matches,
            files,
            counts,
            lease,
            ..
        } = &mut *shared;
        let n = match mode {
            GrepMode::Content => {
                let n = outcome.matches.len();
                if matches.is_empty() {
                    *matches = outcome.matches;
                } else {
                    if !reserve_items(matches, n, lease) {
                        self.ctx.overloaded.store(true, Ordering::Release);
                        return false;
                    }
                    let bytes = outcome.matches.capacity() * size_of::<GrepMatch>();
                    matches.extend(outcome.matches);
                    outcome.lease.shrink_to(outcome.lease.bytes() - bytes);
                }
                lease.absorb(outcome.lease);
                n
            }
            GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch => {
                if !reserve_items(files, 1, lease) || !lease.try_grow(disp.len()) {
                    self.ctx.overloaded.store(true, Ordering::Release);
                    return false;
                }
                files.push(disp.to_owned());
                1
            }
            GrepMode::Count => {
                if !reserve_items(counts, 1, lease) || !lease.try_grow(disp.len()) {
                    self.ctx.overloaded.store(true, Ordering::Release);
                    return false;
                }
                counts.push(GrepFileCount {
                    path: disp.to_owned(),
                    count: outcome.count,
                });
                1
            }
        };
        if self.ctx.committed_items.fetch_add(n, Ordering::Relaxed) + n >= self.ctx.req.max_matches
        {
            shared.truncated_reason.get_or_insert("max_matches");
            return false;
        }
        true
    }
}

impl Drop for GrepWorker<'_> {
    fn drop(&mut self) {
        let mut shared = self.ctx.shared.lock().unwrap_or_else(|e| e.into_inner());
        shared.files_matched = shared.files_matched.saturating_add(self.files_matched);
        shared.files_scanned = shared.files_scanned.saturating_add(self.files_scanned);
        shared.skipped_binary = shared.skipped_binary.saturating_add(self.skipped_binary);
        shared.skipped_large = shared.skipped_large.saturating_add(self.skipped_large);
        shared.skipped_encoding = shared
            .skipped_encoding
            .saturating_add(self.skipped_encoding);
        shared.telemetry.merge(std::mem::take(&mut self.telemetry));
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
        let rel = rel_forward_slash(self.root, entry.path());
        if rel.is_none() {
            self.telemetry.skipped_non_utf8 += 1;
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
        let Some(rel) = rel else {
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
            files_matched: 0,
            files_scanned: 0,
            skipped_binary: 0,
            skipped_large: 0,
            skipped_encoding: 0,
            telemetry: WalkTelemetry::default(),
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

    let pool = launch.memory();
    let pool_limit = pool.limit();
    let mut target_lease = Lease::empty(pool);
    let mut targets: Vec<(PathBuf, String, bool)> = Vec::new();
    if !reserve_items(&mut targets, req.paths.len(), &mut target_lease) {
        return Err(FsError::overload(
            pool_limit,
            "while preparing search paths",
        ));
    }
    for raw_target in &req.paths {
        check_cancelled(cancel, "while preparing search paths")?;
        let prepared = with_path_workspace(raw_target, launch, 0, |workspace| {
            let resolved = resolve_fs_path(raw_target, launch)?;
            let shown = display_path(&resolved);
            let retained = resolved.capacity() + shown.capacity();
            if !workspace.try_resize(retained) {
                return Err(FsError::overload(
                    pool_limit,
                    "while preparing search paths",
                ));
            }
            target_lease.absorb(workspace.split_off(retained));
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

    if targets.iter().any(|(_, _, is_dir)| !is_dir) {
        build_types(&req.walk.types, &req.walk.types_not)?;
    }
    let multi_root = targets.len() > 1;
    let has_dir = targets.iter().any(|(_, _, is_dir)| *is_dir);
    let grant = if has_dir {
        Some(WorkerGrant::acquire())
    } else {
        None
    };
    let max_workers = grant.as_ref().map_or(1, WorkerGrant::count);

    let context = if !req.multiline && req.mode == GrepMode::Content {
        req.context
    } else {
        0
    };
    let first_scratch = WorkerScratch::acquire(pool, enc, context)
        .ok_or_else(|| FsError::overload(pool_limit, "while searching files"))?;
    let mut scratches = Vec::with_capacity(max_workers);
    scratches.push(Mutex::new(Some(first_scratch)));
    // Reserve headroom so extra worker scratches never starve GrepShared::lease or line growth.
    let headroom = pool.try_acquire(SCRATCH_BASE_BYTES);
    if headroom.is_some() {
        for _ in 1..max_workers {
            match WorkerScratch::acquire(pool, enc, context) {
                Some(s) => scratches.push(Mutex::new(Some(s))),
                None => break,
            }
        }
    }
    drop(headroom);
    let worker_count = scratches.len();
    let mut result_lease = Lease::empty(pool);
    if has_dir && !result_lease.try_grow((worker_count + 1) * super::walk::ERROR_SAMPLE_BYTES) {
        return Err(FsError::overload(
            pool_limit,
            "while collecting walk errors",
        ));
    }
    let matcher = CompiledMatcher::compile(req, worker_count)?;
    let budget = IoBudget::new();

    let ctx = GrepContext {
        pool,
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
            lease: result_lease,
            truncated_reason: None,
        }),
    };

    for (target, shown_target, is_dir) in &targets {
        check_cancelled(cancel, "while searching files")?;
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
                files_matched: 0,
                files_scanned: 0,
                skipped_binary: 0,
                skipped_large: 0,
                skipped_encoding: 0,
                telemetry,
            };
            if outcome.budget_exhausted {
                worker.set_truncated("max_scan_bytes");
                break;
            }
            worker.commit_outcome(&disp, outcome);
        } else {
            // Apply positive globs via pos_matcher after .gitignore/hidden filtering, matching glob.rs.
            let pos_matcher = super::walk::build_positive_matcher(target, &req.walk.include)?;
            let walker =
                build_parallel_walker(target, &req.walk, worker_count, &req.walk.include, true)?;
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
                .is_some()
            {
                break;
            }
        }
    }

    check_cancelled(cancel, "while searching files")?;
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
        telemetry,
        mut lease,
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
            files_matched = matches.chunk_by(|a, b| a.path == b.path).count();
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

    let retained = matches.capacity() * size_of::<GrepMatch>()
        + matches
            .iter()
            .map(|m| {
                m.path.capacity()
                    + m.text.capacity()
                    + (m.before.capacity() + m.after.capacity()) * size_of::<String>()
                    + m.before
                        .iter()
                        .chain(&m.after)
                        .map(String::capacity)
                        .sum::<usize>()
            })
            .sum::<usize>()
        + files.capacity() * size_of::<String>()
        + files.iter().map(String::capacity).sum::<usize>()
        + counts.capacity() * size_of::<GrepFileCount>()
        + counts.iter().map(|c| c.path.capacity()).sum::<usize>()
        + telemetry.error_bytes();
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
            files: matches!(
                req.mode,
                GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch
            )
            .then_some(files),
            counts: (req.mode == GrepMode::Count).then_some(counts),
        },
        lease,
    ))
}
