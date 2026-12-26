//! Automatic output encoding detection and bounded log window re-decoding.

use super::output::{
    Cleaner, DETECT_SAMPLE_BYTES, MATCH_SCAN_BYTES, MatchHit, Matcher, Step, Window, WindowBuilder,
    WindowSpec, contains_c1_control, incomplete_suffix_reader,
};
use encoding_rs::Encoding;
use std::io::{Read, Seek, SeekFrom};
use tokio_util::sync::CancellationToken;

/// Minimum non-ASCII bytes required before accepting a single-byte encoding candidate,
/// preventing short CJK or binary fragments from silently mojibaking into single-byte codepages.
const MIN_SINGLE_BYTE_NON_ASCII: usize = 12;

#[derive(Default)]
struct ScanMeta {
    saw_nul: bool,
    saw_raw_c0: bool,
    non_ascii_bytes: u64,
    first_non_ascii: Option<u64>,
}

impl ScanMeta {
    fn observe(&mut self, offset: u64, slice: &[u8]) {
        for (i, &byte) in slice.iter().enumerate() {
            if byte == 0x00 {
                self.saw_nul = true;
            } else if is_raw_c0(byte) {
                self.saw_raw_c0 = true;
            } else if byte >= 0x80 {
                self.non_ascii_bytes += 1;
                if self.first_non_ascii.is_none() {
                    self.first_non_ascii = Some(offset + i as u64);
                }
            }
        }
    }
}

fn bound_encoding_label(label: &str) -> std::borrow::Cow<'_, str> {
    const MAX_BYTES: usize = 128;
    if label.len() <= MAX_BYTES {
        return std::borrow::Cow::Borrowed(label);
    }
    let mut end = MAX_BYTES - 3;
    while !label.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}...", &label[..end]))
}

pub(crate) fn parse_ascii_compatible_encoding(label: &str) -> Result<&'static Encoding, String> {
    let trimmed = label.trim();
    Encoding::for_label(trimmed.as_bytes())
        .filter(|encoding| encoding.is_ascii_compatible())
        .ok_or_else(|| {
            let bounded = bound_encoding_label(trimmed);
            format!(
                "Unknown or unsupported encoding {bounded:?}; use an ASCII-compatible WHATWG label such as \"utf-8\", \"big5\", or \"gbk\" (UTF-16 is not supported)."
            )
        })
}

pub(crate) fn is_raw_c0(byte: u8) -> bool {
    matches!(
        byte,
        0x01..=0x08 | 0x0B | 0x0C | 0x0E..=0x1A | 0x1C..=0x1F | 0x7F
    )
}

pub(crate) struct LogRead<'a> {
    pub log_path: &'a std::path::Path,
    pub start: u64,
    pub written: u64,
    pub closed: bool,
    pub until: Option<u64>,
    pub spec: WindowSpec,
    pub base_cleaner: &'a Cleaner,
    pub first_line: u64,
    pub max_lines: u64,
}

pub(crate) struct AutoReadOutcome {
    pub window: Window,
    pub cleaner: Cleaner,
    pub end: u64,
    pub detected_encoding: Option<&'static Encoding>,
}

fn decode_file_range(
    req: &LogRead<'_>,
    spec: WindowSpec,
    mut end: u64,
) -> std::io::Result<(Window, Cleaner, ScanMeta, u64)> {
    let mut check_suffix = spec.clean
        && !spec.raw
        && spec.encoding != encoding_rs::UTF_8
        && !spec.encoding.is_single_byte()
        && (!req.closed || end < req.written);
    loop {
        let mut cleaner = req.base_cleaner.clone();
        let mut builder = WindowBuilder::new(spec, &mut cleaner, req.first_line, req.max_lines);
        let mut meta = ScanMeta::default();
        if end <= req.start {
            return Ok((builder.finish(), cleaner, meta, end));
        }
        let mut file = std::fs::File::open(req.log_path)?;
        file.seek(SeekFrom::Start(req.start))?;
        let mut offset = req.start;
        let mut buffer = vec![0_u8; MATCH_SCAN_BYTES];
        while offset < end {
            let want = (end - offset).min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..want])?;
            let slice = &buffer[..want];
            meta.observe(offset, slice);
            builder.push(slice);
            offset += want as u64;
        }
        let window = builder.finish();
        if check_suffix && window.bad_lines > 0 {
            // Stripping controls can change which bytes form the last character.
            file.seek(SeekFrom::Start(req.start))?;
            let mut range = file.take(end - req.start);
            let held = incomplete_suffix_reader(
                &mut range,
                spec.encoding,
                Some((req.base_cleaner.clone(), spec.keep_nul)),
            )?;
            if range.limit() != 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            if held != 0 {
                end -= held;
                check_suffix = false;
                continue;
            }
        }
        return Ok((window, cleaner, meta, end));
    }
}

pub(crate) struct CandidateGuess {
    pub encoding: Option<&'static Encoding>,
    pub sample_truncated: bool,
    pub saw_nul: bool,
    maybe_incomplete: bool,
}

pub(crate) fn detect_candidate(
    log_path: &std::path::Path,
    sample_start: u64,
    sample_end: u64,
    initial_raw_c0: bool,
    closed: bool,
    buf: &mut [u8],
    cancel: Option<&CancellationToken>,
) -> std::io::Result<CandidateGuess> {
    if sample_end <= sample_start || cancel.is_some_and(CancellationToken::is_cancelled) {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated: false,
            saw_nul: false,
            maybe_incomplete: false,
        });
    }
    let mut file = std::fs::File::open(log_path)?;
    detect_candidate_from_reader(
        &mut file,
        sample_start,
        Some(sample_end),
        initial_raw_c0,
        closed,
        buf,
        cancel,
    )
}

pub(crate) fn detect_candidate_from_reader(
    reader: &mut (impl Read + Seek),
    sample_start: u64,
    sample_end: Option<u64>,
    initial_raw_c0: bool,
    closed: bool,
    buf: &mut [u8],
    cancel: Option<&CancellationToken>,
) -> std::io::Result<CandidateGuess> {
    let empty = || CandidateGuess {
        encoding: None,
        sample_truncated: false,
        saw_nul: false,
        maybe_incomplete: false,
    };
    if sample_end.is_some_and(|end| end <= sample_start)
        || cancel.is_some_and(CancellationToken::is_cancelled)
    {
        return Ok(empty());
    }
    let mut saw_raw_c0 = initial_raw_c0;
    let mut sample = Vec::with_capacity(sample_end.map_or(DETECT_SAMPLE_BYTES, |end| {
        usize::try_from(end - sample_start)
            .unwrap_or(DETECT_SAMPLE_BYTES)
            .min(DETECT_SAMPLE_BYTES)
    }));
    let mut sample_truncated = false;
    let mut saved_len = 0usize;
    let mut line_has_non_ascii = false;
    let mut line_overflowed = false;

    reader.seek(SeekFrom::Start(sample_start))?;
    let mut remaining = sample_end.map(|end| end - sample_start);
    'read: while remaining.is_none_or(|rem| rem > 0) {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Ok(empty());
        }
        let want = remaining.map_or(buf.len(), |rem| rem.min(buf.len() as u64) as usize);
        if want == 0 {
            break;
        }
        let read = match reader.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        for &byte in &buf[..read] {
            if byte == 0x00 {
                return Ok(CandidateGuess {
                    encoding: None,
                    sample_truncated: false,
                    saw_nul: true,
                    maybe_incomplete: false,
                });
            }
            if is_raw_c0(byte) {
                saw_raw_c0 = true;
            }
            if byte == b'\n' {
                if line_has_non_ascii {
                    if line_overflowed {
                        if saved_len > 0 {
                            sample.truncate(saved_len);
                        }
                        sample_truncated = true;
                        break 'read;
                    }
                    saved_len = sample.len();
                } else {
                    sample.truncate(saved_len);
                }
                line_has_non_ascii = false;
                line_overflowed = false;
            } else {
                if byte >= 0x80 {
                    line_has_non_ascii = true;
                }
                if !line_overflowed {
                    if sample.len() == saved_len && saved_len > 0 {
                        if sample.len() + 2 <= DETECT_SAMPLE_BYTES {
                            sample.push(b'\n');
                            sample.push(byte);
                        } else {
                            line_overflowed = true;
                        }
                    } else if sample.len() < DETECT_SAMPLE_BYTES {
                        sample.push(byte);
                    } else {
                        line_overflowed = true;
                    }
                }
                if line_overflowed && line_has_non_ascii {
                    if saved_len > 0 {
                        sample.truncate(saved_len);
                    }
                    sample_truncated = true;
                    break 'read;
                }
            }
        }
        if let Some(rem) = remaining.as_mut() {
            *rem -= read as u64;
        }
    }
    if !sample_truncated {
        if line_has_non_ascii {
            if line_overflowed {
                if saved_len > 0 {
                    sample.truncate(saved_len);
                }
                sample_truncated = true;
            }
        } else {
            sample.truncate(saved_len);
        }
    }
    if sample.is_empty() {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
            maybe_incomplete: false,
        });
    }

    let mut detector = chardetng::EncodingDetector::new();
    let open_line = !closed && line_has_non_ascii && !sample_truncated;
    detector.feed(&sample, !sample_truncated && !open_line);
    let (cand, high_confidence) = detector.guess_assess(None, true);
    let maybe_incomplete = open_line
        && matches!(
            sample.as_slice(),
            [.., 0x81..=0xfe] | [.., 0x81..=0xfe, b'0'..=b'9']
        );

    // In chardetng 0.1.17, `guess_assess` returns `(tld_default, true)` even when every
    // candidate scored <= 0; cross-checking a non-Latin TLD rejects that zero-score fallback.
    if !high_confidence
        || (cand == encoding_rs::WINDOWS_1252
            && detector.guess_assess(Some(b"jp"), true).0 != encoding_rs::WINDOWS_1252)
    {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
            maybe_incomplete,
        });
    }
    if !cand.is_ascii_compatible() || cand == encoding_rs::UTF_8 {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
            maybe_incomplete,
        });
    }
    if cand.is_single_byte()
        && (saw_raw_c0 || sample.iter().filter(|&&b| b >= 0x80).count() < MIN_SINGLE_BYTE_NON_ASCII)
    {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
            maybe_incomplete,
        });
    }
    Ok(CandidateGuess {
        encoding: Some(cand),
        sample_truncated,
        saw_nul: false,
        maybe_incomplete,
    })
}

fn detect_and_redecode(
    req: &LogRead<'_>,
    initial_raw_c0: bool,
    first_non_ascii: Option<u64>,
    end_for: &impl Fn(&'static Encoding) -> std::io::Result<u64>,
) -> std::io::Result<Option<(Window, Cleaner, u64, &'static Encoding)>> {
    let sample_start = first_non_ascii.unwrap_or(req.start);
    let sample_end = req.until.map_or(req.written, |u| req.written.min(u));
    let mut buf = vec![0_u8; MATCH_SCAN_BYTES];
    let guess = detect_candidate(
        req.log_path,
        sample_start,
        sample_end,
        initial_raw_c0,
        req.closed && sample_end == req.written,
        &mut buf,
        None,
    )?;
    drop(buf);
    let Some(cand) = guess.encoding else {
        return Ok(None);
    };

    let end_cand = end_for(cand)?;
    if end_cand <= req.start {
        return Ok(None);
    }
    let mut cand_spec = req.spec;
    cand_spec.encoding = cand;
    let (cand_window, cand_cleaner, cand_meta, end_cand) =
        decode_file_range(req, cand_spec, end_cand)?;
    if cand_window.is_empty() || cand_window.bad_lines > 0 || cand_meta.saw_nul {
        return Ok(None);
    }
    if cand.is_single_byte() && (cand_meta.saw_raw_c0 || cand_window.has_c1_controls) {
        return Ok(None);
    }
    Ok(Some((cand_window, cand_cleaner, end_cand, cand)))
}

#[derive(Clone, Copy)]
struct ScanTarget<'a> {
    log_path: &'a std::path::Path,
    written: u64,
    closed: bool,
    clean: bool,
    cancel: &'a CancellationToken,
}

fn matcher_hit(matcher: &mut Matcher, closed: bool, at_end: bool) -> Option<MatchHit> {
    if matcher.is_saturated() || (closed && at_end) {
        matcher.best()
    } else {
        matcher.flush_partial()
    }
}

struct EncodingValidation {
    encoding: &'static Encoding,
    decoder: encoding_rs::Decoder,
    cleaner: Cleaner,
    from: u64,
    closed: bool,
    invalid: bool,
    line_had_errors: bool,
    line_decoded_any: bool,
    decoded_any: bool,
    require_output: bool,
}

impl EncodingValidation {
    fn new(encoding: &'static Encoding, cleaner: Cleaner, from: u64, require_output: bool) -> Self {
        Self {
            encoding,
            decoder: encoding.new_decoder_without_bom_handling(),
            cleaner,
            from,
            closed: false,
            invalid: false,
            line_had_errors: false,
            line_decoded_any: false,
            decoded_any: false,
            require_output,
        }
    }

    fn flush(&mut self, mut input: &[u8], last: bool, out: &mut [u8; 4096]) {
        loop {
            let (state, read, written, errors) = self.decoder.decode_to_utf8(input, out, last);
            self.line_had_errors |= errors;
            self.line_decoded_any |= written > 0;
            if self.encoding.is_single_byte() && written > 0 {
                let chunk = std::str::from_utf8(&out[..written]).expect("decoder emits UTF-8");
                self.invalid |= contains_c1_control(chunk);
            }
            input = &input[read..];
            if state == encoding_rs::CoderResult::InputEmpty {
                break;
            }
        }
    }

    fn reset_line(&mut self) {
        self.line_had_errors = false;
        self.line_decoded_any = false;
        self.decoder = self.encoding.new_decoder_without_bom_handling();
    }

    fn validate(&mut self, target: ScanTarget<'_>, buf: &mut [u8]) -> std::io::Result<bool> {
        if self.invalid || target.cancel.is_cancelled() {
            return Ok(false);
        }
        let mut out = [0_u8; 4096];
        if target.written > self.from {
            let mut file = std::fs::File::open(target.log_path)?;
            file.seek(SeekFrom::Start(self.from))?;
            while self.from < target.written {
                if target.cancel.is_cancelled() {
                    return Ok(false);
                }
                let want = (target.written - self.from).min(buf.len() as u64) as usize;
                file.read_exact(&mut buf[..want])?;
                self.push(target.clean, &buf[..want], &mut out);
                self.from += want as u64;
                if self.invalid {
                    return Ok(false);
                }
            }
        }
        if target.closed && !self.closed {
            self.flush(&[], true, &mut out);
            self.closed = true;
        }
        Ok(!self.invalid
            && !self.line_had_errors
            && (!self.require_output || self.line_decoded_any || self.decoded_any))
    }

    fn push(&mut self, clean: bool, bytes: &[u8], out: &mut [u8; 4096]) {
        let mut pending = [0_u8; 1024];
        let mut len = 0;
        for &byte in bytes {
            if self.encoding != encoding_rs::UTF_8
                && (byte == 0x00 || (self.encoding.is_single_byte() && is_raw_c0(byte)))
            {
                self.invalid = true;
                return;
            }
            let (clear, step) = if clean {
                self.cleaner.step(byte, false)
            } else if byte == b'\n' {
                (false, Step::EndLine)
            } else {
                (false, Step::Append)
            };
            if clear {
                self.flush(&pending[..len], true, out);
                len = 0;
                self.reset_line();
            }
            match step {
                Step::Append => {
                    pending[len] = byte;
                    len += 1;
                    if len == pending.len() {
                        self.flush(&pending, false, out);
                        len = 0;
                    }
                }
                Step::EndLine => {
                    self.flush(&pending[..len], true, out);
                    len = 0;
                    self.invalid |= self.line_had_errors;
                    self.decoded_any |= self.line_decoded_any;
                    self.reset_line();
                }
                Step::Nothing | Step::Control => {}
            }
            if self.invalid {
                return;
            }
        }
        self.flush(&pending[..len], false, out);
    }
}

pub(crate) struct ScanCursor {
    from: u64,
    base_cursor: u64,
    base_cleaner: Cleaner,
    auto: bool,
    active: &'static Encoding,
    preferred: EncodingValidation,
    utf8: Option<EncodingValidation>,
    meta: ScanMeta,
    last_detect_non_ascii_bytes: Option<u64>,
    last_detect_closed: bool,
    last_detect_end: u64,
    retry_suffix_before: u64,
    detect_settled: bool,
}

impl ScanCursor {
    pub(crate) fn new(
        base_cursor: u64,
        base_cleaner: Cleaner,
        explicit_encoding: Option<&'static Encoding>,
        sticky_encoding: Option<&'static Encoding>,
    ) -> Self {
        let auto = explicit_encoding.is_none();
        let active = explicit_encoding
            .or(sticky_encoding)
            .unwrap_or(encoding_rs::UTF_8);
        Self {
            from: base_cursor,
            base_cursor,
            preferred: EncodingValidation::new(active, base_cleaner.clone(), base_cursor, false),
            utf8: (auto && active != encoding_rs::UTF_8).then(|| {
                EncodingValidation::new(
                    encoding_rs::UTF_8,
                    base_cleaner.clone(),
                    base_cursor,
                    false,
                )
            }),
            base_cleaner,
            auto,
            active,
            meta: ScanMeta::default(),
            last_detect_non_ascii_bytes: None,
            last_detect_closed: false,
            last_detect_end: base_cursor,
            retry_suffix_before: base_cursor,
            detect_settled: false,
        }
    }

    pub(crate) fn active(&self) -> &'static Encoding {
        self.active
    }
}

fn replay(
    target: ScanTarget<'_>,
    matcher: &mut Matcher,
    cursor: &mut ScanCursor,
    encoding: &'static Encoding,
    buf: &mut [u8],
) -> std::io::Result<Option<MatchHit>> {
    cursor.active = encoding;
    cursor.from = cursor.base_cursor;
    matcher.reset(encoding, cursor.base_cleaner.clone());
    if target.written > cursor.from {
        let mut file = std::fs::File::open(target.log_path)?;
        file.seek(SeekFrom::Start(cursor.from))?;
        while cursor.from < target.written {
            if target.cancel.is_cancelled() {
                return Ok(None);
            }
            let want = (target.written - cursor.from).min(buf.len() as u64) as usize;
            file.read_exact(&mut buf[..want])?;
            cursor.from += want as u64;
            matcher.push(&buf[..want]);
            if matcher.is_saturated() {
                break;
            }
        }
    }
    if target.cancel.is_cancelled() {
        return Ok(None);
    }
    if target.closed && cursor.from >= target.written && !matcher.is_saturated() {
        matcher.finish();
    }
    matcher.take_rewrote_non_ascii();
    Ok(matcher_hit(
        matcher,
        target.closed,
        cursor.from >= target.written,
    ))
}

pub(crate) fn scan_log(
    log_path: &std::path::Path,
    written: u64,
    closed: bool,
    clean: bool,
    matcher: &mut Matcher,
    cursor: &mut ScanCursor,
    cancel: &CancellationToken,
) -> std::io::Result<Option<MatchHit>> {
    let target = ScanTarget {
        log_path,
        written,
        closed,
        clean,
        cancel,
    };
    let mut buf = vec![0_u8; MATCH_SCAN_BYTES];
    if written > cursor.from {
        let mut file = std::fs::File::open(log_path)?;
        file.seek(SeekFrom::Start(cursor.from))?;
        while cursor.from < written {
            if cancel.is_cancelled() {
                return Ok(None);
            }
            let offset = cursor.from;
            let want = (written - cursor.from).min(buf.len() as u64) as usize;
            file.read_exact(&mut buf[..want])?;
            let slice = &buf[..want];
            cursor.meta.observe(offset, slice);
            cursor.from += want as u64;
            if !matcher.is_saturated() {
                matcher.push(slice);
            }
            if matcher.is_saturated()
                && (!cursor.auto || cursor.detect_settled || cursor.meta.non_ascii_bytes == 0)
            {
                break;
            }
        }
    }
    if cancel.is_cancelled() {
        return Ok(None);
    }
    if closed && cursor.from >= written && !matcher.is_saturated() {
        matcher.finish();
    }
    if !cursor.auto {
        return Ok(matcher_hit(matcher, closed, cursor.from >= written));
    }

    let non_ascii = cursor.meta.non_ascii_bytes;
    let single_byte_min = MIN_SINGLE_BYTE_NON_ASCII as u64;
    let new_sample = cursor.last_detect_non_ascii_bytes.is_none_or(|prev| {
        non_ascii >= prev.saturating_mul(2).max(1)
            || (prev < single_byte_min && non_ascii >= single_byte_min)
            || (closed && !cursor.last_detect_closed)
    });
    let retry_suffix =
        written > cursor.last_detect_end && cursor.retry_suffix_before > cursor.last_detect_end;
    let rewrote_non_ascii = matcher.take_rewrote_non_ascii();
    let hit = matcher_hit(matcher, closed, cursor.from >= written);
    let mut decode_failed = matcher.had_decode_error()
        || (cursor.active != encoding_rs::UTF_8
            && (cursor.meta.saw_nul
                || (cursor.active.is_single_byte()
                    && (cursor.meta.saw_raw_c0 || matcher.has_c1_controls()))));
    let preferred = cursor.preferred.encoding;
    let fallback = cursor.active != preferred;
    let reconsider_legacy = fallback
        && cursor.active != encoding_rs::UTF_8
        && (hit.is_some() || new_sample || retry_suffix || decode_failed);
    let reconsider_preferred = fallback
        && (hit.is_some()
            || rewrote_non_ascii
            || reconsider_legacy
            || (decode_failed && (new_sample || retry_suffix)));
    if reconsider_preferred {
        let valid = cursor.preferred.validate(target, &mut buf)?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if valid {
            return replay(target, matcher, cursor, preferred, &mut buf);
        }
    }

    if cursor.active != encoding_rs::UTF_8
        && !reconsider_legacy
        && reconsider_preferred
        && let Some(utf8) = cursor.utf8.as_mut()
    {
        let valid = utf8.validate(target, &mut buf)?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if valid {
            return replay(target, matcher, cursor, encoding_rs::UTF_8, &mut buf);
        }
    }

    if !decode_failed && !reconsider_legacy {
        if matcher.is_saturated()
            && non_ascii > 0
            && (!cursor.detect_settled || cursor.active != encoding_rs::UTF_8)
        {
            let validator = if !fallback {
                &mut cursor.preferred
            } else {
                cursor.utf8.as_mut().expect("fallback UTF-8 verifier")
            };
            decode_failed = !validator.validate(target, &mut buf)?;
            if cancel.is_cancelled() {
                return Ok(None);
            }
        }
        if !decode_failed {
            return Ok(hit);
        }
    }

    if cursor.active != encoding_rs::UTF_8
        && let Some(utf8) = cursor.utf8.as_mut()
    {
        let valid_utf8 = utf8.validate(target, &mut buf)?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if valid_utf8 {
            return replay(target, matcher, cursor, encoding_rs::UTF_8, &mut buf);
        }
    }

    let regular_attempt = new_sample || (decode_failed && cursor.active != encoding_rs::UTF_8);
    if !cursor.detect_settled && (regular_attempt || retry_suffix || reconsider_legacy) {
        if regular_attempt {
            cursor.last_detect_non_ascii_bytes = Some(non_ascii);
            cursor.last_detect_closed = closed;
        }
        cursor.last_detect_end = written;
        if cursor.meta.saw_nul {
            cursor.detect_settled = true;
        } else {
            let guess = detect_candidate(
                log_path,
                cursor.meta.first_non_ascii.unwrap_or(cursor.base_cursor),
                written,
                cursor.meta.saw_raw_c0,
                closed,
                &mut buf,
                Some(cancel),
            )?;
            if cancel.is_cancelled() {
                return Ok(None);
            }
            if regular_attempt {
                // Allow one retry per possible continuation byte before backing off again.
                cursor.retry_suffix_before = written + 3 * u64::from(guess.maybe_incomplete);
            }
            if guess.saw_nul {
                cursor.detect_settled = true;
            } else if let Some(cand) = guess.encoding {
                let valid = (cand != cursor.active || !decode_failed)
                    && EncodingValidation::new(
                        cand,
                        cursor.base_cleaner.clone(),
                        cursor.base_cursor,
                        true,
                    )
                    .validate(target, &mut buf)?;
                if cancel.is_cancelled() {
                    return Ok(None);
                }
                if valid {
                    return if cand == cursor.active {
                        Ok(hit)
                    } else {
                        replay(target, matcher, cursor, cand, &mut buf)
                    };
                }
                if guess.sample_truncated || closed {
                    cursor.detect_settled = true;
                }
            } else if guess.sample_truncated || closed {
                cursor.detect_settled = true;
            }
        }
    }

    if cursor.active != encoding_rs::UTF_8 {
        return replay(target, matcher, cursor, encoding_rs::UTF_8, &mut buf);
    }
    Ok(matcher_hit(matcher, closed, cursor.from >= written))
}

pub(crate) fn read_log_window(
    req: LogRead<'_>,
    explicit_encoding: Option<&'static Encoding>,
    sticky_encoding: Option<&'static Encoding>,
    end_for: impl Fn(&'static Encoding) -> std::io::Result<u64>,
) -> std::io::Result<AutoReadOutcome> {
    let mut spec = req.spec;

    if let Some(enc) = explicit_encoding {
        spec.encoding = enc;
        let end = end_for(enc)?;
        let (window, cleaner, _, end) = decode_file_range(&req, spec, end)?;
        return Ok(AutoReadOutcome {
            window,
            cleaner,
            end,
            detected_encoding: sticky_encoding,
        });
    }

    if let Some(sticky) = sticky_encoding {
        spec.encoding = sticky;
        let end_sticky = end_for(sticky)?;
        let (mut sticky_window, sticky_cleaner, meta, end_sticky) =
            decode_file_range(&req, spec, end_sticky)?;
        let sticky_valid = sticky_window.bad_lines == 0
            && !meta.saw_nul
            && (!sticky.is_single_byte() || (!meta.saw_raw_c0 && !sticky_window.has_c1_controls));
        if sticky_valid {
            sticky_window.auto_detected = !sticky_window.is_empty() && meta.non_ascii_bytes > 0;
            return Ok(AutoReadOutcome {
                window: sticky_window,
                cleaner: sticky_cleaner,
                end: end_sticky,
                detected_encoding: Some(sticky),
            });
        }
    }

    spec.encoding = encoding_rs::UTF_8;
    let end_utf8 = end_for(encoding_rs::UTF_8)?;
    let (utf8_window, utf8_cleaner, meta, end_utf8) = decode_file_range(&req, spec, end_utf8)?;
    if utf8_window.bad_lines > 0
        && !meta.saw_nul
        && let Some((mut cand_window, cand_cleaner, end_cand, cand)) =
            detect_and_redecode(&req, meta.saw_raw_c0, meta.first_non_ascii, &end_for)?
    {
        cand_window.auto_detected = true;
        return Ok(AutoReadOutcome {
            window: cand_window,
            cleaner: cand_cleaner,
            end: end_cand,
            detected_encoding: Some(cand),
        });
    }
    Ok(AutoReadOutcome {
        window: utf8_window,
        cleaner: utf8_cleaner,
        end: end_utf8,
        detected_encoding: None,
    })
}

/// Length of an unfinished `encoding` character at the end of the log range `start..end`.
/// Decoding starts after the last byte below 0x30, which no ASCII-compatible encoding uses
/// inside a multibyte character, or at `start`, where the previous window ended on a
/// boundary.
pub(crate) fn legacy_holdback(
    log_path: &std::path::Path,
    start: u64,
    end: u64,
    encoding: &'static Encoding,
) -> std::io::Result<u64> {
    let mut file = std::fs::File::open(log_path)?;
    let mut buffer = [0_u8; 4096];
    let mut from = end;
    while from > start {
        let chunk_start = start.max(from.saturating_sub(buffer.len() as u64));
        let chunk = &mut buffer[..(from - chunk_start) as usize];
        file.seek(SeekFrom::Start(chunk_start))?;
        file.read_exact(chunk)?;
        if let Some(boundary) = chunk.iter().rposition(|&byte| byte < 0x30) {
            from = chunk_start + boundary as u64 + 1;
            break;
        }
        from = chunk_start;
    }
    file.seek(SeekFrom::Start(from))?;
    incomplete_suffix_reader(file.take(end - from), encoding, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_advances_past_rewrites_and_stops_at_a_committed_error() {
        let bytes = b"long prefix\n\xff\r\xc3\xa9\n\xff\nunused suffix";
        let path =
            std::env::temp_dir().join(format!("fastexec-validation-{}.log", std::process::id()));
        std::fs::write(&path, bytes).unwrap();
        let mut target = ScanTarget {
            log_path: &path,
            written: 13,
            closed: false,
            clean: true,
            cancel: &CancellationToken::new(),
        };
        let mut validator =
            EncodingValidation::new(encoding_rs::UTF_8, Cleaner::default(), 0, false);
        let mut buf = [0; 32];
        assert!(!validator.validate(target, &mut buf).unwrap());
        assert_eq!(validator.from, 13);
        assert!(!validator.invalid);

        target.written = 17;
        assert!(validator.validate(target, &mut buf).unwrap());
        assert_eq!(validator.from, 17);

        target.written = 19;
        assert!(!validator.validate(target, &mut buf).unwrap());
        assert!(validator.invalid);
        std::fs::remove_file(&path).unwrap();
        target.written = bytes.len() as u64;
        assert!(!validator.validate(target, &mut buf).unwrap());
        assert_eq!(validator.from, 19);
    }

    #[test]
    fn parse_ascii_compatible_encoding_accepts_trimmed_labels_and_rejects_unsupported() {
        assert_eq!(
            parse_ascii_compatible_encoding("utf-8").unwrap(),
            encoding_rs::UTF_8
        );
        assert_eq!(
            parse_ascii_compatible_encoding(" GBK ").unwrap(),
            encoding_rs::GBK
        );
        assert_eq!(
            parse_ascii_compatible_encoding("\tBig5\n").unwrap(),
            encoding_rs::BIG5
        );
        assert_eq!(
            parse_ascii_compatible_encoding("Shift_JIS").unwrap(),
            encoding_rs::SHIFT_JIS
        );

        for invalid in [
            "",
            "   ",
            "not-an-encoding",
            "utf-16le",
            "utf-16be",
            "UTF-16",
            "iso-2022-jp",
        ] {
            let err = parse_ascii_compatible_encoding(invalid)
                .expect_err(&format!("expected rejection for {invalid:?}"));
            assert!(err.contains("Unknown or unsupported encoding"), "{err}");
            assert!(err.contains("(UTF-16 is not supported)."), "{err}");
        }

        // Oversized labels (including multi-byte UTF-8 and escaped C0 control bytes) must be
        // bounded to <= 128 source bytes before debug formatting.
        for huge in ["a".repeat(8192), "é".repeat(4096), "\x01".repeat(8192)] {
            let err = parse_ascii_compatible_encoding(&huge).unwrap_err();
            assert!(
                err.len() <= 1024,
                "unbounded error length {}: {err}",
                err.len()
            );
            assert!(err.contains("..."), "expected truncation ellipsis: {err}");
        }
    }

    #[test]
    fn detect_candidate_from_reader_handles_eof_bounds_and_nul() {
        let gbk_text = "中文编码检测测试内容，确保有足够的多字节字符供探测器高置信度识别。\n";
        let (gbk_bytes, _, had_errors) = encoding_rs::GBK.encode(gbk_text);
        assert!(!had_errors);

        let mut buf = [0_u8; 64];

        // sample_end: None reads through EOF and detects GBK.
        let mut cursor = std::io::Cursor::new(gbk_bytes.as_ref());
        let guess = detect_candidate_from_reader(&mut cursor, 0, None, false, true, &mut buf, None)
            .unwrap();
        assert_eq!(guess.encoding, Some(encoding_rs::GBK));
        assert!(!guess.saw_nul);
        assert!(!guess.sample_truncated);

        // Bounded range stops before a trailing NUL byte and still detects GBK.
        let mut with_prefix_and_nul = b"ascii prefix\n".to_vec();
        let gbk_start = with_prefix_and_nul.len() as u64;
        with_prefix_and_nul.extend_from_slice(&gbk_bytes);
        let gbk_end = with_prefix_and_nul.len() as u64;
        with_prefix_and_nul.push(0x00);
        with_prefix_and_nul.extend_from_slice(b"after nul\n");

        let mut cursor = std::io::Cursor::new(&with_prefix_and_nul);
        let bounded = detect_candidate_from_reader(
            &mut cursor,
            gbk_start,
            Some(gbk_end),
            false,
            true,
            &mut buf,
            None,
        )
        .unwrap();
        assert_eq!(bounded.encoding, Some(encoding_rs::GBK));
        assert!(!bounded.saw_nul);

        // Reading past the NUL byte triggers NUL bailout.
        let nul_hit = detect_candidate_from_reader(
            &mut cursor,
            gbk_start,
            Some(gbk_end + 1),
            false,
            true,
            &mut buf,
            None,
        )
        .unwrap();
        assert_eq!(nul_hit.encoding, None);
        assert!(nul_hit.saw_nul);

        // Empty or inverted bounds return an empty guess without error.
        let empty = detect_candidate_from_reader(
            &mut cursor,
            gbk_end,
            Some(gbk_start),
            false,
            true,
            &mut buf,
            None,
        )
        .unwrap();
        assert_eq!(empty.encoding, None);
        assert!(!empty.saw_nul);
        assert!(!empty.sample_truncated);
    }
}
