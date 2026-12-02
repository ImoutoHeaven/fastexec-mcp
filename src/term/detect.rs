//! Automatic output encoding detection and bounded log window re-decoding.

use super::output::{
    Cleaner, MATCH_SCAN_BYTES, MatchHit, Matcher, Step, Window, WindowBuilder, WindowSpec,
    contains_c1_control, incomplete_legacy_suffix_reader,
};
use encoding_rs::Encoding;
use std::io::{Read, Seek, SeekFrom};
use tokio_util::sync::CancellationToken;

/// Maximum non-ASCII sample fed to `chardetng` during automatic encoding detection.
pub(crate) const DETECT_SAMPLE_BYTES: usize = 32 * 1024;
/// Minimum non-ASCII bytes required before accepting a single-byte encoding candidate,
/// preventing short CJK or binary fragments from silently mojibaking into single-byte codepages.
const MIN_SINGLE_BYTE_NON_ASCII: usize = 12;

#[derive(Default)]
struct ScanMeta {
    saw_nul: bool,
    saw_raw_c0: bool,
    saw_non_ascii: bool,
    first_non_ascii: Option<u64>,
}

fn is_raw_c0(byte: u8) -> bool {
    matches!(
        byte,
        0x01..=0x08 | 0x0B | 0x0C | 0x0E..=0x1A | 0x1C..=0x1F | 0x7F
    )
}

pub(crate) struct LogRead<'a> {
    pub log_path: &'a std::path::Path,
    pub start: u64,
    pub written: u64,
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
    log_path: &std::path::Path,
    start: u64,
    end: u64,
    spec: WindowSpec,
    base_cleaner: &Cleaner,
    first_line: u64,
    max_lines: u64,
) -> std::io::Result<(Window, Cleaner, ScanMeta)> {
    let mut cleaner = base_cleaner.clone();
    let mut builder = WindowBuilder::new(spec, &mut cleaner, first_line, max_lines);
    let mut meta = ScanMeta::default();
    if end > start {
        let mut file = std::fs::File::open(log_path)?;
        file.seek(SeekFrom::Start(start))?;
        let mut offset = start;
        let mut remaining = end - start;
        let mut buffer = vec![0_u8; 64 * 1024];
        while remaining > 0 {
            let want = remaining.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..want])?;
            let slice = &buffer[..want];
            for (i, &byte) in slice.iter().enumerate() {
                if byte == 0x00 {
                    meta.saw_nul = true;
                } else if is_raw_c0(byte) {
                    meta.saw_raw_c0 = true;
                } else if byte >= 0x80 {
                    meta.saw_non_ascii = true;
                    if meta.first_non_ascii.is_none() {
                        meta.first_non_ascii = Some(offset + i as u64);
                    }
                }
            }
            builder.push(slice);
            offset += want as u64;
            remaining -= want as u64;
        }
    }
    Ok((builder.finish(), cleaner, meta))
}

pub(crate) struct CandidateGuess {
    pub encoding: Option<&'static Encoding>,
    pub sample_truncated: bool,
    pub saw_nul: bool,
}

pub(crate) fn detect_candidate(
    log_path: &std::path::Path,
    sample_start: u64,
    sample_end: u64,
    initial_raw_c0: bool,
    buf: &mut [u8],
    cancel: Option<&CancellationToken>,
) -> std::io::Result<CandidateGuess> {
    let empty = || CandidateGuess {
        encoding: None,
        sample_truncated: false,
        saw_nul: false,
    };
    if sample_end <= sample_start || cancel.is_some_and(CancellationToken::is_cancelled) {
        return Ok(empty());
    }
    let mut saw_raw_c0 = initial_raw_c0;
    let mut sample = Vec::with_capacity(
        usize::try_from(sample_end - sample_start)
            .unwrap_or(DETECT_SAMPLE_BYTES)
            .min(DETECT_SAMPLE_BYTES),
    );
    let mut sample_truncated = false;
    let mut saved_len = 0usize;
    let mut line_has_non_ascii = false;
    let mut line_overflowed = false;

    {
        let mut file = std::fs::File::open(log_path)?;
        file.seek(SeekFrom::Start(sample_start))?;
        let mut remaining = sample_end - sample_start;
        'read: while remaining > 0 {
            if cancel.is_some_and(CancellationToken::is_cancelled) {
                return Ok(empty());
            }
            let want = remaining.min(buf.len() as u64) as usize;
            file.read_exact(&mut buf[..want])?;
            for &byte in &buf[..want] {
                if byte == 0x00 {
                    return Ok(CandidateGuess {
                        encoding: None,
                        sample_truncated: false,
                        saw_nul: true,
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
            remaining -= want as u64;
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
        });
    }

    let mut detector = chardetng::EncodingDetector::new();
    detector.feed(&sample, !sample_truncated);
    let (cand, high_confidence) = detector.guess_assess(None, true);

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
        });
    }
    if !cand.is_ascii_compatible() || cand == encoding_rs::UTF_8 {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
        });
    }
    if cand.is_single_byte()
        && (saw_raw_c0 || sample.iter().filter(|&&b| b >= 0x80).count() < MIN_SINGLE_BYTE_NON_ASCII)
    {
        return Ok(CandidateGuess {
            encoding: None,
            sample_truncated,
            saw_nul: false,
        });
    }
    Ok(CandidateGuess {
        encoding: Some(cand),
        sample_truncated,
        saw_nul: false,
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
    let (cand_window, cand_cleaner, cand_meta) = decode_file_range(
        req.log_path,
        req.start,
        end_cand,
        cand_spec,
        req.base_cleaner,
        req.first_line,
        req.max_lines,
    )?;
    if cand_window.is_empty() || cand_window.bad_lines > 0 || cand_meta.saw_nul {
        return Ok(None);
    }
    if cand.is_single_byte() && (cand_meta.saw_raw_c0 || cand_window.has_c1_controls) {
        return Ok(None);
    }
    Ok(Some((cand_window, cand_cleaner, end_cand, cand)))
}

#[allow(clippy::too_many_arguments)]
fn validate_encoding(
    log_path: &std::path::Path,
    start: u64,
    end: u64,
    closed: bool,
    clean: bool,
    base_cleaner: &Cleaner,
    encoding: &'static Encoding,
    strict_candidate: bool,
    buf: &mut [u8],
    cancel: &CancellationToken,
) -> std::io::Result<bool> {
    if cancel.is_cancelled() {
        return Ok(false);
    }
    if end <= start {
        return Ok(!strict_candidate);
    }
    let check_c1 = strict_candidate && encoding.is_single_byte();
    let flush = |decoder: &mut encoding_rs::Decoder,
                 pending: &[u8],
                 last: bool,
                 out_buf: &mut [u8; 4096],
                 line_had_errors: &mut bool,
                 line_decoded_any: &mut bool|
     -> bool {
        let mut input = pending;
        loop {
            let (state, read, written, errors) = decoder.decode_to_utf8(input, out_buf, last);
            *line_had_errors |= errors;
            if written > 0 {
                *line_decoded_any = true;
                if check_c1 {
                    let chunk =
                        std::str::from_utf8(&out_buf[..written]).expect("decoder emits UTF-8");
                    if contains_c1_control(chunk) {
                        return false;
                    }
                }
            }
            input = &input[read..];
            if state == encoding_rs::CoderResult::InputEmpty {
                break;
            }
        }
        true
    };

    let mut cleaner = base_cleaner.clone();
    let mut decoder = encoding.new_decoder_without_bom_handling();
    let mut pending = [0_u8; 1024];
    let mut pending_len = 0usize;
    let mut out_buf = [0_u8; 4096];
    let mut line_had_errors = false;
    let mut line_decoded_any = false;
    let mut decoded_any = false;

    let mut file = std::fs::File::open(log_path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut remaining = end - start;
    while remaining > 0 {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let want = remaining.min(buf.len() as u64) as usize;
        file.read_exact(&mut buf[..want])?;
        for &byte in &buf[..want] {
            if strict_candidate && (byte == 0x00 || (encoding.is_single_byte() && is_raw_c0(byte)))
            {
                return Ok(false);
            }
            let (clear, step) = if clean {
                cleaner.step(byte, false)
            } else {
                (
                    false,
                    if byte == b'\n' {
                        Step::EndLine
                    } else {
                        Step::Append
                    },
                )
            };
            if clear {
                if !flush(
                    &mut decoder,
                    &pending[..pending_len],
                    true,
                    &mut out_buf,
                    &mut line_had_errors,
                    &mut line_decoded_any,
                ) {
                    return Ok(false);
                }
                pending_len = 0;
                line_had_errors = false;
                line_decoded_any = false;
                decoder = encoding.new_decoder_without_bom_handling();
            }
            match step {
                Step::Append => {
                    if pending_len == pending.len() {
                        if !flush(
                            &mut decoder,
                            &pending[..pending_len],
                            false,
                            &mut out_buf,
                            &mut line_had_errors,
                            &mut line_decoded_any,
                        ) {
                            return Ok(false);
                        }
                        pending_len = 0;
                    }
                    pending[pending_len] = byte;
                    pending_len += 1;
                }
                Step::EndLine => {
                    if !flush(
                        &mut decoder,
                        &pending[..pending_len],
                        true,
                        &mut out_buf,
                        &mut line_had_errors,
                        &mut line_decoded_any,
                    ) || line_had_errors
                    {
                        return Ok(false);
                    }
                    pending_len = 0;
                    decoded_any |= line_decoded_any;
                    line_had_errors = false;
                    line_decoded_any = false;
                    decoder = encoding.new_decoder_without_bom_handling();
                }
                Step::Nothing | Step::Control => {}
            }
        }
        remaining -= want as u64;
    }

    if !flush(
        &mut decoder,
        &pending[..pending_len],
        closed,
        &mut out_buf,
        &mut line_had_errors,
        &mut line_decoded_any,
    ) || line_had_errors
    {
        return Ok(false);
    }
    decoded_any |= line_decoded_any;
    Ok(!strict_candidate || decoded_any)
}

pub(crate) struct ScanCursor {
    from: u64,
    base_cursor: u64,
    base_cleaner: Cleaner,
    auto: bool,
    active: &'static Encoding,
    from_prior_sticky: bool,
    meta: ScanMeta,
    non_ascii_bytes: u64,
    last_detect_non_ascii_bytes: Option<u64>,
    last_detect_closed: bool,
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
        let from_prior_sticky = auto && sticky_encoding.is_some_and(|e| e != encoding_rs::UTF_8);
        Self {
            from: base_cursor,
            base_cursor,
            base_cleaner,
            auto,
            active,
            from_prior_sticky,
            meta: ScanMeta::default(),
            non_ascii_bytes: 0,
            last_detect_non_ascii_bytes: None,
            last_detect_closed: false,
            detect_settled: false,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn replay(
    log_path: &std::path::Path,
    written: u64,
    closed: bool,
    matcher: &mut Matcher,
    cursor: &mut ScanCursor,
    target: &'static Encoding,
    buf: &mut [u8],
    cancel: &CancellationToken,
) -> std::io::Result<Option<MatchHit>> {
    cursor.active = target;
    cursor.from = cursor.base_cursor;
    matcher.reset(target, cursor.base_cleaner.clone());
    if written > cursor.from {
        let mut file = std::fs::File::open(log_path)?;
        file.seek(SeekFrom::Start(cursor.from))?;
        while cursor.from < written {
            if cancel.is_cancelled() {
                return Ok(None);
            }
            let want = (written - cursor.from).min(buf.len() as u64) as usize;
            file.read_exact(&mut buf[..want])?;
            cursor.from += want as u64;
            matcher.push(&buf[..want]);
            if matcher.is_saturated() {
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
    Ok(
        if matcher.is_saturated() || (closed && cursor.from >= written) {
            matcher.best()
        } else {
            matcher.flush_partial()
        },
    )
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
            for (i, &byte) in slice.iter().enumerate() {
                if byte == 0x00 {
                    cursor.meta.saw_nul = true;
                } else if is_raw_c0(byte) {
                    cursor.meta.saw_raw_c0 = true;
                } else if byte >= 0x80 {
                    cursor.meta.saw_non_ascii = true;
                    cursor.non_ascii_bytes += 1;
                    if cursor.meta.first_non_ascii.is_none() {
                        cursor.meta.first_non_ascii = Some(offset + i as u64);
                    }
                }
            }
            cursor.from += want as u64;
            if !matcher.is_saturated() {
                matcher.push(slice);
            }
            if matcher.is_saturated() && (!cursor.auto || cursor.detect_settled) {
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
        return Ok(
            if matcher.is_saturated() || (closed && cursor.from >= written) {
                matcher.best()
            } else {
                matcher.flush_partial()
            },
        );
    }

    let mut decode_failed = matcher.had_decode_error();
    if !decode_failed
        && matcher.is_saturated()
        && cursor.non_ascii_bytes > 0
        && !cursor.detect_settled
    {
        let valid = validate_encoding(
            log_path,
            cursor.base_cursor,
            written,
            closed,
            clean,
            &cursor.base_cleaner,
            cursor.active,
            false,
            &mut buf,
            cancel,
        )?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if valid {
            return Ok(matcher.best());
        }
        decode_failed = true;
    }
    if !decode_failed {
        return Ok(
            if matcher.is_saturated() || (closed && cursor.from >= written) {
                matcher.best()
            } else {
                matcher.flush_partial()
            },
        );
    }

    if std::mem::take(&mut cursor.from_prior_sticky) {
        let valid_utf8 = validate_encoding(
            log_path,
            cursor.base_cursor,
            written,
            closed,
            clean,
            &cursor.base_cleaner,
            encoding_rs::UTF_8,
            false,
            &mut buf,
            cancel,
        )?;
        if cancel.is_cancelled() {
            return Ok(None);
        }
        if valid_utf8 {
            return replay(
                log_path,
                written,
                closed,
                matcher,
                cursor,
                encoding_rs::UTF_8,
                &mut buf,
                cancel,
            );
        }
    }

    let has_new_evidence = cursor.active != encoding_rs::UTF_8
        || match cursor.last_detect_non_ascii_bytes {
            None => true,
            Some(prev) => {
                cursor.non_ascii_bytes >= prev.saturating_mul(2)
                    || (closed && !cursor.last_detect_closed)
            }
        };
    if !cursor.detect_settled && has_new_evidence {
        cursor.last_detect_non_ascii_bytes = Some(cursor.non_ascii_bytes);
        cursor.last_detect_closed = closed;
        if cursor.meta.saw_nul {
            cursor.detect_settled = true;
        } else {
            let guess = detect_candidate(
                log_path,
                cursor.meta.first_non_ascii.unwrap_or(cursor.base_cursor),
                written,
                cursor.meta.saw_raw_c0,
                &mut buf,
                Some(cancel),
            )?;
            if cancel.is_cancelled() {
                return Ok(None);
            }
            if guess.saw_nul {
                cursor.detect_settled = true;
            } else if let Some(cand) = guess.encoding {
                let valid = if cand == cursor.active {
                    false
                } else {
                    validate_encoding(
                        log_path,
                        cursor.base_cursor,
                        written,
                        closed,
                        clean,
                        &cursor.base_cleaner,
                        cand,
                        true,
                        &mut buf,
                        cancel,
                    )?
                };
                if cancel.is_cancelled() {
                    return Ok(None);
                }
                if valid {
                    return replay(
                        log_path, written, closed, matcher, cursor, cand, &mut buf, cancel,
                    );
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
        return replay(
            log_path,
            written,
            closed,
            matcher,
            cursor,
            encoding_rs::UTF_8,
            &mut buf,
            cancel,
        );
    }
    if cancel.is_cancelled() {
        return Ok(None);
    }
    Ok(
        if matcher.is_saturated() || (closed && cursor.from >= written) {
            matcher.best()
        } else {
            matcher.flush_partial()
        },
    )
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
        let (window, cleaner, _) = decode_file_range(
            req.log_path,
            req.start,
            end,
            spec,
            req.base_cleaner,
            req.first_line,
            req.max_lines,
        )?;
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
        let (mut sticky_window, sticky_cleaner, meta) = decode_file_range(
            req.log_path,
            req.start,
            end_sticky,
            spec,
            req.base_cleaner,
            req.first_line,
            req.max_lines,
        )?;
        if sticky_window.bad_lines == 0 {
            sticky_window.auto_detected = !sticky_window.is_empty() && meta.saw_non_ascii;
            return Ok(AutoReadOutcome {
                window: sticky_window,
                cleaner: sticky_cleaner,
                end: end_sticky,
                detected_encoding: Some(sticky),
            });
        }
        spec.encoding = encoding_rs::UTF_8;
        let end_utf8 = end_for(encoding_rs::UTF_8)?;
        let (utf8_window, utf8_cleaner, utf8_meta) = decode_file_range(
            req.log_path,
            req.start,
            end_utf8,
            spec,
            req.base_cleaner,
            req.first_line,
            req.max_lines,
        )?;
        if utf8_window.bad_lines == 0 {
            return Ok(AutoReadOutcome {
                window: utf8_window,
                cleaner: utf8_cleaner,
                end: end_utf8,
                detected_encoding: None,
            });
        }
        if !utf8_meta.saw_nul
            && let Some((mut cand_window, cand_cleaner, end_cand, cand)) = detect_and_redecode(
                &req,
                utf8_meta.saw_raw_c0,
                utf8_meta.first_non_ascii,
                &end_for,
            )?
        {
            cand_window.auto_detected = true;
            return Ok(AutoReadOutcome {
                window: cand_window,
                cleaner: cand_cleaner,
                end: end_cand,
                detected_encoding: Some(cand),
            });
        }
        return Ok(AutoReadOutcome {
            window: utf8_window,
            cleaner: utf8_cleaner,
            end: end_utf8,
            detected_encoding: None,
        });
    }

    spec.encoding = encoding_rs::UTF_8;
    let end_utf8 = end_for(encoding_rs::UTF_8)?;
    let (utf8_window, utf8_cleaner, meta) = decode_file_range(
        req.log_path,
        req.start,
        end_utf8,
        spec,
        req.base_cleaner,
        req.first_line,
        req.max_lines,
    )?;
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
    incomplete_legacy_suffix_reader(file.take(end - from), encoding).map(|held| held as u64)
}
