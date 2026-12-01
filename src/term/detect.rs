//! Automatic output encoding detection and bounded log window re-decoding.

use super::output::{Cleaner, Window, WindowBuilder, WindowSpec, incomplete_legacy_suffix_reader};
use encoding_rs::Encoding;
use std::io::{Read, Seek, SeekFrom};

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

fn detect_and_redecode(
    req: &LogRead<'_>,
    initial_raw_c0: bool,
    first_non_ascii: Option<u64>,
    end_for: &impl Fn(&'static Encoding) -> std::io::Result<u64>,
) -> std::io::Result<Option<(Window, Cleaner, u64, &'static Encoding)>> {
    let sample_start = first_non_ascii.unwrap_or(req.start);
    let sample_end = req.until.map_or(req.written, |u| req.written.min(u));
    if sample_end <= sample_start {
        return Ok(None);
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
        let mut file = std::fs::File::open(req.log_path)?;
        file.seek(SeekFrom::Start(sample_start))?;
        let mut remaining = sample_end - sample_start;
        let mut buffer = vec![0_u8; 64 * 1024];
        'read: while remaining > 0 {
            let want = remaining.min(buffer.len() as u64) as usize;
            file.read_exact(&mut buffer[..want])?;
            for &byte in &buffer[..want] {
                if byte == 0x00 {
                    return Ok(None);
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
        return Ok(None);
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
        return Ok(None);
    }
    if !cand.is_ascii_compatible() || cand == encoding_rs::UTF_8 {
        return Ok(None);
    }
    if cand.is_single_byte()
        && (saw_raw_c0 || sample.iter().filter(|&&b| b >= 0x80).count() < MIN_SINGLE_BYTE_NON_ASCII)
    {
        return Ok(None);
    }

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
