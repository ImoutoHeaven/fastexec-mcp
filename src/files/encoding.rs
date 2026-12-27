//! Strict ASCII-compatible text encoding resolution, validation, leased codec, and line splitting.

use super::FileError;
use super::path::bounded_path_hint;
use crate::lease::Lease;
use encoding_rs::{DecoderResult, EncoderResult, Encoding};

pub(super) fn resolve_text_encoding(label: Option<&str>) -> Result<&'static Encoding, FileError> {
    let Some(raw) = label else {
        return Ok(encoding_rs::UTF_8);
    };
    let trimmed = raw.trim();
    Encoding::for_label(trimmed.as_bytes())
        .filter(|enc| enc.is_ascii_compatible() && *enc != encoding_rs::X_USER_DEFINED)
        .ok_or_else(|| {
            let bounded = bounded_path_hint(trimmed);
            FileError::Validation(format!(
                "Unknown or unsupported encoding {bounded:?}; use an ASCII-compatible WHATWG label such as \"utf-8\", \"big5\", or \"gbk\" (UTF-16 and x-user-defined are not supported)."
            ))
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DecodeError {
    Malformed(&'static Encoding),
    Overload(usize),
}

impl DecodeError {
    pub(super) fn malformed_message(encoding: &'static Encoding) -> String {
        if encoding == encoding_rs::UTF_8 {
            "the file is not valid UTF-8; pass encoding (e.g. \"gbk\", \"big5\") or edit it with exec".to_owned()
        } else {
            format!(
                "the file is not valid {}; verify the encoding or edit it with exec",
                encoding.name()
            )
        }
    }

    pub(super) fn into_edit_error(self, shown_path: &str) -> FileError {
        match self {
            Self::Malformed(enc) => FileError::Io(format!(
                "Could not edit file: {shown_path}. {}.",
                Self::malformed_message(enc)
            )),
            Self::Overload(limit) => FileError::Overload(format!(
                "Server active memory budget ({limit} bytes) is full while editing the file; nothing was changed."
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EncodeError {
    Unmappable {
        encoding: &'static Encoding,
        ch: char,
    },
    Overload(usize),
}

impl EncodeError {
    pub(super) fn into_write_error(self, shown_path: &str) -> FileError {
        match self {
            Self::Unmappable { encoding, ch } => FileError::Validation(format!(
                "Cannot write {shown_path}: character U+{:04X} is not representable in {}.",
                ch as u32,
                encoding.name()
            )),
            Self::Overload(limit) => FileError::Overload(format!(
                "Server active memory budget ({limit} bytes) is full while encoding file content."
            )),
        }
    }

    pub(super) fn into_edit_error(self, shown_path: &str) -> FileError {
        match self {
            Self::Unmappable { encoding, ch } => FileError::Validation(format!(
                "Cannot edit {shown_path}; nothing was changed: character U+{:04X} is not representable in {}.",
                ch as u32,
                encoding.name()
            )),
            Self::Overload(limit) => FileError::Overload(format!(
                "Server active memory budget ({limit} bytes) is full while editing the file; nothing was changed."
            )),
        }
    }
}

pub(super) fn validate_strict(raw: &[u8], encoding: &'static Encoding) -> Result<(), DecodeError> {
    if encoding == encoding_rs::UTF_8 {
        return simdutf8::basic::from_utf8(raw)
            .map(|_| ())
            .map_err(|_| DecodeError::Malformed(encoding_rs::UTF_8));
    }
    let mut decoder = encoding.new_decoder_without_bom_handling();
    let mut buf = [0u8; 8192];
    let mut offset = 0usize;
    loop {
        let (res, read, _written) =
            decoder.decode_to_utf8_without_replacement(&raw[offset..], &mut buf, true);
        offset += read;
        match res {
            DecoderResult::InputEmpty => return Ok(()),
            DecoderResult::OutputFull => continue,
            DecoderResult::Malformed(_, _) => return Err(DecodeError::Malformed(encoding)),
        }
    }
}

pub(super) fn decode_strict_leased(
    raw: &[u8],
    encoding: &'static Encoding,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<String, DecodeError> {
    let mut bytes = Vec::new();
    let res = decode_into_vec(raw, encoding, &mut bytes, lease, retained, memory_limit);
    match res {
        Ok(()) => {
            lease.shrink_to(*retained);
            Ok(String::from_utf8(bytes).expect("validated UTF-8 bytes"))
        }
        Err(err) => {
            let cap = bytes.capacity();
            drop(bytes);
            *retained -= cap;
            lease.shrink_to(*retained);
            Err(err)
        }
    }
}

fn decode_into_vec(
    raw: &[u8],
    encoding: &'static Encoding,
    out: &mut Vec<u8>,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(), DecodeError> {
    if encoding == encoding_rs::UTF_8 {
        validate_strict(raw, encoding)?;
        return extend_leased(out, raw, lease, retained, memory_limit)
            .map_err(|_| DecodeError::Overload(memory_limit));
    }
    let mut decoder = encoding.new_decoder_without_bom_handling();
    let mut chunk = [0u8; 4096];
    let mut offset = 0usize;
    loop {
        let (res, read, written) =
            decoder.decode_to_utf8_without_replacement(&raw[offset..], &mut chunk, true);
        offset += read;
        if written > 0 {
            extend_leased(out, &chunk[..written], lease, retained, memory_limit)
                .map_err(|_| DecodeError::Overload(memory_limit))?;
        }
        match res {
            DecoderResult::InputEmpty => return Ok(()),
            DecoderResult::OutputFull => continue,
            DecoderResult::Malformed(_, _) => return Err(DecodeError::Malformed(encoding)),
        }
    }
}

pub(super) fn reserve_leased(
    out: &mut Vec<u8>,
    exact_cap: usize,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(), EncodeError> {
    if exact_cap <= out.capacity() {
        return Ok(());
    }
    let old_cap = out.capacity();
    let peak = retained
        .checked_add(exact_cap)
        .ok_or(EncodeError::Overload(memory_limit))?;
    if !lease.try_resize(peak) {
        lease.shrink_to(*retained);
        return Err(EncodeError::Overload(memory_limit));
    }
    let mut replacement = Vec::new();
    if replacement.try_reserve_exact(exact_cap).is_err() {
        drop(replacement);
        lease.shrink_to(*retained);
        return Err(EncodeError::Overload(memory_limit));
    }
    let Some(actual_peak) = retained.checked_add(replacement.capacity()) else {
        drop(replacement);
        lease.shrink_to(*retained);
        return Err(EncodeError::Overload(memory_limit));
    };
    if actual_peak > peak && !lease.try_resize(actual_peak) {
        drop(replacement);
        lease.shrink_to(*retained);
        return Err(EncodeError::Overload(memory_limit));
    }
    replacement.extend_from_slice(out);
    let next_retained = (*retained - old_cap) + replacement.capacity();
    *out = replacement;
    *retained = next_retained;
    lease.shrink_to(*retained);
    Ok(())
}

pub(super) fn extend_leased(
    out: &mut Vec<u8>,
    bytes: &[u8],
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(), EncodeError> {
    if bytes.is_empty() {
        return Ok(());
    }
    let needed = out
        .len()
        .checked_add(bytes.len())
        .ok_or(EncodeError::Overload(memory_limit))?;
    if needed > out.capacity() {
        let old_cap = out.capacity();
        let fits = |cap: usize, lease: &mut Lease, base: usize| -> bool {
            base.checked_add(cap)
                .is_some_and(|peak| lease.try_resize(peak))
        };
        // Retain at least a 12.5% geometric step on non-empty buffers so tight pools
        // never degenerate into O(N^2) byte-by-byte full-buffer copies.
        let min_geometric = if old_cap == 0 {
            needed
        } else {
            old_cap.saturating_add((old_cap / 8).max(64)).max(needed)
        };
        let candidates = [
            old_cap.saturating_mul(2).max(needed),
            old_cap.saturating_add(old_cap / 2).max(needed),
            old_cap.saturating_add(old_cap / 4).max(needed),
            min_geometric,
        ];
        let mut chosen = None;
        let mut prev = usize::MAX;
        for cand in candidates {
            if cand == prev {
                continue;
            }
            prev = cand;
            if fits(cand, lease, *retained) {
                chosen = Some(cand);
                break;
            }
        }
        // Allow exact `needed` only when the append itself is already a >=12.5% jump
        // (or initial allocation), preserving O(N) total copy cost.
        let target_cap = match chosen {
            Some(cap) => cap,
            None if (old_cap == 0 || needed >= old_cap.saturating_add(old_cap / 8))
                && fits(needed, lease, *retained) =>
            {
                needed
            }
            None => {
                lease.shrink_to(*retained);
                return Err(EncodeError::Overload(memory_limit));
            }
        };
        let mut replacement = Vec::new();
        if replacement.try_reserve_exact(target_cap).is_err()
            || !fits(replacement.capacity(), lease, *retained)
        {
            drop(replacement);
            lease.shrink_to(*retained);
            return Err(EncodeError::Overload(memory_limit));
        }
        replacement.extend_from_slice(out);
        let next_retained = (*retained - old_cap) + replacement.capacity();
        *out = replacement;
        *retained = next_retained;
        lease.shrink_to(*retained);
    }
    out.extend_from_slice(bytes);
    Ok(())
}

pub(super) fn encode_strict_into(
    text: &str,
    encoding: &'static Encoding,
    out: &mut Vec<u8>,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<(), EncodeError> {
    if encoding == encoding_rs::UTF_8 {
        return extend_leased(out, text.as_bytes(), lease, retained, memory_limit);
    }
    let mut encoder = encoding.new_encoder();
    let mut buf = [0u8; 4096];
    let mut offset = 0usize;
    loop {
        let (res, read, written) =
            encoder.encode_from_utf8_without_replacement(&text[offset..], &mut buf, true);
        offset += read;
        if written > 0 {
            extend_leased(out, &buf[..written], lease, retained, memory_limit)?;
        }
        match res {
            EncoderResult::InputEmpty => return Ok(()),
            EncoderResult::OutputFull => continue,
            EncoderResult::Unmappable(ch) => {
                return Err(EncodeError::Unmappable { encoding, ch });
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Eol {
    Lf,
    CrLf,
    Cr,
}

impl Eol {
    pub(super) fn len(self) -> usize {
        match self {
            Self::Lf | Self::Cr => 1,
            Self::CrLf => 2,
        }
    }

    pub(super) fn as_bytes(self) -> &'static [u8] {
        match self {
            Self::Lf => b"\n",
            Self::CrLf => b"\r\n",
            Self::Cr => b"\r",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LockstepLine {
    pub(super) raw_start: usize,
    pub(super) raw_end: usize,
    pub(super) raw_full_end: usize,
    pub(super) utf8_start: usize,
    pub(super) utf8_end: usize,
    pub(super) utf8_full_end: usize,
    pub(super) sep: Option<Eol>,
}

pub(super) struct LockstepLines<'a> {
    raw: &'a [u8],
    utf8: &'a [u8],
    raw_pos: usize,
    utf8_pos: usize,
}

impl Iterator for LockstepLines<'_> {
    type Item = LockstepLine;

    fn next(&mut self) -> Option<Self::Item> {
        if self.raw_pos >= self.raw.len() || self.utf8_pos >= self.utf8.len() {
            debug_assert_eq!(
                self.raw_pos == self.raw.len(),
                self.utf8_pos == self.utf8.len()
            );
            return None;
        }
        let raw_start = self.raw_pos;
        let utf8_start = self.utf8_pos;
        let raw_rel = self.raw[raw_start..]
            .iter()
            .position(|&b| b == b'\r' || b == b'\n');
        let utf8_rel = self.utf8[utf8_start..]
            .iter()
            .position(|&b| b == b'\r' || b == b'\n');
        let (raw_end, raw_full_end, utf8_end, utf8_full_end, sep) = match (raw_rel, utf8_rel) {
            (Some(r_rel), Some(u_rel)) => {
                let raw_end = raw_start + r_rel;
                let utf8_end = utf8_start + u_rel;
                let sep = if self.raw[raw_end] == b'\r' {
                    if self.raw.get(raw_end + 1) == Some(&b'\n') {
                        Eol::CrLf
                    } else {
                        Eol::Cr
                    }
                } else {
                    Eol::Lf
                };
                let sep_len = sep.len();
                debug_assert_eq!(
                    &self.raw[raw_end..raw_end + sep_len],
                    &self.utf8[utf8_end..utf8_end + sep_len]
                );
                (
                    raw_end,
                    raw_end + sep_len,
                    utf8_end,
                    utf8_end + sep_len,
                    Some(sep),
                )
            }
            _ => {
                debug_assert!(raw_rel.is_none() && utf8_rel.is_none());
                (
                    self.raw.len(),
                    self.raw.len(),
                    self.utf8.len(),
                    self.utf8.len(),
                    None,
                )
            }
        };
        self.raw_pos = raw_full_end;
        self.utf8_pos = utf8_full_end;
        Some(LockstepLine {
            raw_start,
            raw_end,
            raw_full_end,
            utf8_start,
            utf8_end,
            utf8_full_end,
            sep,
        })
    }
}

pub(super) fn split_lines_lockstep<'a>(
    raw_body: &'a [u8],
    utf8_body: &'a str,
) -> LockstepLines<'a> {
    LockstepLines {
        raw: raw_body,
        utf8: utf8_body.as_bytes(),
        raw_pos: 0,
        utf8_pos: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::BytePool;

    #[test]
    fn extend_leased_avoids_quadratic_exact_reallocations_under_tight_pool() {
        // Simulate a tight pool: initial 64 KiB payload fits, 2x (128 KiB) does NOT fit
        // alongside the 64 KiB old buffer (peak 192 KiB > 150 KiB), while 1.25x (80 KiB,
        // peak 144 KiB) fits geometrically, and once even 1.125x cannot fit, tiny appends
        // fail cleanly with Overload rather than copying 64 KiB per byte.
        let pool = BytePool::new(150 * 1024);
        let mut lease = Lease::empty(&pool);
        let mut retained = 0usize;
        let mut out = Vec::new();

        let seed = vec![b'a'; 64 * 1024];
        extend_leased(&mut out, &seed, &mut lease, &mut retained, pool.limit()).unwrap();
        let mut last_ptr = out.as_ptr();
        let mut reallocs = 0usize;
        let mut overloaded = false;

        for _ in 0..40_000 {
            match extend_leased(&mut out, b"\n", &mut lease, &mut retained, pool.limit()) {
                Ok(()) => {
                    if out.as_ptr() != last_ptr {
                        reallocs += 1;
                        last_ptr = out.as_ptr();
                    }
                }
                Err(EncodeError::Overload(_)) => {
                    overloaded = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }

        assert!(
            overloaded,
            "tight pool must terminate with Overload before unbounded copying"
        );
        assert!(
            reallocs <= 8,
            "expected logarithmic geometric reallocations, got {reallocs}"
        );
        drop(out);
        drop(lease);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn reserve_leased_preallocates_exact_add_output_with_zero_reallocs() {
        let pool = BytePool::new(256 * 1024);
        let mut lease = Lease::empty(&pool);
        let mut retained = 0usize;
        let mut out = Vec::new();
        let total = 100 * 1024;
        reserve_leased(&mut out, total, &mut lease, &mut retained, pool.limit()).unwrap();
        let ptr = out.as_ptr();
        for _ in 0..total {
            extend_leased(&mut out, b"x", &mut lease, &mut retained, pool.limit()).unwrap();
        }
        assert_eq!(out.as_ptr(), ptr, "pre-reserved buffer must not reallocate");
        assert_eq!(out.len(), total);
        drop(out);
        drop(lease);
        assert_eq!(pool.used(), 0);
    }
}
