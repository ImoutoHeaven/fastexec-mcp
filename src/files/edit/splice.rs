//! Line-preserving raw-byte splice for targeted edits in non-UTF-8 encodings.

use crate::files::encoding::{
    EncodeError, Eol, encode_strict_into, extend_leased, split_lines_lockstep,
};
use crate::lease::Lease;
use encoding_rs::Encoding;

pub(super) struct SpliceSpan<'a> {
    pub(super) at: usize,
    pub(super) len: usize,
    pub(super) replacement: &'a str,
}

struct SpliceSink<'a> {
    encoding: &'static Encoding,
    out_bytes: &'a mut Vec<u8>,
    lease: &'a mut Lease,
    retained: &'a mut usize,
    memory_limit: usize,
}

fn release_vec(buf: Vec<u8>, lease: &mut Lease, retained: &mut usize) {
    let cap = buf.capacity();
    drop(buf);
    *retained -= cap;
    lease.shrink_to(*retained);
}

pub(super) fn splice_non_utf8_lines(
    raw: &[u8],
    decoded: &str,
    spans: &[SpliceSpan<'_>],
    encoding: &'static Encoding,
    lease: &mut Lease,
    retained: &mut usize,
    memory_limit: usize,
) -> Result<Option<Vec<u8>>, EncodeError> {
    if spans.is_empty() {
        return Ok(None);
    }

    let mut out_bytes = Vec::new();
    let res = {
        let mut sink = SpliceSink {
            encoding,
            out_bytes: &mut out_bytes,
            lease,
            retained,
            memory_limit,
        };
        splice_into(raw, decoded, spans, &mut sink)
    };
    match res {
        Ok(()) if out_bytes != raw => Ok(Some(out_bytes)),
        Ok(()) => {
            release_vec(out_bytes, lease, retained);
            Ok(None)
        }
        Err(err) => {
            release_vec(out_bytes, lease, retained);
            Err(err)
        }
    }
}

fn splice_into(
    raw: &[u8],
    decoded: &str,
    spans: &[SpliceSpan<'_>],
    sink: &mut SpliceSink<'_>,
) -> Result<(), EncodeError> {
    let mut lines = split_lines_lockstep(raw, decoded);
    let mut span_idx = 0usize;

    while let Some(first_line) = lines.next() {
        debug_assert_eq!(
            first_line.sep.map_or(0, Eol::len),
            first_line.raw_full_end - first_line.raw_end
        );
        debug_assert_eq!(
            first_line.utf8_full_end - first_line.utf8_end,
            first_line.raw_full_end - first_line.raw_end
        );

        if span_idx < spans.len() && spans[span_idx].at < first_line.utf8_full_end {
            let group_raw_start = first_line.raw_start;
            let mut group_raw_full_end = first_line.raw_full_end;
            let group_utf8_start = first_line.utf8_start;
            let mut group_utf8_full_end = first_line.utf8_full_end;
            let group_span_start = span_idx;

            while span_idx < spans.len() && spans[span_idx].at < group_utf8_full_end {
                let span_end = spans[span_idx].at + spans[span_idx].len;
                span_idx += 1;
                while span_end > group_utf8_full_end {
                    let next_line = lines
                        .next()
                        .expect("span end within decoded bounds must lie in a line");
                    group_raw_full_end = next_line.raw_full_end;
                    group_utf8_full_end = next_line.utf8_full_end;
                }
            }

            splice_touched_group(
                &raw[group_raw_start..group_raw_full_end],
                &decoded[group_utf8_start..group_utf8_full_end],
                group_utf8_start,
                &spans[group_span_start..span_idx],
                sink,
            )?;
        } else {
            extend_leased(
                sink.out_bytes,
                &raw[first_line.raw_start..first_line.raw_full_end],
                sink.lease,
                sink.retained,
                sink.memory_limit,
            )?;
        }
    }

    Ok(())
}

fn splice_touched_group(
    raw_group: &[u8],
    decoded_group: &str,
    group_utf8_start: usize,
    group_spans: &[SpliceSpan<'_>],
    sink: &mut SpliceSink<'_>,
) -> Result<(), EncodeError> {
    let mut touched_len = decoded_group.len();
    for span in group_spans {
        touched_len = touched_len
            .checked_sub(span.len)
            .and_then(|n| n.checked_add(span.replacement.len()))
            .ok_or(EncodeError::Overload(sink.memory_limit))?;
    }

    let peak = sink
        .retained
        .checked_add(touched_len)
        .ok_or(EncodeError::Overload(sink.memory_limit))?;
    if !sink.lease.try_resize(peak) {
        return Err(EncodeError::Overload(sink.memory_limit));
    }
    let mut touched_utf8 = String::new();
    if touched_utf8.try_reserve_exact(touched_len).is_err() {
        sink.lease.shrink_to(*sink.retained);
        return Err(EncodeError::Overload(sink.memory_limit));
    }
    let touched_cap = touched_utf8.capacity();
    let Some(with_touched) = sink.retained.checked_add(touched_cap) else {
        drop(touched_utf8);
        sink.lease.shrink_to(*sink.retained);
        return Err(EncodeError::Overload(sink.memory_limit));
    };
    if with_touched > sink.lease.bytes() && !sink.lease.try_resize(with_touched) {
        drop(touched_utf8);
        sink.lease.shrink_to(*sink.retained);
        return Err(EncodeError::Overload(sink.memory_limit));
    }
    *sink.retained = with_touched;

    let mut cursor = 0usize;
    for span in group_spans {
        let rel_at = span.at - group_utf8_start;
        touched_utf8.push_str(&decoded_group[cursor..rel_at]);
        touched_utf8.push_str(span.replacement);
        cursor = rel_at + span.len;
    }
    touched_utf8.push_str(&decoded_group[cursor..]);

    let encode_res = if touched_utf8 == decoded_group {
        extend_leased(
            sink.out_bytes,
            raw_group,
            sink.lease,
            sink.retained,
            sink.memory_limit,
        )
    } else {
        encode_strict_into(
            &touched_utf8,
            sink.encoding,
            sink.out_bytes,
            sink.lease,
            sink.retained,
            sink.memory_limit,
        )
    };
    drop(touched_utf8);
    *sink.retained -= touched_cap;
    sink.lease.shrink_to(*sink.retained);
    encode_res
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::BytePool;

    #[test]
    fn splice_non_utf8_lines_releases_retained_and_lease_on_overload() {
        let raw = encoding_rs::GBK.encode("一\n二\n三\n").0.to_vec();
        let decoded = "一\n二\n三\n";
        let spans = [SpliceSpan {
            at: "一\n".len(),
            len: "二".len(),
            replacement: &"甲".repeat(500),
        }];

        let pool = BytePool::new(512);
        let mut lease = pool.try_acquire(64).unwrap();
        let mut retained = lease.bytes();
        let err = splice_non_utf8_lines(
            &raw,
            decoded,
            &spans,
            encoding_rs::GBK,
            &mut lease,
            &mut retained,
            pool.limit(),
        )
        .unwrap_err();
        assert_eq!(err, EncodeError::Overload(512));
        assert_eq!(retained, 64);
        assert_eq!(lease.bytes(), 64);
        drop(lease);
        assert_eq!(pool.used(), 0);
    }
}
