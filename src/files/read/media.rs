use crate::env::LaunchContext;
use crate::files::FileError;
use crate::lease::{BytePool, Lease};
use crate::media::{self, CompressFailure, DetectedMedia, MediaKind};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const MEDIA_READ_CHUNK: usize = 64 * 1024;
pub(crate) const BASE_MEDIA_FRAME_OVERHEAD: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MediaReadMode {
    /// Agent path: read and compress/base64-encode for a ContentBlock.
    InlineBlock,
    /// Program path: sniff and validate only; return a descriptor without loading base64 into JS.
    DescriptorOnly,
}

#[derive(Debug)]
pub enum MediaPayload {
    Inline {
        kind: MediaKind,
        resolved_path: PathBuf,
        mime_type: String,
        encoded_base64: String,
        summary_line: String,
        lease: Lease,
    },
    Descriptor {
        kind: MediaKind,
        path: String,
        mime_type: String,
        bytes: Option<u64>,
        source_bytes: Option<u64>,
        attachable: bool,
        note: Option<String>,
    },
}

pub(crate) enum MediaStart<'a> {
    Prefix(&'a [u8]),
    Rewind,
}

pub(crate) enum MediaBytes {
    Loaded { bytes: Vec<u8>, lease: Lease },
    Oversized { exact_source_bytes: Option<u64> },
}

#[derive(Debug)]
pub(crate) enum MediaReadError {
    Io(io::Error),
    Cancelled,
    Overload,
}

pub(crate) fn media_frame_overhead(path_len: usize) -> usize {
    BASE_MEDIA_FRAME_OVERHEAD.saturating_add(path_len.saturating_mul(10))
}

pub(crate) fn peak_media_lease(
    raw_len: usize,
    raw_capacity: usize,
    frame_overhead: Option<usize>,
) -> Option<usize> {
    if let Some(overhead) = frame_overhead {
        let b64 = raw_len.checked_add(2)?.checked_div(3)?.checked_mul(4)?;
        let read_peak = raw_capacity.checked_add(b64)?;
        let outbound_peak = b64.checked_mul(2)?.checked_add(overhead)?;
        Some(read_peak.max(outbound_peak))
    } else {
        Some(raw_capacity)
    }
}

/// Reads a regular file from byte 0 (either reusing an already-read prefix or rewinding via
/// `seek(0)`), bounded to `max_media_bytes + 1` total bytes so growth past the limit is detected
/// without loading the rest of the file.
pub(crate) fn read_media_from_zero(
    reader: &mut (impl Read + Seek),
    initial_len: u64,
    start: MediaStart<'_>,
    max_media_bytes: u64,
    pool: &Arc<BytePool>,
    frame_overhead: Option<usize>,
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> Result<MediaBytes, MediaReadError> {
    if initial_len > max_media_bytes {
        return Ok(MediaBytes::Oversized {
            exact_source_bytes: Some(initial_len),
        });
    }
    let max = usize::try_from(max_media_bytes).unwrap_or(usize::MAX - 1);
    let prefix_len = match start {
        MediaStart::Prefix(prefix) => prefix.len(),
        MediaStart::Rewind => 0,
    };
    if prefix_len > max {
        return Ok(MediaBytes::Oversized {
            exact_source_bytes: None,
        });
    }
    let expected = (initial_len as usize).max(prefix_len);
    let chunk_len = MEDIA_READ_CHUNK.min(max + 1);
    let initial_peak = peak_media_lease(expected, expected, frame_overhead)
        .and_then(|peak| peak.checked_add(chunk_len))
        .ok_or(MediaReadError::Overload)?;
    let mut lease = pool
        .try_acquire(initial_peak)
        .ok_or(MediaReadError::Overload)?;
    let mut raw = Vec::with_capacity(expected);
    let mut remaining = match start {
        MediaStart::Prefix(prefix) => {
            raw.extend_from_slice(prefix);
            (max + 1) - prefix.len()
        }
        MediaStart::Rewind => {
            if let Err(err) = reader.seek(SeekFrom::Start(0)) {
                drop(raw);
                drop(lease);
                return Err(MediaReadError::Io(err));
            }
            max + 1
        }
    };
    let mut chunk = vec![0_u8; chunk_len];
    while remaining > 0 {
        if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            drop(chunk);
            drop(raw);
            drop(lease);
            return Err(MediaReadError::Cancelled);
        }
        let want = remaining.min(chunk.len());
        let read = match reader.read(&mut chunk[..want]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => {
                drop(chunk);
                drop(raw);
                drop(lease);
                return Err(MediaReadError::Io(err));
            }
        };
        let next_len = raw.len() + read;
        if next_len > max {
            drop(chunk);
            drop(raw);
            drop(lease);
            return Ok(MediaBytes::Oversized {
                exact_source_bytes: None,
            });
        }
        if next_len > raw.capacity() {
            let preferred = raw.capacity().saturating_mul(2).max(next_len).min(max);
            let mut admitted = None;
            for capacity in [preferred, next_len] {
                let needed = peak_media_lease(next_len, capacity, frame_overhead)
                    .map(|peak| peak.max(raw.capacity().saturating_add(capacity)))
                    .and_then(|peak| peak.checked_add(chunk.capacity()));
                if needed.is_some_and(|peak| lease.try_resize(peak)) {
                    admitted = Some(capacity);
                    break;
                }
            }
            let Some(capacity) = admitted else {
                drop(chunk);
                drop(raw);
                drop(lease);
                return Err(MediaReadError::Overload);
            };
            // Both allocations remain charged during replacement.
            let mut replacement = Vec::with_capacity(capacity);
            replacement.extend_from_slice(&raw);
            raw = replacement;
        } else {
            let needed = peak_media_lease(next_len, raw.capacity(), frame_overhead)
                .and_then(|peak| peak.checked_add(chunk.capacity()));
            if !needed.is_some_and(|peak| lease.try_resize(peak)) {
                drop(chunk);
                drop(raw);
                drop(lease);
                return Err(MediaReadError::Overload);
            }
        }
        raw.extend_from_slice(&chunk[..read]);
        remaining -= read;
    }
    drop(chunk);
    let final_peak =
        peak_media_lease(raw.len(), raw.capacity(), frame_overhead).unwrap_or(lease.bytes());
    lease.shrink_to(final_peak);
    Ok(MediaBytes::Loaded { bytes: raw, lease })
}

pub(super) fn action_hint(transfer: bool) -> &'static str {
    if transfer {
        " Inspect it with exec or download it with transfer."
    } else {
        " Inspect it with exec."
    }
}

fn oversized_descriptor(
    detected: DetectedMedia,
    shown_path: String,
    source_bytes: Option<u64>,
    max_media_bytes: u64,
    transfer: bool,
) -> MediaPayload {
    let DetectedMedia { kind, mime } = detected;
    let hint = action_hint(transfer);
    let note = match source_bytes {
        Some(size) => format!(
            "Cannot attach {} file {shown_path} [{mime}]: its size ({size} bytes) exceeds FASTEXEC_MAX_MEDIA_BYTES ({max_media_bytes} bytes).{hint}",
            kind.as_str()
        ),
        None => format!(
            "Cannot attach {} file {shown_path} [{mime}]: it exceeded FASTEXEC_MAX_MEDIA_BYTES ({max_media_bytes} bytes). Its exact size could not be confirmed.{hint}",
            kind.as_str()
        ),
    };
    MediaPayload::Descriptor {
        kind,
        path: shown_path,
        mime_type: mime.to_owned(),
        bytes: None,
        source_bytes,
        attachable: false,
        note: Some(note),
    }
}

pub(super) struct SniffedMedia<'a> {
    pub(super) file: &'a mut File,
    pub(super) initial_len: u64,
    pub(super) prefix: &'a [u8],
    pub(super) resolved: &'a Path,
    pub(super) shown_path: String,
    pub(super) detected: DetectedMedia,
}

pub(super) struct MediaReadCtx<'a> {
    pub(super) launch: &'a LaunchContext,
    pub(super) transfer: bool,
    pub(super) media_mode: MediaReadMode,
    pub(super) cancel: Option<&'a tokio_util::sync::CancellationToken>,
}

pub(super) fn read_media_core(
    media: SniffedMedia<'_>,
    ctx: MediaReadCtx<'_>,
) -> Result<MediaPayload, FileError> {
    let SniffedMedia {
        file,
        initial_len,
        prefix,
        resolved,
        shown_path,
        detected,
    } = media;
    let MediaReadCtx {
        launch,
        transfer,
        media_mode,
        cancel,
    } = ctx;
    let max_media_bytes = launch.max_media_bytes().map_err(FileError::Validation)?;
    let compress = launch.image_compress().map_err(FileError::Validation)?;
    if media_mode == MediaReadMode::DescriptorOnly {
        if initial_len > max_media_bytes {
            let exact = file
                .metadata()
                .ok()
                .map(|m| m.len())
                .filter(|&len| len == initial_len);
            return Ok(oversized_descriptor(
                detected,
                shown_path,
                exact,
                max_media_bytes,
                transfer,
            ));
        }
        return Ok(MediaPayload::Descriptor {
            kind: detected.kind,
            path: shown_path,
            mime_type: detected.mime.to_owned(),
            bytes: Some(initial_len),
            source_bytes: None,
            attachable: true,
            note: None,
        });
    }

    let frame_overhead = media_frame_overhead(shown_path.len().max(resolved.as_os_str().len()));
    let loaded = match read_media_from_zero(
        file,
        initial_len,
        MediaStart::Prefix(prefix),
        max_media_bytes,
        launch.memory(),
        Some(frame_overhead),
        cancel,
    ) {
        Ok(MediaBytes::Loaded { bytes, lease }) => (bytes, lease),
        Ok(MediaBytes::Oversized { exact_source_bytes }) => {
            let exact = exact_source_bytes
                .filter(|&len| file.metadata().ok().map(|m| m.len()) == Some(len));
            return Ok(oversized_descriptor(
                detected,
                shown_path,
                exact,
                max_media_bytes,
                transfer,
            ));
        }
        Err(MediaReadError::Io(error)) => {
            return Err(FileError::Io(format!("Cannot read {shown_path}: {error}.")));
        }
        Err(MediaReadError::Cancelled) => {
            return Err(FileError::Cancelled("Cancelled while reading file.".into()));
        }
        Err(MediaReadError::Overload) => {
            return Err(FileError::Overload(format!(
                "Cannot read {shown_path}: server active memory budget ({} bytes) is full; retry once in-flight transfers complete.",
                launch.memory().limit()
            )));
        }
    };

    let (raw, mut lease) = loaded;
    if compress
        && detected.kind == MediaKind::Image
        && media::is_compressible_image(detected.mime, &raw)
    {
        let source_len = raw.len() as u64;
        match media::compress_image(raw, detected.mime, &mut lease) {
            Ok(compressed) => {
                let sent_bytes = compressed.bytes.len() as u64;
                let b64_len = compressed.bytes.len().div_ceil(3) * 4;
                let outbound_peak = b64_len.saturating_mul(2).saturating_add(frame_overhead);
                let needed = compressed
                    .bytes
                    .capacity()
                    .saturating_add(b64_len)
                    .max(outbound_peak);
                if needed > lease.bytes() && !lease.try_resize(needed) {
                    drop(compressed);
                    drop(lease);
                    return Err(FileError::Overload(format!(
                        "Cannot read {shown_path}: server active memory budget ({} bytes) is full; retry once in-flight transfers complete.",
                        launch.memory().limit()
                    )));
                }
                let encoded = media::encode_base64(&compressed.bytes);
                drop(compressed.bytes);
                lease.shrink_to(outbound_peak);
                let mut summary_line =
                    format!("Read image file [{}] ({sent_bytes} B)", compressed.mime);
                for hint in &compressed.hints {
                    summary_line.push('\n');
                    summary_line.push_str(hint);
                }
                return Ok(MediaPayload::Inline {
                    kind: MediaKind::Image,
                    resolved_path: resolved.to_path_buf(),
                    mime_type: compressed.mime,
                    encoded_base64: encoded,
                    summary_line,
                    lease,
                });
            }
            Err(CompressFailure::Overload) => {
                drop(lease);
                return Err(FileError::Overload(format!(
                    "Cannot read {shown_path}: server active memory budget ({} bytes) is full; retry once in-flight transfers complete.",
                    launch.memory().limit()
                )));
            }
            Err(CompressFailure::Rejected(reason)) => {
                drop(lease);
                let hint = action_hint(transfer);
                let note = format!(
                    "Cannot attach image file {shown_path} [{}] ({source_len} bytes): {reason}{hint}",
                    detected.mime
                );
                return Ok(MediaPayload::Descriptor {
                    kind: MediaKind::Image,
                    path: shown_path,
                    mime_type: detected.mime.to_owned(),
                    bytes: None,
                    source_bytes: Some(source_len),
                    attachable: false,
                    note: Some(note),
                });
            }
        }
    }

    let sent_bytes = raw.len() as u64;
    let encoded = media::encode_base64(&raw);
    drop(raw);
    let outbound_peak = encoded
        .len()
        .saturating_mul(2)
        .saturating_add(frame_overhead);
    lease.shrink_to(outbound_peak);
    let summary_line = format!(
        "Read {} file [{}] ({sent_bytes} B)",
        detected.kind.as_str(),
        detected.mime
    );
    Ok(MediaPayload::Inline {
        kind: detected.kind,
        resolved_path: resolved.to_path_buf(),
        mime_type: detected.mime.to_owned(),
        encoded_base64: encoded,
        summary_line,
        lease,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::tests::Scratch;

    #[test]
    fn oversized_media_that_shrank_before_recheck_reports_unconfirmed_size() {
        let scratch = Scratch::new("media-shrink");
        let prefix = b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR";
        let path = scratch.file("shrinking.png", prefix);
        let launch = LaunchContext::new(
            path.parent().unwrap().to_path_buf(),
            vec![(crate::env::MAX_MEDIA_BYTES.into(), "1048576".into())],
        );
        let mut file = File::options().read(true).write(true).open(&path).unwrap();
        file.set_len(1_048_577).unwrap();
        let initial_len = file.metadata().unwrap().len();
        file.set_len(prefix.len() as u64).unwrap();

        for media_mode in [MediaReadMode::DescriptorOnly, MediaReadMode::InlineBlock] {
            let payload = read_media_core(
                SniffedMedia {
                    file: &mut file,
                    initial_len,
                    prefix,
                    resolved: &path,
                    shown_path: "shrinking.png".into(),
                    detected: media::detect_path(prefix, Some(&path)).unwrap(),
                },
                MediaReadCtx {
                    launch: &launch,
                    transfer: false,
                    media_mode,
                    cancel: None,
                },
            )
            .unwrap();
            let MediaPayload::Descriptor {
                kind: MediaKind::Image,
                path,
                mime_type,
                bytes: None,
                source_bytes: None,
                attachable: false,
                note: Some(note),
            } = payload
            else {
                panic!("{media_mode:?}: unexpected payload {payload:?}");
            };
            assert_eq!(path, "shrinking.png");
            assert_eq!(mime_type, "image/png");
            assert_eq!(
                note,
                "Cannot attach image file shrinking.png [image/png]: it exceeded FASTEXEC_MAX_MEDIA_BYTES (1048576 bytes). Its exact size could not be confirmed. Inspect it with exec.",
                "{media_mode:?}"
            );
        }
    }
}
