mod media;

#[cfg(test)]
pub(super) use media::BASE_MEDIA_FRAME_OVERHEAD;
pub(crate) use media::{MediaBytes, MediaReadError, MediaStart, read_media_from_zero};
pub use media::{MediaPayload, MediaReadMode};

use self::media::{MediaReadCtx, SniffedMedia, action_hint, read_media_core};
use super::path::{display_path, open_regular, resolve, with_path_workspace};
use super::{FileError, ReadRequest};
use crate::env::LaunchContext;
use crate::lease::{BytePool, Lease};
use crate::term::detect::{
    CandidateGuess, detect_candidate_from_reader, is_raw_c0, parse_ascii_compatible_encoding,
};
use crate::term::output::contains_c1_control;
use encoding_rs::{CoderResult, DecoderResult, Encoding};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::sync::Arc;

pub(super) const MAX_LINES: u64 = 2000;
/// The most bytes a direct result shows.
pub(super) const MAX_BYTES: u64 = 50 * 1024;
/// The most bytes a nested codemode read shows.
pub(super) const NESTED_MAX_BYTES: u64 = 4 << 20;
/// How much of a file is sniffed before deciding whether it is media or text.
pub(super) const SNIFF: usize = crate::media::SNIFF;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadPolicy {
    pub max_lines: u64,
    pub max_bytes: u64,
    pub media_mode: MediaReadMode,
    /// When true and both `offset` and `limit` are omitted, read the entire file strictly
    /// (erroring if > max_bytes or invalid for the encoding instead of truncating or lossy-replacing).
    pub strict_whole_file: bool,
    /// When true and `encoding` is omitted, auto-detect legacy encodings when UTF-8 decoding
    /// hits invalid bytes in shown lines.
    pub auto_decode: bool,
}

impl ReadPolicy {
    pub const AGENT: Self = Self {
        max_lines: MAX_LINES,
        max_bytes: MAX_BYTES,
        media_mode: MediaReadMode::InlineBlock,
        strict_whole_file: false,
        auto_decode: true,
    };

    pub const PROGRAM: Self = Self {
        max_lines: u64::MAX,
        max_bytes: NESTED_MAX_BYTES,
        media_mode: MediaReadMode::DescriptorOnly,
        strict_whole_file: true,
        auto_decode: false,
    };

    /// How much of one line is kept while it is read: a line that fits whole, and one byte more,
    /// so a longer line is known not to fit.
    const fn keep(self) -> usize {
        self.max_bytes as usize + 1
    }
}

#[derive(Debug)]
pub struct TextSlice {
    pub path: String,
    /// Raw file lines without line-number prefixes or notices.
    pub text: String,
    pub start_line: u64,
    pub end_line: Option<u64>,
    pub shown_lines: u64,
    pub total_lines: u64,
    pub truncated: bool,
    pub next_offset: Option<u64>,
    pub line_too_long: bool,
    pub lossy: bool,
    pub encoding: &'static Encoding,
    pub auto_detected: bool,
    pub first_line_bytes: u64,
    pub stopped_on_bytes: bool,
    pub max_bytes: u64,
    pub budget_truncated: bool,
    pub lease: Lease,
}

#[derive(Debug)]
pub enum FileReadData {
    Text(TextSlice),
    Media(MediaPayload),
}

/// Reads one file according to `policy`, returning pure domain data without MCP or JSON wrappers.
pub async fn read_core(
    request: ReadRequest,
    launch: Arc<LaunchContext>,
    transfer: bool,
    policy: ReadPolicy,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    cancel: Option<tokio_util::sync::CancellationToken>,
    input_owner: crate::lease::Owner,
) -> crate::lease::Owned<Result<FileReadData, FileError>> {
    let input = crate::lease::Owned::new(request, input_owner);
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        input
            .flat_map(|request| read_blocking(&request, &launch, transfer, policy, cancel.as_ref()))
    })
    .await
    {
        Ok(outcome) => outcome,
        Err(error) => crate::lease::Owned::new(
            Err(FileError::Io(format!(
                "the file operation did not finish: {error}"
            ))),
            Default::default(),
        ),
    }
}

pub(super) const TEXT_BLOCK: usize = 8 * 1024;
pub(super) const TEXT_FIXED_WORKSPACE: usize = 512 * 1024;
const AUTO_DETECT_FALLBACK_BYTES: u64 = 256 * 1024;

pub(super) struct TextWorkspace {
    base: usize,
    pinned: usize,
    limit: usize,
    lease: Lease,
}

impl TextWorkspace {
    #[cfg(test)]
    pub(super) fn new(pool: &Arc<BytePool>, path_bytes: usize) -> Result<Self, FileError> {
        Self::with_base(
            pool,
            TEXT_FIXED_WORKSPACE.saturating_add(path_bytes.saturating_mul(32)),
        )
    }

    fn after_path(pool: &Arc<BytePool>) -> Result<Self, FileError> {
        // The path owner already accounts for the sniff buffer and path copies.
        Self::with_base(pool, TEXT_FIXED_WORKSPACE.saturating_sub(SNIFF))
    }

    fn with_base(pool: &Arc<BytePool>, base: usize) -> Result<Self, FileError> {
        // 512 KiB covers sniffing, the 4 KiB decode buffer, 8 KiB detect read buffer,
        // 32 KiB chardetng sample buffer, the 64 KiB whole-file chunk, and notices.
        let mut workspace = Self {
            base,
            pinned: 0,
            limit: pool.limit(),
            lease: Lease::empty(pool),
        };
        workspace.reserve(0)?;
        Ok(workspace)
    }

    fn set_pinned(&mut self, pinned: usize) {
        self.pinned = pinned;
    }

    fn reserve(&mut self, retained: usize) -> Result<(), FileError> {
        // Growing source lines, output windows, and response copies coexist.
        // Charge before each growth; retain the largest admitted peak.
        let target = self
            .base
            .saturating_add(self.pinned.saturating_add(retained).saturating_mul(16));
        if target > self.lease.bytes() && !self.lease.try_resize(target) {
            return Err(FileError::Overload(format!(
                "Server active memory budget ({} bytes) is full while reading file text; retry once in-flight transfers complete.",
                self.limit
            )));
        }
        Ok(())
    }
}

pub(super) fn count_lines_streaming(
    file: &mut (impl Read + Seek),
    shown_path: &str,
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> Result<u64, FileError> {
    file.seek(SeekFrom::Start(0))
        .map_err(|error| FileError::Io(format!("Cannot read {shown_path}: {error}.")))?;
    let mut buffer = vec![0_u8; 64 * 1024];
    let mut newlines = 0_u64;
    let mut total_bytes = 0_u64;
    let mut last_byte = b'\n';
    loop {
        if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            return Err(FileError::Cancelled("Cancelled while reading file.".into()));
        }
        let read = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(FileError::Io(format!("Cannot read {shown_path}: {error}."))),
        };
        let chunk = &buffer[..read];
        newlines += bytecount_lf(chunk);
        total_bytes += read as u64;
        last_byte = chunk[read - 1];
    }
    Ok(newlines + u64::from(total_bytes > 0 && last_byte != b'\n'))
}

fn bytecount_lf(bytes: &[u8]) -> u64 {
    bytes.iter().filter(|&&b| b == b'\n').count() as u64
}

pub(crate) fn read_blocking(
    request: &ReadRequest,
    launch: &LaunchContext,
    transfer: bool,
    policy: ReadPolicy,
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> crate::lease::Owned<Result<FileReadData, FileError>> {
    match with_path_workspace(&request.path, launch, SNIFF, |path_lease| {
        read_blocking_reserved(request, launch, transfer, policy, cancel, path_lease)
    }) {
        Ok(read) => read,
        Err(message) => {
            crate::lease::Owned::new(Err(FileError::Overload(message)), Default::default())
        }
    }
}

fn read_blocking_reserved(
    request: &ReadRequest,
    launch: &LaunchContext,
    transfer: bool,
    policy: ReadPolicy,
    cancel: Option<&tokio_util::sync::CancellationToken>,
    path_lease: &mut Lease,
) -> Result<FileReadData, FileError> {
    if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
        return Err(FileError::Cancelled("Cancelled while reading file.".into()));
    }
    if request.offset == Some(0) {
        return Err(FileError::Validation(
            "offset must be non-zero (1-indexed from start, or negative from end).".into(),
        ));
    }
    if request.limit == Some(0) {
        return Err(FileError::Validation("limit must be at least 1.".into()));
    }
    let explicit_encoding = request
        .encoding
        .as_deref()
        .map(parse_ascii_compatible_encoding)
        .transpose()
        .map_err(FileError::Validation)?;
    let mut workspace;
    let resolved = resolve(&request.path, launch).map_err(FileError::Validation)?;
    let shown_path = display_path(&resolved);
    let (mut file, metadata) = open_regular(&resolved).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            FileError::NotFound(format!("Cannot read {shown_path}: {error}."))
        } else if error.kind() == io::ErrorKind::IsADirectory {
            FileError::Io(format!(
                "Cannot read {shown_path}: {error}; list it with exec."
            ))
        } else {
            FileError::Io(format!("Cannot read {shown_path}: {error}."))
        }
    })?;
    let mut sniff = vec![0u8; SNIFF];
    let sniffed = read_upto(&mut file, &mut sniff)
        .map_err(|error| FileError::Io(format!("Cannot read {shown_path}: {error}.")))?;
    let detected = crate::media::detect_file(&mut file, &sniff[..sniffed], Some(&resolved))
        .map_err(|error| FileError::Io(format!("Cannot read {shown_path}: {error}.")))?;
    if let Some(detected) = detected {
        // Invalid media configuration may be echoed in a diagnostic. Reserve its
        // borrowed native text before the validator formats that error.
        let config_bytes = [crate::env::IMAGE_COMPRESS, crate::env::MAX_MEDIA_BYTES]
            .iter()
            .filter_map(|name| launch.var(name))
            .map(|value| value.as_encoded_bytes().len())
            .fold(0, usize::saturating_add);
        if !path_lease.try_grow(config_bytes.saturating_mul(16)) {
            return Err(FileError::Overload(
                "Server active memory budget is full while preparing media configuration diagnostics."
                    .into(),
            ));
        }
        return read_media_core(
            SniffedMedia {
                file: &mut file,
                initial_len: metadata.len(),
                prefix: &sniff[..sniffed],
                resolved: &resolved,
                shown_path,
                detected,
            },
            MediaReadCtx {
                launch,
                transfer,
                media_mode: policy.media_mode,
                cancel,
            },
        )
        .map(FileReadData::Media);
    }
    if sniff[..sniffed].contains(&0) {
        let hint = action_hint(transfer);
        return Err(FileError::Io(format!(
            "{shown_path} is a binary file ({} bytes).{hint}",
            metadata.len()
        )));
    }
    workspace = TextWorkspace::after_path(launch.memory())?;
    let initial_encoding = explicit_encoding.unwrap_or(encoding_rs::UTF_8);
    if policy.strict_whole_file && request.offset.is_none() && request.limit.is_none() {
        let slice = read_whole_text(
            &mut file,
            WholeTextOpts {
                initial_len: metadata.len(),
                prefix: &sniff[..sniffed],
                shown_path: &shown_path,
                max_bytes: policy.max_bytes,
                encoding: initial_encoding,
                cancel,
            },
            workspace,
        )?;
        return Ok(FileReadData::Text(slice));
    }
    let tail = if let Some(offset) = request.offset.filter(|off| *off < 0) {
        Some((
            offset.unsigned_abs(),
            count_lines_streaming(&mut file, &shown_path, cancel)?,
        ))
    } else {
        None
    };
    let (start_line, orig_window, cand_result) = {
        let mut scan_ctx = TextScanCtx {
            file: &mut file,
            shown_path: &shown_path,
            limit: request.limit,
            policy,
            cancel,
            workspace: &mut workspace,
        };
        let (start_line, orig_window) = if let Some((distance, total)) = tail {
            scan_from_end(distance, total, &shown_path, |start_line| {
                scan_ctx.scan(initial_encoding, start_line)
            })?
        } else {
            let start = request.offset.unwrap_or(1) as u64;
            let window = scan_ctx.scan(initial_encoding, start)?;
            if start > 1 && start > window.total_lines {
                return Err(FileError::Validation(format!(
                    "Offset {start} is beyond end of file ({} lines total)",
                    window.total_lines
                )));
            }
            (start, window)
        };
        let cand_result = if policy.auto_decode
            && explicit_encoding.is_none()
            && orig_window.shown_lines > 0
            && orig_window.shown_lossy
            && !orig_window.shown_saw_nul
        {
            scan_ctx.try_auto_decode(
                &orig_window,
                tail.map(|(distance, _)| distance),
                start_line,
            )?
        } else {
            None
        };
        (start_line, orig_window, cand_result)
    };
    if let Some((cand_start, cand_window, cand)) = cand_result {
        drop(orig_window);
        workspace.set_pinned(0);
        return Ok(FileReadData::Text(cand_window.into_slice(
            SliceMeta {
                start_line: cand_start,
                limit: request.limit,
                shown_path,
                policy,
                encoding: cand,
                auto_detected: true,
            },
            workspace.lease,
        )));
    }
    Ok(FileReadData::Text(orig_window.into_slice(
        SliceMeta {
            start_line,
            limit: request.limit,
            shown_path,
            policy,
            encoding: initial_encoding,
            auto_detected: false,
        },
        workspace.lease,
    )))
}

struct TextScanCtx<'a> {
    file: &'a mut File,
    shown_path: &'a str,
    limit: Option<u64>,
    policy: ReadPolicy,
    cancel: Option<&'a tokio_util::sync::CancellationToken>,
    workspace: &'a mut TextWorkspace,
}

impl TextScanCtx<'_> {
    fn scan(&mut self, encoding: &'static Encoding, start_line: u64) -> Result<Window, FileError> {
        self.file
            .rewind()
            .map_err(|error| FileError::Io(format!("Cannot read {}: {error}.", self.shown_path)))?;
        Window::scan(
            Source::new(
                BufReader::with_capacity(TEXT_BLOCK, &mut *self.file),
                encoding,
                self.cancel,
            ),
            start_line,
            self.limit,
            self.policy,
            self.workspace,
        )
    }

    fn try_auto_decode(
        &mut self,
        orig_window: &Window,
        tail_distance: Option<u64>,
        orig_start_line: u64,
    ) -> Result<Option<(u64, Window, &'static Encoding)>, FileError> {
        let sample_start = orig_window
            .first_non_ascii_byte
            .or(orig_window.window_start_byte)
            .unwrap_or(0);
        let sample_end = orig_window.window_end_byte;
        let mut buf = [0_u8; TEXT_BLOCK];
        let Some(mut guess) =
            detect_range(self.file, sample_start, sample_end, &mut buf, self.cancel)?
        else {
            return Ok(None);
        };
        if guess.encoding.is_none() && !guess.saw_nul && !guess.sample_truncated {
            let fallback_end = sample_start.saturating_add(AUTO_DETECT_FALLBACK_BYTES);
            if fallback_end > sample_end {
                let Some(fallback_guess) =
                    detect_range(self.file, sample_start, fallback_end, &mut buf, self.cancel)?
                else {
                    return Ok(None);
                };
                guess = fallback_guess;
            }
        }
        let Some(cand) = guess.encoding.filter(|_| !guess.saw_nul) else {
            return Ok(None);
        };

        self.workspace.set_pinned(orig_window.content.len());
        let pass2 = if let Some(distance) = tail_distance {
            let path = self.shown_path;
            scan_from_end(distance, orig_window.total_lines, path, |start| {
                self.scan(cand, start)
            })
        } else {
            self.scan(cand, orig_start_line)
                .map(|window| (orig_start_line, window))
        };
        let (cand_start, cand_window) = match pass2 {
            Ok(res) => res,
            Err(FileError::Cancelled(msg)) => {
                self.workspace.set_pinned(0);
                return Err(FileError::Cancelled(msg));
            }
            Err(FileError::Overload(_) | FileError::Io(_)) => {
                self.workspace.set_pinned(0);
                return Ok(None);
            }
            Err(other) => {
                self.workspace.set_pinned(0);
                return Err(other);
            }
        };

        let valid = cand_window.shown_lines > 0
            && cand_window.shown_has_non_ascii
            && !cand_window.shown_lossy
            && !cand_window.shown_saw_nul
            && (!cand.is_single_byte()
                || (!cand_window.shown_saw_raw_c0 && !cand_window.shown_has_c1_controls))
            && (tail_distance.is_some()
                || orig_start_line <= 1
                || orig_start_line <= cand_window.total_lines);
        if !valid {
            drop(cand_window);
            self.workspace.set_pinned(0);
            return Ok(None);
        }
        Ok(Some((cand_start, cand_window, cand)))
    }
}

fn detect_range(
    file: &mut (impl Read + Seek),
    start: u64,
    end: u64,
    buf: &mut [u8],
    cancel: Option<&tokio_util::sync::CancellationToken>,
) -> Result<Option<CandidateGuess>, FileError> {
    let guess = detect_candidate_from_reader(file, start, Some(end), false, true, buf, cancel);
    if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
        return Err(FileError::Cancelled("Cancelled while reading file.".into()));
    }
    Ok(guess.ok())
}

/// A successful tail slice must start at the offset implied by its own observed line count.
pub(super) fn scan_from_end(
    distance: u64,
    total: u64,
    path: &str,
    mut scan: impl FnMut(u64) -> Result<Window, FileError>,
) -> Result<(u64, Window), FileError> {
    let from_end = |lines: u64| lines.saturating_sub(distance) + 1;
    let mut start = from_end(total);
    for _ in 0..2 {
        let window = scan(start)?;
        let observed_start = from_end(window.total_lines);
        if start == observed_start {
            return Ok((start, window));
        }
        start = observed_start;
    }
    Err(FileError::Io(format!(
        "Cannot read {path}: the file changed while reading; retry."
    )))
}

pub(super) struct WholeTextOpts<'a> {
    pub(super) initial_len: u64,
    pub(super) prefix: &'a [u8],
    pub(super) shown_path: &'a str,
    pub(super) max_bytes: u64,
    pub(super) encoding: &'static Encoding,
    pub(super) cancel: Option<&'a tokio_util::sync::CancellationToken>,
}

pub(super) fn read_whole_text(
    file: &mut File,
    opts: WholeTextOpts<'_>,
    mut workspace: TextWorkspace,
) -> Result<TextSlice, FileError> {
    let WholeTextOpts {
        initial_len,
        prefix,
        shown_path,
        max_bytes,
        encoding,
        cancel,
    } = opts;
    let limit = max_bytes as usize;
    let body = if encoding == encoding_rs::UTF_8 {
        if initial_len > max_bytes {
            return Err(FileError::Limit(format!(
                "Cannot read {shown_path} as a whole file: its size ({initial_len} bytes) exceeds the {max_bytes} byte (4 MiB) limit; pass offset and limit to read it in slices.",
            )));
        }
        let capacity = (initial_len as usize).min(limit).max(prefix.len()) + 1;
        workspace.reserve(capacity)?;
        let mut raw = Vec::with_capacity(capacity);
        raw.extend_from_slice(prefix);
        let mut chunk = vec![0_u8; 64 * 1024];
        while raw.len() <= limit {
            if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                return Err(FileError::Cancelled("Cancelled while reading file.".into()));
            }
            let want = (limit + 1 - raw.len()).min(chunk.len());
            let read = match file.read(&mut chunk[..want]) {
                Ok(0) => break,
                Ok(n) => n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return Err(FileError::Io(format!("Cannot read {shown_path}: {error}.")));
                }
            };
            workspace.reserve(raw.len().saturating_add(read))?;
            raw.extend_from_slice(&chunk[..read]);
        }
        if raw.len() > limit {
            let actual = file
                .metadata()
                .map_or(raw.len() as u64, |m| m.len().max(raw.len() as u64));
            return Err(FileError::Limit(format!(
                "Cannot read {shown_path} as a whole file: its size ({actual} bytes) exceeds the {max_bytes} byte (4 MiB) limit; pass offset and limit to read it in slices.",
            )));
        }
        String::from_utf8(raw).map_err(|_| {
            FileError::Io(format!(
                "Cannot read {shown_path} as a whole file: it is not valid UTF-8; pass encoding (e.g. \"gbk\", \"big5\"), pass offset and limit to inspect it with U+FFFD replacements, or process it with exec."
            ))
        })?
    } else {
        let mut decoder = encoding.new_decoder_without_bom_handling();
        let mut body = Some(String::new());
        let mut out = [0_u8; 4096];
        let mut feed = |mut input: &[u8], last: bool| -> Result<(), FileError> {
            loop {
                let (res, read, written) =
                    decoder.decode_to_utf8_without_replacement(input, &mut out, last);
                if matches!(res, DecoderResult::Malformed(_, _)) {
                    return Err(FileError::Io(format!(
                        "Cannot read {shown_path} as a whole file: it is not valid {}; pass offset and limit to inspect it with U+FFFD replacements, or process it with exec.",
                        encoding.name()
                    )));
                }
                if let Some(text) = &mut body {
                    let next_len = text.len() + written;
                    if next_len > limit {
                        // Keep validating through EOF so a malformed suffix reports its encoding error.
                        body = None;
                        workspace.lease.shrink_to(workspace.base);
                    } else if written > 0 {
                        workspace.reserve(next_len)?;
                        text.push_str(
                            std::str::from_utf8(&out[..written]).expect("decoder emits UTF-8"),
                        );
                    }
                }
                input = &input[read..];
                if matches!(res, DecoderResult::InputEmpty) {
                    break;
                }
            }
            Ok(())
        };
        feed(prefix, false)?;
        let mut chunk = vec![0_u8; 64 * 1024];
        loop {
            if cancel.is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
                return Err(FileError::Cancelled("Cancelled while reading file.".into()));
            }
            let read = match file.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return Err(FileError::Io(format!("Cannot read {shown_path}: {error}.")));
                }
            };
            feed(&chunk[..read], false)?;
        }
        feed(&[], true)?;
        body.ok_or_else(|| FileError::Limit(format!(
            "Cannot read {shown_path} as a whole file: decoded text exceeds the {max_bytes} byte (4 MiB) limit; pass offset and limit to read it in slices."
        )))?
    };
    let total_lines =
        bytecount_lf(body.as_bytes()) + u64::from(!body.is_empty() && !body.ends_with('\n'));
    let end_line = (total_lines > 0).then_some(total_lines);
    Ok(TextSlice {
        path: shown_path.to_owned(),
        text: body,
        start_line: 1,
        end_line,
        shown_lines: total_lines,
        total_lines,
        truncated: false,
        next_offset: None,
        line_too_long: false,
        lossy: false,
        encoding,
        auto_detected: false,
        first_line_bytes: 0,
        stopped_on_bytes: false,
        max_bytes,
        budget_truncated: false,
        lease: workspace.lease,
    })
}

/// Reads as much of `into` as the file gives, which is short only at the end.
pub(crate) fn read_upto(file: &mut impl Read, into: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < into.len() {
        match file.read(&mut into[filled..]) {
            Ok(0) => break,
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

/// A file's lines: decoded a line at a time while a line is kept, and only scanned for its end
/// while it is not.
pub(super) struct Source<'a> {
    reader: BufReader<&'a mut File>,
    encoding: &'static Encoding,
    cancel: Option<&'a tokio_util::sync::CancellationToken>,
    raw_pos: u64,
    /// Set once every line has been answered.
    done: bool,
}

impl<'a> Source<'a> {
    pub(super) fn new(
        reader: BufReader<&'a mut File>,
        encoding: &'static Encoding,
        cancel: Option<&'a tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self {
            reader,
            encoding,
            cancel,
            raw_pos: 0,
            done: false,
        }
    }

    /// The next line with its `\n` terminator when present, keeping at most `keep` bytes of it;
    /// `None` after the last line (including right after a final `\n` at EOF).
    fn kept(
        &mut self,
        keep: usize,
        workspace: &mut TextWorkspace,
    ) -> Result<Option<Line>, FileError> {
        if self.done {
            return Ok(None);
        }
        let mut line = Line {
            start_byte: self.raw_pos,
            end_byte: self.raw_pos,
            ..Default::default()
        };
        let mut decoder = self.encoding.new_decoder_without_bom_handling();
        let mut out = [0_u8; 4096];
        let mut saw_any_byte = false;
        let check_c1 = self.encoding.is_single_byte();
        let decode_into_line = |decoder: &mut encoding_rs::Decoder,
                                mut input: &[u8],
                                last: bool,
                                out: &mut [u8; 4096],
                                line: &mut Line,
                                workspace: &mut TextWorkspace|
         -> Result<(), FileError> {
            loop {
                let (res, read, written, had_errors) = decoder.decode_to_utf8(input, out, last);
                if written > 0 {
                    let text = std::str::from_utf8(&out[..written]).expect("decoder emits UTF-8");
                    if check_c1 && !line.has_c1_controls && contains_c1_control(text) {
                        line.has_c1_controls = true;
                    }
                    line.push(text, had_errors, keep, workspace)?;
                } else if had_errors {
                    line.lossy = true;
                }
                input = &input[read..];
                if res == CoderResult::InputEmpty {
                    break;
                }
            }
            Ok(())
        };
        loop {
            if self
                .cancel
                .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            {
                return Err(FileError::Cancelled("Cancelled while reading file.".into()));
            }
            let available = match self.reader.fill_buf() {
                Ok(available) => available,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    return Err(FileError::Io(format!("Cannot read the file: {error}.")));
                }
            };
            if available.is_empty() {
                self.done = true;
                if saw_any_byte {
                    decode_into_line(&mut decoder, &[], true, &mut out, &mut line, workspace)?;
                    line.end_byte = self.raw_pos;
                    return Ok(Some(line));
                }
                return Ok(None);
            }
            saw_any_byte = true;
            let nl = available.iter().position(|&byte| byte == b'\n');
            let take = match nl {
                Some(at) => at + 1,
                None => available.len(),
            };
            let chunk_start = self.raw_pos;
            let chunk = &available[..take];
            for (i, &byte) in chunk.iter().enumerate() {
                if byte == 0x00 {
                    line.saw_nul = true;
                } else if is_raw_c0(byte) {
                    line.saw_raw_c0 = true;
                } else if byte >= 0x80 {
                    line.has_non_ascii = true;
                    if line.first_non_ascii_byte.is_none() {
                        line.first_non_ascii_byte = Some(chunk_start + i as u64);
                    }
                }
            }
            if let Some(at) = nl {
                decode_into_line(
                    &mut decoder,
                    &chunk[..at],
                    true,
                    &mut out,
                    &mut line,
                    workspace,
                )?;
                line.push("\n", false, keep, workspace)?;
                self.reader.consume(take);
                self.raw_pos += take as u64;
                line.end_byte = self.raw_pos;
                return Ok(Some(line));
            }
            decode_into_line(&mut decoder, chunk, false, &mut out, &mut line, workspace)?;
            self.reader.consume(take);
            self.raw_pos += take as u64;
        }
    }

    /// The next line's byte length (including its `\n` terminator); `None` after the last.
    fn skipped(&mut self) -> Result<Option<u64>, FileError> {
        if self.done {
            return Ok(None);
        }
        let mut length = 0_u64;
        loop {
            if self
                .cancel
                .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
            {
                return Err(FileError::Cancelled("Cancelled while reading file.".into()));
            }
            let (end, read) = {
                let available = match self.reader.fill_buf() {
                    Ok(available) => available,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => {
                        return Err(FileError::Io(format!("Cannot read the file: {error}.")));
                    }
                };
                let read = available.len();
                (available.iter().position(|byte| *byte == b'\n'), read)
            };
            if read == 0 {
                self.done = true;
                return Ok((length > 0).then_some(length));
            }
            match end {
                Some(at) => {
                    let take = at + 1;
                    length += take as u64;
                    self.raw_pos += take as u64;
                    self.reader.consume(take);
                    return Ok(Some(length));
                }
                None => {
                    length += read as u64;
                    self.raw_pos += read as u64;
                    self.reader.consume(read);
                }
            }
        }
    }
}

/// The selected lines of a file: the text a result may show, and the counts its notices need.
#[derive(Default)]
pub(super) struct Window {
    /// The shown lines concatenated as decoded, keeping their terminators intact.
    pub(super) content: String,
    /// Whether decoding a kept line replaced bytes with U+FFFD.
    pub(super) lossy: bool,
    /// Whether decoding a shown line (fitting the byte budget) replaced bytes with U+FFFD.
    pub(super) shown_lossy: bool,
    pub(super) shown_saw_nul: bool,
    pub(super) shown_saw_raw_c0: bool,
    pub(super) shown_has_c1_controls: bool,
    pub(super) shown_has_non_ascii: bool,
    pub(super) window_start_byte: Option<u64>,
    pub(super) first_non_ascii_byte: Option<u64>,
    pub(super) window_end_byte: u64,
    /// Real lines in the file (`\n`-ended segments plus a non-empty final segment).
    pub(super) total_lines: u64,
    /// The first selected line's length in decoded bytes, for the too-long notice.
    pub(super) first_line_bytes: u64,
    /// Lines and bytes of the selected content, before truncation.
    pub(super) window_lines: u64,
    pub(super) window_bytes: u64,
    /// Lines of the selected content that fit the budget.
    pub(super) shown_lines: u64,
    /// Whether truncation stopped because a line exceeded the byte budget.
    pub(super) stopped_on_bytes: bool,
}

impl Window {
    /// Streams the file, keeping only the lines the result may show and counting the rest.
    pub(super) fn scan(
        mut source: Source<'_>,
        start_line: u64,
        limit: Option<u64>,
        policy: ReadPolicy,
        workspace: &mut TextWorkspace,
    ) -> Result<Self, FileError> {
        let start = start_line.saturating_sub(1);
        let end = limit.map_or(u64::MAX, |limit| start.saturating_add(limit));
        let keep = policy.keep();
        let mut window = Self::default();
        let mut deciding = true;
        loop {
            let in_window = window.total_lines >= start && window.total_lines < end;
            if in_window && deciding {
                let Some(line) = source.kept(keep, workspace)? else {
                    break;
                };
                window.take_line(&line, &mut deciding, policy, workspace)?;
            } else {
                let Some(length) = source.skipped()? else {
                    break;
                };
                window.skip_line(in_window, length);
            }
        }
        Ok(window)
    }

    /// Records a kept line: its counts, and its bytes when it fits the budget.
    fn take_line(
        &mut self,
        line: &Line,
        deciding: &mut bool,
        policy: ReadPolicy,
        workspace: &mut TextWorkspace,
    ) -> Result<(), FileError> {
        self.total_lines += 1;
        self.window_lines += 1;
        self.window_bytes += line.length;
        if self.window_lines == 1 {
            self.first_line_bytes = line.length;
        }
        // A line too large to show is still a line that was decoded, so its replacement
        // characters are known and reported for non-auto-detected reads.
        self.lossy |= line.lossy;
        if self.window_bytes > policy.max_bytes {
            self.stopped_on_bytes = true;
            *deciding = false;
            return Ok(());
        }
        workspace.reserve(self.content.len().saturating_add(line.text.len()))?;
        self.content.push_str(&line.text);
        self.shown_lines += 1;
        self.shown_lossy |= line.lossy;
        self.shown_saw_nul |= line.saw_nul;
        self.shown_saw_raw_c0 |= line.saw_raw_c0;
        self.shown_has_c1_controls |= line.has_c1_controls;
        self.shown_has_non_ascii |= line.has_non_ascii;
        if self.window_start_byte.is_none() {
            self.window_start_byte = Some(line.start_byte);
        }
        if self.first_non_ascii_byte.is_none() {
            self.first_non_ascii_byte = line.first_non_ascii_byte;
        }
        self.window_end_byte = line.end_byte;
        if self.shown_lines >= policy.max_lines {
            *deciding = false;
        }
        Ok(())
    }

    /// Records a line that is only counted, not shown.
    fn skip_line(&mut self, in_window: bool, length: u64) {
        self.total_lines += 1;
        if !in_window {
            return;
        }
        self.window_bytes += length;
        self.window_lines += 1;
        if self.window_lines == 1 {
            self.first_line_bytes = length;
        }
    }

    /// Builds the pure domain `TextSlice` without notices or JSON wrappers.
    pub(super) fn into_slice(self, meta: SliceMeta, lease: Lease) -> TextSlice {
        let SliceMeta {
            start_line,
            limit,
            shown_path,
            policy,
            encoding,
            auto_detected,
        } = meta;
        let start = start_line.saturating_sub(1);
        let start_display = start + 1;
        let shown = self.shown_lines;
        let budget_truncated =
            self.window_lines > policy.max_lines || self.window_bytes > policy.max_bytes;
        let line_too_long = budget_truncated && self.first_line_bytes > policy.max_bytes;
        let mut truncated = budget_truncated;
        let mut next_offset = None;
        let (text, shown_lines) = if line_too_long {
            (String::new(), 0)
        } else if budget_truncated {
            let end_display = start_display + shown - 1;
            next_offset = Some(end_display + 1);
            (self.content, shown)
        } else {
            if let Some(limit) = limit {
                let selected_end = start.saturating_add(limit);
                if selected_end < self.total_lines {
                    truncated = true;
                    next_offset = Some(selected_end + 1);
                }
            }
            (self.content, shown)
        };
        let end_line = (shown_lines > 0).then_some(start_display + shown_lines - 1);
        let lossy = if auto_detected {
            self.shown_lossy
        } else {
            self.lossy
        };
        TextSlice {
            path: shown_path,
            text,
            start_line: start_display,
            end_line,
            shown_lines,
            total_lines: self.total_lines,
            truncated,
            next_offset,
            line_too_long,
            lossy,
            encoding,
            auto_detected,
            first_line_bytes: self.first_line_bytes,
            stopped_on_bytes: self.stopped_on_bytes,
            max_bytes: policy.max_bytes,
            budget_truncated,
            lease,
        }
    }
}

pub(super) struct SliceMeta {
    pub(super) start_line: u64,
    pub(super) limit: Option<u64>,
    pub(super) shown_path: String,
    pub(super) policy: ReadPolicy,
    pub(super) encoding: &'static Encoding,
    pub(super) auto_detected: bool,
}

/// One line while it is read: its whole decoded length, and the bytes of it that are kept.
#[derive(Default)]
struct Line {
    /// The decoded bytes of the line, up to the window's `keep` ceiling.
    text: String,
    /// The line's whole length in decoded bytes.
    length: u64,
    /// Whether decoding replaced bytes of this line.
    pub(super) lossy: bool,
    /// Once `text` hits the `keep` ceiling, stop appending subsequent chunks.
    capped: bool,
    saw_nul: bool,
    saw_raw_c0: bool,
    has_c1_controls: bool,
    has_non_ascii: bool,
    start_byte: u64,
    first_non_ascii_byte: Option<u64>,
    end_byte: u64,
}

impl Line {
    /// Adds decoded text, keeping at most `keep` bytes of it.
    fn push(
        &mut self,
        bytes: &str,
        lossy: bool,
        keep: usize,
        workspace: &mut TextWorkspace,
    ) -> Result<(), FileError> {
        if bytes.is_empty() {
            self.lossy |= lossy;
            return Ok(());
        }
        self.length += bytes.len() as u64;
        self.lossy |= lossy;
        if self.capped {
            return Ok(());
        }
        let room = keep.saturating_sub(self.text.len());
        if bytes.len() <= room {
            workspace.reserve(self.text.len().saturating_add(bytes.len()))?;
            self.text.push_str(bytes);
            if self.text.len() >= keep {
                self.capped = true;
            }
            return Ok(());
        }
        // Floor to a UTF-8 char boundary and cap the line so later chunks never splice tail bytes.
        let mut take = room;
        while take > 0 && !bytes.is_char_boundary(take) {
            take -= 1;
        }
        if take > 0 {
            workspace.reserve(self.text.len().saturating_add(take))?;
            self.text.push_str(&bytes[..take]);
        }
        self.capped = true;
        Ok(())
    }
}

/// Bytes as the reference implementation shows them: whole bytes, and one decimal of a kilobyte
/// or a megabyte, rounded the way `toFixed(1)` rounds.
pub(crate) fn format_size(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes}B");
    }
    let (scale, unit) = if bytes < 1024 * 1024 {
        (1024u128, "KB")
    } else {
        (1024u128 * 1024, "MB")
    };
    let tenths = (bytes as u128 * 10 + scale / 2) / scale;
    format!("{}.{}{unit}", tenths / 10, tenths % 10)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn cancellation_while_sampling_reaches_the_file_caller() {
        struct CancellingReader<'a> {
            bytes: Cursor<&'a [u8]>,
            cancel: &'a CancellationToken,
        }

        impl Read for CancellingReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                self.cancel.cancel();
                self.bytes.read(buf)
            }
        }

        impl Seek for CancellingReader<'_> {
            fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
                self.bytes.seek(pos)
            }
        }

        let cancel = CancellationToken::new();
        let mut reader = CancellingReader {
            bytes: Cursor::new(b"sample text"),
            cancel: &cancel,
        };
        assert!(matches!(
            detect_range(&mut reader, 0, 11, &mut [0; 4], Some(&cancel)),
            Err(FileError::Cancelled(_))
        ));
    }

    #[test]
    fn capped_line_keeps_its_prefix_at_a_character_boundary() {
        let mut workspace =
            TextWorkspace::new(&BytePool::new(TEXT_FIXED_WORKSPACE + 64), 0).unwrap();
        let mut line = Line::default();
        for chunk in ["ab", "中", "z"] {
            line.push(chunk, false, 3, &mut workspace).unwrap();
        }
        assert_eq!(line.text, "ab");
        assert_eq!(line.length, 6);
    }
}
