//! Patch outcome/error types, pre-lock path resolution, no-follow opens, and bounded diagnostics.

use super::key::is_windows_reparse_point;
use crate::env::LaunchContext;
use crate::files::FileError;
use crate::files::encoding::EncodeError;
use crate::files::patch::apply::{ApplyError, ApplyErrorKind};
use crate::files::patch::parse::{ParseError, ParseErrorKind, ParsedPatch, PatchOp};
use crate::files::path::{
    bounded_path_hint, display_path, ends_in_directory, path_workspace_bytes, resolve,
    target_memory_error,
};
use crate::files::write::single_link;
use crate::lease::{BytePool, Lease, Owned, Owner};
use serde::Serialize;
use std::ffi::OsStr;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const DIAGNOSTIC_RESERVE: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PatchData {
    pub applied: usize,
    pub added: usize,
    pub updated: usize,
    pub deleted: usize,
    pub moved: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchReceipt {
    pub applied: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub section: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub source_updated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PatchError {
    pub error: FileError,
    pub receipt: PatchReceipt,
    pub edit_failed: bool,
    pub move_failed: bool,
}

impl PatchError {
    pub fn new(error: FileError, receipt: PatchReceipt) -> Self {
        Self {
            error,
            receipt,
            edit_failed: false,
            move_failed: false,
        }
    }

    pub fn edit_failed(message: impl Into<String>, receipt: PatchReceipt) -> Self {
        Self {
            error: FileError::Validation(message.into()),
            receipt,
            edit_failed: true,
            move_failed: false,
        }
    }

    pub(crate) fn for_move(mut self) -> Self {
        self.move_failed = true;
        self
    }

    pub fn code(&self) -> &'static str {
        if self.edit_failed {
            return "EDIT_FAILED";
        }
        self.error.code()
    }

    pub fn message(&self) -> &str {
        self.error.message()
    }
}

impl fmt::Display for PatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl From<ParseError> for PatchError {
    fn from(err: ParseError) -> Self {
        let error = match err.kind {
            ParseErrorKind::Validation => FileError::Validation(err.message),
            ParseErrorKind::Limit => FileError::Limit(err.message),
            ParseErrorKind::Overload => FileError::Overload(err.message),
        };
        Self::new(
            error,
            PatchReceipt {
                applied: 0,
                section: err.section,
                line: err.line,
                source_updated: false,
            },
        )
    }
}

pub(crate) fn empty_receipt() -> PatchReceipt {
    PatchReceipt {
        applied: 0,
        section: None,
        line: None,
        source_updated: false,
    }
}

pub struct PatchOutcome {
    pub result: Result<PatchData, PatchError>,
    pub(crate) reserve: Lease,
}

#[derive(Clone, Copy)]
pub(crate) struct SectionPos {
    pub(crate) section: usize,
    pub(crate) line: usize,
}

pub(crate) struct ResolvedSection {
    pub(crate) path: PathBuf,
    pub(crate) move_to: Option<PathBuf>,
}

pub(crate) fn path_hint(path: &Path) -> String {
    let shown = display_path(path);
    bounded_path_hint(&shown).into_owned()
}

pub(crate) fn acquire_extra_path_lease(
    cap: usize,
    owner: &Owner,
    pool: &Arc<BytePool>,
) -> io::Result<Option<Lease>> {
    let covered = owner.get::<Lease>().map_or(0, Lease::bytes);
    if cap > covered {
        let extra = pool
            .try_acquire(cap - covered)
            .ok_or_else(|| target_memory_error(pool))?;
        Ok(Some(extra))
    } else {
        Ok(None)
    }
}

pub(crate) fn with_path_lease(
    path: PathBuf,
    owner: Owner,
    pool: &Arc<BytePool>,
) -> io::Result<Owned<PathBuf>> {
    let extra = acquire_extra_path_lease(path.capacity(), &owner, pool)?;
    let owner = match extra {
        Some(extra) => Owner::new((owner, extra)),
        None => owner,
    };
    Ok(Owned::new(path, owner))
}

pub(crate) fn resolve_all_sections(
    parsed: &ParsedPatch<'_>,
    launch: &LaunchContext,
    lease: &mut Lease,
    memory_limit: usize,
) -> Result<Vec<ResolvedSection>, PatchError> {
    let mut retained = lease.bytes();
    let count = parsed.sections.len();
    let vec_bytes = count
        .checked_mul(std::mem::size_of::<ResolvedSection>())
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    let peak = retained
        .checked_add(vec_bytes)
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    let mut out = Vec::new();
    out.try_reserve_exact(count)
        .map_err(|_| overload_at(0, None, None, false, memory_limit))?;
    retained = retained
        .checked_add(
            out.capacity()
                .checked_mul(std::mem::size_of::<ResolvedSection>())
                .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?,
        )
        .ok_or_else(|| overload_at(0, None, None, false, memory_limit))?;
    if retained > lease.bytes() && !lease.try_resize(retained) {
        return Err(overload_at(0, None, None, false, memory_limit));
    }
    lease.shrink_to(retained);

    for (idx, section) in parsed.sections.iter().enumerate() {
        let pos = SectionPos {
            section: idx + 1,
            line: section.line,
        };
        let (raw_path, raw_move) = match &section.op {
            PatchOp::Add { path, .. } | PatchOp::Delete { path } => (*path, None),
            PatchOp::Update { path, move_to, .. } => (*path, *move_to),
        };
        let path = resolve_one(raw_path, launch, lease, &mut retained, pos, memory_limit).map_err(
            |err| {
                if raw_move.is_some() {
                    err.for_move()
                } else {
                    err
                }
            },
        )?;
        let move_to = match raw_move {
            Some(dest) => Some(
                resolve_one(
                    dest,
                    launch,
                    lease,
                    &mut retained,
                    SectionPos {
                        section: pos.section,
                        line: pos.line + 1,
                    },
                    memory_limit,
                )
                .map_err(PatchError::for_move)?,
            ),
            None => None,
        };
        out.push(ResolvedSection { path, move_to });
    }
    Ok(out)
}

fn bound_resolve_cause(cause: &str, raw: &str, hint: &str) -> String {
    const MAX_CAUSE_BYTES: usize = 256;
    let replaced = cause.replace(raw, hint);
    bound_utf8(&replaced, MAX_CAUSE_BYTES).into_owned()
}

fn resolve_one(
    raw: &str,
    launch: &LaunchContext,
    lease: &mut Lease,
    retained: &mut usize,
    pos: SectionPos,
    memory_limit: usize,
) -> Result<PathBuf, PatchError> {
    let hint = bounded_path_hint(raw);
    let workspace = path_workspace_bytes(raw, launch, 0);
    let peak = retained
        .checked_add(workspace)
        .ok_or_else(|| overload_at(0, Some(pos.section), Some(pos.line), false, memory_limit))?;
    if !lease.try_resize(peak) {
        return Err(overload_at(
            0,
            Some(pos.section),
            Some(pos.line),
            false,
            memory_limit,
        ));
    }
    let resolved = match resolve(raw, launch) {
        Ok(path) => path,
        Err(cause) => {
            let bounded = bound_resolve_cause(&cause, raw, &hint);
            drop(cause);
            lease.shrink_to(*retained);
            return Err(section_error(
                FileError::Validation,
                &bounded,
                0,
                pos,
                &hint,
                false,
            ));
        }
    };
    *retained = retained
        .checked_add(resolved.capacity())
        .ok_or_else(|| overload_at(0, Some(pos.section), Some(pos.line), false, memory_limit))?;
    if *retained > lease.bytes() && !lease.try_resize(*retained) {
        return Err(overload_at(
            0,
            Some(pos.section),
            Some(pos.line),
            false,
            memory_limit,
        ));
    }
    lease.shrink_to(*retained);
    Ok(resolved)
}

pub(crate) fn split_parent_and_leaf(path: &Path) -> io::Result<(&Path, &OsStr)> {
    if ends_in_directory(path) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the path requires a directory, not a regular file",
        ));
    }
    let leaf = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"))?;
    if leaf == OsStr::new(".") || leaf == OsStr::new("..") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "path must end with a file name",
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    Ok((parent, leaf))
}

pub(crate) fn open_no_follow(path: &Path) -> io::Result<File> {
    let meta = std::fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "symbolic links are not allowed",
        ));
    }
    if is_windows_reparse_point(&meta) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "reparse points are not allowed",
        ));
    }
    if meta.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::IsADirectory,
            "it is a directory",
        ));
    }
    if !meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "it is not a regular file",
        ));
    }

    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, SECURITY_ANONYMOUS, SECURITY_SQOS_PRESENT,
        };
        options
            .security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{FILE_TYPE_DISK, GetFileType};
        // SAFETY: `file` owns this live handle. Reject named pipes and consoles before reading.
        if unsafe { GetFileType(file.as_raw_handle()) } != FILE_TYPE_DISK {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "it is not a regular file",
            ));
        }
        crate::files::write::windows_file_identity(&file)?;
    }
    let handle_meta = file.metadata()?;
    if !handle_meta.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "it is not a regular file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if handle_meta.dev() != meta.dev() || handle_meta.ino() != meta.ino() {
            return Err(io::Error::other("the target changed while opening"));
        }
    }
    #[cfg(windows)]
    crate::files::write::unchanged_windows_target(&file, path)?;
    single_link(&file)?;
    Ok(file)
}

fn bound_utf8(text: &str, max_bytes: usize) -> std::borrow::Cow<'_, str> {
    if text.len() <= max_bytes {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut end = max_bytes.saturating_sub(3);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    std::borrow::Cow::Owned(format!("{}...", &text[..end]))
}

pub(crate) fn sanitize_cause(raw: &str) -> String {
    const RECOVERY_MARKER: &str = "; the original file is preserved at ";
    // A backup is a sibling with a generated name. Only bound the explanation.
    if let Some((prefix, recovery)) = raw.split_once(RECOVERY_MARKER) {
        let prefix = bound_utf8(prefix, 256);
        return format!("{prefix}{RECOVERY_MARKER}{recovery}");
    }
    let cause = raw
        .trim_end_matches('.')
        .trim_end_matches("; nothing was changed")
        .trim_end_matches("; the original file was not replaced")
        .trim_end_matches("; the file operation was not dispatched")
        .trim_end_matches("; read it again and retry the edit");
    bound_utf8(cause, 512).into_owned()
}

pub(crate) fn section_error(
    make_error: fn(String) -> FileError,
    cause: &str,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
    source_updated: bool,
) -> PatchError {
    let cause = sanitize_cause(cause);
    let message = if path_hint.is_empty() || cause.contains(path_hint) {
        format!("{cause}.")
    } else {
        format!("{cause} ({path_hint}).")
    };
    PatchError::new(
        make_error(message),
        PatchReceipt {
            applied,
            section: Some(pos.section),
            line: Some(pos.line),
            source_updated,
        },
    )
}

pub(crate) fn overload_at(
    applied: usize,
    section: Option<usize>,
    line: Option<usize>,
    source_updated: bool,
    memory_limit: usize,
) -> PatchError {
    PatchError::new(
        FileError::Overload(format!(
            "Server active memory budget ({memory_limit} bytes) is full while applying patch."
        )),
        PatchReceipt {
            applied,
            section,
            line,
            source_updated,
        },
    )
}

pub(crate) fn map_source_io_error(
    err: io::Error,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
) -> PatchError {
    let make_error = match err.kind() {
        io::ErrorKind::NotFound => FileError::NotFound,
        io::ErrorKind::OutOfMemory => FileError::Overload,
        _ => FileError::Io,
    };
    section_error(make_error, &err.to_string(), applied, pos, path_hint, false)
}

pub(crate) fn map_commit_io_error(
    err: io::Error,
    applied: usize,
    pos: SectionPos,
    path_hint: &str,
    source_updated: bool,
    memory_limit: usize,
) -> PatchError {
    if err.kind() == io::ErrorKind::OutOfMemory {
        return overload_at(
            applied,
            Some(pos.section),
            Some(pos.line),
            source_updated,
            memory_limit,
        );
    }
    section_error(
        FileError::Io,
        &err.to_string(),
        applied,
        pos,
        path_hint,
        source_updated,
    )
}

pub(crate) fn map_add_encode_error(
    err: EncodeError,
    section: usize,
    line: usize,
    hint: &str,
) -> PatchError {
    let receipt = PatchReceipt {
        applied: 0,
        section: Some(section),
        line: Some(line),
        source_updated: false,
    };
    match err {
        EncodeError::Overload(limit) => PatchError::new(
            FileError::Overload(format!(
                "Server active memory budget ({limit} bytes) is full while applying patch."
            )),
            receipt,
        ),
        EncodeError::Unmappable { encoding, ch } => PatchError::new(
            FileError::Validation(format!(
                "Cannot encode text in {} ({hint}): character U+{:04X} is not representable.",
                encoding.name(),
                ch as u32
            )),
            receipt,
        ),
    }
}

pub(crate) fn map_apply_error(err: ApplyError, applied: usize, pos: SectionPos) -> PatchError {
    let fail_line = err.line.unwrap_or(pos.line);
    let receipt = PatchReceipt {
        applied,
        section: Some(pos.section),
        line: Some(fail_line),
        source_updated: false,
    };
    let msg = err.message;
    match err.kind {
        ApplyErrorKind::Validation => PatchError::new(FileError::Validation(msg), receipt),
        ApplyErrorKind::EditFailed => PatchError::edit_failed(msg, receipt),
        ApplyErrorKind::Limit => PatchError::new(FileError::Limit(msg), receipt),
        ApplyErrorKind::Overload => PatchError::new(FileError::Overload(msg), receipt),
        ApplyErrorKind::Io => PatchError::new(FileError::Io(msg), receipt),
    }
}
