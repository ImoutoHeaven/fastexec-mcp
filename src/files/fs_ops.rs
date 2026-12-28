//! Read-only single-path filesystem primitives for codemode.
//!
//! Every path resolves relative to `LaunchContext::cwd()` via `files::path`. File reads open
//! through `files::path::open_regular` so FIFOs, sockets, and device nodes never block.

use super::encoding::{self, DecodeError};
use super::path::{
    canonical_target, display_path, open_regular, resolve as resolve_path, with_path_workspace,
};
use crate::env::LaunchContext;
use crate::lease::Lease;
use serde::Serialize;
use std::fmt;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

/// Hard raw-byte cap for `read_text` and `read_bytes` (4 MiB).
pub(crate) const MAX_READ_BYTES: usize = 4 * 1024 * 1024;
/// Hard entry cap for `readdir`.
pub(crate) const MAX_READDIR_ENTRIES: usize = 10_000;
const READ_CHUNK_BYTES: usize = 64 * 1024;
const CANCEL_CHECK_INTERVAL: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FsErrorKind {
    Validation,
    NotFound,
    IsDir,
    NotDir,
    Permission,
    Encoding,
    Limit,
    Overload,
    Cancelled,
    Io,
}

impl FsErrorKind {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Validation => "VALIDATION",
            Self::NotFound => "NOT_FOUND",
            Self::IsDir => "IS_DIR",
            Self::NotDir => "NOT_DIR",
            Self::Permission => "PERMISSION",
            Self::Encoding => "ENCODING",
            Self::Limit => "LIMIT",
            Self::Overload => "OVERLOAD",
            Self::Cancelled => "CANCELLED",
            Self::Io => "IO",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FsError {
    pub(crate) kind: FsErrorKind,
    pub(crate) message: String,
}

impl FsError {
    pub(crate) fn new(kind: FsErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub(crate) fn validation(message: impl Into<String>) -> Self {
        Self::new(FsErrorKind::Validation, message)
    }

    pub(crate) fn overload(limit: usize, context: &str) -> Self {
        Self::new(
            FsErrorKind::Overload,
            format!("Server active memory budget ({limit} bytes) is full {context}."),
        )
    }

    pub(crate) fn cancelled(context: &str) -> Self {
        Self::new(FsErrorKind::Cancelled, format!("Cancelled {context}."))
    }
}

impl fmt::Display for FsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FsError {}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FsStat {
    pub(crate) kind: &'static str,
    pub(crate) size: u64,
    pub(crate) mtime_ms: Option<f64>,
    pub(crate) readonly: bool,
    pub(crate) is_symlink: bool,
    pub(crate) mode: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct DirEntry {
    pub(crate) name: String,
    pub(crate) kind: &'static str,
}

pub(crate) fn resolve_fs_path(path: &str, launch: &LaunchContext) -> Result<PathBuf, FsError> {
    if path.contains('\0') {
        return Err(FsError::validation("Path must not contain a NUL byte."));
    }
    #[cfg(windows)]
    if super::path::is_windows_ads_path(path) {
        let hint = super::path::bounded_path_hint(path);
        return Err(FsError::validation(format!(
            "Path {hint} must not contain a Windows alternate data stream."
        )));
    }
    resolve_path(path, launch).map_err(FsError::validation)
}

pub(crate) fn map_io_error(op: &str, shown_path: &str, error: io::Error) -> FsError {
    let kind = match error.kind() {
        io::ErrorKind::NotFound => FsErrorKind::NotFound,
        io::ErrorKind::IsADirectory => FsErrorKind::IsDir,
        io::ErrorKind::NotADirectory => FsErrorKind::NotDir,
        io::ErrorKind::PermissionDenied => FsErrorKind::Permission,
        io::ErrorKind::InvalidInput => FsErrorKind::Validation,
        io::ErrorKind::OutOfMemory => FsErrorKind::Overload,
        _ => FsErrorKind::Io,
    };
    FsError::new(kind, format!("Cannot {op} {shown_path}: {error}."))
}

fn check_cancelled(cancel: Option<&CancellationToken>, context: &str) -> Result<(), FsError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(FsError::cancelled(context));
    }
    Ok(())
}

fn file_type_kind(ft: std::fs::FileType) -> &'static str {
    if ft.is_symlink() {
        "symlink"
    } else if ft.is_file() {
        "file"
    } else if ft.is_dir() {
        "dir"
    } else {
        "other"
    }
}

fn stat_mode(meta: &std::fs::Metadata, readonly: bool) -> u32 {
    #[cfg(unix)]
    {
        let _ = readonly;
        use std::os::unix::fs::MetadataExt;
        meta.mode()
    }
    #[cfg(not(unix))]
    {
        let ft = meta.file_type();
        if ft.is_symlink() {
            0o120777
        } else if ft.is_dir() {
            0o040755
        } else if readonly {
            0o100444
        } else {
            0o100644
        }
    }
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => match out.components().next_back() {
                None | Some(Component::ParentDir) => out.push(comp),
                Some(Component::RootDir | Component::Prefix(_)) => {}
                Some(_) => {
                    out.pop();
                }
            },
            other => out.push(other),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

pub(crate) fn read_bytes(
    path: &str,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(Vec<u8>, Lease), FsError> {
    check_cancelled(cancel, "while reading file")?;
    let prepared = with_path_workspace(path, launch, 0, |_| {
        let resolved = resolve_fs_path(path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (resolved, shown_path) = prepared.value?;

    let (mut file, metadata) =
        open_regular(&resolved).map_err(|err| map_io_error("read", &shown_path, err))?;
    let initial_len = metadata.len();
    if initial_len > MAX_READ_BYTES as u64 {
        return Err(FsError::new(
            FsErrorKind::Limit,
            format!(
                "Cannot read {shown_path}: size ({initial_len} bytes) exceeds the {MAX_READ_BYTES} byte (4 MiB) limit."
            ),
        ));
    }

    let pool = launch.memory();
    let pool_limit = pool.limit();
    let reserve = (initial_len as usize).min(MAX_READ_BYTES).saturating_add(1);
    let mut lease = Lease::empty(pool);
    let mut retained = 0usize;
    let mut buf = Vec::new();
    encoding::reserve_leased(&mut buf, reserve, &mut lease, &mut retained, pool_limit)
        .map_err(|_| FsError::overload(pool_limit, "while reading file bytes"))?;
    let mut chunk = [0u8; READ_CHUNK_BYTES];

    while buf.len() <= MAX_READ_BYTES {
        check_cancelled(cancel, "while reading file")?;
        let want = (MAX_READ_BYTES + 1 - buf.len()).min(chunk.len());
        let read = match file.read(&mut chunk[..want]) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(map_io_error("read", &shown_path, err)),
        };
        encoding::extend_leased(
            &mut buf,
            &chunk[..read],
            &mut lease,
            &mut retained,
            pool_limit,
        )
        .map_err(|_| FsError::overload(pool_limit, "while reading file bytes"))?;
    }

    if buf.len() > MAX_READ_BYTES {
        return Err(FsError::new(
            FsErrorKind::Limit,
            format!(
                "Cannot read {shown_path}: file exceeds the {MAX_READ_BYTES} byte (4 MiB) limit."
            ),
        ));
    }

    lease.shrink_to(buf.capacity());
    Ok((buf, lease))
}

fn shown_path_for_error(path: &str, launch: &LaunchContext) -> String {
    with_path_workspace(path, launch, 0, |_| {
        resolve_fs_path(path, launch)
            .map(|p| display_path(&p))
            .unwrap_or_else(|_| path.to_owned())
    })
    .map(|owned| owned.value)
    .unwrap_or_else(|_| path.to_owned())
}

pub(crate) fn read_text(
    path: &str,
    encoding_label: Option<&str>,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(String, Lease), FsError> {
    check_cancelled(cancel, "while reading file")?;
    let enc = encoding::resolve_text_encoding(encoding_label)
        .map_err(|err| FsError::validation(err.into_message()))?;
    let (bytes, mut raw_lease) = read_bytes(path, launch, cancel)?;
    if enc == encoding_rs::UTF_8 {
        if simdutf8::basic::from_utf8(&bytes).is_err() {
            let shown = shown_path_for_error(path, launch);
            return Err(FsError::new(
                FsErrorKind::Encoding,
                format!(
                    "Cannot read {shown}: {}.",
                    DecodeError::malformed_message(encoding_rs::UTF_8)
                ),
            ));
        }
        // SAFETY: `simdutf8::basic::from_utf8(&bytes)` just verified strict UTF-8 validity.
        let text = unsafe { String::from_utf8_unchecked(bytes) };
        raw_lease.shrink_to(text.capacity());
        return Ok((text, raw_lease));
    }
    let pool = launch.memory();
    let mut lease = Lease::empty(pool);
    let mut retained = 0usize;
    let decoded =
        encoding::decode_strict_leased(&bytes, enc, &mut lease, &mut retained, pool.limit());
    match decoded {
        Ok(text) => {
            drop((bytes, raw_lease));
            Ok((text, lease))
        }
        Err(DecodeError::Malformed(bad_enc)) => {
            let shown = shown_path_for_error(path, launch);
            Err(FsError::new(
                FsErrorKind::Encoding,
                format!(
                    "Cannot read {shown}: {}.",
                    DecodeError::malformed_message(bad_enc)
                ),
            ))
        }
        Err(DecodeError::Overload(limit)) => {
            Err(FsError::overload(limit, "while decoding file text"))
        }
    }
}

fn unix_millis(time: SystemTime) -> f64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs_f64() * 1000.0,
        Err(err) => -err.duration().as_secs_f64() * 1000.0,
    }
}

pub(crate) fn stat(
    path: &str,
    follow_symlinks: bool,
    launch: &LaunchContext,
) -> Result<FsStat, FsError> {
    let prepared = with_path_workspace(path, launch, 0, |_| {
        let resolved = resolve_fs_path(path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (resolved, shown_path) = prepared.value?;

    let link_meta = std::fs::symlink_metadata(&resolved)
        .map_err(|err| map_io_error("stat", &shown_path, err))?;
    let is_symlink = link_meta.file_type().is_symlink();
    let meta = if is_symlink && follow_symlinks {
        std::fs::metadata(&resolved).map_err(|err| map_io_error("stat", &shown_path, err))?
    } else {
        link_meta
    };

    let readonly = meta.permissions().readonly();
    let mtime_ms = meta.modified().ok().map(unix_millis);

    Ok(FsStat {
        kind: file_type_kind(meta.file_type()),
        size: meta.len(),
        mtime_ms,
        readonly,
        is_symlink,
        mode: stat_mode(&meta, readonly),
    })
}

pub(crate) fn exists(path: &str, launch: &LaunchContext) -> Result<bool, FsError> {
    let prepared = with_path_workspace(path, launch, 0, |_| {
        let resolved = resolve_fs_path(path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (resolved, shown_path) = prepared.value?;

    match std::fs::metadata(&resolved) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(map_io_error("stat", &shown_path, err)),
    }
}

/// The lease covers the vector's current capacity and any retained names.
pub(crate) fn reserve_dir_entry<T>(entries: &mut Vec<T>, lease: &mut Lease, limit: usize) -> bool {
    let old = entries.capacity();
    if entries.len() < old {
        return true;
    }
    let next = (old * 2).clamp(4, limit);
    let slot = size_of::<T>();
    let retained = lease.bytes() - old * slot;
    // A moving reallocation holds both buffers until the copy finishes.
    lease.try_grow(next * slot)
        && entries.try_reserve_exact(next - old).is_ok()
        && lease.try_resize(retained + entries.capacity() * slot)
}

pub(crate) fn readdir(
    path: &str,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(Vec<DirEntry>, Lease), FsError> {
    check_cancelled(cancel, "while reading directory")?;
    let prepared = with_path_workspace(path, launch, 0, |_| {
        let resolved = resolve_fs_path(path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (resolved, shown_path) = prepared.value?;

    let iter = std::fs::read_dir(&resolved)
        .map_err(|err| map_io_error("read directory", &shown_path, err))?;
    let pool = launch.memory();
    let mut lease = Lease::empty(pool);
    let mut entries = Vec::new();
    let overload = || FsError::overload(pool.limit(), "while reading directory");

    for (seen, item) in iter.enumerate() {
        if seen.is_multiple_of(CANCEL_CHECK_INTERVAL) {
            check_cancelled(cancel, "while reading directory")?;
        }
        let entry = item.map_err(|err| map_io_error("read directory", &shown_path, err))?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if entries.len() >= MAX_READDIR_ENTRIES {
            return Err(FsError::new(
                FsErrorKind::Limit,
                format!(
                    "Cannot read directory {shown_path}: entry count exceeds the {MAX_READDIR_ENTRIES} entry limit."
                ),
            ));
        }
        if !reserve_dir_entry(&mut entries, &mut lease, MAX_READDIR_ENTRIES)
            || !lease.try_grow(name.len())
        {
            return Err(overload());
        }
        entries.push(DirEntry {
            name: name.to_owned(),
            kind: entry.file_type().map(file_type_kind).unwrap_or("other"),
        });
    }

    entries.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok((entries, lease))
}

pub(crate) fn resolve(path: &str, strict: bool, launch: &LaunchContext) -> Result<String, FsError> {
    let prepared = with_path_workspace(path, launch, 0, |_| {
        let resolved = resolve_fs_path(path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (resolved, shown_path) = prepared.value?;

    if strict {
        let canon = canonical_target(&resolved, launch.memory())
            .map_err(|err| map_io_error("resolve", &shown_path, err))?;
        Ok(display_path(&canon.value))
    } else {
        Ok(display_path(&normalize_lexical(&resolved)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::LaunchContext;
    use std::fs;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "fastexec-fs-ops-{name}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn launch_in(dir: &Path) -> Arc<LaunchContext> {
        Arc::new(LaunchContext::new(dir.to_path_buf(), Vec::new()))
    }

    #[test]
    fn read_text_strict_utf8_and_gbk_and_encoding_error() {
        let dir = temp_dir("text");
        let launch = launch_in(&dir);
        fs::write(dir.join("utf8.txt"), "hello 世界").unwrap();
        // "中文" in GBK: D6 D0 CE C4
        fs::write(dir.join("gbk.txt"), [0xD6, 0xD0, 0xCE, 0xC4]).unwrap();

        let utf8 = read_text("utf8.txt", None, &launch, None).unwrap();
        assert_eq!(utf8.0, "hello 世界");

        let gbk = read_text("gbk.txt", Some("gbk"), &launch, None).unwrap();
        assert_eq!(gbk.0, "中文");

        let err = read_text("gbk.txt", None, &launch, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Encoding);
        assert_eq!(err.kind.code(), "ENCODING");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_text_and_bytes_enforce_4mib_cap() {
        let dir = temp_dir("limit");
        let launch = launch_in(&dir);
        fs::write(dir.join("big.bin"), vec![b'a'; MAX_READ_BYTES + 1]).unwrap();

        let err = read_bytes("big.bin", &launch, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Limit);
        assert_eq!(err.kind.code(), "LIMIT");

        let err = read_text("big.bin", None, &launch, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Limit);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn error_kinds_for_missing_dir_and_not_dir() {
        let dir = temp_dir("kinds");
        let launch = launch_in(&dir);
        fs::write(dir.join("file.txt"), "x").unwrap();
        fs::create_dir(dir.join("sub")).unwrap();

        assert_eq!(
            read_text("missing.txt", None, &launch, None)
                .unwrap_err()
                .kind,
            FsErrorKind::NotFound
        );
        assert_eq!(
            read_text("sub", None, &launch, None).unwrap_err().kind,
            FsErrorKind::IsDir
        );
        assert_eq!(
            readdir("file.txt", &launch, None).unwrap_err().kind,
            FsErrorKind::NotDir
        );
        assert_eq!(
            readdir("missing", &launch, None).unwrap_err().kind,
            FsErrorKind::NotFound
        );
        assert!(!exists("missing.txt", &launch).unwrap());
        assert!(exists("file.txt", &launch).unwrap());
        assert_eq!(
            exists("bad\0name", &launch).unwrap_err().kind,
            FsErrorKind::Validation
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn readdir_sorts_deterministically_and_reports_kinds() {
        let dir = temp_dir("readdir");
        let launch = launch_in(&dir);
        fs::write(dir.join("b.txt"), "b").unwrap();
        fs::write(dir.join("a.txt"), "a").unwrap();
        fs::create_dir(dir.join("c_dir")).unwrap();

        let entries = readdir(".", &launch, None).unwrap();
        let names: Vec<_> = entries
            .0
            .iter()
            .map(|e| (e.name.as_str(), e.kind))
            .collect();
        assert_eq!(
            names,
            vec![("a.txt", "file"), ("b.txt", "file"), ("c_dir", "dir")]
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn readdir_reserves_reallocation_peak_and_returns_exact_lease() {
        let dir = temp_dir("readdir-lease");
        for name in ["a", "b", "c", "d", "e"] {
            fs::write(dir.join(name), "").unwrap();
        }
        let launch = launch_in(&dir);
        let (entries, lease) = readdir(".", &launch, None).unwrap();
        let names: usize = entries.iter().map(|entry| entry.name.capacity()).sum();
        assert_eq!(
            lease.bytes(),
            entries.capacity() * size_of::<DirEntry>() + names
        );
        drop((entries, lease));

        let workspace = crate::files::path::path_workspace_bytes(".", &launch, 0);
        let pool = crate::lease::BytePool::new(workspace + 12 * size_of::<DirEntry>());
        let tight = launch.for_session().with_memory(pool.clone());
        assert_eq!(
            readdir(".", &tight, None).unwrap_err().kind,
            FsErrorKind::Overload
        );
        assert_eq!(pool.used(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stat_preserves_pre_epoch_timestamps() {
        let delta = std::time::Duration::from_millis(1250);
        assert_eq!(unix_millis(UNIX_EPOCH - delta), -1250.0);
        assert_eq!(unix_millis(UNIX_EPOCH + delta), 1250.0);
    }

    #[test]
    fn resolve_strict_and_lexical() {
        let dir = temp_dir("resolve");
        let launch = launch_in(&dir);
        fs::write(dir.join("a.txt"), "a").unwrap();

        let abs_missing = resolve("sub/../missing.txt", false, &launch).unwrap();
        assert!(abs_missing.ends_with("missing.txt"));
        assert!(!abs_missing.contains(".."));

        let err = resolve("missing.txt", true, &launch).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::NotFound);

        let strict_ok = resolve("./a.txt", true, &launch).unwrap();
        assert!(strict_ok.ends_with("a.txt"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn stat_dangling_symlink_and_fifo_protection() {
        use std::os::unix::fs::symlink;

        let dir = temp_dir("unix");
        let launch = launch_in(&dir);

        symlink(dir.join("does-not-exist"), dir.join("dangling")).unwrap();
        assert!(!exists("dangling", &launch).unwrap());
        assert_eq!(
            stat("dangling", true, &launch).unwrap_err().kind,
            FsErrorKind::NotFound
        );
        let link_stat = stat("dangling", false, &launch).unwrap();
        assert_eq!(link_stat.kind, "symlink");
        assert!(link_stat.is_symlink);

        // APFS on macOS rejects creating invalid UTF-8 filenames with EILSEQ (os error 92).
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let bad_name = OsStr::from_bytes(b"bad-\xff-name");
            fs::write(dir.join(bad_name), "x").unwrap();
            fs::write(dir.join("good.txt"), "g").unwrap();
            let entries = readdir(".", &launch, None).unwrap();
            let names: Vec<_> = entries.0.iter().map(|e| e.name.as_str()).collect();
            assert!(names.contains(&"good.txt"));
            assert!(!names.iter().any(|n| n.starts_with("bad-")));
        }

        // FIFO must be rejected immediately without hanging.
        let fifo = dir.join("pipe");
        let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path in our temp directory.
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", io::Error::last_os_error());
        let err = read_bytes("pipe", &launch, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Io);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_bytes_rejects_under_tight_pool_and_releases_lease() {
        let dir = temp_dir("tight-pool");
        fs::write(dir.join("data.bin"), vec![b'a'; 64]).unwrap();
        let pool = crate::lease::BytePool::new(32);
        let launch =
            Arc::new(LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone()));

        let err = read_bytes("data.bin", &launch, None).unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Overload);
        assert_eq!(pool.used(), 0);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_text_utf8_1mib_fits_in_1_5mib_pool_and_releases_lease() {
        let dir = temp_dir("utf8-zero-copy");
        let payload = "a".repeat(1024 * 1024);
        fs::write(dir.join("one_mib.txt"), &payload).unwrap();
        let pool = crate::lease::BytePool::new(1536 * 1024);
        let launch =
            Arc::new(LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone()));

        let (text, lease) = read_text("one_mib.txt", None, &launch, None).unwrap();
        assert_eq!(text.len(), payload.len());
        assert!(pool.used() <= 1536 * 1024);
        drop((text, lease));
        assert_eq!(pool.used(), 0);

        let _ = fs::remove_dir_all(&dir);
    }
}
