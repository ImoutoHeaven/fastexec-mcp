//! Verify, publish, and retain daemon images inside the locked runtime cache.

use sha2::{Digest, Sha256};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

/// A cached image older than this, and not the one in use, is swept.
#[cfg(any(windows, target_os = "linux", target_os = "android"))]
const CACHE_AGE: std::time::Duration = std::time::Duration::from_secs(60);
/// How many bytes of the image are hashed at a time.
const HASH_CHUNK: usize = 1 << 20;
/// The lock file that serializes starters over the image cache, which the cache never deletes.
pub(super) const CACHE_LOCK: &str = "cache.lock";

pub(super) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub(super) fn ensure_cache_image(
    target: &Path,
    build: &str,
    image_path: impl FnOnce() -> io::Result<PathBuf>,
) -> io::Result<()> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        };
        options.custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT);
    }
    match options.open(target) {
        Ok(file) => {
            let meta = file.metadata()?;
            #[cfg(windows)]
            let is_reparse_point = {
                use std::os::windows::fs::MetadataExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
            };
            #[cfg(not(windows))]
            let is_reparse_point = false;
            if !meta.is_file() || is_reparse_point {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("cached image {} is not a regular file", target.display()),
                ));
            }
            #[cfg(unix)]
            let link_count = {
                use std::os::unix::fs::MetadataExt;
                meta.nlink()
            };
            #[cfg(windows)]
            let link_count = {
                use std::os::windows::io::AsRawHandle;
                use windows_sys::Win32::Storage::FileSystem::{
                    BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
                };
                let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
                // SAFETY: the file handle and the writable output structure are live.
                if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) }
                    == 0
                {
                    return Err(io::Error::last_os_error());
                }
                // SAFETY: the API succeeded and initialized the handle information.
                unsafe { info.assume_init() }.nNumberOfLinks
            };
            if link_count != 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("cached image {} must have one hard link", target.display()),
                ));
            }
            #[cfg(unix)]
            let executable = {
                use std::os::unix::fs::PermissionsExt;
                meta.permissions().mode() & 0o100 != 0
            };
            #[cfg(not(unix))]
            let executable = true;
            if executable && build_id_from(file)? == build {
                return Ok(());
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }

    let image = image_path()?;
    let mut source = std::fs::File::open(&image)?;
    let temp = target.with_file_name(format!(".image-{}.tmp", crate::id::random_chars(24)?));
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut staged = options.open(&temp)?;
    let result = (|| {
        io::copy(&mut source, &mut staged)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            staged.set_permissions(std::fs::Permissions::from_mode(0o700))?;
        }
        drop(staged);
        if build_id_of(&temp)? != build {
            return Err(io::Error::other(format!(
                "{} is not build {build}",
                image.display()
            )));
        }
        std::fs::rename(&temp, target)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

/// Marks `path` as just used. A daemon may already have the image mapped, and a mapped image
/// rejects an open that asks to write its data, so on Windows only its attributes are opened.
pub(super) fn touch(path: &Path) -> io::Result<()> {
    let now = std::time::SystemTime::now();
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_WRITE_ATTRIBUTES;

        let file = std::fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .open(path)?;
        file.set_modified(now)
    }
    #[cfg(not(windows))]
    {
        // A running image cannot be opened for writing, but its owner may still set its times.
        let file = std::fs::File::open(path)?;
        file.set_modified(now)
    }
}

pub(super) fn build_id_of(path: &Path) -> io::Result<String> {
    build_id_from(std::fs::File::open(path)?)
}

fn build_id_from(mut file: std::fs::File) -> io::Result<String> {
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; HASH_CHUNK];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex(hasher.finalize().as_slice()))
}

/// Deletes images in `dir` that are not `keep` and are old enough that no starter can still be
/// reading them. macOS keeps every image: there a daemon execs its task host by pathname
/// (`current_exe`), so unlinking a running old image breaks its later task starts.
#[cfg(any(windows, target_os = "linux", target_os = "android"))]
pub(super) fn sweep_cache(dir: &Path, keep: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == keep || path.file_name().is_some_and(|name| name == CACHE_LOCK) {
            continue;
        }
        let old = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .is_ok_and(|modified| modified.elapsed().is_ok_and(|age| age > CACHE_AGE));
        if old {
            let _ = std::fs::remove_file(&path);
        }
    }
}
