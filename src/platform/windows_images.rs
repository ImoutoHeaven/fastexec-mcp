//! Verified, pinned executables and libraries for the Windows terminal backends.

use std::fs::File;
use std::io::{Read, Write};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

#[cfg(feature = "legacy-windows")]
pub(super) fn winpty_agent() -> Result<&'static Path, String> {
    const AGENT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/winpty-agent.exe"));
    static IMAGE: std::sync::OnceLock<Result<PathBuf, String>> = std::sync::OnceLock::new();
    IMAGE
        .get_or_init(|| install("fastexec-winpty-x64-", &[("winpty-agent.exe", AGENT)]))
        .as_deref()
        .map_err(Clone::clone)
}

/// Extracts into an exclusively created private directory. The shared temp directory
/// may be writable by other users; neither a predictable cache name nor a preexisting
/// temporary file may choose which path this process writes or loads.
pub(super) fn install(prefix: &str, files: &[(&str, &[u8])]) -> Result<PathBuf, String> {
    let dir = install_directory(prefix)?;
    let installed = (|| {
        let mut pins = Vec::new();
        for &(name, bytes) in files {
            let path = dir.join(name);
            let nonce = crate::id::random_chars(12).map_err(|error| error.to_string())?;
            let temp = dir.join(format!("{name}.{nonce}.tmp"));
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&temp)
                .map_err(|error| format!("cannot create {}: {error}", temp.display()))?;
            file.write_all(bytes)
                .map_err(|error| format!("cannot write {}: {error}", temp.display()))?;
            drop(file);
            std::fs::rename(&temp, &path)
                .map_err(|error| format!("cannot install {}: {error}", path.display()))?;
            let mut file =
                pin(&path).map_err(|error| format!("cannot open {}: {error}", path.display()))?;
            if !holds(&mut file, bytes) {
                return Err(format!(
                    "cannot install {}: content differs",
                    path.display()
                ));
            }
            pins.push(file);
        }
        // Pin only a complete installation, so a failed extraction can delete its files.
        for file in pins {
            std::mem::forget(file);
        }
        Ok(dir.join(files[0].0))
    })();
    if installed.is_err() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    installed
}

/// A new owner-only directory for this process. Completed processes leave their images on
/// disk because Windows cannot remove a loaded image; the next start retires those copies.
fn install_directory(prefix: &str) -> Result<PathBuf, String> {
    let temp = std::env::temp_dir();
    if let Ok(entries) = std::fs::read_dir(&temp) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let old_pid = name
                .to_str()
                .and_then(|name| name.strip_prefix(prefix))
                .and_then(|tail| tail.split_once('-'))
                .filter(|(_, nonce)| {
                    nonce.len() == 12
                        && nonce
                            .bytes()
                            .all(|byte| crate::id::ALPHABET.contains(&byte))
                })
                .and_then(|(pid, _)| pid.parse::<u32>().ok());
            if old_pid.is_some_and(|pid| {
                pid != std::process::id() && !crate::platform::runtime::is_alive(pid)
            }) && crate::platform::runtime::create_private_windows_check(&entry.path()).is_ok()
            {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }
    for _ in 0..8 {
        let nonce = crate::id::random_chars(12).map_err(|error| error.to_string())?;
        let dir = temp.join(format!("{prefix}{}-{nonce}", std::process::id()));
        match crate::platform::runtime::create_private_new(&dir) {
            Ok(()) => return Ok(dir),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(format!("cannot create {}: {error}", dir.display())),
        }
    }
    Err("cannot reserve a fresh private terminal directory".into())
}

/// Opens `path` for reading so that no process can write, replace, or delete it while the
/// handle is open; loading and running it remain possible.
fn pin(path: &Path) -> std::io::Result<File> {
    const FILE_SHARE_READ: u32 = 0x1;
    use std::os::windows::fs::MetadataExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(std::io::Error::other(
            "expected a regular terminal image without a reparse point",
        ));
    }
    Ok(file)
}

fn holds(file: &mut File, bytes: &[u8]) -> bool {
    if !file
        .metadata()
        .is_ok_and(|metadata| metadata.len() == bytes.len() as u64)
    {
        return false;
    }
    let mut found = Vec::with_capacity(bytes.len());
    file.take(bytes.len() as u64 + 1)
        .read_to_end(&mut found)
        .is_ok()
        && found == bytes
}
