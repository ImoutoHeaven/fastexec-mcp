//! Raw-byte edit source, file identity verification, and borrowed target checks.

use super::super::path::{FileId, append_path, canonical_target, dir_identity, open_regular};
use super::super::read::TEXT_BLOCK;
use crate::lease::{BytePool, Lease, Owned};
use std::fs::File;
#[cfg(windows)]
use std::fs::OpenOptions;
use std::io::{self, Read, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn read_uninterrupted(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    loop {
        match reader.read(buffer) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

pub(in crate::files) fn verify_raw_content(
    current: &mut impl Read,
    expected: &[u8],
) -> io::Result<()> {
    let mut offset = 0;
    let mut buffer = [0; TEXT_BLOCK];
    loop {
        let read = read_uninterrupted(current, &mut buffer)?;
        if read == 0 {
            return if offset == expected.len() {
                Ok(())
            } else {
                Err(EditSource::changed())
            };
        }
        if expected.get(offset..offset + read) != Some(&buffer[..read]) {
            return Err(EditSource::changed());
        }
        offset += read;
    }
}

pub(in crate::files) fn read_edit_bytes(
    file: &mut impl Read,
    pool: &Arc<BytePool>,
) -> io::Result<(Vec<u8>, Lease)> {
    let memory = || {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!(
                "Server active memory budget ({} bytes) is full while editing the file; nothing was changed.",
                pool.limit()
            ),
        )
    };
    let mut lease = pool.try_acquire(TEXT_BLOCK).ok_or_else(memory)?;
    let mut bytes = Vec::new();
    let mut block = [0u8; TEXT_BLOCK];
    loop {
        let count = read_uninterrupted(file, &mut block)?;
        if count == 0 {
            break;
        }
        let needed = bytes.len().checked_add(count).ok_or_else(memory)?;
        if needed > bytes.capacity() {
            let preferred = bytes.capacity().saturating_mul(2).max(needed);
            let mut capacity = preferred;
            let peak = |capacity| {
                TEXT_BLOCK
                    .checked_add(bytes.capacity())?
                    .checked_add(capacity)
            };
            if !peak(capacity).is_some_and(|peak| lease.try_resize(peak)) {
                capacity = needed;
                if !peak(capacity).is_some_and(|peak| lease.try_resize(peak)) {
                    return Err(memory());
                }
            }
            let mut replacement = Vec::new();
            replacement
                .try_reserve_exact(capacity)
                .map_err(|_| memory())?;
            if !peak(replacement.capacity()).is_some_and(|peak| lease.try_resize(peak)) {
                return Err(memory());
            }
            replacement.extend_from_slice(&bytes);
            bytes = replacement;
            lease.shrink_to(
                TEXT_BLOCK
                    .checked_add(bytes.capacity())
                    .ok_or_else(memory)?,
            );
        }
        bytes.extend_from_slice(&block[..count]);
    }
    Ok((bytes, lease))
}

pub(in crate::files) fn revalidate_named_parent(
    named_parent: &Path,
    verified_parent: &Path,
    expected_id: FileId,
    pool: &Arc<BytePool>,
) -> io::Result<()> {
    if canonical_target(named_parent, pool)?.value != verified_parent
        || dir_identity(verified_parent)? != expected_id
    {
        return Err(EditSource::changed());
    }
    Ok(())
}

#[cfg(windows)]
pub(in crate::files) fn windows_file_identity(file: &File) -> io::Result<(u32, u32, u32)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
        GetFileInformationByHandle,
    };
    // SAFETY: the live file owns this handle and info is a writable output buffer.
    let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
        return Err(io::Error::last_os_error());
    }
    if info.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(io::Error::other("the target is not a regular file"));
    }
    Ok((
        info.dwVolumeSerialNumber,
        info.nFileIndexHigh,
        info.nFileIndexLow,
    ))
}

pub(in crate::files) fn file_identity(file: &File) -> io::Result<FileId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        Ok((meta.dev(), meta.ino(), 0))
    }
    #[cfg(windows)]
    {
        let (vol, hi, lo) = windows_file_identity(file)?;
        Ok((u64::from(vol), u64::from(hi), u64::from(lo)))
    }
}

#[cfg(windows)]
pub(in crate::files) fn unchanged_windows_id(expected: FileId, target: &Path) -> io::Result<()> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    };
    let now = OpenOptions::new()
        .read(true)
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(target)?;
    if expected != file_identity(&now)? {
        return Err(io::Error::other(
            "the target changed while the replacement was being saved",
        ));
    }
    Ok(())
}

#[cfg(windows)]
pub(in crate::files) fn unchanged_windows_target(original: &File, target: &Path) -> io::Result<()> {
    unchanged_windows_id(file_identity(original)?, target)
}

pub(in crate::files) struct ExpectedTarget<'a> {
    pub(in crate::files) path: &'a Path,
    pub(in crate::files) target: &'a Path,
    pub(in crate::files) parent_id: Option<FileId>,
    pub(in crate::files) file_id: FileId,
    pub(in crate::files) raw: &'a [u8],
}

impl ExpectedTarget<'_> {
    pub(in crate::files) fn verify_target(
        &self,
        current: Option<&File>,
        pool: &Arc<BytePool>,
    ) -> io::Result<()> {
        let current = current.ok_or_else(EditSource::changed)?;
        if self.file_id != file_identity(current)? {
            return Err(EditSource::changed());
        }
        if let Some(expected_parent) = self.parent_id {
            let named_parent = self
                .path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("."));
            let verified_parent = self.target.parent().unwrap_or_else(|| Path::new("."));
            revalidate_named_parent(named_parent, verified_parent, expected_parent, pool)?;
            let requested_target = self
                .path
                .file_name()
                .map(|leaf| append_path(verified_parent, Path::new(leaf)));
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let now = std::fs::symlink_metadata(self.target)?;
                if !now.is_file() || (now.dev(), now.ino(), 0) != self.file_id {
                    return Err(EditSource::changed());
                }
                if let Some(ref req) = requested_target
                    && req != self.target
                {
                    let req_meta = std::fs::symlink_metadata(req)?;
                    if !req_meta.is_file() || (req_meta.dev(), req_meta.ino(), 0) != self.file_id {
                        return Err(EditSource::changed());
                    }
                }
            }
            #[cfg(windows)]
            {
                unchanged_windows_id(self.file_id, self.target)?;
                if let Some(ref req) = requested_target
                    && req != self.target
                {
                    unchanged_windows_id(self.file_id, req)?;
                }
            }
            return Ok(());
        }
        let (named, _) = open_regular(self.path)?;
        if canonical_target(self.path, pool)?.value != self.target
            || self.file_id != file_identity(&named)?
        {
            return Err(EditSource::changed());
        }
        Ok(())
    }

    pub(in crate::files) fn verify_content(&self, current: &mut File) -> io::Result<()> {
        current.rewind()?;
        verify_raw_content(current, self.raw)
    }
}

pub(in crate::files) struct EditSource {
    path: PathBuf,
    pub(in crate::files) target: Owned<PathBuf>,
    pub(in crate::files) file: File,
    pub(in crate::files) raw: Vec<u8>,
    _raw_lease: Lease,
    parent_id: Option<FileId>,
}

impl EditSource {
    pub(in crate::files) fn read(path: PathBuf, pool: &Arc<BytePool>) -> io::Result<Self> {
        // A canonicalizer can discard directory requirements that the native open enforces.
        let (mut file, _) = open_regular(&path)?;
        let target = canonical_target(&path, pool)?;
        let (raw, mut lease) = read_edit_bytes(&mut file, pool)?;
        // The reader's fixed block is gone; retain the actual byte allocation.
        lease.shrink_to(raw.capacity());
        Ok(Self {
            path,
            target,
            file,
            raw,
            _raw_lease: lease,
            parent_id: None,
        })
    }

    pub(in crate::files) fn from_opened(
        named_path: PathBuf,
        target: Owned<PathBuf>,
        parent_id: FileId,
        mut file: File,
        pool: &Arc<BytePool>,
    ) -> io::Result<Self> {
        let (raw, mut lease) = read_edit_bytes(&mut file, pool)?;
        lease.shrink_to(raw.capacity());
        Ok(Self {
            path: named_path,
            target,
            file,
            raw,
            _raw_lease: lease,
            parent_id: Some(parent_id),
        })
    }

    pub(in crate::files) fn changed() -> io::Error {
        io::Error::other("the file changed after it was read; read it again and retry the edit")
    }

    pub(in crate::files) fn as_utf8(&self) -> io::Result<&str> {
        std::str::from_utf8(&self.raw).map_err(|_| {
            io::Error::other(
                "the file is not valid UTF-8; pass encoding (e.g. \"gbk\", \"big5\") or edit it with exec",
            )
        })
    }

    pub(in crate::files) fn expected(&self) -> io::Result<ExpectedTarget<'_>> {
        Ok(ExpectedTarget {
            path: &self.path,
            target: &self.target.value,
            parent_id: self.parent_id,
            file_id: file_identity(&self.file)?,
            raw: &self.raw,
        })
    }

    pub(in crate::files) fn into_parts(
        self,
    ) -> (
        PathBuf,
        Owned<PathBuf>,
        File,
        Vec<u8>,
        Lease,
        Option<FileId>,
    ) {
        (
            self.path,
            self.target,
            self.file,
            self.raw,
            self._raw_lease,
            self.parent_id,
        )
    }
}
