//! Platform-aware virtual filesystem keys and case-folding helpers.

use std::ffi::OsString;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct VirtualKey(pub(super) OsString);

pub(super) fn is_windows_reparse_point(meta: &std::fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        let _ = meta;
        false
    }
}

#[cfg(windows)]
pub(super) fn fold_virtual_key(path: &Path) -> OsString {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use windows_sys::Win32::Globalization::{
        LCMAP_UPPERCASE, LCMapStringEx, LOCALE_NAME_INVARIANT,
    };

    let wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.is_empty() {
        return OsString::new();
    }
    let Ok(len) = i32::try_from(wide.len()) else {
        return path.as_os_str().to_os_string();
    };
    // SAFETY: `wide` owns `len` UTF-16 code units; query required output buffer size.
    let needed = unsafe {
        LCMapStringEx(
            LOCALE_NAME_INVARIANT,
            LCMAP_UPPERCASE,
            wide.as_ptr(),
            len,
            std::ptr::null_mut(),
            0,
            std::ptr::null(),
            std::ptr::null(),
            0,
        )
    };
    if needed <= 0 {
        return path.as_os_str().to_os_string();
    }
    let mut out = vec![0u16; needed as usize];
    // SAFETY: `out` has `needed` writable UTF-16 code units; `LOCALE_NAME_INVARIANT` +
    // `LCMAP_UPPERCASE` performs 1-to-1 ordinal uppercase matching NTFS `$UpCase`.
    let written = unsafe {
        LCMapStringEx(
            LOCALE_NAME_INVARIANT,
            LCMAP_UPPERCASE,
            wide.as_ptr(),
            len,
            out.as_mut_ptr(),
            needed,
            std::ptr::null(),
            std::ptr::null(),
            0,
        )
    };
    if written <= 0 || written > needed {
        return path.as_os_str().to_os_string();
    }
    OsString::from_wide(&out[..written as usize])
}

#[cfg(target_os = "macos")]
fn macos_dir_is_case_sensitive(canonical_dir: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    #[repr(C)]
    struct VolCapBuf {
        length: u32,
        caps: libc::vol_capabilities_attr_t,
    }
    let Ok(c_path) = CString::new(canonical_dir.as_os_str().as_bytes()) else {
        return true;
    };
    // SAFETY: `attrlist` and `VolCapBuf` are POD C structs filled by `getattrlist`.
    let mut attr_list: libc::attrlist = unsafe { std::mem::zeroed() };
    attr_list.bitmapcount = libc::ATTR_BIT_MAP_COUNT;
    attr_list.volattr = libc::ATTR_VOL_INFO | libc::ATTR_VOL_CAPABILITIES;
    let mut buf: VolCapBuf = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is NUL-terminated and `buf` owns `size_of::<VolCapBuf>()` bytes.
    let rc = unsafe {
        libc::getattrlist(
            c_path.as_ptr(),
            std::ptr::from_mut(&mut attr_list).cast(),
            std::ptr::from_mut(&mut buf).cast(),
            std::mem::size_of::<VolCapBuf>(),
            0,
        )
    };
    if rc != 0 || (buf.length as usize) < std::mem::size_of::<VolCapBuf>() {
        return true;
    }
    let valid =
        (buf.caps.valid[libc::VOL_CAPABILITIES_FORMAT] & libc::VOL_CAP_FMT_CASE_SENSITIVE) != 0;
    !valid
        || (buf.caps.capabilities[libc::VOL_CAPABILITIES_FORMAT] & libc::VOL_CAP_FMT_CASE_SENSITIVE)
            != 0
}

#[cfg(target_os = "macos")]
pub(super) fn fold_macos_one_to_one(path: &Path) -> OsString {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let bytes = path.as_os_str().as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        for ch in chunk.valid().chars() {
            let mut up = ch.to_uppercase();
            let first = up.next().unwrap_or(ch);
            if up.next().is_none() {
                let mut buf = [0u8; 4];
                out.extend_from_slice(first.encode_utf8(&mut buf).as_bytes());
            } else {
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
        }
        out.extend_from_slice(chunk.invalid());
    }
    OsString::from_vec(out)
}

pub(super) fn virtual_key_under(canonical_path: &Path, canonical_ancestor: &Path) -> VirtualKey {
    #[cfg(windows)]
    {
        let _ = canonical_ancestor;
        VirtualKey(fold_virtual_key(canonical_path))
    }
    #[cfg(target_os = "macos")]
    {
        if macos_dir_is_case_sensitive(canonical_ancestor) {
            VirtualKey(canonical_path.as_os_str().to_os_string())
        } else {
            VirtualKey(fold_macos_one_to_one(canonical_path))
        }
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = canonical_ancestor;
        VirtualKey(canonical_path.as_os_str().to_os_string())
    }
}
