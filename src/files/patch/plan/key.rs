//! Platform-aware virtual filesystem keys, directory policies, and compact directory trie.

use super::budget::{MapInsertCharge, leased_hashmap_insert};
use crate::lease::Lease;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::hash::{Hash, Hasher};
use std::io;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct VirtualKey(pub(super) OsString);

impl VirtualKey {
    pub(super) fn as_os_str(&self) -> &OsStr {
        self.0.as_os_str()
    }

    pub(super) fn capacity(&self) -> usize {
        self.0.capacity()
    }
}

impl Borrow<OsStr> for VirtualKey {
    fn borrow(&self) -> &OsStr {
        self.0.as_os_str()
    }
}

/// Directory filename matching semantics: `Some(true)` = case-sensitive,
/// `Some(false)` = case-insensitive, `None` = unknown (fail closed on virtual aliases).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirPolicy {
    /// Case sensitivity of entries directly inside the existing ancestor directory.
    pub(crate) case_sensitive: Option<bool>,
    /// True on APFS / HFS+ where canonically equivalent UTF-8 names collide (NFD).
    pub(crate) normalization_insensitive: bool,
    /// Case sensitivity for subdirectories newly created beneath the existing ancestor.
    /// On NTFS, `CreateDirectoryW` creates case-insensitive child dirs even inside a
    /// per-directory case-sensitive parent.
    pub(crate) child_case_sensitive: Option<bool>,
}

impl DirPolicy {
    pub(crate) fn component_case_sensitive(self, is_direct_child: bool) -> Option<bool> {
        if is_direct_child {
            self.case_sensitive
        } else {
            self.child_case_sensitive
        }
    }

    pub(crate) fn has_unknown_case(self) -> bool {
        self.case_sensitive.is_none() || self.child_case_sensitive.is_none()
    }

    /// Conservative case-insensitive policy used only when `has_unknown_case()` is true to detect
    /// ambiguous file/directory prefix collisions.
    pub(crate) fn conservative_insensitive(self) -> Self {
        Self {
            case_sensitive: Some(false),
            normalization_insensitive: self.normalization_insensitive,
            child_case_sensitive: Some(false),
        }
    }
}

pub(crate) fn is_windows_reparse_point(meta: &std::fs::Metadata) -> bool {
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

/// Pure-Rust Unicode component folding for macOS APFS / HFS+ volumes and cross-platform tests.
/// Applies canonical NFD decomposition when `nfd` is true, and 1-to-1 simple uppercase folding
/// when `case_insensitive` is true; invalid UTF-8 bytes are copied verbatim.
#[cfg(any(target_os = "macos", test))]
pub(crate) fn fold_unicode_bytes(bytes: &[u8], case_insensitive: bool, nfd: bool) -> Vec<u8> {
    use unicode_normalization::UnicodeNormalization;
    let mut out = Vec::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        let mut emit = |ch: char| {
            let mapped = if case_insensitive {
                let mut up = ch.to_uppercase();
                let first = up.next().unwrap_or(ch);
                if up.next().is_none() { first } else { ch }
            } else {
                ch
            };
            let mut buf = [0u8; 4];
            out.extend_from_slice(mapped.encode_utf8(&mut buf).as_bytes());
        };
        if nfd {
            for ch in chunk.valid().nfd() {
                emit(ch);
            }
        } else {
            for ch in chunk.valid().chars() {
                emit(ch);
            }
        }
        out.extend_from_slice(chunk.invalid());
    }
    out
}

#[cfg(windows)]
pub(crate) fn fold_windows_os_str(raw: &OsStr) -> OsString {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use windows_sys::Win32::Globalization::{
        LCMAP_UPPERCASE, LCMapStringEx, LOCALE_NAME_INVARIANT,
    };

    let wide: Vec<u16> = raw.encode_wide().collect();
    if wide.is_empty() {
        return OsString::new();
    }
    let Ok(len) = i32::try_from(wide.len()) else {
        return raw.to_os_string();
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
        return raw.to_os_string();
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
        return raw.to_os_string();
    }
    OsString::from_wide(&out[..written as usize])
}

#[cfg(all(test, windows))]
pub(crate) fn fold_virtual_key(path: &Path) -> OsString {
    fold_windows_os_str(path.as_os_str())
}

#[cfg(windows)]
pub(crate) fn query_dir_policy(canonical_dir: &Path) -> DirPolicy {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Foundation::{
        ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_CASE_SENSITIVE_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_READ_ATTRIBUTES,
        FileCaseSensitiveInfo, GetFileInformationByHandleEx, GetVolumeInformationByHandleW,
        SECURITY_ANONYMOUS, SECURITY_SQOS_PRESENT,
    };
    const FILE_CS_FLAG_CASE_SENSITIVE_DIR: u32 = 0x0000_0001;

    let Ok(dir) = OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .security_qos_flags(SECURITY_SQOS_PRESENT | SECURITY_ANONYMOUS)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(canonical_dir)
    else {
        return DirPolicy {
            case_sensitive: None,
            normalization_insensitive: false,
            child_case_sensitive: None,
        };
    };

    let mut info = FILE_CASE_SENSITIVE_INFO { Flags: 0 };
    // SAFETY: `dir` is a live directory handle and `info` is writable POD storage.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            dir.as_raw_handle(),
            FileCaseSensitiveInfo,
            std::ptr::from_mut(&mut info).cast(),
            std::mem::size_of::<FILE_CASE_SENSITIVE_INFO>() as u32,
        )
    } != 0;
    let case_sensitive = if ok {
        Some(info.Flags & FILE_CS_FLAG_CASE_SENSITIVE_DIR != 0)
    } else {
        match io::Error::last_os_error().raw_os_error().map(|c| c as u32) {
            // Win7 (pre-1803) and FAT32/exFAT lack per-directory case sensitivity.
            Some(ERROR_INVALID_PARAMETER | ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED) => {
                Some(false)
            }
            _ => None,
        }
    };

    let mut fs_name = [0u16; 32];
    // SAFETY: `dir` is live and `fs_name` holds 32 writable UTF-16 units.
    let vol_ok = unsafe {
        GetVolumeInformationByHandleW(
            dir.as_raw_handle(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            fs_name.as_mut_ptr(),
            fs_name.len() as u32,
        )
    } != 0;
    let is_ntfs = vol_ok && {
        let len = fs_name
            .iter()
            .position(|&c| c == 0)
            .unwrap_or(fs_name.len());
        let name = String::from_utf16_lossy(&fs_name[..len]);
        name.eq_ignore_ascii_case("NTFS")
    };
    let child_case_sensitive = if is_ntfs { Some(false) } else { case_sensitive };

    DirPolicy {
        case_sensitive,
        normalization_insensitive: false,
        child_case_sensitive,
    }
}

#[cfg(target_os = "macos")]
pub(crate) fn query_dir_policy(canonical_dir: &Path) -> DirPolicy {
    use std::ffi::{CStr, CString};
    use std::os::unix::ffi::OsStrExt;

    #[repr(C)]
    struct VolCapBuf {
        length: u32,
        caps: libc::vol_capabilities_attr_t,
    }
    let Ok(c_path) = CString::new(canonical_dir.as_os_str().as_bytes()) else {
        return DirPolicy {
            case_sensitive: None,
            normalization_insensitive: false,
            child_case_sensitive: None,
        };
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
    let case_sensitive = if rc == 0 && (buf.length as usize) >= std::mem::size_of::<VolCapBuf>() {
        let valid =
            (buf.caps.valid[libc::VOL_CAPABILITIES_FORMAT] & libc::VOL_CAP_FMT_CASE_SENSITIVE) != 0;
        if valid {
            Some(
                (buf.caps.capabilities[libc::VOL_CAPABILITIES_FORMAT]
                    & libc::VOL_CAP_FMT_CASE_SENSITIVE)
                    != 0,
            )
        } else {
            None
        }
    } else {
        None
    };

    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c_path` is NUL-terminated and `stat` is writable POD storage.
    let normalization_insensitive = if unsafe { libc::statfs(c_path.as_ptr(), &mut stat) } == 0 {
        // SAFETY: `statfs` NUL-terminates `f_fstypename`.
        let fs_type = unsafe { CStr::from_ptr(stat.f_fstypename.as_ptr()) };
        let bytes = fs_type.to_bytes();
        bytes.eq_ignore_ascii_case(b"apfs") || bytes.eq_ignore_ascii_case(b"hfs")
    } else {
        false
    };

    DirPolicy {
        case_sensitive,
        normalization_insensitive,
        child_case_sensitive: case_sensitive,
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
pub(crate) fn query_dir_policy(_canonical_dir: &Path) -> DirPolicy {
    DirPolicy {
        case_sensitive: Some(true),
        normalization_insensitive: false,
        child_case_sensitive: Some(true),
    }
}

/// Conservative peak temporary bytes during `fold_component(raw, ...)` (covering Windows
/// `LCMapStringEx` simultaneous `wide: Vec<u16>` + `out: Vec<u16>` + `OsString::from_wide`,
/// and macOS Unicode NFD expansion).
pub(crate) fn fold_component_peak_bytes(raw: &OsStr) -> usize {
    raw.as_encoded_bytes()
        .len()
        .saturating_mul(8)
        .saturating_add(64)
}

/// Exact conservative peak bytes to grow `DirTrie.children` from `old_cap` to its next
/// power-of-two bucket table (used by 32-bit/64-bit portable rehash tests).
#[cfg(test)]
pub(crate) fn dir_trie_children_rehash_peak(old_cap: usize) -> usize {
    let old_bytes = super::budget::hashmap_table_bytes::<OwnedEdge, usize>(old_cap).unwrap();
    let next_bytes = super::budget::hashmap_table_bytes::<OwnedEdge, usize>(old_cap + 1).unwrap();
    old_bytes + next_bytes
}

/// Folds a single normal path component according to `case_sensitive` and `normalization_insensitive`.
pub(crate) fn fold_component(
    comp: &OsStr,
    case_sensitive: Option<bool>,
    normalization_insensitive: bool,
) -> OsString {
    let case_insensitive = case_sensitive == Some(false);
    #[cfg(windows)]
    {
        let _ = normalization_insensitive;
        if case_insensitive {
            fold_windows_os_str(comp)
        } else {
            comp.to_os_string()
        }
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        if !case_insensitive && !normalization_insensitive {
            return comp.to_os_string();
        }
        OsString::from_vec(fold_unicode_bytes(
            comp.as_bytes(),
            case_insensitive,
            normalization_insensitive,
        ))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        #[cfg(test)]
        {
            use std::os::unix::ffi::{OsStrExt, OsStringExt};
            if case_insensitive || normalization_insensitive {
                return OsString::from_vec(fold_unicode_bytes(
                    comp.as_bytes(),
                    case_insensitive,
                    normalization_insensitive,
                ));
            }
        }
        let _ = (case_insensitive, normalization_insensitive);
        comp.to_os_string()
    }
}

/// Folds a component assuming case-insensitivity, used only to detect ambiguous aliases when
/// directory case sensitivity is `CaseSensitivity::Unknown`.
pub(crate) fn fold_component_ambiguous(comp: &OsStr, normalization_insensitive: bool) -> OsString {
    #[cfg(windows)]
    {
        let _ = normalization_insensitive;
        fold_windows_os_str(comp)
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        OsString::from_vec(fold_unicode_bytes(
            comp.as_bytes(),
            true,
            normalization_insensitive,
        ))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        #[cfg(test)]
        {
            use std::os::unix::ffi::{OsStrExt, OsStringExt};
            OsString::from_vec(fold_unicode_bytes(
                comp.as_bytes(),
                true,
                normalization_insensitive,
            ))
        }
        #[cfg(not(test))]
        {
            let _ = normalization_insensitive;
            comp.to_os_string()
        }
    }
}

fn push_normal_component(buf: &mut OsString, comp: &OsStr) {
    if !buf.is_empty()
        && !buf
            .as_encoded_bytes()
            .last()
            .is_some_and(|byte| std::path::is_separator(char::from(*byte)))
    {
        buf.push(std::path::MAIN_SEPARATOR_STR);
    }
    buf.push(comp);
}

/// Builds the exact canonical path, the policy-folded virtual key, and the relative missing
/// directory tail (`PathBuf`, empty when parent exists) in O(path_len) time and memory.
///
/// `canonical_ancestor` is kept exact because the OS canonicalizer already resolves case- and
/// normalization-insensitive existing ancestors to a single on-disk spelling while keeping
/// distinct case-sensitive ancestor directories separate.
pub(crate) fn build_virtual_path_parts(
    canonical_ancestor: &Path,
    missing_tail: &[&OsStr],
    leaf: &OsStr,
    policy: DirPolicy,
) -> (OsString, VirtualKey, OsString) {
    let tail_bytes: usize = missing_tail
        .iter()
        .map(|c| c.as_encoded_bytes().len() + 1)
        .sum();
    let total_est = canonical_ancestor
        .as_os_str()
        .as_encoded_bytes()
        .len()
        .saturating_add(tail_bytes)
        .saturating_add(leaf.as_encoded_bytes().len())
        .saturating_add(2);

    let mut exact = OsString::with_capacity(total_est);
    exact.push(canonical_ancestor.as_os_str());
    let mut key_buf = OsString::with_capacity(total_est);
    key_buf.push(canonical_ancestor.as_os_str());
    let mut rel_tail = OsString::with_capacity(tail_bytes);
    for (idx, &comp) in missing_tail.iter().enumerate() {
        push_normal_component(&mut exact, comp);
        push_normal_component(&mut rel_tail, comp);
        let folded = fold_component(
            comp,
            policy.component_case_sensitive(idx == 0),
            policy.normalization_insensitive,
        );
        push_normal_component(&mut key_buf, &folded);
    }

    push_normal_component(&mut exact, leaf);
    let folded_leaf = fold_component(
        leaf,
        policy.component_case_sensitive(missing_tail.is_empty()),
        policy.normalization_insensitive,
    );
    push_normal_component(&mut key_buf, &folded_leaf);

    (exact, VirtualKey(key_buf), rel_tail)
}

/// Builds a case-folded key for ambiguity detection when `policy` contains `Unknown`.
pub(crate) fn build_ambiguous_key(
    canonical_ancestor: &Path,
    missing_tail: &[&OsStr],
    leaf: &OsStr,
    normalization_insensitive: bool,
) -> VirtualKey {
    let mut key_buf = canonical_ancestor.as_os_str().to_os_string();
    for &comp in missing_tail {
        let folded = fold_component_ambiguous(comp, normalization_insensitive);
        push_normal_component(&mut key_buf, &folded);
    }
    let folded_leaf = fold_component_ambiguous(leaf, normalization_insensitive);
    push_normal_component(&mut key_buf, &folded_leaf);
    VirtualKey(key_buf)
}

/// Verifies that `actual_tail` (relative components observed on disk under `canonical_ancestor`)
/// matches `expected_tail` component-by-component under `policy`.
pub(crate) fn tail_matches_policy(
    actual_tail: &Path,
    expected_tail: &Path,
    policy: DirPolicy,
) -> bool {
    let mut actual = actual_tail.components();
    let mut expected = expected_tail.components();
    let mut idx = 0usize;
    loop {
        match (actual.next(), expected.next()) {
            (Some(std::path::Component::Normal(obs)), Some(std::path::Component::Normal(exp))) => {
                let case = policy.component_case_sensitive(idx == 0);
                let obs_f = fold_component(obs, case, policy.normalization_insensitive);
                let exp_f = fold_component(exp, case, policy.normalization_insensitive);
                if obs_f != exp_f {
                    return false;
                }
                idx += 1;
            }
            (None, None) => return true,
            _ => return false,
        }
    }
}

trait EdgeKey {
    fn parent(&self) -> usize;
    fn name(&self) -> &OsStr;
}

impl PartialEq for dyn EdgeKey + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parent() == other.parent() && self.name() == other.name()
    }
}

impl Eq for dyn EdgeKey + '_ {}

impl Hash for dyn EdgeKey + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parent().hash(state);
        self.name().hash(state);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OwnedEdge {
    parent: usize,
    name: OsString,
}

impl Hash for OwnedEdge {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parent.hash(state);
        self.name.hash(state);
    }
}

impl EdgeKey for OwnedEdge {
    fn parent(&self) -> usize {
        self.parent
    }

    fn name(&self) -> &OsStr {
        self.name.as_os_str()
    }
}

impl<'a> Borrow<dyn EdgeKey + 'a> for OwnedEdge {
    fn borrow(&self) -> &(dyn EdgeKey + 'a) {
        self
    }
}

struct RefEdge<'a> {
    parent: usize,
    name: &'a OsStr,
}

impl EdgeKey for RefEdge<'_> {
    fn parent(&self) -> usize {
        self.parent
    }

    fn name(&self) -> &OsStr {
        self.name
    }
}

/// Compact O(path_len) trie of virtually created missing directories, charging every root, edge,
/// and hash-table growth into the Phase-1 work lease before allocating.
pub(crate) struct DirTrie {
    roots: HashMap<VirtualKey, usize>,
    children: HashMap<OwnedEdge, usize>,
    next_id: usize,
}

impl DirTrie {
    pub(crate) fn new() -> Self {
        Self {
            roots: HashMap::new(),
            children: HashMap::new(),
            next_id: 0,
        }
    }

    /// Inserts all missing directory components from `missing_tail` (a relative path of normal
    /// components) beneath `root` (exact canonical existing ancestor), folding per `policy` and
    /// leasing hash-table and string growth before allocating.
    pub(crate) fn insert_chain(
        &mut self,
        root: &OsStr,
        missing_tail: &Path,
        policy: DirPolicy,
        lease: &mut Lease,
        retained: &mut usize,
        memory_limit: usize,
    ) -> io::Result<()> {
        if missing_tail.as_os_str().is_empty() {
            return Ok(());
        }
        let mut node_id = if let Some(&id) = self.roots.get(root) {
            id
        } else {
            let root_bytes = root.as_encoded_bytes().len();
            let pre_peak = retained
                .checked_add(root_bytes)
                .ok_or_else(|| trie_oom(memory_limit))?;
            if !lease.try_resize(pre_peak) {
                return Err(trie_oom(memory_limit));
            }
            let root_key = VirtualKey(root.to_os_string());
            let root_cap = root_key.capacity();
            let id = self.next_id;
            self.next_id += 1;
            leased_hashmap_insert(
                &mut self.roots,
                root_key,
                id,
                MapInsertCharge {
                    new_heap: root_cap,
                    replaced_heap: 0,
                },
                lease,
                retained,
                memory_limit,
            )?;
            id
        };

        for (idx, comp) in missing_tail.components().enumerate() {
            let std::path::Component::Normal(raw) = comp else {
                continue;
            };
            let raw_bytes = fold_component_peak_bytes(raw);
            let pre_peak = retained
                .checked_add(raw_bytes)
                .ok_or_else(|| trie_oom(memory_limit))?;
            if !lease.try_resize(pre_peak) {
                return Err(trie_oom(memory_limit));
            }
            let folded = fold_component(
                raw,
                policy.component_case_sensitive(idx == 0),
                policy.normalization_insensitive,
            );
            let lookup = RefEdge {
                parent: node_id,
                name: folded.as_os_str(),
            };
            if let Some(&child_id) = self.children.get(&lookup as &dyn EdgeKey) {
                drop(folded);
                lease.shrink_to(*retained);
                node_id = child_id;
                continue;
            }
            let comp_cap = folded.capacity();
            let child_id = self.next_id;
            self.next_id += 1;
            leased_hashmap_insert(
                &mut self.children,
                OwnedEdge {
                    parent: node_id,
                    name: folded,
                },
                child_id,
                MapInsertCharge {
                    new_heap: comp_cap,
                    replaced_heap: 0,
                },
                lease,
                retained,
                memory_limit,
            )?;
            node_id = child_id;
        }
        Ok(())
    }

    /// Returns true if `(root, parent_components, leaf)` names a directory created by an earlier
    /// section in this patch.
    pub(crate) fn contains_path(
        &self,
        root: &OsStr,
        missing_tail: &Path,
        leaf: &OsStr,
        policy: DirPolicy,
    ) -> bool {
        let Some(&mut_id) = self.roots.get(root) else {
            return false;
        };
        let mut cur = mut_id;
        let mut count = 0usize;
        for comp in missing_tail.components() {
            let std::path::Component::Normal(raw) = comp else {
                continue;
            };
            let folded = fold_component(
                raw,
                policy.component_case_sensitive(count == 0),
                policy.normalization_insensitive,
            );
            let lookup = RefEdge {
                parent: cur,
                name: folded.as_os_str(),
            };
            let Some(&next) = self.children.get(&lookup as &dyn EdgeKey) else {
                return false;
            };
            cur = next;
            count += 1;
        }
        let folded_leaf = fold_component(
            leaf,
            policy.component_case_sensitive(count == 0),
            policy.normalization_insensitive,
        );
        let leaf_lookup = RefEdge {
            parent: cur,
            name: folded_leaf.as_os_str(),
        };
        self.children.contains_key(&leaf_lookup as &dyn EdgeKey)
    }
}

fn trie_oom(memory_limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        format!("Server active memory budget ({memory_limit} bytes) is full while applying patch."),
    )
}
