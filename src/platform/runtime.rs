//! Who this server is and where its daemon keeps its state: the build ID, the namespace, the
//! runtime directory and its endpoint, the locks that serialize starters, and the cached image a
//! daemon is started from.

use crate::env::LaunchContext;
use crate::transport;
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Reports whether a process with this PID exists.
#[cfg(any(target_os = "linux", windows))]
pub fn is_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // SAFETY: signal 0 only checks for existence and permission.
        let exists = unsafe { libc::kill(pid as i32, 0) } == 0;
        exists || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{
            CloseHandle, ERROR_INVALID_PARAMETER, GetLastError, WAIT_OBJECT_0,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
        };
        // SAFETY: the handle is checked, waited without blocking, and closed.
        unsafe {
            let handle = OpenProcess(PROCESS_SYNCHRONIZE, 0, pid);
            if handle.is_null() {
                // Only an absent PID proves its old owner's directory is unused.
                return GetLastError() != ERROR_INVALID_PARAMETER;
            }
            let alive = WaitForSingleObject(handle, 0) != WAIT_OBJECT_0;
            CloseHandle(handle);
            alive
        }
    }
}

/// How long a start waits for a daemon to answer, from the first connect to the last.
pub const START_WAIT: Duration = Duration::from_secs(10);
/// How often a waiting start looks again.
const POLL: Duration = Duration::from_millis(50);
/// A cached image older than this, and not the one in use, is swept.
#[cfg(any(windows, target_os = "linux", target_os = "android"))]
const CACHE_AGE: Duration = Duration::from_secs(60);
/// How many bytes of the image are hashed at a time.
const HASH_CHUNK: usize = 1 << 20;
/// The lock file that serializes starters over the image cache, which the cache never deletes.
pub const CACHE_LOCK: &str = "cache.lock";
/// The lock files a namespace directory keeps, which a sweep never deletes.
pub const STARTUP_LOCK: &str = "startup.lock";
pub const DAEMON_LOCK: &str = "daemon.lock";

/// What a daemon is known by: the image it runs and the namespace it serves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub build: String,
    pub namespace: String,
}

/// Where a namespace keeps its state.
#[derive(Clone, Debug)]
pub struct Paths {
    pub root: PathBuf,
    pub ns: PathBuf,
    pub endpoint: OsString,
}

#[cfg(target_os = "freebsd")]
impl Paths {
    /// Prepares the removable short socket leaf while this namespace's daemon lock is held.
    pub fn prepare_listener(&self, _daemon_lock: &Lock) -> io::Result<()> {
        if let Some(leaf) = Path::new(&self.endpoint)
            .parent()
            .filter(|parent| *parent != self.ns)
        {
            // The private leaf blocks retained search handles for the shared short directory.
            create_private(leaf)?;
        }
        Ok(())
    }
}

/// The running image's path: the kernel's own view of it on Linux/Android, so a replaced file on
/// disk does not change what is hashed.
pub fn image_path() -> io::Result<PathBuf> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    return Ok(PathBuf::from("/proc/self/exe"));
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    std::env::current_exe()
}

/// The lowercase hex SHA-256 of this running image.
pub fn build_id() -> io::Result<String> {
    build_id_of(&image_path()?)
}

/// The namespace one build and scope share: the first 16 hex characters of their SHA-256.
fn namespace_of(build: &str, scope: &[u8]) -> String {
    let full = digest(&[build.as_bytes(), b"\0", scope]);
    full[..16].to_owned()
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn digest(parts: &[&[u8]]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update(part);
    }
    hex(hasher.finalize().as_slice())
}

/// This image's build, and the namespace its daemon serves: `FASTEXEC_NAMESPACE` when the launch
/// context has one, else the canonical path of the image, so two copies of one image share a
/// daemon only when asked to.
pub fn identity(launch: &LaunchContext) -> io::Result<Identity> {
    identity_with_namespace(launch, None)
}

/// Same as [`identity`], allowing an explicit namespace override (e.g. `--namespace`).
pub fn identity_with_namespace(
    launch: &LaunchContext,
    namespace_override: Option<&std::ffi::OsStr>,
) -> io::Result<Identity> {
    let build = build_id()?;
    // The scope is hashed as the OS bytes it is, so two names that only differ outside UTF-8
    // still get a namespace each.
    let raw_ns = namespace_override
        .filter(|value| !value.is_empty())
        .or_else(|| {
            launch
                .var("FASTEXEC_NAMESPACE")
                .filter(|value| !value.is_empty())
        });
    let scope: Vec<u8> = match raw_ns {
        Some(value) => value.as_encoded_bytes().to_vec(),
        None => std::fs::canonicalize(image_path()?)?
            .as_os_str()
            .as_encoded_bytes()
            .to_vec(),
    };
    Ok(Identity {
        build: build.clone(),
        namespace: namespace_of(&build, &scope),
    })
}

/// Tests point the runtime at a directory of their own; a release build never does.
fn test_root() -> Option<PathBuf> {
    if !cfg!(debug_assertions) {
        return None;
    }
    std::env::var_os("FASTEXEC_TEST_RUNTIME_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
}

#[cfg(any(windows, test))]
fn platform_root_for(local: &std::ffi::OsStr, elevated: bool) -> PathBuf {
    let name = if elevated {
        "fastexec-elevated"
    } else {
        "fastexec"
    };
    PathBuf::from(local).join(name)
}

#[cfg(windows)]
fn platform_root() -> io::Result<PathBuf> {
    let local = std::env::var_os("LOCALAPPDATA").ok_or_else(|| {
        io::Error::other("LOCALAPPDATA is not set, so there is no runtime directory to use")
    })?;
    Ok(platform_root_for(&local, transport::is_elevated()?))
}

#[cfg(unix)]
fn platform_root() -> io::Result<PathBuf> {
    match std::env::var_os("XDG_RUNTIME_DIR").filter(|dir| !dir.is_empty()) {
        Some(dir) => {
            let root = PathBuf::from(dir);
            #[cfg(target_os = "android")]
            return Ok(root.join(format!("fastexec-{}", user_id())));
            #[cfg(not(target_os = "android"))]
            Ok(root.join("fastexec"))
        }
        None => Ok(std::env::temp_dir().join(format!("fastexec-{}", user_id()))),
    }
}

#[cfg(unix)]
fn user_id() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

/// Creates a private directory, validating an existing leaf instead of trusting its parent.
pub(crate) fn create_private(dir: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        if let Some(parent) = dir.parent() {
            std::fs::create_dir_all(parent)?;
        }
        match create_private_new(dir) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                create_private_windows_check(dir)
            }
            Err(error) => Err(error),
        }
    }
    #[cfg(target_os = "macos")]
    {
        private_macos::create_all(dir)
    }
    #[cfg(target_os = "freebsd")]
    {
        crate::platform::freebsd_fs::create_private_all(dir)
    }
    #[cfg(all(unix, not(any(target_os = "macos", target_os = "freebsd"))))]
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(dir)?;
        create_private_unix_check(dir)
    }
}

/// Atomically reserves a new private directory. Existing names, including links, are errors;
/// callers choosing random names can retry without ever adopting someone else's directory.
pub(crate) fn create_private_new(dir: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        create_private_directory(dir)?;
        create_private_windows_check(dir)
    }
    #[cfg(target_os = "macos")]
    {
        private_macos::create_leaf(dir)
    }
    #[cfg(target_os = "freebsd")]
    {
        crate::platform::freebsd_fs::create_private_directory(dir)
    }
    #[cfg(all(unix, not(any(target_os = "macos", target_os = "freebsd"))))]
    {
        let mut builder = std::fs::DirBuilder::new();
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(dir)?;
        create_private_unix_check(dir)
    }
}

/// Darwin ACL grants are evaluated independently of mode bits. Creating mode 0700 and then
/// removing an inherited ACL is too late: another user could already have opened the directory.
#[cfg(target_os = "macos")]
mod private_macos {
    use std::ffi::{CString, c_void};
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;
    use std::path::Path;

    // Public Darwin <sys/acl.h>/<sys/fcntl.h> APIs not currently exposed by Rust libc.
    const FILESEC_MODE: libc::c_int = 4;
    const FILESEC_ACL: libc::c_int = 5;
    const ACL_TYPE_EXTENDED: libc::c_int = 0x100;
    const ACL_FIRST_ENTRY: libc::c_int = 0;
    const ACL_FLAG_NO_INHERIT: libc::c_int = 1 << 17;

    unsafe extern "C" {
        fn acl_init(count: libc::c_int) -> *mut c_void;
        fn acl_free(object: *mut c_void) -> libc::c_int;
        fn acl_get_flagset_np(object: *mut c_void, flags: *mut *mut c_void) -> libc::c_int;
        fn acl_add_flag_np(flags: *mut c_void, flag: libc::c_int) -> libc::c_int;
        fn acl_get_fd_np(fd: libc::c_int, kind: libc::c_int) -> *mut c_void;
        fn acl_get_entry(
            acl: *mut c_void,
            entry_id: libc::c_int,
            entry: *mut *mut c_void,
        ) -> libc::c_int;
        fn filesec_init() -> *mut c_void;
        fn filesec_free(security: *mut c_void);
        fn filesec_set_property(
            security: *mut c_void,
            property: libc::c_int,
            value: *const c_void,
        ) -> libc::c_int;
        fn mkdirx_np(path: *const libc::c_char, security: *mut c_void) -> libc::c_int;
    }

    struct Acl(*mut c_void);
    impl Drop for Acl {
        fn drop(&mut self) {
            // SAFETY: this object was allocated by acl_init or acl_get_fd_np and is owned once.
            unsafe { acl_free(self.0) };
        }
    }

    struct Security(*mut c_void);
    impl Drop for Security {
        fn drop(&mut self) {
            // SAFETY: this filesec_init allocation and its copied ACL are owned once.
            unsafe { filesec_free(self.0) };
        }
    }

    pub(super) fn create_leaf(dir: &Path) -> io::Result<()> {
        let path = CString::new(dir.as_os_str().as_bytes())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        // SAFETY: zero requests an empty ACL; allocation failure is reported as null.
        let acl = unsafe { acl_init(0) };
        if acl.is_null() {
            return Err(io::Error::last_os_error());
        }
        let acl = Acl(acl);
        let mut flags = std::ptr::null_mut();
        // SAFETY: the live ACL owns the returned flagset; setting NO_INHERIT suppresses the
        // parent ACE merge inside the kernel's kauth_acl_inherit during mkdir itself.
        if unsafe { acl_get_flagset_np(acl.0, &mut flags) } != 0
            || unsafe { acl_add_flag_np(flags, ACL_FLAG_NO_INHERIT) } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: this API has no arguments and returns a newly allocated descriptor.
        let security = unsafe { filesec_init() };
        if security.is_null() {
            return Err(io::Error::last_os_error());
        }
        let security = Security(security);
        let mode: libc::mode_t = 0o700;
        // SAFETY: MODE takes a mode_t pointer and ACL takes an acl_t pointer. filesec copies the
        // ACL, so both RAII allocations remain independently owned throughout the mkdir call.
        if unsafe {
            filesec_set_property(security.0, FILESEC_MODE, std::ptr::addr_of!(mode).cast())
        } != 0
            || unsafe {
                filesec_set_property(security.0, FILESEC_ACL, std::ptr::addr_of!(acl.0).cast())
            } != 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the terminated path and complete mode/ACL descriptor live through the call.
        if unsafe { mkdirx_np(path.as_ptr(), security.0) } != 0 {
            return Err(io::Error::last_os_error());
        }
        check(dir)
    }

    // Existing ancestors keep normal path semantics, including a caller-selected parent
    // symlink. Every missing ancestor is created privately, just as the Unix recursive builder.
    fn parents(dir: &Path) -> io::Result<()> {
        match std::fs::metadata(dir) {
            Ok(metadata) if metadata.is_dir() => return Ok(()),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotADirectory,
                    format!("{} is not a directory", dir.display()),
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if let Some(parent) = dir.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            parents(parent)?;
        }
        match create_leaf(dir) {
            Ok(()) => Ok(()),
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists
                    && std::fs::metadata(dir).is_ok_and(|metadata| metadata.is_dir()) =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub(super) fn create_all(dir: &Path) -> io::Result<()> {
        if let Some(parent) = dir.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            parents(parent)?;
        }
        match create_leaf(dir) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => check(dir),
            Err(error) => Err(error),
        }
    }

    pub(super) fn check(dir: &Path) -> io::Result<()> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(dir)?;
        crate::platform::private_unix::check_metadata(dir, &file.metadata()?)?;
        check_acl(&file, dir)
    }

    fn check_acl(file: &File, dir: &Path) -> io::Result<()> {
        let fd = file.as_raw_fd();
        let refuse = |reason: &str| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("{} is not a private directory: {reason}", dir.display()),
            )
        };
        // SAFETY: statfs is a plain C output structure and fd belongs to a live directory.
        let mut filesystem: libc::statfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstatfs(fd, &mut filesystem) } != 0 {
            return Err(io::Error::last_os_error());
        }
        if filesystem.f_flags & libc::MNT_IGNORE_OWNERSHIP as u32 != 0 {
            return Err(refuse("its volume ignores file ownership and permissions"));
        }
        // SAFETY: the descriptor is live. Reset errno to distinguish an indeterminate result
        // from a real error; neither is proof that ACL enforcement is absent.
        let extended = unsafe {
            *libc::__error() = 0;
            libc::fpathconf(fd, libc::_PC_EXTENDED_SECURITY_NP)
        };
        if extended == 0 {
            return Ok(());
        }
        if extended < 0 {
            return Err(refuse("extended ACL support could not be determined"));
        }
        // SAFETY: fd is live and ACL_TYPE_EXTENDED is the supported Darwin ACL flavor.
        let acl = unsafe { acl_get_fd_np(fd, ACL_TYPE_EXTENDED) };
        if acl.is_null() {
            let error = io::Error::last_os_error();
            // Darwin's fstatx/filesec reports ENOENT for an absent ACL on a live descriptor.
            return if error.raw_os_error() == Some(libc::ENOENT) {
                Ok(())
            } else {
                Err(error)
            };
        }
        let acl = Acl(acl);
        let mut entry = std::ptr::null_mut();
        // SAFETY: acl is a live returned allocation and entry is a writable output pointer.
        let found = unsafe { acl_get_entry(acl.0, ACL_FIRST_ENTRY, &mut entry) };
        // Darwin returns 0 for an entry and -1/EINVAL for the end, unlike Linux's 1/0 convention.
        if found == 0 {
            return Err(refuse(
                "its extended ACL contains access entries despite mode 0700",
            ));
        }
        let error = io::Error::last_os_error();
        if found == -1 && error.raw_os_error() == Some(libc::EINVAL) {
            Ok(())
        } else {
            Err(error)
        }
    }
}

/// Creates the leaf with a protected DACL whose user-only ACE its children inherit.
#[cfg(windows)]
fn create_private_directory(dir: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::CreateDirectoryW;

    let wide: Vec<u16> = dir.as_os_str().encode_wide().chain([0]).collect();
    let attributes =
        crate::transport::SecurityAttributes::owner_only(true, transport::is_elevated()?)?;
    let created = attributes.with_raw(|raw| {
        // SAFETY: the path is terminated and the attributes live throughout CreateDirectoryW.
        unsafe {
            CreateDirectoryW(
                wide.as_ptr(),
                raw.cast::<windows_sys::Win32::Security::SECURITY_ATTRIBUTES>()
                    .cast_const(),
            )
        }
    });
    if created == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// LocalAlloc-backed security data returned by the Windows security APIs.
#[cfg(windows)]
struct SecurityData(windows_sys::Win32::Foundation::HLOCAL);

#[cfg(windows)]
impl Drop for SecurityData {
    fn drop(&mut self) {
        // SAFETY: each non-null allocation returned by a security API is owned and freed once.
        unsafe { windows_sys::Win32::Foundation::LocalFree(self.0) };
    }
}

#[cfg(windows)]
unsafe fn windows_ace_bytes(
    acl: *const windows_sys::Win32::Security::ACL,
    index: u16,
    _allocation: &SecurityData,
) -> io::Result<(windows_sys::Win32::Security::ACE_HEADER, &[u8])> {
    use windows_sys::Win32::Security::{ACE_HEADER, ACL, GetAce};

    let mut ace = std::ptr::null_mut();
    // SAFETY: the caller passes an initialized ACL from this GetSecurityInfo allocation.
    if unsafe { GetAce(acl, u32::from(index), &mut ace) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: this is the initialized ACL header in the live allocation.
    let acl_size = usize::from(unsafe { (*acl).AclSize });
    let malformed = || io::Error::new(io::ErrorKind::InvalidData, "invalid Windows access rule");
    let remaining = ace
        .addr()
        .checked_sub(acl.addr())
        .filter(|offset| {
            *offset >= std::mem::size_of::<ACL>()
                && offset.is_multiple_of(std::mem::align_of::<u32>())
        })
        .and_then(|offset| acl_size.checked_sub(offset))
        .ok_or_else(malformed)?;
    let header_size = std::mem::size_of::<ACE_HEADER>();
    if remaining < header_size {
        return Err(malformed());
    }
    // SAFETY: the header fits in the ACL allocation.
    let header = unsafe { ace.cast::<ACE_HEADER>().read_unaligned() };
    let size = usize::from(header.AceSize);
    if size < header_size || size > remaining {
        return Err(malformed());
    }
    // SAFETY: this ACE lies entirely within the live allocation borrowed by _allocation.
    Ok((header, unsafe {
        std::slice::from_raw_parts(ace.cast(), size)
    }))
}

#[cfg(windows)]
fn windows_ace_sid(bytes: &[u8], offset: usize) -> Option<&[u8]> {
    use windows_sys::Win32::Security::SID;
    use windows_sys::Win32::System::SystemServices::{SID_MAX_SUB_AUTHORITIES, SID_REVISION};

    let sid = bytes.get(offset..)?;
    let header_size = std::mem::offset_of!(SID, SubAuthority);
    (sid.len() >= header_size
        && u32::from(sid[0]) == SID_REVISION
        && u32::from(sid[1]) <= SID_MAX_SUB_AUTHORITIES
        && sid.len() == header_size + usize::from(sid[1]) * std::mem::size_of::<u32>())
    .then_some(sid)
}

#[cfg(windows)]
fn sid_text(sid: windows_sys::Win32::Security::PSID) -> io::Result<String> {
    use windows_sys::Win32::Security::Authorization::ConvertSidToStringSidW;
    let mut text = std::ptr::null_mut();
    // SAFETY: sid is part of a live OS-returned security descriptor; the API allocates text.
    if unsafe { ConvertSidToStringSidW(sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let _allocation = SecurityData(text.cast());
    let mut length = 0;
    // SAFETY: a successful ConvertSidToStringSidW returns a NUL-terminated UTF-16 allocation.
    unsafe {
        while *text.add(length) != 0 {
            length += 1;
        }
        Ok(String::from_utf16_lossy(std::slice::from_raw_parts(
            text, length,
        )))
    }
}

/// Inspect the opened directory itself, without following a final reparse point. Administrators
/// and SYSTEM are trusted OS principals (they can already take ownership); no ordinary other
/// user may own or access the directory. Creator/owner ACEs are safe to inherit to its children.
#[cfg(windows)]
pub(crate) fn create_private_windows_check(dir: &Path) -> io::Result<()> {
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
    use windows_sys::Win32::Security::{
        ACCESS_ALLOWED_ACE, DACL_SECURITY_INFORMATION, LABEL_SECURITY_INFORMATION,
        OWNER_SECURITY_INFORMATION, SYSTEM_MANDATORY_LABEL_ACE,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_ATTRIBUTES, READ_CONTROL,
    };

    use windows_sys::Win32::System::SystemServices::{
        ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE, SYSTEM_MANDATORY_LABEL_ACE_TYPE,
    };

    let file = std::fs::OpenOptions::new()
        .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(dir)?;
    let metadata = file.metadata()?;
    let refuse = |reason: &str| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is not a private directory: {reason}", dir.display()),
        )
    };
    if !metadata.is_dir() || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(refuse("the leaf is not a real directory"));
    }
    let elevated = transport::is_elevated()?;
    let mut info = OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION;
    if elevated {
        info |= LABEL_SECURITY_INFORMATION;
    }
    let mut owner = std::ptr::null_mut();
    let mut dacl = std::ptr::null_mut();
    let mut sacl = std::ptr::null_mut();
    let mut descriptor = std::ptr::null_mut();
    // SAFETY: file owns the handle; output pointers are initialized by GetSecurityInfo, whose
    // returned allocation keeps the owner SID, DACL, and SACL alive until it is freed.
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            info,
            &mut owner,
            std::ptr::null_mut(),
            &mut dacl,
            if elevated {
                &mut sacl
            } else {
                std::ptr::null_mut()
            },
            &mut descriptor,
        )
    };
    if status != 0 {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    let allocation = SecurityData(descriptor);
    let user = transport::user_sid()?;
    let privileged = |sid: &str| sid == user || matches!(sid, "S-1-5-18" | "S-1-5-32-544");
    if owner.is_null() || !privileged(&sid_text(owner)?) {
        return Err(refuse("it belongs to another user"));
    }
    if dacl.is_null() {
        return Err(refuse("its DACL grants unrestricted access"));
    }
    // SAFETY: GetSecurityInfo returned an initialized ACL in the still-live descriptor.
    let count = unsafe { (*dacl).AceCount };
    for index in 0..count {
        // SAFETY: GetSecurityInfo returned this non-null DACL in allocation.
        let (header, ace) = unsafe { windows_ace_bytes(dacl, index, &allocation)? };
        if u32::from(header.AceType) == ACCESS_DENIED_ACE_TYPE {
            continue;
        }
        if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE {
            return Err(refuse("its DACL contains an unsupported access rule"));
        }
        let offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
        let sid = windows_ace_sid(ace, offset)
            .ok_or_else(|| refuse("its DACL contains an invalid SID"))?;
        let sid = sid_text(sid.as_ptr().cast_mut().cast())?;
        if !privileged(&sid) && !matches!(sid.as_str(), "S-1-3-0" | "S-1-3-4") {
            return Err(refuse("its DACL grants access to another user"));
        }
    }
    if elevated {
        if sacl.is_null() {
            return Err(refuse("it lacks a High Mandatory Integrity Label"));
        }
        // SAFETY: GetSecurityInfo returned an initialized SACL in the still-live descriptor.
        let sacl_count = unsafe { (*sacl).AceCount };
        let mut has_high_label = false;
        for index in 0..sacl_count {
            // SAFETY: GetSecurityInfo returned this non-null SACL in allocation.
            let (header, ace) = unsafe { windows_ace_bytes(sacl, index, &allocation)? };
            if header.AceType != SYSTEM_MANDATORY_LABEL_ACE_TYPE as u8 {
                continue;
            }
            if has_high_label {
                return Err(refuse("it has multiple Mandatory Integrity Labels"));
            }
            let offset = std::mem::offset_of!(SYSTEM_MANDATORY_LABEL_ACE, SidStart);
            let sid = windows_ace_sid(ace, offset)
                .ok_or_else(|| refuse("its Mandatory Integrity Label contains an invalid SID"))?;
            let mask = u32::from_le_bytes(
                ace[std::mem::offset_of!(SYSTEM_MANDATORY_LABEL_ACE, Mask)..offset]
                    .try_into()
                    .unwrap(),
            );
            if !private_windows_label(
                &sid_text(sid.as_ptr().cast_mut().cast())?,
                header.AceFlags,
                mask,
            ) {
                return Err(refuse(
                    "its Mandatory Integrity Label does not protect the directory and its children",
                ));
            }
            has_high_label = true;
        }
        if !has_high_label {
            return Err(refuse("it lacks a High Mandatory Integrity Label"));
        }
    }
    Ok(())
}

#[cfg(windows)]
fn private_windows_label(sid: &str, flags: u8, policy: u32) -> bool {
    use windows_sys::Win32::Security::{
        CONTAINER_INHERIT_ACE, INHERIT_ONLY_ACE, NO_PROPAGATE_INHERIT_ACE, OBJECT_INHERIT_ACE,
    };
    use windows_sys::Win32::System::SystemServices::{
        SECURITY_MANDATORY_HIGH_RID, SYSTEM_MANDATORY_LABEL_NO_READ_UP,
        SYSTEM_MANDATORY_LABEL_NO_WRITE_UP,
    };

    let inherited_by_children = (CONTAINER_INHERIT_ACE | OBJECT_INHERIT_ACE) as u8;
    let ineffective = (INHERIT_ONLY_ACE | NO_PROPAGATE_INHERIT_ACE) as u8;
    let required = SYSTEM_MANDATORY_LABEL_NO_READ_UP | SYSTEM_MANDATORY_LABEL_NO_WRITE_UP;
    flags & inherited_by_children == inherited_by_children
        && flags & ineffective == 0
        && policy & required == required
        && sid
            .strip_prefix("S-1-16-")
            .and_then(|value| value.parse::<u32>().ok())
            .is_some_and(|rid| rid >= SECURITY_MANDATORY_HIGH_RID as u32)
}

/// Checks that what is at `dir` is a real directory this user owns with mode 0700.
#[cfg(unix)]
pub(crate) fn create_private_unix_check(dir: &Path) -> io::Result<()> {
    #[cfg(target_os = "freebsd")]
    {
        crate::platform::freebsd_fs::check_private_directory(dir)
    }
    #[cfg(target_os = "macos")]
    {
        private_macos::check(dir)
    }
    #[cfg(not(any(target_os = "freebsd", target_os = "macos")))]
    {
        crate::platform::private_unix::check_metadata(dir, &std::fs::symlink_metadata(dir)?)
    }
}

/// A namespace is exactly 16 lowercase hex characters, which is what an identity produces and
/// what a sweep looks for.
pub fn valid_namespace(namespace: &str) -> bool {
    namespace.len() == 16
        && namespace
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The runtime paths of `namespace`, with the namespace directory created.
pub fn paths(namespace: &str) -> io::Result<Paths> {
    if !valid_namespace(namespace) {
        return Err(io::Error::other(format!(
            "{namespace:?} is not a namespace: 16 lowercase hex characters"
        )));
    }
    let root = test_root().map_or_else(platform_root, Ok)?;
    #[cfg(windows)]
    {
        let ns = root.join("ns").join(namespace);
        create_private(&root)?;
        create_private(&ns)?;
        let endpoint = endpoint(namespace)?;
        Ok(Paths { root, ns, endpoint })
    }
    #[cfg(unix)]
    unix_paths(&root, namespace, &short_endpoint_dir())
}

#[cfg(any(windows, test))]
fn endpoint_for(sid: &str, namespace: &str, elevated: bool) -> OsString {
    let user = digest(&[sid.as_bytes()]);
    if elevated {
        OsString::from(format!(r"\\.\pipe\fastexec-{}-e-{namespace}", &user[..16]))
    } else {
        OsString::from(format!(r"\\.\pipe\fastexec-{}-{namespace}", &user[..16]))
    }
}

#[cfg(windows)]
fn endpoint(namespace: &str) -> io::Result<OsString> {
    // Account and elevation keep normal listeners apart. The pipe ACL and peer check
    // enforce access; the name does not authenticate the listener.
    let sid = transport::user_sid()?;
    Ok(endpoint_for(&sid, namespace, transport::is_elevated()?))
}

#[cfg(unix)]
fn short_endpoint_dir() -> PathBuf {
    #[cfg(target_os = "android")]
    {
        std::env::temp_dir().join(format!("fastexec-{}", user_id()))
    }
    #[cfg(not(target_os = "android"))]
    {
        Path::new("/tmp").join(format!("fastexec-{}", user_id()))
    }
}

#[cfg(unix)]
fn short_socket(dir: &Path, key: &str) -> PathBuf {
    #[cfg(target_os = "freebsd")]
    return dir.join(key).join("sock");
    #[cfg(not(target_os = "freebsd"))]
    dir.join(format!("{key}.sock"))
}

#[cfg(unix)]
fn short_socket_key(canonical_root: &Path, namespace: &str) -> String {
    let full = digest(&[
        canonical_root.as_os_str().as_encoded_bytes(),
        b"\0",
        namespace.as_bytes(),
    ]);
    full[..16].to_owned()
}

#[cfg(unix)]
fn canonical_runtime_root(root: &Path) -> io::Result<PathBuf> {
    // Resolve the existing prefix without making the missing suffix. Both path selection and
    // socket length validation must finish before an overlong request can create directories.
    for ancestor in root.ancestors() {
        match std::fs::canonicalize(ancestor) {
            Ok(prefix) => {
                let suffix = root.strip_prefix(ancestor).expect("runtime ancestor");
                if suffix
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "the missing part of the runtime path must not contain '..'",
                    ));
                }
                return if suffix.as_os_str().is_empty() {
                    Ok(prefix)
                } else {
                    Ok(prefix.join(suffix))
                };
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no existing runtime path ancestor",
    ))
}

#[cfg(unix)]
fn unix_paths(selected_root: &Path, namespace: &str, short_dir: &Path) -> io::Result<Paths> {
    if !selected_root.is_absolute() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "the runtime path must be absolute; check XDG_RUNTIME_DIR or TMPDIR",
        ));
    }
    let root = canonical_runtime_root(selected_root)?;
    let ns = root.join("ns").join(namespace);
    let direct = ns.join("sock");
    let use_short = direct.as_os_str().len() > 100;
    if use_short {
        if !short_dir.is_absolute() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the fallback socket directory must be absolute; check TMPDIR",
            ));
        }
        // The key has the same width as the namespace.
        let shape = short_socket(short_dir, namespace);
        if shape.as_os_str().len() > 100 {
            return Err(io::Error::other(format!(
                "fallback socket path {} exceeds the 100-byte Unix socket limit; set a shorter XDG_RUNTIME_DIR or TMPDIR",
                shape.display()
            )));
        }
    }
    // Validate the configured leaf before using its canonical name; a leaf symlink stays refused.
    create_private(selected_root)?;
    if std::fs::canonicalize(selected_root)? != root {
        return Err(io::Error::other(
            "the runtime directory changed while opening it",
        ));
    }
    create_private(&ns)?;
    let endpoint = if use_short {
        let key = short_socket_key(&root, namespace);
        let path = short_socket(short_dir, &key);
        create_private(short_dir)?;
        #[cfg(target_os = "freebsd")]
        match create_private_unix_check(&short_dir.join(&key)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        path
    } else {
        direct
    };
    Ok(Paths {
        root,
        ns,
        endpoint: endpoint.into_os_string(),
    })
}

/// A held file lock: dropping it releases the lock, and the file it holds is what keeps it.
pub struct Lock(#[expect(dead_code, reason = "the file is the lock")] std::fs::File);

impl Lock {
    /// Takes the lock at `path`, or returns `None` when another process holds it. The file is
    /// created if it is missing and never deleted, so the lock always has one inode.
    pub fn try_lock(path: &Path) -> io::Result<Option<Lock>> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(Lock(file))),
            Err(std::fs::TryLockError::WouldBlock) => Ok(None),
            Err(std::fs::TryLockError::Error(error)) => Err(error),
        }
    }
}

/// Verifies the cached daemon image for this build, replacing a missing or damaged copy
/// atomically before returning it.
pub fn cached_exe(root: &Path, build: &str, deadline: Instant) -> io::Result<PathBuf> {
    let dir = root.join("bin");
    prepare_cache_dir(&dir)?;
    // One starter at a time touches the cache: publishing an image, marking it used, and sweeping
    // older ones must not interleave. The lock file stays, so every starter locks one inode.
    let _cache_lock = loop {
        match Lock::try_lock(&dir.join(CACHE_LOCK))? {
            Some(lock) => break lock,
            None if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            None => {
                return Err(io::Error::other(
                    "the image cache is held by another starter",
                ));
            }
        }
    };
    let target = dir.join(format!("{build}{}", std::env::consts::EXE_SUFFIX));
    ensure_cache_image(&target, build, image_path)?;
    // The target is now the newest image in the cache, so another starter's cleanup leaves it.
    touch(&target)?;
    #[cfg(any(windows, target_os = "linux", target_os = "android"))]
    sweep_cache(&dir, &target);
    Ok(target)
}

fn prepare_cache_dir(dir: &Path) -> io::Result<()> {
    // The cache needs its own boundary against retained O_SEARCH handles on FreeBSD
    // and lower-integrity processes on Windows.
    #[cfg(any(windows, target_os = "freebsd"))]
    {
        create_private(dir)
    }
    #[cfg(not(any(windows, target_os = "freebsd")))]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt};

        match std::fs::DirBuilder::new().mode(0o700).create(dir) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let meta = std::fs::symlink_metadata(dir)?;
        // Existing 0755 caches are inside the verified private runtime root.
        if !meta.is_dir() || meta.uid() != user_id() || meta.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("unsafe cached image directory {}", dir.display()),
            ));
        }
        Ok(())
    }
}

fn ensure_cache_image(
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
fn touch(path: &Path) -> io::Result<()> {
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

fn build_id_of(path: &Path) -> io::Result<String> {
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
fn sweep_cache(dir: &Path, keep: &Path) {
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

/// Deletes the state of every namespace that no daemon and no starter holds. A namespace whose
/// locks are held is skipped: its daemon is running or starting.
pub fn sweep(root: &Path, own_namespace: &str) {
    let Ok(entries) = std::fs::read_dir(root.join("ns")) else {
        return;
    };
    #[cfg(unix)]
    let fallback = {
        let short_dir = short_endpoint_dir();
        (short_dir.is_absolute() && create_private_unix_check(&short_dir).is_ok())
            .then_some(short_dir)
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        // Only what an identity can produce is looked at, and only if it is a real directory.
        if name == own_namespace || !valid_namespace(name) {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if !meta.is_dir() {
            continue;
        }
        let dir = entry.path();
        let Ok(Some(_startup)) = Lock::try_lock(&dir.join(STARTUP_LOCK)) else {
            continue;
        };
        let Ok(Some(_daemon)) = Lock::try_lock(&dir.join(DAEMON_LOCK)) else {
            continue;
        };
        // A namespace whose endpoint sits in the short fallback directory keeps it outside `ns`,
        // so deleting the namespace's own entries would leave it behind.
        #[cfg(unix)]
        if let Some(short_dir) = &fallback {
            let key = short_socket_key(root, name);
            let path = short_socket(short_dir, &key);
            #[cfg(target_os = "freebsd")]
            {
                let private = short_dir.join(key);
                if create_private_unix_check(&private).is_ok() {
                    let _ = std::fs::remove_file(&path);
                    let _ = std::fs::remove_dir(private);
                }
            }
            #[cfg(not(target_os = "freebsd"))]
            let _ = std::fs::remove_file(path);
        }
        let Ok(files) = std::fs::read_dir(&dir) else {
            continue;
        };
        for file in files.flatten() {
            let name = file.file_name();
            if name == std::ffi::OsStr::new(STARTUP_LOCK)
                || name == std::ffi::OsStr::new(DAEMON_LOCK)
            {
                continue;
            }
            let path = file.path();
            let _ = if file.file_type().is_ok_and(|kind| kind.is_dir()) {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            };
        }
    }
}

/// Connects to the namespace's daemon, starting one if none answers. The returned lock, when
/// there is one, keeps the start exclusive until the caller has a `Welcome`.
pub async fn connect_or_start(
    identity: &Identity,
    paths: &Paths,
    deadline: Instant,
    extra_args: &[OsString],
) -> Result<(transport::Client, Option<Lock>), String> {
    match connect_until(&paths.endpoint, deadline).await {
        Ok(client) => return Ok((client, None)),
        Err(error) if absent(&error) => {}
        Err(error) => {
            return Err(format!(
                "cannot connect to {}: {error}",
                endpoint_display(paths)
            ));
        }
    }
    // One starter at a time per namespace: the lock is taken here and kept until the caller has
    // its Welcome.
    let startup = take_startup(paths, deadline).await?;
    match connect_until(&paths.endpoint, deadline).await {
        Ok(client) => return Ok((client, Some(startup))),
        Err(error) if absent(&error) => {}
        Err(error) => {
            return Err(format!(
                "cannot connect to {}: {error}",
                endpoint_display(paths)
            ));
        }
    }
    // Everything that touches the cache and starts a process runs on a blocking worker, so the
    // async side holds no state while it does. A worker that outlives the deadline is abandoned:
    // the loop below still ends at the deadline.
    let root = paths.root.clone();
    let namespace = identity.namespace.clone();
    let build = identity.build.clone();
    let extra = extra_args.to_vec();
    let start = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let exe = cached_exe(&root, &build, deadline)
            .map_err(|error| format!("cannot use the cached image: {error}"))?;
        // A daemon started after the deadline would be one nobody waits for.
        if Instant::now() >= deadline {
            return Err(format!(
                "the daemon for namespace {namespace} was not started in time"
            ));
        }
        spawn_daemon(&exe, &namespace, &build, &extra)
    });
    match tokio::time::timeout_at(deadline.into(), start).await {
        Ok(Ok(Ok(()))) => {}
        Ok(Ok(Err(message))) => return Err(message),
        Ok(Err(error)) => return Err(format!("the daemon start did not run: {error}")),
        // Abandoned: the connect loop below ends at the deadline.
        Err(_) => {}
    }
    loop {
        match connect_until(&paths.endpoint, deadline).await {
            Ok(client) => return Ok((client, Some(startup))),
            Err(error) if absent(&error) => {}
            Err(error) => {
                return Err(format!(
                    "cannot connect to {}: {error}",
                    endpoint_display(paths)
                ));
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "the daemon for namespace {} did not answer within {} s; see {}",
                identity.namespace,
                START_WAIT.as_secs(),
                paths.ns.join("daemon.log").display()
            ));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// Whether a connect error says that nothing is listening, rather than that the connection was
/// refused for another reason.
pub fn absent(error: &io::Error) -> bool {
    #[cfg(windows)]
    {
        // A pipe name no instance is listening on is `ERROR_FILE_NOT_FOUND`, and no other error
        // means that: a path that is missing for another reason is a failure.
        error.raw_os_error() == Some(2)
    }
    #[cfg(unix)]
    {
        matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
        )
    }
}

/// Connects, giving up at the shared deadline: a start that has run out of time does not begin
/// another connect that cannot finish.
async fn connect_until(
    endpoint: &std::ffi::OsStr,
    deadline: Instant,
) -> io::Result<transport::Client> {
    match tokio::time::timeout_at(deadline.into(), transport::connect(endpoint)).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the start ran out of time",
        )),
    }
}

fn endpoint_display(paths: &Paths) -> String {
    std::path::Path::new(&paths.endpoint).display().to_string()
}

/// Waits for the namespace's startup lock, so two endpoints do not start two daemons. The
/// waiting is file work, so it runs on a blocking worker and the caller waits under the deadline.
async fn take_startup(paths: &Paths, deadline: Instant) -> Result<Lock, String> {
    let path = paths.ns.join(STARTUP_LOCK);
    let waiting = tokio::task::spawn_blocking(move || -> Result<Lock, String> {
        loop {
            match Lock::try_lock(&path) {
                Ok(Some(lock)) => return Ok(lock),
                Ok(None) if Instant::now() < deadline => std::thread::sleep(POLL),
                Ok(None) => {
                    return Err(format!(
                        "another fastexec is already starting a daemon for namespace {}",
                        path.display()
                    ));
                }
                Err(error) => {
                    return Err(format!("cannot take {}: {error}", path.display()));
                }
            }
        }
    });
    match tokio::time::timeout_at(deadline.into(), waiting).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(format!("the start lock did not run: {error}")),
        // The worker is abandoned; the caller's own deadline ends the start.
        Err(_) => Err("another fastexec is already starting a daemon".to_owned()),
    }
}

/// Whether this process is in a Job object, or the error of not being able to ask. A daemon
/// started from one would die with it, so a caller that cannot ask treats it as a yes.
#[cfg(windows)]
pub fn in_job() -> io::Result<bool> {
    use windows_sys::Win32::System::JobObjects::IsProcessInJob;
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    let mut inside = 0;
    // SAFETY: the current-process pseudo handle is valid, and a null job asks about any job.
    let asked = unsafe { IsProcessInJob(GetCurrentProcess(), std::ptr::null_mut(), &mut inside) };
    if asked == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(inside != 0)
}

#[cfg(unix)]
pub fn in_job() -> io::Result<bool> {
    Ok(false)
}

/// The error a start reports when the daemon cannot leave the Job it was started in.
#[cfg(windows)]
pub const JOB_REFUSAL: &str = "The daemon could not leave this host's Job; run `fastexec daemon start` from a terminal outside the host.";

#[cfg(windows)]
fn spawn_daemon(
    exe: &Path,
    namespace: &str,
    build: &str,
    extra: &[OsString],
) -> Result<(), String> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{CloseHandle, ERROR_ACCESS_DENIED};
    use windows_sys::Win32::System::JobObjects::IsProcessInJob;
    use windows_sys::Win32::System::Threading::{
        CREATE_BREAKAWAY_FROM_JOB, CREATE_NEW_PROCESS_GROUP, CREATE_NO_WINDOW, CreateProcessW,
        DETACHED_PROCESS, PROCESS_INFORMATION, STARTUPINFOW, TerminateProcess, WaitForSingleObject,
    };

    let mut args: Vec<OsString> = vec![
        "daemon".into(),
        "serve".into(),
        namespace.into(),
        build.into(),
    ];
    args.extend(extra.iter().cloned());
    let mut command_line =
        crate::platform::windows_command::command_line_of(exe.as_os_str(), &args)
            .map_err(|error| format!("cannot build the daemon command line: {error}"))?;
    let application: Vec<u16> = exe
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let startup = STARTUPINFOW {
        cb: std::mem::size_of::<STARTUPINFOW>() as u32,
        ..STARTUPINFOW::default()
    };
    let mut process: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    // A daemon must not die with its starter, so it leaves the Job when there is one; the flags
    // also give it no console and its own process group.
    let mut flags = DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW;
    // A question that cannot be answered refuses here, before a child exists: guessing would
    // start a daemon that may die with its starter.
    match in_job() {
        Ok(true) => flags |= CREATE_BREAKAWAY_FROM_JOB,
        Ok(false) => {}
        Err(_) => return Err(JOB_REFUSAL.to_owned()),
    }
    // SAFETY: the command line and application name are NUL-terminated buffers that outlive the
    // call, and `startup` and `process` are sized as the call expects.
    let created = unsafe {
        CreateProcessW(
            application.as_ptr(),
            command_line.as_mut_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            0,
            flags,
            std::ptr::null(),
            std::ptr::null(),
            &startup,
            &mut process,
        )
    };
    if created == 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) {
            return Err(JOB_REFUSAL.to_owned());
        }
        return Err(format!("cannot start the daemon: {error}"));
    }
    // The child must be outside any Job, or it would die with this one.
    let mut child_inside = 0;
    // SAFETY: the child handle is alive for the call, and a null job asks about any job.
    let asked =
        unsafe { IsProcessInJob(process.hProcess, std::ptr::null_mut(), &mut child_inside) };
    // A child that is in a Job, or a question that could not be answered, is ended here rather
    // than left to die with its starter later.
    if asked == 0 || child_inside != 0 {
        // SAFETY: both handles came from CreateProcessW; the process is ended, waited for, and
        // both handles are closed once.
        unsafe {
            TerminateProcess(process.hProcess, 1);
            WaitForSingleObject(process.hProcess, 5000);
            CloseHandle(process.hProcess);
            CloseHandle(process.hThread);
        }
        return Err(JOB_REFUSAL.to_owned());
    }
    // SAFETY: both handles came from CreateProcessW and are closed once.
    unsafe {
        CloseHandle(process.hProcess);
        CloseHandle(process.hThread);
    }
    Ok(())
}

#[cfg(unix)]
fn spawn_daemon(
    exe: &Path,
    namespace: &str,
    build: &str,
    extra: &[OsString],
) -> Result<(), String> {
    use std::os::unix::process::CommandExt;

    let mut command = std::process::Command::new(exe);
    command
        .arg("daemon")
        .arg("serve")
        .arg(namespace)
        .arg(build)
        .args(extra)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    // SAFETY: the closure runs between fork and exec, where only async-signal-safe calls are
    // allowed; setsid and the error read are both safe there.
    unsafe {
        command.pre_exec(|| {
            // A daemon that cannot leave the starter's session would take its signals, so it does
            // not start at all.
            if libc::setsid() < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    // Reserve the reaper first: a thread allocation failure after spawn must not turn a
    // successfully detached daemon into a failed, untracked startup.
    let (reap, pending) = std::sync::mpsc::channel::<std::process::Child>();
    std::thread::Builder::new()
        .name("fastexec-daemon-reap".into())
        .spawn(move || {
            if let Ok(mut child) = pending.recv() {
                let _ = child.wait();
            }
        })
        .map_err(|error| format!("cannot prepare the daemon reaper: {error}"))?;
    let child = command
        .spawn()
        .map_err(|error| format!("cannot start the daemon: {error}"))?;
    reap.send(child)
        .unwrap_or_else(|_| unreachable!("prepared daemon reaper stopped"));
    Ok(())
}

/// Points this process's standard error at `path`, truncated. The daemon's own errors, and those
/// of the tasks it runs, end up there.
pub fn redirect_stderr(path: &Path) -> io::Result<()> {
    let file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::Console::{STD_ERROR_HANDLE, SetStdHandle};

        let handle = file.as_raw_handle() as windows_sys::Win32::Foundation::HANDLE;
        // SAFETY: the handle stays valid for the process's life, because the file is kept.
        if unsafe { SetStdHandle(STD_ERROR_HANDLE, handle) } == 0 {
            return Err(io::Error::last_os_error());
        }
        std::mem::forget(file);
    }
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;

        // SAFETY: both descriptors are open, and dup2 closes the previous standard error.
        if unsafe { libc::dup2(file.as_raw_fd(), 2) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn launch_with(namespace: Option<&str>) -> LaunchContext {
        let mut env: Vec<(OsString, OsString)> = Vec::new();
        if let Some(namespace) = namespace {
            env.push(("FASTEXEC_NAMESPACE".into(), namespace.into()));
        }
        LaunchContext::new(std::env::temp_dir(), env)
    }

    #[test]
    fn cache_does_not_publish_an_image_with_the_wrong_build() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-cache-mismatch-{}",
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        let source = root.join("source");
        let target = root.join("cached");
        std::fs::write(&source, b"image from the other build").unwrap();
        std::fs::write(&target, b"damaged cache").unwrap();
        let build = digest(&[b"expected image"]);
        assert!(ensure_cache_image(&target, &build, || Ok(source)).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"damaged cache");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cache_refuses_existing_directories_and_links() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-cache-nonregular-{}",
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        let target = root.join("cached");
        std::fs::create_dir(&target).unwrap();
        let source = || panic!("a nonregular target must fail before staging");
        assert!(ensure_cache_image(&target, "unused", source).is_err());
        assert!(target.is_dir());
        #[cfg(unix)]
        {
            let link = root.join("link");
            std::os::unix::fs::symlink(&target, &link).unwrap();
            assert!(ensure_cache_image(&link, "unused", source).is_err());
            assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        }
        let original = root.join("original");
        let hardlink = root.join("hardlink");
        let bytes = b"unchanged cache bytes";
        std::fs::write(&original, bytes).unwrap();
        std::fs::hard_link(&original, &hardlink).unwrap();
        let err = ensure_cache_image(&hardlink, &digest(&[bytes]), source).unwrap_err();
        assert!(err.to_string().contains("must have one hard link"), "{err}");
        assert_eq!(std::fs::read(&original).unwrap(), bytes);
        assert_eq!(std::fs::read(&hardlink).unwrap(), bytes);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(all(unix, not(target_os = "freebsd")))]
    #[test]
    fn cache_directory_refuses_an_existing_link() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-cache-dir-{}",
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        let other = root.join("other");
        std::fs::create_dir(&other).unwrap();
        let link = root.join("bin");
        std::os::unix::fs::symlink(&other, &link).unwrap();
        let err = cached_exe(&root, "unused", Instant::now() + START_WAIT).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
        assert_eq!(std::fs::read_dir(&other).unwrap().count(), 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_namespace_follows_the_scope_and_the_build() {
        let first = identity(&launch_with(Some("alpha"))).unwrap();
        let same = identity(&launch_with(Some("alpha"))).unwrap();
        let other = identity(&launch_with(Some("beta"))).unwrap();
        assert_eq!(first, same, "the same scope gave a different namespace");
        assert_ne!(
            first.namespace, other.namespace,
            "two scopes share one namespace"
        );
        assert_eq!(first.namespace.len(), 16, "{}", first.namespace);
        assert!(
            first.namespace.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{}",
            first.namespace
        );
        // The build is part of the name, so an image that changed gets its own daemon.
        let build = first.build.clone();
        assert_eq!(build.len(), 64, "{build}");
        assert_eq!(namespace_of(&build, b"alpha"), first.namespace);
        assert_ne!(
            namespace_of(&build, b"alpha"),
            namespace_of("another-build", b"alpha"),
            "the build is not part of the namespace"
        );
        // Scope bytes are hashed as they are, even when they are not valid UTF-8.
        assert_ne!(
            namespace_of(&build, &[0xff, 0xfe]),
            namespace_of(&build, &[0xff, 0xfd])
        );
        // An empty variable is not a scope, so the image path decides.
        let empty = identity(&launch_with(Some(""))).unwrap();
        let none = identity(&launch_with(None)).unwrap();
        assert_eq!(empty, none, "an empty namespace was taken as a scope");
    }

    #[cfg(unix)]
    #[test]
    fn a_runtime_directory_that_others_can_reach_is_refused() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("fastexec-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let refused = create_private(&dir);
        assert!(refused.is_err(), "a 0755 directory was accepted");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(create_private(&dir).is_ok(), "a 0700 directory was refused");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "macos")]
    fn inheritable_directory_acl(dir: &Path) {
        let status = std::process::Command::new("/bin/chmod")
            .args(["+a", "group:everyone allow list,search,readattr,readextattr,readsecurity,file_inherit,directory_inherit"])
            .arg(dir).status().unwrap();
        assert!(status.success(), "could not install the test directory ACL");
    }

    #[cfg(target_os = "macos")]
    fn directory_acl_listing(dir: &Path) -> Vec<u8> {
        let output = std::process::Command::new("/bin/ls")
            .arg("-lde")
            .arg(dir)
            .output()
            .unwrap();
        assert!(output.status.success());
        output.stdout
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_private_directory_refuses_existing_acl_without_changing_it() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!(
            "fastexec-private-existing-acl-{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        inheritable_directory_acl(&root);
        assert_eq!(
            std::fs::metadata(&root).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let before = directory_acl_listing(&root);
        let error = create_private(&root).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(error.to_string().contains("extended ACL"), "{error}");
        assert_eq!(
            directory_acl_listing(&root),
            before,
            "validation rewrote an existing ACL"
        );
        assert_eq!(
            create_private_new(&root).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_private_directories_do_not_inherit_parent_access_entries() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-private-inherited-acl-{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        inheritable_directory_acl(&root);
        let direct = root.join("direct");
        create_private_new(&direct).unwrap();
        create_private(&direct).unwrap();
        let recursive = root.join("missing/intermediate/leaf");
        create_private(&recursive).unwrap();
        for relative in [
            "missing",
            "missing/intermediate",
            "missing/intermediate/leaf",
        ] {
            create_private(&root.join(relative)).unwrap();
        }
        assert!(
            create_private(&root).is_err(),
            "the parent's ACL must remain unchanged"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn private_directory_creation_never_adopts_an_existing_leaf() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-private-create-{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        let directory = root.join("directory");
        create_private_new(&directory).unwrap();
        std::fs::write(directory.join("sentinel"), b"preserve").unwrap();
        assert_eq!(
            create_private_new(&directory).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists,
        );
        assert_eq!(
            std::fs::read(directory.join("sentinel")).unwrap(),
            b"preserve"
        );
        let file = root.join("file");
        std::fs::write(&file, b"preserve").unwrap();
        assert!(create_private_new(&file).is_err());
        assert!(create_private(&file).is_err());
        assert_eq!(std::fs::read(&file).unwrap(), b"preserve");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};
            assert_eq!(
                std::fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
                0o700
            );
            let link = root.join("link");
            symlink(&directory, &link).unwrap();
            assert!(create_private_new(&link).is_err());
            assert!(create_private(&link).is_err());
            assert_eq!(
                std::fs::read(directory.join("sentinel")).unwrap(),
                b"preserve"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(windows)]
    #[test]
    fn an_existing_windows_runtime_directory_with_a_public_dacl_is_refused() {
        use std::os::windows::fs::OpenOptionsExt;
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Security::Authorization::{SE_FILE_OBJECT, SetSecurityInfo};
        use windows_sys::Win32::Security::{
            DACL_SECURITY_INFORMATION, PROTECTED_DACL_SECURITY_INFORMATION,
        };
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, READ_CONTROL, WRITE_DAC,
        };

        let root = std::env::temp_dir().join(format!(
            "fastexec-private-dacl-{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        ));
        create_private_new(&root).unwrap();
        assert!(
            create_private(&root).is_ok(),
            "the private DACL is accepted"
        );
        let file = std::fs::OpenOptions::new()
            .access_mode(READ_CONTROL | WRITE_DAC)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(&root)
            .unwrap();
        // This deliberately grants everyone access on an empty fixture only. The validator
        // must reject the insecure existing leaf instead of trusting its parent directory.
        // SAFETY: the live handle owns this test's empty directory; a null DACL is deliberate.
        let status = unsafe {
            SetSecurityInfo(
                file.as_raw_handle(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(status, 0);
        drop(file);
        assert_eq!(
            create_private(&root).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        std::fs::remove_dir(root).unwrap();
    }

    #[test]
    fn windows_elevated_and_non_elevated_roots_and_endpoints_are_distinct() {
        let local = std::ffi::OsStr::new(r"C:\Users\alice\AppData\Local");
        let regular_root = platform_root_for(local, false);
        let elevated_root = platform_root_for(local, true);
        assert_eq!(regular_root, PathBuf::from(local).join("fastexec"));
        assert_eq!(
            elevated_root,
            PathBuf::from(local).join("fastexec-elevated")
        );
        assert_ne!(regular_root, elevated_root);

        let sid = "S-1-5-21-100-200-300-1001";
        let ns = "0123456789abcdef";
        let user_prefix = &digest(&[sid.as_bytes()])[..16];
        let regular_pipe = endpoint_for(sid, ns, false);
        let elevated_pipe = endpoint_for(sid, ns, true);
        assert_eq!(
            regular_pipe,
            OsString::from(format!(r"\\.\pipe\fastexec-{user_prefix}-{ns}"))
        );
        assert_eq!(
            elevated_pipe,
            OsString::from(format!(r"\\.\pipe\fastexec-{user_prefix}-e-{ns}"))
        );
        assert_ne!(regular_pipe, elevated_pipe);
    }

    #[cfg(unix)]
    #[test]
    fn overlong_fallback_socket_path_errors_without_creating_an_orphan_dir() {
        let base = std::env::temp_dir().join(format!(
            "fastexec-overlong-fallback-{}-{}",
            std::process::id(),
            crate::id::random_chars(8).unwrap()
        ));
        let overlong_dir = base.join("a".repeat(110));
        assert!(!overlong_dir.exists());
        let namespace = "0123456789abcdef";
        let err = unix_paths(&overlong_dir, namespace, &overlong_dir).unwrap_err();
        assert!(
            err.to_string().contains("100-byte"),
            "unexpected error: {err}"
        );
        assert!(
            !overlong_dir.exists(),
            "an orphan directory was created at {}",
            overlong_dir.display()
        );
        assert!(
            !base.exists(),
            "parent directory was created at {}",
            base.display()
        );
    }

    #[cfg(unix)]
    #[test]
    fn relative_socket_configuration_fails_before_creating_runtime_state() {
        let base = std::env::temp_dir().join(format!(
            "fastexec-absolute-socket-{}",
            crate::id::random_chars(12).unwrap()
        ));
        let root = base.join("a".repeat(110));
        let namespace = "0123456789abcdef";
        let err = unix_paths(Path::new("relative-runtime"), namespace, &base).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("XDG_RUNTIME_DIR"));
        let err = unix_paths(&root, namespace, Path::new("relative-temp")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("TMPDIR"));
        assert!(!base.exists());
    }

    #[cfg(unix)]
    #[test]
    fn unresolved_parent_component_does_not_create_runtime_state() {
        let base = std::env::temp_dir().join(format!(
            "fastexec-runtime-suffix-{}",
            crate::id::random_chars(12).unwrap()
        ));
        let root = base.join("missing").join("..").join("root");
        let err = unix_paths(&root, "0123456789abcdef", &base).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!base.exists());
    }

    #[cfg(windows)]
    #[test]
    fn windows_access_rule_sid_must_fit_exactly() {
        use windows_sys::Win32::Security::SYSTEM_MANDATORY_LABEL_ACE;

        let offset = std::mem::offset_of!(SYSTEM_MANDATORY_LABEL_ACE, SidStart);
        let mut ace = vec![0; offset];
        ace.extend_from_slice(&[1, 1, 0, 0, 0, 0, 0, 16, 0, 48, 0, 0]);
        assert_eq!(windows_ace_sid(&ace, offset), Some(&ace[offset..]));
        assert_eq!(windows_ace_sid(&ace[..offset + 7], offset), None);
        assert_eq!(windows_ace_sid(&ace[..ace.len() - 1], offset), None);
        ace[offset + 1] = 16;
        assert_eq!(windows_ace_sid(&ace, offset), None);
        ace[offset + 1] = 1;
        ace.push(0);
        assert_eq!(windows_ace_sid(&ace, offset), None);
    }

    #[cfg(windows)]
    #[test]
    fn mandatory_label_must_protect_the_directory_and_its_descendants() {
        use windows_sys::Win32::Security::{
            CONTAINER_INHERIT_ACE, INHERIT_ONLY_ACE, NO_PROPAGATE_INHERIT_ACE, OBJECT_INHERIT_ACE,
        };
        use windows_sys::Win32::System::SystemServices::{
            SYSTEM_MANDATORY_LABEL_NO_READ_UP, SYSTEM_MANDATORY_LABEL_NO_WRITE_UP,
        };

        let children = (CONTAINER_INHERIT_ACE | OBJECT_INHERIT_ACE) as u8;
        let read = SYSTEM_MANDATORY_LABEL_NO_READ_UP;
        let write = SYSTEM_MANDATORY_LABEL_NO_WRITE_UP;
        let high = "S-1-16-12288";
        assert!(private_windows_label(high, children, read | write));
        assert!(!private_windows_label(
            "S-1-16-8192",
            children,
            read | write
        ));
        assert!(!private_windows_label(high, children, read));
        assert!(!private_windows_label(high, children, write));
        assert!(!private_windows_label(
            high,
            CONTAINER_INHERIT_ACE as u8,
            read | write
        ));
        assert!(!private_windows_label(
            high,
            OBJECT_INHERIT_ACE as u8,
            read | write
        ));
        assert!(!private_windows_label(
            high,
            children | INHERIT_ONLY_ACE as u8,
            read | write
        ));
        assert!(!private_windows_label(
            high,
            children | NO_PROPAGATE_INHERIT_ACE as u8,
            read | write
        ));
    }

    #[cfg(windows)]
    #[test]
    fn elevated_windows_runtime_directory_requires_high_mandatory_label() {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::CreateDirectoryW;

        if !transport::is_elevated().unwrap() {
            return;
        }
        let tag = format!(
            "{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        );
        let with_label = std::env::temp_dir().join(format!("fastexec-high-label-{tag}"));
        create_private_new(&with_label).unwrap();
        assert!(
            create_private(&with_label).is_ok(),
            "an elevated private directory with a High Mandatory Integrity Label is accepted"
        );
        let inherited = with_label.join("child");
        std::fs::create_dir(&inherited).unwrap();
        create_private_windows_check(&inherited).unwrap();
        std::fs::remove_dir(&inherited).unwrap();
        std::fs::remove_dir(&with_label).unwrap();

        let without_label = std::env::temp_dir().join(format!("fastexec-no-label-{tag}"));
        let wide: Vec<u16> = without_label.as_os_str().encode_wide().chain([0]).collect();
        let attrs = transport::SecurityAttributes::owner_only(true, false).unwrap();
        let created = attrs.with_raw(|raw| {
            // SAFETY: `wide` is NUL-terminated and `raw` lives through CreateDirectoryW.
            unsafe {
                CreateDirectoryW(
                    wide.as_ptr(),
                    raw.cast::<windows_sys::Win32::Security::SECURITY_ATTRIBUTES>()
                        .cast_const(),
                )
            }
        });
        assert_ne!(
            created,
            0,
            "CreateDirectoryW failed: {}",
            io::Error::last_os_error()
        );
        assert_eq!(
            create_private(&without_label).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied,
            "an elevated check must reject a directory without a High Mandatory Integrity Label"
        );
        std::fs::remove_dir(&without_label).unwrap();
    }

    #[test]
    fn a_namespace_is_sixteen_lowercase_hex_characters() {
        assert!(valid_namespace("0123456789abcdef"));
        assert!(!valid_namespace("0123456789abcde"), "too short");
        assert!(!valid_namespace("0123456789abcdef0"), "too long");
        assert!(!valid_namespace("0123456789ABCDEF"), "uppercase");
        assert!(!valid_namespace("0123456789abcdeg"), "not hex");
        assert!(paths("not-a-namespace").is_err(), "paths accepted a name");
    }

    #[test]
    fn a_lock_is_exclusive_until_it_is_dropped() {
        let dir = std::env::temp_dir().join(format!("fastexec-lock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(DAEMON_LOCK);
        let held = Lock::try_lock(&path).unwrap();
        assert!(held.is_some(), "the first lock was refused");
        assert!(
            Lock::try_lock(&path).unwrap().is_none(),
            "a second lock was granted"
        );
        drop(held);
        assert!(
            Lock::try_lock(&path).unwrap().is_some(),
            "the lock was not released"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "freebsd")]
    mod retained_search {
        use super::*;
        use std::ffi::CString;
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::PermissionsExt;

        // FreeBSD exposes connectat publicly; Rust libc does not declare it yet.
        unsafe extern "C" {
            fn connectat(
                directory: libc::c_int,
                socket: libc::c_int,
                address: *const libc::sockaddr,
                length: libc::socklen_t,
            ) -> libc::c_int;
        }

        struct TempDirectory(PathBuf);

        impl TempDirectory {
            fn new(label: &str) -> Self {
                let path = std::env::temp_dir().join(format!(
                    "fastexec-{label}-{}-{}",
                    std::process::id(),
                    crate::id::random_chars(12).unwrap()
                ));
                create_private_new(&path).unwrap();
                Self(path)
            }
        }

        impl Drop for TempDirectory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        struct SocketPath {
            path: PathBuf,
            private: Option<PathBuf>,
        }

        impl Drop for SocketPath {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.path);
                if let Some(private) = &self.private {
                    let _ = std::fs::remove_dir(private);
                }
            }
        }

        fn require_root() -> bool {
            // SAFETY: geteuid has no preconditions.
            if unsafe { libc::geteuid() } == 0 {
                return true;
            }
            assert_ne!(
                std::env::var("FASTEXEC_REQUIRE_ROOT_TEST").as_deref(),
                Ok("1"),
                "the retained O_SEARCH capability regressions require root"
            );
            eprintln!("skipped: retained O_SEARCH regressions require root to drop to uid 1");
            false
        }

        fn search_handle(path: &Path) -> OwnedFd {
            let path = CString::new(path.as_os_str().as_bytes()).unwrap();
            // A root-issued fd inherited across setuid models an already-held search capability;
            // no shared runtime directory needs to be made public for the fixture.
            // SAFETY: the terminated path lives through open and the returned fd is owned once.
            let fd = unsafe {
                libc::open(
                    path.as_ptr(),
                    libc::O_SEARCH | libc::O_DIRECTORY | libc::O_CLOEXEC,
                )
            };
            assert!(fd >= 0, "O_SEARCH: {}", io::Error::last_os_error());
            // SAFETY: open returned this valid descriptor, and ownership is transferred once.
            unsafe { OwnedFd::from_raw_fd(fd) }
        }

        // Every caller's child closure uses only native syscalls and already-prepared pointers.
        fn peer_exit(probe: impl FnOnce() -> libc::c_int) -> libc::c_int {
            // SAFETY: the child does no allocation, locking, unwinding or Rust teardown.
            let child = unsafe { libc::fork() };
            assert!(child >= 0, "fork: {}", io::Error::last_os_error());
            if child == 0 {
                // SAFETY: these are native syscalls; _exit skips all inherited Rust destructors.
                unsafe {
                    if libc::setgroups(0, std::ptr::null()) != 0
                        || libc::setgid(1) != 0
                        || libc::setuid(1) != 0
                    {
                        libc::_exit(100);
                    }
                    libc::_exit(probe());
                }
            }
            let mut status = 0;
            loop {
                // SAFETY: this waits only for this fixture's child and writes a live status slot.
                let waited = unsafe { libc::waitpid(child, &mut status, 0) };
                if waited == child {
                    break;
                }
                assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::EINTR));
            }
            assert!(
                libc::WIFEXITED(status),
                "peer terminated abnormally: {status}"
            );
            libc::WEXITSTATUS(status)
        }

        #[test]
        fn freebsd_cached_image_denies_a_retained_outer_search_handle() {
            if !require_root() {
                return;
            }
            let root = TempDirectory::new("search-cache");
            let held = search_handle(&root.0);
            let directory = held.as_raw_fd();
            std::fs::write(root.0.join("control.lock"), b"").unwrap();
            std::fs::set_permissions(
                root.0.join("control.lock"),
                std::fs::Permissions::from_mode(0o644),
            )
            .unwrap();
            cached_exe(&root.0, &build_id().unwrap(), Instant::now() + START_WAIT).unwrap();
            // Do not let a restrictive caller umask hide a publicly searchable cache directory.
            std::fs::set_permissions(
                root.0.join("bin").join(CACHE_LOCK),
                std::fs::Permissions::from_mode(0o644),
            )
            .unwrap();
            let denied = peer_exit(|| {
                // SAFETY: the inherited fd and static C strings are valid; all operations are native.
                unsafe {
                    let control = libc::openat(directory, c"control.lock".as_ptr(), libc::O_RDONLY);
                    if control < 0 || libc::flock(control, libc::LOCK_EX | libc::LOCK_NB) != 0 {
                        libc::_exit(101);
                    }
                    libc::close(control);
                    let cache = libc::openat(directory, c"bin/cache.lock".as_ptr(), libc::O_RDONLY);
                    if cache < 0 {
                        return *libc::__error();
                    }
                    let locked = libc::flock(cache, libc::LOCK_EX | libc::LOCK_NB);
                    libc::close(cache);
                    if locked == 0 { 0 } else { 102 }
                }
            });
            assert_eq!(
                denied,
                libc::EACCES,
                "openat(bin/cache.lock) must be PermissionDenied, even through a retained search fd"
            );
        }

        #[test]
        fn freebsd_fallback_leaf_survives_sweep_while_the_daemon_lock_is_held() {
            let root = TempDirectory::new("fallback-sweep");
            let namespace = namespace_of("swept", root.0.as_os_str().as_bytes());
            let sweeper = namespace_of("sweeper", root.0.as_os_str().as_bytes());
            let outer = short_endpoint_dir();
            let long = root.0.join("long-runtime-".repeat(12));
            let paths = unix_paths(&long, &namespace, &outer).unwrap();
            let socket = Path::new(&paths.endpoint);
            let leaf = socket.parent().unwrap();
            assert_eq!(leaf.parent(), Some(outer.as_path()));
            let _cleanup = SocketPath {
                private: Some(leaf.to_owned()),
                path: socket.to_owned(),
            };
            assert!(!leaf.exists(), "path lookup created a removable leaf");
            create_private(leaf).unwrap();

            // A foreground daemon may see a stale leaf before another namespace sweeps it.
            let paths = unix_paths(&long, &namespace, &outer).unwrap();
            sweep(&paths.root, &sweeper);
            assert!(!leaf.exists(), "the stale unlocked leaf was not swept");
            let lock = Lock::try_lock(&paths.ns.join(DAEMON_LOCK))
                .unwrap()
                .unwrap();
            paths.prepare_listener(&lock).unwrap();
            let listener = std::os::unix::net::UnixListener::bind(socket).unwrap();
            sweep(&paths.root, &sweeper);
            assert!(socket.exists(), "sweep removed the serving endpoint");

            drop((listener, lock));
            sweep(&paths.root, &sweeper);
            assert!(!leaf.exists(), "the stopped daemon's leaf was not swept");
        }

        #[test]
        fn freebsd_short_endpoint_denies_a_retained_outer_search_handle() {
            if !require_root() {
                return;
            }
            let root = TempDirectory::new("search-socket");
            let namespace = namespace_of("search-socket", root.0.as_os_str().as_bytes());
            let outer = Path::new("/tmp").join(format!("fastexec-{}", user_id()));
            let long = root.0.join("long-runtime-".repeat(12));
            let paths = unix_paths(&long, &namespace, &outer).unwrap();
            let lock = Lock::try_lock(&paths.ns.join(DAEMON_LOCK))
                .unwrap()
                .unwrap();
            paths.prepare_listener(&lock).unwrap();
            let path = PathBuf::from(paths.endpoint);
            let cleanup = SocketPath {
                private: path
                    .parent()
                    .filter(|parent| *parent != outer.as_path())
                    .map(Path::to_owned),
                path,
            };
            let held = search_handle(&outer);
            let directory = held.as_raw_fd();
            let listener = std::os::unix::net::UnixListener::bind(&cleanup.path).unwrap();
            // A 0777 socket reproduces an open umask without changing this process's global umask.
            std::fs::set_permissions(&cleanup.path, std::fs::Permissions::from_mode(0o777))
                .unwrap();
            let relative = CString::new(
                cleanup
                    .path
                    .strip_prefix(&outer)
                    .unwrap()
                    .as_os_str()
                    .as_bytes(),
            )
            .unwrap();
            // SAFETY: zero is a valid initialization of the sockaddr fields and path buffer.
            let mut address: libc::sockaddr_un = unsafe { std::mem::zeroed() };
            address.sun_len = std::mem::size_of_val(&address) as u8;
            address.sun_family = libc::AF_UNIX as libc::sa_family_t;
            assert!(relative.as_bytes_with_nul().len() <= address.sun_path.len());
            for (slot, byte) in address
                .sun_path
                .iter_mut()
                .zip(relative.as_bytes_with_nul())
            {
                *slot = *byte as libc::c_char;
            }
            let pointer = std::ptr::from_ref(&address).cast::<libc::sockaddr>();
            let length = std::mem::size_of_val(&address) as libc::socklen_t;
            let denied = peer_exit(|| {
                // SAFETY: all pointers were prepared before fork; no Rust runtime work happens here.
                unsafe {
                    let socket = libc::socket(
                        libc::AF_UNIX,
                        libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                        0,
                    );
                    if socket < 0 {
                        libc::_exit(103);
                    }
                    let result = connectat(directory, socket, pointer, length);
                    let error = if result == 0 { 0 } else { *libc::__error() };
                    libc::close(socket);
                    error
                }
            });
            drop(listener);
            assert_eq!(
                denied,
                libc::EACCES,
                "connectat must be PermissionDenied even when the socket itself is mode 0777"
            );
        }
    }
}
