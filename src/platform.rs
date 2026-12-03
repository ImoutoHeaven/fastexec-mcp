//! OS-gated platform modules for process execution, PTYs, shell launch, and runtime paths.

pub(crate) mod bash;
pub(crate) mod conpty;
#[cfg(windows)]
pub(crate) mod conpty_native;
pub(crate) mod dirfd;
#[cfg(target_os = "freebsd")]
pub(crate) mod freebsd_fs;
#[cfg(unix)]
pub(crate) mod host;
pub(crate) mod members;
#[cfg(unix)]
pub(crate) mod private_unix;
pub(crate) mod process;
pub(crate) mod runtime;
#[cfg(target_os = "freebsd")]
pub(crate) mod tree_freebsd;
#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) mod tree_linux;
#[cfg(target_os = "macos")]
pub(crate) mod tree_macos;
#[cfg(unix)]
pub(crate) mod unix_pty;
#[cfg(windows)]
pub(crate) mod windows_command;

#[cfg(all(test, unix))]
pub(crate) const TEST_SH: &str = if cfg!(target_os = "android") {
    "/system/bin/sh"
} else {
    "/bin/sh"
};
