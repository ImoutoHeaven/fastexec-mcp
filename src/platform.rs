//! OS-gated platform modules for process execution, PTYs, shell launch, and runtime paths.

pub(crate) mod bash;
#[cfg(all(windows, not(feature = "legacy-windows")))]
mod conpty;
#[cfg(all(windows, not(feature = "legacy-windows")))]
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
#[cfg(all(windows, any(target_arch = "x86_64", target_arch = "aarch64")))]
mod windows_images;
#[cfg(all(windows, feature = "legacy-windows"))]
pub(crate) mod winpty;

// Darwin creates pipes before setting close-on-exec. Keep our forks out of that gap.
#[cfg(target_os = "macos")]
pub(crate) fn macos_spawn_guard() -> std::sync::MutexGuard<'static, ()> {
    static SPAWN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    SPAWN.lock().unwrap_or_else(|error| error.into_inner())
}

#[cfg(all(test, unix))]
pub(crate) const TEST_SH: &str = if cfg!(target_os = "android") {
    "/system/bin/sh"
} else {
    "/bin/sh"
};

#[cfg(all(windows, target_env = "msvc", feature = "legacy-windows"))]
mod win7_ole32_thunk;
