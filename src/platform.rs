//! OS-gated platform modules for process execution, PTYs, shell launch, and runtime paths.

pub(crate) mod bash;
pub(crate) mod conpty;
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
mod win7_ole32_thunk {
    use core::ffi::c_void;
    use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};

    // YY_Thunks_for_Win7.obj leaves `CoTaskMemAlloc` unresolved (`U __imp_CoTaskMemAlloc`) and
    // embeds `/DEFAULTLIB:"Ole32.lib"`. Newer Windows 10/11 SDK `Ole32.lib` redirects
    // `CoTaskMemAlloc` to Win8+ `combase.dll`, which does not exist on Windows 7. Defining
    // `__imp_CoTaskMemAlloc` directly in our object file satisfies `link.exe` before `ole32.lib`
    // is searched and forwards calls to `ole32.dll` at runtime.
    #[used]
    #[unsafe(export_name = "__imp_CoTaskMemAlloc")]
    static IMP_CO_TASK_MEM_ALLOC: unsafe extern "system" fn(usize) -> *mut c_void =
        cotaskmemalloc_win7;

    unsafe extern "system" fn cotaskmemalloc_win7(cb: usize) -> *mut c_void {
        const OLE32_DLL: &[u16] = &[
            b'o' as u16,
            b'l' as u16,
            b'e' as u16,
            b'3' as u16,
            b'2' as u16,
            b'.' as u16,
            b'd' as u16,
            b'l' as u16,
            b'l' as u16,
            0,
        ];
        // SAFETY: `OLE32_DLL` is a NUL-terminated UTF-16 string.
        let module = unsafe { LoadLibraryW(OLE32_DLL.as_ptr()) };
        if module.is_null() {
            return core::ptr::null_mut();
        }
        // SAFETY: `module` is a valid loaded HMODULE and `"CoTaskMemAlloc\0"` is NUL-terminated.
        let Some(proc) = (unsafe { GetProcAddress(module, c"CoTaskMemAlloc".as_ptr().cast()) })
        else {
            return core::ptr::null_mut();
        };
        // SAFETY: `ole32.dll!CoTaskMemAlloc` has signature `unsafe extern "system" fn(usize) -> *mut c_void`.
        let func = unsafe {
            core::mem::transmute::<
                unsafe extern "system" fn() -> isize,
                unsafe extern "system" fn(usize) -> *mut c_void,
            >(proc)
        };
        // SAFETY: `func` is the resolved `CoTaskMemAlloc` entry point in `ole32.dll`.
        unsafe { func(cb) }
    }
}
