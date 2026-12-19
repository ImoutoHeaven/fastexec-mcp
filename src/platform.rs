//! OS-gated platform modules for process execution, PTYs, shell launch, and runtime paths.

pub(crate) const PTY_SUPPORTED: bool = !cfg!(all(windows, feature = "legacy-windows"));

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
    use std::sync::OnceLock;
    use windows_sys::Win32::Foundation::FreeLibrary;
    use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};

    // YY_Thunks_for_Win7.obj leaves `CoTaskMemAlloc` unresolved (`U __imp_CoTaskMemAlloc`) and
    // embeds `/DEFAULTLIB:"Ole32.lib"`. Newer Windows 10/11 SDK `Ole32.lib` redirects
    // `CoTaskMemAlloc` to Win8+ `combase.dll`, which does not exist on Windows 7. Defining
    // `__imp_CoTaskMemAlloc` directly in our object file satisfies `link.exe` before `ole32.lib`
    // is searched and forwards calls to `ole32.dll` at runtime.
    type Alloc = unsafe extern "system" fn(usize) -> *mut c_void;

    #[used]
    #[unsafe(export_name = "__imp_CoTaskMemAlloc")]
    static IMP_CO_TASK_MEM_ALLOC: Alloc = cotaskmemalloc_win7;

    fn allocator() -> Option<Alloc> {
        static ALLOC: OnceLock<Alloc> = OnceLock::new();
        if let Some(&alloc) = ALLOC.get() {
            return Some(alloc);
        }
        // Resolve outside the once cell: the Windows loader may already hold its own lock.
        // SAFETY: the literal is a NUL-terminated UTF-16 module name.
        let module = unsafe { LoadLibraryW(windows_sys::w!("ole32.dll")) };
        if module.is_null() {
            return None;
        }
        // SAFETY: this call owns a module reference and the export name is NUL-terminated.
        if let Some(proc) = unsafe { GetProcAddress(module, c"CoTaskMemAlloc".as_ptr().cast()) } {
            // SAFETY: this ole32 export's signature is exactly Alloc.
            let alloc = unsafe {
                core::mem::transmute::<unsafe extern "system" fn() -> isize, Alloc>(proc)
            };
            if ALLOC.set(alloc).is_ok() {
                // Keep this single reference while the published function pointer is callable.
                return Some(alloc);
            }
        }
        // SAFETY: release our unused reference on lookup failure or a racing initialization.
        unsafe { FreeLibrary(module) };
        ALLOC.get().copied()
    }

    unsafe extern "system" fn cotaskmemalloc_win7(cb: usize) -> *mut c_void {
        allocator().map_or(core::ptr::null_mut(), |alloc| {
            // SAFETY: allocator retains the resolved function's module for process lifetime.
            unsafe { alloc(cb) }
        })
    }

    #[test]
    fn thunk_resolves_the_same_callable_across_threads() {
        let addresses: Vec<_> = (0..4)
            .map(|_| std::thread::spawn(|| allocator().expect("ole32!CoTaskMemAlloc")))
            .collect();
        let alloc = allocator().unwrap();
        for join in addresses {
            assert!(std::ptr::fn_addr_eq(alloc, join.join().unwrap()));
        }
    }
}
