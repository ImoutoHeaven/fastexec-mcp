//! The ConPTY bundled for Windows x64 and arm64 (`vendor/conpty`).
//!
//! The system ConPTY of older Windows releases re-renders a program's output: lines pushed off
//! the screen through scroll regions, history cleared by full redraws, and alternate-screen
//! switches do not reach the task log. The bundled ConPTY passes the program's output through.
//!
//! The launcher uses the exact module loaded from the verified extracted image. A failed
//! extraction falls back to the system API without searching the working directory or PATH.

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
mod bundled {
    #[cfg(target_arch = "x86_64")]
    macro_rules! arch {
        () => {
            "x64"
        };
    }

    #[cfg(target_arch = "aarch64")]
    macro_rules! arch {
        () => {
            "arm64"
        };
    }

    const VERSION: &str = "1.24.260710001";
    const FILES: [(&str, &[u8]); 2] = [
        (
            "conpty.dll",
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/vendor/conpty/",
                arch!(),
                "/conpty.dll"
            )),
        ),
        (
            "OpenConsole.exe",
            include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/vendor/conpty/",
                arch!(),
                "/OpenConsole.exe"
            )),
        ),
    ];

    pub fn load() -> Result<usize, String> {
        let prefix = format!("fastexec-conpty-{VERSION}-{}-", arch!());
        let dll = crate::platform::windows_images::install(&prefix, &FILES)?;
        let wide: Vec<u16> = std::os::windows::ffi::OsStrExt::encode_wide(dll.as_os_str())
            .chain([0])
            .collect();
        // SAFETY: `wide` is a NUL-terminated path. The module stays loaded for the process
        // lifetime, as the launcher keeps resolving the console API through it.
        let module = unsafe {
            windows_sys::Win32::System::LibraryLoader::LoadLibraryExW(
                wide.as_ptr(),
                std::ptr::null_mut(),
                windows_sys::Win32::System::LibraryLoader::LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR
                    | windows_sys::Win32::System::LibraryLoader::LOAD_LIBRARY_SEARCH_SYSTEM32,
            )
        };
        if module.is_null() {
            return Err(format!(
                "cannot load {}: {}",
                dll.display(),
                std::io::Error::last_os_error()
            ));
        }
        Ok(module as usize)
    }
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
fn loaded() -> &'static Result<usize, String> {
    static LOADED: std::sync::OnceLock<Result<usize, String>> = std::sync::OnceLock::new();
    LOADED.get_or_init(|| {
        bundled::load().map_err(|error| {
            let message = format!("bundled ConPTY unavailable ({error}); using the system ConPTY");
            eprintln!("fastexec: {message}");
            message
        })
    })
}

/// The verified module's actual handle. Looking it up again by its basename could pick an
/// unrelated DLL already loaded into the process, so the handle returned by LoadLibraryExW
/// is kept for the process lifetime.
pub(crate) fn module() -> Option<windows_sys::Win32::Foundation::HMODULE> {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    return loaded().as_ref().ok().map(|&handle| handle as _);
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return None;
}

/// Why the active terminal may omit transcript lines. Loads bundled ConPTY on demand.
pub fn load() -> Option<&'static str> {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    return loaded().as_ref().err().map(String::as_str);
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    return Some("this build bundles no ConPTY for its architecture; using the system ConPTY");
}
