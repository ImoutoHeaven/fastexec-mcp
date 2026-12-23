//! Native Windows pseudoconsole handles and process attributes.
//!
//! The ConPTY export lookup follows portable-pty 0.9's Windows implementation
//! (https://github.com/wez/wezterm), Copyright 2018 Wez Furlong, licensed under the
//! MIT license in `vendor/conpty/LICENSE`; see NOTICE.

use std::ffi::OsStr;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::RawHandle;
use windows_sys::Win32::Foundation::{HANDLE, S_OK};
use windows_sys::Win32::System::Console::{COORD, HPCON};
use windows_sys::Win32::System::LibraryLoader::{GetModuleHandleW, GetProcAddress};
use windows_sys::Win32::System::Threading::{
    DeleteProcThreadAttributeList, InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST,
    PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, UpdateProcThreadAttribute,
};

/// `PSEUDOCONSOLE_INHERIT_CURSOR`, `PSEUDOCONSOLE_RESIZE_QUIRK` and
/// `PSEUDOCONSOLE_WIN32_INPUT_MODE`: what portable-pty passed, so ConPTY's startup cursor query
/// and input encoding stay as they were.
const CONPTY_FLAGS: u32 = 0x1 | 0x2 | 0x4;

type CreatePseudoConsoleFn =
    unsafe extern "system" fn(COORD, HANDLE, HANDLE, u32, *mut HPCON) -> windows_sys::core::HRESULT;
type ClosePseudoConsoleFn = unsafe extern "system" fn(HPCON);
type ResizePseudoConsoleFn = unsafe extern "system" fn(HPCON, COORD) -> windows_sys::core::HRESULT;

/// The ConPTY entry points: from the verified bundled module's exact handle, else from the
/// already loaded system kernel. Create, resize, and close come from one module: a console
/// made by one module is resized and closed only through that module.
pub(super) struct ConPty {
    create: CreatePseudoConsoleFn,
    resize: ResizePseudoConsoleFn,
    close: ClosePseudoConsoleFn,
}

impl ConPty {
    pub(super) fn load() -> std::io::Result<Self> {
        let kernel = module("kernel32.dll")?;
        if resolve(kernel).is_none() {
            return Err(std::io::Error::other(
                "this Windows has no ConPTY; Windows 10 version 1809 or newer is required",
            ));
        }
        // Only the module loaded from the verified bundled image may override the system
        // API. A failed extraction must never search CWD or PATH for another conpty.dll.
        let bundled = crate::platform::conpty::module().and_then(resolve);
        let (create, resize, close) = match bundled.or_else(|| resolve(kernel)) {
            Some(triple) => triple,
            None => {
                return Err(std::io::Error::other(
                    "the ConPTY exports cannot be resolved",
                ));
            }
        };
        Ok(Self {
            // SAFETY: the three come from one module and have the signatures the console API
            // declares.
            create: unsafe {
                std::mem::transmute::<unsafe extern "system" fn() -> isize, CreatePseudoConsoleFn>(
                    create,
                )
            },
            resize: unsafe {
                std::mem::transmute::<unsafe extern "system" fn() -> isize, ResizePseudoConsoleFn>(
                    resize,
                )
            },
            close: unsafe {
                std::mem::transmute::<unsafe extern "system" fn() -> isize, ClosePseudoConsoleFn>(
                    close,
                )
            },
        })
    }

    /// Creates the console over the ends it reads input from and writes output to.
    pub(super) fn create(
        &self,
        input: RawHandle,
        output: RawHandle,
        columns: u16,
        rows: u16,
    ) -> std::io::Result<Terminal> {
        let size = COORD {
            X: columns as i16,
            Y: rows as i16,
        };
        let mut con: HPCON = 0;
        // SAFETY: both handles stay open for the call, and `con` outlives it.
        let result =
            unsafe { (self.create)(size, input.cast(), output.cast(), CONPTY_FLAGS, &mut con) };
        if result != S_OK {
            return Err(std::io::Error::other(format!(
                "CreatePseudoConsole failed: HRESULT {result:#x}"
            )));
        }
        Ok(Terminal {
            con,
            resize: self.resize,
            close: self.close,
        })
    }
}

/// Returns a module already loaded by the process. The system kernel is a KnownDLL loaded
/// at process startup; optional DLLs must never be loaded by a bare name from CWD or PATH.
fn module(name: &str) -> std::io::Result<HANDLE> {
    let wide: Vec<u16> = OsStr::new(name).encode_wide().chain([0]).collect();
    // SAFETY: `wide` is a NUL-terminated module name.
    let loaded = unsafe { GetModuleHandleW(wide.as_ptr()) };
    if loaded.is_null() {
        return Err(std::io::Error::last_os_error());
    }
    Ok(loaded)
}

/// The console's create, resize, and close, taken from one module or not at all.
type Export = unsafe extern "system" fn() -> isize;

fn resolve(from: HANDLE) -> Option<(Export, Export, Export)> {
    Some((
        export(from, c"CreatePseudoConsole")?,
        export(from, c"ResizePseudoConsole")?,
        export(from, c"ClosePseudoConsole")?,
    ))
}

fn export(module: HANDLE, name: &std::ffi::CStr) -> Option<Export> {
    // SAFETY: the module is loaded and the name is NUL-terminated.
    unsafe { GetProcAddress(module, name.as_ptr().cast()) }
}

/// A console. Closing it can block while its host finishes, so the ender thread that drops the
/// task's child is what drops this, as the portable-pty master handle was dropped before.
pub struct Terminal {
    con: HPCON,
    resize: ResizePseudoConsoleFn,
    close: ClosePseudoConsoleFn,
}

impl Terminal {
    /// The console is `columns` by `rows` from now on. ConPTY repaints the whole screen into the
    /// output pipe, which keeps draining on the reading thread while this call runs, so it is
    /// called with no lock capture needs held.
    pub(crate) fn resize(&self, columns: u16, rows: u16) -> std::io::Result<()> {
        let size = COORD {
            X: columns as i16,
            Y: rows as i16,
        };
        // SAFETY: the console was made by the module this function came from, and `size` is a
        // plain value.
        let result = unsafe { (self.resize)(self.con, size) };
        if result != S_OK {
            return Err(std::io::Error::other(format!(
                "ResizePseudoConsole failed: HRESULT {result:#x}"
            )));
        }
        Ok(())
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        // SAFETY: the console was created by this module and is closed once.
        unsafe { (self.close)(self.con) }
    }
}

/// The thread attributes holding the pseudoconsole, deleted when they go out of scope. The
/// storage is `usize`-aligned, as the opaque list requires.
pub(super) struct Attributes {
    data: Vec<usize>,
}

impl Attributes {
    pub(super) fn new(count: u32) -> std::io::Result<Self> {
        let mut bytes: usize = 0;
        // SAFETY: a null list is how the required size is asked for; the call reports it through
        // `bytes` and fails, which is expected here.
        unsafe {
            InitializeProcThreadAttributeList(std::ptr::null_mut(), count, 0, &mut bytes);
        }
        if bytes == 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut data = vec![0_usize; bytes.div_ceil(std::mem::size_of::<usize>())];
        // SAFETY: the storage holds at least the required number of bytes.
        if unsafe {
            InitializeProcThreadAttributeList(data.as_mut_ptr().cast(), count, 0, &mut bytes)
        } == 0
        {
            return Err(std::io::Error::last_os_error());
        }
        Ok(Self { data })
    }

    pub(super) fn as_mut(&mut self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.data.as_mut_ptr().cast()
    }

    /// Hands the console to the process about to be created.
    pub(super) fn set_console(&mut self, terminal: &Terminal) -> std::io::Result<()> {
        // SAFETY: the list is initialized, and the value is the console itself, not its address.
        let set = unsafe {
            UpdateProcThreadAttribute(
                self.as_mut(),
                0,
                PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE as usize,
                terminal.con as *const std::ffi::c_void,
                std::mem::size_of::<HPCON>(),
                std::ptr::null_mut(),
                std::ptr::null(),
            )
        };
        if set == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: `new` initialized the list and this is its only deletion.
        unsafe { DeleteProcThreadAttributeList(self.as_mut()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_lookup_never_loads_an_unregistered_dll() {
        let dir = std::env::temp_dir().join(format!(
            "fastexec-module-test-{}-{}",
            std::process::id(),
            crate::id::random_chars(12).unwrap()
        ));
        std::fs::create_dir(&dir).unwrap();
        let source = std::path::PathBuf::from(std::env::var_os("SystemRoot").unwrap())
            .join("System32")
            .join("version.dll");
        let target = dir.join("fastexec-untrusted-probe.dll");
        std::fs::copy(source, &target).unwrap();
        let refused = module(target.to_str().unwrap()).is_err();
        let _ = std::fs::remove_dir_all(dir);
        assert!(refused, "an optional DLL was loaded just by looking it up");
        assert!(
            module("kernel32.dll").is_ok(),
            "the system kernel is already loaded"
        );
    }
}
