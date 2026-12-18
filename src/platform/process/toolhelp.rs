//! ToolHelp enumeration for suspended threads and the legacy Windows process tree.

use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use windows_sys::Win32::Foundation::{ERROR_NO_MORE_FILES, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, TH32CS_SNAPTHREAD, THREADENTRY32, Thread32First, Thread32Next,
};
use windows_sys::Win32::System::Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME};

#[cfg(feature = "legacy-windows")]
pub(super) mod fallback;

fn snapshot(flags: u32) -> io::Result<OwnedHandle> {
    // SAFETY: flags select a system snapshot, with no additional arguments.
    let handle = unsafe { CreateToolhelp32Snapshot(flags, 0) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call returned a new owned handle.
    Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
}

fn has_entry(ok: i32) -> io::Result<bool> {
    if ok != 0 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
        Ok(false)
    } else {
        Err(error)
    }
}

/// Resumes every thread of a process created with `CREATE_SUSPENDED`.
pub(crate) fn resume_threads(pid: u32) -> io::Result<()> {
    let snapshot = snapshot(TH32CS_SNAPTHREAD)?;
    let mut entry = THREADENTRY32 {
        dwSize: std::mem::size_of::<THREADENTRY32>() as u32,
        ..Default::default()
    };
    let mut resumed = false;
    // SAFETY: snapshot is live and entry has the documented size.
    let mut more = has_entry(unsafe { Thread32First(snapshot.as_raw_handle(), &mut entry) })?;
    while more {
        if entry.th32OwnerProcessID == pid {
            // SAFETY: the thread ID is from the snapshot.
            let raw = unsafe { OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID) };
            if raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the returned thread handle is owned and has suspend/resume access.
            let thread = unsafe { OwnedHandle::from_raw_handle(raw) };
            if unsafe { ResumeThread(thread.as_raw_handle()) } == u32::MAX {
                return Err(io::Error::last_os_error());
            }
            resumed = true;
        }
        // SAFETY: as for Thread32First.
        more = has_entry(unsafe { Thread32Next(snapshot.as_raw_handle(), &mut entry) })?;
    }
    if resumed {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            "no suspended thread found",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::has_entry;
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_NO_MORE_FILES, SetLastError};

    #[test]
    fn enumeration_distinguishes_end_from_failure() {
        assert!(has_entry(1).unwrap());
        // SAFETY: last-error state belongs to this thread.
        unsafe { SetLastError(ERROR_NO_MORE_FILES) };
        assert!(!has_entry(0).unwrap());
        unsafe { SetLastError(ERROR_ACCESS_DENIED) };
        assert_eq!(
            has_entry(0).unwrap_err().raw_os_error(),
            Some(ERROR_ACCESS_DENIED as i32)
        );
    }
}
