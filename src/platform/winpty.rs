//! Private static winpty client. The task tree owns bash, the client owns the console agent.

use super::{windows_command, windows_images};
use std::ffi::{OsStr, OsString, c_void};
use std::io::{self, PipeReader, PipeWriter, Read};
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::ptr::{NonNull, null, null_mut};
use std::sync::{Arc, Mutex};
use windows_sys::Win32::Foundation::{GENERIC_READ, GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, OPEN_EXISTING, SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows_sys::Win32::System::Pipes::GetNamedPipeServerProcessId;
use windows_sys::Win32::System::Threading::{GetProcessId, TerminateProcess};

type Ptr = *mut c_void;
const SUSPENDED: u64 = 4;
const BREAKAWAY: u64 = 8;
const AGENT_TIMEOUT: u32 = 7;

#[repr(C)]
#[derive(Default)]
struct Resize {
    through: u64,
    cols: i32,
    rows: i32,
    buffer_cols: i32,
}

impl Resize {
    fn boundary(self, columns: u16, rows: u16) -> io::Result<u64> {
        if (self.cols, self.rows) != (columns.into(), rows.into()) {
            return Err(io::Error::other(format!(
                "winpty: requested {columns}x{rows}, got {}x{}",
                self.cols, self.rows
            )));
        }
        if self.buffer_cols != self.cols {
            return Err(io::Error::other(format!(
                "winpty: requested {columns} columns, console buffer wraps at {}",
                self.buffer_cols
            )));
        }
        Ok(self.through)
    }
}

// vendor/winpty/src/include/winpty.h.
unsafe extern "C" {
    fn winpty_open_at(agent: *const u16, cols: i32, rows: i32, error: *mut Ptr) -> Ptr;
    fn winpty_agent_process(pty: Ptr) -> HANDLE;
    fn winpty_conin_name(pty: Ptr) -> *const u16;
    fn winpty_conout_name(pty: Ptr) -> *const u16;
    fn winpty_spawn_config_new(
        flags: u64,
        app: *const u16,
        command: *const u16,
        cwd: *const u16,
        env: *const u16,
        error: *mut Ptr,
    ) -> Ptr;
    fn winpty_spawn_config_free(config: Ptr);
    fn winpty_spawn(
        pty: Ptr,
        config: Ptr,
        process: *mut HANDLE,
        thread: *mut HANDLE,
        create_error: *mut u32,
        error: *mut Ptr,
    ) -> i32;
    fn winpty_set_size(pty: Ptr, cols: i32, rows: i32, result: *mut Resize, error: *mut Ptr)
    -> i32;
    fn winpty_resume_output(pty: Ptr, error: *mut Ptr) -> i32;
    fn winpty_finish(pty: Ptr, error: *mut Ptr) -> i32;
    fn winpty_free(pty: Ptr);
    fn winpty_error_code(error: Ptr) -> u32;
    fn winpty_error_msg(error: Ptr) -> *const u16;
    fn winpty_error_free(error: Ptr);
}

fn failure(error: Ptr) -> io::Error {
    // SAFETY: each failed call transfers its error here. The string lives until free.
    let message = unsafe {
        let text = winpty_error_msg(error);
        let mut len = 0;
        while *text.add(len) != 0 {
            len += 1;
        }
        let message = String::from_utf16_lossy(std::slice::from_raw_parts(text, len));
        winpty_error_free(error);
        message
    };
    io::Error::other(format!("winpty: {message}"))
}

// A broken data pipe is EOF only after a successful final scrape. The reader
// takes this lock only at EOF, so output can drain throughout the finish RPC.
type Completion = Arc<Mutex<Option<io::Result<()>>>>;

pub struct Terminal {
    raw: NonNull<c_void>,
    completion: Completion,
}

// SAFETY: the native client serializes its RPCs. Only the last owner frees it.
unsafe impl Send for Terminal {}
unsafe impl Sync for Terminal {}

impl Drop for Terminal {
    fn drop(&mut self) {
        // SAFETY: open transferred this client to us and no call can outlive its borrow.
        unsafe { winpty_free(self.raw.as_ptr()) }
    }
}

impl Terminal {
    pub(crate) fn resize(
        &self,
        columns: u16,
        rows: u16,
        apply: impl FnOnce(io::Result<u64>) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut result = Resize::default();
        let mut error = null_mut();
        // SAFETY: the client and its agent handle are live for this call.
        unsafe {
            if winpty_set_size(
                self.raw.as_ptr(),
                columns.into(),
                rows.into(),
                &mut result,
                &mut error,
            ) == 0
            {
                if winpty_error_code(error) == AGENT_TIMEOUT {
                    // A blocked console call cannot observe the control pipe disconnect.
                    TerminateProcess(winpty_agent_process(self.raw.as_ptr()), 1);
                }
                return Err(failure(error));
            }
        }
        let applied = apply(result.boundary(columns, rows));
        // Even if capture stopped, release the hold so raw output can drain.
        // SAFETY: resize holds the task control through both RPCs.
        unsafe {
            if winpty_resume_output(self.raw.as_ptr(), &mut error) == 0 {
                TerminateProcess(winpty_agent_process(self.raw.as_ptr()), 1);
                return Err(failure(error));
            }
        }
        applied
    }

    pub(crate) fn finish(&self) {
        let mut end = self.completion.lock().unwrap_or_else(|e| e.into_inner());
        let mut error = null_mut();
        // SAFETY: the ender holds the client after removing the resize control.
        *end = Some(
            if unsafe { winpty_finish(self.raw.as_ptr(), &mut error) } != 0 {
                Ok(())
            } else {
                // Unblock the reader and any outstanding write within the task's drain budget.
                // SAFETY: the client owns this agent until winpty_free.
                unsafe { TerminateProcess(winpty_agent_process(self.raw.as_ptr()), 1) };
                Err(failure(error))
            },
        );
    }
}

pub(super) struct Output {
    pipe: PipeReader,
    completion: Completion,
}

impl Read for Output {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.pipe.read(buf) {
            Ok(0) if !buf.is_empty() => {}
            Err(e)
                if e.kind() == io::ErrorKind::BrokenPipe
                    || matches!(e.raw_os_error(), Some(109 | 232 | 233)) => {}
            result => return result,
        }
        match self
            .completion
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            Some(Ok(())) => Ok(0),
            Some(Err(error)) => Err(io::Error::other(format!(
                "winpty final capture failed: {error}"
            ))),
            None => Err(io::Error::other(
                "winpty agent disconnected before final capture",
            )),
        }
    }
}

pub(super) struct Session {
    pub terminal: Terminal,
    pub input: PipeWriter,
    pub output: Output,
}

impl Session {
    pub(super) fn open(cols: u16, rows: u16) -> io::Result<Self> {
        let path = windows_images::winpty_agent().map_err(io::Error::other)?;
        let agent = windows_command::nul_terminated(path.as_os_str())?;
        let mut error = null_mut();
        // SAFETY: the verified path is NUL-terminated and remains pinned by windows_images.
        let raw = unsafe { winpty_open_at(agent.as_ptr(), cols.into(), rows.into(), &mut error) };
        let terminal = Terminal {
            raw: NonNull::new(raw).ok_or_else(|| failure(error))?,
            completion: Arc::default(),
        };
        // SAFETY: the agent handle and the two NUL-terminated names are borrowed from terminal.
        let (pid, input, output) = unsafe {
            (
                GetProcessId(winpty_agent_process(raw)),
                winpty_conin_name(raw),
                winpty_conout_name(raw),
            )
        };
        if pid == 0 || input.is_null() || output.is_null() {
            return Err(io::Error::other(
                "winpty did not provide its agent and data pipes",
            ));
        }
        let connect = |name, access| {
            // SAFETY: both callers supply a local pipe name held by terminal.
            let raw = unsafe {
                CreateFileW(
                    name,
                    access,
                    0,
                    null(),
                    OPEN_EXISTING,
                    SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                    null_mut(),
                )
            };
            if raw == INVALID_HANDLE_VALUE {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: CreateFileW returned a new synchronous pipe handle.
            let pipe = unsafe { OwnedHandle::from_raw_handle(raw) };
            let mut server = 0;
            // SAFETY: the pipe stays open and the agent handle pins its PID.
            if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut server) } == 0 {
                return Err(io::Error::last_os_error());
            }
            if server != pid {
                return Err(io::Error::other(
                    "winpty data pipe belongs to another process",
                ));
            }
            Ok(pipe)
        };
        Ok(Self {
            input: PipeWriter::from(connect(input, GENERIC_WRITE)?),
            output: Output {
                pipe: PipeReader::from(connect(output, GENERIC_READ)?),
                completion: Arc::clone(&terminal.completion),
            },
            terminal,
        })
    }

    pub(super) fn spawn(
        &self,
        bash: &OsStr,
        args: &[OsString],
        cwd: &OsStr,
        block: &[u16],
        breakaway: bool,
    ) -> io::Result<(OwnedHandle, OwnedHandle)> {
        let app = windows_command::nul_terminated(bash)?;
        let command = windows_command::command_line_of(bash, args)?;
        let cwd = windows_command::nul_terminated(cwd)?;
        if !block.ends_with(&[0, 0]) {
            return Err(io::Error::other("unterminated Windows environment block"));
        }
        let flags = SUSPENDED | if breakaway { BREAKAWAY } else { 0 };
        let mut error = null_mut();
        // SAFETY: the four terminated inputs live through the copy into the config.
        let config = unsafe {
            winpty_spawn_config_new(
                flags,
                app.as_ptr(),
                command.as_ptr(),
                cwd.as_ptr(),
                block.as_ptr(),
                &mut error,
            )
        };
        if config.is_null() {
            return Err(failure(error));
        }
        let (mut process, mut thread, mut code) = (null_mut(), null_mut(), 0);
        // SAFETY: the client and config stay live, and the output slots are distinct.
        let spawned = unsafe {
            let ok = winpty_spawn(
                self.terminal.raw.as_ptr(),
                config,
                &mut process,
                &mut thread,
                &mut code,
                &mut error,
            );
            winpty_spawn_config_free(config);
            ok
        };
        if spawned == 0 {
            let error = failure(error);
            return Err(if code == 0 {
                error
            } else {
                io::Error::from_raw_os_error(code as i32)
            });
        }
        // SAFETY: a successful suspended spawn transfers both validated handles.
        Ok(unsafe {
            (
                OwnedHandle::from_raw_handle(process),
                OwnedHandle::from_raw_handle(thread),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resize_requires_both_the_viewport_and_the_wrap_column() {
        let measured = |cols, buffer_cols| Resize {
            through: 321,
            cols,
            rows: 24,
            buffer_cols,
        };
        assert!(measured(80, 120).boundary(80, 24).is_err());
        assert!(measured(79, 80).boundary(80, 24).is_err());
        assert!(measured(80, 80).boundary(80, 25).is_err());
        assert_eq!(measured(80, 80).boundary(80, 24).unwrap(), 321);
    }

    #[test]
    fn eof_requires_a_confirmed_final_capture() {
        for status in [None, Some(Err(io::Error::other("timed out"))), Some(Ok(()))] {
            let expected = matches!(status, Some(Ok(())));
            let (pipe, writer) = io::pipe().unwrap();
            let mut reader = Output {
                pipe,
                completion: Arc::new(Mutex::new(status)),
            };
            drop(writer);
            assert_eq!(matches!(reader.read(&mut [0]), Ok(0)), expected);
        }
    }
}
