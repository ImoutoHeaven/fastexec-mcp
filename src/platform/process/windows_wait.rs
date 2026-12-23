//! Wait for Git Bash in either Windows terminal backend.

use std::io::Read;
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{WAIT_OBJECT_0, WAIT_TIMEOUT};
use windows_sys::Win32::System::Threading::{
    GetExitCodeProcess, INFINITE, TerminateProcess, WaitForSingleObject,
};

/// How often the wait looks at the script's status file and at the root.
const STATUS_SLICE: Duration = Duration::from_millis(100);
/// How long a root may stay alive after its script finished before it is ended for the task.
const END_GRACE: Duration = Duration::from_secs(5);

/// Blocks until the root bash exits and returns the code it reports, and whether the end was
/// forced because its script had finished while the root itself never terminated.
///
/// A root can deadlock inside its own exit (msys-2.0.dll blocks in a handle close under a
/// pseudoconsole), and then the process never terminates and its task would never end. The
/// script's EXIT trap writes its status to `status`, so the file appearing means the script
/// finished: from there the root gets [`END_GRACE`] to exit on its own before it is terminated.
/// A native call that fails asks for no verdict at all: the plain wait then reports whatever the
/// root itself does.
pub(super) fn wait(process: &OwnedHandle, status: Option<&std::path::Path>) -> (i32, bool) {
    let Some(status) = status else {
        return (wait_forever(process), false);
    };
    let mut seen: Option<Instant> = None;
    loop {
        // SAFETY: the handle is owned by the child and alive for the call.
        let waited = unsafe {
            WaitForSingleObject(process.as_raw_handle(), STATUS_SLICE.as_millis() as u32)
        };
        match waited {
            WAIT_OBJECT_0 => return (exit_code(process), false),
            WAIT_TIMEOUT => {}
            // A failing wait proves nothing, so the plain wait reports the root's own outcome.
            _ => return (wait_forever(process), false),
        }
        if seen.is_none() && status.exists() {
            seen = Some(Instant::now());
        }
        let Some(since) = seen else {
            continue;
        };
        if since.elapsed() < END_GRACE {
            continue;
        }
        // A file that never holds a complete record still ends the task, with status 1.
        let code = script_status(status).unwrap_or(1);
        // SAFETY: the handle is a live process of this call.
        if unsafe { TerminateProcess(process.as_raw_handle(), code as u32) } == 0 {
            // The force did not land, so nothing is claimed about the end.
            return (wait_forever(process), false);
        }
        // SAFETY: as above; the root is now ending with the code the call asked for.
        if unsafe { WaitForSingleObject(process.as_raw_handle(), END_GRACE.as_millis() as u32) }
            != WAIT_OBJECT_0
        {
            return (wait_forever(process), false);
        }
        return match exit_code_status(process) {
            // Only a force that landed and reported the script's own status is a forced end.
            Some(actual) if actual == code => (code, true),
            Some(actual) => (actual, false),
            None => (wait_forever(process), false),
        };
    }
}

/// The script's exit status, once its trap has written a complete record: a newline-terminated
/// decimal in 0..=255. A file caught mid-write, or holding anything else, is not a record yet.
fn script_status(path: &std::path::Path) -> Option<i32> {
    let mut bytes = [0_u8; 8];
    let mut file = std::fs::File::open(path).ok()?;
    let mut read = 0;
    while read < bytes.len() {
        match file.read(&mut bytes[read..]) {
            Ok(0) => break,
            Ok(count) => read += count,
            Err(_) => return None,
        }
    }
    // A record is at most four bytes; a full buffer holds trailing junk, not a status.
    if read == bytes.len() {
        return None;
    }
    let text = std::str::from_utf8(&bytes[..read]).ok()?;
    text.strip_suffix('\n')?.parse::<u8>().ok().map(i32::from)
}

/// Blocks until the root bash exits, whatever it takes.
fn wait_forever(process: &OwnedHandle) -> i32 {
    // SAFETY: the handle is owned by the child and alive for the call.
    let waited = unsafe { WaitForSingleObject(process.as_raw_handle(), INFINITE) };
    if waited != WAIT_OBJECT_0 {
        return 1;
    }
    exit_code(process)
}

/// The root's exit code, or `1` when the OS would not report one.
fn exit_code(process: &OwnedHandle) -> i32 {
    exit_code_status(process).unwrap_or(1)
}

/// The root's exit code, or `None` when the OS would not report one.
fn exit_code_status(process: &OwnedHandle) -> Option<i32> {
    // SAFETY: the handle is owned by the child and alive for the call.
    unsafe {
        let mut code = 0;
        if GetExitCodeProcess(process.as_raw_handle(), &mut code) == 0 {
            return None;
        }
        // `Child::wait` reads the msys signal convention into this code; it is not applied twice.
        Some(code as i32)
    }
}

#[cfg(test)]
mod tests {
    use super::script_status;

    /// What the trap's file can hold at the moment the wait looks at it.
    #[test]
    fn script_status_reads_only_a_complete_record() {
        let dir =
            std::env::temp_dir().join(format!("fastexec-script-status-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a scratch directory");
        let cases = [
            ("0\n", Some(0)),
            ("7\n", Some(7)),
            ("255\n", Some(255)),
            ("256\n", None),
            ("-1\n", None),
            ("\n", None),
            ("7", None),
            ("7\n8\n", None),
            ("0000000\n7\n", None),
            ("x\n", None),
            ("", None),
        ];
        for (index, (contents, expected)) in cases.iter().enumerate() {
            let path = dir.join(format!("{index}.exit"));
            std::fs::write(&path, contents).expect("the case file");
            assert_eq!(script_status(&path), *expected, "{contents:?}");
        }
        assert_eq!(script_status(&dir.join("absent.exit")), None);
        std::fs::remove_dir_all(&dir).expect("the scratch directory to go");
    }
}
