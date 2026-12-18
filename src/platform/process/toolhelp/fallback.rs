//! Win7 process ownership when a parent Job forbids breaking away.

use super::super::windows_ancestry::verified;
use super::{has_entry, snapshot};
use crate::platform::members::{Member, MemberBudget};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::time::{Duration, Instant};
use windows_sys::Win32::Foundation::{
    ERROR_INVALID_PARAMETER, FILETIME, STILL_ACTIVE, WAIT_OBJECT_0,
};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    PROCESSENTRY32W, Process32FirstW, Process32NextW, TH32CS_SNAPPROCESS,
};
use windows_sys::Win32::System::Threading::{
    GetExitCodeProcess, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    PROCESS_SYNCHRONIZE, PROCESS_TERMINATE, QueryFullProcessImageNameW, TerminateProcess,
    WaitForSingleObject,
};

pub(crate) fn creation_time(process: &OwnedHandle) -> io::Result<u64> {
    let mut creation = FILETIME::default();
    let mut exit = FILETIME::default();
    let mut kernel = FILETIME::default();
    let mut user = FILETIME::default();
    // SAFETY: all four times are writable and the process handle stays open.
    if unsafe {
        GetProcessTimes(
            process.as_raw_handle(),
            &mut creation,
            &mut exit,
            &mut kernel,
            &mut user,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((u64::from(creation.dwHighDateTime) << 32) | u64::from(creation.dwLowDateTime))
}

fn descendants(root: u32) -> io::Result<Vec<(u32, u32)>> {
    let snap = snapshot(TH32CS_SNAPPROCESS)?;
    let mut entry = PROCESSENTRY32W {
        dwSize: std::mem::size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    // SAFETY: the snapshot is open and entry has the required size.
    let mut more = has_entry(unsafe { Process32FirstW(snap.as_raw_handle(), &mut entry) })?;
    while more {
        if entry.th32ProcessID != 0 {
            children
                .entry(entry.th32ParentProcessID)
                .or_default()
                .push(entry.th32ProcessID);
        }
        // SAFETY: as for Process32FirstW.
        more = has_entry(unsafe { Process32NextW(snap.as_raw_handle(), &mut entry) })?;
    }
    let mut visited = HashSet::from([root]);
    let mut queue = VecDeque::from([root]);
    let mut edges = Vec::new();
    while let Some(parent) = queue.pop_front() {
        if let Some(ids) = children.remove(&parent) {
            for child in ids {
                if visited.insert(child) {
                    edges.push((parent, child));
                    queue.push_back(child);
                }
            }
        }
    }
    Ok(edges)
}

fn open(pid: u32, rights: u32) -> io::Result<OwnedHandle> {
    // SAFETY: Windows checks the requested access; a successful call gives us a new handle.
    let raw = unsafe { OpenProcess(rights, 0, pid) };
    if raw.is_null() {
        Err(io::Error::last_os_error())
    } else {
        Ok(unsafe { OwnedHandle::from_raw_handle(raw) })
    }
}

fn gone(error: &io::Error) -> bool {
    error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32)
}

fn signaled(process: &OwnedHandle) -> bool {
    // SAFETY: this is a nonblocking wait on a live handle with SYNCHRONIZE access.
    unsafe { WaitForSingleObject(process.as_raw_handle(), 0) == WAIT_OBJECT_0 }
}

fn gone_or_exited(pid: u32) -> bool {
    match open(pid, PROCESS_SYNCHRONIZE) {
        Ok(process) => signaled(&process),
        Err(error) => gone(&error),
    }
}

struct Pin {
    process: OwnedHandle,
    can_wait: bool,
    born: u64,
}

impl Pin {
    fn open(pid: u32) -> io::Result<Self> {
        let (process, can_wait) =
            match open(pid, PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE) {
                Ok(process) => (process, true),
                Err(error) if !gone(&error) => {
                    (open(pid, PROCESS_QUERY_LIMITED_INFORMATION)?, false)
                }
                Err(error) => return Err(error),
            };
        let born = creation_time(&process)?;
        Ok(Self {
            process,
            can_wait,
            born,
        })
    }

    fn exited(&self) -> bool {
        if self.can_wait {
            return signaled(&self.process);
        }
        let mut code = 0;
        // SAFETY: the query handle is open and code is writable.
        unsafe {
            GetExitCodeProcess(self.process.as_raw_handle(), &mut code) != 0
                && code != STILL_ACTIVE as u32
        }
    }

    fn name(&self, budget: &mut MemberBudget<'_>) -> Option<String> {
        if !budget.temporary(32_768 * 2) {
            return None;
        }
        let mut buf = vec![0_u16; 32_768];
        let mut size = buf.len() as u32;
        // SAFETY: buf is writable for size UTF-16 units; the process handle allows limited queries.
        if unsafe {
            QueryFullProcessImageNameW(self.process.as_raw_handle(), 0, buf.as_mut_ptr(), &mut size)
        } == 0
            || !budget.temporary(buf.capacity() * 2 + size as usize * 9)
        {
            return None;
        }
        let path = String::from_utf16_lossy(&buf[..size as usize]);
        Some(path.rsplit('\\').next().unwrap_or(&path).to_owned())
    }
}

fn candidates(root: u32, born: u64) -> io::Result<Vec<(u32, io::Result<Pin>)>> {
    let pins = descendants(root)?
        .into_iter()
        .map(|(_, pid)| (pid, Pin::open(pid)))
        .collect();
    Ok(verified((root, born), descendants(root)?, pins, |p| p.born))
}

pub(crate) fn members(root: u32, born: u64, budget: &mut MemberBudget<'_>) -> Option<Vec<Member>> {
    let mut members = Vec::new();
    for (pid, pin) in candidates(root, born).ok()? {
        let name = match pin {
            Ok(pin) if !pin.exited() => {
                let name = pin.name(budget);
                if budget.refused() {
                    return None;
                }
                if pin.exited()
                    || name
                        .as_ref()
                        .is_some_and(|n| n.eq_ignore_ascii_case("conhost.exe"))
                {
                    continue;
                }
                name
            }
            Err(_) if !gone_or_exited(pid) => None,
            _ => continue,
        };
        let name = match name {
            Some(name) => name,
            None if budget.temporary(1) => "?".to_owned(),
            None => return None,
        };
        budget.retain(name.capacity());
        members.push(Member { pid, name });
    }
    Some(members)
}

fn terminate(handle: &OwnedHandle) -> io::Result<()> {
    // SAFETY: this handle grants termination access and is live during the call.
    if unsafe { TerminateProcess(handle.as_raw_handle(), 1) } != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub(crate) fn kill(root: &OwnedHandle, pid: u32, born: u64) -> io::Result<()> {
    if let Err(error) = terminate(root)
        && !signaled(root)
    {
        return Err(error);
    }
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        let mut remaining = !signaled(root);
        let mut failure = None;
        for (child, candidate) in candidates(pid, born)? {
            match candidate {
                Ok(pin) if !pin.exited() => {
                    // pin keeps this PID reserved while we open a handle with termination rights.
                    let result = open(child, PROCESS_TERMINATE).and_then(|h| terminate(&h));
                    if let Err(error) = result
                        && !gone(&error)
                        && !pin.exited()
                    {
                        failure = Some(error);
                    }
                    remaining = true;
                }
                Err(error) if !gone_or_exited(child) => {
                    failure = Some(error);
                    remaining = true;
                }
                _ => {}
            }
        }
        if !remaining {
            return Ok(());
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(failure.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "descendants remain after TerminateProcess",
                )
            }));
        }
        std::thread::sleep(left.min(Duration::from_millis(10)));
    }
}
