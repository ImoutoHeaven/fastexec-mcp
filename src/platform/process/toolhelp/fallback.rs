//! Win7 process ownership when a parent Job forbids breaking away.

use super::super::types::{FallbackPin as Pin, WindowsRoot, lock};
use super::super::windows_ancestry::{track, verified};
use super::{has_entry, snapshot};
use crate::platform::members::{Member, MemberBudget};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::sync::Mutex;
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

fn descendants(roots: &[(u32, u64)], missing: &mut HashSet<u32>) -> io::Result<Vec<(u32, u32)>> {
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
            missing.remove(&entry.th32ProcessID);
            children
                .entry(entry.th32ParentProcessID)
                .or_default()
                .push(entry.th32ProcessID);
        }
        // SAFETY: as for Process32FirstW.
        more = has_entry(unsafe { Process32NextW(snap.as_raw_handle(), &mut entry) })?;
    }
    let mut queue: VecDeque<_> = roots.iter().map(|&(pid, _)| pid).collect();
    let mut visited: HashSet<_> = queue.iter().copied().collect();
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

fn candidates(
    root: (u32, u64),
    known: &mut HashMap<u32, Pin>,
) -> io::Result<Vec<(u32, io::Result<&Pin>)>> {
    // A parent can start a child after either snapshot. Keep its PID pinned through
    // one full scan after exit so we can verify even that last child.
    let mut roots = vec![root];
    let mut exited = Vec::new();
    let mut missing = HashSet::new();
    for (&pid, pin) in known.iter() {
        roots.push((pid, pin.born));
        if pin.exited() {
            exited.push(pid);
        } else if !pin.can_wait {
            // Exit code 259 looks live. Both snapshots must omit the PID to resolve it.
            missing.insert(pid);
        }
    }
    let first = descendants(&roots, &mut missing)?;
    // After all tracked descendants exited, a first scan with no new edges
    // leaves nothing to verify. Query-only pins still need both snapshots.
    let rows = if first.is_empty() && exited.len() == known.len() {
        Vec::new()
    } else {
        let pins = first
            .into_iter()
            .map(|(_, pid)| (pid, Pin::open(pid)))
            .collect();
        let edges = descendants(&roots, &mut missing)?;
        verified(&roots, edges, pins, |p| p.born)
    };
    missing.extend(exited);
    Ok(track(known, missing, rows, gone_or_exited))
}

pub(crate) fn members(
    root: (u32, u64),
    known: &mut HashMap<u32, Pin>,
    budget: &mut MemberBudget<'_>,
) -> Option<Vec<Member>> {
    let mut members = Vec::new();
    for (pid, pin) in candidates(root, known).ok()? {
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
            Err(_) => None,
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
    if members.is_empty() && known.values().any(Pin::exited) {
        return None;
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

pub(crate) fn kill(held_root: &Mutex<Option<WindowsRoot>>, identity: (u32, u64)) -> io::Result<()> {
    let mut held = lock(held_root);
    let Some(root) = held.as_ref() else {
        return Ok(());
    };
    if let Err(error) = terminate(&root.process)
        && !signaled(&root.process)
    {
        return Err(error);
    }
    let deadline = Instant::now() + Duration::from_millis(500);
    let mut first = true;
    loop {
        let Some(root) = held.as_mut() else {
            return Ok(());
        };
        // Start terminating known live children before a slow system snapshot.
        // Query-only pins need a snapshot to disambiguate exit code 259.
        let early = first && root.descendants.values().any(|p| p.can_wait && !p.exited());
        first = false;
        let root_running = !signaled(&root.process);
        let mut failure = None;
        let targets = if early {
            root.descendants
                .iter()
                .filter(|(_, pin)| pin.can_wait)
                .map(|(&pid, pin)| (pid, Ok(pin)))
                .collect()
        } else {
            candidates(identity, &mut root.descendants)?
        };
        let remaining = root_running || !targets.is_empty();
        for (child, candidate) in targets {
            match candidate {
                Ok(pin) => {
                    if pin.exited() {
                        continue;
                    }
                    // pin keeps this PID reserved while we open a handle with termination rights.
                    let result = open(child, PROCESS_TERMINATE).and_then(|h| terminate(&h));
                    if let Err(error) = result
                        && !gone(&error)
                        && !pin.exited()
                    {
                        failure = Some(error);
                    }
                }
                Err(error) => failure = Some(error),
            }
        }
        drop(held);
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
        held = lock(held_root);
    }
}
