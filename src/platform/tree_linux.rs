//! Linux subreaper ownership; pidfds keep a scanned PID from becoming an unrelated kill target.

use crate::platform::members::{Member, MemberBudget};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

struct Pinned(OwnedFd);

impl Pinned {
    fn open(pid: i32) -> io::Result<Self> {
        // SAFETY: pidfd_open takes a PID and zero flags and returns a new owned descriptor.
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd as i32) }))
    }

    fn signal(&self, signal: i32) -> io::Result<()> {
        // SAFETY: the descriptor pins one process; a null siginfo asks for ordinary signal semantics.
        let result = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                self.0.as_raw_fd(),
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        };
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn exited(&self) -> io::Result<bool> {
        let mut fd = libc::pollfd {
            fd: self.0.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // SAFETY: the initialized array has one valid descriptor, and the poll never waits.
            let result = unsafe { libc::poll(&mut fd, 1, 0) };
            if result >= 0 {
                return Ok(result > 0);
            }
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
}

#[cfg(target_os = "android")]
pub fn require_android_pidfd_api() -> io::Result<()> {
    let mut value = [0_u8; libc::PROP_VALUE_MAX as usize];
    // SAFETY: Bionic writes at most PROP_VALUE_MAX bytes, including the trailing NUL.
    let len = unsafe {
        libc::__system_property_get(c"ro.build.version.sdk".as_ptr(), value.as_mut_ptr().cast())
    };
    let sdk = usize::try_from(len)
        .ok()
        .and_then(|len| value.get(..len))
        .and_then(|value| std::str::from_utf8(value).ok())
        .unwrap_or_default();
    check_android_pidfd_api(sdk)
}

#[cfg(any(target_os = "android", test))]
fn check_android_pidfd_api(sdk: &str) -> io::Result<()> {
    // Older Android app filters can kill the process on a pidfd syscall.
    if sdk.parse::<u32>().is_ok_and(|level| level >= 31) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Fastexec tasks require Android 12 (API 31) or newer for pidfd support",
        ))
    }
}

fn probe_pidfd() -> io::Result<()> {
    Pinned::open(std::process::id() as i32)?.signal(0)
}

#[cfg(all(target_os = "linux", feature = "legacy-linux"))]
fn pidfd_available(probe: io::Result<()>) -> io::Result<bool> {
    match probe {
        Ok(()) => Ok(true),
        Err(error) if error.raw_os_error() == Some(libc::ENOSYS) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Verify both pidfd syscalls before a task can create children that require safe cleanup.
pub fn acquire() -> io::Result<()> {
    #[cfg(target_os = "android")]
    require_android_pidfd_api()?;
    #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
    pidfd_available(probe_pidfd())?;
    #[cfg(not(all(target_os = "linux", feature = "legacy-linux")))]
    probe_pidfd()?;
    // SAFETY: this process has not spawned children yet, and the flag is inherited by none of them.
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[derive(Debug)]
struct Entry {
    pid: i32,
    parent: i32,
    group: i32,
    session: i32,
    start: u64,
    zombie: bool,
    name: String,
}

fn parse(pid: i32, bytes: &[u8]) -> io::Result<Entry> {
    let stat = String::from_utf8_lossy(bytes);
    let (head, rest) = stat
        .rsplit_once(')')
        .ok_or_else(|| io::Error::other("invalid process stat"))?;
    let name = head
        .split_once('(')
        .ok_or_else(|| io::Error::other("invalid process name"))?
        .1
        .to_string();
    let fields: Vec<&str> = rest.split_whitespace().collect();
    let number = |index: usize| -> io::Result<i32> {
        fields
            .get(index)
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| io::Error::other("invalid process ancestry"))
    };
    let start = fields
        .get(19)
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::other("invalid process start time"))?;
    Ok(Entry {
        pid,
        parent: number(1)?,
        group: number(2)?,
        session: number(3)?,
        start,
        zombie: fields.first() == Some(&"Z"),
        name,
    })
}

fn is_skippable_proc_error(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::ENOENT | libc::ESRCH | libc::EACCES | libc::EPERM)
    )
}

fn entry(pid: i32) -> io::Result<Option<Entry>> {
    entry_reserved(pid, &mut MemberBudget::unlimited())
}

fn entry_reserved(pid: i32, budget: &mut MemberBudget<'_>) -> io::Result<Option<Entry>> {
    use std::io::Read;
    let refused = || io::Error::other("member names exceed the active memory budget");
    if !budget.temporary(128) {
        return Err(refused());
    }
    let mut file = match std::fs::File::open(format!("/proc/{pid}/stat")) {
        Ok(file) => file,
        Err(error) if is_skippable_proc_error(&error) => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 4096];
    loop {
        let count = match file.read(&mut chunk) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            // A process that exits between open() and read() makes proc_pid_stat return ESRCH;
            // hidepid, SELinux, or non-root Android can also deny /proc/<pid>/stat.
            Err(error) if is_skippable_proc_error(&error) => {
                return Ok(None);
            }
            other => other?,
        };
        if count == 0 {
            break;
        }
        let wanted = bytes.len().saturating_add(count);
        if wanted > bytes.capacity() {
            if !budget.temporary(bytes.capacity().saturating_add(wanted)) {
                return Err(refused());
            }
            bytes
                .try_reserve_exact(wanted - bytes.len())
                .map_err(io::Error::other)?;
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
    // Lossy UTF-8 expands at most threefold and its String may grow geometrically.
    // parse copies the final name while that conversion and the raw bytes coexist.
    if !budget.temporary(
        bytes
            .capacity()
            .saturating_add(bytes.len().saturating_mul(9)),
    ) {
        return Err(refused());
    }
    let parsed = parse(pid, &bytes)?;
    budget.retain(parsed.name.capacity());
    Ok(Some(parsed))
}

fn snapshot_reserved(
    host: i32,
    require_host: bool,
    budget: &mut MemberBudget<'_>,
) -> io::Result<(bool, Vec<Entry>)> {
    let mut entries = Vec::new();
    for item in std::fs::read_dir("/proc")? {
        let item = item?;
        let Some(pid) = item.file_name().to_str().and_then(|name| name.parse().ok()) else {
            continue;
        };
        if let Some(entry) = entry_reserved(pid, budget)? {
            entries.push(entry);
        }
    }
    let host_present = entries.iter().any(|entry| entry.pid == host);
    if require_host && !host_present {
        return Err(io::Error::other("the task host is absent from /proc"));
    }
    let inside = owned(host, entries.iter());
    let descendants = entries
        .into_iter()
        .filter(|entry| entry.pid != host && !entry.zombie && inside.contains(&entry.pid))
        .collect();
    Ok((host_present, descendants))
}

fn owned<'a>(
    host: i32,
    entries: impl Iterator<Item = &'a Entry> + Clone,
) -> std::collections::HashSet<i32> {
    let mut inside = std::collections::HashSet::from([host]);
    loop {
        let before = inside.len();
        for entry in entries.clone() {
            if inside.contains(&entry.parent) || entry.session == host || entry.group == host {
                inside.insert(entry.pid);
            }
        }
        if inside.len() == before {
            break;
        }
    }
    inside
}

pub fn members(host: i32, budget: &mut MemberBudget<'_>) -> io::Result<Vec<Member>> {
    Ok(snapshot_reserved(host, true, budget)?
        .1
        .into_iter()
        .map(|entry| Member {
            pid: entry.pid as u32,
            name: entry.name,
        })
        .collect())
}

pub fn kill(host: i32) -> io::Result<()> {
    #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
    if !pidfd_available(probe_pidfd())? {
        return kill_legacy(host);
    }
    kill_pinned(host, 64)
}

fn descriptor_limit(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

fn kill_pinned(host: i32, batch: usize) -> io::Result<()> {
    let reaper = match Pinned::open(host) {
        Ok(reaper) => Some(reaper),
        // The host exits only after waitpid confirms ECHILD; ESRCH means it already exited.
        Err(error) if error.raw_os_error() == Some(libc::ESRCH) => None,
        Err(error) => return Err(error),
    };
    for _ in 0..200 {
        let (host_present, entries) =
            snapshot_reserved(host, false, &mut MemberBudget::unlimited())?;
        // An empty scan can overlap an orphan's adoption. The host itself exits only after
        // waitpid confirms ECHILD; wait for its pidfd rather than killing a still-owning reaper.
        let reaper_exited = match &reaper {
            Some(reaper) => reaper.exited()?,
            None => true,
        };
        if !host_present && !reaper_exited {
            return Err(io::Error::other("the task host is absent from /proc"));
        }
        if entries.is_empty() && reaper_exited {
            return Ok(());
        }
        signal_batches(host, entries, batch, |handle| handle.signal(libc::SIGKILL))?;
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    Err(io::Error::new(
        io::ErrorKind::WouldBlock,
        "descendants remain after SIGKILL; the task host stays alive",
    ))
}

fn signal_batches(
    host: i32,
    mut entries: Vec<Entry>,
    batch: usize,
    mut signal: impl FnMut(&Pinned) -> io::Result<()>,
) -> io::Result<()> {
    // Pop direct children and session members first. Each can prove ownership with
    // one pidfd, and the host will adopt their children for the next scan.
    entries.sort_unstable_by_key(|e| (e.parent == host, e.session == host || e.group == host));
    let mut denied = None;
    while !entries.is_empty() {
        let mut pinned = Vec::with_capacity(batch.min(entries.len()));
        while pinned.len() < batch
            && let Some(old) = entries.pop()
        {
            match Pinned::open(old.pid) {
                Ok(handle) => pinned.push((old, handle)),
                Err(error) if error.raw_os_error() == Some(libc::ESRCH) => {}
                Err(error) if descriptor_limit(&error) && !pinned.is_empty() => {
                    entries.push(old);
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        // Rebuild ancestry only from the pinned batch. If pidfds took the last descriptor,
        // release the lowest-priority one so /proc can open the remaining records.
        let mut current = Vec::with_capacity(pinned.len());
        while let Some((old, handle)) = pinned.pop() {
            let observed = match entry(old.pid) {
                Err(error) if descriptor_limit(&error) && !pinned.is_empty() => {
                    entries.push(old);
                    continue;
                }
                result => result?,
            };
            if let Some(entry) = observed
                && entry.start == old.start
                && !entry.zombie
                && !handle.exited()?
            {
                current.push((entry, handle));
            }
        }
        let inside = owned(host, current.iter().map(|(entry, _)| entry));
        for (entry, handle) in current {
            if inside.contains(&entry.pid)
                && let Err(error) = signal(&handle)
                && error.raw_os_error() != Some(libc::ESRCH)
            {
                denied = Some(error);
            }
        }
    }
    denied.map_or(Ok(()), Err)
}

#[cfg(all(target_os = "linux", feature = "legacy-linux"))]
fn legacy_reaper_exited(host: i32, start: Option<u64>) -> io::Result<bool> {
    // On lifeline EOF an empty scan can race orphan adoption. Our waitpid loop,
    // not this watcher, decides when the host has no children left.
    if host == std::process::id() as i32 {
        return Ok(false);
    }
    match start {
        None => Ok(true),
        Some(start) => Ok(entry(host)?.is_none_or(|entry| entry.start != start || entry.zombie)),
    }
}

#[cfg(all(target_os = "linux", feature = "legacy-linux"))]
fn kill_legacy(host: i32) -> io::Result<()> {
    let host_start = entry(host)?.filter(|e| !e.zombie).map(|e| e.start);
    for _ in 0..200 {
        let (host_present, entries) =
            snapshot_reserved(host, false, &mut MemberBudget::unlimited())?;
        let reaper_exited = legacy_reaper_exited(host, host_start)?;
        if !host_present && !reaper_exited {
            return Err(io::Error::other("the task host is absent from /proc"));
        }
        if entries.is_empty() {
            if reaper_exited {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
            continue;
        }
        let mut current = Vec::with_capacity(entries.len());
        for old in entries {
            if let Some(entry) = entry(old.pid)?
                && entry.start == old.start
                && !entry.zombie
            {
                current.push(entry);
            }
        }
        let inside = owned(host, current.iter());
        // shortcut: /proc and kill(2) cannot pin a PID between the last read and signal,
        // use Linux 5.3+ with pidfds for atomic identity.
        let mut denied = None;
        for entry in current {
            if inside.contains(&entry.pid)
                // SAFETY: kill takes a numeric PID and signal, with no pointer arguments.
                && unsafe { libc::kill(entry.pid, libc::SIGKILL) } < 0
            {
                let error = io::Error::last_os_error();
                if error.raw_os_error() != Some(libc::ESRCH) {
                    denied = Some(error);
                }
            }
        }
        if let Some(error) = denied {
            return Err(error);
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    Err(io::Error::new(
        io::ErrorKind::WouldBlock,
        "descendants remain after SIGKILL; the task host stays alive",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skippable_proc_errors_accept_gone_and_denied_entries_only() {
        for code in [libc::ENOENT, libc::ESRCH, libc::EACCES, libc::EPERM] {
            assert!(is_skippable_proc_error(&io::Error::from_raw_os_error(code)));
        }
        for code in [libc::EIO, libc::EINVAL] {
            assert!(!is_skippable_proc_error(&io::Error::from_raw_os_error(
                code
            )));
        }
    }

    #[test]
    fn stat_names_may_contain_parentheses_and_non_utf8_bytes() {
        let mut stat = b"27 (a ) \xff name) S 4 5 6 ".to_vec();
        stat.extend_from_slice(format!("{}123 0", "0 ".repeat(15)).as_bytes());
        let entry = parse(27, &stat).unwrap();
        assert_eq!(
            (entry.parent, entry.group, entry.session, entry.start),
            (4, 5, 6, 123)
        );
        assert_eq!(entry.name, "a ) \u{fffd} name");
        assert!(parse(27, b"27 (broken) S").is_err());
    }

    #[test]
    fn member_names_reserve_before_read_and_conversion() {
        let pid = std::process::id() as i32;
        let mut deny = |_| false;
        let mut denied = MemberBudget::new(&mut deny);
        assert!(entry_reserved(pid, &mut denied).is_err());
        assert!(denied.refused());

        let mut peak = 0;
        let mut allow = |bytes| {
            peak = peak.max(bytes);
            true
        };
        let observed = entry_reserved(pid, &mut MemberBudget::new(&mut allow))
            .unwrap()
            .unwrap();
        assert_eq!(observed.name, entry(pid).unwrap().unwrap().name);
        assert!(peak >= observed.name.capacity());
    }

    #[test]
    fn android_pidfd_api_rejects_unsupported_or_unknown_versions() {
        for sdk in ["", "unknown", "30"] {
            assert_eq!(
                check_android_pidfd_api(sdk).unwrap_err().kind(),
                io::ErrorKind::Unsupported
            );
        }
        for sdk in ["31", "32"] {
            assert!(check_android_pidfd_api(sdk).is_ok());
        }
    }

    #[test]
    fn one_pidfd_per_batch_stops_a_tree_with_several_workers() {
        #[cfg(target_os = "android")]
        if require_android_pidfd_api().is_err() {
            return;
        }
        #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
        if !pidfd_available(probe_pidfd()).unwrap() {
            return;
        }
        use std::io::{BufRead, BufReader};
        use std::process::{Command, Stdio};
        let mut host = Command::new(crate::platform::TEST_SH)
            .args(["-c", "sleep 30 & sleep 30 & sleep 30 & echo ready; wait"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        BufReader::new(host.stdout.take().unwrap())
            .read_line(&mut ready)
            .unwrap();
        assert_eq!(ready.trim(), "ready");
        let pid = host.id() as i32;
        assert_eq!(
            members(pid, &mut MemberBudget::unlimited()).unwrap().len(),
            3
        );
        kill_pinned(pid, 1).unwrap();
        host.wait().unwrap();
    }

    #[test]
    fn denial_in_the_first_batch_still_attempts_every_other_worker() {
        #[cfg(target_os = "android")]
        if require_android_pidfd_api().is_err() {
            return;
        }
        #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
        if !pidfd_available(probe_pidfd()).unwrap() {
            return;
        }
        use std::process::{Command, Stdio};
        let workers: Vec<_> = (0..3)
            .map(|_| {
                Command::new(crate::platform::TEST_SH)
                    .args(["-c", "read -r line"])
                    .stdin(Stdio::piped())
                    .spawn()
                    .unwrap()
            })
            .collect();
        for batch in [1, 64] {
            let entries = workers
                .iter()
                .map(|child| entry(child.id() as i32).unwrap().unwrap())
                .collect();
            let mut attempts = 0;
            let result = signal_batches(std::process::id() as i32, entries, batch, |handle| {
                attempts += 1;
                if attempts == 1 {
                    return Err(io::Error::from_raw_os_error(libc::EPERM));
                }
                handle.signal(0)
            });
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EPERM));
            assert_eq!(attempts, workers.len());
        }
        for mut worker in workers {
            worker.wait().unwrap();
        }
    }

    #[test]
    fn a_pidfd_for_a_reaped_process_cannot_signal_a_later_process() {
        #[cfg(target_os = "android")]
        if require_android_pidfd_api().is_err() {
            return;
        }
        #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
        if !pidfd_available(probe_pidfd()).unwrap() {
            return;
        }
        let mut first = std::process::Command::new(crate::platform::TEST_SH)
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let pinned = Pinned::open(first.id() as i32).unwrap();
        first.wait().unwrap();
        let mut second = std::process::Command::new(crate::platform::TEST_SH)
            .args(["-c", "exec sleep 30"])
            .spawn()
            .unwrap();
        assert!(pinned.exited().unwrap());
        assert_eq!(
            pinned.signal(libc::SIGKILL).unwrap_err().raw_os_error(),
            Some(libc::ESRCH)
        );
        assert!(second.try_wait().unwrap().is_none());
        second.kill().unwrap();
        second.wait().unwrap();
    }

    #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
    #[test]
    fn only_unavailable_pidfd_calls_select_legacy_cleanup() {
        assert!(pidfd_available(Ok(())).unwrap());
        assert!(!pidfd_available(Err(io::Error::from_raw_os_error(libc::ENOSYS))).unwrap());
        assert_eq!(
            pidfd_available(Err(io::Error::from_raw_os_error(libc::EPERM)))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EPERM)
        );
    }

    #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
    #[test]
    fn legacy_lifeline_watcher_cannot_declare_its_own_host_exited() {
        let own = std::process::id() as i32;
        let observed = entry(own).unwrap().unwrap();
        assert!(!legacy_reaper_exited(own, Some(observed.start)).unwrap());
        assert!(!legacy_reaper_exited(own, None).unwrap());
    }

    #[cfg(all(target_os = "linux", feature = "legacy-linux"))]
    #[test]
    fn kill_legacy_cleans_up_live_children_and_exited_or_zombie_hosts() {
        let mut live_host = std::process::Command::new(crate::platform::TEST_SH)
            .args(["-c", "sleep 30 & wait"])
            .spawn()
            .unwrap();
        let host_pid = live_host.id() as i32;
        for _ in 0..50 {
            if !snapshot_reserved(host_pid, false, &mut MemberBudget::unlimited())
                .unwrap()
                .1
                .is_empty()
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        kill_legacy(host_pid).unwrap();
        live_host.wait().unwrap();

        let mut zombie_host = std::process::Command::new(crate::platform::TEST_SH)
            .args(["-c", "exit 0"])
            .spawn()
            .unwrap();
        let zombie_pid = zombie_host.id() as i32;
        for _ in 0..50 {
            if matches!(entry(zombie_pid).unwrap(), Some(e) if e.zombie) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        kill_legacy(zombie_pid).unwrap();
        zombie_host.wait().unwrap();
        kill_legacy(zombie_pid).unwrap();
    }
}
