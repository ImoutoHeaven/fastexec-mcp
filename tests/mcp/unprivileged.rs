//! Black-box contract tests run under a real unprivileged CI account.

use super::common::{Server, bare_id, code_result, code_text, log_path_of, task_id_of};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

// Same Win7 thunk as `src/platform.rs`: prevents `YY_Thunks_for_Win7.obj` from resolving
// `__imp_CoTaskMemAlloc` against Win8+ `combase.dll` in the `mcp` integration test binary.
#[cfg(all(windows, target_env = "msvc", feature = "legacy-windows"))]
mod win7_ole32_thunk {
    use core::ffi::c_void;
    use std::sync::OnceLock;
    use windows_sys::Win32::Foundation::FreeLibrary;
    use windows_sys::Win32::System::LibraryLoader::{GetProcAddress, LoadLibraryW};

    type Alloc = unsafe extern "system" fn(usize) -> *mut c_void;

    #[used]
    #[unsafe(export_name = "__imp_CoTaskMemAlloc")]
    static IMP_CO_TASK_MEM_ALLOC: Alloc = cotaskmemalloc_win7;

    fn allocator() -> Option<Alloc> {
        static ALLOC: OnceLock<Alloc> = OnceLock::new();
        if let Some(&alloc) = ALLOC.get() {
            return Some(alloc);
        }
        // SAFETY: the literal is a NUL-terminated UTF-16 module name.
        let module = unsafe { LoadLibraryW(windows_sys::w!("ole32.dll")) };
        if module.is_null() {
            return None;
        }
        // SAFETY: module is valid and the export name is NUL-terminated.
        if let Some(proc) = unsafe { GetProcAddress(module, c"CoTaskMemAlloc".as_ptr().cast()) } {
            // SAFETY: ole32!CoTaskMemAlloc matches `Alloc`.
            let alloc = unsafe {
                core::mem::transmute::<unsafe extern "system" fn() -> isize, Alloc>(proc)
            };
            if ALLOC.set(alloc).is_ok() {
                return Some(alloc);
            }
        }
        // SAFETY: release our unused module reference on lookup failure or race.
        unsafe { FreeLibrary(module) };
        ALLOC.get().copied()
    }

    unsafe extern "system" fn cotaskmemalloc_win7(cb: usize) -> *mut c_void {
        allocator().map_or(core::ptr::null_mut(), |alloc| {
            // SAFETY: allocator retains the resolved module for process lifetime.
            unsafe { alloc(cb) }
        })
    }
}

fn required_env(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("missing required env var {name}"))
}

fn assert_dir_writable(dir: &Path, label: &str) {
    assert!(
        dir.is_dir(),
        "{label} is not a directory: {}",
        dir.display()
    );
    let probe = dir.join(format!(".fastexec-unpriv-probe-{}", std::process::id()));
    std::fs::write(&probe, b"ok")
        .unwrap_or_else(|err| panic!("{label} is not writable ({}): {err}", dir.display()));
    std::fs::remove_file(&probe)
        .unwrap_or_else(|err| panic!("failed to remove probe in {label}: {err}"));
}

fn assert_unprivileged_identity(expected_user: &str) {
    assert!(
        std::env::var_os("FASTEXEC_TEST_RUNTIME_DIR").is_none(),
        "FASTEXEC_TEST_RUNTIME_DIR must be unset"
    );

    #[cfg(unix)]
    {
        use std::ffi::CStr;

        assert!(
            std::env::var_os("XDG_RUNTIME_DIR").is_none(),
            "XDG_RUNTIME_DIR must be unset"
        );
        // SAFETY: getuid/geteuid/getegid have no preconditions and cannot fail.
        let (uid, euid, egid) = unsafe { (libc::getuid(), libc::geteuid(), libc::getegid()) };
        assert_ne!(uid, 0, "uid must not be 0");
        assert_ne!(euid, 0, "euid must not be 0");
        assert_ne!(egid, 0, "egid must not be 0");

        // SAFETY: getpwuid returns either null or a pointer to a passwd struct owned by libc.
        let pw = unsafe { libc::getpwuid(euid) };
        assert!(!pw.is_null(), "getpwuid({euid}) returned null");
        // SAFETY: pw is non-null and pw_name is a NUL-terminated C string.
        let actual_user = unsafe { CStr::from_ptr((*pw).pw_name) }.to_string_lossy();
        assert_eq!(
            actual_user, expected_user,
            "effective user mismatch: got {actual_user:?}, expected {expected_user:?}"
        );

        let home = PathBuf::from(required_env("HOME"));
        assert_dir_writable(&home, "HOME");
    }

    #[cfg(windows)]
    {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
        use windows_sys::Win32::Foundation::HANDLE;
        use windows_sys::Win32::Security::{
            CheckTokenMembership, CreateWellKnownSid, GetTokenInformation, IsWellKnownSid,
            SECURITY_MAX_SID_SIZE, TOKEN_ELEVATION, TOKEN_QUERY, TOKEN_USER, TokenElevation,
            TokenUser, WinBuiltinAdministratorsSid, WinLocalSystemSid,
        };
        use windows_sys::Win32::System::Threading::{GetCurrentProcess, OpenProcessToken};

        let mut raw_token: HANDLE = std::ptr::null_mut();
        // SAFETY: GetCurrentProcess returns the current-process pseudo-handle.
        let opened = unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw_token) };
        assert_ne!(
            opened,
            0,
            "OpenProcessToken failed: {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: OpenProcessToken succeeded and returned an owned kernel handle.
        let token = unsafe { OwnedHandle::from_raw_handle(raw_token) };

        let mut elevation = TOKEN_ELEVATION::default();
        let mut needed = 0u32;
        // SAFETY: elevation matches the byte length passed to GetTokenInformation.
        let filled = unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenElevation,
                std::ptr::addr_of_mut!(elevation).cast::<std::ffi::c_void>(),
                std::mem::size_of::<TOKEN_ELEVATION>() as u32,
                &mut needed,
            )
        };
        assert_ne!(
            filled,
            0,
            "GetTokenInformation(TokenElevation) failed: {}",
            std::io::Error::last_os_error()
        );
        assert_eq!(
            elevation.TokenIsElevated, 0,
            "process token must not be elevated"
        );

        let mut user_needed = 0u32;
        // SAFETY: null buffer queries the required length.
        unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                std::ptr::null_mut(),
                0,
                &mut user_needed,
            )
        };
        assert_ne!(
            user_needed,
            0,
            "GetTokenInformation(TokenUser) size query failed: {}",
            std::io::Error::last_os_error()
        );
        let mut buffer =
            vec![0usize; (user_needed as usize).div_ceil(std::mem::size_of::<usize>())];
        let buffer_len = (buffer.len() * std::mem::size_of::<usize>()) as u32;
        // SAFETY: buffer is word-aligned and holds buffer_len bytes.
        let filled = unsafe {
            GetTokenInformation(
                token.as_raw_handle(),
                TokenUser,
                buffer.as_mut_ptr().cast::<std::ffi::c_void>(),
                buffer_len,
                &mut user_needed,
            )
        };
        assert_ne!(
            filled,
            0,
            "GetTokenInformation(TokenUser) failed: {}",
            std::io::Error::last_os_error()
        );
        // SAFETY: GetTokenInformation populated a TOKEN_USER whose SID points inside buffer.
        let user: &TOKEN_USER = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
        // SAFETY: user.User.Sid is a valid SID returned by GetTokenInformation.
        let is_system = unsafe { IsWellKnownSid(user.User.Sid, WinLocalSystemSid) };
        assert_eq!(is_system, 0, "process must not run as LOCAL SYSTEM");

        let mut admins_sid =
            vec![0usize; (SECURITY_MAX_SID_SIZE as usize).div_ceil(std::mem::size_of::<usize>())];
        let mut admins_sid_len = (admins_sid.len() * std::mem::size_of::<usize>()) as u32;
        // SAFETY: admins_sid is aligned and large enough for SECURITY_MAX_SID_SIZE.
        let created = unsafe {
            CreateWellKnownSid(
                WinBuiltinAdministratorsSid,
                std::ptr::null_mut(),
                admins_sid.as_mut_ptr().cast::<std::ffi::c_void>(),
                &mut admins_sid_len,
            )
        };
        assert_ne!(
            created,
            0,
            "CreateWellKnownSid(WinBuiltinAdministratorsSid) failed: {}",
            std::io::Error::last_os_error()
        );
        let mut is_admin = 0i32;
        // SAFETY: null token handle checks the calling thread/process effective token.
        let checked = unsafe {
            CheckTokenMembership(
                std::ptr::null_mut(),
                admins_sid.as_mut_ptr().cast::<std::ffi::c_void>(),
                &mut is_admin,
            )
        };
        assert_ne!(
            checked,
            0,
            "CheckTokenMembership failed: {}",
            std::io::Error::last_os_error()
        );
        assert_eq!(
            is_admin, 0,
            "process must not be a member of Administrators"
        );

        let actual_user = required_env("USERNAME");
        assert!(
            actual_user.eq_ignore_ascii_case(expected_user),
            "USERNAME mismatch: got {actual_user:?}, expected {expected_user:?}"
        );

        let local_app_data = PathBuf::from(required_env("LOCALAPPDATA"));
        assert_dir_writable(&local_app_data, "LOCALAPPDATA");
    }
}

fn dir_entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap_or_else(|err| panic!("read_dir({}): {err}", dir.display()))
        .map(|entry| {
            entry
                .expect("read_dir entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

fn assert_permission_denied(text: &str, context: &str) {
    let lower = text.to_ascii_lowercase();
    assert!(
        !lower.contains("no such file")
            && !lower.contains("cannot find the file")
            && !lower.contains("file not found"),
        "{context}: expected permission denied, got not-found: {text}"
    );
    assert!(
        lower.contains("permission denied")
            || lower.contains("access is denied")
            || lower.contains("operation not permitted")
            || lower.contains("eacces")
            || lower.contains("eperm"),
        "{context}: expected permission denied, got: {text}"
    );
}

fn daemon_cli(bin: &Path, namespace: &str, args: &[&str]) -> (i32, String, String) {
    let output = Command::new(bin)
        .args(args)
        .env("FASTEXEC_NAMESPACE", namespace)
        .env_remove("FASTEXEC_TEST_RUNTIME_DIR")
        .output()
        .unwrap_or_else(|err| panic!("run {} {args:?}: {err}", bin.display()));
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
#[ignore = "requires an unprivileged CI account"]
fn ordinary_operations() {
    let bin = PathBuf::from(required_env("FASTEXEC_UNPRIV_BIN"));
    let expected_user = required_env("FASTEXEC_UNPRIV_EXPECT_USER");
    let work_dir = PathBuf::from(required_env("FASTEXEC_UNPRIV_WORK_DIR"));
    assert_unprivileged_identity(&expected_user);

    let temp_dir = work_dir.join("tmp-ordinary");
    std::fs::create_dir_all(&temp_dir).unwrap();

    let mut server = Server::start_bin(&bin, |command| {
        command
            .current_dir(&work_dir)
            .env("FASTEXEC_DAEMON", "off")
            .env("FASTEXEC_CODEMODE", "true")
            .env("TEMP", &temp_dir)
            .env("TMP", &temp_dir)
            .env("TMPDIR", &temp_dir);
    });

    let listed = server.request("tools/list", json!({}));
    let tools = listed["result"]["tools"]
        .as_array()
        .expect("tools/list returns tools array");
    for required_tool in ["exec", "read", "write", "edit", "codemode"] {
        assert!(
            tools.iter().any(|tool| tool["name"] == required_tool),
            "missing tool {required_tool} in {listed}"
        );
    }

    let file_path = work_dir.join("ordinary.txt");
    let file_arg = file_path.to_string_lossy().into_owned();
    let (text, is_error) = server.file(
        "write",
        json!({"path": &file_arg, "content": "alpha\nbeta\n"}),
    );
    assert!(!is_error, "write failed: {text}");

    let (text, is_error) = server.file(
        "edit",
        json!({
            "path": &file_arg,
            "edits": [{"oldText": "beta", "newText": "gamma"}]
        }),
    );
    assert!(!is_error, "edit failed: {text}");

    let (text, is_error) = server.file("read", json!({"path": &file_arg}));
    assert!(!is_error, "read failed: {text}");
    assert!(text.contains("alpha") && text.contains("gamma"), "{text}");

    let started = server.ok(json!({"action": "start", "command": "sleep 30", "waitMs": 0}));
    let bg_id = task_id_of(&started).to_owned();
    let log_dir =
        log_path_of(&started).map(|path| PathBuf::from(path).parent().unwrap().to_path_buf());
    let polled = server.ok(json!({"action": "poll", "taskId": &bg_id, "waitMs": 200}));
    assert!(polled.contains("[running]"), "{polled}");
    let killed = server.ok(json!({"action": "kill", "taskId": &bg_id}));
    assert!(!killed.contains("[running]"), "{killed}");

    #[cfg(unix)]
    {
        // SAFETY: geteuid has no preconditions and cannot fail.
        let expected_uid = unsafe { libc::geteuid() }.to_string();
        let out = server.ok(json!({"action": "start", "command": "id -u"}));
        assert!(out.contains("[exited 0]"), "{out}");
        assert!(
            out.lines().any(|line| line.trim() == expected_uid),
            "child uid mismatch (expected {expected_uid}): {out}"
        );
    }
    #[cfg(windows)]
    {
        let out = server.ok(json!({"action": "start", "command": "whoami"}));
        let lower = out.to_ascii_lowercase();
        assert!(out.contains("[exited 0]"), "{out}");
        assert!(
            lower.contains(&expected_user.to_ascii_lowercase()),
            "whoami missing {expected_user:?}: {out}"
        );
        assert!(
            !lower.contains("nt authority\\system"),
            "child must not run as SYSTEM: {out}"
        );
    }

    #[cfg(all(windows, feature = "legacy-windows"))]
    {
        let (text, is_error) = server.call(json!({
            "action": "start",
            "command": "echo hi",
            "pty": true
        }));
        assert!(
            is_error && text.contains("PTY tasks are not supported in legacy-windows builds"),
            "expected legacy-windows PTY error, got: {text}"
        );
    }
    #[cfg(not(all(windows, feature = "legacy-windows")))]
    {
        let started = server.ok(json!({
            "action": "start",
            "command": "echo ready; read -r line; echo \"pty:$line\"",
            "pty": true,
            "waitMs": 30000,
            "returnWhen": {"outputContains": ["ready"]}
        }));
        assert!(started.contains("ready"), "{started}");
        let pty_id = task_id_of(&started).to_owned();
        let done = server.ok(json!({
            "action": "poll",
            "taskId": pty_id,
            "cols": 100,
            "rows": 40,
            "input": "hello",
            "keys": ["Enter"],
            "waitMs": 10000
        }));
        assert!(done.contains("[exited 0]"), "{done}");
        assert!(done.contains("pty:hello"), "{done}");
    }

    let js = code_result(
        &mut server,
        json!({"language": "js", "code": "return 20 + 22;"}),
    );
    assert_ne!(js["isError"], json!(true), "{js}");
    assert!(code_text(&js).contains("42"), "{js}");

    let py = code_result(
        &mut server,
        json!({"language": "python", "code": "20 + 22"}),
    );
    assert_ne!(py["isError"], json!(true), "{py}");
    assert!(code_text(&py).contains("42"), "{py}");

    drop(server.stdin.take());
    let status = server.child.wait().expect("wait fastexec");
    assert!(status.success(), "server exited abnormally: {status}");
    if let Some(dir) = log_dir {
        assert!(
            !dir.exists(),
            "server log directory was not cleaned up: {}",
            dir.display()
        );
    }
}

#[test]
#[ignore = "requires an unprivileged CI account"]
fn permission_denied() {
    let bin = PathBuf::from(required_env("FASTEXEC_UNPRIV_BIN"));
    let expected_user = required_env("FASTEXEC_UNPRIV_EXPECT_USER");
    let work_dir = PathBuf::from(required_env("FASTEXEC_UNPRIV_WORK_DIR"));
    let no_read_file = PathBuf::from(required_env("FASTEXEC_UNPRIV_NO_READ_FILE"));
    let ro_dir = PathBuf::from(required_env("FASTEXEC_UNPRIV_RO_DIR"));
    let protected_file = PathBuf::from(required_env("FASTEXEC_UNPRIV_PROTECTED_FILE"));
    let no_access_dir = PathBuf::from(required_env("FASTEXEC_UNPRIV_NO_ACCESS_DIR"));
    assert_unprivileged_identity(&expected_user);

    let mut server = Server::start_bin(&bin, |command| {
        command.current_dir(&work_dir).env("FASTEXEC_DAEMON", "off");
    });

    let scratch_file = work_dir.join("writable-check.txt");
    let scratch_arg = scratch_file.to_string_lossy().into_owned();
    let (text, is_error) = server.file(
        "write",
        json!({"path": &scratch_arg, "content": "writable\n"}),
    );
    assert!(!is_error, "work dir write failed: {text}");
    let (text, is_error) = server.file("read", json!({"path": &scratch_arg}));
    assert!(
        !is_error && text.contains("writable"),
        "work dir read failed: {text}"
    );

    let (text, is_error) = server.file("read", json!({"path": no_read_file.to_string_lossy()}));
    assert!(
        is_error,
        "read of NO_READ_FILE unexpectedly succeeded: {text}"
    );
    assert_permission_denied(&text, "read NO_READ_FILE");

    let ro_before = dir_entries(&ro_dir);
    let ro_target = ro_dir.join("should-fail.txt");
    let (text, is_error) = server.file(
        "write",
        json!({"path": ro_target.to_string_lossy(), "content": "nope\n"}),
    );
    assert!(is_error, "write in RO_DIR unexpectedly succeeded: {text}");
    assert_permission_denied(&text, "write RO_DIR");
    assert_eq!(
        dir_entries(&ro_dir),
        ro_before,
        "failed write left files in RO_DIR"
    );

    let protected_parent = protected_file
        .parent()
        .expect("FASTEXEC_UNPRIV_PROTECTED_FILE has a parent directory");
    let protected_before_bytes = std::fs::read(&protected_file)
        .unwrap_or_else(|err| panic!("read protected file {}: {err}", protected_file.display()));
    let protected_before_entries = dir_entries(protected_parent);
    let protected_text = String::from_utf8(protected_before_bytes.clone())
        .expect("protected file fixture is valid UTF-8");
    let first_line = protected_text
        .lines()
        .next()
        .filter(|line| !line.is_empty())
        .expect("protected file fixture has non-empty content");

    let (text, is_error) = server.file(
        "edit",
        json!({
            "path": protected_file.to_string_lossy(),
            "edits": [{"oldText": first_line, "newText": "mutated"}]
        }),
    );
    assert!(
        is_error,
        "edit of PROTECTED_FILE unexpectedly succeeded: {text}"
    );
    assert_permission_denied(&text, "edit PROTECTED_FILE");
    assert_eq!(
        std::fs::read(&protected_file).unwrap(),
        protected_before_bytes,
        "PROTECTED_FILE bytes changed after failed edit"
    );
    assert_eq!(
        dir_entries(protected_parent),
        protected_before_entries,
        "failed edit left temp files in PROTECTED_FILE parent dir"
    );

    #[cfg(unix)]
    {
        let (text, is_error) = server.call(json!({
            "action": "start",
            "command": "echo should-not-run",
            "cwd": no_access_dir.to_string_lossy()
        }));
        assert!(
            is_error,
            "exec with NO_ACCESS_DIR cwd unexpectedly succeeded: {text}"
        );
    }
    #[cfg(windows)]
    {
        // Standard Windows users hold SeChangeNotifyPrivilege (bypass traverse checking), so
        // CreateProcessW can still enter `no_access_dir` even with a Deny ACE; listing it must
        // fail with permission denied instead of succeeding.
        let (text, is_error) = server.call(json!({
            "action": "start",
            "command": "ls -la .",
            "cwd": no_access_dir.to_string_lossy()
        }));
        if !is_error {
            assert!(
                !text.contains("[exited 0]"),
                "exec listing NO_ACCESS_DIR unexpectedly exited 0: {text}"
            );
            assert_permission_denied(&text, "exec listing NO_ACCESS_DIR");
        }
    }

    let healthy_exec = server.ok(json!({
        "action": "start",
        "command": "echo still-healthy",
        "cwd": work_dir.to_string_lossy()
    }));
    assert!(
        healthy_exec.contains("[exited 0]") && healthy_exec.contains("still-healthy"),
        "{healthy_exec}"
    );
    let (healthy_read, is_error) = server.file("read", json!({"path": &scratch_arg}));
    assert!(
        !is_error && healthy_read.contains("writable"),
        "{healthy_read}"
    );
}

#[test]
#[ignore = "requires an unprivileged CI account"]
fn daemon_lifecycle() {
    let bin = PathBuf::from(required_env("FASTEXEC_UNPRIV_BIN"));
    let expected_user = required_env("FASTEXEC_UNPRIV_EXPECT_USER");
    let work_dir = PathBuf::from(required_env("FASTEXEC_UNPRIV_WORK_DIR"));
    assert_unprivileged_identity(&expected_user);

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time after epoch")
        .as_nanos();
    let ns = format!("unpriv-ci-{}-{nanos}", std::process::id());

    let mut session1 = Server::start_bin(&bin, |command| {
        command
            .current_dir(&work_dir)
            .env("FASTEXEC_DAEMON", "on")
            .env("FASTEXEC_NAMESPACE", &ns);
    });

    // MCP stdio connects to (and auto-starts) the daemon on the first tool call.
    let started = session1.ok(json!({"action": "start", "command": "sleep 30", "waitMs": 0}));
    let task_bare = bare_id(task_id_of(&started)).to_owned();

    let (code, stdout, stderr) = daemon_cli(&bin, &ns, &["daemon", "status"]);
    assert_eq!(
        code, 0,
        "daemon status failed: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stdout.contains("epoch ") && stdout.contains("pid "),
        "unexpected daemon status: {stdout}"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid has no preconditions and cannot fail.
        let euid = unsafe { libc::geteuid() };
        let runtime_root = std::env::temp_dir().join(format!("fastexec-{euid}"));
        let meta = std::fs::metadata(&runtime_root).unwrap_or_else(|err| {
            panic!("runtime root missing ({}): {err}", runtime_root.display())
        });
        assert!(
            meta.is_dir(),
            "runtime root is not a dir: {}",
            runtime_root.display()
        );
        assert_eq!(meta.uid(), euid, "runtime root uid mismatch");
        assert_eq!(
            meta.mode() & 0o777,
            0o700,
            "runtime root mode must be 0700, got {:o}",
            meta.mode() & 0o777
        );
    }
    #[cfg(windows)]
    {
        let runtime_root = PathBuf::from(required_env("LOCALAPPDATA")).join("fastexec");
        assert!(
            runtime_root.is_dir(),
            "runtime root missing: {}",
            runtime_root.display()
        );
    }

    let mut session2 = Server::start_bin(&bin, |command| {
        command
            .current_dir(&work_dir)
            .env("FASTEXEC_DAEMON", "on")
            .env("FASTEXEC_NAMESPACE", &ns);
    });
    let listed = session2.ok(json!({"action": "list", "scope": "all"}));
    assert!(
        listed.contains(&task_bare),
        "session 2 did not see session 1 task {task_bare}: {listed}"
    );

    drop(session2);
    drop(session1);

    let (code, stdout, stderr) = daemon_cli(&bin, &ns, &["daemon", "stop"]);
    assert_eq!(
        code, 0,
        "daemon stop failed: stdout={stdout} stderr={stderr}"
    );

    let (code, stdout, stderr) = daemon_cli(&bin, &ns, &["daemon", "status"]);
    assert_eq!(
        code, 0,
        "daemon status after stop failed: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stdout.contains("No fastexec daemon for namespace"),
        "expected stopped daemon message, got: {stdout}"
    );
}
