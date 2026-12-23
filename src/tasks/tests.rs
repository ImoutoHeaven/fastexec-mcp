use super::lifecycle::*;
use super::query::*;
use super::quota::lock;
use super::quota::*;
use super::session::*;
use super::state::*;
use super::store::*;
use super::workers::*;
use super::*;
use crate::env::LaunchContext;
use crate::id::{ALPHABET, is_valid_task_id, random_chars};
use crate::lease::BytePool;
use crate::media::MediaKind;
use crate::platform::members::Member;
use crate::platform::process;
use crate::term::terminal::Live;
use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;

#[test]
fn resize_waits_for_old_frames_even_past_the_log_quota() {
    let output = Mutex::new(Output::default());
    let mut live = Live::at(40, 10);
    let before = b"old-width-012345678901234567890";
    let (send, receive) = mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let result = resize::wait_for_capture(&output, before.len() as u64);
            send.send(result).unwrap();
        });
        // Simulate a control reply arriving before the last old-width data.
        assert!(receive.recv_timeout(Duration::from_millis(20)).is_err());
        live.process(before, Instant::now(), None);
        assert_eq!(
            live.screen().unwrap().0,
            ["old-width-012345678901234567890"]
        );
        {
            let mut out = lock(&output);
            out.written = 8;
            out.dropped = before.len() as u64 - 8;
            out.captured.notify_all();
        }
        receive
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
        live.resize(20, 10);
        live.process(b"\r\nnew", Instant::now(), None);
        assert_eq!(live.screen().unwrap().0.last().unwrap(), "new");
    });
    assert!(resize::wait_for_capture(&output, 1).is_err());
    lock(&output).closed = true;
    assert!(resize::wait_for_capture(&output, 999).is_err());
}

#[cfg(unix)]
mod private_directory_tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[cfg(target_os = "linux")]
    #[test]
    fn stale_sweep_refuses_untrusted_entries_and_unsafe_parent() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-sweep-test-{}-{}",
            std::process::id(),
            random_chars(12).unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let prefix = dir_prefix();
        let valid = root.join(format!("{prefix}2147483647-0123456789ab"));
        let shared = root.join(format!("{prefix}2147483646-0123456789ab"));
        let target = root.join("target");
        let link = root.join(format!("{prefix}2147483645-0123456789ab"));
        let foreign = root.join(format!("{prefix}2147483644-0123456789ab"));
        let live = root.join(format!("{prefix}{}-0123456789ab", std::process::id()));
        let old_format = root.join(format!("{prefix}2147483643"));
        for dir in [&valid, &shared, &target, &foreign, &live, &old_format] {
            std::fs::create_dir(dir).unwrap();
        }
        std::fs::set_permissions(&valid, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&foreign, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&live, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&old_format, std::fs::Permissions::from_mode(0o700)).unwrap();
        // Exercise another owner's otherwise private directory when run as root.
        if unsafe { libc::geteuid() } == 0 {
            use std::os::unix::ffi::OsStrExt;
            let name = std::ffi::CString::new(foreign.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::chown(name.as_ptr(), 65534, 65534) }, 0);
        }
        symlink(&target, &link).unwrap();
        let sentinel = shared.join("sentinel");
        std::fs::write(&sentinel, "keep").unwrap();
        // An untrusted non-sticky shared parent is never swept, even for a valid leaf.
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
        remove_stale_dirs(&root);
        assert!(valid.exists());
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        remove_stale_dirs(&root);
        assert!(!valid.exists(), "private stale directory should be retired");
        assert!(sentinel.exists(), "shared directory must not be removed");
        assert!(
            std::fs::symlink_metadata(&link).is_ok(),
            "symlink must not be removed"
        );
        assert!(target.exists());
        assert!(live.exists(), "live process logs must not be removed");
        assert!(
            old_format.exists(),
            "names without a nonce must be retained"
        );
        if unsafe { libc::geteuid() } == 0 {
            assert!(
                foreign.exists(),
                "another user's private directory must not be removed"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stale_sweep_checks_ancestors_sticky_owner_and_new_names() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-sweep-coverage-{}-{}",
            std::process::id(),
            random_chars(12).unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        let prefix = dir_prefix();
        let unsafe_ancestor = root.join("unsafe-ancestor");
        let inner = unsafe_ancestor.join("inner");
        std::fs::create_dir_all(&inner).unwrap();
        std::fs::set_permissions(&unsafe_ancestor, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&inner, std::fs::Permissions::from_mode(0o700)).unwrap();
        let candidate = inner.join(format!("{prefix}2147483647-0123456789ab"));
        std::fs::create_dir(&candidate).unwrap();
        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o700)).unwrap();
        remove_stale_dirs(&inner);
        assert!(candidate.exists(), "unsafe ancestor must prevent sweeping");

        let sticky = root.join("sticky");
        std::fs::create_dir(&sticky).unwrap();
        std::fs::set_permissions(&sticky, std::fs::Permissions::from_mode(0o1777)).unwrap();
        let good = sticky.join(format!("{prefix}2147483647-0123456789ab"));
        let short = sticky.join(format!("{prefix}2147483646-short"));
        let invalid = sticky.join(format!("{prefix}2147483645-0123456789a!"));
        for dir in [&good, &short, &invalid] {
            std::fs::create_dir(dir).unwrap();
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        remove_stale_dirs(&sticky);
        assert!(
            !good.exists(),
            "trusted sticky parent should allow safe cleanup"
        );
        assert!(
            short.exists() && invalid.exists(),
            "invalid suffixes must be retained"
        );

        if unsafe { libc::geteuid() } == 0 {
            use std::os::unix::ffi::OsStrExt;
            let foreign_sticky = root.join("foreign-sticky");
            std::fs::create_dir(&foreign_sticky).unwrap();
            std::fs::set_permissions(&foreign_sticky, std::fs::Permissions::from_mode(0o1777))
                .unwrap();
            let candidate = foreign_sticky.join(format!("{prefix}2147483647"));
            std::fs::create_dir(&candidate).unwrap();
            std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o700)).unwrap();
            let name = std::ffi::CString::new(foreign_sticky.as_os_str().as_bytes()).unwrap();
            assert_eq!(unsafe { libc::chown(name.as_ptr(), 65534, 65534) }, 0);
            remove_stale_dirs(&foreign_sticky);
            assert!(
                candidate.exists(),
                "untrusted sticky owner must prevent sweeping"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn task_log_directories_refuse_shared_directories_and_symlinks() {
        let root = std::env::temp_dir().join(format!(
            "fastexec-private-test-{}-{}",
            std::process::id(),
            random_chars(12).unwrap()
        ));
        std::fs::create_dir(&root).unwrap();
        let shared = root.join("shared");
        std::fs::create_dir(&shared).unwrap();
        std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
        let target = root.join("target");
        std::fs::create_dir(&target).unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = root.join("link");
        symlink(&target, &link).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let _entered = runtime.enter();
        let shared_refused = Tasks::new_in(Limits::OFF, shared).is_err();
        let symlink_refused = Tasks::new_in(Limits::OFF, link).is_err();
        std::fs::remove_dir_all(root).unwrap();
        assert!(
            shared_refused,
            "a directory open to other users was accepted"
        );
        assert!(
            symlink_refused,
            "a symlink was accepted as a private log directory"
        );
    }
}

mod output_reads {
    use super::*;

    struct InterruptedThenFailed(u8);

    impl Read for InterruptedThenFailed {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            self.0 += 1;
            match self.0 {
                1 => Err(std::io::ErrorKind::Interrupted.into()),
                2 => {
                    buffer[..6].copy_from_slice(b"prefix");
                    Ok(6)
                }
                3 => Err(std::io::Error::other("output read failed")),
                _ => panic!("an unexpected error must end capture"),
            }
        }
    }

    #[test]
    fn unexpected_output_read_errors_follow_the_captured_prefix() {
        for pty in [false, true] {
            let (sender, received) = mpsc::sync_channel(2);
            read_chunks(Box::new(InterruptedThenFailed(0)), sender, pty);
            let mut chunks = received.into_iter();
            assert_eq!(chunks.next().unwrap().unwrap().1, b"prefix");
            assert_eq!(
                chunks.next().unwrap().unwrap_err().to_string(),
                "output read failed"
            );
            assert!(chunks.next().is_none());
        }
    }

    #[cfg(unix)]
    #[test]
    fn only_a_pty_treats_eio_as_end_of_output() {
        struct Eio;
        impl Read for Eio {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::from_raw_os_error(libc::EIO))
            }
        }
        for pty in [false, true] {
            let (sender, received) = mpsc::sync_channel(1);
            read_chunks(Box::new(Eio), sender, pty);
            let chunks: Vec<_> = received.into_iter().collect();
            if pty {
                assert!(chunks.is_empty());
            } else {
                assert_eq!(chunks.len(), 1);
                assert_eq!(
                    chunks[0].as_ref().unwrap_err().raw_os_error(),
                    Some(libc::EIO)
                );
            }
        }
    }
}

// Pure ID logic, so it runs on every platform; the tests below launch commands.
mod ids {
    use super::*;

    #[test]
    fn epoch_is_8_crockford_characters_and_differs_between_servers() {
        let epoch = new_epoch().unwrap();
        assert_eq!(epoch.len(), 8, "{epoch}");
        assert!(epoch.bytes().all(|b| ALPHABET.contains(&b)), "{epoch}");
        assert_ne!(epoch, new_epoch().unwrap());
        assert!(is_valid_task_id(&task_id(&epoch, 1)));
        assert!(is_valid_task_id(&task_id(&epoch, u64::MAX)));
        for malformed in [
            "",
            "t1",
            "foo-bar",
            "7yfh1xz-1",
            "7yfh1xz30-1",
            "7yfh1xz3-",
            "7yfh1xz3-1.abcd",
        ] {
            assert!(!is_valid_task_id(malformed), "{malformed}");
        }
    }

    #[test]
    fn uncertain_membership_never_kills_a_kept_tree_or_shortens_a_successful_cleanup() {
        for listed in [Some(Vec::new()), None] {
            let unknown = listed.is_none();
            let (leftovers, kept, error) = root_leftovers(true, listed, || panic!("keepTree"));
            assert!(leftovers.is_empty());
            assert_eq!(kept, unknown);
            assert!(error.is_none());
        }
        let (_, kept, error) = root_leftovers(false, None, || Ok(()));
        assert!(!kept);
        assert!(error.is_none());
    }

    #[test]
    fn task_ids_carry_the_epoch_and_never_repeat() {
        let epoch = new_epoch().unwrap();
        let first = task_id(&epoch, 1);
        let second = task_id(&epoch, 2);
        assert_eq!(first, format!("{epoch}-1"));
        assert_eq!(second, format!("{epoch}-2"));
        assert_ne!(first, second);
        assert_ne!(task_id(&epoch, 1), task_id(&new_epoch().unwrap(), 1));
    }
}

// Unix tasks run under the fastexec binary as their host, which a test binary is not.
#[cfg(windows)]
#[allow(clippy::module_inception)]
mod tests {
    use super::*;
    use crate::render::types::AgentDelivery;
    use crate::service::schema::Request;
    use crate::service::{ExecContext, Service};
    use crate::term::output::{Cleaner, Matcher, Truncate, WindowSpec};

    /// A `Tasks` for a test: it needs a runtime for its `killAfterMs` timer, which these tests
    /// do not arm.
    fn tasks() -> (tokio::runtime::Runtime, Arc<Tasks>) {
        tasks_with(Limits::OFF)
    }

    fn tasks_with(limits: Limits) -> (tokio::runtime::Runtime, Arc<Tasks>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let tasks = {
            let _entered = runtime.enter();
            Tasks::new(limits).unwrap()
        };
        (runtime, tasks)
    }

    /// This process's environment, as a session's launch context.
    fn launch() -> Arc<LaunchContext> {
        Arc::new(LaunchContext::new(
            std::env::temp_dir(),
            std::env::vars_os().collect(),
        ))
    }

    fn session(label: &str) -> Arc<Session> {
        Session::new(label.into(), label.into(), launch())
    }

    fn start(tasks: &Arc<Tasks>, args: StartArgs) -> Result<Arc<Task>, TaskError> {
        tasks
            .start(args, &session("test-client"), random_chars(4).unwrap())
            .map(|((task, _, _), _)| task)
    }

    fn start_args() -> StartArgs {
        StartArgs {
            command: "printf abc".into(),
            cwd: std::env::temp_dir(),
            pty: false,
            cols: process::PTY_COLS,
            rows: process::PTY_ROWS,
            login: false,
            keep: false,
            input: None,
            eof: None,
            encoding: None,
            kill_after_ms: None,
            owner: "test-client".into(),
            started_by: None,
            parent_task_id: None,
            queued_guard: None,
            launch: launch(),
            input_owner: Default::default(),
        }
    }

    #[test]
    fn a_chunk_whose_reservation_evicts_its_own_log_gives_it_back() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        let task = start(&tasks, start_args()).unwrap();
        // Its own capture is done too, so nothing else touches the accounting below.
        let deadline = Instant::now() + Duration::from_secs(30);
        while task.is_running() || !task.output_closed() {
            assert!(Instant::now() < deadline, "the task never finished");
            std::thread::sleep(Duration::from_millis(10));
        }
        // Reserving the 99-byte chunk crosses the limit and evicts the finished task's 3 bytes.
        let before = tasks.quota.log_limit - 97;
        tasks.quota.log_bytes.store(before, Ordering::SeqCst);
        let log = File::create(tasks.dir.join("extra.log")).unwrap();
        let (chunks, received) = mpsc::sync_channel(1);
        chunks.send(Ok((Instant::now(), vec![b'x'; 99]))).unwrap();
        drop(chunks);
        capture(&tasks, &task, received, log, None);
        let out = lock(&task.out);
        assert!(out.evicted);
        assert_eq!((out.written, out.dropped), (3, 99));
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), before - 3);
        drop(out);
        tasks.shutdown();
    }

    #[test]
    fn a_list_call_drops_the_entries_of_tasks_that_have_retired() {
        let _one_at_a_time = lock(&ONE_TASKS);
        // One finished task is kept, so the earlier ones retire as the loop goes on.
        let (runtime, tasks) = tasks_with(Limits {
            max_running: 16,
            max_scripts: 4,
            max_finished: 1,
            finished_ttl: None,
            ..Limits::OFF
        });
        let session = session("prune");
        let mut started = Vec::new();
        for _ in 0..3 {
            let ((task, _, _), _) = tasks
                .start(start_args(), &session, random_chars(4).unwrap())
                .unwrap();
            finish(&task);
            started.push(task);
        }
        let retired = &started[0];
        assert!(
            tasks.find(&retired.id).is_none(),
            "the registry kept the retired task"
        );
        assert!(
            session.existing(retired).is_some(),
            "the entry was gone before the call"
        );
        // A list call is all it takes; it never reaches the background footer.
        let service = Service::new(Arc::clone(&tasks), false);
        let request: Request =
            serde_json::from_value(serde_json::json!({"action": "list"})).unwrap();
        let ctx = ExecContext {
            session: &session,
            launch: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            progress: None,
            call_id: None,
            parent_task_id: None,
            queued_guard: None,
            on_started: None,
            input_owner: Default::default(),
        };
        let list_res = runtime.block_on(crate::render::exec_agent(
            &service,
            request,
            ctx,
            AgentDelivery::default(),
        ));
        assert!(list_res.result.structured_content.is_none());
        assert!(
            session.existing(retired).is_none(),
            "a retired task's entry survived a list call"
        );
        tasks.shutdown();
    }

    #[test]
    fn expire_finished_drops_a_task_past_its_ttl_and_keeps_a_running_one() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks_with(Limits::ON);
        let finished = start(&tasks, start_args()).unwrap();
        finish(&finished);
        let running = start(
            &tasks,
            StartArgs {
                command: "sleep 30".into(),
                ..start_args()
            },
        )
        .unwrap();
        let ttl = Limits::ON.finished_ttl.unwrap();
        // Nothing is old enough yet, so nothing goes.
        tasks.expire_finished(Instant::now());
        assert!(tasks.find(&finished.id).is_some(), "a fresh finish expired");
        // A day later the finished task goes, its log with it, and the running one stays.
        tasks.expire_finished(Instant::now() + ttl);
        assert!(
            tasks.find(&finished.id).is_none(),
            "the expired task stays in the registry"
        );
        assert!(
            !tasks.dir.join(format!("{}.log", finished.id)).exists(),
            "the expired task's log stays"
        );
        assert!(
            tasks.find(&running.id).is_some(),
            "a running task expired with the finished ones"
        );
        tasks.shutdown();
    }

    #[test]
    fn idle_and_pending_report_an_empty_registry() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks_with(Limits::OFF);
        assert!(tasks.idle(), "a fresh registry is not idle");
        assert_eq!(tasks.pending(), 0);
        // A start in flight is not idle, even before its task is inserted.
        lock(&tasks.registry).pending = 1;
        assert_eq!(tasks.pending(), 1);
        assert!(!tasks.idle(), "a start in flight counts as idle");
        lock(&tasks.registry).pending = 0;
        tasks.shutdown();
    }

    #[test]
    fn the_running_limit_is_the_configured_one_and_the_refusal_names_it() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks_with(Limits {
            max_running: 2,
            ..Limits::OFF
        });
        let long = || StartArgs {
            command: "sleep 30".into(),
            ..start_args()
        };
        let first = start(&tasks, long()).unwrap();
        let second = start(&tasks, long()).unwrap();
        let Err(refused) = start(&tasks, start_args()) else {
            panic!("a third task was admitted under a limit of 2");
        };
        assert!(matches!(&refused, TaskError::Overload(_)), "{refused}");
        assert!(refused.message().starts_with("TOO_MANY_TASKS"), "{refused}");
        assert!(refused.message().contains('2'), "{refused}");
        // The limit is the configured one, not a constant.
        assert_eq!(
            tasks.all().iter().filter(|task| task.is_running()).count(),
            2
        );
        drop((first, second));
        tasks.shutdown();
    }

    #[test]
    fn admission_counts_pending_starts_and_closes_while_stopping() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        // A start in flight counts against the limit as if its task were already running.
        lock(&tasks.registry).pending = Limits::OFF.max_running;
        let Err(refused) = start(&tasks, start_args()) else {
            panic!(
                "a start was admitted with {} starts in flight",
                Limits::OFF.max_running
            );
        };
        assert!(matches!(&refused, TaskError::Overload(_)), "{refused}");
        assert!(refused.message().starts_with("TOO_MANY_TASKS"), "{refused}");
        lock(&tasks.registry).pending = 0;
        // A stopping server admits nothing.
        lock(&tasks.registry).stopping = true;
        let Err(refused) = start(&tasks, start_args()) else {
            panic!("a start was admitted while the server was stopping");
        };
        assert!(matches!(&refused, TaskError::Io(_)), "{refused}");
        assert!(refused.message().contains("shutting down"), "{refused}");
        lock(&tasks.registry).stopping = false;
        // A start that fails after admission gives its place back, so the limit is not eaten.
        let failed = StartArgs {
            cwd: std::env::temp_dir().join("fastexec-no-such-directory"),
            ..start_args()
        };
        assert!(
            start(&tasks, failed).is_err(),
            "a start with a missing cwd ran"
        );
        assert_eq!(lock(&tasks.registry).pending, 0);
        tasks.shutdown();
    }

    /// The text of a result, whatever its content blocks.
    fn result_text(result: &rmcp::model::CallToolResult) -> String {
        result
            .content
            .iter()
            .filter_map(|block| block.as_text().map(|text| text.text.clone()))
            .collect()
    }

    /// Waits for `task` to finish: its root ended, its output closed, and its tree done, since
    /// `ended_at` takes the later of the root's end and the tree's.
    fn finish(task: &Arc<Task>) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while task.is_running() || !task.output_closed() || !*task.tree_done().borrow() {
            assert!(Instant::now() < deadline, "the task never finished");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    fn pty_start_rejects_an_existing_exit_status_file() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        for contents in ["", "37\n"] {
            let id = task_id(&tasks.epoch, tasks.next.load(Ordering::Relaxed));
            let status = tasks.dir.join(format!("{id}.exit"));
            std::fs::write(&status, contents).unwrap();
            let args = StartArgs {
                pty: true,
                command: format!("{}printf abc", " ".repeat(process::SCRIPT_THRESHOLD_BYTES)),
                ..start_args()
            };
            let Err(error) = start(&tasks, args) else {
                panic!("a PTY started with an existing exit status file");
            };
            assert!(error.message().contains("exit status"), "{error}");
            assert!(tasks.idle());
            assert_eq!(std::fs::read_to_string(&status).unwrap(), contents);
            for suffix in ["log", "sh", "transcript.txt"] {
                assert!(
                    !tasks
                        .dir
                        .join(format!("{id}.{suffix}"))
                        .try_exists()
                        .unwrap()
                );
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn tree_exit_removes_only_its_own_command_script() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        for long in [false, true] {
            let id = task_id(&tasks.epoch, tasks.next.load(Ordering::Relaxed));
            let script = tasks.dir.join(format!("{id}.sh"));
            let mut args = start_args();
            if long {
                args.command = format!("{}printf abc", " ".repeat(process::SCRIPT_THRESHOLD_BYTES));
            } else {
                std::fs::write(&script, b"keep").unwrap();
            }
            let task = start(&tasks, args).unwrap();
            finish(&task);
            assert_eq!(std::fs::read(&task.log_path).unwrap(), b"abc");
            if long {
                assert!(!script.try_exists().unwrap());
            } else {
                assert_eq!(std::fs::read(&script).unwrap(), b"keep");
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn eviction_takes_the_log_that_ended_earliest_not_the_one_that_started_first() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (runtime, tasks) = tasks();
        // The first task cannot finish until it gets a line: no timing guess.
        let slow = start(
            &tasks,
            StartArgs {
                command: "read -r line; printf '%s' \"$line\"".into(),
                eof: Some(false),
                ..start_args()
            },
        )
        .unwrap();
        let quick = start(&tasks, start_args()).unwrap();
        finish(&quick);
        runtime
            .block_on(slow.send(
                Some(b"done\n"),
                false,
                &CancellationToken::new(),
                Default::default(),
            ))
            .unwrap();
        finish(&slow);
        // Registry order is start order here, and the end times are the other way round.
        let (slow_end, quick_end) = (slow.ended_at().unwrap(), quick.ended_at().unwrap());
        assert!(
            quick_end < slow_end,
            "the fixture did not end in the wrong order"
        );
        // One byte over the limit: exactly one eviction is needed, and it must be the earliest end.
        tasks
            .quota
            .log_bytes
            .store(tasks.quota.log_limit - 1, Ordering::SeqCst);
        assert!(tasks.reserve(2), "the reservation failed");
        assert!(
            lock(&quick.out).evicted,
            "the log that ended earliest was not evicted first"
        );
        assert!(
            !lock(&slow.out).evicted,
            "the log that ended last was evicted first"
        );
        assert!(!tasks.dir.join(format!("{}.log", quick.id)).exists());
        assert!(tasks.dir.join(format!("{}.log", slow.id)).exists());
        tasks.shutdown();
    }

    #[test]
    fn a_read_of_an_evicted_log_is_an_outcome_not_an_error() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        let task = start(&tasks, start_args()).unwrap();
        finish(&task);
        let written = lock(&task.out).written;
        assert!(written > 0, "the task wrote nothing");
        tasks.evict_log(&task);
        let mut state = ReadState::default();
        // Every read path that opens the deleted file reports the eviction instead of an error.
        let head_spec = WindowSpec {
            truncate: Truncate::Head,
            budget: 4096,
            raw: false,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let window = task
            .read_window_with_markers(
                &mut state,
                head_spec,
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .expect("an evicted log is not an I/O error");
        // Empty, with no invented line range: the snapshot reports the eviction.
        assert_eq!(window.text, "");
        assert_eq!(window.omitted, None);
        assert_eq!(state.cursor, written, "the cursor moved past the output");
        // A second read has nothing more to move past and stays empty.
        let again = task
            .read_window_with_markers(
                &mut state,
                head_spec,
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(again.text, "");
        assert_eq!(state.cursor, written);
        // A legacy encoding takes its own path through the same read.
        assert!(
            task.read_window_with_markers(
                &mut ReadState::default(),
                WindowSpec {
                    truncate: Truncate::Tail,
                    budget: 1024,
                    raw: false,
                    clean: true,
                    keep_nul: false,
                    include_markers: true,
                    encoding: encoding_rs::BIG5,
                    source: "log",
                },
                Some(encoding_rs::BIG5),
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool())
            )
            .is_ok()
        );
        // So does the return_when scan.
        let needles = ["abc".to_string()];
        let mut matcher = Matcher::new(
            &needles,
            Vec::new(),
            encoding_rs::UTF_8,
            Cleaner::default(),
            crate::term::output::MatchMode::Clean { keep_nul: false },
            Matcher::reserve(&needles, &[], crate::lease::process_pool()).unwrap(),
        );
        let mut cursor = crate::term::detect::ScanCursor::new(
            0,
            Cleaner::default(),
            Some(encoding_rs::UTF_8),
            None,
        );
        assert_eq!(
            task.scan(&mut matcher, &mut cursor, &CancellationToken::new())
                .unwrap(),
            None
        );
        // A log that is gone while the task is not evicted stays an error.
        let live = start(&tasks, start_args()).unwrap();
        finish(&live);
        std::fs::remove_file(tasks.dir.join(format!("{}.log", live.id))).unwrap();
        let needles = ["abc".to_string()];
        let mut matcher = Matcher::new(
            &needles,
            Vec::new(),
            encoding_rs::UTF_8,
            Cleaner::default(),
            crate::term::output::MatchMode::Clean { keep_nul: false },
            Matcher::reserve(&needles, &[], crate::lease::process_pool()).unwrap(),
        );
        let mut cursor = crate::term::detect::ScanCursor::new(
            0,
            Cleaner::default(),
            Some(encoding_rs::UTF_8),
            None,
        );
        assert!(
            live.scan(&mut matcher, &mut cursor, &CancellationToken::new())
                .is_err(),
            "a missing log of a task that was not evicted is a real error"
        );
        tasks.shutdown();
    }

    #[test]
    fn a_session_launch_context_supplies_the_environment_and_default_cwd() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (runtime, tasks) = tasks();
        let dir = std::env::temp_dir().join(format!("fastexec-ctx-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // A variable of this process that the context leaves out: a task must not inherit it.
        let leaked = std::env::vars_os()
            .find(|(name, _)| name.to_string_lossy().starts_with("CARGO_"))
            .map(|(name, _)| name.to_string_lossy().into_owned());
        let mut env: Vec<(std::ffi::OsString, std::ffi::OsString)> = std::env::vars_os()
            .filter(|(name, _)| Some(name.to_string_lossy()) != leaked.as_deref().map(Into::into))
            .collect();
        env.push(("FASTEXEC_CTX_PROBE".into(), "xyz".into()));
        let launch = Arc::new(LaunchContext::new(dir.clone(), env));
        let probe = leaked
            .as_ref()
            .map(|name| format!("${{{name}-NONE}}"))
            .unwrap_or_default();
        let command =
            format!("printf '%s|%s|%s' \"$FASTEXEC_CTX_PROBE\" \"$(pwd -P)\" \"{probe}\"");
        let service = crate::service::Service::new(Arc::clone(&tasks), false);
        let session = Session::new("ctx-1".into(), "ctx-1".into(), Arc::clone(&launch));
        let ctx = || ExecContext {
            session: &session,
            launch: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            progress: None,
            call_id: None,
            parent_task_id: None,
            queued_guard: None,
            on_started: None,
            input_owner: Default::default(),
        };
        let name = dir.file_name().unwrap().to_string_lossy().into_owned();
        // A pipe task and a PTY task see the same environment and the same default directory.
        for pty in [false, true] {
            let result = runtime
                .block_on(crate::render::exec_agent_json(
                    &service,
                    serde_json::json!({
                        "action": "start",
                        "command": command,
                        "pty": pty,
                        "waitMs": 30000,
                    }),
                    ctx(),
                    AgentDelivery::default(),
                ))
                .result;
            assert!(result.structured_content.is_none());
            let text = result_text(&result);
            assert!(
                text.contains("xyz|"),
                "the context's environment reached the pty={pty} task: {text}"
            );
            assert!(
                text.contains(&name),
                "the default cwd came from the context in the pty={pty} task: {text}"
            );
            if leaked.is_some() {
                assert!(
                    text.contains("|NONE"),
                    "the variable the context left out is unset in the pty={pty} task: {text}"
                );
            }
        }
        tasks.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A finished PTY task is released: no sender, thread, or registry entry holds it once it
    /// ended, was retired, and every owner dropped. A stored answer sender kept the writer
    /// thread's receiver connected, and the writer thread held the task: the weak reference
    /// never expired.
    #[test]
    fn a_finished_pty_task_is_released() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (runtime, tasks) = tasks_with(Limits {
            max_finished: 0,
            ..Limits::OFF
        });
        let mut args = start_args();
        args.command = "read -r line".into();
        args.pty = true;
        let task = start(&tasks, args).unwrap();
        let weak = Arc::downgrade(&task);
        task.kill().unwrap();
        runtime.block_on(async {
            let mut tree_done = task.tree_done();
            let _ = tree_done.wait_for(|done| *done).await;
        });
        // The ender retires the task just after it publishes the end: the registry lets go.
        let id = task.id.clone();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while tasks.all().iter().any(|task| task.id == id) {
            assert!(
                std::time::Instant::now() < deadline,
                "the finished task stays in the registry"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        drop(task);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while weak.upgrade().is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "the finished task is still held"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        tasks.shutdown();
    }

    /// The permanent state a failed native resize leaves: the size is unknown from then on.
    fn size_unknown(error: &str) -> bool {
        error.contains("size is unknown")
    }

    /// A resize racing a kill: the two run concurrently, every resize either applies or is
    /// refused with the reason the terminal gives, and a resize after the end always refuses.
    #[test]
    fn a_resize_racing_a_kill_applies_or_refuses_and_never_breaks_the_task() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (runtime, tasks) = tasks();
        let mut args = start_args();
        args.command = "read -r line".into();
        args.pty = true;
        let task = start(&tasks, args).unwrap();
        let racer = Arc::clone(&task);
        let shared = Arc::clone(&tasks);
        let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let first = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = Arc::clone(&ended);
        let ran = Arc::clone(&first);
        let resizes = std::thread::spawn(move || {
            let (mut applied, mut refused) = (0, 0);
            let mut step = 0u16;
            while !stop.load(Ordering::SeqCst) {
                step = step.wrapping_add(1);
                match racer.resize(&shared, 100 + step % 100, 30) {
                    Ok(()) => applied += 1,
                    Err(error) => {
                        assert!(
                            error.contains("tree has ended")
                                || error.contains("terminal is closed")
                                || error.contains("Cannot resize the terminal")
                                || size_unknown(&error),
                            "a resize before the end applies, fails natively, or reports the state \
                             that failure left: {error}"
                        );
                        refused += 1;
                    }
                }
                ran.store(true, Ordering::SeqCst);
            }
            // The ender clears the control before it publishes the tree's end, so the first
            // resize after that end refuses at once. A native failure earlier in the race left a
            // permanent state error, which also refuses: a refusal either way, never a success.
            let error = racer
                .resize(&shared, 90, 20)
                .expect_err("a resize after the end refuses at once");
            assert!(
                error.contains("tree has ended") || size_unknown(&error),
                "{error}"
            );
            (applied, refused)
        });
        // The kill goes out once the worker has made a resize, so its first outcome is real.
        let ack = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !first.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < ack,
                "the resize worker never ran"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        task.kill().unwrap();
        runtime.block_on(async {
            let mut tree_done = task.tree_done();
            let _ = tree_done.wait_for(|done| *done).await;
        });
        ended.store(true, Ordering::SeqCst);
        let (applied, refused) = resizes.join().unwrap();
        assert!(applied + refused > 0, "the race has outcomes");
        // The size it already has is refused too: the closed terminal is checked before the no-op.
        let (cols, rows) = task.size();
        let error = task
            .resize(&tasks, cols, rows)
            .expect_err("a closed terminal refuses its own size");
        assert!(
            error.contains("tree has ended") || size_unknown(&error),
            "{error}"
        );
        let error = task
            .resize(&tasks, 90, 20)
            .expect_err("a closed terminal refuses a resize");
        assert!(
            error.contains("tree has ended") || size_unknown(&error),
            "{error}"
        );
        tasks.shutdown();
    }

    /// A resize is a change a pending wait can see. The task prints rows and then is silent, so
    /// only the resize can wake it: the wake carries the reflowed screen, where a shrunk terminal
    /// no longer shows the rows that scrolled out. Dropping the resize's own wake leaves the wait
    /// asleep and this fails on the deadline.
    #[test]
    fn a_resize_wakes_a_wait_with_the_reflowed_screen() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (runtime, tasks) = tasks();
        let mut args = start_args();
        args.pty = true;
        args.cols = 60;
        args.rows = 30;
        args.command = "for i in $(seq 1 20); do printf 'row %02d\\n' $i; done; \
                        printf 'tail-marker\\n'; read -r line"
            .into();
        let task = start(&tasks, args).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !task
            .screen(crate::lease::process_pool())
            .map(|screen| screen.rows.iter().any(|row| row.contains("tail-marker")))
            .unwrap_or(false)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the program never printed its rows"
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // Nothing else changes from here: the program is waiting for input.
        std::thread::sleep(std::time::Duration::from_millis(200));
        let before = task.screen(crate::lease::process_pool()).unwrap();
        let mut activity = task.activity();
        while activity.has_changed().unwrap_or(false) {
            activity.borrow_and_update();
        }
        let racer = Arc::clone(&task);
        let shared = Arc::clone(&tasks);
        let resizer = std::thread::spawn(move || racer.resize(&shared, 60, 10));
        let woke = runtime.block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(10), activity.changed()).await
        });
        assert!(woke.is_ok(), "the resize woke the pending wait");
        resizer.join().unwrap().expect("the resize applies");
        let screen = task.screen(crate::lease::process_pool()).unwrap();
        assert_eq!(
            (screen.cols, screen.rows_count),
            (60, 10),
            "the screen is the new size"
        );
        // Reflow keeps the side the cursor is on, so which rows survive is the emulator's call;
        // that the screen the wait woke with is no longer the old one is the contract here.
        assert!(
            screen.rows != before.rows && screen.rows.len() <= 10,
            "the woken screen is the reflowed one: {:?} then {:?}",
            before.rows,
            screen.rows
        );
        assert_eq!(task.size(), (60, 10), "the task reports the new size");
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 1);
        task.resize(&tasks, 60, 10).unwrap();
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 1);
        #[cfg(all(windows, feature = "legacy-windows"))]
        {
            // The native client rejects this width before the emulator can reflow.
            assert!(size_unknown(&task.resize(&tasks, 501, 10).unwrap_err()));
            assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 2);
            assert!(size_unknown(&task.resize(&tasks, 60, 10).unwrap_err()));
            assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 2);
        }
        task.kill().unwrap();
        tasks.shutdown();
    }

    #[test]
    fn two_contexts_do_not_share_a_bash_result() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        let bad = Arc::new(LaunchContext::new(
            std::env::temp_dir(),
            vec![("FASTEXEC_BASH".into(), "/nonexistent/bash".into())],
        ));
        let Err(refused) = start(
            &tasks,
            StartArgs {
                launch: Arc::clone(&bad),
                ..start_args()
            },
        ) else {
            panic!("a task started with an invalid bash override");
        };
        assert!(matches!(&refused, TaskError::Io(_)), "{refused}");
        assert!(refused.message().contains("FASTEXEC_BASH"), "{refused}");
        // A context that finds bash still starts a task, and its start got its place back.
        let task = start(&tasks, start_args()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while task.is_running() || !task.output_closed() {
            assert!(Instant::now() < deadline, "the task never finished");
            std::thread::sleep(Duration::from_millis(10));
        }
        tasks.shutdown();
    }

    #[test]
    fn two_sessions_read_one_task_independently() {
        let _one_at_a_time = lock(&ONE_TASKS);
        let (_runtime, tasks) = tasks();
        let task = start(
            &tasks,
            StartArgs {
                command: "printf 'a\\nb\\n'".into(),
                ..start_args()
            },
        )
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while task.is_running() || !task.output_closed() {
            assert!(Instant::now() < deadline, "the task never finished");
            std::thread::sleep(Duration::from_millis(10));
        }
        let (first, second) = (session("a-1"), session("b-2"));
        let read = |session: &Arc<Session>| -> String {
            let reader = session.entry(&task).reader(Some("test")).unwrap();
            let mut state = reader.read.try_lock().expect("the read gate is free");
            let window = task
                .read_window_with_markers(
                    &mut state,
                    WindowSpec {
                        truncate: Truncate::Tail,
                        budget: 1024,
                        raw: false,
                        clean: true,
                        keep_nul: false,
                        include_markers: true,
                        encoding: encoding_rs::UTF_8,
                        source: "log",
                    },
                    None,
                    None,
                    &mut crate::lease::Lease::empty(crate::lease::process_pool()),
                )
                .unwrap();
            window.text
        };
        let (from_first, from_second) = (read(&first), read(&second));
        assert!(
            from_first.contains('a') && from_first.contains('b'),
            "{from_first:?}"
        );
        assert_eq!(
            from_second, from_first,
            "each session reads the whole output"
        );
        assert_eq!(
            read(&first),
            "",
            "a second read of one session sees nothing new"
        );
        tasks.shutdown();
    }
}

mod auto_encoding_tests {
    use super::*;
    use crate::term::output::{Truncate, WindowSpec};
    use encoding_rs::Encoding;

    fn make_finished_task() -> (tokio::runtime::Runtime, Arc<Tasks>, Arc<Task>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let tasks = {
            let _entered = runtime.enter();
            Tasks::new(Limits::OFF).unwrap()
        };
        let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
        let session = Session::new("auto-enc".into(), "auto-enc".into(), launch);
        let (task, _, _) = tasks.test_auto_encoding_task(&session, b"");
        (runtime, tasks, task)
    }

    fn write_test_log(task: &Task, bytes: &[u8], closed: bool) {
        std::fs::write(&task.log_path, bytes).unwrap();
        let mut out = lock(&task.out);
        let len = bytes.len() as u64;
        out.written = len;
        out.readable = if closed {
            len
        } else {
            len - crate::term::output::incomplete_utf8_suffix(bytes) as u64
        };
        out.closed = closed;
        out.lines = bytes.iter().filter(|&&b| b == b'\n').count() as u64;
    }

    fn auto_spec(budget: usize, raw: bool) -> WindowSpec {
        WindowSpec {
            truncate: Truncate::HeadTail,
            budget,
            raw,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        }
    }

    #[test]
    fn line_workspace_refusal_preserves_the_read_cursor_and_releases_after_retry() {
        let (_runtime, tasks, task) = make_finished_task();
        let bytes = b"\n".repeat(40_000);
        write_test_log(&task, &bytes, true);
        let spec = auto_spec(16 << 10, false);
        let mut state = ReadState::default();
        let memory = BytePool::new(512 << 10);
        let mut workspace = crate::lease::Lease::empty(&memory);
        let error = task
            .read_window_with_markers(&mut state, spec, None, None, &mut workspace)
            .err()
            .expect("line arrays exceed the pool");
        assert_eq!(error.kind(), std::io::ErrorKind::OutOfMemory);
        assert_eq!((state.cursor, state.lines_before), (0, 0));
        assert!(state.detected_encoding.is_none());
        assert_eq!(memory.used(), 0);

        let memory = BytePool::new(4 << 20);
        let base = crate::service::core::text_workspace_bytes(spec.budget);
        let mut workspace = memory.try_acquire(base).unwrap();
        let window = task
            .read_window_with_markers(&mut state, spec, None, None, &mut workspace)
            .unwrap();
        assert_eq!(state.cursor, bytes.len() as u64);
        assert_eq!(state.lines_before, 40_000);
        assert_eq!(window.newlines, 40_000);
        assert_eq!(memory.used(), base);
        drop(window);
        drop(workspace);
        assert_eq!(memory.used(), 0);
        tasks.shutdown();
    }

    #[test]
    fn auto_encoding_detects_gbk_big5_and_shift_jis_and_honors_explicit_overrides() {
        let (_runtime, tasks, task) = make_finished_task();

        let samples: [(&'static Encoding, &str); 3] = [
            (
                encoding_rs::GBK,
                "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功：共处理十二个源文件，没有发现任何错误。\n",
            ),
            (
                encoding_rs::BIG5,
                "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成：總共處理十二個原始檔案，沒有發現任何錯誤。\n",
            ),
            (
                encoding_rs::SHIFT_JIS,
                "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\nビルドが完了しました。エラーは検出されませんでした。\n",
            ),
        ];

        for (expected_enc, unicode_text) in samples {
            let (encoded, _, had_unmapped) = expected_enc.encode(unicode_text);
            assert!(
                !had_unmapped,
                "sample must encode cleanly in {expected_enc:?}"
            );
            write_test_log(&task, &encoded, true);

            let mut state = ReadState::default();
            let win = task
                .read_window_with_markers(
                    &mut state,
                    auto_spec(16384, false),
                    None,
                    None,
                    &mut crate::lease::Lease::empty(crate::lease::process_pool()),
                )
                .unwrap();
            assert_eq!(win.encoding, expected_enc);
            assert!(
                win.auto_detected,
                "expected auto_detected for {expected_enc:?}"
            );
            assert_eq!(win.bad_lines, 0);
            assert_eq!(state.detected_encoding, Some(expected_enc));
            assert_eq!(win.text, unicode_text.trim_end_matches('\n'));

            // Explicit UTF-8 override disables auto-detection.
            let mut utf8_state = ReadState::default();
            let utf8_win = task
                .read_window_with_markers(
                    &mut utf8_state,
                    auto_spec(16384, false),
                    Some(encoding_rs::UTF_8),
                    None,
                    &mut crate::lease::Lease::empty(crate::lease::process_pool()),
                )
                .unwrap();
            assert_eq!(utf8_win.encoding, encoding_rs::UTF_8);
            assert!(!utf8_win.auto_detected);
            assert!(utf8_win.bad_lines > 0);
            assert_eq!(utf8_state.detected_encoding, None);

            // Explicit target encoding override decodes cleanly without mutating detected_encoding.
            let mut explicit_state = ReadState::default();
            let explicit_win = task
                .read_window_with_markers(
                    &mut explicit_state,
                    auto_spec(16384, false),
                    Some(expected_enc),
                    None,
                    &mut crate::lease::Lease::empty(crate::lease::process_pool()),
                )
                .unwrap();
            assert_eq!(explicit_win.encoding, expected_enc);
            assert!(!explicit_win.auto_detected);
            assert_eq!(explicit_win.bad_lines, 0);
            assert_eq!(explicit_state.detected_encoding, None);
            assert_eq!(explicit_win.text, unicode_text.trim_end_matches('\n'));
        }

        tasks.shutdown();
    }

    #[test]
    fn auto_encoding_rejects_binary_nul_corrupted_utf8_and_low_confidence() {
        let (_runtime, tasks, task) = make_finished_task();

        // 1. NUL byte inside valid GBK payload -> binary guard rejects.
        let (gbk_bytes, _, _) =
            encoding_rs::GBK.encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n");
        let mut with_nul = gbk_bytes.into_owned();
        with_nul.push(0x00);
        write_test_log(&task, &with_nul, true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert!(win.bad_lines > 0);
        assert_eq!(state.detected_encoding, None);

        // 2. Valid UTF-8 CJK + single isolated corrupted byte 0xFF -> allow_utf8=true rejects.
        let mut corrupted_utf8 =
            "这是一段正常的UTF-8中文日志内容，包含多行正常文本。\n第二行也是完全合法的UTF-8字符。\n"
                .as_bytes()
                .to_vec();
        corrupted_utf8.push(0xFF);
        corrupted_utf8.extend_from_slice(b"tail\n");
        write_test_log(&task, &corrupted_utf8, true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert_eq!(win.bad_lines, 1);
        assert_eq!(state.detected_encoding, None);

        // 3. Short low-confidence fragment -> rejected.
        write_test_log(&task, &[0xFF, b'D', b'A', b'T', b'A', b'\n'], true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert_eq!(win.bad_lines, 1);
        assert_eq!(state.detected_encoding, None);

        tasks.shutdown();
    }

    #[test]
    fn auto_encoding_rejects_single_byte_with_raw_c0_or_omitted_c1() {
        let (_runtime, tasks, task) = make_finished_task();

        let french_text = "Bonjour, voici un texte français avec beaucoup d'accents: été, café, naïve, déjà, où, résumé, château, élève, garçon, français.\n".repeat(4);
        let (win1252, _, had_unmapped) = encoding_rs::WINDOWS_1252.encode(&french_text);
        assert!(!had_unmapped);

        // Sanity check: clean windows-1252 French text is high-confidence windows-1252.
        write_test_log(&task, &win1252, true);
        let mut clean_state = ReadState::default();
        let clean_win = task
            .read_window_with_markers(
                &mut clean_state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(clean_win.encoding, encoding_rs::WINDOWS_1252);
        assert!(clean_win.auto_detected);
        assert!(!clean_win.has_c1_controls);

        // 1. Raw C0 control byte (0x07 BEL) in clean mode (raw: false) rejects single-byte candidate.
        let mut with_c0 = win1252.clone().into_owned();
        with_c0.push(0x07);
        write_test_log(&task, &with_c0, true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert!(win.bad_lines > 0);
        assert_eq!(state.detected_encoding, None);

        // 2. C1 control byte (0x81 -> U+0081 in windows-1252) on an omitted line beyond maxBytes.
        let mut with_omitted_c1 = win1252.clone().into_owned();
        with_omitted_c1.extend_from_slice(b"omitted line with c1: ");
        with_omitted_c1.push(0x81);
        with_omitted_c1.push(b'\n');
        write_test_log(&task, &with_omitted_c1, true);
        let mut head_spec = auto_spec(120, false);
        head_spec.truncate = Truncate::Head;
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                head_spec,
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert!(win.bad_lines > 0);
        assert_eq!(state.detected_encoding, None);

        // 3. C1 control byte past 8 KiB + budget inside a single long line (DecodedLine::push path).
        let mut long_line = win1252.clone().into_owned();
        long_line.retain(|&b| b != b'\n');
        while long_line.len() < 9000 {
            long_line.extend_from_slice(b" padding");
        }
        long_line.push(0x81);
        long_line.push(b'\n');
        write_test_log(&task, &long_line, true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(120, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert!(win.bad_lines > 0);
        assert_eq!(state.detected_encoding, None);

        // 4. C1 control byte in the >8 KiB buffered tail cleared by CR (\r) before clean win1252 text.
        let mut cr_long = win1252.clone().into_owned();
        cr_long.retain(|&b| b != b'\n');
        while cr_long.len() < 9000 {
            cr_long.extend_from_slice(b" padding");
        }
        cr_long.push(0x81);
        cr_long.push(b'\r');
        cr_long.extend_from_slice(&win1252);
        write_test_log(&task, &cr_long, true);
        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert!(win.bad_lines > 0);
        assert_eq!(state.detected_encoding, None);

        tasks.shutdown();
    }

    #[test]
    fn auto_encoding_samples_past_40k_ascii_prefix_and_handles_truncated_32k_sample() {
        let (_runtime, tasks, task) = make_finished_task();

        // 1. >40 KiB pure ASCII prefix followed by GBK lines.
        let mut payload = "pure ascii log line 0123456789abcdef\n"
            .repeat(1200)
            .into_bytes();
        assert!(payload.len() > 40 * 1024);
        let gbk_tail = "中文简体自动编码检测测试，位于四十千字节纯ASCII前缀之后。\n";
        let (gbk_bytes, _, _) = encoding_rs::GBK.encode(gbk_tail);
        payload.extend_from_slice(&gbk_bytes);
        write_test_log(&task, &payload, true);

        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::GBK);
        assert!(win.auto_detected);
        assert_eq!(win.bad_lines, 0);
        assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));
        assert!(win.text.contains("位于四十千字节纯ASCII前缀之后"));

        // 2. >32 KiB single-line GBK stream truncated mid-character at 32 KiB (last = false).
        let unit = "中文编码检测超长单行内容测试，";
        let (unit_gbk, _, _) = encoding_rs::GBK.encode(unit);
        let mut huge_single_line = Vec::new();
        while huge_single_line.len() < 40 * 1024 {
            huge_single_line.extend_from_slice(&unit_gbk);
        }
        huge_single_line.push(b'\n');
        write_test_log(&task, &huge_single_line, true);

        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::GBK);
        assert!(win.auto_detected);
        assert_eq!(win.bad_lines, 0);
        assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

        tasks.shutdown();
    }

    #[test]
    fn live_cleaned_windows_hold_whole_encoded_characters_at_raw_offsets() {
        let (_runtime, tasks, task) = make_finished_task();
        let mut workspace = crate::lease::Lease::empty(crate::lease::process_pool());
        let mut read = |state: &mut ReadState, encoding, raw| {
            task.read_window_with_markers(
                state,
                auto_spec(256, raw),
                Some(encoding),
                None,
                &mut workspace,
            )
            .unwrap()
        };
        let dcs = b"\x1bPqx\x9c\xd6\xd0";
        for (encoding, first, next, cursor, before, after) in [
            (
                encoding_rs::GBK,
                dcs.as_slice(),
                b"\nnext".as_slice(),
                dcs.len(),
                "中",
                "next",
            ),
            (encoding_rs::GBK, &dcs[..4], &dcs[4..], 4, "", "中"),
            (
                encoding_rs::GBK,
                b"mark\xd6\x1b[0m",
                b"\xd0",
                4,
                "mark",
                "中",
            ),
            (
                encoding_rs::GB18030,
                b"\x94\x1b[0m9\x07\xfc\x1b(B",
                b"6",
                0,
                "",
                "😀",
            ),
        ] {
            let mut state = ReadState::default();
            write_test_log(&task, first, false);
            let a = read(&mut state, encoding, false);
            assert_eq!(
                (a.text.as_str(), a.bad_lines, state.cursor),
                (before, 0, cursor as u64)
            );
            let both = [first, next].concat();
            write_test_log(&task, &both, false);
            let b = read(&mut state, encoding, false);
            assert_eq!(
                (b.text.as_str(), b.bad_lines, state.cursor),
                (after, 0, both.len() as u64)
            );
        }

        let mut state = ReadState::default();
        write_test_log(&task, dcs, false);
        let raw = read(&mut state, encoding_rs::GBK, true);
        let (raw_text, errors) =
            encoding_rs::GBK.decode_without_bom_handling(&dcs[..dcs.len() - 1]);
        assert!(!errors);
        assert_eq!(raw.text, raw_text);
        assert_eq!(state.cursor as usize, dcs.len() - 1);
        tasks.shutdown();
    }

    #[test]
    fn auto_encoding_sticky_multi_poll_holdback_non_spam_and_utf8_self_heal() {
        let (_runtime, tasks, task) = make_finished_task();

        let mut log = Vec::new();
        let mut state = ReadState::default();

        // Poll 1: initial GBK chunk latches sticky GBK while task is still open (!closed).
        let (p1, _, _) = encoding_rs::GBK.encode("中文简体自动编码检测第一段输出内容。\n");
        log.extend_from_slice(&p1);
        write_test_log(&task, &log, false);
        let w1 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(w1.encoding, encoding_rs::GBK);
        assert!(w1.auto_detected);
        assert_eq!(w1.bad_lines, 0);
        assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));
        assert_eq!(w1.text, "中文简体自动编码检测第一段输出内容。");

        // Poll 2: 3 bytes of a 4-byte GBK fragment ("你好" = 4 bytes -> feed first 3 bytes).
        let (nihao, _, _) = encoding_rs::GBK.encode("你好");
        assert_eq!(nihao.len(), 4);
        log.extend_from_slice(&nihao[..3]);
        write_test_log(&task, &log, false);
        let w2 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(w2.encoding, encoding_rs::GBK);
        assert!(w2.auto_detected);
        assert_eq!(w2.bad_lines, 0);
        assert_eq!(w2.text, "你");
        assert_eq!(
            state.cursor,
            (log.len() - 1) as u64,
            "1 trailing lead byte held back"
        );

        // Poll 3: remaining 1 byte + newline completes "好".
        log.push(nihao[3]);
        log.push(b'\n');
        write_test_log(&task, &log, false);
        let w3 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(w3.encoding, encoding_rs::GBK);
        assert!(w3.auto_detected);
        assert_eq!(w3.bad_lines, 0);
        assert_eq!(w3.text, "好");

        // Poll 4: empty poll (no new bytes) does not spam auto_detected.
        let w4 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert!(w4.is_empty());
        assert!(!w4.auto_detected);
        assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

        // Poll 5: pure-ASCII poll does not spam auto_detected while keeping sticky GBK.
        log.extend_from_slice(b"pure ascii status line\n");
        write_test_log(&task, &log, false);
        let w5 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(w5.text, "pure ascii status line");
        assert!(!w5.auto_detected);
        assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

        // Poll 6: stream switches to valid UTF-8 with odd high-byte count before '\n'
        // (guaranteed invalid in GBK) -> self-heals to UTF-8.
        let utf8_switch = "中文恢复正常！\n";
        log.extend_from_slice(utf8_switch.as_bytes());
        write_test_log(&task, &log, true);
        let w6 = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(w6.encoding, encoding_rs::UTF_8);
        assert!(!w6.auto_detected);
        assert_eq!(w6.bad_lines, 0);
        assert_eq!(state.detected_encoding, None);
        assert_eq!(w6.text, "中文恢复正常！");

        tasks.shutdown();
    }

    fn scan_matcher(
        needles: &[&str],
        patterns: &[&str],
        encoding: &'static Encoding,
        clean: bool,
    ) -> crate::term::output::Matcher {
        let needle_strings: Vec<String> = needles.iter().map(|s| (*s).to_owned()).collect();
        let pat_strings: Vec<String> = patterns.iter().map(|s| (*s).to_owned()).collect();
        let compiled = pat_strings
            .iter()
            .map(|p| (p.clone(), crate::term::output::compile_regex(p).unwrap()))
            .collect();
        let lease = crate::term::output::Matcher::reserve(
            &needle_strings,
            &pat_strings,
            crate::lease::process_pool(),
        )
        .unwrap();
        crate::term::output::Matcher::new(
            &needle_strings,
            compiled,
            encoding,
            crate::term::output::Cleaner::default(),
            if clean {
                crate::term::output::MatchMode::Clean { keep_nul: false }
            } else {
                crate::term::output::MatchMode::Verbatim
            },
            lease,
        )
    }

    #[test]
    fn return_when_scan_resolves_cold_start_split_prompt_and_ufffd_anti_example() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();

        // 1. Cold-start live scan (!closed) for GBK, Big5, and Shift-JIS prompts lacking '\n',
        //    covering both outputContains and outputMatches.
        let cases: [(&'static Encoding, &str, &str, &str); 3] = [
            (
                encoding_rs::GBK,
                "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功:",
                "编译成功:",
                r"^编译成功:",
            ),
            (
                encoding_rs::BIG5,
                "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成:",
                "建置完成:",
                r"^建置完成:",
            ),
            (
                encoding_rs::SHIFT_JIS,
                "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\n完了しました:",
                "完了しました:",
                r"^完了しました:",
            ),
        ];

        for (enc, text, needle, pattern) in cases {
            let (encoded, _, had_unmapped) = enc.encode(text);
            assert!(!had_unmapped);
            write_test_log(&task, &encoded, false);

            let mut lit_matcher = scan_matcher(&[needle], &[], encoding_rs::UTF_8, true);
            let mut lit_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
            assert_eq!(
                task.scan(&mut lit_matcher, &mut lit_cursor, &cancel)
                    .unwrap(),
                Some(MatchHit::Literal(0)),
                "cold-start outputContains failed for {enc:?}"
            );

            let mut re_matcher = scan_matcher(&[], &[pattern], encoding_rs::UTF_8, true);
            let mut re_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
            assert_eq!(
                task.scan(&mut re_matcher, &mut re_cursor, &cancel).unwrap(),
                Some(MatchHit::Regex(0)),
                "cold-start outputMatches failed for {enc:?}"
            );
        }

        // 2a. Multibyte character split across two writes after GBK is latched (no trailing '\n').
        let (gbk_prefix, _, _) =
            encoding_rs::GBK.encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n");
        let (gbk_prompt_tail, _, _) = encoding_rs::GBK.encode("编译成功");
        let mut gbk_full = gbk_prefix.clone().into_owned();
        gbk_full.extend_from_slice(&gbk_prompt_tail);
        let split_at = gbk_full.len() - 1; // splits final 2-byte GBK char '功'

        write_test_log(&task, &gbk_prefix, false);
        let mut split_matcher = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
        let mut split_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(
            task.scan(&mut split_matcher, &mut split_cursor, &cancel)
                .unwrap(),
            None
        );
        write_test_log(&task, &gbk_full[..split_at], false);
        assert_eq!(
            task.scan(&mut split_matcher, &mut split_cursor, &cancel)
                .unwrap(),
            None
        );
        write_test_log(&task, &gbk_full, false);
        assert_eq!(
            task.scan(&mut split_matcher, &mut split_cursor, &cancel)
                .unwrap(),
            Some(MatchHit::Literal(0))
        );

        // 2b. Cold-start split on the very first multibyte character (1 byte -> rest of burst).
        write_test_log(&task, &gbk_full[..1], false);
        let mut cold_split = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
        let mut cold_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(
            task.scan(&mut cold_split, &mut cold_cursor, &cancel)
                .unwrap(),
            None
        );
        write_test_log(&task, &gbk_full, false);
        assert_eq!(
            task.scan(&mut cold_split, &mut cold_cursor, &cancel)
                .unwrap(),
            Some(MatchHit::Literal(0))
        );

        // 3. U+FFFD anti-example: auto mode suppresses false U+FFFD hit on identifiable GBK,
        //    while explicit UTF-8 lock hits immediately.
        let mut auto_fffd = scan_matcher(&["\u{FFFD}"], &[], encoding_rs::UTF_8, true);
        let mut auto_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(
            task.scan(&mut auto_fffd, &mut auto_cursor, &cancel)
                .unwrap(),
            None
        );

        let mut explicit_fffd = scan_matcher(&["\u{FFFD}"], &[], encoding_rs::UTF_8, true);
        let mut explicit_cursor =
            ScanCursor::new(0, Cleaner::default(), Some(encoding_rs::UTF_8), None);
        assert_eq!(
            task.scan(&mut explicit_fffd, &mut explicit_cursor, &cancel)
                .unwrap(),
            Some(MatchHit::Literal(0))
        );

        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_handles_mid_stream_switches_and_in_wait_candidate_correction() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();

        // 1. Sticky GBK -> UTF-8 switch (!closed): both outputContains and outputMatches hit.
        let utf8_bytes = "中文恢复正常！\n".as_bytes();
        assert!(encoding_rs::GBK.decode_without_bom_handling(utf8_bytes).1);
        write_test_log(&task, utf8_bytes, false);

        let mut lit = scan_matcher(&["中文恢复正常"], &[], encoding_rs::GBK, true);
        let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(
            task.scan(&mut lit, &mut cur, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );

        let mut re = scan_matcher(&[], &[r"^中文恢复正常！$"], encoding_rs::GBK, true);
        let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(
            task.scan(&mut re, &mut cur, &cancel).unwrap(),
            Some(MatchHit::Regex(0))
        );

        // 2. Sticky GBK -> Shift_JIS switch (!closed): half-width katakana 'ｱ' (0xB1) is valid
        //    Shift_JIS and invalid in GBK (every 2-byte Big5 pair is valid in GB18030/GBK).
        let (sjis_bytes, _, had_unmapped) = encoding_rs::SHIFT_JIS.encode(
            "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\n完了しましたｱ\n",
        );
        assert!(!had_unmapped);
        assert!(
            encoding_rs::GBK.decode_without_bom_handling(&sjis_bytes).1,
            "Shift_JIS sample with half-width katakana must be invalid in GBK"
        );
        write_test_log(&task, &sjis_bytes, false);

        let mut lit = scan_matcher(&["完了しました"], &[], encoding_rs::GBK, true);
        let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(
            task.scan(&mut lit, &mut cur, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );

        let mut re = scan_matcher(&[], &[r"^完了しましたｱ$"], encoding_rs::GBK, true);
        let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(
            task.scan(&mut re, &mut cur, &cancel).unwrap(),
            Some(MatchHit::Regex(0))
        );

        // 3. In-wait legacy candidate correction (< 2x non-ASCII follow-up burst):
        //    Burst 1 is valid in both Big5 and GBK and initially latches Big5; Burst 2 adds
        //    < 2x non-ASCII bytes that are valid GBK (with GBK-only lead byte 0x81..=0xA0, e.g. '龥'
        //    or '镕') and invalid in Big5 -> Step B re-detects GBK and matches before closed.
        let (burst1, _, _) = encoding_rs::BIG5.encode("臺灣繁體中文測試完。\n");
        assert!(!encoding_rs::BIG5.decode_without_bom_handling(&burst1).1);
        assert!(
            !encoding_rs::GBK.decode_without_bom_handling(&burst1).1,
            "burst 1 must be valid in both Big5 and GBK"
        );
        let mut det = chardetng::EncodingDetector::new();
        det.feed(&burst1, true);
        assert_eq!(
            det.guess_assess(None, true),
            (encoding_rs::BIG5, true),
            "burst 1 must latch Big5 before burst 2 arrives"
        );
        // GBK burst containing '䶮' (lead byte in 0x81..=0xA0, invalid in Big5).
        let (burst2, _, had_unmapped) = encoding_rs::GBK.encode("这是编译成功䶮\n");
        assert!(!had_unmapped);
        let burst1_non_ascii = burst1.iter().filter(|&&b| b >= 0x80).count();
        let burst2_non_ascii = burst2.iter().filter(|&&b| b >= 0x80).count();
        assert!(
            burst2_non_ascii < burst1_non_ascii,
            "follow-up burst must be strictly < 2x total non-ASCII ({burst2_non_ascii} vs {burst1_non_ascii})"
        );
        let mut combined = burst1.into_owned();
        combined.extend_from_slice(&burst2);
        assert!(
            encoding_rs::BIG5.decode_without_bom_handling(&combined).1,
            "combined must fail Big5 to trigger in-wait re-detection"
        );
        assert!(!encoding_rs::GBK.decode_without_bom_handling(&combined).1);

        write_test_log(&task, &combined[..combined.len() - burst2.len()], false);
        let mut corr = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
        let mut cur = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(task.scan(&mut corr, &mut cur, &cancel).unwrap(), None);

        write_test_log(&task, &combined, false);
        assert_eq!(
            task.scan(&mut corr, &mut cur, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );

        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_retries_when_a_live_sample_completes() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();
        let french = encoding_rs::WINDOWS_1252
            .encode("voilà déjà déjà était très côté été petit là")
            .0;
        for (bytes, split, needle, expected) in [
            (&b"\xa4@"[..], 1, "一", encoding_rs::BIG5),
            (&french[..], 35, "petit là", encoding_rs::WINDOWS_1252),
        ] {
            write_test_log(&task, &bytes[..split], false);
            let mut matcher = scan_matcher(&[needle], &[], encoding_rs::UTF_8, true);
            let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
            assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
            assert_eq!(cursor.active(), encoding_rs::UTF_8);

            write_test_log(&task, bytes, false);
            assert_eq!(
                task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
                Some(MatchHit::Literal(0))
            );
            assert_eq!(cursor.active(), expected);
        }
        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_preserves_sticky_encoding_across_rewrites() {
        use crate::term::detect::{ScanCursor, scan_log};
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();
        let scan = |matcher: &mut crate::term::output::Matcher, cursor: &mut ScanCursor| {
            scan_log(
                &task.log_path,
                lock(&task.out).written,
                false,
                true,
                matcher,
                cursor,
                &cancel,
            )
            .unwrap()
        };
        let utf8 = "é".as_bytes();
        let (gbk_text, errors) = encoding_rs::GBK.decode_without_bom_handling(utf8);
        assert!(!errors);
        assert_ne!(gbk_text, "é");
        let log = [b"\xff\r".as_slice(), utf8, b"\n"].concat();
        write_test_log(&task, &log, false);

        let mut matcher = scan_matcher(&["missing", &gbk_text], &[], encoding_rs::GBK, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(scan(&mut matcher, &mut cursor), Some(MatchHit::Literal(1)));
        assert_eq!(cursor.active(), encoding_rs::GBK);

        let mut progress = scan_matcher(&["ready"], &[], encoding_rs::GBK, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        write_test_log(&task, b"\xff ready\rnew\n", false);
        assert_eq!(scan(&mut progress, &mut cursor), Some(MatchHit::Literal(0)));
        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_rechecks_preferred_encoding_after_a_later_rewrite() {
        use crate::term::detect::{ScanCursor, scan_log};
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();
        let scan = |matcher: &mut crate::term::output::Matcher, cursor: &mut ScanCursor| {
            scan_log(
                &task.log_path,
                lock(&task.out).written,
                false,
                true,
                matcher,
                cursor,
                &cancel,
            )
            .unwrap()
        };
        let utf8 = "é";
        let (gbk, errors) = encoding_rs::GBK.decode_without_bom_handling(utf8.as_bytes());
        assert!(!errors && gbk != utf8);
        let legacy = encoding_rs::GBK
            .encode("中文简体自动编码检测测试，包含常用汉字与标点符号。:")
            .0;

        for (first, sticky, after_first, needle) in [
            (legacy.as_ref(), None, encoding_rs::GBK, utf8),
            (
                &[0xff; 8][..],
                Some(encoding_rs::GBK),
                encoding_rs::UTF_8,
                gbk.as_ref(),
            ),
        ] {
            let preferred = sticky.unwrap_or(encoding_rs::UTF_8);
            let mut matcher = scan_matcher(&[needle], &[], preferred, true);
            let mut cursor = ScanCursor::new(0, Cleaner::default(), None, sticky);
            write_test_log(&task, first, false);
            assert_eq!(scan(&mut matcher, &mut cursor), None);
            assert_eq!(cursor.active(), after_first);

            let bytes = [first, b"\r", utf8.as_bytes(), b"\n"].concat();
            write_test_log(&task, &bytes, false);
            assert_eq!(scan(&mut matcher, &mut cursor), Some(MatchHit::Literal(0)));
            assert_eq!(cursor.active(), preferred);
        }
        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_reclassifies_a_still_valid_provisional_encoding() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();
        let prefix = b"\xa4@\n";
        let tail = encoding_rs::GBK.encode(
            "中文简体自动编码检测测试，包含常用汉字与标点符号。编译成功：共处理十二个源文件，没有发现任何错误。",
        ).0;
        let bytes = [prefix.as_slice(), tail.as_ref()].concat();
        let (big5_tail, errors) = encoding_rs::BIG5.decode_without_bom_handling(&tail);
        assert!(!errors);
        assert!(big5_tail.contains("笢恅潠极"));

        for (needles, index) in [(&["笢恅潠极", "编译成功"][..], 1), (&["编译成功"][..], 0)]
        {
            let mut matcher = scan_matcher(needles, &[], encoding_rs::UTF_8, true);
            let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
            write_test_log(&task, prefix, false);
            assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
            assert_eq!(cursor.active(), encoding_rs::BIG5);
            write_test_log(&task, &bytes, false);
            assert_eq!(
                task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
                Some(MatchHit::Literal(index))
            );
            assert_eq!(cursor.active(), encoding_rs::GBK);
        }
        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_rejects_a_provisional_legacy_hit_after_nul() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::Cleaner;

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();
        let prefix = encoding_rs::GBK
            .encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n")
            .0;
        let mut matcher = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        write_test_log(&task, &prefix, false);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
        assert_eq!(cursor.active(), encoding_rs::GBK);

        let tail = encoding_rs::GBK.encode("编译成功").0;
        write_test_log(&task, &[&prefix[..], b"\0", &tail[..]].concat(), false);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
        assert_eq!(cursor.active(), encoding_rs::UTF_8);
        tasks.shutdown();
    }

    #[test]
    fn return_when_scan_handles_offset_zero_corrupt_and_sticky_gbk_with_nul() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();

        // 1. Corrupt byte at offset 0 followed by pure ASCII chunks and an ASCII marker.
        let mut log = vec![0xFF_u8];
        write_test_log(&task, &log, false);
        let mut matcher = scan_matcher(&["ASCII_MARKER"], &[], encoding_rs::UTF_8, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);

        for i in 0..4 {
            log.extend_from_slice(format!("pure ascii chunk {i}\n").as_bytes());
            write_test_log(&task, &log, false);
            assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
        }

        log.extend_from_slice(b"done ASCII_MARKER\n");
        write_test_log(&task, &log, false);
        assert_eq!(
            task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );

        // 2. Sticky GBK output containing a NUL byte ("编译成功\0\n") is rejected by the binary
        //    guard in both scan_log and read_log_window, unlatching to UTF-8.
        let mut gbk_nul = encoding_rs::GBK.encode("编译成功").0.into_owned();
        gbk_nul.push(0x00);
        gbk_nul.push(b'\n');
        write_test_log(&task, &gbk_nul, false);

        let mut sticky_matcher = scan_matcher(&["编译成功"], &[], encoding_rs::GBK, true);
        let mut sticky_cursor =
            ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
        assert_eq!(
            task.scan(&mut sticky_matcher, &mut sticky_cursor, &cancel)
                .unwrap(),
            None
        );
        assert_eq!(sticky_cursor.active(), encoding_rs::UTF_8);

        let mut state = ReadState {
            detected_encoding: Some(encoding_rs::GBK),
            ..ReadState::default()
        };
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert_eq!(win.bad_lines, 1);
        assert_eq!(state.detected_encoding, None);

        tasks.shutdown();
    }

    #[test]
    fn sticky_single_byte_enforces_c0_c1_and_nul_guards_and_self_heals_to_utf8() {
        use crate::term::detect::ScanCursor;
        use crate::term::output::{Cleaner, MatchHit};

        let (_runtime, tasks, task) = make_finished_task();
        let cancel = CancellationToken::new();

        // 1. Valid UTF-8 containing bytes that map to C1 controls in windows-1252 (0x8D, 0x90)
        //    must self-heal back to UTF-8 in both read_log_window and scan_log.
        let utf8_with_c1 = "不成功\n";
        assert!(
            !encoding_rs::WINDOWS_1252
                .decode_without_bom_handling(utf8_with_c1.as_bytes())
                .1
        );
        write_test_log(&task, utf8_with_c1.as_bytes(), false);

        let mut state = ReadState {
            detected_encoding: Some(encoding_rs::WINDOWS_1252),
            ..ReadState::default()
        };
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8);
        assert!(!win.auto_detected);
        assert_eq!(win.bad_lines, 0);
        assert_eq!(state.detected_encoding, None);
        assert_eq!(win.text, "不成功");

        let mut matcher = scan_matcher(&["不成功"], &[], encoding_rs::WINDOWS_1252, true);
        let mut cursor =
            ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
        assert_eq!(
            task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );
        assert_eq!(cursor.active(), encoding_rs::UTF_8);

        // 2. Subsequent burst after self-heal must stay UTF-8 instead of bouncing back to
        //    sticky windows-1252.
        let mut multi_burst = "不成功\n".as_bytes().to_vec();
        write_test_log(&task, &multi_burst, false);
        let mut later = scan_matcher(&["完成"], &[], encoding_rs::WINDOWS_1252, true);
        let mut later_cursor =
            ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
        assert_eq!(
            task.scan(&mut later, &mut later_cursor, &cancel).unwrap(),
            None
        );
        assert_eq!(later_cursor.active(), encoding_rs::UTF_8);
        multi_burst.extend_from_slice("完成\n".as_bytes());
        write_test_log(&task, &multi_burst, false);
        assert_eq!(
            task.scan(&mut later, &mut later_cursor, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );
        assert_eq!(later_cursor.active(), encoding_rs::UTF_8);

        // 3. Sticky windows-1252 with raw C0 (BEL 0x07), C1 (0x81), or NUL (0x00) unlatches.
        let french = encoding_rs::WINDOWS_1252
            .encode("Bonjour café été résumé naïve déjà où château élève garçon.\n")
            .0;
        for bad_byte in [0x00_u8, 0x07_u8, 0x81_u8] {
            let mut payload = french.clone().into_owned();
            payload.push(bad_byte);
            payload.push(b'\n');
            write_test_log(&task, &payload, true);

            let mut state = ReadState {
                detected_encoding: Some(encoding_rs::WINDOWS_1252),
                ..ReadState::default()
            };
            let win = task
                .read_window_with_markers(
                    &mut state,
                    auto_spec(16384, false),
                    None,
                    None,
                    &mut crate::lease::Lease::empty(crate::lease::process_pool()),
                )
                .unwrap();
            assert_eq!(win.encoding, encoding_rs::UTF_8, "byte={bad_byte:#x}");
            assert!(!win.auto_detected, "byte={bad_byte:#x}");
            assert!(win.bad_lines > 0, "byte={bad_byte:#x}");
            assert_eq!(state.detected_encoding, None, "byte={bad_byte:#x}");

            let mut scan_m = scan_matcher(&["garçon"], &[], encoding_rs::WINDOWS_1252, true);
            let mut scan_c =
                ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
            assert_eq!(
                task.scan(&mut scan_m, &mut scan_c, &cancel).unwrap(),
                None,
                "byte={bad_byte:#x}"
            );
            assert_eq!(scan_c.active(), encoding_rs::UTF_8, "byte={bad_byte:#x}");
        }

        tasks.shutdown();
    }
}

mod script_tests {
    use super::*;

    fn fixture(limits: Limits) -> (tokio::runtime::Runtime, Arc<Tasks>, Arc<Session>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let tasks = {
            let _entered = runtime.enter();
            Tasks::new(limits).unwrap()
        };
        let session = Session::new(
            "script".into(),
            "script".into(),
            Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new())),
        );
        (runtime, tasks, session)
    }

    #[test]
    fn script_admission_counts_pending_starts_and_releases_both_limits() {
        let (_runtime, tasks, _session) = fixture(Limits {
            max_running: 2,
            max_scripts: 1,
            ..Limits::OFF
        });
        let (_, script) = tasks.admit(true).unwrap();
        assert!(
            matches!(tasks.admit(true), Err(TaskError::Overload(message)) if message.contains("TOO_MANY_SCRIPTS"))
        );
        let (_, process) = tasks.admit(false).unwrap();
        assert!(
            matches!(tasks.admit(false), Err(TaskError::Overload(message)) if message.contains("TOO_MANY_TASKS"))
        );
        drop(script);
        let (_, next) = tasks.admit(true).unwrap();
        drop((next, process));
        let registry = lock(&tasks.registry);
        assert_eq!((registry.pending, registry.pending_scripts), (0, 0));
        drop(registry);
        tasks.shutdown();
    }

    fn script_args(tasks: &Arc<Tasks>) -> crate::codemode::ScriptSpawnArgs {
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new())),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::new(crate::service::Service::new(Arc::clone(tasks), false)),
            input_owner: Default::default(),
        }
    }

    #[test]
    fn ipc_ingress_script_code_keeps_owner_until_vm_exits() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let pool = crate::lease::BytePool::new(64);
        let mut args = script_args(&tasks);
        args.code = "await sleep(60000);".into();
        args.input_owner = crate::lease::Owner::new(pool.try_acquire(64).unwrap());
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, args, &session, "ownr".into()).unwrap();
        assert_eq!(
            pool.used(),
            64,
            "VM still owns the admitted code after start returns"
        );
        task.kill().unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), async {
                task.done().wait_for(|done| *done).await.unwrap();
                while pool.used() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        });
        tasks.shutdown();
    }

    #[test]
    fn ipc_ingress_stdin_queue_keeps_owner_after_wait_is_dropped() {
        use std::future::Future;
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "ownr".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
            let pool = crate::lease::BytePool::new(64);
            let owner = crate::lease::Owner::new(pool.try_acquire(64).unwrap());
            let (sender, receiver) = mpsc::channel();
            *lock(&task.input) = Some(sender);
            let cancel = CancellationToken::new();
            let mut sending = Box::pin(task.send(Some(b"hello"), false, &cancel, owner));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    sending.as_mut().poll(cx).is_pending()
                ))
                .await
            );
            drop(sending);
            assert_eq!(pool.used(), 64);
            let message = receiver.recv().unwrap();
            assert_eq!(message.bytes, b"hello");
            task.queued.fetch_sub(message.bytes.len(), Ordering::SeqCst);
            drop(message);
            assert_eq!(pool.used(), 0);
        });
        tasks.shutdown();
    }

    #[test]
    fn failed_script_start_releases_admission_and_prepared_workers() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        std::fs::remove_dir_all(&tasks.dir).unwrap();
        assert!(
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
                .is_err()
        );
        assert_eq!(tasks.pending(), 0);
        assert_eq!(lock(&tasks.registry).pending_scripts, 0);
        assert!(tasks.all().is_empty());
        std::fs::create_dir(&tasks.dir).unwrap();
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        assert_eq!(task.snapshot().exit_code, Some(0));
        tasks.shutdown();
    }

    #[test]
    fn background_metadata_admits_only_notice_fields_and_leaves_claims_due_on_refusal() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, entry, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "meta".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let mut note = String::with_capacity(256);
        note.push_str("ordinary diagnostic");
        lock(&task.out).log_error = Some(note.clone());
        lock(&task.out).capture_error = Some(note.clone());
        *lock(&task.input_warning) = Some(note.clone());
        *lock(&task.input_error) = Some(note.clone());
        *lock(&task.kill_error) = Some(note);
        lock(&task.end).as_mut().unwrap().leftovers.push(Member {
            pid: 7,
            name: "worker".into(),
        });
        let snapshot = task.notice_snapshot();
        assert_eq!((snapshot.state, snapshot.exit_code), ("exited", Some(0)));
        assert!(snapshot.leftovers.is_empty());
        assert!(snapshot.log_error.is_none() && snapshot.capture_error.is_none());
        assert!(snapshot.input_warning.is_none() && snapshot.input_error.is_none());
        let charges = [256, task.id.capacity() + 128];
        let required = 32 * charges.iter().sum::<usize>();
        for limit in [required - 1, required, required + 1] {
            let memory = BytePool::new(limit);
            let mut lease = crate::lease::Lease::empty(&memory);
            let mut requested = Vec::new();
            let notice = tasks.background(
                &session,
                "another-task",
                512,
                &mut |bytes| {
                    requested.push(bytes);
                    lease
                        .try_grow(32 * bytes)
                        .then_some(())
                        .ok_or_else(|| "metadata full".into())
                },
                &mut |_| panic!("a script has no native members"),
            );
            assert_eq!(requested, charges);
            assert!(!entry.is_reported());
            if limit < required {
                assert!(notice.is_err());
                drop(notice);
                drop(lease);
            } else {
                let (value, claim) = notice.unwrap();
                let (line, shown) = value.as_ref().unwrap();
                assert_eq!(line, &format!("(Background: {} exited 0.)", task.id));
                assert_eq!(shown.len(), 1);
                assert!(shown[0].1.leftovers.is_empty());
                let owned =
                    crate::lease::Owned::new((value, claim), crate::lease::Owner::new(lease));
                assert_eq!(memory.used(), required);
                drop(owned);
            }
            assert_eq!(memory.used(), 0);
            assert!(!entry.is_reported());
            let claim = session.claim_outside();
            assert!(
                claim.is_claimed(),
                "an uncommitted notice leaves the outside count due"
            );
            drop(claim);
        }
        tasks.shutdown();
    }

    #[test]
    fn response_snapshot_admits_source_capacity_before_cloning() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "meta".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let mut name = String::with_capacity(48);
        name.push_str("worker");
        let mut error = String::with_capacity(64);
        error.push_str("write note");
        let mut warning = String::with_capacity(96);
        warning.push_str("input note");
        let charges = [
            name.capacity() + 32,
            error.capacity() + 128,
            warning.capacity() + 128,
        ];
        lock(&task.end)
            .as_mut()
            .unwrap()
            .leftovers
            .push(Member { pid: 7, name });
        lock(&task.out).log_error = Some(error);
        *lock(&task.input_warning) = Some(warning);
        let required = charges.iter().sum::<usize>();
        for limit in [required - 1, required, required + 1] {
            let pool = BytePool::new(limit);
            let mut lease = crate::lease::Lease::empty(&pool);
            let mut requested = Vec::new();
            let snapshot = task.snapshot_reserved(&mut |bytes| {
                requested.push(bytes);
                lease
                    .try_grow(bytes)
                    .then_some(())
                    .ok_or_else(|| "metadata full".into())
            });
            assert_eq!(requested, charges);
            if limit < required {
                assert!(snapshot.is_err());
                assert_eq!(pool.used(), charges[0] + charges[1]);
                drop(snapshot);
                drop(lease);
            } else {
                let snapshot = snapshot.unwrap();
                assert!(!snapshot.kept);
                assert_eq!(snapshot.leftovers[0].name, "worker");
                assert_eq!(snapshot.log_error.as_deref(), Some("write note"));
                assert_eq!(snapshot.input_warning.as_deref(), Some("input note"));
                let owned = crate::lease::Owned::new(snapshot, crate::lease::Owner::new(lease));
                assert_eq!(pool.used(), required);
                drop(owned);
            }
            assert_eq!(pool.used(), 0);
        }
        tasks.shutdown();
    }

    #[test]
    fn response_snapshot_refresh_admits_diagnostics_without_recloning_final_state() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "meta".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let mut snapshot = task.snapshot();
        snapshot.leftovers.push(Member {
            pid: 7,
            name: "worker".into(),
        });
        snapshot.kill_error = Some("previous tree note".into());
        let member_ptr = snapshot.leftovers[0].name.as_ptr();
        let kill_ptr = snapshot.kill_error.as_ref().unwrap().as_ptr();
        let old_lines = snapshot.lines;
        let cursor = lock(&task.out).written;
        snapshot.output_open = true;
        let diagnostic = |text: &str| {
            let mut value = String::with_capacity(64);
            value.push_str(text);
            value
        };
        {
            let mut out = lock(&task.out);
            out.closed = true;
            out.lines = 9;
            out.dropped = 2;
            out.log_error = Some(diagnostic("new log note"));
            out.capture_error = Some(diagnostic("new capture note"));
        }
        *lock(&task.input_warning) = Some(diagnostic("new input warning"));
        *lock(&task.input_error) = Some(diagnostic("new input note"));
        let required = 4 * (64 + 128);
        for limit in [required - 1, required] {
            let pool = BytePool::new(limit);
            let mut lease = crate::lease::Lease::empty(&pool);
            let mut copies = 0;
            let refreshed = task.refresh_snapshot_output(&mut snapshot, cursor, &mut |bytes| {
                copies += 1;
                assert_eq!(bytes, 64 + 128);
                lease
                    .try_grow(bytes)
                    .then_some(())
                    .ok_or_else(|| "metadata full".into())
            });
            assert_eq!(copies, 4);
            if limit < required {
                assert!(refreshed.is_err());
                assert_eq!(snapshot.lines, old_lines);
                assert!(snapshot.output_open);
                assert!(snapshot.log_error.is_none());
                assert!(snapshot.capture_error.is_none());
                assert!(snapshot.input_warning.is_none());
                assert!(snapshot.input_error.is_none());
                drop(lease);
            } else {
                refreshed.unwrap();
                assert_eq!((snapshot.lines, snapshot.dropped), (9, 2));
                assert!(!snapshot.output_open);
                assert_eq!(snapshot.log_error.as_deref(), Some("new log note"));
                assert_eq!(snapshot.capture_error.as_deref(), Some("new capture note"));
                assert_eq!(snapshot.input_warning.as_deref(), Some("new input warning"));
                assert_eq!(snapshot.input_error.as_deref(), Some("new input note"));
                assert_eq!(snapshot.leftovers[0].name.as_ptr(), member_ptr);
                assert_eq!(snapshot.kill_error.as_ref().unwrap().as_ptr(), kill_ptr);
                // Keep the new diagnostic copies owned until the snapshot is destroyed below.
                let owned = crate::lease::Owned::new(snapshot, crate::lease::Owner::new(lease));
                assert_eq!(pool.used(), required);
                drop(owned);
                assert_eq!(pool.used(), 0);
                tasks.shutdown();
                return;
            }
            assert_eq!(pool.used(), 0);
        }
        unreachable!();
    }

    #[test]
    fn snapshots_hide_cleanup_errors_only_after_confirmed_tree_end() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "while (true) {}".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                ..script_args(&tasks)
            },
            &session,
            "1234".into(),
        )
        .unwrap();
        for error in [
            "descendants remain after SIGKILL; the task host stays alive",
            "task host disconnected; tree cleanup is unconfirmed",
        ] {
            *lock(&task.kill_error) = Some(error.into());
            assert_eq!(task.snapshot().kill_error.as_deref(), Some(error));
        }
        // End the root without clearing the recorded error through Task::kill.
        task.root.kill().unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        assert!(lock(&task.kill_error).is_some());
        assert!(task.snapshot().kill_error.is_none());
        // A concurrent kill may store its earlier failure after completion was confirmed.
        *lock(&task.kill_error) = Some("late cleanup error".into());
        assert!(task.snapshot().kill_error.is_none());
        tasks.shutdown();
    }

    #[cfg(unix)]
    #[test]
    fn host_loss_publication_waits_for_list_classification_and_snapshot() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let (task, _) = make_synthetic_process_task(
            &tasks,
            &session,
            "host lost after root exit",
            None,
            Some(finished_final(false)),
            false,
        );
        let (newer, _) = make_synthetic_process_task(
            &tasks,
            &session,
            "newer finished task",
            None,
            Some(finished_final(false)),
            true,
        );
        let (child, mut drop_signal) = process::Child::failed_host_for_test();
        let (dropped, drop_seen) = mpsc::channel();
        let observer = std::thread::spawn(move || {
            let _ = dropped.send(drop_signal.read(&mut [0]));
        });
        let workers = Workers::new(false).unwrap();
        let (confirmed, completion) = mpsc::channel();
        let mut work = Some(EndWork {
            shared: Arc::clone(&tasks),
            task: Arc::clone(&task),
            child,
            script: Some(tasks.dir.join("unconfirmed-script.sh")),
            exit_status: None,
            confirmed: Some(confirmed),
        });
        let listed = tasks
            .listed(
                &session,
                ListQuery {
                    all_scope: true,
                    active_filter: Some(false),
                    parent_task_id: None,
                    limit: 20,
                },
                &mut |_| {
                    if let Some(work) = work.take() {
                        // Both rows are classified; the newer row's snapshot precedes the lost host's.
                        workers.ender.send(work).unwrap();
                        assert_eq!(
                            drop_seen
                                .recv_timeout(Duration::from_secs(5))
                                .unwrap()
                                .unwrap(),
                            0,
                        );
                    }
                    Ok(())
                },
                &mut |tree| Ok(tree.members()),
            )
            .unwrap()
            .unwrap();
        drop(workers);
        completion.recv_timeout(Duration::from_secs(5)).unwrap();
        observer.join().unwrap();

        assert!(work.is_none());
        assert_eq!(listed.total_count, 2);
        assert_eq!(listed.items[0].task.id, newer.id);
        assert_eq!(listed.items[1].task.id, task.id);
        assert!(
            !listed.items[1].snapshot.kept,
            "host loss changed a row after it was classified as finished"
        );
        assert!(listed.items[1].snapshot.kill_error.is_none());

        let active = tasks
            .listed(
                &session,
                ListQuery {
                    all_scope: true,
                    active_filter: Some(true),
                    parent_task_id: None,
                    limit: 20,
                },
                &mut |_| Ok(()),
                &mut |tree| Ok(tree.members()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(active.total_count, 1);
        assert_eq!(active.items[0].task.id, task.id);
        let snapshot = &active.items[0].snapshot;
        assert!(snapshot.kept && !snapshot.tree_ended && !snapshot.held_known);
        assert!(
            snapshot
                .kill_error
                .as_deref()
                .is_some_and(|error| error.contains("unconfirmed"))
        );
        tasks.shutdown();
    }

    #[test]
    fn host_loss_holds_the_task_before_or_after_the_root_result() {
        let (runtime, tasks, session) = fixture(Limits {
            max_running: 1,
            ..Limits::OFF
        });
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        for before_root_result in [true, false] {
            *lock(&task.end) = None;
            *lock(&task.kill_error) = None;
            task.tree_done.send_replace(false);
            if before_root_result {
                task.hold_unconfirmed_tree();
                task.kill().unwrap();
            }
            task.publish_end(Final {
                exit_code: Some(0),
                killed: false,
                expired: false,
                forced_end: false,
                elapsed: Duration::ZERO,
                output_open: false,
                leftovers: Vec::new(),
                kept: false,
            });
            if !before_root_result {
                task.hold_unconfirmed_tree();
                task.kill().unwrap();
            }
            let snapshot = task.snapshot();
            assert!(snapshot.kept);
            assert!(!snapshot.tree_ended);
            assert!(snapshot.kill_error.unwrap().contains("unconfirmed"));
            assert_eq!(task.root_end(), Some((Some(0), true)));
            assert!(task.keeps_processes());
            assert!(
                matches!(tasks.admit(false), Err(TaskError::Overload(message)) if message.contains("TOO_MANY_TASKS"))
            );
        }
        tasks.shutdown();
    }

    #[test]
    fn pending_tree_confirmation_blocks_retirement_expiry_eviction_and_admission() {
        let (runtime, tasks, session) = fixture(Limits {
            max_running: 2,
            max_finished: 1,
            finished_ttl: Some(Duration::ZERO),
            ..Limits::OFF
        });
        let wait = |task: &Task| {
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                    .await
                    .unwrap()
                    .unwrap();
            });
        };
        let ((pending, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
                .unwrap();
        wait(&pending);
        pending.tree_done.send_replace(false);
        assert!(!pending.is_running() && !pending.keeps_processes());
        assert!(!pending.is_finished());

        let ((finished, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "5678".into())
                .unwrap();
        wait(&finished);
        assert!(
            tasks.find(&pending.id).is_some(),
            "pending trees do not retire"
        );
        assert!(!pending.evicted());

        let (_, admitted) = tasks.admit(false).unwrap();
        assert!(
            matches!(tasks.admit(false), Err(TaskError::Overload(message)) if message.contains("TOO_MANY_TASKS"))
        );
        drop(admitted);

        tasks.expire_finished(Instant::now());
        assert!(tasks.find(&finished.id).is_none());
        assert!(
            tasks.find(&pending.id).is_some(),
            "pending trees do not expire"
        );
        assert!(!tasks.reserve(tasks.quota.log_limit + 1));
        assert!(
            !pending.evicted(),
            "log pressure must preserve a pending tree"
        );
        assert!(pending.log_path.exists());

        pending.tree_done.send_replace(true);
        assert!(pending.is_finished());
        tasks.expire_finished(Instant::now());
        assert!(tasks.find(&pending.id).is_none());
        assert!(pending.evicted());
        tasks.shutdown();
    }

    #[test]
    fn stored_attachments_track_seen_watermarks_and_release_quota_on_eviction() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let before = tasks.quota.log_bytes.load(Ordering::SeqCst);
        let first = tasks
            .store_attachment(&task, MediaKind::Image, "image/png", b"one")
            .unwrap();
        assert_eq!(first.index, 1);
        assert_eq!(std::fs::read(&first.path).unwrap(), b"one");
        let second = tasks
            .store_attachment(&task, MediaKind::Document, "application/pdf", b"two")
            .unwrap();
        assert_eq!(second.index, 2);
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), before + 6);
        assert_eq!(task.unseen_attachment_count(0), 2);
        assert_eq!(task.unseen_attachments(0)[0].meta().index, 1);
        assert_eq!(task.unseen_attachments(1)[0].meta().index, 2);
        assert!(task.unseen_attachments(2).is_empty());

        let pinned = task.unseen_attachments(1).pop().unwrap();
        tasks.evict_log(&task);
        assert!(!first.path.exists());
        assert!(
            second.path.exists(),
            "pinned attachment must survive eviction until lease drops"
        );
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 3);
        drop(pinned);
        assert!(!second.path.exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.shutdown();
    }

    #[test]
    fn failed_unlink_retains_disk_quota_across_task_retirement_and_refunds_once_on_retry() {
        let (runtime, mut tasks, session) = fixture(Limits {
            max_running: 16,
            max_scripts: 4,
            max_finished: 1,
            finished_ttl: Some(Duration::from_millis(1)),
            ..Limits::OFF
        });
        Arc::get_mut(&mut tasks).unwrap().set_log_limit(1024);
        let ((task1, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "0001".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task1.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let baseline = tasks.quota.log_bytes.load(Ordering::SeqCst);
        assert!(baseline < 900, "unexpected baseline={baseline}");
        let att_len = (1024 - baseline - 30) as usize;
        let att1 = tasks
            .store_attachment(
                &task1,
                MediaKind::Document,
                "application/pdf",
                &vec![b'x'; att_len],
            )
            .unwrap();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

        let pin = task1.unseen_attachments(0).pop().expect("leased");
        let fail_deletes = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&fail_deletes);
        tasks.set_remove_hook(Some(Arc::new(move |path| {
            if flag.load(Ordering::SeqCst) {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "sharing violation",
                ))
            } else {
                std::fs::remove_file(path)
            }
        })));

        std::thread::sleep(Duration::from_millis(5));
        tasks.expire_finished(Instant::now());
        assert!(
            tasks.find(&task1.id).is_none(),
            "task1 removed from registry"
        );
        assert!(att1.path.exists(), "read lease kept attachment on disk");
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

        drop(pin);
        assert!(att1.path.exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

        assert!(!tasks.reserve(40), "must not admit past 1024-byte limit");
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

        fail_deletes.store(false, Ordering::SeqCst);
        assert!(tasks.reserve(40), "freed pending delete makes room");
        assert!(!att1.path.exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 40);

        tasks.retry_pending_deletes();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 40);
        tasks.quota.log_bytes.fetch_sub(40, Ordering::SeqCst);
        tasks.set_remove_hook(None);
        tasks.shutdown();
    }

    #[test]
    fn per_task_attachment_cap_stops_at_1024_before_creating_extra_files() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "cap1".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        for i in 1..=MAX_TASK_ATTACHMENTS {
            let meta = tasks
                .store_attachment(&task, MediaKind::Image, "image/png", b"x")
                .unwrap();
            assert_eq!(meta.index, i);
        }
        let err = tasks
            .store_attachment(&task, MediaKind::Image, "image/png", b"x")
            .unwrap_err();
        assert!(err.contains("1024"), "{err}");
        assert!(
            !task
                .attachment_path(MAX_TASK_ATTACHMENTS + 1, "image/png")
                .exists()
        );
        tasks.shutdown();
    }

    fn finished_pty_task(tasks: &Arc<Tasks>, cols: u16, rows: u16) -> Arc<Task> {
        simulated_pty_task(tasks, cols, rows, true)
    }

    fn simulated_pty_task(tasks: &Arc<Tasks>, cols: u16, rows: u16, finished: bool) -> Arc<Task> {
        simulated_pty_task_with_parent(tasks, cols, rows, finished, None)
    }

    fn simulated_pty_task_with_parent(
        tasks: &Arc<Tasks>,
        cols: u16,
        rows: u16,
        finished: bool,
        parent_task_id: Option<String>,
    ) -> Arc<Task> {
        let id = tasks.next_id();
        let log_path = tasks.dir.join(format!("{id}.log"));
        let _log = private_file(&log_path).unwrap();
        let transcript_path = tasks.dir.join(format!("{id}.transcript.txt"));
        let tfile = private_file(&transcript_path).unwrap();
        let ended_at = OnceLock::new();
        let root = if finished {
            ended_at.set(Instant::now()).unwrap();
            Root::Script(Arc::new(super::script::ScriptControl::new(
                std::thread::current(),
            )))
        } else {
            Root::Process(process::Tree::synthetic_for_test())
        };
        let task = Arc::new(Task {
            id,
            command: "pty-sim".into(),
            pty: true,
            log_path,
            encoding: None,
            keep: false,
            owner: "pty-test".into(),
            session_id: None,
            started_by: None,
            parent_task_id,
            started: Instant::now(),
            root,
            tree_done: watch::Sender::new(finished),
            tree_ended_at: ended_at,
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::default(),
            end: Mutex::new(finished.then_some(Final {
                exit_code: Some(0),
                killed: false,
                expired: false,
                forced_end: false,
                elapsed: Duration::ZERO,
                output_open: true,
                leftovers: Vec::new(),
                kept: false,
            })),
            done: watch::Sender::new(finished),
            activity: watch::Sender::new(()),
            input: Mutex::new(None),
            writer_done: WriterDone::new(finished),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(0),
            input_gate: Arc::default(),
            terminal: Some(Mutex::new(Pty {
                live: Live::at(cols, rows),
                spool: Spool {
                    bytes: 0,
                    lines: 0,
                    pending: 0,
                    stopped: None,
                },
            })),
            transcript_file: Mutex::new(Some(tfile)),
            size: Mutex::new((cols, rows)),
            pty_control: Mutex::new(None),
            size_error: Mutex::new(None),
        });
        lock(&tasks.registry).tasks.push(Arc::clone(&task));
        task
    }

    #[test]
    fn resize_ends_a_held_frame_without_a_second_quiet_reset_at_timeout() {
        let (_runtime, tasks, _) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let terminal = task.terminal.as_ref().unwrap();
        let (answer, _input) = mpsc::channel();
        let begin = || {
            let mut pty = lock(terminal);
            pty.live.process(b"\x1b[?2026hheld", Instant::now(), None);
            pty.live.sync_deadline().unwrap()
        };
        let deadline = begin();
        let shown = task.started;
        {
            let mut pty = lock(terminal);
            pty.live.resize(81, 24);
            assert!(pty.live.sync_deadline().is_none());
            lock(&task.out).last_output = Some(shown);
        }
        let activity = task.activity();
        finish_sync_if_due(&tasks, &task, Some(&answer), deadline);
        assert_eq!(task.last_output(), (Some(shown), false));
        assert!(!activity.has_changed().unwrap());

        let next = begin();
        finish_sync_if_due(&tasks, &task, Some(&answer), next);
        assert!(activity.has_changed().unwrap());
        assert!(lock(terminal).live.sync_deadline().is_none());
        tasks.shutdown();
    }

    #[test]
    fn queued_output_never_moves_quiet_time_before_a_frame_shown_by_resize() {
        let (_runtime, tasks, _) = fixture(Limits::OFF);
        for delay in [0, 2] {
            let task = simulated_pty_task(&tasks, 80, 24, false);
            let shown = task.started + Duration::from_millis(1);
            let arrived = task.started + Duration::from_millis(delay);
            lock(&task.out).last_output = Some(shown);
            let log = File::create(&task.log_path).unwrap();
            let (chunks, received) = mpsc::sync_channel(1);
            chunks.send(Ok((arrived, b"next".to_vec()))).unwrap();
            drop(chunks);
            let (answer, _input) = mpsc::channel();
            capture(&tasks, &task, received, log, Some(answer));
            assert_eq!(task.last_output(), (Some(shown.max(arrived)), false));
        }
        tasks.shutdown();
    }

    fn partial_log_write(tasks: &Tasks, rollback_fails: bool) {
        *lock(&tasks.quota.log_write_hook) = Some(Arc::new(|file, bytes| {
            file.write_all(&bytes[..bytes.len().min(2)])?;
            Err(std::io::Error::other("injected partial write"))
        }));
        *lock(&tasks.quota.log_truncate_hook) = rollback_fails.then(|| {
            Arc::new(|_: &File, _: u64| Err(std::io::Error::other("injected truncate failure")))
                as LogTruncateHook
        });
    }

    fn delay_log_delete(tasks: &Tasks) -> Arc<AtomicBool> {
        let delayed = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&delayed);
        tasks.set_remove_hook(Some(Arc::new(move |path| {
            if flag.load(Ordering::SeqCst) {
                Err(std::io::Error::other("injected delete delay"))
            } else {
                std::fs::remove_file(path)
            }
        })));
        delayed
    }

    fn seed_capture_prefix(tasks: &Tasks, task: &Task) -> File {
        let mut file = File::options().write(true).open(&task.log_path).unwrap();
        file.write_all(b"ok\n").unwrap();
        assert!(tasks.reserve(3));
        let mut out = lock(&task.out);
        out.written = 3;
        out.readable = 3;
        out.lines = 1;
        file
    }

    fn capture_small_tail(tasks: &Tasks, task: &Task, log: File) {
        let (chunks, received) = mpsc::sync_channel(2);
        chunks
            .send(Ok((Instant::now(), b"tail\n".to_vec())))
            .unwrap();
        chunks
            .send(Ok((Instant::now(), b"later\n".to_vec())))
            .unwrap();
        drop(chunks);
        capture(tasks, task, received, log, None);
    }

    #[test]
    fn late_output_after_exit_keeps_the_poll_hint_until_the_tail_is_read() {
        use crate::term::output::{Truncate, WindowSpec};

        let (_runtime, tasks, _) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 40, 10);
        let log = seed_capture_prefix(&tasks, &task);
        let spec = WindowSpec {
            truncate: Truncate::Head,
            budget: 1024,
            raw: false,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let read = |state: &mut ReadState| {
            let mut workspace = crate::lease::Lease::empty(crate::lease::process_pool());
            task.read_window_with_markers(state, spec, None, None, &mut workspace)
                .unwrap()
                .text
        };
        let mut state = ReadState::default();
        let mut snapshot = task.snapshot();
        assert_eq!(snapshot.state, "exited");
        assert!(snapshot.output_open);
        assert_eq!(read(&mut state), "ok");

        capture_small_tail(&tasks, &task, log);
        assert!(task.output_closed());
        let prefix_end = state.cursor;
        task.refresh_snapshot_output(&mut snapshot, prefix_end, &mut |_| Ok(()))
            .unwrap();
        assert!(snapshot.output_open, "the reader has not seen the tail");
        let mut evicted = snapshot.clone();
        assert_eq!(read(&mut state), "tail\nlater");
        task.refresh_snapshot_output(&mut snapshot, state.cursor, &mut |_| Ok(()))
            .unwrap();
        assert!(!snapshot.output_open);
        assert_eq!(read(&mut state), "");

        tasks.evict_log(&task);
        task.refresh_snapshot_output(&mut evicted, prefix_end, &mut |_| Ok(()))
            .unwrap();
        assert!(evicted.evicted);
        assert!(!evicted.output_open);
        tasks.shutdown();
    }

    #[test]
    fn log_tail_capture_refunds_only_after_confirmed_rollback() {
        for rollback_fails in [false, true] {
            let (_runtime, tasks, _session) = fixture(Limits::OFF);
            let task = finished_pty_task(&tasks, 4, 2);
            let log = seed_capture_prefix(&tasks, &task);
            partial_log_write(&tasks, rollback_fails);
            capture_small_tail(&tasks, &task, log);
            let charge = if rollback_fails { 8 } else { 3 };
            {
                let out = lock(&task.out);
                assert_eq!((out.written, out.readable, out.lines), (3, 3, 1));
                assert_eq!(out.dropped, 11);
                assert_eq!(out.log_tail, charge - 3);
                assert!(out.log_error.is_some());
            }
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
            assert_eq!(
                std::fs::read(&task.log_path).unwrap(),
                if rollback_fails {
                    &b"ok\nta"[..]
                } else {
                    &b"ok\n"[..]
                },
            );
            let delayed = delay_log_delete(&tasks);
            tasks.evict_log(&task);
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
            delayed.store(false, Ordering::SeqCst);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            assert!(!task.log_path.exists());
            tasks.shutdown();
        }
    }

    #[test]
    fn log_tail_spool_keeps_failed_tail_out_of_later_transcripts() {
        for rollback_fails in [false, true] {
            let (_runtime, tasks, _session) = fixture(Limits::OFF);
            let task = finished_pty_task(&tasks, 4, 2);
            {
                let mut pty = lock(task.terminal.as_ref().unwrap());
                assert!(pty.spool.write(b"ok\n", true, &task, &tasks.quota, &*tasks));
            }
            partial_log_write(&tasks, rollback_fails);
            {
                let mut pty = lock(task.terminal.as_ref().unwrap());
                assert!(
                    !pty.spool
                        .write(b"tail\n", false, &task, &tasks.quota, &*tasks)
                );
                pty.spool.append("later\n", &task, &tasks.quota, &*tasks);
                assert_eq!(
                    (pty.spool.bytes, pty.spool.lines, pty.spool.pending),
                    (3, 1, 0)
                );
                assert!(pty.spool.stopped.is_some());
            }
            let charge = if rollback_fails { 8 } else { 3 };
            let memory = BytePool::new(1024);
            for _ in 0..2 {
                let transcript = task
                    .transcript(&tasks, &ReadState::default(), &memory)
                    .unwrap();
                assert_eq!((transcript.bytes, transcript.lines), (3, 1));
                assert!(transcript.pending.is_empty());
                assert!(transcript.stopped.is_some());
            }
            assert_eq!(lock(&task.out).transcript, charge);
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
            assert_eq!(
                std::fs::read(task.transcript_path()).unwrap(),
                if rollback_fails {
                    &b"ok\nta"[..]
                } else {
                    &b"ok\n"[..]
                },
            );
            let delayed = delay_log_delete(&tasks);
            tasks.evict_log(&task);
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
            delayed.store(false, Ordering::SeqCst);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            assert!(!task.transcript_path().exists());
            tasks.shutdown();
        }
    }

    #[test]
    fn log_tail_eviction_during_partial_write_reclaims_each_charge_once() {
        for transcript in [false, true] {
            for rollback_fails in [false, true] {
                let (_runtime, tasks, _session) = fixture(Limits::OFF);
                let task = finished_pty_task(&tasks, 4, 2);
                let log = if transcript {
                    let mut pty = lock(task.terminal.as_ref().unwrap());
                    assert!(pty.spool.write(b"ok\n", true, &task, &tasks.quota, &*tasks));
                    None
                } else {
                    Some(seed_capture_prefix(&tasks, &task))
                };
                partial_log_write(&tasks, rollback_fails);
                let delayed = delay_log_delete(&tasks);
                let (writing, started) = mpsc::channel();
                let observed = Arc::clone(&task);
                *lock(&tasks.quota.log_write_hook) = Some(Arc::new(move |file, bytes| {
                    file.write_all(&bytes[..2])?;
                    writing.send(()).unwrap();
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while !observed.evicted() {
                        assert!(Instant::now() < deadline, "eviction did not start");
                        std::thread::yield_now();
                    }
                    Err(std::io::Error::other("injected partial write"))
                }));
                let evicting = Arc::clone(&tasks);
                let removed = Arc::clone(&task);
                let eviction = std::thread::spawn(move || {
                    started.recv_timeout(Duration::from_secs(5)).unwrap();
                    evicting.evict_log(&removed);
                });
                if transcript {
                    let mut pty = lock(task.terminal.as_ref().unwrap());
                    assert!(
                        !pty.spool
                            .write(b"tail\n", true, &task, &tasks.quota, &*tasks)
                    );
                    assert_eq!(
                        (pty.spool.bytes, pty.spool.lines, pty.spool.pending),
                        (3, 1, 0)
                    );
                } else {
                    capture_small_tail(&tasks, &task, log.unwrap());
                    let out = lock(&task.out);
                    assert_eq!((out.written, out.readable, out.lines), (3, 3, 1));
                    assert_eq!(out.log_tail, 0, "eviction owns the new reservation");
                }
                eviction.join().unwrap();
                let charge = if rollback_fails { 8 } else { 3 };
                assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
                assert_eq!(
                    lock(&tasks.quota.pending_deletes)
                        .iter()
                        .map(|entry| entry.bytes)
                        .sum::<u64>(),
                    charge
                );
                delayed.store(false, Ordering::SeqCst);
                tasks.retry_pending_deletes();
                assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
                tasks.retry_pending_deletes();
                assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
                tasks.shutdown();
            }
        }
    }

    #[test]
    fn poll_keys_use_the_live_mode_at_each_deadline_and_zero_delay_writes_one_burst() {
        use crate::service::{Consumer, Service, schema::ExecPolicy};
        use std::future::Future;
        use std::task::{Context, Waker};

        async fn next_write<F: Future>(
            mut poll: std::pin::Pin<&mut F>,
            writes: &mpsc::Receiver<Input>,
            task: &Task,
        ) -> Vec<u8> {
            let input = tokio::time::timeout(
                Duration::from_secs(2),
                std::future::poll_fn(|cx| {
                    assert!(
                        poll.as_mut().poll(cx).is_pending(),
                        "poll finished before writing"
                    );
                    match writes.try_recv() {
                        Ok(input) => std::task::Poll::Ready(input),
                        Err(mpsc::TryRecvError::Empty) => std::task::Poll::Pending,
                        Err(mpsc::TryRecvError::Disconnected) => panic!("input writer closed"),
                    }
                }),
            )
            .await
            .expect("expected input within two virtual seconds");
            task.queued.fetch_sub(input.bytes.len(), Ordering::SeqCst);
            input.done.unwrap().send(Ok(())).unwrap();
            input.bytes
        }

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        let service = Service::new(Arc::clone(&tasks), false);
        runtime.block_on(async {
            tokio::time::pause();
            for delay in [None, Some(1000_u64), Some(0)] {
                lock(task.terminal.as_ref().unwrap()).live.process(
                    b"\x1b[?1l",
                    Instant::now(),
                    None,
                );
                let mut request = serde_json::json!({
                    "action":"poll", "taskId":task.id, "input":"ab",
                    "keys":["Up","Up"], "waitMs":0
                });
                if let Some(delay) = delay {
                    request["keyDelayMs"] = serde_json::json!(delay);
                }
                let mut ctx = test_exec_context(&session);
                let mut poll = std::pin::pin!(service.exec_core(
                    serde_json::from_value(request).unwrap(),
                    ExecPolicy::AGENT,
                    Consumer::Agent,
                    &mut ctx,
                    None,
                ));
                let started = tokio::time::Instant::now();
                let first = next_write(poll.as_mut(), &writes, &task).await;
                assert_eq!(started.elapsed(), Duration::ZERO);
                let (text, up, app_up): (&[u8], &[u8], &[u8]) =
                    if cfg!(all(windows, feature = "legacy-windows")) {
                        let up = &[2, 0x26, 8, 0, 0, 0, 0];
                        (b"\x01\x02\0\0\0ab", up, up)
                    } else {
                        (b"ab", b"\x1b[A", b"\x1bOA")
                    };
                if delay == Some(0) {
                    assert_eq!(first, [text, up, up].concat());
                } else {
                    assert_eq!(first, text);
                    for (change_mode, expected) in [(false, up), (true, app_up)] {
                        let before_key = tokio::time::Instant::now();
                        assert!(
                            poll.as_mut()
                                .poll(&mut Context::from_waker(Waker::noop()))
                                .is_pending()
                        );
                        if change_mode {
                            lock(task.terminal.as_ref().unwrap()).live.process(
                                b"\x1b[?1h",
                                Instant::now(),
                                None,
                            );
                        }
                        assert_eq!(next_write(poll.as_mut(), &writes, &task).await, expected);
                        // Tokio rounds deadlines up to its millisecond timer tick.
                        let expected_ms = u128::from(delay.unwrap_or(150));
                        let elapsed_ms = before_key.elapsed().as_millis();
                        assert!(
                            (expected_ms..=expected_ms + 1).contains(&elapsed_ms),
                            "expected {expected_ms} ms, got {elapsed_ms} ms"
                        );
                    }
                }
                poll.await.unwrap();
                assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
            }
        });
        tasks.shutdown();
    }

    #[test]
    fn delayed_key_failure_reports_confirmed_text_without_counting_wire_overhead() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};
        use std::task::{Context, Waker};

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        let service = Service::new(Arc::clone(&tasks), false);
        runtime.block_on(async {
            tokio::time::pause();
            let mut ctx = test_exec_context(&session);
            let request = serde_json::json!({
                "action":"poll", "taskId":task.id, "input":"中\n",
                "keys":["Enter"], "keyDelayMs":100, "waitMs":0
            });
            let mut poll = std::pin::pin!(service.exec_core(
                serde_json::from_value(request).unwrap(),
                ExecPolicy::PROGRAM,
                Consumer::Program,
                &mut ctx,
                None,
            ));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(poll.as_mut().poll(&mut cx).is_pending());
            let first = writes.try_recv().unwrap();
            assert!(first.bytes.ends_with("中\n".as_bytes()));
            task.queued.fetch_sub(first.bytes.len(), Ordering::SeqCst);
            first.done.unwrap().send(Ok(())).unwrap();
            assert!(poll.as_mut().poll(&mut cx).is_pending());
            lock(&task.input).take();
            let Some(ServiceError::Io(message)) = poll.await.err() else {
                panic!("expected a failed key write");
            };
            assert!(message.contains("stdin is closed"), "{message}");
            assert!(message.contains("Key 1"), "{message}");
            assert!(message.contains("4 input bytes"), "{message}");
            assert!(message.contains("The first 0 keys were sent."), "{message}");
        });
        tasks.shutdown();
    }

    #[test]
    fn cancellation_at_key_deadline_keeps_only_the_confirmed_key_and_its_warning() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};
        use std::future::Future;
        use std::task::{Context, Waker};

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let reader = session.entry(&task).reader(Some("keys")).unwrap();
        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        let service = Service::new(Arc::clone(&tasks), false);
        runtime.block_on(async {
            tokio::time::pause();
            let mut ctx = test_exec_context(&session);
            let cancel = ctx.cancel.clone();
            let request = serde_json::json!({
                "action":"poll", "taskId":reader.handle(&task.id),
                "keys":["Up","Enter"], "keyDelayMs":100, "waitMs":0
            });
            let mut poll = std::pin::pin!(service.exec_core(
                serde_json::from_value(request).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            ));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(poll.as_mut().poll(&mut cx).is_pending());
            let first = writes.try_recv().unwrap();
            task.queued.fetch_sub(first.bytes.len(), Ordering::SeqCst);
            first.done.unwrap().send(Ok(())).unwrap();
            assert!(poll.as_mut().poll(&mut cx).is_pending());
            tokio::time::sleep(Duration::from_millis(101)).await;
            cancel.cancel();
            assert!(matches!(poll.await, Err(ServiceError::Cancelled(reason))
                if reason.contains("The first 1 keys were sent.")));
            assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
            assert!(lock(&task.input_error).is_none());
            let risk = task.pty_input_risk().unwrap();
            assert_eq!(
                reader.read_gate().try_lock().unwrap().pending_pty_risk,
                Some(risk)
            );
        });
        tasks.shutdown();
    }

    #[test]
    fn cancellation_during_screen_baseline_does_not_attach_a_reader() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let service = Service::new(Arc::clone(&tasks), false);
        let memory = BytePool::new(4 << 20);
        let launch = Arc::new(
            session
                .launch
                .for_session()
                .with_memory(Arc::clone(&memory)),
        );
        let mut ctx = test_exec_context(&session);
        ctx.launch = Some(&launch);
        let cancel = ctx.cancel.clone();
        let request = serde_json::from_value(serde_json::json!({
            "action":"poll", "taskId":task.id, "cols":90, "waitMs":0,
            "returnWhen":{"outputContains":["done"], "screenAppears":["ready"]}
        }))
        .unwrap();
        let poll = service.exec_core(request, ExecPolicy::AGENT, Consumer::Agent, &mut ctx, None);
        std::thread::scope(|scope| {
            let terminal = lock(task.terminal.as_ref().unwrap());
            let poll = scope.spawn(|| runtime.block_on(poll).err());
            // wait::mark reserves the output matcher before it locks the terminal.
            let deadline = Instant::now() + Duration::from_secs(5);
            while memory.used() == 0 {
                assert!(
                    Instant::now() < deadline,
                    "poll never reached the screen baseline"
                );
                std::thread::yield_now();
            }
            assert!(task.input_gate.try_lock().is_err());
            cancel.cancel();
            drop(terminal);
            let error = poll.join().unwrap();
            assert!(session.existing(&task).is_none(), "{error:?}");
            assert!(
                matches!(error, Some(ServiceError::Cancelled(_))),
                "{error:?}"
            );
            assert!(task.input_gate.try_lock().is_ok());
            assert_eq!(memory.used(), 0);
        });
        tasks.shutdown();
    }

    #[test]
    fn cancelled_before_enqueue_preserves_pipe_stdin() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let (task, _) = make_synthetic_process_task(&tasks, &session, "cat", None, None, false);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let send =
            |bytes, eof| runtime.block_on(task.send(bytes, eof, &cancel, Default::default()));
        assert!(!send(None, true).unwrap());

        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        assert!(!send(Some(b""), false).unwrap());
        for (bytes, eof) in [(None, true), (Some(b"x".as_slice()), false)] {
            let error = send(bytes, eof).unwrap_err();
            assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
            assert!(matches!(error, TaskError::Cancelled(_)));
            assert!(task.snapshot().stdin_open);
            assert!(lock(&task.input_error).is_none());
            assert_eq!(task.queued.load(Ordering::SeqCst), 0);
        }
        tasks.shutdown();
    }

    #[test]
    fn cancelled_before_enqueue_preserves_pty_input_risk() {
        let (runtime, tasks, _session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        let cancel = CancellationToken::new();
        cancel.cancel();
        let error = runtime
            .block_on(task.send(Some(b"x"), false, &cancel, Default::default()))
            .unwrap_err();
        assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert!(matches!(error, TaskError::Cancelled(_)));
        assert!(lock(&task.input_error).is_none());
        assert_eq!(task.queued.load(Ordering::SeqCst), 0);
        assert_eq!(task.pty_input_risk(), None);
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 0);
        tasks.shutdown();
    }

    #[test]
    fn input_capacity_is_overload_and_uncertain_delivery_is_io() {
        let (runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 12, 3);
        let (sender, receiver) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        task.queued.store(INPUT_QUEUE_LIMIT, Ordering::SeqCst);
        let cancel = CancellationToken::new();
        let refused = runtime
            .block_on(task.send(Some(b"x"), false, &cancel, Default::default()))
            .unwrap_err();
        assert!(matches!(&refused, TaskError::Overload(_)), "{refused}");
        assert_eq!(task.queued.load(Ordering::SeqCst), INPUT_QUEUE_LIMIT);
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        assert!(lock(&task.input_error).is_none());

        task.queued.store(0, Ordering::SeqCst);
        let uncertain = runtime.block_on(async {
            let (result, ()) = tokio::join!(
                biased;
                task.send(Some(b"x"), false, &cancel, Default::default()),
                async {
                    assert_eq!(task.queued.load(Ordering::SeqCst), 1);
                    cancel.cancel();
                }
            );
            result.unwrap_err()
        });
        assert!(matches!(&uncertain, TaskError::Io(_)), "{uncertain}");
        assert!(uncertain.message().contains("INPUT_DELIVERY_UNCONFIRMED"));
        assert_eq!(
            lock(&task.input_error).as_deref(),
            Some(uncertain.message())
        );
        let queued = receiver.try_recv().unwrap();
        assert_eq!(queued.bytes, b"x");
        task.queued.fetch_sub(queued.bytes.len(), Ordering::SeqCst);
        drop(queued);
        tasks.shutdown();
    }

    #[cfg(unix)]
    #[test]
    fn only_attempted_resizes_advance_the_pty_warning_epoch() {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        assert!(task.resize(&tasks, 90, 25).is_err());
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 0);

        let (master, _slave) = crate::platform::unix_pty::open(80, 24).unwrap();
        *lock(&task.pty_control) = Some(process::PtyControl::new(&master).unwrap());
        task.resize(&tasks, 90, 25).unwrap();
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 1);
        task.resize(&tasks, 90, 25).unwrap();
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 1);

        // A regular file makes the native resize fail after Live reflows.
        let file = File::open(&task.log_path).unwrap();
        *lock(&task.pty_control) = Some(process::PtyControl::new(&file).unwrap());
        assert!(task.resize(&tasks, 80, 24).is_err());
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 2);
        assert!(task.resize(&tasks, 80, 24).is_err());
        assert_eq!(task.risk_epoch.load(Ordering::SeqCst), 2);
        tasks.shutdown();
    }

    #[test]
    fn list_reports_only_confirmed_pty_sizes_in_flat_and_folded_rows() {
        use crate::codemode::control::{Outcome, ProgramDelivery};
        use serde_json::json;
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = crate::service::Service::new(Arc::clone(&tasks), false);
        let top = simulated_pty_task(&tasks, 80, 24, false);
        let (parent, _) = make_synthetic_task(&tasks, &session, "parent", None, None, false);
        let child = simulated_pty_task_with_parent(&tasks, 80, 24, false, Some(parent.id.clone()));
        let (_, script, _worker) = crate::codemode::prepare_worker().unwrap();
        for (pending_id, known) in [(1, true), (2, false)] {
            if !known {
                for task in [&top, &child] {
                    let clipped = std::io::Error::other("clipped");
                    task.settle_resize(90, 25, Err(clipped), || unreachable!())
                        .unwrap_err();
                }
            }
            let request = json!({"action":"list","scope":"all"});
            let direct = runtime.block_on(crate::render::exec_agent_json(
                &service,
                request.clone(),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            ));
            let text = &direct.result.content[0].as_text().unwrap().text;
            for task in [&top, &child] {
                let line = text.lines().find(|line| line.contains(&task.id)).unwrap();
                assert_eq!(line.contains(" pty 80x24"), known, "{line}");
                assert_eq!(line.contains(" pty (size unknown)"), !known, "{line}");
            }
            script.test_pending_result(pending_id, 0, 16 << 10);
            let nested = runtime.block_on(crate::codemode::bridge::exec_program(
                &service,
                serde_json::from_value(request).unwrap(),
                test_exec_context(&session),
                ProgramDelivery {
                    script: &script,
                    pending_id,
                    is_control: true,
                },
            ));
            let Outcome::Value(payload) = nested.outcome else {
                panic!("nested list failed");
            };
            let result: serde_json::Value = serde_json::from_str(&payload.value).unwrap();
            let rows = &result["value"]["tasks"];
            for (task, row) in [
                (&top, &rows[1]),
                (&child, &rows[0]["children"]["activeTasks"][0]),
            ] {
                assert_eq!(row["taskId"], task.id, "{result}");
                assert_eq!(row["pty"], true, "{row}");
                assert_eq!(row.get("cols"), known.then_some(&json!(80)), "{row}");
                assert_eq!(row.get("rows"), known.then_some(&json!(24)), "{row}");
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn failed_resize_warns_on_every_transcript_read_without_losing_history() {
        use crate::codemode::control::{Outcome, ProgramDelivery};
        use serde_json::json;
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = crate::service::Service::new(Arc::clone(&tasks), false);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let (_, script, _worker) = crate::codemode::prepare_worker().unwrap();
        let request =
            |reader: &str| json!({"action":"transcript","taskId":format!("{}.{reader}", task.id)});
        for (pending_id, output) in [(1, "healthy"), (2, "history"), (3, "")] {
            if !output.is_empty() {
                lock(task.terminal.as_ref().unwrap()).spool.append(
                    &format!("{output}\n"),
                    &task,
                    &tasks.quota,
                    &*tasks,
                );
            }
            if pending_id == 2 {
                let clipped = std::io::Error::other("clipped");
                task.settle_resize(90, 25, Err(clipped), || unreachable!())
                    .unwrap_err();
            }
            let direct = runtime.block_on(crate::render::exec_agent_json(
                &service,
                request("aaaa"),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            ));
            let text = &direct.result.content[0].as_text().unwrap().text;
            assert_ne!(direct.result.is_error, Some(true), "{text}");
            let expected = if output.is_empty() {
                "(no transcript lines since the last read)"
            } else {
                output
            };
            assert!(text.contains(expected), "{text}");

            script.test_pending_result(pending_id, 0, 16 << 10);
            let nested = runtime.block_on(crate::codemode::bridge::exec_program(
                &service,
                serde_json::from_value(request("bbbb")).unwrap(),
                test_exec_context(&session),
                ProgramDelivery {
                    script: &script,
                    pending_id,
                    is_control: false,
                },
            ));
            let Outcome::Value(payload) = nested.outcome else {
                panic!("nested transcript failed");
            };
            let result: serde_json::Value = serde_json::from_str(&payload.value).unwrap();
            let value = &result["value"];
            assert_eq!(value["output"], output, "{result}");
            assert!(value.get("transcriptError").is_none(), "{value}");
            let failed = pending_id >= 2;
            let backend = process::transcript_warning();
            let warning = "terminal size is unknown after a failed resize, so the transcript may be inaccurate";
            let warnings = value["warnings"].as_array().map_or(&[][..], Vec::as_slice);
            assert_eq!(text.contains(warning), failed, "{text}");
            assert_eq!(warnings.contains(&json!(warning)), failed, "{value}");
            assert_eq!(
                value.get("transcriptIncomplete"),
                (failed || backend.is_some()).then_some(&json!(true)),
                "{value}"
            );
            if let Some(backend) = backend {
                assert!(text.contains(backend), "{text}");
                assert!(
                    warnings
                        .iter()
                        .any(|w| w.as_str().unwrap().contains(backend)),
                    "{value}"
                );
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn program_screen_polls_fail_on_a_known_or_concurrent_resize_error() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = Service::new(Arc::clone(&tasks), false);
        for concurrent in [false, true] {
            for request in [
                serde_json::json!({"screen":true}),
                serde_json::json!({"returnWhen":{"screenContains":["ready"]}}),
            ] {
                let task = simulated_pty_task(&tasks, 80, 24, false);
                let invalidate = || {
                    let clipped = std::io::Error::other("clipped");
                    task.settle_resize(90, 25, Err(clipped), || unreachable!())
                        .unwrap_err();
                };
                if !concurrent {
                    invalidate();
                }
                let mut request = request;
                request["action"] = "poll".into();
                request["taskId"] = task.id.clone().into();
                let mut ctx = test_exec_context(&session);
                let poll = service.exec_core(
                    serde_json::from_value(request).unwrap(),
                    ExecPolicy::PROGRAM,
                    Consumer::Program,
                    &mut ctx,
                    None,
                );
                runtime.block_on(async {
                    tokio::pin!(poll);
                    if concurrent {
                        tokio::select! {
                            biased;
                            _ = &mut poll => panic!("screen poll did not wait"),
                            _ = std::future::ready(()) => {}
                        }
                        assert!(session.existing(&task).is_some());
                        invalidate();
                    }
                    let error = tokio::time::timeout(Duration::from_secs(2), poll)
                        .await
                        .expect("screen poll kept waiting after the size became unknown")
                        .err();
                    assert!(
                        matches!(error, Some(ServiceError::Io(ref reason))
                        if reason.contains("size is unknown")),
                        "{error:?}"
                    );
                    if !concurrent {
                        assert!(session.existing(&task).is_none());
                    }
                });
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn a_known_resize_failure_rejects_screen_polls_before_writing_text() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        let (sender, writes) = mpsc::channel();
        *lock(&task.input) = Some(sender);
        let service = Service::new(Arc::clone(&tasks), false);
        let clipped = std::io::Error::other("clipped");
        assert!(
            task.settle_resize(90, 25, Err(clipped), || unreachable!())
                .is_err()
        );
        for screen in [true, false] {
            let mut request = serde_json::json!({
                "action":"poll", "taskId":task.id, "input":"x", "waitMs":0, "screen":screen
            });
            if !screen {
                request["returnWhen"] = serde_json::json!({"screenContains":["ready"]});
            }
            let mut ctx = test_exec_context(&session);
            let result = runtime.block_on(service.exec_core(
                serde_json::from_value(request).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            ));
            assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
            assert!(
                matches!(result, Err(ServiceError::Io(reason)) if reason.contains("size is unknown"))
            );
        }
        tasks.shutdown();
    }

    #[test]
    fn failed_resize_invalidates_watchers_before_new_output_is_released() {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        for boundary in [Err(std::io::Error::other("clipped")), Ok(1)] {
            let task = finished_pty_task(&tasks, 80, 24);
            let mut watcher = task.activity.subscribe();
            let memory = BytePool::new(4 << 20);
            assert!(task.screen(&memory).is_ok());
            assert!(task.modes().is_ok());
            let assert_unavailable = || {
                assert!(matches!(
                    task.screen(&memory),
                    Err(TaskError::Io(error)) if error.contains("size is unknown")
                ));
                assert!(matches!(
                    task.modes(),
                    Err(error) if error.contains("size is unknown")
                ));
            };
            let log = seed_capture_prefix(&tasks, &task);
            // The second boundary is already behind capture, as in a failed fence.
            assert!(
                task.settle_resize(90, 25, boundary, || panic!("invalid resize applied"))
                    .is_err()
            );
            assert!(watcher.has_changed().unwrap());
            watcher.borrow_and_update();
            assert_unavailable();
            capture_small_tail(&tasks, &task, log);
            assert_eq!(std::fs::read(&task.log_path).unwrap(), b"ok\ntail\nlater\n");
            assert_unavailable();
        }
        tasks.shutdown();
    }

    #[test]
    fn terminal_snapshots_hold_leases_and_refuse_before_changing_transcript() {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 12, 3);
        let (screen_bytes, pending_bytes) = {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            pty.live.process(b"first\r\nsecond", Instant::now(), None);
            (
                pty.live.screen_snapshot_bytes(),
                pty.live.pending_snapshot_bytes(),
            )
        };

        let memory = BytePool::new(screen_bytes);
        let occupied = memory.try_acquire(1).unwrap();
        let TaskError::Overload(refused) = task.screen(&memory).err().unwrap() else {
            panic!("screen snapshot capacity must be Overload");
        };
        assert!(refused.starts_with("Server active memory budget ("));
        assert!(refused.contains(&task.id));
        assert!(refused.contains(&crate::files::path::display_path(&task.log_path)));
        assert!(refused.contains("Do not retry start or resend input"));
        assert!(refused.contains("poll taskId without input"));
        assert_eq!(memory.used(), 1);
        drop(occupied);
        let screen = task.screen(&memory).unwrap();
        assert_eq!(screen.rows, ["first", "second"]);
        assert_eq!(memory.used(), screen_bytes);
        assert!(task.screen(&memory).is_err());
        drop(screen);
        assert_eq!(memory.used(), 0);

        let memory = BytePool::new(pending_bytes);
        let occupied = memory.try_acquire(1).unwrap();
        let state = ReadState::default();
        let before = {
            let pty = lock(task.terminal.as_ref().unwrap());
            (pty.spool.bytes, pty.spool.lines, pty.spool.pending)
        };
        let path = task.transcript_path();
        let file_before = std::fs::read(&path).unwrap();
        let quota_before = tasks.quota.log_bytes.load(Ordering::SeqCst);
        assert!(
            matches!(task.transcript(&tasks, &state, &memory), Err(TaskError::Overload(message)) if message.contains("memory budget"))
        );
        assert_eq!(memory.used(), 1);
        assert_eq!(state.shown, (0, 0));
        {
            let pty = lock(task.terminal.as_ref().unwrap());
            assert_eq!(
                (pty.spool.bytes, pty.spool.lines, pty.spool.pending),
                before
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), file_before);
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), quota_before);

        drop(occupied);
        let transcript = task.transcript(&tasks, &state, &memory).unwrap();
        assert_eq!(transcript.pending, "first\nsecond\n");
        assert_eq!(memory.used(), pending_bytes);
        assert!(task.transcript(&tasks, &state, &memory).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), transcript.pending);
        drop(transcript);
        assert_eq!(memory.used(), 0);
        let next = task.transcript(&tasks, &state, &memory).unwrap();
        assert_eq!(next.pending, "first\nsecond\n");
        drop(next);
        assert_eq!(memory.used(), 0);
        tasks.shutdown();
    }

    #[test]
    fn pty_eviction_under_terminal_lock_does_not_deadlock_and_concurrent_spool_evict_tracks_delete()
    {
        let (_runtime, mut tasks, _session) = fixture(Limits::OFF);
        Arc::get_mut(&mut tasks).unwrap().set_log_limit(64);

        let task = finished_pty_task(&tasks, 80, 24);
        assert!(task.is_finished());
        // Seed initial transcript bytes while under the 64-byte limit.
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(
                pty.spool
                    .write(b"first-line\n", true, &task, &tasks.quota, &*tasks)
            );
        }
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 11);

        // Hold `task.terminal` (exact state of `capture` with open output or `resize`) and write
        // 60 more bytes (11 + 60 > 64), forcing `reserve` -> `evict_log(&task)` on this thread!
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(
                !pty.spool
                    .write(&[b'z'; 60], true, &task, &tasks.quota, &*tasks)
            );
        }
        assert!(task.evicted());
        assert!(lock(&task.transcript_file).is_none());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);

        // Verify concurrent eviction during `Spool::write` closes `transcript_file` and records
        // `pending_deletes` when unlinking fails (R4-7).
        let task2 = finished_pty_task(&tasks, 80, 24);
        let fail_deletes = Arc::new(AtomicBool::new(true));
        let flag = Arc::clone(&fail_deletes);
        tasks.set_remove_hook(Some(Arc::new(move |path| {
            if flag.load(Ordering::SeqCst) {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "locked",
                ))
            } else {
                std::fs::remove_file(path)
            }
        })));
        // Hold `task2.out` on a helper thread that flips `out.evicted = true` right after
        // `Spool::write` finishes writing bytes to disk and waits to call `shared.hold`!
        assert!(tasks.reserve(20));
        {
            let mut fg = lock(&task2.transcript_file);
            fg.as_mut().unwrap().write_all(&[b'a'; 20]).unwrap();
        }
        lock(&task2.out).evicted = true;
        assert!(!tasks.hold(&task2, 20));
        let closed = lock(&task2.transcript_file).take();
        drop(closed);
        tasks.reclaim_file(task2.transcript_path(), 20);
        assert_eq!(
            tasks.quota.log_bytes.load(Ordering::SeqCst),
            20,
            "failed unlink must keep transcript bytes charged"
        );
        fail_deletes.store(false, Ordering::SeqCst);
        tasks.retry_pending_deletes();
        assert!(!task2.transcript_path().exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.set_remove_hook(None);
        tasks.shutdown();
    }

    #[test]
    fn transcript_rechecks_eviction_when_spool_write_races_deferred_delete() {
        // 1. Self-eviction inside `Spool::write -> reserve` while unlink is deferred.
        let (_runtime, mut tasks, _session) = fixture(Limits::OFF);
        Arc::get_mut(&mut tasks).unwrap().set_log_limit(64);
        let task = finished_pty_task(&tasks, 80, 24);
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(
                pty.spool
                    .write(b"first-line\n", true, &task, &tasks.quota, &*tasks)
            );
            pty.live.process(
                b"pending-tail-that-crosses-64-byte-total-log-limit-here",
                Instant::now(),
                None,
            );
        }
        let delayed = delay_log_delete(&tasks);
        let memory = BytePool::new(16 << 20);
        let err = task
            .transcript(&tasks, &ReadState::default(), &memory)
            .err()
            .expect("eviction during spool.write must fail instead of dropping pending lines");
        assert!(
            matches!(err, TaskError::Io(ref msg) if msg == EVICTED_TRANSCRIPT),
            "{err:?}"
        );
        assert!(task.transcript_path().exists());
        delayed.store(false, Ordering::SeqCst);
        tasks.retry_pending_deletes();
        assert!(!task.transcript_path().exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.set_remove_hook(None);
        tasks.shutdown();

        // 2. Concurrent `evict_log` mid-write before `shared.hold` while unlink is deferred.
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 80, 24);
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(
                pty.spool
                    .write(b"saved-line\n", true, &task, &tasks.quota, &*tasks)
            );
            pty.live.process(b"live-screen-tail", Instant::now(), None);
        }
        let delayed = delay_log_delete(&tasks);
        let evicting = Arc::clone(&tasks);
        let target = Arc::clone(&task);
        *lock(&tasks.quota.log_write_hook) = Some(Arc::new(move |file, bytes| {
            file.write_all(bytes)?;
            let prior = {
                let mut out = lock(&target.out);
                out.evicted = true;
                out.transcript
            };
            evicting.reclaim_file(target.transcript_path(), prior);
            Ok(())
        }));
        let err = task
            .transcript(&tasks, &ReadState::default(), &memory)
            .err()
            .expect("concurrent evict_log during spool.write must report EVICTED_TRANSCRIPT");
        assert!(
            matches!(err, TaskError::Io(ref msg) if msg == EVICTED_TRANSCRIPT),
            "{err:?}"
        );
        assert!(task.transcript_path().exists());
        *lock(&tasks.quota.log_write_hook) = None;
        delayed.store(false, Ordering::SeqCst);
        tasks.retry_pending_deletes();
        assert!(!task.transcript_path().exists());
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.set_remove_hook(None);
        tasks.shutdown();
    }

    #[test]
    fn nested_start_cancelled_during_login_probe_never_spawns() {
        use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};
        use std::task::{Context, Waker};

        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = Service::new(Arc::clone(&tasks), false);
        let control = Arc::new(script::ScriptControl::new(std::thread::current()));
        let mut ctx = test_exec_context(&session);
        ctx.cancel = control.cancel_token().child_token();
        ctx.queued_guard = Some(script::QueuedStartGuard::new(&control));
        ctx.on_started = Some(&control);
        session
            .launch
            .cached_bash(|_| Ok(tasks.dir.join("missing-bash")))
            .unwrap();
        let request = serde_json::json!({"action":"start", "command":"true", "pty":true});
        runtime.block_on(async {
            let mut start = std::pin::pin!(service.exec_core(
                serde_json::from_value(request).unwrap(),
                ExecPolicy::PROGRAM,
                Consumer::Program,
                &mut ctx,
                None,
            ));
            // Hold the shared login probe until the blocking worker has taken a task slot.
            session.launch.cached_task_env(false, |_| {
                assert!(
                    start
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
                let deadline = Instant::now() + Duration::from_secs(5);
                while tasks.pending() == 0 {
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
                control.cancel_token().cancel();
                Ok(Vec::new())
            });
            let error = start.await.err();
            assert!(
                matches!(error, Some(ServiceError::Cancelled(_))),
                "{error:?}"
            );
        });
        assert_eq!(control.list_counts(), (0, 1));
        assert!(tasks.idle());
        tasks.shutdown();
    }

    #[test]
    fn failed_pty_spawn_removes_only_the_files_it_created() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        session
            .launch
            .cached_bash(|_| Ok(tasks.dir.join("missing-bash")))
            .unwrap();
        for (existing_transcript, existing_script) in [(false, false), (true, false), (false, true)]
        {
            let id = task_id(&tasks.epoch, tasks.next.load(Ordering::Relaxed));
            let script = tasks.dir.join(format!("{id}.sh"));
            if existing_script {
                std::fs::write(&script, b"keep").unwrap();
            }
            let transcript = tasks.dir.join(format!("{id}.transcript.txt"));
            if existing_transcript {
                std::fs::write(&transcript, b"keep").unwrap();
            }
            let args = StartArgs {
                command: " ".repeat(process::SCRIPT_THRESHOLD_BYTES + 1),
                cwd: tasks.dir.join("missing-cwd"),
                pty: true,
                cols: process::PTY_COLS,
                rows: process::PTY_ROWS,
                login: true,
                keep: false,
                input: None,
                eof: None,
                encoding: None,
                kill_after_ms: Some(1),
                owner: session.label.clone(),
                started_by: None,
                parent_task_id: None,
                queued_guard: None,
                launch: Arc::clone(&session.launch),
                input_owner: Default::default(),
            };
            let Err(error) = tasks.start(args, &session, "test".into()) else {
                panic!("a task started with a missing cwd");
            };
            assert!(tasks.idle());
            assert!(!tasks.dir.join(format!("{id}.log")).try_exists().unwrap());
            if existing_script {
                assert!(
                    error
                        .message()
                        .starts_with("Cannot write the command script"),
                    "{error}"
                );
                assert_eq!(std::fs::read(&script).unwrap(), b"keep");
            } else {
                assert!(
                    error.message().starts_with("Cannot start the command"),
                    "{error}"
                );
                assert!(!script.try_exists().unwrap());
            }
            if existing_transcript {
                assert_eq!(std::fs::read(&transcript).unwrap(), b"keep");
            } else {
                assert!(!transcript.try_exists().unwrap());
            }
        }
        tasks.shutdown();
    }

    #[test]
    fn process_deadline_counts_time_before_arming_but_script_waits_for_publication() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let process = simulated_pty_task(&tasks, 80, 24, false);
        let (script, _) = make_synthetic_task(&tasks, &session, "queued", None, None, false);
        runtime.block_on(async {
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(60)).await;
            tasks.arm_deadline(&process, Some(30_000));
            tasks.arm_deadline(&script, Some(30_000));
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(process.expired.load(Ordering::SeqCst));
            assert!(!script.is_kill_requested());
            tokio::time::sleep(Duration::from_secs(30)).await;
            assert!(script.expired.load(Ordering::SeqCst));
        });
        tasks.shutdown();
    }

    #[test]
    fn eof_only_poll_after_initial_broken_pipe_stays_idempotent_and_huge_deadline_is_safe() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let mut args = script_args(&tasks);
        args.kill_after_ms = Some(u64::MAX);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, args, &session, "r001".into()).unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        assert_eq!(task.snapshot().exit_code, Some(0));

        // Deterministic race: initial input hits BrokenPipe while an empty-bytes eof: true
        // message is already queued behind it in the same writer channel.
        let workers = Workers::new(true).unwrap();
        let (pipe_reader, pipe_writer) = std::io::pipe().unwrap();
        drop(pipe_reader);
        let (input_tx, input_rx) = mpsc::channel();
        let payload = vec![b'x'; 4096];
        task.queued.store(payload.len(), Ordering::SeqCst);
        *lock(&task.input) = Some(input_tx.clone());
        input_tx
            .send(Input {
                bytes: payload,
                eof: false,
                initial: true,
                done: None,
                _input_owner: Default::default(),
            })
            .unwrap();
        let (eof_done_tx, eof_done_rx) = oneshot::channel();
        input_tx
            .send(Input {
                bytes: Vec::new(),
                eof: true,
                initial: false,
                done: Some(eof_done_tx),
                _input_owner: Default::default(),
            })
            .unwrap();
        drop(input_tx);
        let done_sig = WriterDone::new(false);
        workers
            .input
            .unwrap()
            .send(InputWork {
                task: Arc::clone(&task),
                input: Box::new(pipe_writer),
                received: input_rx,
                done_signal: Arc::clone(&done_sig),
            })
            .unwrap();
        let eof_res = runtime.block_on(eof_done_rx).unwrap();
        assert_eq!(
            eof_res,
            Ok(()),
            "idempotent eof close after BrokenPipe failed"
        );
        done_sig.wait_until(Instant::now() + Duration::from_secs(2));
        let snap = task.snapshot();
        assert!(
            snap.input_warning.as_deref().is_some_and(
                |w| w.starts_with("stdin closed after ") && w.ends_with(" of 4096 bytes")
            ),
            "{:?}",
            snap.input_warning
        );
        assert!(snap.input_error.is_none(), "{:?}", snap.input_error);

        tasks.shutdown();
    }

    #[test]
    fn self_evicting_chunk_records_dropped_bytes_last_output_and_reclaims_quota() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let mut args = script_args(&tasks);
        args.code = "text('abc')".into();
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, args, &session, "ev01".into()).unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        while task.is_running() || !task.output_closed() {
            assert!(Instant::now() < deadline, "script capture never closed");
            std::thread::sleep(Duration::from_millis(10));
        }
        let written_before = lock(&task.out).written;
        assert!(written_before >= 3);

        let before = tasks.quota.log_limit - 97;
        tasks.quota.log_bytes.store(before, Ordering::SeqCst);
        let log = File::create(tasks.dir.join("extra.log")).unwrap();
        let (chunks, received) = mpsc::sync_channel(1);
        let arrived = Instant::now() + Duration::from_secs(1);
        chunks.send(Ok((arrived, vec![b'x'; 99]))).unwrap();
        drop(chunks);
        capture(&tasks, &task, received, log, None);
        let out = lock(&task.out);
        assert!(out.evicted);
        assert_eq!((out.written, out.dropped), (written_before, 99));
        assert_eq!(out.last_output, Some(arrived));
        assert_eq!(
            tasks.quota.log_bytes.load(Ordering::SeqCst),
            before - written_before
        );
        drop(out);
        tasks.shutdown();
    }

    #[test]
    fn has_warnings_unlocked_matches_task_warnings_conditions() {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 80, 24);
        // `finished_pty_task` initializes `output_open = true` with `out.closed = false`.
        assert!(task.has_warnings_unlocked());
        lock(&task.end).as_mut().unwrap().output_open = false;
        assert!(!task.has_warnings_unlocked());

        // capture_error
        task.inject_io_errors(Some("read boom"), None);
        assert!(task.has_warnings_unlocked());
        task.inject_io_errors(None, None);
        assert!(!task.has_warnings_unlocked());

        // log_error
        task.inject_io_errors(None, Some("disk full"));
        assert!(task.has_warnings_unlocked());
        task.inject_io_errors(None, None);
        assert!(!task.has_warnings_unlocked());

        // dropped bytes
        lock(&task.out).dropped = 12;
        assert!(task.has_warnings_unlocked());
        lock(&task.out).dropped = 0;
        assert!(!task.has_warnings_unlocked());

        // evicted
        lock(&task.out).evicted = true;
        assert!(task.has_warnings_unlocked());
        lock(&task.out).evicted = false;
        assert!(!task.has_warnings_unlocked());

        // output_open requires !out.closed
        lock(&task.end).as_mut().unwrap().output_open = true;
        lock(&task.out).closed = true;
        assert!(!task.has_warnings_unlocked());
        lock(&task.out).closed = false;
        assert!(task.has_warnings_unlocked());
        lock(&task.end).as_mut().unwrap().output_open = false;
        assert!(!task.has_warnings_unlocked());

        // kill_error only warns while !tree_done
        *lock(&task.kill_error) = Some("kill failed".into());
        assert!(!task.has_warnings_unlocked());
        task.tree_done.send_replace(false);
        assert!(task.has_warnings_unlocked());
        task.tree_done.send_replace(true);
        *lock(&task.kill_error) = None;
        assert!(!task.has_warnings_unlocked());

        // input_warning and input_error
        *lock(&task.input_warning) = Some("canonical".into());
        assert!(task.has_warnings_unlocked());
        *lock(&task.input_warning) = None;
        *lock(&task.input_error) = Some("write failed".into());
        assert!(task.has_warnings_unlocked());
        *lock(&task.input_error) = None;
        assert!(!task.has_warnings_unlocked());

        tasks.shutdown();
    }

    #[test]
    fn background_skips_running_children_of_running_codemode_parent() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let make_running = |parent_task_id: Option<String>| -> Arc<Task> {
            let id = tasks.next_id();
            let log_path = tasks.dir.join(format!("{id}.log"));
            let _log = private_file(&log_path).unwrap();
            let script = Arc::new(super::script::ScriptControl::new(std::thread::current()));
            Arc::new(Task {
                id,
                command: "sleep 30".into(),
                pty: false,
                log_path,
                encoding: None,
                keep: false,
                owner: "test-client".into(),
                session_id: Some(session.id.clone()),
                started_by: None,
                parent_task_id,
                started: Instant::now(),
                root: Root::Script(script),
                tree_done: watch::Sender::new(false),
                tree_ended_at: OnceLock::new(),
                kill_error: Mutex::new(None),
                kill_requested: AtomicBool::new(false),
                expired: AtomicBool::new(false),
                out: Mutex::default(),
                end: Mutex::new(None),
                done: watch::Sender::new(false),
                activity: watch::Sender::new(()),
                input: Mutex::new(None),
                writer_done: WriterDone::new(true),
                input_warning: Mutex::new(None),
                pty_input_risk: Mutex::new(None),
                risk_epoch: AtomicU64::new(0),
                input_error: Mutex::new(None),
                queued: AtomicUsize::new(0),
                input_gate: Arc::default(),
                terminal: None,
                transcript_file: Mutex::new(None),
                size: Mutex::new((0, 0)),
                pty_control: Mutex::new(None),
                size_error: Mutex::new(None),
            })
        };
        let parent = make_running(None);
        let child = make_running(Some(parent.id.clone()));
        {
            let mut registry = lock(&tasks.registry);
            let _ = session.entry(&parent);
            let _ = session.entry(&child);
            registry.tasks.push(Arc::clone(&parent));
            registry.tasks.push(Arc::clone(&child));
        }

        // Polling the running parent must not surface its own running child in background.
        let (notice, claim) = tasks
            .background(&session, &parent.id, 512, &mut |_| Ok(()), &mut |_| {
                Ok(Some(Vec::new()))
            })
            .unwrap();
        drop(claim);
        assert!(
            notice.is_none(),
            "running child leaked into footer: {:?}",
            notice.as_ref().map(|(line, _)| line)
        );

        // Once the parent is killed and finishes, the surviving running child surfaces.
        *lock(&parent.end) = Some(Final {
            exit_code: None,
            killed: true,
            expired: false,
            forced_end: false,
            elapsed: Duration::from_millis(50),
            output_open: false,
            leftovers: Vec::new(),
            kept: false,
        });
        parent.tree_done.send_replace(true);
        let (notice, _claim) = tasks
            .background(&session, &parent.id, 512, &mut |_| Ok(()), &mut |_| {
                Ok(Some(Vec::new()))
            })
            .unwrap();
        let (line, shown) = notice.expect("surviving child should appear after parent ends");
        assert!(line.contains(&child.id), "expected child id in {line}");
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].0.id, child.id);

        tasks.shutdown();
    }

    fn make_synthetic_task(
        tasks: &Tasks,
        session: &Session,
        command: &str,
        parent_task_id: Option<String>,
        end: Option<Final>,
        tree_done: bool,
    ) -> (Arc<Task>, Arc<TaskEntry>) {
        let script = Arc::new(super::script::ScriptControl::new(std::thread::current()));
        make_synthetic_task_with_root(
            tasks,
            session,
            command,
            parent_task_id,
            end,
            tree_done,
            Root::Script(script),
        )
    }

    fn make_synthetic_process_task(
        tasks: &Tasks,
        session: &Session,
        command: &str,
        parent_task_id: Option<String>,
        end: Option<Final>,
        tree_done: bool,
    ) -> (Arc<Task>, Arc<TaskEntry>) {
        make_synthetic_task_with_root(
            tasks,
            session,
            command,
            parent_task_id,
            end,
            tree_done,
            Root::Process(process::Tree::synthetic_for_test()),
        )
    }

    fn make_synthetic_task_with_root(
        tasks: &Tasks,
        session: &Session,
        command: &str,
        parent_task_id: Option<String>,
        end: Option<Final>,
        tree_done: bool,
        root: Root,
    ) -> (Arc<Task>, Arc<TaskEntry>) {
        let id = tasks.next_id();
        let log_path = tasks.dir.join(format!("{id}.log"));
        let _log = private_file(&log_path).unwrap();
        let task = Arc::new(Task {
            id,
            command: command.into(),
            pty: false,
            log_path,
            encoding: None,
            keep: end.as_ref().is_some_and(|final_state| final_state.kept),
            owner: session.label.clone(),
            session_id: Some(session.id.clone()),
            started_by: None,
            parent_task_id,
            started: Instant::now(),
            root,
            tree_done: watch::Sender::new(tree_done),
            tree_ended_at: OnceLock::new(),
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::default(),
            end: Mutex::new(end),
            done: watch::Sender::new(true),
            activity: watch::Sender::new(()),
            input: Mutex::new(None),
            writer_done: WriterDone::new(true),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(0),
            input_gate: Arc::default(),
            terminal: None,
            transcript_file: Mutex::new(None),
            size: Mutex::new((0, 0)),
            pty_control: Mutex::new(None),
            size_error: Mutex::new(None),
        });
        let entry = {
            let mut registry = lock(&tasks.registry);
            let entry = session.entry(&task);
            registry.tasks.push(Arc::clone(&task));
            entry
        };
        (task, entry)
    }

    #[test]
    fn cancelling_a_queued_member_query_keeps_its_snapshot_charged() {
        use crate::service::{core::PreparedSnapshot, schema::Action};
        use std::future::Future;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let tasks = Tasks::new(Limits::OFF).unwrap();
            let memory = BytePool::new(2 << 20);
            let launch = Arc::new(
                LaunchContext::new(std::env::temp_dir(), Vec::new())
                    .with_memory(Arc::clone(&memory)),
            );
            let session = Session::new("test".into(), "test".into(), Arc::clone(&launch));
            let (task, _) = make_synthetic_process_task(
                &tasks,
                &session,
                "held",
                None,
                Some(finished_final(true)),
                false,
            );
            let (started, ready) = oneshot::channel();
            let (release, blocked) = mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = blocked.recv();
            });
            ready.await.unwrap();
            let mut sampling = Box::pin(PreparedSnapshot::new(&task, &launch, Action::Poll));
            std::future::poll_fn(|cx| {
                assert!(sampling.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            let charge = memory.used();
            assert!(charge > 0);
            drop(sampling);
            assert_eq!(memory.used(), charge);
            release.send(()).unwrap();
            blocker.await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), async {
                while memory.used() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            tasks.shutdown();
        });
    }

    #[test]
    fn kill_dispatches_native_cleanup_and_stops_an_idle_script_immediately() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let (native, _) =
            make_synthetic_process_task(&tasks, &session, "native", None, None, false);
        let (script, _) = make_synthetic_task(&tasks, &session, "script", None, None, false);
        runtime.block_on(async {
            let cleanup = native
                .start_kill(true)
                .expect("native cleanup runs on a blocking worker");
            assert!(native.expired.load(Ordering::SeqCst));
            assert!(native.is_kill_requested());
            assert!(script.start_kill(false).is_none());
            assert!(script.script().unwrap().is_stopped());
            cleanup.await.unwrap().unwrap();
        });
        tasks.shutdown();
    }

    #[test]
    fn deadline_during_script_completion_publishes_a_killed_result() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let (task, _) = make_synthetic_task(&tasks, &session, "script", None, None, false);
        let (eof, captured) = mpsc::channel();
        eof.send(()).unwrap();
        std::thread::scope(|scope| {
            // Pause the tree notification just before the script publishes its result.
            let _hold = task.tree_done.borrow();
            scope.spawn(|| tasks.finish_script(&task, Some(0), captured));
            let deadline = Instant::now() + Duration::from_secs(5);
            while task.tree_ended_at.get().is_none() {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            assert!(task.start_kill(true).is_none());
        });
        let snapshot = task.snapshot();
        assert!(snapshot.expired);
        assert_eq!(snapshot.state, "killed");
        assert_eq!(snapshot.exit_code, None);
        tasks.shutdown();
    }

    #[test]
    fn a_kill_waiter_can_leave_while_snapshot_publication_finishes() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let (task, _) = make_synthetic_task(&tasks, &session, "script", None, None, false);
        let control = task.script().unwrap();
        let (inside, entered) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                control
                    .publish_snapshot(&task.kill_requested, move || {
                        inside.send(()).unwrap();
                        wait.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    })
                    .unwrap();
            });
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            runtime.block_on(async {
                let cleanup = task
                    .start_kill(false)
                    .expect("the publishing thread holds the lock");
                drop(cleanup);
                release.send(()).unwrap();
                tokio::time::timeout(Duration::from_secs(5), control.cancel_token().cancelled())
                    .await
                    .unwrap();
                assert!(control.is_stopped());
            });
        });
        tasks.shutdown();
    }

    fn finished_final(kept: bool) -> Final {
        Final {
            exit_code: Some(0),
            killed: false,
            expired: false,
            forced_end: false,
            elapsed: Duration::from_millis(10),
            output_open: false,
            leftovers: Vec::new(),
            kept,
        }
    }

    fn test_exec_context(session: &Arc<Session>) -> crate::service::ExecContext<'_> {
        crate::service::ExecContext {
            session,
            launch: None,
            cancel: CancellationToken::new(),
            progress: None,
            call_id: None,
            parent_task_id: None,
            queued_guard: None,
            on_started: None,
            input_owner: Default::default(),
        }
    }

    #[test]
    fn evicted_parent_promotes_child_and_preserves_parent_task_id_drill_down() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let (parent, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode] parent()",
            None,
            Some(finished_final(false)),
            true,
        );
        let (child, _) = make_synthetic_task(
            &tasks,
            &session,
            "echo orphan-child",
            Some(parent.id.clone()),
            Some(finished_final(false)),
            true,
        );

        // Simulate retire_finished evicting the finished parent while keeping its child.
        lock(&tasks.registry)
            .tasks
            .retain(|task| task.id != parent.id);

        runtime.block_on(async {
            let default_list = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list" }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_ne!(default_list.is_error, Some(true), "{default_list:?}");
            assert!(default_list.structured_content.is_none());
            let text = default_list.content[0].as_text().unwrap().text.as_str();
            assert!(
                text.contains(&format!("via {}", parent.id)) && text.contains(&child.id),
                "expected promoted orphan with via <pid>: {text}"
            );
            assert_eq!(text.lines().count(), 1, "expected 1 listed task:\n{text}");

            let drill = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_ne!(drill.is_error, Some(true), "{drill:?}");
            assert!(drill.structured_content.is_none());
            let drill_text = drill.content[0].as_text().unwrap().text.as_str();
            assert!(
                drill_text.contains(&child.id) && drill_text.lines().count() == 1,
                "expected drilled child in text: {drill_text}"
            );

            let missing = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list", "parentTaskId": "zzzzzzzz-99" }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_eq!(missing.is_error, Some(true), "{missing:?}");
            assert!(missing.structured_content.is_none());
            let missing_text = missing.content[0].as_text().unwrap().text.as_str();
            assert!(
                missing_text.contains("Unknown parentTaskId"),
                "expected Unknown parentTaskId error: {missing_text}"
            );
        });

        tasks.shutdown();
    }

    #[test]
    fn list_bottom_up_trim_and_outbound_rejection_keep_mark_reported_consistent() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let (parent, parent_entry) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode] parent()",
            None,
            Some(finished_final(false)),
            true,
        );
        let (_folded_plain, folded_plain_entry) = make_synthetic_task(
            &tasks,
            &session,
            "echo plain",
            Some(parent.id.clone()),
            Some(finished_final(false)),
            true,
        );
        let (_folded_kept, folded_kept_entry) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            Some(parent.id.clone()),
            Some(finished_final(true)),
            true,
        );
        // Active kept children: started older first so active_bottom sits at the bottom.
        let (active_bottom, active_bottom_entry) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 30 & # bottom-child-padding-0123456789abcdef0123456789abcdef0123456789abcdef",
            Some(parent.id.clone()),
            Some(finished_final(true)),
            false,
        );
        let (active_top, active_top_entry) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 30 & # top-child-padding-0123456789abcdef0123456789",
            Some(parent.id.clone()),
            Some(finished_final(true)),
            false,
        );

        runtime.block_on(async {
            // Outbound frame rejection must leave parent, active children, and folded children unreported.
            let small_frame = Arc::new(session.launch.for_session().with_outbound_limit(512));
            let mut refused_ctx = test_exec_context(&session);
            refused_ctx.launch = Some(&small_frame);
            let refused = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list" }),
                refused_ctx,
                crate::render::types::AgentDelivery::default(),
            )
            .await;
            assert!(refused.overload, "{:?}", refused.result);
            assert!(refused.result.structured_content.is_none());
            assert!(
                refused.result.content[0]
                    .as_text()
                    .unwrap()
                    .text
                    .contains("frame limit")
            );
            assert!(!parent_entry.is_reported());
            assert!(!active_top_entry.is_reported());
            assert!(!active_bottom_entry.is_reported());
            assert!(!folded_plain_entry.is_reported());
            assert!(!folded_kept_entry.is_reported());
            assert!(!folded_kept_entry.tree_end_reported());
            drop(refused);

            // Budget sized so parent + active_top fit while active_bottom is trimmed from the bottom.
            let trimmed = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list", "maxBytes": 230 }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_ne!(trimmed.is_error, Some(true), "{trimmed:?}");
            assert!(trimmed.structured_content.is_none());
            let text = trimmed.content[0].as_text().unwrap().text.as_str();
            assert!(text.contains(&parent.id), "missing parent in:\n{text}");
            assert!(
                text.contains(&active_top.id),
                "missing surviving top active child in:\n{text}"
            );
            assert!(
                !text.contains(&active_bottom.id),
                "bottom active child should have been trimmed:\n{text}"
            );

            assert!(parent_entry.is_reported());
            assert!(active_top_entry.is_reported());
            assert!(
                !active_bottom_entry.is_reported(),
                "trimmed bottom active child must remain unreported"
            );
            assert!(folded_plain_entry.is_reported());
            assert!(!folded_plain_entry.tree_end_reported());
            assert!(folded_kept_entry.is_reported());
            assert!(folded_kept_entry.tree_end_reported());
        });

        tasks.shutdown();
    }

    #[test]
    fn cross_session_parent_task_id_respects_scope_without_creating_session_entries() {
        let (runtime, tasks, session_a) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let session_b = Session::new(
            "session-b".into(),
            "session-b".into(),
            Arc::clone(&session_a.launch),
        );

        let (parent, _) = make_synthetic_task(
            &tasks,
            &session_a,
            "[codemode] parent()",
            None,
            Some(finished_final(false)),
            true,
        );
        let (child_a, child_a_entry) = make_synthetic_task(
            &tasks,
            &session_a,
            "echo from-a",
            Some(parent.id.clone()),
            Some(finished_final(false)),
            true,
        );
        let (child_b, child_b_entry) = make_synthetic_task(
            &tasks,
            &session_b,
            "echo from-b",
            Some(parent.id.clone()),
            Some(finished_final(false)),
            true,
        );
        assert!(session_b.existing(&parent).is_none());
        assert!(session_b.existing(&child_a).is_none());

        runtime.block_on(async {
            // Default scope with parentTaskId is "all": Session B sees Session A's child without
            // creating session entries in Session B for cross-session tasks.
            let all_view = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
                test_exec_context(&session_b),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_ne!(all_view.is_error, Some(true), "{all_view:?}");
            assert!(all_view.structured_content.is_none());
            let all_text = all_view.content[0].as_text().unwrap().text.as_str();
            assert_eq!(all_text.lines().count(), 2, "{all_text}");
            assert!(all_text.contains(&child_a.id), "{all_text}");
            assert!(all_text.contains(&child_b.id), "{all_text}");
            assert!(session_b.existing(&parent).is_none());
            assert!(session_b.existing(&child_a).is_none());
            assert!(!child_a_entry.is_reported());
            assert!(child_b_entry.is_reported());

            // Explicit scope: "session" restricts to Session B's own children.
            let session_view = crate::render::exec_agent_json(
                &service,
                serde_json::json!({
                    "action": "list",
                    "parentTaskId": parent.id,
                    "scope": "session"
                }),
                test_exec_context(&session_b),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            assert_ne!(session_view.is_error, Some(true), "{session_view:?}");
            assert!(session_view.structured_content.is_none());
            let session_text = session_view.content[0].as_text().unwrap().text.as_str();
            assert_eq!(session_text.lines().count(), 1, "{session_text}");
            assert!(session_text.contains(&child_b.id), "{session_text}");
            assert!(!session_text.contains(&child_a.id), "{session_text}");
            assert!(session_b.existing(&parent).is_none());
            assert!(session_b.existing(&child_a).is_none());
        });

        tasks.shutdown();
    }

    #[test]
    fn list_single_block_narrow_budget_tiers_and_ack_conservation() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let make_held_snapshot = |task: &Task, members: Option<Vec<Member>>| {
            let mut snap = task.notice_snapshot();
            crate::tasks::state::set_held(&mut snap, members);
            snap
        };

        // 1. 12 processes + maxBytes: 100 -> Tier 4 (`keeps <min-pid-name> +11` + ` … [cut]`),
        // records keeps_reported, and out-of-order members render identically.
        let members_ordered: Vec<Member> = (101..=112)
            .map(|pid| Member {
                pid,
                name: format!("worker-{pid}"),
            })
            .collect();
        let mut members_shuffled = members_ordered.clone();
        members_shuffled.reverse();
        let expected_pids: Vec<u32> = (101..=112).collect();

        let (task_a, entry_a) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 300 & # padding-for-narrow-budget-test",
            None,
            Some(finished_final(true)),
            false,
        );
        let snap_a = make_held_snapshot(&task_a, Some(members_ordered.clone()));
        let text_a = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_a),
                snapshot: snap_a,
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            100,
            test_exec_context(&session),
        );
        assert!(
            text_a.len() <= 100,
            "over budget ({}): {text_a}",
            text_a.len()
        );
        assert!(
            text_a.contains(" · keeps worker-101 +11"),
            "expected Tier 4 brief: {text_a}"
        );
        assert!(text_a.ends_with(" … [cut]"), "missing cut marker: {text_a}");
        assert!(entry_a.is_reported());
        assert!(entry_a.keeps_reported_eq(&expected_pids));

        // Out-of-order input yields the exact same text when normalized via set_held.
        let snap_shuffled = make_held_snapshot(&task_a, Some(members_shuffled));
        let text_shuffled = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_a),
                snapshot: snap_shuffled,
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            100,
            test_exec_context(&session),
        );
        assert_eq!(text_a, text_shuffled);

        // Boundary A: candidate_full.len() <= budget after replacing tree_full with tree_brief
        // must still append ` … [cut]` and fit within budget.
        let (task_short_cmd, entry_short_cmd) = make_synthetic_task(
            &tasks,
            &session,
            "a",
            None,
            Some(finished_final(true)),
            false,
        );
        let snap_short = make_held_snapshot(&task_short_cmd, Some(members_ordered.clone()));
        let full_short = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_short_cmd),
                snapshot: snap_short.clone(),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            4096,
            test_exec_context(&session),
        );
        // Pick budget smaller than `head + tree_full + 10` (so Tiers 1-3 fail) yet large enough
        // that `candidate_full(tree_brief).len() + 10 <= budget`.
        let budget_tier4_short = 90;
        assert!(budget_tier4_short < full_short.len(), "{full_short}");
        let text_boundary_a = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_short_cmd),
                snapshot: snap_short,
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            budget_tier4_short,
            test_exec_context(&session),
        );
        assert!(
            text_boundary_a.len() <= budget_tier4_short,
            "{text_boundary_a}"
        );
        assert!(
            text_boundary_a.contains(" · keeps worker-101 +11"),
            "{text_boundary_a}"
        );
        assert!(
            text_boundary_a.ends_with(" … [cut]"),
            "candidate_full <= budget must still carry cut marker: {text_boundary_a}"
        );
        assert!(entry_short_cmd.keeps_reported_eq(&expected_pids));

        // Boundary B: core.len() == budget - 10 exact boundary keeps all of core intact.
        let exact_core = format!("{} [exited 0] · keeps worker-101 +11", task_a.id);
        let exact_budget = exact_core.len() + " … [cut]".len();
        let text_boundary_b = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_a),
                snapshot: make_held_snapshot(&task_a, Some(members_ordered)),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            exact_budget,
            test_exec_context(&session),
        );
        assert_eq!(text_boundary_b, format!("{exact_core} … [cut]"));

        // 2. Long multibyte process name triggers Tier 5 (`keeps 12 processes` + ` … [cut]`)
        // without consuming keeps_reported.
        let mut mb_members: Vec<Member> = (201..=212)
            .map(|pid| Member {
                pid,
                name: format!("p{pid}"),
            })
            .collect();
        mb_members[0].name = "长进程名".repeat(8); // 96 UTF-8 bytes
        let mb_pids: Vec<u32> = (201..=212).collect();
        let (task_mb, entry_mb) = make_synthetic_task(
            &tasks,
            &session,
            "keeps sleep (999) # command text containing keeps must not false-ack",
            None,
            Some(finished_final(true)),
            false,
        );
        let text_mb = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_mb),
                snapshot: make_held_snapshot(&task_mb, Some(mb_members)),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            100,
            test_exec_context(&session),
        );
        assert!(text_mb.len() <= 100, "{text_mb}");
        assert!(
            text_mb.contains(" · keeps 12 processes"),
            "expected Tier 5 count marker: {text_mb}"
        );
        assert!(text_mb.ends_with(" … [cut]"), "{text_mb}");
        assert!(entry_mb.is_reported());
        assert!(
            !entry_mb.keeps_reported_eq(&mb_pids),
            "Tier 5 count-only cut must not consume keeps_reported"
        );

        // 3. !held_known and empty held set under narrow budget never produce `keeps 0 processes`,
        // and command text containing "keeps " never triggers false keeps_reported.
        let (task_unconf, entry_unconf) = make_synthetic_task(
            &tasks,
            &session,
            "echo keeps fake-process (1) and more padding to force narrow cut 0123456789abcdef",
            None,
            Some(finished_final(true)),
            false,
        );
        let text_unconf = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_unconf),
                snapshot: make_held_snapshot(&task_unconf, None),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            100,
            test_exec_context(&session),
        );
        assert!(text_unconf.len() <= 100, "{text_unconf}");
        assert!(!text_unconf.contains("keeps 0 processes"), "{text_unconf}");
        assert!(
            text_unconf.contains(" · keeps processes (unconfirmed)"),
            "{text_unconf}"
        );
        assert!(text_unconf.ends_with(" … [cut]"), "{text_unconf}");
        assert!(entry_unconf.is_reported());
        assert!(
            !entry_unconf.keeps_reported_eq(&[]),
            "!held_known must not record keeps_reported even when command contains 'keeps '"
        );

        let (task_empty, _entry_empty) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 30 & # long command padding to force truncation in narrow budget 0123456789abcdef",
            None,
            Some(finished_final(true)),
            false,
        );
        let text_empty = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_empty),
                snapshot: make_held_snapshot(&task_empty, Some(Vec::new())),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            50,
            test_exec_context(&session),
        );
        assert!(text_empty.len() <= 50, "{text_empty}");
        assert!(!text_empty.contains("keeps 0 processes"), "{text_empty}");

        // 4. Codemode parent with long summary under narrow budget triggers Tier 2:
        // confirms parent root while leaving folded children unreported.
        let (cm_parent, cm_parent_entry) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode] long_orchestrator_padding_0123456789abcdef",
            None,
            Some(finished_final(false)),
            true,
        );
        let (cm_child_plain, cm_child_plain_entry) = make_synthetic_task(
            &tasks,
            &session,
            "echo done",
            Some(cm_parent.id.clone()),
            Some(finished_final(false)),
            true,
        );
        let (cm_child_kept, cm_child_kept_entry) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            Some(cm_parent.id.clone()),
            Some(finished_final(true)),
            true,
        );
        let parent_snap = cm_parent.notice_snapshot();
        let summary = ChildSummary {
            total: 4,
            done: 2,
            failed: 1,
            warned: 1,
            tree_ended: 1,
            active: 0,
            queued: 0,
            cancelled: 1,
            active_tasks: Vec::new(),
            folded_finished: vec![
                (Arc::clone(&cm_child_plain), false),
                (Arc::clone(&cm_child_kept), true),
            ],
        };
        // head + elapsed (~30 bytes) + 10 <= budget (48) < head + elapsed + summary (~95 bytes) + 10.
        let text_cm = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&cm_parent),
                snapshot: parent_snap,
                parent_task_id: None,
                children: Some(summary),
                repl_session: None,
            }],
            48,
            test_exec_context(&session),
        );
        let cm_first = text_cm.lines().next().unwrap_or("");
        assert!(cm_first.len() <= 48, "{text_cm}");
        assert!(cm_first.ends_with(" … [cut]"), "{text_cm}");
        assert!(cm_parent_entry.is_reported());
        assert!(
            !cm_child_plain_entry.is_reported(),
            "Tier 2 dropped summary so folded plain child must remain unreported"
        );
        assert!(
            !cm_child_kept_entry.is_reported() && !cm_child_kept_entry.tree_end_reported(),
            "Tier 2 dropped summary so folded kept child must remain unreported"
        );

        // 5. Control characters, newlines, and empty process names sanitize to single line + `pid <N>`.
        let (task_ctrl, _entry_ctrl) = make_synthetic_task(
            &tasks,
            &session,
            "echo ok\nline2\x07",
            None,
            Some(finished_final(true)),
            false,
        );
        let ctrl_members = vec![
            Member {
                pid: 301,
                name: "bad\n\t\x07name".into(),
            },
            Member {
                pid: 302,
                name: String::new(),
            },
            Member {
                pid: 303,
                name: " \r\n ".into(),
            },
        ];
        let text_ctrl = crate::render::render_list_items_for_test(
            &service,
            vec![ListedTask {
                task: Arc::clone(&task_ctrl),
                snapshot: make_held_snapshot(&task_ctrl, Some(ctrl_members)),
                parent_task_id: None,
                children: None,
                repl_session: None,
            }],
            4096,
            test_exec_context(&session),
        );
        assert_eq!(
            text_ctrl.lines().count(),
            1,
            "must stay single line: {text_ctrl:?}"
        );
        assert!(
            !text_ctrl.chars().any(char::is_control),
            "control chars leaked: {text_ctrl:?}"
        );
        assert!(
            text_ctrl.contains("keeps bad name (301), pid 302, pid 303"),
            "{text_ctrl}"
        );

        tasks.shutdown();
    }

    #[test]
    fn list_folded_child_summary_shows_kept_ended_and_parent_drilldown() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let (parent, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode] parent()",
            None,
            Some(finished_final(false)),
            true,
        );
        let (_plain, _) = make_synthetic_task(
            &tasks,
            &session,
            "echo plain",
            Some(parent.id.clone()),
            Some(finished_final(false)),
            true,
        );
        let (kept_ended, _) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            Some(parent.id.clone()),
            Some(finished_final(true)),
            true,
        );

        runtime.block_on(async {
            let list = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list" }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            let text = list.content[0].as_text().unwrap().text.as_str();
            assert!(
                text.contains("2 tasks (2 done, 1 kept ended)"),
                "expected folded kept ended summary: {text}"
            );

            let drill = crate::render::exec_agent_json(
                &service,
                serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
                test_exec_context(&session),
                crate::render::types::AgentDelivery::default(),
            )
            .await
            .result;
            let drill_text = drill.content[0].as_text().unwrap().text.as_str();
            assert!(
                drill_text.contains(&format!(
                    "{} [exited 0] · kept processes ended",
                    kept_ended.id
                )),
                "expected kept processes ended in drilldown: {drill_text}"
            );
        });

        tasks.shutdown();
    }

    #[test]
    fn footer_races_overflow_counts_and_ordered_exited_events() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let bus = Arc::clone(tasks.event_bus());

        // 1. Batch root exit with kept processes counts overflow under `keeping processes`.
        let mut batch_tasks = Vec::new();
        for _ in 0..5 {
            batch_tasks.push(make_synthetic_task(
                &tasks,
                &session,
                "sleep 30 &",
                None,
                Some(finished_final(true)),
                false,
            ));
        }
        let (notice, claim) = tasks
            .background(&session, "", 512, &mut |_| Ok(()), &mut |_| {
                Ok(Some(vec![Member {
                    pid: 555,
                    name: "sleep".into(),
                }]))
            })
            .unwrap();
        drop(claim);
        let (line, _) = notice.expect("expected batch keeping overflow footer");
        assert!(
            line.contains("2 more; 5 keeping processes; use list."),
            "expected keeping processes overflow count: {line}"
        );
        assert!(
            !line.contains("finished"),
            "must not count kept roots as finished: {line}"
        );
        // Mark batch tasks finished so subsequent checks start clean.
        for (task, entry) in &batch_tasks {
            task.tree_done.send_replace(true);
            entry.mark_finished_reported(true);
        }

        // A tree that ends during membership sampling is reported as ended.
        let (race_snap_task, race_snap_entry) = make_synthetic_process_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            None,
            Some(Final {
                output_open: true,
                ..finished_final(true)
            }),
            false,
        );
        let mut race_sampled = false;
        let mut raced = race_snap_task.snapshot_reserved(&mut |_| Ok(())).unwrap();
        assert!(raced.kept && raced.output_open);
        race_snap_task
            .sample_members(&mut raced, &mut |_| Ok(()), &mut |_| {
                race_sampled = true;
                {
                    let mut out = lock(&race_snap_task.out);
                    out.log_error = Some("log write failed".into());
                    out.dropped = 17;
                    out.capture_error = Some("capture failed".into());
                    out.closed = true;
                }
                race_snap_task.tree_done.send_replace(true);
                Ok(None)
            })
            .unwrap();
        assert!(race_sampled);
        assert!(!raced.kept && raced.tree_ended && raced.held_known && raced.held.is_empty());
        assert!(raced.kill_error.is_none());
        assert!(!raced.output_open);
        assert_eq!(raced.capture_error.as_deref(), Some("capture failed"));
        assert_eq!(raced.log_error.as_deref(), Some("log write failed"));
        assert_eq!(raced.dropped, 17);
        race_snap_entry.mark_reported(&raced);

        // 3. Prior Some([]) in keeps_reported must not suppress !held_known in Notice::Keeps,
        // and held_brief formats unconfirmed states with and without kill_error.
        let (unconf_task, unconf_entry) = make_synthetic_process_task(
            &tasks,
            &session,
            "sleep 30 &",
            None,
            Some(finished_final(true)),
            false,
        );
        let mut empty_known = unconf_task.notice_snapshot();
        crate::tasks::state::set_held(&mut empty_known, Some(Vec::new()));
        unconf_entry.mark_root_reported(&empty_known);
        unconf_entry.mark_keeps_reported(&empty_known);
        assert!(unconf_entry.keeps_reported_eq(&[]));
        let mut unconfirmed = unconf_task.notice_snapshot();
        crate::tasks::state::set_held(&mut unconfirmed, None);
        assert!(!unconfirmed.held_known);
        assert_eq!(held_brief(&unconfirmed), "processes (unconfirmed)");
        unconfirmed.kill_error = Some("EPERM".into());
        assert_eq!(
            held_brief(&unconfirmed),
            "processes (unconfirmed, kill failed)"
        );
        let (notice, claim) = tasks
            .background(&session, "", 512, &mut |_| Ok(()), &mut |_| Ok(None))
            .unwrap();
        drop(claim);
        let (line, _) = notice.expect("expected unconfirmed keeps footer");
        assert!(
            line.contains(&format!("{} keeps processes (unconfirmed)", unconf_task.id)),
            "{line}"
        );
        unconf_task.tree_done.send_replace(true);
        unconf_entry.mark_finished_reported(true);

        // 4. Notice::Root and Notice::Keeps tree_done transitions during sampling emit
        // `kept processes ended`, never `keeps`.
        let (ended_root, ended_root_entry) = make_synthetic_process_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            None,
            Some(finished_final(true)),
            false,
        );
        let (notice, claim) = tasks
            .background(&session, "", 512, &mut |_| Ok(()), &mut |_| {
                ended_root.tree_done.send_replace(true);
                Ok(Some(Vec::new()))
            })
            .unwrap();
        drop(claim);
        let (line, shown) = notice.expect("expected ended root footer");
        assert!(!line.contains("keeps"), "{line}");
        assert!(
            line.contains(&format!(
                "{} exited 0 and its kept processes ended",
                ended_root.id
            )),
            "{line}"
        );
        ended_root_entry.mark_reported(&shown[0].1);

        let (ended_keeps, ended_keeps_entry) = make_synthetic_process_task(
            &tasks,
            &session,
            "sleep 0.1 &",
            None,
            Some(finished_final(true)),
            false,
        );
        let root_snap = ended_keeps.notice_snapshot();
        ended_keeps_entry.mark_root_reported(&root_snap);
        let (notice, claim) = tasks
            .background(&session, "", 512, &mut |_| Ok(()), &mut |_| {
                ended_keeps.tree_done.send_replace(true);
                Ok(Some(Vec::new()))
            })
            .unwrap();
        drop(claim);
        let (line, shown) = notice.expect("expected ended keeps footer");
        assert!(!line.contains("keeps"), "{line}");
        assert!(
            line.contains(&format!("{} kept processes ended", ended_keeps.id)),
            "{line}"
        );
        ended_keeps_entry.mark_reported(&shown[0].1);

        // 5. EventBus ordering: killed-running emits treeEnded: false; kept-then-ended emits
        // [treeEnded: false, treeEnded: true]; tree already ended at root publish emits single
        // merged treeEnded: true.
        let mut cursor = bus
            .poll(
                crate::events::PollRequest {
                    name: "task.exited".into(),
                    cursor: None,
                    arguments: None,
                    max_events: None,
                    max_age_ms: None,
                },
                None,
            )
            .unwrap()
            .value
            .cursor;
        let poll_all = |cursor: &mut String| {
            let page = bus
                .poll(
                    crate::events::PollRequest {
                        name: "task.exited".into(),
                        cursor: Some(cursor.clone()),
                        arguments: None,
                        max_events: None,
                        max_age_ms: None,
                    },
                    None,
                )
                .unwrap()
                .value;
            *cursor = page.cursor;
            page.events
                .into_iter()
                .map(|event| event.data)
                .collect::<Vec<_>>()
        };

        let (killed_running, _) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 30",
            None,
            Some(Final {
                exit_code: None,
                killed: true,
                expired: false,
                forced_end: false,
                elapsed: Duration::from_millis(20),
                output_open: false,
                leftovers: Vec::new(),
                kept: false,
            }),
            true,
        );
        tasks.emit_task_exited(&killed_running);
        let events = poll_all(&mut cursor);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["taskId"], killed_running.id);
        assert_eq!(events[0]["treeEnded"], false);

        let (kept_then_ended, _) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 30 &",
            None,
            Some(Final {
                exit_code: Some(0),
                killed: false,
                expired: false,
                forced_end: false,
                elapsed: Duration::from_millis(20),
                output_open: false,
                leftovers: vec![Member {
                    pid: 900,
                    name: "sleep".into(),
                }],
                kept: true,
            }),
            false,
        );
        tasks.emit_task_exited(&kept_then_ended);
        kept_then_ended.tree_done.send_replace(true);
        tasks.emit_task_exited(&kept_then_ended);
        let events = poll_all(&mut cursor);
        assert_eq!(events.len(), 2, "{events:?}");
        assert_eq!(events[0]["taskId"], kept_then_ended.id);
        assert_eq!(events[0]["treeEnded"], false);
        assert_eq!(events[0]["keptProcesses"], 1);
        assert_eq!(events[1]["taskId"], kept_then_ended.id);
        assert_eq!(events[1]["treeEnded"], true);
        assert_eq!(events[1]["keptProcesses"], 0);

        let (merged_ended, _) = make_synthetic_task(
            &tasks,
            &session,
            "sleep 0.01 &",
            None,
            Some(finished_final(true)),
            true,
        );
        tasks.emit_task_exited(&merged_ended);
        let events = poll_all(&mut cursor);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0]["taskId"], merged_ended.id);
        assert_eq!(events[0]["treeEnded"], true);
        assert_eq!(events[0]["keptProcesses"], 0);

        tasks.shutdown();
    }

    #[test]
    fn outside_claim_rolls_back_when_first_render_exhausts_byte_pool() {
        let (runtime, tasks, session_a) = fixture(Limits::OFF);
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let (_outside_running, _) =
            make_synthetic_process_task(&tasks, &session_a, "sleep 30", None, None, false);

        let session_b = Session::new(
            "outside-budget".into(),
            "outside-budget".into(),
            Arc::clone(&session_a.launch),
        );
        let (own_task, own_entry) = make_synthetic_process_task(
            &tasks,
            &session_b,
            "printf ok",
            None,
            Some(finished_final(false)),
            true,
        );
        let reader = own_entry.start_reader("0001".into());
        let handle = reader.handle(&own_task.id);

        // Direct background reservation failure drops OutsideClaim without consuming it.
        let tiny_pool = BytePool::new(64);
        let mut tiny_lease = crate::lease::Lease::empty(&tiny_pool);
        let direct_err = tasks.background(
            &session_b,
            &own_task.id,
            512,
            &mut |bytes| {
                if tiny_lease.try_grow(tiny_lease.bytes().saturating_add(bytes)) {
                    Ok(())
                } else {
                    Err("budget full".into())
                }
            },
            &mut |_| Ok(Some(Vec::new())),
        );
        assert!(direct_err.is_err());
        drop(tiny_lease);
        assert_eq!(tiny_pool.used(), 0);
        assert!(session_b.claim_outside().is_claimed());

        runtime.block_on(async {
            // Exercise BytePool exhaustion across early workspace and final frame retention caps.
            for cap in [128usize, 1024, 2048, 3072] {
                let tight_pool = BytePool::new(cap);
                let tight_launch = Arc::new(
                    session_b
                        .launch
                        .for_session()
                        .with_memory(Arc::clone(&tight_pool)),
                );
                let mut ctx = test_exec_context(&session_b);
                ctx.launch = Some(&tight_launch);
                let refused = crate::render::exec_agent_json(
                    &service,
                        serde_json::json!({ "action": "poll", "taskId": handle, "waitMs": 0 }),
                        ctx,
                        crate::render::types::AgentDelivery::default(),
                    )
                    .await;
                assert!(
                    refused.overload,
                    "cap {cap} should fail with overload: {:?}",
                    refused.result
                );
                drop(refused);
                assert_eq!(tight_pool.used(), 0);
                assert!(
                    session_b.claim_outside().is_claimed(),
                    "OutsideClaim must stay unconsumed after BytePool failure at cap {cap}"
                );
            }

            let delivered = crate::render::exec_agent_json(
                    &service,
                    serde_json::json!({ "action": "poll", "taskId": handle, "waitMs": 0 }),
                    test_exec_context(&session_b),
                    crate::render::types::AgentDelivery::default(),
                )
                .await
                .result;
            assert_ne!(delivered.is_error, Some(true), "{delivered:?}");
            let first_text = delivered.content[0].as_text().unwrap().text.as_str();
            assert!(
                first_text.contains(
                    r#"(Background: 1 task running outside this session; use list with scope "all".)"#
                ),
                "first successful render must still deliver outside notice: {first_text}"
            );

            let second = crate::render::exec_agent_json(
                    &service,
                    serde_json::json!({ "action": "poll", "taskId": handle, "waitMs": 0 }),
                    test_exec_context(&session_b),
                    crate::render::types::AgentDelivery::default(),
                )
                .await
                .result;
            let second_text = second.content[0].as_text().unwrap().text.as_str();
            assert!(
                !second_text.contains("outside this session"),
                "{second_text}"
            );
        });

        tasks.shutdown();
    }

    #[test]
    fn concurrent_list_snapshots_keep_parent_child_folding_consistent() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let (parent, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode] concurrent()",
            None,
            None,
            false,
        );
        let done_mutating = AtomicBool::new(false);

        let verify_default = |res: &ListedResult| {
            for item in &res.items {
                assert_ne!(
                    item.parent_task_id.as_deref(),
                    Some(parent.id.as_str()),
                    "child promoted as orphan while parent is present"
                );
            }
            let parent_item = res
                .items
                .iter()
                .find(|item| item.task.id == parent.id)
                .expect("parent must appear in unfiltered view");
            if let Some(children) = &parent_item.children {
                let finished = children.done + children.failed;
                assert_eq!(children.total, children.active + finished);
                assert_eq!(children.folded_finished.len(), finished);
                assert_eq!(
                    children.active_tasks.len(),
                    children.active.min(MAX_INLINE_ACTIVE)
                );
                assert!(children.warned <= finished);
                assert!(children.tree_ended <= finished);
                let finished_ids: HashSet<&str> = children
                    .folded_finished
                    .iter()
                    .map(|(t, _)| t.id.as_str())
                    .collect();
                for (child, snap) in &children.active_tasks {
                    assert!(
                        snap.state == "running" || snap.kept,
                        "inactive child in active_tasks: {}",
                        snap.state
                    );
                    assert!(!finished_ids.contains(child.id.as_str()));
                }
            }
        };

        std::thread::scope(|scope| {
            let writer_tasks = &tasks;
            let writer_session = &session;
            let parent_ref = &parent;
            let done_flag = &done_mutating;
            scope.spawn(move || {
                let mut spawned: Vec<Arc<Task>> = Vec::new();
                for idx in 0..32usize {
                    let (child, _) = make_synthetic_process_task(
                        writer_tasks,
                        writer_session,
                        &format!("step-{idx}"),
                        Some(parent_ref.id.clone()),
                        None,
                        false,
                    );
                    spawned.push(child);
                    if idx >= 2 {
                        let prev = &spawned[idx - 2];
                        let kept = idx % 3 == 0;
                        let exit_code = if idx % 5 == 0 { Some(1) } else { Some(0) };
                        {
                            let _reg = lock(&writer_tasks.registry);
                            *lock(&prev.end) = Some(Final {
                                exit_code,
                                killed: false,
                                expired: false,
                                forced_end: false,
                                elapsed: Duration::from_millis(5),
                                output_open: false,
                                leftovers: Vec::new(),
                                kept,
                            });
                            if !kept {
                                prev.tree_done.send_replace(true);
                            }
                        }
                    }
                    if idx >= 5 && (idx - 5) % 3 == 0 {
                        let kept_child = &spawned[idx - 5];
                        let _reg = lock(&writer_tasks.registry);
                        let _ = kept_child.tree_ended_at.set(Instant::now());
                        kept_child.tree_done.send_replace(true);
                    }
                    std::thread::yield_now();
                }
                {
                    let _reg = lock(&writer_tasks.registry);
                    *lock(&parent_ref.end) = Some(finished_final(false));
                    parent_ref.tree_done.send_replace(true);
                }
                done_flag.store(true, Ordering::Release);
            });

            for reader_idx in 0..3usize {
                let reader_tasks = &tasks;
                let reader_session = &session;
                let parent_id = parent.id.as_str();
                let done_flag = &done_mutating;
                scope.spawn(move || {
                    let mut checks = 0usize;
                    loop {
                        let finished = done_flag.load(Ordering::Acquire);
                        let all_scope = reader_idx % 2 == 0;
                        let listed = reader_tasks
                            .listed(
                                reader_session,
                                ListQuery {
                                    all_scope,
                                    active_filter: None,
                                    parent_task_id: None,
                                    limit: 50,
                                },
                                &mut |_| Ok(()),
                                &mut |_| Ok(Some(Vec::new())),
                            )
                            .unwrap()
                            .unwrap();
                        verify_default(&listed);

                        let drill = reader_tasks
                            .listed(
                                reader_session,
                                ListQuery {
                                    all_scope: true,
                                    active_filter: None,
                                    parent_task_id: Some(parent_id),
                                    limit: 50,
                                },
                                &mut |_| Ok(()),
                                &mut |_| Ok(Some(Vec::new())),
                            )
                            .unwrap()
                            .unwrap();
                        assert!(drill.total_count <= 32);
                        checks += 1;
                        if finished && checks >= 4 {
                            break;
                        }
                        std::thread::yield_now();
                    }
                });
            }
        });

        tasks.shutdown();
    }

    #[test]
    fn codemode_custom_cwd_anchors_relative_home_to_session_cwd() {
        let _serial = crate::tasks::ONE_TASKS
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let root = std::env::temp_dir().join(format!(
            "fastexec-rel-home-cm-{}-{}",
            std::process::id(),
            random_chars(10).unwrap()
        ));
        std::fs::create_dir_all(root.join("rel-home")).unwrap();
        std::fs::create_dir_all(root.join("nested-cwd/rel-home")).unwrap();

        let mut env: Vec<(std::ffi::OsString, std::ffi::OsString)> = std::env::vars_os()
            .filter(|(k, _)| {
                !k.eq_ignore_ascii_case("HOME")
                    && !k.eq_ignore_ascii_case("USERPROFILE")
                    && !k.eq_ignore_ascii_case("HOMEDRIVE")
                    && !k.eq_ignore_ascii_case("HOMEPATH")
            })
            .collect();
        env.push(("HOME".into(), "rel-home".into()));
        if cfg!(windows) {
            env.push(("USERPROFILE".into(), "rel-home".into()));
        }

        let tasks = runtime.block_on(async { Tasks::new(Limits::OFF).unwrap() });
        let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
        let launch = Arc::new(LaunchContext::new(root.clone(), env));
        let session = Session::new("cm-rel-home".into(), "cm-rel-home".into(), launch);

        runtime.block_on(async {
            let req: crate::codemode::control::Request = serde_json::from_value(serde_json::json!({
                "code": "await tools.write({ path: '~/memo.txt', content: 'from-session-cwd\\n' }); await tools.edit({ path: '~/memo.txt', edits: [{ oldText: 'from-session-cwd', newText: 'anchored-ok' }] }); const r = await tools.read({ path: '~/memo.txt' }); return r.text;",
                "cwd": "nested-cwd",
                "waitMs": 10000,
                "killAfterMs": 10000
            }))
            .unwrap();
            let mut ctx = test_exec_context(&session);
            let delivery = crate::render::types::AgentDelivery::default();
            let outcome = crate::codemode::prepare_script(&service, req, &mut ctx, None, false).await;
            let out = crate::render::finish_exec_agent(&service, outcome, &ctx, &delivery)
                .await
                .result;
            assert_ne!(out.is_error, Some(true), "{out:?}");
            let text = out.content[0].as_text().unwrap().text.as_str();
            assert!(text.contains("anchored-ok"), "{text}");
        });

        assert_eq!(
            std::fs::read_to_string(root.join("rel-home/memo.txt")).unwrap(),
            "anchored-ok\n"
        );
        assert!(!root.join("nested-cwd/rel-home/memo.txt").exists());

        tasks.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn retire_finished_evicts_logs_outside_registry_lock() {
        let (runtime, tasks, session) = fixture(Limits {
            max_finished: 1,
            ..Limits::OFF
        });
        let ((task1, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "retire1".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task1.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });
        assert!(task1.log_path.exists());

        let unlinked_unlocked = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&unlinked_unlocked);
        let weak_tasks = Arc::downgrade(&tasks);
        tasks.set_remove_hook(Some(Arc::new(move |path| {
            if let Some(shared) = weak_tasks.upgrade() {
                assert!(
                    shared.registry.try_lock().is_ok(),
                    "retire_finished must release registry lock before unlinking logs"
                );
                observed.store(true, Ordering::SeqCst);
            }
            std::fs::remove_file(path)
        })));

        std::thread::sleep(Duration::from_millis(5));
        let ((task2, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "retire2".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task2.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });

        assert!(unlinked_unlocked.load(Ordering::SeqCst));
        assert!(!task1.log_path.exists());
        assert!(task2.log_path.exists());
        tasks.set_remove_hook(None);
        tasks.shutdown();
    }

    #[test]
    fn g1_reserve_script_slot_rolls_back_pending_counts_without_spawning_threads() {
        let (_runtime, tasks, session) = fixture(Limits {
            max_running: 2,
            max_scripts: 1,
            ..Limits::OFF
        });

        let attempts = crate::codemode::WORKER_ATTEMPTS.get();
        let slot = tasks.reserve_script_slot().expect("first script slot");
        assert_eq!(tasks.pending(), 1);
        assert_eq!(lock(&tasks.registry).pending_scripts, 1);

        // Second script reservation fails with TOO_MANY_SCRIPTS before spawning any worker thread.
        let err = match tasks.reserve_script_slot() {
            Ok(_) => panic!("second script slot must be rejected"),
            Err(err) => err,
        };
        assert!(
            matches!(&err, TaskError::Overload(msg) if msg.contains("TOO_MANY_SCRIPTS")),
            "{err:?}"
        );
        let spawn_err = match crate::codemode::spawn_script(
            &tasks,
            script_args(&tasks),
            &session,
            "s002".into(),
        ) {
            Ok(_) => panic!("spawn_script must fail under held script slot"),
            Err(err) => err,
        };
        assert!(
            matches!(&spawn_err, TaskError::Overload(msg) if msg.contains("TOO_MANY_SCRIPTS")),
            "{spawn_err:?}"
        );
        assert_eq!(tasks.pending(), 1);
        assert_eq!(lock(&tasks.registry).pending_scripts, 1);
        assert_eq!(crate::codemode::WORKER_ATTEMPTS.get(), attempts);

        // Dropping the uncommitted reservation rolls back both pending counters to zero.
        drop(slot);
        assert_eq!(tasks.pending(), 0);
        assert_eq!(lock(&tasks.registry).pending_scripts, 0);

        // Also verify TOO_MANY_TASKS rollback symmetry.
        let (_rt2, tight_tasks, _sess2) = fixture(Limits {
            max_running: 1,
            max_scripts: 4,
            ..Limits::OFF
        });
        let slot_a = tight_tasks.reserve_script_slot().unwrap();
        let err_b = match tight_tasks.reserve_script_slot() {
            Ok(_) => panic!("second task slot must be rejected"),
            Err(err) => err,
        };
        assert!(
            matches!(&err_b, TaskError::Overload(msg) if msg.contains("TOO_MANY_TASKS")),
            "{err_b:?}"
        );
        assert_eq!(tight_tasks.pending(), 1);
        assert_eq!(lock(&tight_tasks.registry).pending_scripts, 1);
        drop(slot_a);
        assert_eq!(tight_tasks.pending(), 0);
        assert_eq!(lock(&tight_tasks.registry).pending_scripts, 0);

        tight_tasks.shutdown();
        tasks.shutdown();
    }

    #[test]
    fn g2_publish_script_closed_job_channel_closes_pipe_and_finishes_synchronously() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let pool = BytePool::new(128);
        let payload_owner = crate::lease::Owner::new(pool.try_acquire(128).unwrap());
        assert_eq!(pool.used(), 128);

        let reserved = tasks.reserve_script_slot().unwrap();
        let script = Arc::new(super::script::ScriptControl::new(std::thread::current()));
        let (job_tx, job_rx) = mpsc::sync_channel::<(ScriptIo, crate::lease::Owner)>(1);
        // Simulate worker failure before handoff by dropping the receiver end of the job channel.
        drop(job_rx);

        let (task, _entry, _reader) = tasks
            .publish_script(
                reserved,
                ScriptPublishArgs {
                    command: "[codemode] broken-worker".into(),
                    kill_after_ms: None,
                    call_id: Some(42),
                    script,
                    key: "g2rk".into(),
                },
                &session,
                job_tx,
                payload_owner,
            )
            .expect("publish_script recovers synchronously when job channel is closed");

        assert_eq!(pool.used(), 0, "dropped job payload must release its Owner");
        assert_eq!(tasks.pending(), 0);
        assert_eq!(lock(&tasks.registry).pending_scripts, 0);
        assert!(task.output_closed(), "PipeWriter must close immediately");
        assert!(task.is_finished(), "finish_script must run synchronously");
        assert!(*task.done().borrow());
        assert!(*task.tree_done().borrow());
        let snap = task.snapshot();
        assert_eq!(snap.state, "exited");
        assert_eq!(snap.exit_code, Some(1));
        assert!(!snap.output_open);

        let active = tasks
            .listed(
                &session,
                ListQuery {
                    all_scope: true,
                    active_filter: Some(true),
                    parent_task_id: None,
                    limit: 20,
                },
                &mut |_| Ok(()),
                &mut |_| Ok(Some(Vec::new())),
            )
            .unwrap()
            .unwrap();
        assert_eq!(active.total_count, 0, "task must not linger in active list");

        let finished = tasks
            .listed(
                &session,
                ListQuery {
                    all_scope: true,
                    active_filter: Some(false),
                    parent_task_id: None,
                    limit: 20,
                },
                &mut |_| Ok(()),
                &mut |_| Ok(Some(Vec::new())),
            )
            .unwrap()
            .unwrap();
        assert_eq!(finished.total_count, 1);
        assert_eq!(finished.items[0].task.id, task.id);

        tasks.shutdown();
    }

    #[test]
    fn pty_auto_answer_broken_pipe_leaves_input_error_none() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let ((task, _, _), _) =
            crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "pty0".into())
                .unwrap();
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
                .await
                .unwrap()
                .unwrap();
        });

        let workers = Workers::new(true).unwrap();
        let (pipe_reader, pipe_writer) = std::io::pipe().unwrap();
        drop(pipe_reader);
        let (input_tx, input_rx) = mpsc::channel();
        *lock(&task.input) = Some(input_tx.clone());
        answer_program(&task, &input_tx, b"\x1b[1;1R".to_vec());
        assert_eq!(task.queued.load(Ordering::SeqCst), 6);
        drop(input_tx);

        let done_sig = WriterDone::new(false);
        workers
            .input
            .unwrap()
            .send(InputWork {
                task: Arc::clone(&task),
                input: Box::new(pipe_writer),
                received: input_rx,
                done_signal: Arc::clone(&done_sig),
            })
            .unwrap();
        done_sig.wait_until(Instant::now() + Duration::from_secs(2));

        assert_eq!(task.queued.load(Ordering::SeqCst), 0);
        assert!(lock(&task.input).is_none());
        assert!(lock(&task.input_error).is_none());
        assert!(lock(&task.input_warning).is_none());
        let snap = task.snapshot();
        assert!(snap.input_error.is_none(), "{:?}", snap.input_error);
        assert!(snap.input_warning.is_none(), "{:?}", snap.input_warning);
        assert!(crate::service::core::task_io_ok(&snap));

        tasks.shutdown();
    }

    #[test]
    fn listed_omits_repl_session_for_running_tasks_and_reports_for_finished() {
        let (_runtime, tasks, session) = fixture(Limits::OFF);
        let (running, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode:python] running",
            None,
            None,
            false,
        );
        running
            .script()
            .unwrap()
            .set_repl_session(super::script::ReplSessionReport::Committed(
                "run123456789".into(),
            ));

        let (committed, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode:python] committed",
            None,
            Some(finished_final(false)),
            true,
        );
        committed
            .script()
            .unwrap()
            .set_repl_session(super::script::ReplSessionReport::Committed(
                "com123456789".into(),
            ));

        let (rolled_back, _) = make_synthetic_task(
            &tasks,
            &session,
            "[codemode:python] rolled_back",
            None,
            Some(finished_final(false)),
            true,
        );
        rolled_back.script().unwrap().set_repl_session(
            super::script::ReplSessionReport::RolledBack("rbk123456789".into()),
        );

        let listed = tasks
            .listed(
                &session,
                ListQuery {
                    all_scope: true,
                    active_filter: None,
                    parent_task_id: None,
                    limit: 20,
                },
                &mut |_| Ok(()),
                &mut |_| Ok(Some(Vec::new())),
            )
            .unwrap()
            .unwrap();
        let by_id = |id: &str| {
            listed
                .items
                .iter()
                .find(|item| item.task.id == id)
                .expect("task listed")
        };
        assert_eq!(by_id(&running.id).snapshot.state, "running");
        assert_eq!(by_id(&running.id).repl_session, None);
        assert_eq!(
            by_id(&committed.id).repl_session,
            Some(super::script::ReplSessionReport::Committed(
                "com123456789".into()
            ))
        );
        assert_eq!(
            by_id(&rolled_back.id).repl_session,
            Some(super::script::ReplSessionReport::RolledBack(
                "rbk123456789".into()
            ))
        );

        tasks.shutdown();
    }

    #[test]
    fn resolve_pty_warning_covers_all_four_branches() {
        use super::input::{PtyInputRisk, resolve_pty_warning};
        let active = Some((PtyInputRisk::Canonical, 1));
        assert_eq!(resolve_pty_warning(None, active, true), (None, None));
        assert_eq!(
            resolve_pty_warning(active, None, false),
            (Some(PtyInputRisk::Canonical.full_message()), active)
        );
        assert_eq!(
            resolve_pty_warning(active, Some((PtyInputRisk::Canonical, 0)), false),
            (Some(PtyInputRisk::Canonical.full_message()), active)
        );
        assert_eq!(
            resolve_pty_warning(active, active, true),
            (Some(PtyInputRisk::Canonical.compact_message()), active)
        );
        assert_eq!(resolve_pty_warning(active, active, false), (None, active));
        assert_eq!(
            PtyInputRisk::Canonical.compact_message().contains("4095"),
            cfg!(any(target_os = "linux", target_os = "android"))
        );
    }

    #[test]
    fn snapshot_stdin_open_tracks_pipe_and_pty_states() {
        let (runtime, tasks, session) = fixture(Limits::OFF);
        let cancel = CancellationToken::new();

        // Default pipe task has stdin closed.
        let (task, _entry) =
            make_synthetic_process_task(&tasks, &session, "cat", None, None, false);
        assert!(!task.snapshot().stdin_open);

        // Open pipe with a live reader: stdin_open becomes true, first eof returns true and closes,
        // second idempotent eof returns false.
        let workers = Workers::new(true).unwrap();
        let (pipe_reader, pipe_writer) = std::io::pipe().unwrap();
        let (input_tx, input_rx) = mpsc::channel();
        *lock(&task.input) = Some(input_tx);
        let done_sig = WriterDone::new(false);
        workers
            .input
            .unwrap()
            .send(InputWork {
                task: Arc::clone(&task),
                input: Box::new(pipe_writer),
                received: input_rx,
                done_signal: Arc::clone(&done_sig),
            })
            .unwrap();
        assert!(task.snapshot().stdin_open);
        let first_eof = runtime
            .block_on(task.send(None, true, &cancel, Default::default()))
            .unwrap();
        assert!(first_eof);
        assert!(!task.snapshot().stdin_open);
        let second_eof = runtime
            .block_on(task.send(None, true, &cancel, Default::default()))
            .unwrap();
        assert!(!second_eof);
        drop(pipe_reader);
        done_sig.wait_until(Instant::now() + Duration::from_secs(2));

        // Broken pipe clears stdin_open.
        let (broken_task, _entry) =
            make_synthetic_process_task(&tasks, &session, "true", None, None, false);
        let broken_workers = Workers::new(true).unwrap();
        let (broken_reader, broken_writer) = std::io::pipe().unwrap();
        drop(broken_reader);
        let (broken_tx, broken_rx) = mpsc::channel();
        *lock(&broken_task.input) = Some(broken_tx);
        let broken_done = WriterDone::new(false);
        broken_workers
            .input
            .unwrap()
            .send(InputWork {
                task: Arc::clone(&broken_task),
                input: Box::new(broken_writer),
                received: broken_rx,
                done_signal: Arc::clone(&broken_done),
            })
            .unwrap();
        assert!(broken_task.snapshot().stdin_open);
        let _ = runtime.block_on(broken_task.send(Some(b"x"), false, &cancel, Default::default()));
        assert!(!broken_task.snapshot().stdin_open);

        // PTY tasks always report stdin_open == false even when input slot is Some.
        let pty_task = simulated_pty_task(&tasks, 80, 24, false);
        let (pty_tx, _pty_rx) = mpsc::channel();
        *lock(&pty_task.input) = Some(pty_tx);
        assert!(!pty_task.snapshot().stdin_open);

        tasks.shutdown();
    }

    #[test]
    fn has_warnings_unlocked_detects_pty_input_risk() {
        use super::input::PtyInputRisk;
        use crate::service::core::task_warnings;
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = simulated_pty_task(&tasks, 80, 24, false);
        assert!(!task.has_warnings_unlocked());
        assert!(task_warnings(&task.snapshot()).is_empty());
        *lock(&task.pty_input_risk) = Some((PtyInputRisk::Canonical, 1));
        assert!(task.has_warnings_unlocked());
        let snap = task.snapshot();
        assert_eq!(snap.pty_input_risk, Some((PtyInputRisk::Canonical, 1)));
        assert_eq!(
            snap.input_warning.as_deref(),
            Some(PtyInputRisk::Canonical.full_message())
        );
        assert_eq!(
            task_warnings(&snap),
            [PtyInputRisk::Canonical.full_message()]
        );
        *lock(&task.pty_input_risk) = None;
        assert!(!task.has_warnings_unlocked());
        assert!(task_warnings(&task.snapshot()).is_empty());
        tasks.shutdown();
    }

    #[test]
    fn rejected_pty_write_leaves_input_risk_and_epoch_unchanged() {
        let (runtime, tasks, _session) = fixture(Limits::OFF);
        let cancel = CancellationToken::new();

        let closed_pty = simulated_pty_task(&tasks, 80, 24, false);
        assert!(
            runtime
                .block_on(closed_pty.send(Some(b"hello"), false, &cancel, Default::default()))
                .is_err()
        );
        assert_eq!(*lock(&closed_pty.pty_input_risk), None);
        assert_eq!(closed_pty.risk_epoch.load(Ordering::SeqCst), 0);

        let full_pty = simulated_pty_task(&tasks, 80, 24, false);
        let (tx, _rx) = mpsc::channel();
        *lock(&full_pty.input) = Some(tx);
        full_pty.queued.store(1 << 20, Ordering::SeqCst);
        let err = runtime
            .block_on(full_pty.send(Some(b"x"), false, &cancel, Default::default()))
            .unwrap_err();
        assert!(matches!(err, TaskError::Overload(_)));
        assert_eq!(*lock(&full_pty.pty_input_risk), None);
        assert_eq!(full_pty.risk_epoch.load(Ordering::SeqCst), 0);

        tasks.shutdown();
    }
}
