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
    let request: Request = serde_json::from_value(serde_json::json!({"action": "list"})).unwrap();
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
    let mut cursor =
        crate::term::detect::ScanCursor::new(0, Cleaner::default(), Some(encoding_rs::UTF_8), None);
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
    let mut cursor =
        crate::term::detect::ScanCursor::new(0, Cleaner::default(), Some(encoding_rs::UTF_8), None);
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
    let command = format!("printf '%s|%s|%s' \"$FASTEXEC_CTX_PROBE\" \"$(pwd -P)\" \"{probe}\"");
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
