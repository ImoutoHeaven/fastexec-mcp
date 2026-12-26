use super::*;

pub(super) fn fixture(limits: Limits) -> (tokio::runtime::Runtime, Arc<Tasks>, Arc<Session>) {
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

pub(super) fn script_args(tasks: &Arc<Tasks>) -> crate::codemode::ScriptSpawnArgs {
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

pub(super) fn finished_pty_task(tasks: &Arc<Tasks>, cols: u16, rows: u16) -> Arc<Task> {
    simulated_pty_task(tasks, cols, rows, true)
}

pub(super) fn simulated_pty_task(
    tasks: &Arc<Tasks>,
    cols: u16,
    rows: u16,
    finished: bool,
) -> Arc<Task> {
    simulated_pty_task_with_parent(tasks, cols, rows, finished, None)
}

pub(super) fn simulated_pty_task_with_parent(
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

pub(super) fn delay_log_delete(tasks: &Tasks) -> Arc<AtomicBool> {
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

pub(super) fn seed_capture_prefix(tasks: &Tasks, task: &Task) -> File {
    let mut file = File::options().write(true).open(&task.log_path).unwrap();
    file.write_all(b"ok\n").unwrap();
    assert!(tasks.reserve(3));
    let mut out = lock(&task.out);
    out.written = 3;
    out.readable = 3;
    out.lines = 1;
    file
}

pub(super) fn capture_small_tail(tasks: &Tasks, task: &Task, log: File) {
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

pub(super) fn make_synthetic_task(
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

pub(super) fn make_synthetic_process_task(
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

pub(super) fn finished_final(kept: bool) -> Final {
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

pub(super) fn test_exec_context(session: &Arc<Session>) -> crate::service::ExecContext<'_> {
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

pub(super) fn write_test_log(task: &Task, bytes: &[u8], closed: bool) {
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

impl Tasks {
    pub(crate) fn test_pty_task(
        self: &Arc<Self>,
        session: &Session,
        screen_bytes: &[u8],
    ) -> Started {
        let task =
            simulated_pty_task_with_parent(self, process::PTY_COLS, process::PTY_ROWS, false, None);
        // Drop the transcript handle so Windows shutdown does not stall on an open test file.
        *lock(&task.transcript_file) = None;
        if let Some(terminal) = task.terminal.as_ref() {
            lock(terminal)
                .live
                .process(screen_bytes, Instant::now(), None);
        }
        let entry = session.entry(&task);
        let reader = entry.start_reader("p001".into());
        (task, entry, reader)
    }
}
