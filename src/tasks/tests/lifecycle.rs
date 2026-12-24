use super::*;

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
    for (existing_transcript, existing_script) in [(false, false), (true, false), (false, true)] {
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
fn cancelling_a_queued_member_query_keeps_its_snapshot_charged() {
    use crate::service::{Consumer, Service, core::RenderSlot, schema::ExecPolicy};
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
            LaunchContext::new(std::env::temp_dir(), Vec::new()).with_memory(Arc::clone(&memory)),
        );
        let session = Session::new("test".into(), "test".into(), Arc::clone(&launch));
        let (task, entry) = make_synthetic_process_task(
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
        let reader = entry.reader(Some("keep")).unwrap();
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let slot = RenderSlot::new(&slots);
        let service = Service::new(Arc::clone(&tasks), false);
        let mut ctx = test_exec_context(&session);
        let request = serde_json::from_value(serde_json::json!({
            "action":"poll","taskId":reader.handle(&task.id),"waitMs":0,"maxBytes":100
        }))
        .unwrap();
        let mut sampling = Box::pin(service.exec_core(
            request,
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut ctx,
            Some(&slot),
        ));
        std::future::poll_fn(|cx| {
            assert!(sampling.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let charge = memory.used();
        assert!(charge > 0);
        drop(sampling);
        drop(slot);
        assert!(reader.read.try_lock().is_err());
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(memory.used(), charge);
        release.send(()).unwrap();
        blocker.await.unwrap();
        let state = tokio::time::timeout(Duration::from_secs(5), reader.read_gate().lock_owned())
            .await
            .unwrap();
        assert_eq!(state.cursor, 0);
        assert!(reader.is_fresh());
        assert_eq!(slots.available_permits(), 1);
        assert_eq!(memory.used(), 0);
        tasks.shutdown();
    });
}

#[test]
fn kill_dispatches_native_cleanup_and_stops_an_idle_script_immediately() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let (native, _) = make_synthetic_process_task(&tasks, &session, "native", None, None, false);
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
