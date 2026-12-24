use super::*;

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
    let spawn_err =
        match crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "s002".into()) {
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
    rolled_back
        .script()
        .unwrap()
        .set_repl_session(super::script::ReplSessionReport::RolledBack(
            "rbk123456789".into(),
        ));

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
