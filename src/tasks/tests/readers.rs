use super::*;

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
            let owned = crate::lease::Owned::new((value, claim), crate::lease::Owner::new(lease));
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
