use super::*;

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
fn screen_and_transcript_commit_independent_progress() {
    use serde_json::json;

    let (runtime, tasks, session) = fixture(Limits::OFF);
    let service = crate::service::Service::new(Arc::clone(&tasks), false);
    let task = simulated_pty_task(&tasks, 80, 24, false);
    let reader = session.entry(&task).reader(Some("aaaa")).unwrap();
    let handle = reader.handle(&task.id);
    reader.read.try_lock().unwrap().attachments_seen = 3;
    write_test_log(&task, b"screen\r\nlater\n", false);
    {
        let mut pty = lock(task.terminal.as_ref().unwrap());
        pty.live.process(b"screen\r\n", Instant::now(), None);
        pty.spool.append("past\n", &task, &tasks.quota, &*tasks);
    }
    let present = |request| {
        let direct = runtime.block_on(crate::render::exec_agent_json(
            &service,
            request,
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        ));
        let text = &direct.result.content[0].as_text().unwrap().text;
        assert_ne!(direct.result.is_error, Some(true), "{text}");
        text.clone()
    };
    let progress = || {
        let state = reader.read.try_lock().unwrap();
        assert_eq!(state.attachments_seen, 3);
        (state.cursor, state.shown)
    };
    let screen = json!({"action":"poll","taskId":handle,"screen":true,"waitMs":0});
    let transcript = json!({"action":"transcript","taskId":handle});
    assert!(present(screen.clone()).contains("screen"));
    assert_eq!(progress(), (8, (0, 0)));
    let first = present(transcript.clone());
    assert!(
        first.contains("past") && first.contains("screen"),
        "{first}"
    );
    assert_eq!(progress(), (8, (5, 1)));
    let second = present(transcript);
    assert!(
        !second.contains("past") && second.contains("screen"),
        "{second}"
    );
    assert_eq!(progress(), (8, (5, 1)));
    let stream = present(json!({"action":"poll","taskId":handle,"waitMs":0}));
    assert!(
        stream.contains("later") && !stream.contains("screen"),
        "{stream}"
    );
    assert_eq!(progress(), (14, (5, 1)));
    present(screen);
    assert_eq!(progress(), (14, (5, 1)));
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
        let warning =
            "terminal size is unknown after a failed resize, so the transcript may be inaccurate";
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
