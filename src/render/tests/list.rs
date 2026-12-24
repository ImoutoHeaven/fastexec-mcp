use super::*;

#[tokio::test]
async fn background_metadata_keeps_owner_and_claim_until_commit_and_only_kill_uses_control() {
    let (service, tasks, session, noticed_entry) = list_fixture().await;
    let noticed = tasks.all().pop().unwrap();
    let ((task, _entry, reader), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "meta".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    // Under an exhausted main pool with control memory available, poll fails with Overload and
    // leaves noticed_entry unreported, while kill uses control memory and delivers the background footer.
    let memory = crate::lease::BytePool::new(0);
    let control = crate::lease::BytePool::new(2 << 20);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&memory))
            .with_control_memory(Arc::clone(&control)),
    );
    let mut poll_ctx = script_ctx(&session);
    poll_ctx.launch = Some(&launch);
    let polled = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": reader.handle(&task.id), "waitMs": 0}),
        poll_ctx,
        AgentDelivery::default(),
    )
    .await;
    assert_eq!(polled.result.is_error, Some(true));
    assert!(polled.result.structured_content.is_none());
    assert!(polled.overload);
    assert!(text_of(&polled.result).contains("Do not retry start or resend input"));
    assert!(!noticed_entry.is_reported());
    assert_eq!((memory.used(), control.used()), (0, 0));
    drop(polled);

    let mut kill_ctx = script_ctx(&session);
    kill_ctx.launch = Some(&launch);
    let killed = exec_agent_json(
        &service,
        json!({"action": "kill", "taskId": reader.handle(&task.id)}),
        kill_ctx,
        AgentDelivery::default(),
    )
    .await;
    assert_eq!(killed.result.is_error, Some(false), "{:?}", killed.result);
    assert!(killed.result.structured_content.is_none());
    assert!(text_of(&killed.result).contains(&noticed.id));
    assert!(noticed_entry.is_reported());
    assert!(!session.claim_outside().is_claimed());
    assert!(control.used() > 0);
    assert_eq!(memory.used(), 0);
    drop(killed);
    assert_eq!((memory.used(), control.used()), (0, 0));
    tasks.shutdown();
}

#[tokio::test]
async fn list_refusal_and_cancellation_leave_entries_due() {
    let (service, tasks, session, entry) = list_fixture().await;
    let main = crate::lease::BytePool::new(0);
    let control = crate::lease::BytePool::new(0);
    let blocked = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&main))
            .with_control_memory(Arc::clone(&control)),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&blocked);
    let refused = exec_agent_json(
        &service,
        json!({"action":"list"}),
        ctx,
        AgentDelivery::default(),
    )
    .await;
    assert!(refused.overload);
    assert!(refused.result.structured_content.is_none());
    assert!(!entry.is_reported());
    assert_eq!((main.used(), control.used()), (0, 0));
    drop(refused);

    let pool = crate::lease::BytePool::new(1 << 20);
    let small_frame = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&main))
            .with_control_memory(Arc::clone(&pool))
            .with_outbound_limit(64),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&small_frame);
    let refused = exec_agent_json(
        &service,
        json!({"action":"list"}),
        ctx,
        AgentDelivery::default(),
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
    assert!(!entry.is_reported());
    assert_eq!(pool.used(), 0);
    drop(refused);

    let mut cancelled = script_ctx(&session);
    cancelled.cancel.cancel();
    cancelled.launch = Some(&small_frame);
    let refused = exec_agent_json(
        &service,
        json!({"action":"list"}),
        cancelled,
        AgentDelivery::default(),
    )
    .await;
    assert_eq!(refused.result.is_error, Some(true));
    assert!(refused.result.structured_content.is_none());
    assert!(!entry.is_reported());
    assert_eq!(pool.used(), 0);
    tasks.shutdown();
}

#[tokio::test]
async fn list_result_owns_payload_and_only_local_wire_after_admission() {
    for (http_response, daemon_call_id) in [
        (false, None),
        (true, None),
        (false, Some(7_u64)),
        (false, Some(u64::MAX)),
    ] {
        let (service, tasks, session, entry) = list_fixture().await;
        let main = crate::lease::BytePool::new(0);
        let control = crate::lease::BytePool::new(1 << 20);
        let launch = Arc::new(
            session
                .launch
                .for_session()
                .with_memory(Arc::clone(&main))
                .with_control_memory(Arc::clone(&control)),
        );
        let slots = Arc::new(Semaphore::new(1));
        let slot = RenderSlot::new(&slots);
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let mut delivery = AgentDelivery {
            http_response,
            ..Default::default()
        };
        if let Some(id) = daemon_call_id {
            delivery.daemon_ipc = Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(id),
            });
            ctx.call_id = Some(id);
        }
        let mut result = exec_agent_json(&service, json!({"action":"list"}), ctx, delivery).await;
        assert_eq!(result.result.is_error, Some(false), "{:?}", result.result);
        assert!(result.result.structured_content.is_none());
        assert!(entry.is_reported());
        let payload = result_payload_capacity(&result.result);
        assert!(payload > 0);
        assert_eq!(
            unleased_result_payload_capacity(&result.result, &result.payload_owner),
            0
        );
        let expected_wire = if let Some(id) = daemon_call_id {
            crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
                id,
                result: result.result.clone(),
            })
            .unwrap()
        } else if http_response {
            0
        } else {
            crate::lease::json_len(&result.result).unwrap() + 256
        };
        let wire = result.lease.as_ref().map_or(0, Lease::bytes);
        assert_eq!(wire, expected_wire);
        assert_eq!(control.used(), payload + wire);
        assert_eq!(main.used(), 0);
        drop(result.lease.take());
        assert_eq!(control.used(), payload);
        drop(result);
        assert_eq!(control.used(), 0);
        tasks.shutdown();
    }
}

#[tokio::test]
async fn script_report_uses_control_only_for_kill_and_keeps_one_snapshot() {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let memory = crate::lease::BytePool::new(0);
    let control = crate::lease::BytePool::new(4 << 20);
    let launch = Arc::new(
        crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new())
            .with_memory(Arc::clone(&memory))
            .with_control_memory(Arc::clone(&control)),
    );
    let session = Session::new("report".into(), "report".into(), Arc::clone(&launch));
    let ((task, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch,
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "abcd".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    let handle = format!("{}.abcd", task.id);
    task.script().unwrap().record_started(handle.clone());
    let snapshot = task.snapshot();
    let mut running = snapshot.clone();
    running.state = "running";
    let committed = crate::tasks::script::ReplSessionReport::Committed("session12345".into());
    task.script().unwrap().set_repl_session(committed.clone());
    let early = script_report(&tasks, &task, &running, &session.launch, Action::Kill)
        .unwrap()
        .unwrap();
    assert!(early.session.is_none());
    assert_eq!(early.started_tasks[0].task_id, handle);
    drop(early);
    for action in [Action::Start, Action::Poll] {
        let error = script_report(&tasks, &task, &snapshot, &session.launch, action)
            .err()
            .unwrap();
        assert!(matches!(
            error,
            ServiceError::Overload(_, Some(meta)) if meta.bare_task_id == task.id
        ));
        assert_eq!(control.used(), 0);
    }
    let report = script_report(&tasks, &task, &snapshot, &session.launch, Action::Kill)
        .unwrap()
        .unwrap();
    assert_eq!(report.session, Some(committed));
    assert_eq!(report.started_tasks[0].task_id, handle);
    assert_eq!(report.started_tasks[0].state, "exited");
    assert!(report.running.is_empty());
    assert!(report.cancelled_calls.is_empty());
    let held = control.used();
    assert!(held > 0);
    task.script()
        .unwrap()
        .record_started("task-other.abcd".into());
    assert_eq!(report.started_tasks.len(), 1);
    assert_eq!(control.used(), held);
    drop(report);
    assert_eq!(control.used(), 0);

    let result = exec_agent_json(
        &service,
        json!({"action": "kill", "taskId": task.id, "maxBytes": 100}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    assert_eq!(result.result.is_error, Some(false), "{:?}", result.result);
    assert!(result.result.structured_content.is_none());
    assert!(control.used() > 0);
    drop(result);
    assert_eq!(control.used(), 0);
    assert_eq!(memory.used(), 0);
    tasks.shutdown();
}

#[test]
fn first_committed_render_gets_outside_count_while_an_earlier_read_is_pending() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (service, tasks, owner) = script_fixture();
        run_codemode_agent(
            &service,
            serde_json::from_value(json!({"code":"while (true) {}","waitMs":0})).unwrap(),
            script_ctx(&owner),
            AgentDelivery::default(),
            false,
        )
        .await;
        let completed = run_codemode_agent(
            &service,
            serde_json::from_value(json!({"code":"return 'ready'"})).unwrap(),
            script_ctx(&owner),
            AgentDelivery::default(),
            false,
        )
        .await
        .result;
        let handle = task_handle_of(&completed);
        let bare = parse_handle(&handle).unwrap().0;
        let request = json!({"action":"poll","taskId":bare,"waitMs":0});

        for cancel_earlier in [false, true] {
            let session = Session::new(
                format!("reader-{cancel_earlier}"),
                "reader".into(),
                Arc::clone(&owner.launch),
            );
            let (entered, ready) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                entered.send(()).unwrap();
                blocked.recv().unwrap();
            });
            ready.await.unwrap();
            let cancel = CancellationToken::new();
            let mut ctx = script_ctx(&session);
            ctx.cancel = cancel.clone();
            let mut earlier = Box::pin(async {
                exec_agent_json(&service, request.clone(), ctx, AgentDelivery::default())
                    .await
                    .result
            });
            let pending = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(earlier.as_mut().poll(cx).is_pending())
            })
            .await;
            release.send(()).unwrap();
            blocker.await.unwrap();
            assert!(
                pending,
                "the first render must stop at its queued blocking read"
            );

            // Its I/O may finish, but the earlier future cannot commit until we poll it again.
            let first = exec_agent_json(
                &service,
                request.clone(),
                script_ctx(&session),
                AgentDelivery::default(),
            )
            .await
            .result;
            let text = text_of(&first);
            assert!(
                text.contains("1 task running outside this session"),
                "the first committed render must carry the count: {text}"
            );
            if cancel_earlier {
                cancel.cancel();
            }
            let later = earlier.await;
            let text = text_of(&later);
            assert!(!text.contains("running outside this session"), "{text}");
            assert_eq!(later.is_error, Some(cancel_earlier), "{later:?}");
        }
        tasks.shutdown();
    });
}

#[tokio::test]
async fn a_large_list_row_does_not_hide_the_opposite_end() {
    let (service, tasks, session) = script_fixture();
    let ((first, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: format!("return '{}';", "x".repeat(200)),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "lg01".into(),
    )
    .unwrap();
    let ((second, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return 1;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "lg02".into(),
    )
    .unwrap();
    for task in [&first, &second] {
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    }
    let listed = exec_agent_json(
        &service,
        json!({"action": "list", "maxBytes": 120, "truncate": "head_tail"}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(listed.is_error, Some(false), "{listed:?}");
    assert!(listed.structured_content.is_none());
    let text = text_of(&listed);
    assert!(
        text.contains(&second.id),
        "short row should remain visible: {text}"
    );
    assert!(text.contains("omitted"), "omission marker expected: {text}");
    tasks.shutdown();
}

#[tokio::test]
async fn status_line_appends_parent_task_id_hint_only_when_more_than_three_children_running() {
    let (service, tasks, session) = script_fixture();
    // Keep at most 3 background script slots occupied so the 4th slot remains free for the
    // parent script under test; a 4th distinct reader handle on the first running task exercises
    // report.running.len() == 4 without exceeding the 4-script concurrency cap.
    let mut running_handles = Vec::new();
    let mut first_running_id = String::new();
    for idx in 0..3usize {
        let ((child, _, reader), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "await sleep(30000);".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&session.launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            format!("rn0{idx}"),
        )
        .unwrap();
        if idx == 0 {
            first_running_id = child.id.clone();
        }
        running_handles.push(reader.handle(&child.id));
    }
    running_handles.push(format!("{first_running_id}.rn03"));

    for (count, expect_hint) in [(3usize, false), (4usize, true)] {
        // Exited branch.
        let ((exited_task, _, exited_reader), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "return undefined;".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&session.launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            format!("ex0{count}"),
        )
        .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            exited_task.done().wait_for(|done| *done),
        )
        .await
        .unwrap()
        .unwrap();
        for handle in &running_handles[..count] {
            exited_task.script().unwrap().record_started(handle.clone());
        }
        let polled = exec_agent_json(
            &service,
            json!({
                "action": "poll",
                "taskId": exited_reader.handle(&exited_task.id),
                "waitMs": 0
            }),
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(polled.is_error, Some(true), "{polled:?}");
        assert!(polled.structured_content.is_none());
        let exited_text = polled.content[0].as_text().unwrap().text.as_str();
        let exited_hint = format!(
            "; list active with exec list parentTaskId=\"{}\" state=\"active\"",
            exited_task.id
        );
        assert!(exited_text.contains("[exited 0]"), "{exited_text}");
        assert!(
            exited_text.contains("tasks it started still running:"),
            "{exited_text}"
        );
        assert_eq!(
            exited_text.contains(&exited_hint),
            expect_hint,
            "exited branch count={count}: {exited_text}"
        );

        // Killed branch.
        let ((killed_task, _, killed_reader), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "await sleep(30000);".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&session.launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            format!("kk0{count}"),
        )
        .unwrap();
        for handle in &running_handles[..count] {
            killed_task.script().unwrap().record_started(handle.clone());
        }
        let killed = exec_agent_json(
            &service,
            json!({
                "action": "kill",
                "taskId": killed_reader.handle(&killed_task.id)
            }),
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(killed.is_error, Some(true), "{killed:?}");
        assert!(killed.structured_content.is_none());
        let killed_text = killed.content[0].as_text().unwrap().text.as_str();
        let killed_hint = format!(
            "; list active with exec list parentTaskId=\"{}\" state=\"active\"",
            killed_task.id
        );
        assert!(killed_text.contains("[killed]"), "{killed_text}");
        assert!(
            killed_text.contains("tasks it started keep running:"),
            "{killed_text}"
        );
        assert_eq!(
            killed_text.contains(&killed_hint),
            expect_hint,
            "killed branch count={count}: {killed_text}"
        );
    }

    tasks.shutdown();
}

#[tokio::test]
async fn combined_background_footer_fits_and_rejected_results_keep_events_unseen() {
    let (service, tasks, session, _) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let ((other, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "more".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), other.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    for index in 0..3 {
        service
            .event_bus
            .publish_external(crate::events::ExternalEventInput {
                event_type: None,
                source: format!("{index}{}", "源".repeat(47)),
                topic: Some("题".repeat(48)),
                name: "名".repeat(48),
                event_id: format!("footer-event-{index}"),
                timestamp: None,
                data: json!({}),
            })
            .unwrap();
    }

    let launch = Arc::new(session.launch.for_session().with_outbound_limit(1));
    let mut refused_ctx = script_ctx(&session);
    refused_ctx.launch = Some(&launch);
    let request = json!({"action":"poll", "taskId":task.id, "waitMs":0});
    let refused = exec_agent_json(
        &service,
        request.clone(),
        refused_ctx,
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(refused.is_error, Some(true));
    assert!(refused.structured_content.is_none());

    let next = exec_agent_json(
        &service,
        request.clone(),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(next.structured_content.is_none());
    let text = &next.content[0].as_text().unwrap().text;
    assert!(text.contains(&other.id), "{text}");
    assert!(text.contains("External events: 3 new"), "{text}");
    let footer_start = text.find("\n(Background:").unwrap();
    assert!(
        text.len() - footer_start <= 512,
        "footer exceeded 512 bytes: {}",
        &text[footer_start..]
    );

    let once = exec_agent_json(
        &service,
        request,
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(once.structured_content.is_none());
    let text = &once.content[0].as_text().unwrap().text;
    assert!(!text.contains("External events:"), "{text}");
    tasks.shutdown();
}

#[tokio::test]
async fn background_drop_releases_workspace_before_unlocking_outside_claim() {
    let (service, tasks, session) = script_fixture();
    let other_session = Session::new(
        "outside-owner".into(),
        "outside-owner".into(),
        Arc::clone(&session.launch),
    );
    let ((outside_task, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "await sleep(60000);".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&other_session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &other_session,
        "out1".into(),
    )
    .unwrap();
    let ((foreground_task, _, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "return undefined;".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "fg01".into(),
    )
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        foreground_task.done().wait_for(|done| *done),
    )
    .await
    .unwrap()
    .unwrap();

    let pool = crate::lease::BytePool::new(1 << 20);
    let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let bg = super::background(&service, &ctx, &foreground_task, Action::Poll).unwrap();
    assert!(bg.claim.is_claimed());
    assert!(pool.used() > 0);

    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let waiter_session = Arc::clone(&session);
    let waiter_pool = Arc::clone(&pool);
    let waiter = tokio::task::spawn_blocking(move || {
        ready_tx.send(()).unwrap();
        let next_claim = waiter_session.claim_outside();
        let used_at_acquire = waiter_pool.used();
        (next_claim.is_claimed(), used_at_acquire)
    });
    ready_rx.await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    drop(bg);
    let (claimed, used_at_acquire) = waiter.await.unwrap();
    assert!(claimed, "rollback must leave outside notice unconsumed");
    assert_eq!(
        used_at_acquire, 0,
        "workspace must return to pool before OutsideClaim unlocks"
    );
    let _ = outside_task.kill();
    tasks.shutdown();
}

#[tokio::test]
async fn list_showing_note_uses_kept_count_when_both_limit_and_max_bytes_truncate() {
    let (service, tasks, session) = script_fixture();
    for index in 0..4 {
        let code = format!("text('item-{index}-{}');", "x".repeat(80));
        let ((task, _, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code,
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&session.launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            format!("b{index:03}"),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    }

    // `kept.len() == blocks.len()`: original wording stays verbatim.
    let full_limited = exec_agent_json(
        &service,
        json!({"action": "list", "limit": 3, "maxBytes": 4096}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    let full_text = text_of(&full_limited.result);
    assert!(
        full_text.ends_with("Showing 3 of 4 tasks; raise limit to see more."),
        "{full_text}"
    );

    // `kept.len() < blocks.len()` and `total_count > kept.len()`: uses `kept.len()` and mentions `maxBytes` or `limit`.
    let narrow_limited = exec_agent_json(
        &service,
        json!({"action": "list", "limit": 3, "truncate": "head", "maxBytes": 240}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    let narrow_text = text_of(&narrow_limited.result);
    assert!(
        narrow_text.contains("tasks omitted; raise maxBytes"),
        "{narrow_text}"
    );
    assert!(
        narrow_text.ends_with("Showing 1 of 4 tasks; raise maxBytes or limit to see more."),
        "{narrow_text}"
    );

    // Same dual truncation when the kept top-level task also has folded codemode children.
    let all = tasks.all();
    let make_folded = |max_bytes: usize| {
        let items = all[..3]
            .iter()
            .enumerate()
            .map(|(idx, task)| crate::tasks::ListedTask {
                task: Arc::clone(task),
                snapshot: task.snapshot(),
                parent_task_id: None,
                children: (idx == 0).then(|| ChildSummary {
                    total: 1,
                    done: 1,
                    ..Default::default()
                }),
                repl_session: None,
            })
            .collect();
        PreparedExec::List(PreparedList {
            workspace: Lease::empty(session.launch.memory()),
            permit: None,
            total_count: 5,
            items,
            parent_filter: None,
            state_filter: None,
            view: crate::service::schema::View {
                inline_markers: false,
                keep_nul: false,
                truncate: Truncate::Head,
                max_bytes,
                raw: false,
                encoding: None,
                screen: false,
                conditions: false,
            },
        })
    };

    let folded_full = finish_exec_agent(
        &service,
        Ok(make_folded(4096)),
        &script_ctx(&session),
        &AgentDelivery::default(),
    )
    .await;
    let folded_full_text = text_of(&folded_full.result);
    assert!(
        folded_full_text.ends_with(
            "Showing 3 of 5 top-level tasks (1 folded children; pass parentTaskId to inspect)."
        ),
        "{folded_full_text}"
    );

    let folded_narrow = finish_exec_agent(
        &service,
        Ok(make_folded(240)),
        &script_ctx(&session),
        &AgentDelivery::default(),
    )
    .await;
    let folded_narrow_text = text_of(&folded_narrow.result);
    assert!(
        folded_narrow_text.ends_with(
            "Showing 1 of 5 top-level tasks (1 folded children; raise maxBytes or limit, or pass parentTaskId to inspect)."
        ),
        "{folded_narrow_text}"
    );

    tasks.shutdown();
}

#[tokio::test]
async fn list_renders_repl_session_committed_rolled_back_none_and_tight_budget() {
    use crate::tasks::script::ReplSessionReport;

    let tasks = Tasks::new(crate::tasks::Limits::OFF).unwrap();
    let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
    let session = Session::new("repl-list".into(), "repl-list".into(), Arc::clone(&launch));
    let service = Service::new(Arc::clone(&tasks), false);

    let (task, _, _) = tasks.test_auto_encoding_task(&session, b"ok\n");
    let snap = task.snapshot();

    let render = |repl_session: Option<ReplSessionReport>, max_bytes: usize| {
        crate::render::render_list_items_for_test(
            &service,
            vec![crate::tasks::ListedTask {
                task: Arc::clone(&task),
                snapshot: snap.clone(),
                parent_task_id: None,
                children: None,
                repl_session,
            }],
            max_bytes,
            script_ctx(&session),
        )
    };

    let committed = render(
        Some(ReplSessionReport::Committed("sess12345678".into())),
        4096,
    );
    assert!(
        committed.contains(" · session sess12345678 · repl-list · "),
        "{committed}"
    );
    assert!(!committed.contains("(rolled back)"), "{committed}");

    let rolled_back = render(
        Some(ReplSessionReport::RolledBack("sess87654321".into())),
        4096,
    );
    assert!(
        rolled_back.contains(" · session sess87654321 (rolled back) · repl-list · "),
        "{rolled_back}"
    );

    let none = render(None, 4096);
    assert!(!none.contains(" · session "), "{none}");

    // Tight maxBytes keeps ` · session <id>` ahead of owner/command truncation.
    let session_end = committed
        .find(" · session sess12345678")
        .expect("session segment")
        + " · session sess12345678".len();
    let tight_budget = session_end + " … [cut]".len();
    assert!(tight_budget < committed.len(), "{committed}");
    let tight = render(
        Some(ReplSessionReport::Committed("sess12345678".into())),
        tight_budget,
    );
    assert!(tight.len() <= tight_budget, "{tight}");
    assert!(tight.contains(" · session sess12345678"), "{tight}");
    assert!(tight.ends_with(" … [cut]"), "{tight}");

    tasks.shutdown();
}
