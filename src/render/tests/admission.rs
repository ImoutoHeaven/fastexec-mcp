use super::*;

#[test]
fn response_snapshot_cancellation_releases_metadata_but_keeps_queued_window_owned() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (service, tasks, session) = script_fixture();
        let ((task, entry, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "text('hello');".into(),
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
        let reader = entry.reader(Some("9999")).unwrap();
        assert!(reader.is_fresh());
        let memory = crate::lease::BytePool::new(2 << 20);
        let launch = Arc::new(
            session
                .launch
                .for_session()
                .with_memory(Arc::clone(&memory)),
        );
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = ready_tx.send(());
            let _ = blocked.recv();
        });
        ready_rx.await.unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let slot = RenderSlot::new(&slots);
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let delivery = AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(1),
            }),
            ..Default::default()
        };
        let mut operation = Box::pin(exec_agent_json(
            &service,
            json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0, "maxBytes":100}),
            ctx,
            delivery,
        ));
        if let std::task::Poll::Ready(result) =
            std::future::poll_fn(|cx| std::task::Poll::Ready(operation.as_mut().poll(cx))).await
        {
            panic!("the queued output worker must suspend: {:?}", result.result);
        }
        assert!(memory.used() > text_workspace_bytes(100));
        drop(operation);
        drop(slot);
        assert_eq!(memory.used(), text_workspace_bytes(100));
        assert_eq!(slots.available_permits(), 0);
        let mut next_read = Box::pin(reader.read_gate().lock_owned());
        let observed = ReadWake::observe(&memory, &slots, next_read.as_mut());
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !observed.woken.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // The worker's unlock wakes the next reader before any later tuple fields drop.
        assert_eq!(observed.used.load(Ordering::Relaxed), 0);
        assert_eq!(observed.permits.load(Ordering::Relaxed), 1);
        let state = next_read.await;
        assert_eq!((state.cursor, state.attachments_seen), (0, 0));
        assert!(reader.is_fresh());
        assert!(!entry.is_reported());
        drop(state);
        tasks.shutdown();
    });
}

#[test]
fn text_buffer_result_capacity_includes_resource_metadata_without_double_counting() {
    fn copied(text: &str, expected: &mut usize) -> String {
        let mut value = String::with_capacity(text.len() + 32);
        value.push_str(text);
        *expected += value.capacity();
        value
    }
    fn meta(expected: &mut usize) -> Option<rmcp::model::MetaObject> {
        let mut fields = serde_json::Map::new();
        fields.insert(
            copied("note", expected),
            Value::String(copied("sample", expected)),
        );
        Some(rmcp::model::MetaObject(fields))
    }
    fn annotations(expected: &mut usize) -> Option<rmcp::model::Annotations> {
        let mut annotations = rmcp::model::Annotations::default();
        annotations.last_modified = Some(copied("2026-11-20", expected));
        Some(annotations)
    }
    let png_url = pixel_url();
    let png = png_url.split_once(',').unwrap().1;
    let wav = base64::engine::general_purpose::STANDARD.encode(
        b"RIFF\x26\0\0\0WAVEfmt \x10\0\0\0\x01\0\x01\0\x40\x1f\0\0\x80\x3e\0\0\x02\0\x10\0data\x02\0\0\0\0\0",
    );
    let mut expected = 0;
    let mut text = rmcp::model::TextContent::new(copied("hello", &mut expected));
    text.meta = meta(&mut expected);
    text.annotations = annotations(&mut expected);
    let mut image = rmcp::model::ImageContent::new(
        copied(png, &mut expected),
        copied("image/png", &mut expected),
    );
    image.meta = meta(&mut expected);
    let mut audio = rmcp::model::AudioContent::new(
        copied(&wav, &mut expected),
        copied("audio/wav", &mut expected),
    );
    audio.annotations = annotations(&mut expected);
    let resource = rmcp::model::ResourceContents::BlobResourceContents {
        uri: copied("file:///sample.png", &mut expected),
        mime_type: Some(copied("image/png", &mut expected)),
        blob: copied(png, &mut expected),
        meta: meta(&mut expected),
    };
    let mut embedded = rmcp::model::EmbeddedResource::new(resource);
    embedded.meta = meta(&mut expected);
    embedded.annotations = annotations(&mut expected);
    let mut link = rmcp::model::Resource::new(
        copied("file:///sample.txt", &mut expected),
        copied("sample", &mut expected),
    );
    link.title = Some(copied("Sample", &mut expected));
    link.description = Some(copied("A small file", &mut expected));
    link.mime_type = Some(copied("text/plain", &mut expected));
    link.icons = Some(vec![
        rmcp::model::Icon::new(copied("file:///icon.png", &mut expected))
            .with_mime_type(copied("image/png", &mut expected))
            .with_sizes(vec![copied("16x16", &mut expected)]),
    ]);
    link.meta = meta(&mut expected);
    link.annotations = annotations(&mut expected);
    let mut result = CallToolResult::success(vec![
        ContentBlock::Text(text),
        ContentBlock::Image(image),
        ContentBlock::Audio(audio),
        ContentBlock::Resource(embedded),
        ContentBlock::ResourceLink(link),
    ]);
    result.meta = meta(&mut expected);
    assert_eq!(result_payload_capacity(&result), expected);
    let pool = crate::lease::BytePool::new(expected);
    let retained = expected / 2;
    let result = TrackedResult::owned(
        result,
        crate::lease::Owner::new(pool.try_acquire(retained).unwrap()),
    );
    assert_eq!(
        unleased_result_payload_capacity(&result.result, &result.payload_owner),
        expected - retained
    );
    drop(result);
    assert_eq!(pool.used(), 0);
}

#[tokio::test]
async fn rpc_id_budget_refusal_precedes_reader_commit_on_local_and_daemon_paths() {
    for daemon in [false, true] {
        let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
        let service = Arc::new(Service::new(Arc::clone(&tasks), daemon));
        let pool = crate::lease::BytePool::new(2 << 20);
        let launch = Arc::new(
            crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new())
                .with_memory(Arc::clone(&pool))
                .with_outbound_limit(2048),
        );
        let session = Session::new("rpc-id".into(), "rpc-id".into(), Arc::clone(&launch));
        let ((task, _, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: format!("text('hello'); attach({});", json!(pixel_url())),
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
        let entry = session.entry(&task);
        let reader = entry.reader(Some("9999")).unwrap();
        let render_pool = Arc::new(Semaphore::new(1));
        let slot = RenderSlot::new(&render_pool);
        let mut ctx = script_ctx(&session);
        let mut delivery = AgentDelivery {
            rpc_id_bytes: crate::lease::json_len(&"r".repeat(2048)).unwrap(),
            ..Default::default()
        };
        if daemon {
            ctx.call_id = Some(u64::MAX);
            delivery.daemon_ipc = Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(u64::MAX),
            });
        }
        let request = json!({
            "action":"poll", "taskId":format!("{}.9999", task.id),
            "waitMs":0, "maxBytes":100,
        });
        let refused = exec_agent_json(&service, request.clone(), ctx, delivery).await;
        assert!(refused.overload, "{:?}", refused.result);
        assert!(refused.result.structured_content.is_none());
        assert!(
            refused.result.content[0]
                .as_text()
                .unwrap()
                .text
                .contains("frame limit")
        );
        {
            let state = reader.read_gate().lock_owned().await;
            assert_eq!(state.cursor, 0);
            assert_eq!(state.attachments_seen, 0);
            assert!(reader.is_fresh());
        }
        drop(refused);
        assert_eq!(pool.used(), 0);
        let mut ctx = script_ctx(&session);
        let mut delivery = AgentDelivery {
            rpc_id_bytes: crate::lease::json_len(&"small").unwrap(),
            ..Default::default()
        };
        if daemon {
            ctx.call_id = Some(u64::MAX);
            delivery.daemon_ipc = Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(u64::MAX),
            });
        }
        let delivered = exec_agent_json(&service, request, ctx, delivery).await;
        assert_eq!(
            delivered.result.is_error,
            Some(false),
            "{:?}",
            delivered.result
        );
        assert!(delivered.result.structured_content.is_none());
        assert_eq!(image_count(&delivered.result), 1);
        {
            let state = reader.read_gate().lock_owned().await;
            assert!(state.cursor > 0);
            assert_eq!(state.attachments_seen, 1);
        }
        let payload = result_payload_capacity(&delivered.result);
        let unleased_payload =
            unleased_result_payload_capacity(&delivered.result, &delivered.payload_owner);
        let expected_wire = if daemon {
            crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
                id: u64::MAX,
                result: delivered.result.clone(),
            })
            .unwrap()
        } else {
            crate::lease::json_len(&delivered.result).unwrap()
                + crate::lease::json_len(&"small").unwrap()
                + 256
        };
        assert_eq!(
            delivered.lease.as_ref().unwrap().bytes(),
            unleased_payload + expected_wire
        );
        assert_eq!(pool.used(), payload + expected_wire);
        drop(delivered);
        assert_eq!(pool.used(), 0);
        tasks.shutdown();
    }
}

#[tokio::test]
async fn matched_output_is_released_before_agent_delivery_wakes_the_next_reader() {
    let (service, tasks, session) = script_fixture();
    let ((task, _, reader), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "text('ready'); await sleep(60000);".into(),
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
        "m001".into(),
    )
    .unwrap();
    let memory = crate::lease::BytePool::new(4 << 20);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&memory)),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let request = serde_json::from_value(json!({
        "action":"poll", "taskId": reader.handle(&task.id),
        "returnWhen":{"outputContains":["ready"]}, "waitMs":5000, "maxBytes":100
    }))
    .unwrap();
    let slots = Arc::new(Semaphore::new(1));
    let slot = RenderSlot::new(&slots);
    let prepared = service
        .exec_core(
            request,
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut ctx,
            Some(&slot),
        )
        .await
        .unwrap();
    drop(slot);
    let mut next = Box::pin(reader.read_gate().lock_owned());
    let observed = ReadWake::observe(&memory, &slots, next.as_mut());
    let outcome = finish_exec_agent(
        &service,
        Ok(prepared),
        &script_ctx(&session),
        &AgentDelivery::default(),
    )
    .await;
    let text = text_of(&outcome.result);
    assert!(text.contains(r#"output matched "ready""#), "{text}");
    assert!(observed.woken.load(Ordering::Acquire));
    assert_eq!(observed.used.load(Ordering::Relaxed), 0);
    assert_eq!(observed.permits.load(Ordering::Relaxed), 1);
    assert!(next.await.cursor > 0);
    tasks.shutdown();
}

#[tokio::test]
async fn daemon_ipc_wire_lease_and_tight_pool_boundary_are_exact_across_call_ids() {
    for call_id in [7_u64, u64::MAX] {
        // 1. Text-only poll admission: exact wire lease and tight BytePool boundary.
        let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
        let service = Arc::new(Service::new(Arc::clone(&tasks), true));
        let prep_pool = crate::lease::BytePool::new(4 << 20);
        let prep_launch =
            Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()).with_memory(prep_pool));
        let session = Session::new(
            "g10-poll".into(),
            "g10-poll".into(),
            Arc::clone(&prep_launch),
        );
        let ((task, entry, _), _) = crate::codemode::spawn_script(
            &tasks,
            crate::codemode::ScriptSpawnArgs {
                code: "text('exact-ipc-wire');".into(),
                language: crate::codemode::control::Language::Js,
                session_id: None,
                launch: Arc::clone(&prep_launch),
                kill_after_ms: None,
                transfer: false,
                call_id: None,
                service: Arc::clone(&service),
                input_owner: Default::default(),
            },
            &session,
            "init".into(),
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
        let slots = Arc::new(Semaphore::new(1));
        let slot = RenderSlot::new(&slots);
        let delivery = || AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(call_id),
            }),
            ..Default::default()
        };

        let probe_reader = entry.reader(Some("prb0")).unwrap();
        let mut probe_ctx = script_ctx(&session);
        probe_ctx.call_id = Some(call_id);
        let probe_req: Request = serde_json::from_value(json!({
            "action": "poll",
            "taskId": probe_reader.handle(&task.id),
            "waitMs": 0,
            "maxBytes": 100
        }))
        .unwrap();
        let probe_prepared = service
            .exec_core(
                probe_req,
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut probe_ctx,
                Some(&slot),
            )
            .await
            .unwrap();
        let probed = finish_exec_agent(&service, Ok(probe_prepared), &probe_ctx, &delivery()).await;
        assert_eq!(probed.result.is_error, Some(false));
        let poll_payload = result_payload_capacity(&probed.result);
        let poll_wire = crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
            id: call_id,
            result: probed.result.clone(),
        })
        .unwrap();
        assert_eq!(probed.lease.as_ref().unwrap().bytes(), poll_wire);
        drop(probed);

        for (key, limit, expect_ok) in [
            ("tght", poll_payload + poll_wire - 1, false),
            ("tght", poll_payload + poll_wire, true),
        ] {
            let reader = entry.reader(Some(key)).unwrap();
            let mut prep_ctx = script_ctx(&session);
            prep_ctx.call_id = Some(call_id);
            let req: Request = serde_json::from_value(json!({
                "action": "poll",
                "taskId": reader.handle(&task.id),
                "waitMs": 0,
                "maxBytes": 100
            }))
            .unwrap();
            let prepared = service
                .exec_core(
                    req,
                    ExecPolicy::AGENT,
                    Consumer::Agent,
                    &mut prep_ctx,
                    Some(&slot),
                )
                .await
                .unwrap();
            let tight_pool = crate::lease::BytePool::new(limit);
            let zero_control = crate::lease::BytePool::new(0);
            let tight_launch = Arc::new(
                prep_launch
                    .for_session()
                    .with_memory(Arc::clone(&tight_pool))
                    .with_control_memory(zero_control),
            );
            let mut admit_ctx = script_ctx(&session);
            admit_ctx.launch = Some(&tight_launch);
            admit_ctx.call_id = Some(call_id);
            let mut next_read = Box::pin(reader.read_gate().lock_owned());
            let observed = ReadWake::observe(prep_launch.memory(), &slots, next_read.as_mut());
            let outcome = finish_exec_agent(&service, Ok(prepared), &admit_ctx, &delivery()).await;
            assert!(observed.woken.load(Ordering::Acquire));
            // The next reader can reuse the entire preparation pool on success or refusal.
            assert_eq!(observed.used.load(Ordering::Relaxed), 0);
            drop(next_read.await);
            if !expect_ok {
                assert!(outcome.overload, "{:?}", outcome.result);
                assert!(reader.is_fresh());
                assert_eq!(tight_pool.used(), 0);
            } else {
                assert_eq!(outcome.result.is_error, Some(false), "{:?}", outcome.result);
                assert_eq!(
                    outcome.lease.as_ref().unwrap().bytes(),
                    crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
                        id: call_id,
                        result: outcome.result.clone(),
                    })
                    .unwrap()
                );
                assert_eq!(tight_pool.used(), poll_payload + poll_wire);
                assert!(!reader.is_fresh());
                drop(outcome);
                assert_eq!(tight_pool.used(), 0);
            }
        }
        tasks.shutdown();

        // 2. List admission: exact wire lease and tight BytePool boundary.
        let (service, tasks, session, list_entry) = list_fixture().await;
        let list_task = tasks.all().pop().unwrap();
        let snap = list_task.snapshot();
        let view = || crate::service::schema::View {
            inline_markers: false,
            keep_nul: false,
            truncate: Truncate::HeadTail,
            max_bytes: 4096,
            raw: false,
            encoding: None,
            screen: false,
            conditions: false,
        };
        let make_list = |pool: &Arc<crate::lease::BytePool>| {
            PreparedExec::List(PreparedList {
                workspace: Lease::empty(pool),
                permit: None,
                total_count: 1,
                items: vec![crate::tasks::ListedTask {
                    task: Arc::clone(&list_task),
                    snapshot: snap.clone(),
                    parent_task_id: None,
                    children: None,
                    repl_session: None,
                }],
                parent_filter: None,
                state_filter: None,
                view: view(),
            })
        };
        let probe_pool = crate::lease::BytePool::new(1 << 20);
        let mut probe_ctx = script_ctx(&session);
        probe_ctx.call_id = Some(call_id);
        let probed_list = finish_exec_agent(
            &service,
            Ok(make_list(&probe_pool)),
            &probe_ctx,
            &delivery(),
        )
        .await;
        let list_payload = result_payload_capacity(&probed_list.result);
        let list_wire = crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
            id: call_id,
            result: probed_list.result.clone(),
        })
        .unwrap();
        assert_eq!(probed_list.lease.as_ref().unwrap().bytes(), list_wire);
        drop(probed_list);

        let (service, tasks2, session2, list_entry2) = list_fixture().await;
        let list_task2 = tasks2.all().pop().unwrap();
        let snap2 = list_task2.snapshot();
        for (limit, expect_ok) in [
            (list_payload + list_wire - 1, false),
            (list_payload + list_wire, true),
        ] {
            let tight_pool = crate::lease::BytePool::new(limit);
            let zero_control = crate::lease::BytePool::new(0);
            let tight_launch = Arc::new(
                session2
                    .launch
                    .for_session()
                    .with_memory(Arc::clone(&tight_pool))
                    .with_control_memory(zero_control),
            );
            let mut ctx = script_ctx(&session2);
            ctx.launch = Some(&tight_launch);
            ctx.call_id = Some(call_id);
            let prepared = PreparedExec::List(PreparedList {
                workspace: Lease::empty(&tight_pool),
                permit: None,
                total_count: 1,
                items: vec![crate::tasks::ListedTask {
                    task: Arc::clone(&list_task2),
                    snapshot: snap2.clone(),
                    parent_task_id: None,
                    children: None,
                    repl_session: None,
                }],
                parent_filter: None,
                state_filter: None,
                view: view(),
            });
            let outcome = finish_exec_agent(&service, Ok(prepared), &ctx, &delivery()).await;
            if !expect_ok {
                assert!(outcome.overload, "{:?}", outcome.result);
                assert!(!list_entry2.is_reported());
                assert_eq!(tight_pool.used(), 0);
            } else {
                assert_eq!(outcome.result.is_error, Some(false), "{:?}", outcome.result);
                assert!(list_entry2.is_reported());
                assert_eq!(
                    outcome.lease.as_ref().unwrap().bytes(),
                    crate::ipc::frame_len(&crate::ipc::ToEndpoint::Result {
                        id: call_id,
                        result: outcome.result.clone(),
                    })
                    .unwrap()
                );
                assert_eq!(tight_pool.used(), list_payload + list_wire);
                drop(outcome);
                assert_eq!(tight_pool.used(), 0);
            }
        }
        let _ = list_entry;
        tasks.shutdown();
        tasks2.shutdown();
    }
}

#[tokio::test]
async fn daemon_outbound_limit_compares_against_ipc_body_without_header_prefix() {
    let slots = Arc::new(Semaphore::new(1));
    let slot = RenderSlot::new(&slots);
    let ipc_body_overhead = 300usize;
    let delivery = || AgentDelivery {
        rpc_id_bytes: 0,
        daemon_ipc: Some(DaemonDelivery {
            slot: &slot,
            ipc_body_overhead,
        }),
        ..Default::default()
    };
    assert!(ipc_body_overhead > 256);

    // 1. Poll path: `outbound_limit == ipc_body - 1` refuses, `outbound_limit == ipc_body` admits.
    let (service, tasks, session, entry) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let probe_reader = entry.reader(Some("9001")).unwrap();
    let mut probe_ctx = script_ctx(&session);
    probe_ctx.call_id = Some(7);
    let probed = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": probe_reader.handle(&task.id), "waitMs": 0}),
        probe_ctx,
        delivery(),
    )
    .await;
    assert_eq!(probed.result.is_error, Some(false));
    let rpc_body = crate::lease::json_len(&probed.result).unwrap();
    let ipc_body = rpc_body + ipc_body_overhead;
    let ipc_wire = ipc_body + 4;
    assert_eq!(probed.lease.as_ref().unwrap().bytes(), ipc_wire);
    drop(probed);

    let reader = entry.reader(Some("9002")).unwrap();
    let req = json!({"action": "poll", "taskId": reader.handle(&task.id), "waitMs": 0});
    let short_launch = Arc::new(
        session
            .launch
            .for_session()
            .with_outbound_limit(ipc_body - 1),
    );
    let mut short_ctx = script_ctx(&session);
    short_ctx.launch = Some(&short_launch);
    short_ctx.call_id = Some(7);
    let refused = exec_agent_json(&service, req.clone(), short_ctx, delivery()).await;
    assert!(refused.overload, "{:?}", refused.result);
    assert!(text_of(&refused.result).contains("frame limit"));
    assert!(reader.is_fresh());

    let exact_launch = Arc::new(session.launch.for_session().with_outbound_limit(ipc_body));
    let mut exact_ctx = script_ctx(&session);
    exact_ctx.launch = Some(&exact_launch);
    exact_ctx.call_id = Some(7);
    let admitted = exec_agent_json(&service, req, exact_ctx, delivery()).await;
    assert_eq!(
        admitted.result.is_error,
        Some(false),
        "{:?}",
        admitted.result
    );
    assert!(ipc_wire > ipc_body);
    assert_eq!(admitted.lease.as_ref().unwrap().bytes(), ipc_wire);
    assert!(!reader.is_fresh());
    drop(admitted);
    tasks.shutdown();

    // 2. List path: `outbound_limit == ipc_body - 1` refuses, `outbound_limit == ipc_body` admits.
    let (service, tasks, session, _) = list_fixture().await;
    let mut probe_ctx = script_ctx(&session);
    probe_ctx.call_id = Some(7);
    let probed_list =
        exec_agent_json(&service, json!({"action": "list"}), probe_ctx, delivery()).await;
    let list_rpc_body = crate::lease::json_len(&probed_list.result).unwrap();
    let list_ipc_body = list_rpc_body + ipc_body_overhead;
    let list_ipc_wire = list_ipc_body + 4;
    drop(probed_list);

    let (service2, tasks2, session2, entry2) = list_fixture().await;
    // Match list output byte length by using the same fixture shape; re-probe exact body on service2
    // without committing by cloning the rendered result via a dry probe on another session view.
    let probe_session = Session::new(
        "script-test".into(),
        "script-test".into(),
        Arc::clone(&session2.launch),
    );
    let mut dry_ctx = script_ctx(&probe_session);
    dry_ctx.call_id = Some(7);
    let dry_list = exec_agent_json(
        &service2,
        json!({"action": "list", "scope": "all"}),
        dry_ctx,
        delivery(),
    )
    .await;
    let exact_list_body = crate::lease::json_len(&dry_list.result).unwrap() + ipc_body_overhead;
    let _ = (list_ipc_body, list_ipc_wire);
    drop(dry_list);

    let short_list_launch = Arc::new(
        session2
            .launch
            .for_session()
            .with_outbound_limit(exact_list_body - 1),
    );
    let mut short_list_ctx = script_ctx(&session2);
    short_list_ctx.launch = Some(&short_list_launch);
    short_list_ctx.call_id = Some(7);
    let refused_list = exec_agent_json(
        &service2,
        json!({"action": "list"}),
        short_list_ctx,
        delivery(),
    )
    .await;
    assert!(refused_list.overload, "{:?}", refused_list.result);
    assert!(text_of(&refused_list.result).contains("frame limit"));
    assert!(!entry2.is_reported());

    let exact_list_launch = Arc::new(
        session2
            .launch
            .for_session()
            .with_outbound_limit(exact_list_body),
    );
    let mut exact_list_ctx = script_ctx(&session2);
    exact_list_ctx.launch = Some(&exact_list_launch);
    exact_list_ctx.call_id = Some(7);
    let admitted_list = exec_agent_json(
        &service2,
        json!({"action": "list"}),
        exact_list_ctx,
        delivery(),
    )
    .await;
    assert_eq!(
        admitted_list.result.is_error,
        Some(false),
        "{:?}",
        admitted_list.result
    );
    assert!(entry2.is_reported());
    assert_eq!(
        admitted_list.lease.as_ref().unwrap().bytes(),
        exact_list_body + 4
    );
    drop(admitted_list);
    tasks.shutdown();
    tasks2.shutdown();
}

#[tokio::test]
async fn agent_text_result_keeps_its_payload_owner_after_rendering() {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let pool = crate::lease::BytePool::new(2 << 20);
    let launch = Arc::new(
        crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new())
            .with_memory(Arc::clone(&pool)),
    );
    let session = Session::new("text-owner".into(), "text-owner".into(), launch);
    let mut result = run_codemode_agent(
        &service,
        serde_json::from_value(json!({"code": "console.log('hello 世界');", "maxBytes": 100}))
            .unwrap(),
        script_ctx(&session),
        AgentDelivery::default(),
        false,
    )
    .await;
    assert_eq!(result.result.is_error, Some(false), "{:?}", result.result);
    assert!(result.result.structured_content.is_none());
    let retained = result_payload_capacity(&result.result);
    assert!(retained > 0);
    let wire = result.lease.as_ref().unwrap().bytes();
    assert!(wire >= crate::lease::json_len(&result.result).unwrap());
    assert_eq!(pool.used(), retained + wire);
    drop(result.lease.take());
    assert_eq!(pool.used(), retained);
    assert_eq!(
        unleased_result_payload_capacity(&result.result, &result.payload_owner),
        0
    );
    tokio::task::yield_now().await;
    assert_eq!(pool.used(), retained);
    drop(result);
    assert_eq!(pool.used(), 0);
    tasks.shutdown();
}

#[tokio::test]
async fn script_poll_rejects_presence_even_when_false_or_empty() {
    let (service, tasks, session) = script_fixture();
    let result = run_codemode_agent(
        &service,
        serde_json::from_value(json!({"code":"return 1"})).unwrap(),
        script_ctx(&session),
        AgentDelivery::default(),
        false,
    )
    .await
    .result;
    let task_id = task_handle_of(&result);
    for accepted in [
        json!({"eof":false,"screen":false,"raw":false}),
        json!({"input":null,"eof":null,"keys":null,"screen":null,"raw":null,"encoding":null}),
        json!({"keys":[]}),
        json!({"keys":[],"keyDelayMs":150}),
    ] {
        let mut request = json!({"action":"poll","taskId":task_id,"waitMs":0});
        request
            .as_object_mut()
            .unwrap()
            .extend(accepted.as_object().unwrap().clone());
        let ok = exec_agent_json(
            &service,
            request,
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        assert_eq!(ok.is_error, Some(false), "{ok:?}");
        assert!(ok.structured_content.is_none());
    }
    for fields in [
        json!({"input":""}),
        json!({"eof":true}),
        json!({"keys":["Enter"]}),
        json!({"keyDelayMs":0}),
        json!({"cols":80}),
        json!({"rows":24}),
        json!({"screen":true}),
        json!({"raw":true}),
        json!({"encoding":"utf-8"}),
        json!({"returnWhen":{"screenContains":["x"]}}),
    ] {
        let mut request = json!({"action":"poll","taskId":task_id,"waitMs":0});
        request
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let result = exec_agent_json(
            &service,
            request,
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        assert_eq!(result.is_error, Some(true), "{result:?}");
        assert!(result.structured_content.is_none());
        assert!(
            serde_json::to_string(&result.content)
                .unwrap()
                .contains("A codemode task takes no input")
        );
    }
    let result = exec_agent_json(
        &service,
        json!({"action":"transcript","taskId":task_id}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(result.structured_content.is_none());
    let content = serde_json::to_string(&result.content).unwrap();
    assert!(content.contains("has no terminal"), "{content}");
    tasks.shutdown();
}

#[tokio::test]
async fn capacity_refusals_mark_agent_results_as_overload() {
    for script in [false, true] {
        let tasks = Tasks::new(tasks::Limits {
            max_running: if script { 1 } else { 0 },
            max_scripts: 0,
            ..tasks::Limits::OFF
        })
        .unwrap();
        let service = Arc::new(Service::new(Arc::clone(&tasks), false));
        let session = Session::new(
            "capacity".into(),
            "capacity".into(),
            Arc::new(LaunchContext::current().unwrap()),
        );
        let result = if script {
            run_codemode_agent(
                &service,
                serde_json::from_value(json!({"code": "return undefined;"})).unwrap(),
                script_ctx(&session),
                AgentDelivery::default(),
                false,
            )
            .await
        } else {
            exec_agent_json(
                &service,
                json!({"action": "start", "command": "true"}),
                script_ctx(&session),
                AgentDelivery::default(),
            )
            .await
        };
        assert!(tasks.all().is_empty());
        tasks.shutdown();
        assert_eq!(result.result.is_error, Some(true));
        assert!(result.overload, "{}", text_of(&result.result));
        assert!(result.task_meta.is_none());
    }
}

#[tokio::test]
async fn render_queue_delivers_once_or_yields_to_same_reader_kill() {
    let (service, tasks, session, entry) = finished_script("text('ready-once');").await;
    let task = tasks.all().pop().unwrap();
    let slots = Arc::new(Semaphore::new(2));
    let kill_slots = Arc::new(Semaphore::new(1));
    tokio::time::pause();
    for kill in [false, true] {
        let reader = entry.reader(None).unwrap();
        let handle = reader.handle(&task.id);
        let mut held = slots.acquire_many(2).await.unwrap();
        let request = |action: &str, slot| {
            exec_agent_json(
                &service,
                if action == "poll" {
                    json!({"action": action, "taskId": handle, "waitMs": 0})
                } else {
                    json!({"action": action, "taskId": handle})
                },
                script_ctx(&session),
                AgentDelivery {
                    daemon_ipc: Some(DaemonDelivery {
                        slot,
                        ipc_body_overhead: crate::ipc::result_body_overhead(1),
                    }),
                    ..Default::default()
                },
            )
        };
        let ordinary = [RenderSlot::new(&slots), RenderSlot::new(&slots)];
        let mut first = Box::pin(request("poll", &ordinary[0]));
        let mut second = Box::pin(request("poll", &ordinary[1]));
        for poll in [&mut first, &mut second]
            .into_iter()
            .take(if kill { 2 } else { 1 })
        {
            assert!(
                poll.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert!(reader.read_gate().try_lock_owned().is_err());
        assert!(reader.is_fresh());
        if kill {
            let lane = RenderSlot::new(&kill_slots);
            let started = tokio::time::Instant::now();
            let (_, killed) = tokio::join!(
                async {
                    for poll in [first, second] {
                        assert!(poll.await.overload);
                    }
                    assert_eq!(started.elapsed(), Duration::ZERO);
                },
                request("kill", &lane)
            );
            assert_eq!(killed.result.is_error, Some(false), "{:?}", killed.result);
            assert_eq!(text_of(&killed.result).matches("ready-once").count(), 1);
        } else {
            drop(held.split(1).unwrap());
            let delivered = first.await;
            assert_eq!(
                delivered.result.is_error,
                Some(false),
                "{:?}",
                delivered.result
            );
            assert_eq!(text_of(&delivered.result).matches("ready-once").count(), 1);
            let cursor = reader.read_gate().lock_owned().await.cursor;
            assert!(cursor > 0);
            drop(held);
            let next = second.await;
            assert_eq!(next.result.is_error, Some(false), "{:?}", next.result);
            assert!(!text_of(&next.result).contains("ready-once"));
            assert_eq!(reader.read_gate().lock_owned().await.cursor, cursor);
        }
    }
    tasks.shutdown();
}

#[tokio::test]
async fn busy_renderer_preserves_overload_and_task_recovery_metadata() {
    let (service, tasks, session, entry) = list_fixture().await;
    let task = tasks.all().pop().unwrap();
    let reader = entry.reader(Some("b005")).unwrap();
    let pool = crate::lease::BytePool::new(0);
    let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
    let slots = Arc::new(Semaphore::new(0));
    let slot = RenderSlot::new(&slots);
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let refused = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": reader.handle(&task.id), "waitMs": 0}),
        ctx,
        AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(5),
            }),
            ..Default::default()
        },
    )
    .await;
    tasks.shutdown();
    let text = text_of(&refused.result);
    assert!(refused.overload, "{text}");
    let meta = refused.task_meta.unwrap();
    assert_eq!(meta.bare_task_id, task.id);
    assert_eq!(
        meta.log_path,
        crate::files::path::display_path(&task.log_path)
    );
    assert!(text.contains("daemon is rendering other results"), "{text}");
    let recovery = "Do not resend input, keys, or resize.";
    assert!(text.contains(recovery), "{text}");
    assert!(reader.is_fresh());
    assert!(!entry.is_reported());
    assert_eq!(pool.used(), 0);
}

#[tokio::test]
async fn three_render_slot_pools_prevent_busy_ordinary_renders_from_starving_kill_or_list() {
    let (service, tasks, session) = script_fixture();
    let ((task, entry, reader), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "text('live-output'); await sleep(60000);".into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: Some(11),
            service: Arc::clone(&service),
            input_owner: Default::default(),
        },
        &session,
        "s001".into(),
    )
    .unwrap();
    let handle = reader.handle(&task.id);

    // Occupy both ordinary render slots (capacity 2), leaving independent kill (1) and list (1) free.
    let render_pool = Arc::new(Semaphore::new(2));
    let kill_pool = Arc::new(Semaphore::new(1));
    let list_pool = Arc::new(Semaphore::new(1));
    let _held_ordinary = Arc::clone(&render_pool)
        .acquire_many_owned(2)
        .await
        .unwrap();
    assert_eq!(render_pool.available_permits(), 0);

    let busy_slot = RenderSlot::new(&render_pool);
    let mut poll_ctx = script_ctx(&session);
    poll_ctx.call_id = Some(12);
    let poll_refused = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": handle, "waitMs": 0}),
        poll_ctx,
        AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &busy_slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(12),
            }),
            ..Default::default()
        },
    )
    .await;
    assert!(poll_refused.overload, "{:?}", poll_refused.result);
    assert!(
        reader.read_gate().try_lock_owned().is_ok(),
        "render timeout must release the reader gate for kill"
    );

    // Independent list pool succeeds without waiting on ordinary render slots.
    let list_slot = RenderSlot::new(&list_pool);
    let mut list_ctx = script_ctx(&session);
    list_ctx.call_id = Some(13);
    let listed = exec_agent_json(
        &service,
        json!({"action": "list"}),
        list_ctx,
        AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &list_slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(13),
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(listed.result.is_error, Some(false), "{:?}", listed.result);
    assert!(text_of(&listed.result).contains(&task.id));
    drop(listed);
    drop(list_slot);
    assert_eq!(list_pool.available_permits(), 1);

    // Independent kill pool succeeds on the same reader handle while ordinary slots remain full.
    let kill_slot = RenderSlot::new(&kill_pool);
    let mut kill_ctx = script_ctx(&session);
    kill_ctx.call_id = Some(14);
    let killed = exec_agent_json(
        &service,
        json!({"action": "kill", "taskId": handle}),
        kill_ctx,
        AgentDelivery {
            daemon_ipc: Some(DaemonDelivery {
                slot: &kill_slot,
                ipc_body_overhead: crate::ipc::result_body_overhead(14),
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(killed.result.is_error, Some(false), "{:?}", killed.result);
    assert!(text_of(&killed.result).contains("[killed]"));
    drop(killed);
    drop(kill_slot);
    assert_eq!(kill_pool.available_permits(), 1);
    assert!(entry.is_reported());
    tasks.shutdown();
}

#[tokio::test]
async fn kill_narrow_window_reread_preserves_auto_detected_encoding() {
    let tasks = Tasks::new(crate::tasks::Limits::OFF).unwrap();
    let launch = Arc::new(
        LaunchContext::new(std::env::temp_dir(), Vec::new()).with_outbound_limit(90 * 1024),
    );
    let session = Session::new("kill-enc".into(), "kill-enc".into(), Arc::clone(&launch));
    let service = Service::new(Arc::clone(&tasks), false);

    // Emit >100 KiB of GBK text so kill narrows the window to <= 64 KiB and re-reads.
    let gbk_line = "中文自动编码检测输出行，用于测试强制缩窄窗口时保持编码一致。\n";
    let (gbk_bytes, _, had_unmapped) = encoding_rs::GBK.encode(gbk_line);
    assert!(!had_unmapped);
    let mut payload = Vec::new();
    while payload.len() < 110 * 1024 {
        payload.extend_from_slice(&gbk_bytes);
    }
    let (task, _, reader) = tasks.test_auto_encoding_task(&session, &payload);

    // Kill using the original reader with maxBytes > outbound_limit
    // so render_window_agent triggers the kill narrow-window re-read path.
    let killed = exec_agent_json(
        &service,
        json!({
            "action": "kill",
            "taskId": reader.handle(&task.id),
            "maxBytes": 200_000
        }),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    assert_ne!(
        killed.result.is_error,
        Some(true),
        "{}",
        text_of(&killed.result)
    );
    let killed_text = text_of(&killed.result);
    assert_eq!(
        killed_text.matches("kill output window narrowed").count(),
        1
    );
    assert!(
        killed_text.contains("read the log or poll the bare task ID"),
        "{killed_text}"
    );
    assert_eq!(reader.read_gate().lock().await.cursor, payload.len() as u64);
    assert!(
        killed_text.contains("output auto-decoded as GBK; pass encoding to override"),
        "{killed_text}"
    );
    assert!(
        killed_text.contains("中文自动编码检测输出行"),
        "{killed_text}"
    );

    tasks.shutdown();
}
