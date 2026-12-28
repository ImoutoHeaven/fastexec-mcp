use super::*;

#[tokio::test]
async fn cancellation_after_preparation_preserves_unread_output_and_attachments() {
    let (service, tasks, session, entry) =
        finished_script(&format!("text('retry'); attach({});", json!(pixel_url()))).await;
    let reader = entry.reader(Some("9999")).unwrap();
    let request = json!({"action":"poll", "taskId":reader.handle(&tasks.all()[0].id), "waitMs":0});
    for cancel_token in [true, false] {
        let mut ctx = script_ctx(&session);
        let prepared = service
            .exec_core(
                serde_json::from_value(request.clone()).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            )
            .await
            .unwrap();
        let mut delivery = AgentDelivery::default();
        if cancel_token {
            ctx.cancel.cancel();
        } else {
            delivery.claim_response = Some(&|| false);
        }
        let refused = finish_exec_agent(&service, Ok(prepared), &ctx, &delivery).await;
        assert_eq!(refused.result.is_error, Some(true));
        assert!(text_of(&refused.result).contains("Cancelled"));
        let state = reader.read_gate().lock_owned().await;
        assert_eq!((state.cursor, state.attachments_seen), (0, 0));
        assert!(reader.is_fresh());
        assert!(!entry.is_reported());
    }
    let delivered = exec_agent_json(
        &service,
        request,
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    assert_eq!(delivered.result.is_error, Some(false));
    assert!(text_of(&delivered.result).starts_with("retry"));
    assert_eq!(image_count(&delivered.result), 1);
    assert!(!reader.is_fresh());
    assert!(entry.is_reported());
    tasks.shutdown();
}

#[cfg(unix)]
#[tokio::test]
async fn cancellation_keeps_attachment_worker_memory_and_reader_pinned() {
    use crate::service::core::PreparedSnapshot;
    use std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt};
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let pool = crate::lease::BytePool::new(1 << 20);
    let launch = Arc::new(
        crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new())
            .with_memory(Arc::clone(&pool)),
    );
    let session = Session::new("pack-cancel".into(), "pack-cancel".into(), launch);
    let result = run_codemode_agent(
        &service,
        serde_json::from_value(
            json!({"code": format!("attach({})", json!(pixel_url())), "maxBytes": 100}),
        )
        .unwrap(),
        script_ctx(&session),
        AgentDelivery::default(),
        false,
    )
    .await
    .result;
    assert_eq!(result.is_error, Some(false), "{result:?}");
    let handle = task_handle_of(&result);
    let (id, _) = parse_handle(&handle).unwrap();
    let id = id.to_owned();
    drop(result);
    let task = tasks.find(&id).unwrap();
    // Caller report and metadata may release on cancellation; the blocked worker
    // must keep its own buffers charged.
    let report_charge = {
        let before = pool.used();
        let report = task.script().unwrap().report(&pool, None).unwrap();
        let charge = pool.used() - before;
        drop(report);
        assert_eq!(pool.used(), before);
        charge
    };
    let metadata_charge = {
        let before = pool.used();
        let mut metadata = PreparedSnapshot::new(&task, &session.launch, Action::Poll)
            .await
            .unwrap();
        metadata
            .refresh(&task, &session.launch, Action::Poll, 0)
            .unwrap();
        let charge = pool.used() - before;
        assert!(charge > 0);
        drop(metadata);
        assert_eq!(pool.used(), before);
        charge
    };
    let path = task.attachment_path(1, "image/png");
    let original = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let entry = session.entry(&task);
    let reader = entry.reader(Some("9999")).unwrap();
    let request =
        json!({"action": "poll", "taskId": format!("{id}.9999"), "waitMs": 0, "maxBytes": 100});
    let cancel = CancellationToken::new();
    let cancelled = cancel.clone();
    let running_service = Arc::clone(&service);
    let running_session = Arc::clone(&session);
    let response = tokio::spawn(async move {
        let mut ctx = script_ctx(&running_session);
        ctx.cancel = cancelled;
        exec_agent_json(&running_service, request, ctx, AgentDelivery::default())
            .await
            .result
    });
    // Opening the writer succeeds only once the packing worker has opened the FIFO.
    // Keep it empty so the real worker remains blocked in its attachment read.
    let writer = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK)
                .open(&path)
            {
                Ok(file) => break file,
                Err(error) if error.raw_os_error() == Some(libc::ENXIO) => {
                    tokio::time::sleep(Duration::from_millis(5)).await
                }
                Err(error) => panic!("{error}"),
            }
        }
    })
    .await
    .unwrap();
    let held = pool.used();
    assert!(held > report_charge + metadata_charge);
    cancel.cancel();
    let cancelled = tokio::time::timeout(Duration::from_secs(5), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.is_error, Some(true));
    assert_eq!(
        pool.used(),
        held - report_charge - metadata_charge,
        "only the caller's report and metadata may release before the blocking worker exits"
    );
    assert!(reader.read_gate().try_lock_owned().is_err());
    drop(writer);
    let state = tokio::time::timeout(Duration::from_secs(5), reader.read_gate().lock_owned())
        .await
        .unwrap();
    assert_eq!(state.cursor, 0);
    assert_eq!(state.attachments_seen, 0);
    assert!(reader.is_fresh());
    assert_eq!(pool.used(), 0);
    drop(state);
    std::fs::remove_file(&path).unwrap();
    std::fs::write(&path, original).unwrap();
    tasks.shutdown();
}

fn medium_png() -> Vec<u8> {
    let mut png = base64::engine::general_purpose::STANDARD
        .decode(pixel_url().split_once(',').unwrap().1)
        .unwrap();
    png.resize(1600, 0);
    png
}

async fn add_background_task(
    service: &Arc<Service>,
    tasks: &Arc<Tasks>,
    session: &Arc<Session>,
    running: bool,
) -> (String, Arc<TaskEntry>) {
    let ((noticed, background, _), _) = crate::codemode::spawn_script(
        tasks,
        crate::codemode::ScriptSpawnArgs {
            code: if running {
                "await sleep(60000);"
            } else {
                "return undefined;"
            }
            .into(),
            language: crate::codemode::control::Language::Js,
            session_id: None,
            launch: Arc::clone(&session.launch),
            kill_after_ms: None,
            transfer: false,
            call_id: None,
            service: Arc::clone(service),
            input_owner: Default::default(),
        },
        session,
        "meta".into(),
    )
    .unwrap();
    if !running {
        tokio::time::timeout(
            Duration::from_secs(5),
            noticed.done().wait_for(|done| *done),
        )
        .await
        .unwrap()
        .unwrap();
    }
    (noticed.id.clone(), background)
}

#[tokio::test]
async fn a_temporary_footer_cannot_permanently_skip_a_fitting_attachment() {
    let (service, tasks, session, entry) = finished_script("return undefined;").await;
    let task = tasks.all().pop().unwrap();
    tasks
        .store_attachment(
            &task,
            crate::media::MediaKind::Image,
            "image/png",
            &medium_png(),
        )
        .unwrap();
    let delivery = AgentDelivery::default();
    let request =
        |suffix| json!({"action":"poll", "taskId":format!("{}.{suffix}", task.id), "waitMs":0});
    let full = exec_agent_json(
        &service,
        request("7777"),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    let limit = crate::render::budget::measure_outbound_len(&delivery, &full.result).unwrap();
    assert_eq!(image_count(&full.result), 1);
    let (id, notice) = add_background_task(&service, &tasks, &session, false).await;
    let launch = Arc::new(session.launch.for_session().with_outbound_limit(limit));
    let reader = entry.reader(Some("9999")).unwrap();
    for attempt in 0..2 {
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let reply = exec_agent_json(&service, request("9999"), ctx, AgentDelivery::default()).await;
        let text = text_of(&reply.result);
        assert_eq!(reply.result.is_error, Some(false), "{text}");
        assert!(!text.contains("skipped"), "{text}");
        assert_eq!(text.contains(&id), attempt == 0);
        assert!(notice.is_reported());
        assert_eq!(image_count(&reply.result), attempt);
        assert_eq!(
            reader.read_gate().lock_owned().await.attachments_seen,
            attempt
        );
    }
    // A running notice can repeat indefinitely. Send the attachment first,
    // then show the running task on the next poll.
    let (id, notice) = add_background_task(&service, &tasks, &session, true).await;
    for images in [1, 0] {
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let reply = exec_agent_json(&service, request("8888"), ctx, AgentDelivery::default()).await;
        let text = text_of(&reply.result);
        assert_eq!(image_count(&reply.result), images, "{text}");
        assert_eq!(text.contains(&id), images == 0);
        assert!(!notice.is_reported());
    }
    tasks.find(&id).unwrap().kill().unwrap();
    tasks.shutdown();
}

#[tokio::test]
async fn daemon_batches_leave_room_for_the_queue_notice_at_the_endpoint() {
    let (service, tasks, session, entry) = finished_script("return undefined;").await;
    let task = tasks.all().pop().unwrap();
    let png = medium_png();
    let add = || {
        tasks
            .store_attachment(&task, crate::media::MediaKind::Image, "image/png", &png)
            .unwrap()
    };
    let count = 128;
    for _ in 0..count {
        add();
    }
    let slots = Arc::new(Semaphore::new(1));
    let overhead = crate::ipc::result_body_overhead(1);
    let poll = async |suffix: &str, launch: &Arc<LaunchContext>, daemon: bool| {
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(launch);
        let slot = RenderSlot::new(&slots);
        let delivery = AgentDelivery {
            daemon_ipc: daemon.then_some(DaemonDelivery {
                slot: &slot,
                ipc_body_overhead: overhead,
            }),
            ..Default::default()
        };
        exec_agent_json(
            &service,
            json!({"action":"poll", "taskId":format!("{}.{suffix}", task.id), "waitMs":0, "maxBytes":100}),
            ctx, delivery,
        ).await
    };
    let estimate = |result: &CallToolResult| {
        let wire = crate::lease::json_len(result).unwrap() + overhead + 4;
        let blocks = image_count(result);
        let base64 = blocks * base64::encoded_len(png.len(), true).unwrap();
        crate::lease::endpoint_media_peak(wire, base64, blocks)
    };
    let baseline = poll("7777", &session.launch, true).await;
    assert_eq!(image_count(&baseline.result), count);
    let pool = crate::lease::BytePool::new(estimate(&baseline.result));
    drop(baseline);
    let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
    // With one more image, the old prefix now needs a queue warning.
    add();
    let direct = poll("8888", &launch, false).await;
    assert_eq!(image_count(&direct.result), count + 1);
    drop(direct);
    let reader = entry.reader(Some("9999")).unwrap();
    let mut seen = 0;
    for attempt in 0..2 {
        let reply = poll("9999", &launch, true).await;
        let text = text_of(&reply.result);
        let delivered = image_count(&reply.result);
        assert!(delivered > 0 && delivered < count, "{text}");
        assert!(estimate(&reply.result) <= pool.limit());
        assert!(text.contains(&format!("Attached: #{} ", seen + 1)));
        assert_eq!(text.contains("remain queued"), attempt == 0);
        assert!(!text.contains("skipped"));
        seen += delivered;
        assert_eq!(reader.read_gate().lock_owned().await.attachments_seen, seen);
    }
    assert_eq!(seen, count + 1);
    assert_eq!(pool.used(), 0);
    tasks.shutdown();
}

#[tokio::test]
async fn http_polls_deliver_a_contiguous_prefix_under_the_same_attachment_budget() {
    for show_notice in [false, true] {
        check_http_prefix(show_notice).await;
    }
}

async fn check_http_prefix(show_notice: bool) {
    let (service, tasks, session, entry) = finished_script("return undefined;").await;
    let task = tasks.all().pop().unwrap();
    let png = medium_png();
    let count = 256;
    for _ in 0..count {
        tasks
            .store_attachment(&task, crate::media::MediaKind::Image, "image/png", &png)
            .unwrap();
    }
    let pool = crate::lease::BytePool::new(2 << 20);
    let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
    let reader = entry.reader(Some("9999")).unwrap();
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let request = json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0});
    // All base64 bodies fit, but their MIME strings and visible receipts don't.
    let room = count * base64::encoded_len(png.len(), true).unwrap() + 4096;
    let mut seen = 0;
    let notice = if show_notice {
        Some(add_background_task(&service, &tasks, &session, false).await)
    } else {
        None
    };
    for refuse in [true, false, false] {
        let prepared = service
            .exec_core(
                serde_json::from_value(request.clone()).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            )
            .await
            .unwrap();
        let held = pool.try_acquire(pool.limit() - pool.used() - room).unwrap();
        let delivery = AgentDelivery {
            http_response: true,
            claim_response: if refuse { Some(&|| false) } else { None },
            ..Default::default()
        };
        let reply = finish_exec_agent(&service, Ok(prepared), &ctx, &delivery).await;
        let text = text_of(&reply.result);
        if refuse {
            assert!(text.contains("Cancelled"), "{text}");
            if let Some((_, notice)) = &notice {
                assert!(!notice.is_reported());
            }
            assert!(session.claim_outside().is_claimed());
            assert_eq!(reader.read_gate().lock_owned().await.attachments_seen, 0);
            drop((reply, held));
            assert_eq!(pool.used(), 0);
            continue;
        }
        assert_eq!(reply.result.is_error, Some(false), "{text}");
        if let Some((id, notice)) = &notice {
            assert_eq!(text.contains(id), seen == 0);
            assert!(notice.is_reported());
        }
        let delivered = image_count(&reply.result);
        assert!(delivered > 0);
        assert!(text.contains(&format!("Attached: #{} ", seen + 1)));
        seen += delivered;
        assert_eq!(reader.read_gate().lock_owned().await.attachments_seen, seen);
        assert_eq!(text.contains("remain queued"), seen < count);
        let payload = result_payload_capacity(&reply.result);
        assert!(payload <= room);
        assert_eq!(pool.used() - held.bytes(), payload);
        drop((reply, held));
        assert_eq!(pool.used(), 0);
    }
    assert_eq!(seen, count);
    tasks.shutdown();
}

#[tokio::test]
async fn the_first_attachment_and_pending_notices_can_take_separate_polls() {
    let (service, tasks, session, entry) = finished_script("return undefined;").await;
    let task = tasks.all().pop().unwrap();
    tasks
        .store_attachment(
            &task,
            crate::media::MediaKind::Image,
            "image/png",
            &medium_png(),
        )
        .unwrap();
    let (id, notice) = add_background_task(&service, &tasks, &session, false).await;
    service
        .event_bus
        .publish_external(crate::events::ExternalEventInput {
            event_type: None,
            source: "build".into(),
            topic: None,
            name: "finished".into(),
            event_id: "attachment-batch".into(),
            timestamp: None,
            data: json!({}),
        })
        .unwrap();
    // The completed task fits alone. Its workspace cannot coexist with the image.
    let bytes = 256 + 128 + tasks.find(&id).unwrap().id.capacity();
    let room = crate::service::core::metadata_workspace_bytes(bytes) + 1024;
    let pool = crate::lease::BytePool::new(2 << 20);
    let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
    let reader = entry.reader(Some("9999")).unwrap();
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let request = json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0});
    for attempt in 0..5 {
        let prepared = service
            .exec_core(
                serde_json::from_value(request.clone()).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            )
            .await
            .unwrap();
        let held = pool.try_acquire(pool.available() - room).unwrap();
        let delivery = AgentDelivery {
            http_response: true,
            claim_response: if attempt == 0 { Some(&|| false) } else { None },
            ..Default::default()
        };
        let reply = finish_exec_agent(&service, Ok(prepared), &ctx, &delivery).await;
        let text = text_of(&reply.result);
        assert!(!reply.overload, "{text}");
        assert_eq!(text.contains("Cancelled"), attempt == 0, "{text}");
        assert_eq!(
            image_count(&reply.result),
            usize::from(attempt == 1),
            "{text}"
        );
        assert_eq!(text.contains(&id), attempt == 2, "{text}");
        assert_eq!(text.contains("External events:"), attempt == 3, "{text}");
        assert_eq!(notice.is_reported(), attempt >= 2);
        assert_eq!(session.claim_outside().is_claimed(), attempt < 2);
        assert_eq!(
            reader.read_gate().lock_owned().await.attachments_seen,
            usize::from(attempt > 0)
        );
        drop((reply, held));
        assert_eq!(pool.used(), 0);
    }
    tasks.shutdown();
}

#[tokio::test]
async fn a_single_attachment_fits_its_measured_read_and_delivery_peak() {
    for (kind, mime, bytes) in [
        (crate::media::MediaKind::Image, "image/png", medium_png()),
        (
            crate::media::MediaKind::Document,
            "application/pdf",
            b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n".to_vec(),
        ),
    ] {
        let (service, tasks, session, entry) = finished_script("return undefined;").await;
        let task = &tasks.all()[0];
        let meta = tasks.store_attachment(task, kind, mime, &bytes).unwrap();
        let pool = crate::lease::BytePool::new(2 << 20);
        let launch = Arc::new(session.launch.for_session().with_memory(Arc::clone(&pool)));
        let slots = Arc::new(Semaphore::new(1));
        let slot = RenderSlot::new(&slots);
        for delivery in [
            AgentDelivery {
                http_response: true,
                ..Default::default()
            },
            AgentDelivery::default(),
            AgentDelivery {
                daemon_ipc: Some(DaemonDelivery {
                    slot: &slot,
                    ipc_body_overhead: crate::ipc::result_body_overhead(1),
                }),
                ..Default::default()
            },
        ] {
            let mut peak = 0;
            for shortage in [None, Some(1), Some(0)] {
                let reader = entry.reader(None).unwrap();
                let mut ctx = script_ctx(&session);
                ctx.launch = Some(&launch);
                let request =
                    json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0});
                let prepared = service
                    .exec_core(
                        serde_json::from_value(request).unwrap(),
                        ExecPolicy::AGENT,
                        Consumer::Agent,
                        &mut ctx,
                        None,
                    )
                    .await
                    .unwrap();
                let held = shortage.map(|missing| {
                    pool.try_acquire(pool.limit() - pool.used() - (peak - missing))
                        .unwrap()
                });
                let reply = finish_exec_agent(&service, Ok(prepared), &ctx, &delivery).await;
                assert_eq!(
                    reply.overload,
                    shortage == Some(1),
                    "{kind:?} HTTP={} daemon={} peak={peak} shortage={shortage:?}",
                    delivery.http_response,
                    delivery.daemon_ipc.is_some()
                );
                if reply.overload {
                    assert_eq!(reader.read_gate().lock_owned().await.attachments_seen, 0);
                } else {
                    assert_eq!(reply.result.content.len(), 2);
                    assert_eq!(reader.read_gate().lock_owned().await.attachments_seen, 1);
                    let wire = if delivery.http_response {
                        0
                    } else {
                        crate::render::budget::frame_lengths(&delivery, &reply.result)
                            .unwrap()
                            .1
                    };
                    let expected = result_payload_capacity(&reply.result) + wire;
                    assert_eq!(
                        pool.used() - held.as_ref().map_or(0, Lease::bytes),
                        expected
                    );
                    let measured = expected.max(meta.base64_len + bytes.len());
                    if shortage.is_none() {
                        peak = measured;
                    } else {
                        assert_eq!(peak, measured);
                    }
                }
                drop((reply, held));
                assert_eq!(pool.used(), 0);
            }
        }
        tasks.shutdown();
    }
}

#[tokio::test]
async fn eof_poll_measures_the_first_attachment_and_skip_notice_without_a_footer() {
    let (service, tasks, session, entry) = finished_script("return undefined;").await;
    let task = &tasks.all()[0];
    let reader = entry.reader(Some("9999")).unwrap();
    let request = json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0});
    let png = medium_png();

    for deliver in [true, false] {
        let empty = exec_agent_json(
            &service,
            request.clone(),
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        assert_eq!(empty.is_error, Some(false));
        let measure = |result: &CallToolResult| {
            crate::render::budget::measure_outbound_len(&AgentDelivery::default(), result).unwrap()
        };
        let attachment = tasks
            .store_attachment(task, crate::media::MediaKind::Image, "image/png", &png)
            .unwrap();
        if !deliver {
            // A queue reminder fits here but the skip notice does not. Refuse without
            // moving the watermark so a larger frame can still report this item.
            let launch = Arc::new(
                session
                    .launch
                    .for_session()
                    .with_outbound_limit(measure(&empty) + 128),
            );
            let mut ctx = script_ctx(&session);
            ctx.launch = Some(&launch);
            let refused =
                exec_agent_json(&service, request.clone(), ctx, AgentDelivery::default()).await;
            let text = text_of(&refused.result);
            assert!(refused.overload && text.contains("frame limit"), "{text}");
            assert_eq!(
                reader.read_gate().lock_owned().await.attachments_seen,
                attachment.index - 1
            );
        }
        let path_len = crate::files::path::display_path(&attachment.path).len();
        // Leave room for one image or just its warning, but not a full background footer.
        let limit = measure(&empty)
            + if deliver {
                // Keep 128 bytes of slack for changes in the status line.
                attachment.base64_len + 3 * path_len + 256 + 128
            } else {
                path_len + 320
            };
        let launch = Arc::new(session.launch.for_session().with_outbound_limit(limit));
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let result = exec_agent_json(&service, request.clone(), ctx, AgentDelivery::default())
            .await
            .result;
        let text = text_of(&result);
        assert_eq!(result.is_error, Some(false), "{text}");
        assert!(measure(&result) <= limit);
        assert_eq!(image_count(&result), usize::from(deliver), "{text}");
        assert_eq!(
            text.contains("attachment #2") && text.contains("exceeds"),
            !deliver,
            "{text}"
        );
        assert!(!text.contains("remain queued"), "{text}");
        assert_eq!(
            reader.read_gate().lock_owned().await.attachments_seen,
            attachment.index
        );
    }
    tasks.shutdown();
}

#[tokio::test]
async fn eviction_after_preparation_warns_once_for_unavailable_attachments() {
    let png = medium_png();
    for (action, limit, delivered) in [("poll", 4600, 1), ("kill", 4600, 1), ("kill", 2048, 0)] {
        let (service, tasks, session, entry) = finished_script("return undefined;").await;
        let task = &tasks.all()[0];
        for _ in 0..2 {
            tasks
                .store_attachment(task, crate::media::MediaKind::Image, "image/png", &png)
                .unwrap();
        }
        let reader = entry.reader(Some("9999")).unwrap();
        let handle = reader.handle(&task.id);
        let launch = Arc::new(session.launch.for_session().with_outbound_limit(limit));
        let mut ctx = script_ctx(&session);
        ctx.launch = Some(&launch);
        let prepared = service
            .exec_core(
                serde_json::from_value(json!({"action":action, "taskId":handle})).unwrap(),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut ctx,
                None,
            )
            .await
            .unwrap();
        // Preparation pinned both files, but only this reply can still deliver them.
        tasks.evict_log(task);
        let result = finish_exec_agent(&service, Ok(prepared), &ctx, &AgentDelivery::default())
            .await
            .result;
        let text = text_of(&result);
        assert_eq!(result.is_error, Some(false), "{text}");
        assert_eq!(image_count(&result), delivered, "{text}");
        assert_eq!(
            reader.read_gate().lock_owned().await.attachments_seen,
            delivered
        );
        assert_eq!(text.matches("evicted under").count(), 1, "{text}");
        assert!(
            text.contains("remaining stored attachments are unavailable"),
            "{text}"
        );
        assert!(!text.contains("poll taskId"), "{text}");

        let next = exec_agent_json(
            &service,
            json!({"action":"poll", "taskId":handle, "waitMs":0}),
            script_ctx(&session),
            AgentDelivery::default(),
        )
        .await
        .result;
        let text = text_of(&next);
        assert_eq!(image_count(&next), 0);
        assert_eq!(text.matches("evicted under").count(), 1, "{text}");
        assert!(
            text.contains("stored output and attachments are unavailable"),
            "{text}"
        );
        assert_eq!(
            reader.read_gate().lock_owned().await.attachments_seen,
            delivered
        );
        tasks.shutdown();
    }
}

#[tokio::test]
async fn codemode_attachments_deliver_all_without_count_cap_and_reattach_on_bare_id() {
    let (service, tasks, session) = script_fixture();
    let code = format!("for(let i=0;i<6;i++) attach({});", json!(pixel_url()));
    let result = run_codemode_agent(
        &service,
        serde_json::from_value(json!({
            "code": code, "maxBytes": 100, "truncate": "tail",
        }))
        .unwrap(),
        script_ctx(&session),
        AgentDelivery::default(),
        false,
    )
    .await
    .result;
    assert_eq!(result.is_error, Some(false), "{result:?}");
    assert!(result.structured_content.is_none());
    assert_eq!(image_count(&result), 6, "{result:?}");
    let text = text_of(&result);
    assert!(text.contains("Attached: "), "{text}");
    for idx in 1..=6 {
        assert!(text.contains(&format!("#{idx} (image/png,")), "{text}");
    }
    let handle = task_handle_of(&result);
    let empty = exec_agent_json(
        &service,
        json!({"action":"poll","taskId":handle,"waitMs":0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(empty.structured_content.is_none());
    assert_eq!(image_count(&empty), 0);
    let bare = parse_handle(&handle).unwrap().0;
    let reread = exec_agent_json(
        &service,
        json!({"action":"poll","taskId":bare,"waitMs":0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(reread.structured_content.is_none());
    assert_eq!(image_count(&reread), 6);
    let reread_text = text_of(&reread);
    assert!(reread_text.contains("Attached: "), "{reread_text}");
    for idx in 1..=6 {
        assert!(
            reread_text.contains(&format!("#{idx} (image/png,")),
            "{reread_text}"
        );
    }
    tasks.shutdown();
}

#[tokio::test]
async fn codemode_greedy_packing_eof_continuation_identical_dedup_and_single_oversize_skip() {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    // Tight 4600-byte outbound frame limit: fits ONE ~1600-byte PNG (~2136 B b64) per response,
    // refuses two together, and skips a single ~3600-byte PNG (~4800 B b64 > 4600 B solo cap).
    let launch = Arc::new(
        crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new()).with_outbound_limit(4600),
    );
    let session = Session::new("pack-test".into(), "pack-test".into(), launch);

    let base_png = base64::engine::general_purpose::STANDARD
        .decode(pixel_url().split_once(',').unwrap().1)
        .unwrap();
    let mut medium_png = base64::engine::general_purpose::STANDARD
        .decode(pixel_url().split_once(',').unwrap().1)
        .unwrap();
    medium_png.resize(1600, 0);
    let mut huge_png = base_png.clone();
    huge_png.resize(3600, 0);

    let med_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&medium_png)
    );
    let huge_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&huge_png)
    );
    let small_url = pixel_url();

    // Attach TWO byte-identical medium PNGs (#1 and #2), ONE oversized PNG (#3), and ONE small PNG (#4).
    let code = format!(
        "text('done-line'); attach({med_url:?}); attach({med_url:?}); attach({huge_url:?}); attach({small_url:?});"
    );
    let first = run_codemode_agent(
        &service,
        serde_json::from_value(json!({"code": code})).unwrap(),
        script_ctx(&session),
        AgentDelivery::default(),
        false,
    )
    .await
    .result;
    assert_eq!(first.is_error, Some(false), "{first:?}");
    assert!(first.structured_content.is_none());
    assert_eq!(image_count(&first), 1);
    let t1 = text_of(&first);
    assert!(t1.contains("done-line"), "{t1}");
    assert!(t1.contains("[exited 0]"), "{t1}");
    assert!(t1.contains("Attached: #1 (image/png, 1600 B)"), "{t1}");
    let handle = task_handle_of(&first);

    // Text is ALREADY at EOF: inputless poll #1 delivers identical attachment #2!
    let second = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": handle, "waitMs": 0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(second.is_error, Some(false), "{second:?}");
    assert!(second.structured_content.is_none());
    assert_eq!(image_count(&second), 1);
    let t2 = text_of(&second);
    assert!(t2.contains("Attached: #2 (image/png, 1600 B)"), "{t2}");

    // Inputless poll #2: attachment #3 exceeds the 4600-byte outbound frame limit on its own,
    // so it emits a visible degradation receipt naming #3 and advances straight through to #4!
    let third = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": handle, "waitMs": 0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(third.is_error, Some(false), "{third:?}");
    assert!(third.structured_content.is_none());
    assert_eq!(image_count(&third), 1);
    let t3 = text_of(&third);
    assert!(t3.contains("Attached: #4 (image/png,"), "{t3}");
    let combined = format!("{t1}\n{t2}\n{t3}");
    assert_eq!(
        combined
            .lines()
            .filter(|line| line.contains("attachment #3") && line.contains("exceeds"))
            .count(),
        1,
        "{combined}"
    );

    // Inputless poll #3: nothing left.
    let fourth = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": handle, "waitMs": 0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(fourth.structured_content.is_none());
    assert_eq!(image_count(&fourth), 0);

    // Re-attach via bare taskId: visible `Attached: #<index>` summary!
    let bare = parse_handle(&handle).unwrap().0;
    let p1 = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": bare, "waitMs": 0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(p1.structured_content.is_none());
    let p1_text = p1.content[0].as_text().unwrap().text.clone();
    assert!(
        p1_text.contains("Attached: #1 (image/png, 1600 B)"),
        "{p1_text}"
    );

    // Corrupted attachment size leaves fresh reader uncommitted until restored.
    let att1_path = tasks.find(bare).unwrap().attachment_path(1, "image/png");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&att1_path)
        .unwrap()
        .set_len(1599)
        .unwrap();
    let fresh_req = json!({"action": "poll", "taskId": format!("{bare}.9999"), "waitMs": 0});
    let reader = session
        .entry(&tasks.find(bare).unwrap())
        .reader(Some("9999"))
        .unwrap();
    let memory = crate::lease::BytePool::new(2 << 20);
    let launch = Arc::new(
        session
            .launch
            .for_session()
            .with_memory(Arc::clone(&memory)),
    );
    let mut ctx = script_ctx(&session);
    ctx.launch = Some(&launch);
    let slots = Arc::new(Semaphore::new(1));
    let prepared = service
        .exec_core(
            serde_json::from_value(fresh_req.clone()).unwrap(),
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut ctx,
            Some(&RenderSlot::new(&slots)),
        )
        .await
        .unwrap();
    let mut next_read = Box::pin(reader.read_gate().lock_owned());
    let observed = ReadWake::observe(&memory, &slots, next_read.as_mut());
    let changed = finish_exec_agent(&service, Ok(prepared), &ctx, &AgentDelivery::default())
        .await
        .result;
    assert!(observed.woken.load(Ordering::Acquire));
    assert_eq!(observed.used.load(Ordering::Relaxed), 0);
    assert_eq!(observed.permits.load(Ordering::Relaxed), 1);
    drop(next_read.await);
    assert_eq!(changed.is_error, Some(true));
    assert!(changed.structured_content.is_none());
    assert!(
        serde_json::to_string(&changed.content)
            .unwrap()
            .contains("attachment size changed")
    );
    std::fs::write(&att1_path, &medium_png).unwrap();
    let recovered = exec_agent_json(
        &service,
        fresh_req,
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert!(recovered.structured_content.is_none());
    assert_eq!(image_count(&recovered), 1);
    tasks.shutdown();
}

#[tokio::test]
async fn kill_defers_queue_head_oversize_attachment_until_subsequent_poll_skips_it() {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let launch = Arc::new(
        crate::env::LaunchContext::new(std::env::temp_dir(), Vec::new()).with_outbound_limit(4600),
    );
    let session = Session::new("kill-oversize".into(), "kill-oversize".into(), launch);

    let mut huge_png = base64::engine::general_purpose::STANDARD
        .decode(pixel_url().split_once(',').unwrap().1)
        .unwrap();
    huge_png.resize(3600, 0);
    let huge_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&huge_png)
    );
    let small_url = pixel_url();

    let ((task, entry, reader), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: format!("attach({huge_url:?}); attach({small_url:?}); await sleep(60000);"),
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
        "k001".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while task.unseen_attachments(0).len() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    let handle = reader.handle(&task.id);
    let killed = exec_agent_json(
        &service,
        json!({"action": "kill", "taskId": handle}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(killed.is_error, Some(false), "{killed:?}");
    assert_eq!(image_count(&killed), 0);
    {
        let state = reader.read_gate().lock_owned().await;
        assert_eq!(
            state.attachments_seen, 0,
            "kill must never advance attachments_seen past a queue-head oversize attachment"
        );
    }
    assert!(entry.is_reported());

    // Subsequent inputless poll skips queue-head #1 with a degradation warning and delivers #2.
    let polled = exec_agent_json(
        &service,
        json!({"action": "poll", "taskId": handle, "waitMs": 0}),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(polled.is_error, Some(false), "{polled:?}");
    assert_eq!(image_count(&polled), 1);
    let text = text_of(&polled);
    assert!(
        text.contains("attachment #1") && text.contains("exceeds"),
        "{text}"
    );
    assert!(text.contains("Attached: #2 (image/png,"), "{text}");
    tasks.shutdown();
}

#[tokio::test]
async fn publish_transfer_formats_agent_result_and_retains_input_owner() {
    let pool = crate::lease::BytePool::new(64);
    let launch = || {
        Arc::new(crate::env::LaunchContext::new(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")),
            Vec::new(),
        ))
    };
    let table = Arc::new(crate::transfer::Transfers::new());

    for (path, expect_err, snippet) in [
        ("Cargo.toml", false, "bytes"),
        (
            "missing-transfer-target.bin",
            false,
            "does not exist yet; a PUT creates it",
        ),
        (".", true, "it is a directory"),
    ] {
        let result = super::files::publish_transfer(
            crate::transfer::Request { path: path.into() },
            launch(),
            &table,
            "http://localhost/",
            crate::lease::Owner::new(pool.try_acquire(64).unwrap()),
        )
        .await;
        assert_eq!(
            result.result.is_error,
            Some(expect_err),
            "{:?}",
            result.result
        );
        assert!(result.result.structured_content.is_none());
        assert!(
            text_of(&result.result).contains(snippet),
            "{}",
            text_of(&result.result)
        );
        assert_eq!(pool.used(), 64);
        drop(result);
        assert_eq!(pool.used(), 0);
    }
}
