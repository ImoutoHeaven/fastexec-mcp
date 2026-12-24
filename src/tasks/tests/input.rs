use super::*;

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
            lock(task.terminal.as_ref().unwrap())
                .live
                .process(b"\x1b[?1l", Instant::now(), None);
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
fn cancelled_before_enqueue_preserves_pipe_stdin() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let (task, _) = make_synthetic_process_task(&tasks, &session, "cat", None, None, false);
    let cancel = CancellationToken::new();
    cancel.cancel();
    let send = |bytes, eof| runtime.block_on(task.send(bytes, eof, &cancel, Default::default()));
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
        snap.input_warning
            .as_deref()
            .is_some_and(|w| w.starts_with("stdin closed after ") && w.ends_with(" of 4096 bytes")),
        "{:?}",
        snap.input_warning
    );
    assert!(snap.input_error.is_none(), "{:?}", snap.input_error);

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
    write::answer_program(&task, &input_tx, b"\x1b[1;1R".to_vec());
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
fn resolve_pty_warning_covers_all_four_branches() {
    use crate::tasks::input::{PtyInputRisk, resolve_pty_warning};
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
    let (task, _entry) = make_synthetic_process_task(&tasks, &session, "cat", None, None, false);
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
    use crate::service::core::task_warnings;
    use crate::tasks::input::PtyInputRisk;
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

#[test]
fn lost_poll_attachment_releases_input_before_waiting_for_the_winner() {
    use crate::service::{Consumer, Service, core::ServiceError, schema::ExecPolicy};
    use std::task::{Context, Waker};

    let (runtime, tasks, session) = fixture(Limits::OFF);
    let task = simulated_pty_task(&tasks, 80, 24, false);
    let (sender, writes) = mpsc::channel();
    *lock(&task.input) = Some(sender);
    let service = Service::new(Arc::clone(&tasks), false);
    let entry = session.entry(&task);
    let busy: Vec<_> = (0..15)
        .map(|i| entry.reader(Some(&format!("{i:04}"))).unwrap())
        .collect();
    let request = |key| {
        serde_json::from_value(serde_json::json!({
            "action":"poll", "taskId":format!("{}.{key}",task.id), "input":"x", "waitMs":0
        }))
        .unwrap()
    };
    runtime.block_on(async {
        let gate = task.input_gate.lock().await;
        let mut ctx = test_exec_context(&session);
        let mut poll = std::pin::pin!(service.exec_core(
            request("zzzz"),
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut ctx,
            None,
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(poll.as_mut().poll(&mut cx).is_pending());
        let winner = entry.reader(Some("zzzz")).unwrap();
        let read = winner.read_gate().lock_owned().await;
        drop(gate);
        assert!(poll.as_mut().poll(&mut cx).is_pending());
        assert!(task.input_gate.try_lock().is_ok());
        assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));

        let refused = service
            .exec_core(
                request("yyyy"),
                ExecPolicy::AGENT,
                Consumer::Agent,
                &mut test_exec_context(&session),
                None,
            )
            .await;
        assert!(matches!(refused, Err(ServiceError::Overload(_, _))));
        drop(read);
        assert!(poll.as_mut().poll(&mut cx).is_pending());
        let input = writes.try_recv().unwrap();
        task.queued.fetch_sub(input.bytes.len(), Ordering::SeqCst);
        input.done.unwrap().send(Ok(())).unwrap();
        drop(poll.await.unwrap());
        assert!(
            winner
                .read_gate()
                .try_lock()
                .unwrap()
                .pending_pty_risk
                .is_some()
        );
        assert!(matches!(writes.try_recv(), Err(mpsc::TryRecvError::Empty)));
    });
    drop(busy);
    tasks.shutdown();
}
