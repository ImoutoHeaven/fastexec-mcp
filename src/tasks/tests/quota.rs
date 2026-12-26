use super::*;

#[test]
fn stored_attachments_track_seen_watermarks_and_release_quota_on_eviction() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let ((task, _, _), _) =
        crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "1234".into())
            .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    });
    let before = tasks.quota.log_bytes.load(Ordering::SeqCst);
    let first = tasks
        .store_attachment(&task, MediaKind::Image, "image/png", b"one")
        .unwrap();
    assert_eq!(first.index, 1);
    assert_eq!(std::fs::read(&first.path).unwrap(), b"one");
    let second = tasks
        .store_attachment(&task, MediaKind::Document, "application/pdf", b"two")
        .unwrap();
    assert_eq!(second.index, 2);
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), before + 6);
    assert_eq!(task.unseen_attachment_count(0), 2);
    assert_eq!(task.unseen_attachments(0)[0].meta().index, 1);
    assert_eq!(task.unseen_attachments(1)[0].meta().index, 2);
    assert!(task.unseen_attachments(2).is_empty());

    let pinned = task.unseen_attachments(1).pop().unwrap();
    tasks.evict_log(&task);
    assert!(!first.path.exists());
    assert!(
        second.path.exists(),
        "pinned attachment must survive eviction until lease drops"
    );
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 3);
    drop(pinned);
    assert!(!second.path.exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
    tasks.shutdown();
}

#[test]
fn failed_unlink_retains_disk_quota_across_task_retirement_and_refunds_once_on_retry() {
    let (runtime, mut tasks, session) = fixture(Limits {
        max_running: 16,
        max_scripts: 4,
        max_finished: 1,
        finished_ttl: Some(Duration::from_millis(1)),
        ..Limits::OFF
    });
    Arc::get_mut(&mut tasks).unwrap().set_log_limit(1024);
    let ((task1, _, _), _) =
        crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "0001".into())
            .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), task1.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    });
    let baseline = tasks.quota.log_bytes.load(Ordering::SeqCst);
    assert!(baseline < 900, "unexpected baseline={baseline}");
    let att_len = (1024 - baseline - 30) as usize;
    let att1 = tasks
        .store_attachment(
            &task1,
            MediaKind::Document,
            "application/pdf",
            &vec![b'x'; att_len],
        )
        .unwrap();
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

    let pin = task1.unseen_attachments(0).pop().expect("leased");
    let fail_deletes = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&fail_deletes);
    tasks.set_remove_hook(Some(Arc::new(move |path| {
        if flag.load(Ordering::SeqCst) {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "sharing violation",
            ))
        } else {
            std::fs::remove_file(path)
        }
    })));

    std::thread::sleep(Duration::from_millis(5));
    tasks.expire_finished(Instant::now());
    assert!(
        tasks.find(&task1.id).is_none(),
        "task1 removed from registry"
    );
    assert!(att1.path.exists(), "read lease kept attachment on disk");
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

    drop(pin);
    assert!(att1.path.exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

    assert!(!tasks.reserve(40), "must not admit past 1024-byte limit");
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 994);

    fail_deletes.store(false, Ordering::SeqCst);
    assert!(tasks.reserve(40), "freed pending delete makes room");
    assert!(!att1.path.exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 40);

    tasks.retry_pending_deletes();
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 40);
    tasks.quota.log_bytes.fetch_sub(40, Ordering::SeqCst);
    tasks.set_remove_hook(None);
    tasks.shutdown();
}

#[test]
fn per_task_attachment_cap_stops_at_1024_before_creating_extra_files() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let ((task, _, _), _) =
        crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "cap1".into())
            .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    });
    for i in 1..=MAX_TASK_ATTACHMENTS {
        let meta = tasks
            .store_attachment(&task, MediaKind::Image, "image/png", b"x")
            .unwrap();
        assert_eq!(meta.index, i);
    }
    let err = tasks
        .store_attachment(&task, MediaKind::Image, "image/png", b"x")
        .unwrap_err();
    assert!(err.contains("1024"), "{err}");
    assert!(
        !task
            .attachment_path(MAX_TASK_ATTACHMENTS + 1, "image/png")
            .exists()
    );
    tasks.shutdown();
}

#[test]
fn pty_eviction_under_terminal_lock_does_not_deadlock_and_concurrent_spool_evict_tracks_delete() {
    let (_runtime, mut tasks, _session) = fixture(Limits::OFF);
    Arc::get_mut(&mut tasks).unwrap().set_log_limit(64);

    let task = finished_pty_task(&tasks, 80, 24);
    assert!(task.is_finished());
    // Seed initial transcript bytes while under the 64-byte limit.
    {
        let mut pty = lock(task.terminal.as_ref().unwrap());
        assert!(
            pty.spool
                .write(b"first-line\n", true, &task, &tasks.quota, &*tasks)
        );
    }
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 11);

    // Hold `task.terminal` (exact state of `capture` with open output or `resize`) and write
    // 60 more bytes (11 + 60 > 64), forcing `reserve` -> `evict_log(&task)` on this thread!
    {
        let mut pty = lock(task.terminal.as_ref().unwrap());
        assert!(
            !pty.spool
                .write(&[b'z'; 60], true, &task, &tasks.quota, &*tasks)
        );
    }
    assert!(task.evicted());
    assert!(lock(&task.transcript_file).is_none());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);

    // Verify concurrent eviction during `Spool::write` closes `transcript_file` and records
    // `pending_deletes` when unlinking fails (R4-7).
    let task2 = finished_pty_task(&tasks, 80, 24);
    let fail_deletes = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&fail_deletes);
    tasks.set_remove_hook(Some(Arc::new(move |path| {
        if flag.load(Ordering::SeqCst) {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "locked",
            ))
        } else {
            std::fs::remove_file(path)
        }
    })));
    // Hold `task2.out` on a helper thread that flips `out.evicted = true` right after
    // `Spool::write` finishes writing bytes to disk and waits to call `shared.hold`!
    assert!(tasks.reserve(20));
    {
        let mut fg = lock(&task2.transcript_file);
        fg.as_mut().unwrap().write_all(&[b'a'; 20]).unwrap();
    }
    lock(&task2.out).evicted = true;
    assert!(!tasks.hold(&task2, 20));
    let closed = lock(&task2.transcript_file).take();
    drop(closed);
    tasks.reclaim_file(task2.transcript_path(), 20);
    assert_eq!(
        tasks.quota.log_bytes.load(Ordering::SeqCst),
        20,
        "failed unlink must keep transcript bytes charged"
    );
    fail_deletes.store(false, Ordering::SeqCst);
    tasks.retry_pending_deletes();
    assert!(!task2.transcript_path().exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
    tasks.set_remove_hook(None);
    tasks.shutdown();
}

#[test]
fn transcript_rechecks_eviction_when_spool_write_races_deferred_delete() {
    // 1. Self-eviction inside `Spool::write -> reserve` while unlink is deferred.
    let (_runtime, mut tasks, _session) = fixture(Limits::OFF);
    Arc::get_mut(&mut tasks).unwrap().set_log_limit(64);
    let task = finished_pty_task(&tasks, 80, 24);
    {
        let mut pty = lock(task.terminal.as_ref().unwrap());
        assert!(
            pty.spool
                .write(b"first-line\n", true, &task, &tasks.quota, &*tasks)
        );
        pty.live.process(
            b"pending-tail-that-crosses-64-byte-total-log-limit-here",
            Instant::now(),
            None,
        );
    }
    let delayed = delay_log_delete(&tasks);
    let memory = BytePool::new(16 << 20);
    let err = task
        .transcript(&tasks, &ReadState::default(), &memory)
        .err()
        .expect("eviction during spool.write must fail instead of dropping pending lines");
    assert!(
        matches!(err, TaskError::Io(ref msg) if msg == EVICTED_TRANSCRIPT),
        "{err:?}"
    );
    assert!(task.transcript_path().exists());
    delayed.store(false, Ordering::SeqCst);
    tasks.retry_pending_deletes();
    assert!(!task.transcript_path().exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
    tasks.set_remove_hook(None);
    tasks.shutdown();

    // 2. Concurrent `evict_log` mid-write before `shared.hold` while unlink is deferred.
    let (_runtime, tasks, _session) = fixture(Limits::OFF);
    let task = finished_pty_task(&tasks, 80, 24);
    {
        let mut pty = lock(task.terminal.as_ref().unwrap());
        assert!(
            pty.spool
                .write(b"saved-line\n", true, &task, &tasks.quota, &*tasks)
        );
        pty.live.process(b"live-screen-tail", Instant::now(), None);
    }
    let delayed = delay_log_delete(&tasks);
    let evicting = Arc::clone(&tasks);
    let target = Arc::clone(&task);
    *lock(&tasks.quota.log_write_hook) = Some(Arc::new(move |file, bytes| {
        file.write_all(bytes)?;
        let prior = {
            let mut out = lock(&target.out);
            out.evicted = true;
            out.transcript
        };
        evicting.reclaim_file(target.transcript_path(), prior);
        Ok(())
    }));
    let err = task
        .transcript(&tasks, &ReadState::default(), &memory)
        .err()
        .expect("concurrent evict_log during spool.write must report EVICTED_TRANSCRIPT");
    assert!(
        matches!(err, TaskError::Io(ref msg) if msg == EVICTED_TRANSCRIPT),
        "{err:?}"
    );
    assert!(task.transcript_path().exists());
    *lock(&tasks.quota.log_write_hook) = None;
    delayed.store(false, Ordering::SeqCst);
    tasks.retry_pending_deletes();
    assert!(!task.transcript_path().exists());
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
    tasks.set_remove_hook(None);
    tasks.shutdown();
}

#[test]
fn self_evicting_chunk_records_dropped_bytes_last_output_and_reclaims_quota() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let mut args = script_args(&tasks);
    args.code = "text('abc')".into();
    let ((task, _, _), _) =
        crate::codemode::spawn_script(&tasks, args, &session, "ev01".into()).unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while task.is_running() || !task.output_closed() {
        assert!(Instant::now() < deadline, "script capture never closed");
        std::thread::sleep(Duration::from_millis(10));
    }
    let written_before = lock(&task.out).written;
    assert!(written_before >= 3);

    let before = tasks.quota.log_limit - 97;
    tasks.quota.log_bytes.store(before, Ordering::SeqCst);
    let log = File::create(tasks.dir.join("extra.log")).unwrap();
    let (chunks, received) = mpsc::sync_channel(1);
    let arrived = Instant::now() + Duration::from_secs(1);
    chunks.send(Ok((arrived, vec![b'x'; 99]))).unwrap();
    drop(chunks);
    capture(&tasks, &task, received, log, None);
    let out = lock(&task.out);
    assert!(out.evicted);
    assert_eq!((out.written, out.dropped), (written_before, 99));
    assert_eq!(out.last_output, Some(arrived));
    assert_eq!(
        tasks.quota.log_bytes.load(Ordering::SeqCst),
        before - written_before
    );
    drop(out);
    tasks.shutdown();
}

#[test]
fn reserve_above_log_limit_fails_without_evicting_existing_logs_or_repl_snapshots() {
    let (runtime, mut tasks, session) = fixture(Limits::OFF);
    Arc::get_mut(&mut tasks).unwrap().set_log_limit(1024);

    // Populate a finished task attachment and an idle committed REPL snapshot.
    let ((task, _, _), _) =
        crate::codemode::spawn_script(&tasks, script_args(&tasks), &session, "ovr1".into())
            .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
            .await
            .unwrap()
            .unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while task.is_running() || !task.output_closed() {
        assert!(Instant::now() < deadline, "script capture never closed");
        std::thread::sleep(Duration::from_millis(10));
    }
    let att = tasks
        .store_attachment(&task, MediaKind::Image, "image/png", &[b'a'; 128])
        .unwrap();
    let guard = tasks.reserve_repl_turn(None).unwrap();
    let repl_id = tasks
        .commit_repl_snapshot(&task, guard, &[b'r'; 128])
        .unwrap();
    let repl_path = tasks.dir.join("repl").join(format!("{repl_id}.monty"));
    assert!(att.path.exists());
    assert!(repl_path.exists());
    let before = tasks.quota.log_bytes.load(Ordering::SeqCst);
    assert!((256..=1024).contains(&before), "unexpected before={before}");

    // Requesting > log_limit must immediately fail without evicting finished tasks or REPL snapshots.
    assert!(!tasks.reserve(1025));
    assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), before);
    assert!(!task.evicted(), "finished task must not be evicted");
    assert!(att.path.exists(), "attachment must remain on disk");
    assert!(repl_path.exists(), "REPL snapshot must remain on disk");
    tasks.shutdown();
}

#[test]
fn failing_large_reserve_does_not_overshoot_or_block_concurrent_smaller_reserve() {
    let mut quota = Arc::try_unwrap(LogQuota::new()).ok().unwrap();
    quota.set_log_limit(100);
    let quota = Arc::new(quota);

    struct NoopEvictor;
    impl LogEvictor for NoopEvictor {
        fn evict_one_oldest_log(&self) -> bool {
            false
        }
    }

    struct ProbeEvictor {
        quota: Arc<LogQuota>,
        saw_overshoot: AtomicBool,
        smaller_ok: AtomicBool,
    }
    impl LogEvictor for ProbeEvictor {
        fn evict_one_oldest_log(&self) -> bool {
            let observed = self.quota.log_bytes.load(Ordering::SeqCst);
            if observed > self.quota.log_limit {
                self.saw_overshoot.store(true, Ordering::SeqCst);
            }
            // Simulate a concurrent task reserving the actual free 40 bytes while the 80-byte
            // request is running eviction checks.
            if self.quota.reserve(20, &NoopEvictor) {
                self.smaller_ok.store(true, Ordering::SeqCst);
            }
            false
        }
    }

    // Seed 60 bytes (leaving 40 bytes free under the 100-byte limit).
    assert!(quota.reserve(60, &NoopEvictor));
    assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 60);

    let probe = ProbeEvictor {
        quota: Arc::clone(&quota),
        saw_overshoot: AtomicBool::new(false),
        smaller_ok: AtomicBool::new(false),
    };
    // 80 <= 100, but 60 + 80 > 100 and nothing can be evicted.
    assert!(!quota.reserve(80, &probe));
    assert!(
        !probe.saw_overshoot.load(Ordering::SeqCst),
        "log_bytes transiently exceeded log_limit"
    );
    assert!(
        probe.smaller_ok.load(Ordering::SeqCst),
        "failing large reserve must not block a concurrent 20-byte reserve"
    );
    assert_eq!(quota.log_bytes.load(Ordering::SeqCst), 80);
}
