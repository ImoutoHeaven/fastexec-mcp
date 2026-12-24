use super::*;

fn partial_log_write(tasks: &Tasks, rollback_fails: bool) {
    *lock(&tasks.quota.log_write_hook) = Some(Arc::new(|file, bytes| {
        file.write_all(&bytes[..bytes.len().min(2)])?;
        Err(std::io::Error::other("injected partial write"))
    }));
    *lock(&tasks.quota.log_truncate_hook) = rollback_fails.then(|| {
        Arc::new(|_: &File, _: u64| Err(std::io::Error::other("injected truncate failure")))
            as LogTruncateHook
    });
}

#[test]
fn late_output_after_exit_keeps_the_poll_hint_until_the_tail_is_read() {
    use crate::term::output::{Truncate, WindowSpec};

    let (_runtime, tasks, _) = fixture(Limits::OFF);
    let task = finished_pty_task(&tasks, 40, 10);
    let log = seed_capture_prefix(&tasks, &task);
    let spec = WindowSpec {
        truncate: Truncate::Head,
        budget: 1024,
        raw: false,
        clean: true,
        keep_nul: false,
        include_markers: true,
        encoding: encoding_rs::UTF_8,
        source: "log",
    };
    let read = |state: &mut ReadState| {
        let mut workspace = crate::lease::Lease::empty(crate::lease::process_pool());
        task.read_window_with_markers(state, spec, None, None, &mut workspace)
            .unwrap()
            .text
    };
    let mut state = ReadState::default();
    let mut snapshot = task.snapshot();
    assert_eq!(snapshot.state, "exited");
    assert!(snapshot.output_open);
    assert_eq!(read(&mut state), "ok");

    capture_small_tail(&tasks, &task, log);
    assert!(task.output_closed());
    let prefix_end = state.cursor;
    task.refresh_snapshot_output(&mut snapshot, prefix_end, &mut |_| Ok(()))
        .unwrap();
    assert!(snapshot.output_open, "the reader has not seen the tail");
    let mut evicted = snapshot.clone();
    assert_eq!(read(&mut state), "tail\nlater");
    task.refresh_snapshot_output(&mut snapshot, state.cursor, &mut |_| Ok(()))
        .unwrap();
    assert!(!snapshot.output_open);
    assert_eq!(read(&mut state), "");

    tasks.evict_log(&task);
    task.refresh_snapshot_output(&mut evicted, prefix_end, &mut |_| Ok(()))
        .unwrap();
    assert!(evicted.evicted);
    assert!(!evicted.output_open);
    tasks.shutdown();
}

#[test]
fn log_tail_capture_refunds_only_after_confirmed_rollback() {
    for rollback_fails in [false, true] {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 4, 2);
        let log = seed_capture_prefix(&tasks, &task);
        partial_log_write(&tasks, rollback_fails);
        capture_small_tail(&tasks, &task, log);
        let charge = if rollback_fails { 8 } else { 3 };
        {
            let out = lock(&task.out);
            assert_eq!((out.written, out.readable, out.lines), (3, 3, 1));
            assert_eq!(out.dropped, 11);
            assert_eq!(out.log_tail, charge - 3);
            assert!(out.log_error.is_some());
        }
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
        assert_eq!(
            std::fs::read(&task.log_path).unwrap(),
            if rollback_fails {
                &b"ok\nta"[..]
            } else {
                &b"ok\n"[..]
            },
        );
        let delayed = delay_log_delete(&tasks);
        tasks.evict_log(&task);
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
        delayed.store(false, Ordering::SeqCst);
        tasks.retry_pending_deletes();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.retry_pending_deletes();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        assert!(!task.log_path.exists());
        tasks.shutdown();
    }
}

#[test]
fn log_tail_spool_keeps_failed_tail_out_of_later_transcripts() {
    for rollback_fails in [false, true] {
        let (_runtime, tasks, _session) = fixture(Limits::OFF);
        let task = finished_pty_task(&tasks, 4, 2);
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(pty.spool.write(b"ok\n", true, &task, &tasks.quota, &*tasks));
        }
        partial_log_write(&tasks, rollback_fails);
        {
            let mut pty = lock(task.terminal.as_ref().unwrap());
            assert!(
                !pty.spool
                    .write(b"tail\n", false, &task, &tasks.quota, &*tasks)
            );
            pty.spool.append("later\n", &task, &tasks.quota, &*tasks);
            assert_eq!(
                (pty.spool.bytes, pty.spool.lines, pty.spool.pending),
                (3, 1, 0)
            );
            assert!(pty.spool.stopped.is_some());
        }
        let charge = if rollback_fails { 8 } else { 3 };
        let memory = BytePool::new(1024);
        for _ in 0..2 {
            let transcript = task
                .transcript(&tasks, &ReadState::default(), &memory)
                .unwrap();
            assert_eq!((transcript.bytes, transcript.lines), (3, 1));
            assert!(transcript.pending.is_empty());
            assert!(transcript.stopped.is_some());
        }
        assert_eq!(lock(&task.out).transcript, charge);
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
        assert_eq!(
            std::fs::read(task.transcript_path()).unwrap(),
            if rollback_fails {
                &b"ok\nta"[..]
            } else {
                &b"ok\n"[..]
            },
        );
        let delayed = delay_log_delete(&tasks);
        tasks.evict_log(&task);
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
        delayed.store(false, Ordering::SeqCst);
        tasks.retry_pending_deletes();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        tasks.retry_pending_deletes();
        assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
        assert!(!task.transcript_path().exists());
        tasks.shutdown();
    }
}

#[test]
fn log_tail_eviction_during_partial_write_reclaims_each_charge_once() {
    for transcript in [false, true] {
        for rollback_fails in [false, true] {
            let (_runtime, tasks, _session) = fixture(Limits::OFF);
            let task = finished_pty_task(&tasks, 4, 2);
            let log = if transcript {
                let mut pty = lock(task.terminal.as_ref().unwrap());
                assert!(pty.spool.write(b"ok\n", true, &task, &tasks.quota, &*tasks));
                None
            } else {
                Some(seed_capture_prefix(&tasks, &task))
            };
            partial_log_write(&tasks, rollback_fails);
            let delayed = delay_log_delete(&tasks);
            let (writing, started) = mpsc::channel();
            let observed = Arc::clone(&task);
            *lock(&tasks.quota.log_write_hook) = Some(Arc::new(move |file, bytes| {
                file.write_all(&bytes[..2])?;
                writing.send(()).unwrap();
                let deadline = Instant::now() + Duration::from_secs(5);
                while !observed.evicted() {
                    assert!(Instant::now() < deadline, "eviction did not start");
                    std::thread::yield_now();
                }
                Err(std::io::Error::other("injected partial write"))
            }));
            let evicting = Arc::clone(&tasks);
            let removed = Arc::clone(&task);
            let eviction = std::thread::spawn(move || {
                started.recv_timeout(Duration::from_secs(5)).unwrap();
                evicting.evict_log(&removed);
            });
            if transcript {
                let mut pty = lock(task.terminal.as_ref().unwrap());
                assert!(
                    !pty.spool
                        .write(b"tail\n", true, &task, &tasks.quota, &*tasks)
                );
                assert_eq!(
                    (pty.spool.bytes, pty.spool.lines, pty.spool.pending),
                    (3, 1, 0)
                );
            } else {
                capture_small_tail(&tasks, &task, log.unwrap());
                let out = lock(&task.out);
                assert_eq!((out.written, out.readable, out.lines), (3, 3, 1));
                assert_eq!(out.log_tail, 0, "eviction owns the new reservation");
            }
            eviction.join().unwrap();
            let charge = if rollback_fails { 8 } else { 3 };
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), charge);
            assert_eq!(
                lock(&tasks.quota.pending_deletes)
                    .iter()
                    .map(|entry| entry.bytes)
                    .sum::<u64>(),
                charge
            );
            delayed.store(false, Ordering::SeqCst);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            tasks.retry_pending_deletes();
            assert_eq!(tasks.quota.log_bytes.load(Ordering::SeqCst), 0);
            tasks.shutdown();
        }
    }
}
