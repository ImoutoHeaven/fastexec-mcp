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

#[tokio::test(start_paused = true)]
async fn kill_projection_preserves_the_selected_range_across_append_close_and_eviction() {
    use crate::render::{exec_agent_json, finish_exec_agent, types::AgentDelivery};
    use crate::service::{Consumer, Service, schema::ExecPolicy};
    use serde_json::json;

    for gbk in [false, true] {
        let line = if gbk {
            encoding_rs::GBK
                .encode("中文自动编码检测输出行，用于测试强制缩窄窗口时保持编码一致。\n")
                .0
                .into_owned()
        } else {
            b"line before the split escape sequence\n".to_vec()
        };
        let lines = (110 * 1024) / line.len();
        let mut initial = line.repeat(lines);
        let end = if gbk {
            let end = initial.len();
            initial.push(0xd6); // First byte of 中.
            end
        } else {
            initial.extend_from_slice(b"\x1b[31");
            initial.len()
        };
        let tail = if gbk {
            &b"\xd0AFTER\n"[..]
        } else {
            &b"mAFTER\n"[..]
        };

        for (wire, evict, tree_done) in [
            (300 << 10, false, true),
            (300 << 10, false, false),
            (90 << 10, false, true),
            (90 << 10, false, false),
            (90 << 10, true, true),
        ] {
            let tasks = Tasks::new(Limits::OFF).unwrap();
            let launch =
                LaunchContext::new(std::env::temp_dir(), Vec::new()).with_outbound_limit(wire);
            let session = Session::new("range".into(), "range".into(), Arc::new(launch));
            let service = Service::new(Arc::clone(&tasks), false);
            let (task, entry) = make_synthetic_process_task(
                &tasks,
                &session,
                "range",
                None,
                Some(finished_final(false)),
                tree_done,
            );
            let reader = entry.reader(Some("w001")).unwrap();
            let handle = reader.handle(&task.id);
            assert!(tasks.reserve(initial.len() as u64));
            write_test_log(&task, &initial, false);

            let mut ctx = test_exec_context(&session);
            let request = serde_json::from_value(
                json!({"action": "kill", "taskId": handle, "maxBytes":200000}),
            )
            .unwrap();
            let prepared = service
                .exec_core(request, ExecPolicy::AGENT, Consumer::Agent, &mut ctx, None)
                .await
                .unwrap();
            assert!(reader.read.try_lock().is_err());
            // The ender can finish between preparation and wire admission.
            task.tree_done.send_replace(true);
            if evict {
                tasks.evict_log(&task);
            } else {
                assert!(tasks.reserve(tail.len() as u64));
                File::options()
                    .append(true)
                    .open(&task.log_path)
                    .unwrap()
                    .write_all(tail)
                    .unwrap();
                let mut out = lock(&task.out);
                out.written += tail.len() as u64;
                out.readable = out.written;
                out.lines += 1;
                out.closed = true;
            }
            let result =
                finish_exec_agent(&service, Ok(prepared), &ctx, &AgentDelivery::default()).await;
            let text = &result.result.content[0].as_text().unwrap().text;
            if evict {
                assert!(result.overload && text.contains(&handle), "{text}");
                assert_eq!(result.task_meta.unwrap().bare_task_id, task.id);
                assert_eq!(reader.read.try_lock().unwrap().cursor, 0);
                assert!(reader.is_fresh() && !entry.is_reported());
                tasks.shutdown();
                continue;
            }
            assert_ne!(result.result.is_error, Some(true), "{text}");
            assert_eq!(
                text.contains("kill output window narrowed"),
                wire == 90 << 10
            );
            assert_eq!(
                text.contains("the tree did not exit within 5 s"),
                !tree_done
            );
            assert_eq!(text.contains("lines omitted"), wire == 90 << 10);
            assert_eq!(text.contains("auto-decoded as GBK"), gbk);
            assert!(!text.contains("AFTER"));
            {
                let state = reader.read.try_lock().unwrap();
                assert_eq!(
                    (state.cursor, state.lines_before),
                    (end as u64, lines as u64)
                );
                assert_eq!(state.detected_encoding, gbk.then_some(encoding_rs::GBK));
            }
            let poll = exec_agent_json(
                &service,
                json!({"action":"poll", "taskId":handle, "waitMs":0}),
                ctx,
                AgentDelivery::default(),
            )
            .await;
            let text = &poll.result.content[0].as_text().unwrap().text;
            assert!(
                text.starts_with(if gbk { "中AFTER" } else { "AFTER" }),
                "{text}"
            );
            assert_eq!(
                reader.read.try_lock().unwrap().lines_before,
                lines as u64 + 1
            );
            tasks.shutdown();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn kill_warning_in_program_output_belongs_to_the_prepared_read() {
    use crate::codemode::control::{Outcome, ProgramDelivery};
    use crate::service::{Consumer, Service, schema::ExecPolicy};
    use serde_json::json;

    let tasks = Tasks::new(Limits::OFF).unwrap();
    let launch = LaunchContext::new(std::env::temp_dir(), Vec::new());
    let session = Session::new("kill".into(), "kill".into(), Arc::new(launch));
    let service = Service::new(Arc::clone(&tasks), false);
    let (task, _) = make_synthetic_process_task(
        &tasks,
        &session,
        "end",
        None,
        Some(finished_final(false)),
        false,
    );
    write_test_log(&task, b"", true);
    let (_, script, _worker) = crate::codemode::prepare_worker().unwrap();
    for pending_id in [1, 2] {
        let mut ctx = test_exec_context(&session);
        let request = serde_json::from_value(json!({"action":"kill","taskId":task.id})).unwrap();
        let prepared = service
            .exec_core(
                request,
                ExecPolicy::PROGRAM,
                Consumer::Program,
                &mut ctx,
                None,
            )
            .await
            .unwrap();
        task.tree_done.send_replace(true);
        script.test_pending_result(pending_id, 0, 16 << 10);
        let encoded = crate::codemode::encode::encode_exec_program(
            prepared,
            &ctx,
            &ProgramDelivery {
                script: &script,
                pending_id,
                is_control: true,
            },
        );
        let Outcome::Value(payload) = encoded.outcome else {
            panic!("expected a Program result");
        };
        let result: serde_json::Value = serde_json::from_str(&payload.value).unwrap();
        let warnings = result["value"]["warnings"]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        assert_eq!(
            warnings.contains(&json!(
                "the tree did not exit within 5 s; poll later to confirm"
            )),
            pending_id == 1
        );
    }
    tasks.shutdown();
}
