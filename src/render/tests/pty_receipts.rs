use super::*;

#[test]
fn wait_note_formats_agent_status_without_changing_match_ownership() {
    let text = "ready 世界".to_owned();
    let memory = crate::lease::BytePool::new(128);
    let lease = memory.try_acquire(text.capacity()).unwrap();
    let ended = WaitEnd::OutputContains(text, lease);
    let retained = memory.used();
    assert_eq!(
        wait_note(&ended, true),
        r#" · wait: output matched "ready 世界""#
    );
    assert_eq!(ended.parts(), ("output_contains", Some("ready 世界")));
    assert_eq!(memory.used(), retained);
    assert_eq!(
        wait_note(&WaitEnd::MaxWait, true),
        " · wait: waitMs elapsed"
    );
    assert_eq!(wait_note(&WaitEnd::MaxWait, false), "");
    drop(ended);
    assert_eq!(memory.used(), 0);

    let pat = r"^__DONE__$".to_owned();
    let re_lease = memory.try_acquire(pat.capacity()).unwrap();
    let re_ended = WaitEnd::OutputMatches(pat, re_lease);
    assert_eq!(
        wait_note(&re_ended, true),
        r#" · wait: output matched regex "^__DONE__$""#
    );
    assert_eq!(re_ended.parts(), ("output_matches", Some(r"^__DONE__$")));
    drop(re_ended);
    assert_eq!(memory.used(), 0);

    let scm = WaitEnd::ScreenContainsMatches(r"Worked for \d+s".into());
    assert_eq!(
        wait_note(&scm, true),
        r#" · wait: screen matched regex "Worked for \\d+s""#
    );
    assert_eq!(
        scm.parts(),
        ("screen_contains_matches", Some(r"Worked for \d+s"))
    );

    let scr = WaitEnd::ScreenAppearsMatches(r"Worked for \d+s".into());
    assert_eq!(
        wait_note(&scr, true),
        r#" · wait: screen showed regex "Worked for \\d+s""#
    );
    assert_eq!(
        scr.parts(),
        ("screen_appears_matches", Some(r"Worked for \d+s"))
    );
}

#[tokio::test]
async fn critical_warnings_survive_small_budgets() {
    let (service, tasks, session) = script_fixture();
    let snapshot = Snapshot {
        state: "exited",
        exit_code: Some(0),
        forced_end: false,
        elapsed: Duration::ZERO,
        lines: 1,
        dropped: 128,
        evicted: true,
        output_open: true,
        stdin_open: false,
        expired: false,
        log_error: None,
        capture_error: Some("read failed".into()),
        input_warning: Some("canonical input may be discarded".into()),
        pty_input_risk: None,
        input_error: Some("stdin write failed".into()),
        leftovers: Vec::new(),
        kept: false,
        tree_ended: true,
        held: Vec::new(),
        held_known: true,
        kill_error: None,
    };
    assert!(output_incomplete(&snapshot));
    assert!(!task_io_ok(&snapshot));
    let warnings = task_warnings(&snapshot);
    assert_eq!(warnings.len(), 6);

    let ((task, _, reader), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: "text('captured prefix');".into(),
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
        "wr01".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    task.inject_io_errors(Some("read failed"), Some("log write failed"));
    let polled = exec_agent_json(
        &service,
        json!({
            "action": "poll",
            "taskId": reader.handle(&task.id),
            "waitMs": 0,
            "maxBytes": 100
        }),
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await
    .result;
    assert_eq!(polled.is_error, Some(true), "{polled:?}");
    assert!(polled.structured_content.is_none());
    let text = text_of(&polled);
    assert!(text.find("[exited 0]").unwrap() < text.find("Warning:").unwrap());
    assert!(
        text.contains("Warning: output capture failed (read failed)"),
        "{text}"
    );
    assert!(
        text.contains("Warning: log write failed (log write failed)"),
        "{text}"
    );
    tasks.shutdown();
}

#[test]
fn screen_row_omission_keeps_and_cuts_the_bottom_row_when_it_exceeds_budget() {
    let single = vec!["bottom-".repeat(30)];
    let (body, omitted, line_cut) = crate::term::output::fit_screen_rows(&single, 100, true);
    assert_eq!(omitted, 0);
    assert!(line_cut);
    assert!(body.starts_with("bottom-bottom-"), "{body}");
    assert!(body.ends_with(" … [cut]"), "{body}");
    assert!(body.len() <= 100);

    let multi = vec!["top-1".into(), "top-2".into(), "bottom-".repeat(30)];
    let (body, omitted, line_cut) = crate::term::output::fit_screen_rows(&multi, 100, true);
    assert_eq!(omitted, 2);
    assert!(line_cut);
    assert!(
        body.starts_with("... [2 top rows omitted] ...\nbottom-"),
        "{body}"
    );
    assert!(body.ends_with(" … [cut]"), "{body}");
    assert!(body.len() <= 100);
}

#[test]
fn status_line_formats_stdin_state_and_poll_receipts() {
    use crate::render::exec::{append_input_status, status_line};
    use crate::service::core::PollInputReceipt;

    let (_, tasks, session, _) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(list_fixture());
    let script_task = tasks.all().pop().unwrap();
    let script_entry = session.entry(&script_task);
    let script_reader = script_entry.reader(Some("scr1")).unwrap();
    let mut running_snap = script_task.snapshot();
    running_snap.state = "running";
    running_snap.stdin_open = true;
    // Codemode tasks never show stdin state even when running.
    let script_line = status_line(
        &script_task,
        &running_snap,
        &script_reader,
        false,
        None,
        None,
    );
    assert!(!script_line.contains("stdin:"), "{script_line}");
    tasks.shutdown();

    let fmt = |receipt: Option<PollInputReceipt>, show_stdin: bool, pty: bool, open: bool| {
        let mut line = String::from("[running] id · 0.0s · 1 lines");
        append_input_status(&mut line, receipt, show_stdin, pty, open);
        line
    };

    assert_eq!(
        fmt(None, true, false, true),
        "[running] id · 0.0s · 1 lines · stdin: open"
    );
    assert_eq!(
        fmt(None, true, false, false),
        "[running] id · 0.0s · 1 lines · stdin: closed"
    );
    assert_eq!(
        fmt(None, true, true, false),
        "[running] id · 0.0s · 1 lines · stdin: pty"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: Some(3),
                keys_sent: 0,
                eof_sent: false,
                pty: false,
            }),
            true,
            false,
            true,
        ),
        "[running] id · 0.0s · 1 lines · wrote 3 B · stdin: open"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: Some(10),
                keys_sent: 0,
                eof_sent: true,
                pty: false,
            }),
            true,
            false,
            false,
        ),
        "[running] id · 0.0s · 1 lines · wrote 10 B, eof · stdin: closed"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: None,
                keys_sent: 0,
                eof_sent: true,
                pty: false,
            }),
            false,
            false,
            false,
        ),
        "[running] id · 0.0s · 1 lines · eof"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: Some(5),
                keys_sent: 0,
                eof_sent: false,
                pty: true,
            }),
            true,
            true,
            false,
        ),
        "[running] id · 0.0s · 1 lines · sent 5 B · stdin: pty"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: None,
                keys_sent: 1,
                eof_sent: false,
                pty: true,
            }),
            true,
            true,
            false,
        ),
        "[running] id · 0.0s · 1 lines · sent 1 key · stdin: pty"
    );
    assert_eq!(
        fmt(
            Some(PollInputReceipt {
                input_bytes: Some(10),
                keys_sent: 2,
                eof_sent: false,
                pty: true,
            }),
            true,
            true,
            false,
        ),
        "[running] id · 0.0s · 1 lines · sent 10 B + 2 keys · stdin: pty"
    );
}

#[test]
fn pty_warning_distinguishes_writes_unseen_retries_and_snapshot_reads() {
    use crate::render::exec::reader_pty_warning;
    use crate::service::core::PollInputReceipt;
    use crate::tasks::input::PtyInputRisk;

    let canonical = Some((PtyInputRisk::Canonical, 1));
    let mut state = crate::tasks::state::ReadState::default();
    let write = Some(PollInputReceipt {
        input_bytes: Some(1),
        pty: true,
        ..Default::default()
    });
    assert_eq!(reader_pty_warning(canonical, &state, write), (None, None));
    state.pending_pty_risk = canonical;
    let full = Some(PtyInputRisk::Canonical.full_message());
    assert_eq!(reader_pty_warning(None, &state, write), (full, canonical));
    assert_eq!(reader_pty_warning(None, &state, None), (full, canonical));

    state.seen_pty_risk = canonical;
    let newer = Some((PtyInputRisk::Canonical, 2));
    assert_eq!(reader_pty_warning(newer, &state, None), (full, newer));
}

#[tokio::test]
async fn staged_read_drop_rolls_back_seen_pty_risk() {
    use crate::tasks::input::PtyInputRisk;

    let (service, tasks, session) = script_fixture();
    let (task, entry, _) = tasks.test_auto_encoding_task(&session, b"ok\n");
    let reader = entry.reader(Some("rb01")).unwrap();
    let request = json!({"action":"poll", "taskId":reader.handle(&task.id), "waitMs":0});
    let risk = Some((PtyInputRisk::Canonical, 1));
    reader.read_gate().lock_owned().await.pending_pty_risk = risk;
    let refused = exec_agent_json(
        &service,
        request.clone(),
        script_ctx(&session),
        AgentDelivery {
            claim_response: Some(&|| false),
            ..Default::default()
        },
    )
    .await;
    assert!(text_of(&refused.result).contains("Cancelled"));
    {
        let state = reader.read_gate().lock_owned().await;
        assert_eq!(state.seen_pty_risk, None);
        assert_eq!(state.pending_pty_risk, risk);
        assert_eq!(state.cursor, 0);
    }
    let delivered = exec_agent_json(
        &service,
        request,
        script_ctx(&session),
        AgentDelivery::default(),
    )
    .await;
    assert!(text_of(&delivered.result).contains(PtyInputRisk::Canonical.full_message()));
    let state = reader.read_gate().lock_owned().await;
    assert_eq!(state.seen_pty_risk, risk);
    assert_eq!(state.pending_pty_risk, None);
    drop(state);
    tasks.shutdown();
}
