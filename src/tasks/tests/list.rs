use super::*;

#[test]
fn background_skips_running_children_of_running_codemode_parent() {
    let (_runtime, tasks, session) = fixture(Limits::OFF);
    let make_running = |parent_task_id: Option<String>| -> Arc<Task> {
        let id = tasks.next_id();
        let log_path = tasks.dir.join(format!("{id}.log"));
        let _log = private_file(&log_path).unwrap();
        let script = Arc::new(super::script::ScriptControl::new(std::thread::current()));
        Arc::new(Task {
            id,
            command: "sleep 30".into(),
            pty: false,
            log_path,
            encoding: None,
            keep: false,
            owner: "test-client".into(),
            session_id: Some(session.id.clone()),
            started_by: None,
            parent_task_id,
            started: Instant::now(),
            root: Root::Script(script),
            tree_done: watch::Sender::new(false),
            tree_ended_at: OnceLock::new(),
            kill_error: Mutex::new(None),
            kill_requested: AtomicBool::new(false),
            expired: AtomicBool::new(false),
            out: Mutex::default(),
            end: Mutex::new(None),
            done: watch::Sender::new(false),
            activity: watch::Sender::new(()),
            input: Mutex::new(None),
            writer_done: WriterDone::new(true),
            input_warning: Mutex::new(None),
            pty_input_risk: Mutex::new(None),
            risk_epoch: AtomicU64::new(0),
            input_error: Mutex::new(None),
            queued: AtomicUsize::new(0),
            input_gate: Arc::default(),
            terminal: None,
            transcript_file: Mutex::new(None),
            size: Mutex::new((0, 0)),
            pty_control: Mutex::new(None),
            size_error: Mutex::new(None),
        })
    };
    let parent = make_running(None);
    let child = make_running(Some(parent.id.clone()));
    {
        let mut registry = lock(&tasks.registry);
        let _ = session.entry(&parent);
        let _ = session.entry(&child);
        registry.tasks.push(Arc::clone(&parent));
        registry.tasks.push(Arc::clone(&child));
    }

    // Polling the running parent must not surface its own running child in background.
    let (notice, claim) = tasks
        .background(&session, &parent.id, 512, &mut |_| Ok(()), &mut |_| {
            Ok(Some(Vec::new()))
        })
        .unwrap();
    drop(claim);
    assert!(
        notice.is_none(),
        "running child leaked into footer: {:?}",
        notice.as_ref().map(|(line, _)| line)
    );

    // Once the parent is killed and finishes, the surviving running child surfaces.
    *lock(&parent.end) = Some(Final {
        exit_code: None,
        killed: true,
        expired: false,
        forced_end: false,
        elapsed: Duration::from_millis(50),
        output_open: false,
        leftovers: Vec::new(),
        kept: false,
    });
    parent.tree_done.send_replace(true);
    let (notice, _claim) = tasks
        .background(&session, &parent.id, 512, &mut |_| Ok(()), &mut |_| {
            Ok(Some(Vec::new()))
        })
        .unwrap();
    let (line, shown) = notice.expect("surviving child should appear after parent ends");
    assert!(line.contains(&child.id), "expected child id in {line}");
    assert_eq!(shown.len(), 1);
    assert_eq!(shown[0].0.id, child.id);

    tasks.shutdown();
}

#[test]
fn evicted_parent_promotes_child_and_preserves_parent_task_id_drill_down() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
    let (parent, _) = make_synthetic_task(
        &tasks,
        &session,
        "[codemode] parent()",
        None,
        Some(finished_final(false)),
        true,
    );
    let (child, _) = make_synthetic_task(
        &tasks,
        &session,
        "echo orphan-child",
        Some(parent.id.clone()),
        Some(finished_final(false)),
        true,
    );

    // Simulate retire_finished evicting the finished parent while keeping its child.
    lock(&tasks.registry)
        .tasks
        .retain(|task| task.id != parent.id);

    runtime.block_on(async {
        let default_list = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list" }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(default_list.is_error, Some(true), "{default_list:?}");
        assert!(default_list.structured_content.is_none());
        let text = default_list.content[0].as_text().unwrap().text.as_str();
        assert!(
            text.contains(&format!("via {}", parent.id)) && text.contains(&child.id),
            "expected promoted orphan with via <pid>: {text}"
        );
        assert_eq!(text.lines().count(), 1, "expected 1 listed task:\n{text}");

        let drill = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(drill.is_error, Some(true), "{drill:?}");
        assert!(drill.structured_content.is_none());
        let drill_text = drill.content[0].as_text().unwrap().text.as_str();
        assert!(
            drill_text.contains(&child.id) && drill_text.lines().count() == 1,
            "expected drilled child in text: {drill_text}"
        );

        let missing = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list", "parentTaskId": "zzzzzzzz-99" }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_eq!(missing.is_error, Some(true), "{missing:?}");
        assert!(missing.structured_content.is_none());
        let missing_text = missing.content[0].as_text().unwrap().text.as_str();
        assert!(
            missing_text.contains("Unknown parentTaskId"),
            "expected Unknown parentTaskId error: {missing_text}"
        );
    });

    tasks.shutdown();
}

#[test]
fn list_bottom_up_trim_and_outbound_rejection_keep_mark_reported_consistent() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
    let (parent, parent_entry) = make_synthetic_task(
        &tasks,
        &session,
        "[codemode] parent()",
        None,
        Some(finished_final(false)),
        true,
    );
    let (_folded_plain, folded_plain_entry) = make_synthetic_task(
        &tasks,
        &session,
        "echo plain",
        Some(parent.id.clone()),
        Some(finished_final(false)),
        true,
    );
    let (_folded_kept, folded_kept_entry) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 0.1 &",
        Some(parent.id.clone()),
        Some(finished_final(true)),
        true,
    );
    // Active kept children: started older first so active_bottom sits at the bottom.
    let (active_bottom, active_bottom_entry) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 30 & # bottom-child-padding-0123456789abcdef0123456789abcdef0123456789abcdef",
        Some(parent.id.clone()),
        Some(finished_final(true)),
        false,
    );
    let (active_top, active_top_entry) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 30 & # top-child-padding-0123456789abcdef0123456789",
        Some(parent.id.clone()),
        Some(finished_final(true)),
        false,
    );

    runtime.block_on(async {
        // Outbound frame rejection must leave parent, active children, and folded children unreported.
        let small_frame = Arc::new(session.launch.for_session().with_outbound_limit(512));
        let mut refused_ctx = test_exec_context(&session);
        refused_ctx.launch = Some(&small_frame);
        let refused = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list" }),
            refused_ctx,
            crate::render::types::AgentDelivery::default(),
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
        assert!(!parent_entry.is_reported());
        assert!(!active_top_entry.is_reported());
        assert!(!active_bottom_entry.is_reported());
        assert!(!folded_plain_entry.is_reported());
        assert!(!folded_kept_entry.is_reported());
        assert!(!folded_kept_entry.tree_end_reported());
        drop(refused);

        // Budget sized so parent + active_top fit while active_bottom is trimmed from the bottom.
        let trimmed = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list", "maxBytes": 230 }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(trimmed.is_error, Some(true), "{trimmed:?}");
        assert!(trimmed.structured_content.is_none());
        let text = trimmed.content[0].as_text().unwrap().text.as_str();
        assert!(text.contains(&parent.id), "missing parent in:\n{text}");
        assert!(
            text.contains(&active_top.id),
            "missing surviving top active child in:\n{text}"
        );
        assert!(
            !text.contains(&active_bottom.id),
            "bottom active child should have been trimmed:\n{text}"
        );

        assert!(parent_entry.is_reported());
        assert!(active_top_entry.is_reported());
        assert!(
            !active_bottom_entry.is_reported(),
            "trimmed bottom active child must remain unreported"
        );
        assert!(folded_plain_entry.is_reported());
        assert!(!folded_plain_entry.tree_end_reported());
        assert!(folded_kept_entry.is_reported());
        assert!(folded_kept_entry.tree_end_reported());
    });

    tasks.shutdown();
}

#[test]
fn cross_session_parent_task_id_respects_scope_without_creating_session_entries() {
    let (runtime, tasks, session_a) = fixture(Limits::OFF);
    let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
    let session_b = Session::new(
        "session-b".into(),
        "session-b".into(),
        Arc::clone(&session_a.launch),
    );

    let (parent, _) = make_synthetic_task(
        &tasks,
        &session_a,
        "[codemode] parent()",
        None,
        Some(finished_final(false)),
        true,
    );
    let (child_a, child_a_entry) = make_synthetic_task(
        &tasks,
        &session_a,
        "echo from-a",
        Some(parent.id.clone()),
        Some(finished_final(false)),
        true,
    );
    let (child_b, child_b_entry) = make_synthetic_task(
        &tasks,
        &session_b,
        "echo from-b",
        Some(parent.id.clone()),
        Some(finished_final(false)),
        true,
    );
    assert!(session_b.existing(&parent).is_none());
    assert!(session_b.existing(&child_a).is_none());

    runtime.block_on(async {
        // Default scope with parentTaskId is "all": Session B sees Session A's child without
        // creating session entries in Session B for cross-session tasks.
        let all_view = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
            test_exec_context(&session_b),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(all_view.is_error, Some(true), "{all_view:?}");
        assert!(all_view.structured_content.is_none());
        let all_text = all_view.content[0].as_text().unwrap().text.as_str();
        assert_eq!(all_text.lines().count(), 2, "{all_text}");
        assert!(all_text.contains(&child_a.id), "{all_text}");
        assert!(all_text.contains(&child_b.id), "{all_text}");
        assert!(session_b.existing(&parent).is_none());
        assert!(session_b.existing(&child_a).is_none());
        assert!(!child_a_entry.is_reported());
        assert!(child_b_entry.is_reported());

        // Explicit scope: "session" restricts to Session B's own children.
        let session_view = crate::render::exec_agent_json(
            &service,
            serde_json::json!({
                "action": "list",
                "parentTaskId": parent.id,
                "scope": "session"
            }),
            test_exec_context(&session_b),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        assert_ne!(session_view.is_error, Some(true), "{session_view:?}");
        assert!(session_view.structured_content.is_none());
        let session_text = session_view.content[0].as_text().unwrap().text.as_str();
        assert_eq!(session_text.lines().count(), 1, "{session_text}");
        assert!(session_text.contains(&child_b.id), "{session_text}");
        assert!(!session_text.contains(&child_a.id), "{session_text}");
        assert!(session_b.existing(&parent).is_none());
        assert!(session_b.existing(&child_a).is_none());
    });

    tasks.shutdown();
}

#[test]
fn list_single_block_narrow_budget_tiers_and_ack_conservation() {
    let (_runtime, tasks, session) = fixture(Limits::OFF);
    let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
    let make_held_snapshot = |task: &Task, members: Option<Vec<Member>>| {
        let mut snap = task.notice_snapshot();
        crate::tasks::state::set_held(&mut snap, members);
        snap
    };

    // 1. 12 processes + maxBytes: 100 -> Tier 4 (`keeps <min-pid-name> +11` + ` … [cut]`),
    // records keeps_reported, and out-of-order members render identically.
    let members_ordered: Vec<Member> = (101..=112)
        .map(|pid| Member {
            pid,
            name: format!("worker-{pid}"),
        })
        .collect();
    let mut members_shuffled = members_ordered.clone();
    members_shuffled.reverse();
    let expected_pids: Vec<u32> = (101..=112).collect();

    let (task_a, entry_a) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 300 & # padding-for-narrow-budget-test",
        None,
        Some(finished_final(true)),
        false,
    );
    let snap_a = make_held_snapshot(&task_a, Some(members_ordered.clone()));
    let text_a = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_a),
            snapshot: snap_a,
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        100,
        test_exec_context(&session),
    );
    assert!(
        text_a.len() <= 100,
        "over budget ({}): {text_a}",
        text_a.len()
    );
    assert!(
        text_a.contains(" · keeps worker-101 +11"),
        "expected Tier 4 brief: {text_a}"
    );
    assert!(text_a.ends_with(" … [cut]"), "missing cut marker: {text_a}");
    assert!(entry_a.is_reported());
    assert!(entry_a.keeps_reported_eq(&expected_pids));

    // Out-of-order input yields the exact same text when normalized via set_held.
    let snap_shuffled = make_held_snapshot(&task_a, Some(members_shuffled));
    let text_shuffled = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_a),
            snapshot: snap_shuffled,
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        100,
        test_exec_context(&session),
    );
    assert_eq!(text_a, text_shuffled);

    // Boundary A: candidate_full.len() <= budget after replacing tree_full with tree_brief
    // must still append ` … [cut]` and fit within budget.
    let (task_short_cmd, entry_short_cmd) = make_synthetic_task(
        &tasks,
        &session,
        "a",
        None,
        Some(finished_final(true)),
        false,
    );
    let snap_short = make_held_snapshot(&task_short_cmd, Some(members_ordered.clone()));
    let full_short = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_short_cmd),
            snapshot: snap_short.clone(),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        4096,
        test_exec_context(&session),
    );
    // Pick budget smaller than `head + tree_full + 10` (so Tiers 1-3 fail) yet large enough
    // that `candidate_full(tree_brief).len() + 10 <= budget`.
    let budget_tier4_short = 90;
    assert!(budget_tier4_short < full_short.len(), "{full_short}");
    let text_boundary_a = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_short_cmd),
            snapshot: snap_short,
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        budget_tier4_short,
        test_exec_context(&session),
    );
    assert!(
        text_boundary_a.len() <= budget_tier4_short,
        "{text_boundary_a}"
    );
    assert!(
        text_boundary_a.contains(" · keeps worker-101 +11"),
        "{text_boundary_a}"
    );
    assert!(
        text_boundary_a.ends_with(" … [cut]"),
        "candidate_full <= budget must still carry cut marker: {text_boundary_a}"
    );
    assert!(entry_short_cmd.keeps_reported_eq(&expected_pids));

    // Boundary B: core.len() == budget - 10 exact boundary keeps all of core intact.
    let exact_core = format!("{} [exited 0] · keeps worker-101 +11", task_a.id);
    let exact_budget = exact_core.len() + " … [cut]".len();
    let text_boundary_b = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_a),
            snapshot: make_held_snapshot(&task_a, Some(members_ordered)),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        exact_budget,
        test_exec_context(&session),
    );
    assert_eq!(text_boundary_b, format!("{exact_core} … [cut]"));

    // 2. Long multibyte process name triggers Tier 5 (`keeps 12 processes` + ` … [cut]`)
    // without consuming keeps_reported.
    let mut mb_members: Vec<Member> = (201..=212)
        .map(|pid| Member {
            pid,
            name: format!("p{pid}"),
        })
        .collect();
    mb_members[0].name = "长进程名".repeat(8); // 96 UTF-8 bytes
    let mb_pids: Vec<u32> = (201..=212).collect();
    let (task_mb, entry_mb) = make_synthetic_task(
        &tasks,
        &session,
        "keeps sleep (999) # command text containing keeps must not false-ack",
        None,
        Some(finished_final(true)),
        false,
    );
    let text_mb = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_mb),
            snapshot: make_held_snapshot(&task_mb, Some(mb_members)),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        100,
        test_exec_context(&session),
    );
    assert!(text_mb.len() <= 100, "{text_mb}");
    assert!(
        text_mb.contains(" · keeps 12 processes"),
        "expected Tier 5 count marker: {text_mb}"
    );
    assert!(text_mb.ends_with(" … [cut]"), "{text_mb}");
    assert!(entry_mb.is_reported());
    assert!(
        !entry_mb.keeps_reported_eq(&mb_pids),
        "Tier 5 count-only cut must not consume keeps_reported"
    );

    // 3. !held_known and empty held set under narrow budget never produce `keeps 0 processes`,
    // and command text containing "keeps " never triggers false keeps_reported.
    let (task_unconf, entry_unconf) = make_synthetic_task(
        &tasks,
        &session,
        "echo keeps fake-process (1) and more padding to force narrow cut 0123456789abcdef",
        None,
        Some(finished_final(true)),
        false,
    );
    let text_unconf = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_unconf),
            snapshot: make_held_snapshot(&task_unconf, None),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        100,
        test_exec_context(&session),
    );
    assert!(text_unconf.len() <= 100, "{text_unconf}");
    assert!(!text_unconf.contains("keeps 0 processes"), "{text_unconf}");
    assert!(
        text_unconf.contains(" · keeps processes (unconfirmed)"),
        "{text_unconf}"
    );
    assert!(text_unconf.ends_with(" … [cut]"), "{text_unconf}");
    assert!(entry_unconf.is_reported());
    assert!(
        !entry_unconf.keeps_reported_eq(&[]),
        "!held_known must not record keeps_reported even when command contains 'keeps '"
    );

    let (task_empty, _entry_empty) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 30 & # long command padding to force truncation in narrow budget 0123456789abcdef",
        None,
        Some(finished_final(true)),
        false,
    );
    let text_empty = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_empty),
            snapshot: make_held_snapshot(&task_empty, Some(Vec::new())),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        50,
        test_exec_context(&session),
    );
    assert!(text_empty.len() <= 50, "{text_empty}");
    assert!(!text_empty.contains("keeps 0 processes"), "{text_empty}");

    // 4. Codemode parent with long summary under narrow budget triggers Tier 2:
    // confirms parent root while leaving folded children unreported.
    let (cm_parent, cm_parent_entry) = make_synthetic_task(
        &tasks,
        &session,
        "[codemode] long_orchestrator_padding_0123456789abcdef",
        None,
        Some(finished_final(false)),
        true,
    );
    let (cm_child_plain, cm_child_plain_entry) = make_synthetic_task(
        &tasks,
        &session,
        "echo done",
        Some(cm_parent.id.clone()),
        Some(finished_final(false)),
        true,
    );
    let (cm_child_kept, cm_child_kept_entry) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 0.1 &",
        Some(cm_parent.id.clone()),
        Some(finished_final(true)),
        true,
    );
    let parent_snap = cm_parent.notice_snapshot();
    let summary = ChildSummary {
        total: 4,
        done: 2,
        failed: 1,
        warned: 1,
        tree_ended: 1,
        active: 0,
        queued: 0,
        cancelled: 1,
        active_tasks: Vec::new(),
        folded_finished: vec![
            (Arc::clone(&cm_child_plain), false),
            (Arc::clone(&cm_child_kept), true),
        ],
    };
    // head + elapsed (~30 bytes) + 10 <= budget (48) < head + elapsed + summary (~95 bytes) + 10.
    let text_cm = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&cm_parent),
            snapshot: parent_snap,
            parent_task_id: None,
            children: Some(summary),
            repl_session: None,
        }],
        48,
        test_exec_context(&session),
    );
    let cm_first = text_cm.lines().next().unwrap_or("");
    assert!(cm_first.len() <= 48, "{text_cm}");
    assert!(cm_first.ends_with(" … [cut]"), "{text_cm}");
    assert!(cm_parent_entry.is_reported());
    assert!(
        !cm_child_plain_entry.is_reported(),
        "Tier 2 dropped summary so folded plain child must remain unreported"
    );
    assert!(
        !cm_child_kept_entry.is_reported() && !cm_child_kept_entry.tree_end_reported(),
        "Tier 2 dropped summary so folded kept child must remain unreported"
    );

    // 5. Control characters, newlines, and empty process names sanitize to single line + `pid <N>`.
    let (task_ctrl, _entry_ctrl) = make_synthetic_task(
        &tasks,
        &session,
        "echo ok\nline2\x07",
        None,
        Some(finished_final(true)),
        false,
    );
    let ctrl_members = vec![
        Member {
            pid: 301,
            name: "bad\n\t\x07name".into(),
        },
        Member {
            pid: 302,
            name: String::new(),
        },
        Member {
            pid: 303,
            name: " \r\n ".into(),
        },
    ];
    let text_ctrl = crate::render::render_list_items_for_test(
        &service,
        vec![ListedTask {
            task: Arc::clone(&task_ctrl),
            snapshot: make_held_snapshot(&task_ctrl, Some(ctrl_members)),
            parent_task_id: None,
            children: None,
            repl_session: None,
        }],
        4096,
        test_exec_context(&session),
    );
    assert_eq!(
        text_ctrl.lines().count(),
        1,
        "must stay single line: {text_ctrl:?}"
    );
    assert!(
        !text_ctrl.chars().any(char::is_control),
        "control chars leaked: {text_ctrl:?}"
    );
    assert!(
        text_ctrl.contains("keeps bad name (301), pid 302, pid 303"),
        "{text_ctrl}"
    );

    tasks.shutdown();
}

#[test]
fn list_folded_child_summary_shows_kept_ended_and_parent_drilldown() {
    let (runtime, tasks, session) = fixture(Limits::OFF);
    let service = Arc::new(crate::service::Service::new(Arc::clone(&tasks), false));
    let (parent, _) = make_synthetic_task(
        &tasks,
        &session,
        "[codemode] parent()",
        None,
        Some(finished_final(false)),
        true,
    );
    let (_plain, _) = make_synthetic_task(
        &tasks,
        &session,
        "echo plain",
        Some(parent.id.clone()),
        Some(finished_final(false)),
        true,
    );
    let (kept_ended, _) = make_synthetic_task(
        &tasks,
        &session,
        "sleep 0.1 &",
        Some(parent.id.clone()),
        Some(finished_final(true)),
        true,
    );

    runtime.block_on(async {
        let list = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list" }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        let text = list.content[0].as_text().unwrap().text.as_str();
        assert!(
            text.contains("2 tasks (2 done, 1 kept ended)"),
            "expected folded kept ended summary: {text}"
        );

        let drill = crate::render::exec_agent_json(
            &service,
            serde_json::json!({ "action": "list", "parentTaskId": parent.id }),
            test_exec_context(&session),
            crate::render::types::AgentDelivery::default(),
        )
        .await
        .result;
        let drill_text = drill.content[0].as_text().unwrap().text.as_str();
        assert!(
            drill_text.contains(&format!(
                "{} [exited 0] · kept processes ended",
                kept_ended.id
            )),
            "expected kept processes ended in drilldown: {drill_text}"
        );
    });

    tasks.shutdown();
}

#[test]
fn concurrent_list_snapshots_keep_parent_child_folding_consistent() {
    let (_runtime, tasks, session) = fixture(Limits::OFF);
    let (parent, _) = make_synthetic_task(
        &tasks,
        &session,
        "[codemode] concurrent()",
        None,
        None,
        false,
    );
    let done_mutating = AtomicBool::new(false);

    let verify_default = |res: &ListedResult| {
        for item in &res.items {
            assert_ne!(
                item.parent_task_id.as_deref(),
                Some(parent.id.as_str()),
                "child promoted as orphan while parent is present"
            );
        }
        let parent_item = res
            .items
            .iter()
            .find(|item| item.task.id == parent.id)
            .expect("parent must appear in unfiltered view");
        if let Some(children) = &parent_item.children {
            let finished = children.done + children.failed;
            assert_eq!(children.total, children.active + finished);
            assert_eq!(children.folded_finished.len(), finished);
            assert_eq!(
                children.active_tasks.len(),
                children.active.min(MAX_INLINE_ACTIVE)
            );
            assert!(children.warned <= finished);
            assert!(children.tree_ended <= finished);
            let finished_ids: HashSet<&str> = children
                .folded_finished
                .iter()
                .map(|(t, _)| t.id.as_str())
                .collect();
            for (child, snap) in &children.active_tasks {
                assert!(
                    snap.state == "running" || snap.kept,
                    "inactive child in active_tasks: {}",
                    snap.state
                );
                assert!(!finished_ids.contains(child.id.as_str()));
            }
        }
    };

    std::thread::scope(|scope| {
        let writer_tasks = &tasks;
        let writer_session = &session;
        let parent_ref = &parent;
        let done_flag = &done_mutating;
        scope.spawn(move || {
            let mut spawned: Vec<Arc<Task>> = Vec::new();
            for idx in 0..32usize {
                let (child, _) = make_synthetic_process_task(
                    writer_tasks,
                    writer_session,
                    &format!("step-{idx}"),
                    Some(parent_ref.id.clone()),
                    None,
                    false,
                );
                spawned.push(child);
                if idx >= 2 {
                    let prev = &spawned[idx - 2];
                    let kept = idx % 3 == 0;
                    let exit_code = if idx % 5 == 0 { Some(1) } else { Some(0) };
                    {
                        let _reg = lock(&writer_tasks.registry);
                        *lock(&prev.end) = Some(Final {
                            exit_code,
                            killed: false,
                            expired: false,
                            forced_end: false,
                            elapsed: Duration::from_millis(5),
                            output_open: false,
                            leftovers: Vec::new(),
                            kept,
                        });
                        if !kept {
                            prev.tree_done.send_replace(true);
                        }
                    }
                }
                if idx >= 5 && (idx - 5) % 3 == 0 {
                    let kept_child = &spawned[idx - 5];
                    let _reg = lock(&writer_tasks.registry);
                    let _ = kept_child.tree_ended_at.set(Instant::now());
                    kept_child.tree_done.send_replace(true);
                }
                std::thread::yield_now();
            }
            {
                let _reg = lock(&writer_tasks.registry);
                *lock(&parent_ref.end) = Some(finished_final(false));
                parent_ref.tree_done.send_replace(true);
            }
            done_flag.store(true, Ordering::Release);
        });

        for reader_idx in 0..3usize {
            let reader_tasks = &tasks;
            let reader_session = &session;
            let parent_id = parent.id.as_str();
            let done_flag = &done_mutating;
            scope.spawn(move || {
                let mut checks = 0usize;
                loop {
                    let finished = done_flag.load(Ordering::Acquire);
                    let all_scope = reader_idx % 2 == 0;
                    let listed = reader_tasks
                        .listed(
                            reader_session,
                            ListQuery {
                                all_scope,
                                active_filter: None,
                                parent_task_id: None,
                                limit: 50,
                            },
                            &mut |_| Ok(()),
                            &mut |_| Ok(Some(Vec::new())),
                        )
                        .unwrap()
                        .unwrap();
                    verify_default(&listed);

                    let drill = reader_tasks
                        .listed(
                            reader_session,
                            ListQuery {
                                all_scope: true,
                                active_filter: None,
                                parent_task_id: Some(parent_id),
                                limit: 50,
                            },
                            &mut |_| Ok(()),
                            &mut |_| Ok(Some(Vec::new())),
                        )
                        .unwrap()
                        .unwrap();
                    assert!(drill.total_count <= 32);
                    checks += 1;
                    if finished && checks >= 4 {
                        break;
                    }
                    std::thread::yield_now();
                }
            });
        }
    });

    tasks.shutdown();
}
