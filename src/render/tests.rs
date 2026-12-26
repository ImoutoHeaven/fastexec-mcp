use super::*;
use crate::env::LaunchContext;
use crate::id::parse_handle;
use crate::service::core::{
    RenderSlot, ServiceError, output_incomplete, script_report, task_io_ok, task_warnings,
    text_workspace_bytes,
};
use crate::service::{ExecContext, Service};
use crate::tasks::session::{Session, TaskEntry};
use crate::tasks::state::Snapshot;
use crate::tasks::{self, Tasks};
use base64::Engine;
use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::{Value, json};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

mod admission;
mod attachments;
mod list;
mod pty_receipts;

struct ReadWake {
    memory: Arc<crate::lease::BytePool>,
    slots: Arc<Semaphore>,
    used: AtomicUsize,
    permits: AtomicUsize,
    woken: AtomicBool,
}

impl Wake for ReadWake {
    fn wake(self: Arc<Self>) {
        self.used.store(self.memory.used(), Ordering::Relaxed);
        self.permits
            .store(self.slots.available_permits(), Ordering::Relaxed);
        self.woken.store(true, Ordering::Release);
    }
}

impl ReadWake {
    fn observe(
        memory: &Arc<crate::lease::BytePool>,
        slots: &Arc<Semaphore>,
        next: std::pin::Pin<&mut impl Future>,
    ) -> Arc<Self> {
        let observed = Arc::new(Self {
            memory: Arc::clone(memory),
            slots: Arc::clone(slots),
            used: AtomicUsize::new(usize::MAX),
            permits: AtomicUsize::new(usize::MAX),
            woken: AtomicBool::new(false),
        });
        let waker = Waker::from(Arc::clone(&observed));
        assert!(next.poll(&mut Context::from_waker(&waker)).is_pending());
        observed
    }
}

fn script_fixture() -> (Arc<Service>, Arc<Tasks>, Arc<Session>) {
    let tasks = Tasks::new(tasks::Limits::OFF).unwrap();
    let service = Arc::new(Service::new(Arc::clone(&tasks), false));
    let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
    let session = Session::new("script-test".into(), "script-test".into(), launch);
    (service, tasks, session)
}

fn script_ctx(session: &Arc<Session>) -> ExecContext<'_> {
    ExecContext {
        session,
        launch: None,
        cancel: CancellationToken::new(),
        progress: None,
        call_id: None,
        parent_task_id: None,
        queued_guard: None,
        on_started: None,
        input_owner: Default::default(),
    }
}

async fn run_codemode_agent(
    service: &Arc<Service>,
    request: crate::codemode::control::Request,
    mut ctx: ExecContext<'_>,
    delivery: AgentDelivery<'_>,
    transfer: bool,
) -> TrackedResult {
    let slot = delivery.daemon_ipc.as_ref().map(|d| d.slot);
    let outcome = crate::codemode::prepare_script(service, request, &mut ctx, slot, transfer).await;
    finish_exec_agent(service, outcome, &ctx, &delivery).await
}

fn text_of(result: &CallToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|b| b.as_text().map(|t| t.text.clone()))
        .collect()
}

fn task_handle_of(result: &CallToolResult) -> String {
    assert!(result.structured_content.is_none(), "{result:?}");
    let text = text_of(result);
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix('[')
            && let Some((_, after)) = rest.split_once("] ")
            && let Some(token) = after.split(" · ").next()
            && token.contains('.')
        {
            return token.to_owned();
        }
    }
    panic!("no task handle found in:\n{text}");
}

async fn list_fixture() -> (Arc<Service>, Arc<Tasks>, Arc<Session>, Arc<TaskEntry>) {
    finished_script("return undefined;").await
}

async fn finished_script(code: &str) -> (Arc<Service>, Arc<Tasks>, Arc<Session>, Arc<TaskEntry>) {
    let (service, tasks, session) = script_fixture();
    let ((task, entry, _), _) = crate::codemode::spawn_script(
        &tasks,
        crate::codemode::ScriptSpawnArgs {
            code: code.into(),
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
        "abcd".into(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), task.done().wait_for(|done| *done))
        .await
        .unwrap()
        .unwrap();
    assert!(!entry.is_reported());
    (service, tasks, session, entry)
}

fn pixel_url() -> String {
    let mut bytes = Vec::new();
    image::DynamicImage::new_rgb8(1, 1)
        .write_to(
            &mut std::io::Cursor::new(&mut bytes),
            image::ImageFormat::Png,
        )
        .unwrap();
    format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(bytes)
    )
}

fn image_count(result: &CallToolResult) -> usize {
    serde_json::to_value(&result.content)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| block["type"] == "image")
        .count()
}

#[test]
fn patch_formatting_covers_singular_plural_and_source_updated() {
    use crate::files::FileError;
    use crate::files::patch::{PatchData, PatchError, PatchReceipt};

    assert_eq!(
        super::files::format_patch_data(&PatchData {
            applied: 1,
            added: 1,
            updated: 0,
            deleted: 0,
            moved: 0,
        }),
        "Applied 1 patch section (1 added, 0 updated, 0 deleted, 0 moved)."
    );
    assert_eq!(
        super::files::format_patch_data(&PatchData {
            applied: 4,
            added: 1,
            updated: 1,
            deleted: 1,
            moved: 1,
        }),
        "Applied 4 patch sections (1 added, 1 updated, 1 deleted, 1 moved)."
    );

    assert_eq!(
        super::files::format_patch_error(&PatchError::new(
            FileError::Validation("Patch context not found in src/a.rs.".into()),
            PatchReceipt {
                applied: 1,
                section: Some(2),
                line: Some(6),
                source_updated: false,
            },
        )),
        "Patch context not found in src/a.rs (1 section applied; failed at section 2, line 6)."
    );
    assert_eq!(
        super::files::format_patch_error(&PatchError::new(
            FileError::Io("Rename failed for src/a.rs".into()),
            PatchReceipt {
                applied: 0,
                section: Some(1),
                line: Some(2),
                source_updated: true,
            },
        )),
        "Rename failed for src/a.rs (0 sections applied; failed at section 1, line 2; source file was updated before move failed)."
    );
    assert_eq!(
        super::files::format_patch_error(&PatchError::new(
            FileError::Io("Write failed".into()),
            PatchReceipt {
                applied: 2,
                section: Some(3),
                line: None,
                source_updated: false,
            },
        )),
        "Write failed (2 sections applied; failed at section 3)."
    );
    assert_eq!(
        super::files::format_patch_error(&PatchError::new(
            FileError::Validation("Missing header".into()),
            PatchReceipt {
                applied: 0,
                section: None,
                line: Some(1),
                source_updated: false,
            },
        )),
        "Missing header (0 sections applied; failed at line 1)."
    );
    let prefix_err = super::files::format_patch_error(&PatchError::new(
        FileError::Io("Disk full".into()),
        PatchReceipt {
            applied: 1,
            section: None,
            line: None,
            source_updated: false,
        },
    ));
    assert_eq!(prefix_err, "Disk full (1 section applied).");
    assert!(!prefix_err.contains("nothing was changed"));
}

#[tokio::test]
async fn call_tracked_edit_enforces_patch_policy_and_strict_decoding() {
    let dir = std::env::temp_dir().join(format!(
        "fastexec-render-patch-{}",
        crate::id::random_chars(8).unwrap()
    ));
    let off = Arc::new(LaunchContext::new(dir.clone(), Vec::new()));
    let on = Arc::new(LaunchContext::new(
        dir,
        vec![(crate::env::PATCH.into(), "on".into())],
    ));

    let off_res = super::files::call_tracked(
        "edit",
        json!({"patch": "*** Begin Patch\n*** End Patch"}),
        Arc::clone(&off),
        false,
        None,
        Default::default(),
    )
    .await;
    assert_eq!(off_res.result.is_error, Some(true));
    let off_msg = text_of(&off_res.result);
    assert!(
        off_msg.starts_with("failed to deserialize parameters:")
            && off_msg.contains("unknown field `patch`")
            && !off_msg.contains("sections applied"),
        "{off_msg}"
    );

    for bad in [
        json!({"patch": ""}),
        json!({"patch": null}),
        json!({"path": null, "edits": []}),
        json!({"patch": "x", "path": "a.txt"}),
        json!({"path": "a.txt"}),
        json!({"mode": "patch", "patch": "x"}),
        json!({}),
    ] {
        let res = super::files::call_tracked(
            "edit",
            bad.clone(),
            Arc::clone(&on),
            false,
            None,
            Default::default(),
        )
        .await;
        assert_eq!(res.result.is_error, Some(true), "{bad}");
        let msg = text_of(&res.result);
        assert!(
            msg.starts_with("failed to deserialize parameters:") && !msg.contains("applied"),
            "{bad}: {msg}"
        );
    }

    let ws_res = super::files::call_tracked(
        "edit",
        json!({"patch": "  "}),
        Arc::clone(&on),
        false,
        None,
        Default::default(),
    )
    .await;
    assert_eq!(ws_res.result.is_error, Some(true));
    let ws_msg = text_of(&ws_res.result);
    assert!(
        ws_msg.contains("*** Begin Patch")
            && ws_msg.contains("(0 sections applied; failed at line 1)."),
        "{ws_msg}"
    );
}

#[tokio::test]
async fn patch_tracked_real_failure_formats_without_duplication() {
    use crate::files::patch::fs::TestHooks;
    use crate::files::patch::patch_for_test;

    let dir = std::env::temp_dir().join(format!(
        "fastexec-render-real-patch-{}",
        crate::id::random_chars(8).unwrap()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("b.txt"), b"actual\n").unwrap();
    let launch = Arc::new(LaunchContext::new(
        dir.clone(),
        vec![(crate::env::PATCH.into(), "on".into())],
    ));

    // 1. Real failing patch_core through call_tracked: Phase-1 precheck fails section 2 before committing section 1.
    let patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: a.txt\n",
        "+one\n",
        "*** Update File: b.txt\n",
        "@@\n",
        "-missing\n",
        "+two\n",
        "*** End Patch"
    );
    let res = super::files::call_tracked(
        "edit",
        json!({ "patch": patch }),
        Arc::clone(&launch),
        false,
        None,
        Default::default(),
    )
    .await;
    assert_eq!(res.result.is_error, Some(true));
    assert!(!res.overload);
    let shown_b = crate::files::path::display_path(&dir.join("b.txt"));
    let hint_b = crate::files::path::bounded_path_hint(&shown_b);
    assert_eq!(
        text_of(&res.result),
        format!(
            "Patch context not found in {hint_b} (0 sections applied; failed at section 2, line 5)."
        )
    );
    assert!(!dir.join("a.txt").exists());
    std::fs::write(dir.join("a.txt"), b"one\n").unwrap();

    for body in ["", "@@\n-one\n+changed\n"] {
        let patch = format!(
            "*** Begin Patch\n*** Update File: a.txt\n*** Move to: b.txt\n{body}*** End Patch"
        );
        let err = patch_for_test(&patch, &launch, None)
            .run(|o| o.result)
            .unwrap_err();
        let text = super::files::format_patch_error(&err);
        assert!(
            text.contains("line 3; this move did not update the source file"),
            "{text}"
        );
        assert_eq!(std::fs::read(dir.join("a.txt")).unwrap(), b"one\n");
    }

    // 2. Real failing move after source save -> single source-updated note in format_patch_error.
    std::fs::write(dir.join("mv_src.txt"), b"before\n").unwrap();
    let hooks = TestHooks {
        rename_override: Some(Box::new(|_, _, _| {
            Some(Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "injected cross-device",
            )))
        })),
        ..Default::default()
    };
    let move_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: mv_ok.txt\n",
        "+ok\n",
        "*** Update File: mv_src.txt\n",
        "*** Move to: mv_dst.txt\n",
        "@@\n",
        "-before\n",
        "+after\n",
        "*** End Patch"
    );
    let err = patch_for_test(move_patch, &launch, Some(&hooks))
        .run(|o| o.result)
        .unwrap_err();
    assert_eq!(err.receipt.applied, 1);
    assert_eq!(err.receipt.section, Some(2));
    assert_eq!(err.receipt.line, Some(4));
    assert!(err.receipt.source_updated);
    let shown_mv = crate::files::path::display_path(&dir.join("mv_src.txt"));
    let hint_mv = crate::files::path::bounded_path_hint(&shown_mv);
    let formatted = super::files::format_patch_error(&err);
    assert!(
        formatted.ends_with(&format!(
            "({hint_mv}) (1 section applied; failed at section 2, line 4; source file was updated before move failed)."
        )),
        "{formatted}"
    );
    assert_eq!(
        formatted.matches("source file was updated").count(),
        1,
        "{formatted}"
    );
    assert_eq!(
        formatted.matches("1 section applied").count(),
        1,
        "{formatted}"
    );

    // 3. Real failing move via before_move_recheck after section 1 -> sourceUpdated: true, no stale edit prompt.
    std::fs::write(dir.join("rc_src.txt"), b"before\n").unwrap();
    let _ = std::fs::remove_file(dir.join("mv_ok.txt"));
    let recheck_hooks = TestHooks {
        before_move_recheck: Some(Box::new(|_, src, _| {
            std::fs::write(src, b"raced\n").unwrap();
        })),
        ..Default::default()
    };
    let recheck_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: mv_ok.txt\n",
        "+ok\n",
        "*** Update File: rc_src.txt\n",
        "*** Move to: rc_dst.txt\n",
        "@@\n",
        "-before\n",
        "+after\n",
        "*** End Patch"
    );
    let rc_err = patch_for_test(recheck_patch, &launch, Some(&recheck_hooks))
        .run(|o| o.result)
        .unwrap_err();
    assert_eq!(rc_err.receipt.applied, 1);
    assert_eq!(rc_err.receipt.section, Some(2));
    assert_eq!(rc_err.receipt.line, Some(4));
    assert!(rc_err.receipt.source_updated);
    let rc_formatted = super::files::format_patch_error(&rc_err);
    assert!(
        rc_formatted.contains("1 section applied; failed at section 2, line 4; source file was updated before move failed"),
        "{rc_formatted}"
    );
    assert!(
        !rc_formatted.contains("read it again and retry the edit"),
        "{rc_formatted}"
    );

    // 4. Long Windows backup recovery path survives patch_for_test + format_patch_error intact.
    let long_dir = format!("C:/nothing was changed/{}/workspace", "nested/".repeat(510));
    let backup = format!("{long_dir}\\.fastexec-save-0123456789abcdef0123456789abcdef");
    let raw_recovery = format!(
        "could not replace {long_dir}/doc.txt (Access is denied. (os error 5)) or restore it (Access is denied. (os error 5)); the original file is preserved at {backup}"
    );
    std::fs::write(dir.join("rec_src.txt"), b"before\n").unwrap();
    let rec_hooks = TestHooks {
        rename_override: Some(Box::new(move |_, _, _| {
            Some(Err(std::io::Error::other(raw_recovery.clone())))
        })),
        ..Default::default()
    };
    let rec_err = patch_for_test(
        "*** Begin Patch\n*** Update File: rec_src.txt\n*** Move to: rec_dst.txt\n@@\n-before\n+after\n*** End Patch",
        &launch,
        Some(&rec_hooks),
    )
    .run(|o| o.result)
    .unwrap_err();
    let rec_formatted = super::files::format_patch_error(&rec_err);
    assert!(rec_formatted.contains(&backup), "{rec_formatted}");

    let _ = std::fs::remove_dir_all(&dir);
}
