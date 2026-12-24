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
