//! Shared execution resources, snapshots, and diagnostics for Agent and Program delivery.

use super::schema::{Action, ListState, View};
use crate::env::LaunchContext;
use crate::files;
use crate::id::parse_handle;
use crate::lease::{Lease, Owner};
use crate::platform::members::{Member, MemberBudget};
use crate::platform::process::Tree;
use crate::tasks::script::{
    CallInfo, QueuedStartGuard, ReplSessionReport, ReportSnapshot, ScriptControl,
};
use crate::tasks::session::{Reader, Session, TaskEntry};
use crate::tasks::state::{ReadState, Snapshot, Task};
use crate::tasks::{self, ListedTask, TaskError, Tasks};
use crate::term::output::Window;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OnceCell, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore, watch};
use tokio::time::{Instant, timeout_at};
use tokio_util::sync::CancellationToken;

const KILL_WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Consumer {
    Agent,
    Program,
}

/// Shared core execution context for both Agent and Program calls.
pub struct ExecContext<'a> {
    pub session: &'a Arc<Session>,
    pub launch: Option<&'a Arc<LaunchContext>>,
    pub cancel: CancellationToken,
    /// The call replaces this with its latest progress message; a forwarder sends them.
    pub progress: Option<watch::Sender<Option<crate::wait::Progress>>>,
    /// The daemon's call ID, kept on a task a start creates so `list` can name the call that
    /// started it. The stdio adapter has no call IDs, so it passes `None`.
    pub call_id: Option<u64>,
    pub parent_task_id: Option<String>,
    /// Tracks an admitted nested `exec start` until it enters `registry.tasks`.
    pub queued_guard: Option<QueuedStartGuard>,
    /// Nested script handle; records starts before cancellation and checks task ownership.
    pub on_started: Option<&'a ScriptControl>,
    /// Keeps decoded arguments alive through worker-owned copies after caller cancellation.
    pub input_owner: Owner,
}

impl<'a> ExecContext<'a> {
    pub(super) fn progress(&self) -> Option<crate::wait::ProgressSink<'_>> {
        Some((self.progress.as_ref()?, self.launch().control_memory()))
    }

    pub(crate) fn launch(&self) -> &'a Arc<LaunchContext> {
        self.launch.unwrap_or(&self.session.launch)
    }
}

pub struct PreparedList {
    pub(crate) total_count: usize,
    pub(crate) items: Vec<ListedTask>,
    pub(crate) parent_filter: Option<String>,
    pub(crate) state_filter: Option<ListState>,
    pub(crate) view: View,
    pub(crate) workspace: Lease,
    pub(crate) permit: Option<Arc<OwnedSemaphorePermit>>,
}

impl PreparedList {
    /// Marks only tasks started by the calling script (top-level, active children, and folded
    /// finished children) reported in `session`, without modifying outer-session entries or
    /// `keeps_reported`.
    pub(crate) fn commit_program(self, session: &Session, on_started: Option<&ScriptControl>) {
        let owns = |task: &Task| on_started.is_some_and(|script| script.owns(&task.id));
        for item in &self.items {
            if owns(&item.task)
                && let Some(entry) = session.existing(&item.task)
            {
                entry.mark_reported(&item.snapshot);
            }
            if let Some(children) = &item.children {
                for (child, snapshot) in &children.active_tasks {
                    if owns(child)
                        && let Some(entry) = session.existing(child)
                    {
                        entry.mark_reported(snapshot);
                    }
                }
                for (child, tree_ended) in &children.folded_finished {
                    if owns(child)
                        && let Some(entry) = session.existing(child)
                    {
                        entry.mark_finished_reported(*tree_ended);
                    }
                }
            }
        }
    }
}

pub(super) struct ReadTarget {
    pub(super) task: Arc<Task>,
    pub(super) entry: Arc<TaskEntry>,
    pub(super) reader: Arc<Reader>,
    pub(super) state: OwnedMutexGuard<ReadState>,
}

/// A handle's read gate, held by queued waits and blocking reads even after cancellation.
pub(super) async fn read_gate(
    reader: &Reader,
    cancel: &CancellationToken,
) -> Result<OwnedMutexGuard<ReadState>, ServiceError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            Err(ServiceError::Cancelled(
                "Cancelled before the output was read; the task keeps running.".into(),
            ))
        }
        state = reader.read_gate().lock_owned() => Ok(state),
    }
}

pub(super) fn task_error(error: TaskError, task: &Task) -> ServiceError {
    match error {
        TaskError::Overload(message) => ServiceError::Overload(
            message,
            Some(TaskMeta {
                bare_task_id: task.id.clone(),
                log_path: files::path::display_path(&task.log_path),
            }),
        ),
        error => error.into(),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PollInputReceipt {
    pub input_bytes: Option<usize>,
    pub keys_sent: usize,
    pub eof_sent: bool,
    pub pty: bool,
}

#[derive(Debug)]
pub struct TaskMeta {
    pub bare_task_id: String,
    pub log_path: String,
}

#[derive(Debug)]
pub enum ServiceError {
    Validation(String),
    NotFound(String),
    Cancelled(String),
    Overload(String, Option<TaskMeta>),
    Io(String),
}

impl ServiceError {
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::Validation(s)
            | Self::NotFound(s)
            | Self::Cancelled(s)
            | Self::Overload(s, _)
            | Self::Io(s) => s,
        }
    }
}

impl From<String> for ServiceError {
    fn from(message: String) -> Self {
        Self::Io(message)
    }
}

impl From<&str> for ServiceError {
    fn from(message: &str) -> Self {
        Self::Io(message.to_owned())
    }
}

impl std::ops::Deref for ServiceError {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        self.message()
    }
}

impl From<tasks::TaskError> for ServiceError {
    fn from(error: tasks::TaskError) -> Self {
        match error {
            tasks::TaskError::Validation(message) => Self::Validation(message),
            tasks::TaskError::Overload(message) => Self::Overload(message, None),
            tasks::TaskError::Cancelled(message) => Self::Cancelled(message),
            tasks::TaskError::Io(message) => Self::Io(message),
        }
    }
}

/// A local daemon call obtains one render slot on demand and keeps it until encoding.
pub struct RenderSlot<'a> {
    pool: &'a Arc<Semaphore>,
    permit: OnceCell<Arc<OwnedSemaphorePermit>>,
}

impl<'a> RenderSlot<'a> {
    pub(crate) fn new(pool: &'a Arc<Semaphore>) -> Self {
        Self {
            pool,
            permit: OnceCell::new(),
        }
    }

    pub(crate) fn try_hold(&self) -> Option<Arc<OwnedSemaphorePermit>> {
        if let Some(permit) = self.permit.get() {
            return Some(Arc::clone(permit));
        }
        let permit = Arc::new(Arc::clone(self.pool).try_acquire_owned().ok()?);
        self.permit
            .set(Arc::clone(&permit))
            .expect("one renderer per call");
        Some(permit)
    }

    pub(crate) async fn hold(&self) -> Arc<OwnedSemaphorePermit> {
        Arc::clone(
            self.permit
                .get_or_init(|| async {
                    Arc::new(
                        Arc::clone(self.pool)
                            .acquire_owned()
                            .await
                            .expect("render pool never closes"),
                    )
                })
                .await,
        )
    }
}

pub(super) const RENDER_WAIT: Duration = Duration::from_millis(100);

pub(super) async fn render_permit(
    render_slot: Option<&RenderSlot<'_>>,
    cancel: &CancellationToken,
) -> Result<Option<Arc<OwnedSemaphorePermit>>, ServiceError> {
    let Some(slot) = render_slot else {
        return Ok(None);
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ServiceError::Cancelled(
            "Cancelled while reading output; use poll to continue.".into(),
        )),
        permit = slot.hold() => Ok(Some(permit)),
    }
}

pub(super) async fn task_render_permit(
    render_slot: Option<&RenderSlot<'_>>,
    cancel: &CancellationToken,
    action: Action,
    task: &Task,
    reader: &Reader,
) -> Result<Option<Arc<OwnedSemaphorePermit>>, ServiceError> {
    let Some(slot) = render_slot else {
        return Ok(None);
    };
    if action == Action::Kill {
        return render_permit(render_slot, cancel).await;
    }
    if let Some(permit) = slot.try_hold() {
        return Ok(Some(permit));
    }
    // Keep the cursor transaction intact, but yield to kill on this reader
    // so queued polls cannot each add a render timeout to its wait.
    let mut kills = reader.pending_kills();
    tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(ServiceError::Cancelled(
            "Cancelled while reading output; use poll to continue.".into(),
        )),
        _ = kills.wait_for(|count| *count > 0) => {}
        _ = tokio::time::sleep(RENDER_WAIT) => {}
        permit = slot.hold() => return Ok(Some(permit)),
    }
    let recovery = match action {
        Action::Poll => "Poll the same task for output only. Do not resend input, keys, or resize.",
        Action::Transcript => "Repeat transcript for the same task or read its log.",
        _ => "Poll the task or read its log. Do not replay the original operation.",
    };
    Err(task_error(
        tasks::TaskError::Overload(format!(
            "The task exists and may still be running. Its output was not read because the daemon is rendering other results.\ntaskId: {}\nlogPath: {}\n{recovery}",
            reader.handle(&task.id),
            files::path::display_path(&task.log_path),
        )),
        task,
    ))
}

pub(crate) fn text_workspace_bytes(bytes: usize) -> usize {
    bytes
        .saturating_mul(16)
        .saturating_add(128 << 10)
        .saturating_add(crate::term::output::DETECT_SAMPLE_BYTES)
        .saturating_add(4 << 10)
}

pub(crate) fn window_read_error(
    error: std::io::Error,
    launch: &LaunchContext,
    task: &Task,
) -> ServiceError {
    if error.kind() == std::io::ErrorKind::OutOfMemory {
        PreparedSnapshot::overload(launch, task)
    } else {
        ServiceError::Io(format!("Cannot read the task log: {error}."))
    }
}

pub(crate) fn overload_task_message(limit: usize, meta: &TaskMeta) -> String {
    format!(
        "Server active memory budget ({limit} bytes) is full while encoding the response; the operation ran (taskId: {}, logPath: {}). Do not retry start or resend input; poll taskId without input once in-flight transfers complete.",
        meta.bare_task_id, meta.log_path
    )
}

/// Snapshot strings can coexist with warning/status formatting, cloned fields,
/// the joined body and its growing suffix. Thirty-two times their source capacity,
/// including per-member/diagnostic keys, bounds those copies and geometric capacities.
pub(crate) fn metadata_workspace_bytes(bytes: usize) -> usize {
    bytes.saturating_mul(32)
}

pub(crate) fn resize_metadata_workspace(
    workspace: &mut Lease,
    target: usize,
    launch: &LaunchContext,
    action: Action,
) -> Result<(), String> {
    if workspace.try_resize(target) {
        return Ok(());
    }
    let replacement = launch
        .memory()
        .try_acquire(target)
        .or_else(|| {
            matches!(action, Action::List | Action::Kill)
                .then(|| launch.control_memory().try_acquire(target))
                .flatten()
        })
        .ok_or_else(|| {
            format!(
                "Server active memory budget ({} bytes) is full while preparing task metadata.",
                launch.memory().limit()
            )
        })?;
    // Acquire the replacement before releasing the old pool's charge.
    *workspace = replacement;
    Ok(())
}

pub(crate) fn metadata_members(
    tree: &Tree,
    workspace: &mut Lease,
    launch: &LaunchContext,
    action: Action,
) -> Result<Option<Vec<Member>>, String> {
    metadata_members_with(tree, workspace, |held, target| {
        resize_metadata_workspace(held, target, launch, action)
    })
}

pub(crate) fn metadata_members_with(
    tree: &Tree,
    workspace: &mut Lease,
    resize: impl Fn(&mut Lease, usize) -> Result<(), String>,
) -> Result<Option<Vec<Member>>, String> {
    let retained = workspace.bytes();
    let (members, refused) = {
        let mut reserve = |bytes| resize(workspace, retained.saturating_add(bytes)).is_ok();
        let mut budget = MemberBudget::new(&mut reserve);
        let members = tree.members_with_budget(&mut budget);
        (members, budget.refused())
    };
    if refused {
        drop(members);
        workspace.shrink_to(retained);
        return Err("Server active memory budget is full while reading task process names.".into());
    }
    let text = members.as_ref().map_or(0, |members| {
        members
            .iter()
            .map(|member| member.name.capacity().saturating_add(32))
            .fold(0, usize::saturating_add)
    });
    if let Err(error) = resize(
        workspace,
        retained.saturating_add(metadata_workspace_bytes(text)),
    ) {
        drop(members);
        workspace.shrink_to(retained);
        return Err(error);
    }
    Ok(members)
}

// Snapshot text drops before the workspace, including on cancellation across an await.
pub(crate) struct PreparedSnapshot {
    pub(crate) value: Snapshot,
    pub(crate) workspace: Lease,
}

impl PreparedSnapshot {
    pub(crate) fn overload(launch: &LaunchContext, task: &Task) -> ServiceError {
        let meta = TaskMeta {
            bare_task_id: task.id.clone(),
            log_path: files::path::display_path(&task.log_path),
        };
        ServiceError::Overload(
            overload_task_message(launch.memory().limit(), &meta),
            Some(meta),
        )
    }

    #[cfg(test)]
    pub(crate) async fn new(
        task: &Arc<Task>,
        launch: &Arc<LaunchContext>,
        action: Action,
    ) -> Result<Self, ServiceError> {
        Self::with_read(task, launch, action, ())
            .await
            .map(|(snapshot, ())| snapshot)
    }

    pub(super) async fn with_read<T: Send + 'static>(
        task: &Arc<Task>,
        launch: &Arc<LaunchContext>,
        action: Action,
        read: T,
    ) -> Result<(Self, T), ServiceError> {
        let mut workspace = Lease::empty(launch.memory());
        let fixed = task
            .id
            .capacity()
            .saturating_add(task.log_path.capacity().saturating_mul(3))
            .saturating_add(512);
        resize_metadata_workspace(
            &mut workspace,
            metadata_workspace_bytes(fixed),
            launch,
            action,
        )
        .map_err(|_| Self::overload(launch, task))?;
        let value = task
            .snapshot_reserved(&mut |bytes| {
                let target = workspace
                    .bytes()
                    .saturating_add(metadata_workspace_bytes(bytes));
                resize_metadata_workspace(&mut workspace, target, launch, action)
            })
            .map_err(|_| Self::overload(launch, task))?;
        // A cancelled caller must not let another read overtake a queued member query.
        let held = (Self { value, workspace }, read);
        if !held.0.value.kept {
            return Ok(held);
        }

        let task = Arc::clone(task);
        let launch = Arc::clone(launch);
        tokio::task::spawn_blocking(move || {
            let mut held = held;
            let snapshot = &mut held.0;
            let workspace = std::cell::RefCell::new(&mut snapshot.workspace);
            task.sample_members(
                &mut snapshot.value,
                &mut |bytes| {
                    let mut held = workspace.borrow_mut();
                    let target = held.bytes().saturating_add(metadata_workspace_bytes(bytes));
                    resize_metadata_workspace(&mut held, target, &launch, action)
                },
                &mut |tree| metadata_members(tree, &mut workspace.borrow_mut(), &launch, action),
            )
            .map_err(|_| Self::overload(&launch, &task))?;
            Ok(held)
        })
        .await
        .map_err(|error| format!("Cannot inspect the task's remaining processes: {error}."))?
    }

    pub(crate) fn refresh(
        &mut self,
        task: &Task,
        launch: &LaunchContext,
        action: Action,
        cursor: u64,
    ) -> Result<(), ServiceError> {
        let workspace = &mut self.workspace;
        task.refresh_snapshot_output(&mut self.value, cursor, &mut |bytes| {
            let target = workspace
                .bytes()
                .saturating_add(metadata_workspace_bytes(bytes));
            resize_metadata_workspace(workspace, target, launch, action)
        })
        .map_err(|_| Self::overload(launch, task))
    }
}

pub(super) async fn kill_and_lock_reader(
    task: &Arc<Task>,
    entry: &TaskEntry,
    key: Option<&str>,
    cancel: &CancellationToken,
) -> Result<(Arc<Reader>, OwnedMutexGuard<ReadState>), TaskError> {
    let deadline = Instant::now() + KILL_WAIT;
    let cleanup = task.start_kill(false);
    // Pin the cursor across cleanup, but report cleanup failures before reader errors.
    let reader = entry.reader(key);
    let finished = async {
        if let Some(cleanup) = cleanup {
            let result = cleanup
                .await
                .map_err(|error| format!("Task cleanup stopped: {error}."))?;
            result.map_err(|error| format!(
                "Cannot terminate the process tree of {}: {error}. Poll to see its state, or retry kill.",
                task.id
            ))?;
        }
        let _ = task.done().wait_for(|done| *done).await;
        let _ = task.tree_done().wait_for(|done| *done).await;
        let mut activity = task.activity();
        while !task.output_closed() {
            let _ = activity.changed().await;
        }
        Ok::<(), String>(())
    };
    let read = async {
        if let Ok(result) = timeout_at(deadline, finished).await {
            result?;
        }
        let unread = |reason: &str| {
            let handle = key.map_or_else(|| task.id.clone(), |key| format!("{}.{key}", task.id));
            format!(
                "Cleanup was requested but output was not read. {reason}\ntaskId: {handle}\nlogPath: {}\nUse poll with this taskId and no input to check the result.",
                files::path::display_path(&task.log_path)
            )
        };
        let reader = reader.map_err(|error| match error {
            TaskError::Overload(_) => TaskError::Overload(unread("All 16 readers were busy.")),
            TaskError::Io(reason) => TaskError::Io(unread(&reason)),
            error => error,
        })?;
        let state = {
            let _pending = reader.register_kill();
            timeout_at(deadline, reader.read_gate().lock_owned())
                .await
                .map_err(|_| TaskError::Overload(unread("This reader is busy.")))?
        };
        Ok((reader, state))
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(TaskError::Cancelled(
            "Cancelled while ending the task; use poll to see its state.".into()
        )),
        result = read => result,
    }
}

pub(super) fn kill_pending_note(task: &Task, snapshot: &Snapshot) -> Option<&'static str> {
    if snapshot.state == "running" || snapshot.kept || !*task.tree_done().borrow() {
        Some(if task.is_script() {
            "the script did not end within 5 s; poll later to confirm"
        } else {
            "the tree did not exit within 5 s; poll later to confirm"
        })
    } else if snapshot.output_open {
        Some("output did not close within 5 s; poll later to confirm")
    } else {
        None
    }
}

pub(crate) struct StartedTaskSummary {
    pub(crate) task_id: String,
    pub(crate) state: &'static str,
}

pub(crate) struct ScriptReport {
    pub(crate) cancelled_calls: Vec<CallInfo>,
    pub(crate) started_tasks: Vec<StartedTaskSummary>,
    pub(crate) running: Vec<String>,
    pub(crate) session: Option<ReplSessionReport>,
    pub(crate) _lease: Lease,
}

pub(crate) fn script_report(
    tasks: &Tasks,
    task: &Task,
    snapshot: &Snapshot,
    launch: &LaunchContext,
    action: Action,
) -> Result<Option<ScriptReport>, ServiceError> {
    let Some(script) = task.script() else {
        return Ok(None);
    };
    let ReportSnapshot {
        cancelled,
        started: handles,
        session,
        _lease: lease,
    } = script
        .report(
            launch.memory(),
            (action == Action::Kill).then_some(launch.control_memory()),
        )
        .ok_or_else(|| {
            let meta = TaskMeta {
                bare_task_id: task.id.clone(),
                log_path: files::path::display_path(&task.log_path),
            };
            ServiceError::Overload(
                overload_task_message(launch.memory().limit(), &meta),
                Some(meta),
            )
        })?;
    let mut running = Vec::new();
    let started_tasks = handles
        .into_iter()
        .map(|handle| {
            let task = parse_handle(&handle)
                .ok()
                .and_then(|(id, _)| tasks.find(id));
            let state = task.as_ref().map_or("unknown", |task| {
                let (state, kept) = task.report_state();
                if state == "running" || kept {
                    running.push(handle.clone());
                }
                state
            });
            StartedTaskSummary {
                task_id: handle,
                state,
            }
        })
        .collect::<Vec<_>>();
    Ok(Some(ScriptReport {
        cancelled_calls: cancelled,
        started_tasks,
        running,
        session: if snapshot.state == "running" {
            None
        } else {
            session
        },
        _lease: lease,
    }))
}

pub(crate) fn task_io_ok(snapshot: &Snapshot) -> bool {
    snapshot.capture_error.is_none()
        && snapshot.log_error.is_none()
        && snapshot.input_error.is_none()
}

pub(crate) fn output_incomplete(snapshot: &Snapshot) -> bool {
    snapshot.capture_error.is_some()
        || snapshot.log_error.is_some()
        || snapshot.dropped > 0
        || snapshot.evicted
}

pub(crate) fn task_warnings(snapshot: &Snapshot) -> Vec<String> {
    task_warnings_inner(snapshot, true)
}

pub(crate) fn task_warnings_for_agent(snapshot: &Snapshot) -> Vec<String> {
    task_warnings_inner(snapshot, snapshot.pty_input_risk.is_none())
}

fn task_warnings_inner(snapshot: &Snapshot, include_input_warning: bool) -> Vec<String> {
    let mut warnings = Vec::new();
    if let Some(error) = &snapshot.capture_error {
        warnings.push(format!(
            "output capture failed ({error}); output is incomplete"
        ));
    }
    if let Some(error) = &snapshot.log_error {
        warnings.push(format!(
            "log write failed ({error}); {} bytes were not stored",
            snapshot.dropped
        ));
    } else if snapshot.dropped > 0 {
        warnings.push(format!(
            "{} bytes past the log limit were not stored",
            snapshot.dropped
        ));
    }
    if snapshot.evicted {
        warnings.push(
            "log evicted under the 4 GiB total limit; stored output and attachments are unavailable"
                .into(),
        );
    }
    if snapshot.output_open {
        warnings.push(if snapshot.kept {
            "processes it keeps hold the output open; later output may follow".into()
        } else {
            "output stayed open after exit; later output may follow".into()
        });
    }
    if let Some(error) = &snapshot.kill_error {
        warnings.push(format!(
            "could not end the task's process tree: {error}; kill retries"
        ));
    }
    if let Some(error) = &snapshot.input_error {
        warnings.push(error.clone());
    }
    if include_input_warning && let Some(warning) = &snapshot.input_warning {
        warnings.push(warning.clone());
    }
    warnings
}

pub(crate) fn encoding_warning(window: &Window) -> Option<String> {
    if window.bad_lines > 0 {
        Some(format!(
            "{} lines had bytes invalid in {}; pass encoding on a stream read (e.g. big5, gbk)",
            window.bad_lines,
            window.encoding.name()
        ))
    } else if window.auto_detected {
        Some(format!(
            "output auto-decoded as {}; pass encoding to override",
            window.encoding.name()
        ))
    } else {
        None
    }
}

/// winpty waits for a reply from its agent. Keep the gate on the blocking worker
/// until the resize finishes, even if the caller drops the poll in the meantime.
pub(super) async fn blocking_resize(
    gate: Option<OwnedMutexGuard<()>>,
    cancel: &CancellationToken,
    resize: impl FnOnce() -> Result<(), String> + Send + 'static,
) -> Result<Option<OwnedMutexGuard<()>>, ServiceError> {
    let queued = cancel.child_token();
    let _stop_on_drop = queued.clone().drop_guard();
    let worker = tokio::task::spawn_blocking(move || {
        if queued.is_cancelled() {
            return Err(ServiceError::Cancelled(
                "Cancelled before resizing the terminal.".into(),
            ));
        }
        resize()?;
        Ok(gate)
    });
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ServiceError::Cancelled(
            "Cancelled while resizing the terminal. The size may change. No input or keys were sent.".into(),
        )),
        result = worker => result.map_err(|error| format!("Internal failure while resizing: {error}."))?,
    }
}
