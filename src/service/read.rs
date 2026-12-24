use super::core::{
    Consumer, ExecContext, PollInputReceipt, PreparedList, PreparedSnapshot, ReadTarget,
    RenderSlot, ScriptReport, ServiceError, kill_pending_note, script_report, task_error,
    task_render_permit, text_workspace_bytes, window_read_error,
};
use super::schema::{Action, View};
use crate::env::ProbeWarning;
use crate::files;
use crate::lease::{BytePool, Lease};
use crate::platform::process;
use crate::tasks::input::PtyInputRisk;
use crate::tasks::session::{Reader, TaskEntry};
use crate::tasks::state::{AttachmentLease, ReadState, Task, WindowSource};
use crate::tasks::{EVICTED_TRANSCRIPT, Tasks};
use crate::term::output::{Cleaner, Truncate, Window, WindowBuilder, WindowSpec};
use crate::wait::WaitEnd;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio_util::sync::CancellationToken;

/// Screen reads only need stream decoding diagnostics and the updated cursor.
const MIN_BODY_BUDGET: usize = 256;

/// Two-phase execution output shared between Agent Presenter and Program Encoder.
pub enum PreparedExec {
    Window(Box<PreparedWindow>),
    Transcript(Box<PreparedTranscript>),
    Screen(Box<PreparedScreen>),
    List(PreparedList),
}

pub(crate) struct ReadReport {
    pub(crate) metadata: PreparedSnapshot,
    pub(crate) reader: Arc<Reader>,
    pub(crate) startup_warning: Option<ProbeWarning>,
    pub(super) entry: Option<Arc<TaskEntry>>,
}

pub(crate) enum ReadDelivery {
    Agent(Option<(PtyInputRisk, u64)>),
    Program,
}

pub struct PreparedWindow {
    pub(crate) report: ReadReport,
    pub(crate) script: Option<ScriptReport>,
    pub(crate) unseen: Vec<AttachmentLease>,
    pub(crate) window: Window,
    pub(crate) had_new_text: bool,
    pub(crate) kill_note: Option<&'static str>,
    pub(crate) initial_seen: usize,
    pub(crate) action: Action,
    pub(crate) task: Arc<Task>,
    pub(crate) view: View,
    pub(crate) requested_max_bytes: usize,
    pub(crate) input_receipt: Option<PollInputReceipt>,
    // Drop data and its workspace before unlocking the reader.
    pub(crate) workspace: Lease,
    pub(crate) read: StagedRead,
}

pub struct PreparedTranscript {
    pub(crate) report: ReadReport,
    pub(crate) window: Window,
    pub(crate) transcript_path: String,
    pub(crate) transcript_lines: u64,
    pub(crate) final_lines: u64,
    pub(crate) first_line: u64,
    pub(crate) transcript_incomplete: bool,
    pub(crate) transcript_error: Option<String>,
    pub(crate) transcript_warnings: Vec<String>,
    pub(crate) task: Arc<Task>,
    pub(crate) view: View,
    // Drop data and its workspace before unlocking the reader.
    pub(crate) workspace: Lease,
    pub(crate) read: StagedRead,
}

pub struct PreparedScreen {
    pub(crate) report: ReadReport,
    pub(crate) screen_rows: Vec<String>,
    pub(crate) cols: u16,
    pub(crate) rows_count: u16,
    pub(crate) cursor: (u16, u16),
    pub(crate) window: Window,
    pub(crate) action: Action,
    pub(crate) task: Arc<Task>,
    pub(crate) view: View,
    pub(crate) input_receipt: Option<PollInputReceipt>,
    // Drop data and its workspace before unlocking the reader.
    pub(crate) workspace: Lease,
    pub(crate) read: StagedRead,
}

pub(super) struct OutputRead {
    pub(super) action: Action,
    pub(super) view: View,
    pub(super) ended: Option<WaitEnd>,
    pub(super) startup_warning: Option<ProbeWarning>,
    pub(super) input_receipt: Option<PollInputReceipt>,
    // Release the matched output before the reader gate if render admission fails.
    pub(super) target: ReadTarget,
}

// On cancellation release caller-only data first, even if a completed job is still holding
// the reader gate. A running job keeps its own workspace and gate until it finishes.
async fn read_job<M, T: Send + 'static>(
    metadata: M,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(M, T), tokio::task::JoinError> {
    let mut pending = (metadata, tokio::task::spawn_blocking(work));
    let result = (&mut pending.1).await?;
    Ok((pending.0, result))
}

pub(super) async fn prepare_window_or_screen(
    tasks: &Tasks,
    ctx: &ExecContext<'_>,
    render_slot: Option<&RenderSlot<'_>>,
    output_read: OutputRead,
    consumer: Consumer,
) -> Result<PreparedExec, ServiceError> {
    let target = &output_read.target;
    let mark_session_entry = consumer == Consumer::Agent
        || ctx
            .on_started
            .is_some_and(|script| script.owns(&target.task.id));
    let permit = task_render_permit(
        render_slot,
        &ctx.cancel,
        output_read.action,
        &target.task,
        &target.reader,
    )
    .await?;
    if output_read.view.screen {
        return prepare_screen(ctx, output_read, permit, mark_session_entry).await;
    }
    let OutputRead {
        action,
        view,
        ended,
        startup_warning,
        input_receipt,
        target:
            ReadTarget {
                task,
                entry,
                reader: task_reader,
                state,
            },
    } = output_read;
    let read = StagedRead::new(state, permit, ended);
    let reader = Arc::clone(&task);
    let launch = ctx.launch();
    let pool = Arc::clone(launch.memory());
    let requested_max_bytes = view.max_bytes;
    let mut view = view;
    let workspace = pool
        .try_acquire(text_workspace_bytes(view.max_bytes))
        .or_else(|| {
            if action != Action::Kill {
                return None;
            }
            view.max_bytes = view.max_bytes.min(64 << 10);
            launch
                .control_memory()
                .try_acquire(text_workspace_bytes(view.max_bytes))
        })
        .ok_or_else(|| PreparedSnapshot::overload(launch, &task))?;
    let explicit_encoding = view.encoding.or(task.encoding);
    let encoding = explicit_encoding.unwrap_or(encoding_rs::UTF_8);
    let initial_seen = read.state.attachments_seen;
    let (initial_metadata, staged) =
        PreparedSnapshot::with_read(&task, launch, action, (workspace, read)).await?;
    let spec = WindowSpec {
        truncate: view.truncate,
        budget: view.max_bytes,
        raw: view.raw,
        clean: !task.is_script(),
        keep_nul: view.keep_nul,
        include_markers: view.inline_markers,
        encoding,
        source: "log",
    };
    let control = Arc::clone(launch.control_memory());
    let (initial_metadata, pending) = read_job(initial_metadata, move || {
        let mut held = staged;
        let start = held.1.state.cursor;
        let mut spec = spec;
        let mut window = reader.capture_window(
            &mut held.1.state,
            spec,
            explicit_encoding,
            None,
            &mut held.0,
        );
        if action == Action::Kill
            && window
                .as_ref()
                .is_err_and(|error| error.kind() == std::io::ErrorKind::OutOfMemory)
        {
            spec.budget = spec.budget.min(64 << 10);
            held.0 = Lease::empty(&control);
            if held.0.try_grow(text_workspace_bytes(spec.budget)) {
                window = reader.capture_window(
                    &mut held.1.state,
                    spec,
                    explicit_encoding,
                    None,
                    &mut held.0,
                );
            }
        }
        let window = window.map(|(window, source)| {
            held.1.source = source;
            window
        });
        let had_new_text = held.1.state.cursor > start;
        let unseen = if window.is_ok() {
            reader.unseen_attachments(initial_seen)
        } else {
            Vec::new()
        };
        (window, unseen, had_new_text, held, spec.budget)
    })
    .await
    .map_err(|error| format!("Internal failure while reading output: {error}."))?;
    // Preserve the owner tuple until all fallible preparation has finished.
    let mut metadata = initial_metadata;
    let window = pending
        .0
        .map_err(|error| window_read_error(error, launch, &task))?;
    let (_, read) = &pending.3;
    metadata.refresh(&task, launch, action, read.state.cursor)?;
    let kill_note = if action == Action::Kill {
        kill_pending_note(&task, &metadata.value)
    } else {
        None
    };
    let script = script_report(tasks, &task, &metadata.value, launch, action)?;
    let (_, unseen, had_new_text, (workspace, read), budget) = pending;
    view.max_bytes = budget;
    Ok(PreparedExec::Window(Box::new(PreparedWindow {
        workspace,
        report: ReadReport {
            metadata,
            reader: task_reader,
            entry: mark_session_entry.then_some(entry),
            startup_warning,
        },
        script,
        unseen,
        window,
        had_new_text,
        kill_note,
        initial_seen,
        action,
        task,
        view,
        requested_max_bytes,
        input_receipt,
        read,
    })))
}

async fn prepare_screen(
    ctx: &ExecContext<'_>,
    output_read: OutputRead,
    permit: Option<Arc<OwnedSemaphorePermit>>,
    mark_session_entry: bool,
) -> Result<PreparedExec, ServiceError> {
    let OutputRead {
        action,
        view,
        ended,
        startup_warning,
        input_receipt,
        target:
            ReadTarget {
                task,
                entry,
                reader: task_reader,
                state,
            },
    } = output_read;
    let read = StagedRead::new(state, permit, ended);
    let launch = ctx.launch();
    let initial = PreparedSnapshot::with_read(&task, launch, action, read).await?;
    let mut screen = task
        .screen(launch.memory())
        .map_err(|error| task_error(error, &task))?;
    if !screen
        ._lease
        .try_grow(text_workspace_bytes(MIN_BODY_BUDGET))
    {
        return Err(PreparedSnapshot::overload(launch, &task));
    }
    let (reader, until) = (Arc::clone(&task), screen.log_end);
    let staged = (screen, initial.1);
    let (initial_metadata, pending) = read_job(initial.0, move || {
        let mut held = staged;
        let spec = WindowSpec {
            truncate: Truncate::Tail,
            budget: MIN_BODY_BUDGET,
            raw: false,
            clean: true,
            keep_nul: false,
            include_markers: true,
            encoding: encoding_rs::UTF_8,
            source: "log",
        };
        let window = reader.read_window_with_markers(
            &mut held.1.state,
            spec,
            Some(encoding_rs::UTF_8),
            Some(until),
            &mut held.0._lease,
        );
        (window, held)
    })
    .await
    .map_err(|error| format!("Internal failure while reading output: {error}."))?;
    let metadata = initial_metadata;
    let window = pending
        .0
        .map_err(|error| window_read_error(error, launch, &task))?;
    let (_, (screen, read)) = pending;
    Ok(PreparedExec::Screen(Box::new(PreparedScreen {
        workspace: screen._lease,
        report: ReadReport {
            metadata,
            reader: task_reader,
            entry: mark_session_entry.then_some(entry),
            startup_warning,
        },
        screen_rows: screen.rows,
        cols: screen.cols,
        rows_count: screen.rows_count,
        cursor: screen.cursor,
        window,
        action,
        task,
        view,
        input_receipt,
        read,
    })))
}

pub(super) async fn prepare_transcript(
    tasks: &Arc<Tasks>,
    ctx: &ExecContext<'_>,
    render_slot: Option<&RenderSlot<'_>>,
    target: ReadTarget,
    view: View,
    consumer: Consumer,
) -> Result<PreparedExec, ServiceError> {
    let ReadTarget {
        task,
        entry,
        reader: task_reader,
        state,
    } = target;
    let mark_session_entry =
        consumer == Consumer::Agent || ctx.on_started.is_some_and(|script| script.owns(&task.id));
    let launch = ctx.launch();
    let permit = task_render_permit(
        render_slot,
        &ctx.cancel,
        Action::Transcript,
        &task,
        &task_reader,
    )
    .await?;
    let initial = PreparedSnapshot::with_read(
        &task,
        launch,
        Action::Transcript,
        StagedRead::new(state, permit, None),
    )
    .await?;
    let (reader, tasks) = (Arc::clone(&task), Arc::clone(tasks));
    let memory = Arc::clone(launch.memory());
    let workspace = memory
        .try_acquire(text_workspace_bytes(view.max_bytes))
        .ok_or_else(|| PreparedSnapshot::overload(launch, &task))?;
    let staged = (workspace, initial.1);
    let (initial_metadata, mut pending) = read_job(initial.0, move || {
        let held = staged;
        let transcript = reader.transcript(&tasks, &held.1.state, &memory);
        (transcript, held)
    })
    .await
    .map_err(|error| format!("Internal failure while reading: {error}."))?;
    let metadata = initial_metadata;
    let transcript = pending.0.map_err(|error| task_error(error, &task))?;
    let pending_lines = transcript.pending.matches('\n').count() as u64;
    let total = transcript.lines + pending_lines;
    let transcript_path = files::path::display_path(&transcript.path);
    let final_lines = transcript.lines;
    let first_line = transcript.first_line;
    let transcript_error = transcript.stopped.clone();
    let mut transcript_warnings = Vec::new();
    if transcript.cut {
        transcript_warnings
            .push("pending lines past the transcript's 64 MiB limit are left out".into());
    }
    if let Some(reason) = &transcript.stopped {
        transcript_warnings.push(format!(
            "the transcript stops after line {}: {reason}",
            transcript.lines
        ));
    }
    if let Some(warning) = process::transcript_warning() {
        transcript_warnings.push(format!("{warning}, so transcript lines may be missing"));
    }
    if task.known_pty_size().is_none() {
        transcript_warnings.push(
            "terminal size is unknown after a failed resize, so the transcript may be inaccurate"
                .into(),
        );
    }
    let transcript_incomplete = !transcript_warnings.is_empty();
    let spec = WindowSpec {
        truncate: view.truncate,
        budget: view.max_bytes,
        raw: false,
        clean: true,
        keep_nul: false,
        include_markers: view.inline_markers,
        encoding: encoding_rs::UTF_8,
        source: "transcript",
    };
    let logged = Arc::clone(&task);
    let max_lines = total
        .saturating_sub(first_line.saturating_sub(1))
        .saturating_add(1);
    let line_workspace = WindowBuilder::reserve_lines(spec, max_lines, &mut pending.1.0)
        .map_err(|error| window_read_error(error, launch, &task))?;
    let descriptions = (
        metadata,
        transcript_path,
        transcript_error,
        transcript_warnings,
    );
    let staged = (transcript, line_workspace, pending.1);
    let (descriptions, pending) = read_job(descriptions, move || {
        let mut held = staged;
        fn read_into(
            path: &std::path::Path,
            start: u64,
            bytes: u64,
            builder: &mut WindowBuilder<'_>,
        ) -> std::io::Result<()> {
            let mut file = File::open(path)?;
            file.seek(SeekFrom::Start(start))?;
            let mut remaining = bytes - start;
            let mut buffer = vec![0_u8; 64 * 1024];
            while remaining > 0 {
                let want = remaining.min(buffer.len() as u64) as usize;
                file.read_exact(&mut buffer[..want])?;
                builder.push(&buffer[..want]);
                remaining -= want as u64;
            }
            Ok(())
        }
        let window = {
            let mut cleaner = Cleaner::default();
            let mut builder = WindowBuilder::new(spec, &mut cleaner, held.0.first_line, max_lines);
            match read_into(&held.0.path, held.0.start, held.0.bytes, &mut builder) {
                Err(_) if logged.evicted() => Err(EVICTED_TRANSCRIPT.to_string()),
                Err(error) => Err(format!("Cannot read the transcript file: {error}.")),
                Ok(()) => {
                    builder.push(held.0.pending.as_bytes());
                    held.2.1.state.shown = (held.0.bytes, held.0.lines);
                    Ok(builder.finish())
                }
            }
        };
        let (transcript, line_workspace, staged) = held;
        drop(transcript);
        drop(line_workspace);
        (window, staged)
    })
    .await
    .map_err(|error| format!("Internal failure while reading: {error}."))?;
    let (metadata, transcript_path, transcript_error, transcript_warnings) = descriptions;
    let window = pending.0?;
    let (_, (workspace, read)) = pending;
    Ok(PreparedExec::Transcript(Box::new(PreparedTranscript {
        workspace,
        report: ReadReport {
            metadata,
            reader: task_reader,
            entry: mark_session_entry.then_some(entry),
            startup_warning: None,
        },
        window,
        transcript_path,
        transcript_lines: total,
        final_lines,
        first_line,
        transcript_incomplete,
        transcript_error,
        transcript_warnings,
        task,
        view,
        read,
    })))
}

/// A blocking read owns the gate, but only a delivered result commits its working copy.
pub(crate) struct StagedRead {
    source: Option<WindowSource>,
    state: ReadState,
    // Release matched output and the render permit before waking the next reader.
    ended: Option<WaitEnd>,
    _permit: Option<Arc<OwnedSemaphorePermit>>,
    guard: tokio::sync::OwnedMutexGuard<ReadState>,
}

impl StagedRead {
    fn new(
        guard: tokio::sync::OwnedMutexGuard<ReadState>,
        permit: Option<Arc<OwnedSemaphorePermit>>,
        ended: Option<WaitEnd>,
    ) -> Self {
        let state = guard.clone();
        Self {
            guard,
            _permit: permit,
            ended,
            state,
            source: None,
        }
    }

    pub(crate) fn wait_end(&self) -> Option<&WaitEnd> {
        self.ended.as_ref()
    }

    pub(crate) fn screen_wait(&self) -> &WaitEnd {
        self.wait_end().expect("screen applies to start and poll")
    }

    pub(crate) fn input_state(&self) -> &ReadState {
        &self.state
    }

    pub(crate) fn narrow(
        &self,
        task: &Task,
        previous: Window,
        budget: usize,
        workspace: &mut Lease,
        control: &Arc<BytePool>,
    ) -> std::io::Result<Window> {
        let Some(source) = &self.source else {
            // A log evicted before the first read already has an empty window.
            return Ok(previous);
        };
        drop(previous);
        let project = |workspace: &mut Lease| {
            source.project(task, &self.guard, self.state.cursor, budget, workspace)
        };
        match project(workspace) {
            Err(err) if err.kind() == std::io::ErrorKind::OutOfMemory => {
                project(&mut Lease::empty(control))
            }
            result => result,
        }
    }

    pub(crate) fn commit(
        mut self,
        report: ReadReport,
        delivery: ReadDelivery,
        through: Option<usize>,
        finish: impl FnOnce(),
    ) {
        if let Some(index) = through {
            self.state.attachments_seen = index;
        }
        if let ReadDelivery::Agent(risk) = delivery {
            self.state.pending_pty_risk = None;
            self.state.seen_pty_risk = risk;
        }
        *self.guard = self.state;
        report.reader.mark_delivered();
        report.reader.mark_reported(&report.metadata.value);
        if let Some(entry) = report.entry {
            entry.mark_reported(&report.metadata.value);
        }
        if let Some(warning) = report.startup_warning {
            warning.commit();
        }
        finish();
        drop(report.metadata);
    }
}

#[cfg(test)]
mod tests;

/// A cancelled render drops its staged state while its blocking read still owns the gate.
pub(super) async fn read_result<T>(
    cancel: &CancellationToken,
    result: impl std::future::Future<Output = Result<T, ServiceError>>,
) -> Result<T, ServiceError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(ServiceError::Cancelled(
            "Cancelled while reading output; use poll to continue.".into(),
        )),
        result = result => result,
    }
}
