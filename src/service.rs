//! Core execution engine for `exec` and `codemode` tasks, producing shared `PreparedExec`
//! values for Agent (`crate::render`) and Program (`codemode::encode`) frontends.

pub mod core;
mod poll;
mod read;
pub(crate) mod schema;
#[cfg(test)]
mod tests;

pub(crate) use self::core::Consumer;
pub use self::core::{ExecContext, PreparedList};
use self::core::{
    ReadTarget, RenderSlot, ServiceError, metadata_members, metadata_workspace_bytes, read_gate,
    render_permit, resize_metadata_workspace, task_error,
};
pub(crate) use self::read::ReadDelivery;
#[cfg(test)]
pub(crate) use self::read::StagedRead;
use self::read::{OutputRead, read_result};
pub use self::read::{PreparedExec, PreparedScreen, PreparedTranscript, PreparedWindow};
use self::schema::{
    Action, ExecPolicy, ListScope, ListState, Request, View, flag, normalize_request, validate,
    validate_cwd,
};
use crate::env::ProbeWarning;
use crate::id;
use crate::lease::Lease;
use crate::platform::process;
use crate::tasks::state::Task;
use crate::tasks::{self, ListQuery, ListedResult, StartArgs, Tasks};
use crate::wait;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedSemaphorePermit;

const DEFAULT_LIST_LIMIT: u64 = 20;

fn wait_output(view: &View, task: &Task) -> wait::Output {
    let encoding = view.screen.then_some(encoding_rs::UTF_8).or(view.encoding);
    wait::Output {
        explicit_encoding: encoding.or(task.encoding),
        keep_nul: view.keep_nul,
    }
}

/// The tool's operations and renderers, independent of any transport.
pub struct Service {
    pub(super) tasks: Arc<Tasks>,
    pub(super) event_bus: Arc<crate::events::EventBus>,
    /// Whether the tasks live in a daemon: its unknown-task texts name the daemon and the tasks
    /// that outlive a session.
    pub(super) daemon: bool,
}

struct StartWait<'a> {
    started: tasks::Started,
    startup_warning: Option<ProbeWarning>,
    wait_duration: Option<Duration>,
    when: Option<&'a wait::ReturnWhen>,
}

struct ListFilter<'a> {
    scope: Option<ListScope>,
    state: Option<ListState>,
    parent_task_id: Option<&'a str>,
    limit: usize,
}

impl Service {
    pub fn new(tasks: Arc<Tasks>, daemon: bool) -> Self {
        let event_bus = Arc::clone(tasks.event_bus());
        Self {
            tasks,
            event_bus,
            daemon,
        }
    }

    pub fn event_bus(&self) -> &Arc<crate::events::EventBus> {
        &self.event_bus
    }

    pub(crate) fn tasks(&self) -> &Arc<Tasks> {
        &self.tasks
    }

    pub(crate) async fn wait_and_prepare_agent_start(
        &self,
        started: tasks::Started,
        wait_duration: Option<Duration>,
        when: Option<&wait::ReturnWhen>,
        view: View,
        ctx: &ExecContext<'_>,
        render_slot: Option<&RenderSlot<'_>>,
    ) -> Result<PreparedExec, ServiceError> {
        self.wait_and_prepare_started(
            StartWait {
                started,
                startup_warning: None,
                wait_duration,
                when,
            },
            view,
            ctx,
            render_slot,
            Consumer::Agent,
        )
        .await
    }

    async fn wait_and_prepare_started(
        &self,
        start: StartWait<'_>,
        view: View,
        ctx: &ExecContext<'_>,
        render_slot: Option<&RenderSlot<'_>>,
        consumer: Consumer,
    ) -> Result<PreparedExec, ServiceError> {
        let StartWait {
            started: (task, entry, reader),
            startup_warning,
            wait_duration,
            when,
        } = start;
        let state = read_gate(&reader, &ctx.cancel).await?;
        let mark = wait::mark(
            &task,
            &reader,
            &state,
            when,
            view.screen,
            ctx.launch().memory(),
        )
        .map_err(|error| task_error(error, &task))?
        .for_start();
        let ended = wait::wait(
            &task,
            wait_duration,
            when,
            mark,
            wait_output(&view, &task),
            &ctx.cancel,
            ctx.progress.as_ref(),
        )
        .await
        .map_err(|error| task_error(error, &task))?;
        read_result(
            &ctx.cancel,
            read::prepare_window_or_screen(
                &self.tasks,
                ctx,
                render_slot,
                OutputRead {
                    target: ReadTarget {
                        task,
                        entry,
                        reader,
                        state,
                    },
                    action: Action::Start,
                    view,
                    ended: Some(ended),
                    startup_warning,
                    input_receipt: None,
                },
                consumer,
            ),
        )
        .await
    }

    pub(crate) async fn exec_core(
        &self,
        mut request: Request,
        policy: ExecPolicy,
        consumer: Consumer,
        ctx: &mut ExecContext<'_>,
        render_slot: Option<&RenderSlot<'_>>,
    ) -> Result<PreparedExec, ServiceError> {
        normalize_request(&mut request);
        if request.action == Action::Poll
            && let Ok((task, _)) = self.task(request.task_id.as_deref())
            && task.is_script()
            && (request.input.is_some()
                || flag(request.eof)
                || request.keys.is_some()
                || request.key_delay_ms.is_some()
                || request.cols.is_some()
                || request.rows.is_some()
                || flag(request.screen)
                || flag(request.raw)
                || request.encoding.is_some()
                || request
                    .return_when
                    .as_ref()
                    .and_then(|when| when.screen_condition())
                    .is_some())
        {
            return Err(ServiceError::Validation(
                "A codemode task takes no input, eof, keys, resize, screen, raw, or encoding. Poll it with waitMs and returnWhen.".into()
            ));
        }
        let view = validate(&request, policy).map_err(ServiceError::Validation)?;
        let session = Arc::clone(ctx.session);
        match request.action {
            Action::List => {
                let permit = render_permit(render_slot, &ctx.cancel).await?;
                self.prepare_list(
                    ctx,
                    view,
                    ListFilter {
                        scope: request.scope,
                        state: request.state,
                        parent_task_id: request.parent_task_id.as_deref(),
                        limit: request.limit.unwrap_or(DEFAULT_LIST_LIMIT) as usize,
                    },
                    permit,
                )
            }
            Action::Start => {
                let base_launch = ctx.launch();
                let cwd = match request.cwd {
                    None => base_launch.cwd.clone(),
                    Some(dir) => {
                        validate_cwd(&dir, base_launch).map_err(ServiceError::Validation)?
                    }
                };
                let args = StartArgs {
                    command: request.command.unwrap_or_default(),
                    cwd,
                    pty: flag(request.pty),
                    cols: request.cols.unwrap_or(process::PTY_COLS),
                    rows: request.rows.unwrap_or(process::PTY_ROWS),
                    login: request.login_shell.unwrap_or(false),
                    keep: flag(request.keep_tree),
                    input: request.input,
                    eof: request.eof,
                    encoding: view.encoding,
                    kill_after_ms: request.kill_after_ms,
                    owner: session.label.clone(),
                    started_by: ctx.call_id.map(|id| (session.id.clone(), id)),
                    parent_task_id: ctx.parent_task_id.clone(),
                    queued_guard: ctx.queued_guard.take(),
                    launch: Arc::clone(base_launch),
                    input_owner: ctx.input_owner.clone(),
                };
                let tasks = Arc::clone(&self.tasks);
                let starting = Arc::clone(&session);
                let key = id::random_chars(4)
                    .map_err(|error| format!("Cannot name the reader: {error}"))?;
                if consumer == Consumer::Program && ctx.cancel.is_cancelled() {
                    return Err(ServiceError::Cancelled(
                        "Cancelled before the command was started.".into(),
                    ));
                }
                let ((task, entry, task_reader), startup_warning) =
                    tokio::task::spawn_blocking(move || tasks.start(args, &starting, key))
                        .await
                        .map_err(|error| format!("Internal failure while starting: {error}."))??;
                if let Some(script) = ctx.on_started {
                    script.record_started(task_reader.handle(&task.id));
                }
                let wait = policy
                    .resolve_wait_ms(request.wait_ms, request.return_when.is_some(), false)
                    .map(Duration::from_millis);
                self.wait_and_prepare_started(
                    StartWait {
                        started: (task, entry, task_reader),
                        startup_warning,
                        wait_duration: wait,
                        when: request.return_when.as_ref(),
                    },
                    view,
                    ctx,
                    render_slot,
                    consumer,
                )
                .await
            }
            Action::Poll => {
                let (task, key) = self.task(request.task_id.as_deref())?;
                let poll::Accepted {
                    target,
                    mark,
                    wait,
                    input_receipt,
                } = poll::accept(
                    task,
                    key,
                    &request,
                    &view,
                    policy,
                    poll::Inputs {
                        tasks: &self.tasks,
                        session: &session,
                        memory: ctx.launch().memory(),
                        input_owner: &ctx.input_owner,
                        cancel: &ctx.cancel,
                        agent: consumer == Consumer::Agent,
                    },
                )
                .await?;
                let ended = wait::wait(
                    &target.task,
                    wait,
                    request.return_when.as_ref(),
                    mark,
                    wait_output(&view, &target.task),
                    &ctx.cancel,
                    ctx.progress.as_ref(),
                )
                .await
                .map_err(|error| task_error(error, &target.task))?;
                read_result(
                    &ctx.cancel,
                    read::prepare_window_or_screen(
                        &self.tasks,
                        ctx,
                        render_slot,
                        OutputRead {
                            target,
                            action: Action::Poll,
                            view,
                            ended: Some(ended),
                            startup_warning: None,
                            input_receipt,
                        },
                        consumer,
                    ),
                )
                .await
            }
            Action::Kill => {
                let (task, key) = self.task(request.task_id.as_deref())?;
                let entry = session.entry(&task);
                let (task_reader, state) =
                    core::kill_and_lock_reader(&task, &entry, key, &ctx.cancel)
                        .await
                        .map_err(|error| task_error(error, &task))?;
                read_result(
                    &ctx.cancel,
                    read::prepare_window_or_screen(
                        &self.tasks,
                        ctx,
                        render_slot,
                        OutputRead {
                            target: ReadTarget {
                                task,
                                entry,
                                reader: task_reader,
                                state,
                            },
                            action: Action::Kill,
                            view,
                            ended: None,
                            startup_warning: None,
                            input_receipt: None,
                        },
                        consumer,
                    ),
                )
                .await
            }
            Action::Transcript => {
                let (task, key) = self.task(request.task_id.as_deref())?;
                if task.is_script() {
                    return Err(ServiceError::Validation(
                        "A codemode task has no terminal or transcript; poll returns its output."
                            .into(),
                    ));
                }
                if !task.pty {
                    return Err(ServiceError::Validation(
                        "transcript applies to PTY tasks only; poll returns a pipe task's output, and its log holds every byte."
                            .into(),
                    ));
                }
                if task.encoding.is_some_and(|e| e != encoding_rs::UTF_8) {
                    return Err(ServiceError::Validation(
                        "transcript needs UTF-8 output; this task was started with an encoding."
                            .into(),
                    ));
                }
                let entry = session.entry(&task);
                let task_reader = entry
                    .reader(key)
                    .map_err(|error| task_error(error, &task))?;
                let state = read_gate(&task_reader, &ctx.cancel).await?;
                read_result(
                    &ctx.cancel,
                    read::prepare_transcript(
                        &self.tasks,
                        ctx,
                        render_slot,
                        ReadTarget {
                            task,
                            entry,
                            reader: task_reader,
                            state,
                        },
                        view,
                        consumer,
                    ),
                )
                .await
            }
        }
    }

    fn prepare_list(
        &self,
        ctx: &ExecContext<'_>,
        view: View,
        filter: ListFilter<'_>,
        permit: Option<Arc<OwnedSemaphorePermit>>,
    ) -> Result<PreparedExec, ServiceError> {
        let ListFilter {
            scope,
            state,
            parent_task_id,
            limit,
        } = filter;
        if ctx.cancel.is_cancelled() {
            return Err(ServiceError::Cancelled(
                "Cancelled while listing tasks; retry list.".into(),
            ));
        }
        let parent_id = match parent_task_id {
            Some(raw) => Some(
                id::parse_handle_for(raw, "parentTaskId")
                    .map_err(ServiceError::Validation)?
                    .0,
            ),
            None => None,
        };
        let all_scope = match scope {
            Some(ListScope::All) => true,
            Some(ListScope::Session) => false,
            None => parent_id.is_some(),
        };
        let launch = ctx.launch();
        let workspace = std::cell::RefCell::new(Lease::empty(launch.memory()));
        resize_metadata_workspace(&mut workspace.borrow_mut(), 8192, launch, Action::List)
            .map_err(|message| ServiceError::Overload(message, None))?;
        let active_filter = state.map(|state| state == ListState::Active);
        let ListedResult { total_count, items } = match self
            .tasks
            .listed(
                ctx.session,
                ListQuery {
                    all_scope,
                    active_filter,
                    parent_task_id: parent_id,
                    limit,
                },
                &mut |bytes| {
                    let mut held = workspace.borrow_mut();
                    let target = held.bytes().saturating_add(metadata_workspace_bytes(bytes));
                    resize_metadata_workspace(&mut held, target, launch, Action::List)
                },
                &mut |tree| {
                    metadata_members(tree, &mut workspace.borrow_mut(), launch, Action::List)
                },
            )
            .map_err(|message| ServiceError::Overload(message, None))?
        {
            Some(result) => result,
            None => {
                return Err(ServiceError::NotFound(
                    self.unknown_task_error("parentTaskId", parent_id.unwrap_or_default()),
                ));
            }
        };
        Ok(PreparedExec::List(PreparedList {
            workspace: workspace.into_inner(),
            permit,
            total_count,
            items,
            parent_filter: parent_id.map(str::to_owned),
            state_filter: state,
            view,
        }))
    }

    fn unknown_task_error(&self, field: &str, id: &str) -> String {
        let epoch_differs = id::is_valid_task_id(id)
            && id
                .split_once('-')
                .is_some_and(|(epoch, _)| epoch != self.tasks.epoch());
        if self.daemon {
            if epoch_differs {
                format!(
                    "Unknown {field} {id:?}: it comes from an earlier fastexec daemon; tasks do not survive a daemon restart. Use action list to see this daemon's tasks."
                )
            } else {
                format!(
                    "Unknown {field} {id:?}. Finished tasks are kept for up to 24 h; use action list to see this daemon's tasks."
                )
            }
        } else if epoch_differs {
            format!(
                "Unknown {field} {id:?}: it comes from an earlier fastexec server; tasks do not survive a restart. Use action list to see this server's tasks."
            )
        } else {
            format!(
                "Unknown {field} {id:?}. This server keeps up to {} finished tasks. Use action list to see them.",
                tasks::Limits::OFF.max_finished
            )
        }
    }

    fn task<'a>(
        &self,
        handle: Option<&'a str>,
    ) -> Result<(Arc<Task>, Option<&'a str>), ServiceError> {
        let (id, key) =
            id::parse_handle(handle.unwrap_or_default()).map_err(ServiceError::Validation)?;
        if let Some(task) = self.tasks.find(id) {
            return Ok((task, key));
        }
        Err(ServiceError::NotFound(
            self.unknown_task_error("taskId", id),
        ))
    }
}
