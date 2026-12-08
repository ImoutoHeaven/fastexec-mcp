//! Shared script runtime harness for JavaScript (QuickJS) and Python (Monty) backends.

use super::bridge::{
    DIAGNOSTIC_RESERVE, DIAGNOSTIC_WORKSPACE, Host, IO_PERMITS, Output, START_PERMITS,
};
use super::control::{BridgeHandle, Language, Outcome, SettledCall, lock};
use super::{js, python};
use crate::env::LaunchContext;
use crate::service::Service;
use crate::tasks::ReplTurnGuard;
use crate::tasks::ScriptIo;
use crate::tasks::script::{CallInfo, ReplSessionReport};
use crate::tasks::session::Session;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

pub(crate) struct Work {
    pub(super) service: Arc<Service>,
    pub(super) session: Arc<Session>,
    pub(super) launch: Arc<LaunchContext>,
    pub(super) transfer: bool,
    pub(super) call_id: Option<u64>,
    pub(super) code: String,
    pub(super) language: Language,
    pub(super) repl_guard: Option<ReplTurnGuard>,
    pub(super) runtime: Handle,
    pub(super) input_owner: crate::lease::Owner,
    #[cfg(test)]
    pub(super) vm_memory_limit: Option<usize>,
}

pub(super) fn pending_text(calls: &[CallInfo]) -> String {
    use std::fmt::Write;
    let limit = DIAGNOSTIC_RESERVE as usize / 2;
    let mut text = String::new();
    for (index, call) in calls.iter().enumerate() {
        if index != 0 {
            text.push_str(", ");
        }
        for (part_index, part) in [
            Some(call.tool.as_str()),
            call.action.as_deref(),
            call.task_id.as_deref(),
        ]
        .into_iter()
        .flatten()
        .enumerate()
        {
            if part_index != 0 {
                text.push(' ');
            }
            let room = limit.saturating_sub(text.len() + 64);
            if part.len() > room {
                let mut end = room;
                while !part.is_char_boundary(end) {
                    end -= 1;
                }
                text.push_str(&part[..end]);
                let _ = write!(
                    &mut text,
                    "... ({} call(s) omitted)",
                    calls.len() - index - 1
                );
                return text;
            }
            text.push_str(part);
        }
    }
    text
}

pub(super) fn run(
    io: ScriptIo,
    work: Work,
    script: BridgeHandle,
    settled_rx: mpsc::Receiver<SettledCall>,
) {
    let ScriptIo {
        task,
        tasks,
        writer,
        captured,
    } = io;
    let Work {
        service,
        session,
        launch,
        transfer,
        call_id,
        code,
        language,
        repl_guard,
        runtime,
        input_owner,
        #[cfg(test)]
        vm_memory_limit,
    } = work;
    let code = crate::lease::Owned::new(code, input_owner);
    let output = Rc::new(RefCell::new(Output::new(writer)));
    let Some(diagnostic_lease) = launch.control_memory().try_acquire(DIAGNOSTIC_WORKSPACE) else {
        if let Some(guard) = repl_guard {
            let prior = guard
                .had_prior_snapshot()
                .then(|| guard.session_id().to_owned());
            tasks.rollback_repl_turn(guard);
            if let Some(id) = prior {
                script
                    .control()
                    .set_repl_session(ReplSessionReport::RolledBack(id));
            }
        }
        output.borrow_mut().diagnostic(&[
            "Script error: diagnostic memory budget is full; the script was not started.",
        ]);
        drop(code);
        drop(settled_rx);
        drop(output);
        tasks.finish_script(&task, Some(1), captured);
        return;
    };
    let host = Rc::new(RefCell::new(Host {
        service,
        session,
        launch,
        transfer,
        call_id,
        parent_task_id: task.id.clone(),
        runtime,
        script: script.clone(),
        start_permits: Arc::new(Semaphore::new(START_PERMITS)),
        io_permits: Arc::new(Semaphore::new(IO_PERMITS)),
        next: 1,
        starts: 0,
    }));
    let mut result: Result<Option<crate::lease::Owned<Vec<u8>>>, String> =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match language {
            Language::Js => js::run_vm(
                &code.value,
                &script,
                &settled_rx,
                Rc::clone(&host),
                Rc::clone(&output),
                (&task, &tasks),
                #[cfg(test)]
                vm_memory_limit,
            )
            .map(|()| None),
            Language::Python => python::run_vm(
                &code.value,
                &script,
                Rc::clone(&host),
                Rc::clone(&output),
                (&task, &tasks),
                repl_guard.as_ref(),
                #[cfg(test)]
                vm_memory_limit,
            ),
        }))
        .unwrap_or_else(|_| {
            Err(match language {
                Language::Js => "The JavaScript worker panicked.".into(),
                Language::Python => "The Python worker panicked.".into(),
            })
        });
    script.set_async_settled_tx(None);
    drop(code);
    drop(host);
    script.cancel_and_drain();
    for settled in settled_rx.try_iter() {
        if !matches!(settled.outcome, Outcome::Cancelled(_)) {
            lock(&script.0.report).remove(settled.id);
        }
    }
    let pending = script.finish();

    if let Some(guard) = repl_guard {
        let prior = guard
            .had_prior_snapshot()
            .then(|| guard.session_id().to_owned());
        let clean = !script.control().is_stopped() && !task.is_kill_requested();
        match (&result, clean) {
            (Ok(Some(snapshot)), true) => {
                match tasks.commit_repl_snapshot(&task, guard, &snapshot.value) {
                    Ok(id) => {
                        script
                            .control()
                            .set_repl_session(ReplSessionReport::Committed(id));
                    }
                    Err(error) => {
                        if let Some(id) = prior {
                            script
                                .control()
                                .set_repl_session(ReplSessionReport::RolledBack(id));
                        }
                        script.0.exited.store(false, Ordering::Release);
                        result = Err(error.to_string());
                    }
                }
            }
            _ => {
                tasks.rollback_repl_turn(guard);
                if let Some(id) = prior {
                    script
                        .control()
                        .set_repl_session(ReplSessionReport::RolledBack(id));
                }
            }
        }
    }

    let exit_code = if script.control().is_stopped() {
        let count = pending.value.len().to_string();
        let pending = pending_text(&pending.value);
        output.borrow_mut().diagnostic(&[
            "Script stopped: cancelled ",
            &count,
            " pending call(s): ",
            &pending,
        ]);
        None
    } else if script.0.exited.load(Ordering::Acquire) {
        Some(0)
    } else if let Err(message) = &result {
        let pending = pending_text(&pending.value);
        let prefix = if pending.is_empty() {
            ""
        } else {
            "\nPending calls: "
        };
        output
            .borrow_mut()
            .diagnostic(&["Script error: ", message, prefix, &pending]);
        Some(1)
    } else {
        Some(0)
    };
    drop(settled_rx);
    drop(pending);
    drop(result);
    drop(output);
    drop(diagnostic_lease);
    tasks.finish_script(&task, exit_code, captured);
}
