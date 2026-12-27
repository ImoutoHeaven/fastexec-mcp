//! QuickJS runtime setup, event loop, and JavaScript prelude.

use super::bridge::{
    AttachContext, AttachError, BRIDGE_MEMORY_RESULT_ERROR, BRIDGE_RESULT_ERROR,
    DIAGNOSTIC_RESERVE, Host, Output, SyncCallError, attach_media, push_diagnostic,
};
use super::control::{BridgeHandle, Outcome, SettledCall, lock};
use crate::tasks::Tasks;
use crate::tasks::state::Task;
use rquickjs::context::EvalOptions;
use rquickjs::{Context, Ctx, Exception, Function, Object, Persistent, Runtime, Value};
use serde_json::json;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

// QuickJS mixes column origins on its first physical line; user code starts on the next one.
const SCRIPT_PREFIX: &str = "(async () => {\n";
const MEMORY_LIMIT: usize = 256 * 1024 * 1024;
pub(super) const STALLED: &str =
    "The script is waiting on a promise that can never settle: no tool call or sleep is pending.";

pub(super) fn describe<'js>(ctx: &Ctx<'js>, value: Value<'js>) -> String {
    use rquickjs::{Coerced, FromJs};
    // CString remains owned by QuickJS; only the bounded description is copied to Rust.
    let prop = |object: &Object<'js>, key: &str| -> Option<rquickjs::CString<'js>> {
        let result = object
            .get::<_, Option<Coerced<rquickjs::String<'js>>>>(key)
            .and_then(|value| value.map(|coerced| coerced.0.to_cstring()).transpose());
        match result {
            Ok(value) => value,
            Err(error) => {
                if error.is_exception() {
                    let _ = ctx.catch();
                }
                None
            }
        }
    };
    let mut text = String::with_capacity(DIAGNOSTIC_RESERVE as usize);
    if let Some(exception) = value.as_exception() {
        let object = exception.as_object();
        if !push_diagnostic(
            &mut text,
            prop(object, "name").as_deref().unwrap_or("Error"),
        ) || !push_diagnostic(&mut text, ": ")
            || !push_diagnostic(&mut text, prop(object, "message").as_deref().unwrap_or(""))
        {
            return text;
        }
        if let Some(stack) = prop(object, "stack") {
            for line in stack
                .lines()
                .filter(|line| !line.contains("codemode-prelude.js"))
            {
                if !push_diagnostic(&mut text, "\n") || !push_diagnostic(&mut text, line) {
                    break;
                }
            }
        }
    } else {
        match Coerced::<rquickjs::String>::from_js(ctx, value)
            .and_then(|value| value.0.to_cstring())
        {
            Ok(value) => {
                push_diagnostic(&mut text, &value);
            }
            Err(error) => {
                if error.is_exception() {
                    let _ = ctx.catch();
                }
                push_diagnostic(
                    &mut text,
                    "The script threw a value that cannot be described.",
                );
            }
        }
    }
    text
}

fn throw_yaml_error(ctx: &Ctx<'_>, err: super::yaml::YamlError) -> rquickjs::Error {
    match err {
        super::yaml::YamlError::Limit(msg) => Exception::throw_range(ctx, &msg),
        super::yaml::YamlError::Syntax(msg) => Exception::throw_syntax(ctx, &msg),
    }
}

fn js_error(ctx: &Ctx<'_>, error: rquickjs::Error) -> String {
    if error.is_exception() {
        describe(ctx, ctx.catch())
    } else {
        error.to_string()
    }
}

pub(super) fn run_vm(
    code: &str,
    script: &BridgeHandle,
    settled_rx: &mpsc::Receiver<SettledCall>,
    host: Rc<RefCell<Host>>,
    output: Rc<RefCell<Output>>,
    (task, tasks): (&Arc<Task>, &Arc<Tasks>),
    #[cfg(test)] vm_memory_limit: Option<usize>,
) -> Result<(), String> {
    if script.interrupted() {
        return Ok(());
    }
    let runtime = Runtime::new().map_err(|error| error.to_string())?;
    #[cfg(test)]
    let memory_limit = vm_memory_limit.unwrap_or(MEMORY_LIMIT);
    #[cfg(not(test))]
    let memory_limit = MEMORY_LIMIT;
    runtime.set_memory_limit(memory_limit);
    runtime.set_max_stack_size(512 * 1024);
    let interrupt = script.clone();
    runtime.set_interrupt_handler(Some(Box::new(move || interrupt.interrupted())));
    let rejections = Rc::new(RefCell::new(HashMap::<
        Persistent<Value<'static>>,
        Persistent<Value<'static>>,
    >::new()));
    let tracking = Rc::clone(&rejections);
    runtime.set_host_promise_rejection_tracker(Some(Box::new(
        move |ctx, promise, reason, handled| {
            let promise = Persistent::save(&ctx, promise);
            if handled {
                tracking.borrow_mut().remove(&promise);
            } else {
                tracking
                    .borrow_mut()
                    .insert(promise, Persistent::save(&ctx, reason));
            }
        },
    )));
    let context = Context::full(&runtime).map_err(|error| error.to_string())?;
    let result = (|| {
        let api = context.with(|ctx| -> Result<Persistent<Object<'static>>, String> {
            let mut options = EvalOptions::default();
            options.filename = Some("codemode-prelude.js".into());
            let factory: Function = ctx
                .eval_with_options(PRELUDE, options)
                .map_err(|error| js_error(&ctx, error))?;
            let writing = Rc::clone(&output);
            let control = script.clone();
            let write = Function::new(
                ctx.clone(),
                move |ctx: Ctx<'_>, text: rquickjs::CString<'_>| {
                    if control.interrupted() {
                        return Err(Exception::throw_message(&ctx, "The script is ending."));
                    }
                    writing
                        .borrow_mut()
                        .write(&text)
                        .map_err(|error| Exception::throw_range(&ctx, &error))
                },
            )
            .map_err(|error| js_error(&ctx, error))?;
            let launch_ctx = Arc::clone(&host.borrow().launch);
            let yaml_launch = Arc::clone(&launch_ctx);
            let call = Function::new(
                ctx.clone(),
                move |ctx: Ctx<'_>,
                      tool: rquickjs::CString<'_>,
                      args: rquickjs::CString<'_>|
                      -> rquickjs::Result<String> {
                    match host.borrow_mut().call(tool.as_str(), args.as_str()) {
                        Ok(id) => Ok(id.to_string()),
                        Err(error) => match &error.value {
                            SyncCallError::Type(message) => {
                                Err(Exception::throw_type(&ctx, message))
                            }
                            SyncCallError::Limit(message) => {
                                Ok(json!({ "code": "LIMIT", "message": message }).to_string())
                            }
                            SyncCallError::Overload(message) => {
                                Ok(json!({ "code": "OVERLOAD", "message": message }).to_string())
                            }
                        },
                    }
                },
            )
            .map_err(|error| js_error(&ctx, error))?;
            let task = Arc::clone(task);
            let tasks = Arc::clone(tasks);
            let control = script.clone();
            let attach = Function::new(
                ctx.clone(),
                move |ctx: Ctx<'_>,
                      mode: u8,
                      payload: rquickjs::CString<'_>,
                      declared_mime: rquickjs::CString<'_>,
                      expected_kind: rquickjs::CString<'_>|
                      -> rquickjs::Result<String> {
                    let attach_ctx = AttachContext {
                        launch: &launch_ctx,
                        control: &control,
                        task: &task,
                        tasks: &tasks,
                    };
                    attach_media(
                        &attach_ctx,
                        mode,
                        payload.as_str(),
                        declared_mime.as_str(),
                        expected_kind.as_str(),
                    )
                    .map_err(|err| match err {
                        AttachError::Ending => {
                            Exception::throw_message(&ctx, "The script is ending.")
                        }
                        AttachError::Type(msg) => Exception::throw_type(&ctx, &msg),
                        AttachError::Range(msg) => Exception::throw_range(&ctx, &msg),
                    })
                },
            )
            .map_err(|error| js_error(&ctx, error))?;
            let control = script.clone();
            let exit = Function::new(ctx.clone(), move || {
                control.0.exited.store(true, Ordering::Release);
            })
            .map_err(|error| js_error(&ctx, error))?;
            let yaml = Function::new(
                ctx.clone(),
                move |ctx: Ctx<'_>,
                      input: rquickjs::CString<'_>,
                      all: bool|
                      -> rquickjs::Result<String> {
                    let raw = input.as_str();
                    if raw.len() > super::yaml::MAX_YAML_INPUT_BYTES {
                        return Err(Exception::throw_range(
                            &ctx,
                            &format!(
                                "YAML input exceeds {} bytes.",
                                super::yaml::MAX_YAML_INPUT_BYTES
                            ),
                        ));
                    }
                    let Some(mut lease) = yaml_launch.memory().try_acquire(raw.len()) else {
                        return Err(Exception::throw_range(
                            &ctx,
                            "Server active memory budget is full.",
                        ));
                    };
                    let json = if all {
                        let docs = super::yaml::parse_yaml_all(raw)
                            .map_err(|err| throw_yaml_error(&ctx, err))?;
                        serde_json::to_string(&docs)
                    } else {
                        let doc = super::yaml::parse_yaml_one(raw)
                            .map_err(|err| throw_yaml_error(&ctx, err))?;
                        serde_json::to_string(&doc)
                    }
                    .map_err(|err| Exception::throw_syntax(&ctx, &err.to_string()))?;
                    if !lease.try_grow(json.len()) {
                        return Err(Exception::throw_range(
                            &ctx,
                            "Server active memory budget is full.",
                        ));
                    }
                    Ok(json)
                },
            )
            .map_err(|error| js_error(&ctx, error))?;
            let api: Object = factory
                .call((write, call, attach, exit, yaml))
                .map_err(|error| js_error(&ctx, error))?;
            let mut options = EvalOptions::default();
            options.filename = Some("codemode.js".into());
            let function: Function = ctx
                .eval_with_options(format!("{SCRIPT_PREFIX}{code}\n}})"), options)
                .map_err(|error| js_error(&ctx, error))?;
            let run: Function = api.get("run").map_err(|error| js_error(&ctx, error))?;
            run.call::<_, ()>((function,))
                .map_err(|error| js_error(&ctx, error))?;
            Ok(Persistent::save(&ctx, api))
        })?;
        loop {
            if script.interrupted() {
                return Ok(());
            }
            let mut jobs = 0;
            while runtime.is_job_pending() {
                runtime
                    .execute_pending_job()
                    .map_err(|error| error.0.with(|ctx| describe(&ctx, ctx.catch())))?;
                jobs += 1;
                if jobs % 50 == 0 && script.interrupted() {
                    return Ok(());
                }
            }
            if script.interrupted() {
                return Ok(());
            }
            let unhandled = rejections.borrow().values().next().cloned();
            if let Some(reason) = unhandled {
                return Err(context.with(|ctx| {
                    reason
                        .restore(&ctx)
                        .map(|value| describe(&ctx, value))
                        .unwrap_or_else(|error| error.to_string())
                }));
            }
            let finished = context.with(|ctx| -> Result<bool, String> {
                let api = api
                    .clone()
                    .restore(&ctx)
                    .map_err(|error| js_error(&ctx, error))?;
                let status: Function = api.get("status").map_err(|error| js_error(&ctx, error))?;
                let state: i32 = status.call(()).map_err(|error| js_error(&ctx, error))?;
                match state {
                    0 => Ok(false),
                    1 => Ok(true),
                    2 => {
                        let failure: Function =
                            api.get("failure").map_err(|error| js_error(&ctx, error))?;
                        let value: Value =
                            failure.call(()).map_err(|error| js_error(&ctx, error))?;
                        Err(describe(&ctx, value))
                    }
                    _ => Err(STALLED.into()),
                }
            })?;
            if finished {
                return Ok(());
            }
            match settled_rx.try_recv() {
                Ok(SettledCall { id, outcome }) => {
                    if matches!(outcome, Outcome::Cancelled(_)) {
                        return Ok(());
                    }
                    let settled = context.with(|ctx| -> Result<(), String> {
                        let api = api
                            .clone()
                            .restore(&ctx)
                            .map_err(|error| js_error(&ctx, error))?;
                        let settle: Function =
                            api.get("settle").map_err(|error| js_error(&ctx, error))?;
                        let (ok, err_code, payload, task_id, log_path) = match &outcome {
                            Outcome::Value(value) => (true, "", value.value.as_str(), "", ""),
                            Outcome::Error(error) => (false, "IO", error.as_ref(), "", ""),
                            Outcome::Cancelled(error) => {
                                (false, "CANCELLED", error.as_ref(), "", "")
                            }
                            Outcome::Limit => (false, "LIMIT", BRIDGE_RESULT_ERROR, "", ""),
                            Outcome::Memory(Some((tid, lpath))) => (
                                false,
                                "OVERLOAD",
                                BRIDGE_MEMORY_RESULT_ERROR,
                                tid.as_str(),
                                lpath.as_str(),
                            ),
                            Outcome::Memory(None) => {
                                (false, "OVERLOAD", BRIDGE_MEMORY_RESULT_ERROR, "", "")
                            }
                        };
                        settle
                            .call::<_, ()>((id, ok, payload, err_code, task_id, log_path))
                            .map_err(|error| js_error(&ctx, error))
                    });
                    lock(&script.0.report).remove(id);
                    settled?;
                }
                Err(mpsc::TryRecvError::Disconnected) => return Ok(()),
                Err(mpsc::TryRecvError::Empty) => {
                    if !script.interrupted() {
                        std::thread::park();
                    }
                }
            }
        }
    })();
    runtime.set_host_promise_rejection_tracker(None);
    rejections.borrow_mut().clear();
    result
}

const PRELUDE: &str = include_str!("prelude.js");
