//! Isolated child worker process executing stateful Python turns via Monty 1.7.0.

use super::python_fs;
use super::python_proto::{
    AsyncResult, AttachArgs, HostToWorker, WorkerToHost, read_frame_sync, write_frame_sync,
};
use super::python_sh::{
    sh_format_template, sh_join_sequence, sh_quote_scalar, sh_quote_str, single_pos_arg,
};
use monty::{Dump, MontyRepl, ReplProgress, ReplStartError, Session, SessionRef, dump};
use monty_types::{
    CallArgs, CompileOptions, ExcType, ExtFunctionResult, MontyException, MontyObject, MontyUuid,
    NameLookupResult, NamedValues, ObjectRef, OsFunctionCall, OsPolicy, PrintWriter,
    PrintWriterCallback, ResourceLimits, ResourceTracker, SleepMode, memory_limit_with_headroom,
};
use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::time::Duration;

/// Hidden CLI flag dispatching into this worker from `src/main.rs`.
pub(crate) const WORKER_FLAG: &str = "--fastexec-monty-worker";

const SCRIPT_NAME: &str = "codemode.py";
const MAX_JSON_DEPTH: usize = 128;
const HANDLE_KEY: &str = "__fastexec_handle";
const PRINT_FLUSH_THRESHOLD: usize = 4096;

/// Child process entrypoint. Never returns.
pub(crate) fn main() -> ! {
    #[cfg(unix)]
    if let Err(error) = install_parent_death_guard() {
        let _ = write_error(
            &mut io::stdout().lock(),
            &format!("Cannot supervise Python worker: {error}"),
            false,
        );
        std::process::exit(1);
    }
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = stdin.lock();
    let mut writer = stdout.lock();
    let code = match run_worker(&mut reader, &mut writer, true) {
        Ok(()) => 0,
        Err(_) => 1,
    };
    std::process::exit(code);
}

#[cfg(unix)]
fn install_parent_death_guard() -> io::Result<()> {
    let parent: libc::pid_t = std::env::args_os()
        .nth(2)
        .and_then(|arg| arg.to_str()?.parse().ok())
        .filter(|&pid| pid > 0)
        .ok_or_else(|| io::Error::other("missing parent PID"))?;
    watch_parent(parent)?;
    // SAFETY: getppid has no preconditions.
    if unsafe { libc::getppid() } != parent {
        return Err(io::Error::other("parent exited during worker startup"));
    }
    Ok(())
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn watch_parent(_parent: libc::pid_t) -> io::Result<()> {
    // SAFETY: PR_SET_PDEATHSIG takes a signal number and no pointers.
    if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "freebsd")]
fn watch_parent(_parent: libc::pid_t) -> io::Result<()> {
    let mut sig: libc::c_int = libc::SIGKILL;
    // SAFETY: procctl reads the signal from a live c_int for this process.
    if unsafe {
        libc::procctl(
            libc::P_PID,
            0,
            libc::PROC_PDEATHSIG_CTL,
            (&raw mut sig).cast(),
        )
    } == -1
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "macos")]
fn watch_parent(parent: libc::pid_t) -> io::Result<()> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    // SAFETY: kqueue returns a new owned descriptor on success.
    let raw = unsafe { libc::kqueue() };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: raw is the successful kqueue result.
    let queue = unsafe { OwnedFd::from_raw_fd(raw) };
    let change = libc::kevent {
        ident: parent as libc::uintptr_t,
        filter: libc::EVFILT_PROC,
        flags: libc::EV_ADD | libc::EV_ONESHOT,
        fflags: libc::NOTE_EXIT,
        data: 0,
        udata: std::ptr::null_mut(),
    };
    // SAFETY: one initialized change is submitted without requesting events.
    if unsafe { libc::kevent(raw, &change, 1, std::ptr::null_mut(), 0, std::ptr::null()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    std::thread::Builder::new()
        .name("fastexec-pdeath".into())
        .spawn(move || {
            loop {
                let mut event = std::mem::MaybeUninit::<libc::kevent>::uninit();
                // SAFETY: the thread owns the queue; the kernel may write one event.
                let ready = unsafe {
                    libc::kevent(
                        queue.as_raw_fd(),
                        std::ptr::null(),
                        0,
                        event.as_mut_ptr(),
                        1,
                        std::ptr::null(),
                    )
                };
                if ready < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                std::process::exit(1);
            }
        })?;
    Ok(())
}

#[cfg(all(
    unix,
    not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "freebsd"
    ))
))]
fn watch_parent(_parent: libc::pid_t) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "worker supervision unavailable on this operating system",
    ))
}

fn worker_os_policy() -> OsPolicy {
    OsPolicy {
        sleep: SleepMode::CallHost,
        ..OsPolicy::default()
    }
}

const TOOLS_MODULE_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-tools01");
const SH_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-shobj01");
const SHLEX_MODULE_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-shlex01");
const YAML_MODULE_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-yamlm01");

fn tools_module() -> MontyObject {
    MontyObject::module(
        "tools",
        TOOLS_MODULE_ID,
        [
            (
                MontyObject::string("exec"),
                MontyObject::async_function("tools.exec", None),
            ),
            (
                MontyObject::string("read"),
                MontyObject::async_function("tools.read", None),
            ),
            (
                MontyObject::string("write"),
                MontyObject::async_function("tools.write", None),
            ),
            (
                MontyObject::string("edit"),
                MontyObject::async_function("tools.edit", None),
            ),
        ],
    )
}

fn sh_object() -> MontyObject {
    MontyObject::class_type(
        "sh",
        SH_ID,
        true,
        false,
        [
            (
                MontyObject::string("quote"),
                MontyObject::function("sh.quote", None),
            ),
            (
                MontyObject::string("join"),
                MontyObject::function("sh.join", None),
            ),
        ],
    )
}

// shortcut: transitional worker-side OsFunctionCall::Import("shlex") shim exposing str-only quote and join on Monty 1.7.0; delete the shim when bumping monty to >= 1.8.0 (where Monty resolves vendored stdlib shlex.py before suspending to Import).
fn shlex_module() -> MontyObject {
    MontyObject::module(
        "shlex",
        SHLEX_MODULE_ID,
        [
            (
                MontyObject::string("quote"),
                MontyObject::function("shlex.quote", None),
            ),
            (
                MontyObject::string("join"),
                MontyObject::function("shlex.join", None),
            ),
        ],
    )
}

fn yaml_module() -> MontyObject {
    MontyObject::module(
        "yaml",
        YAML_MODULE_ID,
        [
            (
                MontyObject::string("safe_load"),
                MontyObject::function("yaml.safe_load", None),
            ),
            (
                MontyObject::string("safe_load_all"),
                MontyObject::function("yaml.safe_load_all", None),
            ),
        ],
    )
}

fn turn_inputs(new_session: bool) -> NamedValues {
    let mut inputs = NamedValues::new();
    inputs.push("tools", tools_module());
    if new_session {
        inputs.push("sh", sh_object());
        inputs.push("yaml", yaml_module());
    }
    inputs.push("text", MontyObject::function("text", None));
    inputs.push("attach", MontyObject::function("attach", None));
    inputs.push("sleep", MontyObject::async_function("sleep", None));
    inputs
}

fn resolve_builtin_name(name: &str) -> NameLookupResult {
    match name {
        "tools" => NameLookupResult::Value(tools_module()),
        "sh" => NameLookupResult::Value(sh_object()),
        "yaml" => NameLookupResult::Value(yaml_module()),
        "text" => NameLookupResult::Value(MontyObject::function("text", None)),
        "attach" => NameLookupResult::Value(MontyObject::function("attach", None)),
        "sleep" => NameLookupResult::Value(MontyObject::async_function("sleep", None)),
        _ => NameLookupResult::Undefined,
    }
}

fn write_print(writer: &mut impl Write, mut text: &str) -> io::Result<()> {
    while !text.is_empty() {
        let end = text.floor_char_boundary(text.len().min(64 * 1024));
        let (chunk, rest) = text.split_at(end);
        write_frame_sync(
            writer,
            &WorkerToHost::Print {
                chunk: chunk.to_owned(),
            },
            &[],
        )?;
        text = rest;
    }
    Ok(())
}

struct FramePrinter<'a, W: Write> {
    writer: &'a mut W,
    buf: String,
    io_error: Option<io::Error>,
}

impl<'a, W: Write> FramePrinter<'a, W> {
    fn new(writer: &'a mut W) -> Self {
        Self {
            writer,
            buf: String::new(),
            io_error: None,
        }
    }

    fn finish(mut self) -> io::Result<()> {
        if self.io_error.is_none() {
            let _ = self.flush_buf();
        }
        self.io_error.map_or(Ok(()), Err)
    }

    fn flush_buf(&mut self) -> Result<(), MontyException> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::take(&mut self.buf);
        if let Err(error) = write_print(self.writer, &chunk) {
            self.io_error = Some(error);
            return Err(MontyException::new(
                ExcType::RuntimeError,
                Some("host output pipe closed".into()),
            ));
        }
        Ok(())
    }
}

impl<W: Write> PrintWriterCallback for FramePrinter<'_, W> {
    fn stdout_write(&mut self, output: Cow<'_, str>) -> Result<(), MontyException> {
        if output.len() >= PRINT_FLUSH_THRESHOLD {
            self.flush_buf()?;
            if let Err(error) = write_print(self.writer, &output) {
                self.io_error = Some(error);
                return Err(MontyException::new(
                    ExcType::RuntimeError,
                    Some("host output pipe closed".into()),
                ));
            }
            return Ok(());
        }
        self.buf.push_str(&output);
        if self.buf.contains('\n') || self.buf.len() >= PRINT_FLUSH_THRESHOLD {
            self.flush_buf()?;
        }
        Ok(())
    }

    fn stdout_push(&mut self, end: char) -> Result<(), MontyException> {
        self.buf.push(end);
        if end == '\n' || self.buf.len() >= PRINT_FLUSH_THRESHOLD {
            self.flush_buf()?;
        }
        Ok(())
    }
}

struct TurnState {
    turn_nonce: String,
    initial_vcwd: String,
    host_cwd: String,
    next_handle_seq: u64,
    attachment_handles: HashMap<String, u64>,
    call_tools: HashMap<u32, String>,
}

impl TurnState {
    fn new(turn_nonce: String, initial_vcwd: String, host_cwd: String) -> Self {
        Self {
            turn_nonce,
            initial_vcwd,
            host_cwd,
            next_handle_seq: 1,
            attachment_handles: HashMap::new(),
            call_tools: HashMap::new(),
        }
    }

    fn seal_nested_attachments(&mut self, value: &mut Value) {
        let Some(attachments) = value
            .as_object_mut()
            .and_then(|obj| obj.get_mut("codemode"))
            .and_then(Value::as_object_mut)
            .and_then(|cm| cm.get_mut("attachments"))
            .and_then(Value::as_array_mut)
        else {
            return;
        };
        for item in attachments {
            let Some(obj) = item.as_object_mut() else {
                continue;
            };
            if let Some(hid) = obj.remove("__hid").and_then(|v| v.as_u64()) {
                let seq = self.next_handle_seq;
                self.next_handle_seq += 1;
                let token = format!("{}:{seq}", self.turn_nonce);
                self.attachment_handles.insert(token.clone(), hid);
                obj.insert(HANDLE_KEY.into(), Value::String(token));
            }
        }
    }

    fn resolve_attachment_token(&self, token: &str) -> Result<u64, MontyException> {
        let expected_prefix = format!("{}:", self.turn_nonce);
        if !token.starts_with(&expected_prefix) {
            return Err(MontyException::new(
                ExcType::ValueError,
                Some("Invalid or expired attachment handle.".into()),
            ));
        }
        self.attachment_handles.get(token).copied().ok_or_else(|| {
            MontyException::new(
                ExcType::ValueError,
                Some("Invalid or expired attachment handle.".into()),
            )
        })
    }
}

/// Core worker loop over generic `Read`/`Write` streams (directly unit-testable in-process).
pub(crate) fn run_worker(
    reader: &mut impl Read,
    writer: &mut impl Write,
    arm_allocator: bool,
) -> io::Result<()> {
    let Some((frame, snapshot_blob)) = read_frame_sync::<HostToWorker>(reader)? else {
        return Ok(());
    };
    let HostToWorker::Init {
        max_memory,
        max_recursion_depth,
        max_suspensions,
        max_feed_duration_ms,
        turn_nonce,
        cwd,
    } = frame
    else {
        return write_error(writer, "Expected Init frame as first message.", false);
    };

    if arm_allocator {
        let hard = memory_limit_with_headroom(Some(max_memory), false);
        let _ = monty_alloc::set_hard_limit(hard);
    }

    let Some((HostToWorker::Source, source)) = read_frame_sync(reader)? else {
        return write_error(writer, "Expected Python source after Init.", false);
    };
    let code =
        String::from_utf8(source).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
    let mut limits = ResourceLimits::default()
        .max_memory(max_memory)
        .max_recursion_depth(max_recursion_depth)
        .max_suspensions(max_suspensions);
    if let Some(ms) = max_feed_duration_ms.filter(|&ms| ms > 0) {
        limits = limits.max_feed_duration(Duration::from_millis(ms));
    }

    let new_session = snapshot_blob.is_empty();
    let mut repl = if new_session {
        MontyRepl::new(
            SCRIPT_NAME,
            ResourceTracker::new(ResourceLimits::default()),
            CompileOptions::default(),
        )
        .with_os_policy(worker_os_policy())
    } else {
        let restored = match Dump::load(&snapshot_blob) {
            Ok(dump) => dump,
            Err(error) => {
                return write_error(
                    writer,
                    &format!("Cannot restore Python session snapshot: {error}"),
                    false,
                );
            }
        };
        let mut repl = match restored.state {
            Session::Idle(repl) => *repl,
            _ => {
                return write_error(
                    writer,
                    "Python session snapshot is not in an idle state.",
                    false,
                );
            }
        };
        repl.tracker_mut().tighten_limits(&limits);
        repl.set_os_policy(worker_os_policy());
        repl
    };
    let vcwd = python_fs::virtual_cwd(&cwd);
    repl.set_cwd(&vcwd);
    if new_session {
        repl = match bootstrap_fs_module(repl) {
            Ok(repl) => repl,
            Err(err) => return emit_start_error(writer, *err),
        };
        repl.tracker_mut().tighten_limits(&limits);
    }
    let initial_vcwd = monty_types::normalize_virtual_path(&vcwd).into_owned();
    drop(snapshot_blob);

    let mut state = TurnState::new(turn_nonce, initial_vcwd, cwd);
    let mut suspensions: usize = 0;

    let step = {
        let mut printer = FramePrinter::new(writer);
        let res = repl.feed_start(
            &code,
            turn_inputs(new_session),
            PrintWriter::Callback(&mut printer),
        );
        printer.finish()?;
        res
    };

    let mut progress = match step {
        Ok(progress) => progress,
        Err(err) => return emit_start_error(writer, *err),
    };

    loop {
        match progress {
            ReplProgress::Complete { repl, value } => {
                let trailing_text = format_trailing_value(&value);
                let dumped = match dump(SCRIPT_NAME, None, &[], SessionRef::Idle(&repl)) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return write_error(
                            writer,
                            &format!("Cannot serialize Python session snapshot: {error}"),
                            false,
                        );
                    }
                };
                if dumped.len() > super::python_proto::MAX_BLOB_BYTES {
                    return write_error(
                        writer,
                        "Python session snapshot exceeds the 64 MiB limit.",
                        false,
                    );
                }
                if let Some(text) = trailing_text {
                    write_frame_sync(writer, &WorkerToHost::BeginTrailing, &[])?;
                    write_print(writer, &text)?;
                    write_print(writer, "\n")?;
                }
                return write_frame_sync(writer, &WorkerToHost::Complete, &dumped);
            }
            ReplProgress::NameLookup(lookup) => {
                suspensions += 1;
                let step = if suspensions > max_suspensions {
                    let exc = suspension_limit_error(max_suspensions);
                    run_with_printer(writer, |pw| lookup.abort(exc, pw))?
                } else {
                    let result = if lookup.object_id().is_none() {
                        resolve_builtin_name(&lookup.name)
                    } else {
                        NameLookupResult::Undefined
                    };
                    run_with_printer(writer, |pw| lookup.resume(result, pw))?
                };
                progress = match step {
                    Ok(next) => next,
                    Err(err) => return emit_start_error(writer, *err),
                };
            }
            ReplProgress::FunctionCall(call) => {
                suspensions += 1;
                if suspensions > max_suspensions {
                    let exc = suspension_limit_error(max_suspensions);
                    let step = run_with_printer(writer, |pw| call.abort(exc, pw))?;
                    progress = match step {
                        Ok(next) => next,
                        Err(err) => return emit_start_error(writer, *err),
                    };
                    continue;
                }
                let step = handle_function_call(call, reader, writer, &mut state)?;
                progress = match step {
                    Ok(next) => next,
                    Err(err) => return emit_start_error(writer, *err),
                };
            }
            ReplProgress::OsCall(os_call) => {
                suspensions += 1;
                if suspensions > max_suspensions {
                    let exc = suspension_limit_error(max_suspensions);
                    let step = run_with_printer(writer, |pw| os_call.abort(exc, pw))?;
                    progress = match step {
                        Ok(next) => next,
                        Err(err) => return emit_start_error(writer, *err),
                    };
                    continue;
                }
                let step = handle_os_call(os_call, reader, writer, &mut state)?;
                progress = match step {
                    Ok(next) => next,
                    Err(err) => return emit_start_error(writer, *err),
                };
            }
            ReplProgress::ResolveFutures(resolve) => {
                suspensions += 1;
                if suspensions > max_suspensions {
                    let exc = suspension_limit_error(max_suspensions);
                    let step = run_with_printer(writer, |pw| resolve.abort(exc, pw))?;
                    progress = match step {
                        Ok(next) => next,
                        Err(err) => return emit_start_error(writer, *err),
                    };
                    continue;
                }
                let ids: Vec<u8> = resolve
                    .pending_call_ids()
                    .iter()
                    .flat_map(|id| id.to_be_bytes())
                    .collect();
                write_frame_sync(writer, &WorkerToHost::WaitFutures, &ids)?;
                let results = read_futures_resolved(reader)?;
                let mut mapped = Vec::with_capacity(results.len());
                for item in results {
                    let call_id = u32::try_from(item.call_id).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "call_id exceeds u32")
                    })?;
                    let tool = state
                        .call_tools
                        .remove(&call_id)
                        .unwrap_or_else(|| "tool".into());
                    let ext = convert_async_result(&tool, item, &mut state);
                    mapped.push((call_id, ext));
                }
                let step = run_with_printer(writer, |pw| resolve.resume(mapped, pw))?;
                progress = match step {
                    Ok(next) => next,
                    Err(err) => return emit_start_error(writer, *err),
                };
            }
        }
    }
}

fn bootstrap_fs_module(repl: MontyRepl) -> Result<MontyRepl, Box<ReplStartError>> {
    let mut progress = repl.feed_start("import fs", NamedValues::new(), PrintWriter::Disabled)?;
    loop {
        match progress {
            ReplProgress::Complete { repl, .. } => return Ok(repl),
            ReplProgress::OsCall(os_call) => match &os_call.function_call {
                OsFunctionCall::Import(args) if args.module == "fs" => {
                    progress = os_call.resume(
                        ExtFunctionResult::ModuleFile(python_fs::fs_module_file()),
                        PrintWriter::Disabled,
                    )?;
                }
                OsFunctionCall::Import(args) if args.module == "_fastexec_fs" => {
                    progress =
                        os_call.resume(python_fs::native_fs_module(), PrintWriter::Disabled)?;
                }
                other => {
                    let exc = other.on_no_handler();
                    progress = os_call.resume(exc, PrintWriter::Disabled)?;
                }
            },
            other => {
                let exc = MontyException::new(
                    ExcType::RuntimeError,
                    Some("Unexpected suspension during fs bootstrap.".into()),
                );
                progress = match other {
                    ReplProgress::NameLookup(l) => l.abort(exc, PrintWriter::Disabled)?,
                    ReplProgress::FunctionCall(c) => c.abort(exc, PrintWriter::Disabled)?,
                    ReplProgress::ResolveFutures(r) => r.abort(exc, PrintWriter::Disabled)?,
                    ReplProgress::Complete { .. } | ReplProgress::OsCall(_) => unreachable!(),
                };
            }
        }
    }
}

fn run_with_printer<W: Write>(
    writer: &mut W,
    f: impl FnOnce(PrintWriter<'_>) -> Result<ReplProgress, Box<ReplStartError>>,
) -> io::Result<Result<ReplProgress, Box<ReplStartError>>> {
    let mut printer = FramePrinter::new(writer);
    let res = f(PrintWriter::Callback(&mut printer));
    printer.finish()?;
    Ok(res)
}

fn suspension_limit_error(max_suspensions: usize) -> MontyException {
    MontyException::new(
        ExcType::RuntimeError,
        Some(format!(
            "Python turn exceeded maximum of {max_suspensions} host suspensions."
        )),
    )
}

fn emit_start_error(writer: &mut impl Write, err: ReplStartError) -> io::Result<()> {
    let is_memory_error = err.error.exc_type() == ExcType::MemoryError;
    let message = err.error.to_string();
    write_error(writer, &message, is_memory_error)
}

fn write_error(writer: &mut impl Write, message: &str, is_memory_error: bool) -> io::Result<()> {
    let mut diagnostic = String::with_capacity(
        message
            .len()
            .min(super::bridge::DIAGNOSTIC_RESERVE as usize),
    );
    super::bridge::push_diagnostic(&mut diagnostic, message);
    write_frame_sync(
        writer,
        &WorkerToHost::Error {
            message: diagnostic,
            is_memory_error,
        },
        &[],
    )
}

fn read_futures_resolved(reader: &mut impl Read) -> io::Result<Vec<AsyncResult>> {
    match read_frame_sync::<HostToWorker>(reader)? {
        Some((HostToWorker::ResolvedEnvelope { call_id }, blob)) => Ok(vec![AsyncResult {
            call_id,
            ok: true,
            envelope_json: Some(
                String::from_utf8(blob)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?,
            ),
            error_code: None,
            error_msg: None,
            task_id: None,
            log_path: None,
        }]),
        Some((HostToWorker::FuturesResolved { results }, _)) => Ok(results),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected FuturesResolved frame",
        )),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "host closed stdin while awaiting FuturesResolved",
        )),
    }
}

fn handle_function_call(
    call: monty::ReplFunctionCall,
    reader: &mut impl Read,
    writer: &mut impl Write,
    state: &mut TurnState,
) -> io::Result<Result<ReplProgress, Box<ReplStartError>>> {
    let name = call.function_name.as_str();
    match (call.object_id, name) {
        (Some(id), "__call__") if id == SH_ID => {
            let res = sh_format_template(&call.args);
            resume_string_result(call, writer, res)
        }
        (Some(id), attr) if id == SH_ID => {
            let exc = MontyException::new(
                ExcType::AttributeError,
                Some(format!("'sh' has no attribute '{attr}'")),
            );
            run_with_printer(writer, |pw| call.resume(exc, pw))
        }
        (Some(_), attr) => {
            let exc = MontyException::new(
                ExcType::AttributeError,
                Some(format!("object has no attribute '{attr}'")),
            );
            run_with_printer(writer, |pw| call.resume(exc, pw))
        }
        (None, "sh.quote") => {
            let res = single_pos_arg(&call.args, "sh.quote").and_then(sh_quote_scalar);
            resume_string_result(call, writer, res)
        }
        (None, "sh.join") => {
            let res =
                single_pos_arg(&call.args, "sh.join").and_then(|arg| sh_join_sequence(arg, false));
            resume_string_result(call, writer, res)
        }
        (None, "shlex.quote") => {
            let res = single_pos_arg(&call.args, "shlex.quote").and_then(|arg| {
                if arg.type_name() != "str" {
                    return Err(MontyException::new(
                        ExcType::TypeError,
                        Some("shlex.quote requires a str.".into()),
                    ));
                }
                sh_quote_str(arg.as_str().unwrap_or(""))
            });
            resume_string_result(call, writer, res)
        }
        (None, "shlex.join") => {
            let res = single_pos_arg(&call.args, "shlex.join")
                .and_then(|arg| sh_join_sequence(arg, true));
            resume_string_result(call, writer, res)
        }
        (None, "yaml.safe_load" | "yaml.safe_load_all") => {
            let all = name == "yaml.safe_load_all";
            let ext = match single_pos_arg(&call.args, name).and_then(|arg| {
                if arg.type_name() != "str" {
                    return Err(MontyException::new(
                        ExcType::TypeError,
                        Some(format!("{name} requires a str.")),
                    ));
                }
                let text = arg.as_str().unwrap_or("");
                let parsed = if all {
                    super::yaml::parse_yaml_all(text).map(Value::Array)
                } else {
                    super::yaml::parse_yaml_one(text)
                };
                parsed
                    .map(python_fs::json_to_monty)
                    .map_err(|err| MontyException::new(ExcType::ValueError, Some(err.to_string())))
            }) {
                Ok(obj) => ExtFunctionResult::Return(obj),
                Err(exc) => ExtFunctionResult::Error(exc),
            };
            run_with_printer(writer, |pw| call.resume(ext, pw))
        }
        (None, "tools.exec" | "tools.read" | "tools.write" | "tools.edit") => {
            let tool = name.strip_prefix("tools.").unwrap_or(name).to_owned();
            match extract_tool_args(&call.args) {
                Ok(args_json) => {
                    let call_id = call.call_id;
                    state.call_tools.insert(call_id, tool.clone());
                    write_frame_sync(
                        writer,
                        &WorkerToHost::StartCall {
                            call_id: u64::from(call_id),
                            tool,
                            args_json,
                            cwd: None,
                        },
                        &[],
                    )?;
                    run_with_printer(writer, |pw| call.resume_pending(pw))
                }
                Err(exc) => run_with_printer(writer, |pw| call.resume(exc, pw)),
            }
        }
        (None, "fs.glob" | "fs.grep" | "fs.read_text") => {
            match python_fs::build_fs_async_call(
                name,
                &call.args,
                &state.initial_vcwd,
                &state.host_cwd,
            ) {
                Ok((tool, args_json, cwd)) => {
                    let call_id = call.call_id;
                    state.call_tools.insert(call_id, tool.clone());
                    write_frame_sync(
                        writer,
                        &WorkerToHost::StartCall {
                            call_id: u64::from(call_id),
                            tool,
                            args_json,
                            cwd,
                        },
                        &[],
                    )?;
                    run_with_printer(writer, |pw| call.resume_pending(pw))
                }
                Err(exc) => run_with_printer(writer, |pw| call.resume(exc, pw)),
            }
        }
        (None, "sleep") => match extract_sleep_ms(&call.args) {
            Ok(ms_str) => {
                let call_id = call.call_id;
                state.call_tools.insert(call_id, "sleep".into());
                write_frame_sync(
                    writer,
                    &WorkerToHost::StartCall {
                        call_id: u64::from(call_id),
                        tool: "sleep".into(),
                        args_json: ms_str,
                        cwd: None,
                    },
                    &[],
                )?;
                run_with_printer(writer, |pw| call.resume_pending(pw))
            }
            Err(exc) => run_with_printer(writer, |pw| call.resume(exc, pw)),
        },
        (None, "text") => match format_text_arg(&call.args) {
            Ok(mut formatted) => {
                formatted.push('\n');
                write_print(writer, &formatted)?;
                run_with_printer(writer, |pw| call.resume(MontyObject::none(), pw))
            }
            Err(exc) => run_with_printer(writer, |pw| call.resume(exc, pw)),
        },
        (None, "attach") => match extract_attach_request(&call.args, state) {
            Ok(args) => {
                let call_id = u64::from(call.call_id);
                write_frame_sync(writer, &WorkerToHost::Attach { call_id, args }, &[])?;
                let sync_res = match read_frame_sync::<HostToWorker>(reader)? {
                    Some((
                        HostToWorker::SyncResult {
                            ok,
                            payload_json,
                            error,
                            ..
                        },
                        _,
                    )) => (ok, payload_json, error),
                    Some(_) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "expected SyncResult frame",
                        ));
                    }
                    None => {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "host closed stdin while awaiting SyncResult",
                        ));
                    }
                };
                let ext = if sync_res.0 {
                    match serde_json::from_str::<Value>(&sync_res.1) {
                        Ok(val) => ExtFunctionResult::Return(python_fs::json_to_monty(val)),
                        Err(error) => ExtFunctionResult::Error(MontyException::new(
                            ExcType::RuntimeError,
                            Some(format!("Invalid attach response: {error}")),
                        )),
                    }
                } else {
                    let msg = sync_res
                        .2
                        .unwrap_or_else(|| "attach failed on host.".into());
                    ExtFunctionResult::Error(MontyException::new(ExcType::ValueError, Some(msg)))
                };
                run_with_printer(writer, |pw| call.resume(ext, pw))
            }
            Err(exc) => run_with_printer(writer, |pw| call.resume(exc, pw)),
        },
        (None, other) => {
            let err = ExtFunctionResult::NotFound(other.to_owned());
            run_with_printer(writer, |pw| call.resume(err, pw))
        }
    }
}

fn resume_string_result(
    call: monty::ReplFunctionCall,
    writer: &mut impl Write,
    res: Result<String, MontyException>,
) -> io::Result<Result<ReplProgress, Box<ReplStartError>>> {
    let ext = match res {
        Ok(s) => ExtFunctionResult::Return(MontyObject::string(s)),
        Err(exc) => ExtFunctionResult::Error(exc),
    };
    run_with_printer(writer, |pw| call.resume(ext, pw))
}

fn handle_os_call(
    os_call: monty::ReplOsCall,
    reader: &mut impl Read,
    writer: &mut impl Write,
    state: &mut TurnState,
) -> io::Result<Result<ReplProgress, Box<ReplStartError>>> {
    if let Some(ext) = python_fs::handle_os_fs_call(
        os_call.call_id,
        &os_call.function_call,
        &state.host_cwd,
        reader,
        writer,
    )? {
        return run_with_printer(writer, |pw| os_call.resume(ext, pw));
    }
    match &os_call.function_call {
        OsFunctionCall::AsyncSleep(dur) | OsFunctionCall::AsyncSystemSleep(dur) => {
            let ms_str = duration_to_ms_string(*dur);
            let call_id = os_call.call_id;
            state.call_tools.insert(call_id, "sleep".into());
            write_frame_sync(
                writer,
                &WorkerToHost::StartCall {
                    call_id: u64::from(call_id),
                    tool: "sleep".into(),
                    args_json: ms_str,
                    cwd: None,
                },
                &[],
            )?;
            run_with_printer(writer, |pw| {
                os_call.resume(ExtFunctionResult::Future(call_id), pw)
            })
        }
        OsFunctionCall::Sleep(dur) | OsFunctionCall::SystemSleep(dur) => {
            let ms_str = duration_to_ms_string(*dur);
            let call_id = os_call.call_id;
            state.call_tools.insert(call_id, "sleep".into());
            write_frame_sync(
                writer,
                &WorkerToHost::StartCall {
                    call_id: u64::from(call_id),
                    tool: "sleep".into(),
                    args_json: ms_str,
                    cwd: None,
                },
                &[],
            )?;
            write_frame_sync(writer, &WorkerToHost::WaitFutures, &call_id.to_be_bytes())?;
            let results = read_futures_resolved(reader)?;
            state.call_tools.remove(&call_id);
            let ext = match results
                .into_iter()
                .find(|r| r.call_id == u64::from(call_id))
            {
                Some(item) => convert_async_result("sleep", item, state),
                None => ExtFunctionResult::Return(MontyObject::none()),
            };
            run_with_printer(writer, |pw| os_call.resume(ext, pw))
        }
        OsFunctionCall::Import(args) if args.module == "shlex" => {
            run_with_printer(writer, |pw| os_call.resume(shlex_module(), pw))
        }
        OsFunctionCall::Import(args) if args.module == "fs" => run_with_printer(writer, |pw| {
            os_call.resume(
                ExtFunctionResult::ModuleFile(python_fs::fs_module_file()),
                pw,
            )
        }),
        OsFunctionCall::Import(args) if args.module == "yaml" => {
            run_with_printer(writer, |pw| os_call.resume(yaml_module(), pw))
        }
        other => {
            let exc = other.on_no_handler();
            run_with_printer(writer, |pw| os_call.resume(exc, pw))
        }
    }
}

fn duration_to_ms_string(dur: Duration) -> String {
    let ms = dur.as_secs_f64() * 1000.0;
    if ms <= 0.0 || !ms.is_finite() {
        "0".into()
    } else {
        ms.to_string()
    }
}

fn extract_tool_args(args: &CallArgs) -> Result<String, MontyException> {
    let pos_count = args.args().len();
    if pos_count > 1 {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("Tool functions accept at most one positional dict argument.".into()),
        ));
    }
    let mut map = Map::new();
    if let Some(first) = args.arg(0) {
        let json_val = monty_to_json(first, 0)
            .map_err(|msg| MontyException::new(ExcType::TypeError, Some(msg)))?;
        let Some(obj) = json_val.as_object() else {
            return Err(MontyException::new(
                ExcType::TypeError,
                Some("Tool arguments must be a dict.".into()),
            ));
        };
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    for (k, v) in args.kwargs() {
        let Some(key) = k.as_str() else {
            return Err(MontyException::new(
                ExcType::TypeError,
                Some("Tool keyword argument keys must be strings.".into()),
            ));
        };
        let val = monty_to_json(v, 0)
            .map_err(|msg| MontyException::new(ExcType::TypeError, Some(msg)))?;
        map.insert(key.to_owned(), val);
    }
    serde_json::to_string(&Value::Object(map))
        .map_err(|error| MontyException::new(ExcType::TypeError, Some(error.to_string())))
}

fn extract_sleep_ms(args: &CallArgs) -> Result<String, MontyException> {
    if args.kwargs().len() != 0 || args.args().len() != 1 {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("sleep() takes exactly one numeric millisecond argument.".into()),
        ));
    }
    let arg = args.arg(0).expect("checked len == 1");
    if arg.as_bool().is_some() {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("sleep requires a finite number of milliseconds.".into()),
        ));
    }
    let Some(ms) = arg.as_float().filter(|ms| ms.is_finite()) else {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("sleep requires a finite number of milliseconds.".into()),
        ));
    };
    Ok(if ms <= 0.0 {
        "0".into()
    } else {
        ms.to_string()
    })
}

fn format_text_arg(args: &CallArgs) -> Result<String, MontyException> {
    if args.kwargs().len() != 0 || args.args().len() != 1 {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("text() takes exactly one argument.".into()),
        ));
    }
    let arg = args.arg(0).expect("checked len == 1");
    if let Some(s) = arg.as_str() {
        return Ok(s.to_owned());
    }
    let json_val =
        monty_to_json(arg, 0).map_err(|msg| MontyException::new(ExcType::TypeError, Some(msg)))?;
    serde_json::to_string(&json_val)
        .map_err(|error| MontyException::new(ExcType::TypeError, Some(error.to_string())))
}

fn extract_attach_request(
    args: &CallArgs,
    state: &TurnState,
) -> Result<AttachArgs, MontyException> {
    if args.kwargs().len() != 0 || args.args().len() != 1 {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("attach() takes exactly one argument.".into()),
        ));
    }
    let arg = args.arg(0).expect("checked len == 1");
    if let Some(s) = arg.as_str() {
        if let Some((mime, data)) = parse_data_url(s)? {
            return Ok(AttachArgs {
                mode: 2,
                payload: data.into(),
                declared_mime: mime.into(),
                expected_kind: "".into(),
            });
        }
        return Ok(AttachArgs {
            mode: 1,
            payload: s.into(),
            declared_mime: "".into(),
            expected_kind: "".into(),
        });
    }
    if arg.type_name() == "dict" {
        let json_val = monty_to_json(arg, 0)
            .map_err(|msg| MontyException::new(ExcType::TypeError, Some(msg)))?;
        let obj = json_val.as_object().expect("dict converts to object");
        if let Some(token) = obj.get(HANDLE_KEY).and_then(Value::as_str) {
            let hid = state.resolve_attachment_token(token)?;
            return Ok(AttachArgs {
                mode: 0,
                payload: hid.to_string(),
                declared_mime: "".into(),
                expected_kind: "".into(),
            });
        }
        if obj.get("attachable").and_then(Value::as_bool) == Some(false) {
            let note = obj
                .get("note")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("The media file cannot be attached.");
            return Err(MontyException::new(ExcType::TypeError, Some(note.into())));
        }
        if let Some(path) = obj.get("path").and_then(Value::as_str)
            && !obj.contains_key("type")
        {
            return Ok(AttachArgs {
                mode: 1,
                payload: path.into(),
                declared_mime: "".into(),
                expected_kind: "".into(),
            });
        }
        if let Some(kind) = obj.get("type").and_then(Value::as_str) {
            if matches!(kind, "image" | "audio")
                && let Some(data) = obj.get("data").and_then(Value::as_str)
            {
                let mime = match obj.get("mimeType") {
                    None | Some(Value::Null) => "",
                    Some(Value::String(m)) => m.as_str(),
                    Some(_) => {
                        return Err(MontyException::new(
                            ExcType::TypeError,
                            Some(format!("MCP {kind} block mimeType must be a string.")),
                        ));
                    }
                };
                return Ok(AttachArgs {
                    mode: 2,
                    payload: data.into(),
                    declared_mime: mime.into(),
                    expected_kind: kind.into(),
                });
            }
            if kind == "resource"
                && let Some(res) = obj.get("resource").and_then(Value::as_object)
                && let Some(blob) = res.get("blob").and_then(Value::as_str)
            {
                let mime = match res.get("mimeType") {
                    None | Some(Value::Null) => "",
                    Some(Value::String(m)) => m.as_str(),
                    Some(_) => {
                        return Err(MontyException::new(
                            ExcType::TypeError,
                            Some("MCP resource block mimeType must be a string.".into()),
                        ));
                    }
                };
                if let Some(uri) = res.get("uri")
                    && !uri.is_string()
                    && !uri.is_null()
                {
                    return Err(MontyException::new(
                        ExcType::TypeError,
                        Some("MCP resource block uri must be a string.".into()),
                    ));
                }
                return Ok(AttachArgs {
                    mode: 2,
                    payload: blob.into(),
                    declared_mime: mime.into(),
                    expected_kind: "".into(),
                });
            }
        }
    }
    Err(MontyException::new(
        ExcType::TypeError,
        Some(
            "attach expects a file path, a read media descriptor, an opaque task attachment handle, an MCP image/audio/resource(blob) block, or a base64 data URL."
                .into(),
        ),
    ))
}

fn parse_data_url(value: &str) -> Result<Option<(&str, &str)>, MontyException> {
    if !value
        .as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"data:"))
    {
        return Ok(None);
    }
    let Some(rel_comma) = value[5..].find(',') else {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("attach data URL must include ';base64,'.".into()),
        ));
    };
    let comma = 5 + rel_comma;
    if comma < 12 {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("attach data URL must include ';base64,'.".into()),
        ));
    }
    let header = &value[5..comma];
    if header.len() < 7 || !header.as_bytes()[header.len() - 7..].eq_ignore_ascii_case(b";base64") {
        return Err(MontyException::new(
            ExcType::TypeError,
            Some("attach data URL must use ;base64 encoding.".into()),
        ));
    }
    Ok(Some((&header[..header.len() - 7], &value[comma + 1..])))
}

fn convert_async_result(tool: &str, item: AsyncResult, state: &mut TurnState) -> ExtFunctionResult {
    if python_fs::is_fs_tool(tool) {
        return python_fs::convert_fs_async_result(tool, item);
    }
    if !item.ok {
        let code = item.error_code.as_deref().unwrap_or("IO");
        let msg = item
            .error_msg
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("Tool operation failed.");
        let mut full = format!("ToolError[{code}] {tool}: {msg}");
        if let Some(tid) = item.task_id.as_deref().filter(|s| !s.is_empty()) {
            let partial = json!({
                "taskId": tid,
                "logPath": item.log_path.as_deref().unwrap_or(""),
            });
            full.push('\n');
            full.push_str(&partial.to_string());
        }
        return ExtFunctionResult::Error(MontyException::new(ExcType::RuntimeError, Some(full)));
    }
    if tool == "sleep" {
        return ExtFunctionResult::Return(MontyObject::none());
    }
    let Some(envelope_json) = item.envelope_json else {
        return ExtFunctionResult::Return(MontyObject::none());
    };
    let mut envelope: Value = match serde_json::from_str(&envelope_json) {
        Ok(val) => val,
        Err(error) => {
            return ExtFunctionResult::Error(MontyException::new(
                ExcType::RuntimeError,
                Some(format!("Invalid tool result JSON: {error}")),
            ));
        }
    };
    if envelope.get("ok").and_then(Value::as_bool) == Some(true) {
        let mut val = envelope
            .get_mut("value")
            .map(Value::take)
            .unwrap_or(Value::Null);
        state.seal_nested_attachments(&mut val);
        ExtFunctionResult::Return(python_fs::json_to_monty(val))
    } else {
        let code = envelope.get("code").and_then(Value::as_str).unwrap_or("IO");
        let msg = envelope
            .get("error")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("Tool operation failed.");
        let mut full = format!("ToolError[{code}] {tool}: {msg}");
        if let Some(partial) = envelope.get_mut("result")
            && !partial.is_null()
        {
            state.seal_nested_attachments(partial);
            full.push('\n');
            full.push_str(&partial.to_string());
        }
        ExtFunctionResult::Error(MontyException::new(ExcType::RuntimeError, Some(full)))
    }
}

fn format_trailing_value(value: &MontyObject) -> Option<String> {
    let r = value.as_ref();
    if r.type_name() == "NoneType" {
        return None;
    }
    if let Some(s) = r.as_str() {
        return Some(s.to_owned());
    }
    if let Ok(json_val) = monty_to_json(r, 0)
        && let Ok(serialized) = serde_json::to_string(&json_val)
    {
        return Some(serialized);
    }
    Some(value.py_repr())
}

fn monty_to_json(obj: ObjectRef<'_>, depth: usize) -> Result<Value, String> {
    if depth > MAX_JSON_DEPTH {
        return Err("Object nesting exceeds maximum JSON depth.".into());
    }
    match obj.type_name() {
        "NoneType" => Ok(Value::Null),
        "bool" => Ok(Value::Bool(obj.as_bool().unwrap_or(false))),
        "int" => obj
            .as_int()
            .map(Value::from)
            .or_else(|| match monty_types::unstable::node(obj) {
                monty_types::unstable::MontyNode::BigInt(n) => {
                    u64::try_from(n).ok().map(Value::from)
                }
                _ => None,
            })
            .ok_or_else(|| "Integer exceeds 64-bit JSON range.".into()),
        "float" => obj
            .as_float()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "Non-finite float is not JSON-serializable.".into()),
        "str" => Ok(Value::String(obj.as_str().unwrap_or("").to_owned())),
        "list" | "tuple" => {
            let items = obj.items().unwrap_or_default();
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(monty_to_json(item, depth + 1)?);
            }
            Ok(Value::Array(out))
        }
        "dict" => {
            let pairs = obj.pairs().unwrap_or_default();
            let mut out = Map::with_capacity(pairs.len());
            for (k, v) in pairs {
                let Some(key) = k.as_str() else {
                    return Err("JSON object keys must be strings.".into());
                };
                out.insert(key.to_owned(), monty_to_json(v, depth + 1)?);
            }
            Ok(Value::Object(out))
        }
        other => Err(format!("Value of type '{other}' is not JSON-serializable.")),
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::codemode::python_proto::{
        MAX_SUSPENSIONS, MEMORY_LIMIT, read_frame_async, write_frame_async,
    };
    use crate::lease::BytePool;
    use std::collections::VecDeque;
    use std::io::Cursor;

    type TurnResult = Result<(Option<String>, Vec<u8>), (String, bool)>;

    /// In-memory bidirectional pipe between a test host and `run_worker`.
    pub(in crate::codemode) fn run_turn_with_host(
        code: &str,
        snapshot: &[u8],
        turn_nonce: &str,
        mut handler: impl FnMut(WorkerToHost, &[u8]) -> Option<HostToWorker>,
    ) -> (Vec<String>, TurnResult) {
        // Build an in-memory duplex channel using two threads + os pipe or std::io::pipe.
        let (mut host_to_worker_r, mut host_to_worker_w) = std::io::pipe().unwrap();
        let (mut worker_to_host_r, mut worker_to_host_w) = std::io::pipe().unwrap();

        let init = HostToWorker::Init {
            max_memory: MEMORY_LIMIT,
            max_recursion_depth: 500,
            max_suspensions: MAX_SUSPENSIONS,
            max_feed_duration_ms: None,
            turn_nonce: turn_nonce.to_owned(),
            cwd: String::new(),
        };
        let snap = snapshot.to_vec();
        let worker_thread = std::thread::spawn(move || {
            run_worker(&mut host_to_worker_r, &mut worker_to_host_w, false).unwrap();
        });

        write_frame_sync(&mut host_to_worker_w, &init, &snap).unwrap();

        write_frame_sync(
            &mut host_to_worker_w,
            &HostToWorker::Source,
            code.as_bytes(),
        )
        .unwrap();
        let mut prints = Vec::new();
        let mut trailing: Option<String> = None;
        let outcome = loop {
            let (frame, blob) = read_frame_sync::<WorkerToHost>(&mut worker_to_host_r)
                .unwrap()
                .expect("worker closed without terminal frame");
            match frame {
                WorkerToHost::BeginTrailing => trailing = Some(String::new()),
                WorkerToHost::Print { chunk } => match &mut trailing {
                    Some(value) => value.push_str(&chunk),
                    None => prints.push(chunk),
                },
                WorkerToHost::Complete => {
                    if let Some(value) = &mut trailing {
                        assert_eq!(value.pop(), Some('\n'));
                    }
                    break Ok((trailing, blob));
                }
                WorkerToHost::Error {
                    message,
                    is_memory_error,
                } => break Err((message, is_memory_error)),
                other => {
                    if let Some(reply) = handler(other, &blob) {
                        write_frame_sync(&mut host_to_worker_w, &reply, &[]).unwrap();
                    }
                }
            }
        };
        drop(host_to_worker_w);
        worker_thread.join().unwrap();
        (prints, outcome)
    }

    #[test]
    fn streams_multibyte_print_text_and_trailing_value() {
        let (prints, result) = run_turn_with_host(
            "s = '雪\\n' * 22000\nprint(s, end='')\ntext(s)\ns",
            &[],
            "turn",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        let expected = "雪\n".repeat(22000);
        assert!(prints.iter().all(|chunk| chunk.len() <= 64 * 1024));
        assert_eq!(prints.concat(), format!("{expected}{expected}\n"));
        assert_eq!(result.unwrap().0.as_deref(), Some(expected.as_str()));
    }

    #[test]
    fn traceback_frame_fits_the_host_diagnostic_workspace() {
        let mut frame = Vec::new();
        write_error(&mut frame, &"雪".repeat(1400), false).unwrap();
        let Some((WorkerToHost::Error { message, .. }, _)) =
            read_frame_sync(&mut frame.as_slice()).unwrap()
        else {
            panic!("missing error")
        };
        assert!(message.len() <= crate::codemode::bridge::DIAGNOSTIC_RESERVE as usize);
        assert!(message.ends_with("..."));
        assert!(message.trim_end_matches('.').chars().all(|ch| ch == '雪'));
    }

    #[test]
    fn unicode_media_paths_do_not_require_codepoint_boundaries_at_scheme_offsets() {
        assert_eq!(parse_data_url("图片文件.png").unwrap(), None);
        assert!(parse_data_url("data:图片文件,x").is_err());
    }

    #[tokio::test]
    async fn proto_sync_and_async_leased_roundtrip() {
        let pool = BytePool::new(1024 * 1024);
        let msg = HostToWorker::Init {
            max_memory: 1024,
            max_recursion_depth: 100,
            max_suspensions: 100,
            max_feed_duration_ms: Some(5000),
            turn_nonce: "nonce123".into(),
            cwd: "/work".into(),
        };
        let blob = b"snapshot-bytes".to_vec();
        let mut wire = Vec::new();
        write_frame_async(&mut wire, &msg, &blob, &pool)
            .await
            .unwrap();
        assert_eq!(pool.used(), 0);

        let mut cursor = Cursor::new(wire.clone());
        let (sync_msg, sync_blob) = read_frame_sync::<HostToWorker>(&mut cursor)
            .unwrap()
            .unwrap();
        assert_eq!(sync_msg, msg);
        assert_eq!(sync_blob, blob);

        let mut async_cursor = Cursor::new(wire);
        let leased =
            read_frame_async::<HostToWorker>(&mut async_cursor, &pool, &pool, |_, _| false)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(leased.value.0, msg);
        assert_eq!(leased.value.1, blob);
        assert!(pool.used() > 0);
        drop(leased);
        assert_eq!(pool.used(), 0);

        // Exhausted pool fails before allocating.
        let tiny = BytePool::new(4);
        let mut buf = Vec::new();
        let err = write_frame_async(&mut buf, &msg, &blob, &tiny)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
        assert_eq!(tiny.used(), 0);
    }

    #[test]
    fn multi_turn_stateful_repl_dump_and_load_preserves_state_and_rebinds_tools() {
        // Turn 1: define state, closure, dataclass, and call tools.read via kwargs.
        let mut pending = VecDeque::new();
        let (prints1, res1) = run_turn_with_host(
            r#"
from dataclasses import dataclass

@dataclass
class Item:
    name: str
    count: int

r = await tools.read(path="data.txt")
def make_adder(n):
    return lambda x: x + n

add5 = make_adder(5)
item = Item("logs", len(r["text"]))
print("a", end="")
print("b")
{"item": item.name, "count": item.count}
"#,
            &[],
            "turn1",
            |msg, _blob| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    assert_eq!(tool, "read");
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    assert_eq!(args["path"], "data.txt");
                    pending.push_back(AsyncResult {
                        call_id,
                        ok: true,
                        envelope_json: Some(
                            json!({"ok": true, "value": {"text": "hello"}}).to_string(),
                        ),
                        error_code: None,
                        error_msg: None,
                        task_id: None,
                        log_path: None,
                    });
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        let (trailing1, snap1) = res1.unwrap();
        assert_eq!(prints1.concat(), "ab\n");
        let t1: Value = serde_json::from_str(&trailing1.unwrap()).unwrap();
        assert_eq!(t1, json!({"item": "logs", "count": 5}));
        assert!(!snap1.is_empty());

        // Turn 2: reuse variables, closure, dataclass, and tools.exec on restored snapshot;
        // return a non-JSON set to verify repr() fallback.
        let (prints2, res2) = run_turn_with_host(
            r#"
out = await tools.exec({"action": "start", "command": "echo hi"})
text({"sum": add5(item.count), "out": out["output"]})
{1, 2}
"#,
            &snap1,
            "turn2",
            |msg, _blob| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    assert_eq!(tool, "exec");
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    assert_eq!(args["command"], "echo hi");
                    pending.push_back(AsyncResult {
                        call_id,
                        ok: true,
                        envelope_json: Some(
                            json!({"ok": true, "value": {"output": "hi\n"}}).to_string(),
                        ),
                        error_code: None,
                        error_msg: None,
                        task_id: None,
                        log_path: None,
                    });
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        let (trailing2, snap2) = res2.unwrap();
        let line: Value = serde_json::from_str(prints2.concat().trim()).unwrap();
        assert_eq!(line, json!({"sum": 10, "out": "hi\n"}));
        assert!(trailing2.unwrap().contains('1'));
        assert!(!snap2.is_empty());
    }

    #[test]
    fn asyncio_gather_runs_concurrently_and_isolates_tool_errors() {
        let mut started = Vec::new();
        let mut results = Vec::new();
        let (_prints, res) = run_turn_with_host(
            r#"
import asyncio

async def capture(coro):
    try:
        return await coro
    except RuntimeError as e:
        return str(e)

r1, r2, r3 = await asyncio.gather(
    capture(tools.read(path="a")),
    capture(tools.edit(path="b", edits=[])),
    asyncio.sleep(0.05),
)
[r1, r2, r3 is None]
"#,
            &[],
            "gather1",
            |msg, _blob| match msg {
                WorkerToHost::StartCall { call_id, tool, .. } => {
                    started.push(tool.clone());
                    let res = match tool.as_str() {
                        "read" => AsyncResult {
                            call_id,
                            ok: true,
                            envelope_json: Some(
                                json!({"ok": false, "code": "NOT_FOUND", "error": "missing a"})
                                    .to_string(),
                            ),
                            error_code: None,
                            error_msg: None,
                            task_id: None,
                            log_path: None,
                        },
                        "edit" => AsyncResult {
                            call_id,
                            ok: true,
                            envelope_json: Some(
                                json!({
                                    "ok": false,
                                    "code": "EDIT_FAILED",
                                    "error": "no match",
                                    "result": {"path": "b", "failures": [0]}
                                })
                                .to_string(),
                            ),
                            error_code: None,
                            error_msg: None,
                            task_id: None,
                            log_path: None,
                        },
                        "sleep" => AsyncResult {
                            call_id,
                            ok: true,
                            envelope_json: None,
                            error_code: None,
                            error_msg: None,
                            task_id: None,
                            log_path: None,
                        },
                        other => panic!("unexpected tool {other}"),
                    };
                    results.push(res);
                    None
                }
                WorkerToHost::WaitFutures => {
                    let pending_ids =
                        super::super::python_proto::pending_call_ids(_blob).collect::<Vec<_>>();
                    // All three concurrent calls started before WaitFutures!
                    assert_eq!(pending_ids.len(), 3);
                    Some(HostToWorker::FuturesResolved {
                        results: std::mem::take(&mut results),
                    })
                }
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(started, vec!["read", "edit", "sleep"]);
        let (trailing, _) = res.unwrap();
        let val: Value = serde_json::from_str(&trailing.unwrap()).unwrap();
        assert_eq!(val[0], "ToolError[NOT_FOUND] read: missing a");
        assert!(
            val[1]
                .as_str()
                .unwrap()
                .starts_with("ToolError[EDIT_FAILED] edit: no match\n")
        );
        assert!(val[1].as_str().unwrap().contains("\"failures\":[0]"));
        assert_eq!(val[2], true);
    }

    #[test]
    fn sync_time_sleep_emits_start_call_then_wait_futures() {
        let mut events = Vec::new();
        let (_prints, res) = run_turn_with_host(
            "import time\ntime.sleep(0.02)\n42",
            &[],
            "sleep1",
            |msg, _blob| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    events.push(format!("start:{tool}:{args_json}"));
                    let _ = call_id;
                    None
                }
                WorkerToHost::WaitFutures => {
                    let pending_ids =
                        super::super::python_proto::pending_call_ids(_blob).collect::<Vec<_>>();
                    assert_eq!(pending_ids.len(), 1);
                    events.push("wait".into());
                    Some(HostToWorker::FuturesResolved {
                        results: vec![AsyncResult {
                            call_id: pending_ids[0],
                            ok: true,
                            envelope_json: None,
                            error_code: None,
                            error_msg: None,
                            task_id: None,
                            log_path: None,
                        }],
                    })
                }
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(events, vec!["start:sleep:20", "wait"]);
        assert_eq!(res.unwrap().0.as_deref(), Some("42"));
    }

    #[test]
    fn turn_scoped_attachment_handle_works_in_same_turn_and_rejects_in_next_turn() {
        let mut pending = VecDeque::new();
        let mut sync_calls = Vec::new();
        let (_prints, res1) = run_turn_with_host(
            r#"
res = await tools.exec(action="poll", taskId="t1")
att = res["codemode"]["attachments"][0]
assert "__hid" not in att
attached = attach(att)
attached
"#,
            &[],
            "nonce-turn-1",
            |msg, _blob| match msg {
                WorkerToHost::StartCall { call_id, .. } => {
                    pending.push_back(AsyncResult {
                        call_id,
                        ok: true,
                        envelope_json: Some(
                            json!({
                                "ok": true,
                                "value": {
                                    "codemode": {
                                        "attachments": [
                                            {"__hid": 7, "index": 1, "kind": "image", "mimeType": "image/png", "bytes": 12}
                                        ]
                                    }
                                }
                            })
                            .to_string(),
                        ),
                        error_code: None,
                        error_msg: None,
                        task_id: None,
                        log_path: None,
                    });
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                WorkerToHost::Attach { call_id, args } => {
                    assert_eq!(args.mode, 0);
                    assert_eq!(args.payload, "7");
                    sync_calls.push(args);
                    Some(HostToWorker::SyncResult {
                        call_id,
                        ok: true,
                        payload_json: json!({"index": 1, "kind": "image", "mimeType": "image/png", "bytes": 12}).to_string(),
                        error: None,
                    })
                }
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        let (_trailing1, snap1) = res1.unwrap();
        assert_eq!(sync_calls.len(), 1);

        // Turn 2 with a different turn_nonce must reject the saved Turn-1 handle locally.
        let (_prints2, res2) = run_turn_with_host(
            r#"
msg = "unexpected"
try:
    attach(att)
except ValueError as e:
    msg = str(e)
msg
"#,
            &snap1,
            "nonce-turn-2",
            |msg, _| panic!("stale handle should fail before contacting host: {msg:?}"),
        );
        assert_eq!(
            res2.unwrap().0.as_deref(),
            Some("Invalid or expired attachment handle.")
        );
    }

    #[test]
    fn sh_quote_and_join_cover_scalars_and_reject_invalid_inputs() {
        let (_prints, res) = run_turn_with_host(
            r#"
def expect_err(fn, exc_type):
    try:
        fn()
    except exc_type:
        return True
    raise AssertionError(f"expected {exc_type}")

assert sh.quote("") == "''"
assert sh.quote("hello world") == "'hello world'"
assert sh.quote("a'b") == "'a'\\''b'"
assert sh.quote("'a") == "''\\''a'"
assert sh.quote("'") == "''\\'''"
assert sh.quote("$HOME") == "'$HOME'"
assert sh.quote("`id`") == "'`id`'"
assert sh.quote("a\nb") == "'a\nb'"
assert sh.quote(0) == "'0'"
assert sh.quote(-3.5) == "'-3.5'"
assert sh.quote(1.0) == "'1.0'"
assert sh.quote(-0.0) == "'-0.0'"
assert sh.quote(1e20) == "'1e+20'"
assert sh.quote(10**100) == "'" + ("1" + "0" * 100) + "'"

for bad in (True, False, None, float("nan"), float("inf"), float("-inf"), b"hi", ["a"]):
    expect_err(lambda v=bad: sh.quote(v), TypeError)
expect_err(lambda: sh.quote("a\x00b"), ValueError)
expect_err(lambda: sh.quote(), TypeError)
expect_err(lambda: sh.quote("a", "b"), TypeError)
expect_err(lambda: sh.quote(x="a"), TypeError)

assert sh.join([]) == ""
assert sh.join(()) == ""
assert sh.join(["x"]) == "'x'"
assert sh.join(["echo", "a b", 42, -3.5]) == "'echo' 'a b' '42' '-3.5'"
assert sh.join(("a", "b'c")) == "'a' 'b'\\''c'"

for bad in ("abc", b"abc", [["a"]], [True], 123):
    expect_err(lambda v=bad: sh.join(v), TypeError)
expect_err(lambda: sh.join(["a\x00b"]), ValueError)
expect_err(lambda: sh.join(), TypeError)
expect_err(lambda: sh.join([], []), TypeError)
expect_err(lambda: sh.join(xs=[]), TypeError)
"ok"
"#,
            &[],
            "sh-quote-join",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn python_json_bridge_preserves_full_width_integers() {
        for value in [
            json!(i64::MIN),
            json!(i64::MAX),
            json!(i64::MAX as u64 + 2),
            json!(u64::MAX),
        ] {
            let python = python_fs::json_to_monty(value.clone());
            assert_eq!(python.as_ref().type_name(), "int");
            assert_eq!(monty_to_json(python.as_ref(), 0).unwrap(), value);
        }
        for value in [i128::from(i64::MIN) - 1, i128::from(u64::MAX) + 1] {
            assert!(monty_to_json(MontyObject::bigint(value.into()).as_ref(), 0).is_err());
        }
    }

    #[test]
    fn sh_template_formatting_and_error_cases() {
        let (_prints, res) = run_turn_with_host(
            r#"
def expect_err(fn, exc_type):
    try:
        fn()
    except exc_type:
        return True
    raise AssertionError(f"expected {exc_type}")

assert sh("rg {} {}", "a b", "c'd") == "rg 'a b' 'c'\\''d'"
assert sh("cp {1} {0}", "dst", "src") == "cp 'src' 'dst'"
assert sh("cp {0} {0}.bak", "a b") == "cp 'a b' 'a b'.bak"
assert sh("echo {01} {00}", "a", "b") == "echo 'b' 'a'"
assert sh("rg {pat} {dir}", pat="foo bar", dir="/tmp") == "rg 'foo bar' '/tmp'"
assert sh("diff {x} {x}", x="a b") == "diff 'a b' 'a b'"
assert sh("echo {template}", template="x") == "echo 'x'"
assert sh("printf '%s' {}", ["a b", 1]) == "printf '%s' 'a b' '1'"
assert sh("cmd {}", ("x", "y")) == "cmd 'x' 'y'"
assert sh("cmd {}", []) == "cmd "
assert sh("awk '{{print $1}}' {}", "a b") == "awk '{print $1}' 'a b'"

expect_err(lambda: sh(), TypeError)
expect_err(lambda: sh(template="x"), TypeError)
expect_err(lambda: sh(123), TypeError)
expect_err(lambda: sh("{} {0}", "a"), ValueError)
expect_err(lambda: sh("{0} {}", "a"), ValueError)
expect_err(lambda: sh("{} {}", "a"), IndexError)
expect_err(lambda: sh("{1}", "a"), IndexError)
expect_err(lambda: sh("{99999999999999999999999999}", "a"), IndexError)
expect_err(lambda: sh("{missing}"), KeyError)
expect_err(lambda: sh("echo {0} {0}", "a", "b"), ValueError)
expect_err(lambda: sh("echo {}", "a", extra="b"), ValueError)
expect_err(lambda: sh("echo {"), ValueError)
expect_err(lambda: sh("echo }"), ValueError)
expect_err(lambda: sh("echo {{{"), ValueError)
expect_err(lambda: sh("{x:10}", x="a"), ValueError)
expect_err(lambda: sh("{x!r}", x="a"), ValueError)
expect_err(lambda: sh("{:10}", "a"), ValueError)
expect_err(lambda: sh("{a.b}", a="x"), ValueError)
expect_err(lambda: sh("{a[0]}", a="x"), ValueError)
expect_err(lambda: sh("{变量}", **{"变量": "x"}), ValueError)
expect_err(lambda: sh("echo \x00"), ValueError)
expect_err(lambda: sh("echo {}", "a\x00b"), ValueError)
"ok"
"#,
            &[],
            "sh-template",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn sh_object_isolation_and_snapshot_persistence() {
        let (_prints1, res1) = run_turn_with_host(
            r#"
import dataclasses

def expect_attr_err(fn):
    try:
        fn()
    except AttributeError:
        return True
    raise AssertionError("expected AttributeError")

expect_attr_err(lambda: sh.text("hi"))
expect_attr_err(lambda: sh.sleep(10))
expect_attr_err(lambda: sh.attach("x"))
expect_attr_err(lambda: sh.nope())
assert dataclasses.is_dataclass(sh) is False
s = sh
sh = "project-shell"
s("echo {}", "turn1")
"#,
            &[],
            "sh-iso-1",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        let (t1, snap1) = res1.unwrap();
        assert_eq!(t1.as_deref(), Some("echo 'turn1'"));

        let (_prints2, res2) = run_turn_with_host(
            r#"
assert sh == "project-shell"
[s("echo {}", "turn2"), s.quote("a'b"), s.join(["x", 2])]
"#,
            &snap1,
            "sh-iso-2",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        let val: Value = serde_json::from_str(&res2.unwrap().0.unwrap()).unwrap();
        assert_eq!(val, json!(["echo 'turn2'", "'a'\\''b'", "'x' '2'"]));
    }

    #[test]
    fn transitional_shlex_shim_works_across_turns_and_enforces_str_only() {
        let (_prints1, res1) = run_turn_with_host(
            r#"
import shlex
from shlex import quote, join
from shlex import *

def expect_err(fn, exc_type):
    try:
        fn()
    except exc_type:
        return True
    raise AssertionError(f"expected {exc_type}")

words = ["a'b", "b c"]
saved_quote = shlex.quote(words[0])
saved_join = shlex.join(words)
assert quote(words[0]) == saved_quote
assert join(words) == saved_join
assert shlex.join(()) == ""

expect_err(lambda: shlex.quote(123), TypeError)
expect_err(lambda: shlex.join([123]), TypeError)
expect_err(lambda: shlex.join("abc"), TypeError)
expect_err(lambda: shlex.quote("a\x00b"), ValueError)
expect_err(lambda: shlex.join(["a\x00b"]), ValueError)

try:
    from shlex import split
    raise AssertionError("expected ImportError")
except ImportError:
    pass

try:
    import shlex.sub
    raise AssertionError("expected ModuleNotFoundError")
except ModuleNotFoundError:
    pass

try:
    import nonexistent_pkg
    raise AssertionError("expected ModuleNotFoundError")
except ModuleNotFoundError:
    pass

"t1"
"#,
            &[],
            "shlex-1",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        let (t1, snap1) = res1.unwrap();
        assert_eq!(t1.as_deref(), Some("t1"));

        let (_prints2, res2) = run_turn_with_host(
            r#"
assert shlex.quote(words[0]) == quote(words[0]) == saved_quote
assert shlex.join(words) == join(words) == saved_join
"t2"
"#,
            &snap1,
            "shlex-2",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        assert_eq!(res2.unwrap().0.as_deref(), Some("t2"));
    }

    #[test]
    fn yaml_module_parses_and_persists_across_turns() {
        let (_prints1, res1) = run_turn_with_host(
            r#"
import yaml as y
def expect_err(fn, exc_type):
    try:
        fn()
    except exc_type:
        return True
    raise AssertionError(f"expected {exc_type}")

doc = yaml.safe_load("a: true\nb: yes\nc: no\nbase: &b\n  k: 1\nmerged:\n  <<: *b\n  m: 2\n")
assert doc["a"] is True and doc["b"] == "yes" and doc["c"] == "no"
assert doc["merged"] == {"k": 1, "m": 2}
assert y.safe_load("") is None
assert y.safe_load("  # comment\n") is None
docs = y.safe_load_all("x: 1\n---\ny: 2\n")
assert docs == [{"x": 1}, {"y": 2}]
assert y.safe_load_all("  # only comment\n") == []

expect_err(lambda: yaml.safe_load(123), TypeError)
expect_err(lambda: yaml.safe_load_all(None), TypeError)
expect_err(lambda: yaml.safe_load("a: 1", foo=1), TypeError)
expect_err(lambda: yaml.safe_load("a: 1\na: 2\n"), ValueError)
expect_err(lambda: yaml.safe_load("x: .nan\n"), ValueError)
expect_err(lambda: yaml.safe_load("a: 1\n---\nb: 2\n"), ValueError)
bomb = (
    'a: &a ["x","x","x","x","x","x","x","x","x"]\n'
    'b: &b [*a,*a,*a,*a,*a,*a,*a,*a,*a]\n'
    'c: &c [*b,*b,*b,*b,*b,*b,*b,*b,*b]\n'
    'd: &d [*c,*c,*c,*c,*c,*c,*c,*c,*c]\n'
    'e: &e [*d,*d,*d,*d,*d,*d,*d,*d,*d]\n'
)
expect_err(lambda: yaml.safe_load(bomb), ValueError)
"t1"
"#,
            &[],
            "yaml-1",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        let (t1, snap1) = res1.unwrap();
        assert_eq!(t1.as_deref(), Some("t1"));

        let (_prints2, res2) = run_turn_with_host(
            r#"
assert doc["merged"]["m"] == 2
assert y.safe_load("ok: true") == {"ok": True}
assert yaml.safe_load("n: 42") == {"n": 42}
"t2"
"#,
            &snap1,
            "yaml-2",
            |msg, _| panic!("unexpected frame {msg:?}"),
        );
        assert_eq!(res2.unwrap().0.as_deref(), Some("t2"));
    }
}
