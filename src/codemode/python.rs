//! Host-side async Python (Monty) worker driver.

use super::bridge::{
    AttachContext, AttachError, BRIDGE_MEMORY_RESULT_ERROR, BRIDGE_RESULT_ERROR, Host, Output,
    SyncCallError, attach_media,
};
use super::control::{BridgeHandle, InFlightGuard, Outcome, SettledCall, lock};
use super::python_proto::{
    AsyncResult, HostToWorker, MAX_SUSPENSIONS, MEMORY_LIMIT, WorkerToHost, encode_frame_leased,
    frame_envelope, pending_call_ids, read_frame_async,
};
use super::python_worker::WORKER_FLAG;
use crate::env::LaunchContext;
use crate::id;
use crate::lease::{BytePool, Owned, Owner};
use crate::tasks::state::Task;
use crate::tasks::{MAX_SNAPSHOT_BYTES, ReplTurnGuard, Tasks};
use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::Stdio;
use std::rc::Rc;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

struct BufferedResult {
    host_id: Option<u64>,
    result: AsyncResult,
    _owner: Owner,
}

type AttachTask = JoinHandle<Owned<Result<String, AttachError>>>;

type ReadFuture = Pin<
    Box<
        dyn Future<
            Output = (
                ChildStdout,
                io::Result<Option<Owned<(WorkerToHost, Vec<u8>)>>>,
            ),
        >,
    >,
>;
type WriteFuture = Pin<Box<dyn Future<Output = (ChildStdin, io::Result<()>)>>>;

enum WriteState {
    Idle(ChildStdin),
    Writing(WriteFuture),
    Closed,
}

async fn read_next_frame(
    mut stdout: ChildStdout,
    launch: Arc<LaunchContext>,
) -> (
    ChildStdout,
    io::Result<Option<Owned<(WorkerToHost, Vec<u8>)>>>,
) {
    let result = read_frame_async(
        &mut stdout,
        launch.memory(),
        launch.control_memory(),
        WorkerToHost::is_control,
    )
    .await;
    (stdout, result)
}

async fn write_one_frame(
    mut stdin: ChildStdin,
    frame: Owned<Vec<u8>>,
) -> (ChildStdin, io::Result<()>) {
    let result = async {
        stdin.write_all(&frame.value).await?;
        stdin.flush().await
    }
    .await;
    drop(frame);
    (stdin, result)
}

fn resolve_worker_path() -> Result<PathBuf, String> {
    #[cfg(test)]
    if let Ok(exe) = std::env::current_exe() {
        let bin_name = if cfg!(windows) {
            "fastexec.exe"
        } else {
            "fastexec"
        };
        if let Some(bin) = exe
            .ancestors()
            .skip(1)
            .take(5)
            .map(|dir| dir.join(bin_name))
            .find(|bin| bin.is_file())
        {
            return Ok(bin);
        }
    }
    crate::platform::runtime::image_path()
        .map_err(|error| format!("Cannot locate fastexec worker binary: {error}"))
}

fn completed_snapshot(
    status: io::Result<std::process::ExitStatus>,
    snapshot: Owned<Vec<u8>>,
) -> Result<Owned<Vec<u8>>, String> {
    match status {
        Ok(status) if status.success() => Ok(snapshot),
        Ok(status) if status.code() == Some(monty_types::OOM_EXIT_CODE) => {
            Err("MemoryError: Python script exceeded the 256 MiB memory limit.".into())
        }
        Ok(status) => Err(format!("The Python worker exited unexpectedly ({status}).")),
        Err(error) => Err(format!("Cannot wait for Python worker: {error}")),
    }
}

async fn kill_and_reap(child: &mut Child) {
    let _ = child.start_kill();
    let _ = child.wait().await;
}

fn close_pipes(
    write_state: &mut WriteState,
    write_queue: &mut VecDeque<Owned<Vec<u8>>>,
    read_fut: &mut Option<ReadFuture>,
) {
    *write_state = WriteState::Closed;
    write_queue.clear();
    let _ = read_fut.take();
}

fn outcome_to_buffered(worker_call_id: u64, host_id: u64, outcome: Outcome) -> BufferedResult {
    match outcome {
        Outcome::Value(owned) => {
            let Owned { value, owner } = owned;
            BufferedResult {
                host_id: Some(host_id),
                result: AsyncResult {
                    call_id: worker_call_id,
                    ok: true,
                    envelope_json: Some(value),
                    error_code: None,
                    error_msg: None,
                    task_id: None,
                    log_path: None,
                },
                _owner: owner,
            }
        }
        Outcome::Error(msg) => BufferedResult {
            host_id: Some(host_id),
            result: AsyncResult {
                call_id: worker_call_id,
                ok: false,
                envelope_json: None,
                error_code: Some("IO".into()),
                error_msg: Some(msg.into_owned()),
                task_id: None,
                log_path: None,
            },
            _owner: Owner::default(),
        },
        Outcome::Cancelled(msg) => BufferedResult {
            host_id: Some(host_id),
            result: AsyncResult {
                call_id: worker_call_id,
                ok: false,
                envelope_json: None,
                error_code: Some("CANCELLED".into()),
                error_msg: Some(msg.into_owned()),
                task_id: None,
                log_path: None,
            },
            _owner: Owner::default(),
        },
        Outcome::Limit => BufferedResult {
            host_id: Some(host_id),
            result: AsyncResult {
                call_id: worker_call_id,
                ok: false,
                envelope_json: None,
                error_code: Some("LIMIT".into()),
                error_msg: Some(BRIDGE_RESULT_ERROR.into()),
                task_id: None,
                log_path: None,
            },
            _owner: Owner::default(),
        },
        Outcome::Memory(meta) => {
            let (task_id, log_path) = match meta {
                Some((tid, lpath)) => (Some(tid), Some(lpath)),
                None => (None, None),
            };
            BufferedResult {
                host_id: Some(host_id),
                result: AsyncResult {
                    call_id: worker_call_id,
                    ok: false,
                    envelope_json: None,
                    error_code: Some("OVERLOAD".into()),
                    error_msg: Some(BRIDGE_MEMORY_RESULT_ERROR.into()),
                    task_id,
                    log_path,
                },
                _owner: Owner::default(),
            }
        }
    }
}

fn sync_call_error_to_buffered(worker_call_id: u64, err: Owned<SyncCallError>) -> BufferedResult {
    let (code, msg) = match err.value {
        SyncCallError::Type(msg) | SyncCallError::Validation(msg) => ("VALIDATION", msg),
        SyncCallError::Limit(msg) => ("LIMIT", msg),
        SyncCallError::Overload(msg) => ("OVERLOAD", msg),
    };
    BufferedResult {
        host_id: None,
        result: AsyncResult {
            call_id: worker_call_id,
            ok: false,
            envelope_json: None,
            error_code: Some(code.into()),
            error_msg: Some(msg),
            task_id: None,
            log_path: None,
        },
        _owner: err.owner,
    }
}

fn kick_writer(write_state: &mut WriteState, write_queue: &mut VecDeque<Owned<Vec<u8>>>) {
    if matches!(write_state, WriteState::Idle(_))
        && let Some(frame) = write_queue.pop_front()
    {
        let WriteState::Idle(stdin) = std::mem::replace(write_state, WriteState::Closed) else {
            unreachable!();
        };
        *write_state = WriteState::Writing(Box::pin(write_one_frame(stdin, frame)));
    }
}

fn enqueue_frame(
    header: &HostToWorker,
    blob: &[u8],
    memory: &Arc<BytePool>,
    write_state: &mut WriteState,
    write_queue: &mut VecDeque<Owned<Vec<u8>>>,
) -> Result<(), String> {
    let wire = encode_frame_leased(header, blob, memory).map_err(|error| error.to_string())?;
    write_queue.push_back(wire);
    kick_writer(write_state, write_queue);
    Ok(())
}

enum Ready {
    Batch(Owned<Vec<u8>>, Vec<u64>),
    Single(u64),
}

// Borrow the results so a failed batch reservation leaves every individual lease intact.
fn ready_results(
    pending: &[u8],
    buffered: &HashMap<u64, BufferedResult>,
    memory: &Arc<BytePool>,
) -> Option<Ready> {
    #[derive(serde::Serialize)]
    #[serde(tag = "type", rename = "futuresResolved")]
    struct Batch<'a> {
        results: Vec<&'a AsyncResult>,
    }

    let mut batch = Batch {
        results: Vec::new(),
    };
    let mut room = if buffered.len() >= 2 {
        memory
            .available()
            .saturating_sub(8)
            .min(super::python_proto::MAX_BLOB_BYTES)
            .saturating_sub(crate::lease::json_len(&batch).unwrap_or(usize::MAX))
    } else {
        0
    };
    let mut ids = Vec::new();
    let mut first = None;
    let mut prepaid = None;
    for id in pending_call_ids(pending) {
        let Some(entry) = buffered.get(&id) else {
            continue;
        };
        let result = &entry.result;
        first.get_or_insert(id);
        let body = result.envelope_json.as_ref().map_or(0, String::len);
        if body > 0 {
            prepaid.get_or_insert(id);
        }
        if buffered.len() == 1 {
            break;
        }
        if room > 0 && body <= room {
            let size = crate::lease::json_len(result)
                .unwrap_or(usize::MAX)
                .saturating_add(usize::from(!ids.is_empty()));
            if size <= room {
                room -= size;
                batch.results.push(result);
                ids.push(id);
                continue;
            }
        }
        room = 0;
        if prepaid.is_some() {
            break;
        }
    }
    if ids.len() >= 2
        && let Ok(wire) = encode_frame_leased(&batch, &[], memory)
    {
        return Some(Ready::Batch(wire, ids));
    }
    // Deliver an admitted read before a sleep acknowledgement that still needs memory.
    prepaid.or(first).map(Ready::Single)
}

fn try_flush_waiting(
    waiting_for: &mut Option<Owned<Vec<u8>>>,
    buffered_results: &mut HashMap<u64, BufferedResult>,
    script: &BridgeHandle,
    launch: &LaunchContext,
    write_state: &mut WriteState,
    write_queue: &mut VecDeque<Owned<Vec<u8>>>,
) -> Result<(), String> {
    let Some(pending_ids) = waiting_for.as_ref() else {
        return Ok(());
    };
    let mut entry = match ready_results(&pending_ids.value, buffered_results, launch.memory()) {
        None => return Ok(()),
        Some(Ready::Batch(wire, ids)) => {
            *waiting_for = None;
            write_queue.push_back(wire);
            kick_writer(write_state, write_queue);
            let mut report = lock(&script.0.report);
            for id in ids {
                if let Some(host_id) = buffered_results.remove(&id).and_then(|entry| entry.host_id)
                {
                    report.remove(host_id);
                }
            }
            return Ok(());
        }
        Some(Ready::Single(id)) => buffered_results.remove(&id).expect("ready result"),
    };
    if let Some(id) = entry.host_id {
        lock(&script.0.report).remove(id);
    }
    let wire = if let Some(text) = entry
        .result
        .envelope_json
        .take()
        .filter(|text| !text.is_empty())
    {
        Owned::new(frame_envelope(entry.result.call_id, text), entry._owner)
    } else {
        let error = !entry.result.ok;
        let frame = HostToWorker::FuturesResolved {
            results: vec![entry.result],
        };
        match encode_frame_leased(&frame, &[], launch.memory()) {
            Ok(wire) => wire,
            Err(err)
                if error
                    && err.kind() == io::ErrorKind::OutOfMemory
                    && crate::lease::json_len(&frame)
                        .is_ok_and(|len| len <= crate::lease::SHORT_INPUT) =>
            {
                encode_frame_leased(&frame, &[], launch.control_memory())
                    .map_err(|err| err.to_string())?
            }
            Err(err) => return Err(err.to_string()),
        }
    };
    *waiting_for = None;
    write_queue.push_back(wire);
    kick_writer(write_state, write_queue);
    Ok(())
}

fn drain_settled_into_report(
    buffered_results: &mut HashMap<u64, BufferedResult>,
    async_settled_rx: &mut mpsc::UnboundedReceiver<SettledCall>,
    script: &BridgeHandle,
) {
    let mut report = lock(&script.0.report);
    for (_, entry) in buffered_results.drain() {
        if let Some(hid) = entry.host_id
            && entry.result.error_code.as_deref() != Some("CANCELLED")
        {
            report.remove(hid);
        }
    }
    while let Ok(settled) = async_settled_rx.try_recv() {
        if !matches!(settled.outcome, Outcome::Cancelled(_)) {
            report.remove(settled.id);
        }
    }
}

pub(super) fn run_vm(
    code: &str,
    script: &BridgeHandle,
    host: Rc<RefCell<Host>>,
    output: Rc<RefCell<Output>>,
    (task, tasks): (&Arc<Task>, &Arc<Tasks>),
    repl_guard: Option<&ReplTurnGuard>,
    #[cfg(test)] vm_memory_limit: Option<usize>,
) -> Result<Option<Owned<Vec<u8>>>, String> {
    let (async_settled_tx, mut async_settled_rx) = mpsc::unbounded_channel();
    script.set_async_settled_tx(Some(async_settled_tx));

    let launch = Arc::clone(&host.borrow().launch);
    let memory = Arc::clone(launch.memory());
    let runtime = host.borrow().runtime.clone();

    let prior_snapshot: Option<Owned<Vec<u8>>> = match repl_guard {
        Some(guard) if guard.had_prior_snapshot() => tasks
            .load_repl_snapshot(guard, &memory)
            .map_err(|error| error.to_string())?,
        _ => None,
    };
    if let Some(snap) = &prior_snapshot
        && snap.value.len() > MAX_SNAPSHOT_BYTES
    {
        return Err("Python session snapshot exceeds the 64 MiB limit.".into());
    }

    let turn_nonce = id::random_chars(16)
        .map_err(|error| format!("Cannot generate Python turn nonce: {error}"))?;
    #[cfg(test)]
    let max_memory = vm_memory_limit.unwrap_or(MEMORY_LIMIT);
    #[cfg(not(test))]
    let max_memory = MEMORY_LIMIT;

    let init_frame = HostToWorker::Init {
        max_memory,
        max_recursion_depth: monty_types::DEFAULT_MAX_RECURSION_DEPTH,
        max_suspensions: MAX_SUSPENSIONS,
        max_feed_duration_ms: None,
        turn_nonce,
        cwd: crate::files::path::display_path(&launch.cwd),
    };
    let prior_bytes: &[u8] = prior_snapshot
        .as_ref()
        .map_or(&[], |snap| snap.value.as_slice());
    let init_wire = encode_frame_leased(&init_frame, prior_bytes, &memory)
        .map_err(|error| error.to_string())?;
    drop(prior_snapshot);
    let source_wire = encode_frame_leased(&HostToWorker::Source, code.as_bytes(), &memory)
        .map_err(|error| error.to_string())?;

    let worker_path = resolve_worker_path()?;

    runtime.block_on(async move {
        let spawn_worker = |breakaway: bool| -> Result<tokio::process::Child, String> {
            let mut cmd = Command::new(&worker_path);
            cmd.arg(WORKER_FLAG)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .env_clear()
                .kill_on_drop(true);
            #[cfg(unix)]
            cmd.arg(std::process::id().to_string());
            #[cfg(windows)]
            {
                use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
                #[cfg(feature = "legacy-windows")]
                let flags = if breakaway {
                    CREATE_NO_WINDOW
                        | windows_sys::Win32::System::Threading::CREATE_BREAKAWAY_FROM_JOB
                } else {
                    CREATE_NO_WINDOW
                };
                #[cfg(not(feature = "legacy-windows"))]
                let flags = {
                    let _ = breakaway;
                    CREATE_NO_WINDOW
                };
                cmd.creation_flags(flags);
            }
            #[cfg(not(windows))]
            let _ = breakaway;
            #[cfg(target_os = "macos")]
            let _spawn_guard = crate::platform::macos_spawn_guard();
            cmd.spawn()
                .map_err(|error| format!("Cannot spawn Python worker: {error}"))
        };
        let mut child = spawn_worker(false)?;
        #[cfg(windows)]
        let _job = {
            let adopted = child
                .raw_handle()
                .ok_or_else(|| io::Error::other("worker exited before Job assignment"))
                .and_then(crate::platform::process::Tree::adopt);
            match adopted {
                Ok(job) => job,
                #[cfg(feature = "legacy-windows")]
                Err(error)
                    if error.raw_os_error()
                        == Some(windows_sys::Win32::Foundation::ERROR_ACCESS_DENIED as i32)
                        && crate::platform::runtime::in_job().unwrap_or(false) =>
                {
                    let fallback = |child: &tokio::process::Child| {
                        child
                            .raw_handle()
                            .ok_or_else(|| {
                                io::Error::other("worker exited before Job assignment")
                            })
                            .and_then(crate::platform::process::Tree::adopt_pid_fallback)
                    };
                    if let Ok(mut breakaway_child) = spawn_worker(true) {
                        let breakaway_adopted = breakaway_child
                            .raw_handle()
                            .ok_or_else(|| {
                                io::Error::other("worker exited before Job assignment")
                            })
                            .and_then(crate::platform::process::Tree::adopt);
                        match breakaway_adopted {
                            Ok(job) => {
                                kill_and_reap(&mut child).await;
                                child = breakaway_child;
                                job
                            }
                            Err(_) => {
                                kill_and_reap(&mut breakaway_child).await;
                                match fallback(&child) {
                                    Ok(job) => job,
                                    Err(err) => {
                                        kill_and_reap(&mut child).await;
                                        return Err(format!(
                                            "Cannot supervise Python worker: {err}"
                                        ));
                                    }
                                }
                            }
                        }
                    } else {
                        match fallback(&child) {
                            Ok(job) => job,
                            Err(err) => {
                                kill_and_reap(&mut child).await;
                                return Err(format!("Cannot supervise Python worker: {err}"));
                            }
                        }
                    }
                }
                Err(error) => {
                    kill_and_reap(&mut child).await;
                    return Err(format!("Cannot supervise Python worker: {error}"));
                }
            }
        };

        let child_stdin = child
            .stdin
            .take()
            .ok_or_else(|| "Python worker stdin pipe unavailable.".to_owned())?;
        let child_stdout = child
            .stdout
            .take()
            .ok_or_else(|| "Python worker stdout pipe unavailable.".to_owned())?;

        let mut write_queue: VecDeque<Owned<Vec<u8>>> = VecDeque::new();
        let mut write_state = WriteState::Idle(child_stdin);
        write_queue.push_back(init_wire);
        write_queue.push_back(source_wire);
        kick_writer(&mut write_state, &mut write_queue);

        let mut read_fut: Option<ReadFuture> =
            Some(Box::pin(read_next_frame(child_stdout, Arc::clone(&launch))));
        let mut in_flight_attach: Option<(u64, AttachTask)> = None;

        let mut worker_to_host: HashMap<u64, u64> = HashMap::new();
        let mut host_to_worker: HashMap<u64, u64> = HashMap::new();
        let mut buffered_results: HashMap<u64, BufferedResult> = HashMap::new();
        let mut waiting_for: Option<Owned<Vec<u8>>> = None;

        let cancel = script.control().cancel_token();

        let outcome: Result<Option<Owned<Vec<u8>>>, String> = loop {
            let has_writer = matches!(write_state, WriteState::Writing(_));
            let has_attach = in_flight_attach.is_some();

            tokio::select! {
                biased;

                _ = cancel.cancelled() => {
                    close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                    kill_and_reap(&mut child).await;
                    break Ok(None);
                }

                (stdout, frame_res) = async {
                    read_fut.as_mut().expect("read_fut active").await
                }, if read_fut.is_some() => {
                    match frame_res {
                        Ok(Some(leased)) => {
                            let Owned { value: (msg, blob), owner } = leased;
                            match msg {
                                WorkerToHost::Print { .. } | WorkerToHost::BeginTrailing => {
                                    let write_res = {
                                        let mut out = output.borrow_mut();
                                        match msg {
                                        WorkerToHost::Print { chunk } => out.write_raw(&chunk),
                                        _ if out.written > 0 && !out.ends_with_newline => out.write_raw("\n"),
                                        _ => Ok(()),
                                        }
                                    };
                                    if let Err(err) = write_res {
                                        close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                        drop(stdout);
                                        kill_and_reap(&mut child).await;
                                        break Err(err);
                                    }
                                    read_fut = Some(Box::pin(read_next_frame(stdout, Arc::clone(&launch))));
                                }
                                WorkerToHost::StartCall { call_id, tool, args_json, cwd } => {
                                    let call_res = host.borrow_mut().call_with_cwd(&tool, &args_json, cwd.as_deref());
                                    match call_res {
                                        Ok(host_id) => {
                                            worker_to_host.insert(call_id, host_id);
                                            host_to_worker.insert(host_id, call_id);
                                        }
                                        Err(owned_err) => {
                                            buffered_results.insert(
                                                call_id,
                                                sync_call_error_to_buffered(call_id, owned_err),
                                            );
                                            if let Err(send_err) = try_flush_waiting(
                                                &mut waiting_for,
                                                &mut buffered_results,
                                                script,
                                                &launch,
                                                &mut write_state,
                                                &mut write_queue,
                                            ) {
                                                close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                                drop(stdout);
                                                kill_and_reap(&mut child).await;
                                                break Err(send_err);
                                            }
                                        }
                                    }
                                    read_fut = Some(Box::pin(read_next_frame(stdout, Arc::clone(&launch))));
                                }
                                WorkerToHost::Attach { call_id, args } => {
                                    let args = Owned::new(args, owner);
                                    let attach_launch = Arc::clone(&launch);
                                    let script = script.clone();
                                    let task = Arc::clone(task);
                                    let tasks = Arc::clone(tasks);
                                    let guard = InFlightGuard::enter(script.clone());
                                    let handle = tokio::task::spawn_blocking(move || {
                                        let _guard = guard;
                                        let ctx = AttachContext { launch: &attach_launch, control: &script, task: &task, tasks: &tasks };
                                        args.map(|args| attach_media(&ctx, args.mode, &args.payload, &args.declared_mime, &args.expected_kind))
                                    });
                                    in_flight_attach = Some((call_id, handle));
                                    read_fut = Some(Box::pin(read_next_frame(stdout, Arc::clone(&launch))));
                                }
                                WorkerToHost::WaitFutures => {
                                    let any_known = blob.len().is_multiple_of(4) && pending_call_ids(&blob).any(|id| {
                                        worker_to_host.contains_key(&id)
                                            || buffered_results.contains_key(&id)
                                    });
                                    if !any_known {
                                        close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                        drop(stdout);
                                        kill_and_reap(&mut child).await;
                                        break Err("Cannot await a pending tool task from a previous turn or unknown call.".into());
                                    }
                                    waiting_for = Some(Owned::new(blob, owner));
                                    if let Err(err) = try_flush_waiting(
                                        &mut waiting_for,
                                        &mut buffered_results,
                                        script,
                                        &launch,
                                        &mut write_state,
                                        &mut write_queue,
                                    ) {
                                        close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                        drop(stdout);
                                        kill_and_reap(&mut child).await;
                                        break Err(err);
                                    }
                                    read_fut = Some(Box::pin(read_next_frame(stdout, Arc::clone(&launch))));
                                }
                                WorkerToHost::Complete => {
                                    close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                    drop(stdout);
                                    if blob.len() > MAX_SNAPSHOT_BYTES {
                                        kill_and_reap(&mut child).await;
                                        break Err("Python session snapshot exceeds the 64 MiB limit.".into());
                                    }
                                    break completed_snapshot(child.wait().await, Owned::new(blob, owner)).map(Some);
                                }
                                WorkerToHost::Error { message, .. } => {
                                    close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                                    drop(stdout);
                                    let _ = child.wait().await;
                                    break Err(message);
                                }
                            }
                        }
                        Ok(None) => {
                            close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                            drop(stdout);
                            let status = child.wait().await.ok();
                            if status.and_then(|s| s.code()) == Some(monty_types::OOM_EXIT_CODE) {
                                break Err("MemoryError: Python script exceeded the 256 MiB memory limit.".into());
                            }
                            if script.control().is_stopped() {
                                break Ok(None);
                            }
                            break Err("The Python worker exited unexpectedly.".into());
                        }
                        Err(io_err) => {
                            close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                            drop(stdout);
                            if matches!(io_err.kind(), io::ErrorKind::OutOfMemory | io::ErrorKind::InvalidData) {
                                kill_and_reap(&mut child).await;
                                break Err(io_err.to_string());
                            }
                            let status = child.wait().await.ok();
                            if status.and_then(|s| s.code()) == Some(monty_types::OOM_EXIT_CODE) {
                                break Err("MemoryError: Python script exceeded the 256 MiB memory limit.".into());
                            }
                            if script.control().is_stopped() {
                                break Ok(None);
                            }
                            break Err("The Python worker exited unexpectedly.".into());
                        }
                    }
                }

                maybe_settled = async_settled_rx.recv() => {
                    let Some(SettledCall { id: host_id, outcome }) = maybe_settled else {
                        close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                        kill_and_reap(&mut child).await;
                        break Ok(None);
                    };
                    if let Some(worker_call_id) = host_to_worker.remove(&host_id) {
                        worker_to_host.remove(&worker_call_id);
                        buffered_results.insert(
                            worker_call_id,
                            outcome_to_buffered(worker_call_id, host_id, outcome),
                        );
                        if let Err(err) = try_flush_waiting(
                            &mut waiting_for,
                            &mut buffered_results,
                            script,
                            &launch,
                            &mut write_state,
                            &mut write_queue,
                        ) {
                            close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                            kill_and_reap(&mut child).await;
                            break Err(err);
                        }
                    } else if !matches!(outcome, Outcome::Cancelled(_)) {
                        lock(&script.0.report).remove(host_id);
                    }
                }

                (stdin, write_res) = async {
                    match &mut write_state {
                        WriteState::Writing(fut) => fut.await,
                        _ => unreachable!(),
                    }
                }, if has_writer => {
                    match write_res {
                        Ok(()) => {
                            write_state = WriteState::Idle(stdin);
                            kick_writer(&mut write_state, &mut write_queue);
                        }
                        Err(_) => {
                            // Keep reading stdout so a pending Error frame or OOM exit code is classified cleanly.
                            write_state = WriteState::Closed;
                            write_queue.clear();
                            drop(stdin);
                        }
                    }
                }

                join_res = async {
                    let (_, handle) = in_flight_attach.as_mut().expect("attach active");
                    handle.await
                }, if has_attach => {
                    let (call_id, _) = in_flight_attach.take().expect("attach active");
                    let (value, _owner) = match join_res {
                        Ok(owned) => (Ok(owned.value), owned.owner),
                        Err(err) => (Err(err), Owner::default()),
                    };
                    let reply = match value {
                        Ok(Ok(payload_json)) => Some(HostToWorker::SyncResult {
                            call_id,
                            ok: true,
                            payload_json,
                            error: None,
                        }),
                        Ok(Err(AttachError::Type(msg) | AttachError::Range(msg))) => {
                            Some(HostToWorker::SyncResult {
                                call_id,
                                ok: false,
                                payload_json: String::new(),
                                error: Some(msg),
                            })
                        }
                        Ok(Err(AttachError::Ending)) => None,
                        Err(join_err) => Some(HostToWorker::SyncResult {
                            call_id,
                            ok: false,
                            payload_json: String::new(),
                            error: Some(format!("Attachment task failed: {join_err}")),
                        }),
                    };
                    if let Some(reply) = reply
                        && let Err(err) = enqueue_frame(&reply, &[], &memory, &mut write_state, &mut write_queue)
                    {
                        close_pipes(&mut write_state, &mut write_queue, &mut read_fut);
                        kill_and_reap(&mut child).await;
                        break Err(err);
                    }
                }
            }
        };

        script.set_async_settled_tx(None);
        drain_settled_into_report(&mut buffered_results, &mut async_settled_rx, script);
        outcome
    })
}

#[cfg(test)]
#[test]
fn full_main_pool_delivers_the_read_before_a_sleep_and_retires_both() {
    use super::python_proto::{ENVELOPE_PREFIX, read_frame_sync};

    let payload = r#"{"ok":true,"value":"sample"}"#;
    let capacity = payload.len() + ENVELOPE_PREFIX;
    let launch = LaunchContext::new(PathBuf::new(), Vec::new())
        .with_memory(BytePool::new(capacity))
        .with_control_memory(BytePool::new(1024));
    let (_control, script, worker) = super::prepare_worker().unwrap();
    drop(worker);
    let info = crate::tasks::script::CallInfo {
        tool: "sleep".into(),
        action: None,
        task_id: None,
    };
    lock(&script.0.report)
        .admit(3, info, 0, Default::default())
        .unwrap();
    let sleep = Outcome::Value(Owned::new(String::new(), Owner::default()));
    let mut entries = HashMap::from([(1, outcome_to_buffered(1, 3, sleep))]);
    let mut body = String::with_capacity(capacity);
    body.push_str(payload);
    let lease = launch.memory().try_acquire(capacity).unwrap();
    let read = Outcome::Value(Owned::new(body, Owner::new(lease)));
    script.test_pending_result(4, payload.len(), capacity);
    entries.insert(2, outcome_to_buffered(2, 4, read));
    let ids = [1u32, 2].into_iter().flat_map(u32::to_be_bytes).collect();
    let mut waiting = Some(Owned::new(ids, Owner::default()));
    let mut queue = VecDeque::new();
    try_flush_waiting(
        &mut waiting,
        &mut entries,
        &script,
        &launch,
        &mut WriteState::Closed,
        &mut queue,
    )
    .unwrap();
    let wire = queue.pop_front().unwrap();
    let (header, bytes) = read_frame_sync::<HostToWorker>(&mut wire.value.as_slice())
        .unwrap()
        .unwrap();
    assert_eq!(header, HostToWorker::ResolvedEnvelope { call_id: 2 });
    assert_eq!(bytes, payload.as_bytes());
    assert_eq!(launch.memory().available(), 0);
    assert_eq!(launch.control_memory().used(), 0);
    assert!(entries.contains_key(&1));
    assert_eq!(lock(&script.0.report).pending.len(), 1);
    let mut waiting = Some(Owned::new(1u32.to_be_bytes().to_vec(), Owner::default()));
    let result = try_flush_waiting(
        &mut waiting,
        &mut entries,
        &script,
        &launch,
        &mut WriteState::Closed,
        &mut queue,
    );
    assert!(result.is_err());
    drop(wire);
    assert_eq!(launch.memory().used(), 0);
    assert!(queue.is_empty());
    assert!(entries.is_empty());
    assert!(lock(&script.0.report).pending.is_empty());
}

#[cfg(test)]
#[test]
fn ready_results_batch_when_admitted_and_retain_owners_on_refusal() {
    use super::python_proto::read_frame_sync;

    let main = BytePool::new(4096);
    let mut entries = HashMap::new();
    for id in 1u32..=32 {
        let body = if id % 2 == 0 {
            String::new()
        } else {
            r#"{"ok":true,"value":"sample"}"#.into()
        };
        let owner = Owner::new(main.try_acquire(body.len()).unwrap());
        let result = Outcome::Value(Owned::new(body, owner));
        entries.insert(
            u64::from(id),
            outcome_to_buffered(u64::from(id), u64::from(id), result),
        );
    }
    let ids: Vec<u8> = (1u32..=32).rev().flat_map(u32::to_be_bytes).collect();
    let busy = main.try_acquire(main.available()).unwrap();
    assert!(matches!(
        ready_results(&ids, &entries, &main),
        Some(Ready::Single(31))
    ));
    drop(busy);
    let Some(Ready::Batch(wire, selected)) = ready_results(&ids, &entries, &main) else {
        panic!("expected a batch");
    };
    let (HostToWorker::FuturesResolved { results }, _) =
        read_frame_sync::<HostToWorker>(&mut wire.value.as_slice())
            .unwrap()
            .unwrap()
    else {
        panic!("expected batched results");
    };
    assert!(selected.len() >= 2);
    assert_eq!(selected[0], 32);
    assert_eq!(selected.len(), results.len());
    for (id, result) in selected.iter().zip(results) {
        assert_eq!(result, entries[id].result);
    }
    drop(entries);
    drop(wire);
    assert_eq!(main.used(), 0);
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn a_complete_frame_from_a_failed_worker_cannot_commit() {
        let pool = BytePool::new(8);
        let snapshot = Owned::new(vec![1; 8], Owner::new(pool.try_acquire(8).unwrap()));
        let status = std::process::ExitStatus::from_raw(1 << 8);
        assert!(completed_snapshot(Ok(status), snapshot).is_err());
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn worker_reports_parent_mismatch_before_running_guest_code() {
        let result = std::process::Command::new(resolve_worker_path().unwrap())
            .args([WORKER_FLAG, "2147483647"])
            .output()
            .unwrap();
        assert!(!result.status.success());
        let (frame, _) = super::super::python_proto::read_frame_sync::<WorkerToHost>(
            &mut result.stdout.as_slice(),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(frame, WorkerToHost::Error { .. }));
    }
}
