//! Asynchronous host bridge, 256 MiB pending-call budget, permits, and script output writer.

use super::control::{BridgeHandle, InFlightGuard, Outcome, ProgramDelivery, SettledCall, lock};
use super::encode::{self, ProgramOutcome};
use crate::env::LaunchContext;
use crate::files;
use crate::media::{self, CompressFailure, MediaKind};
use crate::service::schema::{self as service_schema, Action, ExecPolicy};
use crate::service::{Consumer, ExecContext, Service};
use crate::tasks::script::{CallInfo, QueuedStartGuard};
use crate::tasks::session::Session;
use crate::tasks::state::Task;
use crate::tasks::{TASK_LOG_LIMIT, Tasks};
use base64::Engine;
use serde_json::json;
use std::io::{PipeWriter, Write};
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::sync::Semaphore;

pub(super) const SLEEP_CHUNK_MS: u64 = 1_u64 << 40;
pub(super) const DIAGNOSTIC_RESERVE: u64 = 4096;
// One bounded description and pending-call text coexist until diagnostics finish writing.
pub(super) const DIAGNOSTIC_WORKSPACE: usize = 3 * DIAGNOSTIC_RESERVE as usize;
pub(super) const BRIDGE_RESULT_ERROR: &str = "The tool call completed, but its result does not fit in the 256 MiB pending bridge budget; the operation was not undone. Do not retry start or resend input; find started task handles in the outer codemode report.";
pub(super) const BRIDGE_MEMORY_RESULT_ERROR: &str = "The tool call completed, but its result does not fit in the process active memory budget; the operation was not undone. Do not retry start or resend input; use exec list to locate a started task.";
pub(super) const START_PERMITS: usize = 8;
pub(super) const IO_PERMITS: usize = 8;
pub(super) const MAX_STARTS: usize = 4096;
pub(super) const STARTS_ERROR: &str = "A script may accept at most 4096 exec start calls.";

pub(super) enum SyncCallError {
    Type(String),
    Validation(String),
    Limit(String),
    Overload(String),
}

pub(super) enum AttachError {
    Type(String),
    Range(String),
    Ending,
}

pub(super) fn push_diagnostic(text: &mut String, part: &str) -> bool {
    let room = (DIAGNOSTIC_RESERVE as usize).saturating_sub(text.len());
    if part.len() <= room {
        text.push_str(part);
        return true;
    }
    let mut end = part.len().min(room);
    while !part.is_char_boundary(end) {
        end -= 1;
    }
    text.push_str(&part[..end]);
    let mut end = text.len().min(DIAGNOSTIC_RESERVE as usize - 3);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str("...");
    false
}

pub(super) struct Output {
    pub(super) writer: PipeWriter,
    pub(super) written: u64,
    pub(super) ends_with_newline: bool,
}

impl Output {
    pub(super) fn new(writer: PipeWriter) -> Self {
        Self {
            writer,
            written: 0,
            ends_with_newline: false,
        }
    }

    fn capacity(&self, bytes: u64) -> Result<(), String> {
        if self.written + bytes > TASK_LOG_LIMIT - DIAGNOSTIC_RESERVE {
            Err("Script output exceeds 64 MiB (4 KiB is reserved for diagnostics).".into())
        } else {
            Ok(())
        }
    }

    pub(super) fn write_raw(&mut self, chunk: &str) -> Result<(), String> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.capacity(chunk.len() as u64)?;
        self.writer
            .write_all(chunk.as_bytes())
            .map_err(|error| format!("Cannot write script output: {error}"))?;
        self.written += chunk.len() as u64;
        self.ends_with_newline = chunk.ends_with('\n');
        Ok(())
    }

    pub(super) fn write(&mut self, text: &str) -> Result<(), String> {
        let need_prefix = self.written > 0 && !self.ends_with_newline;
        self.capacity(text.len() as u64 + 1 + u64::from(need_prefix))?;
        if need_prefix {
            self.writer
                .write_all(b"\n")
                .map_err(|error| format!("Cannot write script output: {error}"))?;
            self.written += 1;
        }
        self.line(text)
            .map_err(|error| format!("Cannot write script output: {error}"))?;
        self.ends_with_newline = true;
        Ok(())
    }

    fn line(&mut self, text: &str) -> std::io::Result<()> {
        self.writer.write_all(text.as_bytes())?;
        self.written += text.len() as u64;
        self.writer.write_all(b"\n")?;
        self.written += 1;
        Ok(())
    }

    pub(super) fn diagnostic(&mut self, parts: &[&str]) {
        let mut left = TASK_LOG_LIMIT
            .saturating_sub(self.written)
            .min(DIAGNOSTIC_RESERVE);
        if left == 0 {
            return;
        }
        if self.written > 0 && !self.ends_with_newline {
            if self.writer.write_all(b"\n").is_err() {
                return;
            }
            self.written += 1;
            self.ends_with_newline = true;
            left = left.saturating_sub(1);
            if left == 0 {
                return;
            }
        }
        let room = left.saturating_sub(1) as usize;
        let total = parts
            .iter()
            .fold(0usize, |n, part| n.saturating_add(part.len()));
        let truncated = total > room && room >= 3;
        let mut remaining = room - usize::from(truncated) * 3;
        for part in parts {
            let mut end = part.len().min(remaining);
            while !part.is_char_boundary(end) {
                end -= 1;
            }
            if self.writer.write_all(&part.as_bytes()[..end]).is_err() {
                return;
            }
            self.written += end as u64;
            remaining -= end;
            if end < part.len() {
                break;
            }
        }
        if truncated {
            if self.writer.write_all(b"...").is_err() {
                return;
            }
            self.written += 3;
        }
        if self.writer.write_all(b"\n").is_ok() {
            self.written += 1;
            self.ends_with_newline = true;
        }
    }
}

fn is_js_whitespace(ch: char) -> bool {
    matches!(
        ch,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
            | '\u{FEFF}'
    )
}

pub(super) struct AttachContext<'a> {
    pub(super) launch: &'a Arc<LaunchContext>,
    pub(super) control: &'a BridgeHandle,
    pub(super) task: &'a Arc<Task>,
    pub(super) tasks: &'a Arc<Tasks>,
}

pub(super) fn attach_media(
    ctx: &AttachContext<'_>,
    mode: u8,
    payload: &str,
    declared_mime: &str,
    expected_kind: &str,
) -> Result<String, AttachError> {
    let launch_ctx = ctx.launch;
    let control = ctx.control;
    if control.interrupted() {
        return Err(AttachError::Ending);
    }
    // The callback borrows VM strings. Path and MIME diagnostics
    // can create Rust copies independently of the media bytes.
    let copied = declared_mime.len().saturating_add(expected_kind.len());
    let _argument_workspace = if mode == 1 {
        files::path::with_path_workspace(payload, launch_ctx, copied.saturating_mul(16), |_| ())
            .map_err(AttachError::Range)?
            .owner
    } else {
        crate::lease::Owner::new(
            launch_ctx
                .memory()
                .try_acquire(copied.saturating_mul(16).saturating_add(4096))
                .ok_or_else(|| AttachError::Range("Server active memory budget is full.".into()))?,
        )
    };
    let max_bytes = launch_ctx.max_media_bytes().map_err(AttachError::Type)?;
    let compress = launch_ctx.image_compress().map_err(AttachError::Type)?;

    let (bytes, mut lease, kind, mime): (Vec<u8>, crate::lease::Lease, MediaKind, String) =
        match mode {
            0 => {
                let hid: u64 = payload
                    .parse()
                    .map_err(|_| AttachError::Type("Invalid attachment handle.".into()))?;
                let Some(att_lease) = control.get_attachment(hid) else {
                    return Err(AttachError::Type(
                        "Invalid or expired attachment handle.".into(),
                    ));
                };
                let src_meta = att_lease.meta().clone();
                let mut file = std::fs::File::open(&src_meta.path).map_err(|err| {
                    AttachError::Type(format!("Cannot read source attachment: {err}."))
                })?;
                let (loaded, loaded_lease) = match files::read::read_media_from_zero(
                    &mut file,
                    src_meta.size,
                    files::read::MediaStart::Rewind,
                    max_bytes,
                    launch_ctx.memory(),
                    None,
                    Some(control.control().cancel_token()),
                ) {
                    Ok(files::read::MediaBytes::Loaded { bytes, lease }) => (bytes, lease),
                    Ok(files::read::MediaBytes::Oversized { .. }) => {
                        return Err(AttachError::Range(format!(
                            "Attachment exceeds FASTEXEC_MAX_MEDIA_BYTES ({max_bytes} bytes)."
                        )));
                    }
                    Err(files::read::MediaReadError::Overload) => {
                        return Err(AttachError::Range(
                            "Server active memory budget is full.".into(),
                        ));
                    }
                    Err(files::read::MediaReadError::Cancelled) => {
                        return Err(AttachError::Ending);
                    }
                    Err(files::read::MediaReadError::Io(err)) => {
                        return Err(AttachError::Type(format!(
                            "Cannot read source attachment: {err}."
                        )));
                    }
                };
                drop(att_lease);
                if loaded.len() as u64 != src_meta.size {
                    drop(loaded);
                    drop(loaded_lease);
                    return Err(AttachError::Type(
                        "Source attachment size changed on disk.".into(),
                    ));
                }
                (loaded, loaded_lease, src_meta.kind, src_meta.mime)
            }
            1 => {
                let resolved =
                    files::path::resolve(payload, launch_ctx).map_err(AttachError::Type)?;
                let shown = files::path::display_path(&resolved);
                let (mut file, meta) = files::path::open_regular(&resolved)
                    .map_err(|err| AttachError::Type(format!("Cannot read {shown}: {err}.")))?;
                let mut prefix = [0u8; media::SNIFF];
                let sniffed = files::read::read_upto(&mut file, &mut prefix)
                    .map_err(|err| AttachError::Type(format!("Cannot read {shown}: {err}.")))?;
                let Some(det) = media::detect_file(&mut file, &prefix[..sniffed], Some(&resolved))
                    .map_err(|err| AttachError::Type(format!("Cannot read {shown}: {err}.")))?
                else {
                    return Err(AttachError::Type(format!(
                        "Cannot attach {shown}: file is not a supported image, audio, PDF, or video format."
                    )));
                };
                match files::read::read_media_from_zero(
                    &mut file,
                    meta.len(),
                    files::read::MediaStart::Prefix(&prefix[..sniffed]),
                    max_bytes,
                    launch_ctx.memory(),
                    None,
                    Some(control.control().cancel_token()),
                ) {
                    Ok(files::read::MediaBytes::Loaded { bytes, lease }) => {
                        (bytes, lease, det.kind, det.mime.to_owned())
                    }
                    Ok(files::read::MediaBytes::Oversized { .. }) => {
                        return Err(AttachError::Range(format!(
                            "Cannot attach {shown}: exceeds FASTEXEC_MAX_MEDIA_BYTES ({max_bytes} bytes)."
                        )));
                    }
                    Err(files::read::MediaReadError::Overload) => {
                        return Err(AttachError::Range(
                            "Server active memory budget is full.".into(),
                        ));
                    }
                    Err(files::read::MediaReadError::Cancelled) => {
                        return Err(AttachError::Ending);
                    }
                    Err(files::read::MediaReadError::Io(err)) => {
                        return Err(AttachError::Type(format!("Cannot read {shown}: {err}.")));
                    }
                }
            }
            _ => {
                let clean_len: usize = payload
                    .chars()
                    .filter(|ch| !is_js_whitespace(*ch))
                    .map(char::len_utf8)
                    .sum();
                let needs_cleaning = clean_len != payload.len();
                let unpadded_len: usize = payload
                    .chars()
                    .rev()
                    .skip_while(|ch| is_js_whitespace(*ch) || *ch == '=')
                    .filter(|ch| !is_js_whitespace(*ch))
                    .map(char::len_utf8)
                    .sum();
                let min_decoded = (unpadded_len / 4)
                    .saturating_mul(3)
                    .saturating_add((unpadded_len % 4).saturating_sub(1));
                if min_decoded as u64 > max_bytes {
                    return Err(AttachError::Range(format!(
                        "Inline media exceeds FASTEXEC_MAX_MEDIA_BYTES ({max_bytes} bytes)."
                    )));
                }
                let est_decoded = (clean_len / 4).saturating_mul(3).saturating_add(3);
                let Some(mut inline_lease) = (if needs_cleaning { clean_len } else { 0usize })
                    .checked_add(est_decoded)
                    .and_then(|peak| launch_ctx.memory().try_acquire(peak))
                else {
                    return Err(AttachError::Range(
                        "Server active memory budget is full.".into(),
                    ));
                };
                let cleaned_owned = needs_cleaning.then(|| {
                    let mut cleaned = String::with_capacity(clean_len);
                    cleaned.extend(payload.chars().filter(|ch| !is_js_whitespace(*ch)));
                    cleaned
                });
                let b64_str = cleaned_owned.as_deref().unwrap_or(payload);
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(b64_str)
                    .map_err(|_| {
                        AttachError::Type("Inline media data is not valid base64.".into())
                    })?;
                drop(cleaned_owned);
                inline_lease.shrink_to(raw.capacity());
                if raw.len() as u64 > max_bytes {
                    return Err(AttachError::Range(format!(
                        "Inline media exceeds FASTEXEC_MAX_MEDIA_BYTES ({max_bytes} bytes)."
                    )));
                }
                let hint = (!declared_mime.is_empty()).then_some(declared_mime);
                let det = media::detect_inline(&raw, hint).map_err(AttachError::Type)?;
                if !expected_kind.is_empty() && det.kind.as_str() != expected_kind {
                    return Err(AttachError::Type(format!(
                        "MCP {} block contains {} ({}) bytes.",
                        expected_kind,
                        det.kind.as_str(),
                        det.mime
                    )));
                }
                (raw, inline_lease, det.kind, det.mime.to_owned())
            }
        };

    let (final_bytes, final_mime) =
        if compress && kind == MediaKind::Image && media::is_compressible_image(&mime, &bytes) {
            match media::compress_image(bytes, &mime, &mut lease) {
                Ok(img) => (img.bytes, img.mime),
                Err(CompressFailure::Overload) => {
                    return Err(AttachError::Range(media::COMPRESSION_OVERLOAD.into()));
                }
                Err(CompressFailure::Rejected(reason)) => {
                    return Err(AttachError::Type(reason));
                }
            }
        } else {
            (bytes, mime)
        };
    let stored = ctx
        .tasks
        .store_attachment(ctx.task, kind, &final_mime, &final_bytes)
        .map_err(AttachError::Range)?;
    drop(final_bytes);
    drop(lease);
    Ok(json!({
        "index": stored.index,
        "kind": stored.kind.as_str(),
        "mimeType": stored.mime,
        "bytes": stored.size,
    })
    .to_string())
}

pub(super) struct Host {
    pub(super) service: Arc<Service>,
    pub(super) session: Arc<Session>,
    pub(super) launch: Arc<LaunchContext>,
    pub(super) transfer: bool,
    pub(super) call_id: Option<u64>,
    pub(super) parent_task_id: String,
    pub(super) runtime: Handle,
    pub(super) script: BridgeHandle,
    pub(super) start_permits: Arc<Semaphore>,
    pub(super) io_permits: Arc<Semaphore>,
    pub(super) next: u64,
    pub(super) starts: usize,
}

enum ToolCall {
    Exec(Box<service_schema::Request>),
    Read(files::ReadRequest),
    Write(files::WriteRequest),
    Edit(files::EditInput),
    Fs(Box<super::fs_bridge::FsCall>),
    Sleep(f64),
}

impl ToolCall {
    fn parse(tool: &str, value: serde_json::Value, patch_enabled: bool) -> Result<Self, String> {
        if !value.is_object() {
            return Err("Tool arguments must be an object.".into());
        }
        let invalid = |error: serde_json::Error| format!("Invalid {tool} arguments: {error}");
        match tool {
            "exec" => serde_json::from_value::<service_schema::Request>(value)
                .map(|mut request| {
                    service_schema::normalize_request(&mut request);
                    Self::Exec(Box::new(request))
                })
                .map_err(invalid),
            "read" => serde_json::from_value(value)
                .map(Self::Read)
                .map_err(invalid),
            "write" => serde_json::from_value(value)
                .map(Self::Write)
                .map_err(invalid),
            "edit" => {
                if patch_enabled {
                    files::decode_edit_input(value)
                        .map(Self::Edit)
                        .map_err(|error| format!("Invalid {tool} arguments: {error}"))
                } else {
                    serde_json::from_value(value)
                        .map(|req| Self::Edit(files::EditInput::Targeted(req)))
                        .map_err(invalid)
                }
            }
            t if t.starts_with("fs.") => {
                super::fs_bridge::FsCall::parse(t, value).map(|call| Self::Fs(Box::new(call)))
            }
            _ => Err("Available tools: exec, read, write, edit.".into()),
        }
    }
}

pub(super) fn split_sleep(mut ms: f64, deferred: &mut Vec<f64>) -> f64 {
    // Above this threshold, subtracting one timer chunk can round away or remove two chunks.
    while ms > (1_u128 << 92) as f64 {
        ms /= 2.0;
        deferred.push(ms);
    }
    ms
}

pub(super) async fn sleep(mut ms: f64) {
    if ms <= 0.0 {
        tokio::task::yield_now().await;
        return;
    }
    let mut deferred = Vec::new();
    loop {
        ms = split_sleep(ms, &mut deferred);
        while ms > 0.0 {
            let chunk = ms.min(SLEEP_CHUNK_MS as f64);
            let duration = if chunk == SLEEP_CHUNK_MS as f64 {
                std::time::Duration::from_millis(SLEEP_CHUNK_MS)
            } else {
                std::time::Duration::from_secs_f64(chunk / 1000.0)
            };
            tokio::time::sleep(duration).await;
            ms -= chunk;
        }
        let Some(next) = deferred.pop() else {
            return;
        };
        ms = next;
    }
}

/// Register the wait on the VM thread, where calls arrive in script order. A spawned
/// future may run before an older sibling, so its first poll cannot establish queue order.
pub(super) fn queue_permit(
    pool: Arc<Semaphore>,
) -> impl Future<Output = tokio::sync::OwnedSemaphorePermit> {
    use std::task::{Context, Poll, Waker};
    let mut waiting = Box::pin(pool.acquire_owned());
    let first = waiting
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()));
    async move {
        match first {
            Poll::Ready(result) => result,
            Poll::Pending => waiting.await,
        }
        .expect("script permit pools stay open")
    }
}

impl Host {
    pub(super) fn call(
        &mut self,
        tool: &str,
        arguments: &str,
    ) -> Result<u64, crate::lease::Owned<SyncCallError>> {
        self.call_with_cwd(tool, arguments, None)
    }

    pub(super) fn call_with_cwd(
        &mut self,
        tool: &str,
        arguments: &str,
        cwd_override: Option<&str>,
    ) -> Result<u64, crate::lease::Owned<SyncCallError>> {
        if self.script.interrupted() || self.script.control().cancel_token().is_cancelled() {
            return Err(crate::lease::Owned::new(
                SyncCallError::Type("The script is ending; no new tool calls can start.".into()),
                Default::default(),
            ));
        }
        // QuickJS owns the borrowed UTF-8 input. Reserve before creating Rust
        // Value strings, escape scratch, typed arguments and worker copies.
        let cwd_len = cwd_override.map_or(0, str::len);
        let raw_len = arguments
            .len()
            .saturating_add(tool.len())
            .saturating_add(cwd_len);
        let bytes = raw_len.saturating_mul(4);
        let containers = if tool == "sleep" {
            0
        } else {
            crate::lease::json_container_peak(arguments.as_bytes()).ok_or_else(|| {
                crate::lease::Owned::new(
                    SyncCallError::Type("Invalid JSON tool arguments.".into()),
                    Default::default(),
                )
            })?
        };
        let peak = bytes.saturating_add(containers);
        let (mut lease, control) = if let Some(lease) = self.launch.memory().try_acquire(peak) {
            (lease, false)
        } else if raw_len <= crate::lease::SHORT_INPUT {
            (
                self.launch
                    .control_memory()
                    .try_acquire(peak)
                    .ok_or_else(|| {
                        crate::lease::Owned::new(
                            SyncCallError::Overload(bridge_input_error()),
                            Default::default(),
                        )
                    })?,
                true,
            )
        } else {
            return Err(crate::lease::Owned::new(
                SyncCallError::Overload(bridge_input_error()),
                Default::default(),
            ));
        };
        let mut parsing = lease.split_off(containers);
        let mut input_owner = crate::lease::Owner::new(lease);
        let id = self.next;
        self.next += 1;
        lock(&self.script.0.report)
            .admit(
                id,
                CallInfo {
                    tool: tool.to_owned(),
                    action: None,
                    task_id: None,
                },
                arguments.len().saturating_add(cwd_len),
                input_owner.clone(),
            )
            .map_err(|error| {
                crate::lease::Owned::new(SyncCallError::Limit(error), input_owner.clone())
            })?;
        let parsed = (|| {
            if tool == "sleep" {
                let ms = arguments
                    .parse::<f64>()
                    .ok()
                    .filter(|ms| ms.is_finite())
                    .ok_or_else(|| {
                        SyncCallError::Type(
                            "sleep requires a finite number of milliseconds.".into(),
                        )
                    })?;
                return Ok(ToolCall::Sleep(ms.max(0.0)));
            }
            let value: serde_json::Value = serde_json::from_str(arguments)
                .map_err(|error| SyncCallError::Type(error.to_string()))?;
            // Pending recovery details can outlive the input lease after settlement.
            let task_id = value
                .get("taskId")
                .and_then(|v| v.as_str())
                .filter(|handle| crate::id::is_valid_task_handle(handle))
                .map(str::to_owned);
            let invalid = if tool == "fs.glob"
                && ["root", "cwd", "include"]
                    .iter()
                    .any(|key| value.get(*key).is_some())
            {
                SyncCallError::Validation
            } else {
                SyncCallError::Type
            };
            let request =
                ToolCall::parse(tool, value, self.launch.patch_enabled()).map_err(invalid)?;
            if let ToolCall::Exec(exec) = &request {
                let mut report = lock(&self.script.0.report);
                let info = &mut report
                    .pending
                    .get_mut(&id)
                    .expect("the call was just admitted")
                    .info;
                info.action = Some(service_schema::action_name(exec.action).into());
                info.task_id = task_id;
            }
            Ok(request)
        })();
        let request = match parsed {
            Ok(request) => request,
            Err(error) => {
                lock(&self.script.0.report).remove(id);
                return Err(crate::lease::Owned::new(error, input_owner));
            }
        };
        if cwd_override.is_some() && !matches!(&request, ToolCall::Fs(_)) {
            lock(&self.script.0.report).remove(id);
            return Err(crate::lease::Owned::new(
                SyncCallError::Type("cwd override is only supported for filesystem calls.".into()),
                input_owner,
            ));
        }
        let fs_cwd_override = cwd_override.map(str::to_owned);
        let (is_control, slots) = match &request {
            ToolCall::Exec(request) => (
                matches!(request.action, Action::Kill | Action::List),
                request.key_slot_bytes(),
            ),
            _ => (false, 0),
        };
        let overloaded = || {
            lock(&self.script.0.report).remove(id);
            crate::lease::Owned::new(
                SyncCallError::Overload(bridge_input_error()),
                input_owner.clone(),
            )
        };
        // The key vector survives the JSON tree until the poll worker finishes.
        if !parsing.try_resize(slots) {
            return Err(overloaded());
        }
        if control && !is_control {
            let lease = self
                .launch
                .memory()
                .try_acquire(bytes.saturating_add(slots))
                .ok_or_else(overloaded)?;
            drop(parsing);
            input_owner = crate::lease::Owner::new(lease);
            lock(&self.script.0.report)
                .pending
                .get_mut(&id)
                .unwrap()
                .input_owner = input_owner.clone();
        } else if slots > 0 {
            input_owner = crate::lease::Owner::new((input_owner, parsing));
        }
        let queued_guard = if let ToolCall::Exec(request) = &request
            && request.action == Action::Start
            && service_schema::validate(request, service_schema::ExecPolicy::PROGRAM).is_ok()
        {
            if self.starts >= MAX_STARTS {
                lock(&self.script.0.report).remove(id);
                return Err(crate::lease::Owned::new(
                    SyncCallError::Limit(STARTS_ERROR.into()),
                    input_owner,
                ));
            }
            self.starts += 1;
            Some(QueuedStartGuard::new(self.script.control_arc()))
        } else {
            None
        };
        let permit_pool = match &request {
            ToolCall::Exec(req) => match req.action {
                Action::Start => queued_guard
                    .as_ref()
                    .map(|_| Arc::clone(&self.start_permits)),
                Action::Transcript => Some(Arc::clone(&self.io_permits)),
                Action::Poll | Action::Kill | Action::List => None,
            },
            ToolCall::Read(_) | ToolCall::Write(_) | ToolCall::Edit(_) | ToolCall::Fs(_) => {
                Some(Arc::clone(&self.io_permits))
            }
            ToolCall::Sleep(_) => None,
        };
        let permit_wait = permit_pool.map(queue_permit);
        let service = Arc::clone(&self.service);
        let session = Arc::clone(&self.session);
        let launch = Arc::clone(&self.launch);
        let script = self.script.clone();
        let in_flight = InFlightGuard::enter(script.clone());
        let transfer = self.transfer;
        let call_id = self.call_id;
        let parent_task_id = self.parent_task_id.clone();
        let cancel = script.control().cancel_token().child_token();
        self.runtime
            .spawn(input_owner.clone().hold_future(async move {
                let _in_flight = in_flight;
                let queued_guard = queued_guard;
                let permit = match permit_wait {
                    Some(wait) => Some(tokio::select! {
                        biased;
                        _ = cancel.cancelled() => return,
                        permit = wait => permit,
                    }),
                    None => None,
                };
                if cancel.is_cancelled() {
                    return;
                }
                let delivery = ProgramDelivery {
                    script: &script,
                    pending_id: id,
                    is_control,
                };
                let ProgramOutcome {
                    mut outcome,
                    pre_reserved,
                } = match request {
                    ToolCall::Sleep(ms) => {
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return,
                            () = sleep(ms) => {}
                        }
                        let _ = lock(&script.0.report).result(id, 0);
                        script.deliver_settled(SettledCall {
                            id,
                            outcome: Outcome::Value(crate::lease::Owned::new(
                                String::new(),
                                Default::default(),
                            )),
                        });
                        return;
                    }
                    ToolCall::Exec(request) => {
                        let _permit = permit;
                        exec_program(
                            &service,
                            *request,
                            ExecContext {
                                session: &session,
                                launch: Some(&launch),
                                cancel: cancel.clone(),
                                progress: None,
                                call_id,
                                parent_task_id: Some(parent_task_id),
                                queued_guard,
                                on_started: Some(script.control()),
                                input_owner: input_owner.clone(),
                            },
                            delivery,
                        )
                        .await
                    }
                    ToolCall::Read(request) => {
                        let permit = permit.expect("read acquires an I/O permit");
                        let read_cancel = cancel.clone();
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return,
                            result = files::read::read_core(
                                request,
                                Arc::clone(&launch),
                                transfer,
                                files::read::ReadPolicy::PROGRAM,
                                Some(permit),
                                Some(read_cancel),
                                input_owner.clone(),
                            ) => result,
                        };
                        result.run(|res| {
                            encode::encode_read_program(res, &launch, &delivery, &cancel)
                        })
                    }
                    ToolCall::Write(request) => {
                        let permit = permit.expect("write acquires an I/O permit");
                        let result = files::write::write_core(
                            request,
                            Arc::clone(&launch),
                            Some(permit),
                            input_owner.clone(),
                        )
                        .await;
                        result.run(|res| {
                            encode::encode_write_program(res, &launch, &delivery, &cancel)
                        })
                    }
                    ToolCall::Edit(files::EditInput::Targeted(request)) => {
                        let permit = permit.expect("edit acquires an I/O permit");
                        let result = files::edit::edit_core(
                            request,
                            Arc::clone(&launch),
                            Some(permit),
                            input_owner.clone(),
                        )
                        .await;
                        result.run(|res| {
                            encode::encode_edit_program(res, &launch, &delivery, &cancel)
                        })
                    }
                    ToolCall::Edit(files::EditInput::Patch(request)) => {
                        let permit = permit.expect("edit acquires an I/O permit");
                        let result = files::patch::patch_core(
                            request,
                            Arc::clone(&launch),
                            Some(permit),
                            Some(cancel.clone()),
                            input_owner.clone(),
                        )
                        .await;
                        result.run(|res| {
                            encode::encode_patch_program(res, &launch, &delivery, &cancel)
                        })
                    }
                    ToolCall::Fs(call) => {
                        let permit = permit.expect("fs acquires an I/O permit");
                        let fs_launch = Arc::clone(&launch);
                        let fs_script = script.clone();
                        let fs_cancel = cancel.clone();
                        // Blocking I/O can outlive cancellation. Drain it before releasing the slot.
                        let joined = tokio::task::spawn_blocking(move || {
                            let _keep = (permit, input_owner);
                            if fs_cancel.is_cancelled() {
                                return ProgramOutcome::cancelled(
                                    "Cancelled before filesystem dispatch.",
                                );
                            }
                            super::fs_bridge::execute_and_encode(
                                *call,
                                fs_cwd_override.as_deref(),
                                &fs_launch,
                                &fs_script,
                                id,
                                &fs_cancel,
                            )
                        })
                        .await;
                        if cancel.is_cancelled() {
                            return;
                        }
                        match joined {
                            Ok(outcome) => outcome,
                            Err(_) => {
                                ProgramOutcome::error("fs worker failed unexpectedly.", false)
                            }
                        }
                    }
                };
                if matches!(outcome, Outcome::Cancelled(_)) {
                    return;
                }
                // `admit_bridge_result` already called `script.reserve_result(id, wire_len)` once.
                // Only unreserved error outcomes update the pending bridge byte count here.
                if !pre_reserved {
                    let bytes = match &outcome {
                        Outcome::Value(value) => value.value.len(),
                        Outcome::Error(error) | Outcome::Cancelled(error) => error.len(),
                        Outcome::Limit | Outcome::Memory(_) => 0,
                    };
                    if !lock(&script.0.report).result(id, bytes) {
                        outcome = Outcome::Limit;
                    }
                }
                script.deliver_settled(SettledCall { id, outcome });
            }));
        Ok(id)
    }
}

pub(crate) async fn exec_program(
    service: &Service,
    request: service_schema::Request,
    mut ctx: ExecContext<'_>,
    delivery: ProgramDelivery<'_>,
) -> encode::ProgramOutcome {
    service.tasks().prune_entries(ctx.session);
    match service
        .exec_core(
            request,
            ExecPolicy::PROGRAM,
            Consumer::Program,
            &mut ctx,
            None,
        )
        .await
    {
        Ok(prepared) => encode::encode_exec_program(prepared, &ctx, &delivery),
        Err(err) => encode::encode_service_error(err, &ctx, &delivery),
    }
}

fn bridge_input_error() -> String {
    "Server active memory budget is full while copying nested tool arguments; the call was not dispatched.".into()
}
