//! Agent `exec` entrypoints and window/transcript/screen rendering.

use super::budget::{
    AttachmentBundle, PackStep, PlannedAttachment, admit_mcp_frame, content_payload_capacity,
    frame_lengths, held_members_text, measure_outbound_len, members, result_payload_capacity,
    retain_text_result, success, wait_note, warning_text,
};
use super::list::render_list_agent;
use super::types::{AgentDelivery, TrackedResult, error_result, media_content_block, schema_error};
use crate::env::ProbeWarning;
use crate::lease::Lease;
use crate::media;
use crate::service::core::{
    PollInputReceipt, PreparedSnapshot, ScriptReport, ServiceError, TaskMeta, encoding_warning,
    metadata_members_with, metadata_workspace_bytes, output_incomplete, overload_task_message,
    resize_metadata_workspace, task_io_ok, task_warnings_for_agent, window_read_error,
};
use crate::service::schema::{Action, ExecPolicy, Request};
use crate::service::{
    Consumer, ExecContext, PreparedExec, PreparedScreen, PreparedTranscript, PreparedWindow,
    ReadDelivery, Service,
};
use crate::tasks;
use crate::tasks::input::{PtyInputRisk, resolve_pty_warning};
use crate::tasks::session::{OutsideClaim, Reader, Session};
use crate::tasks::state::{ReadState, Snapshot, Task};
use crate::term::output::{self, Window};
use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::Value;
use std::fs::File;
use std::io::Read;
use std::sync::Arc;

const NEW_READER_NOTE: &str = " · new reader";
/// Largest background footer.
const FOOTER_LIMIT: usize = 512;

/// Agent entrypoint for `exec`: returns pure-text/media `CallToolResult` with `structured_content: None`.
pub async fn exec_agent(
    service: &Service,
    request: Request,
    mut ctx: ExecContext<'_>,
    delivery: AgentDelivery<'_>,
) -> TrackedResult {
    service.tasks().prune_entries(ctx.session);
    let render_slot = delivery.daemon_ipc.as_ref().map(|d| d.slot);
    let outcome = service
        .exec_core(
            request,
            ExecPolicy::AGENT,
            Consumer::Agent,
            &mut ctx,
            render_slot,
        )
        .await;
    finish_exec_agent(service, outcome, &ctx, &delivery).await
}

/// Agent entrypoint for raw JSON `exec` arguments (daemon IPC / HTTP).
pub async fn exec_agent_json(
    service: &Service,
    arguments: Value,
    ctx: ExecContext<'_>,
    delivery: AgentDelivery<'_>,
) -> TrackedResult {
    match serde_json::from_value::<Request>(arguments) {
        Ok(request) => exec_agent(service, request, ctx, delivery).await,
        Err(error) => schema_error(format!("failed to deserialize parameters: {error}")),
    }
}

/// Renders a prepared execution outcome (or formats a pre-render `ServiceError`) into a `TrackedResult`.
pub async fn finish_exec_agent(
    service: &Service,
    outcome: Result<PreparedExec, ServiceError>,
    ctx: &ExecContext<'_>,
    delivery: &AgentDelivery<'_>,
) -> TrackedResult {
    match outcome {
        Ok(prepared) => match render_agent(service, prepared, ctx, delivery).await {
            Ok((result, lease, task_meta, payload_owner)) => TrackedResult {
                result,
                overload: false,
                task_meta,
                lease,
                payload_owner,
            },
            Err(ServiceError::Overload(message, task_meta)) => TrackedResult {
                result: error_result(&message),
                overload: true,
                task_meta,
                lease: None,
                payload_owner: Default::default(),
            },
            Err(err) => TrackedResult::plain(error_result(err.message())),
        },
        Err(ServiceError::Overload(message, task_meta)) => TrackedResult {
            result: error_result(&message),
            overload: true,
            task_meta,
            lease: None,
            payload_owner: Default::default(),
        },
        Err(err) => TrackedResult::plain(error_result(err.message())),
    }
}

// Footer text and shown snapshots stay owned until their report marks are committed.
// `claim` drops last so rollback releases `_workspace` before unlocking `outside_consumed`.
pub(super) struct Background<'a> {
    pub(super) value: Option<(String, Vec<tasks::Shown>)>,
    external_cursor: Option<u64>,
    event_bus: Option<Arc<crate::events::EventBus>>,
    _workspace: Lease,
    pub(super) claim: OutsideClaim<'a>,
}

impl Background<'_> {
    fn reports_completion(&self, session: &Session) -> bool {
        self.value.as_ref().is_some_and(|(_, shown)| {
            shown.iter().any(|(task, snapshot)| {
                snapshot.state != "running"
                    && session.existing(task).is_some_and(|entry| {
                        !entry.is_reported() || (snapshot.tree_ended && !entry.tree_end_reported())
                    })
            })
        })
    }
}

fn commit_background(session: &Session, mut background: Background<'_>) {
    for (task, shown) in background
        .value
        .take()
        .map(|(_, shown)| shown)
        .unwrap_or_default()
    {
        if let Some(entry) = session.existing(&task) {
            entry.mark_reported(&shown);
            entry.mark_keeps_reported(&shown);
        }
    }
    drop(background._workspace);
    background.claim.consume();
    if let (Some(bus), Some(seq)) = (background.event_bus, background.external_cursor) {
        session.commit_external_cursor(&bus, seq);
    }
}

fn needs_log_in_status(snapshot: &Snapshot, cut_lines: u64, omitted: Option<(u64, u64)>) -> bool {
    snapshot.state == "running"
        || snapshot.kept
        || snapshot.output_open
        || output_incomplete(snapshot)
        || cut_lines > 0
        || omitted.is_some()
}

async fn render_agent(
    service: &Service,
    prepared: PreparedExec,
    ctx: &ExecContext<'_>,
    delivery: &AgentDelivery<'_>,
) -> Result<
    (
        CallToolResult,
        Option<Lease>,
        Option<TaskMeta>,
        crate::lease::Owner,
    ),
    ServiceError,
> {
    match prepared {
        PreparedExec::Window(prepared) => {
            render_window_agent(service, *prepared, ctx, delivery).await
        }
        PreparedExec::Transcript(prepared) => {
            render_transcript_agent(service, *prepared, ctx, delivery).await
        }
        PreparedExec::Screen(prepared) => {
            render_screen_agent(service, *prepared, ctx, delivery).await
        }
        PreparedExec::List(prepared) => render_list_agent(prepared, ctx, delivery),
    }
}

pub(super) fn background<'a>(
    service: &Service,
    ctx: &ExecContext<'a>,
    task: &Task,
    action: Action,
) -> Result<Background<'a>, ServiceError> {
    background_with_reclaim(service, ctx, task, action, || false)
}

fn background_with_reclaim<'a>(
    service: &Service,
    ctx: &ExecContext<'a>,
    task: &Task,
    action: Action,
    reclaim: impl FnMut() -> bool,
) -> Result<Background<'a>, ServiceError> {
    let launch = ctx.launch();
    let workspace = std::cell::RefCell::new(Lease::empty(launch.memory()));
    let reclaim = std::cell::RefCell::new(reclaim);
    let resize = |held: &mut Lease, target| {
        while let Err(error) = resize_metadata_workspace(held, target, launch, action) {
            if !reclaim.borrow_mut()() {
                return Err(error);
            }
        }
        Ok(())
    };
    let (mut value, claim) = service
        .tasks()
        .background(
            ctx.session,
            &task.id,
            FOOTER_LIMIT,
            &mut |bytes| {
                let mut held = workspace.borrow_mut();
                let target = held.bytes().saturating_add(metadata_workspace_bytes(bytes));
                resize(&mut held, target)
            },
            &mut |tree| metadata_members_with(tree, &mut workspace.borrow_mut(), resize),
        )
        .map_err(|_| PreparedSnapshot::overload(launch, task))?;
    let external_room =
        FOOTER_LIMIT.saturating_sub(value.as_ref().map_or(0, |(line, _)| line.len() + 1));
    let mut workspace = workspace.into_inner();
    let task_bytes = workspace.bytes();
    let external_cursor = if let Some((ext_line, seq)) = service
        .event_bus()
        .peek_external_background_summary(&ctx.session.id, external_room, |bytes| {
            let target = task_bytes.saturating_add(metadata_workspace_bytes(bytes));
            // Optional event summaries may fall back to a shorter form or wait.
            resize_metadata_workspace(&mut workspace, target, launch, action).is_ok()
        }) {
        match &mut value {
            Some((line, _)) => {
                line.push('\n');
                line.push_str(&ext_line);
            }
            None => value = Some((ext_line, Vec::new())),
        }
        Some(seq)
    } else {
        None
    };
    Ok(Background {
        value,
        external_cursor,
        event_bus: Some(Arc::clone(service.event_bus())),
        _workspace: workspace,
        claim,
    })
}

pub(super) fn reader_pty_warning(
    snapshot_risk: Option<(PtyInputRisk, u64)>,
    state: &ReadState,
    receipt: Option<PollInputReceipt>,
) -> (Option<&'static str>, Option<(PtyInputRisk, u64)>) {
    let sent = receipt.is_some_and(|r| r.pty);
    let pending = state.pending_pty_risk;
    let risk = if sent || (pending.is_some() && pending != state.seen_pty_risk) {
        pending
    } else {
        snapshot_risk
    };
    resolve_pty_warning(risk, state.seen_pty_risk, sent)
}

fn attachment_summary(index: usize, mime: &str, bytes: u64) -> String {
    format!("#{index} ({mime}, {bytes} B)")
}

async fn render_window_agent(
    service: &Service,
    prepared: PreparedWindow,
    ctx: &ExecContext<'_>,
    delivery: &AgentDelivery<'_>,
) -> Result<
    (
        CallToolResult,
        Option<Lease>,
        Option<TaskMeta>,
        crate::lease::Owner,
    ),
    ServiceError,
> {
    // Declare `read` first so the workspace drops before the reader unlocks.
    let mut read;
    let mut workspace;
    // Drop the report before dropping a completed job that still holds the read guard.
    let mut narrowing;
    let mut packing;
    let PreparedWindow {
        workspace: w,
        mut report,
        script,
        unseen,
        window: mut window_val,
        had_new_text,
        kill_note,
        initial_seen,
        action,
        task,
        view,
        requested_max_bytes,
        input_receipt,
        read: r,
    } = prepared;
    read = r;
    workspace = w;

    let launch = ctx.launch();
    let pool = Arc::clone(launch.memory());
    let outbound_limit = launch.outbound_limit();
    let snapshot = &report.metadata.value;
    let task_reader = &report.reader;
    let delivered_warning = report
        .startup_warning
        .as_mut()
        .and_then(ProbeWarning::message);
    let (pty_warning, next_seen_pty_risk) =
        reader_pty_warning(snapshot.pty_input_risk, read.input_state(), input_receipt);
    let io_ok = task_io_ok(snapshot);
    let wait = read
        .wait_end()
        .map(|ended| wait_note(ended, view.conditions));
    let build_candidate = |window_ref: &Window,
                           bundle_ref: &AttachmentBundle,
                           footer: &str,
                           max_bytes: usize,
                           content_blocks: Vec<ContentBlock>|
     -> CallToolResult {
        let mut status_with_log = status_line(
            &task,
            snapshot,
            task_reader,
            true,
            script.as_ref(),
            input_receipt,
        );
        let mut status_no_log = status_line(
            &task,
            snapshot,
            task_reader,
            false,
            script.as_ref(),
            input_receipt,
        );
        let mut warnings_list = task_warnings_for_agent(snapshot);
        if let Some(warning) = pty_warning {
            warnings_list.push(warning.to_owned());
        }
        if let Some(note) = &wait {
            status_with_log.push_str(note);
            status_no_log.push_str(note);
        } else if let Some(note) = kill_note {
            warnings_list.push(note.to_owned());
        }
        let mut attached_summary = Vec::new();
        for (step, _) in &bundle_ref.steps {
            match step {
                PackStep::Delivered {
                    index, mime, bytes, ..
                } => {
                    attached_summary.push(attachment_summary(*index, mime, *bytes));
                }
                PackStep::Degraded { warning, .. } => {
                    warnings_list.push(warning.clone());
                }
            }
        }
        warnings_list.extend(bundle_ref.tail_warnings.iter().cloned());
        if max_bytes < requested_max_bytes {
            warnings_list.push(
                "kill output window narrowed to fit the 8 MiB control reserve. For omitted output, read the log or poll the bare task ID from the beginning".into(),
            );
        }
        if let Some(warning) = delivered_warning {
            warnings_list.push(warning.to_owned());
        }
        if let Some(enc_warn) = encoding_warning(window_ref) {
            warnings_list.push(enc_warn);
        }
        let mut suffix = String::new();
        if !attached_summary.is_empty() {
            suffix.push_str("\nAttached: ");
            suffix.push_str(&attached_summary.join(", "));
        }
        suffix.push_str(&warning_text(&warnings_list));
        let mut text = layout(
            window_ref,
            StatusLines {
                with_log: status_with_log,
                without_log: status_no_log,
                snapshot,
                fresh: task_reader.is_fresh(),
            },
            footer,
            max_bytes,
            "(no new output)",
        );
        text.reserve_exact(suffix.len());
        let mut res = success(text, io_ok, &suffix);
        res.content.extend(content_blocks);
        res
    };

    let mut active_max_bytes = view.max_bytes;
    let effective_cap = if action == Action::Kill {
        (crate::lease::CONTROL_LIMIT - 4).min(outbound_limit)
    } else {
        outbound_limit
    };
    let mut bundle = AttachmentBundle::default();
    let pre_check = build_candidate(&window_val, &bundle, "", active_max_bytes, Vec::new());
    let pre_check_len = measure_outbound_len(delivery, &pre_check)?;
    drop(pre_check);

    if action == Action::Kill && pre_check_len.saturating_add(516) > effective_cap {
        let reader_narrow = Arc::clone(&task);
        let narrow_budget = view.max_bytes.min(64 * 1024);
        let control = Arc::clone(launch.control_memory());
        let held = (workspace, read);
        narrowing = tokio::task::spawn_blocking(move || {
            let mut held = held;
            let window = held.1.narrow(
                &reader_narrow,
                window_val,
                narrow_budget,
                &mut held.0,
                &control,
            );
            (window, held)
        });
        let (narrowed, resources) = (&mut narrowing)
            .await
            .map_err(|error| format!("Internal failure while narrowing kill output: {error}."))?;
        (workspace, read) = resources;
        window_val = narrowed.map_err(|error| {
            if error.kind() == std::io::ErrorKind::OutOfMemory {
                return window_read_error(error, launch, &task);
            }
            let meta = TaskMeta {
                bare_task_id: task.id.clone(),
                log_path: crate::files::path::display_path(&task.log_path),
            };
            ServiceError::Overload(format!(
                "Cannot reproduce the captured kill output: {error}. Poll the same task for output only.\ntaskId: {}\nlogPath: {}",
                task_reader.handle(&task.id), meta.log_path,
            ), Some(meta))
        })?;
        active_max_bytes = narrow_budget;
    }

    let mut packed_blocks = Vec::new();
    let total_unseen = unseen.len();
    let require_progress = action != Action::Kill && !had_new_text;
    // Each endpoint has its own pool. Split batches that cannot fit even when
    // that pool is idle, before advancing this reader's attachment watermark.
    let endpoint_fits = |wire, base64, blocks| {
        delivery.daemon_ipc.is_none()
            || blocks == 0
            || crate::lease::endpoint_media_peak(wire, base64, blocks)
                <= pool.limit().min(crate::lease::DEFAULT_LIMIT)
    };
    let attachment_overload = || {
        let meta = TaskMeta {
            bare_task_id: task.id.clone(),
            log_path: crate::files::path::display_path(&task.log_path),
        };
        ServiceError::Overload(overload_task_message(pool.limit(), &meta), Some(meta))
    };
    if total_unseen > 0 {
        let base_candidate =
            build_candidate(&window_val, &bundle, "", active_max_bytes, Vec::new());
        let base_payload = result_payload_capacity(&base_candidate);
        let (raw_base_wire, local_base_wire) = frame_lengths(delivery, &base_candidate)?;
        drop(base_candidate);
        let min_envelope_wire = if had_new_text {
            512usize.saturating_add(delivery.rpc_id_bytes)
        } else {
            raw_base_wire
        };
        let mut running_wire = raw_base_wire;
        let mut planned_base64 = 0usize;
        let mut planned_blocks = 0usize;
        let mut payload = 0usize;
        let mut pack_lease = Lease::empty(&pool);
        let mut planned = Vec::new();
        let mut stopped_on_memory = false;
        let mut first_media = true;

        for att in unseen {
            let meta = att.meta();
            // Base64 needs no JSON escaping. Measure only the empty block so file
            // URIs and MIME capacities follow the same rules as the real payload.
            let block = media_content_block(meta.kind, &meta.mime, String::new(), &meta.path);
            let summary = attachment_summary(meta.index, &meta.mime, meta.size);
            let receipt = summary.len() + if first_media { "\nAttached: ".len() } else { 2 };
            let wire_delta = crate::lease::json_len(&block)
                .map_err(|err| format!("Cannot measure attachment JSON: {err}."))?
                .saturating_add(meta.base64_len)
                .saturating_add(receipt + 1 + usize::from(first_media)); // comma, escaped newline
            let solo_wire = min_envelope_wire.saturating_add(wire_delta);
            let measure_first = require_progress && planned.is_empty();

            let (step, wire_delta, payload_delta, read_delta) = if action != Action::Kill
                && first_media
                && solo_wire > outbound_limit
            {
                let shown_path = crate::files::path::display_path(&meta.path);
                let warning = format!(
                    "attachment #{} [{}] ({} B, {} base64 B) exceeds the {} B outbound frame limit and was skipped; inspect or transfer {shown_path}",
                    meta.index, meta.mime, meta.size, meta.base64_len, outbound_limit
                );
                let delta = warning.len().saturating_add(64);
                (
                    PlannedAttachment::Degraded {
                        index: meta.index,
                        warning,
                    },
                    delta,
                    delta,
                    0,
                )
            } else {
                let bytes = content_payload_capacity(std::slice::from_ref(&block))
                    .saturating_add(meta.base64_len)
                    .saturating_add(receipt);
                let raw = usize::try_from(meta.size).unwrap_or(usize::MAX);
                let read = raw.saturating_add(meta.base64_len);
                (PlannedAttachment::Select(att), wire_delta, bytes, read)
            };
            let next_wire = running_wire.saturating_add(wire_delta);
            if !measure_first && next_wire.saturating_add(516) > effective_cap {
                break;
            }

            let next_payload = payload.saturating_add(payload_delta);
            let wire = if delivery.http_response {
                0
            } else {
                local_base_wire.saturating_add(next_wire.saturating_sub(raw_base_wire))
            };
            if let PlannedAttachment::Select(att) = &step {
                planned_base64 = planned_base64.saturating_add(att.meta().base64_len);
                planned_blocks += 1;
                if !measure_first && !endpoint_fits(wire, planned_base64, planned_blocks) {
                    stopped_on_memory = true;
                    break;
                }
            }
            // Only earlier blocks coexist with this file's raw and encoded bytes.
            let read_peak = payload.saturating_add(read_delta);
            let output_peak = base_payload
                .saturating_add(next_payload)
                .saturating_add(wire);
            // Leave room for the footer and queue notice. At EOF give a single
            // item a chance to pass final admission without that padding.
            let output_peak = output_peak.saturating_add(1024);
            let peak = read_peak.max(output_peak);
            if pack_lease.try_resize(peak.max(pack_lease.bytes()))
                || (measure_first && pack_lease.try_resize(read_peak.max(next_payload)))
            {
                first_media &= matches!(step, PlannedAttachment::Degraded { .. });
                payload = next_payload;
                running_wire = next_wire;
                planned.push((step, output_peak));
            } else {
                stopped_on_memory = true;
                break;
            }
        }

        if planned.is_empty() && stopped_on_memory && require_progress {
            return Err(attachment_overload());
        }

        if !planned.is_empty() {
            let task_for_pack = Arc::clone(&task);
            packing = tokio::task::spawn_blocking(move || {
                let held = (pack_lease, workspace, read);
                let mut out = Vec::with_capacity(planned.len());
                let mut blocks = Vec::with_capacity(planned.len());
                for (entry, output_peak) in planned {
                    match entry {
                        PlannedAttachment::Degraded { index, warning } => {
                            out.push((PackStep::Degraded { index, warning }, output_peak));
                        }
                        PlannedAttachment::Select(att) => {
                            let meta = att.meta();
                            let shown = crate::files::path::display_path(&meta.path);
                            let mut data = vec![0; meta.size as usize];
                            let read_res = File::open(&meta.path).and_then(|mut file| {
                                file.read_exact(&mut data)?;
                                file.read(&mut [0; 1])
                            });
                            match read_res {
                                Ok(0) => {
                                    let encoded = media::encode_base64(&data);
                                    drop(data);
                                    let block = media_content_block(
                                        meta.kind, &meta.mime, encoded, &meta.path,
                                    );
                                    out.push((
                                        PackStep::Delivered {
                                            index: meta.index,
                                            mime: meta.mime.clone(),
                                            bytes: meta.size,
                                            base64_len: meta.base64_len,
                                            shown_path: shown,
                                        },
                                        output_peak,
                                    ));
                                    blocks.push(block);
                                }
                                Ok(_) => {
                                    return (
                                        Err(format!(
                                            "Cannot read stored attachment {shown}: attachment size changed; read its path directly."
                                        )),
                                        held,
                                    );
                                }
                                Err(_) if task_for_pack.evicted() => break,
                                Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                                    return (
                                        Err(format!(
                                            "Cannot read stored attachment {shown}: attachment size changed; read its path directly."
                                        )),
                                        held,
                                    );
                                }
                                Err(error) => {
                                    return (
                                        Err(format!(
                                            "Cannot read stored attachment {shown}: {error}."
                                        )),
                                        held,
                                    );
                                }
                            }
                        }
                    }
                }
                (Ok((out, blocks)), held)
            });
            let (packed, held) = tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => {
                    return Err(ServiceError::Cancelled(
                        "Cancelled before output was committed; the task keeps running.".into(),
                    ));
                }
                packed = &mut packing => packed.map_err(|error| {
                    format!("Internal failure while encoding attachments: {error}.")
                })?,
            };
            let (pack_lease, packed_workspace, packed_read) = held;
            read = packed_read;
            workspace = packed_workspace;
            (bundle.steps, packed_blocks) = packed?;
            if pack_lease.bytes() > 0 {
                bundle.lease = Some(pack_lease);
            }
        }
    }

    let mut background = match background_with_reclaim(service, ctx, &task, action, || {
        bundle.reclaim(&mut packed_blocks, require_progress)
    }) {
        Ok(background) => Some(background),
        // When the first item and the notice workspace cannot coexist, leave all
        // notices pending. The item must still pass normal frame admission.
        Err(ServiceError::Overload(..)) if require_progress && bundle.steps.len() == 1 => None,
        Err(error) => return Err(error),
    };
    let mut footer = background
        .as_ref()
        .and_then(|bg| bg.value.as_ref())
        .map_or(String::new(), |(line, _)| format!("\n{line}"));
    // Pinned files can still be read after eviction. Only the unhandled tail is lost.
    let evicted_after_read = total_unseen > 0 && !snapshot.evicted && task.evicted();
    const KILL_DEFERRED: &str = "unseen attachment(s) deferred to fit the 8 MiB control reserve or active memory budget; poll taskId without input to retrieve them";
    let update_queued_warning = |bundle: &mut AttachmentBundle, kill_warning: &str| {
        bundle.tail_warnings.clear();
        let remaining = total_unseen.saturating_sub(bundle.steps.len());
        if remaining == 0 || snapshot.evicted {
            return;
        }
        let seen_now = bundle
            .steps
            .last()
            .map_or(initial_seen, |(step, _)| step.index());
        bundle.tail_warnings.push(if evicted_after_read {
            "log evicted under the 4 GiB total limit; remaining stored attachments are unavailable".into()
        } else if action == Action::Kill {
            kill_warning.into()
        } else if seen_now > initial_seen {
            format!("{remaining} attachment(s) remain queued after #{seen_now}; poll taskId without input to retrieve the next batch")
        } else {
            format!("{remaining} attachment(s) remain queued; poll taskId without input to retrieve them")
        });
    };
    update_queued_warning(&mut bundle, KILL_DEFERRED);
    let mut candidate = build_candidate(
        &window_val,
        &bundle,
        &footer,
        active_max_bytes,
        packed_blocks,
    );

    if total_unseen > 0 {
        let mut base64 = bundle
            .steps
            .iter()
            .fold(0usize, |bytes, (step, _)| match step {
                PackStep::Delivered { base64_len, .. } => bytes.saturating_add(*base64_len),
                PackStep::Degraded { .. } => bytes,
            });
        while !bundle.steps.is_empty() {
            let (frame, wire) = frame_lengths(delivery, &candidate)?;
            let decodable = endpoint_fits(wire, base64, candidate.content.len() - 1);
            let available = pool
                .available()
                .saturating_add(bundle.lease.as_ref().map_or(0, Lease::bytes));
            if frame <= effective_cap
                && decodable
                && (action == Action::Kill
                    || result_payload_capacity(&candidate).saturating_add(wire) <= available)
            {
                break;
            }
            let last_required = bundle.steps.len() == 1 && require_progress;
            if last_required
                && !footer.is_empty()
                && !background
                    .as_ref()
                    .is_some_and(|bg| bg.reports_completion(ctx.session))
            {
                // A running task can appear on every poll. Leave its notice pending
                // instead of starving the first attachment or skipping it permanently.
                footer = String::new();
                drop(background.take());
            } else if last_required && footer.is_empty() {
                if frame <= effective_cap {
                    // Memory pressure alone must never turn a queued item into a skip.
                    if !decodable {
                        return Err(attachment_overload());
                    }
                    break;
                }
                let PackStep::Delivered {
                    index,
                    mime,
                    bytes,
                    base64_len,
                    shown_path,
                } = &bundle.steps[0].0
                else {
                    // Admission must reject an oversized skip notice without advancing.
                    break;
                };
                let msg = format!(
                    "attachment #{index} [{mime}] ({bytes} B, {base64_len} base64 B) exceeds the {outbound_limit} B outbound frame limit and was skipped; inspect or transfer {shown_path}"
                );
                bundle.steps[0].0 = PackStep::Degraded {
                    index: *index,
                    warning: msg,
                };
                candidate.content.truncate(1);
                bundle.lease = None;
            } else {
                // The footer or a warning can grow after planning. Remove the
                // excess in one pass without remeasuring every base64 prefix.
                // Keep the old receipts in the estimate plus a queue reminder.
                let mut remaining_wire = wire.saturating_add(256);
                loop {
                    if let Some((PackStep::Delivered { base64_len, .. }, _)) = bundle.steps.pop() {
                        candidate.content.pop();
                        base64 -= base64_len;
                        remaining_wire = remaining_wire.saturating_sub(base64_len);
                    }
                    if decodable
                        || bundle.steps.len() <= 1
                        || endpoint_fits(remaining_wire, base64, candidate.content.len() - 1)
                    {
                        break;
                    }
                }
                if bundle.steps.is_empty() {
                    bundle.lease = None;
                }
            }
            update_queued_warning(&mut bundle, KILL_DEFERRED);
            let blocks = candidate.content.split_off(1);
            drop(candidate);
            candidate = build_candidate(&window_val, &bundle, &footer, active_max_bytes, blocks);
            if matches!(bundle.steps.as_slice(), [(PackStep::Degraded { .. }, _)]) {
                break;
            }
        }
    }

    let mut lease = match admit_mcp_frame(
        ctx,
        delivery,
        action,
        &task,
        &candidate,
        &mut bundle.lease,
    ) {
        Ok(lease) => lease,
        Err(ServiceError::Overload(..)) if action == Action::Kill && !bundle.steps.is_empty() => {
            candidate.content.truncate(1);
            bundle.steps.clear();
            bundle.lease = None;
            update_queued_warning(
                &mut bundle,
                "unseen attachment(s) deferred because active media memory is full; poll taskId without input to retrieve them",
            );
            let blocks = candidate.content.split_off(1);
            drop(candidate);
            candidate = build_candidate(&window_val, &bundle, &footer, active_max_bytes, blocks);
            admit_mcp_frame(ctx, delivery, action, &task, &candidate, &mut None)?
        }
        Err(err) => return Err(err),
    };
    drop(window_val);
    drop(script);
    let result = retain_text_result(candidate, workspace, &mut lease, launch, &task)?;
    delivery.before_commit(ctx, action)?;
    let (candidate, payload_owner) = result;
    read.commit(
        report,
        ReadDelivery::Agent(next_seen_pty_risk),
        bundle.steps.last().map(|(step, _)| step.index()),
        || {
            if let Some(background) = background {
                commit_background(ctx.session, background);
            }
        },
    );
    let meta = TaskMeta {
        bare_task_id: task.id.clone(),
        log_path: crate::files::path::display_path(&task.log_path),
    };
    Ok((candidate, lease, Some(meta), payload_owner))
}

async fn render_transcript_agent(
    service: &Service,
    prepared: PreparedTranscript,
    ctx: &ExecContext<'_>,
    delivery: &AgentDelivery<'_>,
) -> Result<
    (
        CallToolResult,
        Option<Lease>,
        Option<TaskMeta>,
        crate::lease::Owner,
    ),
    ServiceError,
> {
    let read;
    let workspace;
    let PreparedTranscript {
        workspace: w,
        report,
        window,
        transcript_path,
        transcript_lines,
        final_lines,
        first_line,
        transcript_incomplete: _,
        transcript_error: _,
        transcript_warnings,
        task,
        view,
        read: r,
    } = prepared;
    read = r;
    workspace = w;

    let launch = ctx.launch();
    let snapshot = &report.metadata.value;
    let task_reader = &report.reader;
    let transcript_note = format!(
        " · transcript {transcript_lines} lines, final through {final_lines}; this read starts at line {first_line} · {transcript_path}",
    );
    let mut status_with_log = status_line(&task, snapshot, task_reader, true, None, None);
    status_with_log.push_str(&transcript_note);
    let mut status_no_log = status_line(&task, snapshot, task_reader, false, None, None);
    status_no_log.push_str(&transcript_note);
    let (pty_warning, next_seen_pty_risk) =
        reader_pty_warning(snapshot.pty_input_risk, read.input_state(), None);
    let mut warnings_list = task_warnings_for_agent(snapshot);
    if let Some(warning) = pty_warning {
        warnings_list.push(warning.to_owned());
    }
    warnings_list.extend(transcript_warnings);
    if let Some(enc_warn) = encoding_warning(&window) {
        warnings_list.push(enc_warn);
    }
    let warnings = warning_text(&warnings_list);
    let background = background(service, ctx, &task, Action::Transcript)?;
    let footer = background
        .value
        .as_ref()
        .map_or(String::new(), |(line, _)| format!("\n{line}"));
    let text = layout(
        &window,
        StatusLines {
            with_log: status_with_log,
            without_log: status_no_log,
            snapshot,
            fresh: task_reader.is_fresh(),
        },
        &footer,
        view.max_bytes,
        "(no transcript lines since the last read)",
    );
    let candidate = success(text, task_io_ok(snapshot), &warnings);
    let mut lease = admit_mcp_frame(
        ctx,
        delivery,
        Action::Transcript,
        &task,
        &candidate,
        &mut None,
    )?;
    drop(window);
    let result = retain_text_result(candidate, workspace, &mut lease, launch, &task)?;
    delivery.before_commit(ctx, Action::Transcript)?;
    let (candidate, payload_owner) = result;
    read.commit(
        report,
        ReadDelivery::Agent(next_seen_pty_risk),
        None,
        || commit_background(ctx.session, background),
    );
    let meta = TaskMeta {
        bare_task_id: task.id.clone(),
        log_path: crate::files::path::display_path(&task.log_path),
    };
    Ok((candidate, lease, Some(meta), payload_owner))
}

async fn render_screen_agent(
    service: &Service,
    prepared: PreparedScreen,
    ctx: &ExecContext<'_>,
    delivery: &AgentDelivery<'_>,
) -> Result<
    (
        CallToolResult,
        Option<Lease>,
        Option<TaskMeta>,
        crate::lease::Owner,
    ),
    ServiceError,
> {
    let read;
    let workspace;
    let PreparedScreen {
        workspace: w,
        mut report,
        screen_rows,
        cols,
        rows_count,
        cursor,
        window,
        action,
        task,
        view,
        input_receipt,
        read: r,
    } = prepared;
    read = r;
    workspace = w;

    let launch = ctx.launch();
    let snapshot = &report.metadata.value;
    let task_reader = &report.reader;
    let (pty_warning, next_seen_pty_risk) =
        reader_pty_warning(snapshot.pty_input_risk, read.input_state(), input_receipt);
    let mut warnings_list = task_warnings_for_agent(snapshot);
    if let Some(warning) = pty_warning {
        warnings_list.push(warning.to_owned());
    }
    if let Some(warning) = report
        .startup_warning
        .as_mut()
        .and_then(ProbeWarning::message)
    {
        warnings_list.push(warning.to_owned());
    }
    if let Some(enc_warn) = encoding_warning(&window) {
        warnings_list.push(enc_warn);
    }
    let warnings = warning_text(&warnings_list);
    let background = background(service, ctx, &task, action)?;
    let footer = background
        .value
        .as_ref()
        .map_or(String::new(), |(line, _)| format!("\n{line}"));
    let (row, col) = (cursor.0 + 1, cursor.1 + 1);
    let screen_note = format!(
        "{} · screen {cols}x{rows_count}, cursor row {row} col {col}",
        wait_note(read.screen_wait(), view.conditions),
    );
    let room = view.max_bytes;
    let full_len =
        screen_rows.iter().map(String::len).sum::<usize>() + screen_rows.len().saturating_sub(1);
    let need_log = needs_log_in_status(snapshot, 0, None) || full_len > room;
    let mut status = status_line(&task, snapshot, task_reader, need_log, None, input_receipt);
    status.push_str(&screen_note);
    if task_reader.is_fresh() {
        status.push_str(NEW_READER_NOTE);
    }
    let (body, _, _) = output::fit_screen_rows(&screen_rows, room, true);
    let shown = if body.is_empty() && room >= "(blank screen)".len() {
        "(blank screen)"
    } else {
        &body
    };
    let text = format!("{shown}\n\n{status}{footer}");
    let candidate = success(text, task_io_ok(snapshot), &warnings);
    let mut lease = admit_mcp_frame(ctx, delivery, action, &task, &candidate, &mut None)?;
    drop(window);
    drop(body);
    drop(screen_rows);
    let result = retain_text_result(candidate, workspace, &mut lease, launch, &task)?;
    delivery.before_commit(ctx, action)?;
    let (candidate, payload_owner) = result;
    read.commit(
        report,
        ReadDelivery::Agent(next_seen_pty_risk),
        None,
        || commit_background(ctx.session, background),
    );
    let meta = TaskMeta {
        bare_task_id: task.id.clone(),
        log_path: crate::files::path::display_path(&task.log_path),
    };
    Ok((candidate, lease, Some(meta), payload_owner))
}

struct StatusLines<'a> {
    with_log: String,
    without_log: String,
    snapshot: &'a Snapshot,
    fresh: bool,
}

fn layout(
    window: &Window,
    status: StatusLines<'_>,
    footer: &str,
    max_bytes: usize,
    empty: &str,
) -> String {
    let StatusLines {
        with_log,
        without_log,
        snapshot,
        fresh,
    } = status;
    let cut_lines = window.cut_lines;
    let omitted = window.omitted;
    let mut status = if needs_log_in_status(snapshot, cut_lines, omitted) {
        with_log
    } else {
        without_log
    };
    if let Some((first, last)) = omitted {
        status.push_str(&format!(
            " · {} lines omitted: {} lines {first}-{last}",
            last - first + 1,
            window.source
        ));
    }
    if fresh {
        status.push_str(NEW_READER_NOTE);
    }
    let body = if window.is_empty() {
        if empty.len() <= max_bytes { empty } else { "" }
    } else {
        window.text.as_str()
    };
    let mut text = String::with_capacity(body.len() + status.len() + footer.len() + 2);
    text.push_str(body);
    text.push_str("\n\n");
    text.push_str(&status);
    text.push_str(footer);
    text
}

pub(super) fn status_line(
    task: &Task,
    snapshot: &Snapshot,
    reader: &Reader,
    include_log: bool,
    script: Option<&ScriptReport>,
    input_receipt: Option<PollInputReceipt>,
) -> String {
    let state = match snapshot.exit_code {
        Some(code) if snapshot.state == "exited" => format!("exited {code}"),
        Some(code) => format!("{} (exit {code})", snapshot.state),
        None => snapshot.state.to_string(),
    };
    let mut line = format!(
        "[{state}] {} · {:.1}s · {} lines",
        reader.handle(&task.id),
        snapshot.elapsed.as_secs_f64(),
        snapshot.lines,
    );
    append_input_status(
        &mut line,
        input_receipt,
        snapshot.state == "running" && !task.is_script(),
        task.pty,
        snapshot.stdin_open,
    );
    if include_log {
        line.push_str(&format!(
            " · log {}",
            crate::files::path::display_path(&task.log_path)
        ));
    }
    if snapshot.state == "running" {
        line.push_str(" · poll to continue, kill to stop");
    }
    if snapshot.expired {
        line.push_str(" · killed by killAfterMs");
    }
    if snapshot.kept {
        let names = held_members_text(snapshot);
        line.push_str(&match &snapshot.kill_error {
            Some(error) => format!(" · could not end {names}: {error}; kill retries"),
            None => format!(" · keeps {names} running; kill ends them"),
        });
    } else if snapshot.tree_ended {
        line.push_str(" · kept processes ended");
    } else if !snapshot.leftovers.is_empty() && !task.keep {
        line.push_str(&format!(
            " · ended with bash: {}; start with keepTree: true to keep them",
            members(&snapshot.leftovers)
        ));
    }
    if snapshot.forced_end {
        line.push_str(" · root forced after 5 s exit grace");
    }
    if let Some(report) = script {
        if snapshot.state == "killed" {
            line.push_str(&format!(
                " · cancelled {} pending call(s) only; ",
                report.cancelled_calls.len()
            ));
            if report.running.is_empty() {
                line.push_str("tasks started with exec keep running");
            } else {
                line.push_str(&format!(
                    "tasks it started keep running: {}; stop each with exec kill",
                    task_handles(&report.running)
                ));
            }
        } else if snapshot.state != "running" && !report.running.is_empty() {
            line.push_str(&format!(
                " · tasks it started still running: {}",
                task_handles(&report.running)
            ));
        }
        if snapshot.state != "running" && report.running.len() > 3 {
            line.push_str(&format!(
                "; list active with exec list parentTaskId=\"{}\" state=\"active\"",
                task.id
            ));
        }
        if let Some(session) = &report.session {
            match session {
                crate::tasks::script::ReplSessionReport::Committed(id) => {
                    line.push_str(&format!(" · session {id}"));
                }
                crate::tasks::script::ReplSessionReport::RolledBack(id) => {
                    line.push_str(&format!(" · session {id} (rolled back)"));
                }
            }
        }
    }
    line
}

pub(super) fn append_input_status(
    line: &mut String,
    input_receipt: Option<PollInputReceipt>,
    show_stdin: bool,
    pty: bool,
    stdin_open: bool,
) {
    if let Some(r) = input_receipt {
        if r.pty {
            let key_label = if r.keys_sent == 1 { "key" } else { "keys" };
            match (r.input_bytes, r.keys_sent) {
                (Some(n), 0) => line.push_str(&format!(" · sent {n} B")),
                (None, k) if k > 0 => line.push_str(&format!(" · sent {k} {key_label}")),
                (Some(n), k) if k > 0 => line.push_str(&format!(" · sent {n} B + {k} {key_label}")),
                _ => {}
            }
        } else {
            match (r.input_bytes, r.eof_sent) {
                (Some(n), false) => line.push_str(&format!(" · wrote {n} B")),
                (Some(n), true) => line.push_str(&format!(" · wrote {n} B, eof")),
                (None, true) => line.push_str(" · eof"),
                (None, false) => {}
            }
        }
    }
    if show_stdin {
        line.push_str(if pty {
            " · stdin: pty"
        } else if stdin_open {
            " · stdin: open"
        } else {
            " · stdin: closed"
        });
    }
}

fn task_handles(handles: &[String]) -> String {
    let mut text = handles
        .iter()
        .take(3)
        .cloned()
        .collect::<Vec<_>>()
        .join(", ");
    if handles.len() > 3 {
        text.push_str(&format!(" and {} more", handles.len() - 3));
    }
    text
}
