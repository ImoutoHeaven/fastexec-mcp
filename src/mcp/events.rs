use super::leases::RequestLeases;
use super::server::{Backend, Server, client_name};
use crate::events;
use crate::ipc;
use crate::lease;
use rmcp::RoleServer;
use rmcp::service::RequestContext;

pub(crate) fn decode_mcp_header_value(raw: &str) -> Option<String> {
    use base64::Engine as _;
    if let Some(rest) = raw.strip_prefix("=?base64?") {
        let encoded = rest.strip_suffix("?=")?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        return String::from_utf8(bytes).ok();
    }
    if raw.is_empty()
        || raw.starts_with(' ')
        || raw.ends_with(' ')
        || !raw.bytes().all(|b| (0x20..=0x7E).contains(&b))
    {
        return None;
    }
    Some(raw.to_owned())
}

fn reject_unexpected_mcp_name_header(
    context: &RequestContext<RoleServer>,
) -> Result<(), rmcp::ErrorData> {
    let Some(parts) = context.extensions.get::<::http::request::Parts>() else {
        return Ok(());
    };
    if parts.headers.get_all("mcp-name").iter().next().is_some() {
        return Err(rmcp::ErrorData::header_mismatch(
            "events/list does not accept Mcp-Name header",
            None,
        ));
    }
    Ok(())
}

/// Validates the HTTP `Mcp-Name` header against `params.name` (supporting `=?base64?...?=`
/// decoding). Missing header is allowed; duplicate, malformed, or mismatched headers return
/// `ErrorData::header_mismatch` (HTTP 400 / -32020).
fn validate_mcp_name_header(
    context: &RequestContext<RoleServer>,
    expected_name: &str,
) -> Result<(), rmcp::ErrorData> {
    let Some(parts) = context.extensions.get::<::http::request::Parts>() else {
        return Ok(());
    };
    let mut values = parts.headers.get_all("mcp-name").iter();
    let Some(raw_header) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(rmcp::ErrorData::header_mismatch(
            "duplicate Mcp-Name header is not allowed",
            None,
        ));
    }
    let raw_str = raw_header.to_str().map_err(|_| {
        rmcp::ErrorData::header_mismatch("Mcp-Name header is not valid ASCII", None)
    })?;
    let decoded = decode_mcp_header_value(raw_str)
        .ok_or_else(|| rmcp::ErrorData::header_mismatch("Mcp-Name header is malformed", None))?;
    if decoded != expected_name {
        return Err(rmcp::ErrorData::header_mismatch(
            format!("Mcp-Name header ({decoded:?}) does not match params.name ({expected_name:?})"),
            None,
        ));
    }
    Ok(())
}

pub(super) fn build_event_notification(
    method: &str,
    params: serde_json::Value,
    subscription_id: &rmcp::model::RequestId,
) -> rmcp::model::ServerNotification {
    let mut notif = rmcp::model::CustomNotification::new(method, Some(params));
    rmcp::model::GetMeta::get_meta_mut(&mut notif).set_subscription_id(subscription_id.clone());
    rmcp::model::ServerNotification::CustomNotification(notif)
}

pub(crate) fn event_error_payload(error: ipc::IpcEventError) -> serde_json::Value {
    events::value_object([("error", error.into())])
}

pub(super) async fn send_event_notification(
    context: &RequestContext<RoleServer>,
    method: &str,
    params: lease::Owned<serde_json::Value>,
    subscription_id: &rmcp::model::RequestId,
    metadata: &lease::Owner,
) -> bool {
    use rmcp::model::GetExtensions;

    let lease::Owned { value, owner } = params;
    let mut notification = build_event_notification(method, value, subscription_id);
    // The peer may keep this notification queued after the request is cancelled.
    notification
        .extensions_mut()
        .insert(lease::Owner::new((owner, metadata.clone())));
    tokio::select! {
        biased;
        _ = context.ct.cancelled() => false,
        sent = context.peer.send_notification(notification) => sent.is_ok(),
    }
}

fn stream_complete_result(subscription_id: &rmcp::model::RequestId) -> rmcp::model::CustomResult {
    let id_value = serde_json::to_value(subscription_id).unwrap_or(serde_json::Value::Null);
    rmcp::model::CustomResult::new(events::value_object([
        (
            "resultType",
            serde_json::Value::String("complete".to_owned()),
        ),
        (
            "_meta",
            events::value_object([("io.modelcontextprotocol/subscriptionId", id_value)]),
        ),
    ]))
}

impl Server {
    fn local_event_error(
        &self,
        context: &RequestContext<RoleServer>,
        err: events::EventError,
    ) -> rmcp::ErrorData {
        let message_bytes = match &err {
            events::EventError::InvalidParams(message)
            | events::EventError::NotFound { message, .. }
            | events::EventError::Forbidden(message)
            | events::EventError::ResourceExhausted { message, .. } => message.capacity(),
        };
        let Some(held) = self
            .pools()
            .1
            .try_acquire(message_bytes.saturating_add(256))
        else {
            return rmcp::ErrorData::new(
                rmcp::model::ErrorCode(-32025),
                "Server active memory budget is full while preparing the event error",
                None,
            );
        };
        self.deliver_event_error(
            context,
            lease::Owned::new(err.into(), lease::Owner::new(held)),
        )
    }

    fn deliver_event_error(
        &self,
        context: &RequestContext<RoleServer>,
        error: lease::Owned<ipc::IpcEventError>,
    ) -> rmcp::ErrorData {
        let error =
            error.map(|e| rmcp::ErrorData::new(rmcp::model::ErrorCode(e.code), e.message, e.data));
        // An error may itself report a failed frame reservation. Keep its owner
        // queued and let the stdio encoder admit the error line once.
        match self.queue_event_reply(context, &error.owner, None) {
            Ok(()) => error.value,
            Err(cancelled) => cancelled,
        }
    }

    fn deliver_event_response(
        &self,
        context: &RequestContext<RoleServer>,
        response: lease::Owned<serde_json::Value>,
    ) -> Result<rmcp::model::CustomResult, rmcp::ErrorData> {
        let result = response.map(rmcp::model::CustomResult::new);
        if self.stdio_leases.is_none() {
            return Ok(result.value);
        }

        // The stdio encoder holds the projection and the complete JSON-RPC line together.
        let message =
            rmcp::model::JsonRpcMessage::<(), _, ()>::response(&result.value, context.id.clone());
        let (pool, control) = self.pools();
        let Ok(Some(outbound)) = RequestLeases::reserve_stdio_frame(&message, pool, control) else {
            drop(result);
            let error = ipc::IpcEventError::memory_full(
                pool,
                control,
                "Server active memory budget is full while preparing the event response",
            );
            return Err(self.deliver_event_error(context, error));
        };
        self.queue_event_reply(context, &result.owner, Some(outbound))?;
        Ok(result.value)
    }

    fn queue_event_reply(
        &self,
        context: &RequestContext<RoleServer>,
        owner: &lease::Owner,
        outbound: Option<lease::Lease>,
    ) -> Result<(), rmcp::ErrorData> {
        let Some(stdio) = self.stdio_leases.as_deref() else {
            return Ok(());
        };
        let empty = || lease::Lease::empty(self.pools().0);
        stdio
            .register_response(
                context.id.clone(),
                &context.ct,
                empty(),
                outbound.unwrap_or_else(empty),
                owner.clone(),
            )
            .map_err(|_| {
                rmcp::ErrorData::internal_error("Cancelled before the response was queued.", None)
            })
    }

    pub(super) async fn handle_events_list(
        &self,
        params: Option<serde_json::Value>,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CustomResult, rmcp::ErrorData> {
        reject_unexpected_mcp_name_header(&context)?;
        if let Some(value) = params
            && !value.is_object()
            && !value.is_null()
        {
            return Err(rmcp::ErrorData::invalid_params(
                "events/list params must be an object",
                None,
            ));
        }
        let result = match &self.backend {
            Backend::Local { service, .. } => service
                .event_bus()
                .list_event_types()
                .map_err(|err| self.local_event_error(&context, err))?,
            Backend::Daemon(endpoint) => endpoint
                .events_list(&client_name(&context), context.ct.clone())
                .await
                .map_err(|error| self.deliver_event_error(&context, error))?,
        };
        self.deliver_event_response(&context, result.map(serde_json::Value::from))
    }

    pub(super) async fn handle_events_poll(
        &self,
        params: Option<serde_json::Value>,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CustomResult, rmcp::ErrorData> {
        let Some(raw) = params else {
            return Err(rmcp::ErrorData::invalid_params(
                "events/poll requires params with `name`",
                None,
            ));
        };
        let poll_req: events::PollRequest = serde_json::from_value(raw)
            .map_err(|e| rmcp::ErrorData::invalid_params(format!("invalid params: {e}"), None))?;
        validate_mcp_name_header(&context, &poll_req.name)?;

        let response = match &self.backend {
            Backend::Local { service, .. } => {
                let caller_session = self.session(&context).ok().map(|s| s.id.clone());
                service
                    .event_bus()
                    .poll(poll_req, caller_session.as_deref())
                    .map_err(|err| self.local_event_error(&context, err))?
            }
            Backend::Daemon(endpoint) => endpoint
                .events_poll(&client_name(&context), poll_req, context.ct.clone())
                .await
                .map_err(|error| self.deliver_event_error(&context, error))?,
        };
        self.deliver_event_response(&context, response.map(serde_json::Value::from))
    }

    pub(crate) async fn handle_events_stream(
        &self,
        params: Option<serde_json::Value>,
        context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::CustomResult, rmcp::ErrorData> {
        let Some(raw) = params else {
            return Err(rmcp::ErrorData::invalid_params(
                "events/stream requires params with name",
                None,
            ));
        };
        let sub_req: events::SubscribeRequest = serde_json::from_value(raw)
            .map_err(|e| rmcp::ErrorData::invalid_params(format!("invalid params: {e}"), None))?;
        validate_mcp_name_header(&context, &sub_req.name)?;
        let (pool, control) = self.pools();
        // Fixed metadata covers subscription ID copies, cursors, and terminal error envelopes.
        let metadata_bytes = lease::json_len(&(&sub_req, &context.id))
            .unwrap_or(usize::MAX)
            .saturating_mul(3)
            .saturating_add(2048);
        let metadata = lease::Owner::new(pool.try_acquire(metadata_bytes).ok_or_else(|| {
            let error = ipc::IpcEventError::memory_full(
                pool,
                control,
                "Server active memory budget is full while preparing event subscription",
            );
            self.deliver_event_error(&context, error)
        })?);
        let sub_id = context.id.clone();
        let complete = || {
            // The completion copies the subscription ID even after notifications drain.
            // On cancellation rmcp discards this reply, but the handler still completes.
            let _ = self.queue_event_reply(&context, &metadata, None);
            Ok(stream_complete_result(&sub_id))
        };
        let terminated = |error| lease::Owned::new(event_error_payload(error), metadata.clone());
        match &self.backend {
            Backend::Local { service, .. } => {
                let _guard = service
                    .event_bus()
                    .try_acquire_stream()
                    .map_err(|err| self.local_event_error(&context, err))?;
                let caller_session = self.session(&context).ok().map(|s| s.id.clone());
                let mut sub = service
                    .event_bus()
                    .subscribe(sub_req, caller_session.as_deref())
                    .map_err(|err| self.local_event_error(&context, err))?;
                let initial = sub
                    .initial_active()
                    .map_err(|err| self.local_event_error(&context, err))?
                    .map(serde_json::Value::from);
                if !send_event_notification(
                    &context,
                    "notifications/events/active",
                    initial,
                    &sub_id,
                    &metadata,
                )
                .await
                {
                    return complete();
                }

                let heartbeat = std::time::Duration::from_millis(sub.heartbeat_ms());
                let sleep = tokio::time::sleep(heartbeat);
                tokio::pin!(sleep);
                loop {
                    tokio::select! {
                        biased;
                        _ = context.ct.cancelled() => {
                            return complete();
                        }
                        item = sub.next() => {
                            match item {
                                Ok(Some(lease::Owned { value, owner })) => {
                                    let (method, payload) = match value {
                                        events::StreamItem::Active(active) => ("notifications/events/active", active.into()),
                                        events::StreamItem::Event(event) => ("notifications/events/event", event.into()),
                                    };
                                    if !send_event_notification(&context, method, lease::Owned::new(payload, owner), &sub_id, &metadata).await {
                                        return complete();
                                    }
                                    sleep.as_mut().reset(tokio::time::Instant::now() + heartbeat);
                                }
                                end => {
                                    let error = match end {
                                        Err(error) => error.into(),
                                        Ok(None) => ipc::IpcEventError {
                                            code: -32000,
                                            message: "event bus closed".to_owned(),
                                            data: None,
                                        },
                                        Ok(Some(_)) => unreachable!(),
                                    };
                                    send_event_notification(&context, "notifications/events/terminated", terminated(error), &sub_id, &metadata).await;
                                    return complete();
                                }
                            }
                        }
                        _ = &mut sleep => {
                            let cursor = match sub.current_cursor() {
                                Ok(cursor) => cursor,
                                Err(error) => {
                                    send_event_notification(&context, "notifications/events/terminated", terminated(error.into()), &sub_id, &metadata).await;
                                    return complete();
                                }
                            };
                            let payload = cursor.map(|cursor| events::value_object([("cursor", serde_json::Value::String(cursor))]));
                            if !send_event_notification(&context, "notifications/events/heartbeat", payload, &sub_id, &metadata).await {
                                return complete();
                            }
                            sleep.as_mut().reset(tokio::time::Instant::now() + heartbeat);
                        }
                    }
                }
            }
            Backend::Daemon(endpoint) => {
                let client = client_name(&context);
                let (initial, mut stream) = endpoint
                    .events_stream(&client, sub_req, context.ct.clone())
                    .await
                    .map_err(|error| self.deliver_event_error(&context, error))?;

                if !send_event_notification(
                    &context,
                    "notifications/events/active",
                    initial.map(serde_json::Value::from),
                    &sub_id,
                    &metadata,
                )
                .await
                {
                    stream.cancel().await;
                    return complete();
                }

                let mut terminated_sent = false;
                loop {
                    tokio::select! {
                        biased;
                        _ = context.ct.cancelled() => {
                            stream.cancel().await;
                            return complete();
                        }
                        frame = stream.next() => {
                            let Some((frame, held)) = frame else {
                                if !terminated_sent {
                                    let error = if stream.overflowed() {
                                        ipc::IpcEventError {
                                            code: -32025,
                                            message:
                                                "endpoint event stream queue full due to slow consumer"
                                                    .to_owned(),
                                            data: None,
                                        }
                                    } else if stream.link_closed() {
                                        ipc::IpcEventError {
                                            code: -32000,
                                            message: "daemon connection closed".to_owned(),
                                            data: None,
                                        }
                                    } else {
                                        ipc::IpcEventError {
                                            code: -32025,
                                            message: "endpoint active memory budget full during event stream".to_owned(),
                                            data: None,
                                        }
                                    };
                                    send_event_notification(
                                        &context,
                                        "notifications/events/terminated",
                                        terminated(error),
                                        &sub_id,
                                        &metadata,
                                    )
                                    .await;
                                }
                                stream.cancel().await;
                                return complete();
                            };
                            let owned = lease::Owned::new(frame, lease::Owner::new(held));
                            let (method, payload) = match owned.value {
                                ipc::EventWireFrame::Active(active) => {
                                    ("notifications/events/active", active.into())
                                }
                                ipc::EventWireFrame::Event(event) => {
                                    ("notifications/events/event", event.into())
                                }
                                ipc::EventWireFrame::Heartbeat { cursor } => {
                                    let payload = events::value_object([(
                                        "cursor",
                                        serde_json::Value::String(cursor),
                                    )]);
                                    ("notifications/events/heartbeat", payload)
                                }
                                ipc::EventWireFrame::Error(error) => {
                                    ("notifications/events/error", event_error_payload(error))
                                }
                                ipc::EventWireFrame::Terminated(error) => {
                                    terminated_sent = true;
                                    (
                                        "notifications/events/terminated",
                                        event_error_payload(error),
                                    )
                                }
                                ipc::EventWireFrame::Complete => {
                                    return complete();
                                }
                                ipc::EventWireFrame::ListResult(_)
                                | ipc::EventWireFrame::PollResult(_) => continue,
                            };
                            if !send_event_notification(
                                &context,
                                method,
                                lease::Owned::new(payload, owned.owner),
                                &sub_id,
                                &metadata,
                            )
                            .await
                            {
                                stream.cancel().await;
                                return complete();
                            }
                        }
                    }
                }
            }
        }
    }
}
