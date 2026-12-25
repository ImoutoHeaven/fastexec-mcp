//! Bounded in-memory event bus for MCP Events (`task.exited` and `external.event`).

use crate::id;
use crate::lease::{self, BytePool, Lease, Owned, Owner};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::{RecvError, TryRecvError};

pub const EVENT_TASK_EXITED: &str = "task.exited";
pub const EVENT_EXTERNAL: &str = "external.event";

pub const DEFAULT_MAX_EVENTS: usize = 4096;
pub const DEFAULT_MAX_BYTES: usize = 8 << 20;
pub const MAX_EXTERNAL_EVENT_BYTES: usize = 64 * 1024;
pub const MAX_POLL_EVENTS: usize = 64;
pub const MAX_SESSION_CURSORS: usize = 4096;
pub const MAX_EVENT_STREAMS: usize = 64;
pub const POLL_NEXT_ACTIVE_MS: u64 = 2000;
pub const POLL_NEXT_IDLE_MS: u64 = 5000;
pub const DEFAULT_HEARTBEAT_MS: u64 = 30_000;
pub const MIN_HEARTBEAT_MS: u64 = 5_000;
pub const MAX_HEARTBEAT_MS: u64 = 30_000;
const DEFAULT_BROADCAST_CAPACITY: usize = 1024;
const ENTRY_FIXED_OVERHEAD: usize = std::mem::size_of::<EventRecord>() + 128;
const OUTPUT_FIXED_BYTES: usize = lease::json_object_storage_bytes(7) + 512;
const CATALOG_WORKSPACE_BYTES: usize = 32 << 10;
const DEDUP_FIXED_OVERHEAD: usize = 128;
const MAX_SUMMARY_LABEL_CHARS: usize = 48;
const MAX_SUMMARY_GROUPS: usize = 3;

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64)
}

/// Formats UTC epoch milliseconds as RFC 3339 (`YYYY-MM-DDTHH:MM:SS.mmmZ`).
fn format_rfc3339_ms(unix_ms: u64) -> String {
    let total_secs = unix_ms / 1000;
    let millis = unix_ms % 1000;
    let days = (total_secs / 86_400) as i64;
    let secs_of_day = total_secs % 86_400;
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm avoids a datetime dependency.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(month <= 2);

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EventError {
    InvalidParams(String),
    NotFound {
        kind: &'static str,
        message: String,
    },
    Forbidden(String),
    ResourceExhausted {
        limit: &'static str,
        max: usize,
        message: String,
    },
}

impl EventError {
    pub fn code(&self) -> i32 {
        match self {
            Self::InvalidParams(_) => -32602,
            Self::NotFound { .. } => -32023,
            Self::Forbidden(_) => -32024,
            Self::ResourceExhausted { .. } => -32025,
        }
    }

    pub fn data(&self) -> Option<Value> {
        match self {
            Self::NotFound { kind, .. } => Some(json!({ "kind": kind })),
            Self::ResourceExhausted { limit, max, .. } => {
                Some(json!({ "limit": limit, "max": max }))
            }
            Self::InvalidParams(_) | Self::Forbidden(_) => None,
        }
    }
}

impl std::fmt::Display for EventError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParams(msg)
            | Self::NotFound { message: msg, .. }
            | Self::Forbidden(msg)
            | Self::ResourceExhausted { message: msg, .. } => f.write_str(msg),
        }
    }
}

impl std::error::Error for EventError {}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EventTypeDescriptor {
    pub name: Cow<'static, str>,
    pub description: Cow<'static, str>,
    pub delivery: Vec<Cow<'static, str>>,
    pub input_schema: Value,
    pub payload_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct EventsListResult {
    pub result_type: Cow<'static, str>,
    pub events: Vec<EventTypeDescriptor>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskExitedInput {
    pub task_id: String,
    pub session_id: Option<String>,
    pub state: String,
    pub exit_code: Option<i32>,
    pub expired: bool,
    pub kept_processes: u64,
    pub tree_ended: bool,
    pub log_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExternalEventInput {
    /// Optional explicit event type; external callers may only emit `external.event`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_type: Option<String>,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    pub name: String,
    pub event_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PublishResult {
    pub event_id: String,
    pub cursor: String,
    pub deduplicated: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PollRequest {
    pub name: String,
    #[serde(default)]
    pub arguments: Option<Value>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub max_events: Option<usize>,
}

/// Event item returned inside `events/poll` (`events[]` intentionally omits `cursor`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PolledEvent {
    pub event_id: String,
    pub name: String,
    pub timestamp: String,
    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct PollResponse {
    pub result_type: Cow<'static, str>,
    pub events: Vec<PolledEvent>,
    pub cursor: String,
    pub truncated: bool,
    pub has_more: bool,
    pub next_poll_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SubscribeRequest {
    pub name: String,
    #[serde(default)]
    pub arguments: Option<Value>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub max_age_ms: Option<u64>,
    #[serde(default)]
    pub heartbeat_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ActiveNotice {
    pub cursor: String,
    pub truncated: bool,
    pub heartbeat_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StreamEvent {
    pub event_id: String,
    pub name: String,
    pub timestamp: String,
    pub data: Value,
    pub cursor: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum StreamItem {
    Active(ActiveNotice),
    Event(StreamEvent),
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum TaskScope {
    #[default]
    All,
    Session,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct TaskExitedArgs {
    task_id: Option<String>,
    #[serde(default)]
    scope: TaskScope,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ExternalEventArgs {
    source: Option<String>,
    topic: Option<String>,
    name: Option<String>,
}

#[derive(Debug, Clone)]
enum EventFilter {
    TaskExited {
        task_id: Option<String>,
        scope_session: Option<String>,
    },
    External {
        source: Option<String>,
        topic: Option<String>,
        name: Option<String>,
    },
}

impl EventFilter {
    fn parse(
        name: &str,
        arguments: Option<Value>,
        caller_session: Option<&str>,
    ) -> Result<Self, EventError> {
        let args = arguments.unwrap_or_else(|| json!({}));
        match name {
            EVENT_TASK_EXITED => {
                let parsed: TaskExitedArgs = serde_json::from_value(args)
                    .map_err(|e| EventError::InvalidParams(format!("invalid arguments: {e}")))?;
                let scope_session = match parsed.scope {
                    TaskScope::All => None,
                    TaskScope::Session => {
                        let session = caller_session.ok_or_else(|| {
                            EventError::InvalidParams(
                                "scope \"session\" requires an active session".to_owned(),
                            )
                        })?;
                        Some(session.to_owned())
                    }
                };
                Ok(Self::TaskExited {
                    task_id: parsed.task_id,
                    scope_session,
                })
            }
            EVENT_EXTERNAL => {
                let parsed: ExternalEventArgs = serde_json::from_value(args)
                    .map_err(|e| EventError::InvalidParams(format!("invalid arguments: {e}")))?;
                Ok(Self::External {
                    source: parsed.source,
                    topic: parsed.topic,
                    name: parsed.name,
                })
            }
            other => Err(EventError::NotFound {
                kind: "event",
                message: format!("unknown event type {other:?}"),
            }),
        }
    }

    fn matches(&self, record: &EventRecord) -> bool {
        match (self, &record.meta) {
            (
                Self::TaskExited {
                    task_id,
                    scope_session,
                },
                EventMeta::TaskExited {
                    task_id: rec_task_id,
                    session_id: rec_session,
                },
            ) => {
                task_id.as_deref().is_none_or(|want| want == rec_task_id)
                    && scope_session
                        .as_deref()
                        .is_none_or(|want| rec_session.as_deref() == Some(want))
            }
            (
                Self::External {
                    source,
                    topic,
                    name,
                },
                EventMeta::External {
                    source: rec_source,
                    topic: rec_topic,
                    upstream_name: rec_name,
                    ..
                },
            ) => {
                source.as_deref().is_none_or(|want| want == rec_source)
                    && topic
                        .as_deref()
                        .is_none_or(|want| rec_topic.as_deref() == Some(want))
                    && name.as_deref().is_none_or(|want| want == rec_name)
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone)]
enum EventMeta {
    TaskExited {
        task_id: String,
        session_id: Option<String>,
    },
    External {
        source: String,
        topic: Option<String>,
        upstream_name: String,
        event_id: String,
    },
}

#[derive(Debug)]
struct EventRecord {
    seq: u64,
    event_id: String,
    name: &'static str,
    timestamp: String,
    emitted_ms: u64,
    data: Value,
    data_bytes: usize,
    meta: EventMeta,
    lease: Lease,
}

impl EventRecord {
    fn projection_bytes(&self, cursor_bytes: usize) -> usize {
        self.data_bytes
            .saturating_add(self.event_id.len())
            .saturating_add(self.name.len())
            .saturating_add(self.timestamp.len())
            .saturating_add(cursor_bytes)
            .saturating_add(OUTPUT_FIXED_BYTES)
    }

    fn to_polled(&self) -> PolledEvent {
        PolledEvent {
            event_id: self.event_id.clone(),
            name: self.name.to_owned(),
            timestamp: self.timestamp.clone(),
            data: self.data.clone(),
        }
    }

    fn to_stream(&self, bus: &EventBus) -> Result<Owned<StreamEvent>, EventError> {
        let lease = bus.output_lease(self.projection_bytes(bus.boot_epoch.len() + 21))?;
        Ok(Owned::new(
            StreamEvent {
                event_id: self.event_id.clone(),
                name: self.name.to_owned(),
                timestamp: self.timestamp.clone(),
                data: self.data.clone(),
                cursor: format_cursor(bus.boot_epoch(), self.seq),
            },
            Owner::new(lease),
        ))
    }
}

pub(crate) fn value_object<const N: usize>(fields: [(&'static str, Value); N]) -> Value {
    Value::Object(
        fields
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    )
}

impl From<EventTypeDescriptor> for Value {
    fn from(event: EventTypeDescriptor) -> Self {
        value_object([
            ("name", Value::String(event.name.into_owned())),
            ("description", Value::String(event.description.into_owned())),
            (
                "delivery",
                Value::Array(
                    event
                        .delivery
                        .into_iter()
                        .map(|mode| Value::String(mode.into_owned()))
                        .collect(),
                ),
            ),
            ("inputSchema", event.input_schema),
            ("payloadSchema", event.payload_schema),
        ])
    }
}

impl From<EventsListResult> for Value {
    fn from(result: EventsListResult) -> Self {
        value_object([
            ("resultType", Value::String(result.result_type.into_owned())),
            (
                "events",
                Value::Array(result.events.into_iter().map(Value::from).collect()),
            ),
        ])
    }
}

impl From<PolledEvent> for Value {
    fn from(event: PolledEvent) -> Self {
        value_object([
            ("eventId", Value::String(event.event_id)),
            ("name", Value::String(event.name)),
            ("timestamp", Value::String(event.timestamp)),
            ("data", event.data),
        ])
    }
}

impl From<PollResponse> for Value {
    fn from(result: PollResponse) -> Self {
        value_object([
            ("resultType", Value::String(result.result_type.into_owned())),
            (
                "events",
                Value::Array(result.events.into_iter().map(Value::from).collect()),
            ),
            ("cursor", Value::String(result.cursor)),
            ("truncated", Value::Bool(result.truncated)),
            ("hasMore", Value::Bool(result.has_more)),
            ("nextPollMs", Value::Number(result.next_poll_ms.into())),
        ])
    }
}

impl From<ActiveNotice> for Value {
    fn from(active: ActiveNotice) -> Self {
        value_object([
            ("cursor", Value::String(active.cursor)),
            ("truncated", Value::Bool(active.truncated)),
            ("heartbeatMs", Value::Number(active.heartbeat_ms.into())),
        ])
    }
}

impl From<StreamEvent> for Value {
    fn from(event: StreamEvent) -> Self {
        value_object([
            ("eventId", Value::String(event.event_id)),
            ("name", Value::String(event.name)),
            ("timestamp", Value::String(event.timestamp)),
            ("data", event.data),
            ("cursor", Value::String(event.cursor)),
        ])
    }
}

struct BusState {
    ring: VecDeque<Box<EventRecord>>,
    next_seq: u64,
    ring_bytes: usize,
    dedup: HashMap<(String, String), u64>,
    session_cursors: HashMap<String, (u64, u64)>,
    session_cursor_clock: u64,
}

impl BusState {
    fn new() -> Self {
        Self {
            ring: VecDeque::new(),
            next_seq: 1,
            ring_bytes: 0,
            dedup: HashMap::new(),
            session_cursors: HashMap::new(),
            session_cursor_clock: 0,
        }
    }

    fn latest_seq(&self) -> u64 {
        self.next_seq - 1
    }

    fn oldest_seq(&self) -> Option<u64> {
        self.ring.front().map(|entry| entry.seq)
    }

    fn has_evicted(&self, after_seq: u64) -> bool {
        self.oldest_seq()
            .map_or(after_seq < self.latest_seq(), |o| {
                after_seq.saturating_add(1) < o
            })
    }

    fn reclaimable_bytes(&self) -> usize {
        self.ring_bytes
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(evicted) = self.ring.pop_front() else {
            return false;
        };
        self.ring_bytes = self.ring_bytes.saturating_sub(evicted.lease.bytes());
        if let EventMeta::External {
            source, event_id, ..
        } = &evicted.meta
        {
            let key = (source.clone(), event_id.clone());
            if self.dedup.get(&key).copied() == Some(evicted.seq) {
                self.dedup.remove(&key);
            }
        }
        drop(evicted);
        true
    }
}

/// Process-scoped event bus shared by stdio, daemon IPC, and Streamable HTTP paths.
pub struct EventBus {
    boot_epoch: String,
    max_events: usize,
    max_bytes: usize,
    max_session_cursors: usize,
    max_streams: usize,
    active_streams: AtomicUsize,
    record_pool: Arc<BytePool>,
    output_pool: Arc<BytePool>,
    state: Mutex<BusState>,
    tx: broadcast::Sender<u64>,
}

/// RAII guard tracking an active `events/stream` across HTTP, stdio, and daemon IPC.
pub struct StreamGuard {
    bus: Arc<EventBus>,
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.bus.active_streams.fetch_sub(1, Ordering::AcqRel);
    }
}

impl EventBus {
    pub fn new() -> std::io::Result<Self> {
        let boot_epoch = id::random_chars(8)?;
        Ok(Self::with_config(
            boot_epoch,
            DEFAULT_MAX_EVENTS,
            DEFAULT_MAX_BYTES,
            DEFAULT_BROADCAST_CAPACITY,
            BytePool::new(DEFAULT_MAX_BYTES),
            Arc::clone(lease::process_pool()),
        ))
    }

    pub fn with_config(
        boot_epoch: String,
        max_events: usize,
        max_bytes: usize,
        broadcast_capacity: usize,
        record_pool: Arc<BytePool>,
        output_pool: Arc<BytePool>,
    ) -> Self {
        let (tx, _) = broadcast::channel(broadcast_capacity.max(1));
        Self {
            boot_epoch,
            max_events: max_events.max(1),
            max_bytes: max_bytes.max(1),
            max_session_cursors: MAX_SESSION_CURSORS,
            max_streams: MAX_EVENT_STREAMS,
            active_streams: AtomicUsize::new(0),
            record_pool,
            output_pool,
            state: Mutex::new(BusState::new()),
            tx,
        }
    }

    pub fn boot_epoch(&self) -> &str {
        &self.boot_epoch
    }

    pub fn active_streams(&self) -> usize {
        self.active_streams.load(Ordering::Acquire)
    }

    pub fn try_acquire_stream(self: &Arc<Self>) -> Result<StreamGuard, EventError> {
        let mut current = self.active_streams.load(Ordering::Acquire);
        loop {
            if current >= self.max_streams {
                return Err(EventError::ResourceExhausted {
                    limit: "active_event_streams",
                    max: self.max_streams,
                    message: format!("active event streams reached limit ({})", self.max_streams),
                });
            }
            match self.active_streams.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(StreamGuard {
                        bus: Arc::clone(self),
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn output_lease(&self, bytes: usize) -> Result<Lease, EventError> {
        self.output_pool
            .try_acquire(bytes)
            .ok_or_else(|| EventError::ResourceExhausted {
                limit: "process_memory",
                max: self.output_pool.limit(),
                message: "process byte budget is full while preparing event output".to_owned(),
            })
    }

    fn cursor_lease(&self) -> Result<Lease, EventError> {
        self.output_lease(OUTPUT_FIXED_BYTES + self.boot_epoch.len() + 21)
    }

    pub fn list_event_types(&self) -> Result<Owned<EventsListResult>, EventError> {
        let lease = self.output_lease(CATALOG_WORKSPACE_BYTES)?;
        Ok(Owned::new(
            EventsListResult {
                result_type: Cow::Borrowed("complete"),
                events: vec![
                    EventTypeDescriptor {
                        name: Cow::Borrowed(EVENT_TASK_EXITED),
                        description: Cow::Borrowed(
                            "Emitted when a fastexec task exits, is killed, or expires.",
                        ),
                        delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                        input_schema: json!({
                            "type": "object",
                            "properties": {
                                "taskId": { "type": "string" },
                                "scope": { "type": "string", "enum": ["session", "all"] }
                            },
                            "additionalProperties": false
                        }),
                        payload_schema: json!({
                            "type": "object",
                            "properties": {
                                "taskId": { "type": "string" },
                                "state": { "type": "string" },
                                "exitCode": { "type": "integer" },
                                "expired": { "type": "boolean" },
                                "keptProcesses": { "type": "integer", "minimum": 0 },
                                "treeEnded": { "type": "boolean" },
                                "logPath": { "type": "string" }
                            },
                            "required": ["taskId", "state", "expired", "keptProcesses", "treeEnded"],
                            "additionalProperties": false
                        }),
                    },
                    EventTypeDescriptor {
                        name: Cow::Borrowed(EVENT_EXTERNAL),
                        description: Cow::Borrowed(
                            "External event injected via fastexec daemon emit.",
                        ),
                        delivery: vec![Cow::Borrowed("push"), Cow::Borrowed("poll")],
                        input_schema: json!({
                            "type": "object",
                            "properties": {
                                "source": { "type": "string" },
                                "topic": { "type": "string" },
                                "name": { "type": "string" }
                            },
                            "additionalProperties": false
                        }),
                        payload_schema: json!({
                            "type": "object",
                            "properties": {
                                "source": { "type": "string" },
                                "topic": { "type": "string" },
                                "name": { "type": "string" },
                                "eventId": { "type": "string" },
                                "timestamp": { "type": "string" },
                                "data": {}
                            },
                            "required": ["source", "name", "eventId", "data"],
                            "additionalProperties": false
                        }),
                    },
                ],
            },
            Owner::new(lease),
        ))
    }

    pub fn publish_task_exited(&self, input: TaskExitedInput) -> Result<PublishResult, EventError> {
        self.publish_task_exited_at(input, now_unix_ms())
    }

    fn publish_task_exited_at(
        &self,
        input: TaskExitedInput,
        now_ms: u64,
    ) -> Result<PublishResult, EventError> {
        if input.task_id.trim().is_empty() {
            return Err(EventError::InvalidParams(
                "taskId must not be empty".to_owned(),
            ));
        }
        let mut obj = serde_json::Map::new();
        obj.insert("taskId".to_owned(), Value::String(input.task_id.clone()));
        obj.insert("state".to_owned(), Value::String(input.state));
        if let Some(code) = input.exit_code {
            obj.insert("exitCode".to_owned(), Value::Number(code.into()));
        }
        obj.insert("expired".to_owned(), Value::Bool(input.expired));
        obj.insert(
            "keptProcesses".to_owned(),
            Value::Number(input.kept_processes.into()),
        );
        obj.insert("treeEnded".to_owned(), Value::Bool(input.tree_ended));
        if let Some(log_path) = input.log_path {
            obj.insert("logPath".to_owned(), Value::String(log_path));
        }
        let data = Value::Object(obj);
        let meta = EventMeta::TaskExited {
            task_id: input.task_id,
            session_id: input.session_id,
        };
        self.enqueue(EVENT_TASK_EXITED, data, meta, now_ms, None)
    }

    pub fn publish_external(&self, input: ExternalEventInput) -> Result<PublishResult, EventError> {
        self.publish_external_at(input, now_unix_ms())
    }

    fn publish_external_at(
        &self,
        input: ExternalEventInput,
        now_ms: u64,
    ) -> Result<PublishResult, EventError> {
        if let Some(event_type) = input.event_type.as_deref()
            && event_type != EVENT_EXTERNAL
        {
            return Err(EventError::Forbidden(format!(
                "external emitters may only publish {EVENT_EXTERNAL:?}, not {event_type:?}"
            )));
        }
        for (field, value) in [
            ("source", &input.source),
            ("name", &input.name),
            ("eventId", &input.event_id),
        ] {
            if value.trim().is_empty() {
                return Err(EventError::InvalidParams(format!(
                    "external event requires non-empty `{field}`"
                )));
            }
        }
        if let Some(ts) = input.timestamp.as_deref()
            && ts.trim().is_empty()
        {
            return Err(EventError::InvalidParams(
                "external event `timestamp` must not be empty".to_owned(),
            ));
        }

        let mut obj = serde_json::Map::new();
        obj.insert("source".to_owned(), Value::String(input.source.clone()));
        if let Some(topic) = input.topic.as_ref().filter(|t| !t.is_empty()) {
            obj.insert("topic".to_owned(), Value::String(topic.clone()));
        }
        obj.insert("name".to_owned(), Value::String(input.name.clone()));
        obj.insert("eventId".to_owned(), Value::String(input.event_id.clone()));
        if let Some(timestamp) = input.timestamp {
            obj.insert("timestamp".to_owned(), Value::String(timestamp));
        }
        obj.insert("data".to_owned(), input.data);
        let payload = Value::Object(obj);
        let payload_bytes = lease::json_len(&payload)
            .map_err(|e| EventError::InvalidParams(format!("cannot serialize event: {e}")))?;
        if payload_bytes > MAX_EXTERNAL_EVENT_BYTES {
            return Err(EventError::InvalidParams(format!(
                "external.event payload ({payload_bytes} bytes) exceeds {MAX_EXTERNAL_EVENT_BYTES} byte limit"
            )));
        }

        let dedup_key = (input.source.clone(), input.event_id.clone());
        let meta = EventMeta::External {
            source: input.source,
            topic: input.topic.filter(|t| !t.is_empty()),
            upstream_name: input.name,
            event_id: input.event_id,
        };
        self.enqueue(EVENT_EXTERNAL, payload, meta, now_ms, Some(dedup_key))
    }

    fn enqueue(
        &self,
        name: &'static str,
        mut data: Value,
        meta: EventMeta,
        now_ms: u64,
        dedup_key: Option<(String, String)>,
    ) -> Result<PublishResult, EventError> {
        let mut state = lock(&self.state);
        if let Some(key) = &dedup_key
            && let Some(&existing_seq) = state.dedup.get(key)
        {
            return Ok(PublishResult {
                event_id: format_event_id(&self.boot_epoch, existing_seq),
                cursor: format_cursor(&self.boot_epoch, existing_seq),
                deduplicated: true,
            });
        }

        let data_bytes = lease::json_metadata_bytes(&mut data);
        let entry_bytes = estimate_entry_bytes(name, data_bytes, &meta)
            .saturating_add(self.boot_epoch.len().saturating_add(21));
        if entry_bytes > self.max_bytes {
            return Err(EventError::ResourceExhausted {
                limit: "event_bus_bytes",
                max: self.max_bytes,
                message: format!(
                    "event size ({entry_bytes} bytes) exceeds event bus budget ({} bytes)",
                    self.max_bytes
                ),
            });
        }
        let pool_full = || EventError::ResourceExhausted {
            limit: "process_memory",
            max: self.record_pool.limit(),
            message: "process byte budget is full; event was not enqueued".to_owned(),
        };
        if self
            .record_pool
            .available()
            .saturating_add(state.reclaimable_bytes())
            < entry_bytes
        {
            return Err(pool_full());
        }

        while state.ring.len() >= self.max_events
            || state.ring_bytes.saturating_add(entry_bytes) > self.max_bytes
        {
            if !state.evict_oldest() {
                break;
            }
        }

        let lease = loop {
            if let Some(lease) = self.record_pool.try_acquire(entry_bytes) {
                break lease;
            }
            let avail = self
                .record_pool
                .available()
                .saturating_add(state.reclaimable_bytes());
            if avail < entry_bytes || !state.evict_oldest() {
                return Err(pool_full());
            }
        };

        let seq = state.next_seq;
        state.next_seq = seq.saturating_add(1);
        let event_id = format_event_id(&self.boot_epoch, seq);
        let cursor = format_cursor(&self.boot_epoch, seq);
        let record = Box::new(EventRecord {
            seq,
            event_id: event_id.clone(),
            name,
            timestamp: format_rfc3339_ms(now_ms),
            emitted_ms: now_ms,
            data,
            data_bytes,
            meta,
            lease,
        });

        state.ring_bytes = state.ring_bytes.saturating_add(record.lease.bytes());
        state.ring.push_back(record);
        if let Some(key) = dedup_key {
            state.dedup.insert(key, seq);
        }
        // Publish under the sequence lock so concurrent writers cannot reorder delivery.
        let _ = self.tx.send(seq);
        drop(state);
        Ok(PublishResult {
            event_id,
            cursor,
            deduplicated: false,
        })
    }

    pub fn poll(
        &self,
        request: PollRequest,
        caller_session: Option<&str>,
    ) -> Result<Owned<PollResponse>, EventError> {
        self.poll_at(request, caller_session, now_unix_ms())
    }

    fn poll_at(
        &self,
        request: PollRequest,
        caller_session: Option<&str>,
        now_ms: u64,
    ) -> Result<Owned<PollResponse>, EventError> {
        let filter = EventFilter::parse(&request.name, request.arguments, caller_session)?;
        let limit = match request.max_events {
            Some(0) => {
                return Err(EventError::InvalidParams(
                    "maxEvents must be at least 1".to_owned(),
                ));
            }
            Some(n) => n.min(MAX_POLL_EVENTS),
            None => MAX_POLL_EVENTS,
        };

        let state = lock(&self.state);
        let latest_seq = state.latest_seq();
        let mut held = self.cursor_lease()?;
        let empty_poll = |truncated, held| {
            Ok(Owned::new(
                PollResponse {
                    result_type: Cow::Borrowed("complete"),
                    events: Vec::new(),
                    cursor: format_cursor(&self.boot_epoch, latest_seq),
                    truncated,
                    has_more: false,
                    next_poll_ms: POLL_NEXT_IDLE_MS,
                },
                Owner::new(held),
            ))
        };
        let Some(raw_cursor) = request.cursor.as_deref() else {
            return empty_poll(false, held);
        };

        let Some((cursor_epoch, cursor_seq)) = parse_cursor(raw_cursor) else {
            return Err(EventError::InvalidParams(format!(
                "invalid cursor {raw_cursor:?}"
            )));
        };

        if cursor_epoch != self.boot_epoch || cursor_seq > latest_seq {
            return empty_poll(true, held);
        }

        let mut truncated = state.has_evicted(cursor_seq);

        let cutoff_ms = request.max_age_ms.map(|age| now_ms.saturating_sub(age));

        let mut events = Vec::new();
        let mut last_returned_seq = cursor_seq;
        let mut has_more = false;

        for rec in &state.ring {
            if rec.seq <= cursor_seq {
                continue;
            }
            if !filter.matches(rec) {
                continue;
            }
            if let Some(cutoff) = cutoff_ms
                && rec.emitted_ms < cutoff
            {
                truncated = true;
                continue;
            }
            if events.len() < limit {
                if !held.try_grow(rec.projection_bytes(0)) {
                    return Err(EventError::ResourceExhausted {
                        limit: "process_memory",
                        max: self.output_pool.limit(),
                        message: "process byte budget is full while preparing event output"
                            .to_owned(),
                    });
                }
                last_returned_seq = rec.seq;
                events.push(rec.to_polled());
            } else {
                has_more = true;
                break;
            }
        }

        let next_cursor_seq = if has_more {
            last_returned_seq
        } else {
            latest_seq
        };
        let next_poll_ms = if !events.is_empty() || has_more {
            POLL_NEXT_ACTIVE_MS
        } else {
            POLL_NEXT_IDLE_MS
        };

        Ok(Owned::new(
            PollResponse {
                result_type: Cow::Borrowed("complete"),
                events,
                cursor: format_cursor(&self.boot_epoch, next_cursor_seq),
                truncated,
                has_more,
                next_poll_ms,
            },
            Owner::new(held),
        ))
    }

    pub fn subscribe(
        self: &Arc<Self>,
        request: SubscribeRequest,
        caller_session: Option<&str>,
    ) -> Result<EventSubscription, EventError> {
        self.subscribe_at(request, caller_session, now_unix_ms())
    }

    fn subscribe_at(
        self: &Arc<Self>,
        request: SubscribeRequest,
        caller_session: Option<&str>,
        now_ms: u64,
    ) -> Result<EventSubscription, EventError> {
        let filter = EventFilter::parse(&request.name, request.arguments, caller_session)?;
        let heartbeat_ms = request
            .heartbeat_ms
            .unwrap_or(DEFAULT_HEARTBEAT_MS)
            .clamp(MIN_HEARTBEAT_MS, MAX_HEARTBEAT_MS);

        let state = lock(&self.state);
        // Subscribe while holding the lock so no event is missed between replay and live stream.
        let rx = self.tx.subscribe();
        let latest_seq = state.latest_seq();

        let (mut initial_seq, mut initial_truncated, mut replay_cutoff) = (latest_seq, false, None);
        if let Some(raw_cursor) = request.cursor.as_deref() {
            let Some((cursor_epoch, cursor_seq)) = parse_cursor(raw_cursor) else {
                return Err(EventError::InvalidParams(format!(
                    "invalid cursor {raw_cursor:?}"
                )));
            };
            if cursor_epoch != self.boot_epoch || cursor_seq > latest_seq {
                initial_truncated = true;
            } else {
                initial_truncated = state.has_evicted(cursor_seq);
                let cutoff_ms = request.max_age_ms.map(|age| now_ms.saturating_sub(age));
                let first = state.ring.partition_point(|rec| rec.seq <= cursor_seq);
                let mut first_match = None;
                for rec in state.ring.range(first..).filter(|r| filter.matches(r)) {
                    if cutoff_ms.is_some_and(|cutoff| rec.emitted_ms < cutoff) {
                        initial_truncated = true;
                    } else if first_match.is_none() {
                        first_match = Some(rec.seq);
                    }
                }
                if let Some(seq) = first_match {
                    initial_seq = seq.saturating_sub(1);
                    replay_cutoff = cutoff_ms.map(|c| (latest_seq, c));
                }
            }
        }

        Ok(EventSubscription {
            bus: Arc::clone(self),
            filter,
            heartbeat_ms,
            initial_seq,
            initial_truncated,
            replay_until: latest_seq,
            replay_cutoff,
            rx,
            last_sent_seq: initial_seq,
            scanned_seq: initial_seq,
            pending_active: None,
        })
    }

    /// Peeks unseen `external.event` metadata without advancing the session cursor.
    /// Returns a complete summary within `max_bytes`, or no notice if it cannot fit.
    /// Never includes event `data`.
    pub fn peek_external_background_summary(
        &self,
        session_id: &str,
        max_bytes: usize,
        mut reserve_output: impl FnMut(usize) -> bool,
    ) -> Option<(String, u64)> {
        let state = lock(&self.state);
        let last_seen = state
            .session_cursors
            .get(session_id)
            .map_or(0, |&(seq, _)| seq);
        let first = state.ring.partition_point(|rec| rec.seq <= last_seen);
        let unseen = state.ring.range(first..).filter_map(|rec| match &rec.meta {
            EventMeta::External {
                source,
                topic,
                upstream_name,
                ..
            } => Some((
                rec.seq,
                (source.as_str(), topic.as_deref(), upstream_name.as_str()),
            )),
            _ => None,
        });
        let seq = unseen.clone().next_back()?.0;
        let total = unseen.clone().count();
        if max_bytes >= "External events: 1 new (?/?)".len()
            && let Some(line) = grouped_summary(
                unseen.map(|(_, label)| label),
                total,
                max_bytes,
                &self.output_pool,
                &mut reserve_output,
            )
        {
            return Some((line, seq));
        }
        let digits = total.ilog10() as usize + 1;
        let short_len = "External events:  new; use events/poll.".len() + digits;
        if short_len > max_bytes || !reserve_output(short_len) {
            return None;
        }
        let mut line = String::with_capacity(short_len);
        write!(line, "External events: {total} new; use events/poll.")
            .expect("writing to a String");
        Some((line, seq))
    }

    /// Advances the session's `background()` external-event cursor after a notice is committed.
    pub fn commit_external_background_cursor(&self, session_id: &str, seq: u64) {
        let mut state = lock(&self.state);
        state.session_cursor_clock = state.session_cursor_clock.saturating_add(1);
        let tick = state.session_cursor_clock;
        if let Some((cur, last_tick)) = state.session_cursors.get_mut(session_id) {
            if seq > *cur {
                *cur = seq;
            }
            *last_tick = tick;
            return;
        }
        if state.session_cursors.len() >= self.max_session_cursors
            && let Some(oldest_key) = state
                .session_cursors
                .iter()
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, _)| k.clone())
        {
            state.session_cursors.remove(&oldest_key);
        }
        state
            .session_cursors
            .insert(session_id.to_owned(), (seq, tick));
    }

    /// Removes a session's stored `background()` external-event cursor on session teardown.
    pub fn remove_session(&self, session_id: &str) {
        lock(&self.state).session_cursors.remove(session_id);
    }
}

#[cfg(test)]
impl EventBus {
    pub fn current_cursor(&self) -> String {
        let state = lock(&self.state);
        format_cursor(&self.boot_epoch, state.latest_seq())
    }

    /// Convenience wrapper that reads and immediately commits the session's external-event summary.
    pub fn external_background_summary(&self, session_id: &str) -> Option<String> {
        let (summary, seq) = self.peek_external_background_summary(session_id, 512, |_| true)?;
        self.commit_external_background_cursor(session_id, seq);
        Some(summary)
    }

    fn ring_len(&self) -> usize {
        lock(&self.state).ring.len()
    }

    fn ring_bytes(&self) -> usize {
        lock(&self.state).ring_bytes
    }

    fn dedup_len(&self) -> usize {
        lock(&self.state).dedup.len()
    }
}

pub struct EventSubscription {
    bus: Arc<EventBus>,
    filter: EventFilter,
    heartbeat_ms: u64,
    initial_seq: u64,
    initial_truncated: bool,
    replay_until: u64,
    replay_cutoff: Option<(u64, u64)>,
    rx: broadcast::Receiver<u64>,
    last_sent_seq: u64,
    scanned_seq: u64,
    pending_active: Option<u64>,
}

impl EventSubscription {
    fn is_expired(&self, rec: &EventRecord) -> bool {
        self.replay_cutoff
            .is_some_and(|(until, cutoff)| rec.seq <= until && rec.emitted_ms < cutoff)
    }

    fn active_notice(&self, seq: u64, truncated: bool) -> Result<Owned<ActiveNotice>, EventError> {
        let lease = self.bus.cursor_lease()?;
        Ok(Owned::new(
            ActiveNotice {
                cursor: format_cursor(self.bus.boot_epoch(), seq),
                truncated,
                heartbeat_ms: self.heartbeat_ms,
            },
            Owner::new(lease),
        ))
    }

    pub fn initial_active(&self) -> Result<Owned<ActiveNotice>, EventError> {
        self.active_notice(self.initial_seq, self.initial_truncated)
    }

    pub fn heartbeat_ms(&self) -> u64 {
        self.heartbeat_ms
    }

    pub fn current_cursor(&self) -> Result<Owned<String>, EventError> {
        let lease = self.bus.cursor_lease()?;
        Ok(Owned::new(
            format_cursor(self.bus.boot_epoch(), self.last_sent_seq),
            Owner::new(lease),
        ))
    }

    fn reset_truncated(&mut self) {
        // Resubscribe under lock so stale buffered frames cannot trigger a second lag.
        let (latest, fresh_rx) = {
            let state = lock(&self.bus.state);
            (state.latest_seq(), self.bus.tx.subscribe())
        };
        self.rx = fresh_rx;
        self.scanned_seq = latest;
        self.replay_until = latest;
        self.replay_cutoff = None;
        self.pending_active = Some(latest);
    }

    fn next_from_ring(&mut self) -> Result<Option<Owned<StreamEvent>>, EventError> {
        let state = lock(&self.bus.state);
        if state.has_evicted(self.scanned_seq) {
            drop(state);
            self.reset_truncated();
            return Ok(None);
        }
        let first = state.ring.partition_point(|r| r.seq <= self.scanned_seq);
        let mut iter = state.ring.range(first..);
        let mut out = None;
        while let Some(rec) = iter.next() {
            if rec.seq > self.replay_until {
                break;
            }
            if !self.filter.matches(rec) || self.is_expired(rec) {
                self.scanned_seq = rec.seq;
                continue;
            }
            let event = rec.to_stream(&self.bus)?;
            self.last_sent_seq = rec.seq;
            self.scanned_seq = rec.seq;
            for ahead in iter {
                if self.filter.matches(ahead) && !self.is_expired(ahead) {
                    break;
                }
                self.scanned_seq = ahead.seq;
                self.replay_until = self.replay_until.max(ahead.seq);
            }
            out = Some(event);
            break;
        }
        if out.is_none() {
            self.scanned_seq = self.replay_until;
            self.last_sent_seq = self.replay_until;
        }
        self.replay_cutoff = self
            .replay_cutoff
            .filter(|&(until, _)| self.scanned_seq < until);
        Ok(out)
    }

    pub async fn next(&mut self) -> Result<Option<Owned<StreamItem>>, EventError> {
        loop {
            if let Some(seq) = self.pending_active {
                let active = self.active_notice(seq, true)?;
                self.pending_active = None;
                self.last_sent_seq = seq;
                return Ok(Some(active.map(StreamItem::Active)));
            }
            if self.scanned_seq < self.replay_until {
                if let Some(event) = self.next_from_ring()? {
                    return Ok(Some(event.map(StreamItem::Event)));
                }
                continue;
            }

            // Sync idle heartbeat cursor past lookahead-scanned unrelated events.
            self.last_sent_seq = self.last_sent_seq.max(self.scanned_seq);
            match self.rx.recv().await {
                Ok(seq) if seq > self.scanned_seq => self.replay_until = seq,
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => loop {
                    match self.rx.try_recv() {
                        Ok(seq) if seq <= self.scanned_seq.saturating_add(1) => {
                            if seq > self.scanned_seq {
                                self.replay_until = seq;
                            }
                            break;
                        }
                        Err(TryRecvError::Lagged(_)) => continue,
                        Err(TryRecvError::Closed) => return Ok(None),
                        Ok(_) | Err(TryRecvError::Empty) => {
                            self.reset_truncated();
                            break;
                        }
                    }
                },
                Err(RecvError::Closed) => return Ok(None),
            }
        }
    }
}

fn format_cursor(boot_epoch: &str, seq: u64) -> String {
    format!("{boot_epoch}:{seq}")
}

fn format_event_id(boot_epoch: &str, seq: u64) -> String {
    format!("{boot_epoch}-{seq}")
}

fn parse_cursor(raw: &str) -> Option<(&str, u64)> {
    let (epoch, seq_str) = raw.split_once(':')?;
    if epoch.is_empty() || seq_str.is_empty() {
        return None;
    }
    let seq = seq_str.parse::<u64>().ok()?;
    Some((epoch, seq))
}

fn estimate_entry_bytes(name: &str, data_bytes: usize, meta: &EventMeta) -> usize {
    let meta_bytes = match meta {
        EventMeta::TaskExited {
            task_id,
            session_id,
        } => task_id
            .capacity()
            .saturating_add(session_id.as_ref().map_or(0, String::capacity)),
        EventMeta::External {
            source,
            topic,
            upstream_name,
            event_id,
        } => {
            // Account for both stored metadata and the dedup index key copy.
            source
                .capacity()
                .saturating_add(source.len())
                .saturating_add(topic.as_ref().map_or(0, String::capacity))
                .saturating_add(upstream_name.capacity())
                .saturating_add(event_id.capacity())
                .saturating_add(event_id.len())
                .saturating_add(DEDUP_FIXED_OVERHEAD)
        }
    };
    ENTRY_FIXED_OVERHEAD
        .saturating_add(name.len())
        .saturating_add(data_bytes)
        .saturating_add(meta_bytes)
}

fn grouped_summary<'a>(
    events: impl Iterator<Item = (&'a str, Option<&'a str>, &'a str)>,
    total: usize,
    max_bytes: usize,
    pool: &Arc<BytePool>,
    reserve_output: &mut impl FnMut(usize) -> bool,
) -> Option<String> {
    // Three labels of up to 48 four-byte characters per component, their formatting
    // buffers, and the joined notice fit in 16 KiB. Distinct map entries are charged below.
    let mut scratch = pool.try_acquire(16 * 1024)?;
    let mut counts = HashMap::<String, usize>::new();
    let mut first = Vec::with_capacity(MAX_SUMMARY_GROUPS);
    for (source, topic, name) in events {
        let label = format_sanitized_label(source, topic, name);
        if let Some(count) = counts.get_mut(&label) {
            *count += 1;
        } else {
            // Includes old and new bucket arrays during HashMap growth.
            if !scratch.try_grow(label.capacity().saturating_add(512)) {
                return None;
            }
            if first.len() < MAX_SUMMARY_GROUPS {
                first.push(label.clone());
            }
            counts.insert(label, 1);
        }
    }
    let extra = counts.len() - first.len();
    for label in &mut first {
        let count = counts[label];
        if count > 1 {
            write!(label, " x{count}").expect("writing to a String");
        }
    }
    let mut line = format!("External events: {total} new ({}", first.join(", "));
    if extra > 0 {
        write!(line, ", +{extra} more").expect("writing to a String");
    }
    line.push(')');
    (line.len() <= max_bytes && reserve_output(line.capacity())).then_some(line)
}

fn sanitize_label_part(raw: &str) -> String {
    let mut out = String::new();
    let mut last_space = false;
    for ch in raw.chars() {
        if out.chars().count() >= MAX_SUMMARY_LABEL_CHARS {
            break;
        }
        if ch.is_control() || ch == '\u{007f}' || ch.is_whitespace() {
            if !last_space && !out.is_empty() {
                out.push(' ');
                last_space = true;
            }
        } else {
            out.push(match ch {
                '/' | ',' | '(' | ')' => '_',
                other => other,
            });
            last_space = false;
        }
    }
    let trimmed = out.trim();
    if trimmed.is_empty() { "?" } else { trimmed }.to_owned()
}

fn format_sanitized_label(source: &str, topic: Option<&str>, name: &str) -> String {
    let source = sanitize_label_part(source);
    let name = sanitize_label_part(name);
    match topic.filter(|t| !t.trim().is_empty()) {
        Some(topic) => format!("{source}/{}/{name}", sanitize_label_part(topic)),
        None => format!("{source}/{name}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_bus(
        max_events: usize,
        max_bytes: usize,
        broadcast_cap: usize,
        pool_limit: usize,
    ) -> (Arc<EventBus>, Arc<BytePool>) {
        let pool = BytePool::new(pool_limit);
        let bus = Arc::new(EventBus::with_config(
            "ep000001".to_owned(),
            max_events,
            max_bytes,
            broadcast_cap,
            Arc::clone(&pool),
            Arc::clone(&pool),
        ));
        (bus, pool)
    }

    fn ext_input(source: &str, id: &str, name: &str, data: Value) -> ExternalEventInput {
        ExternalEventInput {
            event_type: None,
            source: source.to_owned(),
            topic: Some("pr".to_owned()),
            name: name.to_owned(),
            event_id: id.to_owned(),
            timestamp: None,
            data,
        }
    }

    #[tokio::test]
    async fn event_record_budget_is_independent_of_output_and_full_ring_remains_readable() {
        let default = EventBus::new().unwrap();
        assert_eq!(default.record_pool.limit(), DEFAULT_MAX_BYTES);
        assert!(!Arc::ptr_eq(&default.record_pool, lease::process_pool()));
        assert!(Arc::ptr_eq(&default.output_pool, lease::process_pool()));

        let records = BytePool::new(4096);
        let output = BytePool::new(64 << 10);
        let bus = Arc::new(EventBus::with_config(
            "ep000001".into(),
            16,
            records.limit(),
            8,
            Arc::clone(&records),
            Arc::clone(&output),
        ));
        let cursor = bus.current_cursor();
        let full_output = output.try_acquire(output.limit()).unwrap();
        bus.publish_external(ext_input(
            "src",
            "first",
            "ready",
            json!({"value": "x".repeat(1024)}),
        ))
        .unwrap();
        assert!(records.used() > 0);
        assert_eq!(bus.list_event_types().unwrap_err().code(), -32025);
        drop(full_output);

        // No record capacity remains; projections must still use the output pool.
        let full_records = records.try_acquire(records.available()).unwrap();
        let poll = bus
            .poll(
                PollRequest {
                    name: EVENT_EXTERNAL.into(),
                    cursor: Some(cursor.clone()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(poll.value.events.len(), 1);
        assert!(bus.list_event_types().is_ok());
        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.into(),
                    cursor: Some(cursor),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert!(sub.initial_active().is_ok());
        assert!(sub.current_cursor().is_ok());
        let streamed = sub.next().await.unwrap().unwrap();
        assert!(matches!(&streamed.value, StreamItem::Event(_)));
        assert_eq!(records.used(), records.limit());
        drop((poll, streamed, sub));
        assert_eq!(output.used(), 0);
        drop(full_records);
        drop(bus);
        assert_eq!(records.used(), 0);
    }

    #[test]
    fn list_event_types_exposes_only_v1_events_with_schemas() {
        let (bus, _) = test_bus(64, 1 << 20, 16, 2 << 20);
        let list = bus.list_event_types().unwrap();
        assert_eq!(list.value.result_type, "complete");
        let names: Vec<&str> = list.value.events.iter().map(|e| e.name.as_ref()).collect();
        assert_eq!(names, vec![EVENT_TASK_EXITED, EVENT_EXTERNAL]);
        for desc in &list.value.events {
            let delivery: Vec<&str> = desc.delivery.iter().map(AsRef::as_ref).collect();
            assert_eq!(delivery, vec!["push", "poll"]);
            assert_eq!(desc.input_schema["type"], "object");
            assert_eq!(desc.payload_schema["type"], "object");
        }
    }

    #[tokio::test]
    async fn event_projections_reserve_before_copy_and_keep_outputs_charged() {
        let (bus, pool) = test_bus(16, 64 << 10, 8, 128 << 10);
        let cursor = bus.current_cursor();
        bus.publish_external(ext_input(
            "src",
            "owned",
            "ready",
            Value::String("x".repeat(4096)),
        ))
        .unwrap();
        let request = PollRequest {
            name: EVENT_EXTERNAL.to_owned(),
            cursor: Some(cursor.clone()),
            ..Default::default()
        };
        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some(cursor),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let source_bytes = pool.used();
        let full = pool.try_acquire(pool.limit() - source_bytes).unwrap();
        assert_eq!(bus.poll(request.clone(), None).unwrap_err().code(), -32025);
        assert_eq!(sub.next().await.unwrap_err().code(), -32025);
        assert_eq!(sub.last_sent_seq, 0);
        assert_eq!(bus.list_event_types().unwrap_err().code(), -32025);
        assert_eq!(sub.initial_active().unwrap_err().code(), -32025);
        assert_eq!(sub.current_cursor().unwrap_err().code(), -32025);
        assert_eq!(pool.used(), pool.limit());
        drop(full);

        let poll = bus.poll(request, None).unwrap();
        let stream = sub.next().await.unwrap().unwrap();
        let poll_bytes = poll.owner.get::<Lease>().unwrap().bytes();
        let stream_bytes = stream.owner.get::<Lease>().unwrap().bytes();
        assert!(poll_bytes >= 4096);
        assert!(stream_bytes >= 4096);
        assert_eq!(pool.used(), source_bytes + poll_bytes + stream_bytes);
        drop(sub);
        drop(bus);
        assert_eq!(pool.used(), poll_bytes + stream_bytes);

        let expected_poll = serde_json::to_value(&poll.value).unwrap();
        let poll_ptr = poll.value.events[0].data["data"].as_str().unwrap().as_ptr();
        let poll = poll.map(Value::from);
        assert_eq!(poll.value, expected_poll);
        assert_eq!(
            poll.value["events"][0]["data"]["data"]
                .as_str()
                .unwrap()
                .as_ptr(),
            poll_ptr
        );
        let StreamItem::Event(event) = &stream.value else {
            panic!("expected event")
        };
        let expected_stream = serde_json::to_value(event).unwrap();
        let stream_ptr = event.data["data"].as_str().unwrap().as_ptr();
        let stream = stream.map(|item| match item {
            StreamItem::Event(event) => Value::from(event),
            StreamItem::Active(_) => panic!("expected event"),
        });
        assert_eq!(stream.value, expected_stream);
        assert_eq!(
            stream.value["data"]["data"].as_str().unwrap().as_ptr(),
            stream_ptr
        );
        assert_eq!(pool.used(), poll_bytes + stream_bytes);
        drop(poll);
        assert_eq!(pool.used(), stream_bytes);
        drop(stream);
        assert_eq!(pool.used(), 0);
    }

    #[tokio::test]
    async fn ordinary_large_json_collections_fit_and_keep_every_copy_charged() {
        for shape in [0, 1, 2] {
            let count = if shape == 0 {
                32_000
            } else if shape == 1 {
                21_000
            } else {
                8_100
            };
            let data = Value::Array(
                (0..count)
                    .map(|_| match shape {
                        0 => json!(0),
                        1 => json!({}),
                        _ => json!({"v": 0}),
                    })
                    .collect(),
            );
            assert!(lease::json_len(&data).unwrap() >= 60_000);
            let minimum = count * std::mem::size_of::<Value>();
            let records = BytePool::new(DEFAULT_MAX_BYTES);
            let output = BytePool::new(32 << 20);
            let bus = Arc::new(EventBus::with_config(
                "ep000001".into(),
                DEFAULT_MAX_EVENTS,
                DEFAULT_MAX_BYTES,
                8,
                Arc::clone(&records),
                Arc::clone(&output),
            ));
            let cursor = bus.current_cursor();
            bus.publish_external(ext_input("docs", "collection", "ready", data.clone()))
                .unwrap();
            let record_bytes = records.used();
            let wire_bytes = lease::json_len(&lock(&bus.state).ring[0].data).unwrap();
            assert!(record_bytes >= minimum, "shape={shape}");
            assert!(record_bytes <= DEFAULT_MAX_BYTES, "shape={shape}");
            let mut sub = bus
                .subscribe(
                    SubscribeRequest {
                        name: EVENT_EXTERNAL.into(),
                        cursor: Some(cursor.clone()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            let request = PollRequest {
                name: EVENT_EXTERNAL.into(),
                cursor: Some(cursor),
                ..Default::default()
            };
            let full_output = output.try_acquire(output.available()).unwrap();
            assert_eq!(bus.poll(request.clone(), None).unwrap_err().code(), -32025);
            assert_eq!(sub.next().await.unwrap_err().code(), -32025);
            assert_eq!(sub.last_sent_seq, 0);
            assert_eq!(records.used(), record_bytes);
            drop(full_output);
            let current = bus.current_cursor();
            let full_records = records.try_acquire(records.available()).unwrap();
            assert_eq!(
                bus.publish_external(ext_input(
                    "docs-longer",
                    "collection-larger",
                    "ready",
                    data.clone(),
                ))
                .unwrap_err()
                .code(),
                -32025
            );
            assert_eq!(bus.current_cursor(), current);
            assert_eq!(bus.ring_len(), 1);
            drop(full_records);

            let poll = bus.poll(request, None).unwrap();
            let stream = sub.next().await.unwrap().unwrap();
            assert_eq!(poll.value.events[0].data["data"], data);
            let StreamItem::Event(event) = &stream.value else {
                panic!("expected event")
            };
            assert_eq!(event.data["data"], data);
            let poll_bytes = poll.owner.get::<Lease>().unwrap().bytes();
            let stream_bytes = stream.owner.get::<Lease>().unwrap().bytes();
            println!(
                "shape={shape} wire={wire_bytes} record={record_bytes} poll={poll_bytes} stream={stream_bytes}"
            );
            let mut poll_json = serde_json::to_value(&poll.value).unwrap();
            let mut stream_json = serde_json::to_value(event).unwrap();
            assert!(poll_bytes >= lease::json_metadata_bytes(&mut poll_json));
            assert!(stream_bytes >= lease::json_metadata_bytes(&mut stream_json));
            drop((poll_json, stream_json));
            assert_eq!(output.used(), poll_bytes + stream_bytes);
            drop((sub, bus));
            assert_eq!(records.used(), 0);
            assert_eq!(output.used(), poll_bytes + stream_bytes);
            drop(poll);
            assert_eq!(output.used(), stream_bytes);
            drop(stream);
            assert_eq!(output.used(), 0);
        }
    }

    #[test]
    fn metadata_outputs_keep_owners_and_match_wire_serialization() {
        let (bus, pool) = test_bus(16, 64 << 10, 8, 128 << 10);
        let sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let catalog = bus.list_event_types().unwrap();
        let active = sub.initial_active().unwrap();
        let cursor = sub.current_cursor().unwrap();
        let mut expected_catalog = serde_json::to_value(&catalog.value).unwrap();
        let mut expected_active = serde_json::to_value(&active.value).unwrap();
        assert!(
            catalog.owner.get::<Lease>().unwrap().bytes()
                >= lease::json_metadata_bytes(&mut expected_catalog)
        );
        assert!(
            active.owner.get::<Lease>().unwrap().bytes()
                >= lease::json_metadata_bytes(&mut expected_active)
        );
        assert!(
            lease::json_len(&catalog.value).unwrap()
                <= catalog.owner.get::<Lease>().unwrap().bytes()
        );
        let charged = pool.used();
        let catalog = catalog.map(Value::from);
        let active = active.map(Value::from);
        assert_eq!(catalog.value, expected_catalog);
        assert_eq!(active.value, expected_active);
        drop(sub);
        drop(bus);
        assert_eq!(pool.used(), charged);
        drop((catalog, active, cursor));
        assert_eq!(pool.used(), 0);
    }

    #[tokio::test]
    async fn truncated_active_is_retained_when_projection_budget_is_full() {
        let (bus, pool) = test_bus(16, 64 << 10, 2, 128 << 10);
        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        for i in 0..5 {
            bus.publish_external(ext_input("src", &i.to_string(), "ready", json!({})))
                .unwrap();
        }
        let full = pool.try_acquire(pool.limit() - pool.used()).unwrap();
        assert_eq!(sub.next().await.unwrap_err().code(), -32025);
        assert_eq!(sub.last_sent_seq, 0);
        drop(full);
        let active = sub.next().await.unwrap().unwrap();
        let StreamItem::Active(active) = &active.value else {
            panic!("expected truncated active")
        };
        assert!(active.truncated);
        assert_eq!(active.cursor, "ep000001:5");
    }

    #[test]
    fn ring_eviction_releases_leases_before_charging_new_events() {
        // Measure one event's exact charge, then set max_events=2 and pool_limit=2*charge.
        let (probe_bus, probe_pool) = test_bus(10, 1 << 20, 8, 1 << 20);
        probe_bus
            .publish_external_at(ext_input("gh", "e1", "push", json!({"x": 1})), 1000)
            .unwrap();
        let single_charge = probe_pool.used();
        assert!(single_charge > 0);
        drop(probe_bus);
        assert_eq!(probe_pool.used(), 0);

        let (bus, pool) = test_bus(2, 1 << 20, 8, single_charge * 2);
        bus.publish_external_at(ext_input("gh", "e1", "push", json!({"x": 1})), 1000)
            .unwrap();
        bus.publish_external_at(ext_input("gh", "e2", "push", json!({"x": 2})), 1001)
            .unwrap();
        assert_eq!(pool.used(), single_charge * 2);

        // Third publish only succeeds because oldest lease is released before charging.
        bus.publish_external_at(ext_input("gh", "e3", "push", json!({"x": 3})), 1002)
            .unwrap();
        assert_eq!(bus.ring_len(), 2);
        assert_eq!(bus.dedup_len(), 2);
        assert_eq!(pool.used(), single_charge * 2);

        drop(bus);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn concurrent_publications_reach_subscribers_in_sequence_order() {
        const WRITERS: usize = 16;
        const PER_WRITER: usize = 64;
        let count = WRITERS * PER_WRITER;
        let (bus, _) = test_bus(count, 8 << 20, count, 16 << 20);
        let mut rx = bus.tx.subscribe();
        let start = std::sync::Barrier::new(WRITERS);
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let bus = &bus;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for index in 0..PER_WRITER {
                        bus.publish_external(ext_input(
                            "parallel",
                            &format!("{writer}-{index}"),
                            "ready",
                            json!({}),
                        ))
                        .unwrap();
                    }
                });
            }
        });
        for seq in 1..=count as u64 {
            assert_eq!(rx.try_recv().unwrap(), seq);
        }
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test]
    async fn evicted_events_release_leases_immediately_even_with_paused_subscribers() {
        for replay in [false, true] {
            let (bus, pool) = test_bus(1, 1 << 20, 8, 2 << 20);
            let cursor = bus.current_cursor();
            if replay {
                bus.publish_external(ext_input("src", "e1", "ready", json!({})))
                    .unwrap();
            }
            let mut sub = bus
                .subscribe(
                    SubscribeRequest {
                        name: EVENT_EXTERNAL.to_owned(),
                        cursor: Some(cursor),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            if !replay {
                bus.publish_external(ext_input("src", "e1", "ready", json!({})))
                    .unwrap();
            }
            let charge = pool.used();
            bus.publish_external(ext_input("src", "e2", "ready", json!({})))
                .unwrap();
            assert_eq!(bus.ring_len(), 1);
            assert_eq!(pool.used(), charge, "replay={replay}");
            let item = sub.next().await.unwrap().unwrap();
            let StreamItem::Active(notice) = &item.value else {
                panic!("expected truncated active notice, got {:?}", item.value);
            };
            assert!(notice.truncated, "replay={replay}");
            assert_eq!(notice.cursor, "ep000001:2", "replay={replay}");
            drop(item);
            drop(sub);
            assert_eq!(pool.used(), charge, "replay={replay}");
            drop(bus);
            assert_eq!(pool.used(), 0);
        }
    }

    #[test]
    fn ring_byte_limit_evicts_oldest_and_respects_64kib_external_cap() {
        let (probe, probe_pool) = test_bus(100, 1 << 20, 8, 1 << 20);
        probe
            .publish_external_at(
                ext_input("src", "id-0", "ev", json!({"pad": "a".repeat(200)})),
                1000,
            )
            .unwrap();
        let budget = probe_pool.used() * 2;
        drop(probe);
        assert_eq!(probe_pool.used(), 0);
        let (bus, pool) = test_bus(100, budget, 8, 1 << 20);
        for i in 0..10 {
            bus.publish_external_at(
                ext_input(
                    "src",
                    &format!("id-{i}"),
                    "ev",
                    json!({"pad": "a".repeat(200)}),
                ),
                1000 + i,
            )
            .unwrap();
        }
        assert!(bus.ring_bytes() <= budget);
        assert_eq!(pool.used(), bus.ring_bytes());
        assert!(bus.ring_len() < 10);

        // Oversized external.event (> 64 KiB) is rejected.
        let big = ext_input(
            "src",
            "too-big",
            "ev",
            json!({"blob": "x".repeat(MAX_EXTERNAL_EVENT_BYTES)}),
        );
        let err = bus.publish_external(big).unwrap_err();
        assert_eq!(err.code(), -32602);
    }

    #[test]
    fn external_dedup_shares_ring_lifecycle_and_blocks_task_forgery() {
        let (bus, _) = test_bus(2, 1 << 20, 8, 1 << 20);

        let mut forged = ext_input("gh", "f1", "fake", json!({}));
        forged.event_type = Some(EVENT_TASK_EXITED.to_owned());
        assert_eq!(bus.publish_external(forged).unwrap_err().code(), -32024);

        let mut forged_prefix = ext_input("gh", "f2", "fake", json!({}));
        forged_prefix.event_type = Some("task.matched".to_owned());
        assert_eq!(
            bus.publish_external(forged_prefix).unwrap_err().code(),
            -32024
        );

        let first = bus
            .publish_external_at(ext_input("gh", "u1", "pr.merged", json!({"n": 1})), 1000)
            .unwrap();
        assert!(!first.deduplicated);

        let dup = bus
            .publish_external_at(ext_input("gh", "u1", "pr.merged", json!({"n": 999})), 1005)
            .unwrap();
        assert!(dup.deduplicated);
        assert_eq!(dup.cursor, first.cursor);
        assert_eq!(dup.event_id, first.event_id);
        assert_eq!(bus.ring_len(), 1);

        // Push two more events to evict `u1` from the 2-slot ring; dedup entry must also evict.
        bus.publish_external_at(ext_input("gh", "u2", "pr.merged", json!({})), 1010)
            .unwrap();
        bus.publish_external_at(ext_input("gh", "u3", "pr.merged", json!({})), 1020)
            .unwrap();
        assert_eq!(bus.dedup_len(), 2);

        let readded = bus
            .publish_external_at(ext_input("gh", "u1", "pr.merged", json!({"n": 2})), 1030)
            .unwrap();
        assert!(!readded.deduplicated);
        assert_ne!(readded.cursor, first.cursor);
    }

    #[test]
    fn publish_task_exited_preserves_fields_and_strict_json_integers() {
        let (bus, _) = test_bus(16, 1 << 20, 8, 1 << 20);
        let input = TaskExitedInput {
            task_id: "abcd1234-1".to_owned(),
            session_id: Some("sess-a".to_owned()),
            state: "exited".to_owned(),
            exit_code: Some(0),
            expired: false,
            kept_processes: 2,
            tree_ended: false,
            log_path: Some("/tmp/task.log".to_owned()),
        };
        let start_cursor = bus.current_cursor();
        bus.publish_task_exited_at(input, 5000).unwrap();

        let resp = bus
            .poll_at(
                PollRequest {
                    name: EVENT_TASK_EXITED.to_owned(),
                    arguments: Some(json!({ "scope": "session" })),
                    cursor: Some(start_cursor.clone()),
                    max_age_ms: None,
                    max_events: None,
                },
                Some("sess-a"),
                5010,
            )
            .unwrap();
        assert_eq!(resp.value.events.len(), 1);
        let data = &resp.value.events[0].data;
        assert_eq!(data["taskId"], "abcd1234-1");
        assert_eq!(data["state"], "exited");
        assert!(data["exitCode"].is_i64());
        assert_eq!(data["exitCode"].as_i64(), Some(0));
        assert_eq!(data["expired"], false);
        assert!(data["keptProcesses"].is_u64());
        assert_eq!(data["keptProcesses"].as_u64(), Some(2));
        assert_eq!(data["treeEnded"], false);
        assert_eq!(data["logPath"], "/tmp/task.log");

        // Another session with scope=session must not see sess-a's event.
        let other = bus
            .poll_at(
                PollRequest {
                    name: EVENT_TASK_EXITED.to_owned(),
                    arguments: Some(json!({ "scope": "session" })),
                    cursor: Some(start_cursor),
                    max_age_ms: None,
                    max_events: None,
                },
                Some("sess-b"),
                5010,
            )
            .unwrap();
        assert!(other.value.events.is_empty());
    }

    #[test]
    fn poll_cursor_null_boot_epoch_eviction_max_age_and_pagination() {
        let (bus, _) = test_bus(100, 2 << 20, 16, 4 << 20);
        for i in 1..=70u64 {
            bus.publish_external_at(
                ext_input("ci", &format!("e{i}"), "build", json!({ "i": i })),
                1000 + i * 100,
            )
            .unwrap();
        }

        // Missing cursor (same as JSON cursor: null) starts at tail and ignores maxAgeMs.
        let tail = bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    arguments: None,
                    cursor: None,
                    max_age_ms: Some(1),
                    max_events: Some(10),
                },
                None,
                999_999,
            )
            .unwrap();
        assert!(tail.value.events.is_empty());
        assert!(!tail.value.truncated);
        assert!(!tail.value.has_more);
        assert_eq!(tail.value.next_poll_ms, POLL_NEXT_IDLE_MS);
        assert_eq!(tail.value.cursor, "ep000001:70");

        // Mismatched boot_epoch sets truncated=true and returns current valid cursor.
        let wrong_epoch = bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("old00000:1".to_owned()),
                    ..Default::default()
                },
                None,
                10_000,
            )
            .unwrap();
        assert!(wrong_epoch.value.truncated);
        assert!(wrong_epoch.value.events.is_empty());
        assert_eq!(wrong_epoch.value.cursor, "ep000001:70");

        // Pagination caps at min(maxEvents, 64), sets hasMore and nextPollMs=2000, and omits cursor on items.
        let page1 = bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:0".to_owned()),
                    max_events: Some(200),
                    ..Default::default()
                },
                None,
                10_000,
            )
            .unwrap();
        assert_eq!(page1.value.events.len(), 64);
        assert!(page1.value.has_more);
        assert!(!page1.value.truncated);
        assert_eq!(page1.value.next_poll_ms, POLL_NEXT_ACTIVE_MS);
        assert_eq!(page1.value.cursor, "ep000001:64");
        let serialized_item = serde_json::to_value(&page1.value.events[0]).unwrap();
        assert!(serialized_item.get("cursor").is_none());

        let page2 = bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some(page1.value.cursor),
                    max_events: Some(64),
                    ..Default::default()
                },
                None,
                10_000,
            )
            .unwrap();
        assert_eq!(page2.value.events.len(), 6);
        assert!(!page2.value.has_more);
        assert_eq!(page2.value.next_poll_ms, POLL_NEXT_ACTIVE_MS);
        assert_eq!(page2.value.cursor, "ep000001:70");

        // Non-empty cursor + maxAgeMs skips expired events and sets truncated=true.
        // Event 70 is at 8000ms, event 69 at 7900ms; at now=8050 with maxAgeMs=100, cutoff=7950.
        let aged = bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:68".to_owned()),
                    max_age_ms: Some(100),
                    ..Default::default()
                },
                None,
                8050,
            )
            .unwrap();
        assert!(aged.value.truncated);
        assert_eq!(aged.value.events.len(), 1);
        assert_eq!(aged.value.events[0].data["data"]["i"], 70);

        // Evicted seq sets truncated=true and still delivers surviving ring records.
        let (small_bus, _) = test_bus(2, 1 << 20, 8, 1 << 20);
        for i in 1..=4u64 {
            small_bus
                .publish_external_at(ext_input("ci", &format!("s{i}"), "ev", json!({"i": i})), i)
                .unwrap();
        }
        let evicted = small_bus
            .poll_at(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:1".to_owned()),
                    ..Default::default()
                },
                None,
                100,
            )
            .unwrap();
        assert!(evicted.value.truncated);
        assert_eq!(evicted.value.events.len(), 2);
        assert_eq!(evicted.value.events[0].data["data"]["i"], 3);
        assert_eq!(evicted.value.events[1].data["data"]["i"], 4);
        assert_eq!(evicted.value.cursor, "ep000001:4");

        // Unknown event type returns -32023 NotFound with kind=event.
        let not_found = small_bus
            .poll(
                PollRequest {
                    name: "task.matched".to_owned(),
                    ..Default::default()
                },
                None,
            )
            .unwrap_err();
        assert_eq!(not_found.code(), -32023);
        assert_eq!(not_found.data(), Some(json!({ "kind": "event" })));
    }

    #[tokio::test]
    async fn initial_active_cursor_keeps_expired_prefix_out_of_reconnect_backlog() {
        let (bus, _) = test_bus(32, 1 << 20, 8, 1 << 20);
        for (id, at) in [("old", 1_000), ("fresh", 5_000), ("later", 5_500)] {
            bus.publish_external_at(ext_input("src", id, "ready", json!({})), at)
                .unwrap();
        }
        let sub = bus
            .subscribe_at(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:0".to_owned()),
                    max_age_ms: Some(1_000),
                    ..Default::default()
                },
                None,
                5_600,
            )
            .unwrap();
        let active = sub.initial_active().unwrap();
        assert!(active.value.truncated);
        assert_eq!(active.value.cursor, "ep000001:1");
        drop(sub);

        let mut resumed = bus
            .subscribe_at(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some(active.value.cursor),
                    ..Default::default()
                },
                None,
                5_600,
            )
            .unwrap();
        for id in ["fresh", "later"] {
            let item = resumed.next().await.unwrap().unwrap();
            let StreamItem::Event(event) = &item.value else {
                panic!("expected replay event");
            };
            assert_eq!(event.data["eventId"], id);
        }
        assert_eq!(resumed.current_cursor().unwrap().value, "ep000001:3");

        let expired = bus
            .subscribe_at(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:0".to_owned()),
                    max_age_ms: Some(100),
                    ..Default::default()
                },
                None,
                10_000,
            )
            .unwrap();
        assert!(expired.initial_active().unwrap().value.truncated);
        assert_eq!(expired.initial_active().unwrap().value.cursor, "ep000001:3");
    }

    #[tokio::test]
    async fn subscribe_streams_live_events_and_recovers_slow_consumer_with_truncated_active() {
        let (bus, _) = test_bus(32, 1 << 20, 2, 1 << 20);
        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    heartbeat_ms: Some(120_000),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let active = sub.initial_active().unwrap();
        assert_eq!(active.value.heartbeat_ms, MAX_HEARTBEAT_MS);
        assert!(!active.value.truncated);
        assert_eq!(active.value.cursor, "ep000001:0");

        // Normal live event.
        bus.publish_external(ext_input("gh", "live-1", "pr", json!({"ok": true})))
            .unwrap();
        let item = sub.next().await.unwrap().unwrap();
        match &item.value {
            StreamItem::Event(ev) => {
                assert_eq!(ev.cursor, "ep000001:1");
                assert_eq!(ev.name, EVENT_EXTERNAL);
            }
            other => panic!("expected live event, got {other:?}"),
        }

        // Overflow broadcast_cap=2 to trigger slow-consumer active(truncated: true).
        for i in 2..=5 {
            bus.publish_external(ext_input("gh", &format!("lag-{i}"), "pr", json!({"i": i})))
                .unwrap();
        }
        let item = sub.next().await.unwrap().unwrap();
        match &item.value {
            StreamItem::Active(notice) => {
                assert!(notice.truncated);
                assert_eq!(notice.cursor, "ep000001:5");
                assert_eq!(notice.heartbeat_ms, MAX_HEARTBEAT_MS);
            }
            other => panic!("expected truncated active notice, got {other:?}"),
        }

        // Stream stays alive and delivers subsequent events.
        bus.publish_external(ext_input("gh", "after-lag", "pr", json!({"ok": 6})))
            .unwrap();
        let item = sub.next().await.unwrap().unwrap();
        match &item.value {
            StreamItem::Event(ev) => {
                assert_eq!(ev.cursor, "ep000001:6");
                assert_eq!(ev.data["data"]["ok"], 6);
            }
            other => panic!("expected post-lag event, got {other:?}"),
        }
    }

    #[test]
    fn background_summary_tracks_per_session_cursor_and_excludes_raw_data() {
        let (bus, _) = test_bus(32, 1 << 20, 8, 1 << 20);
        bus.publish_external(ExternalEventInput {
            event_type: None,
            source: "git\nhub".to_owned(),
            topic: Some("pr\r\x1b[31m".to_owned()),
            name: "merged".to_owned(),
            event_id: "id-1".to_owned(),
            timestamp: None,
            data: json!({"secret": "DO_NOT_LEAK_THIS_PAYLOAD"}),
        })
        .unwrap();
        bus.publish_external(ExternalEventInput {
            event_type: None,
            source: "git\nhub".to_owned(),
            topic: Some("pr\r\x1b[31m".to_owned()),
            name: "merged".to_owned(),
            event_id: "id-2".to_owned(),
            timestamp: None,
            data: json!({"secret": "ANOTHER_SECRET"}),
        })
        .unwrap();

        let s1 = bus.external_background_summary("sess-1").unwrap();
        assert!(!s1.contains('\n'));
        assert!(!s1.contains('\r'));
        assert!(!s1.contains("DO_NOT_LEAK"));
        assert!(!s1.contains("ANOTHER_SECRET"));
        assert!(s1.contains("2 new"));
        assert!(s1.contains("x2"));

        // Second read for sess-1 sees nothing new; sess-2 still sees both events.
        assert!(bus.external_background_summary("sess-1").is_none());
        let s2 = bus.external_background_summary("sess-2").unwrap();
        assert_eq!(s1, s2);
    }

    #[test]
    fn rfc3339_formatting_matches_known_epoch_timestamps() {
        assert_eq!(format_rfc3339_ms(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            format_rfc3339_ms(1_700_000_000_123),
            "2023-11-14T22:13:20.123Z"
        );
    }

    #[test]
    fn background_summary_waits_for_space_without_consuming_events() {
        let (bus, _) = test_bus(32, 1 << 20, 8, 1 << 20);
        bus.publish_external(ext_input(
            &"源".repeat(48),
            "summary-budget",
            &"名".repeat(48),
            json!({}),
        ))
        .unwrap();

        assert!(
            bus.peek_external_background_summary("s1", 1, |_| true)
                .is_none()
        );
        let (line, seq) = bus
            .peek_external_background_summary("s1", 64, |_| true)
            .unwrap();
        assert_eq!(line, "External events: 1 new; use events/poll.");
        assert!(line.len() <= 64);
        assert_eq!(
            bus.peek_external_background_summary("s1", 64, |_| true),
            Some((line, seq))
        );
        bus.commit_external_background_cursor("s1", seq);
        assert!(
            bus.peek_external_background_summary("s1", 512, |_| true)
                .is_none()
        );
    }

    #[test]
    fn background_summary_skips_output_reservation_when_count_needs_another_digit() {
        let (bus, _) = test_bus(32, 1 << 20, 8, 1 << 20);
        for i in 0..10 {
            bus.publish_external(ext_input(
                "build service",
                &i.to_string(),
                "completed",
                json!({}),
            ))
            .unwrap();
        }
        let expected = "External events: 10 new; use events/poll.";
        assert!(
            bus.peek_external_background_summary("s", expected.len() - 1, |_| {
                panic!("a notice that cannot fit must not reserve output")
            })
            .is_none()
        );
        let (short, _) = bus
            .peek_external_background_summary("s", expected.len(), |bytes| {
                assert_eq!(bytes, expected.len());
                true
            })
            .unwrap();
        assert_eq!(short, expected);
        assert_eq!(short.capacity(), expected.len());
    }

    #[test]
    fn background_summary_charges_grouping_and_fallback_without_consuming_events() {
        let output = BytePool::new(64 * 1024);
        let bus = EventBus::with_config(
            "test".into(),
            32,
            1 << 20,
            8,
            BytePool::new(1 << 20),
            Arc::clone(&output),
        );
        for (i, name) in ["one", "two", "one", "three", "four", "five"]
            .iter()
            .enumerate()
        {
            bus.publish_external(ext_input("ci", &i.to_string(), name, json!({})))
                .unwrap();
        }
        let mut held = Lease::empty(&output);
        let peek = |held: &mut Lease| {
            bus.peek_external_background_summary("s", 512, |bytes| held.try_resize(bytes))
        };
        let (detail, seq) = peek(&mut held).unwrap();
        assert_eq!(
            detail,
            "External events: 6 new (ci/pr/one x2, ci/pr/two, ci/pr/three, +2 more)"
        );
        assert_eq!(output.used(), held.bytes());
        drop(detail);
        held.shrink_to(0);

        // Admit initial scratch and one map entry, then refuse the remaining groups.
        let mut busy = output
            .try_acquire(output.limit() - (16 * 1024 + 512 + 600))
            .unwrap();
        let (short, next_seq) = peek(&mut held).unwrap();
        assert_eq!(next_seq, seq);
        assert_eq!(short, "External events: 6 new; use events/poll.");
        assert!(held.bytes() >= short.capacity());
        assert_eq!(output.used(), busy.bytes() + held.bytes());
        drop(short);
        held.shrink_to(0);

        assert!(busy.try_resize(output.limit()));
        assert!(peek(&mut held).is_none());
        drop(busy);
        assert_eq!(peek(&mut held).unwrap().1, seq);
        bus.commit_external_background_cursor("s", seq);
        assert!(peek(&mut held).is_none());
    }

    #[test]
    fn remove_session_clears_cursor_and_evicts_oldest_when_capped() {
        let pool = BytePool::new(1 << 20);
        let mut bus = EventBus::with_config(
            "ep000002".to_owned(),
            32,
            1 << 20,
            16,
            Arc::clone(&pool),
            pool,
        );
        bus.max_session_cursors = 3;
        bus.publish_external(ext_input("gh", "e1", "push", json!({})))
            .unwrap();

        assert!(bus.external_background_summary("s1").is_some());
        assert!(bus.external_background_summary("s1").is_none());
        bus.remove_session("s1");
        assert!(bus.external_background_summary("s1").is_some());

        // Touch s2, s3, then s4: cap is 3 so oldest (s1) is evicted.
        assert!(bus.external_background_summary("s2").is_some());
        assert!(bus.external_background_summary("s3").is_some());
        assert!(bus.external_background_summary("s4").is_some());
        assert_eq!(lock(&bus.state).session_cursors.len(), 3);
        assert!(!lock(&bus.state).session_cursors.contains_key("s1"));
        assert!(lock(&bus.state).session_cursors.contains_key("s4"));
    }

    #[test]
    fn stream_guard_enforces_active_stream_limit_and_releases_on_drop() {
        let pool = BytePool::new(1 << 20);
        let mut raw_bus = EventBus::with_config(
            "ep000003".to_owned(),
            16,
            1 << 20,
            8,
            Arc::clone(&pool),
            pool,
        );
        raw_bus.max_streams = 2;
        let bus = Arc::new(raw_bus);

        let g1 = bus.try_acquire_stream().unwrap();
        let g2 = bus.try_acquire_stream().unwrap();
        assert_eq!(bus.active_streams(), 2);

        let err = bus.try_acquire_stream().err().unwrap();
        assert_eq!(err.code(), -32025);
        assert_eq!(
            err.data(),
            Some(json!({ "limit": "active_event_streams", "max": 2 }))
        );

        drop(g1);
        assert_eq!(bus.active_streams(), 1);
        let _g3 = bus.try_acquire_stream().unwrap();
        assert_eq!(bus.active_streams(), 2);
        drop(g2);
        drop(_g3);
        assert_eq!(bus.active_streams(), 0);
    }

    #[test]
    fn external_event_schema_and_payload_use_sep3415_fields() {
        let (bus, _) = test_bus(16, 1 << 20, 8, 1 << 20);
        let list = bus.list_event_types().unwrap();
        let ext = list
            .value
            .events
            .iter()
            .find(|e| e.name == EVENT_EXTERNAL)
            .unwrap();
        let props = ext.payload_schema["properties"].as_object().unwrap();
        assert!(props.contains_key("eventId"));
        assert!(props.contains_key("timestamp"));
        assert!(!props.contains_key("upstreamEventId"));
        assert!(!props.contains_key("upstreamTruncated"));
        assert_eq!(
            ext.payload_schema["required"],
            json!(["source", "name", "eventId", "data"])
        );

        let start = bus.current_cursor();
        assert!(
            bus.publish_external(ExternalEventInput {
                event_type: None,
                source: "gh".into(),
                topic: None,
                name: "push".into(),
                event_id: "   ".into(),
                timestamp: None,
                data: json!({}),
            })
            .is_err()
        );
        assert!(
            bus.publish_external(ExternalEventInput {
                event_type: None,
                source: "gh".into(),
                topic: None,
                name: "push".into(),
                event_id: "ok-1".into(),
                timestamp: Some("   ".into()),
                data: json!({}),
            })
            .is_err()
        );

        let first = bus
            .publish_external(ExternalEventInput {
                event_type: Some(EVENT_EXTERNAL.into()),
                source: "gh".into(),
                topic: Some("main".into()),
                name: "push".into(),
                event_id: "sep-1".into(),
                timestamp: Some("2026-11-25T12:34:56Z".into()),
                data: json!({"sha": "abc"}),
            })
            .unwrap();
        assert!(!first.deduplicated);

        let dup = bus
            .publish_external(ExternalEventInput {
                event_type: None,
                source: "gh".into(),
                topic: None,
                name: "push".into(),
                event_id: "sep-1".into(),
                timestamp: None,
                data: json!({}),
            })
            .unwrap();
        assert!(dup.deduplicated);
        assert_eq!(dup.cursor, first.cursor);

        let polled = bus
            .poll(
                PollRequest {
                    name: EVENT_EXTERNAL.into(),
                    cursor: Some(start),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(polled.value.events.len(), 1);
        let payload = &polled.value.events[0].data;
        assert_eq!(payload["eventId"], "sep-1");
        assert_eq!(payload["timestamp"], "2026-11-25T12:34:56Z");
        assert!(payload.get("upstreamEventId").is_none());
        assert!(payload.get("upstreamTruncated").is_none());
    }

    #[test]
    fn unrecoverable_pool_exhaustion_preserves_ring_and_dedup() {
        // Leave exactly enough room for two retained records and their ordinary poll result.
        let (probe, probe_pool) = test_bus(16, 1 << 20, 8, 1 << 20);
        let probe_start = probe.current_cursor();
        for (id, n) in [("keep-1", 1), ("keep-2", 2)] {
            probe
                .publish_external_at(ext_input("gh", id, "push", json!({"n": n})), 999 + n)
                .unwrap();
        }
        let probe_result = probe
            .poll(
                PollRequest {
                    name: EVENT_EXTERNAL.into(),
                    cursor: Some(probe_start),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        let pool_limit = probe_pool.used();
        drop((probe_result, probe));
        assert_eq!(probe_pool.used(), 0);

        // An external lease pins all remaining room; eviction cannot admit a larger record.
        let (bus, pool) = test_bus(16, 1 << 20, 8, pool_limit);
        let start = bus.current_cursor();
        let first = bus
            .publish_external_at(ext_input("gh", "keep-1", "push", json!({"n": 1})), 1000)
            .unwrap();
        bus.publish_external_at(ext_input("gh", "keep-2", "push", json!({"n": 2})), 1001)
            .unwrap();
        let ring_charged = pool.used();
        assert_eq!(bus.ring_len(), 2);
        assert_eq!(bus.dedup_len(), 2);

        let pinned = pool.try_acquire(pool.available()).unwrap();
        let err = bus
            .publish_external_at(
                ext_input(
                    "gh",
                    "too-large",
                    "push",
                    json!({"pad": "x".repeat(ring_charged + 256)}),
                ),
                1002,
            )
            .unwrap_err();
        assert_eq!(err.code(), -32025);
        assert_eq!(
            err.data(),
            Some(json!({"limit": "process_memory", "max": pool.limit()}))
        );
        assert_eq!(bus.ring_len(), 2);
        assert_eq!(bus.dedup_len(), 2);

        let dup = bus
            .publish_external_at(ext_input("gh", "keep-1", "push", json!({"n": 99})), 1003)
            .unwrap();
        assert!(dup.deduplicated);
        assert_eq!(dup.cursor, first.cursor);

        drop(pinned);
        let polled = bus
            .poll(
                PollRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some(start),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(polled.value.events.len(), 2);
    }

    #[tokio::test]
    async fn paused_subscriber_does_not_wedge_default_event_bus_on_byte_eviction() {
        let bus = Arc::new(EventBus::new().unwrap());
        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    ..Default::default()
                },
                None,
            )
            .unwrap();

        let payload = json!({"blob": "x".repeat(60 * 1024)});
        let total = 200u64;
        assert!((total as usize) < DEFAULT_BROADCAST_CAPACITY);
        for i in 1..=total {
            bus.publish_external(ext_input("ci", &format!("big-{i}"), "log", payload.clone()))
                .unwrap_or_else(|e| panic!("publish {i} failed under paused subscriber: {e}"));
        }
        assert!(bus.ring_bytes() <= DEFAULT_MAX_BYTES);
        assert_eq!(bus.record_pool.used(), bus.ring_bytes());
        assert!(bus.ring_len() < total as usize);

        let item = sub.next().await.unwrap().unwrap();
        let StreamItem::Active(notice) = &item.value else {
            panic!("expected truncated active notice, got {:?}", item.value);
        };
        assert!(notice.truncated);
        assert_eq!(notice.cursor, format_cursor(bus.boot_epoch(), total));

        let live = bus
            .publish_external(ext_input(
                "ci",
                "after-eviction",
                "log",
                json!({"ok": true}),
            ))
            .unwrap();
        let next = sub.next().await.unwrap().unwrap();
        let StreamItem::Event(event) = &next.value else {
            panic!("expected live event after recovery, got {:?}", next.value);
        };
        assert_eq!(event.cursor, live.cursor);
        assert_eq!(event.data["eventId"], "after-eviction");
    }

    #[tokio::test]
    async fn cursor_reconnect_on_full_ring_allows_eviction_and_recovers_truncated_replay() {
        let (probe, probe_pool) = test_bus(16, 1 << 20, 16, 1 << 20);
        let payload = json!({"blob": "y".repeat(4096)});
        probe
            .publish_external_at(ext_input("ci", "p0", "log", payload.clone()), 1000)
            .unwrap();
        let one = probe_pool.used();
        drop(probe);

        let record_pool = BytePool::new(one * 2);
        let output_pool = BytePool::new(64 << 10);
        let bus = Arc::new(EventBus::with_config(
            "ep000001".to_owned(),
            16,
            record_pool.limit(),
            16,
            Arc::clone(&record_pool),
            Arc::clone(&output_pool),
        ));
        bus.publish_external_at(ext_input("ci", "r1", "log", payload.clone()), 1001)
            .unwrap();
        bus.publish_external_at(ext_input("ci", "r2", "log", payload.clone()), 1002)
            .unwrap();
        assert_eq!(bus.ring_len(), 2);
        assert_eq!(record_pool.used(), one * 2);

        let mut sub = bus
            .subscribe(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    cursor: Some("ep000001:0".to_owned()),
                    ..Default::default()
                },
                None,
            )
            .unwrap();
        assert_eq!(sub.initial_active().unwrap().value.cursor, "ep000001:0");

        bus.publish_external_at(ext_input("ci", "r3", "log", payload.clone()), 1003)
            .unwrap();
        assert_eq!(bus.ring_len(), 2);
        assert_eq!(record_pool.used(), one * 2);

        let item = sub.next().await.unwrap().unwrap();
        let StreamItem::Active(notice) = &item.value else {
            panic!("expected truncated active notice, got {:?}", item.value);
        };
        assert!(notice.truncated);
        assert_eq!(notice.cursor, "ep000001:3");

        bus.publish_external_at(ext_input("ci", "r4", "log", json!({"ok": 4})), 1004)
            .unwrap();
        let next = sub.next().await.unwrap().unwrap();
        let StreamItem::Event(event) = &next.value else {
            panic!(
                "expected live event after replay truncation, got {:?}",
                next.value
            );
        };
        assert_eq!(event.cursor, "ep000001:4");
        assert_eq!(event.data["eventId"], "r4");
    }

    #[tokio::test]
    async fn evicting_unrelated_events_delivers_surviving_match_and_keeps_ring_slots_boxed() {
        fn ring_slot_size<T>(_: &VecDeque<T>) -> usize {
            std::mem::size_of::<T>()
        }

        let payload = json!({"blob": "x".repeat(60 * 1024)});
        let filter_args = Some(json!({ "source": "target" }));

        for replay in [true, false] {
            let bus = Arc::new(EventBus::new().unwrap());
            assert_eq!(
                ring_slot_size(&lock(&bus.state).ring),
                std::mem::size_of::<usize>(),
                "ring slots must stay pointer-sized"
            );
            let epoch = bus.boot_epoch().to_owned();
            let make_sub = |cursor| {
                bus.subscribe(
                    SubscribeRequest {
                        name: EVENT_EXTERNAL.to_owned(),
                        arguments: filter_args.clone(),
                        cursor,
                        ..Default::default()
                    },
                    None,
                )
                .unwrap()
            };

            let mut pair = (!replay).then(|| (make_sub(None), make_sub(None)));
            for i in 1..=132u64 {
                let source = if i == 1 || i == 3 { "target" } else { "noise" };
                bus.publish_external(ext_input(source, &format!("e-{i}"), "ev", payload.clone()))
                    .unwrap();
            }
            assert_eq!(lock(&bus.state).oldest_seq(), Some(1));

            let (mut sub, mut sub_evict) = if replay {
                let start = Some(format_cursor(&epoch, 0));
                (make_sub(start.clone()), make_sub(start))
            } else {
                pair.take().unwrap()
            };

            for s in [&mut sub, &mut sub_evict] {
                let item = s.next().await.unwrap().unwrap();
                let StreamItem::Event(ev) = &item.value else {
                    panic!("replay={replay}: expected event 1, got {:?}", item.value);
                };
                assert_eq!(ev.data["eventId"], "e-1");
                assert_eq!(s.current_cursor().unwrap().value, format_cursor(&epoch, 1));
            }

            // Evict seq 1 and seq 2 while leaving matching seq 3 in the ring.
            for i in 133..=134u64 {
                bus.publish_external(ext_input("noise", &format!("e-{i}"), "ev", payload.clone()))
                    .unwrap();
            }
            assert_eq!(lock(&bus.state).oldest_seq(), Some(3));

            let item = sub.next().await.unwrap().unwrap();
            let StreamItem::Event(ev) = &item.value else {
                panic!(
                    "replay={replay}: expected surviving event 3, got {:?}",
                    item.value
                );
            };
            assert_eq!(ev.data["eventId"], "e-3");
            assert_eq!(
                sub.current_cursor().unwrap().value,
                format_cursor(&epoch, 3)
            );

            // Evicting seq 3 itself must still report truncation to a lagging subscriber.
            bus.publish_external(ext_input("noise", "e-135", "ev", payload.clone()))
                .unwrap();
            assert!(lock(&bus.state).oldest_seq().unwrap() > 3);
            let notice = sub_evict.next().await.unwrap().unwrap();
            let StreamItem::Active(active) = &notice.value else {
                panic!(
                    "replay={replay}: expected truncated active after evicting seq 3, got {:?}",
                    notice.value
                );
            };
            assert!(active.truncated);
            assert_eq!(active.cursor, format_cursor(&epoch, 135));
        }

        // Lookahead bumping replay_until must not apply replay max_age_ms to live events.
        let (bus, _) = test_bus(16, 1 << 20, 16, 1 << 20);
        bus.publish_external_at(ext_input("target", "r1", "ev", json!({})), 5_000)
            .unwrap();
        bus.publish_external_at(ext_input("noise", "r2", "ev", json!({})), 5_000)
            .unwrap();
        let mut sub = bus
            .subscribe_at(
                SubscribeRequest {
                    name: EVENT_EXTERNAL.to_owned(),
                    arguments: filter_args,
                    cursor: Some("ep000001:0".to_owned()),
                    max_age_ms: Some(1_000),
                    ..Default::default()
                },
                None,
                5_500,
            )
            .unwrap();
        bus.publish_external_at(ext_input("noise", "live-noise", "ev", json!({})), 1_000)
            .unwrap();
        bus.publish_external_at(ext_input("target", "live-old-ts", "ev", json!({})), 1_000)
            .unwrap();

        for expected in ["r1", "live-old-ts"] {
            let item = sub.next().await.unwrap().unwrap();
            let StreamItem::Event(ev) = &item.value else {
                panic!("expected event {expected}, got {:?}", item.value);
            };
            assert_eq!(ev.data["eventId"], expected);
        }
    }

    #[tokio::test]
    async fn broadcast_lag_dropping_only_scanned_notifications_delivers_surviving_match() {
        for publish_pair in [false, true] {
            let (bus, _) = test_bus(16, 1 << 20, 2, 1 << 20);
            bus.publish_external(ext_input("target", "m1", "ev", json!({})))
                .unwrap();
            let mut sub = bus
                .subscribe(
                    SubscribeRequest {
                        name: EVENT_EXTERNAL.to_owned(),
                        arguments: Some(json!({ "source": "target" })),
                        cursor: Some("ep000001:0".to_owned()),
                        ..Default::default()
                    },
                    None,
                )
                .unwrap();
            bus.publish_external(ext_input("noise", "n2", "ev", json!({})))
                .unwrap();
            bus.publish_external(ext_input("noise", "n3", "ev", json!({})))
                .unwrap();

            let first = sub.next().await.unwrap().unwrap();
            let StreamItem::Event(ev) = &first.value else {
                panic!(
                    "publish_pair={publish_pair}: expected m1, got {:?}",
                    first.value
                );
            };
            assert_eq!(ev.data["eventId"], "m1");

            bus.publish_external(ext_input("target", "m4", "ev", json!({})))
                .unwrap();
            if publish_pair {
                bus.publish_external(ext_input("target", "m5", "ev", json!({})))
                    .unwrap();
            }

            for expected in if publish_pair {
                &["m4", "m5"][..]
            } else {
                &["m4"][..]
            } {
                let item = sub.next().await.unwrap().unwrap();
                let StreamItem::Event(ev) = &item.value else {
                    panic!(
                        "publish_pair={publish_pair}: expected surviving {expected}, got {:?}",
                        item.value
                    );
                };
                assert_eq!(ev.data["eventId"], *expected);
            }

            // Genuine broadcast lag past broadcast_capacity=2 still reports truncation.
            let last_seq = if publish_pair { 8 } else { 7 };
            for i in (last_seq - 2)..=last_seq {
                bus.publish_external(ext_input("target", &format!("lag-{i}"), "ev", json!({})))
                    .unwrap();
            }
            let notice = sub.next().await.unwrap().unwrap();
            let StreamItem::Active(active) = &notice.value else {
                panic!(
                    "publish_pair={publish_pair}: expected truncated active, got {:?}",
                    notice.value
                );
            };
            assert!(active.truncated);
            assert_eq!(active.cursor, format!("ep000001:{last_seq}"));
        }
    }

    #[tokio::test]
    async fn idle_current_cursor_advances_past_lookahead_unrelated_events() {
        let filter_args = Some(json!({ "source": "target" }));
        for replay in [false, true] {
            let (bus, _) = test_bus(2, 1 << 20, 8, 1 << 20);
            let make_sub = |cursor| {
                bus.subscribe(
                    SubscribeRequest {
                        name: EVENT_EXTERNAL.to_owned(),
                        arguments: filter_args.clone(),
                        cursor,
                        ..Default::default()
                    },
                    None,
                )
                .unwrap()
            };
            let mut live_sub = (!replay).then(|| make_sub(None));
            bus.publish_external(ext_input("target", "m1", "ev", json!({})))
                .unwrap();
            bus.publish_external(ext_input("noise", "n2", "ev", json!({})))
                .unwrap();
            let mut sub = if replay {
                make_sub(Some("ep000001:0".to_owned()))
            } else {
                live_sub.take().unwrap()
            };

            let first = sub.next().await.unwrap().unwrap();
            let StreamItem::Event(ev) = &first.value else {
                panic!("replay={replay}: expected m1, got {:?}", first.value);
            };
            assert_eq!(ev.data["eventId"], "m1");
            assert_eq!(sub.current_cursor().unwrap().value, "ep000001:1");

            let idle = tokio::time::timeout(std::time::Duration::from_millis(20), sub.next()).await;
            assert!(idle.is_err(), "replay={replay}: expected idle timeout");
            let heartbeat_cursor = sub.current_cursor().unwrap().value;
            assert_eq!(
                heartbeat_cursor, "ep000001:2",
                "replay={replay}: idle heartbeat cursor must advance past scanned unrelated event"
            );

            // Evicting events 1 and 2 must not falsely truncate a reconnect from the heartbeat cursor.
            bus.publish_external(ext_input("target", "m3", "ev", json!({})))
                .unwrap();
            bus.publish_external(ext_input("noise", "n4", "ev", json!({})))
                .unwrap();
            let mut reconnected = make_sub(Some(heartbeat_cursor));
            assert!(!reconnected.initial_active().unwrap().value.truncated);
            let resumed = reconnected.next().await.unwrap().unwrap();
            let StreamItem::Event(ev) = &resumed.value else {
                panic!(
                    "replay={replay}: expected m3 on reconnect, got {:?}",
                    resumed.value
                );
            };
            assert_eq!(ev.data["eventId"], "m3");
        }
    }
}
