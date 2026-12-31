use super::events::{build_event_notification, send_event_notification};
use super::leases::{Principal, application_input_owner, inferred_base, reserve_response_content};
use super::schema::portable_schema;
use super::server::{Backend, Server};
use crate::config::{InstructionsToolMode, Tools, compose_instructions};
use crate::env::LaunchContext;
use crate::events;
use crate::id;
use crate::lease;
use crate::service::Service;
use crate::tasks::session::Session;
use crate::transfer::{self, TransferEndpoint};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{CallToolResult, ContentBlock, InitializeRequestParams};
use rmcp::service::RequestContext;
use rmcp::{RoleServer, ServerHandler};
use std::sync::{Arc, OnceLock};

mod portable_schema_tests {
    use super::*;
    use crate::tasks::{Limits, Tasks};
    use serde_json::{Value, json};

    fn exec_prose(text: &str) -> &str {
        text.split_once("\n\nHost: ").expect("exec host footer").0
    }

    #[test]
    fn router_keeps_the_full_descriptions_without_codemode_instructions_on_plain_exec() {
        let launch = LaunchContext::current().unwrap();
        let tools = Tools {
            codemode: false,
            transfer: false,
            yolo: false,
            patch: false,
        };
        let plain = Server::build_router(&launch, tools, None).list_all();
        assert!(!plain.iter().any(|tool| tool.name == "codemode"));
        let exec = plain.iter().find(|tool| tool.name == "exec").unwrap();
        let enabled = Server::build_router(
            &launch,
            Tools {
                codemode: true,
                ..tools
            },
            None,
        )
        .list_all();
        let code = enabled.iter().find(|tool| tool.name == "codemode").unwrap();
        let description = code.description.as_deref().unwrap();
        let mut expected = include_str!("../description.md").trim_end().to_owned();
        let script = include_str!("../description-codemode.md");
        assert_eq!(
            Server::codemode_tool_attr().description.as_deref(),
            Some(script)
        );
        if cfg!(all(windows, feature = "legacy-windows")) {
            let sampling = description
                .strip_prefix(script)
                .unwrap()
                .strip_prefix('\n')
                .unwrap();
            assert!(sampling.starts_with("winpty samples the console."));
            expected.push_str("\n\n");
            expected.push_str(sampling);
            expected.push(' ');
        } else {
            assert_eq!(description, script);
            if cfg!(windows) {
                expected.push_str("\n\nConPTY repaints the whole screen after a resize. ");
            }
        }
        if cfg!(windows) {
            expected.push_str(include_str!("../description-windows.md").trim_end());
        }
        assert_eq!(exec_prose(exec.description.as_deref().unwrap()), expected);
    }

    /// Simulates Gemini web's MCP JSON Schema -> OpenAPI 3.0 declaration converter.
    fn gemini_convert(node: &Value) -> Value {
        let Some(obj) = node.as_object() else {
            return json!({});
        };
        let mut out = serde_json::Map::new();
        if let Some(desc) = obj.get("description") {
            out.insert("description".into(), desc.clone());
        }
        if let Some(ty) = obj.get("type").and_then(Value::as_str) {
            out.insert("type".into(), json!(ty.to_ascii_uppercase()));
        }
        if let Some(en) = obj.get("enum") {
            out.insert("enum".into(), en.clone());
        }
        if let Some(req) = obj.get("required") {
            out.insert("required".into(), req.clone());
        }
        if let Some(items) = obj.get("items") {
            out.insert("items".into(), gemini_convert(items));
        }
        if let Some(props) = obj.get("properties").and_then(Value::as_object) {
            let mut converted = serde_json::Map::new();
            for (k, v) in props {
                converted.insert(k.clone(), gemini_convert(v));
            }
            out.insert("properties".into(), Value::Object(converted));
        }
        if let Some(any_of) = obj.get("anyOf").and_then(Value::as_array) {
            out.insert(
                "any_of".into(),
                Value::Array(any_of.iter().map(gemini_convert).collect()),
            );
        }
        Value::Object(out)
    }

    fn assert_portable_and_gemini_typed(path: &str, schema: &Value, gemini: &Value) {
        let obj = schema
            .as_object()
            .unwrap_or_else(|| panic!("{path}: not an object"));
        for forbidden in [
            "$ref",
            "$defs",
            "definitions",
            "$schema",
            "anyOf",
            "oneOf",
            "allOf",
            "not",
            "prefixItems",
            "additionalItems",
            "patternProperties",
            "dependentSchemas",
            "format",
        ] {
            assert!(
                !obj.contains_key(forbidden),
                "{path} still contains {forbidden}: {schema}"
            );
        }
        assert!(
            obj.get("type").and_then(Value::as_str).is_some(),
            "{path} lacks scalar string type: {schema}"
        );
        assert!(
            gemini.get("type").and_then(Value::as_str).is_some(),
            "{path} lost its type under Gemini conversion: {gemini}"
        );
        if let Some(en) = obj.get("enum") {
            assert_eq!(
                obj.get("type"),
                Some(&json!("string")),
                "{path}: enum must be string"
            );
            assert_eq!(gemini.get("enum"), Some(en), "{path}: Gemini lost enum");
        }
        if let Some(items) = obj.get("items") {
            assert_portable_and_gemini_typed(&format!("{path}.items"), items, &gemini["items"]);
        }
        if let Some(props) = obj.get("properties").and_then(Value::as_object) {
            for (k, v) in props {
                assert_portable_and_gemini_typed(
                    &format!("{path}.{k}"),
                    v,
                    &gemini["properties"][k],
                );
            }
        }
    }

    #[tokio::test]
    async fn every_tool_schema_is_portable_and_preserves_types_in_a_modeled_gemini_conversion() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let launch = Arc::new(LaunchContext::current().unwrap());
        let backend = Backend::Local {
            service: Arc::new(Service::new(tasks, true)),
            session: Arc::new(OnceLock::new()),
            launch: Arc::clone(&launch),
            daemon: true,
        };
        let transfer = Some(TransferEndpoint::Fixed {
            table: Arc::new(transfer::Transfers::new()),
            base: Arc::from("http://127.0.0.1:1/"),
        });
        let server = Server::new(
            backend,
            &launch,
            transfer,
            Tools {
                codemode: true,
                transfer: true,
                yolo: false,
                patch: false,
            },
            None,
            InstructionsToolMode::Off,
        );
        let tools = server.router.list_all();
        assert_eq!(tools.len(), 6);
        let mut by_name = std::collections::HashMap::new();
        for tool in tools {
            let schema = Value::Object((*tool.input_schema).clone());
            let gemini = gemini_convert(&schema);
            assert_portable_and_gemini_typed(&tool.name, &schema, &gemini);
            assert_eq!(
                schema["additionalProperties"],
                json!(false),
                "{}",
                tool.name
            );
            let desc = tool.description.as_deref().unwrap_or_default();
            let prose = if tool.name == "exec" {
                exec_prose(desc)
            } else {
                desc
            };
            assert!(!prose.contains("libproc"));
            if matches!(tool.name.as_ref(), "exec" | "codemode") {
                assert_eq!(
                    prose.contains("winpty samples"),
                    cfg!(all(windows, feature = "legacy-windows"))
                );
                assert!(
                    prose.contains("transcript") && prose.contains("keys"),
                    "{prose}"
                );
            }
            if tool.name == "exec" {
                assert!(prose.contains("PTY (pty: true):"), "{prose}");
                assert_eq!(
                    prose.contains("ConPTY"),
                    cfg!(all(windows, not(feature = "legacy-windows")))
                );
                assert_eq!(prose.contains("MSYS_NO_PATHCONV=1"), cfg!(windows));
                assert_eq!(prose.contains("PowerShell"), cfg!(windows));
            }
            by_name.insert(tool.name.into_owned(), (schema, gemini));
        }
        let (exec_s, exec_g) = &by_name["exec"];
        let (code_s, code_g) = &by_name["codemode"];
        assert_eq!(code_s["required"], json!(["code"]));
        assert_eq!(code_s["properties"]["language"]["type"], "string");
        assert_eq!(
            code_s["properties"]["language"]["enum"],
            json!(["js", "python"])
        );
        assert_eq!(code_s["properties"]["sessionId"]["type"], "string");
        assert_eq!(
            code_g["properties"]["language"]["enum"],
            json!(["js", "python"])
        );
        let (edit_s, edit_g) = &by_name["edit"];
        let expected_actions = json!(["start", "poll", "kill", "list", "transcript"]);
        for name in ["pty", "keys", "keyDelayMs", "screen", "cols", "rows"] {
            assert!(exec_s["properties"][name].is_object(), "{name}");
        }
        for name in [
            "screenContains",
            "screenContainsMatches",
            "screenAppears",
            "screenAppearsMatches",
            "screenGone",
        ] {
            assert!(
                exec_s["properties"]["returnWhen"]["properties"][name].is_object(),
                "{name}"
            );
        }
        if cfg!(all(windows, feature = "legacy-windows")) {
            assert!(
                exec_s["properties"]["pty"]["description"]
                    .as_str()
                    .unwrap()
                    .contains("winpty")
            );
            assert!(
                exec_s["properties"]["raw"]["description"]
                    .as_str()
                    .unwrap()
                    .contains("reconstructed VT")
            );
        }
        assert_eq!(exec_s["properties"]["action"]["enum"], expected_actions);
        assert_eq!(exec_g["properties"]["action"]["type"], json!("STRING"));
        assert_eq!(exec_g["properties"]["action"]["enum"], expected_actions);
        assert!(edit_s["properties"]["edits"]["items"]["properties"]["oldText"].is_object());
        assert!(edit_s["properties"]["edits"]["items"]["properties"]["newText"].is_object());
        assert_eq!(
            edit_g["properties"]["edits"]["items"]["properties"]["oldText"]["type"],
            json!("STRING")
        );
        // The wire constraints match. Each tool describes its own behavior and defaults.
        let constraints = |field: &Value| {
            let mut schema = field.as_object().unwrap().clone();
            schema.remove("description");
            schema
        };
        for shared in ["waitMs", "killAfterMs", "truncate", "maxBytes"] {
            assert_eq!(
                constraints(&code_s["properties"][shared]),
                constraints(&exec_s["properties"][shared]),
                "codemode.{shared} diverged from exec.{shared}"
            );
        }
        for rw_field in ["outputContains", "outputMatches", "quietMs"] {
            assert_eq!(
                constraints(&code_s["properties"]["returnWhen"]["properties"][rw_field]),
                constraints(&exec_s["properties"]["returnWhen"]["properties"][rw_field]),
                "returnWhen.{rw_field} diverged"
            );
        }
        assert!(
            code_s["properties"]["killAfterMs"]["description"]
                .as_str()
                .unwrap()
                .contains("Tasks the script already started keep running")
        );
        assert_eq!(
            exec_s["properties"]["truncate"]["enum"],
            json!(["head_tail", "head", "tail"])
        );
        assert_eq!(
            exec_s["properties"]["maxBytes"]["maximum"],
            json!(4_194_304)
        );
        assert!(code_s["properties"].get("raw").is_none());

        // Chained $ref -> nullable anyOf -> oneOf inside $defs flattens cleanly while
        // preserving property names such as "format" and "type" inside `properties`.
        let tricky = portable_schema(json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$defs": {
                "Mode": {
                    "oneOf": [
                        {"const": "fast", "description": "quick"},
                        {"const": "full", "description": "complete"}
                    ]
                },
                "NullableMode": {
                    "anyOf": [{"$ref": "#/$defs/Mode"}, {"type": "null"}]
                }
            },
            "type": "object",
            "properties": {
                "mode": {"description": "Run mode.", "$ref": "#/$defs/NullableMode"},
                "format": {"type": ["string", "null"], "description": "Output format."}
            }
        }));
        let tricky_g = gemini_convert(&tricky);
        assert_portable_and_gemini_typed("tricky", &tricky, &tricky_g);
        assert_eq!(
            tricky["properties"]["mode"]["enum"],
            json!(["fast", "full"])
        );
        assert_eq!(
            tricky["properties"]["mode"]["description"],
            json!("Run mode. fast: quick full: complete")
        );
        assert_eq!(tricky["properties"]["format"]["type"], json!("string"));
    }
}

mod instructions_tool_tests {
    use super::*;
    use crate::config::{
        INSTRUCTIONS_TOOL, MOVE_INSTRUCTIONS_POINTER, instructions_tool_mode_of,
        server_instructions,
    };
    use serde_json::{Value, json};
    use std::ffi::OsStr;

    #[test]
    fn parser_accepts_strict_lowercase_values_and_rejects_invalid() {
        assert_eq!(
            instructions_tool_mode_of(None),
            Ok(InstructionsToolMode::Off)
        );
        assert_eq!(
            instructions_tool_mode_of(Some(OsStr::new("off"))),
            Ok(InstructionsToolMode::Off)
        );
        assert_eq!(
            instructions_tool_mode_of(Some(OsStr::new("move"))),
            Ok(InstructionsToolMode::Move)
        );
        assert_eq!(
            instructions_tool_mode_of(Some(OsStr::new("copy"))),
            Ok(InstructionsToolMode::Copy)
        );

        for bad in [
            "", "true", "false", "on", "OFF", "Move", "COPY", " off ", "move\n", "1", "0",
        ] {
            let err = instructions_tool_mode_of(Some(OsStr::new(bad))).unwrap_err();
            assert_eq!(
                err,
                format!("invalid {INSTRUCTIONS_TOOL} {bad:?}; expected off, move, or copy")
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStrExt;
            let err = instructions_tool_mode_of(Some(OsStr::from_bytes(b"\xff"))).unwrap_err();
            assert!(
                err.starts_with(&format!("invalid {INSTRUCTIONS_TOOL} "))
                    && err.ends_with("; expected off, move, or copy"),
                "{err}"
            );
        }

        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStringExt;
            let value = std::ffi::OsString::from_wide(&[0xD800]);
            let err = instructions_tool_mode_of(Some(&value)).unwrap_err();
            assert!(
                err.starts_with(&format!("invalid {INSTRUCTIONS_TOOL} "))
                    && err.ends_with("; expected off, move, or copy"),
                "{err}"
            );
        }
    }

    #[test]
    fn compose_instructions_matches_spec_matrix() {
        let extra = "    host rule 1\n第二行\n";
        for daemon_owned in [false, true] {
            for codemode in [false, true] {
                let base = server_instructions(daemon_owned, codemode, None);
                let full = server_instructions(daemon_owned, codemode, Some(extra));

                let (proto, tool) =
                    compose_instructions(daemon_owned, codemode, None, InstructionsToolMode::Off);
                assert_eq!(proto, base);
                assert_eq!(tool, None);

                let (proto, tool) = compose_instructions(
                    daemon_owned,
                    codemode,
                    Some(extra),
                    InstructionsToolMode::Off,
                );
                assert_eq!(proto, full);
                assert_eq!(tool, None);

                let (proto, tool) =
                    compose_instructions(daemon_owned, codemode, None, InstructionsToolMode::Move);
                assert_eq!(proto, base);
                assert_eq!(tool.as_deref(), Some(base.as_ref()));

                let (proto, tool) = compose_instructions(
                    daemon_owned,
                    codemode,
                    Some(extra),
                    InstructionsToolMode::Move,
                );
                assert_eq!(
                    proto.as_ref(),
                    format!("{base}\n\n{MOVE_INSTRUCTIONS_POINTER}")
                );
                assert_eq!(tool.as_deref(), Some(extra));

                let (proto, tool) =
                    compose_instructions(daemon_owned, codemode, None, InstructionsToolMode::Copy);
                assert_eq!(proto, base);
                assert_eq!(tool.as_deref(), Some(base.as_ref()));

                let (proto, tool) = compose_instructions(
                    daemon_owned,
                    codemode,
                    Some(extra),
                    InstructionsToolMode::Copy,
                );
                assert_eq!(proto, full);
                assert_eq!(tool.as_deref(), Some(full.as_ref()));
            }
        }
    }

    #[test]
    fn build_router_registers_instructions_tool_with_exact_schema_and_annotations() {
        let launch = LaunchContext::current().unwrap();
        let expected_schema = json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false,
        });
        let description = "    host-specific directive\n第二行\n";

        for yolo in [false, true] {
            let tools = Tools {
                codemode: false,
                transfer: false,
                yolo,
                patch: false,
            };

            let absent = Server::build_router(&launch, tools, None);
            assert!(
                absent
                    .list_all()
                    .iter()
                    .all(|tool| tool.name != "instructions")
            );

            let present = Server::build_router(&launch, tools, Some(description));
            let tool = present
                .list_all()
                .into_iter()
                .find(|tool| tool.name == "instructions")
                .expect("instructions tool registered");
            assert_eq!(tool.description.as_deref(), Some(description));
            assert_eq!(Value::Object((*tool.input_schema).clone()), expected_schema);
            let annotations = tool.annotations.expect("instructions annotations");
            assert_eq!(annotations.title.as_deref(), Some("Server instructions"));
            assert_eq!(annotations.read_only_hint, Some(true));
            assert_eq!(annotations.destructive_hint, Some(false));
            assert_eq!(annotations.idempotent_hint, Some(!yolo));
            assert_eq!(annotations.open_world_hint, Some(false));
        }
    }
}

mod metadata_budget_tests {
    use super::*;

    #[test]
    fn application_input_admission_precedes_copies_and_keeps_control_for_management() {
        let args: crate::service::schema::Request = serde_json::from_value(serde_json::json!({
            "action":"poll", "taskId":"aaaaaaaa-1", "keys":vec!["x"; 128], "keyDelayMs":0
        }))
        .unwrap();
        let slots = args.key_slot_bytes();
        assert_eq!(slots, 128 * std::mem::size_of::<String>());
        let id = rmcp::model::RequestId::String("ordinary-id".into());
        let borrowed = (&args, &id);
        let needed = 4 * lease::json_len(&borrowed).unwrap() + slots;
        for (limit, fits) in [(needed - 1, false), (needed, true)] {
            let pool = lease::BytePool::new(limit);
            let control = lease::BytePool::new(needed);
            let result = application_input_owner(&borrowed, None, &pool, &control, false, slots);
            assert_eq!(result.is_ok(), fits);
            assert_eq!(control.used(), 0, "ordinary tools cannot use control space");
            drop(result);
            assert_eq!(pool.used(), 0);
        }
        let full = lease::BytePool::new(0);
        let control = lease::BytePool::new(needed);
        let held = application_input_owner(&borrowed, None, &full, &control, true, slots).unwrap();
        assert_eq!(control.used(), needed);
        let inherited =
            application_input_owner(&borrowed, Some(&held), &full, &full, false, slots).unwrap();
        drop(held);
        assert_eq!(
            control.used(),
            needed,
            "an existing owner is shared, not recharged"
        );
        drop(inherited);
        assert_eq!(control.used(), 0);
    }

    #[test]
    fn metadata_workspace_refuses_before_copy_and_releases_at_handoff() {
        let pool = lease::BytePool::new(32);
        let held = reserve_response_content(&pool, 32).unwrap();
        assert!(reserve_response_content(&pool, 1).is_err());
        let result = CallToolResult::success(vec![ContentBlock::text("ordinary metadata")]);
        assert_eq!(pool.used(), 32);
        // Returning this official SDK value does not transfer the application's
        // workspace. SDK-owned later allocations are explicitly out of scope.
        drop(held);
        assert_eq!(pool.used(), 0);
        assert_eq!(
            result.content[0].as_text().unwrap().text,
            "ordinary metadata"
        );
    }
}

mod event_notification_tests {
    use super::*;
    use crate::tasks::{Limits, Tasks};
    use rmcp::model::{ClientJsonRpcMessage, ServerJsonRpcMessage};
    use rmcp::transport::Transport;
    use tokio::sync::{mpsc, oneshot};

    struct HeldNotification {
        message: ServerJsonRpcMessage,
        complete: oneshot::Sender<()>,
    }

    struct TestServer;

    impl ServerHandler for TestServer {}

    struct PausedTransport(mpsc::Sender<HeldNotification>);

    impl Transport<RoleServer> for PausedTransport {
        type Error = std::io::Error;

        fn send(
            &mut self,
            message: ServerJsonRpcMessage,
        ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
            let outgoing = self.0.clone();
            async move {
                let (complete, waiting) = oneshot::channel();
                outgoing
                    .send(HeldNotification { message, complete })
                    .await
                    .map_err(|_| std::io::Error::other("test receiver closed"))?;
                waiting
                    .await
                    .map_err(|_| std::io::Error::other("test send dropped"))
            }
        }

        async fn receive(&mut self) -> Option<ClientJsonRpcMessage> {
            std::future::pending().await
        }

        async fn close(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn event_notification_backpressure_does_not_delay_stream_cancel() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let service = Arc::new(Service::new(tasks, false));
        let bus = Arc::clone(service.event_bus());
        let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
        let server = Server::new(
            Backend::Local {
                service,
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            },
            &launch,
            None,
            Tools::default(),
            None,
            InstructionsToolMode::Off,
        );
        let (outgoing, mut queued) = mpsc::channel(1);
        let mut peer =
            rmcp::service::serve_directly(server.clone(), PausedTransport(outgoing), None);
        let context = RequestContext::new(
            rmcp::model::RequestId::String("stream-cancel".into()),
            peer.peer().clone(),
        );
        let cancel = context.ct.clone();
        let mut streaming = tokio::spawn(async move {
            server
                .handle_events_stream(
                    Some(serde_json::json!({"name": events::EVENT_EXTERNAL})),
                    context,
                )
                .await
        });
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), queued.recv())
            .await
            .unwrap()
            .unwrap();
        let value = serde_json::to_value(&pending.message).unwrap();
        assert_eq!(value["method"], "notifications/events/active");
        assert_eq!(bus.active_streams(), 1);

        cancel.cancel();
        let completed = tokio::time::timeout(std::time::Duration::from_secs(5), &mut streaming)
            .await
            .expect("cancel must release the subscription before the notification can be written")
            .unwrap()
            .unwrap();
        assert_eq!(completed.0["resultType"], "complete");
        assert_eq!(bus.active_streams(), 0);
        drop(pending.message);
        pending.complete.send(()).unwrap();
        peer.close().await.unwrap();
    }
    #[tokio::test]
    async fn event_notification_cancel_keeps_owners_until_transport_drops_it() {
        let (outgoing, mut queued) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(outgoing), None);
        let context = RequestContext::new(
            rmcp::model::RequestId::String("stream-owner".into()),
            peer.peer().clone(),
        );
        let cancel = context.ct.clone();
        let payload_pool = lease::BytePool::new(64);
        let metadata_pool = lease::BytePool::new(64);
        let payload = serde_json::json!({"cursor": "current"});
        let payload_bytes = lease::json_len(&payload).unwrap();
        let metadata_bytes = lease::json_len(&context.id).unwrap();
        let params = lease::Owned::new(
            payload,
            lease::Owner::new(payload_pool.try_acquire(payload_bytes).unwrap()),
        );
        let metadata = lease::Owner::new(metadata_pool.try_acquire(metadata_bytes).unwrap());
        let mut sending = tokio::spawn(async move {
            send_event_notification(
                &context,
                "notifications/events/heartbeat",
                params,
                &context.id,
                &metadata,
            )
            .await
        });
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), queued.recv())
            .await
            .unwrap()
            .unwrap();

        cancel.cancel();
        assert!(
            !tokio::time::timeout(std::time::Duration::from_secs(5), &mut sending)
                .await
                .expect("notification send must observe cancellation while transport is paused")
                .unwrap()
        );
        assert_eq!(payload_pool.used(), payload_bytes);
        assert_eq!(metadata_pool.used(), metadata_bytes);
        drop(pending.message);
        assert_eq!(payload_pool.used(), 0);
        assert_eq!(metadata_pool.used(), 0);
        pending.complete.send(()).unwrap();
        peer.close().await.unwrap();
    }

    #[tokio::test]
    async fn event_notification_pre_cancel_sends_no_notification() {
        let (outgoing, mut queued) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(outgoing), None);
        let context = RequestContext::new(
            rmcp::model::RequestId::String("stream-pre-cancel".into()),
            peer.peer().clone(),
        );
        context.ct.cancel();
        assert!(
            !tokio::time::timeout(
                std::time::Duration::from_secs(5),
                send_event_notification(
                    &context,
                    "notifications/events/active",
                    lease::Owned::new(serde_json::json!({}), lease::Owner::default()),
                    &context.id,
                    &lease::Owner::default(),
                ),
            )
            .await
            .expect("a pre-cancelled request must not wait for the transport")
        );

        let after_cancel = tokio::spawn(async move {
            context
                .peer
                .send_notification(build_event_notification(
                    "notifications/events/heartbeat",
                    serde_json::json!({"cursor": "after-cancel"}),
                    &context.id,
                ))
                .await
        });
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), queued.recv())
            .await
            .unwrap()
            .unwrap();
        let value = serde_json::to_value(&pending.message).unwrap();
        assert_eq!(value["method"], "notifications/events/heartbeat");
        assert_eq!(value["params"]["cursor"], "after-cancel");
        drop(pending.message);
        pending.complete.send(()).unwrap();
        after_cancel.await.unwrap().unwrap();
        peer.close().await.unwrap();
    }

    #[tokio::test]
    async fn http_stateless_requests_share_launch_while_stateful_sessions_isolate_caches() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let service = Arc::new(Service::new(tasks, true));
        let shared_launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
        let principal_session = Session::new(
            "t1".into(),
            "http-t1".into(),
            Arc::new(shared_launch.for_session()),
        );
        let principals: Arc<[Arc<Session>]> = Arc::from([Arc::clone(&principal_session)]);
        let make_http_server = || {
            let mut server = Server::new(
                Backend::Local {
                    service: Arc::clone(&service),
                    session: Arc::new(OnceLock::new()),
                    launch: Arc::clone(&shared_launch),
                    daemon: true,
                },
                &shared_launch,
                None,
                Tools::default(),
                None,
                InstructionsToolMode::Off,
            );
            server.principals = Some(Arc::clone(&principals));
            server
        };

        let init_params: InitializeRequestParams = serde_json::from_value(serde_json::json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "http-stateful", "version": "1.0" }
        }))
        .unwrap();

        // Stateless initialize leaves calls on the pre-built principal session.
        let stateless_server = make_http_server().with_stateless_http(true);
        let (tx0, _rx0) = mpsc::channel(1);
        let mut peer0 = rmcp::service::serve_directly(TestServer, PausedTransport(tx0), None);
        stateless_server
            .initialize(
                init_params.clone(),
                RequestContext::new(
                    rmcp::model::RequestId::String("init-stateless".into()),
                    peer0.peer().clone(),
                ),
            )
            .await
            .unwrap();
        let mut stateless_ctx = RequestContext::new(
            rmcp::model::RequestId::String("stateless".into()),
            peer0.peer().clone(),
        );
        let (mut parts, ()) = ::http::Request::new(()).into_parts();
        parts.extensions.insert(Principal(0));
        stateless_ctx.extensions.insert(parts);
        let resolved = stateless_server.session(&stateless_ctx).unwrap();
        assert!(Arc::ptr_eq(&resolved, &principal_session));
        if let Backend::Local {
            session, launch, ..
        } = &stateless_server.backend
        {
            assert!(session.get().is_none());
            assert!(Arc::ptr_eq(launch, &shared_launch));
        }
        peer0.close().await.unwrap();

        // Stateful HTTP initialize isolates each session's LaunchContext from shared_launch and peers.
        let stateful_a = make_http_server();
        let (txa, _rxa) = mpsc::channel(1);
        let mut peera = rmcp::service::serve_directly(TestServer, PausedTransport(txa), None);
        stateful_a
            .initialize(
                init_params.clone(),
                RequestContext::new(
                    rmcp::model::RequestId::String("init-a".into()),
                    peera.peer().clone(),
                ),
            )
            .await
            .unwrap();
        let sess_a = stateful_a
            .session(&RequestContext::new(
                rmcp::model::RequestId::String("call-a".into()),
                peera.peer().clone(),
            ))
            .unwrap();
        peera.close().await.unwrap();

        let stateful_b = make_http_server();
        let (txb, _rxb) = mpsc::channel(1);
        let mut peerb = rmcp::service::serve_directly(TestServer, PausedTransport(txb), None);
        stateful_b
            .initialize(
                init_params,
                RequestContext::new(
                    rmcp::model::RequestId::String("init-b".into()),
                    peerb.peer().clone(),
                ),
            )
            .await
            .unwrap();
        let sess_b = stateful_b
            .session(&RequestContext::new(
                rmcp::model::RequestId::String("call-b".into()),
                peerb.peer().clone(),
            ))
            .unwrap();
        peerb.close().await.unwrap();

        assert!(!Arc::ptr_eq(&sess_a.launch, &shared_launch));
        assert!(!Arc::ptr_eq(&sess_b.launch, &shared_launch));
        assert!(!Arc::ptr_eq(&sess_a.launch, &sess_b.launch));

        // Stdio server (principals: None) shares its single LaunchContext directly.
        let stdio_server = Server::new(
            Backend::Local {
                service: Arc::clone(&service),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&shared_launch),
                daemon: false,
            },
            &shared_launch,
            None,
            Tools::default(),
            None,
            InstructionsToolMode::Off,
        );
        let (txs, _rxs) = mpsc::channel(1);
        let mut peers = rmcp::service::serve_directly(TestServer, PausedTransport(txs), None);
        let stdio_sess = stdio_server
            .session(&RequestContext::new(
                rmcp::model::RequestId::String("stdio".into()),
                peers.peer().clone(),
            ))
            .unwrap();
        assert!(Arc::ptr_eq(&stdio_sess.launch, &shared_launch));
        peers.close().await.unwrap();
    }

    #[test]
    fn instance_pools_never_touch_globals_and_control_plane_falls_back_to_control_memory() {
        const EXACT_NAME: &str = "mcp::tests::event_notification_tests::instance_pools_never_touch_globals_and_control_plane_falls_back_to_control_memory";
        if !std::env::args().any(|arg| arg == "--exact") {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", EXACT_NAME, "--nocapture"])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(verify_instance_pool_isolation());
    }

    fn metadata_server(
        main_limit: usize,
        control_limit: usize,
        extra: &str,
    ) -> (Server, Arc<lease::BytePool>, Arc<lease::BytePool>) {
        let pool = lease::BytePool::new(main_limit);
        let control = lease::BytePool::new(control_limit);
        let launch = Arc::new(
            LaunchContext::new(std::env::temp_dir(), Vec::new())
                .with_memory(Arc::clone(&pool))
                .with_control_memory(Arc::clone(&control)),
        );
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let server = Server::new(
            Backend::Local {
                service: Arc::new(Service::new(tasks, false)),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            },
            &launch,
            None,
            Tools::default(),
            Some(extra),
            InstructionsToolMode::Copy,
        );
        (server, pool, control)
    }

    fn metadata_init() -> InitializeRequestParams {
        serde_json::from_value(serde_json::json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "pool-isolation", "version": "1.0" }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn stdio_patch_delivery_overload_does_not_replay_an_append() {
        use super::super::leases::RequestLeases;
        use rmcp::model::{CallToolResponse, RequestId};

        let dir = std::env::temp_dir().join(format!(
            "fastexec-patch-reply-{}",
            id::random_chars(10).unwrap()
        ));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("changes.txt");
        std::fs::write(&path, b"base\n").unwrap();

        // The input owner charges four copies of the ID. Leave enough for the
        // file operation but less than one more ID for the outbound success.
        const ID_BYTES: usize = 1 << 20;
        let pool = lease::BytePool::new(4 * ID_BYTES + ID_BYTES / 2);
        let control = lease::BytePool::new(2 * ID_BYTES);
        let launch = Arc::new(
            LaunchContext::new(dir.clone(), vec![(crate::env::PATCH.into(), "on".into())])
                .with_memory(Arc::clone(&pool))
                .with_control_memory(Arc::clone(&control)),
        );
        let leases = Arc::new(RequestLeases::default());
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let server = Server::new(
            Backend::Local {
                service: Arc::new(Service::new(Arc::clone(&tasks), false)),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            },
            &launch,
            None,
            Tools {
                patch: true,
                ..Default::default()
            },
            None,
            InstructionsToolMode::Off,
        )
        .with_stdio_leases(Arc::clone(&leases));
        let (tx, _rx) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);
        let id = RequestId::String("r".repeat(ID_BYTES).into());
        let ctx = RequestContext::new(id.clone(), peer.peer().clone());
        let call = serde_json::from_value(serde_json::json!({
            "name": "edit",
            "arguments": {"patch": "*** Begin Patch\n*** Update File: changes.txt\n+once\n*** End Patch"}
        })).unwrap();
        let CallToolResponse::Complete(reply) = server.call_tool(call, ctx).await.unwrap() else {
            panic!("expected a terminal patch reply");
        };
        assert_eq!(reply.is_error, Some(true));
        let text = &reply.content[0].as_text().unwrap().text;
        assert!(text.contains("while delivering the result"), "{text}");
        assert!(
            text.contains("Inspect any affected files before retrying"),
            "{text}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"base\nonce\n");
        assert_eq!(pool.used(), 0);
        assert!(control.used() >= ID_BYTES);
        drop(reply);
        drop(leases.take(&id).unwrap());
        assert_eq!(control.used(), 0);
        peer.close().await.unwrap();
        tasks.shutdown();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn stdio_metadata_stays_charged_through_encoding() {
        use super::super::leases::RequestLeases;
        use crate::cli::stdio::StdioTransport;
        use rmcp::model::{RequestId, ServerResult};

        async fn reply(
            server: &Server,
            method: &str,
            ctx: RequestContext<RoleServer>,
        ) -> Result<ServerResult, rmcp::ErrorData> {
            Ok(match method {
                "initialize" => {
                    ServerResult::InitializeResult(server.initialize(metadata_init(), ctx).await?)
                }
                "server/discover" => ServerResult::DiscoverResult(server.discover(ctx).await?),
                "tools/list" => ServerResult::ListToolsResult(server.list_tools(None, ctx).await?),
                "instructions" => ServerResult::CallToolResult(
                    server
                        .instructions(Parameters(serde_json::Map::new()), ctx)
                        .await?,
                ),
                _ => unreachable!(),
            })
        }

        let extra = "x".repeat(8 << 10);
        for control_only in [false, true] {
            // Use one pool at a time to make the exact peak observable.
            let (main, reserve) = if control_only {
                (0, 128 << 10)
            } else {
                (128 << 10, 0)
            };
            let (server, pool, control) = metadata_server(main, reserve, &extra);
            let leases = Arc::new(RequestLeases::default());
            let server = server.with_stdio_leases(Arc::clone(&leases));
            let active = if control_only { &control } else { &pool };
            let (tx, _rx) = mpsc::channel(1);
            let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);
            let (mut reader, writer) = tokio::io::duplex(64);
            let mut transport = StdioTransport::with_pools(
                tokio::io::empty(),
                writer,
                Arc::clone(&leases),
                Arc::clone(&pool),
                Arc::clone(&control),
            );

            for method in [
                "initialize",
                "server/discover",
                "tools/list",
                "instructions",
            ] {
                let id = RequestId::String(method.into());
                let context = || RequestContext::new(id.clone(), peer.peer().clone());
                let result = reply(&server, method, context()).await;
                if control_only && matches!(method, "initialize" | "instructions") {
                    assert!(result.unwrap_err().message.contains("memory budget"));
                    assert!(leases.take(&id).is_none());
                    assert_eq!(active.used(), 0);
                    continue;
                }
                let message = ServerJsonRpcMessage::response(result.unwrap(), id.clone());
                let wire = lease::json_len(&message).unwrap() + 1;
                let workspace = active.used();
                assert!(
                    workspace >= extra.len(),
                    "queued {method} lost its workspace"
                );
                assert!(!leases.on_cancel(&id));

                // No prepaid line. Leave exactly one final frame beside the response.
                let held = active.try_acquire(active.available() - wire).unwrap();
                let mut sending = Box::pin(transport.send(message));
                assert!(leases.take(&id).is_none());
                assert_eq!(active.used() - held.bytes(), workspace);
                tokio::select! {
                    biased;
                    _ = &mut sending => panic!("the frame must wait for the reader"),
                    _ = tokio::task::yield_now() => {}
                }
                assert_eq!(active.used() - held.bytes(), wire);
                let mut frame = vec![0; wire];
                tokio::try_join!(
                    sending,
                    tokio::io::AsyncReadExt::read_exact(&mut reader, &mut frame)
                )
                .unwrap();
                assert_eq!(frame.last(), Some(&b'\n'));
                drop(held);
                assert_eq!(active.used(), 0);

                let cancelled = context();
                cancelled.ct.cancel();
                assert!(reply(&server, method, cancelled).await.is_err());
                assert!(leases.take(&id).is_none());
                assert_eq!(active.used(), 0);

                // Cancelling an unpolled transport send drops its payload and lease together.
                let result = reply(&server, method, context()).await.unwrap();
                let sending = transport.send(ServerJsonRpcMessage::response(result, id.clone()));
                assert_eq!(active.used(), workspace);
                drop(sending);
                assert_eq!(active.used(), 0);

                // A one-byte shortage must refuse encoding and release the source.
                let result = reply(&server, method, context()).await.unwrap();
                let message = ServerJsonRpcMessage::response(result, id.clone());
                let held = active.try_acquire(active.available() - (wire - 1)).unwrap();
                let err = tokio::select! {
                    biased;
                    sent = transport.send(message) => sent.unwrap_err(),
                    _ = std::future::ready(()) => panic!("an unadmitted frame reached the writer"),
                };
                assert_eq!(err.kind(), std::io::ErrorKind::OutOfMemory);
                assert!(leases.take(&id).is_none());
                drop(held);
                assert_eq!(active.used(), 0);
            }
            peer.close().await.unwrap();
        }
    }

    async fn verify_instance_pool_isolation() {
        assert_eq!(lease::process_pool().used(), 0);
        assert_eq!(lease::control_pool().used(), 0);

        let init_params = metadata_init();
        let make_server = |main_limit, control_limit| {
            metadata_server(main_limit, control_limit, "extra directive")
        };

        // 1. Both isolated pools saturated (0 bytes): all 6 paths refuse/drop without touching globals.
        {
            let (server, pool, control) = make_server(0, 0);
            let (outgoing, mut queued) = mpsc::channel(4);
            let mut peer =
                rmcp::service::serve_directly(TestServer, PausedTransport(outgoing), None);
            let ctx = |id: &str| {
                RequestContext::new(
                    rmcp::model::RequestId::String(id.into()),
                    peer.peer().clone(),
                )
            };

            let init_err = server
                .initialize(init_params.clone(), ctx("init-full"))
                .await
                .unwrap_err();
            assert!(
                init_err
                    .message
                    .contains("Server active memory budget is full")
            );
            let instr_err = server
                .instructions(Parameters(serde_json::Map::new()), ctx("instr-full"))
                .await
                .unwrap_err();
            assert!(
                instr_err
                    .message
                    .contains("Server active memory budget is full")
            );
            let disc_err = server.discover(ctx("disc-full")).await.unwrap_err();
            assert!(
                disc_err
                    .message
                    .contains("Server active memory budget is full")
            );
            let list_err = server.list_tools(None, ctx("list-full")).await.unwrap_err();
            assert!(
                list_err
                    .message
                    .contains("Server active memory budget is full")
            );
            let ev_err = server
                .handle_events_poll(
                    Some(serde_json::json!({"name": "no.such.event"})),
                    ctx("poll-full"),
                )
                .await
                .unwrap_err();
            assert_eq!(ev_err.code.0, -32025);
            assert!(
                ev_err.message.contains(
                    "Server active memory budget is full while preparing the event error"
                )
            );

            let mut prog_ctx = ctx("prog-full");
            prog_ctx.meta.set_progress_token(rmcp::model::ProgressToken(
                rmcp::model::NumberOrString::Number(1),
            ));
            let (sender, forwarder) = server.progress(&prog_ctx);
            sender
                .as_ref()
                .unwrap()
                .send(Some((
                    1.0,
                    "dropped-progress".to_owned(),
                    lease::BytePool::new(16).try_acquire(16).unwrap(),
                )))
                .unwrap();
            tokio::task::yield_now().await;
            drop(sender);
            drop(forwarder);
            assert!(queued.try_recv().is_err());

            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 0);
            assert_eq!(lease::process_pool().used(), 0);
            assert_eq!(lease::control_pool().used(), 0);
            peer.close().await.unwrap();
        }

        // 2. Main pool saturated (0 bytes), control pool ample: initialize and instructions stay
        // refused, while discover, list_tools, event errors and progress can use control memory.
        {
            let (server, pool, control) = make_server(0, 64 * 1024);
            let (outgoing, mut queued) = mpsc::channel(4);
            let mut peer =
                rmcp::service::serve_directly(TestServer, PausedTransport(outgoing), None);
            let ctx = |id: &str| {
                RequestContext::new(
                    rmcp::model::RequestId::String(id.into()),
                    peer.peer().clone(),
                )
            };

            assert!(
                server
                    .initialize(init_params.clone(), ctx("init-ctrl"))
                    .await
                    .is_err()
            );
            assert!(
                server
                    .instructions(Parameters(serde_json::Map::new()), ctx("instr-ctrl"))
                    .await
                    .is_err()
            );
            assert_eq!(control.used(), 0);

            let discovered = server.discover(ctx("disc-ctrl")).await.unwrap();
            assert!(!discovered.supported_versions.is_empty());
            let listed = server.list_tools(None, ctx("list-ctrl")).await.unwrap();
            assert!(!listed.tools.is_empty());
            let ev_err = server
                .handle_events_poll(
                    Some(serde_json::json!({"name": "no.such.event"})),
                    ctx("poll-ctrl"),
                )
                .await
                .unwrap_err();
            assert_eq!(ev_err.code.0, -32023);

            let stream_err = tokio::select! {
                reply = server.handle_events_stream(
                    Some(serde_json::json!({"name": events::EVENT_EXTERNAL})),
                    ctx("stream-ctrl"),
                ) => reply.unwrap_err(),
                _ = queued.recv() => panic!("a stream must not start on control memory"),
            };
            assert_eq!(stream_err.code.0, -32025);
            assert_eq!(
                stream_err.data,
                Some(serde_json::json!({"limit": "process_memory", "max": 0}))
            );
            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 0);

            let mut prog_ctx = ctx("prog-ctrl");
            prog_ctx.meta.set_progress_token(rmcp::model::ProgressToken(
                rmcp::model::NumberOrString::Number(2),
            ));
            let (sender, _forwarder) = server.progress(&prog_ctx);
            let msg = "control-progress-payload";
            sender
                .as_ref()
                .unwrap()
                .send(Some((
                    2.0,
                    msg.to_owned(),
                    control.try_acquire(msg.len()).unwrap(),
                )))
                .unwrap();
            let pending = tokio::time::timeout(std::time::Duration::from_secs(5), queued.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 2 * msg.len());
            assert_eq!(lease::process_pool().used(), 0);
            assert_eq!(lease::control_pool().used(), 0);
            sender.as_ref().unwrap().send_replace(None);
            assert_eq!(control.used(), msg.len());
            drop(pending.message);
            assert_eq!(control.used(), 0);
            pending.complete.send(()).unwrap();
            peer.close().await.unwrap();
        }

        // 3. Main pool ample, control pool zero: initialize and instructions succeed on instance main pool.
        {
            let (server, pool, control) = make_server(64 * 1024, 0);
            let (outgoing, _queued) = mpsc::channel(1);
            let mut peer =
                rmcp::service::serve_directly(TestServer, PausedTransport(outgoing), None);
            let ctx = |id: &str| {
                RequestContext::new(
                    rmcp::model::RequestId::String(id.into()),
                    peer.peer().clone(),
                )
            };

            server
                .initialize(init_params, ctx("init-main"))
                .await
                .unwrap();
            let instr = server
                .instructions(Parameters(serde_json::Map::new()), ctx("instr-main"))
                .await
                .unwrap();
            assert_eq!(instr.is_error, Some(false));
            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 0);
            assert_eq!(lease::process_pool().used(), 0);
            assert_eq!(lease::control_pool().used(), 0);
            peer.close().await.unwrap();
        }
    }

    #[test]
    fn stdio_response_claim_orders_cancellation_before_reader_commit() {
        use super::super::leases::RequestLeases;
        use rmcp::model::RequestId;
        use tokio_util::sync::CancellationToken;

        let pool = lease::BytePool::new(64);
        let requests = RequestLeases::default();
        let cancel = CancellationToken::new();
        let id = RequestId::Number(1);
        assert!(requests.on_cancel(&id));
        assert!(!requests.claim_response(&id, &cancel, &pool));
        assert!(requests.take(&id).is_none());

        requests.on_request(&id);
        let prepaid = pool.try_acquire(64).unwrap();
        assert!(requests.claim_response(&id, &cancel, &pool));
        assert!(!requests.on_cancel(&id));
        requests.insert(id.clone(), &cancel, lease::Lease::empty(&pool), prepaid);
        let (_, wire, _) = requests.take(&id).unwrap();
        assert_eq!(wire.bytes(), 64);
        drop(wire);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn refused_response_registration_returns_owners_until_the_payload_is_dropped() {
        use super::super::leases::RequestLeases;
        use rmcp::model::RequestId;
        use tokio_util::sync::CancellationToken;

        struct Payload(Arc<lease::BytePool>);
        impl Drop for Payload {
            fn drop(&mut self) {
                assert_eq!(
                    self.0.used(),
                    64,
                    "response owners must outlive the payload"
                );
            }
        }
        for reason in ["cancelled", "closed", "cancel-notice"] {
            let pool = lease::BytePool::new(64);
            let requests = RequestLeases::default();
            let id = RequestId::Number(1);
            let cancel = CancellationToken::new();
            match reason {
                "cancelled" => cancel.cancel(),
                "closed" => requests.close(),
                _ => assert!(requests.on_cancel(&id)),
            }
            let payload = Payload(Arc::clone(&pool));
            let returned = requests
                .register_response(
                    id.clone(),
                    &cancel,
                    pool.try_acquire(32).unwrap(),
                    pool.try_acquire(16).unwrap(),
                    lease::Owner::new(pool.try_acquire(16).unwrap()),
                )
                .unwrap_err();
            assert!(requests.take(&id).is_none());
            drop(payload);
            assert_eq!(pool.used(), 64);
            drop(returned);
            assert_eq!(pool.used(), 0);
        }
    }

    fn stdio_event_server(
        pool: &Arc<lease::BytePool>,
        control: &Arc<lease::BytePool>,
        projection: &Arc<lease::BytePool>,
        leases: &Arc<super::super::leases::RequestLeases>,
    ) -> (Server, String) {
        use serde_json::json;

        let mut service = Service::new(Tasks::new(Limits::OFF).unwrap(), false);
        service.event_bus = Arc::new(events::EventBus::with_config(
            "epoch".into(),
            8,
            1 << 20,
            8,
            lease::BytePool::new(1 << 20),
            Arc::clone(projection),
        ));
        let cursor = service.event_bus().current_cursor();
        for id in ["one", "two"] {
            let event = json!({
                "source": "work", "name": "report", "eventId": id, "data": "a".repeat(40 << 10)
            });
            service
                .event_bus()
                .publish_external(serde_json::from_value(event).unwrap())
                .unwrap();
        }
        let launch = Arc::new(
            LaunchContext::new(std::env::temp_dir(), Vec::new())
                .with_memory(Arc::clone(pool))
                .with_control_memory(Arc::clone(control)),
        );
        let server = Server::new(
            Backend::Local {
                service: Arc::new(service),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            },
            &launch,
            None,
            Tools::default(),
            None,
            InstructionsToolMode::Off,
        )
        .with_stdio_leases(Arc::clone(leases));
        (server, cursor)
    }

    #[tokio::test]
    async fn stdio_stream_completion_keeps_metadata_after_notifications_drain() {
        use super::super::leases::RequestLeases;
        use rmcp::model::RequestId;
        use serde_json::json;

        let projection = lease::BytePool::new(1 << 20);
        let pool = lease::BytePool::new(1 << 20);
        let control = lease::BytePool::new(128 << 10);
        let leases = Arc::new(RequestLeases::default());
        let (server, cursor) = stdio_event_server(&pool, &control, &projection, &leases);
        let (tx, mut queued) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);
        for cancel in [true, false] {
            let id = RequestId::String("subscription".into());
            let ctx = RequestContext::new(id.clone(), peer.peer().clone());
            let ct = ctx.ct.clone();
            let params = Some(json!({"name": events::EVENT_EXTERNAL, "cursor": cursor}));
            let drain = async {
                let active = queued.recv().await.unwrap();
                assert_eq!(
                    serde_json::to_value(&active.message).unwrap()["method"],
                    "notifications/events/active"
                );
                drop(active.message);
                let metadata = pool.used();
                assert!(metadata > 0);
                if cancel {
                    ct.cancel();
                    let _ = active.complete.send(());
                } else {
                    // Refuse the first queued event after releasing the active notice.
                    let full = projection.try_acquire(projection.limit()).unwrap();
                    active.complete.send(()).unwrap();
                    let terminated = queued.recv().await.unwrap();
                    let notice = serde_json::to_value(&terminated.message).unwrap();
                    assert_eq!(notice["method"], "notifications/events/terminated");
                    assert_eq!(notice["params"]["error"]["code"], -32025);
                    drop(terminated.message);
                    terminated.complete.send(()).unwrap();
                    drop(full);
                }
                metadata
            };
            let (result, metadata) =
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    tokio::join!(server.handle_events_stream(params, ctx), drain)
                })
                .await
                .unwrap();
            let result = result.unwrap();
            assert_eq!(
                result.0,
                json!({
                    "resultType": "complete",
                    "_meta": {"io.modelcontextprotocol/subscriptionId": "subscription"}
                })
            );
            let held = leases.take(&id);
            assert_eq!(held.is_some(), !cancel);
            assert_eq!(pool.used(), if cancel { 0 } else { metadata });
            drop(result);
            drop(held);
            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 0);
            assert_eq!(projection.used(), 0);
        }
        peer.close().await.unwrap();
    }

    #[tokio::test]
    async fn stdio_event_replies_hold_the_projection_until_encoding_and_wire_until_write() {
        use super::super::leases::RequestLeases;
        use crate::cli::stdio::StdioTransport;
        use rmcp::model::{RequestId, ServerResult};
        use serde_json::json;

        let projection = lease::BytePool::new(1 << 20);
        let pool = lease::BytePool::new(1 << 20);
        let control = lease::BytePool::new(128 << 10);
        let leases = Arc::new(RequestLeases::default());
        let (server, cursor) = stdio_event_server(&pool, &control, &projection, &leases);
        let (tx, _rx) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);
        let context = |id| RequestContext::new(id, peer.peer().clone());
        let poll = || Some(json!({"name": events::EVENT_EXTERNAL, "cursor": cursor}));

        let (mut reader, writer) = tokio::io::duplex(64);
        let mut transport = StdioTransport::with_pools(
            tokio::io::empty(),
            writer,
            Arc::clone(&leases),
            Arc::clone(&pool),
            Arc::clone(&control),
        );
        let unknown = || Some(json!({"name": "no.such.event"}));
        for case in ["list", "poll", "poll-error", "stream-error"] {
            let id = RequestId::String(case.into());
            let ctx = context(id.clone());
            let (message, source) = if case.ends_with("-error") {
                let error = if case == "poll-error" {
                    server.handle_events_poll(unknown(), ctx).await.unwrap_err()
                } else {
                    server
                        .handle_events_stream(unknown(), ctx)
                        .await
                        .unwrap_err()
                };
                assert_eq!(error.code.0, -32023);
                let std::borrow::Cow::Owned(message) = &error.message else {
                    panic!("the event error must own its dynamic message");
                };
                assert!(message.contains("no.such.event"));
                assert_eq!(control.used(), message.capacity() + 256);
                assert_eq!(error.data, Some(json!({"kind": "event"})));
                (
                    ServerJsonRpcMessage::error(error, Some(id.clone())),
                    &control,
                )
            } else {
                let result = if case == "list" {
                    server.handle_events_list(None, ctx).await.unwrap()
                } else {
                    server.handle_events_poll(poll(), ctx).await.unwrap()
                };
                assert_eq!(result.0["events"].as_array().unwrap().len(), 2);
                let message =
                    ServerJsonRpcMessage::response(ServerResult::CustomResult(result), id.clone());
                assert_eq!(pool.used(), lease::json_len(&message).unwrap() + 1);
                (message, &projection)
            };
            let wire = lease::json_len(&message).unwrap() + 1;
            assert!(source.used() > 0, "queued {case} lost its owner");
            assert!(!leases.on_cancel(&id));

            let mut sending = Box::pin(transport.send(message));
            assert!(leases.take(&id).is_none());
            assert!(source.used() > 0);
            tokio::select! {
                biased;
                _ = &mut sending => panic!("the frame must wait for the reader"),
                _ = tokio::task::yield_now() => {}
            }
            assert_eq!(source.used(), 0);
            assert_eq!(pool.used(), wire);
            let mut frame = vec![0; wire];
            tokio::try_join!(
                sending,
                tokio::io::AsyncReadExt::read_exact(&mut reader, &mut frame)
            )
            .unwrap();
            assert_eq!(frame.last(), Some(&b'\n'));
            assert_eq!(pool.used(), 0);
            assert_eq!(control.used(), 0);
        }

        let cancelled = RequestId::Number(3);
        assert!(leases.on_cancel(&cancelled));
        assert!(
            server
                .handle_events_poll(poll(), context(cancelled.clone()))
                .await
                .is_err()
        );
        assert!(leases.take(&cancelled).is_none());
        assert_eq!(projection.used(), 0);
        assert_eq!(pool.used(), 0);

        let id = RequestId::Number(6);
        let ctx = context(id.clone());
        ctx.ct.cancel();
        assert!(server.handle_events_poll(unknown(), ctx).await.is_err());
        assert!(leases.take(&id).is_none());
        assert_eq!(control.used(), 0);
        assert_eq!(pool.used(), 0);

        let full = pool.try_acquire(pool.limit()).unwrap();
        let id = RequestId::Number(4);
        let list = server
            .handle_events_list(None, context(id.clone()))
            .await
            .unwrap();
        let held = leases.take(&id).unwrap();
        assert_eq!(control.used(), held.1.bytes());
        assert!(control.used() > 0);
        drop(list);
        drop(held);

        // Even a roomy control pool cannot absorb a large poll frame.
        let id = RequestId::Number(5);
        let err = server
            .handle_events_poll(poll(), context(id.clone()))
            .await
            .unwrap_err();
        assert_eq!(err.code.0, -32025);
        assert_eq!(
            err.data,
            Some(json!({"limit": "process_memory", "max": pool.limit()}))
        );
        let held = leases.take(&id).unwrap();
        assert!(control.used() > held.1.bytes());
        drop(err);
        drop(held);
        assert_eq!(projection.used(), 0);
        assert_eq!(control.used(), 0);
        drop(full);
        peer.close().await.unwrap();
    }

    #[tokio::test]
    async fn skill_projections_reserve_and_hold_main_pool_bytes_through_stdio_encoding() {
        use super::super::leases::RequestLeases;
        use rmcp::model::{GetSkillRequestParams, ReadResourceDirectoryRequestParams, RequestId};

        let dir = std::env::temp_dir().join(format!(
            "fastexec-skill-projection-{}",
            id::random_chars(10).unwrap()
        ));
        std::fs::create_dir_all(dir.join("demo/docs")).unwrap();
        std::fs::write(
            dir.join("demo/SKILL.md"),
            b"---\nname: demo\ndescription: Documentation examples\nmetadata:\n  labels: [daily, weekly]\n---\n# Demo\n",
        )
        .unwrap();
        for index in 0..260 {
            std::fs::write(
                dir.join(format!("demo/docs/guide-{index:03}.md")),
                b"# Guide\n",
            )
            .unwrap();
        }
        std::fs::write(dir.join("demo/module.wasm"), b"\0asm\x01\0\0\0").unwrap();
        std::fs::write(dir.join("demo/zeros.bin"), [0; 3072]).unwrap();
        let catalog_pool = lease::BytePool::new(4 << 20);
        let catalog = Arc::new(crate::skills::load(&dir, &catalog_pool).unwrap());
        let pool = lease::BytePool::new(2 << 20);
        let control = lease::BytePool::new(64 << 10);
        let launch = Arc::new(
            LaunchContext::new(dir.clone(), Vec::new())
                .with_memory(Arc::clone(&pool))
                .with_control_memory(Arc::clone(&control)),
        );
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let leases = Arc::new(RequestLeases::default());
        let server = Server::new(
            Backend::Local {
                service: Arc::new(Service::new(tasks, false)),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            },
            &launch,
            None,
            Tools::default(),
            None,
            InstructionsToolMode::Off,
        )
        .with_skills(Some(Arc::clone(&catalog)))
        .with_stdio_leases(Arc::clone(&leases));
        let (tx, _rx) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);
        let context = |id| RequestContext::new(RequestId::Number(id), peer.peer().clone());
        let get_request = || {
            serde_json::from_value::<GetSkillRequestParams>(
                serde_json::json!({"uri": "skill://demo/SKILL.md"}),
            )
            .unwrap()
        };
        let directory_request = || {
            serde_json::from_value::<ReadResourceDirectoryRequestParams>(
                serde_json::json!({"uri": "skill://demo/docs"}),
            )
            .unwrap()
        };
        let check_queued = |id, result_bytes: usize| {
            let (staging, outbound, owner) = leases.take(&RequestId::Number(id)).unwrap();
            assert!(staging.bytes() >= result_bytes);
            assert!(outbound.bytes() > 0);
            assert_eq!(pool.used(), staging.bytes() + outbound.bytes());
            assert_eq!(control.used(), 0);
            (staging, outbound, owner)
        };

        let listed = server.handle_list_skills(None, context(1)).await.unwrap();
        assert_eq!(listed.skills.len(), 1);
        let resources = &catalog.skills()[0].resources;
        let manifest_bytes = resources.iter().fold(0, |total, entry| {
            total
                + std::mem::size_of::<rmcp::model::SkillResource>()
                + entry.uri.len()
                + entry.digest.len()
        });
        let held = check_queued(1, manifest_bytes);
        drop(listed);
        drop(held);
        assert_eq!(pool.used(), 0);

        let got = server
            .handle_get_skill(get_request(), context(2))
            .await
            .unwrap();
        let held = check_queued(2, manifest_bytes);
        drop(got);
        drop(held);
        assert_eq!(pool.used(), 0);

        let directory = server
            .handle_read_resource_directory(directory_request(), context(3))
            .await
            .unwrap();
        assert_eq!(directory.resources.len(), 256);
        assert_eq!(directory.next_cursor.as_deref(), Some("256"));
        let directory_bytes = directory.resources.iter().fold(0, |total, entry| {
            total
                + std::mem::size_of::<rmcp::model::Resource>()
                + entry.uri.len()
                + entry.name.len()
                + entry.mime_type.as_ref().unwrap().len()
        });
        let held = check_queued(3, directory_bytes);
        drop(directory);
        drop(held);
        assert_eq!(pool.used(), 0);

        let encoded = "A".repeat(4096);
        for (id, name, field, payload) in [
            (10, "docs/guide-000.md", "text", "# Guide\n"),
            (11, "module.wasm", "blob", "AGFzbQEAAAA="),
            (12, "zeros.bin", "blob", encoded.as_str()),
        ] {
            let uri = format!("skill://demo/{name}");
            let request = serde_json::from_value(serde_json::json!({"uri": uri})).unwrap();
            let rmcp::model::ReadResourceResponse::Complete(response) = server
                .handle_read_resource(request, context(id))
                .await
                .unwrap()
            else {
                panic!("expected a complete skill resource");
            };
            let result = serde_json::to_value(&response).unwrap();
            let item = &result["contents"][0];
            assert_eq!(item["uri"], uri);
            assert_eq!(item[field], payload);
            let bytes = std::mem::size_of::<rmcp::model::ResourceContents>()
                + uri.len()
                + item["mimeType"].as_str().unwrap().len()
                + payload.len();
            let held = check_queued(id, bytes);
            assert_eq!(held.0.bytes(), bytes);
            drop(response);
            drop(held);
            assert_eq!(pool.used(), 0);
        }

        let full = pool.try_acquire(pool.limit()).unwrap();
        assert_eq!(
            server
                .handle_list_skills(None, context(4))
                .await
                .unwrap_err()
                .code
                .0,
            -32603
        );
        assert_eq!(
            server
                .handle_get_skill(get_request(), context(5))
                .await
                .unwrap_err()
                .code
                .0,
            -32603
        );
        assert_eq!(
            server
                .handle_read_resource_directory(directory_request(), context(6))
                .await
                .unwrap_err()
                .code
                .0,
            -32603
        );
        assert_eq!(pool.used(), full.bytes());
        assert_eq!(control.used(), 0);
        drop(full);

        let cancelled = context(7);
        cancelled.ct.cancel();
        assert!(
            server
                .handle_get_skill(get_request(), cancelled)
                .await
                .is_err()
        );
        assert!(leases.take(&RequestId::Number(7)).is_none());
        assert_eq!(pool.used(), 0);
        assert_eq!(control.used(), 0);

        // HTTP responses must keep both staging (live result) and outbound (serialized JSON)
        // charged until serialization drops the Rust result and LeaseBody releases outbound.
        let http_slot = super::super::leases::HttpResponseLease::default();
        let (mut parts, _) = ::http::Request::new(()).into_parts();
        parts.extensions.insert(http_slot.clone());
        let mut http_ctx = context(8);
        http_ctx.extensions.insert(parts);
        let http_got = server
            .handle_get_skill(get_request(), http_ctx)
            .await
            .unwrap();
        let outbound_len = lease::json_len(&http_got).unwrap();
        assert!(
            pool.used() >= manifest_bytes + outbound_len,
            "HTTP response must keep staging ({manifest_bytes}+) and outbound ({outbound_len}+) charged while result is live; used={}",
            pool.used()
        );
        assert_eq!(control.used(), 0);
        drop(http_got);
        http_slot.release_staging();
        assert!(
            pool.used() >= outbound_len && pool.used() < manifest_bytes + outbound_len,
            "releasing staging should keep only outbound ({outbound_len}+) held; used={}",
            pool.used()
        );
        http_slot.close();
        assert_eq!(pool.used(), 0);

        let closed_slot = super::super::leases::HttpResponseLease::default();
        closed_slot.close();
        let (mut closed_parts, _) = ::http::Request::new(()).into_parts();
        closed_parts.extensions.insert(closed_slot);
        let mut closed_ctx = context(9);
        closed_ctx.extensions.insert(closed_parts);
        assert!(
            server
                .handle_get_skill(get_request(), closed_ctx)
                .await
                .is_err()
        );
        assert_eq!(pool.used(), 0);

        peer.close().await.unwrap();
        drop((server, catalog));
        assert_eq!(catalog_pool.used(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn inferred_base_and_transfer_support_http2_authority_and_reject_userinfo_or_duplicate_hosts()
     {
        let dir = std::env::temp_dir().join(format!(
            "fastexec-mcp-transfer-{}",
            id::random_chars(10).unwrap()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let sample = dir.join("item.txt");
        std::fs::write(&sample, b"hello").unwrap();

        let tasks = Tasks::new(Limits::OFF).unwrap();
        let service = Arc::new(Service::new(tasks, true));
        let launch = Arc::new(LaunchContext::new(dir.clone(), Vec::new()));
        let table = Arc::new(transfer::Transfers::new());
        let server = Server::new(
            Backend::Local {
                service,
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: true,
            },
            &launch,
            Some(TransferEndpoint::Http {
                table: Arc::clone(&table),
                public_root: None,
            }),
            Tools {
                codemode: false,
                transfer: true,
                yolo: false,
                patch: false,
            },
            None,
            InstructionsToolMode::Off,
        );
        let (tx, _rx) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);

        let call_transfer = |parts: ::http::request::Parts| {
            let mut ctx =
                RequestContext::new(rmcp::model::RequestId::Number(1), peer.peer().clone());
            ctx.extensions.insert(parts);
            let path = sample.to_string_lossy().into_owned();
            server.transfer(Parameters(transfer::Request { path }), ctx)
        };

        // HTTP/2 request without Host header uses :authority and :scheme.
        let (h2_https_parts, ()) = ::http::Request::builder()
            .uri("https://127.0.0.1:8787/mcp")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(
            inferred_base(&h2_https_parts).unwrap(),
            "https://127.0.0.1:8787/"
        );
        let ok_res = call_transfer(h2_https_parts).await;
        assert_eq!(ok_res.is_error, Some(false));
        let ok_text = &ok_res.content[0].as_text().unwrap().text;
        assert!(
            ok_text.starts_with("https://127.0.0.1:8787/t/"),
            "{ok_text}"
        );

        // X-Forwarded-Proto overrides :scheme in both directions.
        let (xfp_https, ()) = ::http::Request::builder()
            .uri("http://[::1]:8787/mcp")
            .header("x-forwarded-proto", "https, http")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(inferred_base(&xfp_https).unwrap(), "https://[::1]:8787/");
        let (xfp_http, ()) = ::http::Request::builder()
            .uri("https://localhost:8787/mcp")
            .header("x-forwarded-proto", "http")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(inferred_base(&xfp_http).unwrap(), "http://localhost:8787/");

        // Missing both Host and :authority fails with the canonical message.
        let (no_host, ()) = ::http::Request::builder()
            .uri("/mcp")
            .body(())
            .unwrap()
            .into_parts();
        assert_eq!(
            inferred_base(&no_host).unwrap_err(),
            "Cannot make a transfer URL: the request names no Host."
        );

        // Empty host (`:8787`) is rejected.
        let (empty_host, ()) = ::http::Request::builder()
            .uri("/mcp")
            .header(::http::header::HOST, ":8787")
            .body(())
            .unwrap()
            .into_parts();
        assert!(inferred_base(&empty_host).is_err());

        // Userinfo in Host or HTTP/2 :authority is rejected without echoing credentials.
        let (evil_header, ()) = ::http::Request::builder()
            .uri("/mcp")
            .header(::http::header::HOST, "evil@127.0.0.1:8787")
            .body(())
            .unwrap()
            .into_parts();
        let err = inferred_base(&evil_header).unwrap_err();
        assert!(!err.contains("evil"), "{err}");
        let bad_res = call_transfer(evil_header).await;
        assert_eq!(bad_res.is_error, Some(true));

        let evil_uri = ::http::Uri::builder()
            .scheme("http")
            .authority("evil@127.0.0.1:8787")
            .path_and_query("/mcp")
            .build()
            .unwrap();
        let (evil_h2, ()) = ::http::Request::builder()
            .uri(evil_uri)
            .body(())
            .unwrap()
            .into_parts();
        let err = inferred_base(&evil_h2).unwrap_err();
        assert!(!err.contains("evil"), "{err}");
        let bad_h2_res = call_transfer(evil_h2).await;
        assert_eq!(bad_h2_res.is_error, Some(true));

        // Duplicate Host headers are rejected even when identical.
        for second in ["127.0.0.1:8787", "localhost:8787"] {
            let (mut dup_parts, ()) = ::http::Request::builder()
                .uri("http://127.0.0.1:8787/mcp")
                .body(())
                .unwrap()
                .into_parts();
            dup_parts
                .headers
                .append(::http::header::HOST, "127.0.0.1:8787".parse().unwrap());
            dup_parts
                .headers
                .append(::http::header::HOST, second.parse().unwrap());
            assert!(inferred_base(&dup_parts).is_err());
            let dup_res = call_transfer(dup_parts).await;
            assert_eq!(dup_res.is_error, Some(true));
        }

        peer.close().await.unwrap();
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn concurrent_backend_local_drops_always_remove_event_bus_session_cursor() {
        let tasks = Tasks::new(Limits::OFF).unwrap();
        let service = Arc::new(Service::new(tasks, false));
        let bus = Arc::clone(service.event_bus());
        bus.publish_external(events::ExternalEventInput {
            event_type: None,
            source: "ci".to_owned(),
            topic: None,
            name: "done".to_owned(),
            event_id: "ev-1".to_owned(),
            timestamp: None,
            data: serde_json::json!({}),
        })
        .unwrap();

        let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
        let (tx, _rx) = mpsc::channel(1);
        let mut peer = rmcp::service::serve_directly(TestServer, PausedTransport(tx), None);

        for round in 0..128 {
            let backend = Backend::Local {
                service: Arc::clone(&service),
                session: Arc::new(OnceLock::new()),
                launch: Arc::clone(&launch),
                daemon: false,
            };
            let server = Server::new(
                backend.clone(),
                &launch,
                None,
                Tools::default(),
                None,
                InstructionsToolMode::Off,
            );
            let sess = server
                .session(&RequestContext::new(
                    rmcp::model::RequestId::Number(round),
                    peer.peer().clone(),
                ))
                .unwrap();
            let sess_id = sess.id.clone();
            drop(sess);
            drop(server);

            assert!(bus.external_background_summary(&sess_id).is_some());
            assert!(bus.external_background_summary(&sess_id).is_none());

            let clones: Vec<Backend> = (0..8).map(|_| backend.clone()).collect();
            drop(backend);
            let barrier = std::sync::Barrier::new(clones.len());
            std::thread::scope(|scope| {
                for clone in clones {
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        drop(clone);
                    });
                }
            });

            assert!(
                bus.external_background_summary(&sess_id).is_some(),
                "round {round}: session cursor for {sess_id} was not removed on concurrent drop"
            );
            bus.remove_session(&sess_id);
        }

        peer.close().await.unwrap();
    }
}

mod patch_tool_tests {
    use super::*;
    use crate::mcp::schema::codemode_description;
    use serde_json::{Value, json};

    fn schema_description_words(node: &Value) -> usize {
        match node {
            Value::Object(fields) => fields
                .iter()
                .map(|(key, value)| {
                    if key == "description" {
                        value.as_str().unwrap().split_whitespace().count()
                    } else {
                        schema_description_words(value)
                    }
                })
                .sum(),
            Value::Array(items) => items.iter().map(schema_description_words).sum(),
            _ => 0,
        }
    }

    fn advertised_words(instructions: &str, tools: &[rmcp::model::Tool]) -> usize {
        let mut words = instructions.split_whitespace().count();
        for tool in tools {
            let text = tool.description.as_deref().unwrap();
            let body = if tool.name == "exec" {
                text.split_once("\n\nHost: ").unwrap().0
            } else {
                text
            };
            let schema = Value::Object((*tool.input_schema).clone());
            words += body.split_whitespace().count() + schema_description_words(&schema);
        }
        words
    }

    fn assert_portable_flat(path: &str, schema: &Value) {
        let obj = schema
            .as_object()
            .unwrap_or_else(|| panic!("{path}: not an object"));
        for forbidden in [
            "$ref",
            "$defs",
            "definitions",
            "$schema",
            "anyOf",
            "oneOf",
            "allOf",
            "not",
            "prefixItems",
            "additionalItems",
            "patternProperties",
            "dependentSchemas",
            "format",
        ] {
            assert!(
                !obj.contains_key(forbidden),
                "{path} contains {forbidden}: {schema}"
            );
        }
        assert!(
            obj.get("type").and_then(Value::as_str).is_some(),
            "{path} lacks scalar string type: {schema}"
        );
        if let Some(items) = obj.get("items") {
            assert_portable_flat(&format!("{path}.items"), items);
        }
        if let Some(props) = obj.get("properties").and_then(Value::as_object) {
            for (k, v) in props {
                assert_portable_flat(&format!("{path}.{k}"), v);
            }
        }
    }

    #[test]
    fn patch_off_keeps_edit_and_codemode_byte_for_byte_identical() {
        let launch = LaunchContext::current().unwrap();
        for yolo in [false, true] {
            let tools = Tools {
                codemode: true,
                transfer: false,
                yolo,
                patch: false,
            };
            let listed = Server::build_router(&launch, tools, None).list_all();
            let names: Vec<&str> = listed.iter().map(|t| t.name.as_ref()).collect();
            assert_eq!(names, ["codemode", "edit", "exec", "read", "write"]);

            let expected_edit = crate::mcp::schema::prepare_tool(Server::edit_tool_attr(), yolo);
            let actual_edit = listed.iter().find(|t| t.name == "edit").unwrap();
            assert_eq!(actual_edit.description, expected_edit.description);
            assert_eq!(actual_edit.annotations, expected_edit.annotations);
            assert_eq!(actual_edit.input_schema, expected_edit.input_schema);

            let actual_codemode = listed.iter().find(|t| t.name == "codemode").unwrap();
            assert_eq!(
                actual_codemode.description.as_deref(),
                Some(codemode_description(false).as_str())
            );
            assert!(
                !actual_codemode
                    .description
                    .as_deref()
                    .unwrap()
                    .contains("Prefer patch")
            );
        }
    }

    #[test]
    fn patch_on_exposes_flat_portable_schema_and_descriptions() {
        let launch = LaunchContext::current().unwrap();
        for yolo in [false, true] {
            let off = Server::build_router(
                &launch,
                Tools {
                    codemode: true,
                    transfer: false,
                    yolo,
                    patch: false,
                },
                None,
            )
            .list_all();
            let on = Server::build_router(
                &launch,
                Tools {
                    codemode: true,
                    transfer: false,
                    yolo,
                    patch: true,
                },
                None,
            )
            .list_all();
            let off_names: Vec<&str> = off.iter().map(|t| t.name.as_ref()).collect();
            let on_names: Vec<&str> = on.iter().map(|t| t.name.as_ref()).collect();
            assert_eq!(on_names, off_names);

            let off_edit = off.iter().find(|t| t.name == "edit").unwrap();
            let on_edit = on.iter().find(|t| t.name == "edit").unwrap();
            assert_eq!(on_edit.annotations, off_edit.annotations);

            let desc = on_edit.description.as_deref().unwrap();
            assert!(
                desc.starts_with(
                    "Prefer patch for code changes. Use path and edits for targeted replacements, line ranges or replaceAll."
                ),
                "{desc}"
            );
            for marker in [
                "*** Begin Patch",
                "*** Add File:",
                "*** Update File:",
                "*** Move to:",
                "*** Delete File:",
                "*** End of File",
                "*** End Patch",
                "@@",
                "per-block",
                "out of order",
                "bare blank lines",
                "exact lines",
                "Sections apply in order",
            ] {
                assert!(desc.contains(marker), "missing {marker} in {desc}");
            }

            let schema = Value::Object((*on_edit.input_schema).clone());
            assert_portable_flat("edit", &schema);
            assert_eq!(schema["type"], "object");
            assert_eq!(schema["additionalProperties"], false);
            assert!(schema.get("required").is_none(), "{schema}");
            assert_eq!(schema["properties"]["patch"]["type"], "string");
            assert_eq!(schema["properties"]["patch"]["minLength"], 1);
            assert!(
                !schema["properties"]["patch"]["description"]
                    .as_str()
                    .unwrap()
                    .is_empty()
            );

            let off_schema = Value::Object((*off_edit.input_schema).clone());
            assert_eq!(
                schema["properties"]["path"],
                off_schema["properties"]["path"]
            );
            assert_eq!(
                schema["properties"]["edits"],
                off_schema["properties"]["edits"]
            );
            assert_eq!(
                schema["properties"]["encoding"],
                off_schema["properties"]["encoding"]
            );
            assert_eq!(schema["properties"]["encoding"]["type"], "string");
            let on_write = on.iter().find(|t| t.name == "write").unwrap();
            let write_schema = Value::Object((*on_write.input_schema).clone());
            assert_portable_flat("write", &write_schema);
            assert_eq!(write_schema["properties"]["encoding"]["type"], "string");
            assert_eq!(write_schema["required"], json!(["path", "content"]));
            assert_eq!(
                schema["properties"]["edits"]["items"]["required"],
                json!(["oldText", "newText"])
            );

            let on_codemode = on.iter().find(|t| t.name == "codemode").unwrap();
            let cm_desc = on_codemode.description.as_deref().unwrap();
            assert!(cm_desc.contains("Prefer patch"), "{cm_desc}");
            assert!(cm_desc.contains("tools.edit({patch})"), "{cm_desc}");
            assert!(
                cm_desc.contains("Targeted edit({path, edits}) returns path,"),
                "{cm_desc}"
            );
            assert!(
                cm_desc.contains("{path, failures} on targeted EDIT_FAILED"),
                "{cm_desc}"
            );
            assert!(!cm_desc.contains("Legacy edit"), "{cm_desc}");
            assert!(!cm_desc.contains("legacy EDIT_FAILED"), "{cm_desc}");
            assert!(!desc.contains("Legacy mode"), "{desc}");
            assert!(
                desc.contains("Targeted mode (`path` and `edits`):"),
                "{desc}"
            );
            assert!(
                cm_desc.contains("{applied, sourceUpdated} plus optional section and line"),
                "{cm_desc}"
            );
        }
    }

    #[test]
    fn patch_on_stays_within_advertised_word_limits() {
        let launch = LaunchContext::current().unwrap();
        let disabled_limit = if cfg!(windows) {
            2659
        } else if cfg!(target_os = "macos") {
            2669
        } else {
            2600
        };

        let tools_min = Tools {
            codemode: false,
            transfer: false,
            yolo: false,
            patch: true,
        };
        let (inst_min, _) = compose_instructions(false, false, None, InstructionsToolMode::Off);
        let listed_min = Server::build_router(&launch, tools_min, None).list_all();
        let words_min = advertised_words(&inst_min, &listed_min);
        assert!(
            words_min <= disabled_limit,
            "patch-on/codemode-off words {words_min} > {disabled_limit}"
        );

        let tools_max = Tools {
            codemode: true,
            transfer: true,
            yolo: false,
            patch: true,
        };
        let (inst_max, tool_inst) =
            compose_instructions(false, true, None, InstructionsToolMode::Move);
        let listed_max = Server::build_router(&launch, tools_max, tool_inst.as_deref()).list_all();
        let words_max = advertised_words(&inst_max, &listed_max);
        assert!(
            words_max <= 4000,
            "patch-on/all-on words {words_max} > 4000"
        );
        if !cfg!(windows) && !cfg!(target_os = "macos") {
            assert!(
                words_max <= 3750,
                "patch-on/all-on non-Windows/non-macOS words {words_max} > 3750"
            );
        }
    }

    #[test]
    fn codemode_fs_contract_and_cwd_schema() {
        let launch = LaunchContext::current().unwrap();
        for patch in [false, true] {
            let listed = Server::build_router(
                &launch,
                Tools {
                    codemode: true,
                    transfer: false,
                    yolo: false,
                    patch,
                },
                None,
            )
            .list_all();
            let cm = listed.iter().find(|t| t.name == "codemode").unwrap();
            let desc = cm.description.as_deref().unwrap();
            let schema = serde_json::to_value(cm.input_schema.as_ref()).unwrap();
            let cwd_desc = schema["properties"]["cwd"]["description"].as_str().unwrap();
            assert!(
                cwd_desc.contains("fs, read, write, and edit"),
                "patch={patch} cwd description: {cwd_desc}"
            );
            for desc in [desc.to_string(), desc.replace('\n', "\r\n")] {
                let normalized = desc
                    .replace("\r\n", "\n")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                for needle in [
                    "{root, paths, truncated}",
                    "{matches, files?, counts?, truncated}",
                    "{path, line, column, text, before?, after?}",
                    "`cwd`-relative paths",
                    "IS_DIR, NOT_DIR, PERMISSION, ENCODING",
                ] {
                    assert!(
                        normalized.contains(needle),
                        "patch={patch} missing {needle}"
                    );
                }
                for forbidden in [
                    "array `pattern`, `include`",
                    "bytesRead",
                    "walkErrors",
                    "truncatedReason",
                    "endLine",
                ] {
                    assert!(
                        !normalized.contains(forbidden),
                        "patch={patch} contains {forbidden}"
                    );
                }
                let glob_section = normalized
                    .split_once("`glob` accepts")
                    .and_then(|(_, rest)| rest.split_once("`grep` accepts"))
                    .expect("glob option clause present")
                    .0;
                assert!(
                    !glob_section.contains("include"),
                    "patch={patch} glob section advertises include: {glob_section}"
                );
            }
        }
    }
}
