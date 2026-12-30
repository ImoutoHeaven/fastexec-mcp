#![cfg(test)]

use super::control::{Language, Request, validate};
use super::{ScriptSpawnArgs, prepare_script, spawn_script, spawn_script_inner};
use crate::env::LaunchContext;
use crate::id;
use crate::render::types::AgentDelivery;
use crate::service::core::ServiceError;
use crate::service::{ExecContext, Service};
use crate::tasks::session::Session;
use crate::tasks::state::Task;
use crate::tasks::{Limits, Tasks};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

struct PyFixture {
    tasks: Arc<Tasks>,
    service: Arc<Service>,
    session: Arc<Session>,
    dir: std::path::PathBuf,
}

impl PyFixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "fastexec-py-test-{}",
            id::random_chars(12).unwrap()
        ));
        let tasks = Tasks::new_in(Limits::OFF, dir.clone()).unwrap();
        let service = Arc::new(Service::new(Arc::clone(&tasks), false));
        let session = Session::new(
            "py-tests".into(),
            "py-tests".into(),
            Arc::new(LaunchContext::new(
                dir.clone(),
                std::env::vars_os().collect(),
            )),
        );
        Self {
            tasks,
            service,
            session,
            dir,
        }
    }

    fn ctx(&self) -> ExecContext<'_> {
        ExecContext {
            session: &self.session,
            launch: None,
            cancel: CancellationToken::new(),
            progress: None,
            call_id: None,
            parent_task_id: None,
            queued_guard: None,
            on_started: None,
            input_owner: Default::default(),
        }
    }

    async fn run_py(&self, code: &str, session_id: Option<&str>, wait_ms: Option<u64>) -> String {
        self.run_py_in(code, session_id, None, wait_ms).await
    }

    async fn run_py_in(
        &self,
        code: &str,
        session_id: Option<&str>,
        cwd: Option<&str>,
        wait_ms: Option<u64>,
    ) -> String {
        let req = Request {
            code: code.into(),
            language: Some(Language::Python),
            session_id: session_id.map(str::to_owned),
            cwd: cwd.map(str::to_owned),
            wait_ms,
            return_when: None,
            kill_after_ms: Some(15_000),
            truncate: None,
            max_bytes: None,
        };
        let mut ctx = self.ctx();
        let outcome = prepare_script(&self.service, req, &mut ctx, None, false).await;
        let tracked = crate::render::finish_exec_agent(
            &self.service,
            outcome,
            &ctx,
            &AgentDelivery::default(),
        )
        .await;
        extract_text(&tracked.result)
    }

    async fn run_exec(&self, arguments: Value) -> String {
        let ctx = self.ctx();
        let tracked =
            crate::render::exec_agent_json(&self.service, arguments, ctx, AgentDelivery::default())
                .await;
        extract_text(&tracked.result)
    }

    async fn run_py_raw(
        &self,
        code: &str,
        session_id: Option<&str>,
        kill_after_ms: Option<u64>,
        vm_memory_limit: Option<usize>,
    ) -> (Arc<Task>, String) {
        let ((task, _, _), _) = spawn_script_inner(
            &self.tasks,
            ScriptSpawnArgs {
                code: code.into(),
                language: Language::Python,
                session_id: session_id.map(str::to_owned),
                launch: Arc::clone(&self.session.launch),
                kill_after_ms,
                transfer: false,
                call_id: None,
                service: Arc::clone(&self.service),
                input_owner: Default::default(),
            },
            &self.session,
            id::random_chars(4).unwrap(),
            vm_memory_limit,
        )
        .unwrap();
        complete(&task).await;
        let log = std::fs::read_to_string(&task.log_path).unwrap();
        (task, log)
    }
}

impl Drop for PyFixture {
    fn drop(&mut self) {
        self.tasks.shutdown();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn extract_text(result: &rmcp::model::CallToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| block.as_text().map(|t| t.text.as_str()))
        .collect::<Vec<_>>()
        .join("\n")
}

fn status_line(text: &str) -> &str {
    text.lines()
        .find(|l| l.starts_with('['))
        .unwrap_or_else(|| panic!("missing status line in output:\n{text}"))
}

fn extract_session_id(text: &str) -> String {
    let status = status_line(text);
    let after = status
        .split_once(" · session ")
        .unwrap_or_else(|| panic!("missing session id in status line: {status}"))
        .1;
    after
        .split(|c: char| c.is_whitespace() || c == '·')
        .next()
        .unwrap()
        .to_owned()
}

fn extract_task_handle(text: &str) -> String {
    let status = status_line(text);
    let after_bracket = status.split_once("] ").unwrap().1;
    after_bracket.split_whitespace().next().unwrap().to_owned()
}

async fn complete(task: &Task) {
    let mut done = task.done();
    tokio::time::timeout(Duration::from_secs(15), async {
        while !*done.borrow_and_update() {
            done.changed().await.unwrap();
        }
    })
    .await
    .expect("python script did not finish");
}

#[tokio::test]
async fn python_multi_turn_stateful_repl_persists_state_and_formats_output() {
    let f = PyFixture::new();
    std::fs::write(f.dir.join("notes.txt"), "alpha\nbeta\ngamma\n").unwrap();

    // Turn 1: vars, functions, closures, dataclass, tools.read, print(end=""), trailing dict.
    let t1 = f
        .run_py(
            r#"
from dataclasses import dataclass

@dataclass
class Summary:
    count: int
    first: str

doc = await tools.read(path="notes.txt")
lines = [line for line in doc["text"].splitlines() if line]
def make_offset(k):
    return lambda n: n + k

plus10 = make_offset(10)
summary = Summary(len(lines), lines[0])
print("a", end="")
print("b")
{"count": summary.count, "first": summary.first}
"#,
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    let sid = extract_session_id(&t1);
    assert_eq!(sid.len(), 12, "{sid}");
    assert!(t1.contains("ab\n"), "{t1}");
    assert!(
        !t1.contains("a\nb"),
        "print(end='') must not double newline: {t1}"
    );
    assert!(t1.contains("\"count\":3"), "{t1}");

    // Turn 2: reuse live state without re-reading the file; return non-JSON set (repr fallback).
    let t2 = f
        .run_py(
            r#"
text({"plus": plus10(summary.count), "last": lines[-1]})
{1, 2}
"#,
            Some(&sid),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2).starts_with("[exited 0] "), "{t2}");
    assert_eq!(extract_session_id(&t2), sid);
    assert!(t2.contains("\"plus\":13"), "{t2}");
    assert!(t2.contains("\"last\":\"gamma\""), "{t2}");
    assert!(t2.contains("{1, 2}") || t2.contains("{2, 1}"), "{t2}");
}

#[tokio::test]
async fn python_exec_poll_and_nested_codemode_dto_surface_session_id() {
    let f = PyFixture::new();

    // Start with waitMs=0 so it returns [running] before completion.
    let started = f
        .run_py(
            "import asyncio\nawait asyncio.sleep(0.15)\nx = 7\nx",
            None,
            Some(0),
        )
        .await;
    let handle = extract_task_handle(&started);

    // Poll to completion and verify ` · session <id>` is visible on exec poll.
    let polled = f
        .run_exec(json!({
            "action": "poll",
            "taskId": handle,
            "waitMs": 15000,
        }))
        .await;
    assert!(status_line(&polled).starts_with("[exited 0] "), "{polled}");
    let sid = extract_session_id(&polled);

    // Trigger a rollback on Turn 2, then inspect both tasks via nested JS codemode `tools.exec poll`
    // to verify CodemodeDto carries sessionId / sessionRolledBack even with zero child tasks/attachments.
    let t2 = f
        .run_py("raise ValueError('boom')", Some(&sid), Some(15_000))
        .await;
    assert!(status_line(&t2).starts_with("[exited 1] "), "{t2}");
    assert!(
        status_line(&t2).contains(&format!(" · session {sid} (rolled back)")),
        "{t2}"
    );
    let t2_bare = extract_task_handle(&t2)
        .split('.')
        .next()
        .unwrap()
        .to_owned();
    let t1_bare = handle.split('.').next().unwrap().to_owned();

    let inspect_js = format!(
        r#"
const p1 = await tools.exec({{ action: "poll", taskId: "{t1_bare}", waitMs: 5000 }});
const p2 = await tools.exec({{ action: "poll", taskId: "{t2_bare}", waitMs: 5000 }});
return {{ cm1: p1.codemode, cm2: p2.codemode }};
"#
    );
    let ((inspect_task, _, _), _) = spawn_script(
        &f.tasks,
        ScriptSpawnArgs {
            code: inspect_js,
            language: Language::Js,
            session_id: None,
            launch: Arc::clone(&f.session.launch),
            kill_after_ms: Some(15_000),
            transfer: false,
            call_id: None,
            service: Arc::clone(&f.service),
            input_owner: Default::default(),
        },
        &f.session,
        id::random_chars(4).unwrap(),
    )
    .unwrap();
    complete(&inspect_task).await;
    let log = std::fs::read_to_string(&inspect_task.log_path).unwrap();
    let val: Value = serde_json::from_str(log.trim()).unwrap();
    assert_eq!(val["cm1"]["sessionId"], sid);
    assert!(val["cm1"].get("sessionRolledBack").is_none());
    assert_eq!(val["cm2"]["sessionId"], sid);
    assert_eq!(val["cm2"]["sessionRolledBack"], true);
}

#[tokio::test]
async fn python_async_concurrency_sync_sleep_and_sync_call_error() {
    let f = PyFixture::new();
    std::fs::write(f.dir.join("hello.txt"), "world").unwrap();

    let out = f
        .run_py(
            r#"
import asyncio, time

async def safe(coro):
    try:
        return await coro
    except RuntimeError as e:
        return str(e)

r_exec, r_read, r_write, r_sleep, r_bad = await asyncio.gather(
    tools.exec(action="list"),
    tools.read(path="hello.txt"),
    tools.write(path="written.txt", content="hi"),
    asyncio.sleep(0.05),
    safe(tools.exec({"unknownField": 1})),
)
time.sleep(0.03)
{
    "exec_action": r_exec["action"],
    "read": r_read["text"],
    "written": r_write["bytes"],
    "slept": r_sleep is None,
    "bad": r_bad,
}
"#,
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&out).starts_with("[exited 0] "), "{out}");
    assert!(out.contains("\"exec_action\":\"list\""), "{out}");
    assert!(out.contains("\"read\":\"world\""), "{out}");
    assert!(out.contains("\"written\":2"), "{out}");
    assert!(out.contains("\"slept\":true"), "{out}");
    assert!(out.contains("ToolError[VALIDATION] exec:"), "{out}");
}

#[tokio::test]
async fn python_orphaned_future_from_prior_turn_fails_cleanly_and_rolls_back() {
    let f = PyFixture::new();

    let t1 = f
        .run_py(
            r#"
import asyncio
pending_task = asyncio.create_task(tools.exec(action="start", command="echo bg"))
keep = "alive"
"#,
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    let sid = extract_session_id(&t1);

    let t2 = f
        .run_py("await pending_task", Some(&sid), Some(15_000))
        .await;
    assert!(status_line(&t2).starts_with("[exited 1] "), "{t2}");
    assert!(
        t2.contains("Cannot await a pending tool task from a previous turn or unknown call."),
        "{t2}"
    );
    assert!(
        status_line(&t2).contains(&format!(" · session {sid} (rolled back)")),
        "{t2}"
    );

    // Turn 3 confirms Turn 1 state survived rollback.
    let t3 = f.run_py("keep", Some(&sid), Some(15_000)).await;
    assert!(status_line(&t3).starts_with("[exited 0] "), "{t3}");
    assert!(t3.contains("alive"), "{t3}");
}

#[tokio::test]
async fn python_attach_works_in_turn_and_rejects_stale_cross_turn_handle() {
    let f = PyFixture::new();
    // 1x1 transparent PNG.
    let png_bytes: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
        0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9C, 0x63, 0x00,
        0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];
    std::fs::write(f.dir.join("图片文件.png"), png_bytes).unwrap();

    // First create a child JS codemode task that attaches 图片文件.png so Python can poll it
    // and obtain a nested attachment handle.
    let ((child_task, _, _), _) = spawn_script(
        &f.tasks,
        ScriptSpawnArgs {
            code: "attach('图片文件.png'); return 'ok';".into(),
            language: Language::Js,
            session_id: None,
            launch: Arc::clone(&f.session.launch),
            kill_after_ms: Some(15_000),
            transfer: false,
            call_id: None,
            service: Arc::clone(&f.service),
            input_owner: Default::default(),
        },
        &f.session,
        id::random_chars(4).unwrap(),
    )
    .unwrap();
    complete(&child_task).await;
    let child_id = child_task.id.clone();

    // Turn 1: attach direct file AND re-attach nested handle from child_task, saving handle in state.
    let t1 = f
        .run_py(
            &format!(
                r#"
d1 = attach("图片文件.png")
polled = await tools.exec(action="poll", taskId="{child_id}", waitMs=5000)
saved_handle = polled["codemode"]["attachments"][0]
d2 = attach(saved_handle)
{{"d1": d1["kind"], "d2": d2["kind"]}}
"#
            ),
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    assert!(t1.contains("\"d1\":\"image\""), "{t1}");
    assert!(t1.contains("\"d2\":\"image\""), "{t1}");
    let sid = extract_session_id(&t1);

    // Turn 2: passing the Turn-1 saved_handle into attach() must fail as invalid/expired.
    let t2 = f
        .run_py("attach(saved_handle)", Some(&sid), Some(15_000))
        .await;
    assert!(status_line(&t2).starts_with("[exited 1] "), "{t2}");
    assert!(t2.contains("Invalid or expired attachment handle."), "{t2}");
}

#[tokio::test]
async fn python_rollback_on_value_error_tool_error_oom_and_kill() {
    let f = PyFixture::new();

    // Turn 1: establish state.
    let t1 = f.run_py("val = 100\nval", None, Some(15_000)).await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    let sid = extract_session_id(&t1);

    // Turn 2a: ValueError rollback.
    let t2a = f
        .run_py(
            "val = 999\nraise ValueError('bad')",
            Some(&sid),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2a).starts_with("[exited 1] "), "{t2a}");
    assert!(status_line(&t2a).contains("(rolled back)"), "{t2a}");

    // Turn 2b: ToolError (RuntimeError) rollback.
    let t2b = f
        .run_py(
            "val = 888\nawait tools.read(path='does-not-exist.txt')",
            Some(&sid),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2b).starts_with("[exited 1] "), "{t2b}");
    assert!(t2b.contains("ToolError[NOT_FOUND] read:"), "{t2b}");
    assert!(status_line(&t2b).contains("(rolled back)"), "{t2b}");

    // Turn 2c: MemoryError rollback (using small test memory limit for fast deterministic OOM).
    let (oom_task, oom_log) = f
        .run_py_raw(
            "val = 777\nbig = 'x' * (16 * 1024 * 1024)",
            Some(&sid),
            Some(15_000),
            Some(2 * 1024 * 1024),
        )
        .await;
    assert_eq!(oom_task.snapshot().exit_code, Some(1));
    assert!(
        oom_log.contains("MemoryError"),
        "expected MemoryError in log: {oom_log}"
    );

    // Turn 2d: infinite loop stopped by killAfterMs.
    let (killed_task, _) = f
        .run_py_raw(
            "val = 666\nwhile True:\n    pass",
            Some(&sid),
            Some(200),
            None,
        )
        .await;
    let snap = killed_task.snapshot();
    assert_eq!(snap.state, "killed");
    assert!(snap.expired);

    // Turn 3: Turn 1 state (`val == 100`) is still completely intact!
    let t3 = f.run_py("val", Some(&sid), Some(15_000)).await;
    assert!(status_line(&t3).starts_with("[exited 0] "), "{t3}");
    assert!(t3.contains("100"), "{t3}");
}

#[tokio::test]
async fn python_validation_and_concurrent_session_boundaries() {
    let f = PyFixture::new();
    let launch = &f.session.launch;

    // Invalid sessionId rejected statelessly (path traversal, excluded Crockford chars, wrong length).
    for bad in [
        "../foo",
        "0123456789il",
        "0123456789ou",
        "short",
        "0123456789abc",
    ] {
        let req = Request {
            code: "1 + 1".into(),
            language: Some(Language::Python),
            session_id: Some(bad.into()),
            cwd: None,
            wait_ms: None,
            return_when: None,
            kill_after_ms: None,
            truncate: None,
            max_bytes: None,
        };
        let err = validate(&req, launch).err().unwrap();
        assert_eq!(err, "Invalid sessionId.", "bad={bad}");
    }

    // sessionId with JS rejected statelessly.
    let js_with_sid = Request {
        code: "return 1;".into(),
        language: Some(Language::Js),
        session_id: Some("0123456789ab".into()),
        cwd: None,
        wait_ms: None,
        return_when: None,
        kill_after_ms: None,
        truncate: None,
        max_bytes: None,
    };
    assert!(
        validate(&js_with_sid, launch)
            .err()
            .unwrap()
            .contains("only supported when language is \"python\"")
    );

    // Unknown sessionId rejected as ServiceError::Validation.
    let mut ctx = f.ctx();
    let err = prepare_script(
        &f.service,
        Request {
            code: "1".into(),
            language: Some(Language::Python),
            session_id: Some("0123456789ab".into()),
            cwd: None,
            wait_ms: Some(5000),
            return_when: None,
            kill_after_ms: Some(5000),
            truncate: None,
            max_bytes: None,
        },
        &mut ctx,
        None,
        false,
    )
    .await
    .err()
    .expect("unknown sessionId must fail");
    assert!(matches!(err, ServiceError::Validation(_)), "{err:?}");

    // Establish a real session, start a slow turn, and verify a concurrent turn on the same sessionId
    // is rejected atomically as ServiceError::Validation.
    let t1 = f.run_py("x = 1", None, Some(15_000)).await;
    let sid = extract_session_id(&t1);

    let ((running_task, _, _), _) = spawn_script(
        &f.tasks,
        ScriptSpawnArgs {
            code: "import asyncio\nawait asyncio.sleep(2.0)".into(),
            language: Language::Python,
            session_id: Some(sid.clone()),
            launch: Arc::clone(&f.session.launch),
            kill_after_ms: Some(5000),
            transfer: false,
            call_id: None,
            service: Arc::clone(&f.service),
            input_owner: Default::default(),
        },
        &f.session,
        id::random_chars(4).unwrap(),
    )
    .unwrap();

    let mut ctx2 = f.ctx();
    let concurrent_err = prepare_script(
        &f.service,
        Request {
            code: "x".into(),
            language: Some(Language::Python),
            session_id: Some(sid.clone()),
            cwd: None,
            wait_ms: Some(5000),
            return_when: None,
            kill_after_ms: Some(5000),
            truncate: None,
            max_bytes: None,
        },
        &mut ctx2,
        None,
        false,
    )
    .await
    .err()
    .expect("concurrent turn must fail");
    assert!(
        matches!(concurrent_err, ServiceError::Validation(ref msg) if msg.contains("currently running another turn")),
        "{concurrent_err:?}"
    );

    let _ = running_task.kill();
    complete(&running_task).await;
}

#[tokio::test]
async fn python_sh_and_shlex_round_trip_tricky_strings_through_real_bash() {
    let f = PyFixture::new();
    let args = [
        "",
        "hello world",
        "a'b'c",
        "\"quoted\"",
        "$HOME $(id) `uname`",
        "semi;colon|pipe&bg",
        "*?.txt",
        "-n",
        "雪",
    ];
    let args_json = serde_json::to_string(&args).unwrap();

    // Turn 1: build commands via sh(...) and shlex.join(...) in the real Python worker.
    let t1 = f
        .run_py(
            &format!(
                r#"
import shlex
args = {args_json}
s = sh
{{
    "sh_cmd": sh("printf '%s\\n' {{}}", args),
    "shlex_cmd": "printf '%s\\n' " + shlex.join(args),
    "quoted_cmd": "printf '%s\\n' " + " ".join(shlex.quote(arg) for arg in args),
}}
"#
            ),
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    let sid = extract_session_id(&t1);
    let body1 = t1.lines().next().unwrap();
    let cmds1: Value = serde_json::from_str(body1).unwrap();

    // Turn 2: verify saved `s = sh` and `shlex` persist across ReplStore snapshots.
    let t2 = f
        .run_py(
            r#"
{
    "sh_cmd": s("printf '%s\\n' {}", args),
    "shlex_cmd": "printf '%s\\n' " + shlex.join(args),
    "quoted_cmd": "printf '%s\\n' " + " ".join(shlex.quote(arg) for arg in args),
}
"#,
            Some(&sid),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2).starts_with("[exited 0] "), "{t2}");
    let body2 = t2.lines().next().unwrap();
    let cmds2: Value = serde_json::from_str(body2).unwrap();
    assert_eq!(cmds1, cmds2);

    // Execute the commands through the platform POSIX shell (Git Bash on Windows,
    // `/system/bin/sh` on Android, GNU bash or `/bin/sh` on other Unix platforms)
    // and assert verbatim round-trip.
    let expected = format!("{}\n", args.join("\n"));
    let (shell, prefix_args): (std::path::PathBuf, &[&str]) =
        match crate::platform::bash::resolve(&f.session.launch) {
            Ok(bash) => (bash, &["--noprofile", "--norc", "-c"]),
            #[cfg(unix)]
            Err(_) => (std::path::PathBuf::from(crate::platform::TEST_SH), &["-c"]),
            #[cfg(not(unix))]
            Err(err) => panic!("failed to resolve GNU bash: {err}"),
        };
    let locale = if cfg!(target_os = "macos") {
        "en_US.UTF-8"
    } else {
        "C.UTF-8"
    };
    for key in ["sh_cmd", "shlex_cmd", "quoted_cmd"] {
        let cmd = cmds1[key].as_str().unwrap();
        let output = std::process::Command::new(&shell)
            .args(prefix_args)
            .arg(cmd)
            .env("LANG", locale)
            .env("LC_ALL", locale)
            .output()
            .unwrap_or_else(|e| panic!("failed to run {} for {key}: {e}", shell.display()));
        assert!(
            output.status.success(),
            "{key} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8(output.stdout).unwrap(),
            expected,
            "round-trip mismatch for {key}: {cmd}"
        );
    }
}

#[tokio::test]
async fn python_real_fs_bridge_read_only_os_calls_cwd_and_async_fs() {
    let f = PyFixture::new();
    std::fs::create_dir_all(f.dir.join(".git")).unwrap();
    std::fs::create_dir_all(f.dir.join("sub")).unwrap();
    std::fs::write(f.dir.join("a.txt"), "alpha-line\nTODO: fix\n").unwrap();
    std::fs::write(f.dir.join("main.rs"), "fn main() {} // TODO: root\n").unwrap();
    std::fs::write(f.dir.join("sub/b.bin"), [0x01u8, 0x02, 0x03, 0xff]).unwrap();
    std::fs::write(f.dir.join("sub/b.txt"), "inside-sub\n").unwrap();
    std::fs::write(f.dir.join("sub/lib.rs"), "pub fn sub() {}\n").unwrap();
    std::fs::write(f.dir.join(".gitignore"), "ignored.rs\n").unwrap();
    std::fs::write(f.dir.join("ignored.rs"), "// TODO: hidden\n").unwrap();
    std::fs::write(
        f.dir.join("long.txt"),
        format!("{} TODO: trunc {}\n", "x".repeat(3000), "y".repeat(3000)),
    )
    .unwrap();
    std::fs::write(f.dir.join("gbk.txt"), encoding_rs::GBK.encode("你好世界").0).unwrap();
    std::fs::write(
        f.dir.join("cfg.yaml"),
        "name: fastexec\nport: 8080\nenabled: true\n",
    )
    .unwrap();

    let abs_a = crate::files::path::display_path(&f.dir.join("a.txt"));

    // Turn 1: real host-to-worker open, Path, os.walk/scandir, fs.glob/grep/read_text, yaml, write rejections.
    let t1 = f
        .run_py(
            &format!(
                r#"
import os
from pathlib import Path
import fs
import yaml

with open("a.txt") as fp:
    a_text = fp.read()
assert a_text == "alpha-line\nTODO: fix\n"

with open({abs_a:?}) as fp:
    assert fp.read() == a_text

with open("sub/b.bin", "rb") as fp:
    assert fp.read() == b"\x01\x02\x03\xff"

def expect_perm(fn):
    try:
        fn()
    except PermissionError as e:
        assert "Read-only filesystem" in str(e)
        return
    raise AssertionError("expected PermissionError")

expect_perm(lambda: open("a.txt", "w"))
expect_perm(lambda: open("new_file.txt", "wb"))
expect_perm(lambda: Path("nope.txt").write_text("x"))
assert not Path("new_file.txt").exists()
assert not Path("nope.txt").exists()
assert Path("a.txt").read_text() == a_text

assert sorted(p.name for p in Path("sub").iterdir()) == ["b.bin", "b.txt", "lib.rs"]
rglob_rs = sorted(str(p) for p in Path(".").rglob("*.rs"))
assert "main.rs" in rglob_rs and "sub/lib.rs" in rglob_rs, rglob_rs
walk_entries = list(os.walk("."))
assert "sub" in walk_entries[0][1]
assert "a.txt" in walk_entries[0][2]
sc_names = sorted(e.name for e in os.scandir("."))
assert "sub" in sc_names and "a.txt" in sc_names

resolved_a = Path("a.txt").resolve()
assert resolved_a.read_text() == a_text

g = await fs.glob("**/*.rs")
assert "main.rs" in g["paths"]
assert "sub/lib.rs" in g["paths"]
assert "ignored.rs" not in g["paths"]

m = await fs.grep("TODO", fixed_strings=True)
assert m["files_matched"] == 3, m
assert m["truncated"] is False
assert any(hit["path"] == "long.txt" and hit.get("line_truncated") is True for hit in m["matches"]), m
assert all("line_truncated" not in hit for hit in m["matches"] if hit["path"] != "long.txt"), m
assert all(hit["path"] != "ignored.rs" for hit in m["matches"])

assert await fs.read_text("gbk.txt", encoding="gbk") == "你好世界"
cfg = yaml.safe_load(Path("cfg.yaml").read_text())
assert cfg == {{"name": "fastexec", "port": 8080, "enabled": True}}

"turn1-ok"
"#
            ),
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    assert!(t1.contains("turn1-ok"), "{t1}");
    let sid = extract_session_id(&t1);

    // Turn 2: custom `cwd: "sub"` applies to BOTH Path(...) and await fs.glob/grep.
    let t2 = f
        .run_py_in(
            r#"
assert Path("b.txt").read_text() == "inside-sub\n"
sub_g = await fs.glob("*.rs")
assert sub_g["paths"] == ["lib.rs"], sub_g
sub_m = await fs.grep("pub fn", fixed_strings=True)
assert sub_m["files_matched"] == 1 and sub_m["matches"][0]["path"] == "lib.rs", sub_m
"turn2-ok"
"#,
            Some(&sid),
            Some("sub"),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2).starts_with("[exited 0] "), "{t2}");
    assert!(t2.contains("turn2-ok"), "{t2}");
}

#[tokio::test]
async fn python_ripgrep_glob_and_grep_options_and_telemetry() {
    let f = PyFixture::new();
    std::fs::create_dir_all(f.dir.join(".git")).unwrap();
    std::fs::create_dir_all(f.dir.join("dir_a")).unwrap();
    std::fs::create_dir_all(f.dir.join("dir_b")).unwrap();
    std::fs::write(f.dir.join("dir_a/one.rs"), "pub fn alpha() {}\n").unwrap();
    std::fs::write(f.dir.join("dir_a/two.rs"), "alpha\nalpha_word\n").unwrap();
    std::fs::write(f.dir.join("dir_a/multi.rs"), "START\nMIDDLE\nEND\n").unwrap();
    std::fs::write(f.dir.join("dir_a/data.json"), "{\"alpha\": 1}\n").unwrap();
    std::fs::write(f.dir.join("dir_b/cfg.toml"), "name = \"demo\"\n").unwrap();
    std::fs::write(f.dir.join("dir_b/notes.md"), "# notes\n").unwrap();
    std::fs::write(f.dir.join("dir_b/nohit.rs"), "pub fn other() {}\n").unwrap();
    std::fs::write(
        f.dir.join("dir_b/big_hit.rs"),
        format!("FIRST_HIT\n{}", "padding line here\n".repeat(4000)),
    )
    .unwrap();
    std::fs::write(f.dir.join("dir_b/broken.json"), "{\"bad\": true}\n").unwrap();

    #[cfg(unix)]
    let expect_symlink = {
        std::os::unix::fs::symlink(f.dir.join("dir_a/one.rs"), f.dir.join("dir_a/link.rs"))
            .unwrap();
        true
    };
    #[cfg(not(unix))]
    let expect_symlink = false;

    let out = f
        .run_py(
            &format!(
                r#"
from pathlib import Path
import fs

# Invalid pattern element raises TypeError before IPC.
try:
    await fs.glob([123])
    raise AssertionError("expected TypeError")
except TypeError:
    pass

# Multi-pattern + path + types (clean key set when no symlink in dir_b).
clean = await fs.glob(["**/*.toml", "**/*.md"], path=Path("dir_b"), types=["toml", "markdown"])
assert set(clean.keys()) == {{"root", "paths", "truncated"}}, clean
assert clean["paths"] == ["dir_b/cfg.toml", "dir_b/notes.md"], clean
assert clean["truncated"] is False

# Truncation telemetry uses snake_case.
trunc = await fs.glob(["**/*.rs", "**/*.toml", "**/*.md"], types=["rust", "toml", "markdown"], max_results=2)
assert trunc["truncated"] is True, trunc
assert trunc["truncated_reason"] == "max_results", trunc
assert len(trunc["paths"]) == 2, trunc
if {expect_sym}:
    assert trunc.get("skipped_symlinks", 0) >= 1, trunc

# Multi-path grep with smart_case, word, types, types_not.
w = await fs.grep("alpha", path=[Path("dir_a"), "dir_b"], smart_case=True, word=True, types=["rust"], types_not=["json"])
assert all(m["path"].endswith(".rs") for m in w["matches"]), w
assert any(m["path"] == "dir_a/one.rs" for m in w["matches"]), w
assert any(m["path"] == "dir_a/two.rs" and m["text"] == "alpha" for m in w["matches"]), w
assert not any(m["text"] == "alpha_word" for m in w["matches"]), w
assert w["walk_errors"] == 0, w
assert w["bytes_read"] > 0, w

# Uppercase pattern with smart_case stays case-sensitive.
sc = await fs.grep("ALPHA", path="dir_a", smart_case=True)
assert sc["files_matched"] == 0, sc

# Multiline match populates snake_case end_line.
ml = await fs.grep("START\\nMIDDLE\\nEND", path="dir_a/multi.rs", multiline=True)
assert ml["files_matched"] == 1, ml
assert ml["matches"][0]["line"] == 1, ml
assert ml["matches"][0]["end_line"] == 3, ml

# files_with_matches early exits on first 8 KiB chunk.
fwm = await fs.grep("FIRST_HIT", path="dir_b/big_hit.rs", mode="files_with_matches")
assert len(fwm["files"]) == 1 and fwm["files"][0].endswith("dir_b/big_hit.rs"), fwm
assert fwm["bytes_read"] <= 8192, fwm

# files_without_match lists non-matching files.
fwom = await fs.grep("FIRST_HIT", path="dir_b", mode="files_without_match", types=["rust"])
assert fwom["files"] == ["dir_b/nohit.rs"], fwom

# count mode + max_count cap.
cnt = await fs.grep("a", path="dir_a/two.rs", mode="count", max_count=1)
assert len(cnt["counts"]) == 1 and cnt["counts"][0]["path"].endswith("dir_a/two.rs") and cnt["counts"][0]["count"] == 1, cnt

# max_matches truncation telemetry.
mm = await fs.grep("alpha", path="dir_a", max_matches=1)
assert mm["truncated"] is True, mm
assert mm["truncated_reason"] == "max_matches", mm

"ripgrep-py-ok"
"#,
                expect_sym = if expect_symlink { "True" } else { "False" },
            ),
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&out).starts_with("[exited 0] "), "{out}");
    assert!(out.contains("ripgrep-py-ok"), "{out}");
}

#[tokio::test]
async fn python_os_chdir_syncs_fs_calls_and_resets_next_turn() {
    let f = PyFixture::new();
    std::fs::create_dir_all(f.dir.join("sub/nested")).unwrap();
    std::fs::create_dir_all(f.dir.join("other")).unwrap();
    std::fs::write(f.dir.join("root.txt"), "at-root\n").unwrap();
    std::fs::write(f.dir.join("sub/a.rs"), "pub fn alpha() {}\n").unwrap();
    std::fs::write(f.dir.join("sub/nested/b.rs"), "pub fn beta() {}\n").unwrap();
    std::fs::write(f.dir.join("other/ext.txt"), "outside-sub\n").unwrap();
    let other_abs = crate::files::path::display_path(&f.dir.join("other"));

    let t1 = f
        .run_py(
            &format!(
                r#"
import os
from pathlib import Path
import fs
from fs import glob, grep, read_text

os.chdir("sub")
g = await fs.glob("**/*.rs")
assert g["paths"] == ["a.rs", "nested/b.rs"], g
assert await read_text(g["paths"][0]) == "pub fn alpha() {{}}\n"
with open(g["paths"][1]) as fp:
    assert fp.read() == "pub fn beta() {{}}\n"

m = await grep("beta", path=Path("nested"))
assert m["matches"][0]["path"] == "nested/b.rs", m
assert await fs.read_text(m["matches"][0]["path"]) == "pub fn beta() {{}}\n"

g_rel = await glob("*.rs", path="nested")
assert g_rel["paths"] == ["nested/b.rs"], g_rel

# Absolute chdir to sibling directory
os.chdir({other_abs:?})
assert await read_text("ext.txt") == "outside-sub\n"

# Return to root via relative path
os.chdir("..")
assert await read_text("root.txt") == "at-root\n"

# Leave cwd inside sub to verify next-turn reset.
os.chdir("sub")
"turn1-ok"
"#
            ),
            None,
            Some(15_000),
        )
        .await;
    assert!(status_line(&t1).starts_with("[exited 0] "), "{t1}");
    assert!(t1.contains("turn1-ok"), "{t1}");
    let sid = extract_session_id(&t1);

    let t2 = f
        .run_py(
            r#"
assert await fs.read_text("root.txt") == "at-root\n"
"turn2-reset-ok"
"#,
            Some(&sid),
            Some(15_000),
        )
        .await;
    assert!(status_line(&t2).starts_with("[exited 0] "), "{t2}");
    assert!(t2.contains("turn2-reset-ok"), "{t2}");
}
