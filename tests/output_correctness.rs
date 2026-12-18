//! Stored output reads must reject missing bytes without consuming the reader's position.
mod support;

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

struct Server {
    child: Child,
    lines: Receiver<Value>,
    next: u64,
}

impl Server {
    fn start() -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_fastexec"));
        support::scrub_fastexec_env(&mut command);
        let mut child = command
            .env("FASTEXEC_CODEMODE", "true")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let (send, lines) = channel();
        let stdout = child.stdout.take().unwrap();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                if let Ok(value) = serde_json::from_str(&line)
                    && send.send(value).is_err()
                {
                    break;
                }
            }
        });
        let mut server = Self {
            child,
            lines,
            next: 0,
        };
        server.request(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18", "capabilities": {},
                "clientInfo": {"name": "output-correctness", "version": "1"}
            }),
        );
        server.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        server
    }

    fn send(&mut self, value: Value) {
        let stdin = self.child.stdin.as_mut().unwrap();
        writeln!(stdin, "{value}").unwrap();
        stdin.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}));
        loop {
            let response = self.lines.recv_timeout(Duration::from_secs(30)).unwrap();
            if response["id"] == id {
                assert!(response["error"].is_null(), "{response}");
                return response["result"].clone();
            }
        }
    }

    fn exec(&mut self, arguments: Value) -> Value {
        let result = self.request(
            "tools/call",
            json!({"name": "exec", "arguments": arguments}),
        );
        assert!(result.get("structuredContent").is_none(), "{result}");
        result
    }

    fn codemode(&mut self, arguments: Value) -> Value {
        let result = self.request(
            "tools/call",
            json!({"name": "codemode", "arguments": arguments}),
        );
        assert!(result.get("structuredContent").is_none(), "{result}");
        result
    }

    fn log_path(&mut self, bare_task_id: &str) -> PathBuf {
        let result = self.codemode(json!({
            "code": format!(
                "return (await tools.exec({{action: 'poll', taskId: {bare_task_id:?}, waitMs: 0}})).logPath;"
            )
        }));
        assert_ne!(result["isError"], true, "{}", text(&result));
        let rendered = text(&result);
        let (body, status) = split_output(&rendered);
        assert!(status.starts_with("[exited 0] "), "{status}");
        PathBuf::from(body)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

fn text(result: &Value) -> String {
    result["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn split_output(rendered: &str) -> (&str, &str) {
    if let Some(pos) = rendered.rfind("\n\n[") {
        (&rendered[..pos], &rendered[pos + 2..])
    } else {
        ("", rendered)
    }
}

fn status_line(body: &str) -> &str {
    body.lines()
        .rev()
        .find(|line| line.starts_with('[') && line.contains("] "))
        .unwrap_or_else(|| panic!("no status line: {body}"))
}

fn task_handle(result: &Value) -> String {
    let body = text(result);
    status_line(&body)
        .split_once("] ")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap()
        .to_owned()
}

fn assert_log_recovers(command: &str, expected: &[u8], retained: usize, scan: bool) {
    let mut server = Server::start();
    let mut start = json!({"action": "start", "command": command, "waitMs": 10000});
    if scan {
        start["returnWhen"] = json!({"outputContains": ["A"]});
    }
    let result = server.exec(start);
    assert_ne!(result["isError"], true, "{}", text(&result));
    let task = task_handle(&result);
    if scan {
        // `start` returned as soon as `"A"` matched; wait for the task to finish so the full log
        // is flushed before reading and truncating it.
        let settled = server.exec(json!({"action": "poll", "taskId": task, "waitMs": 10000}));
        assert_ne!(settled["isError"], true, "{}", text(&settled));
    }
    let bare = task.split_once('.').unwrap().0;
    let path = server.log_path(bare);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(original, expected);
    // A chosen new reader starts at byte zero, and can be retried after the error.
    let handle = format!("{bare}.abcd");
    std::fs::write(&path, &original[..retained]).unwrap();
    let mut poll = json!({"action": "poll", "taskId": handle, "waitMs": 0,
                          "truncate": "head", "maxBytes": 4194304, "raw": true});
    if scan {
        poll["returnWhen"] = json!({"outputContains": ["absent-marker"]});
    }
    let failed = server.exec(poll);
    assert_eq!(failed["isError"], true, "{}", text(&failed));
    assert!(
        text(&failed).contains("Cannot read the task log"),
        "{}",
        text(&failed)
    );
    std::fs::write(&path, &original).unwrap();
    let recovered = server.exec(json!({"action": "poll", "taskId": handle,
        "waitMs": 0, "truncate": "head", "maxBytes": 4194304, "raw": true}));
    assert_ne!(recovered["isError"], true, "{}", text(&recovered));
    let recovered_text = text(&recovered);
    let (output, _) = split_output(&recovered_text);
    assert_eq!(
        output.as_bytes(),
        expected.strip_suffix(b"\n").unwrap_or(expected)
    );
    let consumed = server.exec(json!({"action": "poll", "taskId": handle, "waitMs": 0}));
    let consumed_text = text(&consumed);
    let (consumed_body, _) = split_output(&consumed_text);
    assert!(
        consumed_body.is_empty() || consumed_body == "(no new output)",
        "{consumed_text}"
    );
}

#[test]
fn a_short_log_fails_and_the_same_reader_recovers_every_byte() {
    assert_log_recovers("printf 'A\\nB\\nC\\nD\\n'", b"A\nB\nC\nD\n", 1, false);
}

#[test]
fn a_short_later_chunk_does_not_consume_the_first_log_chunk() {
    assert_log_recovers(
        "head -c 65544 /dev/zero | tr '\\0' A",
        &vec![b'A'; 65544],
        65537,
        false,
    );
}

#[test]
fn return_when_scanning_rejects_a_short_log() {
    assert_log_recovers(
        "printf 'A\\nB\\nC\\nD\\n'; IFS= read -r line",
        b"A\nB\nC\nD\n",
        1,
        true,
    );
}

#[cfg(not(all(windows, feature = "legacy-windows")))]
#[test]
fn a_short_transcript_fails_without_advancing_its_reader() {
    let mut server = Server::start();
    let result = server.exec(json!({"action": "start", "pty": true,
        "command": "printf 'A\\nB\\nC\\nD\\n'", "waitMs": 10000}));
    assert_ne!(result["isError"], true, "{}", text(&result));
    let handle = task_handle(&result);
    let bare = handle.split_once('.').unwrap().0;
    let path = server.log_path(bare).with_extension("transcript.txt");
    let original = std::fs::read(&path).unwrap();
    assert!(original.starts_with(b"A\nB\nC\nD\n"));
    std::fs::write(&path, &original[..1]).unwrap();
    let arguments = json!({"action": "transcript", "taskId": handle, "maxBytes": 4194304});
    let failed = server.exec(arguments.clone());
    assert_eq!(failed["isError"], true, "{}", text(&failed));
    assert!(
        text(&failed).contains("Cannot read the transcript file"),
        "{}",
        text(&failed)
    );
    std::fs::write(&path, &original).unwrap();
    let recovered = server.exec(arguments.clone());
    assert_ne!(recovered["isError"], true, "{}", text(&recovered));
    let recovered_text = text(&recovered);
    let (body, status) = split_output(&recovered_text);
    assert_eq!(body, "A\nB\nC\nD");
    assert!(status.contains("this read starts at line 1"), "{status}");
    let consumed = server.exec(arguments);
    assert!(
        text(&consumed).contains("(no transcript lines since the last read)"),
        "{}",
        text(&consumed)
    );
}

fn task_location(result: &Value) -> (String, PathBuf) {
    let body = text(result);
    let status = status_line(&body);
    (
        status
            .split_once("] ")
            .unwrap()
            .1
            .split_whitespace()
            .next()
            .unwrap()
            .to_owned(),
        PathBuf::from(
            status
                .split_once(" · log ")
                .unwrap()
                .1
                .split(" · ")
                .next()
                .unwrap(),
        ),
    )
}

fn assert_encoding_warning(result: &Value) {
    assert_ne!(result["isError"], true, "{}", text(result));
    assert!(result.get("structuredContent").is_none(), "{result}");
    let body = text(result);
    assert!(body.contains("Warning:"), "{body}");
    assert!(body.contains("invalid in UTF-8; pass encoding"), "{body}");
}

#[test]
fn encoding_warnings_survive_small_output_budget() {
    let mut server = Server::start();
    for raw in [false, true] {
        let arguments = json!({"action": "start", "command": "printf '\\377DATA\\n'",
                               "waitMs": 10000, "maxBytes": 100, "raw": raw});
        assert_encoding_warning(&server.exec(arguments));
    }

    #[cfg(not(all(windows, feature = "legacy-windows")))]
    {
        // ConPTY can normalize invalid program bytes; corrupt the retained files instead.
        let started = server.exec(json!({"action": "start", "pty": true,
            "command": "printf 'ADATA\\n'; seq 1 200", "maxBytes": 300, "waitMs": 10000}));
        assert_ne!(started["isError"], true, "{}", text(&started));
        let (handle, path) = task_location(&started);
        let task_id = handle.split_once('.').unwrap().0;
        let mut log = std::fs::read(&path).unwrap();
        assert!(!log.is_empty());
        assert!(std::str::from_utf8(&log).is_ok());
        let payload = log
            .windows(b"ADATA".len())
            .rposition(|part| part == b"ADATA")
            .expect("the PTY log contains the displayed payload");
        log[payload] = 0xff;
        assert!(std::str::from_utf8(&log).is_err());
        std::fs::write(&path, log).unwrap();
        let screen = server.exec(json!({"action": "poll", "taskId": task_id,
            "screen": true, "waitMs": 0, "maxBytes": 100}));
        assert_encoding_warning(&screen);

        let path = path.with_extension("transcript.txt");
        let mut bytes = std::fs::read(&path).unwrap();
        assert!(bytes.starts_with(b"ADATA\n"));
        bytes[0] = 0xff;
        std::fs::write(&path, bytes).unwrap();
        let result = server.exec(json!({"action": "transcript", "taskId": task_id,
                                       "maxBytes": 100}));
        assert_encoding_warning(&result);
    }
}

#[test]
fn head_and_tail_use_the_body_budget_and_report_omissions_in_status() {
    let mut server = Server::start();
    let endpoint = "x".repeat(90);
    for raw in [false, true] {
        for mode in ["head", "tail"] {
            let (first, last, omitted) = if mode == "head" {
                (endpoint.as_str(), "this line does not fit", [2, 2])
            } else {
                ("this line does not fit", endpoint.as_str(), [1, 1])
            };
            let arguments = json!({
                "action": "start",
                "command": format!("printf '%s\\n' '{first}' '{last}'"),
                "truncate": mode,
                "maxBytes": 100,
                "raw": raw,
            });
            let direct = server.exec(arguments.clone());
            let rendered = text(&direct);
            let (body, status) = split_output(&rendered);
            assert_eq!(body, endpoint);
            assert!(
                status.contains(&format!(
                    "1 lines omitted: log lines {}-{}",
                    omitted[0], omitted[1]
                )),
                "{status}"
            );
            assert!(status.contains(" · log "), "{status}");
            assert!(!status.contains("cut"), "{status}");

            let nested = server.codemode(json!({
                "code": format!("return await tools.exec({arguments});")
            }));
            assert_ne!(nested["isError"], true, "{}", text(&nested));
            let nested_text = text(&nested);
            let (nested_body, nested_status) = split_output(&nested_text);
            assert!(nested_status.starts_with("[exited 0] "), "{nested_status}");
            let data: Value = serde_json::from_str(nested_body).unwrap();
            let expected = if raw {
                format!("{endpoint}\n")
            } else {
                endpoint.clone()
            };
            assert_eq!(data["output"], expected);
            assert_eq!(data["omittedRange"], json!(omitted));
            assert_eq!(data["cutLines"].as_u64().unwrap_or(0), 0);
        }
    }
}

#[test]
fn charset_selectors_are_hidden_from_live_waits_but_preserved_in_raw_output() {
    let mut server = Server::start();
    let sample = "pre\x1b(\x7fB\x1b(\x07Bready";
    for raw in [false, true] {
        let response = server.exec(json!({
            "action": "start",
            "command": r"printf 'pre\033(\177B\033(\007Bready\n'; IFS= read -r _",
            "eof": false,
            "raw": raw,
            "returnWhen": {"outputContains": ["Bready"], "outputMatches": ["^preready$"]},
            "waitMs": 10000,
        }));
        let result = text(&response);
        let (output, status) = split_output(&result);
        assert!(
            status.contains(r#"wait: output matched regex "^preready$""#),
            "{result}"
        );
        assert_eq!(output, if raw { sample } else { "preready" });
        let done = server.exec(json!({"action": "poll", "taskId": task_handle(&response), "input": "done\n", "eof": true, "waitMs": 10000}));
        assert!(
            status_line(&text(&done)).starts_with("[exited 0]"),
            "{}",
            text(&done)
        );
    }
}

#[test]
fn nested_raw_exec_preserves_line_terminators() {
    let mut server = Server::start();
    let result = server.codemode(json!({
        "code": r#"
            for (const sample of ["", "\n", "\r\n", "a\n", "a\r\n", "a\nb\n", "a\nb"]) {
                // Generate CRLF at runtime; Git Bash normalizes CRLF in command source.
                const escaped = sample.replace(/\r/g, "\\r").replace(/\n/g, "\\n");
                const result = await tools.exec({
                    action: "start",
                    loginShell: false,
                    raw: true,
                    command: "printf '%b' " + sh.quote(escaped)
                });
                if (result.output !== sample || result.truncated) {
                    throw new Error(JSON.stringify({ sample, result }));
                }
            }
            return "raw line endings preserved";
        "#
    }));
    assert_ne!(result["isError"], true, "{}", text(&result));
    let rendered = text(&result);
    let (body, status) = split_output(&rendered);
    assert_eq!(body, "raw line endings preserved");
    assert!(status.starts_with("[exited 0] "), "{status}");
}

#[test]
fn p0_1_and_p1_6_windows_and_nul_preservation_hold_direct_and_nested() {
    let mut server = Server::start();

    // Direct 10,000 B JSON line under default parameters: whole, valid JSON, no cutLines.
    let payload_10k = "j".repeat(9980);
    let json_10k = server.exec(json!({
        "action": "start",
        "command": format!("printf '{{\"k\":\"%s\"}}\\n' '{payload_10k}'")
    }));
    assert_ne!(json_10k["isError"], true, "{}", text(&json_10k));
    let json_10k_text = text(&json_10k);
    let (body_10k, status_10k) = split_output(&json_10k_text);
    assert!(!status_10k.contains("cut"), "{status_10k}");
    let parsed_10k: Value = serde_json::from_str(body_10k).unwrap();
    assert_eq!(parsed_10k["k"].as_str().unwrap().len(), 9980);

    // Direct 20,000-char line followed by ERROR: final line: tail line whole, first line cut.
    let err_tail = server.exec(json!({
        "action": "start",
        "command": "(printf '%20000s\\n' '' | tr ' ' x; printf 'ERROR: final line\\n')"
    }));
    let err_tail_text = text(&err_tail);
    let (err_body, _) = split_output(&err_tail_text);
    assert!(err_body.len() <= 16_384, "len={}", err_body.len());
    assert!(err_body.ends_with("ERROR: final line"), "{err_body}");
    assert!(err_body.contains("line cut at"), "{err_body}");

    // Single 200 KiB multi-byte UTF-8 line under default budget: cut on char boundary, logPath in status.
    let multi_200k = server.exec(json!({
        "action": "start",
        "command": "awk 'BEGIN { for (i = 0; i < 70000; i++) printf \"中\"; printf \"\\n\" }'"
    }));
    let multi_200k_text = text(&multi_200k);
    let (body_200k, status_200k) = split_output(&multi_200k_text);
    assert!(body_200k.len() <= 16_384);
    assert!(body_200k.contains("line cut at"), "{body_200k}");
    assert!(status_200k.contains(" · log "), "{status_200k}");

    // Codemode script 1 & 2 from Spec P0-1.
    let cm1 = server.codemode(json!({
        "code": "text('x'.repeat(20000)); text('MIDDLE'); text('END-LINE-IMPORTANT'); return 'RET';"
    }));
    let cm1_text = text(&cm1);
    let (cm1_body, _) = split_output(&cm1_text);
    assert!(cm1_body.len() <= 16_384);
    assert!(cm1_body.contains("line cut at"), "{cm1_body}");
    assert!(
        cm1_body.ends_with("MIDDLE\nEND-LINE-IMPORTANT\nRET"),
        "{cm1_body}"
    );

    let cm1_many = server.codemode(json!({
        "code": "text('x'.repeat(20000)); for (let i = 0; i < 3000; i++) text('MIDDLE-' + i); text('END-LINE-IMPORTANT'); return 'RET';"
    }));
    let cm1_many_text = text(&cm1_many);
    let (cm1_many_body, _) = split_output(&cm1_many_text);
    assert!(cm1_many_body.len() <= 16_384);
    assert!(
        cm1_many_body.contains("lines omitted: log lines "),
        "{cm1_many_body}"
    );
    assert!(
        cm1_many_body.ends_with("END-LINE-IMPORTANT\nRET"),
        "{cm1_many_body}"
    );

    let cm2 = server.codemode(json!({
        "code": "text('H'.repeat(15000)); return {tail: 'V'.repeat(12000), done: 'END'};"
    }));
    let cm2_text = text(&cm2);
    let (cm2_body, _) = split_output(&cm2_text);
    assert!(cm2_body.len() <= 16_384);
    let last_line = cm2_body.lines().last().unwrap();
    let parsed_cm2: Value = serde_json::from_str(last_line).expect("12,000 B return line whole");
    assert_eq!(parsed_cm2["done"], "END");
    assert_eq!(parsed_cm2["tail"].as_str().unwrap().len(), 12_000);

    // Nested 150 lines with maxBytes: 180 (head default, no status deduction) + P1-6 NUL preservation.
    let dir = std::env::temp_dir().join(format!("fastexec-nul-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for name in [
        "alpha beta.txt",
        "quote's file.txt",
        "third 'space' item.txt",
    ] {
        std::fs::write(dir.join(name), "ok").unwrap();
    }
    let dir_str = dir.to_string_lossy().replace('\\', "/");

    let direct_nul = server.exec(json!({
        "action": "start",
        "command": "printf 'a b\\0c\\nd\\0'"
    }));
    let direct_nul_text = text(&direct_nul);
    let (direct_nul_body, _) = split_output(&direct_nul_text);
    assert_eq!(direct_nul_body, "a bc\nd");

    let nested_checks = server.codemode(json!({
        "cwd": dir_str,
        "code": r#"
            const r150 = await tools.exec({
                action: "start",
                maxBytes: 180,
                command: "awk 'BEGIN { for (i = 1; i <= 150; i++) printf \"row-%03d\\n\", i }'"
            });
            if (r150.output.length < 150 || r150.output.length > 180) {
                throw new Error("bad r150 len=" + r150.output.length + " out=" + JSON.stringify(r150.output));
            }
            if (!Array.isArray(r150.omittedRange) || r150.omittedRange[1] !== 150 || r150.omittedRange[0] < 15) {
                throw new Error("expected tail omission, got " + JSON.stringify(r150.omittedRange));
            }

            const nulOut = await tools.exec({
                action: "start",
                command: "printf 'a b\\0c\\nd\\0'"
            });
            if (nulOut.output !== "a b\u0000c\nd\u0000") {
                throw new Error("nested NUL mismatch: " + JSON.stringify(nulOut.output));
            }

            const found = await tools.exec({
                action: "start",
                command: "find . -maxdepth 1 -type f -print0"
            });
            const names = found.output
                .split("\0")
                .filter(Boolean)
                .map(p => p.replace(/^\.\//, ""))
                .sort();
            return names;
        "#
    }));
    assert_ne!(nested_checks["isError"], true, "{}", text(&nested_checks));
    let nested_checks_text = text(&nested_checks);
    let (nested_checks_body, nested_checks_status) = split_output(&nested_checks_text);
    assert!(
        nested_checks_status.starts_with("[exited 0] "),
        "{nested_checks_status}"
    );
    let names: Vec<String> = serde_json::from_str(nested_checks_body).unwrap();
    assert_eq!(
        names,
        vec![
            "alpha beta.txt".to_string(),
            "quote's file.txt".to_string(),
            "third 'space' item.txt".to_string()
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn write_encoded_fixture(dir: &std::path::Path, name: &str, bytes: &[u8]) -> String {
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap();
    path.to_string_lossy().replace('\\', "/")
}

#[test]
fn auto_encoding_end_to_end_direct_codemode_pty_and_multi_poll() {
    let mut server = Server::start();
    let dir = std::env::temp_dir().join(format!("fastexec-auto-enc-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let gbk_text = "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功：共处理十二个源文件，没有发现任何错误。\n";
    let big5_text = "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成：總共處理十二個原始檔案，沒有發現任何錯誤。\n";
    let sjis_text = "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\nビルドが完了しました。エラーは検出されませんでした。\n";

    let gbk_path = write_encoded_fixture(&dir, "gbk.bin", &encoding_rs::GBK.encode(gbk_text).0);
    let big5_path = write_encoded_fixture(&dir, "big5.bin", &encoding_rs::BIG5.encode(big5_text).0);
    let sjis_path = write_encoded_fixture(
        &dir,
        "sjis.bin",
        &encoding_rs::SHIFT_JIS.encode(sjis_text).0,
    );

    // 1. Direct MCP: GBK, Big5, Shift-JIS auto-decode with notice.
    for (path, expected_name, snippet) in [
        (&gbk_path, "GBK", "中文简体自动编码检测测试"),
        (&big5_path, "Big5", "繁體中文自動編碼偵測測試"),
        (&sjis_path, "Shift_JIS", "日本語の文字コード自動検出テスト"),
    ] {
        let res = server.exec(json!({
            "action": "start",
            "command": format!("cat '{path}'"),
            "waitMs": 10000
        }));
        assert_ne!(res["isError"], true, "{}", text(&res));
        let rendered = text(&res);
        assert!(rendered.contains(snippet), "{rendered}");
        assert!(
            rendered.contains(&format!(
                "Warning: output auto-decoded as {expected_name}; pass encoding to override"
            )),
            "{rendered}"
        );
    }

    // 2. Explicit encoding: "utf-8" disables auto-detection and emits legacy warning.
    let explicit_utf8 = server.exec(json!({
        "action": "start",
        "command": format!("cat '{gbk_path}'"),
        "encoding": "utf-8",
        "waitMs": 10000
    }));
    assert_encoding_warning(&explicit_utf8);
    assert!(!text(&explicit_utf8).contains("output auto-decoded as"));

    // 3. Explicit encoding: "big5" decodes cleanly with no auto-detected warning.
    let explicit_big5 = server.exec(json!({
        "action": "start",
        "command": format!("cat '{big5_path}'"),
        "encoding": "big5",
        "waitMs": 10000
    }));
    let explicit_big5_text = text(&explicit_big5);
    assert!(
        explicit_big5_text.contains("繁體中文自動編碼偵測測試"),
        "{explicit_big5_text}"
    );
    assert!(
        !explicit_big5_text.contains("Warning:"),
        "{explicit_big5_text}"
    );

    // 4. Multi-poll sticky + ASCII non-spam + UTF-8 self-healing over a live pipe task.
    let gbk_part2_path =
        write_encoded_fixture(&dir, "gbk_part2.bin", &encoding_rs::GBK.encode("你好\n").0);
    let utf8_heal_path =
        write_encoded_fixture(&dir, "utf8_heal.bin", "中文恢复正常！\n".as_bytes());
    let live = server.exec(json!({
        "action": "start",
        "eof": false,
        "command": format!(
            "while IFS= read -r step; do case \"$step\" in 1) cat '{gbk_path}';; 2) cat '{gbk_part2_path}';; 3) printf 'plain ascii\\n';; 4) cat '{utf8_heal_path}';; esac; done"
        ),
        "input": "1\n",
        "waitMs": 500
    }));
    let live_text = text(&live);
    assert!(
        live_text.contains("中文简体自动编码检测测试"),
        "{live_text}"
    );
    assert!(
        live_text.contains("output auto-decoded as GBK; pass encoding to override"),
        "{live_text}"
    );
    let (handle, _) = task_location(&live);

    // Poll 2: short 4-byte GBK fragment decodes cleanly via sticky GBK.
    let p2 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "2\n",
        "waitMs": 500
    }));
    let p2_text = text(&p2);
    assert!(p2_text.contains("你好"), "{p2_text}");
    assert!(
        p2_text.contains("output auto-decoded as GBK; pass encoding to override"),
        "{p2_text}"
    );

    // Poll 3: pure-ASCII poll does not spam auto-decoded warning.
    let p3 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "3\n",
        "waitMs": 500
    }));
    let p3_text = text(&p3);
    assert!(p3_text.contains("plain ascii"), "{p3_text}");
    assert!(!p3_text.contains("output auto-decoded as"), "{p3_text}");

    // Poll 4: valid UTF-8 with GBK-invalid emoji self-heals to UTF-8 and closes cleanly.
    let p4 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "4\n",
        "eof": true,
        "waitMs": 5000
    }));
    let p4_text = text(&p4);
    assert!(p4_text.contains("中文恢复正常！"), "{p4_text}");
    assert!(!p4_text.contains("Warning:"), "{p4_text}");

    #[cfg(not(all(windows, feature = "legacy-windows")))]
    {
        // 5. PTY task with default encoding creates transcript.txt and prepare_screen stays locked to UTF-8.
        let pty_started = server.exec(json!({
            "action": "start",
            "pty": true,
            "command": "printf 'PTY_OK\\n'; seq 1 200",
            "maxBytes": 300,
            "waitMs": 10000
        }));
        assert_ne!(pty_started["isError"], true, "{}", text(&pty_started));
        let (pty_handle, pty_log) = task_location(&pty_started);
        let pty_bare = pty_handle.split_once('.').unwrap().0;
        assert!(
            pty_log.with_extension("transcript.txt").exists(),
            "default-encoding PTY task must create transcript.txt"
        );
        // Replace log prefix with valid GBK bytes (preserving log length) and verify screen: true
        // stays locked to UTF-8 (never auto-decodes).
        let mut pty_log_bytes = std::fs::read(&pty_log).unwrap();
        let gbk_encoded = encoding_rs::GBK.encode(gbk_text).0;
        assert!(pty_log_bytes.len() >= gbk_encoded.len());
        pty_log_bytes[..gbk_encoded.len()].copy_from_slice(&gbk_encoded);
        std::fs::write(&pty_log, &pty_log_bytes).unwrap();
        let pty_screen = server.exec(json!({
            "action": "poll",
            "taskId": pty_bare,
            "screen": true,
            "waitMs": 0
        }));
        assert_encoding_warning(&pty_screen);
        assert!(
            !text(&pty_screen).contains("output auto-decoded as"),
            "{}",
            text(&pty_screen)
        );
    }

    // 6. Codemode exec exposes detectedEncoding and warnings[].
    let cm = server.codemode(json!({
        "code": format!(r#"
            const auto = await tools.exec({{ action: "start", command: "cat '{gbk_path}'" }});
            const utf8 = await tools.exec({{ action: "start", command: "cat '{gbk_path}'", encoding: "utf-8" }});
            return {{
                autoDetected: auto.detectedEncoding ?? null,
                autoOutputHasCjk: auto.output.includes("中文简体自动编码检测测试"),
                autoWarnings: auto.warnings ?? [],
                utf8Detected: utf8.detectedEncoding ?? null,
                utf8Errors: utf8.encodingErrors ?? 0
            }};
        "#)
    }));
    assert_ne!(cm["isError"], true, "{}", text(&cm));
    let cm_text = text(&cm);
    let (cm_body, _) = split_output(&cm_text);
    let parsed: Value = serde_json::from_str(cm_body).unwrap();
    assert_eq!(parsed["autoDetected"], "GBK");
    assert_eq!(parsed["autoOutputHasCjk"], true);
    assert!(
        parsed["autoWarnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str() == Some("output auto-decoded as GBK; pass encoding to override")),
        "{parsed}"
    );
    assert!(parsed["utf8Detected"].is_null(), "{parsed}");
    assert!(parsed["utf8Errors"].as_u64().unwrap() > 0, "{parsed}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn return_when_auto_encoding_cold_start_split_prompt_and_ufffd_live() {
    let mut server = Server::start();
    let dir = std::env::temp_dir().join(format!("fastexec-rw-enc-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let gbk_text = "中文简体自动编码检测测试，包含常用汉字与标点符号。\n\x1b(\x7fB编译成功：共处理十二个源文件，没有发现任何错误。\n";
    let big5_text = "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成：總共處理十二個原始檔案，沒有發現任何錯誤。\n";
    let sjis_text = "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\nビルドが完了しました。エラーは検出されませんでした。\n";

    let gbk_bytes = encoding_rs::GBK.encode(gbk_text).0;
    let big5_bytes = encoding_rs::BIG5.encode(big5_text).0;
    let sjis_bytes = encoding_rs::SHIFT_JIS.encode(sjis_text).0;

    let gbk_path = write_encoded_fixture(&dir, "gbk.bin", &gbk_bytes);
    let big5_path = write_encoded_fixture(&dir, "big5.bin", &big5_bytes);
    let sjis_path = write_encoded_fixture(&dir, "sjis.bin", &sjis_bytes);

    // 1. Cold-start live waits (process blocks on stdin): GBK, Big5, Shift-JIS with both
    //    outputContains and outputMatches.
    for (path, expected_name, needle, pattern) in [
        (&gbk_path, "GBK", "编译成功", r"^编译成功："),
        (&big5_path, "Big5", "建置完成", r"^建置完成："),
        (&sjis_path, "Shift_JIS", "完了しました", r"完了しました。"),
    ] {
        for (cond_key, cond_val, expected_wait) in [
            (
                "outputContains",
                needle,
                format!("wait: output matched \"{needle}\""),
            ),
            (
                "outputMatches",
                pattern,
                format!("wait: output matched regex \"{pattern}\""),
            ),
        ] {
            let res = server.exec(json!({
                "action": "start",
                "eof": false,
                "command": format!("cat '{path}'; IFS= read -r _"),
                "returnWhen": { cond_key: [cond_val] },
                "waitMs": 10000
            }));
            assert_ne!(res["isError"], true, "{}", text(&res));
            let rendered = text(&res);
            let (body, status) = split_output(&rendered);
            assert!(
                status.contains(&expected_wait),
                "expected {expected_wait} for {expected_name}: {rendered}"
            );
            assert!(body.contains(needle), "{rendered}");
            assert!(!body.contains('\u{FFFD}'), "unexpected U+FFFD: {rendered}");
            assert!(
                rendered.contains(&format!(
                    "output auto-decoded as {expected_name}; pass encoding to override"
                )),
                "{rendered}"
            );
            let handle = task_handle(&res);
            let _ = server.exec(json!({"action": "kill", "taskId": handle}));
        }
    }

    // 2. Multibyte character split across two writes + prompt lacking a trailing newline.
    let gbk_prefix = encoding_rs::GBK
        .encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n")
        .0;
    let gbk_prompt_tail = encoding_rs::GBK.encode("编译成功:").0;
    // Split right in the middle of the 2-byte GBK char '功' (before ':').
    let split_at = gbk_prompt_tail.len() - 2;
    let prefix_path = write_encoded_fixture(&dir, "gbk_prefix.bin", &gbk_prefix);
    let half1 = write_encoded_fixture(&dir, "gbk_half1.bin", &gbk_prompt_tail[..split_at]);
    let half2 = write_encoded_fixture(&dir, "gbk_half2.bin", &gbk_prompt_tail[split_at..]);
    let split_res = server.exec(json!({
        "action": "start",
        "eof": false,
        "command": format!(
            "cat '{prefix_path}'; sleep 0.15; cat '{half1}'; sleep 0.15; cat '{half2}'; IFS= read -r _"
        ),
        "returnWhen": { "outputMatches": [r"^编译成功:"] },
        "waitMs": 10000
    }));
    assert_ne!(split_res["isError"], true, "{}", text(&split_res));
    let split_rendered = text(&split_res);
    let (split_body, split_status) = split_output(&split_rendered);
    assert!(
        split_status.contains(r#"wait: output matched regex "^编译成功:""#),
        "{split_rendered}"
    );
    assert!(split_body.contains("编译成功:"), "{split_rendered}");
    assert!(!split_body.contains('\u{FFFD}'), "{split_rendered}");
    let _ = server.exec(json!({"action": "kill", "taskId": task_handle(&split_res)}));

    // 3. U+FFFD anti-example: auto mode does not falsely trigger on identifiable live GBK,
    //    while explicit encoding: "utf-8" hits output_contains immediately.
    //    Pre-start bash before emitting GBK so shell startup time never races waitMs.
    let auto_ready = server.exec(json!({
        "action": "start",
        "eof": false,
        "command": format!("printf 'READY\\n'; IFS= read -r _; cat '{gbk_path}'; IFS= read -r _"),
        "returnWhen": { "outputContains": ["READY"] },
        "waitMs": 10000
    }));
    assert_ne!(auto_ready["isError"], true, "{}", text(&auto_ready));
    let auto_handle = task_handle(&auto_ready);
    let auto_fffd = server.exec(json!({
        "action": "poll",
        "taskId": auto_handle,
        "input": "go\n",
        "returnWhen": { "outputContains": ["\u{FFFD}"] },
        "waitMs": 1200
    }));
    assert_ne!(auto_fffd["isError"], true, "{}", text(&auto_fffd));
    let auto_rendered = text(&auto_fffd);
    let (auto_body, auto_status) = split_output(&auto_rendered);
    assert!(
        !auto_status.contains("wait: output matched"),
        "{auto_rendered}"
    );
    assert!(auto_body.contains("编译成功"), "{auto_rendered}");
    assert!(!auto_body.contains('\u{FFFD}'), "{auto_rendered}");
    let _ = server.exec(json!({"action": "kill", "taskId": auto_handle}));

    let utf8_fffd = server.exec(json!({
        "action": "start",
        "eof": false,
        "encoding": "utf-8",
        "command": format!("cat '{gbk_path}'; IFS= read -r _"),
        "returnWhen": { "outputContains": ["\u{FFFD}"] },
        "waitMs": 10000
    }));
    assert_ne!(utf8_fffd["isError"], true, "{}", text(&utf8_fffd));
    let utf8_rendered = text(&utf8_fffd);
    let (_, utf8_status) = split_output(&utf8_rendered);
    assert!(
        utf8_status.contains("wait: output matched \"\u{FFFD}\""),
        "{utf8_rendered}"
    );
    assert_encoding_warning(&utf8_fffd);
    let _ = server.exec(json!({"action": "kill", "taskId": task_handle(&utf8_fffd)}));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn return_when_auto_encoding_mid_stream_switch_and_screen_utf8_lock() {
    let mut server = Server::start();
    let dir = std::env::temp_dir().join(format!("fastexec-rw-enc-switch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let gbk_text = "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功：共处理十二个源文件，没有发现任何错误。\n";
    let sjis_text = "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\n完了しましたｱ\n";
    let gbk_encoded = encoding_rs::GBK.encode(gbk_text).0;
    let sjis_encoded = encoding_rs::SHIFT_JIS.encode(sjis_text).0;

    let gbk_path = write_encoded_fixture(&dir, "gbk.bin", &gbk_encoded);
    let utf8_path = write_encoded_fixture(&dir, "utf8.bin", "中文恢复正常！\n".as_bytes());
    let sjis_path = write_encoded_fixture(&dir, "sjis.bin", &sjis_encoded);

    // 1. Live multi-poll mid-stream switch: GBK -> UTF-8 -> GBK -> Shift_JIS while process blocks.
    let p1 = server.exec(json!({
        "action": "start",
        "eof": false,
        "command": format!(
            "while IFS= read -r step; do case \"$step\" in 1) cat '{gbk_path}';; 2) cat '{utf8_path}';; 3) cat '{sjis_path}';; esac; done"
        ),
        "input": "1\n",
        "returnWhen": { "outputContains": ["编译成功"] },
        "waitMs": 10000
    }));
    assert_ne!(p1["isError"], true, "{}", text(&p1));
    let p1_text = text(&p1);
    assert!(
        status_line(&p1_text).contains("wait: output matched \"编译成功\""),
        "{p1_text}"
    );
    assert!(p1_text.contains("output auto-decoded as GBK"), "{p1_text}");
    let handle = task_handle(&p1);

    // Poll 2: GBK -> UTF-8 (outputMatches hits immediately).
    let p2 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "2\n",
        "returnWhen": { "outputMatches": [r"^中文恢复正常！$"] },
        "waitMs": 10000
    }));
    assert_ne!(p2["isError"], true, "{}", text(&p2));
    let p2_text = text(&p2);
    assert!(
        status_line(&p2_text).contains(r#"wait: output matched regex "^中文恢复正常！$""#),
        "{p2_text}"
    );
    assert!(p2_text.contains("中文恢复正常！"), "{p2_text}");
    assert!(!p2_text.contains("output auto-decoded as"), "{p2_text}");

    // Poll 3: re-latch GBK, then Poll 4: GBK -> Shift_JIS (outputContains hits immediately).
    let p3 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "1\n",
        "returnWhen": { "outputContains": ["编译成功"] },
        "waitMs": 10000
    }));
    assert_ne!(p3["isError"], true, "{}", text(&p3));
    assert!(status_line(&text(&p3)).contains("wait: output matched \"编译成功\""));

    let p4 = server.exec(json!({
        "action": "poll",
        "taskId": handle,
        "input": "3\n",
        "returnWhen": { "outputContains": ["完了しました"] },
        "waitMs": 10000
    }));
    assert_ne!(p4["isError"], true, "{}", text(&p4));
    let p4_text = text(&p4);
    assert!(
        status_line(&p4_text).contains("wait: output matched \"完了しました\""),
        "{p4_text}"
    );
    assert!(p4_text.contains("完了しました"), "{p4_text}");
    assert!(
        p4_text.contains("output auto-decoded as Shift_JIS"),
        "{p4_text}"
    );
    let _ = server.exec(json!({"action": "kill", "taskId": handle}));

    #[cfg(not(all(windows, feature = "legacy-windows")))]
    {
        // 2. screen: true with outputContains stays locked to UTF-8 (matching prepare_screen).
        let pty_start = server.exec(json!({
            "action": "start",
            "pty": true,
            "command": "printf '%0100d\\n%0100d_READY\\n' 0 0; IFS= read -r _",
            "returnWhen": { "outputContains": ["_READY"] },
            "waitMs": 10000
        }));
        assert_ne!(pty_start["isError"], true, "{}", text(&pty_start));
        let (pty_handle, pty_log) = task_location(&pty_start);
        let pty_bare = pty_handle.split_once('.').unwrap().0;
        let mut pty_log_bytes = std::fs::read(&pty_log).unwrap();
        assert!(pty_log_bytes.len() >= gbk_encoded.len());
        pty_log_bytes[..gbk_encoded.len()].copy_from_slice(&gbk_encoded);
        std::fs::write(&pty_log, &pty_log_bytes).unwrap();

        let pty_screen = server.exec(json!({
            "action": "poll",
            "taskId": pty_bare,
            "screen": true,
            "returnWhen": { "outputContains": ["\u{FFFD}"] },
            "waitMs": 2000
        }));
        assert_ne!(pty_screen["isError"], true, "{}", text(&pty_screen));
        let pty_screen_text = text(&pty_screen);
        assert!(
            status_line(&pty_screen_text).contains("wait: output matched \"\u{FFFD}\""),
            "screen: true must stay locked to UTF-8 during returnWhen: {pty_screen_text}"
        );
        assert_encoding_warning(&pty_screen);
        assert!(
            !pty_screen_text.contains("output auto-decoded as"),
            "{pty_screen_text}"
        );
        let _ = server.exec(json!({"action": "kill", "taskId": pty_handle}));
    }

    let _ = std::fs::remove_dir_all(&dir);
}
