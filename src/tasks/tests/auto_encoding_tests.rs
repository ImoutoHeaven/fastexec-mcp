use super::*;
use crate::term::output::{Truncate, WindowSpec};
use encoding_rs::Encoding;

fn make_finished_task() -> (tokio::runtime::Runtime, Arc<Tasks>, Arc<Task>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let tasks = {
        let _entered = runtime.enter();
        Tasks::new(Limits::OFF).unwrap()
    };
    let launch = Arc::new(LaunchContext::new(std::env::temp_dir(), Vec::new()));
    let session = Session::new("auto-enc".into(), "auto-enc".into(), launch);
    let (task, _, _) = tasks.test_auto_encoding_task(&session, b"");
    (runtime, tasks, task)
}

fn write_test_log(task: &Task, bytes: &[u8], closed: bool) {
    std::fs::write(&task.log_path, bytes).unwrap();
    let mut out = lock(&task.out);
    let len = bytes.len() as u64;
    out.written = len;
    out.readable = if closed {
        len
    } else {
        len - crate::term::output::incomplete_utf8_suffix(bytes) as u64
    };
    out.closed = closed;
    out.lines = bytes.iter().filter(|&&b| b == b'\n').count() as u64;
}

fn auto_spec(budget: usize, raw: bool) -> WindowSpec {
    WindowSpec {
        truncate: Truncate::HeadTail,
        budget,
        raw,
        clean: true,
        keep_nul: false,
        include_markers: true,
        encoding: encoding_rs::UTF_8,
        source: "log",
    }
}

#[test]
fn line_workspace_refusal_preserves_the_read_cursor_and_releases_after_retry() {
    let (_runtime, tasks, task) = make_finished_task();
    let bytes = b"\n".repeat(40_000);
    write_test_log(&task, &bytes, true);
    let spec = auto_spec(16 << 10, false);
    let mut state = ReadState::default();
    let memory = BytePool::new(512 << 10);
    let mut workspace = crate::lease::Lease::empty(&memory);
    let error = task
        .read_window_with_markers(&mut state, spec, None, None, &mut workspace)
        .err()
        .expect("line arrays exceed the pool");
    assert_eq!(error.kind(), std::io::ErrorKind::OutOfMemory);
    assert_eq!((state.cursor, state.lines_before), (0, 0));
    assert!(state.detected_encoding.is_none());
    assert_eq!(memory.used(), 0);

    let memory = BytePool::new(4 << 20);
    let base = crate::service::core::text_workspace_bytes(spec.budget);
    let mut workspace = memory.try_acquire(base).unwrap();
    let window = task
        .read_window_with_markers(&mut state, spec, None, None, &mut workspace)
        .unwrap();
    assert_eq!(state.cursor, bytes.len() as u64);
    assert_eq!(state.lines_before, 40_000);
    assert_eq!(window.newlines, 40_000);
    assert_eq!(memory.used(), base);
    drop(window);
    drop(workspace);
    assert_eq!(memory.used(), 0);
    tasks.shutdown();
}

#[test]
fn auto_encoding_detects_gbk_big5_and_shift_jis_and_honors_explicit_overrides() {
    let (_runtime, tasks, task) = make_finished_task();

    let samples: [(&'static Encoding, &str); 3] = [
        (
            encoding_rs::GBK,
            "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功：共处理十二个源文件，没有发现任何错误。\n",
        ),
        (
            encoding_rs::BIG5,
            "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成：總共處理十二個原始檔案，沒有發現任何錯誤。\n",
        ),
        (
            encoding_rs::SHIFT_JIS,
            "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\nビルドが完了しました。エラーは検出されませんでした。\n",
        ),
    ];

    for (expected_enc, unicode_text) in samples {
        let (encoded, _, had_unmapped) = expected_enc.encode(unicode_text);
        assert!(
            !had_unmapped,
            "sample must encode cleanly in {expected_enc:?}"
        );
        write_test_log(&task, &encoded, true);

        let mut state = ReadState::default();
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, expected_enc);
        assert!(
            win.auto_detected,
            "expected auto_detected for {expected_enc:?}"
        );
        assert_eq!(win.bad_lines, 0);
        assert_eq!(state.detected_encoding, Some(expected_enc));
        assert_eq!(win.text, unicode_text.trim_end_matches('\n'));

        // Explicit UTF-8 override disables auto-detection.
        let mut utf8_state = ReadState::default();
        let utf8_win = task
            .read_window_with_markers(
                &mut utf8_state,
                auto_spec(16384, false),
                Some(encoding_rs::UTF_8),
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(utf8_win.encoding, encoding_rs::UTF_8);
        assert!(!utf8_win.auto_detected);
        assert!(utf8_win.bad_lines > 0);
        assert_eq!(utf8_state.detected_encoding, None);

        // Explicit target encoding override decodes cleanly without mutating detected_encoding.
        let mut explicit_state = ReadState::default();
        let explicit_win = task
            .read_window_with_markers(
                &mut explicit_state,
                auto_spec(16384, false),
                Some(expected_enc),
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(explicit_win.encoding, expected_enc);
        assert!(!explicit_win.auto_detected);
        assert_eq!(explicit_win.bad_lines, 0);
        assert_eq!(explicit_state.detected_encoding, None);
        assert_eq!(explicit_win.text, unicode_text.trim_end_matches('\n'));
    }

    tasks.shutdown();
}

#[test]
fn auto_encoding_rejects_binary_nul_corrupted_utf8_and_low_confidence() {
    let (_runtime, tasks, task) = make_finished_task();

    // 1. NUL byte inside valid GBK payload -> binary guard rejects.
    let (gbk_bytes, _, _) =
        encoding_rs::GBK.encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n");
    let mut with_nul = gbk_bytes.into_owned();
    with_nul.push(0x00);
    write_test_log(&task, &with_nul, true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert!(win.bad_lines > 0);
    assert_eq!(state.detected_encoding, None);

    // 2. Valid UTF-8 CJK + single isolated corrupted byte 0xFF -> allow_utf8=true rejects.
    let mut corrupted_utf8 =
        "这是一段正常的UTF-8中文日志内容，包含多行正常文本。\n第二行也是完全合法的UTF-8字符。\n"
            .as_bytes()
            .to_vec();
    corrupted_utf8.push(0xFF);
    corrupted_utf8.extend_from_slice(b"tail\n");
    write_test_log(&task, &corrupted_utf8, true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert_eq!(win.bad_lines, 1);
    assert_eq!(state.detected_encoding, None);

    // 3. Short low-confidence fragment -> rejected.
    write_test_log(&task, &[0xFF, b'D', b'A', b'T', b'A', b'\n'], true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert_eq!(win.bad_lines, 1);
    assert_eq!(state.detected_encoding, None);

    tasks.shutdown();
}

#[test]
fn auto_encoding_rejects_single_byte_with_raw_c0_or_omitted_c1() {
    let (_runtime, tasks, task) = make_finished_task();

    let french_text = "Bonjour, voici un texte français avec beaucoup d'accents: été, café, naïve, déjà, où, résumé, château, élève, garçon, français.\n".repeat(4);
    let (win1252, _, had_unmapped) = encoding_rs::WINDOWS_1252.encode(&french_text);
    assert!(!had_unmapped);

    // Sanity check: clean windows-1252 French text is high-confidence windows-1252.
    write_test_log(&task, &win1252, true);
    let mut clean_state = ReadState::default();
    let clean_win = task
        .read_window_with_markers(
            &mut clean_state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(clean_win.encoding, encoding_rs::WINDOWS_1252);
    assert!(clean_win.auto_detected);
    assert!(!clean_win.has_c1_controls);

    // 1. Raw C0 control byte (0x07 BEL) in clean mode (raw: false) rejects single-byte candidate.
    let mut with_c0 = win1252.clone().into_owned();
    with_c0.push(0x07);
    write_test_log(&task, &with_c0, true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert!(win.bad_lines > 0);
    assert_eq!(state.detected_encoding, None);

    // 2. C1 control byte (0x81 -> U+0081 in windows-1252) on an omitted line beyond maxBytes.
    let mut with_omitted_c1 = win1252.clone().into_owned();
    with_omitted_c1.extend_from_slice(b"omitted line with c1: ");
    with_omitted_c1.push(0x81);
    with_omitted_c1.push(b'\n');
    write_test_log(&task, &with_omitted_c1, true);
    let mut head_spec = auto_spec(120, false);
    head_spec.truncate = Truncate::Head;
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            head_spec,
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert!(win.bad_lines > 0);
    assert_eq!(state.detected_encoding, None);

    // 3. C1 control byte past 8 KiB + budget inside a single long line (DecodedLine::push path).
    let mut long_line = win1252.clone().into_owned();
    long_line.retain(|&b| b != b'\n');
    while long_line.len() < 9000 {
        long_line.extend_from_slice(b" padding");
    }
    long_line.push(0x81);
    long_line.push(b'\n');
    write_test_log(&task, &long_line, true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(120, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert!(win.bad_lines > 0);
    assert_eq!(state.detected_encoding, None);

    // 4. C1 control byte in the >8 KiB buffered tail cleared by CR (\r) before clean win1252 text.
    let mut cr_long = win1252.clone().into_owned();
    cr_long.retain(|&b| b != b'\n');
    while cr_long.len() < 9000 {
        cr_long.extend_from_slice(b" padding");
    }
    cr_long.push(0x81);
    cr_long.push(b'\r');
    cr_long.extend_from_slice(&win1252);
    write_test_log(&task, &cr_long, true);
    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert!(win.bad_lines > 0);
    assert_eq!(state.detected_encoding, None);

    tasks.shutdown();
}

#[test]
fn auto_encoding_samples_past_40k_ascii_prefix_and_handles_truncated_32k_sample() {
    let (_runtime, tasks, task) = make_finished_task();

    // 1. >40 KiB pure ASCII prefix followed by GBK lines.
    let mut payload = "pure ascii log line 0123456789abcdef\n"
        .repeat(1200)
        .into_bytes();
    assert!(payload.len() > 40 * 1024);
    let gbk_tail = "中文简体自动编码检测测试，位于四十千字节纯ASCII前缀之后。\n";
    let (gbk_bytes, _, _) = encoding_rs::GBK.encode(gbk_tail);
    payload.extend_from_slice(&gbk_bytes);
    write_test_log(&task, &payload, true);

    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::GBK);
    assert!(win.auto_detected);
    assert_eq!(win.bad_lines, 0);
    assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));
    assert!(win.text.contains("位于四十千字节纯ASCII前缀之后"));

    // 2. >32 KiB single-line GBK stream truncated mid-character at 32 KiB (last = false).
    let unit = "中文编码检测超长单行内容测试，";
    let (unit_gbk, _, _) = encoding_rs::GBK.encode(unit);
    let mut huge_single_line = Vec::new();
    while huge_single_line.len() < 40 * 1024 {
        huge_single_line.extend_from_slice(&unit_gbk);
    }
    huge_single_line.push(b'\n');
    write_test_log(&task, &huge_single_line, true);

    let mut state = ReadState::default();
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::GBK);
    assert!(win.auto_detected);
    assert_eq!(win.bad_lines, 0);
    assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

    tasks.shutdown();
}

#[test]
fn live_cleaned_windows_hold_whole_encoded_characters_at_raw_offsets() {
    let (_runtime, tasks, task) = make_finished_task();
    let mut workspace = crate::lease::Lease::empty(crate::lease::process_pool());
    let mut read = |state: &mut ReadState, encoding, raw| {
        task.read_window_with_markers(
            state,
            auto_spec(256, raw),
            Some(encoding),
            None,
            &mut workspace,
        )
        .unwrap()
    };
    let dcs = b"\x1bPqx\x9c\xd6\xd0";
    for (encoding, first, next, cursor, before, after) in [
        (
            encoding_rs::GBK,
            dcs.as_slice(),
            b"\nnext".as_slice(),
            dcs.len(),
            "中",
            "next",
        ),
        (encoding_rs::GBK, &dcs[..4], &dcs[4..], 4, "", "中"),
        (
            encoding_rs::GBK,
            b"mark\xd6\x1b[0m",
            b"\xd0",
            4,
            "mark",
            "中",
        ),
        (
            encoding_rs::GB18030,
            b"\x94\x1b[0m9\x07\xfc\x1b(B",
            b"6",
            0,
            "",
            "😀",
        ),
    ] {
        let mut state = ReadState::default();
        write_test_log(&task, first, false);
        let a = read(&mut state, encoding, false);
        assert_eq!(
            (a.text.as_str(), a.bad_lines, state.cursor),
            (before, 0, cursor as u64)
        );
        let both = [first, next].concat();
        write_test_log(&task, &both, false);
        let b = read(&mut state, encoding, false);
        assert_eq!(
            (b.text.as_str(), b.bad_lines, state.cursor),
            (after, 0, both.len() as u64)
        );
    }

    let mut state = ReadState::default();
    write_test_log(&task, dcs, false);
    let raw = read(&mut state, encoding_rs::GBK, true);
    let (raw_text, errors) = encoding_rs::GBK.decode_without_bom_handling(&dcs[..dcs.len() - 1]);
    assert!(!errors);
    assert_eq!(raw.text, raw_text);
    assert_eq!(state.cursor as usize, dcs.len() - 1);
    tasks.shutdown();
}

#[test]
fn auto_encoding_sticky_multi_poll_holdback_non_spam_and_utf8_self_heal() {
    let (_runtime, tasks, task) = make_finished_task();

    let mut log = Vec::new();
    let mut state = ReadState::default();

    // Poll 1: initial GBK chunk latches sticky GBK while task is still open (!closed).
    let (p1, _, _) = encoding_rs::GBK.encode("中文简体自动编码检测第一段输出内容。\n");
    log.extend_from_slice(&p1);
    write_test_log(&task, &log, false);
    let w1 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(w1.encoding, encoding_rs::GBK);
    assert!(w1.auto_detected);
    assert_eq!(w1.bad_lines, 0);
    assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));
    assert_eq!(w1.text, "中文简体自动编码检测第一段输出内容。");

    // Poll 2: 3 bytes of a 4-byte GBK fragment ("你好" = 4 bytes -> feed first 3 bytes).
    let (nihao, _, _) = encoding_rs::GBK.encode("你好");
    assert_eq!(nihao.len(), 4);
    log.extend_from_slice(&nihao[..3]);
    write_test_log(&task, &log, false);
    let w2 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(w2.encoding, encoding_rs::GBK);
    assert!(w2.auto_detected);
    assert_eq!(w2.bad_lines, 0);
    assert_eq!(w2.text, "你");
    assert_eq!(
        state.cursor,
        (log.len() - 1) as u64,
        "1 trailing lead byte held back"
    );

    // Poll 3: remaining 1 byte + newline completes "好".
    log.push(nihao[3]);
    log.push(b'\n');
    write_test_log(&task, &log, false);
    let w3 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(w3.encoding, encoding_rs::GBK);
    assert!(w3.auto_detected);
    assert_eq!(w3.bad_lines, 0);
    assert_eq!(w3.text, "好");

    // Poll 4: empty poll (no new bytes) does not spam auto_detected.
    let w4 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert!(w4.is_empty());
    assert!(!w4.auto_detected);
    assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

    // Poll 5: pure-ASCII poll does not spam auto_detected while keeping sticky GBK.
    log.extend_from_slice(b"pure ascii status line\n");
    write_test_log(&task, &log, false);
    let w5 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(w5.text, "pure ascii status line");
    assert!(!w5.auto_detected);
    assert_eq!(state.detected_encoding, Some(encoding_rs::GBK));

    // Poll 6: stream switches to valid UTF-8 with odd high-byte count before '\n'
    // (guaranteed invalid in GBK) -> self-heals to UTF-8.
    let utf8_switch = "中文恢复正常！\n";
    log.extend_from_slice(utf8_switch.as_bytes());
    write_test_log(&task, &log, true);
    let w6 = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(w6.encoding, encoding_rs::UTF_8);
    assert!(!w6.auto_detected);
    assert_eq!(w6.bad_lines, 0);
    assert_eq!(state.detected_encoding, None);
    assert_eq!(w6.text, "中文恢复正常！");

    tasks.shutdown();
}

fn scan_matcher(
    needles: &[&str],
    patterns: &[&str],
    encoding: &'static Encoding,
    clean: bool,
) -> crate::term::output::Matcher {
    let needle_strings: Vec<String> = needles.iter().map(|s| (*s).to_owned()).collect();
    let pat_strings: Vec<String> = patterns.iter().map(|s| (*s).to_owned()).collect();
    let compiled = pat_strings
        .iter()
        .map(|p| (p.clone(), crate::term::output::compile_regex(p).unwrap()))
        .collect();
    let lease = crate::term::output::Matcher::reserve(
        &needle_strings,
        &pat_strings,
        crate::lease::process_pool(),
    )
    .unwrap();
    crate::term::output::Matcher::new(
        &needle_strings,
        compiled,
        encoding,
        crate::term::output::Cleaner::default(),
        if clean {
            crate::term::output::MatchMode::Clean { keep_nul: false }
        } else {
            crate::term::output::MatchMode::Verbatim
        },
        lease,
    )
}

#[test]
fn return_when_scan_resolves_cold_start_split_prompt_and_ufffd_anti_example() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();

    // 1. Cold-start live scan (!closed) for GBK, Big5, and Shift-JIS prompts lacking '\n',
    //    covering both outputContains and outputMatches.
    let cases: [(&'static Encoding, &str, &str, &str); 3] = [
        (
            encoding_rs::GBK,
            "中文简体自动编码检测测试，包含常用汉字与标点符号。\n编译成功:",
            "编译成功:",
            r"^编译成功:",
        ),
        (
            encoding_rs::BIG5,
            "繁體中文自動編碼偵測測試，包含臺灣常用詞彙與標點符號。\n建置完成:",
            "建置完成:",
            r"^建置完成:",
        ),
        (
            encoding_rs::SHIFT_JIS,
            "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\n完了しました:",
            "完了しました:",
            r"^完了しました:",
        ),
    ];

    for (enc, text, needle, pattern) in cases {
        let (encoded, _, had_unmapped) = enc.encode(text);
        assert!(!had_unmapped);
        write_test_log(&task, &encoded, false);

        let mut lit_matcher = scan_matcher(&[needle], &[], encoding_rs::UTF_8, true);
        let mut lit_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(
            task.scan(&mut lit_matcher, &mut lit_cursor, &cancel)
                .unwrap(),
            Some(MatchHit::Literal(0)),
            "cold-start outputContains failed for {enc:?}"
        );

        let mut re_matcher = scan_matcher(&[], &[pattern], encoding_rs::UTF_8, true);
        let mut re_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(
            task.scan(&mut re_matcher, &mut re_cursor, &cancel).unwrap(),
            Some(MatchHit::Regex(0)),
            "cold-start outputMatches failed for {enc:?}"
        );
    }

    // 2a. Multibyte character split across two writes after GBK is latched (no trailing '\n').
    let (gbk_prefix, _, _) =
        encoding_rs::GBK.encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n");
    let (gbk_prompt_tail, _, _) = encoding_rs::GBK.encode("编译成功");
    let mut gbk_full = gbk_prefix.clone().into_owned();
    gbk_full.extend_from_slice(&gbk_prompt_tail);
    let split_at = gbk_full.len() - 1; // splits final 2-byte GBK char '功'

    write_test_log(&task, &gbk_prefix, false);
    let mut split_matcher = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
    let mut split_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
    assert_eq!(
        task.scan(&mut split_matcher, &mut split_cursor, &cancel)
            .unwrap(),
        None
    );
    write_test_log(&task, &gbk_full[..split_at], false);
    assert_eq!(
        task.scan(&mut split_matcher, &mut split_cursor, &cancel)
            .unwrap(),
        None
    );
    write_test_log(&task, &gbk_full, false);
    assert_eq!(
        task.scan(&mut split_matcher, &mut split_cursor, &cancel)
            .unwrap(),
        Some(MatchHit::Literal(0))
    );

    // 2b. Cold-start split on the very first multibyte character (1 byte -> rest of burst).
    write_test_log(&task, &gbk_full[..1], false);
    let mut cold_split = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
    let mut cold_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
    assert_eq!(
        task.scan(&mut cold_split, &mut cold_cursor, &cancel)
            .unwrap(),
        None
    );
    write_test_log(&task, &gbk_full, false);
    assert_eq!(
        task.scan(&mut cold_split, &mut cold_cursor, &cancel)
            .unwrap(),
        Some(MatchHit::Literal(0))
    );

    // 3. U+FFFD anti-example: auto mode suppresses false U+FFFD hit on identifiable GBK,
    //    while explicit UTF-8 lock hits immediately.
    let mut auto_fffd = scan_matcher(&["\u{FFFD}"], &[], encoding_rs::UTF_8, true);
    let mut auto_cursor = ScanCursor::new(0, Cleaner::default(), None, None);
    assert_eq!(
        task.scan(&mut auto_fffd, &mut auto_cursor, &cancel)
            .unwrap(),
        None
    );

    let mut explicit_fffd = scan_matcher(&["\u{FFFD}"], &[], encoding_rs::UTF_8, true);
    let mut explicit_cursor =
        ScanCursor::new(0, Cleaner::default(), Some(encoding_rs::UTF_8), None);
    assert_eq!(
        task.scan(&mut explicit_fffd, &mut explicit_cursor, &cancel)
            .unwrap(),
        Some(MatchHit::Literal(0))
    );

    tasks.shutdown();
}

#[test]
fn return_when_scan_handles_mid_stream_switches_and_in_wait_candidate_correction() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();

    // 1. Sticky GBK -> UTF-8 switch (!closed): both outputContains and outputMatches hit.
    let utf8_bytes = "中文恢复正常！\n".as_bytes();
    assert!(encoding_rs::GBK.decode_without_bom_handling(utf8_bytes).1);
    write_test_log(&task, utf8_bytes, false);

    let mut lit = scan_matcher(&["中文恢复正常"], &[], encoding_rs::GBK, true);
    let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(
        task.scan(&mut lit, &mut cur, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );

    let mut re = scan_matcher(&[], &[r"^中文恢复正常！$"], encoding_rs::GBK, true);
    let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(
        task.scan(&mut re, &mut cur, &cancel).unwrap(),
        Some(MatchHit::Regex(0))
    );

    // 2. Sticky GBK -> Shift_JIS switch (!closed): half-width katakana 'ｱ' (0xB1) is valid
    //    Shift_JIS and invalid in GBK (every 2-byte Big5 pair is valid in GB18030/GBK).
    let (sjis_bytes, _, had_unmapped) = encoding_rs::SHIFT_JIS.encode(
        "日本語の文字コード自動検出テストです。ひらがなとカタカナと漢字を含みます。\n完了しましたｱ\n",
    );
    assert!(!had_unmapped);
    assert!(
        encoding_rs::GBK.decode_without_bom_handling(&sjis_bytes).1,
        "Shift_JIS sample with half-width katakana must be invalid in GBK"
    );
    write_test_log(&task, &sjis_bytes, false);

    let mut lit = scan_matcher(&["完了しました"], &[], encoding_rs::GBK, true);
    let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(
        task.scan(&mut lit, &mut cur, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );

    let mut re = scan_matcher(&[], &[r"^完了しましたｱ$"], encoding_rs::GBK, true);
    let mut cur = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(
        task.scan(&mut re, &mut cur, &cancel).unwrap(),
        Some(MatchHit::Regex(0))
    );

    // 3. In-wait legacy candidate correction (< 2x non-ASCII follow-up burst):
    //    Burst 1 is valid in both Big5 and GBK and initially latches Big5; Burst 2 adds
    //    < 2x non-ASCII bytes that are valid GBK (with GBK-only lead byte 0x81..=0xA0, e.g. '龥'
    //    or '镕') and invalid in Big5 -> Step B re-detects GBK and matches before closed.
    let (burst1, _, _) = encoding_rs::BIG5.encode("臺灣繁體中文測試完。\n");
    assert!(!encoding_rs::BIG5.decode_without_bom_handling(&burst1).1);
    assert!(
        !encoding_rs::GBK.decode_without_bom_handling(&burst1).1,
        "burst 1 must be valid in both Big5 and GBK"
    );
    let mut det = chardetng::EncodingDetector::new();
    det.feed(&burst1, true);
    assert_eq!(
        det.guess_assess(None, true),
        (encoding_rs::BIG5, true),
        "burst 1 must latch Big5 before burst 2 arrives"
    );
    // GBK burst containing '䶮' (lead byte in 0x81..=0xA0, invalid in Big5).
    let (burst2, _, had_unmapped) = encoding_rs::GBK.encode("这是编译成功䶮\n");
    assert!(!had_unmapped);
    let burst1_non_ascii = burst1.iter().filter(|&&b| b >= 0x80).count();
    let burst2_non_ascii = burst2.iter().filter(|&&b| b >= 0x80).count();
    assert!(
        burst2_non_ascii < burst1_non_ascii,
        "follow-up burst must be strictly < 2x total non-ASCII ({burst2_non_ascii} vs {burst1_non_ascii})"
    );
    let mut combined = burst1.into_owned();
    combined.extend_from_slice(&burst2);
    assert!(
        encoding_rs::BIG5.decode_without_bom_handling(&combined).1,
        "combined must fail Big5 to trigger in-wait re-detection"
    );
    assert!(!encoding_rs::GBK.decode_without_bom_handling(&combined).1);

    write_test_log(&task, &combined[..combined.len() - burst2.len()], false);
    let mut corr = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
    let mut cur = ScanCursor::new(0, Cleaner::default(), None, None);
    assert_eq!(task.scan(&mut corr, &mut cur, &cancel).unwrap(), None);

    write_test_log(&task, &combined, false);
    assert_eq!(
        task.scan(&mut corr, &mut cur, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );

    tasks.shutdown();
}

#[test]
fn return_when_scan_retries_when_a_live_sample_completes() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();
    let french = encoding_rs::WINDOWS_1252
        .encode("voilà déjà déjà était très côté été petit là")
        .0;
    for (bytes, split, needle, expected) in [
        (&b"\xa4@"[..], 1, "一", encoding_rs::BIG5),
        (&french[..], 35, "petit là", encoding_rs::WINDOWS_1252),
    ] {
        write_test_log(&task, &bytes[..split], false);
        let mut matcher = scan_matcher(&[needle], &[], encoding_rs::UTF_8, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
        assert_eq!(cursor.active(), encoding_rs::UTF_8);

        write_test_log(&task, bytes, false);
        assert_eq!(
            task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
            Some(MatchHit::Literal(0))
        );
        assert_eq!(cursor.active(), expected);
    }
    tasks.shutdown();
}

#[test]
fn return_when_scan_preserves_sticky_encoding_across_rewrites() {
    use crate::term::detect::{ScanCursor, scan_log};
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();
    let scan = |matcher: &mut crate::term::output::Matcher, cursor: &mut ScanCursor| {
        scan_log(
            &task.log_path,
            lock(&task.out).written,
            false,
            true,
            matcher,
            cursor,
            &cancel,
        )
        .unwrap()
    };
    let utf8 = "é".as_bytes();
    let (gbk_text, errors) = encoding_rs::GBK.decode_without_bom_handling(utf8);
    assert!(!errors);
    assert_ne!(gbk_text, "é");
    let log = [b"\xff\r".as_slice(), utf8, b"\n"].concat();
    write_test_log(&task, &log, false);

    let mut matcher = scan_matcher(&["missing", &gbk_text], &[], encoding_rs::GBK, true);
    let mut cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(scan(&mut matcher, &mut cursor), Some(MatchHit::Literal(1)));
    assert_eq!(cursor.active(), encoding_rs::GBK);

    let mut progress = scan_matcher(&["ready"], &[], encoding_rs::GBK, true);
    let mut cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    write_test_log(&task, b"\xff ready\rnew\n", false);
    assert_eq!(scan(&mut progress, &mut cursor), Some(MatchHit::Literal(0)));
    tasks.shutdown();
}

#[test]
fn return_when_scan_rechecks_preferred_encoding_after_a_later_rewrite() {
    use crate::term::detect::{ScanCursor, scan_log};
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();
    let scan = |matcher: &mut crate::term::output::Matcher, cursor: &mut ScanCursor| {
        scan_log(
            &task.log_path,
            lock(&task.out).written,
            false,
            true,
            matcher,
            cursor,
            &cancel,
        )
        .unwrap()
    };
    let utf8 = "é";
    let (gbk, errors) = encoding_rs::GBK.decode_without_bom_handling(utf8.as_bytes());
    assert!(!errors && gbk != utf8);
    let legacy = encoding_rs::GBK
        .encode("中文简体自动编码检测测试，包含常用汉字与标点符号。:")
        .0;

    for (first, sticky, after_first, needle) in [
        (legacy.as_ref(), None, encoding_rs::GBK, utf8),
        (
            &[0xff; 8][..],
            Some(encoding_rs::GBK),
            encoding_rs::UTF_8,
            gbk.as_ref(),
        ),
    ] {
        let preferred = sticky.unwrap_or(encoding_rs::UTF_8);
        let mut matcher = scan_matcher(&[needle], &[], preferred, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, sticky);
        write_test_log(&task, first, false);
        assert_eq!(scan(&mut matcher, &mut cursor), None);
        assert_eq!(cursor.active(), after_first);

        let bytes = [first, b"\r", utf8.as_bytes(), b"\n"].concat();
        write_test_log(&task, &bytes, false);
        assert_eq!(scan(&mut matcher, &mut cursor), Some(MatchHit::Literal(0)));
        assert_eq!(cursor.active(), preferred);
    }
    tasks.shutdown();
}

#[test]
fn return_when_scan_reclassifies_a_still_valid_provisional_encoding() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();
    let prefix = b"\xa4@\n";
    let tail = encoding_rs::GBK.encode(
        "中文简体自动编码检测测试，包含常用汉字与标点符号。编译成功：共处理十二个源文件，没有发现任何错误。",
    ).0;
    let bytes = [prefix.as_slice(), tail.as_ref()].concat();
    let (big5_tail, errors) = encoding_rs::BIG5.decode_without_bom_handling(&tail);
    assert!(!errors);
    assert!(big5_tail.contains("笢恅潠极"));

    for (needles, index) in [(&["笢恅潠极", "编译成功"][..], 1), (&["编译成功"][..], 0)]
    {
        let mut matcher = scan_matcher(needles, &[], encoding_rs::UTF_8, true);
        let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
        write_test_log(&task, prefix, false);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
        assert_eq!(cursor.active(), encoding_rs::BIG5);
        write_test_log(&task, &bytes, false);
        assert_eq!(
            task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
            Some(MatchHit::Literal(index))
        );
        assert_eq!(cursor.active(), encoding_rs::GBK);
    }
    tasks.shutdown();
}

#[test]
fn return_when_scan_rejects_a_provisional_legacy_hit_after_nul() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::Cleaner;

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();
    let prefix = encoding_rs::GBK
        .encode("中文简体自动编码检测测试，包含常用汉字与标点符号。\n")
        .0;
    let mut matcher = scan_matcher(&["编译成功"], &[], encoding_rs::UTF_8, true);
    let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
    write_test_log(&task, &prefix, false);
    assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
    assert_eq!(cursor.active(), encoding_rs::GBK);

    let tail = encoding_rs::GBK.encode("编译成功").0;
    write_test_log(&task, &[&prefix[..], b"\0", &tail[..]].concat(), false);
    assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
    assert_eq!(cursor.active(), encoding_rs::UTF_8);
    tasks.shutdown();
}

#[test]
fn return_when_scan_handles_offset_zero_corrupt_and_sticky_gbk_with_nul() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();

    // 1. Corrupt byte at offset 0 followed by pure ASCII chunks and an ASCII marker.
    let mut log = vec![0xFF_u8];
    write_test_log(&task, &log, false);
    let mut matcher = scan_matcher(&["ASCII_MARKER"], &[], encoding_rs::UTF_8, true);
    let mut cursor = ScanCursor::new(0, Cleaner::default(), None, None);
    assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);

    for i in 0..4 {
        log.extend_from_slice(format!("pure ascii chunk {i}\n").as_bytes());
        write_test_log(&task, &log, false);
        assert_eq!(task.scan(&mut matcher, &mut cursor, &cancel).unwrap(), None);
    }

    log.extend_from_slice(b"done ASCII_MARKER\n");
    write_test_log(&task, &log, false);
    assert_eq!(
        task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );

    // 2. Sticky GBK output containing a NUL byte ("编译成功\0\n") is rejected by the binary
    //    guard in both scan_log and read_log_window, unlatching to UTF-8.
    let mut gbk_nul = encoding_rs::GBK.encode("编译成功").0.into_owned();
    gbk_nul.push(0x00);
    gbk_nul.push(b'\n');
    write_test_log(&task, &gbk_nul, false);

    let mut sticky_matcher = scan_matcher(&["编译成功"], &[], encoding_rs::GBK, true);
    let mut sticky_cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::GBK));
    assert_eq!(
        task.scan(&mut sticky_matcher, &mut sticky_cursor, &cancel)
            .unwrap(),
        None
    );
    assert_eq!(sticky_cursor.active(), encoding_rs::UTF_8);

    let mut state = ReadState {
        detected_encoding: Some(encoding_rs::GBK),
        ..ReadState::default()
    };
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert_eq!(win.bad_lines, 1);
    assert_eq!(state.detected_encoding, None);

    tasks.shutdown();
}

#[test]
fn sticky_single_byte_enforces_c0_c1_and_nul_guards_and_self_heals_to_utf8() {
    use crate::term::detect::ScanCursor;
    use crate::term::output::{Cleaner, MatchHit};

    let (_runtime, tasks, task) = make_finished_task();
    let cancel = CancellationToken::new();

    // 1. Valid UTF-8 containing bytes that map to C1 controls in windows-1252 (0x8D, 0x90)
    //    must self-heal back to UTF-8 in both read_log_window and scan_log.
    let utf8_with_c1 = "不成功\n";
    assert!(
        !encoding_rs::WINDOWS_1252
            .decode_without_bom_handling(utf8_with_c1.as_bytes())
            .1
    );
    write_test_log(&task, utf8_with_c1.as_bytes(), false);

    let mut state = ReadState {
        detected_encoding: Some(encoding_rs::WINDOWS_1252),
        ..ReadState::default()
    };
    let win = task
        .read_window_with_markers(
            &mut state,
            auto_spec(16384, false),
            None,
            None,
            &mut crate::lease::Lease::empty(crate::lease::process_pool()),
        )
        .unwrap();
    assert_eq!(win.encoding, encoding_rs::UTF_8);
    assert!(!win.auto_detected);
    assert_eq!(win.bad_lines, 0);
    assert_eq!(state.detected_encoding, None);
    assert_eq!(win.text, "不成功");

    let mut matcher = scan_matcher(&["不成功"], &[], encoding_rs::WINDOWS_1252, true);
    let mut cursor = ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
    assert_eq!(
        task.scan(&mut matcher, &mut cursor, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );
    assert_eq!(cursor.active(), encoding_rs::UTF_8);

    // 2. Subsequent burst after self-heal must stay UTF-8 instead of bouncing back to
    //    sticky windows-1252.
    let mut multi_burst = "不成功\n".as_bytes().to_vec();
    write_test_log(&task, &multi_burst, false);
    let mut later = scan_matcher(&["完成"], &[], encoding_rs::WINDOWS_1252, true);
    let mut later_cursor =
        ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
    assert_eq!(
        task.scan(&mut later, &mut later_cursor, &cancel).unwrap(),
        None
    );
    assert_eq!(later_cursor.active(), encoding_rs::UTF_8);
    multi_burst.extend_from_slice("完成\n".as_bytes());
    write_test_log(&task, &multi_burst, false);
    assert_eq!(
        task.scan(&mut later, &mut later_cursor, &cancel).unwrap(),
        Some(MatchHit::Literal(0))
    );
    assert_eq!(later_cursor.active(), encoding_rs::UTF_8);

    // 3. Sticky windows-1252 with raw C0 (BEL 0x07), C1 (0x81), or NUL (0x00) unlatches.
    let french = encoding_rs::WINDOWS_1252
        .encode("Bonjour café été résumé naïve déjà où château élève garçon.\n")
        .0;
    for bad_byte in [0x00_u8, 0x07_u8, 0x81_u8] {
        let mut payload = french.clone().into_owned();
        payload.push(bad_byte);
        payload.push(b'\n');
        write_test_log(&task, &payload, true);

        let mut state = ReadState {
            detected_encoding: Some(encoding_rs::WINDOWS_1252),
            ..ReadState::default()
        };
        let win = task
            .read_window_with_markers(
                &mut state,
                auto_spec(16384, false),
                None,
                None,
                &mut crate::lease::Lease::empty(crate::lease::process_pool()),
            )
            .unwrap();
        assert_eq!(win.encoding, encoding_rs::UTF_8, "byte={bad_byte:#x}");
        assert!(!win.auto_detected, "byte={bad_byte:#x}");
        assert!(win.bad_lines > 0, "byte={bad_byte:#x}");
        assert_eq!(state.detected_encoding, None, "byte={bad_byte:#x}");

        let mut scan_m = scan_matcher(&["garçon"], &[], encoding_rs::WINDOWS_1252, true);
        let mut scan_c =
            ScanCursor::new(0, Cleaner::default(), None, Some(encoding_rs::WINDOWS_1252));
        assert_eq!(
            task.scan(&mut scan_m, &mut scan_c, &cancel).unwrap(),
            None,
            "byte={bad_byte:#x}"
        );
        assert_eq!(scan_c.active(), encoding_rs::UTF_8, "byte={bad_byte:#x}");
    }

    tasks.shutdown();
}
