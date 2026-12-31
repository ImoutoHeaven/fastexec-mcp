use super::types::*;
use super::walk::extract_anchored_prefixes;
use super::{glob, grep};
use crate::env::LaunchContext;
use crate::files::fs_ops::FsErrorKind;
use crate::lease::BytePool;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio_util::sync::CancellationToken;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "fastexec-search-{name}-{}-{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn launch_in(dir: &Path) -> Arc<LaunchContext> {
    Arc::new(LaunchContext::new(dir.to_path_buf(), Vec::new()))
}

#[test]
fn glob_respects_gitignore_hidden_and_exclude_precedence() {
    let dir = temp_dir("glob-ignore");
    let launch = launch_in(&dir);
    fs::create_dir_all(dir.join(".git")).unwrap();
    fs::create_dir_all(dir.join("src/fixtures")).unwrap();
    fs::write(dir.join(".gitignore"), "ignored.rs\n").unwrap();
    fs::write(dir.join(".secret.rs"), "fn s() {}").unwrap();
    fs::write(dir.join("ignored.rs"), "fn i() {}").unwrap();
    fs::write(dir.join("src/lib.rs"), "fn l() {}").unwrap();
    fs::write(dir.join("src/fixtures/f.rs"), "fn f() {}").unwrap();

    let mut req = GlobRequest {
        pattern: Some(vec!["**/*.rs".into()]),
        ..Default::default()
    };
    let (res, lease) = glob(&req, &launch, None).unwrap();
    assert_eq!(res.paths, vec!["src/fixtures/f.rs", "src/lib.rs"]);
    // Clean walk omits sparse telemetry fields.
    let val = serde_json::to_value(&res).unwrap();
    assert_eq!(
        val.as_object().unwrap().keys().cloned().collect::<Vec<_>>(),
        vec!["paths", "root", "truncated"]
    );
    drop(lease);

    req.walk.exclude = vec!["**/fixtures/**".into()];
    let (res, _) = glob(&req, &launch, None).unwrap();
    assert_eq!(res.paths, vec!["src/lib.rs"]);

    req.walk.gitignore = false;
    req.walk.hidden = true;
    let (res, _) = glob(&req, &launch, None).unwrap();
    assert_eq!(res.paths, vec![".secret.rs", "ignored.rs", "src/lib.rs"]);

    assert_eq!(GlobKind::parse(None).unwrap(), GlobKind::File);
    assert_eq!(GlobKind::parse(Some("dir")).unwrap(), GlobKind::Dir);
    assert_eq!(GlobKind::parse(Some("any")).unwrap(), GlobKind::Any);
    assert_eq!(
        GlobKind::parse(Some("bogus")).unwrap_err().kind,
        FsErrorKind::Validation
    );
    let dir_req = GlobRequest {
        kind: GlobKind::Dir,
        ..Default::default()
    };
    let (dir_res, _) = glob(&dir_req, &launch, None).unwrap();
    assert!(dir_res.paths.iter().any(|p| p == "src"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn glob_releases_truncated_paths_and_respects_rooted_patterns() {
    let dir = temp_dir("glob-retained");
    let launch = launch_in(&dir);
    fs::create_dir(dir.join("nested")).unwrap();
    fs::write(dir.join("nested/a.rs"), "").unwrap();
    fs::write(dir.join("a.rs"), "").unwrap();
    for i in 0..128 {
        fs::write(dir.join(format!("test-file-{i}.txt")), "").unwrap();
    }
    let mut req = GlobRequest {
        max_results: 1,
        ..Default::default()
    };
    let (res, lease) = glob(&req, &launch, None).unwrap();
    assert_eq!(res.paths, ["a.rs"]);
    assert!(res.truncated);
    assert_eq!(
        lease.bytes(),
        res.root.capacity() + res.paths.capacity() * size_of::<String>() + res.paths[0].capacity()
    );
    req.pattern = Some(vec!["./*.rs".into()]);
    let (res, _) = glob(&req, &launch, None).unwrap();
    assert_eq!(res.paths, ["a.rs"]);
    assert!(!res.truncated);
    req.walk.exclude.push("./a.rs".into());
    assert!(glob(&req, &launch, None).unwrap().0.paths.is_empty());
    req.walk.exclude.clear();
    req.pattern = Some(vec!["**/*".into(), "*.rs".into()]);
    req.max_results = 200;
    assert_eq!(glob(&req, &launch, None).unwrap().0.paths.len(), 130);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn walk_retains_only_the_first_eight_sorted_samples_across_workers() {
    use super::walk::WalkTelemetry;
    let mut total = WalkTelemetry::default();
    for worker in 0..3 {
        let mut local = WalkTelemetry::default();
        for n in (0..60).rev() {
            local.record_error(format!("{n:02}-{worker}"));
            assert!(local.errors.len() <= MAX_ERROR_SAMPLES);
        }
        total.merge(local);
        assert!(total.errors.len() <= MAX_ERROR_SAMPLES);
    }
    assert_eq!(total.walk_errors, 180);
    assert_eq!(
        total.errors,
        [
            "00-0", "00-1", "00-2", "01-0", "01-1", "01-2", "02-0", "02-1"
        ]
    );
}

#[test]
fn glob_multi_pattern_types_validation_and_deterministic_truncation() {
    let dir = temp_dir("glob-det");
    let launch = launch_in(&dir);
    for i in 0..50 {
        fs::write(dir.join(format!("f{i:03}.rs")), "fn x() {}").unwrap();
        fs::write(dir.join(format!("f{i:03}.txt")), "text").unwrap();
    }

    let req = GlobRequest {
        pattern: Some(vec!["f00*.rs".into(), "f010.txt".into()]),
        max_results: 20,
        ..Default::default()
    };
    let (res, _) = glob(&req, &launch, None).unwrap();
    assert!(!res.truncated);
    assert_eq!(res.paths.len(), 11);
    assert!(res.paths.contains(&"f010.txt".to_owned()));

    let trunc_req = GlobRequest {
        max_results: 10,
        ..Default::default()
    };
    let (t1, _) = glob(&trunc_req, &launch, None).unwrap();
    let (t2, _) = glob(&trunc_req, &launch, None).unwrap();
    assert!(t1.truncated);
    assert_eq!(t1.truncated_reason, Some("max_results"));
    assert_eq!(t1.paths, t2.paths);
    assert_eq!(t1.paths.len(), 10);

    let mut dir_types = GlobRequest {
        kind: GlobKind::Dir,
        ..Default::default()
    };
    dir_types.walk.types = vec!["rust".into()];
    assert_eq!(
        glob(&dir_types, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );

    let mut bad_type = GlobRequest::default();
    bad_type.walk.types = vec!["nonexistent_type_xyz".into()];
    assert_eq!(
        glob(&bad_type, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_binary_skip_gbk_encoding_context_and_fixed_case() {
    let dir = temp_dir("grep-basic");
    let launch = launch_in(&dir);
    fs::write(dir.join("a.txt"), "before line\nTODO: fix\nafter line\n").unwrap();
    fs::write(dir.join("bin.dat"), b"hello\x00world TODO").unwrap();
    // "中文 TODO" in GBK
    fs::write(
        dir.join("gbk.txt"),
        [0xD6, 0xD0, 0xCE, 0xC4, b' ', b'T', b'O', b'D', b'O'],
    )
    .unwrap();

    let mut req = GrepRequest::new("todo");
    req.case_insensitive = true;
    req.context = 1;
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.skipped_binary, 1);
    assert_eq!(res.skipped_encoding, 1);
    assert_eq!(res.files_scanned, 1);
    assert_eq!(res.files_matched, 1);
    assert!(res.bytes_read > 0);
    let m = &res.matches[0];
    assert_eq!(m.path, "a.txt");
    assert_eq!(m.line, 2);
    assert_eq!(m.column, 1);
    assert_eq!(m.before, vec!["before line"]);
    assert_eq!(m.after, vec!["after line"]);

    let mut gbk_req = GrepRequest::new("TODO");
    gbk_req.paths = vec!["gbk.txt".into()];
    gbk_req.encoding = Some("gbk".into());
    let (gbk_res, _) = grep(&gbk_req, &launch, None).unwrap();
    assert_eq!(gbk_res.matches.len(), 1);
    assert_eq!(gbk_res.matches[0].column, 4);

    fs::write(dir.join("meta.txt"), "a.b\naXb\n").unwrap();
    let mut fixed = GrepRequest::new("a.b");
    fixed.paths = vec!["meta.txt".into()];
    fixed.fixed_strings = true;
    let (fixed_res, _) = grep(&fixed, &launch, None).unwrap();
    assert_eq!(fixed_res.matches.len(), 1);
    assert_eq!(fixed_res.matches[0].text, "a.b");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_centers_long_line_window_and_enforces_limits() {
    let dir = temp_dir("grep-limits");
    let launch = launch_in(&dir);
    let long = format!("{}NEEDLE{}", "a".repeat(3000), "b".repeat(3000));
    fs::write(dir.join("min.js"), &long).unwrap();
    fs::write(dir.join("many.txt"), "x\nx\nx\nx\n").unwrap();

    let mut req = GrepRequest::new("NEEDLE");
    req.paths = vec!["min.js".into()];
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    let m = &res.matches[0];
    assert!(m.line_truncated);
    assert!(m.text.len() <= MAX_LINE_BYTES);
    assert!(m.text.contains("NEEDLE"));
    assert_eq!(m.column, 3001);

    let mut capped = GrepRequest::new("x");
    capped.paths = vec!["many.txt".into()];
    capped.max_matches = 2;
    let (capped_res, _) = grep(&capped, &launch, None).unwrap();
    assert!(capped_res.truncated);
    assert_eq!(capped_res.truncated_reason, Some("max_matches"));
    assert_eq!(capped_res.matches.len(), 2);

    let mut small_limit = GrepRequest::new("NEEDLE");
    small_limit.paths = vec!["min.js".into()];
    small_limit.max_file_bytes = 100;
    let (large_res, _) = grep(&small_limit, &launch, None).unwrap();
    assert_eq!(large_res.skipped_large, 1);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_keeps_only_native_targets_while_scanning_explicit_files() {
    let dir = temp_dir("grep-path-budget");
    let launch = LaunchContext::new(dir.clone(), Vec::new());
    let mut req = GrepRequest::new("absent");
    req.paths = (0..8).map(|n| format!("{n}.txt")).collect();
    let mut budget = super::grep_io::SCRATCH_BASE_BYTES;
    for path in &req.paths {
        fs::write(dir.join(path), "text").unwrap();
        let target = crate::files::fs_ops::resolve_fs_path(path, &launch).unwrap();
        budget += size_of::<(PathBuf, bool)>() + target.capacity();
    }
    let pool = BytePool::new(budget);
    let launch = launch.with_memory(pool.clone());
    let (hits, lease) = grep(&req, &launch, None).unwrap();
    assert_eq!(hits.files_scanned, req.paths.len());
    drop((hits, lease));
    assert_eq!(pool.used(), 0);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn grep_leases_raw_buffer_and_scales_under_tight_byte_pool() {
    let dir = temp_dir("grep-pool");
    let mut big = String::with_capacity(1024 * 1024);
    for i in 0..16_000 {
        big.push_str(&format!("line {i:06} padding text here 0123456789abcdef\n"));
    }
    big.push_str("UNIQUE_TARGET_END\n");
    fs::write(dir.join("big.txt"), &big).unwrap();

    // 256 B pool cannot fit worker 0's 128 KiB scratch -> Overload.
    let tiny = LaunchContext::new(dir.clone(), Vec::new()).with_memory(BytePool::new(256));
    let err = grep(&GrepRequest::new("UNIQUE_TARGET_END"), &tiny, None).unwrap_err();
    assert_eq!(err.kind, FsErrorKind::Overload);
    assert_eq!(tiny.memory().used(), 0);

    // 512 KiB pool fits 1 MiB file streaming cleanly with scaled workers.
    let pool = BytePool::new(512 * 1024);
    let tight = LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone());
    let (res, lease) = grep(&GrepRequest::new("UNIQUE_TARGET_END"), &tight, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    assert_eq!(res.matches[0].line, 16_001);
    drop(res);
    drop(lease);
    assert_eq!(pool.used(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_roll_buffer_chunk_boundaries_crlf_anchors_and_overlapping_context() {
    let dir = temp_dir("grep-roll");
    let launch = launch_in(&dir);

    // Craft a file whose lines cross both the 8 KiB initial read and 64 KiB chunk boundary
    // with CRLF endings, empty lines, and adjacent matches needing cross-chunk context.
    let mut content = String::new();
    let pad_line = "p".repeat(120);
    while content.len() < 8_180 {
        content.push_str(&pad_line);
        content.push_str("\r\n");
    }
    content.push_str("ctx_before_1\r\n");
    content.push_str("MATCH_ONE\r\n");
    content.push_str("MATCH_TWO\r\n");
    content.push_str("ctx_after_1\r\n");
    content.push_str("ctx_after_2\r\n");
    // Place a mega-line (> 128 KiB) to test grow and shrink-back.
    content.push_str(&"m".repeat(140_000));
    content.push_str("MEGA_HIT");
    content.push_str(&"m".repeat(1_000));
    content.push_str("\r\n");
    content.push_str("tail_line\r\n");
    fs::write(dir.join("roll.txt"), &content).unwrap();

    let mut req = GrepRequest::new("MATCH_(ONE|TWO)|MEGA_HIT");
    req.paths = vec!["roll.txt".into()];
    req.context = 2;
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 3);
    assert_eq!(res.matches[0].text, "MATCH_ONE");
    assert_eq!(res.matches[0].after, vec!["MATCH_TWO", "ctx_after_1"]);
    assert_eq!(res.matches[1].text, "MATCH_TWO");
    assert_eq!(res.matches[1].before, vec!["ctx_before_1", "MATCH_ONE"]);
    assert_eq!(res.matches[1].after, vec!["ctx_after_1", "ctx_after_2"]);
    assert!(res.matches[2].line_truncated);
    assert!(res.matches[2].text.contains("MEGA_HIT"));

    // Anchor check: no phantom empty lines at chunk boundaries.
    let mut empty_req = GrepRequest::new("^$");
    empty_req.paths = vec!["roll.txt".into()];
    let (empty_res, _) = grep(&empty_req, &launch, None).unwrap();
    assert_eq!(empty_res.matches.len(), 0);

    // Multi-chunk GBK with 2-byte char split across the 8 KiB boundary.
    let mut gbk_bytes = vec![b'a'; 8_191];
    gbk_bytes.extend_from_slice(&[0xD6, 0xD0, 0xCE, 0xC4, b'\n']);
    gbk_bytes.extend_from_slice(&vec![b'b'; 64_000]);
    gbk_bytes.extend_from_slice(b"\nEND_GBK\n");
    fs::write(dir.join("split.gbk"), &gbk_bytes).unwrap();
    let mut gbk_req = GrepRequest::new("中文|END_GBK");
    gbk_req.paths = vec!["split.gbk".into()];
    gbk_req.encoding = Some("gbk".into());
    let (gbk_res, _) = grep(&gbk_req, &launch, None).unwrap();
    assert_eq!(gbk_res.skipped_encoding, 0);
    assert_eq!(gbk_res.matches.len(), 2);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_single_line_regex_scope_and_explicit_type_validation() {
    let dir = temp_dir("grep-scope");
    let launch = launch_in(&dir);
    fs::write(dir.join("text"), "foo\r\nbar\r\nfoo bar\r\nfoo\nbar\n").unwrap();
    let mut req = GrepRequest::new("");
    req.paths = vec!["text".into()];
    for (pattern, lines) in [
        (r"foo\s+bar", vec![3]),
        (r"foo\s+bar|foo", vec![1, 3, 4]),
        (r"(?s:foo.bar)", vec![3]),
        (r"\Afoo\z", vec![1, 4]),
        (r"(?-m:^foo$)", vec![1, 4]),
        (r"foo\nbar", vec![]),
    ] {
        req.pattern = pattern.into();
        let (res, _) = grep(&req, &launch, None).unwrap();
        assert_eq!(
            res.matches.iter().map(|m| m.line).collect::<Vec<_>>(),
            lines,
            "{pattern}"
        );
    }
    req.pattern = "FOO\nBAR".into();
    req.fixed_strings = true;
    req.case_insensitive = true;
    assert!(grep(&req, &launch, None).unwrap().0.matches.is_empty());
    req.walk.types_not = vec!["not_a_builtin_file_type".into()];
    assert_eq!(
        grep(&req, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn grep_multiline_context_and_matching_line_counts() {
    let dir = temp_dir("grep-multiline-context");
    let launch = launch_in(&dir);
    fs::write(
        dir.join("text"),
        "before\r\nα start\r\nend\r\nmiddle\r\nstart\r\nend\r\nafter\r\n",
    )
    .unwrap();
    let mut req = GrepRequest::new("start\r\nend\r\n");
    req.paths = vec!["text".into()];
    req.multiline = true;
    req.context = 1;
    let (res, _) = grep(&req, &launch, None).unwrap();
    let [first, second] = res.matches.as_slice() else {
        panic!("{res:?}")
    };
    assert_eq!((first.line, first.column, first.end_line), (2, 3, Some(3)));
    assert_eq!(first.before, ["before"]);
    assert_eq!(first.after, ["middle"]);
    assert_eq!((second.line, second.end_line), (5, Some(6)));
    assert_eq!(second.before, ["middle"]);
    assert_eq!(second.after, ["after"]);

    req.pattern = r"\b".into();
    req.mode = GrepMode::Count;
    assert_eq!(
        grep(&req, &launch, None).unwrap().0.counts.unwrap()[0].count,
        7
    );
    req.pattern = "^".into();
    req.mode = GrepMode::Content;
    assert_eq!(grep(&req, &launch, None).unwrap().0.matches.len(), 7);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn grep_bounds_staging_and_discards_late_binary_or_invalid_matches() {
    let dir = temp_dir("grep-bounded-stage");
    let pool = BytePool::new(256 * 1024);
    let launch = LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone());
    let mut data = "x\n".repeat(20_000).into_bytes();
    let mut req = GrepRequest::new("x");
    req.paths = vec!["text".into()];
    req.context = 2;
    req.max_matches = 1;
    fs::write(dir.join("text"), &data).unwrap();
    let (res, lease) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    assert_eq!(res.matches[0].after, ["x", "x"]);
    assert_eq!(res.bytes_read, data.len() as u64);
    assert_eq!(res.truncated_reason, Some("max_matches"));
    assert!(lease.bytes() < 4096);
    assert_eq!(pool.used(), lease.bytes());
    drop((res, lease));
    assert_eq!(pool.used(), 0);
    for tail in [0, 0xff] {
        *data.last_mut().unwrap() = tail;
        fs::write(dir.join("text"), &data).unwrap();
        let (res, lease) = grep(&req, &launch, None).unwrap();
        assert!(res.matches.is_empty());
        assert!(!res.truncated);
        assert_eq!(res.skipped_binary + res.skipped_encoding, 1);
        assert_eq!(res.files_scanned, 0);
        assert_eq!(res.bytes_read, data.len() as u64);
        assert_eq!(lease.bytes(), 0);
        assert_eq!(pool.used(), 0);
    }
    // Count the second hit for early exit even when the first fills the output.
    req.max_count = Some(2);
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    assert_eq!(res.matches[0].after, ["x", "x"]);
    assert_eq!(res.bytes_read, INITIAL_SNIFF_BYTES as u64);
    assert_eq!(res.files_scanned, 1);
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn grep_worker_scratch_charges_both_buffers_and_context_during_growth() {
    use super::grep_io::{SCRATCH_BASE_BYTES, WorkerScratch};
    let pool = BytePool::new(2 * 1024 * 1024);
    let mut scratch = WorkerScratch::acquire(&pool, encoding_rs::GBK, 2).unwrap();
    let ring = 2 * (size_of::<String>() + MAX_LINE_BYTES);
    assert_eq!(pool.used(), 2 * SCRATCH_BASE_BYTES + ring);
    scratch.reserve_raw(2 * SCRATCH_BASE_BYTES).unwrap();
    assert_eq!(pool.used(), 3 * SCRATCH_BASE_BYTES + ring);
    scratch.reserve_decode(4 * SCRATCH_BASE_BYTES).unwrap();
    assert_eq!(pool.used(), 6 * SCRATCH_BASE_BYTES + ring);
    scratch.reset_after_file();
    assert_eq!(pool.used(), 3 * SCRATCH_BASE_BYTES + ring);
    drop(scratch);
    assert_eq!(pool.used(), 0);
}

#[test]
fn grep_active_mode_includes_its_empty_collection() {
    let dir = temp_dir("grep-empty-modes");
    let launch = launch_in(&dir);
    let mut req = GrepRequest::new("x");
    for mode in [
        GrepMode::Count,
        GrepMode::FilesWithMatches,
        GrepMode::FilesWithoutMatch,
        GrepMode::Content,
    ] {
        req.mode = mode;
        let (res, _) = grep(&req, &launch, None).unwrap();
        let wire = serde_json::to_value(res).unwrap();
        let empty = serde_json::json!([]);
        assert_eq!(
            wire.get("counts"),
            (mode == GrepMode::Count).then_some(&empty)
        );
        assert_eq!(
            wire.get("files"),
            (matches!(
                mode,
                GrepMode::FilesWithMatches | GrepMode::FilesWithoutMatch
            ))
            .then_some(&empty)
        );
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn grep_word_retry_preserves_anchors_and_polls_dense_candidates() {
    use super::grep_io::{CompiledMatcher, MatchCursor};
    let mut req = GrepRequest::new("^foo");
    req.word = true;
    let re = CompiledMatcher::compile(&req, 1).unwrap();
    let mut cursor = MatchCursor::new(&re, "foobar foo\nfoo", &req, None);
    assert_eq!(cursor.find(0).unwrap(), Some((11, 14)));

    req.pattern = "x".into();
    req.fixed_strings = true;
    let re = CompiledMatcher::compile(&req, 1).unwrap();
    let text = "x".repeat(2 * READ_CHUNK_BYTES);
    let cancel = CancellationToken::new();
    let mut cursor = MatchCursor::new(&re, &text, &req, Some(&cancel));
    cancel.cancel();
    assert_eq!(cursor.find(0).unwrap_err().kind, FsErrorKind::Cancelled);
}

#[test]
fn grep_binary_fast_abort_and_midfile_nul_discard() {
    let dir = temp_dir("grep-bin");
    let launch = launch_in(&dir);

    let mut early_bin = vec![b'x'; 256 * 1024];
    early_bin[100] = 0;
    fs::write(dir.join("early.bin"), &early_bin).unwrap();

    let mut req = GrepRequest::new("x");
    req.paths = vec!["early.bin".into()];
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.skipped_binary, 1);
    assert_eq!(res.files_scanned, 0);
    assert_eq!(res.bytes_read, INITIAL_SNIFF_BYTES as u64);

    let mut late_bin = vec![b'a'; 24 * 1024];
    late_bin[1024..1030].copy_from_slice(b"NEEDLE");
    late_bin[20 * 1024] = 0;
    fs::write(dir.join("late.bin"), &late_bin).unwrap();

    let mut late_req = GrepRequest::new("NEEDLE");
    late_req.paths = vec!["late.bin".into()];
    let (late_res, _) = grep(&late_req, &launch, None).unwrap();
    assert_eq!(late_res.matches.len(), 0);
    assert_eq!(late_res.skipped_binary, 1);
    assert_eq!(late_res.files_scanned, 0);
    assert!(late_res.bytes_read > INITIAL_SNIFF_BYTES as u64);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn prefix_pruning_rules() {
    assert_eq!(
        extract_anchored_prefixes(&["a/b/*.rs".into()], true),
        Some(vec![vec!["a".into(), "b".into()]])
    );
    assert_eq!(
        extract_anchored_prefixes(&["././a/b/*.rs".into()], true),
        Some(vec![vec!["a".into(), "b".into()]])
    );
    assert_eq!(extract_anchored_prefixes(&["*.rs".into()], true), None);
    assert_eq!(
        extract_anchored_prefixes(&["a/../b/*.rs".into()], true),
        None
    );
    assert_eq!(extract_anchored_prefixes(&[r"a\b\*.rs".into()], true), None);
}

#[test]
fn grep_smart_case_word_modes_max_count_multiline_and_multi_root() {
    let dir = temp_dir("grep-rg-opts");
    let launch = launch_in(&dir);
    fs::create_dir_all(dir.join("d1")).unwrap();
    fs::create_dir_all(dir.join("d2")).unwrap();
    fs::write(dir.join("d1/code.rs"), "Foo\nfoo\nfoobar\nfoo()\n").unwrap();
    fs::write(dir.join("d2/other.txt"), "hello world\n").unwrap();

    // smart_case with uppercase group header stays case-insensitive.
    let mut sc = GrepRequest::new("(?P<Id>foo)");
    sc.paths = vec!["d1/code.rs".into()];
    sc.smart_case = true;
    let (sc_res, _) = grep(&sc, &launch, None).unwrap();
    assert_eq!(sc_res.matches.len(), 4);

    // smart_case with \Q...\E analysis treats uppercase inside quotes as literal.
    assert!(super::grep_io::regex_has_literal_uppercase(r"\QFoo\E"));
    assert!(super::grep_io::regex_has_literal_uppercase(r"\Q\D\E"));
    assert!(!super::grep_io::regex_has_literal_uppercase(r"\Dfoo"));
    assert!(!super::grep_io::regex_has_literal_uppercase(r"(?P<Id>\d+)"));

    // smart_case with literal uppercase is case-sensitive.
    let mut sc_lit = GrepRequest::new("Foo");
    sc_lit.paths = vec!["d1/code.rs".into()];
    sc_lit.smart_case = true;
    let (sc_lit_res, _) = grep(&sc_lit, &launch, None).unwrap();
    assert_eq!(sc_lit_res.matches.len(), 1);

    // smart_case with \D escape stays case-insensitive.
    fs::write(dir.join("case.txt"), "aFoo\n0foo\nfoo\n").unwrap();
    let mut sc_esc = GrepRequest::new(r"\Dfoo");
    sc_esc.paths = vec!["case.txt".into()];
    sc_esc.smart_case = true;
    let (sc_esc_res, _) = grep(&sc_esc, &launch, None).unwrap();
    assert_eq!(sc_esc_res.matches.len(), 1);
    assert_eq!(sc_esc_res.matches[0].text, "aFoo");

    // word matching with mid-line retry and fixed_strings.
    let mut word = GrepRequest::new("foo");
    word.paths = vec!["d1/code.rs".into()];
    word.word = true;
    let (word_res, _) = grep(&word, &launch, None).unwrap();
    assert_eq!(word_res.matches.len(), 2);

    // files_with_matches early-exits reading <= 8 KiB on a 1 MiB file matching line 1.
    let mut big_match = String::from("EARLY_HIT\n");
    big_match.push_str(&"z\n".repeat(512 * 1024));
    fs::write(dir.join("big_hit.txt"), &big_match).unwrap();
    let mut fwm = GrepRequest::new("EARLY_HIT");
    fwm.paths = vec!["big_hit.txt".into()];
    fwm.mode = GrepMode::FilesWithMatches;
    let (fwm_res, _) = grep(&fwm, &launch, None).unwrap();
    assert_eq!(fwm_res.files.unwrap().len(), 1);
    assert_eq!(fwm_res.files_scanned, 1);
    assert!(fwm_res.bytes_read <= INITIAL_SNIFF_BYTES as u64);

    // files_without_match
    let mut fwo = GrepRequest::new("EARLY_HIT");
    fwo.mode = GrepMode::FilesWithoutMatch;
    let (fwo_res, _) = grep(&fwo, &launch, None).unwrap();
    assert!(fwo_res.files.unwrap().iter().any(|p| p == "d1/code.rs"));

    // count + max_count
    let mut cnt = GrepRequest::new("foo");
    cnt.paths = vec!["d1/code.rs".into()];
    cnt.mode = GrepMode::Count;
    cnt.max_count = Some(2);
    let (cnt_res, _) = grep(&cnt, &launch, None).unwrap();
    assert_eq!(cnt_res.counts.unwrap()[0].count, 2);

    // multiline end_line omits trailing \n off-by-one.
    fs::write(dir.join("ml.txt"), "start\nend\nother\n").unwrap();
    let mut ml = GrepRequest::new("start\nend\n");
    ml.paths = vec!["ml.txt".into()];
    ml.multiline = true;
    let (ml_res, _) = grep(&ml, &launch, None).unwrap();
    assert_eq!(ml_res.matches.len(), 1);
    assert_eq!(ml_res.matches[0].line, 1);
    assert_eq!(ml_res.matches[0].end_line, Some(2));

    // multi-root paths
    let mut multi = GrepRequest::new("foo|hello");
    multi.paths = vec!["d1".into(), "d2".into()];
    let (multi_res, _) = grep(&multi, &launch, None).unwrap();
    assert_eq!(multi_res.files_matched, 2);
    assert!(multi_res.matches.iter().any(|m| m.path == "d1/code.rs"));
    assert!(multi_res.matches.iter().any(|m| m.path == "d2/other.txt"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn max_count_drains_pending_after_across_chunk_boundary() {
    let dir = temp_dir("grep-mc-after");
    let launch = launch_in(&dir);
    let mut text = String::new();
    let pad = "q".repeat(100);
    while text.len() < 8_160 {
        text.push_str(&pad);
        text.push('\n');
    }
    text.push_str("TARGET_MC\n");
    text.push_str("AFTER_LINE_1\n");
    text.push_str("AFTER_LINE_2\n");
    text.push_str("TARGET_MC_IGNORED\n");
    fs::write(dir.join("mc.txt"), &text).unwrap();

    let mut req = GrepRequest::new("TARGET_MC");
    req.paths = vec!["mc.txt".into()];
    req.context = 2;
    req.max_count = Some(1);
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    assert_eq!(res.matches[0].after, vec!["AFTER_LINE_1", "AFTER_LINE_2"]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn validation_and_cancellation() {
    let dir = temp_dir("cancel");
    let launch = launch_in(&dir);
    fs::write(dir.join("a.txt"), "hit\n").unwrap();

    let mut bad_inc = GrepRequest::new("hit");
    bad_inc.include = vec!["!*.rs".into()];
    assert_eq!(
        grep(&bad_inc, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );

    let bad_glob = GlobRequest {
        pattern: Some(vec!["!*.rs".into()]),
        ..Default::default()
    };
    assert_eq!(
        glob(&bad_glob, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );

    let mut bad_depth = GlobRequest::default();
    bad_depth.walk.max_depth = Some(0);
    assert_eq!(
        glob(&bad_depth, &launch, None).unwrap_err().kind,
        FsErrorKind::Validation
    );

    let cancel = CancellationToken::new();
    cancel.cancel();
    assert_eq!(
        glob(&GlobRequest::default(), &launch, Some(&cancel))
            .unwrap_err()
            .kind,
        FsErrorKind::Cancelled
    );
    assert_eq!(
        grep(&GrepRequest::new("hit"), &launch, Some(&cancel))
            .unwrap_err()
            .kind,
        FsErrorKind::Cancelled
    );

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn symlink_loop_fifo_and_observability_telemetry() {
    use std::os::unix::fs::symlink;
    let dir = temp_dir("unix");
    let launch = launch_in(&dir);
    fs::create_dir_all(dir.join("sub")).unwrap();
    fs::write(dir.join("sub/ok.txt"), "needle\n").unwrap();
    symlink(dir.join("sub"), dir.join("sub/loop")).unwrap();
    symlink(dir.join("does-not-exist"), dir.join("dangling")).unwrap();

    let fifo = dir.join("pipe");
    let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: c_path is a valid NUL-terminated path in our temp directory.
    assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);

    // Unfollowed walk counts skipped_symlinks and skipped_non_regular.
    let (u_glob, _) = glob(&GlobRequest::default(), &launch, None).unwrap();
    assert!(u_glob.skipped_symlinks >= 1);
    assert_eq!(u_glob.skipped_non_regular, 1);

    // Followed walk reports symlink loop and dangling symlink errors.
    let mut g_req = GlobRequest::default();
    g_req.walk.follow_symlinks = true;
    let (g_res, _) = glob(&g_req, &launch, None).unwrap();
    assert!(g_res.paths.iter().any(|p| p == "sub/ok.txt"));
    assert!(g_res.walk_errors >= 1);
    assert!(!g_res.errors.is_empty());

    let mut req = GrepRequest::new("needle");
    req.walk.follow_symlinks = true;
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    assert_eq!(res.matches[0].path, "sub/ok.txt");
    assert!(res.walk_errors >= 1);

    req.pattern = "absent".into();
    let (errors_only, lease) = grep(&req, &launch, None).unwrap();
    assert!(!errors_only.errors.is_empty());
    assert_eq!(
        lease.bytes(),
        errors_only.errors.capacity() * size_of::<String>()
            + errors_only
                .errors
                .iter()
                .map(String::capacity)
                .sum::<usize>()
    );
    drop((errors_only, lease));

    let single_fifo = GrepRequest {
        paths: vec!["pipe".into()],
        ..GrepRequest::new("needle")
    };
    assert_eq!(
        grep(&single_fifo, &launch, None).unwrap_err().kind,
        FsErrorKind::Io
    );

    let single_missing = GrepRequest {
        paths: vec!["missing.txt".into()],
        ..GrepRequest::new("needle")
    };
    assert_eq!(
        grep(&single_missing, &launch, None).unwrap_err().kind,
        FsErrorKind::NotFound
    );

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        let bad = OsStr::from_bytes(b"bad-\xff-name");
        fs::write(dir.join(bad), "x").unwrap();
        fs::create_dir(dir.join(OsStr::from_bytes(b"dir-\xff"))).unwrap();
        symlink(dir.join("sub"), dir.join(OsStr::from_bytes(b"link-\xff"))).unwrap();
        let pipe = dir.join(OsStr::from_bytes(b"pipe-\xff"));
        let c_pipe = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_pipe is a live, NUL-terminated path in this fixture.
        assert_eq!(unsafe { libc::mkfifo(c_pipe.as_ptr(), 0o600) }, 0);
        let (nu_res, _) = glob(&GlobRequest::default(), &launch, None).unwrap();
        let (nu_grep, _) = grep(&GrepRequest::new("needle"), &launch, None).unwrap();
        for (names, links, special) in [
            (
                nu_res.skipped_non_utf8,
                nu_res.skipped_symlinks,
                nu_res.skipped_non_regular,
            ),
            (
                nu_grep.skipped_non_utf8,
                nu_grep.skipped_symlinks,
                nu_grep.skipped_non_regular,
            ),
        ] {
            assert_eq!((names, links, special), (4, 3, 2));
        }
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_include_respects_gitignore_and_hidden() {
    let dir = temp_dir("grep-include-ignore");
    let launch = launch_in(&dir);
    fs::create_dir_all(dir.join(".git")).unwrap();
    fs::write(dir.join(".gitignore"), "ignored.rs\n").unwrap();
    fs::write(dir.join("ignored.rs"), "needle\n").unwrap();
    fs::write(dir.join(".hidden.rs"), "needle\n").unwrap();
    fs::write(dir.join("kept.rs"), "needle\n").unwrap();
    fs::write(dir.join("other.txt"), "needle\n").unwrap();

    let mut req = GrepRequest::new("needle");
    req.include = vec!["**/*.rs".into()];
    let (res, _) = grep(&req, &launch, None).unwrap();
    let paths: Vec<&str> = res.matches.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(paths, vec!["kept.rs"]);

    req.walk.types = vec!["rust".into()];
    let (res, _) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.matches.len(), 1);
    let (listed, _) = glob(
        &GlobRequest {
            pattern: Some(req.include.clone()),
            walk: req.walk.clone(),
            ..Default::default()
        },
        &launch,
        None,
    )
    .unwrap();
    assert_eq!(listed.paths, ["kept.rs"]);

    req.walk.gitignore = false;
    req.walk.hidden = true;
    let (res_all, _) = grep(&req, &launch, None).unwrap();
    let paths_all: Vec<&str> = res_all.matches.iter().map(|m| m.path.as_str()).collect();
    assert_eq!(paths_all, vec![".hidden.rs", "ignored.rs", "kept.rs"]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn word_with_fixed_strings() {
    let dir = temp_dir("grep-word-fixed");
    let launch = launch_in(&dir);
    fs::write(
        dir.join("w.txt"),
        "foo\nfoo_bar\nbarfoo\nfoo()\nfoo()x\nxfoo()\n",
    )
    .unwrap();

    let mut req = GrepRequest::new("foo");
    req.paths = vec!["w.txt".into()];
    req.fixed_strings = true;
    req.word = true;
    let (res, _) = grep(&req, &launch, None).unwrap();
    let lines: Vec<usize> = res.matches.iter().map(|m| m.line).collect();
    // Line 5 ("foo()x") also matches because '(' is not a word character.
    assert_eq!(lines, vec![1, 4, 5]);

    let mut req_bar = GrepRequest::new("foo_bar");
    req_bar.paths = vec!["w.txt".into()];
    req_bar.fixed_strings = true;
    req_bar.word = true;
    let (res_bar, _) = grep(&req_bar, &launch, None).unwrap();
    assert_eq!(res_bar.matches.len(), 1);
    assert_eq!(res_bar.matches[0].line, 2);

    let mut req_paren = GrepRequest::new("foo()");
    req_paren.paths = vec!["w.txt".into()];
    req_paren.fixed_strings = true;
    req_paren.word = true;
    let (res_paren, _) = grep(&req_paren, &launch, None).unwrap();
    assert_eq!(res_paren.matches.len(), 1);
    assert_eq!(res_paren.matches[0].line, 4);

    let _ = fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn prefix_pruning_runtime_walk_skips_sibling_and_preserves_non_pruned() {
    use std::os::unix::fs::symlink;
    let dir = temp_dir("prefix-walk");
    let launch = launch_in(&dir);
    fs::create_dir_all(dir.join("a/b")).unwrap();
    fs::create_dir_all(dir.join("other")).unwrap();
    fs::write(dir.join("a/b/hit.rs"), "needle\n").unwrap();
    symlink(dir.join("does-not-exist"), dir.join("other/dangling")).unwrap();

    // Anchored a/b/*.rs prunes sibling other/ before descent, so dangling symlink is never seen.
    let mut g_req = GlobRequest {
        pattern: Some(vec!["a/b/*.rs".into()]),
        ..Default::default()
    };
    g_req.walk.follow_symlinks = true;
    let (g_res, _) = glob(&g_req, &launch, None).unwrap();
    assert_eq!(g_res.paths, vec!["a/b/hit.rs"]);
    assert_eq!(g_res.walk_errors, 0);

    let mut gr_req = GrepRequest::new("needle");
    gr_req.include = vec!["a/b/*.rs".into()];
    gr_req.walk.follow_symlinks = true;
    let (gr_res, _) = grep(&gr_req, &launch, None).unwrap();
    assert_eq!(gr_res.matches.len(), 1);
    assert_eq!(gr_res.matches[0].path, "a/b/hit.rs");
    assert_eq!(gr_res.walk_errors, 0);

    // `a/../a/b/*.rs` disables pruning so sibling other/dangling is visited (walk_errors >= 1).
    let mut dotdot_req = GlobRequest {
        pattern: Some(vec!["a/../a/b/*.rs".into()]),
        ..Default::default()
    };
    dotdot_req.walk.follow_symlinks = true;
    let (dotdot_res, _) = glob(&dotdot_req, &launch, None).unwrap();
    assert!(dotdot_res.walk_errors >= 1);

    // `././a/b/*.rs` still strips leading `./` for prefix pruning (walk_errors == 0).
    let mut dot_slash_req = GlobRequest {
        pattern: Some(vec!["././a/b/*.rs".into()]),
        ..Default::default()
    };
    dot_slash_req.walk.follow_symlinks = true;
    let (dot_slash_res, _) = glob(&dot_slash_req, &launch, None).unwrap();
    assert_eq!(dot_slash_res.walk_errors, 0);
    assert_eq!(dot_slash_res.paths, ["a/b/hit.rs"]);
    gr_req.include = vec!["././a/b/*.rs".into()];
    assert_eq!(grep(&gr_req, &launch, None).unwrap().0.matches.len(), 1);

    // Unanchored `*.rs` disables pruning and still finds a/b/hit.rs.
    let unanchored_req = GlobRequest {
        pattern: Some(vec!["*.rs".into()]),
        ..Default::default()
    };
    let (unanchored_res, _) = glob(&unanchored_req, &launch, None).unwrap();
    assert_eq!(unanchored_res.paths, vec!["a/b/hit.rs"]);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn io_budget_condvar_waits_and_refunds_on_partial_commit_and_drop() {
    use super::grep_io::{IoBudget, IoGrant};
    use std::time::Duration;

    let budget = Arc::new(IoBudget::new());
    let IoGrant::Granted(res_a) = budget.reserve(MAX_SCAN_BYTES) else {
        panic!("expected full initial grant");
    };
    assert_eq!(res_a.granted, MAX_SCAN_BYTES);

    let b_ref = Arc::clone(&budget);
    let waiter = std::thread::spawn(move || match b_ref.reserve(1024) {
        IoGrant::Granted(r) => {
            let g = r.granted;
            // Drop without committing to verify Drop refunds reserved bytes cleanly.
            drop(r);
            g
        }
        IoGrant::Exhausted => panic!("spurious Exhausted while A had uncommitted bytes"),
    });

    std::thread::sleep(Duration::from_millis(20));
    // Partial commit: only 4,096 bytes were actually read, refunding the rest.
    res_a.commit(4_096);

    let granted_b = waiter.join().unwrap();
    assert_eq!(granted_b, 1024);
    assert_eq!(budget.actual_read(), 4_096);

    // Verify full remaining budget is still available after B dropped without committing.
    let IoGrant::Granted(res_c) = budget.reserve(MAX_SCAN_BYTES) else {
        panic!("expected remaining grant after drop refund");
    };
    assert_eq!(res_c.granted, MAX_SCAN_BYTES - 4_096);
    let granted_c = res_c.granted;
    res_c.commit(granted_c);
    assert_eq!(budget.actual_read(), MAX_SCAN_BYTES);
    assert!(matches!(budget.reserve(1), IoGrant::Exhausted));
}

#[test]
fn grep_multiline_gbk_decodes_in_place_under_tight_byte_pool() {
    let dir = temp_dir("grep-ml-gbk-pool");
    // Build a 256 KiB GBK file containing multi-byte chars and a cross-line match near the end.
    let mut gbk_bytes = Vec::with_capacity(260 * 1024);
    while gbk_bytes.len() < 256 * 1024 {
        gbk_bytes.extend_from_slice(&[0xD6, 0xD0, 0xCE, 0xC4, b' ', b'p', b'a', b'd', b'\n']);
    }
    gbk_bytes.extend_from_slice(&[0xD6, 0xD0, b'\n', 0xCE, 0xC4, b'_', b'H', b'I', b'T', b'\n']);
    fs::write(dir.join("big.gbk"), &gbk_bytes).unwrap();

    // The raw buffer fits the file plus an EOF probe. The decoded buffer grows to 512 KiB.
    // A 1.25 MiB pool fits both leased buffers plus match result lease cleanly with zero leaks.
    let pool = BytePool::new(1280 * 1024);
    let launch = LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone());
    let mut req = GrepRequest::new("中\n文_HIT");
    req.paths = vec!["big.gbk".into()];
    req.encoding = Some("gbk".into());
    req.multiline = true;
    let (res, lease) = grep(&req, &launch, None).unwrap();
    assert_eq!(res.skipped_encoding, 0);
    assert_eq!(res.matches.len(), 1);
    assert!(res.matches[0].end_line.is_some());
    drop(res);
    drop(lease);
    assert_eq!(pool.used(), 0);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn grep_shows_external_roots_as_absolute_without_collapsing_parent_traversal() {
    let dir = temp_dir("grep-external");
    let cwd = dir.join("workspace");
    fs::create_dir(&cwd).unwrap();
    fs::create_dir(dir.join("other")).unwrap();
    fs::write(cwd.join("local.txt"), "hit").unwrap();
    fs::write(dir.join("other/remote.txt"), "hit").unwrap();
    for root in ["../other", "../other/remote.txt"] {
        let mut req = GrepRequest::new("hit");
        req.paths = vec![".".into(), root.into()];
        let (res, _) = grep(&req, &launch_in(&cwd), None).unwrap();
        assert_eq!(res.matches.len(), 2);
        assert!(res.matches.iter().any(|m| m.path == "local.txt"));
        assert!(
            res.matches
                .iter()
                .any(|m| Path::new(&m.path).is_absolute() && m.path.ends_with("/other/remote.txt"))
        );
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn glob_reports_an_incomplete_walk_even_when_the_result_limit_also_applies() {
    let mut paths = vec!["b".into(), "a".into()];
    assert_eq!(
        super::glob::finish_paths(&mut paths, 1, true),
        Some("max_visited")
    );
    assert_eq!(paths, ["a"]);
}

#[test]
fn trim_shown_dir_preserves_roots_and_trims_non_root_dirs() {
    use super::walk::trim_shown_dir;
    assert_eq!(trim_shown_dir("/".into()), "/");
    assert_eq!(trim_shown_dir("C:/".into()), "C:/");
    assert_eq!(trim_shown_dir("C:/repo/".into()), "C:/repo");
    assert_eq!(
        trim_shown_dir("//?/Volume{1234}/".into()),
        "//?/Volume{1234}/"
    );
    assert_eq!(
        trim_shown_dir("//?/Volume{1234}/dir/".into()),
        "//?/Volume{1234}/dir"
    );
    assert_eq!(trim_shown_dir("//srv/share/".into()), "//srv/share");
}

#[test]
fn search_paths_with_a_literal_tilde_round_trip_without_home_expansion() {
    let dir = temp_dir("tilde");
    let nested = dir.join("~");
    fs::create_dir(&nested).unwrap();
    fs::write(nested.join("~"), "needle").unwrap();
    for (cwd, expected) in [(&dir, "./~/~"), (&nested, "./~")] {
        let launch = launch_in(cwd);
        let (listing, _listing_lease) = glob(&GlobRequest::default(), &launch, None).unwrap();
        assert_eq!(listing.paths, [expected]);
        let mut req = GrepRequest::new("needle");
        req.paths = listing.paths;
        let (hits, _hits_lease) = grep(&req, &launch, None).unwrap();
        assert_eq!(hits.matches[0].path, expected);
        let (text, _text_lease) =
            crate::files::fs_ops::read_text(&hits.matches[0].path, None, &launch, None).unwrap();
        assert_eq!(text, "needle");
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn glob_and_grep_emit_cwd_relative_paths_and_fallback_outside_cwd() {
    let dir = temp_dir("cwd-relative");
    let cwd = dir.join("workspace");
    let sub = cwd.join("sub");
    let ext = dir.join("external");
    fs::create_dir_all(&sub).unwrap();
    fs::create_dir_all(&ext).unwrap();
    fs::write(sub.join("a.rs"), "needle\n").unwrap();
    fs::write(ext.join("b.rs"), "needle\n").unwrap();
    let launch = launch_in(&cwd);

    let (sub_glob, _) = glob(
        &GlobRequest {
            pattern: Some(vec!["*.rs".into()]),
            path: Some("sub".into()),
            ..Default::default()
        },
        &launch,
        None,
    )
    .unwrap();
    assert_eq!(sub_glob.paths, vec!["sub/a.rs"]);
    assert!(!sub_glob.root.ends_with('/'));

    let (ext_glob, _) = glob(
        &GlobRequest {
            pattern: Some(vec!["*.rs".into()]),
            path: Some("../external".into()),
            ..Default::default()
        },
        &launch,
        None,
    )
    .unwrap();
    assert_eq!(ext_glob.paths.len(), 1);
    assert!(Path::new(&ext_glob.paths[0]).is_absolute());
    assert!(ext_glob.paths[0].ends_with("/external/b.rs"));
    assert!(!ext_glob.root.ends_with('/'));

    let mut sub_grep = GrepRequest::new("needle");
    sub_grep.paths = vec!["sub".into()];
    let (sub_grep_res, _) = grep(&sub_grep, &launch, None).unwrap();
    assert_eq!(sub_grep_res.matches.len(), 1);
    assert_eq!(sub_grep_res.matches[0].path, "sub/a.rs");

    let mut file_grep = GrepRequest::new("needle");
    file_grep.paths = vec!["sub/a.rs".into()];
    let (file_grep_res, _) = grep(&file_grep, &launch, None).unwrap();
    assert_eq!(file_grep_res.matches.len(), 1);
    assert_eq!(file_grep_res.matches[0].path, "sub/a.rs");

    let _ = fs::remove_dir_all(&dir);
}
