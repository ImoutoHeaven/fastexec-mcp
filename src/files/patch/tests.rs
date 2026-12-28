use super::super::path::{bounded_path_hint, is_windows_ads_path, is_windows_root_or_share_only};
use super::super::write::{EditSource, write_core};
use super::super::{EditInput, PatchRequest, WriteRequest, decode_edit_input};
use super::apply::{ApplyBudget, ApplyErrorKind, apply_update_blocks};
use super::fs::{TestHooks, execute_patch_for_test, supports_exclusive_rename};
use super::parse::{ParseErrorKind, PatchLine, PatchOp, parse_patch};
use super::plan::sanitize_cause;
use super::{DEFAULT_WORK_LIMIT, MAX_SECTIONS, PatchData, PatchError, PatchReceipt, patch_core};
use crate::env::{LaunchContext, PATCH};
use crate::files::FileError;
use crate::lease::{BytePool, Lease, Owner};
use serde_json::{Value, json};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

fn apply_test(
    original: &str,
    patch: &str,
    has_move: bool,
    work_limit: usize,
    apply_pool_limit: usize,
) -> Result<String, super::apply::ApplyError> {
    let parse_pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut parse_lease = Lease::empty(&parse_pool);
    let parsed =
        parse_patch(patch, &mut parse_lease, DEFAULT_WORK_LIMIT).expect("valid patch in test");
    let blocks = match &parsed.sections[0].op {
        PatchOp::Update { blocks, .. } => blocks,
        _ => panic!("expected update section"),
    };
    let apply_pool = BytePool::new(apply_pool_limit);
    let mut apply_lease = Lease::empty(&apply_pool);
    let mut work_used = 0usize;
    let mut budget = ApplyBudget {
        work_used: &mut work_used,
        work_limit,
        lease: &mut apply_lease,
        memory_limit: apply_pool_limit,
    };
    let res = apply_update_blocks(
        original.as_bytes(),
        encoding_rs::UTF_8,
        blocks,
        has_move,
        parsed.sections[0].line,
        "test.txt",
        &mut budget,
    );
    if res.is_err() {
        assert_eq!(apply_lease.bytes(), 0);
    }
    res.map(|bytes| String::from_utf8(bytes).expect("UTF-8 test result"))
}

#[test]
fn edit_input_decoder_accepts_exact_two_shapes_and_rejects_all_invalid() {
    let legacy = decode_edit_input(json!({
        "path": "a.txt",
        "edits": [{
            "oldText": "one",
            "newText": "two",
            "startLine": 1,
            "endLine": 5,
            "replaceAll": true
        }]
    }))
    .expect("valid legacy shape");
    assert!(matches!(legacy, EditInput::Targeted(_)));
    let legacy_json = serde_json::to_value(&legacy).unwrap();
    assert_eq!(legacy_json.get("patch"), None);
    assert_eq!(legacy_json["path"], "a.txt");

    let patch_text = "*** Begin Patch\n*** Delete File: a.txt\n*** End Patch";
    let patch = decode_edit_input(json!({ "patch": patch_text })).expect("valid patch shape");
    assert!(matches!(patch, EditInput::Patch(_)));
    let patch_json = serde_json::to_value(&patch).unwrap();
    assert_eq!(patch_json, json!({ "patch": patch_text }));
    assert_eq!(patch_json.get("path"), None);
    assert_eq!(patch_json.get("edits"), None);

    // Optional encoding (string or null) works on both Targeted and Patch shapes.
    let targeted_enc = decode_edit_input(json!({
        "path": "a.txt",
        "edits": [],
        "encoding": "gbk"
    }))
    .expect("targeted with encoding");
    assert!(matches!(
        targeted_enc,
        EditInput::Targeted(ref req) if req.encoding.as_deref() == Some("gbk")
    ));
    let targeted_null = decode_edit_input(json!({
        "path": "a.txt",
        "edits": [],
        "encoding": null
    }))
    .expect("targeted with null encoding");
    assert!(matches!(
        targeted_null,
        EditInput::Targeted(ref req) if req.encoding.is_none()
    ));
    let patch_enc = decode_edit_input(json!({
        "patch": patch_text,
        "encoding": "big5"
    }))
    .expect("patch with encoding");
    assert!(matches!(
        patch_enc,
        EditInput::Patch(ref req) if req.encoding.as_deref() == Some("big5")
    ));
    let patch_null = decode_edit_input(json!({
        "patch": patch_text,
        "encoding": null
    }))
    .expect("patch with null encoding");
    assert!(matches!(
        patch_null,
        EditInput::Patch(ref req) if req.encoding.is_none()
    ));

    // Nonempty whitespace-only patch passes argument decoding to reach the parser.
    for ws in [" ", "   ", "\n", "\t"] {
        let decoded = decode_edit_input(json!({ "patch": ws })).expect("whitespace patch allowed");
        assert!(matches!(decoded, EditInput::Patch(_)));
    }

    let rejected_values: &[Value] = &[
        json!({ "patch": "" }),
        json!({ "patch": null }),
        json!({ "patch": 123 }),
        json!({ "patch": true }),
        json!({ "path": "a.txt" }),
        json!({ "edits": [] }),
        json!({ "path": null, "edits": [] }),
        json!({ "path": "a.txt", "edits": null }),
        json!({ "patch": "x", "path": "a.txt" }),
        json!({ "patch": "x", "edits": [] }),
        json!({ "path": "a.txt", "edits": [], "patch": "x" }),
        json!({ "patch": "x", "path": "a.txt", "edits": [] }),
        json!({ "patch": null, "path": "a.txt", "edits": [] }),
        json!({ "path": "a.txt", "edits": [], "patch": null }),
        json!({ "mode": "patch", "patch": "x" }),
        json!({ "encoding": "gbk" }),
        json!({ "encoding": null }),
        json!({ "path": "a.txt", "edits": [], "encoding": 123 }),
        json!({ "patch": "x", "encoding": 123 }),
        json!({ "patch": "x", "extra": 1 }),
        json!({ "path": "a.txt", "edits": [], "extra": 1 }),
        json!({ "path": "a.txt", "edits": [{ "oldText": "x", "newText": "y", "extra": 1 }] }),
        json!({ "path": "a.txt", "edits": [{ "oldText": "x", "newText": "y", "replaceAll": "true" }] }),
        json!({ "path": "a.txt", "edits": [{ "oldText": "x", "newText": "y", "replaceAll": null }] }),
        json!({ "path": "a.txt", "edits": [{ "oldText": "x", "newText": "y", "startLine": "1" }] }),
        json!({}),
        json!(null),
        json!([]),
        json!("patch"),
        json!(42),
    ];
    for value in rejected_values {
        assert!(
            decode_edit_input(value.clone()).is_err(),
            "expected rejection for {value}"
        );
    }

    // Duplicate keys in JSON text are rejected both top-level and nested.
    for raw in [
        r#"{"patch":"a","patch":"b"}"#,
        r#"{"patch":"a","encoding":"gbk","encoding":"big5"}"#,
        r#"{"patch":"a","encoding":null,"encoding":"gbk"}"#,
        r#"{"path":"a","edits":[],"encoding":"gbk","encoding":"big5"}"#,
        r#"{"path":"a","edits":[],"encoding":null,"encoding":"gbk"}"#,
        r#"{"path":"a","path":"b","edits":[]}"#,
        r#"{"path":"a","edits":[],"edits":[]}"#,
        r#"{"path":"a","edits":[{"oldText":"x","oldText":"y","newText":"z"}]}"#,
    ] {
        assert!(
            serde_json::from_str::<EditInput>(raw).is_err(),
            "expected duplicate-key rejection for {raw}"
        );
    }

    let unknown_err = decode_edit_input(json!({ "patch": "x", "extra": 1 })).unwrap_err();
    assert!(unknown_err.contains("encoding"), "{unknown_err}");
}

#[test]
fn parser_accepts_spec_grammar_example_and_edge_constructs() {
    let pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut lease = Lease::empty(&pool);
    let example = "\
*** Begin Patch\r
*** Add File: docs/tip.txt\r
+Use the short name.\r
*** Update File: src/old.rs\r
*** Move to: src/new.rs\r
@@ fn value() {\r
-    1\r
+    2\r
 }\r
*** End of File\r
*** Delete File: docs/obsolete.txt\r
*** End Patch\r
";
    let parsed = parse_patch(example, &mut lease, DEFAULT_WORK_LIMIT).expect("grammar example");
    assert_eq!(parsed.sections.len(), 3);
    assert!(matches!(
        &parsed.sections[0].op,
        PatchOp::Add { path: "docs/tip.txt", lines } if lines == &["Use the short name."]
    ));
    assert!(matches!(
        &parsed.sections[1].op,
        PatchOp::Update { path: "src/old.rs", move_to: Some("src/new.rs"), blocks }
        if blocks.len() == 1 && blocks[0].is_eof && blocks[0].anchors[0].text == "fn value() {"
    ));
    assert!(matches!(
        &parsed.sections[2].op,
        PatchOp::Delete {
            path: "docs/obsolete.txt"
        }
    ));

    // Standalone move, omitted first @@, chained anchors, literal markers inside body, spaces in path.
    let tricky = concat!(
        "*** Begin Patch\n",
        "*** Update File:  dir/my file.txt \n",
        "*** Move to: dir/moved file.txt\n",
        "*** Update File: a.txt\n",
        " first\n",
        "-old\n",
        "+new\n",
        "@@ -1,2 +1,2 @@\n",
        "@@ inner anchor\n",
        "---\n",
        "+++\n",
        "-*** End Patch\n",
        "+*** Begin Patch\n",
        " \n",
        "*** Add File: empty_line.txt\n",
        "+\n",
        "+@@\n",
        "*** End Patch"
    );
    let parsed2 = parse_patch(tricky, &mut lease, DEFAULT_WORK_LIMIT).expect("tricky valid patch");
    assert_eq!(parsed2.sections.len(), 3);
    assert!(matches!(
        &parsed2.sections[0].op,
        PatchOp::Update { path: " dir/my file.txt ", move_to: Some("dir/moved file.txt"), blocks }
        if blocks.is_empty()
    ));
    match &parsed2.sections[1].op {
        PatchOp::Update { blocks, .. } => {
            assert_eq!(blocks.len(), 2);
            assert!(blocks[0].anchors.is_empty());
            assert_eq!(blocks[1].anchors.len(), 2);
            assert_eq!(blocks[1].anchors[0].text, "-1,2 +1,2 @@");
            assert_eq!(blocks[1].anchors[1].text, "inner anchor");
        }
        other => panic!("unexpected op: {other:?}"),
    }
    assert!(matches!(
        &parsed2.sections[2].op,
        PatchOp::Add { path: "empty_line.txt", lines } if lines == &["", "@@"]
    ));

    // One optional trailing newline after *** End Patch is valid.
    let trailing_lf = parse_patch(
        "*** Begin Patch\n*** Delete File: a\n*** End Patch\n",
        &mut lease,
        DEFAULT_WORK_LIMIT,
    )
    .expect("single trailing LF after End Patch");
    assert_eq!(trailing_lf.sections.len(), 1);
}

#[test]
fn parser_reports_the_known_body_section_and_only_a_bounded_path_hint() {
    let pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut lease = Lease::empty(&pool);
    let path = format!("src/{}.txt", "é".repeat(100));
    let hint = bounded_path_hint(&path);
    for (action, body, line) in [
        ("Add", "+private\0payload", 4),
        ("Add", " private", 4),
        ("Update", "@@\n-private\rpayload", 5),
        ("Update", "@@\n private", 4),
        ("Update", "@@\n ctx\nprivate\n-x\n+y", 6),
        ("Update", "@@\n ctx\n\tprivate\n-x\n+y", 6),
        ("Update", "@@\n ctx\n***private\0bar\n-x\n+y", 6),
        ("Update", "@@\n ctx\n***private\r-x\n+y", 6),
        ("Delete", "+private", 4),
        ("Delete", "+private\0payload", 4),
    ] {
        let patch = format!(
            "*** Begin Patch\n*** Delete File: earlier.txt\n*** {action} File: {path}\n{body}\n*** End Patch"
        );
        let err = parse_patch(&patch, &mut lease, DEFAULT_WORK_LIMIT).unwrap_err();
        assert_eq!(err.kind, ParseErrorKind::Validation);
        assert_eq!((err.section, err.line), (Some(2), Some(line)));
        assert!(err.message.contains(hint.as_ref()), "{}", err.message);
        assert!(!err.message.contains(&path));
        assert!(!err.message.contains("private"));
        assert_eq!(lease.bytes(), 0);
    }
}

#[test]
fn parser_rejects_malformed_grammar_paths_and_section_limit() {
    let pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut lease = Lease::empty(&pool);

    let invalid_patches: &[(&str, ParseErrorKind)] = &[
        ("   \n", ParseErrorKind::Validation),
        (
            "prose\n*** Begin Patch\n*** Delete File: a\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "```diff\n*** Begin Patch\n*** Delete File: a\n*** End Patch\n```",
            ParseErrorKind::Validation,
        ),
        ("*** Begin Patch\n*** End Patch", ParseErrorKind::Validation),
        (
            "*** Begin Patch\n*** Delete File: a\n*** End Patch\nextra",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: a",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\r*** Delete File: a\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: a\n*** End Patch\r",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Add File: a\n+hi\0there\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: a\n*** End Patch\n\0",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n--- a\n+++ b\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Move to: b\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: a\n+body\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Add File: a\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Add File: a\n bad\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Add File: a\n+ok\n*** End of File\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n@@\n-x\n+y\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n@@ anchor\n-x\n+y\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@ anchor\n@@\n-x\n+y\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@ anchor\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@ \n-x\n+y\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@foo\n-x\n+y\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n only context\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n only context\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: \n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File:    \n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: .\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: ..\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: /\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: ~\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: ~/\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: dir/\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: dir/.\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Delete File: dir/..\n*** End Patch",
            ParseErrorKind::Validation,
        ),
    ];

    for &(patch, expected_kind) in invalid_patches {
        let err = parse_patch(patch, &mut lease, DEFAULT_WORK_LIMIT)
            .expect_err(&format!("expected failure for:\n{patch}"));
        assert_eq!(err.kind, expected_kind, "patch:\n{patch}");
    }

    // Lexical NUL / bare-CR on boundary lines must not blame the preceding section.
    for (patch, expected_line) in [
        (
            "*** Begin Patch\n*** Add File: a.txt\n+hi\n*** End Patch\r",
            4,
        ),
        (
            "*** Begin Patch\n*** Delete File: a.txt\n*** Delete File: b\0.txt\n*** End Patch",
            3,
        ),
        (
            "*** Begin Patch\n*** Delete File: a.txt\n*** Delete File: b.txt\r*** End Patch",
            3,
        ),
        (
            "*** Begin Patch\n*** Delete File: a.txt\n*** Add File: b.txt\0\n+ok\n*** End Patch",
            3,
        ),
    ] {
        let err = parse_patch(patch, &mut lease, DEFAULT_WORK_LIMIT).expect_err(patch);
        assert_eq!(err.kind, ParseErrorKind::Validation, "{patch}");
        assert_eq!(err.section, None, "must not blame section 1: {patch}");
        assert!(!err.message.contains("a.txt"), "{}", err.message);
        assert_eq!(err.line, Some(expected_line), "{patch}");
    }

    // Oversized invalid path header under tiny BytePool returns a bounded diagnostic without OOM.
    let tiny_pool = BytePool::new(64);
    let mut tiny_lease = Lease::empty(&tiny_pool);
    let huge_patch = format!(
        "*** Begin Patch\n*** Delete File: {}/\n*** End Patch",
        "a".repeat(1 << 20)
    );
    let huge_err = parse_patch(&huge_patch, &mut tiny_lease, 64).expect_err("huge dir rejected");
    assert_eq!(huge_err.kind, ParseErrorKind::Validation);
    assert!(
        huge_err.message.len() <= 256,
        "len={}",
        huge_err.message.len()
    );
    assert!(huge_err.message.contains("..."));
    assert_eq!(tiny_lease.bytes(), 0);

    let utf8_src = "é".repeat(70);
    let utf8_hint = bounded_path_hint(&utf8_src);
    assert!(utf8_hint.len() <= 128 && utf8_hint.ends_with("..."));

    // Windows root/share-only slice check runs on Linux too.
    for root in [
        "/",
        "\\",
        "///",
        "\\\\\\",
        "C:",
        "C:/",
        "C:\\",
        "C:///",
        "\\\\?\\C:",
        "//?/C:",
        "\\\\?\\C:\\",
        "//?/C:/",
        "\\\\?\\😀",
        "/c",
        "/c/",
        "/C",
        "/C///",
        "\\\\server",
        "\\\\server\\",
        "\\\\server\\share",
        "\\\\server\\share\\",
        "//server/share",
        "//server/share/",
        "\\\\?\\UNC\\server\\share",
        "\\\\?\\UNC\\server\\share\\",
    ] {
        assert!(
            is_windows_root_or_share_only(root),
            "expected root/share rejection for {root}"
        );
    }
    for file_path in [
        "/c/a.txt",
        "/c/foo.txt",
        "C:/a.txt",
        "C:/foo.txt",
        "\\\\server\\share\\a.txt",
        "\\\\server\\share\\file.txt",
        "//server/share/file.txt",
        "\\\\?\\UNC\\server\\share\\file.txt",
        "//?/aaé/file.txt",
        "\\\\?\\a中\\file.txt",
        "//?/🚀/file.txt",
        "dir/file.txt",
    ] {
        assert!(
            !is_windows_root_or_share_only(file_path),
            "expected valid file path for {file_path}"
        );
    }

    // Windows ADS path check helper.
    for bad in [
        "foo.txt:stream",
        "foo.txt:stream:$DATA",
        "foo:bar",
        "/c/foo:bar",
        "dir/foo.txt:ads",
        "C:/dir/foo.txt:ads",
        "C:/dir/file.txt:ads",
        "C:\\dir:ads\\foo.txt",
        "C:foo.txt:stream",
        "\\\\?\\C:\\dir\\foo.txt:ads",
        "\\\\?/C:/dir/file.txt:ads",
        "\\\\?\\UNC\\s\\sh\\f:ads",
        ":ads",
    ] {
        assert!(is_windows_ads_path(bad), "expected ADS rejection for {bad}");
    }
    for ok in [
        "foo.txt",
        "dir/foo.txt",
        "C:/dir/foo.txt",
        "C:\\dir\\foo.txt",
        "C:foo.txt",
        "\\\\?\\C:\\dir\\foo.txt",
        "\\\\?/C:/dir/file.txt",
        "//?\\C:\\dir\\file.txt",
        "/c/dir/foo.txt",
    ] {
        assert!(!is_windows_ads_path(ok), "expected valid path for {ok}");
    }
    #[cfg(windows)]
    {
        let root_err = super::super::path::validate_patch_path_syntax("C:").unwrap_err();
        assert!(root_err.contains("root or share directory"), "{root_err}");
        let verbatim_root_err =
            super::super::path::validate_patch_path_syntax("\\\\?\\C:").unwrap_err();
        assert!(
            verbatim_root_err.contains("root or share directory"),
            "{verbatim_root_err}"
        );
        assert!(super::super::path::validate_patch_path_syntax("C:foo.txt").is_ok());
    }

    // 64 sections accepted (moves count once); 65th rejected with Limit.
    let mut s64 = String::from("*** Begin Patch\n");
    for i in 0..MAX_SECTIONS {
        if i == 0 {
            s64.push_str("*** Update File: f0.txt\n*** Move to: m0.txt\n");
        } else {
            s64.push_str(&format!("*** Delete File: f{i}.txt\n"));
        }
    }
    let mut s65 = s64.clone();
    s64.push_str("*** End Patch\n");
    s65.push_str("*** Delete File: f64.txt\n*** End Patch\n");
    assert_eq!(
        parse_patch(&s64, &mut lease, DEFAULT_WORK_LIMIT)
            .expect("64 sections")
            .sections
            .len(),
        64
    );
    lease.shrink_to(0);
    let err65 = parse_patch(&s65, &mut lease, DEFAULT_WORK_LIMIT).expect_err("65th rejected");
    assert_eq!(err65.kind, ParseErrorKind::Limit);
    assert_eq!(err65.section, Some(65));
    assert_eq!(err65.line, Some(67));
    assert_eq!(lease.bytes(), 0);

    // Tight pool overload during parse restores lease cleanly.
    let tight = BytePool::new(16);
    let mut tight_lease = Lease::empty(&tight);
    let overload = parse_patch(
        "*** Begin Patch\n*** Delete File: a.txt\n*** End Patch",
        &mut tight_lease,
        16,
    )
    .expect_err("tight pool overload");
    assert_eq!(overload.kind, ParseErrorKind::Overload);
    assert_eq!(tight_lease.bytes(), 0);

    // lease_push doubling (4 -> 8) hits overload on the 5th line and rolls back cleanly.
    let doubling_pool = BytePool::new(191);
    let mut doubling_lease = Lease::empty(&doubling_pool);
    let doubling_err = parse_patch(
        "*** Begin Patch\n*** Add File: a.txt\n+1\n+2\n+3\n+4\n+5\n*** End Patch",
        &mut doubling_lease,
        191,
    )
    .expect_err("4->8 doubling overload");
    assert_eq!(doubling_err.kind, ParseErrorKind::Overload);
    assert_eq!(doubling_err.section, Some(1));
    assert_eq!(doubling_err.line, Some(7));
    assert_eq!(doubling_lease.bytes(), 0);
}

#[test]
fn parser_accepts_bare_blank_context_and_per_block_eof() {
    let pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut lease = Lease::empty(&pool);
    let patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: implicit.txt\n",
        "\n",
        "-a\n",
        "\n",
        "\n",
        "+b\n",
        "\n",
        "*** Update File: explicit.txt\n",
        "@@\n",
        "\n",
        " top\n",
        "\n",
        "\n",
        "-old\n",
        "+new\n",
        "\n",
        " bot\n",
        "\n",
        "*** Update File: eof_first.txt\n",
        "@@\n",
        "-tail\n",
        "+TAIL\n",
        "*** End of File\n",
        "@@\n",
        "-head\n",
        "+HEAD\n",
        "*** End Patch"
    );
    let parsed = parse_patch(patch, &mut lease, DEFAULT_WORK_LIMIT).expect("valid patch");
    assert_eq!(parsed.sections.len(), 3);

    match &parsed.sections[0].op {
        PatchOp::Update { path, blocks, .. } => {
            assert_eq!(*path, "implicit.txt");
            assert_eq!(blocks.len(), 1);
            assert!(blocks[0].anchors.is_empty());
            assert!(!blocks[0].is_eof);
            assert_eq!(
                blocks[0].lines,
                vec![
                    PatchLine::Context(""),
                    PatchLine::Remove("a"),
                    PatchLine::Context(""),
                    PatchLine::Context(""),
                    PatchLine::Add("b"),
                    PatchLine::Context(""),
                ]
            );
        }
        other => panic!("unexpected op: {other:?}"),
    }

    match &parsed.sections[1].op {
        PatchOp::Update { path, blocks, .. } => {
            assert_eq!(*path, "explicit.txt");
            assert_eq!(blocks.len(), 1);
            assert!(!blocks[0].is_eof);
            assert_eq!(
                blocks[0].lines,
                vec![
                    PatchLine::Context(""),
                    PatchLine::Context("top"),
                    PatchLine::Context(""),
                    PatchLine::Context(""),
                    PatchLine::Remove("old"),
                    PatchLine::Add("new"),
                    PatchLine::Context(""),
                    PatchLine::Context("bot"),
                    PatchLine::Context(""),
                ]
            );
        }
        other => panic!("unexpected op: {other:?}"),
    }

    match &parsed.sections[2].op {
        PatchOp::Update { path, blocks, .. } => {
            assert_eq!(*path, "eof_first.txt");
            assert_eq!(blocks.len(), 2);
            assert!(blocks[0].is_eof);
            assert!(!blocks[1].is_eof);
            assert_eq!(
                blocks[0].lines,
                vec![PatchLine::Remove("tail"), PatchLine::Add("TAIL")]
            );
            assert_eq!(
                blocks[1].lines,
                vec![PatchLine::Remove("head"), PatchLine::Add("HEAD")]
            );
        }
        other => panic!("unexpected op: {other:?}"),
    }
}

#[test]
fn parser_reports_exact_line_diagnostics_in_update_blocks() {
    let pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut lease = Lease::empty(&pool);
    let move_err = "'*** Move to: ' is only allowed immediately after '*** Update File: '";
    let unexpected_err = "Unexpected line in update change block; lines must start with ' ', '-', or '+' (or be empty for blank context)";

    let cases = [
        (
            "*** Begin Patch\n*** Update File: a\n@@\n ctx\nsecret_plain\n-x\n+y\n*** End Patch",
            Some(1),
            Some(5),
            unexpected_err,
            Some("secret_plain"),
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n ctx\n\tsecret_tab\n-x\n+y\n*** End Patch",
            Some(1),
            Some(5),
            unexpected_err,
            Some("secret_tab"),
        ),
        (
            "*** Begin Patch\n*** Update File: a\n*** Move to: b\n*** Move to: c\n*** End Patch",
            Some(1),
            Some(4),
            move_err,
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n*** Move to: b\n-x\n+y\n*** End Patch",
            Some(1),
            Some(4),
            move_err,
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n ctx\n*** Move to: b\n-x\n+y\n*** End Patch",
            Some(1),
            Some(5),
            move_err,
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** Move to: b\n*** End Patch",
            Some(1),
            Some(6),
            move_err,
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** End of File\n*** Move to: b\n*** End Patch",
            Some(1),
            Some(7),
            move_err,
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n ctx\n@@foo\n-x\n+y\n*** End Patch",
            Some(1),
            Some(5),
            "Invalid '@@' marker; expected '@@' or '@@ <anchor>'",
            Some("@@foo"),
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n ctx\n@@ \n-x\n+y\n*** End Patch",
            Some(1),
            Some(5),
            "Named '@@ ' anchor must not be empty",
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n\n*** End Patch",
            Some(1),
            Some(3),
            "Update change block must contain at least one '+' or '-' line",
            None,
        ),
        (
            "*** Begin Patch\n*** Add File: a\n+ok\n\n*** End Patch",
            Some(1),
            Some(4),
            "Add file section lines must start with '+'",
            None,
        ),
        (
            "*** Begin Patch\n*** Delete File: a\n\n*** End Patch",
            Some(1),
            Some(3),
            "Delete file section must not contain body lines",
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n*** Move to: b\n\n*** End Patch",
            Some(1),
            Some(4),
            "Update change block must contain at least one '+' or '-' line",
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** End of File\n\n*** End Patch",
            Some(1),
            Some(7),
            "Expected '@@', a section header, or '*** End Patch'",
            None,
        ),
        (
            "*** Begin Patch\n*** Delete File: a\n*** End Patch\n\n",
            None,
            Some(4),
            "Unexpected content after '*** End Patch'",
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** End of File\n*** End of File\n*** End Patch",
            Some(1),
            Some(7),
            "Expected '@@', a section header, or '*** End Patch'",
            None,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n*** End of File\n*** End Patch",
            Some(1),
            Some(3),
            "Update change block must contain prefixed (' ', '-', '+') lines",
            None,
        ),
    ];

    for (patch, section, line, expected_msg, forbidden_echo) in cases {
        let err = parse_patch(patch, &mut lease, DEFAULT_WORK_LIMIT)
            .expect_err(&format!("expected failure for:\n{patch}"));
        assert_eq!(err.kind, ParseErrorKind::Validation, "patch:\n{patch}");
        assert_eq!((err.section, err.line), (section, line), "patch:\n{patch}");
        assert!(
            err.message.contains(expected_msg),
            "patch:\n{patch}\nactual: {}",
            err.message
        );
        if let Some(secret) = forbidden_echo {
            assert!(
                !err.message.contains(secret),
                "message echoed payload {secret:?}: {}",
                err.message
            );
        }
        assert_eq!(lease.bytes(), 0, "patch:\n{patch}");
    }
}

#[test]
fn apply_matches_spec_byte_table_and_preservation_rules() {
    // All 6 rows of Spec §3 byte reconstruction table.
    let cases = [
        (
            "a\r\nb",
            "*** Begin Patch\n*** Update File: t\n b\n+c\n*** End Patch",
            "a\r\nb\r\nc",
        ),
        (
            "a\nb",
            "*** Begin Patch\n*** Update File: t\n a\n-b\n*** End Patch",
            "a",
        ),
        (
            "a\r\nb\nc\n",
            "*** Begin Patch\n*** Update File: t\n b\n-c\n+d\n*** End Patch",
            "a\r\nb\nd\r\n",
        ),
        (
            "a\n",
            "*** Begin Patch\n*** Update File: t\n-a\n*** End Patch",
            "",
        ),
        (
            "a",
            "*** Begin Patch\n*** Update File: t\n-a\n+\n*** End Patch",
            "\n",
        ),
        (
            "x\ny\rz",
            "*** Begin Patch\n*** Update File: t\n y\n+\n z\n*** End Patch",
            "x\ny\r\r\nz",
        ),
    ];
    for (orig, patch, expected) in cases {
        let got = apply_test(orig, patch, false, DEFAULT_WORK_LIMIT, DEFAULT_WORK_LIMIT)
            .expect("table case");
        assert_eq!(got, expected, "orig={orig:?}");
    }

    // BOM preservation, including when all lines are removed.
    let bom_updated = apply_test(
        "\u{feff}a\nb\n",
        "*** Begin Patch\n*** Update File: t\n-b\n+c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(bom_updated, "\u{feff}a\nc\n");

    let bom_emptied = apply_test(
        "\u{feff}a\n",
        "*** Begin Patch\n*** Update File: t\n-a\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(bom_emptied, "\u{feff}");

    // Empty original file updated with unanchored append gets final LF.
    let from_empty = apply_test(
        "",
        "*** Begin Patch\n*** Update File: t\n+hello\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(from_empty, "hello\n");

    // Deleting last line when file ends with LF preserves previous LF; adding empty last line adds LF.
    let del_last_lf = apply_test(
        "a\nb\n",
        "*** Begin Patch\n*** Update File: t\n-b\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(del_last_lf, "a\n");

    let add_empty_last = apply_test(
        "a\nb",
        "*** Begin Patch\n*** Update File: t\n+ \n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(add_empty_last, "a\nb\n ");

    let add_blank_last = apply_test(
        "a\nb",
        "*** Begin Patch\n*** Update File: t\n+\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(add_blank_last, "a\nb\n\n");

    // NUL byte in target file returns Io.
    let nul_err = apply_test(
        "a\0b\n",
        "*** Begin Patch\n*** Update File: t\n-a\n+c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("NUL in target");
    assert_eq!(nul_err.kind, ApplyErrorKind::Io);

    // BOM-only file updated with append preserves BOM and adds LF.
    let bom_append = apply_test(
        "\u{feff}",
        "*** Begin Patch\n*** Update File: t\n+hello\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(bom_append, "\u{feff}hello\n");

    // Deletion-induced CR + copied empty LF collapses into CRLF without doubling.
    let cr_lf_collapse = apply_test(
        "x\ny\ra\n\nz",
        "*** Begin Patch\n*** Update File: t\n y\n-a\n \n z\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(cr_lf_collapse, "x\ny\r\r\nz");

    // Pure-CR file preserves CR endings.
    let pure_cr = apply_test(
        "a\rb\r",
        "*** Begin Patch\n*** Update File: t\n-b\n+c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(pure_cr, "a\rc\r");
}

#[test]
fn apply_enforces_uniqueness_overlaps_anchors_eof_order_and_limits() {
    // Overlapping repeated matches fail as ambiguous.
    let overlap = apply_test(
        "x\nx\nx\n",
        "*** Begin Patch\n*** Update File: t\n x\n-x\n+y\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("overlapping ambiguous");
    assert_eq!(overlap.kind, ApplyErrorKind::EditFailed);

    // KMP lps > 0 border fallback matches ["a","b","a","c"] inside ["a","b","a","b","a","c"].
    let kmp_border = apply_test(
        "a\nb\na\nb\na\nc\n",
        "*** Begin Patch\n*** Update File: t\n a\n b\n a\n-c\n+d\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(kmp_border, "a\nb\na\nb\na\nd\n");

    // Overlapping two-line pattern ["a","a"] in ["a","a","a"] is ambiguous.
    let overlap_two = apply_test(
        "a\na\na\n",
        "*** Begin Patch\n*** Update File: t\n a\n-a\n+b\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("overlapping 2-line match ambiguous");
    assert_eq!(overlap_two.kind, ApplyErrorKind::EditFailed);

    // Out-of-order blocks resolve via full-file fallback and apply cleanly.
    let out_of_order = apply_test(
        "first\nsecond\n",
        "*** Begin Patch\n*** Update File: t\n-second\n+SECOND\n@@\n-first\n+FIRST\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("out-of-order blocks succeed");
    assert_eq!(out_of_order, "FIRST\nSECOND\n");

    // Ambiguous anchor fails.
    let ambig_anchor = apply_test(
        "dup\na\ndup\nb\n",
        "*** Begin Patch\n*** Update File: t\n@@ dup\n-a\n+A\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("ambiguous anchor");
    assert_eq!(ambig_anchor.kind, ApplyErrorKind::EditFailed);

    // *** End of File disambiguates duplicate candidates.
    let eof_disambig = apply_test(
        "dup\nmid\ndup\n",
        "*** Begin Patch\n*** Update File: t\n@@\n-dup\n+tail\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(eof_disambig, "dup\nmid\ntail\n");

    // Chained anchors disambiguate, multiple insertions at same boundary preserve order,
    // and EOF block matches last line.
    let anchored = apply_test(
        "sec1\nitem\nsec2\nitem\ntail\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@ sec2\n",
            "+inserted1\n",
            "@@ item\n",
            "+inserted2\n",
            "@@\n",
            "-tail\n",
            "+done\n",
            "*** End of File\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(
        anchored,
        "sec1\nitem\nsec2\ninserted1\nitem\ninserted2\ndone\n"
    );

    // Chained anchors in one block narrow search in order; same-boundary insertions preserve order.
    let chained = apply_test(
        "a\nx\nb\nx\nc\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@ b\n",
            "@@ x\n",
            "+first\n",
            "+second\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(chained, "a\nx\nb\nx\nfirst\nsecond\nc\n");

    // Long lines sharing a large prefix match linearly without false matches.
    let prefix = "p".repeat(4096);
    let long_orig = format!("{prefix}A\n{prefix}B\n{prefix}C\n");
    let long_patch = format!(
        "*** Begin Patch\n*** Update File: t\n {prefix}A\n-{prefix}B\n+{prefix}B2\n {prefix}C\n*** End Patch"
    );
    let long_out = apply_test(
        &long_orig,
        &long_patch,
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(long_out, format!("{prefix}A\n{prefix}B2\n{prefix}C\n"));

    // Earlier insertion does not satisfy later match or anchor.
    let insert_then_match = apply_test(
        "a\nb\n",
        "*** Begin Patch\n*** Update File: t\n@@ a\n+target\n@@ target\n+x\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("earlier insertion must not satisfy later match");
    assert_eq!(insert_then_match.kind, ApplyErrorKind::EditFailed);

    // EOF addition-only fails when anchor is not at EOF; succeeds when anchor is at last line.
    let eof_not_end = apply_test(
        "a\nb\n",
        "*** Begin Patch\n*** Update File: t\n@@ a\n+x\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("EOF anchor not at EOF");
    assert_eq!(eof_not_end.kind, ApplyErrorKind::EditFailed);

    let eof_at_end = apply_test(
        "a\nb\n",
        "*** Begin Patch\n*** Update File: t\n@@ b\n+x\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(eof_at_end, "a\nb\nx\n");

    // No-change fails unless move is present.
    let no_change = apply_test(
        "a\n",
        "*** Begin Patch\n*** Update File: t\n-a\n+a\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("no change without move");
    assert_eq!(no_change.kind, ApplyErrorKind::EditFailed);

    let move_no_change = apply_test(
        "a\n",
        "*** Begin Patch\n*** Update File: t\n*** Move to: u\n-a\n+a\n*** End Patch",
        true,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap();
    assert_eq!(move_no_change, "a\n");

    // Exact work-counter boundary: "1234\n5678\n" is 10 bytes.
    // 1 anchor at line 1 ("1234") charges 10 bytes (cursor -> 1, remaining = 5 bytes).
    // 1 pattern ("5678") charges 5 bytes => total 15 bytes.
    let work_patch = "*** Begin Patch\n*** Update File: t\n@@ 1234\n-5678\n+9999\n*** End Patch";
    let ok_exact = apply_test("1234\n5678\n", work_patch, false, 15, DEFAULT_WORK_LIMIT).unwrap();
    assert_eq!(ok_exact, "1234\n9999\n");

    let over_by_one = apply_test("1234\n5678\n", work_patch, false, 14, DEFAULT_WORK_LIMIT)
        .expect_err("work limit 14 < 15");
    assert_eq!(over_by_one.kind, ApplyErrorKind::Limit);

    // Tight BytePool overload during apply restores lease to zero.
    let tight = apply_test(
        "alpha\nbeta\ngamma\n",
        "*** Begin Patch\n*** Update File: t\n-beta\n+BETA\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        120,
    )
    .expect_err("tight pool during apply");
    assert_eq!(tight.kind, ApplyErrorKind::Overload);

    // Shared Lease across parse_patch + apply_update_blocks preserves non-zero parse baseline.
    let shared_pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut shared_lease = Lease::empty(&shared_pool);
    let shared_patch = "*** Begin Patch\n*** Update File: t\n-beta\n+BETA\n*** End Patch";
    let parsed_shared =
        parse_patch(shared_patch, &mut shared_lease, DEFAULT_WORK_LIMIT).expect("shared parse");
    let parse_baseline = shared_lease.bytes();
    assert!(parse_baseline > 0);
    let shared_blocks = match &parsed_shared.sections[0].op {
        PatchOp::Update { blocks, .. } => blocks,
        _ => panic!("expected update"),
    };
    let mut work_used = 0usize;
    let mut shared_budget = ApplyBudget {
        work_used: &mut work_used,
        work_limit: DEFAULT_WORK_LIMIT,
        lease: &mut shared_lease,
        memory_limit: DEFAULT_WORK_LIMIT,
    };
    let shared_err = apply_update_blocks(
        b"alpha\nmissing\n",
        encoding_rs::UTF_8,
        shared_blocks,
        false,
        parsed_shared.sections[0].line,
        "test.txt",
        &mut shared_budget,
    )
    .expect_err("shared apply miss");
    assert_eq!(shared_err.kind, ApplyErrorKind::EditFailed);
    assert_eq!(shared_budget.lease.bytes(), parse_baseline);

    let shared_ok = apply_update_blocks(
        b"alpha\nbeta\ngamma\n",
        encoding_rs::UTF_8,
        shared_blocks,
        false,
        parsed_shared.sections[0].line,
        "test.txt",
        &mut shared_budget,
    )
    .expect("shared apply ok");
    assert_eq!(shared_ok, b"alpha\nBETA\ngamma\n");
    assert_eq!(
        shared_budget.lease.bytes(),
        parse_baseline + shared_ok.capacity()
    );
}

#[test]
fn apply_resolves_out_of_order_blocks_and_rejects_overlaps() {
    // Out-of-order anchored blocks resolve via full-file fallback.
    let anchored_ooo = apply_test(
        "sec1\na\nsec2\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@ sec2\n",
            "-b\n",
            "+B\n",
            "@@ sec1\n",
            "-a\n",
            "+A\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("out-of-order anchored blocks");
    assert_eq!(anchored_ooo, "sec1\nA\nsec2\nB\n");

    // Forward disambiguation stays preferred over earlier matches at the same tier (Exact and TrimEnd).
    let forward_exact = apply_test(
        "dup\nend\nmid\ndup\nend\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-mid\n",
            "+MID\n",
            "@@\n",
            " dup\n",
            "-end\n",
            "+END\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("forward Exact disambiguation");
    assert_eq!(forward_exact, "dup\nend\nMID\ndup\nEND\n");

    let forward_trim = apply_test(
        "dup \nend\nmid\ndup   \nend\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-mid\n",
            "+MID\n",
            "@@\n",
            " dup\n",
            "-end\n",
            "+END\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("forward TrimEnd disambiguation");
    assert_eq!(forward_trim, "dup \nend\nMID\ndup   \nEND\n");

    // Full-file fallback rejects duplicate candidates before cursor as ambiguous.
    let fallback_ambig = apply_test(
        "dup\na\ndup\nmid\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+MID\n@@\n-dup\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("fallback ambiguous body");
    assert_eq!(fallback_ambig.kind, ApplyErrorKind::EditFailed);
    assert!(
        fallback_ambig
            .message
            .contains("matched multiple locations"),
        "got: {}",
        fallback_ambig.message
    );

    let fallback_anchor_ambig = apply_test(
        "dup\na\ndup\nmid\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+MID\n@@ dup\n-a\n+A\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("fallback ambiguous anchor");
    assert_eq!(fallback_anchor_ambig.kind, ApplyErrorKind::EditFailed);
    assert!(
        fallback_anchor_ambig
            .message
            .contains("Anchor matched multiple lines"),
        "got: {}",
        fallback_anchor_ambig.message
    );

    // Cross-cursor match (spanning cursor-1..cursor+1) is caught by overlap detection and
    // charges only the bounded prefix scan: 8 (block 1) + 4 (forward) + 6 (prefix 0..3) = 18 bytes.
    let cross_cursor_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: t\n",
        " a\n",
        "-b\n",
        "+B\n",
        "@@\n",
        " b\n",
        "-c\n",
        "+C\n",
        "*** End Patch"
    );
    let cross_cursor = apply_test(
        "a\nb\nc\nd\n",
        cross_cursor_patch,
        false,
        18,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("cross-cursor overlap at exact 18-byte budget");
    assert_eq!(cross_cursor.kind, ApplyErrorKind::EditFailed);
    assert_eq!(cross_cursor.line, Some(6));
    assert!(cross_cursor.message.contains("Patch blocks overlap"));

    let cross_cursor_limit = apply_test(
        "a\nb\nc\nd\n",
        cross_cursor_patch,
        false,
        17,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("cross-cursor prefix scan exceeds 17-byte budget");
    assert_eq!(cross_cursor_limit.kind, ApplyErrorKind::Limit);

    // Overlap errors report prev_line.max(block.line) even when blocks sort in reverse order.
    let reverse_overlap = apply_test(
        "a\nb\nc\nd\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            " b\n",
            "-c\n",
            "+C\n",
            "@@\n",
            " a\n",
            "-b\n",
            "+B\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("reverse-order overlap");
    assert_eq!(reverse_overlap.kind, ApplyErrorKind::EditFailed);
    assert_eq!(reverse_overlap.line, Some(6));
    assert!(reverse_overlap.message.contains("Patch blocks overlap"));

    // Insert strictly inside Replace fails with overlap.
    let insert_inside = apply_test(
        "a\nb\nc\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-a\n",
            "-b\n",
            "-c\n",
            "+X\n",
            "@@ a\n",
            "+ins\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("insert strictly inside replace");
    assert_eq!(insert_inside.kind, ApplyErrorKind::EditFailed);
    assert_eq!(insert_inside.line, Some(7));
    assert!(insert_inside.message.contains("Patch blocks overlap"));

    // Anchored Insert whose anchor is the last consumed line of Replace fails with overlap.
    let anchored_at_replace_end = apply_test(
        "a\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-a\n",
            "-b\n",
            "+X\n",
            "@@ b\n",
            "+ins\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("anchored insert at replace end");
    assert_eq!(anchored_at_replace_end.kind, ApplyErrorKind::EditFailed);
    assert_eq!(anchored_at_replace_end.line, Some(6));
    assert!(
        anchored_at_replace_end
            .message
            .contains("Patch blocks overlap")
    );

    // 3-block sequence: [Replace [0, N), unanchored EOF Insert(N), anchored Insert(N) (anchor N-1)].
    // The intervening unanchored EOF Insert must not clear last_replace.
    let three_block_overlap = apply_test(
        "a\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-a\n",
            "-b\n",
            "+X\n",
            "@@\n",
            "+eof_append\n",
            "@@ b\n",
            "+anchored_on_b\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("three-block overlap across unanchored EOF insert");
    assert_eq!(three_block_overlap.kind, ApplyErrorKind::EditFailed);
    assert_eq!(three_block_overlap.line, Some(8));
    assert!(three_block_overlap.message.contains("Patch blocks overlap"));

    // Non-conflicting boundaries: Insert at Replace.start, Insert after Replace.end,
    // unanchored EOF append alongside EOF Replace, and same-boundary inserts in patch order.
    let at_start = apply_test(
        "a\nb\nc\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-b\n",
            "+B\n",
            "@@ a\n",
            "+before_b\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("insert at Replace.start");
    assert_eq!(at_start, "a\nbefore_b\nB\nc\n");

    let after_end = apply_test(
        "a\nb\nc\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-a\n",
            "+A\n",
            "@@ b\n",
            "+after_b\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("insert after Replace.end with external anchor");
    assert_eq!(after_end, "A\nb\nafter_b\nc\n");

    let eof_replace_and_append = apply_test(
        "a\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@\n",
            "+tail\n",
            "@@\n",
            "-a\n",
            "-b\n",
            "+A\n",
            "+B\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("unanchored EOF append alongside EOF Replace");
    assert_eq!(eof_replace_and_append, "A\nB\ntail\n");

    let same_boundary_order = apply_test(
        "a\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@ b\n",
            "+tail\n",
            "@@ a\n",
            "+first\n",
            "@@ a\n",
            "+second\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("same-boundary inserts preserve patch order");
    assert_eq!(same_boundary_order, "a\nfirst\nsecond\nb\ntail\n");
}

#[test]
fn apply_handles_eof_first_reordering_and_bare_blank_context() {
    // Bottom-then-top-import: block 1 disambiguates at EOF via *** End of File, then block 2
    // resolves an earlier top-of-file edit via full-file fallback.
    let eof_then_import = apply_test(
        "use std::io;\n\nfn a() {\n    done();\n}\n\nfn b() {\n    done();\n}\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@\n",
            "-    done();\n",
            "+    finish();\n",
            " }\n",
            "*** End of File\n",
            "@@\n",
            " use std::io;\n",
            "+use std::fs;\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("EOF block followed by earlier top-of-file block");
    assert_eq!(
        eof_then_import,
        "use std::io;\nuse std::fs;\n\nfn a() {\n    done();\n}\n\nfn b() {\n    finish();\n}\n"
    );

    // Bare empty lines match actual blank lines exactly.
    let exact_blank = apply_test(
        "a\n\nb\n\nc\n",
        "*** Begin Patch\n*** Update File: t\n a\n\n-b\n+B\n\n c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("exact bare blank context");
    assert_eq!(exact_blank, "a\n\nB\n\nc\n");

    // Bare empty lines preserve surrounding CRLF endings and trailing whitespace on context lines.
    let formatted_blank = apply_test(
        "head  \r\n\r\nold\r\n\r\n\r\ntail\r\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "@@\n",
            " head\n",
            "\n",
            "-old\n",
            "+new\n",
            "\n",
            "\n",
            " tail\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("bare blank context preserves CRLF and trailing spaces");
    assert_eq!(formatted_blank, "head  \r\n\r\nnew\r\n\r\n\r\ntail\r\n");

    // Bare empty lines participate in matching and fail when no blank line exists in the file.
    let missing_blank = apply_test(
        "a\nb\nc\n",
        "*** Begin Patch\n*** Update File: t\n a\n\n-b\n+B\n c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("bare blank context must not match non-blank file");
    assert_eq!(missing_blank.kind, ApplyErrorKind::EditFailed);
    assert!(missing_blank.message.contains("Patch context not found"));
}

#[test]
fn apply_tiered_fuzzy_matching_kmp_and_context_preservation() {
    // TrimEnd matches legacy trailing whitespace and preserves Markdown "  \n" context bytes.
    let trim_end = apply_test(
        "line1  \nold\t \nline3  \n",
        "*** Begin Patch\n*** Update File: t\n line1\n-old\n+new\n line3\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("TrimEnd match preserves context bytes");
    assert_eq!(trim_end, "line1  \nnew\nline3  \n");

    // TrimEndPunct matches curly quotes, dashes, and NBSP while preserving original context Unicode.
    let trim_end_punct = apply_test(
        "// don\u{2019}t \u{2013} or \u{2014} touch\nlet s = \u{201c}hi\u{201d};\n// a\u{00a0}b\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            " // don't - or - touch\n",
            "-let s = \"hi\";\n",
            "+let s = \"bye\";\n",
            " // a b\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("TrimEndPunct match preserves original Unicode context");
    assert_eq!(
        trim_end_punct,
        "// don\u{2019}t \u{2013} or \u{2014} touch\nlet s = \"bye\";\n// a\u{00a0}b\n"
    );

    // Exact match beats fuzzy match; ambiguous exact and ambiguous fuzzy both reject.
    let exact_wins = apply_test(
        "foo   \nx\nfoo\nx\n",
        "*** Begin Patch\n*** Update File: t\n foo\n-x\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("exact beats fuzzy");
    assert_eq!(exact_wins, "foo   \nx\nfoo\nX\n");

    let ambig_exact = apply_test(
        "foo\nfoo\nfoo   \n",
        "*** Begin Patch\n*** Update File: t\n-foo\n+bar\n*** End Patch",
        false,
        15,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("ambiguous exact does not fall through");
    assert_eq!(ambig_exact.kind, ApplyErrorKind::EditFailed);
    assert!(ambig_exact.message.contains("matched multiple locations"));

    let ambig_fuzzy = apply_test(
        "foo \nfoo\t\n",
        "*** Begin Patch\n*** Update File: t\n-foo\n+bar\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("ambiguous fuzzy rejects");
    assert_eq!(ambig_fuzzy.kind, ApplyErrorKind::EditFailed);
    assert!(ambig_fuzzy.message.contains("matched multiple locations"));

    // KMP must recompute LPS under TrimEnd so overlapping matches at 0 and 2 are both seen.
    let kmp_lps_recompute = apply_test(
        "a\nb\na\nb\na\n",
        "*** Begin Patch\n*** Update File: t\n a \n b\n-a\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("overlapping TrimEnd match must reject as ambiguous");
    assert_eq!(kmp_lps_recompute.kind, ApplyErrorKind::EditFailed);
    assert!(
        kmp_lps_recompute
            .message
            .contains("matched multiple locations")
    );

    // NFKC semantic equivalents do not falsely match.
    for (orig, pat) in [("x\u{00b2}\n", "x2"), ("\u{fb01}le\n", "file")] {
        let patch = format!("*** Begin Patch\n*** Update File: t\n-{pat}\n+y\n*** End Patch");
        let err = apply_test(orig, &patch, false, DEFAULT_WORK_LIMIT, DEFAULT_WORK_LIMIT)
            .expect_err("NFKC character must not match");
        assert_eq!(err.kind, ApplyErrorKind::EditFailed);
        assert!(err.message.contains("Patch context not found"));
    }

    // Anchors match indented declarations via Trim and TrimPunct, reject ambiguity, and prefer Exact.
    let indented_trim = apply_test(
        "impl Foo {\n    fn bar() {\n        old();\n    }\n}\n",
        "*** Begin Patch\n*** Update File: t\n@@ fn bar() {\n-        old();\n+        new();\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("indented Trim anchor");
    assert_eq!(
        indented_trim,
        "impl Foo {\n    fn bar() {\n        new();\n    }\n}\n"
    );

    let indented_trim_punct = apply_test(
        "    // don\u{2019}t\n    old();\n",
        "*** Begin Patch\n*** Update File: t\n@@ // don't\n-    old();\n+    new();\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("indented TrimPunct anchor");
    assert_eq!(indented_trim_punct, "    // don\u{2019}t\n    new();\n");

    let ambig_indented = apply_test(
        "    fn dup()\n    a\n\tfn dup()\n    b\n",
        "*** Begin Patch\n*** Update File: t\n@@ fn dup()\n-    a\n+    A\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("ambiguous indented anchor");
    assert_eq!(ambig_indented.kind, ApplyErrorKind::EditFailed);
    assert!(
        ambig_indented
            .message
            .contains("Anchor matched multiple lines")
    );

    let exact_anchor_wins = apply_test(
        "    fn item()\n    wrong\nfn item()\n    right\n",
        "*** Begin Patch\n*** Update File: t\n@@ fn item()\n-    right\n+    DONE\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("Exact anchor beats Trim anchor");
    assert_eq!(
        exact_anchor_wins,
        "    fn item()\n    wrong\nfn item()\n    DONE\n"
    );
}

#[test]
fn apply_tier_priority_prevents_forward_fuzzy_preempting_earlier_tighter_match() {
    // Earlier Exact body beats forward TrimEndPunct (curly quotes) and forward TrimEnd (trailing space).
    let exact_beats_fwd_punct = apply_test(
        "\"hi\"\nmid\n\u{201c}hi\u{201d}\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@\n-\"hi\"\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("earlier Exact body beats forward TrimEndPunct");
    assert_eq!(exact_beats_fwd_punct, "X\nM\n\u{201c}hi\u{201d}\n");

    let exact_beats_fwd_trim_end = apply_test(
        "\"hi\"\nmid\n\"hi\"   \n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@\n-\"hi\"\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("earlier Exact body beats forward TrimEnd");
    assert_eq!(exact_beats_fwd_trim_end, "X\nM\n\"hi\"   \n");

    // Earlier TrimEnd body beats forward TrimEndPunct.
    let trim_end_beats_fwd_punct = apply_test(
        "\"hi\" \nmid\n\u{201c}hi\u{201d}\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@\n-\"hi\"\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("earlier TrimEnd body beats forward TrimEndPunct");
    assert_eq!(trim_end_beats_fwd_punct, "X\nM\n\u{201c}hi\u{201d}\n");

    // Ambiguous earlier Exact rejects instead of falling through to a forward fuzzy match.
    let earlier_exact_ambig = apply_test(
        "\"hi\"\n\"hi\"\nmid\n\u{201c}hi\u{201d}\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@\n-\"hi\"\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("ambiguous earlier Exact must not fall through to forward fuzzy");
    assert_eq!(earlier_exact_ambig.kind, ApplyErrorKind::EditFailed);
    assert!(
        earlier_exact_ambig
            .message
            .contains("matched multiple locations")
    );

    // Earlier Exact anchor beats forward indented Trim anchor for anchored insertion.
    let exact_anchor_insert = apply_test(
        "fn item()\nmid\n    fn item()\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@ fn item()\n+    added\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("earlier Exact anchor beats forward Trim anchor for insert");
    assert_eq!(
        exact_anchor_insert,
        "fn item()\n    added\nM\n    fn item()\n"
    );

    // When both functions share the body line, selecting the earlier Exact anchor detects ambiguity
    // across the full suffix instead of silently editing only the forward Trim-anchored copy.
    let exact_anchor_shared_body = apply_test(
        "fn item()\n    x\nmid\n    fn item()\n    x\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+M\n@@ fn item()\n-    x\n+    X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("earlier Exact anchor exposes duplicate body instead of silently editing Trim copy");
    assert_eq!(exact_anchor_shared_body.kind, ApplyErrorKind::EditFailed);
    assert!(
        exact_anchor_shared_body
            .message
            .contains("matched multiple locations")
    );
}

#[test]
fn apply_diagnostic_probe_tier_anchor_interactions_and_budget_guard() {
    // Forward-disambiguated exact anchor (with earlier duplicate before cursor) + body indentation
    // mismatch returns body NotFound with indentation hint, not AnchorAmbiguous.
    let fwd_exact_indent = apply_test(
        "fn dup()\n    a\nmid\nfn dup()\n    target\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-mid\n",
            "+MID\n",
            "@@ fn dup()\n",
            "-target\n",
            "+TARGET\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("forward exact anchor + body indent mismatch");
    assert_eq!(fwd_exact_indent.kind, ApplyErrorKind::EditFailed);
    assert_eq!(fwd_exact_indent.line, Some(5));
    assert_eq!(
        fwd_exact_indent.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 5, file line 5 has 4 spaces, patch has no indent)."
    );

    // Earlier Exact anchor wins immediately over a forward indented Trim anchor.
    let exact_prefix_over_fwd_trim_anchor = apply_test(
        "fn item()\nreal\nmid\n    fn item()\nother\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-mid\n",
            "+MID\n",
            "@@ fn item()\n",
            "-real\n",
            "+REAL\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("earlier Exact anchor beats forward Trim anchor");
    assert_eq!(
        exact_prefix_over_fwd_trim_anchor,
        "fn item()\nREAL\nMID\n    fn item()\nother\n"
    );

    // Forward Trim anchor + body indent mismatch charges each anchor tier once across the file
    // and emits the indentation hint without a second-phase anchor/body rescan.
    // Exact budget: 34 (block 1) + 3*34 + 25 (anchor: 3 misses + Trim forward hit) + 3*11 (body) + 11 (probe) = 205.
    let trim_anchor_indent_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: t\n",
        "-mid\n",
        "+MID\n",
        "@@ fn item()\n",
        "-target\n",
        "+TARGET\n",
        "*** End Patch"
    );
    let trim_anchor_exact_budget = apply_test(
        "head\nmid\n    fn item()\n    target\n",
        trim_anchor_indent_patch,
        false,
        205,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("tier-major anchor resolves once and emits indentation hint at exact budget");
    assert_eq!(trim_anchor_exact_budget.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        trim_anchor_exact_budget.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 4, file line 4 has 4 spaces, patch has no indent)."
    );

    // Forward Trim anchor disambiguates over an earlier duplicate Trim anchor and emits the body indent hint.
    let fwd_trim_anchor_indent = apply_test(
        "    fn item()\nother\nmid\n    fn item()\n    target\n",
        trim_anchor_indent_patch,
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("forward Trim anchor disambiguation preserves body indent hint");
    assert_eq!(fwd_trim_anchor_indent.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        fwd_trim_anchor_indent.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 5, file line 5 has 4 spaces, patch has no indent)."
    );

    // Forward Trim anchors[0] disambiguates over an earlier duplicate Trim anchor; subsequent anchors[1]
    // never search backward even when the text exists before anchors[0].
    let fwd_trim_second_anchor_miss = apply_test(
        "    sec\nmissing\nmid\n    sec\nb\n",
        concat!(
            "*** Begin Patch\n",
            "*** Update File: t\n",
            "-mid\n",
            "+MID\n",
            "@@ sec\n",
            "@@ missing\n",
            "-b\n",
            "+B\n",
            "*** End Patch"
        ),
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("forward Trim anchors[0] reports AnchorNotFound on missing anchors[1]");
    assert_eq!(fwd_trim_second_anchor_miss.kind, ApplyErrorKind::EditFailed);
    assert_eq!(fwd_trim_second_anchor_miss.line, Some(6));
    assert_eq!(
        fwd_trim_second_anchor_miss.message,
        "Anchor not found in test.txt."
    );

    // Non-EOF and EOF body indentation mismatches do not apply and emit the indentation hint
    // (including combined indentation + typographic punctuation).
    let indent_punct = apply_test(
        "    // don\u{2019}t\n",
        "*** Begin Patch\n*** Update File: t\n-// don't\n+x\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("non-EOF indentation + punctuation mismatch");
    assert_eq!(indent_punct.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        indent_punct.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 1, file line 1 has 4 spaces, patch has no indent)."
    );

    let eof_indent = apply_test(
        "a\n    tail\n",
        "*** Begin Patch\n*** Update File: t\n@@\n-tail\n+TAIL\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("EOF indentation mismatch");
    assert_eq!(eof_indent.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        eof_indent.message,
        "Patch context did not match at end of file in test.txt (matched when ignoring leading indentation; check indentation: line 2, file line 2 has 4 spaces, patch has no indent)."
    );

    // EOF impossible ranges (lines.len() < old_lines.len() and start < probe_cursor) return plain
    // "Patch context not found before end of file" with no panic and no indentation hint.
    let eof_too_short = apply_test(
        "    a\n",
        "*** Begin Patch\n*** Update File: t\n@@\n a\n-b\n+c\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("EOF shorter than pattern");
    assert_eq!(eof_too_short.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        eof_too_short.message,
        "Patch context not found before end of file in test.txt."
    );

    let eof_start_before_cursor = apply_test(
        "a\n    b\n    c\n",
        "*** Begin Patch\n*** Update File: t\n@@ b\n b\n-c\n+C\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("EOF suffix starts before anchor cursor");
    assert_eq!(eof_start_before_cursor.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        eof_start_before_cursor.message,
        "Patch context not found before end of file in test.txt."
    );

    // Probe budget guard: remaining work_limit < scan_bytes returns plain NotFound, never Limit.
    // "    target\n" is 11 bytes: 3 body tiers charge 33 bytes; probe needs 11 more (44 total).
    let probe_patch = "*** Begin Patch\n*** Update File: t\n-target\n+TARGET\n*** End Patch";
    let guarded = apply_test("    target\n", probe_patch, false, 43, DEFAULT_WORK_LIMIT)
        .expect_err("probe skips when remaining work budget is short");
    assert_eq!(guarded.kind, ApplyErrorKind::EditFailed);
    assert_eq!(guarded.message, "Patch context not found in test.txt.");

    let unguarded = apply_test("    target\n", probe_patch, false, 44, DEFAULT_WORK_LIMIT)
        .expect_err("probe runs when remaining work budget matches scan_bytes");
    assert_eq!(unguarded.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        unguarded.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 1, file line 1 has 4 spaces, patch has no indent)."
    );

    // Exact prefix scan runs with Raw old_lines before TrimEnd, uniquely selecting line 1 ("foo  ")
    // instead of touching line 0 ("foo") or failing Ambiguous.
    let exact_prefix_raw = apply_test(
        "foo\nfoo  \nmid\nother\n",
        "*** Begin Patch\n*** Update File: t\n-mid\n+MID\n@@\n-foo  \n+FOO\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("Exact prefix scan keeps Raw old_lines before TrimEnd");
    assert_eq!(exact_prefix_raw, "foo\nFOO\nMID\nother\n");

    // Indentation probe trims cached TrimEnd old_lines to Trim in place when the patch line
    // carries both leading and trailing whitespace.
    let probe_in_place_trim = apply_test(
        "  target  \n",
        "*** Begin Patch\n*** Update File: t\n-    target   \n+TARGET\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("probe trims leading whitespace on cached TrimEnd old_lines");
    assert_eq!(probe_in_place_trim.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        probe_in_place_trim.message,
        "Patch context not found in test.txt (matched when ignoring leading indentation; check indentation: line 1, file line 1 has 2 spaces, patch has 4 spaces)."
    );
}

#[tokio::test]
async fn patch_core_cancellation_validation_and_receipt_serialization() {
    let launch_on = Arc::new(LaunchContext::new(
        PathBuf::from("/tmp"),
        vec![(PATCH.into(), "on".into())],
    ));
    let cancel = CancellationToken::new();
    cancel.cancel();

    let cancelled = patch_core(
        PatchRequest {
            patch: "*** Begin Patch\n*** Delete File: a.txt\n*** End Patch".into(),
            encoding: None,
        },
        Arc::clone(&launch_on),
        None,
        Some(cancel),
        Owner::default(),
    )
    .await;
    let err = cancelled.run(|o| o.result).expect_err("cancelled");
    assert!(matches!(err.error, FileError::Cancelled(_)));
    assert_eq!(err.code(), "CANCELLED");
    assert_eq!(err.receipt.applied, 0);
    assert!(!err.receipt.source_updated);

    // Disabled policy (unset, off, invalid) rejects defensively with VALIDATION and empty receipt.
    for env in [
        vec![],
        vec![(PATCH.into(), "off".into())],
        vec![(PATCH.into(), "true".into())],
    ] {
        let disabled_launch = Arc::new(LaunchContext::new(PathBuf::from("/tmp"), env));
        let rejected = patch_core(
            PatchRequest {
                patch: "   \n".into(),
                encoding: None,
            },
            disabled_launch,
            None,
            None,
            Owner::default(),
        )
        .await;
        let err = rejected
            .run(|o| o.result)
            .expect_err("disabled must reject");
        assert!(matches!(err.error, FileError::Validation(_)));
        assert_eq!(err.code(), "VALIDATION");
        assert_eq!(
            err.receipt,
            PatchReceipt {
                applied: 0,
                section: None,
                line: None,
                source_updated: false,
            }
        );
    }

    // Enabled context proceeds to parse/validation.
    let invalid = patch_core(
        PatchRequest {
            patch: "   \n".into(),
            encoding: None,
        },
        Arc::clone(&launch_on),
        None,
        None,
        Owner::default(),
    )
    .await;
    let err = invalid
        .run(|o| o.result)
        .expect_err("whitespace-only fails grammar");
    assert!(matches!(err.error, FileError::Validation(_)));
    assert_eq!(err.code(), "VALIDATION");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.line, Some(1));
    assert!(!err.receipt.source_updated);

    let missing = patch_core(
        PatchRequest {
            patch: "*** Begin Patch\n*** Delete File: a.txt\n*** End Patch".into(),
            encoding: None,
        },
        launch_on,
        None,
        None,
        Owner::default(),
    )
    .await;
    let err = missing
        .run(|o| o.result)
        .expect_err("missing target returns NotFound");
    assert!(matches!(err.error, FileError::NotFound(_)));
    assert_eq!(err.code(), "NOT_FOUND");
    assert_eq!(
        err.receipt,
        PatchReceipt {
            applied: 0,
            section: Some(1),
            line: Some(2),
            source_updated: false,
        }
    );

    let receipt_json = serde_json::to_value(&PatchReceipt {
        applied: 1,
        section: Some(2),
        line: None,
        source_updated: true,
    })
    .unwrap();
    assert_eq!(
        receipt_json,
        json!({
            "applied": 1,
            "section": 2,
            "sourceUpdated": true
        })
    );

    let edit_failed = PatchError::edit_failed(
        "no match",
        PatchReceipt {
            applied: 0,
            section: Some(1),
            line: Some(3),
            source_updated: false,
        },
    );
    assert_eq!(edit_failed.code(), "EDIT_FAILED");
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("fastexec-patch-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("a patch scratch directory");
        Self(path)
    }

    fn file(&self, name: &str, content: &[u8]) -> PathBuf {
        let path = self.0.join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("a parent directory");
        }
        std::fs::write(&path, content).expect("a file");
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn patch_launch(cwd: &Path, home: Option<&Path>) -> Arc<LaunchContext> {
    let mut env = vec![(PATCH.into(), "on".into())];
    if let Some(home) = home {
        env.push(("HOME".into(), home.as_os_str().to_owned()));
        env.push(("USERPROFILE".into(), home.as_os_str().to_owned()));
    }
    Arc::new(
        LaunchContext::new(cwd.to_path_buf(), env).with_memory(BytePool::new(DEFAULT_WORK_LIMIT)),
    )
}

fn patch_launch_with_pool(cwd: &Path, pool_limit: usize) -> Arc<LaunchContext> {
    Arc::new(
        LaunchContext::new(cwd.to_path_buf(), vec![(PATCH.into(), "on".into())])
            .with_memory(BytePool::new(pool_limit)),
    )
}

fn run_fs_patch(
    patch: &str,
    launch: &LaunchContext,
    work_limit: usize,
    hooks: Option<&TestHooks>,
) -> Result<PatchData, PatchError> {
    let pool = launch.memory();
    let owned = execute_patch_for_test(patch, None, launch, None, work_limit, hooks);
    let result = owned.run(|o| o.result);
    assert_eq!(pool.used(), 0, "pool leases must return on drop");
    result
}

fn make_file_symlink(target: &Path, link: &Path) -> bool {
    #[cfg(unix)]
    let result = std::os::unix::fs::symlink(target, link);
    #[cfg(windows)]
    let result = std::os::windows::fs::symlink_file(target, link);
    match result {
        Ok(()) => true,
        Err(error) => {
            #[cfg(windows)]
            if error.raw_os_error() == Some(1314) && std::env::var_os("CI").is_none() {
                return false;
            }
            panic!("cannot create file symlink {}: {error}", link.display());
        }
    }
}

fn make_dir_symlink(target: &Path, link: &Path) -> bool {
    #[cfg(unix)]
    let result = std::os::unix::fs::symlink(target, link);
    #[cfg(windows)]
    let result = std::os::windows::fs::symlink_dir(target, link);
    match result {
        Ok(()) => true,
        Err(error) => {
            #[cfg(windows)]
            if error.raw_os_error() == Some(1314) && std::env::var_os("CI").is_none() {
                return false;
            }
            panic!("cannot create dir symlink {}: {error}", link.display());
        }
    }
}

#[tokio::test]
async fn patch_executes_spec_grammar_example_single_ops_and_repeated_paths() {
    let scratch = Scratch::new("patch-ops");
    let launch = patch_launch(&scratch.0, Some(&scratch.0));

    // Spec §3 grammar example: Add + Update+Move + Delete in one patch.
    scratch.file("src/old.rs", b"fn value() {\n    1\n}\n");
    scratch.file("docs/obsolete.txt", b"bye\n");
    let grammar_example = concat!(
        "*** Begin Patch\n",
        "*** Add File: docs/tip.txt\n",
        "+Use the short name.\n",
        "*** Update File: src/old.rs\n",
        "*** Move to: src/new.rs\n",
        "@@ fn value() {\n",
        "-    1\n",
        "+    2\n",
        " }\n",
        "*** End of File\n",
        "*** Delete File: docs/obsolete.txt\n",
        "*** End Patch\n"
    );
    let can_move = supports_exclusive_rename(&scratch.0);
    let res = patch_core(
        PatchRequest {
            patch: grammar_example.into(),
            encoding: None,
        },
        Arc::clone(&launch),
        None,
        None,
        Owner::default(),
    )
    .await
    .run(|o| o.result);
    if can_move {
        let ok = res.expect("grammar example");
        assert_eq!(
            ok,
            PatchData {
                applied: 3,
                added: 1,
                updated: 0,
                deleted: 1,
                moved: 1,
            }
        );
        assert_eq!(
            std::fs::read(scratch.0.join("docs/tip.txt")).unwrap(),
            b"Use the short name.\n"
        );
        assert!(!scratch.0.join("src/old.rs").exists());
        assert_eq!(
            std::fs::read(scratch.0.join("src/new.rs")).unwrap(),
            b"fn value() {\n    2\n}\n"
        );
        assert!(!scratch.0.join("docs/obsolete.txt").exists());
    } else {
        let err = res.expect_err("legacy Linux refuses exclusive move");
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.applied, 1);
        assert_eq!(err.receipt.section, Some(2));
        assert_eq!(err.receipt.line, Some(4));
        assert!(err.receipt.source_updated);
        assert_eq!(
            std::fs::read(scratch.0.join("docs/tip.txt")).unwrap(),
            b"Use the short name.\n"
        );
        assert_eq!(
            std::fs::read(scratch.0.join("src/old.rs")).unwrap(),
            b"fn value() {\n    2\n}\n"
        );
        assert!(!scratch.0.join("src/new.rs").exists());
        assert!(scratch.0.join("docs/obsolete.txt").exists());
    }

    // Standalone move-only (no change blocks), standalone update, and repeated path chain:
    // Add -> Update -> Update+Move -> Delete on the same logical flow.
    scratch.file("move_only.txt", b"stay same\n");
    let chain = concat!(
        "*** Begin Patch\n",
        "*** Update File: move_only.txt\n",
        "*** Move to: moved_only.txt\n",
        "*** Add File: chain.txt\n",
        "+one\n",
        "+two\n",
        "*** Update File: chain.txt\n",
        "@@\n",
        "-two\n",
        "+TWO\n",
        "*** Update File: chain.txt\n",
        "*** Move to: nested/chain2.txt\n",
        "@@\n",
        "-one\n",
        "+ONE\n",
        "*** Update File: nested/chain2.txt\n",
        "@@\n",
        " ONE\n",
        "+middle\n",
        " TWO\n",
        "*** Delete File: nested/chain2.txt\n",
        "*** End Patch"
    );
    let chain_res = run_fs_patch(chain, &launch, DEFAULT_WORK_LIMIT, None);
    if can_move {
        let chain_ok = chain_res.expect("chain");
        assert_eq!(
            chain_ok,
            PatchData {
                applied: 6,
                added: 1,
                updated: 2,
                deleted: 1,
                moved: 2,
            }
        );
        assert!(!scratch.0.join("move_only.txt").exists());
        assert_eq!(
            std::fs::read(scratch.0.join("moved_only.txt")).unwrap(),
            b"stay same\n"
        );
        assert!(!scratch.0.join("chain.txt").exists());
        assert!(!scratch.0.join("nested/chain2.txt").exists());
    } else {
        let err = chain_res.expect_err("move-only refused on legacy Linux");
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.applied, 0);
        assert_eq!(err.receipt.section, Some(1));
        assert!(!err.receipt.source_updated);
        assert_eq!(
            std::fs::read(scratch.0.join("move_only.txt")).unwrap(),
            b"stay same\n"
        );
        assert!(!scratch.0.join("moved_only.txt").exists());
        assert!(!scratch.0.join("chain.txt").exists());

        // Add -> Update -> Delete repeated path chain without moves still succeeds.
        let non_move_chain = concat!(
            "*** Begin Patch\n",
            "*** Add File: chain.txt\n",
            "+one\n",
            "+two\n",
            "*** Update File: chain.txt\n",
            "@@\n",
            "-two\n",
            "+TWO\n",
            "*** Update File: chain.txt\n",
            "@@\n",
            " one\n",
            "+middle\n",
            " TWO\n",
            "*** Delete File: chain.txt\n",
            "*** End Patch"
        );
        let ok = run_fs_patch(non_move_chain, &launch, DEFAULT_WORK_LIMIT, None)
            .expect("non-move chain");
        assert_eq!(
            ok,
            PatchData {
                applied: 4,
                added: 1,
                updated: 2,
                deleted: 1,
                moved: 0,
            }
        );
        assert!(!scratch.0.join("chain.txt").exists());
    }
}

#[test]
fn patch_fs_preserves_spec_byte_table_and_handles_early_vs_late_failures() {
    let scratch = Scratch::new("patch-bytes");
    let launch = patch_launch(&scratch.0, None);

    // Spec §3 byte table + BOM + empty file + deleting last/all + adding empty last line + markers.
    scratch.file("t1.txt", b"\xef\xbb\xbfa\r\nb");
    scratch.file("t2.txt", b"a\nb");
    scratch.file("t3.txt", b"a\r\nb\nc\n");
    scratch.file("t4.txt", b"a\n");
    scratch.file("t5.txt", b"a");
    scratch.file("t6.txt", b"x\ny\rz");
    scratch.file("empty.txt", b"");
    scratch.file("markers.txt", b"*** End Patch\n@@\n");

    let byte_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: t1.txt\n",
        "@@\n",
        " b\n",
        "+c\n",
        "*** Update File: t2.txt\n",
        "@@\n",
        " a\n",
        "-b\n",
        "*** Update File: t3.txt\n",
        "@@\n",
        "-c\n",
        "+d\n",
        "*** Update File: t4.txt\n",
        "@@\n",
        "-a\n",
        "*** Update File: t5.txt\n",
        "@@\n",
        "-a\n",
        "+\n",
        "*** Update File: t6.txt\n",
        "@@\n",
        " y\n",
        "+\n",
        "*** Update File: empty.txt\n",
        "@@\n",
        "+first\n",
        "+\n",
        "*** Update File: markers.txt\n",
        "@@\n",
        "-*** End Patch\n",
        "+--- a\n",
        " @@\n",
        "+*** Begin Patch\n",
        "*** End Patch"
    );
    let data = run_fs_patch(byte_patch, &launch, DEFAULT_WORK_LIMIT, None).expect("byte table");
    assert_eq!(data.applied, 8);
    assert_eq!(
        std::fs::read(scratch.0.join("t1.txt")).unwrap(),
        b"\xef\xbb\xbfa\r\nb\r\nc"
    );
    assert_eq!(std::fs::read(scratch.0.join("t2.txt")).unwrap(), b"a");
    assert_eq!(
        std::fs::read(scratch.0.join("t3.txt")).unwrap(),
        b"a\r\nb\nd\r\n"
    );
    assert_eq!(std::fs::read(scratch.0.join("t4.txt")).unwrap(), b"");
    assert_eq!(std::fs::read(scratch.0.join("t5.txt")).unwrap(), b"\n");
    assert_eq!(
        std::fs::read(scratch.0.join("t6.txt")).unwrap(),
        b"x\ny\r\r\nz"
    );
    assert_eq!(
        std::fs::read(scratch.0.join("empty.txt")).unwrap(),
        b"first\n\n"
    );
    assert_eq!(
        std::fs::read(scratch.0.join("markers.txt")).unwrap(),
        b"--- a\n@@\n*** Begin Patch\n"
    );

    // Invalid late syntax leaves ZERO mutations.
    let late_bad = concat!(
        "*** Begin Patch\n",
        "*** Add File: should_not_exist.txt\n",
        "+hello\n",
        "*** Update File: t1.txt\n",
        "@@\n",
        "*** End Patch"
    );
    let err = run_fs_patch(late_bad, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.code(), "VALIDATION");
    assert_eq!(err.receipt.applied, 0);
    assert!(!scratch.0.join("should_not_exist.txt").exists());

    // Upfront resolve failure in section 2 (HOME unset) leaves ZERO mutations.
    let bad_resolve = concat!(
        "*** Begin Patch\n",
        "*** Add File: also_absent.txt\n",
        "+hello\n",
        "*** Delete File: ~/missing_home.txt\n",
        "*** End Patch"
    );
    let err = run_fs_patch(bad_resolve, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.code(), "VALIDATION");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.section, Some(2));
    assert_eq!(err.receipt.line, Some(4));
    assert!(!err.receipt.source_updated);
    assert!(!scratch.0.join("also_absent.txt").exists());

    // Move destination resolve failure reports the `*** Move to:` line (line 3), not header line 2.
    let bad_move_resolve = concat!(
        "*** Begin Patch\n",
        "*** Update File: a.txt\n",
        "*** Move to: ~/dst.txt\n",
        "*** End Patch"
    );
    let move_res_err =
        run_fs_patch(bad_move_resolve, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(move_res_err.code(), "VALIDATION");
    assert_eq!(move_res_err.receipt.section, Some(1));
    assert_eq!(move_res_err.receipt.line, Some(3));

    // Earlier insertion cannot satisfy later match; Phase-1 failure on section 2 leaves zero mutations.
    scratch.file("existing.txt", b"alpha\nbeta\n");
    let partial = concat!(
        "*** Begin Patch\n",
        "*** Add File: committed_first.txt\n",
        "+ok\n",
        "*** Update File: existing.txt\n",
        "@@ alpha\n",
        "+inserted\n",
        "@@ inserted\n",
        "+after\n",
        "*** Add File: untouched_suffix.txt\n",
        "+nope\n",
        "*** End Patch"
    );
    let err = run_fs_patch(partial, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.code(), "EDIT_FAILED");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.section, Some(2));
    assert!(!err.receipt.source_updated);
    assert!(!err.message().contains("nothing was changed"));
    assert!(!err.message().contains("original file was not replaced"));
    assert!(!scratch.0.join("committed_first.txt").exists());
    assert_eq!(
        std::fs::read(scratch.0.join("existing.txt")).unwrap(),
        b"alpha\nbeta\n"
    );
    assert!(!scratch.0.join("untouched_suffix.txt").exists());
}

#[test]
fn patch_rejects_nul_and_invalid_utf8_for_update_delete_and_move() {
    let scratch = Scratch::new("patch-nul-utf8");
    let launch = patch_launch(&scratch.0, None);

    for (name, bytes) in [
        ("bad_utf8.txt", b"\xff\xfehello\n".as_slice()),
        ("has_nul.txt", b"hello\0world\n".as_slice()),
    ] {
        scratch.file(name, bytes);

        let upd =
            format!("*** Begin Patch\n*** Update File: {name}\n@@\n-hello\n+hi\n*** End Patch");
        let err = run_fs_patch(&upd, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(scratch.0.join(name)).unwrap(), bytes);

        let del = format!("*** Begin Patch\n*** Delete File: {name}\n*** End Patch");
        let err = run_fs_patch(&del, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(scratch.0.join(name)).unwrap(), bytes);

        let mov = format!(
            "*** Begin Patch\n*** Update File: {name}\n*** Move to: moved_{name}\n*** End Patch"
        );
        let err = run_fs_patch(&mov, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert!(!err.receipt.source_updated);
        assert_eq!(std::fs::read(scratch.0.join(name)).unwrap(), bytes);
        assert!(!scratch.0.join(format!("moved_{name}")).exists());
    }
}

#[test]
fn patch_refuses_symlinks_dangling_links_hard_links_and_special_files() {
    let scratch = Scratch::new("patch-links");
    let launch = patch_launch(&scratch.0, None);

    // 1. Live and dangling final symlinks refused for Add, Update, Delete, Move src/dest.
    let target = scratch.file("real.txt", b"one\n");
    let live_link = scratch.0.join("live_link.txt");
    if !make_file_symlink(&target, &live_link) {
        return;
    }
    let dangling_target = scratch.0.join("missing_dir/nested.txt");
    let dangling_link = scratch.0.join("dangling_link.txt");
    assert!(make_file_symlink(&dangling_target, &dangling_link));

    for link_name in ["live_link.txt", "dangling_link.txt"] {
        let add = format!("*** Begin Patch\n*** Add File: {link_name}\n+new\n*** End Patch");
        assert_eq!(
            run_fs_patch(&add, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
        let upd =
            format!("*** Begin Patch\n*** Update File: {link_name}\n@@\n-one\n+two\n*** End Patch");
        assert_eq!(
            run_fs_patch(&upd, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
        let del = format!("*** Begin Patch\n*** Delete File: {link_name}\n*** End Patch");
        assert_eq!(
            run_fs_patch(&del, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
        let mov_src = format!(
            "*** Begin Patch\n*** Update File: {link_name}\n*** Move to: dst.txt\n*** End Patch"
        );
        assert_eq!(
            run_fs_patch(&mov_src, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
        let mov_dst = format!(
            "*** Begin Patch\n*** Update File: real.txt\n*** Move to: {link_name}\n*** End Patch"
        );
        assert_eq!(
            run_fs_patch(&mov_dst, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
    }
    assert!(!scratch.0.join("missing_dir").exists());
    assert_eq!(std::fs::read(&target).unwrap(), b"one\n");
    assert!(
        std::fs::symlink_metadata(&live_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(
        std::fs::symlink_metadata(&dangling_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );

    // 2. Ancestor directory symlink IS honored for Add, Update, Move, Delete.
    let real_dir = scratch.0.join("real_dir");
    std::fs::create_dir(&real_dir).unwrap();
    let dir_link = scratch.0.join("dir_link");
    assert!(make_dir_symlink(&real_dir, &dir_link));
    let anc_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: dir_link/sub/item.txt\n",
        "+hello\n",
        "*** Update File: dir_link/sub/item.txt\n",
        "@@\n",
        "-hello\n",
        "+world\n",
        "*** Update File: dir_link/sub/item.txt\n",
        "*** Move to: dir_link/sub/item2.txt\n",
        "*** Delete File: dir_link/sub/item2.txt\n",
        "*** End Patch"
    );
    let anc_res = run_fs_patch(anc_patch, &launch, DEFAULT_WORK_LIMIT, None);
    if supports_exclusive_rename(&scratch.0) {
        assert_eq!(anc_res.unwrap().applied, 4);
    } else {
        let err = anc_res.expect_err("move refused on legacy Linux");
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.applied, 2);
        assert_eq!(err.receipt.section, Some(3));
        assert!(!err.receipt.source_updated);
        assert_eq!(
            std::fs::read(scratch.0.join("dir_link/sub/item.txt")).unwrap(),
            b"world\n"
        );
        assert!(!scratch.0.join("dir_link/sub/item2.txt").exists());
        assert_eq!(
            run_fs_patch(
                "*** Begin Patch\n*** Delete File: dir_link/sub/item.txt\n*** End Patch",
                &launch,
                DEFAULT_WORK_LIMIT,
                None,
            )
            .unwrap()
            .applied,
            1
        );
    }

    // 3. Hard links (nlink > 1) refused for Update, Delete, Move.
    let hl1 = scratch.file("hl1.txt", b"shared\n");
    let hl2 = scratch.0.join("hl2.txt");
    std::fs::hard_link(&hl1, &hl2).unwrap();
    for patch in [
        "*** Begin Patch\n*** Update File: hl1.txt\n@@\n-shared\n+new\n*** End Patch",
        "*** Begin Patch\n*** Delete File: hl1.txt\n*** End Patch",
        "*** Begin Patch\n*** Update File: hl1.txt\n*** Move to: hl3.txt\n*** End Patch",
    ] {
        assert_eq!(
            run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, None)
                .unwrap_err()
                .code(),
            "IO"
        );
    }
    assert_eq!(std::fs::read(&hl1).unwrap(), b"shared\n");
    assert_eq!(std::fs::read(&hl2).unwrap(), b"shared\n");

    // 4. Hook swaps a final symlink in BEFORE first open -> refused without redirecting.
    let swap_victim = scratch.file("victim.txt", b"must stay\n");
    let swap_path = scratch.file("swap_open.txt", b"orig\n");
    let victim_clone = swap_victim.clone();
    let hook_before_open = TestHooks {
        before_open: Some(Box::new(move |_sec, path| {
            std::fs::remove_file(path).unwrap();
            assert!(make_file_symlink(&victim_clone, path));
        })),
        ..Default::default()
    };
    for patch in [
        "*** Begin Patch\n*** Update File: swap_open.txt\n@@\n-orig\n+pwn\n*** End Patch",
        "*** Begin Patch\n*** Delete File: swap_open.txt\n*** End Patch",
        "*** Begin Patch\n*** Update File: swap_open.txt\n*** Move to: out.txt\n*** End Patch",
    ] {
        let _ = std::fs::remove_file(&swap_path);
        std::fs::write(&swap_path, b"orig\n").unwrap();
        assert_eq!(
            run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, Some(&hook_before_open))
                .unwrap_err()
                .code(),
            "IO"
        );
        assert_eq!(std::fs::read(&swap_victim).unwrap(), b"must stay\n");
    }

    // 5. Hook swaps a final symlink in BEFORE final recheck/commit -> refused without redirecting.
    let victim2 = scratch.file("victim2.txt", b"intact\n");
    for (idx, (label, patch, precreate)) in [
        (
            "add",
            "*** Begin Patch\n*** Add File: race_commit.txt\n+bad\n*** End Patch",
            false,
        ),
        (
            "update",
            "*** Begin Patch\n*** Update File: race_commit.txt\n@@\n-orig\n+bad\n*** End Patch",
            true,
        ),
        (
            "delete",
            "*** Begin Patch\n*** Delete File: race_commit.txt\n*** End Patch",
            true,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let target_path = scratch.0.join("race_commit.txt");
        let _ = std::fs::remove_file(&target_path);
        if precreate {
            std::fs::write(&target_path, b"orig\n").unwrap();
        }
        let victim2_clone = victim2.clone();
        let hook = TestHooks {
            before_commit: Some(Box::new(move |_sec, path| {
                if precreate {
                    std::fs::rename(path, path.with_file_name(format!("retired-race-{idx}.txt")))
                        .unwrap();
                }
                assert!(make_file_symlink(&victim2_clone, path));
            })),
            ..Default::default()
        };
        let err = run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, Some(&hook))
            .expect_err(&format!("expected race refusal for {label}"));
        assert_eq!(err.code(), "IO", "{label}: {err}");
        assert_eq!(std::fs::read(&victim2).unwrap(), b"intact\n");
        assert!(
            std::fs::symlink_metadata(&target_path)
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    // 6. Unix FIFO refused without blocking.
    #[cfg(unix)]
    {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;
        use std::os::unix::fs::FileTypeExt;
        let fifo = scratch.0.join("pipe.fifo");
        let c_fifo = CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: `c_fifo` is NUL-terminated and inside our scratch directory.
        assert_eq!(unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) }, 0);
        for patch in [
            "*** Begin Patch\n*** Add File: pipe.fifo\n+x\n*** End Patch",
            "*** Begin Patch\n*** Update File: pipe.fifo\n@@\n-x\n+y\n*** End Patch",
            "*** Begin Patch\n*** Delete File: pipe.fifo\n*** End Patch",
            "*** Begin Patch\n*** Update File: pipe.fifo\n*** Move to: fifo2\n*** End Patch",
        ] {
            assert_eq!(
                run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, None)
                    .unwrap_err()
                    .code(),
                "IO"
            );
        }
        assert!(
            std::fs::symlink_metadata(&fifo)
                .unwrap()
                .file_type()
                .is_fifo()
        );
    }
}

#[test]
fn patch_rejects_stale_identity_stale_content_and_denied_permissions() {
    let scratch = Scratch::new("patch-stale");
    let launch = patch_launch(&scratch.0, None);

    // Stale inode with identical content before commit (Update and Delete).
    for (label, patch) in [
        (
            "update",
            "*** Begin Patch\n*** Update File: stale_ino.txt\n@@\n-same\n+new\n*** End Patch",
        ),
        (
            "delete",
            "*** Begin Patch\n*** Delete File: stale_ino.txt\n*** End Patch",
        ),
    ] {
        let p = scratch.file("stale_ino.txt", b"same\n");
        let retired = scratch.0.join("retired.txt");
        let _ = std::fs::remove_file(&retired);
        let hook = TestHooks {
            before_commit: Some(Box::new(move |_sec, path| {
                std::fs::rename(path, path.with_file_name("retired.txt")).unwrap();
                std::fs::write(path, b"same\n").unwrap();
            })),
            ..Default::default()
        };
        let err = run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, Some(&hook))
            .expect_err(&format!("stale inode {label}"));
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(&p).unwrap(), b"same\n");
    }

    // Stale content in-place before commit (Update and Delete).
    for (label, patch) in [
        (
            "update",
            "*** Begin Patch\n*** Update File: stale_bytes.txt\n@@\n-orig\n+new\n*** End Patch",
        ),
        (
            "delete",
            "*** Begin Patch\n*** Delete File: stale_bytes.txt\n*** End Patch",
        ),
    ] {
        let p = scratch.file("stale_bytes.txt", b"orig\n");
        let hook = TestHooks {
            before_commit: Some(Box::new(|_sec, path| {
                std::fs::write(path, b"tampered\n").unwrap();
            })),
            ..Default::default()
        };
        let err = run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, Some(&hook))
            .expect_err(&format!("stale content {label}"));
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(&p).unwrap(), b"tampered\n");
    }

    // Denied permissions when running unprivileged.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // SAFETY: geteuid has no side effects.
        if unsafe { libc::geteuid() } != 0 {
            let locked = scratch.file("locked.txt", b"secret\n");
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
            let err = run_fs_patch(
                "*** Begin Patch\n*** Update File: locked.txt\n@@\n-secret\n+open\n*** End Patch",
                &launch,
                DEFAULT_WORK_LIMIT,
                None,
            )
            .unwrap_err();
            assert_eq!(err.code(), "IO");
            std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    }
}

#[test]
fn patch_move_handles_collisions_aliases_post_save_recheck_and_rename_errors() {
    let scratch = Scratch::new("patch-move-errors");
    let launch = patch_launch(&scratch.0, None);

    // Destination collision (existing file), self-move, and ancestor-symlink alias.
    scratch.file("dir/src.txt", b"hello\n");
    scratch.file("dir/existing.txt", b"occupied\n");
    let dir_alias = scratch.0.join("dir_alias");
    if make_dir_symlink(&scratch.0.join("dir"), &dir_alias) {
        let alias_move = concat!(
            "*** Begin Patch\n",
            "*** Update File: dir/src.txt\n",
            "*** Move to: dir_alias/src.txt\n",
            "@@\n",
            "-hello\n",
            "+changed\n",
            "*** End Patch"
        );
        let err = run_fs_patch(alias_move, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert!(!err.receipt.source_updated);
        assert_eq!(
            std::fs::read(scratch.0.join("dir/src.txt")).unwrap(),
            b"hello\n"
        );
    }

    for dest in ["dir/existing.txt", "dir/src.txt"] {
        let bad_move = format!(
            "*** Begin Patch\n*** Update File: dir/src.txt\n*** Move to: {dest}\n@@\n-hello\n+changed\n*** End Patch"
        );
        let err = run_fs_patch(&bad_move, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.line, Some(3));
        let shown = super::super::path::display_path(&scratch.0.join(dest));
        assert!(
            err.message().contains(bounded_path_hint(&shown).as_ref()),
            "{err}"
        );
        assert!(!err.receipt.source_updated);
        assert_eq!(
            std::fs::read(scratch.0.join("dir/src.txt")).unwrap(),
            b"hello\n"
        );
    }

    // Cross-device (EXDEV) / unsupported rename on move-only -> sourceUpdated: false.
    let exdev_hook = TestHooks {
        rename_override: Some(Box::new(|_sec, _from, _to| {
            #[cfg(unix)]
            return Some(Err(io::Error::from_raw_os_error(libc::EXDEV)));
            #[cfg(not(unix))]
            return Some(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "injected cross-device",
            )));
        })),
        ..Default::default()
    };
    let err = run_fs_patch(
        "*** Begin Patch\n*** Update File: dir/src.txt\n*** Move to: dir/new_dest.txt\n*** End Patch",
        &launch,
        DEFAULT_WORK_LIMIT,
        Some(&exdev_hook),
    )
    .unwrap_err();
    assert_eq!(err.code(), "IO");
    assert!(!err.receipt.source_updated);
    assert!(!scratch.0.join("dir/new_dest.txt").exists());

    // Actual rename error AFTER source save -> sourceUpdated: true, applied prefix, untouched suffix.
    scratch.file("a.txt", b"before\n");
    let rename_after_save = concat!(
        "*** Begin Patch\n",
        "*** Add File: prefix_ok.txt\n",
        "+ok\n",
        "*** Update File: a.txt\n",
        "*** Move to: b.txt\n",
        "@@\n",
        "-before\n",
        "+after\n",
        "*** Add File: suffix_untouched.txt\n",
        "+no\n",
        "*** End Patch"
    );
    let err = run_fs_patch(
        rename_after_save,
        &launch,
        DEFAULT_WORK_LIMIT,
        Some(&exdev_hook),
    )
    .unwrap_err();
    assert_eq!(err.code(), "IO");
    assert_eq!(err.receipt.applied, 1);
    assert_eq!(err.receipt.section, Some(2));
    assert!(err.receipt.source_updated);
    assert!(!err.message().contains("Applied"));
    assert!(!err.message().contains("source file was updated"));
    assert_eq!(
        std::fs::read(scratch.0.join("prefix_ok.txt")).unwrap(),
        b"ok\n"
    );
    assert_eq!(std::fs::read(scratch.0.join("a.txt")).unwrap(), b"after\n");
    assert!(!scratch.0.join("b.txt").exists());
    assert!(!scratch.0.join("suffix_untouched.txt").exists());

    // Failed recheck BETWEEN successful source save and rename -> sourceUpdated: true, no temp left!
    scratch.file("recheck_src.txt", b"v1\n");
    let _ = std::fs::remove_file(scratch.0.join("prefix_ok.txt"));
    let recheck_hook = TestHooks {
        before_move_recheck: Some(Box::new(|sec, src, _dst| {
            assert_eq!(sec, 2);
            // Source was already saved with v2; now externally alter it to trigger recheck failure.
            assert_eq!(std::fs::read(src).unwrap(), b"v2\n");
            std::fs::write(src, b"v2_raced\n").unwrap();
        })),
        ..Default::default()
    };
    let recheck_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: prefix_ok.txt\n",
        "+ok\n",
        "*** Update File: recheck_src.txt\n",
        "*** Move to: recheck_dst.txt\n",
        "@@\n",
        "-v1\n",
        "+v2\n",
        "*** Add File: suffix_untouched.txt\n",
        "+no\n",
        "*** End Patch"
    );
    let err = run_fs_patch(
        recheck_patch,
        &launch,
        DEFAULT_WORK_LIMIT,
        Some(&recheck_hook),
    )
    .unwrap_err();
    assert_eq!(err.code(), "IO");
    assert_eq!(err.receipt.applied, 1);
    assert_eq!(err.receipt.section, Some(2));
    assert!(err.receipt.source_updated);
    assert!(!err.message().contains("Applied"));
    assert!(!err.message().contains("source file was updated"));
    assert!(!err.message().contains("read it again and retry the edit"));
    assert_eq!(
        std::fs::read(scratch.0.join("recheck_src.txt")).unwrap(),
        b"v2_raced\n"
    );
    assert!(!scratch.0.join("recheck_dst.txt").exists());
    assert!(!scratch.0.join("suffix_untouched.txt").exists());
    // Ensure no `.fastexec-save-*` temp files remain anywhere in scratch root.
    for entry in std::fs::read_dir(&scratch.0).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().into_owned();
        assert!(
            !name.starts_with(".fastexec-save-"),
            "lingering staging temp: {name}"
        );
    }
}

#[test]
fn patch_enforces_section_limits_work_limits_and_byte_pool_budgets() {
    let scratch = Scratch::new("patch-limits");
    let launch = patch_launch(&scratch.0, None);

    // 64 sections succeed.
    let mut p64 = String::from("*** Begin Patch\n");
    for i in 1..=64 {
        p64.push_str(&format!("*** Add File: f{i}.txt\n+line {i}\n"));
    }
    p64.push_str("*** End Patch");
    let ok64 = run_fs_patch(&p64, &launch, DEFAULT_WORK_LIMIT, None).expect("64 sections");
    assert_eq!(ok64.applied, 64);
    assert_eq!(ok64.added, 64);

    // 65 sections fail with LIMIT and ZERO mutations.
    let mut p65 = String::from("*** Begin Patch\n");
    for i in 1..=65 {
        p65.push_str(&format!("*** Add File: g{i}.txt\n+line {i}\n"));
    }
    p65.push_str("*** End Patch");
    let err65 = run_fs_patch(&p65, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err65.code(), "LIMIT");
    assert_eq!(err65.receipt.applied, 0);
    assert_eq!(err65.receipt.section, Some(65));
    assert!(!scratch.0.join("g1.txt").exists());

    // Search work counter exact boundary passes and 1 byte over fails with LIMIT.
    scratch.file("work.txt", b"1234\n5678\n");
    let work_patch =
        "*** Begin Patch\n*** Update File: work.txt\n@@ 1234\n-5678\n+9999\n*** End Patch";
    let work_over = run_fs_patch(work_patch, &launch, 14, None).unwrap_err();
    assert_eq!(work_over.code(), "LIMIT");
    assert_eq!(work_over.receipt.applied, 0);
    assert_eq!(work_over.receipt.section, Some(1));
    assert_eq!(
        std::fs::read(scratch.0.join("work.txt")).unwrap(),
        b"1234\n5678\n"
    );

    let work_ok = run_fs_patch(work_patch, &launch, 15, None).expect("exact work budget");
    assert_eq!(work_ok.applied, 1);
    assert_eq!(
        std::fs::read(scratch.0.join("work.txt")).unwrap(),
        b"1234\n9999\n"
    );

    // Tight BytePool before work -> OVERLOAD, applied: 0, zero mutations.
    let tiny_launch = patch_launch_with_pool(&scratch.0, 256);
    let err_tiny = run_fs_patch(
        "*** Begin Patch\n*** Add File: never.txt\n+x\n*** End Patch",
        &tiny_launch,
        DEFAULT_WORK_LIMIT,
        None,
    )
    .unwrap_err();
    assert_eq!(err_tiny.code(), "OVERLOAD");
    assert_eq!(err_tiny.receipt.applied, 0);
    assert!(!scratch.0.join("never.txt").exists());

    // Tight pool that passes parse/resolve but fails ADD_STAGE_BUFFER creates ZERO parent dirs.
    let add_stage_launch = patch_launch_with_pool(&scratch.0, 11 * 1024);
    let err_add_stage = run_fs_patch(
        "*** Begin Patch\n*** Add File: never_dir/never.txt\n+x\n*** End Patch",
        &add_stage_launch,
        DEFAULT_WORK_LIMIT,
        None,
    )
    .unwrap_err();
    assert_eq!(err_add_stage.code(), "OVERLOAD");
    assert_eq!(err_add_stage.receipt.applied, 0);
    assert!(!scratch.0.join("never_dir").exists());

    // Tight BytePool on section 2 -> Phase 1 fails OVERLOAD (applied: 0) with zero mutations.
    scratch.file(
        "big.txt",
        format!("head\n{}\n", "x".repeat(250 * 1024)).as_bytes(),
    );
    let mid_launch = patch_launch_with_pool(&scratch.0, 256 * 1024);
    let mid_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: mid_ok.txt\n",
        "+ok\n",
        "*** Update File: big.txt\n",
        "@@\n",
        "-head\n",
        "+y\n",
        "*** End Patch",
    );
    let err_mid = run_fs_patch(mid_patch, &mid_launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err_mid.code(), "OVERLOAD");
    assert_eq!(err_mid.receipt.applied, 0);
    assert_eq!(err_mid.receipt.section, Some(2));
    assert!(!err_mid.message().contains("nothing was changed"));
    assert!(!scratch.0.join("mid_ok.txt").exists());
}

#[tokio::test]
async fn patch_serializes_with_write_handles_cancel_and_dropped_waiter() {
    let scratch = Scratch::new("patch-concurrency");
    let launch = patch_launch(&scratch.0, None);
    scratch.file("shared.txt", b"base\n");

    // 1. Concurrent write_core + patch_core serialize cleanly under files::lock().
    let mut handles = Vec::new();
    for i in 0..4 {
        let l = Arc::clone(&launch);
        let p = "*** Begin Patch\n*** Add File: w_ok.txt\n+from_patch\n*** End Patch".to_owned();
        if i == 0 {
            handles.push(tokio::spawn(async move {
                let _ = patch_core(
                    PatchRequest {
                        patch: p,
                        encoding: None,
                    },
                    l,
                    None,
                    None,
                    Owner::default(),
                )
                .await
                .run(|r| r);
            }));
        } else {
            handles.push(tokio::spawn(async move {
                let _ = write_core(
                    WriteRequest {
                        path: format!("c_{i}.txt"),
                        content: "from_write\n".into(),
                        encoding: None,
                    },
                    l,
                    None,
                    Owner::default(),
                )
                .await
                .run(|r| r);
            }));
        }
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(
        std::fs::read(scratch.0.join("w_ok.txt")).unwrap(),
        b"from_patch\n"
    );
    assert_eq!(
        std::fs::read(scratch.0.join("c_1.txt")).unwrap(),
        b"from_write\n"
    );

    // 2. Queued cancellation returns CANCELLED and releases semaphore permit + leases.
    let sem = Arc::new(Semaphore::new(1));
    let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let cancelled = patch_core(
        PatchRequest {
            patch: "*** Begin Patch\n*** Add File: cancelled.txt\n+no\n*** End Patch".into(),
            encoding: None,
        },
        Arc::clone(&launch),
        Some(permit),
        Some(cancel),
        Owner::default(),
    )
    .await
    .run(|o| o.result)
    .unwrap_err();
    assert_eq!(cancelled.code(), "CANCELLED");
    assert_eq!(sem.available_permits(), 1);
    assert!(!scratch.0.join("cancelled.txt").exists());
    assert_eq!(launch.memory().used(), 0);

    // 3. Dropped waiter after start still lets the blocking patch finish and return permit/lease.
    let permit2 = Arc::clone(&sem).acquire_owned().await.unwrap();
    {
        // A single poll submits the worker. Hold the lock until the awaiting future
        // itself is gone, so even the fastest worker cannot publish before the drop.
        let _guard = super::super::lock();
        let patch = "*** Begin Patch\n*** Update File: shared.txt\n+done\n*** End Patch";
        let input = launch.memory().try_acquire(patch.len()).unwrap();
        let mut waiter = Box::pin(patch_core(
            PatchRequest {
                patch: patch.into(),
                encoding: None,
            },
            Arc::clone(&launch),
            Some(permit2),
            None,
            Owner::new(input),
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(waiter.as_mut().poll(&mut cx).is_pending());
        drop(waiter);
        assert_eq!(sem.available_permits(), 0);
        assert!(launch.memory().used() >= patch.len());
    }

    // Wait briefly for the detached blocking job to complete and release the semaphore permit.
    let _reacquired = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        Arc::clone(&sem).acquire_owned(),
    )
    .await
    .expect("detached patch must release semaphore permit")
    .unwrap();
    assert_eq!(
        std::fs::read(scratch.0.join("shared.txt")).unwrap(),
        b"base\ndone\n"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while launch.memory().used() != 0 && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(launch.memory().used(), 0);

    // 4. Cancellation while waiting on files::lock() performs zero mutations.
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let _guard = super::super::lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();

    let lock_cancel = CancellationToken::new();
    let patch_handle = tokio::spawn(patch_core(
        PatchRequest {
            patch: "*** Begin Patch\n*** Add File: blocked_cancel.txt\n+no\n*** End Patch".into(),
            encoding: None,
        },
        Arc::clone(&launch),
        None,
        Some(lock_cancel.clone()),
        Owner::default(),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    lock_cancel.cancel();
    release_tx.send(()).unwrap();
    holder.join().unwrap();

    let lock_err = patch_handle.await.unwrap().run(|o| o.result).unwrap_err();
    assert_eq!(lock_err.code(), "CANCELLED");
    assert_eq!(lock_err.receipt.applied, 0);
    assert!(!scratch.0.join("blocked_cancel.txt").exists());
    assert_eq!(launch.memory().used(), 0);

    // 5. Cancellation triggered during section 1 stops BEFORE section 2 mutates disk.
    let mid_cancel = CancellationToken::new();
    let mid_cancel_hook = mid_cancel.clone();
    let cancel_hook = TestHooks {
        before_commit: Some(Box::new(move |sec, _path| {
            if sec == 1 {
                mid_cancel_hook.cancel();
            }
        })),
        ..Default::default()
    };
    let cancel_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: cancel_sec1.txt\n",
        "+one\n",
        "*** Add File: cancel_sec2.txt\n",
        "+two\n",
        "*** End Patch"
    );
    let mid_err = execute_patch_for_test(
        cancel_patch,
        None,
        &launch,
        Some(&mid_cancel),
        DEFAULT_WORK_LIMIT,
        Some(&cancel_hook),
    )
    .run(|o| o.result)
    .unwrap_err();
    assert!(matches!(mid_err.error, FileError::Cancelled(_)));
    assert_eq!(
        mid_err.receipt,
        PatchReceipt {
            applied: 1,
            section: Some(2),
            line: Some(4),
            source_updated: false,
        }
    );
    assert_eq!(
        std::fs::read(scratch.0.join("cancel_sec1.txt")).unwrap(),
        b"one\n"
    );
    assert!(!scratch.0.join("cancel_sec2.txt").exists());
}

#[test]
fn patch_revalidates_ancestor_symlinks_at_commit_and_bounds_resolve_errors() {
    let scratch = Scratch::new("patch-ancestor-retarget");
    let dir1 = scratch.0.join("dir1");
    let dir2 = scratch.0.join("dir2");
    let out = scratch.0.join("out");
    std::fs::create_dir_all(&dir1).unwrap();
    std::fs::create_dir_all(&dir2).unwrap();
    std::fs::create_dir_all(&out).unwrap();
    let link_dir = scratch.0.join("link_dir");
    if !make_dir_symlink(&dir1, &link_dir) {
        return;
    }
    let launch = patch_launch(&scratch.0, None);

    let repoint = |link: &Path, target: &Path| {
        #[cfg(unix)]
        std::fs::remove_file(link).unwrap();
        #[cfg(windows)]
        std::fs::remove_dir(link).unwrap();
        assert!(make_dir_symlink(target, link));
    };

    // 1. Add: repointing link_dir -> dir2 before commit must fail without mutating dir1 or dir2.
    {
        let link = link_dir.clone();
        let d2 = dir2.clone();
        let hook = TestHooks {
            before_commit: Some(Box::new(move |_sec, _target| repoint(&link, &d2))),
            ..Default::default()
        };
        let err = run_fs_patch(
            "*** Begin Patch\n*** Add File: link_dir/a.txt\n+added\n*** End Patch",
            &launch,
            DEFAULT_WORK_LIMIT,
            Some(&hook),
        )
        .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert!(!dir1.join("a.txt").exists());
        assert!(!dir2.join("a.txt").exists());
    }

    // 2. Update: repointing link_dir -> dir2 before commit must fail without mutating dir1 or dir2.
    repoint(&link_dir, &dir1);
    std::fs::write(dir1.join("a.txt"), b"old\n").unwrap();
    std::fs::write(dir2.join("a.txt"), b"other\n").unwrap();
    {
        let link = link_dir.clone();
        let d2 = dir2.clone();
        let hook = TestHooks {
            before_commit: Some(Box::new(move |_sec, _target| repoint(&link, &d2))),
            ..Default::default()
        };
        let err = run_fs_patch(
            "*** Begin Patch\n*** Update File: link_dir/a.txt\n@@\n-old\n+new\n*** End Patch",
            &launch,
            DEFAULT_WORK_LIMIT,
            Some(&hook),
        )
        .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(dir1.join("a.txt")).unwrap(), b"old\n");
        assert_eq!(std::fs::read(dir2.join("a.txt")).unwrap(), b"other\n");
    }

    // 3. Delete: repointing link_dir -> dir2 before commit must fail without mutating dir1 or dir2.
    repoint(&link_dir, &dir1);
    {
        let link = link_dir.clone();
        let d2 = dir2.clone();
        let hook = TestHooks {
            before_commit: Some(Box::new(move |_sec, _target| repoint(&link, &d2))),
            ..Default::default()
        };
        let err = run_fs_patch(
            "*** Begin Patch\n*** Delete File: link_dir/a.txt\n*** End Patch",
            &launch,
            DEFAULT_WORK_LIMIT,
            Some(&hook),
        )
        .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(std::fs::read(dir1.join("a.txt")).unwrap(), b"old\n");
        assert_eq!(std::fs::read(dir2.join("a.txt")).unwrap(), b"other\n");
    }

    // 4a. Move source ancestor symlink flip: link_dir/a.txt -> out/moved.txt.
    repoint(&link_dir, &dir1);
    {
        let link = link_dir.clone();
        let d2 = dir2.clone();
        let hook = TestHooks {
            before_move_recheck: Some(Box::new(move |_sec, _src, _dst| repoint(&link, &d2))),
            ..Default::default()
        };
        let err = run_fs_patch(
            "*** Begin Patch\n*** Update File: link_dir/a.txt\n*** Move to: out/moved.txt\n*** End Patch",
            &launch,
            DEFAULT_WORK_LIMIT,
            Some(&hook),
        )
        .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert!(!err.receipt.source_updated);
        assert_eq!(std::fs::read(dir1.join("a.txt")).unwrap(), b"old\n");
        assert_eq!(std::fs::read(dir2.join("a.txt")).unwrap(), b"other\n");
        assert!(!out.join("moved.txt").exists());
    }

    // 4b. Move dest ancestor symlink flip: out/src.txt -> link_dir/moved.txt.
    repoint(&link_dir, &dir1);
    std::fs::write(out.join("src.txt"), b"stay\n").unwrap();
    {
        let link = link_dir.clone();
        let d2 = dir2.clone();
        let hook = TestHooks {
            before_move_recheck: Some(Box::new(move |_sec, _src, _dst| repoint(&link, &d2))),
            ..Default::default()
        };
        let err = run_fs_patch(
            "*** Begin Patch\n*** Update File: out/src.txt\n*** Move to: link_dir/moved.txt\n*** End Patch",
            &launch,
            DEFAULT_WORK_LIMIT,
            Some(&hook),
        )
        .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert!(!err.receipt.source_updated);
        assert_eq!(std::fs::read(out.join("src.txt")).unwrap(), b"stay\n");
        assert!(!dir1.join("moved.txt").exists());
        assert!(!dir2.join("moved.txt").exists());
    }

    // 5. Huge unresolvable `~/` path with HOME unset under a tight BytePool returns bounded VALIDATION.
    let tight_resolve_launch = patch_launch_with_pool(&scratch.0, 40 * 1024 * 1024);
    let huge_patch = format!(
        "*** Begin Patch\n*** Delete File: ~/{}\n*** End Patch",
        "a".repeat(1_000_000)
    );
    let err =
        run_fs_patch(&huge_patch, &tight_resolve_launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.code(), "VALIDATION");
    assert_eq!(err.receipt.applied, 0);
    assert!(
        err.message().len() <= 512,
        "resolve error must be bounded, got {} bytes",
        err.message().len()
    );
}

#[test]
fn patch_sanitize_cause_preserves_windows_recovery_path_and_strips_single_file_claims() {
    let changed_sanitized = sanitize_cause(&EditSource::changed().to_string());
    assert!(
        !changed_sanitized.contains("read it again and retry the edit"),
        "{changed_sanitized}"
    );
    assert_eq!(changed_sanitized, "the file changed after it was read");

    let long_dir = format!("C:/nothing was changed/{}/workspace", "nested/".repeat(510));
    let target = format!("{long_dir}/document.txt");
    let backup = format!("{long_dir}\\.fastexec-save-0123456789abcdef0123456789abcdef");
    assert!(target.len() >= 215);
    let raw = format!(
        "could not replace {target} (Access is denied. (os error 5)) or restore it (Access is denied. (os error 5)); the original file is preserved at {backup}"
    );
    let cleaned = sanitize_cause(&raw);
    let marker = "; the original file is preserved at ";
    let (prefix, kept_backup) = cleaned
        .split_once(marker)
        .expect("recovery marker must be preserved");
    assert!(prefix.len() <= 256, "prefix len={}", prefix.len());
    assert_eq!(kept_backup, backup);
    assert!(cleaned.ends_with(".fastexec-save-0123456789abcdef0123456789abcdef"));

    // Verify end-to-end through patch_for_test + rename_override too.
    let scratch = Scratch::new("patch-recovery-cause");
    let launch = patch_launch(&scratch.0, None);
    scratch.file("a.txt", b"before\n");
    let raw_clone = raw.clone();
    let hook = TestHooks {
        rename_override: Some(Box::new(move |_sec, _from, _to| {
            Some(Err(io::Error::other(raw_clone.clone())))
        })),
        ..Default::default()
    };
    let err = super::patch_for_test(
        "*** Begin Patch\n*** Update File: a.txt\n*** Move to: b.txt\n@@\n-before\n+after\n*** End Patch",
        &launch,
        Some(&hook),
    )
    .run(|o| o.result)
    .unwrap_err();
    assert!(err.receipt.source_updated);
    assert!(err.message().contains(&backup), "{}", err.message());
}

fn run_fs_patch_with_encoding(
    patch: &str,
    encoding: Option<&str>,
    launch: &LaunchContext,
    work_limit: usize,
) -> Result<PatchData, PatchError> {
    let pool = launch.memory();
    let owned = execute_patch_for_test(patch, encoding, launch, None, work_limit, None);
    let result = owned.run(|o| o.result);
    assert_eq!(pool.used(), 0, "pool leases must return on drop");
    result
}

#[test]
fn patch_explicit_encoding_roundtrips_preserves_non_bijective_and_rejects_unmappable_and_malformed()
{
    let scratch = Scratch::new("patch-encoding");
    let launch = patch_launch(&scratch.0, None);

    // 1. Roundtrip across GBK, GB18030, Big5, Shift-JIS, Windows-1252, and explicit UTF-8 (BOM + CRLF + CR).
    for (label, enc, orig, find, repl, expected_str) in [
        (
            "gbk",
            encoding_rs::GBK,
            "一\r\n二\n",
            "二",
            "三",
            "一\r\n三\r\n",
        ),
        (
            "gb18030",
            encoding_rs::GB18030,
            "甲\n𠀀\n",
            "甲",
            "乙",
            "乙\n𠀀\n",
        ),
        (
            "big5",
            encoding_rs::BIG5,
            "繁體\n舊\n",
            "舊",
            "新",
            "繁體\n新\n",
        ),
        (
            "shift_jis",
            encoding_rs::SHIFT_JIS,
            "東京\n前\n",
            "前",
            "後",
            "東京\n後\n",
        ),
        (
            "windows-1252",
            encoding_rs::WINDOWS_1252,
            "café\n€\n",
            "café",
            "naïve",
            "naïve\n€\n",
        ),
        (
            "utf-8",
            encoding_rs::UTF_8,
            "\u{feff}a\r\nb\rc",
            "b",
            "B",
            "\u{feff}a\r\nB\r\nc",
        ),
    ] {
        let fname = format!("enc_{label}.txt");
        let (raw_orig, _, had_err) = enc.encode(orig);
        assert!(!had_err, "{label}");
        scratch.file(&fname, raw_orig.as_ref());

        let patch = format!(
            "*** Begin Patch\n*** Update File: {fname}\n@@\n-{find}\n+{repl}\n*** End Patch"
        );
        let ok = run_fs_patch_with_encoding(&patch, Some(label), &launch, DEFAULT_WORK_LIMIT)
            .expect(label);
        assert_eq!(ok.applied, 1);
        let (expected_bytes, _, _) = enc.encode(expected_str);
        assert_eq!(
            std::fs::read(scratch.0.join(&fname)).unwrap(),
            expected_bytes.as_ref(),
            "{label}"
        );
    }

    // 2. Non-bijective GBK 0xA2 0xE3 and Big5 0x88 0x62 preserved verbatim on untouched lines;
    // no-op patch fails with EDIT_FAILED without mutating disk.
    let mut gbk_raw = vec![0x80, b'\n', 0xA2, 0xE3, b'\n'];
    gbk_raw.extend_from_slice(&encoding_rs::GBK.encode("旧行\n").0);
    scratch.file("nonbij.gbk", &gbk_raw);
    let gbk_patch = "*** Begin Patch\n*** Update File: nonbij.gbk\n@@\n-旧行\n+新行\n*** End Patch";
    run_fs_patch_with_encoding(gbk_patch, Some("gbk"), &launch, DEFAULT_WORK_LIMIT)
        .expect("gbk non-bijective preservation");
    let mut gbk_expected = vec![0x80, b'\n', 0xA2, 0xE3, b'\n'];
    gbk_expected.extend_from_slice(&encoding_rs::GBK.encode("新行\n").0);
    assert_eq!(
        std::fs::read(scratch.0.join("nonbij.gbk")).unwrap(),
        gbk_expected
    );

    let mut big5_raw = vec![0x88, 0x62, b'\n'];
    big5_raw.extend_from_slice(&encoding_rs::BIG5.encode("舊\n").0);
    scratch.file("nonbij.big5", &big5_raw);
    let big5_patch = "*** Begin Patch\n*** Update File: nonbij.big5\n@@\n-舊\n+新\n*** End Patch";
    run_fs_patch_with_encoding(big5_patch, Some("big5"), &launch, DEFAULT_WORK_LIMIT)
        .expect("big5 two-codepoint line preservation");
    let mut big5_expected = vec![0x88, 0x62, b'\n'];
    big5_expected.extend_from_slice(&encoding_rs::BIG5.encode("新\n").0);
    assert_eq!(
        std::fs::read(scratch.0.join("nonbij.big5")).unwrap(),
        big5_expected
    );

    let noop_err = run_fs_patch_with_encoding(
        "*** Begin Patch\n*** Update File: nonbij.big5\n@@\n \u{00ca}\u{0304}\n-新\n+新\n*** End Patch",
        Some("big5"),
        &launch,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert_eq!(noop_err.code(), "EDIT_FAILED");
    assert_eq!(
        std::fs::read(scratch.0.join("nonbij.big5")).unwrap(),
        big5_expected
    );

    // 3. Unmappable characters in Add (reporting line) and Update (reporting block.line) fail VALIDATION,
    // applied: 0, zero created dirs, zero `&#...;` fallback.
    let add_unmappable = concat!(
        "*** Begin Patch\n",
        "*** Add File: never_enc/bad.gbk\n",
        "+正常\n",
        "+🚀\n",
        "*** End Patch"
    );
    let add_err =
        run_fs_patch_with_encoding(add_unmappable, Some("gbk"), &launch, DEFAULT_WORK_LIMIT)
            .unwrap_err();
    assert_eq!(add_err.code(), "VALIDATION");
    assert_eq!(add_err.receipt.applied, 0);
    assert_eq!(add_err.receipt.section, Some(1));
    assert_eq!(add_err.receipt.line, Some(4));
    assert!(add_err.message().contains("U+1F680"), "{add_err}");
    assert!(!scratch.0.join("never_enc").exists());

    scratch.file("upd_unmap.gbk", &encoding_rs::GBK.encode("旧\n").0);
    let upd_unmappable = concat!(
        "*** Begin Patch\n",
        "*** Add File: never_add.gbk\n",
        "+ok\n",
        "*** Update File: upd_unmap.gbk\n",
        "@@\n",
        "-旧\n",
        "+•\n",
        "*** End Patch"
    );
    let upd_err =
        run_fs_patch_with_encoding(upd_unmappable, Some("gbk"), &launch, DEFAULT_WORK_LIMIT)
            .unwrap_err();
    assert_eq!(upd_err.code(), "VALIDATION");
    assert_eq!(upd_err.receipt.applied, 0);
    assert_eq!(upd_err.receipt.section, Some(2));
    assert_eq!(upd_err.receipt.line, Some(5));
    assert!(upd_err.message().contains("U+2022"), "{upd_err}");
    assert!(!scratch.0.join("never_add.gbk").exists());
    assert_eq!(
        std::fs::read(scratch.0.join("upd_unmap.gbk")).unwrap(),
        encoding_rs::GBK.encode("旧\n").0.as_ref()
    );

    // 4. Unsupported/unknown/oversized labels fail VALIDATION before any file open or dir creation.
    let huge_bad = "z".repeat(9000);
    for bad in [
        "unknown-enc",
        "utf-16le",
        "utf-16be",
        "iso-2022-jp",
        "x-user-defined",
        &huge_bad,
    ] {
        let err = run_fs_patch_with_encoding(
            "*** Begin Patch\n*** Add File: no_dir/a.txt\n+x\n*** End Patch",
            Some(bad),
            &launch,
            DEFAULT_WORK_LIMIT,
        )
        .unwrap_err();
        assert_eq!(err.code(), "VALIDATION", "{bad}");
        assert_eq!(err.receipt.applied, 0);
        assert_eq!(err.receipt.section, None);
        assert_eq!(err.receipt.line, None);
        assert!(err.message().len() < 512, "bounded diagnostic for {bad}");
    }
    assert!(!scratch.0.join("no_dir").exists());

    // 5. Malformed non-UTF-8 bytes reject with IO (never auto-detected) on Update, Delete, Move-only.
    scratch.file("malformed.gbk", b"ok\x81\n");
    for patch in [
        "*** Begin Patch\n*** Update File: malformed.gbk\n@@\n-ok\n+no\n*** End Patch",
        "*** Begin Patch\n*** Delete File: malformed.gbk\n*** End Patch",
        "*** Begin Patch\n*** Update File: malformed.gbk\n*** Move to: moved_bad.gbk\n*** End Patch",
    ] {
        let err = run_fs_patch_with_encoding(patch, Some("gbk"), &launch, DEFAULT_WORK_LIMIT)
            .unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.applied, 0);
        assert!(err.message().contains("not valid GBK"), "{err}");
    }
}

#[test]
fn patch_agent_native_diagnostics_cover_all_six_categories() {
    // 1. Unified-diff hunk headers emit Codex hint on both empty/cursor-EOF and scan-miss paths,
    // while genuine literal "-1,2 +1,2 @@" lines still match cleanly as anchors.
    for orig in ["", "fn other() {}\n"] {
        let err = apply_test(
            orig,
            "*** Begin Patch\n*** Update File: t\n@@ -162,7 +162,7 @@\n-a\n+b\n*** End Patch",
            false,
            DEFAULT_WORK_LIMIT,
            DEFAULT_WORK_LIMIT,
        )
        .unwrap_err();
        assert_eq!(err.kind, ApplyErrorKind::EditFailed);
        assert!(
            err.message
                .contains("looks like a unified-diff hunk header")
                && err.message.contains("bare `@@`"),
            "{}",
            err.message
        );
    }
    let literal_hunk_ok = apply_test(
        "-1,2 +1,2 @@\nold\n",
        "*** Begin Patch\n*** Update File: t\n@@ -1,2 +1,2 @@\n-old\n+new\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect("literal unified-diff-like line still matches as anchor");
    assert_eq!(literal_hunk_ok, "-1,2 +1,2 @@\nnew\n");

    // 2. Indentation near-matches report exact line numbers and actual-vs-expected whitespace,
    // skipping whitespace-only blank lines and handling Unicode whitespace.
    for (orig, pat_line, expected_sub) in [
        (
            "\titem\n",
            "    item",
            "file line 1 has 1 tab, patch has 4 spaces",
        ),
        (
            "\t\t   item\n",
            "item",
            "file line 1 has 2 tabs + 3 spaces, patch has no indent",
        ),
        (
            " \titem\n",
            "  item",
            "file line 1 has mixed tabs/spaces, patch has 2 spaces",
        ),
        (
            "\u{3000}item\n",
            "  item",
            "file line 1 has Unicode whitespace, patch has 2 spaces",
        ),
        (
            "    \n\u{00a0}head\n    target\n",
            " \n \u{00a0}head\n-target",
            "line 1, file line 3 has 4 spaces, patch has no indent",
        ),
    ] {
        let patch = if pat_line.contains('\n') {
            format!("*** Begin Patch\n*** Update File: t\n@@\n{pat_line}\n+NEW\n*** End Patch")
        } else {
            format!("*** Begin Patch\n*** Update File: t\n@@\n-{pat_line}\n+NEW\n*** End Patch")
        };
        let err =
            apply_test(orig, &patch, false, DEFAULT_WORK_LIMIT, DEFAULT_WORK_LIMIT).unwrap_err();
        assert!(
            err.message
                .contains("matched when ignoring leading indentation; check indentation")
                && err.message.contains(expected_sub),
            "expected `{expected_sub}` in `{}`",
            err.message
        );
    }

    // 3. Ambiguous anchor & ambiguous context report bounded 1-based line lists (<=20 and >20).
    let ambig_anchor_3 = apply_test(
        "x\nfn dup()\ny\nfn dup()\nz\nfn dup()\n",
        "*** Begin Patch\n*** Update File: t\n@@ fn dup()\n-y\n+Y\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        ambig_anchor_3.message.contains("(lines 2, 4, 6;"),
        "{}",
        ambig_anchor_3.message
    );
    let many_anchors = "fn dup()\n".repeat(25);
    let ambig_anchor_25 = apply_test(
        &many_anchors,
        "*** Begin Patch\n*** Update File: t\n@@ fn dup()\n-x\n+y\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        ambig_anchor_25.message.contains("(and 5 more)"),
        "{}",
        ambig_anchor_25.message
    );

    let ambig_ctx_25 = apply_test(
        &"dup_ctx\n".repeat(23),
        "*** Begin Patch\n*** Update File: t\n@@\n-dup_ctx\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        ambig_ctx_25.message.contains(
            "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20 (and 3 more)"
        ),
        "{}",
        ambig_ctx_25.message
    );

    // 4. Out-of-range anchored & EOF misses, plus tight BytePool probe skip (never turning EDIT_FAILED into OVERLOAD).
    let before_anchor = apply_test(
        "target\n@@marker\nafter\n",
        "*** Begin Patch\n*** Update File: t\n@@ @@marker\n-target\n+TARGET\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        before_anchor.message.contains(
            "found at line 1, at or before `@@` anchor at line 2; move or remove the `@@` anchor"
        ),
        "{}",
        before_anchor.message
    );

    let short_tail_anchored = apply_test(
        "ctx1\nctx2\nanchor_end\n",
        "*** Begin Patch\n*** Update File: t\n@@ anchor_end\n ctx1\n-ctx2\n+NEW\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        short_tail_anchored
            .message
            .contains("found at line 1, at or before `@@` anchor at line 3"),
        "{}",
        short_tail_anchored.message
    );

    let eof_elsewhere = apply_test(
        "tail_ctx\nmore\n",
        "*** Begin Patch\n*** Update File: t\n@@\n-tail_ctx\n+X\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        eof_elsewhere
            .message
            .contains("found at line 1, not at EOF; remove `*** End of File` or update context"),
        "{}",
        eof_elsewhere.message
    );

    let eof_before_end_anchor = apply_test(
        "ctx1\nanchor\n",
        "*** Begin Patch\n*** Update File: t\n@@ anchor\n-ctx1\n+X\n*** End of File\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        eof_before_end_anchor
            .message
            .contains("Patch context not found before end of file in test.txt (found at line 1, at or before `@@` anchor at line 2"),
        "{}",
        eof_before_end_anchor.message
    );

    // Tight apply pool where main match fits, out-of-range LPS allocation hits pool ceiling -> skips probe silently.
    let tight_probe_err = apply_test(
        "target\nanchor\n",
        "*** Begin Patch\n*** Update File: t\n@@ anchor\n-target\n+X\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        128,
    )
    .unwrap_err();
    assert_eq!(tight_probe_err.kind, ApplyErrorKind::EditFailed);

    // 5. Overlap diagnostics: Replace-vs-Replace and anchored Insert-vs-Replace (including at == e == lines.len()).
    let rep_overlap = apply_test(
        "a\nb\nc\nd\n",
        "*** Begin Patch\n*** Update File: t\n@@\n b\n-c\n+C\n@@\n-a\n+A\n b\n c\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        rep_overlap
            .message
            .contains("patch line 7 overlaps patch line 3 at file lines 2..=3"),
        "{}",
        rep_overlap.message
    );

    let ins_overlap_eof = apply_test(
        "a\nb\nc\n",
        "*** Begin Patch\n*** Update File: t\n@@\n a\n b\n-c\n+C\n@@ c\n+inserted\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .unwrap_err();
    assert!(
        ins_overlap_eof.message.contains(
            "patch line 8 inserts at file line 3, inside patch line 3 covering file lines 1..=3"
        ),
        "{}",
        ins_overlap_eof.message
    );
}

#[test]
fn patch_two_phase_precheck_and_virtual_fs_edge_cases() {
    let scratch = Scratch::new("patch-precheck-vfs");
    let launch = patch_launch(&scratch.0, None);

    // 1. Section-2 failures leave ZERO mutations and ZERO created directories, and preserve for_move().
    scratch.file("existing.txt", b"hello\n");
    for (label, patch, code, is_move) in [
        (
            "not_found",
            "*** Begin Patch\n*** Add File: d1/a.txt\n+x\n*** Delete File: missing.txt\n*** End Patch",
            "NOT_FOUND",
            false,
        ),
        (
            "already_exists",
            "*** Begin Patch\n*** Add File: d2/a.txt\n+x\n*** Add File: existing.txt\n+y\n*** End Patch",
            "IO",
            false,
        ),
        (
            "dotdot_nonexistent_tail",
            "*** Begin Patch\n*** Add File: d3/a.txt\n+x\n*** Add File: missing/../b.txt\n+y\n*** End Patch",
            "IO",
            false,
        ),
        (
            "move_dest_exists",
            "*** Begin Patch\n*** Add File: d4/a.txt\n+x\n*** Update File: existing.txt\n*** Move to: existing.txt\n*** End Patch",
            "IO",
            true,
        ),
    ] {
        let err = run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err.code(), code, "{label}: {err}");
        assert_eq!(err.receipt.applied, 0, "{label}");
        assert_eq!(err.move_failed, is_move, "{label}");
    }
    for d in ["d1", "d2", "d3", "d4", "missing"] {
        assert!(!scratch.0.join(d).exists(), "{d} must not be created");
    }

    // 2. Delete file -> Add file/sub/child.txt (ENOTDIR walk across virtually-deleted file).
    scratch.file("was_file", b"old\n");
    let enotdir_walk = concat!(
        "*** Begin Patch\n",
        "*** Delete File: was_file\n",
        "*** Add File: was_file/sub/child.txt\n",
        "+nested\n",
        "*** End Patch"
    );
    let ok = run_fs_patch(enotdir_walk, &launch, DEFAULT_WORK_LIMIT, None).expect("ENOTDIR walk");
    assert_eq!(ok.applied, 2);
    assert_eq!(
        std::fs::read(scratch.0.join("was_file/sub/child.txt")).unwrap(),
        b"nested\n"
    );

    // 3. Add a/b.txt -> Delete a/b.txt -> Add a blocked by created_dirs in Phase 1 (applied: 0).
    let dir_block = concat!(
        "*** Begin Patch\n",
        "*** Add File: vdir/b.txt\n",
        "+hi\n",
        "*** Delete File: vdir/b.txt\n",
        "*** Add File: vdir\n",
        "+file\n",
        "*** End Patch"
    );
    let err_dir_block = run_fs_patch(dir_block, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err_dir_block.code(), "IO");
    assert_eq!(err_dir_block.receipt.applied, 0);
    assert!(!scratch.0.join("vdir").exists());

    // 4. Symlink-to-file ancestor is refused even when target file was virtually deleted.
    #[cfg(unix)]
    {
        let target_file = scratch.file("sym_del_target.txt", b"bye\n");
        let sym_dir = scratch.0.join("sym_to_file");
        assert!(make_file_symlink(&target_file, &sym_dir));
        let sym_walk = concat!(
            "*** Begin Patch\n",
            "*** Delete File: sym_del_target.txt\n",
            "*** Add File: sym_to_file/child.txt\n",
            "+nope\n",
            "*** End Patch"
        );
        let sym_err = run_fs_patch(sym_walk, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(sym_err.code(), "IO");
        assert_eq!(sym_err.receipt.applied, 0);
        assert!(scratch.0.join("sym_del_target.txt").exists());
    }

    // 5. Move-only, no-op-block Move, 3-way swap, and symlink parent alias chaining.
    if supports_exclusive_rename(&scratch.0) {
        scratch.file("noop_mv.txt", b"same\n");
        let noop_mv_chain = concat!(
            "*** Begin Patch\n",
            "*** Update File: noop_mv.txt\n",
            "*** Move to: noop_mv_dst.txt\n",
            "@@\n",
            "-same\n",
            "+same\n",
            "*** Update File: noop_mv_dst.txt\n",
            "@@\n",
            "-same\n",
            "+changed\n",
            "*** End Patch"
        );
        let ok = run_fs_patch(noop_mv_chain, &launch, DEFAULT_WORK_LIMIT, None)
            .expect("no-op move then update");
        assert_eq!(ok.applied, 2);
        assert!(!scratch.0.join("noop_mv.txt").exists());
        assert_eq!(
            std::fs::read(scratch.0.join("noop_mv_dst.txt")).unwrap(),
            b"changed\n"
        );

        scratch.file("swap_a.txt", b"A\n");
        scratch.file("swap_b.txt", b"B\n");
        let swap_patch = concat!(
            "*** Begin Patch\n",
            "*** Update File: swap_a.txt\n",
            "*** Move to: swap_tmp.txt\n",
            "*** Update File: swap_b.txt\n",
            "*** Move to: swap_a.txt\n",
            "*** Update File: swap_tmp.txt\n",
            "*** Move to: swap_b.txt\n",
            "*** End Patch"
        );
        let swap_ok =
            run_fs_patch(swap_patch, &launch, DEFAULT_WORK_LIMIT, None).expect("3-way swap");
        assert_eq!(swap_ok.applied, 3);
        assert_eq!(std::fs::read(scratch.0.join("swap_a.txt")).unwrap(), b"B\n");
        assert_eq!(std::fs::read(scratch.0.join("swap_b.txt")).unwrap(), b"A\n");
        assert!(!scratch.0.join("swap_tmp.txt").exists());
    }

    // 6. Symlink parent aliasing (`linkdir/a.txt` then `realdir/a.txt`) + Phase-2 external retarget.
    let real_dir = scratch.0.join("real_alias");
    let alt_dir = scratch.0.join("alt_alias");
    std::fs::create_dir_all(&real_dir).unwrap();
    std::fs::create_dir_all(&alt_dir).unwrap();
    let link_alias = scratch.0.join("link_alias");
    if make_dir_symlink(&real_dir, &link_alias) {
        std::fs::write(real_dir.join("a.txt"), b"v0\n").unwrap();
        std::fs::write(alt_dir.join("a.txt"), b"alt\n").unwrap();
        let alias_chain = concat!(
            "*** Begin Patch\n",
            "*** Update File: link_alias/a.txt\n",
            "@@\n",
            "-v0\n",
            "+v1\n",
            "*** Update File: real_alias/a.txt\n",
            "@@\n",
            "-v1\n",
            "+v2\n",
            "*** End Patch"
        );
        let ok = run_fs_patch(alias_chain, &launch, DEFAULT_WORK_LIMIT, None)
            .expect("aliased parent sections compose");
        assert_eq!(ok.applied, 2);
        assert_eq!(std::fs::read(real_dir.join("a.txt")).unwrap(), b"v2\n");

        let link_clone = link_alias.clone();
        let alt_clone = alt_dir.clone();
        let retarget_hook = TestHooks {
            before_commit: Some(Box::new(move |sec, _p| {
                if sec == 2 {
                    #[cfg(unix)]
                    std::fs::remove_file(&link_clone).unwrap();
                    #[cfg(windows)]
                    std::fs::remove_dir(&link_clone).unwrap();
                    assert!(make_dir_symlink(&alt_clone, &link_clone));
                }
            })),
            ..Default::default()
        };
        let rev_alias = concat!(
            "*** Begin Patch\n",
            "*** Update File: real_alias/a.txt\n",
            "@@\n",
            "-v2\n",
            "+v3\n",
            "*** Update File: link_alias/a.txt\n",
            "@@\n",
            "-v3\n",
            "+v4\n",
            "*** End Patch"
        );
        let err =
            run_fs_patch(rev_alias, &launch, DEFAULT_WORK_LIMIT, Some(&retarget_hook)).unwrap_err();
        assert_eq!(err.code(), "IO");
        assert_eq!(err.receipt.applied, 1);
        assert_eq!(err.receipt.section, Some(2));
        assert_eq!(std::fs::read(real_dir.join("a.txt")).unwrap(), b"v3\n");
        assert_eq!(std::fs::read(alt_dir.join("a.txt")).unwrap(), b"alt\n");
    }
}

#[test]
fn delete_then_add_same_path_replaces_file_cleanly() {
    let scratch = Scratch::new("del-add-same");
    let launch = patch_launch(&scratch.0, None);
    scratch.file("a.txt", b"old\n");

    let del_add = concat!(
        "*** Begin Patch\n",
        "*** Delete File: a.txt\n",
        "*** Add File: a.txt\n",
        "+new\n",
        "*** End Patch"
    );
    let ok = run_fs_patch(del_add, &launch, DEFAULT_WORK_LIMIT, None).expect("delete then add");
    assert_eq!(
        ok,
        PatchData {
            applied: 2,
            added: 1,
            updated: 0,
            deleted: 1,
            moved: 0,
        }
    );
    assert_eq!(std::fs::read(scratch.0.join("a.txt")).unwrap(), b"new\n");

    let del_add_upd = concat!(
        "*** Begin Patch\n",
        "*** Delete File: a.txt\n",
        "*** Add File: a.txt\n",
        "+first\n",
        "*** Update File: a.txt\n",
        "@@\n",
        "-first\n",
        "+second\n",
        "*** End Patch"
    );
    let ok2 = run_fs_patch(del_add_upd, &launch, DEFAULT_WORK_LIMIT, None)
        .expect("delete then add then update");
    assert_eq!(
        ok2,
        PatchData {
            applied: 3,
            added: 1,
            updated: 1,
            deleted: 1,
            moved: 0,
        }
    );
    assert_eq!(std::fs::read(scratch.0.join("a.txt")).unwrap(), b"second\n");
}

#[test]
fn gb18030_added_line_expansion_past_utf8_length_is_leased_and_exact() {
    let scratch = Scratch::new("gb18030-expand");
    let launch = patch_launch(&scratch.0, None);

    // U+0080 is 2 bytes in UTF-8 (0xC2 0x80) and 4 bytes in GB18030 (0x81 0x30 0x81 0x30).
    let added = "\u{0080}".repeat(256);
    assert_eq!(added.len(), 512);
    let (expected_added, _, unmappable) = encoding_rs::GB18030.encode(&added);
    assert!(!unmappable);
    assert_eq!(expected_added.len(), 1024);

    scratch.file("upd.gb18030", b"head\nold\ntail\n");
    let patch = format!(
        "*** Begin Patch\n\
         *** Add File: add.gb18030\n\
         +{added}\n\
         *** Update File: upd.gb18030\n\
         @@\n \
         head\n\
         -old\n\
         +{added}\n \
         tail\n\
         *** End Patch"
    );
    let ok = run_fs_patch_with_encoding(&patch, Some("gb18030"), &launch, DEFAULT_WORK_LIMIT)
        .expect("GB18030 2B->4B expansion succeeds");
    assert_eq!(ok.applied, 2);

    let mut add_expected = expected_added.as_ref().to_vec();
    add_expected.push(b'\n');
    assert_eq!(
        std::fs::read(scratch.0.join("add.gb18030")).unwrap(),
        add_expected
    );

    let mut upd_expected = b"head\n".to_vec();
    upd_expected.extend_from_slice(expected_added.as_ref());
    upd_expected.extend_from_slice(b"\ntail\n");
    assert_eq!(
        std::fs::read(scratch.0.join("upd.gb18030")).unwrap(),
        upd_expected
    );

    // Tight apply pool that accommodates UTF-8 pre-estimate (512 + 12 = 524 bytes plus overhead)
    // but rejects the 1024-byte GB18030 expansion cleanly with Overload and zero leaked lease.
    let parse_pool = BytePool::new(DEFAULT_WORK_LIMIT);
    let mut parse_lease = Lease::empty(&parse_pool);
    let upd_only = format!(
        "*** Begin Patch\n*** Update File: upd.gb18030\n@@\n head\n-old\n+{added}\n tail\n*** End Patch"
    );
    let parsed = parse_patch(&upd_only, &mut parse_lease, DEFAULT_WORK_LIMIT).unwrap();
    let blocks = match &parsed.sections[0].op {
        PatchOp::Update { blocks, .. } => blocks,
        _ => panic!("expected update section"),
    };
    let tight_limit = 960;
    let tight_pool = BytePool::new(tight_limit);
    let mut apply_lease = Lease::empty(&tight_pool);
    let mut work_used = 0usize;
    let mut budget = ApplyBudget {
        work_used: &mut work_used,
        work_limit: DEFAULT_WORK_LIMIT,
        lease: &mut apply_lease,
        memory_limit: tight_limit,
    };
    let err = apply_update_blocks(
        b"head\nold\ntail\n",
        encoding_rs::GB18030,
        blocks,
        false,
        parsed.sections[0].line,
        "upd.gb18030",
        &mut budget,
    )
    .unwrap_err();
    assert_eq!(err.kind, ApplyErrorKind::Overload);
    assert_eq!(apply_lease.bytes(), 0);
    assert_eq!(tight_pool.used(), 0);
}

#[cfg(windows)]
#[test]
fn windows_fold_virtual_key_and_collision_semantics() {
    use super::plan::fold_virtual_key;

    assert_eq!(
        fold_virtual_key(Path::new(r"C:\Dir\FooBar.TXT")),
        fold_virtual_key(Path::new(r"c:\dir\foobar.txt"))
    );
    // 1-to-1 invariant uppercase folds Latin accents (é -> É) while preserving 1-to-many (ß).
    assert_eq!(
        fold_virtual_key(Path::new(r"C:\Dir\café.txt")),
        fold_virtual_key(Path::new(r"C:\Dir\CAFÉ.TXT"))
    );
    assert_ne!(
        fold_virtual_key(Path::new(r"C:\Dir\straße.txt")),
        fold_virtual_key(Path::new(r"C:\Dir\STRASSE.TXT"))
    );

    let scratch = Scratch::new("win-case-collision");
    let launch = patch_launch(&scratch.0, None);
    let dup_add = concat!(
        "*** Begin Patch\n",
        "*** Add File: Same.txt\n",
        "+one\n",
        "*** Add File: SAME.TXT\n",
        "+two\n",
        "*** End Patch"
    );
    let err = run_fs_patch(dup_add, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.section, Some(2));
    assert!(!scratch.0.join("Same.txt").exists());

    // Per-directory NTFS case-sensitive test (runs on Win10 1803+/Win11 when `fsutil` is permitted;
    // skips cleanly on Win7/unprivileged runners where `fsutil setCaseSensitiveInfo` is unavailable).
    let cs_dir = scratch.0.join("ntfs_cs");
    std::fs::create_dir(&cs_dir).unwrap();
    let enabled = std::process::Command::new("fsutil")
        .args(["file", "setCaseSensitiveInfo"])
        .arg(&cs_dir)
        .arg("enable")
        .status()
        .is_ok_and(|s| s.success());
    if enabled {
        let lower = cs_dir.join("a");
        let upper = cs_dir.join("A");
        std::fs::write(&lower, b"lower\n").unwrap();
        std::fs::write(&upper, b"upper\n").unwrap();

        let cs_launch = patch_launch(&cs_dir, None);
        let patch = concat!(
            "*** Begin Patch\n",
            "*** Update File: a\n",
            "@@\n",
            "-lower\n",
            "+updated_lower\n",
            "*** Delete File: A\n",
            "*** End Patch"
        );
        let data = run_fs_patch(patch, &cs_launch, DEFAULT_WORK_LIMIT, None).expect(
            "Update a then Delete A in NTFS case-sensitive dir must preserve a and delete A",
        );
        assert_eq!(data.applied, 2);
        assert_eq!(data.updated, 1);
        assert_eq!(data.deleted, 1);
        assert!(lower.exists(), "`a` must not be deleted by `Delete A`");
        assert_eq!(std::fs::read(&lower).unwrap(), b"updated_lower\n");
        assert!(!upper.exists(), "`A` must be deleted");

        // Updating `a` then deleting non-existent `A` must fail in Phase 1 with applied=0.
        let missing_upper = concat!(
            "*** Begin Patch\n",
            "*** Update File: a\n",
            "@@\n",
            "-updated_lower\n",
            "+again\n",
            "*** Delete File: A\n",
            "*** End Patch"
        );
        let err_missing =
            run_fs_patch(missing_upper, &cs_launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
        assert_eq!(err_missing.receipt.applied, 0);
        assert_eq!(err_missing.receipt.section, Some(2));
        assert_eq!(std::fs::read(&lower).unwrap(), b"updated_lower\n");
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_fold_one_to_one_and_collision_semantics() {
    use super::plan::fold_unicode_bytes;

    assert_eq!(
        fold_unicode_bytes(b"FooBar.TXT", true, true),
        fold_unicode_bytes(b"foobar.txt", true, true)
    );
    // NFD + 1-to-1 folding aligns NFC/NFD pairs and leaves 1-to-many ß distinct from SS.
    assert_eq!(
        fold_unicode_bytes("caf\u{00E9}.txt".as_bytes(), true, true),
        fold_unicode_bytes("CAFE\u{0301}.TXT".as_bytes(), true, true)
    );
    assert_ne!(
        fold_unicode_bytes("stra\u{00DF}e.txt".as_bytes(), true, true),
        fold_unicode_bytes(b"STRASSE.TXT", true, true)
    );

    // Real APFS collision tests (both case-sensitive and case-insensitive APFS are NFD-insensitive).
    let scratch = Scratch::new("macos-apfs-nfd-collision");
    let launch = patch_launch(&scratch.0, None);

    let dup_leaf = concat!(
        "*** Begin Patch\n",
        "*** Add File: caf\u{00E9}.txt\n",
        "+nfc\n",
        "*** Add File: cafe\u{0301}.txt\n",
        "+nfd\n",
        "*** End Patch"
    );
    let err = run_fs_patch(dup_leaf, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(
        err.receipt.applied, 0,
        "APFS NFD leaf collision must fail in Phase 1"
    );
    assert_eq!(err.receipt.section, Some(2));
    assert!(!scratch.0.join("caf\u{00E9}.txt").exists());
    assert!(!scratch.0.join("cafe\u{0301}.txt").exists());

    let dup_missing_dir = concat!(
        "*** Begin Patch\n",
        "*** Add File: caf\u{00E9}/item.txt\n",
        "+one\n",
        "*** Add File: cafe\u{0301}/item.txt\n",
        "+two\n",
        "*** End Patch"
    );
    let err_dir = run_fs_patch(dup_missing_dir, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(
        err_dir.receipt.applied, 0,
        "APFS NFD missing-dir collision must fail in Phase 1"
    );
    assert_eq!(err_dir.receipt.section, Some(2));
    assert!(!scratch.0.join("caf\u{00E9}").exists());

    let dir_vs_file = concat!(
        "*** Begin Patch\n",
        "*** Add File: caf\u{00E9}/item.txt\n",
        "+one\n",
        "*** Add File: cafe\u{0301}\n",
        "+two\n",
        "*** End Patch"
    );
    let err_dvf = run_fs_patch(dir_vs_file, &launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(
        err_dvf.receipt.applied, 0,
        "APFS NFD created-dir vs file collision must fail in Phase 1"
    );
    assert_eq!(err_dvf.receipt.section, Some(2));
    assert!(!scratch.0.join("caf\u{00E9}").exists());
}

#[test]
fn reversed_insert_replace_overlap_attributes_each_role_accurately() {
    let patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: rev.txt\n",
        "@@ a\n",
        "+new\n",
        "@@\n",
        "-a\n",
        "-b\n",
        "+c\n",
        "*** End Patch"
    );
    let err = apply_test(
        "a\nb\n",
        patch,
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("insert at line 1 overlaps replace covering lines 1..=2");
    assert_eq!(err.kind, ApplyErrorKind::EditFailed);
    assert_eq!(
        err.line,
        Some(5),
        "receipt line keeps max of overlapping blocks"
    );
    assert!(
        err.message.contains(
            "patch line 3 inserts at file line 1, inside patch line 5 covering file lines 1..=2"
        ),
        "unexpected overlap message: {}",
        err.message
    );
}

#[test]
fn virtual_key_policy_handles_per_dir_case_sensitivity_and_apfs_nfd() {
    use super::plan::{DirPolicy, build_virtual_path_parts, fold_unicode_bytes};
    use std::ffi::OsStr;

    // Case-sensitive APFS (NFD-insensitive, case-sensitive): NFC and NFD collide, case stays distinct.
    assert_eq!(
        fold_unicode_bytes("caf\u{00E9}".as_bytes(), false, true),
        fold_unicode_bytes("cafe\u{0301}".as_bytes(), false, true)
    );
    assert_ne!(
        fold_unicode_bytes("Caf\u{00E9}".as_bytes(), false, true),
        fold_unicode_bytes("caf\u{00E9}".as_bytes(), false, true)
    );
    // Canonical combining mark order equivalence (NFD).
    assert_eq!(
        fold_unicode_bytes("e\u{0301}\u{0323}".as_bytes(), false, true),
        fold_unicode_bytes("e\u{0323}\u{0301}".as_bytes(), false, true)
    );

    // Case-sensitive parent with case-insensitive new child dirs (NTFS per-directory semantics):
    // direct children `a` vs `A` stay distinct, while leaves inside newly created `sub` fold.
    let ntfs_cs_parent = DirPolicy {
        case_sensitive: Some(true),
        normalization_insensitive: false,
        child_case_sensitive: Some(false),
    };
    let root = Path::new("/cs_dir");
    let (_, key_a, _) = build_virtual_path_parts(root, &[], OsStr::new("a"), ntfs_cs_parent);
    let (_, key_upper_a, _) = build_virtual_path_parts(root, &[], OsStr::new("A"), ntfs_cs_parent);
    assert_ne!(
        key_a, key_upper_a,
        "direct children of a case-sensitive directory must keep distinct keys"
    );

    let (_, sub_lower, _) = build_virtual_path_parts(
        root,
        &[OsStr::new("sub")],
        OsStr::new("leaf.txt"),
        ntfs_cs_parent,
    );
    let (_, sub_upper, _) = build_virtual_path_parts(
        root,
        &[OsStr::new("SUB")],
        OsStr::new("leaf.txt"),
        ntfs_cs_parent,
    );
    assert_ne!(
        sub_lower, sub_upper,
        "first missing subdir under a case-sensitive parent must stay case-sensitive"
    );
    let (_, child_a, _) = build_virtual_path_parts(
        root,
        &[OsStr::new("sub")],
        OsStr::new("Leaf.txt"),
        ntfs_cs_parent,
    );
    let (_, child_b, _) = build_virtual_path_parts(
        root,
        &[OsStr::new("sub")],
        OsStr::new("LEAF.TXT"),
        ntfs_cs_parent,
    );
    assert_eq!(
        child_a, child_b,
        "leaves inside a newly created case-insensitive subdir must fold together"
    );

    // APFS case-sensitive normalization-insensitive missing dir & leaf collision (Unix/macOS).
    #[cfg(unix)]
    {
        let apfs_cs = DirPolicy {
            case_sensitive: Some(true),
            normalization_insensitive: true,
            child_case_sensitive: Some(true),
        };
        let (_, nfc_key, _) = build_virtual_path_parts(
            root,
            &[OsStr::new("caf\u{00E9}")],
            OsStr::new("r\u{00E9}sum\u{00E9}.txt"),
            apfs_cs,
        );
        let (_, nfd_key, _) = build_virtual_path_parts(
            root,
            &[OsStr::new("cafe\u{0301}")],
            OsStr::new("re\u{0301}sume\u{0301}.txt"),
            apfs_cs,
        );
        assert_eq!(nfc_key, nfd_key);
    }
}

#[test]
fn tight_pool_four_adds_then_four_deletes_never_overloads_mid_commit() {
    let scratch = Scratch::new("tight-pool-add-delete-chain");
    let patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: f1.txt\n+one\n",
        "*** Add File: f2.txt\n+two\n",
        "*** Add File: f3.txt\n+three\n",
        "*** Add File: f4.txt\n+four\n",
        "*** Delete File: f1.txt\n",
        "*** Delete File: f2.txt\n",
        "*** Delete File: f3.txt\n",
        "*** Delete File: f4.txt\n",
        "*** End Patch"
    );

    // Binary-search the exact passing pool threshold and verify that EVERY tested limit
    // below it fails in Phase 1 with `applied: 0` (never mid-commit OVERLOAD), while the
    // exact threshold succeeds cleanly with all 8 sections applied.
    let mut lo = 4 * 1024usize;
    let mut hi = 512 * 1024usize;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let launch = patch_launch_with_pool(&scratch.0, mid);
        match run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, None) {
            Ok(data) => {
                assert_eq!(data.applied, 8);
                assert_eq!(data.added, 4);
                assert_eq!(data.deleted, 4);
                hi = mid;
            }
            Err(err) => {
                assert_eq!(
                    err.code(),
                    "OVERLOAD",
                    "unexpected error at pool={mid}: {err}"
                );
                assert_eq!(
                    err.receipt.applied, 0,
                    "tight pool={mid} must fail in Phase 1, never after partial publications"
                );
                for name in ["f1.txt", "f2.txt", "f3.txt", "f4.txt"] {
                    assert!(
                        !scratch.0.join(name).exists(),
                        "no file should remain on Phase-1 OVERLOAD at pool={mid}"
                    );
                }
                lo = mid + 1;
            }
        }
        assert_eq!(launch.memory().used(), 0, "zero leaked bytes at pool={mid}");
    }

    // Confirm the exact passing pool succeeds and 1 byte less fails cleanly at applied=0.
    let ok_launch = patch_launch_with_pool(&scratch.0, lo);
    let ok = run_fs_patch(patch, &ok_launch, DEFAULT_WORK_LIMIT, None).expect("exact pool passes");
    assert_eq!(ok.applied, 8);
    assert_eq!(ok_launch.memory().used(), 0);

    let tight_launch = patch_launch_with_pool(&scratch.0, lo - 1);
    let err = run_fs_patch(patch, &tight_launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err.code(), "OVERLOAD");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(tight_launch.memory().used(), 0);
}

#[test]
fn deep_missing_ancestor_chain_is_compact_and_leased_in_phase1() {
    use super::plan::{
        DirPolicy, DirTrie, TestMapInsertCharge, dir_trie_children_rehash_peak,
        test_leased_hashmap_insert,
    };
    use std::collections::HashMap;
    use std::ffi::OsStr;

    // 1. Direct `DirTrie` 1,793-component test covering the 1,792 -> 3,584 hashbrown rehash
    //    (2,048 + 4,096 raw buckets live simultaneously), deriving thresholds from exact
    //    platform bucket sizes so both 32-bit and 64-bit targets are tested accurately.
    let deep_tail_str = (0..1793).map(|_| "a").collect::<Vec<_>>().join("/");
    let deep_tail = Path::new(&deep_tail_str);
    let policy = DirPolicy {
        case_sensitive: Some(true),
        normalization_insensitive: false,
        child_case_sensitive: Some(true),
    };
    let rehash_peak = dir_trie_children_rehash_peak(1792);
    // Pool strictly below the old+new rehash peak must fail with OutOfMemory BEFORE rehashing.
    let below_rehash_pool = BytePool::new(rehash_peak.saturating_sub(4096));
    let mut below_lease = Lease::empty(&below_rehash_pool);
    let mut below_retained = 0usize;
    let mut below_trie = DirTrie::new();
    let err = below_trie
        .insert_chain(
            OsStr::new("/r"),
            deep_tail,
            policy,
            &mut below_lease,
            &mut below_retained,
            below_rehash_pool.limit(),
        )
        .expect_err("pool below 1,792 -> 3,584 old+new rehash peak must fail");
    assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
    drop(below_trie);
    drop(below_lease);
    assert_eq!(below_rehash_pool.used(), 0);

    // Pool above the rehash peak + edge names (still far below O(depth^2) ~3.6 MiB!) succeeds
    // cleanly and shrinks retained bytes back below the old+new peak.
    let ok_pool = BytePool::new(rehash_peak + 64 * 1024);
    let mut ok_lease = Lease::empty(&ok_pool);
    let mut ok_retained = 0usize;
    let mut ok_trie = DirTrie::new();
    ok_trie
        .insert_chain(
            OsStr::new("/r"),
            deep_tail,
            policy,
            &mut ok_lease,
            &mut ok_retained,
            ok_pool.limit(),
        )
        .expect("compact 1,793-edge DirTrie must succeed once old+new rehash peak fits");
    assert_eq!(ok_lease.bytes(), ok_retained);
    assert!(
        ok_retained < rehash_peak,
        "post-rehash retained bytes ({ok_retained}) must drop old table below peak ({rehash_peak})"
    );
    assert!(ok_trie.contains_path(
        OsStr::new("/r"),
        deep_tail.parent().unwrap(),
        OsStr::new("a"),
        policy,
    ));
    drop(ok_trie);
    drop(ok_lease);
    assert_eq!(ok_pool.used(), 0);

    // 1b. Overwriting an existing key in a full HashMap (len == cap == 3 in hashbrown) must
    //     replace in place via `get_mut` without triggering an uncharged 4->8 bucket rehash.
    let full_pool = BytePool::new(4096);
    let mut full_lease = Lease::empty(&full_pool);
    let mut full_retained = 0usize;
    let mut map: HashMap<String, String> = HashMap::new();
    for k in ["k1", "k2", "k3"] {
        let key = k.to_string();
        let val = "old".to_string();
        let heap = key.capacity() + val.capacity();
        test_leased_hashmap_insert(
            &mut map,
            key,
            val,
            TestMapInsertCharge {
                new_heap: heap,
                replaced_heap: 0,
            },
            &mut full_lease,
            &mut full_retained,
            full_pool.limit(),
        )
        .unwrap();
    }
    let cap_before = map.capacity();
    assert_eq!(map.len(), 3);
    let replaced_heap = map["k2"].capacity();
    let new_val = "updated".to_string();
    let new_heap = new_val.capacity();
    test_leased_hashmap_insert(
        &mut map,
        "k2".to_string(),
        new_val,
        TestMapInsertCharge {
            new_heap,
            replaced_heap,
        },
        &mut full_lease,
        &mut full_retained,
        full_pool.limit(),
    )
    .unwrap();
    assert_eq!(
        map.capacity(),
        cap_before,
        "overwrite on full HashMap must replace in place without rehashing"
    );
    assert_eq!(map["k2"], "updated");
    assert_eq!(full_lease.bytes(), full_retained);
    drop(map);
    drop(full_lease);
    assert_eq!(full_pool.used(), 0);

    // 2. End-to-end `run_fs_patch` with a PATH_MAX-aware missing-dir depth (safe on macOS/FreeBSD
    //    PATH_MAX=1024, Windows MAX_PATH=260, and Linux PATH_MAX=4096).
    let scratch = Scratch::new("deep-missing-trie-lease");
    #[cfg(unix)]
    let max_path = libc::PATH_MAX as usize;
    #[cfg(not(unix))]
    let max_path = 220usize;
    let scratch_len = scratch.0.as_os_str().as_encoded_bytes().len();
    let depth = (max_path.saturating_sub(scratch_len + 48) / 2).clamp(32, 1200);
    let rel_dirs = (0..depth).map(|_| "a").collect::<Vec<_>>().join("/");
    let patch = format!(
        "*** Begin Patch\n*** Add File: {rel_dirs}/f.txt\n+x\n*** Add File: {rel_dirs}\n+dup\n*** End Patch"
    );

    let bounded_launch = patch_launch_with_pool(&scratch.0, 1024 * 1024);
    let err_dup = run_fs_patch(&patch, &bounded_launch, DEFAULT_WORK_LIMIT, None).unwrap_err();
    assert_eq!(err_dup.receipt.applied, 0);
    assert_eq!(err_dup.receipt.section, Some(2));
    assert!(
        err_dup.message().contains("already exists"),
        "expected dir-vs-file collision, got: {}",
        err_dup.message()
    );
    assert!(!scratch.0.join("a").exists());
    assert_eq!(bounded_launch.memory().used(), 0);
}

#[test]
fn thirty_two_adds_then_thirty_two_deletes_pre_sizes_live_table_under_tight_pool() {
    let scratch = Scratch::new("tight-pool-32-adds-32-deletes");
    let mut patch = String::from("*** Begin Patch\n");
    for i in 0..32 {
        patch.push_str(&format!("*** Add File: f{i:02}.txt\n+v{i}\n"));
    }
    for i in 0..32 {
        patch.push_str(&format!("*** Delete File: f{i:02}.txt\n"));
    }
    patch.push_str("*** End Patch");

    let mut lo = 32 * 1024usize;
    let mut hi = 1024 * 1024usize;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let launch = patch_launch_with_pool(&scratch.0, mid);
        match run_fs_patch(&patch, &launch, DEFAULT_WORK_LIMIT, None) {
            Ok(data) => {
                assert_eq!(data.applied, 64);
                assert_eq!(data.added, 32);
                assert_eq!(data.deleted, 32);
                hi = mid;
            }
            Err(err) => {
                assert_eq!(
                    err.code(),
                    "OVERLOAD",
                    "unexpected error at pool={mid}: {err}"
                );
                assert_eq!(
                    err.receipt.applied, 0,
                    "32-Add/32-Delete tight pool={mid} must fail in Phase 1, never mid-commit"
                );
                assert!(!scratch.0.join("f00.txt").exists());
                lo = mid + 1;
            }
        }
        assert_eq!(launch.memory().used(), 0);
    }
    let ok_launch = patch_launch_with_pool(&scratch.0, lo);
    let ok = run_fs_patch(&patch, &ok_launch, DEFAULT_WORK_LIMIT, None).expect("threshold passes");
    assert_eq!(ok.applied, 64);
    assert_eq!(ok_launch.memory().used(), 0);
}

#[test]
fn unknown_case_policy_rejects_ancestor_descendant_and_sibling_aliases() {
    use super::plan::DirPolicy;

    let unknown = DirPolicy {
        case_sensitive: None,
        normalization_insensitive: false,
        child_case_sensitive: None,
    };
    let hooks = TestHooks {
        policy_override: Some(unknown),
        ..Default::default()
    };

    // 1. Sibling alias: `Add a` then `Add A`.
    let s1 = Scratch::new("unknown-case-sibling");
    let l1 = patch_launch(&s1.0, None);
    let p1 = "*** Begin Patch\n*** Add File: a\n+1\n*** Add File: A\n+2\n*** End Patch";
    let e1 = run_fs_patch(p1, &l1, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap_err();
    assert_eq!(e1.receipt.applied, 0);
    assert_eq!(e1.receipt.section, Some(2));
    assert!(e1.message().contains("ambiguous"), "{}", e1.message());
    assert!(!s1.0.join("a").exists());

    // 2. File then different-case descendant: `Add a` then `Add A/child`.
    let s2 = Scratch::new("unknown-case-file-then-dir");
    let l2 = patch_launch(&s2.0, None);
    let p2 = "*** Begin Patch\n*** Add File: a\n+1\n*** Add File: A/child\n+2\n*** End Patch";
    let e2 = run_fs_patch(p2, &l2, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap_err();
    assert_eq!(e2.receipt.applied, 0);
    assert_eq!(e2.receipt.section, Some(2));
    assert!(e2.message().contains("ambiguous"), "{}", e2.message());
    assert!(!s2.0.join("a").exists());

    // 3. Reverse order: `Add a/child` then `Add A`.
    let s3 = Scratch::new("unknown-case-dir-then-file");
    let l3 = patch_launch(&s3.0, None);
    let p3 = "*** Begin Patch\n*** Add File: a/child\n+1\n*** Add File: A\n+2\n*** End Patch";
    let e3 = run_fs_patch(p3, &l3, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap_err();
    assert_eq!(e3.receipt.applied, 0);
    assert_eq!(e3.receipt.section, Some(2));
    assert!(e3.message().contains("ambiguous"), "{}", e3.message());
    assert!(!s3.0.join("a").exists());

    // 4. Nested prefix collision: `Add a/sub/x` then `Add A/sub`.
    let s4 = Scratch::new("unknown-case-nested-prefix");
    let l4 = patch_launch(&s4.0, None);
    let p4 = "*** Begin Patch\n*** Add File: a/sub/x\n+1\n*** Add File: A/sub\n+2\n*** End Patch";
    let e4 = run_fs_patch(p4, &l4, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap_err();
    assert_eq!(e4.receipt.applied, 0);
    assert_eq!(e4.receipt.section, Some(2));
    assert!(e4.message().contains("ambiguous"), "{}", e4.message());
    assert!(!s4.0.join("a").exists());

    // 5. Distinct names still succeed cleanly under Unknown policy.
    let s5 = Scratch::new("unknown-case-distinct");
    let l5 = patch_launch(&s5.0, None);
    let p5 = "*** Begin Patch\n*** Add File: a\n+1\n*** Add File: b/child\n+2\n*** End Patch";
    let ok = run_fs_patch(p5, &l5, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap();
    assert_eq!(ok.applied, 2);
    assert_eq!(std::fs::read(s5.0.join("a")).unwrap(), b"1\n");
    assert_eq!(std::fs::read(s5.0.join("b/child")).unwrap(), b"2\n");
}

#[cfg(unix)]
#[test]
fn retargeted_destination_symlink_between_precheck_and_commit_is_rejected_before_mutation() {
    use std::os::unix::fs::symlink;

    // Case 1: Add through `link/sub/x.txt` followed by Update `other.txt`; retarget `link`
    // from `dir_a` to `dir_b` while `other.txt` is opened in Phase 1. Phase 2 must reject
    // before creating `dir_b/sub` or publishing `dir_b/sub/x.txt`.
    let scratch = Scratch::new("retarget-dest-anchor-add");
    let dir_a = scratch.0.join("dir_a");
    let dir_b = scratch.0.join("dir_b");
    std::fs::create_dir(&dir_a).unwrap();
    std::fs::create_dir(&dir_b).unwrap();
    let link = scratch.0.join("link");
    symlink(&dir_a, &link).unwrap();
    scratch.file("other.txt", b"old\n");

    let link_for_hook = link.clone();
    let dir_b_for_hook = dir_b.clone();
    let hooks = TestHooks {
        before_open: Some(Box::new(move |section, _| {
            if section == 2 {
                std::fs::remove_file(&link_for_hook).unwrap();
                symlink(&dir_b_for_hook, &link_for_hook).unwrap();
            }
        })),
        ..Default::default()
    };
    let launch = patch_launch(&scratch.0, None);
    let add_patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: link/sub/x.txt\n",
        "+secret\n",
        "*** Update File: other.txt\n",
        "@@\n",
        "-old\n",
        "+new\n",
        "*** End Patch"
    );
    let err = run_fs_patch(add_patch, &launch, DEFAULT_WORK_LIMIT, Some(&hooks)).unwrap_err();
    assert_eq!(err.code(), "IO");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.section, Some(1));
    assert!(!dir_a.join("sub").exists(), "dir_a must not be mutated");
    assert!(
        !dir_b.join("sub").exists(),
        "dir_b must not receive mkdir or file"
    );
    assert_eq!(
        std::fs::read(scratch.0.join("other.txt")).unwrap(),
        b"old\n"
    );

    // Case 2: Move with content update `src.txt -> link/sub/moved.txt` followed by Update
    // `other.txt`; retarget `link` from `dir_a` to `dir_b` while `other.txt` opens. Phase 2
    // must reject BEFORE `mkdir` AND BEFORE saving `src.txt` (`source_updated == false`).
    let scratch2 = Scratch::new("retarget-dest-anchor-move");
    let dir_a2 = scratch2.0.join("dir_a");
    let dir_b2 = scratch2.0.join("dir_b");
    std::fs::create_dir(&dir_a2).unwrap();
    std::fs::create_dir(&dir_b2).unwrap();
    let link2 = scratch2.0.join("link");
    symlink(&dir_a2, &link2).unwrap();
    scratch2.file("src.txt", b"orig\n");
    scratch2.file("other.txt", b"old\n");

    let link2_hook = link2.clone();
    let dir_b2_hook = dir_b2.clone();
    let hooks2 = TestHooks {
        before_open: Some(Box::new(move |section, _| {
            if section == 2 {
                std::fs::remove_file(&link2_hook).unwrap();
                symlink(&dir_b2_hook, &link2_hook).unwrap();
            }
        })),
        ..Default::default()
    };
    let launch2 = patch_launch(&scratch2.0, None);
    let move_patch = concat!(
        "*** Begin Patch\n",
        "*** Update File: src.txt\n",
        "*** Move to: link/sub/moved.txt\n",
        "@@\n",
        "-orig\n",
        "+edited\n",
        "*** Update File: other.txt\n",
        "@@\n",
        "-old\n",
        "+new\n",
        "*** End Patch"
    );
    let err2 = run_fs_patch(move_patch, &launch2, DEFAULT_WORK_LIMIT, Some(&hooks2)).unwrap_err();
    assert_eq!(err2.code(), "IO");
    assert_eq!(err2.receipt.applied, 0);
    assert!(
        !err2.receipt.source_updated,
        "src must not be saved before anchor check"
    );
    assert_eq!(
        std::fs::read(scratch2.0.join("src.txt")).unwrap(),
        b"orig\n"
    );
    assert!(
        !dir_b2.join("sub").exists(),
        "dir_b2 must not receive mkdir or moved file"
    );
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn large_xattr_update_headroom_prevents_mid_commit_overload() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let scratch = Scratch::new("xattr-headroom");
    let target = scratch.file("target.txt", b"before\n");
    let c_path = CString::new(target.as_os_str().as_bytes()).unwrap();
    let name = c"user.fastexec_headroom";
    // Try 48 KiB first (XFS/btrfs/ext4 ea_inode), falling back to 3500 B (standard 4 KiB ext4).
    let mut chosen = None;
    for size in [48 * 1024, 32 * 1024, 3500, 2048] {
        let candidate = vec![b'x'; size];
        // SAFETY: NUL-terminated path & attr name; `candidate` owns `size` bytes.
        let rc = unsafe {
            libc::setxattr(
                c_path.as_ptr(),
                name.as_ptr(),
                candidate.as_ptr().cast(),
                candidate.len(),
                0,
            )
        };
        if rc == 0 {
            chosen = Some(candidate);
            break;
        }
    }
    let Some(val) = chosen else {
        // Skip gracefully only if the test filesystem returns ENOTSUP for all user xattrs.
        return;
    };
    let opened = std::fs::File::open(&target).unwrap();
    let measured =
        crate::files::write::measure_file_metadata_scratch(&opened, &BytePool::new(1024 * 1024))
            .unwrap();
    assert!(
        measured >= val.len() + 4096,
        "measured scratch {measured} must cover xattr value len {}",
        val.len()
    );
    drop(opened);

    let patch = concat!(
        "*** Begin Patch\n",
        "*** Add File: first.txt\n",
        "+created\n",
        "*** Update File: target.txt\n",
        "@@\n",
        "-before\n",
        "+after\n",
        "*** End Patch"
    );

    let mut lo = 8 * 1024usize;
    let mut hi = 512 * 1024usize;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        // Reset target & remove first.txt before each probe.
        let _ = std::fs::remove_file(scratch.0.join("first.txt"));
        std::fs::write(&target, b"before\n").unwrap();
        // Re-apply xattr in case write recreated or preserved it.
        // SAFETY: valid path, name, and 48 KiB value buffer.
        assert_eq!(
            unsafe {
                libc::setxattr(
                    c_path.as_ptr(),
                    name.as_ptr(),
                    val.as_ptr().cast(),
                    val.len(),
                    0,
                )
            },
            0
        );
        let launch = patch_launch_with_pool(&scratch.0, mid);
        match run_fs_patch(patch, &launch, DEFAULT_WORK_LIMIT, None) {
            Ok(data) => {
                assert_eq!(data.applied, 2);
                hi = mid;
            }
            Err(err) => {
                assert_eq!(
                    err.code(),
                    "OVERLOAD",
                    "unexpected error at pool={mid}: {err}"
                );
                assert_eq!(
                    err.receipt.applied, 0,
                    "large xattr update must fail in Phase 1 at pool={mid}, never after Add"
                );
                assert!(
                    !scratch.0.join("first.txt").exists(),
                    "first.txt must not be published when Phase 2 lacks xattr headroom"
                );
                lo = mid + 1;
            }
        }
        assert_eq!(launch.memory().used(), 0);
    }
}

#[test]
fn commit_budget_reserves_large_metadata_scratch_across_multi_step_updates() {
    use super::plan::{TestStepCost, test_estimate_commit_budget};
    use std::collections::HashMap;

    let mut origin_meta = HashMap::new();
    origin_meta.insert(1usize, 64 * 1024);
    let steps = vec![
        TestStepCost::Add {
            slot: 0,
            named_len: 32,
            parent_named_len: 24,
            canonical_len: 32,
            canonical_parent_len: 24,
            anc_named_len: 24,
            anc_canonical_len: 24,
            dir_default_scratch: 16 * 1024,
            keep_live: true,
        },
        TestStepCost::Update {
            slot: 1,
            parent_named_len: 24,
            canonical_parent_len: 24,
            keep_live: false,
        },
        TestStepCost::Delete {
            slot: 0,
            parent_named_len: 24,
            canonical_parent_len: 24,
        },
    ];
    let budget = test_estimate_commit_budget(&origin_meta, &steps).unwrap();
    #[cfg(unix)]
    let min_retained = (libc::PATH_MAX as usize).max(128);
    #[cfg(not(unix))]
    let min_retained = 128usize;
    assert!(
        budget.0 >= 64 * 1024 + min_retained,
        "budget {} must cover retained Add destination plus 64 KiB Update metadata scratch",
        budget.0
    );
    assert_eq!(
        budget.1, 1,
        "one kept Add requires one Phase-2 live insert slot"
    );
}

#[test]
fn plan_add_large_line_plus_many_empty_lines_preallocates_without_quadratic_copy() {
    let scratch = Scratch::new("add-prereserve-tight-pool");
    let mut patch = String::with_capacity(2 * 1024 * 1024 + 100_000);
    patch.push_str("*** Begin Patch\n*** Add File: big.txt\n+");
    for _ in 0..(2 * 1024 * 1024) {
        patch.push('a');
    }
    patch.push('\n');
    for _ in 0..20_000 {
        patch.push_str("+\n");
    }
    patch.push_str("*** End Patch");

    // Pool fits the ~2.02 MiB encoded payload + parse/plan/commit overhead, while strictly
    // excluding 2x doubling (~4.04 MiB alongside the 2.02 MiB buffer).
    let launch = patch_launch_with_pool(&scratch.0, 3 * 1024 * 1024);
    let data = run_fs_patch(&patch, &launch, DEFAULT_WORK_LIMIT, None)
        .expect("pre-reserved Add must succeed cleanly in a tight pool");
    assert_eq!(data.applied, 1);
    assert_eq!(data.added, 1);
    let written = std::fs::read(scratch.0.join("big.txt")).unwrap();
    assert_eq!(written.len(), 2 * 1024 * 1024 + 1 + 20_000);
    assert_eq!(launch.memory().used(), 0);
}
