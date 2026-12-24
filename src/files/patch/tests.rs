use super::super::path::{bounded_path_hint, is_windows_ads_path, is_windows_root_or_share_only};
use super::super::{EditInput, PatchRequest, decode_edit_input};
use super::apply::{ApplyBudget, ApplyErrorKind, apply_update_blocks};
use super::parse::{ParseErrorKind, PatchOp, parse_patch};
use super::{DEFAULT_WORK_LIMIT, MAX_SECTIONS, PatchError, PatchReceipt, patch_core};
use crate::env::{LaunchContext, PATCH};
use crate::files::FileError;
use crate::lease::{BytePool, Lease, Owner};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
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
        original,
        blocks,
        has_move,
        1,
        parsed.sections[0].line,
        "test.txt",
        &mut budget,
    );
    if res.is_err() {
        assert_eq!(apply_lease.bytes(), 0);
    }
    res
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
    assert!(matches!(legacy, EditInput::Legacy(_)));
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
        r#"{"path":"a","path":"b","edits":[]}"#,
        r#"{"path":"a","edits":[],"edits":[]}"#,
        r#"{"path":"a","edits":[{"oldText":"x","oldText":"y","newText":"z"}]}"#,
    ] {
        assert!(
            serde_json::from_str::<EditInput>(raw).is_err(),
            "expected duplicate-key rejection for {raw}"
        );
    }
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
            "*** Begin Patch\n*** Delete File: a\n*** End Patch\n\n",
            ParseErrorKind::Validation,
        ),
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
            "*** Begin Patch\n*** Update File: a\n*** Move to: b\n*** Move to: c\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** Move to: b\n*** End Patch",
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
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n@@\n-x\n+y\n*** End of File\n@@\n-z\n+w\n*** End Patch",
            ParseErrorKind::Validation,
        ),
        (
            "*** Begin Patch\n*** Update File: a\n*** End of File\n*** End Patch",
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
        "dir/foo.txt:ads",
        "C:/dir/foo.txt:ads",
        "C:\\dir:ads\\foo.txt",
        "\\\\?\\C:\\dir\\foo.txt:ads",
        "C:foo.txt",
        ":ads",
    ] {
        assert!(is_windows_ads_path(bad), "expected ADS rejection for {bad}");
    }
    for ok in [
        "foo.txt",
        "dir/foo.txt",
        "C:/dir/foo.txt",
        "C:\\dir\\foo.txt",
        "\\\\?\\C:\\dir\\foo.txt",
        "/c/dir/foo.txt",
    ] {
        assert!(!is_windows_ads_path(ok), "expected valid path for {ok}");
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

    // Out-of-order blocks: second block earlier in file fails not found.
    let out_of_order = apply_test(
        "first\nsecond\n",
        "*** Begin Patch\n*** Update File: t\n-second\n+SECOND\n@@\n-first\n+FIRST\n*** End Patch",
        false,
        DEFAULT_WORK_LIMIT,
        DEFAULT_WORK_LIMIT,
    )
    .expect_err("out-of-order blocks fail");
    assert_eq!(out_of_order.kind, ApplyErrorKind::EditFailed);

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
        "alpha\nmissing\n",
        shared_blocks,
        false,
        1,
        parsed_shared.sections[0].line,
        "test.txt",
        &mut shared_budget,
    )
    .expect_err("shared apply miss");
    assert_eq!(shared_err.kind, ApplyErrorKind::EditFailed);
    assert_eq!(shared_budget.lease.bytes(), parse_baseline);

    let shared_ok = apply_update_blocks(
        "alpha\nbeta\ngamma\n",
        shared_blocks,
        false,
        1,
        parsed_shared.sections[0].line,
        "test.txt",
        &mut shared_budget,
    )
    .expect("shared apply ok");
    assert_eq!(shared_ok, "alpha\nBETA\ngamma\n");
    assert_eq!(
        shared_budget.lease.bytes(),
        parse_baseline + shared_ok.capacity()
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
        },
        Arc::clone(&launch_on),
        None,
        Some(cancel),
        Owner::default(),
    )
    .await;
    let err = cancelled.run(|r| r).expect_err("cancelled");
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
            },
            disabled_launch,
            None,
            None,
            Owner::default(),
        )
        .await;
        let err = rejected.run(|r| r).expect_err("disabled must reject");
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
        },
        Arc::clone(&launch_on),
        None,
        None,
        Owner::default(),
    )
    .await;
    let err = invalid
        .run(|r| r)
        .expect_err("whitespace-only fails grammar");
    assert!(matches!(err.error, FileError::Validation(_)));
    assert_eq!(err.code(), "VALIDATION");
    assert_eq!(err.receipt.applied, 0);
    assert_eq!(err.receipt.line, Some(1));
    assert!(!err.receipt.source_updated);

    let stub = patch_core(
        PatchRequest {
            patch: "*** Begin Patch\n*** Delete File: a.txt\n*** End Patch".into(),
        },
        launch_on,
        None,
        None,
        Owner::default(),
    )
    .await;
    let err = stub.run(|r| r).expect_err("CP1 stub returns Io");
    assert!(matches!(err.error, FileError::Io(_)));
    assert_eq!(err.code(), "IO");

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
