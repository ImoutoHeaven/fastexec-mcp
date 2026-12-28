//! Bounded YAML 1.2 parsing shared by JavaScript and Python codemode engines.

use serde_json::Value;
use serde_saphyr::{DuplicateKeyPolicy, Error, MergeKeyPolicy, NonFiniteFloatPolicy, Options};
use std::fmt;

/// Maximum raw YAML input length accepted by `parse_yaml_one` and `parse_yaml_all`.
pub(crate) const MAX_YAML_INPUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_YAML_DOCUMENTS: usize = 1_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum YamlError {
    /// Input size, document count, budget, or alias replay limit exceeded.
    Limit(String),
    /// Invalid YAML syntax, duplicate key, non-finite float, unsupported tag, or >1 doc in `parse_yaml_one`.
    Syntax(String),
}

impl fmt::Display for YamlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Limit(msg) | Self::Syntax(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for YamlError {}

fn yaml_options(max_documents: usize) -> Options {
    serde_saphyr::options! {
        strict_booleans: true,
        ignore_binary_tag_for_string: true,
        reject_unsupported_tags: true,
        duplicate_keys: DuplicateKeyPolicy::Error,
        merge_keys: MergeKeyPolicy::Merge,
        non_finite_float_policy: NonFiniteFloatPolicy::Reject,
        with_snippet: false,
        budget: serde_saphyr::budget! {
            max_documents: max_documents,
            max_depth: 128,
            flow_nesting_limit: 64,
            max_nodes: 200_000,
            max_events: 500_000,
            max_aliases: 1_000,
            max_anchors: 1_000,
            max_recorded_anchor_events: 10_000,
            max_recorded_anchor_bytes: 4 * 1024 * 1024,
            max_total_scalar_bytes: 16 * 1024 * 1024,
        },
        alias_limits: serde_saphyr::alias_limits! {
            max_total_replayed_events: 100_000,
            max_replay_stack_depth: 16,
            max_alias_expansions_per_anchor: 64,
        },
    }
}

pub(super) fn check_size(input: &str) -> Result<(), YamlError> {
    if input.len() > MAX_YAML_INPUT_BYTES {
        return Err(YamlError::Limit(format!(
            "YAML input exceeds {MAX_YAML_INPUT_BYTES} bytes."
        )));
    }
    Ok(())
}

fn classify_error(err: Error, single_doc: bool) -> YamlError {
    let mut inner = &err;
    while let Error::AliasError { error, .. } | Error::WithSnippet { error, .. } = inner {
        inner = error;
    }
    let message = err.to_string();
    match inner {
        Error::MultipleDocuments { .. } => YamlError::Syntax(message),
        Error::Budget { breach, .. } => {
            if single_doc && matches!(breach, serde_saphyr::budget::BudgetBreach::Documents { .. })
            {
                YamlError::Syntax(message)
            } else {
                YamlError::Limit(message)
            }
        }
        Error::AliasReplayCounterOverflow { .. }
        | Error::AliasReplayLimitExceeded { .. }
        | Error::AliasExpansionLimitExceeded { .. }
        | Error::AliasReplayStackDepthExceeded { .. } => YamlError::Limit(message),
        Error::ExternalMessage { msg, .. }
            if msg
                .to_ascii_lowercase()
                .contains("recursion limit exceeded") =>
        {
            YamlError::Limit(message)
        }
        _ => YamlError::Syntax(message),
    }
}

/// Parses a single YAML 1.2 document into a JSON-compatible value.
/// Empty, whitespace-only, and comment-only inputs return `Value::Null`.
pub(crate) fn parse_yaml_one(input: &str) -> Result<Value, YamlError> {
    check_size(input)?;
    serde_saphyr::from_str_with_options(input, yaml_options(1))
        .map_err(|err| classify_error(err, true))
}

/// Parses a YAML 1.2 stream into a list of JSON-compatible document values.
/// Empty, untagged null-like, and explicit `!!null` documents are skipped per
/// `serde_saphyr::from_multiple_with_options`.
pub(crate) fn parse_yaml_all(input: &str) -> Result<Vec<Value>, YamlError> {
    check_size(input)?;
    serde_saphyr::from_multiple_with_options(input, yaml_options(MAX_YAML_DOCUMENTS))
        .map_err(|err| classify_error(err, false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn empty_whitespace_and_comments() {
        for input in [
            "",
            "   \n\t  ",
            "# comment\n  # another\n",
            "---\n",
            "...\n",
        ] {
            assert_eq!(parse_yaml_one(input).unwrap(), Value::Null);
            assert_eq!(parse_yaml_all(input).unwrap(), Vec::<Value>::new());
        }
        assert_eq!(parse_yaml_all("---\n...\n").unwrap(), Vec::<Value>::new());
        assert_eq!(
            parse_yaml_all("---\na: 1\n---\n\n---\nnull\n---\nb: 2\n").unwrap(),
            vec![json!({ "a": 1 }), json!({ "b": 2 })]
        );
    }

    #[test]
    fn single_and_multi_document() {
        assert_eq!(
            parse_yaml_one("name: app\ncount: 3\n").unwrap(),
            json!({ "name": "app", "count": 3 })
        );
        assert_eq!(
            parse_yaml_all("a: 1\n---\nb: 2\n...\n").unwrap(),
            vec![json!({ "a": 1 }), json!({ "b": 2 })]
        );
        assert!(matches!(
            parse_yaml_one("a: 1\n---\nb: 2\n"),
            Err(YamlError::Syntax(_))
        ));
    }

    #[test]
    fn strict_booleans_keep_yaml11_words_as_strings() {
        let doc = parse_yaml_one("a: true\nb: false\nc: yes\nd: no\ne: on\nf: off\n").unwrap();
        assert_eq!(
            doc,
            json!({ "a": true, "b": false, "c": "yes", "d": "no", "e": "on", "f": "off" })
        );
    }

    #[test]
    fn merge_keys_expand_aliases() {
        let doc = parse_yaml_one(
            "base: &b\n  host: localhost\n  port: 8080\nsvc:\n  <<: *b\n  port: 9090\n",
        )
        .unwrap();
        assert_eq!(doc["svc"], json!({ "host": "localhost", "port": 9090 }));
    }

    #[test]
    fn duplicate_keys_rejected() {
        assert!(matches!(
            parse_yaml_one("a: 1\na: 2\n"),
            Err(YamlError::Syntax(_))
        ));
    }

    #[test]
    fn non_finite_floats_rejected() {
        for raw in ["x: .nan", "x: .inf", "x: -.inf"] {
            assert!(
                matches!(parse_yaml_one(raw), Err(YamlError::Syntax(_))),
                "expected syntax error for {raw}"
            );
        }
    }

    #[test]
    fn unsupported_tags_rejected() {
        assert!(matches!(
            parse_yaml_one("x: !custom foo\n"),
            Err(YamlError::Syntax(_))
        ));
    }

    #[test]
    fn non_scalar_mapping_keys_rejected() {
        assert!(matches!(
            parse_yaml_one("[1, 2]: a\n"),
            Err(YamlError::Syntax(_))
        ));
    }

    #[test]
    fn scalar_mapping_keys_behavior() {
        let doc = parse_yaml_one("1: a\ntrue: b\n").unwrap();
        assert_eq!(doc, json!({ "1": "a", "true": "b" }));
    }

    #[test]
    fn alias_bomb_rejected_as_limit() {
        let bomb = "\
a: &a [\"lol\", \"lol\", \"lol\", \"lol\", \"lol\", \"lol\", \"lol\", \"lol\", \"lol\"]
b: &b [*a, *a, *a, *a, *a, *a, *a, *a, *a]
c: &c [*b, *b, *b, *b, *b, *b, *b, *b, *b]
d: &d [*c, *c, *c, *c, *c, *c, *c, *c, *c]
e: &e [*d, *d, *d, *d, *d, *d, *d, *d, *d]
";
        assert!(matches!(parse_yaml_one(bomb), Err(YamlError::Limit(_))));
    }

    #[test]
    fn nesting_depth_limit_rejected_as_limit() {
        let deep = format!("{}{}", "[".repeat(140), "]".repeat(140));
        assert!(matches!(parse_yaml_one(&deep), Err(YamlError::Limit(_))));
    }

    #[test]
    fn input_size_cap_rejected_as_limit() {
        let oversized = "a".repeat(MAX_YAML_INPUT_BYTES + 1);
        assert!(matches!(
            parse_yaml_one(&oversized),
            Err(YamlError::Limit(_))
        ));
        assert!(matches!(
            parse_yaml_all(&oversized),
            Err(YamlError::Limit(_))
        ));
    }
}
