//! The text file tools: `read`, `write` and `edit`, and the path resolution they share.
//!
//! Async core entrypoints run file work on `spawn_blocking` and return typed domain results.
//! Read streams a file and keeps only its output window; write and edit hold the whole file
//! because they rewrite it.

pub(crate) mod edit;
pub(crate) mod encoding;
pub(crate) mod fs_ops;
pub(crate) mod patch;
pub(crate) mod path;
pub(crate) mod read;
pub(crate) mod search;
pub(crate) mod write;

#[cfg(test)]
mod tests;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::{Mutex, MutexGuard};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileError {
    Validation(String),
    NotFound(String),
    Limit(String),
    Overload(String),
    Cancelled(String),
    Io(String),
}

impl FileError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Validation(_) => "VALIDATION",
            Self::NotFound(_) => "NOT_FOUND",
            Self::Limit(_) => "LIMIT",
            Self::Overload(_) => "OVERLOAD",
            Self::Cancelled(_) => "CANCELLED",
            Self::Io(_) => "IO",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Validation(msg)
            | Self::NotFound(msg)
            | Self::Limit(msg)
            | Self::Overload(msg)
            | Self::Cancelled(msg)
            | Self::Io(msg) => msg,
        }
    }

    pub fn into_message(self) -> String {
        match self {
            Self::Validation(msg)
            | Self::NotFound(msg)
            | Self::Limit(msg)
            | Self::Overload(msg)
            | Self::Cancelled(msg)
            | Self::Io(msg) => msg,
        }
    }
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

/// The one lock that serializes write and edit, so a read-modify-write cannot interleave with
/// another one. It is held for the whole blocking operation, never across an await.
static MUTATION: Mutex<()> = Mutex::new(());

pub(super) fn lock() -> MutexGuard<'static, ()> {
    MUTATION
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReadRequest {
    /// Path to the file to read (relative or absolute)
    pub path: String,
    /// Line number to start reading from (1-indexed; negative counts from the end, -1 is the last line)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    /// Maximum number of lines to read (at least 1)
    #[schemars(range(min = 1))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    /// ASCII-compatible WHATWG text encoding (e.g. "utf-8", "gbk", "big5"). Overrides text auto-decode; a valid value does not affect media.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct WriteRequest {
    /// Path to the file to write (relative or absolute)
    pub path: String,
    /// Content to write to the file
    pub content: String,
    /// ASCII-compatible WHATWG encoding (e.g. "gbk"). Default UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct EditRequest {
    /// Path to the file to edit (relative or absolute)
    pub path: String,
    /// One or more targeted replacements. Each edit is matched against the original file, not incrementally. Do not include overlapping or nested edits. If two changes touch the same block or nearby lines, merge them into one edit instead.
    pub edits: Vec<Edit>,
    /// ASCII-compatible WHATWG encoding (e.g. "gbk"). Default UTF-8; never auto-detects.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Debug, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Edit {
    /// Exact text to replace. Must match uniquely (or within startLine..=endLine) unless replaceAll is true, and must not overlap other edits.
    pub old_text: String,
    /// Replacement text for this edit.
    pub new_text: String,
    /// Optional 1-based line range the match must start in (inclusive first line); use it to pick one of several identical matches.
    #[schemars(range(min = 1))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_line: Option<u64>,
    /// Optional 1-based inclusive last line the match must start in.
    #[schemars(range(min = 1))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_line: Option<u64>,
    /// Replace every non-overlapping match in the file (or within startLine..=endLine) instead of requiring a unique match.
    #[schemars(extend("default" = false))]
    #[serde(default, skip_serializing_if = "is_false")]
    pub replace_all: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PatchRequest {
    pub patch: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
}

#[derive(Debug)]
pub enum EditInput {
    Targeted(EditRequest),
    Patch(PatchRequest),
}

impl Serialize for EditInput {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Targeted(request) => request.serialize(serializer),
            Self::Patch(request) => request.serialize(serializer),
        }
    }
}

struct EditInputVisitor;

impl<'de> serde::de::Visitor<'de> for EditInputVisitor {
    type Value = EditInput;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an object with either `patch` or both `path` and `edits`")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        use serde::de::Error;
        let mut patch: Option<String> = None;
        let mut path: Option<String> = None;
        let mut edits: Option<Vec<Edit>> = None;
        let mut encoding: Option<Option<String>> = None;

        while let Some(key) = map.next_key::<std::borrow::Cow<'de, str>>()? {
            match key.as_ref() {
                "patch" => {
                    if patch.is_some() {
                        return Err(M::Error::duplicate_field("patch"));
                    }
                    if path.is_some() || edits.is_some() {
                        return Err(M::Error::custom(
                            "`patch` cannot be combined with `path` or `edits`",
                        ));
                    }
                    patch = Some(map.next_value::<String>()?);
                }
                "path" => {
                    if path.is_some() {
                        return Err(M::Error::duplicate_field("path"));
                    }
                    if patch.is_some() {
                        return Err(M::Error::custom(
                            "`patch` cannot be combined with `path` or `edits`",
                        ));
                    }
                    path = Some(map.next_value::<String>()?);
                }
                "edits" => {
                    if edits.is_some() {
                        return Err(M::Error::duplicate_field("edits"));
                    }
                    if patch.is_some() {
                        return Err(M::Error::custom(
                            "`patch` cannot be combined with `path` or `edits`",
                        ));
                    }
                    edits = Some(map.next_value::<Vec<Edit>>()?);
                }
                "encoding" => {
                    if encoding.is_some() {
                        return Err(M::Error::duplicate_field("encoding"));
                    }
                    encoding = Some(map.next_value::<Option<String>>()?);
                }
                other => {
                    return Err(M::Error::unknown_field(
                        other,
                        &["patch", "path", "edits", "encoding"],
                    ));
                }
            }
        }

        let encoding = encoding.flatten();
        match (patch, path, edits) {
            (Some(patch), None, None) => {
                if patch.is_empty() {
                    return Err(M::Error::custom("`patch` must not be empty"));
                }
                Ok(EditInput::Patch(PatchRequest { patch, encoding }))
            }
            (None, Some(path), Some(edits)) => Ok(EditInput::Targeted(EditRequest {
                path,
                edits,
                encoding,
            })),
            (None, Some(_), None) => Err(M::Error::missing_field("edits")),
            (None, None, Some(_)) => Err(M::Error::missing_field("path")),
            (None, None, None) => Err(M::Error::custom(
                "missing edit arguments: provide either `patch` or both `path` and `edits`",
            )),
            (Some(_), _, _) => Err(M::Error::custom(
                "`patch` cannot be combined with `path` or `edits`",
            )),
        }
    }
}

impl<'de> Deserialize<'de> for EditInput {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(EditInputVisitor)
    }
}

pub fn decode_edit_input(value: serde_json::Value) -> Result<EditInput, String> {
    if !value.is_object() {
        return Err("edit arguments must be a JSON object".into());
    }
    serde_json::from_value(value).map_err(|error| error.to_string())
}
