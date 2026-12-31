//! Read-only filesystem bridge and async `fs` module for the Python (Monty 1.7.0) worker.

use super::python_proto::{
    AsyncResult, HostToWorker, WorkerToHost, read_frame_sync, write_frame_sync,
};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use monty_types::scan::{EntryInfo, ScanEntry, ScanReply};
use monty_types::unstable::{self, MontyNode};
use monty_types::{
    CallArgs, ExcType, ExtFunctionResult, FileMode, ModuleFile, MontyException, MontyFileHandle,
    MontyObject, MontyUuid, ObjectRef, OsFunctionCall, stat_result,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::io::{self, Read, Write};

pub(super) const FS_MODULE_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-fsmod01");
const READ_ONLY_MSG: &str = "Read-only filesystem in codemode; use tools.write or tools.edit.";

// shortcut: <fastexec:fs> adds one stack frame to tracebacks raised inside fs.glob/fs.grep/fs.read_text, switch to direct native ReplFunctionCall cwd inspection if monty exposes a zero-copy ReplFunctionCall::cwd() getter in a future monty release.
const FS_MODULE_SOURCE: &str = r#"def _make_fs():
    import os
    import _fastexec_fs
    _getcwd = os.getcwd
    _glob = _fastexec_fs.glob
    _grep = _fastexec_fs.grep
    _read_text = _fastexec_fs.read_text

    async def glob(*args, **kwargs):
        return await _glob(_getcwd(), *args, **kwargs)

    async def grep(*args, **kwargs):
        return await _grep(_getcwd(), *args, **kwargs)

    async def read_text(*args, **kwargs):
        return await _read_text(_getcwd(), *args, **kwargs)

    return (glob, grep, read_text)

glob, grep, read_text = _make_fs()
_make_fs = None
"#;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FsStatWire {
    kind: String,
    size: u64,
    mtime_ms: Option<f64>,
    #[serde(default)]
    is_symlink: bool,
    mode: u32,
}

#[derive(Deserialize)]
struct DirEntryWire {
    name: String,
}

// `monty_types::scan::{ScanEntry, ScanReply}` do not derive Serialize/Deserialize in 1.7.0.
#[derive(Deserialize)]
struct ScanEntryWire {
    path: String,
    is_dir: bool,
    is_file: bool,
    is_symlink: bool,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum ScanReplyWire {
    Tree { entries: Vec<ScanEntryWire> },
    Matches { matches: Vec<String> },
}

impl From<ScanReplyWire> for ScanReply {
    fn from(wire: ScanReplyWire) -> Self {
        match wire {
            ScanReplyWire::Tree { entries } => Self::Tree(
                entries
                    .into_iter()
                    .map(|e| ScanEntry {
                        path: e.path,
                        info: EntryInfo {
                            is_dir: e.is_dir,
                            is_file: e.is_file,
                            is_symlink: e.is_symlink,
                        },
                    })
                    .collect(),
            ),
            ScanReplyWire::Matches { matches } => Self::Matches(matches),
        }
    }
}

const UNC_PREFIX: &str = "/__fastexec_unc__/";

fn is_windows_drive_path(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 3 && b[0].is_ascii_alphabetic() && b[1] == b':' && matches!(b[2], b'/' | b'\\')
}

fn is_windows_unc_path(s: &str) -> bool {
    s.starts_with(r"\\")
}

/// Maps a host `display_path(cwd)` to an absolute POSIX virtual cwd accepted by Monty.
pub(super) fn virtual_cwd(host_cwd: &str) -> String {
    if host_cwd.is_empty() {
        "/".to_owned()
    } else if let Some(rest) = host_cwd.strip_prefix("//") {
        format!("{UNC_PREFIX}{rest}")
    } else if host_cwd.starts_with('/') {
        host_cwd.to_owned()
    } else {
        format!("/{host_cwd}")
    }
}

fn is_windows_cwd(host_cwd: &str) -> bool {
    is_windows_drive_path(host_cwd) || host_cwd.starts_with("//")
}

/// Reverses Monty's `posix_join(virtual_cwd, path)` for Windows drive and UNC paths.
pub(super) fn translate_os_path(virtual_path: &str, host_cwd: &str) -> String {
    if !is_windows_cwd(host_cwd) {
        return virtual_path.to_owned();
    }
    // Monty strips the trailing slash when the working directory is a drive root.
    if let [b'/', drive, b':'] = virtual_path.as_bytes()
        && drive.is_ascii_alphabetic()
    {
        return format!("{}:/", char::from(*drive));
    }
    let is_win_drive = virtual_path
        .strip_prefix('/')
        .is_some_and(is_windows_drive_path);
    let is_win_unc = virtual_path.starts_with(UNC_PREFIX);
    if !is_win_drive && !is_win_unc {
        return virtual_path.to_owned();
    }
    // Handles `os.chdir("sub")` before an explicit Windows drive or UNC path (`posix_join`).
    let mut embedded = None;
    for (idx, _) in virtual_path.match_indices('/') {
        let rest = &virtual_path[idx + 1..];
        if idx > 0 && (is_windows_drive_path(rest) || is_windows_unc_path(rest)) {
            embedded = Some(rest);
        }
    }
    if let Some(rest) = embedded {
        return rest.to_owned();
    }
    if let Some(rest) = virtual_path.strip_prefix(UNC_PREFIX) {
        format!("//{rest}")
    } else {
        virtual_path[1..].to_owned()
    }
}

pub(super) fn fs_module_file() -> ModuleFile {
    ModuleFile {
        path: "<fastexec:fs>".into(),
        source: FS_MODULE_SOURCE.into(),
    }
}

pub(super) fn native_fs_module() -> MontyObject {
    MontyObject::module(
        "_fastexec_fs",
        FS_MODULE_ID,
        [
            (
                MontyObject::string("glob"),
                MontyObject::async_function("fs.glob", None),
            ),
            (
                MontyObject::string("grep"),
                MontyObject::async_function("fs.grep", None),
            ),
            (
                MontyObject::string("read_text"),
                MontyObject::async_function("fs.read_text", None),
            ),
        ],
    )
}

pub(super) fn is_fs_tool(tool: &str) -> bool {
    matches!(tool, "fs.glob" | "fs.grep" | "fs.readText")
}

pub(super) fn map_fs_error(code: &str, msg: &str) -> MontyException {
    let exc_type = match code {
        "NOT_FOUND" => ExcType::FileNotFoundError,
        "IS_DIR" => ExcType::IsADirectoryError,
        "NOT_DIR" => ExcType::NotADirectoryError,
        "PERMISSION" => ExcType::PermissionError,
        "ENCODING" => ExcType::UnicodeDecodeError,
        "VALIDATION" => ExcType::ValueError,
        "OVERLOAD" => ExcType::MemoryError,
        _ => ExcType::OSError,
    };
    MontyException::new(exc_type, Some(msg.to_owned()))
}

fn read_only_error() -> MontyException {
    MontyException::new(ExcType::PermissionError, Some(READ_ONLY_MSG.into()))
}

fn type_error(msg: impl Into<String>) -> MontyException {
    MontyException::new(ExcType::TypeError, Some(msg.into()))
}

fn value_error(msg: impl Into<String>) -> MontyException {
    MontyException::new(ExcType::ValueError, Some(msg.into()))
}

pub(super) fn json_to_monty(value: Value) -> MontyObject {
    match value {
        Value::Null => MontyObject::none(),
        Value::Bool(b) => MontyObject::bool(b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                MontyObject::int(i)
            } else if let Some(u) = n.as_u64() {
                MontyObject::bigint(u.into())
            } else {
                MontyObject::float(n.as_f64().unwrap_or(0.0))
            }
        }
        Value::String(s) => MontyObject::string(s),
        Value::Array(items) => MontyObject::list(items.into_iter().map(json_to_monty)),
        Value::Object(map) => MontyObject::dict(
            map.into_iter()
                .map(|(k, v)| (MontyObject::string(k), json_to_monty(v))),
        ),
    }
}

fn read_futures_resolved(reader: &mut impl Read) -> io::Result<Vec<AsyncResult>> {
    match read_frame_sync::<HostToWorker>(reader)? {
        Some((HostToWorker::ResolvedEnvelope { call_id }, blob)) => Ok(vec![AsyncResult {
            call_id,
            ok: true,
            envelope_json: Some(
                String::from_utf8(blob)
                    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?,
            ),
            error_code: None,
            error_msg: None,
            task_id: None,
            log_path: None,
        }]),
        Some((HostToWorker::FuturesResolved { results }, _)) => Ok(results),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected FuturesResolved frame",
        )),
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "host closed stdin while awaiting FuturesResolved",
        )),
    }
}

fn as_path_str<'a>(obj: ObjectRef<'a>) -> Option<&'a str> {
    match unstable::node(obj) {
        MontyNode::String(s) | MontyNode::Path(s) => Some(s),
        _ => None,
    }
}

fn expect_str<'a>(obj: ObjectRef<'a>, field: &str) -> Result<&'a str, MontyException> {
    obj.as_str()
        .ok_or_else(|| type_error(format!("{field} must be a str.")))
}

fn expect_opt_str<'a>(obj: ObjectRef<'a>, field: &str) -> Result<Option<&'a str>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    expect_str(obj, field).map(Some)
}

fn expect_path(obj: ObjectRef<'_>, field: &str, host_cwd: &str) -> Result<String, MontyException> {
    as_path_str(obj)
        .map(|path| translate_os_path(path, host_cwd))
        .ok_or_else(|| type_error(format!("{field} must be a str or Path.")))
}

fn expect_opt_path(
    obj: ObjectRef<'_>,
    field: &str,
    host_cwd: &str,
) -> Result<Option<String>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    expect_path(obj, field, host_cwd).map(Some)
}

fn expect_bool(obj: ObjectRef<'_>, field: &str) -> Result<bool, MontyException> {
    obj.as_bool()
        .ok_or_else(|| type_error(format!("{field} must be a bool.")))
}

fn expect_opt_bool(obj: ObjectRef<'_>, field: &str) -> Result<Option<bool>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    expect_bool(obj, field).map(Some)
}

fn expect_usize(obj: ObjectRef<'_>, field: &str) -> Result<usize, MontyException> {
    if obj.as_bool().is_some() {
        return Err(type_error(format!("{field} must be an int.")));
    }
    let val = obj
        .as_int()
        .ok_or_else(|| type_error(format!("{field} must be an int.")))?;
    if val < 0 {
        return Err(value_error(format!("{field} must be non-negative.")));
    }
    usize::try_from(val).map_err(|_| value_error(format!("{field} is out of range.")))
}

fn expect_opt_usize(obj: ObjectRef<'_>, field: &str) -> Result<Option<usize>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    expect_usize(obj, field).map(Some)
}

fn expect_opt_str_list(
    obj: ObjectRef<'_>,
    field: &str,
) -> Result<Option<Vec<String>>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    if !matches!(obj.type_name(), "list" | "tuple") {
        return Err(type_error(format!(
            "{field} must be a list or tuple of str."
        )));
    }
    let items = obj.items().unwrap_or_default();
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let s = item
            .as_str()
            .ok_or_else(|| type_error(format!("{field} items must be str.")))?;
        out.push(s.to_owned());
    }
    Ok(Some(out))
}

fn expect_opt_str_or_list(
    obj: ObjectRef<'_>,
    field: &str,
) -> Result<Option<Value>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    if let Some(s) = obj.as_str() {
        return Ok(Some(Value::String(s.to_owned())));
    }
    if matches!(obj.type_name(), "list" | "tuple") {
        let items = obj.items().unwrap_or_default();
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let s = item
                .as_str()
                .ok_or_else(|| type_error(format!("{field} items must be str.")))?;
            out.push(s.to_owned());
        }
        return Ok(Some(json!(out)));
    }
    Err(type_error(format!(
        "{field} must be a str, list, or tuple of str."
    )))
}

fn expect_opt_path_or_list(
    obj: ObjectRef<'_>,
    field: &str,
    host_cwd: &str,
) -> Result<Option<Value>, MontyException> {
    if obj.type_name() == "NoneType" {
        return Ok(None);
    }
    if let Some(p) = as_path_str(obj) {
        return Ok(Some(Value::String(translate_os_path(p, host_cwd))));
    }
    if matches!(obj.type_name(), "list" | "tuple") {
        let items = obj.items().unwrap_or_default();
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            out.push(Value::String(expect_path(item, field, host_cwd)?));
        }
        return Ok(Some(Value::Array(out)));
    }
    Err(type_error(format!(
        "{field} must be a str, Path, or list/tuple of str or Path."
    )))
}

fn translate_fs_cwd(vcwd: &str, host_cwd: &str) -> String {
    // Monty joins chdir("D:/") onto the virtual cwd and strips the final slash.
    // Only restore it for the normalized cwd, leaving drive-relative arguments alone.
    if is_windows_cwd(host_cwd)
        && let [.., b'/', drive, b':'] = vcwd.as_bytes()
        && drive.is_ascii_alphabetic()
    {
        return format!("{}:/", char::from(*drive));
    }
    translate_os_path(vcwd, host_cwd)
}

/// Parses Python arguments for `fs.glob`, `fs.grep`, and `fs.read_text` into `(wire_tool, args_json, cwd_override)`.
pub(super) fn build_fs_async_call(
    name: &str,
    args: &CallArgs,
    initial_vcwd: &str,
    host_cwd: &str,
) -> Result<(String, String, Option<String>), MontyException> {
    let mut iter = args.args();
    let vcwd_obj = iter
        .next()
        .ok_or_else(|| type_error(format!("{name}() missing internal virtual cwd argument.")))?;
    let vcwd = expect_str(vcwd_obj, "virtual cwd")?;
    let pos_args: Vec<_> = iter.collect();
    let (tool, map) = match name {
        "fs.glob" => ("fs.glob", parse_glob_args(&pos_args, args, host_cwd)?),
        "fs.grep" => ("fs.grep", parse_grep_args(&pos_args, args, host_cwd)?),
        "fs.read_text" => (
            "fs.readText",
            parse_read_text_args(&pos_args, args, host_cwd)?,
        ),
        _ => return Err(type_error(format!("Unknown fs function: {name}"))),
    };
    let cwd_override = (vcwd != initial_vcwd).then(|| translate_fs_cwd(vcwd, host_cwd));
    let json =
        serde_json::to_string(&Value::Object(map)).map_err(|err| value_error(err.to_string()))?;
    Ok((tool.to_owned(), json, cwd_override))
}

fn parse_glob_args(
    pos_args: &[ObjectRef<'_>],
    args: &CallArgs,
    host_cwd: &str,
) -> Result<Map<String, Value>, MontyException> {
    if pos_args.len() > 1 {
        return Err(type_error(
            "fs.glob() takes at most 1 positional argument (pattern).",
        ));
    }
    let mut map = Map::new();
    let mut has_pattern = false;
    if let Some(first) = pos_args.first() {
        has_pattern = true;
        if let Some(pat) = expect_opt_str_or_list(*first, "pattern")? {
            map.insert("pattern".into(), pat);
        }
    }
    for (k, v) in args.kwargs() {
        let key = expect_str(k, "keyword argument name")?;
        match key {
            "pattern" => {
                if has_pattern {
                    return Err(type_error(
                        "fs.glob() got multiple values for argument 'pattern'.",
                    ));
                }
                has_pattern = true;
                if let Some(pat) = expect_opt_str_or_list(v, key)? {
                    map.insert("pattern".into(), pat);
                }
            }
            "path" => {
                if let Some(p) = expect_opt_path(v, key, host_cwd)? {
                    map.insert("path".into(), Value::String(p));
                }
            }
            "gitignore" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("gitignore".into(), Value::Bool(b));
                }
            }
            "hidden" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("hidden".into(), Value::Bool(b));
                }
            }
            "follow_symlinks" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("followSymlinks".into(), Value::Bool(b));
                }
            }
            "max_depth" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxDepth".into(), json!(n));
                }
            }
            "exclude" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("exclude".into(), json!(list));
                }
            }
            "types" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("types".into(), json!(list));
                }
            }
            "types_not" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("typesNot".into(), json!(list));
                }
            }
            "kind" => {
                if let Some(s) = expect_opt_str(v, key)? {
                    map.insert("kind".into(), Value::String(s.to_owned()));
                }
            }
            "max_results" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxResults".into(), json!(n));
                }
            }
            other => {
                return Err(type_error(format!(
                    "fs.glob() got an unexpected keyword argument '{other}'. Valid keyword arguments: pattern, path, gitignore, hidden, follow_symlinks, max_depth, exclude, types, types_not, kind, max_results."
                )));
            }
        }
    }
    Ok(map)
}

fn parse_grep_args(
    pos_args: &[ObjectRef<'_>],
    args: &CallArgs,
    host_cwd: &str,
) -> Result<Map<String, Value>, MontyException> {
    if pos_args.len() > 1 {
        return Err(type_error(
            "fs.grep() takes at most 1 positional argument (pattern).",
        ));
    }
    let mut map = Map::new();
    let mut has_pattern = false;
    if let Some(first) = pos_args.first() {
        has_pattern = true;
        map.insert(
            "pattern".into(),
            Value::String(expect_str(*first, "pattern")?.to_owned()),
        );
    }
    for (k, v) in args.kwargs() {
        let key = expect_str(k, "keyword argument name")?;
        match key {
            "pattern" => {
                if has_pattern {
                    return Err(type_error(
                        "fs.grep() got multiple values for argument 'pattern'.",
                    ));
                }
                has_pattern = true;
                map.insert(
                    "pattern".into(),
                    Value::String(expect_str(v, key)?.to_owned()),
                );
            }
            "path" => {
                if let Some(p) = expect_opt_path_or_list(v, key, host_cwd)? {
                    map.insert("path".into(), p);
                }
            }
            "fixed_strings" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("fixedStrings".into(), Value::Bool(b));
                }
            }
            "case_insensitive" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("caseInsensitive".into(), Value::Bool(b));
                }
            }
            "smart_case" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("smartCase".into(), Value::Bool(b));
                }
            }
            "word" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("word".into(), Value::Bool(b));
                }
            }
            "multiline" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("multiline".into(), Value::Bool(b));
                }
            }
            "mode" => {
                if let Some(s) = expect_opt_str(v, key)? {
                    map.insert("mode".into(), Value::String(s.to_owned()));
                }
            }
            "include" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("include".into(), json!(list));
                }
            }
            "exclude" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("exclude".into(), json!(list));
                }
            }
            "types" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("types".into(), json!(list));
                }
            }
            "types_not" => {
                if let Some(list) = expect_opt_str_list(v, key)? {
                    map.insert("typesNot".into(), json!(list));
                }
            }
            "gitignore" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("gitignore".into(), Value::Bool(b));
                }
            }
            "hidden" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("hidden".into(), Value::Bool(b));
                }
            }
            "follow_symlinks" => {
                if let Some(b) = expect_opt_bool(v, key)? {
                    map.insert("followSymlinks".into(), Value::Bool(b));
                }
            }
            "max_depth" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxDepth".into(), json!(n));
                }
            }
            "encoding" => {
                if let Some(enc) = expect_opt_str(v, key)? {
                    map.insert("encoding".into(), Value::String(enc.to_owned()));
                }
            }
            "context" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("context".into(), json!(n));
                }
            }
            "max_matches" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxMatches".into(), json!(n));
                }
            }
            "max_count" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxCount".into(), json!(n));
                }
            }
            "max_file_bytes" => {
                if let Some(n) = expect_opt_usize(v, key)? {
                    map.insert("maxFileBytes".into(), json!(n));
                }
            }
            other => {
                return Err(type_error(format!(
                    "fs.grep() got an unexpected keyword argument '{other}'. Valid keyword arguments: pattern, path, fixed_strings, case_insensitive, smart_case, word, multiline, mode, include, exclude, types, types_not, gitignore, hidden, follow_symlinks, max_depth, encoding, context, max_matches, max_count, max_file_bytes."
                )));
            }
        }
    }
    if !has_pattern {
        return Err(type_error(
            "fs.grep() missing required argument: 'pattern'.",
        ));
    }
    Ok(map)
}

fn parse_read_text_args(
    pos_args: &[ObjectRef<'_>],
    args: &CallArgs,
    host_cwd: &str,
) -> Result<Map<String, Value>, MontyException> {
    if pos_args.len() > 1 {
        return Err(type_error(
            "fs.read_text() takes at most 1 positional argument (path).",
        ));
    }
    let mut map = Map::new();
    let mut has_path = false;
    if let Some(first) = pos_args.first() {
        has_path = true;
        map.insert(
            "path".into(),
            Value::String(expect_path(*first, "path", host_cwd)?),
        );
    }
    for (k, v) in args.kwargs() {
        let key = expect_str(k, "keyword argument name")?;
        match key {
            "path" => {
                if has_path {
                    return Err(type_error(
                        "fs.read_text() got multiple values for argument 'path'.",
                    ));
                }
                has_path = true;
                map.insert("path".into(), Value::String(expect_path(v, key, host_cwd)?));
            }
            "encoding" => {
                if let Some(enc) = expect_opt_str(v, key)? {
                    map.insert("encoding".into(), Value::String(enc.to_owned()));
                }
            }
            other => {
                return Err(type_error(format!(
                    "fs.read_text() got an unexpected keyword argument '{other}'. Valid keyword arguments: path, encoding."
                )));
            }
        }
    }
    if !has_path {
        return Err(type_error(
            "fs.read_text() missing required argument: 'path'.",
        ));
    }
    Ok(map)
}

fn glob_value_to_monty(value: Value) -> MontyObject {
    let Value::Object(mut obj) = value else {
        return json_to_monty(value);
    };
    let mut out = Vec::with_capacity(9);
    for (camel, snake) in [
        ("root", "root"),
        ("paths", "paths"),
        ("truncated", "truncated"),
        ("truncatedReason", "truncated_reason"),
        ("walkErrors", "walk_errors"),
        ("skippedNonUtf8", "skipped_non_utf8"),
        ("skippedSymlinks", "skipped_symlinks"),
        ("skippedNonRegular", "skipped_non_regular"),
        ("errors", "errors"),
    ] {
        if let Some(v) = obj.remove(camel) {
            out.push((MontyObject::string(snake), json_to_monty(v)));
        }
    }
    MontyObject::dict(out)
}

fn grep_value_to_monty(value: Value) -> MontyObject {
    let Value::Object(mut obj) = value else {
        return json_to_monty(value);
    };
    let matches = match obj.remove("matches") {
        Some(Value::Array(items)) => items
            .into_iter()
            .map(|item| match item {
                Value::Object(mut m) => {
                    let mut pairs = Vec::with_capacity(8);
                    for key in ["path", "line", "column", "text", "before", "after"] {
                        if let Some(v) = m.remove(key) {
                            pairs.push((MontyObject::string(key), json_to_monty(v)));
                        }
                    }
                    if let Some(v) = m.remove("endLine") {
                        pairs.push((MontyObject::string("end_line"), json_to_monty(v)));
                    }
                    if let Some(v) = m.remove("lineTruncated") {
                        pairs.push((MontyObject::string("line_truncated"), json_to_monty(v)));
                    }
                    MontyObject::dict(pairs)
                }
                other => json_to_monty(other),
            })
            .collect(),
        _ => Vec::new(),
    };
    let mut out = vec![(MontyObject::string("matches"), MontyObject::list(matches))];
    for (camel, snake) in [
        ("filesMatched", "files_matched"),
        ("filesScanned", "files_scanned"),
        ("bytesRead", "bytes_read"),
        ("truncated", "truncated"),
        ("skippedBinary", "skipped_binary"),
        ("skippedLarge", "skipped_large"),
        ("skippedEncoding", "skipped_encoding"),
        ("walkErrors", "walk_errors"),
        ("truncatedReason", "truncated_reason"),
        ("skippedNonUtf8", "skipped_non_utf8"),
        ("skippedSymlinks", "skipped_symlinks"),
        ("skippedNonRegular", "skipped_non_regular"),
        ("errors", "errors"),
        ("files", "files"),
        ("counts", "counts"),
    ] {
        if let Some(v) = obj.remove(camel) {
            out.push((MontyObject::string(snake), json_to_monty(v)));
        }
    }
    MontyObject::dict(out)
}

fn unwrap_fs_envelope(item: AsyncResult) -> Result<Value, (String, String)> {
    if !item.ok {
        let code = item.error_code.unwrap_or_else(|| "IO".into());
        let msg = item
            .error_msg
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Filesystem operation failed.".into());
        return Err((code, msg));
    }
    let Some(envelope_json) = item.envelope_json else {
        return Ok(Value::Null);
    };
    let mut envelope: Value = serde_json::from_str(&envelope_json)
        .map_err(|err| ("IO".into(), format!("Invalid fs response JSON: {err}")))?;
    if envelope.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(envelope
            .get_mut("value")
            .map(Value::take)
            .unwrap_or(Value::Null))
    } else {
        let code = envelope
            .get("code")
            .and_then(Value::as_str)
            .unwrap_or("IO")
            .to_owned();
        let msg = envelope
            .get("error")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("Filesystem operation failed.")
            .to_owned();
        Err((code, msg))
    }
}

pub(super) fn convert_fs_async_result(tool: &str, item: AsyncResult) -> ExtFunctionResult {
    match unwrap_fs_envelope(item) {
        Ok(val) => {
            let obj = match tool {
                "fs.glob" => glob_value_to_monty(val),
                "fs.grep" => grep_value_to_monty(val),
                _ => json_to_monty(val),
            };
            ExtFunctionResult::Return(obj)
        }
        Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
    }
}

fn call_host_fs(
    call_id: u32,
    tool: &str,
    args_json: String,
    reader: &mut impl Read,
    writer: &mut impl Write,
) -> io::Result<Result<Value, (String, String)>> {
    write_frame_sync(
        writer,
        &WorkerToHost::StartCall {
            call_id: u64::from(call_id),
            tool: tool.to_owned(),
            args_json,
            cwd: None,
        },
        &[],
    )?;
    write_frame_sync(writer, &WorkerToHost::WaitFutures, &call_id.to_be_bytes())?;
    let results = read_futures_resolved(reader)?;
    let Some(item) = results
        .into_iter()
        .find(|r| r.call_id == u64::from(call_id))
    else {
        return Ok(Err((
            "IO".into(),
            "Host returned no result for filesystem call.".into(),
        )));
    };
    Ok(unwrap_fs_envelope(item))
}

fn decode_value<T: for<'de> Deserialize<'de>>(
    val: Value,
    label: &str,
) -> Result<T, MontyException> {
    serde_json::from_value(val).map_err(|err| {
        MontyException::new(ExcType::OSError, Some(format!("Invalid {label}: {err}")))
    })
}

fn stat_to_monty(s: FsStatWire) -> MontyObject {
    let mtime = s.mtime_ms.unwrap_or(0.0) / 1000.0;
    let mode = i64::from(s.mode);
    let size = i64::try_from(s.size).unwrap_or(i64::MAX);
    let links = if s.kind == "dir" { 2 } else { 1 };
    stat_result(mode, 0, 0, links, 0, 0, size, mtime, mtime, mtime)
}

fn join_child(parent: &str, name: &str) -> String {
    if parent.is_empty() || parent == "." {
        name.to_owned()
    } else if parent.ends_with('/') {
        format!("{parent}{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// Handles all filesystem `OsFunctionCall` variants. Returns `Ok(None)` for non-FS calls.
pub(super) fn handle_os_fs_call(
    call_id: u32,
    os_fn: &OsFunctionCall,
    host_cwd: &str,
    reader: &mut impl Read,
    writer: &mut impl Write,
) -> io::Result<Option<ExtFunctionResult>> {
    match os_fn {
        OsFunctionCall::WriteText(_)
        | OsFunctionCall::AppendText(_)
        | OsFunctionCall::WriteBytes(_)
        | OsFunctionCall::AppendBytes(_)
        | OsFunctionCall::WriteBytesAt(_)
        | OsFunctionCall::CreateExclusive(_)
        | OsFunctionCall::Mkdir(_)
        | OsFunctionCall::Unlink(_)
        | OsFunctionCall::Rmdir(_)
        | OsFunctionCall::Rename(_) => Ok(Some(ExtFunctionResult::Error(read_only_error()))),

        OsFunctionCall::Open(open_args) => {
            if !matches!(open_args.mode, FileMode::Read(false) | FileMode::Read(true)) {
                return Ok(Some(ExtFunctionResult::Error(read_only_error())));
            }
            let host_path = translate_os_path(open_args.path.as_str(), host_cwd);
            let args_json = json!({ "path": host_path, "followSymlinks": true }).to_string();
            let res = call_host_fs(call_id, "fs.stat", args_json, reader, writer)?;
            let ext = match res {
                Ok(val) => match decode_value::<FsStatWire>(val, "fs.stat") {
                    Ok(stat) if stat.kind == "dir" => {
                        ExtFunctionResult::Error(MontyException::new(
                            ExcType::IsADirectoryError,
                            Some(format!("Is a directory: '{}'", open_args.path.as_str())),
                        ))
                    }
                    Ok(stat) if stat.kind != "file" => {
                        ExtFunctionResult::Error(MontyException::new(
                            ExcType::OSError,
                            Some("Cannot open non-regular file.".into()),
                        ))
                    }
                    Ok(_) => ExtFunctionResult::Return(MontyObject::file_handle(MontyFileHandle {
                        path: open_args.path.as_str().to_owned(),
                        mode: open_args.mode,
                        position: 0,
                    })),
                    Err(exc) => ExtFunctionResult::Error(exc),
                },
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::Exists(p)
        | OsFunctionCall::IsFile(p)
        | OsFunctionCall::IsDir(p)
        | OsFunctionCall::IsSymlink(p) => {
            let follow = !matches!(os_fn, OsFunctionCall::IsSymlink(_));
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path, "followSymlinks": follow }).to_string();
            let res = call_host_fs(call_id, "fs.stat", args_json, reader, writer)?;
            let ext = match res {
                Ok(val) => match decode_value::<FsStatWire>(val, "fs.stat") {
                    Ok(stat) => {
                        let matched = match os_fn {
                            OsFunctionCall::Exists(_) => true,
                            OsFunctionCall::IsFile(_) => stat.kind == "file",
                            OsFunctionCall::IsDir(_) => stat.kind == "dir",
                            OsFunctionCall::IsSymlink(_) => stat.is_symlink,
                            _ => false,
                        };
                        ExtFunctionResult::Return(MontyObject::bool(matched))
                    }
                    Err(exc) => ExtFunctionResult::Error(exc),
                },
                Err((code, _)) if code == "NOT_FOUND" => {
                    ExtFunctionResult::Return(MontyObject::bool(false))
                }
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::Stat(p) => {
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path, "followSymlinks": true }).to_string();
            let res = call_host_fs(call_id, "fs.stat", args_json, reader, writer)?;
            let ext = match res {
                Ok(val) => match decode_value::<FsStatWire>(val, "fs.stat") {
                    Ok(stat) => ExtFunctionResult::Return(stat_to_monty(stat)),
                    Err(exc) => ExtFunctionResult::Error(exc),
                },
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::ReadText(p) => {
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path }).to_string();
            let res = call_host_fs(call_id, "fs.readText", args_json, reader, writer)?;
            let ext = match res {
                Ok(Value::String(text)) => ExtFunctionResult::Return(MontyObject::string(text)),
                Ok(_) => ExtFunctionResult::Error(MontyException::new(
                    ExcType::OSError,
                    Some("Invalid fs.readText response.".into()),
                )),
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::ReadBytes(p) => {
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path }).to_string();
            let res = call_host_fs(call_id, "fs.readBytes", args_json, reader, writer)?;
            let ext = match res {
                Ok(Value::String(b64)) => match STANDARD.decode(b64.as_bytes()) {
                    Ok(bytes) => ExtFunctionResult::Return(MontyObject::bytes(bytes)),
                    Err(err) => ExtFunctionResult::Error(MontyException::new(
                        ExcType::OSError,
                        Some(format!("Invalid base64 in fs.readBytes response: {err}")),
                    )),
                },
                Ok(_) => ExtFunctionResult::Error(MontyException::new(
                    ExcType::OSError,
                    Some("Invalid fs.readBytes response.".into()),
                )),
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::Iterdir(p) => {
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path }).to_string();
            let res = call_host_fs(call_id, "fs.readdir", args_json, reader, writer)?;
            let ext = match res {
                Ok(val) => match decode_value::<Vec<DirEntryWire>>(val, "fs.readdir") {
                    Ok(entries) => {
                        let parent = p.as_str();
                        let paths = entries
                            .into_iter()
                            .map(|e| MontyObject::path(join_child(parent, &e.name)));
                        ExtFunctionResult::Return(MontyObject::list(paths))
                    }
                    Err(exc) => ExtFunctionResult::Error(exc),
                },
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::Scan(args) => {
            let mut val = match serde_json::to_value(args) {
                Ok(v) => v,
                Err(err) => {
                    return Ok(Some(ExtFunctionResult::Error(value_error(err.to_string()))));
                }
            };
            if let Some(obj) = val.as_object_mut() {
                let host_path = translate_os_path(args.path.as_str(), host_cwd);
                obj.insert("path".into(), Value::String(host_path));
            }
            let args_json = match serde_json::to_string(&val) {
                Ok(s) => s,
                Err(err) => {
                    return Ok(Some(ExtFunctionResult::Error(value_error(err.to_string()))));
                }
            };
            let res = call_host_fs(call_id, "fs.scan", args_json, reader, writer)?;
            let ext = match res {
                Ok(val) => match decode_value::<ScanReplyWire>(val, "fs.scan") {
                    Ok(wire) => ExtFunctionResult::Return(ScanReply::from(wire).into_object()),
                    Err(exc) => ExtFunctionResult::Error(exc),
                },
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        OsFunctionCall::Resolve(p) | OsFunctionCall::Absolute(p) => {
            let strict = matches!(os_fn, OsFunctionCall::Resolve(_));
            let host_path = translate_os_path(p.as_str(), host_cwd);
            let args_json = json!({ "path": host_path, "strict": strict }).to_string();
            let res = call_host_fs(call_id, "fs.resolve", args_json, reader, writer)?;
            let ext = match res {
                Ok(Value::String(resolved)) => {
                    ExtFunctionResult::Return(MontyObject::path(resolved))
                }
                Ok(_) => ExtFunctionResult::Error(MontyException::new(
                    ExcType::OSError,
                    Some("Invalid fs.resolve response.".into()),
                )),
                Err((code, msg)) => ExtFunctionResult::Error(map_fs_error(&code, &msg)),
            };
            Ok(Some(ext))
        }

        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codemode::python_worker::tests::run_turn_with_host;
    use std::collections::VecDeque;

    fn ok_envelope(call_id: u64, value: Value) -> AsyncResult {
        AsyncResult {
            call_id,
            ok: true,
            envelope_json: Some(json!({ "ok": true, "value": value }).to_string()),
            error_code: None,
            error_msg: None,
            task_id: None,
            log_path: None,
        }
    }

    fn err_envelope(call_id: u64, code: &str, msg: &str) -> AsyncResult {
        AsyncResult {
            call_id,
            ok: false,
            envelope_json: None,
            error_code: Some(code.into()),
            error_msg: Some(msg.into()),
            task_id: None,
            log_path: None,
        }
    }

    #[test]
    fn open_read_and_write_rejection() {
        let mut pending = VecDeque::new();
        let (_prints, res) = run_turn_with_host(
            r#"
with open("a.txt") as f:
    text_data = f.read()
with open("a.bin", "rb") as f:
    bin_data = f.read()
assert text_data == "hello"
assert bin_data == b"\x01\x02\x03"

def expect_err(fn, exc_type):
    try:
        fn()
    except exc_type as e:
        return str(e)
    raise AssertionError(f"expected {exc_type}")

msg = expect_err(lambda: open("a.txt", "w"), PermissionError)
assert "Read-only filesystem" in msg
expect_err(lambda: open("a.txt", "wb"), PermissionError)
expect_err(lambda: open("a.txt", "a"), PermissionError)
expect_err(lambda: open("a.txt", "wb+"), PermissionError)
expect_err(lambda: open("missing.txt"), FileNotFoundError)
expect_err(lambda: open("adir"), IsADirectoryError)
"ok"
"#,
            &[],
            "fs-open",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    let rel = args["path"].as_str().unwrap_or("").trim_start_matches('/');
                    let res = match (tool.as_str(), rel) {
                        ("fs.stat", "a.txt") => ok_envelope(
                            call_id,
                            json!({"kind": "file", "size": 5, "mtimeMs": 1000.0, "readonly": false, "isSymlink": false, "mode": 0o100644}),
                        ),
                        ("fs.stat", "a.bin") => ok_envelope(
                            call_id,
                            json!({"kind": "file", "size": 3, "mtimeMs": 1000.0, "readonly": false, "isSymlink": false, "mode": 0o100644}),
                        ),
                        ("fs.stat", "missing.txt") => err_envelope(call_id, "NOT_FOUND", "missing"),
                        ("fs.stat", "adir") => ok_envelope(
                            call_id,
                            json!({"kind": "dir", "size": 0, "mtimeMs": null, "readonly": false, "isSymlink": false, "mode": 0o040755}),
                        ),
                        ("fs.readText", "a.txt") => ok_envelope(call_id, json!("hello")),
                        ("fs.readBytes", "a.bin") => {
                            ok_envelope(call_id, json!(STANDARD.encode([1u8, 2, 3])))
                        }
                        other => panic!("unexpected call: {other:?}"),
                    };
                    pending.push_back(res);
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn path_read_ops_stat_iterdir_resolve_and_scan() {
        let mut pending = VecDeque::new();
        let (_prints, res) = run_turn_with_host(
            r#"
import os
from pathlib import Path

assert Path("a.txt").read_text() == "hi"
assert Path("a.bin").read_bytes() == b"\xde\xad"
assert Path("a.txt").exists() is True
assert Path("nope").exists() is False
assert Path("a.txt").is_file() is True
assert Path("adir").is_dir() is True
assert Path("link").is_symlink() is True
assert Path("nope").is_symlink() is False

st = Path("a.txt").stat()
assert st.st_size == 2
assert st.st_mtime == 1.5
assert Path("adir").stat().st_size == 8192

entries = sorted(str(p) for p in Path("adir").iterdir())
assert entries == ["adir/one.txt", "adir/sub"]
assert str(Path("a.txt").resolve()) == "/work/a.txt"
assert str(Path("a.txt").absolute()) == "/work/a.txt"

assert [str(p) for p in Path(".").glob("*.rs")] == ["src/main.rs"]
assert [str(p) for p in Path(".").rglob("*.rs")] == ["src/main.rs"]
walked = list(os.walk("."))
assert walked[0][1] == ["src"]
assert walked[0][2] == []
sc = [e.name for e in os.scandir(".")]
assert sc == ["src"]
"ok"
"#,
            &[],
            "fs-path-ops",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    let res = match tool.as_str() {
                        "fs.readText" => ok_envelope(call_id, json!("hi")),
                        "fs.readBytes" => {
                            ok_envelope(call_id, json!(STANDARD.encode([0xde, 0xad])))
                        }
                        "fs.stat" => {
                            match args["path"].as_str().unwrap_or("").trim_start_matches('/') {
                                "a.txt" => ok_envelope(
                                    call_id,
                                    json!({"kind": "file", "size": 2, "mtimeMs": 1500.0, "readonly": false, "isSymlink": false, "mode": 0o100644}),
                                ),
                                "adir" => ok_envelope(
                                    call_id,
                                    json!({"kind": "dir", "size": 8192, "mtimeMs": 2000.0, "readonly": false, "isSymlink": false, "mode": 0o040755}),
                                ),
                                "link" => {
                                    assert_eq!(args["followSymlinks"], false);
                                    ok_envelope(
                                        call_id,
                                        json!({"kind": "symlink", "size": 0, "mtimeMs": null, "readonly": false, "isSymlink": true, "mode": 0o120777}),
                                    )
                                }
                                "nope" => err_envelope(call_id, "NOT_FOUND", "not found"),
                                other => panic!("unexpected stat path: {other}"),
                            }
                        }
                        "fs.readdir" => ok_envelope(
                            call_id,
                            json!([
                                {"name": "one.txt", "kind": "file"},
                                {"name": "sub", "kind": "dir"}
                            ]),
                        ),
                        "fs.resolve" => ok_envelope(call_id, json!("/work/a.txt")),
                        "fs.scan" => {
                            if args.get("pattern").is_some_and(|v| !v.is_null()) {
                                ok_envelope(
                                    call_id,
                                    json!({"type": "matches", "matches": ["src/main.rs"]}),
                                )
                            } else {
                                ok_envelope(
                                    call_id,
                                    json!({
                                        "type": "tree",
                                        "entries": [
                                            {"path": "", "is_dir": true, "is_file": false, "is_symlink": false},
                                            {"path": "src", "is_dir": true, "is_file": false, "is_symlink": false}
                                        ]
                                    }),
                                )
                            }
                        }
                        other => panic!("unexpected tool: {other}"),
                    };
                    pending.push_back(res);
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn write_path_methods_raise_permission_error_with_zero_ipc() {
        let (_prints, res) = run_turn_with_host(
            r#"
from pathlib import Path

def expect_perm(fn):
    try:
        fn()
    except PermissionError as e:
        assert "Read-only filesystem" in str(e)
        return
    raise AssertionError("expected PermissionError")

p = Path("x.txt")
expect_perm(lambda: p.write_text("hi"))
expect_perm(lambda: p.write_bytes(b"hi"))
expect_perm(lambda: Path("newdir").mkdir())
expect_perm(lambda: p.unlink())
expect_perm(lambda: Path("olddir").rmdir())
expect_perm(lambda: p.rename("y.txt"))
"ok"
"#,
            &[],
            "fs-write-reject",
            |msg, _| panic!("write op must emit zero host frames, got {msg:?}"),
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn async_fs_module_glob_grep_read_text_and_snapshot_persistence() {
        let mut pending = VecDeque::new();
        let (_prints1, res1) = run_turn_with_host(
            r#"
from pathlib import Path
import fs

g = await fs.glob("*.rs", path=Path("src"), max_depth=2, exclude=["**/tests/**"])
assert g == {"root": "/work/src", "paths": ["src/main.rs"], "truncated": False}

m = await fs.grep("TODO", path=Path("src"), fixed_strings=True, context=1)
assert m["files_matched"] == 1
assert m["files_scanned"] == 10
assert m["truncated"] is False
assert m["skipped_binary"] == 2
assert m["skipped_large"] == 0
assert m["skipped_encoding"] == 1
assert m["matches"][0]["path"] == "src/main.rs"
assert m["matches"][0]["line_truncated"] is True
assert m["matches"][0]["before"] == ["// prev"]
assert (await fs.grep("absent", mode="count"))["counts"] == []
assert (await fs.grep("absent", mode="files"))["files"] == []

txt = await fs.read_text(Path("gbk.txt"), encoding="gbk")
assert txt == "你好"
saved_path = Path("src")
"t1"
"#,
            &[],
            "fs-mod-1",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    let res = match tool.as_str() {
                        "fs.glob" => {
                            assert_eq!(args["pattern"], "*.rs");
                            assert_eq!(args["path"], "src");
                            assert_eq!(args["maxDepth"], 2);
                            assert_eq!(args["exclude"], json!(["**/tests/**"]));
                            ok_envelope(
                                call_id,
                                json!({"root": "/work/src", "paths": ["src/main.rs"], "truncated": false}),
                            )
                        }
                        "fs.grep" if args["mode"] == "count" => {
                            ok_envelope(call_id, json!({"matches": [], "counts": []}))
                        }
                        "fs.grep" if args["mode"] == "files" => {
                            ok_envelope(call_id, json!({"matches": [], "files": []}))
                        }
                        "fs.grep" => {
                            assert_eq!(args["pattern"], "TODO");
                            assert_eq!(args["path"], "src");
                            assert_eq!(args["fixedStrings"], true);
                            assert_eq!(args["context"], 1);
                            ok_envelope(
                                call_id,
                                json!({
                                    "matches": [{
                                        "path": "src/main.rs",
                                        "line": 7,
                                        "column": 3,
                                        "text": "// TODO",
                                        "before": ["// prev"],
                                        "lineTruncated": true
                                    }],
                                    "filesMatched": 1,
                                    "filesScanned": 10,
                                    "truncated": false,
                                    "skippedBinary": 2,
                                    "skippedLarge": 0,
                                    "skippedEncoding": 1
                                }),
                            )
                        }
                        "fs.readText" => {
                            assert_eq!(args["path"], "gbk.txt");
                            assert_eq!(args["encoding"], "gbk");
                            ok_envelope(call_id, json!("你好"))
                        }
                        other => panic!("unexpected tool: {other}"),
                    };
                    pending.push_back(res);
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        let (t1, snap1) = res1.unwrap();
        assert_eq!(t1.as_deref(), Some("t1"));

        // Turn 2: saved Path & imported fs module survive snapshot restore.
        let (_prints2, res2) = run_turn_with_host(
            r#"
assert str(saved_path) == "src"
res = await fs.read_text(saved_path / "lib.rs")
res
"#,
            &snap1,
            "fs-mod-2",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    ..
                } => {
                    assert_eq!(tool, "fs.readText");
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    assert_eq!(args["path"], "src/lib.rs");
                    pending.push_back(ok_envelope(call_id, json!("pub fn ok() {}")));
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(res2.unwrap().0.as_deref(), Some("pub fn ok() {}"));
    }

    #[test]
    fn fs_error_codes_map_to_python_exceptions() {
        let cases = [
            ("NOT_FOUND", "FileNotFoundError"),
            ("IS_DIR", "IsADirectoryError"),
            ("NOT_DIR", "NotADirectoryError"),
            ("PERMISSION", "PermissionError"),
            ("ENCODING", "UnicodeDecodeError"),
            ("VALIDATION", "ValueError"),
            ("OVERLOAD", "MemoryError"),
            ("LIMIT", "OSError"),
            ("CANCELLED", "OSError"),
            ("IO", "OSError"),
        ];
        for (code, exc_name) in cases {
            let mut pending = VecDeque::new();
            let script = format!(
                r#"
import fs
try:
    await fs.read_text("x.txt")
except {exc_name} as e:
    out = "{exc_name}:" + str(e)
out
"#
            );
            let (_prints, res) = run_turn_with_host(&script, &[], code, |msg, _| match msg {
                WorkerToHost::StartCall { call_id, .. } => {
                    pending.push_back(err_envelope(call_id, code, "boom"));
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            });
            assert_eq!(
                res.unwrap().0.as_deref(),
                Some(format!("{exc_name}:boom").as_str()),
                "code {code} should map to {exc_name}"
            );
        }
    }

    #[test]
    fn fs_arg_validation_rejects_bad_types_and_kwargs() {
        let (_prints, res) = run_turn_with_host(
            r#"
import fs

async def expect_err(fn, exc_type):
    try:
        await fn()
    except exc_type as e:
        return str(e)
    raise AssertionError(f"expected {exc_type}")

await expect_err(lambda: fs.grep(), TypeError)
await expect_err(lambda: fs.read_text(), TypeError)
await expect_err(lambda: fs.grep(None), TypeError)
await expect_err(lambda: fs.read_text(None), TypeError)
for bad_kw in ["root", "cwd", "include", "unknown"]:
    if bad_kw == "root":
        msg = await expect_err(lambda: fs.glob(root="src"), TypeError)
    elif bad_kw == "cwd":
        msg = await expect_err(lambda: fs.glob(cwd="src"), TypeError)
    elif bad_kw == "include":
        msg = await expect_err(lambda: fs.glob(include=["*.rs"]), TypeError)
    else:
        msg = await expect_err(lambda: fs.glob(unknown=1), TypeError)
    assert f"unexpected keyword argument '{bad_kw}'" in msg, msg
    assert "Valid keyword arguments: pattern, path, gitignore, hidden, follow_symlinks, max_depth, exclude, types, types_not, kind, max_results." in msg, msg

msg = await expect_err(lambda: fs.grep("a", unknown=1), TypeError)
assert "Valid keyword arguments: pattern, path, fixed_strings, case_insensitive, smart_case, word, multiline, mode, include, exclude, types, types_not, gitignore, hidden, follow_symlinks, max_depth, encoding, context, max_matches, max_count, max_file_bytes." in msg, msg

msg = await expect_err(lambda: fs.read_text("a", unknown=1), TypeError)
assert "Valid keyword arguments: path, encoding." in msg, msg

await expect_err(lambda: fs.glob(max_depth=-1), ValueError)
await expect_err(lambda: fs.grep("a", context=True), TypeError)
await expect_err(lambda: fs.grep("a", context=-2), ValueError)
await expect_err(lambda: fs.glob(exclude="not-a-list"), TypeError)
"ok"
"#,
            &[],
            "fs-bad-args",
            |msg, _| panic!("invalid args should fail before IPC: {msg:?}"),
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn fs_optional_args_accept_none_as_omitted() {
        let mut pending = VecDeque::new();
        let (_prints, res) = run_turn_with_host(
            r#"
import fs

await fs.glob(
    None,
    path=None,
    gitignore=None,
    hidden=None,
    follow_symlinks=None,
    max_depth=None,
    exclude=None,
    types=None,
    types_not=None,
    kind=None,
    max_results=None,
)
await fs.grep(
    "needle",
    path=None,
    fixed_strings=None,
    case_insensitive=None,
    smart_case=None,
    word=None,
    multiline=None,
    mode=None,
    include=None,
    exclude=None,
    types=None,
    types_not=None,
    gitignore=None,
    hidden=None,
    follow_symlinks=None,
    max_depth=None,
    encoding=None,
    context=None,
    max_matches=None,
    max_count=None,
    max_file_bytes=None,
)
await fs.read_text("a.txt", encoding=None)
"ok"
"#,
            &[],
            "fs-none-args",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    cwd,
                } => {
                    assert!(cwd.is_none(), "unexpected cwd override: {cwd:?}");
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    match tool.as_str() {
                        "fs.glob" => assert_eq!(args, json!({})),
                        "fs.grep" => assert_eq!(args, json!({"pattern": "needle"})),
                        "fs.readText" => assert_eq!(args, json!({"path": "a.txt"})),
                        other => panic!("unexpected tool: {other}"),
                    }
                    let payload = match tool.as_str() {
                        "fs.glob" => json!({"root": "/work", "paths": [], "truncated": false}),
                        "fs.grep" => json!({"matches": []}),
                        _ => json!("hello"),
                    };
                    pending.push_back(ok_envelope(call_id, payload));
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
    }

    #[test]
    fn fs_wrapper_hides_native_module_and_tracks_os_chdir() {
        let mut pending = VecDeque::new();
        let mut seen = Vec::new();
        let (_prints, res) = run_turn_with_host(
            r#"
import os
import fs
from fs import glob, grep, read_text

try:
    import _fastexec_fs
    raise AssertionError("expected ModuleNotFoundError")
except ModuleNotFoundError:
    pass

assert not hasattr(fs, "_os")
assert not hasattr(fs, "_native")
assert fs._make_fs is None

await glob("*.rs")
os.chdir("sub")
await glob("*.rs")
await grep("needle")
await read_text("a.txt")
os.chdir("..")
await read_text("root.txt")
"ok"
"#,
            &[],
            "fs-chdir",
            |msg, _| match msg {
                WorkerToHost::StartCall {
                    call_id,
                    tool,
                    args_json,
                    cwd,
                } => {
                    let args: Value = serde_json::from_str(&args_json).unwrap();
                    let payload = match tool.as_str() {
                        "fs.stat" => {
                            json!({"kind": "dir", "size": 0, "mtimeMs": null, "readonly": false, "isSymlink": false, "mode": 0o040755})
                        }
                        "fs.glob" => json!({"root": "/work", "paths": [], "truncated": false}),
                        "fs.grep" => json!({"matches": []}),
                        _ => json!("ok"),
                    };
                    if tool != "fs.stat" {
                        seen.push((tool.clone(), cwd.clone(), args));
                    }
                    pending.push_back(ok_envelope(call_id, payload));
                    None
                }
                WorkerToHost::WaitFutures => Some(HostToWorker::FuturesResolved {
                    results: pending.drain(..).collect(),
                }),
                other => panic!("unexpected frame: {other:?}"),
            },
        );
        assert_eq!(res.unwrap().0.as_deref(), Some("ok"));
        assert_eq!(
            seen,
            vec![
                ("fs.glob".into(), None, json!({"pattern": "*.rs"})),
                (
                    "fs.glob".into(),
                    Some("/sub".into()),
                    json!({"pattern": "*.rs"})
                ),
                (
                    "fs.grep".into(),
                    Some("/sub".into()),
                    json!({"pattern": "needle"})
                ),
                (
                    "fs.readText".into(),
                    Some("/sub".into()),
                    json!({"path": "a.txt"})
                ),
                ("fs.readText".into(), None, json!({"path": "root.txt"})),
            ]
        );
    }

    #[test]
    fn async_fs_translates_monty_paths_for_windows() {
        for cwd in ["C:/repo", "//server/share/repo"] {
            let root = virtual_cwd(cwd);
            let mut glob = CallArgs::new();
            glob.push_kwarg("path", MontyObject::path(&root));
            assert_eq!(parse_glob_args(&[], &glob, cwd).unwrap()["path"], cwd);

            let mut grep = CallArgs::new();
            grep.push_arg(MontyObject::string("needle"));
            grep.push_kwarg(
                "path",
                MontyObject::list([MontyObject::path(&root), MontyObject::string("src")]),
            );
            let grep_pos: Vec<_> = grep.args().collect();
            assert_eq!(
                parse_grep_args(&grep_pos, &grep, cwd).unwrap()["path"],
                json!([cwd, "src"])
            );

            let mut read = CallArgs::new();
            read.push_arg(MontyObject::path(format!("{root}/file.txt")));
            let read_pos: Vec<_> = read.args().collect();
            assert_eq!(
                parse_read_text_args(&read_pos, &read, cwd).unwrap()["path"],
                format!("{cwd}/file.txt")
            );
        }
        // Windows drive root normalizes identically between initial_vcwd and os.getcwd().
        let vcwd = virtual_cwd("C:/");
        assert_eq!(monty_types::normalize_virtual_path(&vcwd), "/C:");
        assert_eq!(translate_os_path("/C:", "C:/"), "C:/");
        let mut drive_call = CallArgs::new();
        drive_call.push_arg(MontyObject::string("/C:"));
        drive_call.push_arg(MontyObject::string("*.rs"));
        let (_, _, override_root) =
            build_fs_async_call("fs.glob", &drive_call, "/C:", "C:/").unwrap();
        assert_eq!(override_root, None);
        // Embedded Windows drive after os.chdir translates to the target drive path.
        let mut embedded_call = CallArgs::new();
        embedded_call.push_arg(MontyObject::string("/C:/sub/D:/other"));
        embedded_call.push_arg(MontyObject::string("*.rs"));
        let (_, _, override_embedded) =
            build_fs_async_call("fs.glob", &embedded_call, "/C:", "C:/").unwrap();
        assert_eq!(override_embedded.as_deref(), Some("D:/other"));
    }

    #[test]
    fn async_fs_restores_windows_drive_roots_only_for_the_virtual_cwd() {
        for (cwd, dest, expected) in [
            ("C:/repo", "D:/", "D:/"),
            ("//server/share/repo", "D:/dir/..", "D:/"),
            ("/repo", "D:/", "/repo/D:"),
        ] {
            let root = virtual_cwd(cwd);
            let joined = format!("{root}/{dest}");
            let vcwd = monty_types::normalize_virtual_path(&joined);
            let mut call = CallArgs::new();
            call.push_arg(MontyObject::string(vcwd.as_ref()));
            call.push_kwarg("path", MontyObject::string("D:"));
            let (_, args, override_cwd) =
                build_fs_async_call("fs.glob", &call, &root, cwd).unwrap();
            assert_eq!(override_cwd.as_deref(), Some(expected));
            assert_eq!(serde_json::from_str::<Value>(&args).unwrap()["path"], "D:");
        }
    }

    #[test]
    fn virtual_cwd_and_translate_os_path_cover_unix_windows_and_unc() {
        // Empty or root cwd leaves paths untouched.
        assert_eq!(virtual_cwd(""), "/");
        assert_eq!(translate_os_path("/a.txt", ""), "/a.txt");
        assert_eq!(translate_os_path("/a.txt", "/"), "/a.txt");

        // Unix paths stay POSIX.
        assert_eq!(virtual_cwd("/tmp/proj"), "/tmp/proj");
        assert_eq!(
            translate_os_path("/tmp/proj/a.txt", "/tmp/proj"),
            "/tmp/proj/a.txt"
        );
        assert_eq!(translate_os_path("/etc/hosts", "/tmp/proj"), "/etc/hosts");
        assert_eq!(translate_os_path("/C:/data", "/tmp/proj"), "/C:/data");
        assert_eq!(
            translate_os_path("/__fastexec_unc__/dir", "/tmp/proj"),
            "/__fastexec_unc__/dir"
        );

        // Windows drive cwd.
        assert_eq!(virtual_cwd("C:/Users/Eden/proj"), "/C:/Users/Eden/proj");
        assert_eq!(translate_os_path("/C:", "C:/"), "C:/");
        assert_eq!(
            translate_os_path("/C:/Users/Eden/proj/a.txt", "C:/Users/Eden/proj"),
            "C:/Users/Eden/proj/a.txt"
        );
        assert_eq!(
            translate_os_path("/C:/Users/Eden/proj/../b.txt", "C:/Users/Eden/proj"),
            "C:/Users/Eden/proj/../b.txt"
        );
        // Windows explicit drive path joined onto virtual cwd by Monty.
        assert_eq!(
            translate_os_path("/C:/Users/Eden/proj/D:/other.txt", "C:/Users/Eden/proj"),
            "D:/other.txt"
        );
        assert_eq!(
            translate_os_path(r"/C:/Users/Eden/proj/D:\other.txt", "C:/Users/Eden/proj"),
            r"D:\other.txt"
        );
        // Same after `os.chdir("sub")` changes Monty's virtual cwd.
        assert_eq!(
            translate_os_path("/C:/Users/Eden/proj/sub/D:/other.txt", "C:/Users/Eden/proj"),
            "D:/other.txt"
        );
        assert_eq!(
            translate_os_path(
                r"/C:/Users/Eden/proj/sub/\\srv\share\a.txt",
                "C:/Users/Eden/proj"
            ),
            r"\\srv\share\a.txt"
        );
        // Git Bash drive path stays untouched for files::path::resolve on Windows.
        assert_eq!(
            translate_os_path("/d/other.txt", "C:/Users/Eden/proj"),
            "/d/other.txt"
        );
        // Windows UNC cwd and explicit UNC path.
        assert_eq!(
            virtual_cwd("//server/share/dir"),
            "/__fastexec_unc__/server/share/dir"
        );
        assert_eq!(
            translate_os_path(
                "/__fastexec_unc__/server/share/dir/a.txt",
                "//server/share/dir"
            ),
            "//server/share/dir/a.txt"
        );
        assert_eq!(
            translate_os_path(
                r"/C:/Users/Eden/proj/\\server\share\a.txt",
                "C:/Users/Eden/proj"
            ),
            r"\\server\share\a.txt"
        );
    }
}
