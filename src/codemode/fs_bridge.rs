//! Host bridge dispatch for read-only `fs.*` calls shared by JavaScript and Python.
//!
//! Wire shapes (`OkEnvelope { ok: true, value }` on success, `ErrEnvelope { ok: false, code, error }` on error):
//! - `fs.readText`: `{ path, encoding? }` -> `string`
//! - `fs.readBytes`: `{ path }` -> base64 `string` (standard alphabet with padding)
//! - `fs.stat`: `{ path, followSymlinks? }` -> `{ kind, size, mtimeMs, readonly, isSymlink, mode }`
//! - `fs.exists`: `{ path }` -> `bool`
//! - `fs.readdir`: `{ path }` -> `Array<{ name, kind }>`
//! - `fs.resolve`: `{ path, strict? }` -> `string`
//! - `fs.scan`: `{ path, max_depth?, follow_symlinks?, pattern?, case_sensitive?, recurse_symlinks? }`
//!   -> `{ type: "tree", entries: Array<{ path, is_dir, is_file, is_symlink }> }`
//!   | `{ type: "matches", matches: string[] }`
//! - `fs.glob` and `fs.grep` accept `GlobWireArgs` and `GrepWireArgs`. See `files::search`
//!   for the `GlobResult` and `GrepResult` fields, including traversal statistics.

use super::control::{BridgeHandle, ProgramDelivery};
use super::encode::{self, ErrEnvelope, OkEnvelope, ProgramOutcome};
use crate::env::LaunchContext;
use crate::files::fs_ops::{self, FsError, FsErrorKind};
use crate::files::path::{display_path, target_dir_identity, with_path_workspace};
use crate::files::search::{
    self, DEFAULT_GLOB_MAX_RESULTS, DEFAULT_GREP_MAX_FILE_BYTES, DEFAULT_GREP_MAX_MATCHES,
    GlobKind, GlobRequest, GrepMode, GrepRequest, WalkOptions,
};
use crate::lease::{Lease, Owned};
use base64::Engine;
use monty_types::MontyPath;
use monty_types::scan::{EntryInfo, Listing, ScanArgs, ScanReply, ScanSource, collect_scan};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use tokio_util::sync::CancellationToken;

/// Hard entry cap for `fs.scan`; exceeding it returns `FsErrorKind::Limit`.
pub(crate) const MAX_SCAN_ENTRIES: usize = 20_000;
/// Maximum directory depth for `fs.scan` when `max_depth` is `None` (or larger).
pub(crate) const MAX_SCAN_DEPTH: u32 = 64;
const SCAN_CANCEL_INTERVAL: usize = 256;
const MAX_SCAN_STATE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ScanEntryDto {
    pub(crate) path: String,
    pub(crate) is_dir: bool,
    pub(crate) is_file: bool,
    pub(crate) is_symlink: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum ScanReplyDto {
    Tree { entries: Vec<ScanEntryDto> },
    Matches { matches: Vec<String> },
}

impl From<ScanReply> for ScanReplyDto {
    fn from(reply: ScanReply) -> Self {
        match reply {
            ScanReply::Tree(entries) => Self::Tree {
                entries: entries
                    .into_iter()
                    .map(|e| ScanEntryDto {
                        path: e.path,
                        is_dir: e.info.is_dir,
                        is_file: e.info.is_file,
                        is_symlink: e.info.is_symlink,
                    })
                    .collect(),
            },
            ScanReply::Matches(matches) => Self::Matches { matches },
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadTextArgs {
    path: String,
    #[serde(default)]
    encoding: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PathArgs {
    path: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct StatArgs {
    path: String,
    #[serde(default = "default_true")]
    follow_symlinks: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct ResolveArgs {
    path: String,
    #[serde(default = "default_true")]
    strict: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ScanWireArgs {
    path: String,
    #[serde(default)]
    max_depth: Option<u32>,
    #[serde(default)]
    follow_symlinks: bool,
    #[serde(default)]
    pattern: Option<Vec<String>>,
    #[serde(default)]
    case_sensitive: Option<bool>,
    #[serde(default)]
    recurse_symlinks: bool,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(super) enum StringOrVec {
    One(String),
    Many(Vec<String>),
}

impl StringOrVec {
    fn into_vec(self) -> Vec<String> {
        match self {
            Self::One(s) => vec![s],
            Self::Many(v) => v,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct GlobWireArgs {
    #[serde(default)]
    pattern: Option<StringOrVec>,
    #[serde(default)]
    path: Option<String>,
    #[serde(default = "default_true")]
    gitignore: bool,
    #[serde(default)]
    hidden: bool,
    #[serde(default)]
    follow_symlinks: bool,
    #[serde(default)]
    max_depth: Option<usize>,
    #[serde(default)]
    exclude: Vec<String>,
    #[serde(default)]
    types: Vec<String>,
    #[serde(default)]
    types_not: Vec<String>,
    #[serde(default)]
    kind: Option<String>,
    #[serde(default)]
    max_results: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct GrepWireArgs {
    pattern: String,
    #[serde(default)]
    path: Option<StringOrVec>,
    #[serde(default)]
    fixed_strings: bool,
    #[serde(default)]
    case_insensitive: bool,
    #[serde(default)]
    smart_case: bool,
    #[serde(default)]
    word: bool,
    #[serde(default)]
    multiline: bool,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    include: Vec<String>,
    #[serde(default)]
    exclude: Vec<String>,
    #[serde(default)]
    types: Vec<String>,
    #[serde(default)]
    types_not: Vec<String>,
    #[serde(default = "default_true")]
    gitignore: bool,
    #[serde(default)]
    hidden: bool,
    #[serde(default)]
    follow_symlinks: bool,
    #[serde(default)]
    max_depth: Option<usize>,
    #[serde(default)]
    encoding: Option<String>,
    #[serde(default)]
    context: Option<usize>,
    #[serde(default)]
    max_matches: Option<usize>,
    #[serde(default)]
    max_count: Option<usize>,
    #[serde(default)]
    max_file_bytes: Option<usize>,
}

pub(super) enum FsCall {
    ReadText(ReadTextArgs),
    ReadBytes(PathArgs),
    Stat(StatArgs),
    Exists(PathArgs),
    Readdir(PathArgs),
    Resolve(ResolveArgs),
    Scan(ScanWireArgs),
    Glob(GlobWireArgs),
    Grep(GrepWireArgs),
}

impl FsCall {
    pub(super) fn parse(tool: &str, value: serde_json::Value) -> Result<Self, String> {
        let invalid = |err: serde_json::Error| format!("Invalid {tool} arguments: {err}");
        match tool {
            "fs.readText" => serde_json::from_value(value)
                .map(Self::ReadText)
                .map_err(invalid),
            "fs.readBytes" => serde_json::from_value(value)
                .map(Self::ReadBytes)
                .map_err(invalid),
            "fs.stat" => serde_json::from_value(value)
                .map(Self::Stat)
                .map_err(invalid),
            "fs.exists" => serde_json::from_value(value)
                .map(Self::Exists)
                .map_err(invalid),
            "fs.readdir" => serde_json::from_value(value)
                .map(Self::Readdir)
                .map_err(invalid),
            "fs.resolve" => serde_json::from_value(value)
                .map(Self::Resolve)
                .map_err(invalid),
            "fs.scan" => serde_json::from_value(value)
                .map(Self::Scan)
                .map_err(invalid),
            "fs.glob" => serde_json::from_value(value)
                .map(Self::Glob)
                .map_err(invalid),
            "fs.grep" => serde_json::from_value(value)
                .map(Self::Grep)
                .map_err(invalid),
            _ => Err(format!(
                "Unknown fs operation {tool:?}. Available: fs.readText, fs.readBytes, fs.stat, fs.exists, fs.readdir, fs.resolve, fs.scan, fs.glob, fs.grep."
            )),
        }
    }
}

type DirId = (u64, u64, u64);

fn dir_identity(path: &Path) -> Option<DirId> {
    target_dir_identity(path).ok()
}

fn scan_dto_heap_bytes(dto: &ScanReplyDto) -> usize {
    match dto {
        ScanReplyDto::Tree { entries } => entries
            .capacity()
            .saturating_mul(std::mem::size_of::<ScanEntryDto>())
            .saturating_add(entries.iter().map(|e| e.path.capacity()).sum::<usize>()),
        ScanReplyDto::Matches { matches } => matches
            .capacity()
            .saturating_mul(std::mem::size_of::<String>())
            .saturating_add(matches.iter().map(String::capacity).sum::<usize>()),
    }
}

fn entry_info_for(path: &Path) -> Option<EntryInfo> {
    let link_meta = std::fs::symlink_metadata(path).ok()?;
    let is_symlink = link_meta.file_type().is_symlink();
    let (is_dir, is_file) = if is_symlink {
        match std::fs::metadata(path) {
            Ok(target) => (target.file_type().is_dir(), target.file_type().is_file()),
            Err(_) => (false, false),
        }
    } else {
        (
            link_meta.file_type().is_dir(),
            link_meta.file_type().is_file(),
        )
    };
    Some(EntryInfo {
        is_dir,
        is_file,
        is_symlink,
    })
}

struct HostScanSource<'a> {
    root: PathBuf,
    shown_root: String,
    cancel: Option<&'a CancellationToken>,
    visited: usize,
    max_depth: usize,
    check_cycles: bool,
    dir_ids: HashMap<String, DirId>,
    state_bytes: usize,
    lease: Lease,
    pool_limit: usize,
}

impl HostScanSource<'_> {
    fn check_cancelled(&self) -> Result<(), FsError> {
        if self.cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(FsError::cancelled("while scanning directory"));
        }
        Ok(())
    }

    fn resolve_rel(&self, rel: &str) -> PathBuf {
        if rel.is_empty() {
            self.root.clone()
        } else {
            let mut out = self.root.clone();
            for part in rel.split('/') {
                if !part.is_empty() {
                    out.push(part);
                }
            }
            out
        }
    }

    fn is_symlink_cycle(&mut self, dir: &str, full: &Path) -> Result<bool, FsError> {
        if !self.check_cycles || dir.is_empty() {
            return Ok(false);
        }
        let Some(id) = dir_identity(full) else {
            return Ok(false);
        };
        let mut prefix = dir;
        loop {
            let ancestor = match prefix.rsplit_once('/') {
                Some((parent, _)) => parent,
                None => "",
            };
            if self.dir_ids.get(ancestor) == Some(&id) {
                return Ok(true);
            }
            if ancestor.is_empty() {
                break;
            }
            prefix = ancestor;
        }
        let key = dir.to_owned();
        self.charge(
            key.capacity()
                .saturating_add(std::mem::size_of::<(String, DirId)>()),
        )?;
        self.dir_ids.insert(key, id);
        Ok(false)
    }
}

impl ScanSource for HostScanSource<'_> {
    type Error = FsError;

    fn list(&mut self, dir: &str) -> Result<Option<Listing>, Self::Error> {
        self.check_cancelled()?;
        // Monty applies max_depth only to tree scans. Glob selectors call the source directly.
        if dir.split_terminator('/').count() >= self.max_depth {
            return Ok(None);
        }
        let full = self.resolve_rel(dir);
        if self.is_symlink_cycle(dir, &full)? {
            return Ok(None);
        }
        let iter = match std::fs::read_dir(&full) {
            Ok(iter) => iter,
            Err(err) if dir.is_empty() => {
                return Err(fs_ops::map_io_error("scan", &self.shown_root, err));
            }
            Err(_) => return Ok(None),
        };
        let mut scratch = self.lease.split_off(0);
        let mut children = Vec::new();
        for (scanned, item) in iter.enumerate() {
            if scanned.is_multiple_of(SCAN_CANCEL_INTERVAL) {
                self.check_cancelled()?;
            }
            let Ok(entry) = item else {
                continue;
            };
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            let is_symlink = ft.is_symlink();
            let (is_dir, is_file) = if is_symlink {
                match std::fs::metadata(entry.path()) {
                    Ok(target) => (target.file_type().is_dir(), target.file_type().is_file()),
                    Err(_) => (false, false),
                }
            } else {
                (ft.is_dir(), ft.is_file())
            };
            let info = EntryInfo {
                is_dir,
                is_file,
                is_symlink,
            };
            if self.visited.saturating_add(children.len()) >= MAX_SCAN_ENTRIES {
                return Err(FsError::new(
                    FsErrorKind::Limit,
                    format!("Directory scan exceeded the {MAX_SCAN_ENTRIES} entry limit."),
                ));
            }
            if !fs_ops::reserve_dir_entry(&mut children, &mut scratch, MAX_SCAN_ENTRIES) {
                return Err(FsError::overload(
                    self.pool_limit,
                    "while scanning directory",
                ));
            }
            self.charge(name.len())?;
            children.push((name.to_owned(), info));
        }
        children.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        // The Arc slice and its two reference counts coexist with the vector during the move.
        self.charge(std::mem::size_of_val(&children[..]) + 2 * size_of::<usize>())?;
        Ok(Some(Listing::from(children)))
    }

    fn lookup(&mut self, path: &str) -> Result<Option<EntryInfo>, Self::Error> {
        self.check_cancelled()?;
        if path.split_terminator('/').count() > self.max_depth {
            return Ok(None);
        }
        Ok(entry_info_for(&self.resolve_rel(path)))
    }

    fn visit(&mut self) -> Result<(), Self::Error> {
        if self.visited.is_multiple_of(SCAN_CANCEL_INTERVAL) {
            self.check_cancelled()?;
        }
        self.visited += 1;
        if self.visited > MAX_SCAN_ENTRIES {
            return Err(FsError::new(
                FsErrorKind::Limit,
                format!("Directory scan exceeded the {MAX_SCAN_ENTRIES} entry limit."),
            ));
        }
        Ok(())
    }

    fn charge(&mut self, bytes: usize) -> Result<(), Self::Error> {
        let next = self.state_bytes.saturating_add(bytes);
        if next > MAX_SCAN_STATE_BYTES {
            return Err(FsError::new(
                FsErrorKind::Limit,
                format!("Directory scan state exceeded the {MAX_SCAN_STATE_BYTES} byte limit."),
            ));
        }
        if !self.lease.try_resize(next) {
            return Err(FsError::overload(
                self.pool_limit,
                "while scanning directory",
            ));
        }
        self.state_bytes = next;
        Ok(())
    }
}

pub(super) fn scan_dir(
    args: ScanWireArgs,
    launch: &LaunchContext,
    cancel: Option<&CancellationToken>,
) -> Result<(ScanReplyDto, Lease), FsError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(FsError::cancelled("while scanning directory"));
    }
    let prepared = with_path_workspace(&args.path, launch, 0, |_| {
        let resolved = fs_ops::resolve_fs_path(&args.path, launch)?;
        let shown = display_path(&resolved);
        Ok::<_, FsError>((resolved, shown))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    let (root, shown_root) = prepared.value?;

    let meta =
        std::fs::metadata(&root).map_err(|err| fs_ops::map_io_error("scan", &shown_root, err))?;
    if !meta.is_dir() {
        return Err(FsError::new(
            FsErrorKind::NotDir,
            format!("Cannot scan {shown_root}: not a directory."),
        ));
    }

    let max_depth = args.max_depth.unwrap_or(MAX_SCAN_DEPTH).min(MAX_SCAN_DEPTH);
    let scan_args = ScanArgs {
        path: MontyPath::new(args.path),
        max_depth: Some(max_depth),
        follow_symlinks: args.follow_symlinks,
        pattern: args.pattern,
        case_sensitive: args.case_sensitive,
        recurse_symlinks: args.recurse_symlinks,
    };
    let check_cycles = scan_args.follow_symlinks || scan_args.recurse_symlinks;
    let pool = launch.memory();
    let mut source = HostScanSource {
        root,
        shown_root: shown_root.clone(),
        cancel,
        visited: 0,
        max_depth: max_depth as usize,
        check_cycles,
        dir_ids: HashMap::new(),
        state_bytes: 0,
        lease: Lease::empty(pool),
        pool_limit: pool.limit(),
    };
    if check_cycles && let Some(root_id) = dir_identity(&source.root) {
        source.charge(std::mem::size_of::<(String, DirId)>())?;
        source.dir_ids.insert(String::new(), root_id);
    }
    match collect_scan(&scan_args, &mut source)? {
        Some(reply) => {
            source.check_cancelled()?;
            drop(source.dir_ids);
            if let ScanReply::Tree(entries) = &reply {
                // Paths move into the DTO. The conversion may need a second vector.
                let peak = entries.capacity() * size_of::<monty_types::scan::ScanEntry>()
                    + entries.len() * size_of::<ScanEntryDto>()
                    + entries.iter().map(|e| e.path.capacity()).sum::<usize>();
                if !source.lease.try_resize(peak) {
                    return Err(FsError::overload(pool.limit(), "while scanning directory"));
                }
            }
            let dto = ScanReplyDto::from(reply);
            let retained = scan_dto_heap_bytes(&dto);
            if !source.lease.try_resize(retained) {
                return Err(FsError::overload(pool.limit(), "while scanning directory"));
            }
            Ok((dto, source.lease))
        }
        None => Err(FsError::new(
            FsErrorKind::NotFound,
            format!(
                "Cannot scan {shown_root}: {}.",
                io::Error::from(io::ErrorKind::NotFound)
            ),
        )),
    }
}

fn admit_ok<T: Serialize>(
    value: T,
    held: Option<&mut Lease>,
    retained_data: usize,
    launch: &LaunchContext,
    delivery: &ProgramDelivery<'_>,
    cancel: &CancellationToken,
) -> ProgramOutcome {
    let envelope = OkEnvelope {
        ok: true,
        value: &value,
    };
    let admitted = encode::admit_bridge_result(
        &envelope,
        held,
        retained_data,
        launch,
        delivery,
        Some(cancel),
        None,
    );
    drop(value);
    match admitted {
        Ok((text, mut lease)) => {
            lease.shrink_to(text.capacity());
            ProgramOutcome::value(text, lease)
        }
        Err(outcome) => outcome,
    }
}

fn admit_fs_err(
    err: FsError,
    launch: &LaunchContext,
    delivery: &ProgramDelivery<'_>,
) -> ProgramOutcome {
    if err.kind == FsErrorKind::Cancelled {
        return ProgramOutcome::cancelled(err.message);
    }
    let envelope: ErrEnvelope<'_, ()> = ErrEnvelope {
        ok: false,
        code: err.kind.code(),
        error: &err.message,
        result: None,
    };
    let admitted = encode::admit_bridge_result(
        &envelope,
        None,
        err.message.capacity(),
        launch,
        delivery,
        None,
        None,
    );
    drop(err);
    match admitted {
        Ok((text, mut lease)) => {
            lease.shrink_to(text.capacity());
            ProgramOutcome::value(text, lease)
        }
        Err(outcome) => outcome,
    }
}

fn prepare_fs_cwd(raw: &str, launch: &LaunchContext) -> Result<Owned<LaunchContext>, FsError> {
    let prepared = with_path_workspace(raw, launch, 0, |workspace| {
        let dir = fs_ops::resolve_fs_path(raw, launch)?;
        if !workspace.try_resize(dir.capacity()) {
            return Err(FsError::overload(
                launch.memory().limit(),
                "while preparing cwd",
            ));
        }
        Ok(launch.with_cwd(dir))
    })
    .map_err(|msg| FsError::new(FsErrorKind::Overload, msg))?;
    Ok(Owned::new(prepared.value?, prepared.owner))
}

pub(super) fn execute_and_encode(
    call: FsCall,
    cwd_override: Option<&str>,
    launch: &LaunchContext,
    script: &BridgeHandle,
    pending_id: u64,
    cancel: &CancellationToken,
) -> ProgramOutcome {
    let delivery = ProgramDelivery {
        script,
        pending_id,
        is_control: false,
    };
    let effective_launch;
    let launch = if let Some(raw) = cwd_override {
        effective_launch = match prepare_fs_cwd(raw, launch) {
            Ok(prepared) => prepared,
            Err(err) => return admit_fs_err(err, launch, &delivery),
        };
        &effective_launch.value
    } else {
        launch
    };
    match call {
        FsCall::ReadText(args) => {
            match fs_ops::read_text(&args.path, args.encoding.as_deref(), launch, Some(cancel)) {
                Ok((text, mut lease)) => {
                    let cap = text.capacity();
                    admit_ok(text, Some(&mut lease), cap, launch, &delivery, cancel)
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::ReadBytes(args) => {
            // shortcut: base64-over-JSON for fs.readBytes (<= 4 MiB raw), upgrade to raw binary
            // Outcome::Bytes / WorkerToHost blob only if readBytes cap is raised above 16 MiB.
            match fs_ops::read_bytes(&args.path, launch, Some(cancel)) {
                Ok((raw, raw_lease)) => {
                    let enc_len = raw.len().div_ceil(3).saturating_mul(4);
                    let pool = launch.memory();
                    let Some(mut b64_lease) = pool.try_acquire(enc_len.max(16)) else {
                        return admit_fs_err(
                            FsError::overload(pool.limit(), "while encoding file bytes"),
                            launch,
                            &delivery,
                        );
                    };
                    let mut b64 = String::with_capacity(enc_len);
                    base64::engine::general_purpose::STANDARD.encode_string(&raw, &mut b64);
                    drop((raw, raw_lease));
                    let cap = b64.capacity();
                    admit_ok(b64, Some(&mut b64_lease), cap, launch, &delivery, cancel)
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::Stat(args) => match fs_ops::stat(&args.path, args.follow_symlinks, launch) {
            Ok(stat) => admit_ok(stat, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Exists(args) => match fs_ops::exists(&args.path, launch) {
            Ok(exists) => admit_ok(exists, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Readdir(args) => match fs_ops::readdir(&args.path, launch, Some(cancel)) {
            Ok((entries, mut lease)) => {
                let retained = lease.bytes();
                admit_ok(
                    entries,
                    Some(&mut lease),
                    retained,
                    launch,
                    &delivery,
                    cancel,
                )
            }
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Resolve(args) => match fs_ops::resolve(&args.path, args.strict, launch) {
            Ok(resolved) => {
                let retained = resolved.capacity();
                admit_ok(resolved, None, retained, launch, &delivery, cancel)
            }
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Scan(args) => match scan_dir(args, launch, Some(cancel)) {
            Ok((dto, mut lease)) => {
                let retained = lease.bytes();
                admit_ok(dto, Some(&mut lease), retained, launch, &delivery, cancel)
            }
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Glob(args) => {
            let kind = match GlobKind::parse(args.kind.as_deref()) {
                Ok(k) => k,
                Err(err) => return admit_fs_err(err, launch, &delivery),
            };
            let req = GlobRequest {
                pattern: args.pattern.map(StringOrVec::into_vec),
                path: args.path,
                kind,
                max_results: args.max_results.unwrap_or(DEFAULT_GLOB_MAX_RESULTS),
                walk: WalkOptions {
                    gitignore: args.gitignore,
                    hidden: args.hidden,
                    follow_symlinks: args.follow_symlinks,
                    max_depth: args.max_depth,
                    exclude: args.exclude,
                    types: args.types,
                    types_not: args.types_not,
                },
            };
            match search::glob(&req, launch, Some(cancel)) {
                Ok((result, mut lease)) => {
                    let retained = lease.bytes();
                    admit_ok(
                        result,
                        Some(&mut lease),
                        retained,
                        launch,
                        &delivery,
                        cancel,
                    )
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::Grep(args) => {
            let mode = match GrepMode::parse(args.mode.as_deref()) {
                Ok(m) => m,
                Err(err) => return admit_fs_err(err, launch, &delivery),
            };
            let mut req = GrepRequest::new(args.pattern);
            req.fixed_strings = args.fixed_strings;
            req.case_insensitive = args.case_insensitive;
            req.smart_case = args.smart_case;
            req.word = args.word;
            req.multiline = args.multiline;
            req.mode = mode;
            if let Some(p) = args.path {
                req.paths = p.into_vec();
            }
            req.include = args.include;
            req.walk = WalkOptions {
                gitignore: args.gitignore,
                hidden: args.hidden,
                follow_symlinks: args.follow_symlinks,
                max_depth: args.max_depth,
                exclude: args.exclude,
                types: args.types,
                types_not: args.types_not,
            };
            req.encoding = args.encoding;
            req.context = args.context.unwrap_or(0);
            req.max_matches = args.max_matches.unwrap_or(DEFAULT_GREP_MAX_MATCHES);
            req.max_count = args.max_count;
            req.max_file_bytes = args.max_file_bytes.unwrap_or(DEFAULT_GREP_MAX_FILE_BYTES);
            match search::grep(&req, launch, Some(cancel)) {
                Ok((result, mut lease)) => {
                    let retained = lease.bytes();
                    admit_ok(
                        result,
                        Some(&mut lease),
                        retained,
                        launch,
                        &delivery,
                        cancel,
                    )
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "fastexec-fs-bridge-{name}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn launch_in(dir: &Path) -> Arc<LaunchContext> {
        Arc::new(LaunchContext::new(dir.to_path_buf(), Vec::new()))
    }

    #[test]
    fn scan_listing_reserves_vector_growth_and_the_shared_slice() {
        let dir = temp_dir("scan-listing");
        for name in ["a", "b", "c", "d", "e"] {
            fs::write(dir.join(name), "").unwrap();
        }
        let slot = size_of::<(String, EntryInfo)>();
        let retained = 5 * (slot + 1) + 2 * size_of::<usize>();
        let peak = 8 * slot + retained;
        for limit in [12 * slot, peak - 1, peak] {
            let pool = crate::lease::BytePool::new(limit);
            let mut source = HostScanSource {
                root: dir.clone(),
                shown_root: display_path(&dir),
                cancel: None,
                visited: 0,
                max_depth: MAX_SCAN_DEPTH as usize,
                check_cycles: false,
                dir_ids: HashMap::new(),
                state_bytes: 0,
                lease: Lease::empty(&pool),
                pool_limit: limit,
            };
            let result = source.list("");
            if limit < peak {
                assert_eq!(result.unwrap_err().kind, FsErrorKind::Overload);
            } else {
                let listing = result.unwrap().unwrap();
                assert_eq!(listing.len(), 5);
                assert_eq!(pool.used(), retained);
            }
            drop(source);
            assert_eq!(pool.used(), 0);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_returns_tree_and_pruned_matches_and_roundtrips_dto() {
        let dir = temp_dir("scan-tree");
        let launch = launch_in(&dir);
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("a.rs"), "fn a() {}").unwrap();
        fs::write(dir.join("sub/b.rs"), "fn b() {}").unwrap();
        fs::write(dir.join("sub/c.txt"), "text").unwrap();

        let (tree_dto, tree_lease) = scan_dir(
            ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: false,
                pattern: None,
                case_sensitive: None,
                recurse_symlinks: false,
            },
            &launch,
            None,
        )
        .unwrap();
        assert_eq!(tree_lease.bytes(), scan_dto_heap_bytes(&tree_dto));
        let json = serde_json::to_string(&tree_dto).unwrap();
        let decoded: ScanReplyDto = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, tree_dto);
        match decoded {
            ScanReplyDto::Tree { entries } => {
                assert!(entries.iter().any(|e| e.path.is_empty() && e.is_dir));
                assert!(entries.iter().any(|e| e.path == "sub/b.rs" && e.is_file));
            }
            ScanReplyDto::Matches { .. } => panic!("expected tree reply"),
        }

        let (match_dto, match_lease) = scan_dir(
            ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: false,
                pattern: Some(vec!["**".into(), "*.rs".into()]),
                case_sensitive: None,
                recurse_symlinks: false,
            },
            &launch,
            None,
        )
        .unwrap();
        assert_eq!(match_lease.bytes(), scan_dto_heap_bytes(&match_dto));
        match match_dto {
            ScanReplyDto::Matches { mut matches } => {
                matches.sort();
                assert_eq!(matches, vec!["a.rs", "sub/b.rs"]);
            }
            ScanReplyDto::Tree { .. } => panic!("expected matches reply"),
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scan_stops_on_symlink_cycle() {
        let dir = temp_dir("scan-cycle");
        let launch = launch_in(&dir);
        fs::create_dir_all(dir.join("a")).unwrap();
        fs::write(dir.join("a/file.txt"), "ok").unwrap();
        std::os::unix::fs::symlink(dir.join("a"), dir.join("a/loop")).unwrap();

        let (reply, _lease) = scan_dir(
            ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: true,
                pattern: None,
                case_sensitive: None,
                recurse_symlinks: true,
            },
            &launch,
            None,
        )
        .unwrap();
        match reply {
            ScanReplyDto::Tree { entries } => {
                assert!(entries.iter().any(|e| e.path == "a/file.txt"));
                assert!(entries.iter().any(|e| e.path == "a/loop" && e.is_symlink));
            }
            ScanReplyDto::Matches { .. } => panic!("expected tree reply"),
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_limits_recursive_globs_and_literal_lookups_to_the_requested_depth() {
        let dir = temp_dir("scan-glob-depth");
        let launch = launch_in(&dir);
        fs::create_dir(dir.join("sub")).unwrap();
        fs::write(dir.join("top.rs"), "").unwrap();
        fs::write(dir.join("sub/deep.rs"), "").unwrap();
        for (pattern, expected) in [
            (vec!["**".into(), "*.rs".into()], vec!["top.rs"]),
            (vec!["sub".into(), "deep.rs".into()], vec![]),
        ] {
            let (reply, _lease) = scan_dir(
                ScanWireArgs {
                    path: ".".into(),
                    max_depth: Some(1),
                    follow_symlinks: false,
                    pattern: Some(pattern),
                    case_sensitive: None,
                    recurse_symlinks: false,
                },
                &launch,
                None,
            )
            .unwrap();
            let ScanReplyDto::Matches { matches } = reply else {
                panic!("expected matches")
            };
            assert_eq!(matches, expected);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scan_classifies_symlink_file_and_broken_symlink() {
        let dir = temp_dir("scan-symlinks");
        let launch = launch_in(&dir);
        fs::write(dir.join("target.txt"), "ok").unwrap();
        std::os::unix::fs::symlink(dir.join("target.txt"), dir.join("link_file")).unwrap();
        std::os::unix::fs::symlink(dir.join("missing.txt"), dir.join("link_broken")).unwrap();

        let (reply, _lease) = scan_dir(
            ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: false,
                pattern: None,
                case_sensitive: None,
                recurse_symlinks: false,
            },
            &launch,
            None,
        )
        .unwrap();
        match reply {
            ScanReplyDto::Tree { entries } => {
                let file_link = entries.iter().find(|e| e.path == "link_file").unwrap();
                assert!(file_link.is_symlink);
                assert!(file_link.is_file);
                assert!(!file_link.is_dir);

                let broken = entries.iter().find(|e| e.path == "link_broken").unwrap();
                assert!(broken.is_symlink);
                assert!(!broken.is_file);
                assert!(!broken.is_dir);
            }
            ScanReplyDto::Matches { .. } => panic!("expected tree reply"),
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scan_propagates_root_read_dir_error() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_dir("scan-root-err");
        let pool = crate::lease::BytePool::new(1024 * 1024);
        let launch =
            Arc::new(LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone()));
        // Deterministic check that root read_dir error is captured and not masked as NotFound.
        let mut source = HostScanSource {
            root: dir.join("does-not-exist-root"),
            shown_root: "does-not-exist-root".into(),
            cancel: None,
            visited: 0,
            max_depth: MAX_SCAN_DEPTH as usize,
            check_cycles: false,
            dir_ids: HashMap::new(),
            state_bytes: 0,
            lease: Lease::empty(&pool),
            pool_limit: pool.limit(),
        };
        assert_eq!(source.list("").unwrap_err().kind, FsErrorKind::NotFound);
        let cancel = CancellationToken::new();
        source.cancel = Some(&cancel);
        cancel.cancel();
        assert_eq!(source.list("").unwrap_err().kind, FsErrorKind::Cancelled);
        assert_eq!(source.lookup("").unwrap_err().kind, FsErrorKind::Cancelled);
        drop(source);
        assert_eq!(pool.used(), 0);

        let secret = dir.join("secret");
        fs::create_dir(&secret).unwrap();
        fs::write(secret.join("child.txt"), "x").unwrap();
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o000)).unwrap();
        let dac_enforced = fs::read_dir(&secret).is_err();
        if dac_enforced {
            let result = scan_dir(
                ScanWireArgs {
                    path: "secret".into(),
                    max_depth: None,
                    follow_symlinks: false,
                    pattern: None,
                    case_sensitive: None,
                    recurse_symlinks: false,
                },
                &launch,
                None,
            );
            fs::set_permissions(&secret, fs::Permissions::from_mode(0o755)).unwrap();
            assert_eq!(result.unwrap_err().kind, FsErrorKind::Permission);
        } else {
            fs::set_permissions(&secret, fs::Permissions::from_mode(0o755)).unwrap();
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn bridge_releases_pool_bytes_for_read_text_readdir_and_scan() {
        let dir = temp_dir("bridge-pool-zero");
        fs::write(dir.join("hello.txt"), "hello world").unwrap();
        let pool = crate::lease::BytePool::new(512 * 1024);
        let launch =
            Arc::new(LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone()));
        let (sender, _receiver) = std::sync::mpsc::channel();
        let script = BridgeHandle::new(
            Arc::new(crate::tasks::script::ScriptControl::new(
                std::thread::current(),
            )),
            sender,
        );
        let cancel = CancellationToken::new();
        for id in 1..=4 {
            script.test_pending_result(id, 0, pool.limit());
        }

        let out_text = execute_and_encode(
            FsCall::ReadText(ReadTextArgs {
                path: "hello.txt".into(),
                encoding: None,
            }),
            None,
            &launch,
            &script,
            1,
            &cancel,
        );
        assert!(matches!(
            out_text.outcome,
            crate::codemode::control::Outcome::Value(_)
        ));
        drop(out_text);
        assert_eq!(pool.used(), 0);

        let out_dir = execute_and_encode(
            FsCall::Readdir(PathArgs { path: ".".into() }),
            None,
            &launch,
            &script,
            2,
            &cancel,
        );
        assert!(matches!(
            out_dir.outcome,
            crate::codemode::control::Outcome::Value(_)
        ));
        drop(out_dir);
        assert_eq!(pool.used(), 0);

        let out_scan = execute_and_encode(
            FsCall::Scan(ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: false,
                pattern: None,
                case_sensitive: None,
                recurse_symlinks: false,
            }),
            None,
            &launch,
            &script,
            3,
            &cancel,
        );
        assert!(matches!(
            out_scan.outcome,
            crate::codemode::control::Outcome::Value(_)
        ));
        drop(out_scan);
        assert_eq!(pool.used(), 0);

        #[derive(Serialize)]
        struct DropProbe<'a> {
            #[serde(skip)]
            pool: &'a crate::lease::BytePool,
        }
        impl Drop for DropProbe<'_> {
            fn drop(&mut self) {
                assert!(self.pool.used() > 4096);
            }
        }
        let delivery = ProgramDelivery {
            script: &script,
            pending_id: 4,
            is_control: false,
        };
        let mut lease = pool.try_acquire(4096).unwrap();
        let result = admit_ok(
            DropProbe { pool: &pool },
            Some(&mut lease),
            4096,
            &launch,
            &delivery,
            &cancel,
        );
        assert!(pool.used() < 4096);
        drop(result);
        assert_eq!(pool.used(), 0);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_enforces_20k_entry_limit() {
        let dir = temp_dir("scan-limit");
        let launch = launch_in(&dir);
        for d in 0..21 {
            let sub = dir.join(format!("d{d:02}"));
            fs::create_dir_all(&sub).unwrap();
            for f in 0..1000 {
                fs::File::create(sub.join(format!("f{f:04}"))).unwrap();
            }
        }
        let err = scan_dir(
            ScanWireArgs {
                path: ".".into(),
                max_depth: None,
                follow_symlinks: false,
                pattern: None,
                case_sensitive: None,
                recurse_symlinks: false,
            },
            &launch,
            None,
        )
        .unwrap_err();
        assert_eq!(err.kind, FsErrorKind::Limit);
        assert_eq!(err.kind.code(), "LIMIT");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn glob_wire_args_reject_root_cwd_and_include() {
        for field in ["root", "cwd", "include"] {
            let payload = match field {
                "include" => serde_json::json!({ "include": ["*.rs"] }),
                _ => serde_json::json!({ field: "src" }),
            };
            let err = FsCall::parse("fs.glob", payload).err().unwrap();
            assert!(
                err.contains("unknown field"),
                "expected unknown field error for {field}, got: {err}"
            );
        }
    }

    #[test]
    fn fs_cwd_retains_only_the_path_and_shares_session_environment() {
        let pool = crate::lease::BytePool::new(64 * 1024);
        let launch = LaunchContext::new(
            std::env::temp_dir(),
            vec![("EXAMPLE".into(), "value".into())],
        )
        .with_memory(pool.clone());
        let child = prepare_fs_cwd("sub", &launch).unwrap();
        assert_eq!(pool.used(), child.value.cwd.capacity());
        assert!(Arc::ptr_eq(&child.value.env, &launch.env));
        let filtered = child.value.without("EXAMPLE");
        assert!(filtered.var("EXAMPLE").is_none());
        assert!(launch.var("EXAMPLE").is_some());
        drop(filtered);
        drop(child.owner);
        assert_eq!(pool.used(), 0);
    }

    #[test]
    fn execute_and_encode_with_cwd_overrides_effective_dir_and_rejects_bad_cwd() {
        let dir = temp_dir("bridge-cwd-override");
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("sub/a.rs"), "fn a() {}\n").unwrap();
        fs::write(dir.join("root.rs"), "fn r() {}\n").unwrap();

        let pool = crate::lease::BytePool::new(512 * 1024);
        let launch =
            Arc::new(LaunchContext::new(dir.clone(), Vec::new()).with_memory(pool.clone()));
        let (sender, _receiver) = std::sync::mpsc::channel();
        let script = BridgeHandle::new(
            Arc::new(crate::tasks::script::ScriptControl::new(
                std::thread::current(),
            )),
            sender,
        );
        let cancel = CancellationToken::new();
        for id in 1..=2 {
            script.test_pending_result(id, 0, pool.limit());
        }

        let ok_call = FsCall::parse("fs.glob", serde_json::json!({ "pattern": "*.rs" })).unwrap();
        let ok_out = execute_and_encode(ok_call, Some("sub"), &launch, &script, 1, &cancel);
        let crate::codemode::control::Outcome::Value(ok_json) = &ok_out.outcome else {
            panic!("expected value outcome for valid cwd_override");
        };
        let ok_val: serde_json::Value = serde_json::from_str(ok_json.value.as_str()).unwrap();
        assert_eq!(ok_val["ok"], true);
        assert_eq!(ok_val["value"]["paths"], serde_json::json!(["a.rs"]));
        drop(ok_out);
        assert_eq!(pool.used(), 0);

        let bad_call = FsCall::parse("fs.glob", serde_json::json!({ "pattern": "*.rs" })).unwrap();
        let bad_out = execute_and_encode(bad_call, Some("bad\0"), &launch, &script, 2, &cancel);
        let crate::codemode::control::Outcome::Value(bad_json) = &bad_out.outcome else {
            panic!("expected envelope error outcome for invalid cwd_override");
        };
        let bad_val: serde_json::Value = serde_json::from_str(bad_json.value.as_str()).unwrap();
        assert_eq!(bad_val["ok"], false);
        assert_eq!(bad_val["code"], "VALIDATION");
        drop(bad_out);
        assert_eq!(pool.used(), 0);

        let _ = fs::remove_dir_all(&dir);
    }
}
