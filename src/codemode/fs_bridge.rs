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
//! - `fs.glob`: `{ pattern?, root?, gitignore?, hidden?, followSymlinks?, maxDepth?, exclude?, kind?, maxResults? }`
//!   -> `{ root, paths, truncated }`
//! - `fs.grep`: `{ pattern, path?, fixedStrings?, caseInsensitive?, include?, exclude?, gitignore?, hidden?, followSymlinks?, maxDepth?, encoding?, context?, maxMatches?, maxFileBytes? }`
//!   -> `{ matches, filesMatched, filesScanned, truncated, skippedBinary, skippedLarge, skippedEncoding }`

use super::control::{BridgeHandle, ProgramDelivery};
use super::encode::{self, ErrEnvelope, OkEnvelope, ProgramOutcome};
use crate::env::LaunchContext;
use crate::files::fs_ops::{self, FsError, FsErrorKind};
use crate::files::path::{display_path, with_path_workspace};
use crate::files::search::{
    self, DEFAULT_GLOB_MAX_RESULTS, DEFAULT_GREP_MAX_FILE_BYTES, DEFAULT_GREP_MAX_MATCHES,
    GlobKind, GlobRequest, GrepRequest, WalkOptions,
};
use crate::lease::Lease;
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
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct GlobWireArgs {
    #[serde(default)]
    pattern: Option<String>,
    #[serde(default)]
    root: Option<String>,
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
    kind: Option<String>,
    #[serde(default)]
    max_results: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct GrepWireArgs {
    pattern: String,
    #[serde(default)]
    path: Option<String>,
    #[serde(default)]
    fixed_strings: bool,
    #[serde(default)]
    case_insensitive: bool,
    #[serde(default)]
    include: Vec<String>,
    #[serde(default)]
    exclude: Vec<String>,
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum DirId {
    #[cfg(unix)]
    Unix(u64, u64),
    #[cfg(not(unix))]
    Path(PathBuf),
}

fn dir_identity(path: &Path) -> Option<DirId> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(path).ok()?;
        Some(DirId::Unix(meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let canon = std::fs::canonicalize(path).ok()?;
        Some(DirId::Path(canon))
    }
}

fn dir_id_heap_bytes(id: &DirId) -> usize {
    match id {
        #[cfg(unix)]
        DirId::Unix(_, _) => 0,
        #[cfg(not(unix))]
        DirId::Path(p) => p.as_os_str().len(),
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
    cancel: Option<&'a CancellationToken>,
    visited: usize,
    check_cycles: bool,
    dir_ids: HashMap<String, DirId>,
    state_bytes: usize,
    lease: Lease,
    pool_limit: usize,
}

impl HostScanSource<'_> {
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
                .saturating_add(dir_id_heap_bytes(&id))
                .saturating_add(std::mem::size_of::<(String, DirId)>()),
        )?;
        self.dir_ids.insert(key, id);
        Ok(false)
    }
}

impl ScanSource for HostScanSource<'_> {
    type Error = FsError;

    fn list(&mut self, dir: &str) -> Result<Option<Listing>, Self::Error> {
        let full = self.resolve_rel(dir);
        if self.is_symlink_cycle(dir, &full)? {
            return Ok(None);
        }
        let iter = match std::fs::read_dir(&full) {
            Ok(iter) => iter,
            Err(_) => return Ok(None),
        };
        let mut children = Vec::new();
        for (scanned, item) in iter.enumerate() {
            if scanned.is_multiple_of(SCAN_CANCEL_INTERVAL)
                && self.cancel.is_some_and(CancellationToken::is_cancelled)
            {
                return Err(FsError::cancelled("while scanning directory"));
            }
            let Ok(entry) = item else {
                continue;
            };
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(info) = entry_info_for(&entry.path()) else {
                continue;
            };
            if self.visited.saturating_add(children.len()) >= MAX_SCAN_ENTRIES {
                return Err(FsError::new(
                    FsErrorKind::Limit,
                    format!("Directory scan exceeded the {MAX_SCAN_ENTRIES} entry limit."),
                ));
            }
            self.charge(
                name.capacity()
                    .saturating_add(std::mem::size_of::<(String, EntryInfo)>()),
            )?;
            children.push((name, info));
        }
        children.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        Ok(Some(Listing::from(children)))
    }

    fn lookup(&mut self, path: &str) -> Result<Option<EntryInfo>, Self::Error> {
        Ok(entry_info_for(&self.resolve_rel(path)))
    }

    fn visit(&mut self) -> Result<(), Self::Error> {
        if self.visited.is_multiple_of(SCAN_CANCEL_INTERVAL)
            && self.cancel.is_some_and(CancellationToken::is_cancelled)
        {
            return Err(FsError::cancelled("while scanning directory"));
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
) -> Result<ScanReply, FsError> {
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

    let scan_args = ScanArgs {
        path: MontyPath::new(args.path),
        max_depth: Some(args.max_depth.unwrap_or(MAX_SCAN_DEPTH).min(MAX_SCAN_DEPTH)),
        follow_symlinks: args.follow_symlinks,
        pattern: args.pattern,
        case_sensitive: args.case_sensitive,
        recurse_symlinks: args.recurse_symlinks,
    };
    let check_cycles = scan_args.follow_symlinks || scan_args.recurse_symlinks;
    let pool = launch.memory();
    let mut source = HostScanSource {
        root,
        cancel,
        visited: 0,
        check_cycles,
        dir_ids: HashMap::new(),
        state_bytes: 0,
        lease: Lease::empty(pool),
        pool_limit: pool.limit(),
    };
    if check_cycles && let Some(root_id) = dir_identity(&source.root) {
        source.charge(
            dir_id_heap_bytes(&root_id).saturating_add(std::mem::size_of::<(String, DirId)>()),
        )?;
        source.dir_ids.insert(String::new(), root_id);
    }
    match collect_scan(&scan_args, &mut source)? {
        Some(reply) => Ok(reply),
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
    value: &T,
    held: Option<&mut Lease>,
    retained_data: usize,
    launch: &LaunchContext,
    delivery: &ProgramDelivery<'_>,
    cancel: &CancellationToken,
) -> ProgramOutcome {
    let envelope = OkEnvelope { ok: true, value };
    match encode::admit_bridge_result(
        &envelope,
        held,
        retained_data,
        launch,
        delivery,
        Some(cancel),
        None,
    ) {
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
    match encode::admit_bridge_result(&envelope, None, 0, launch, delivery, None, None) {
        Ok((text, mut lease)) => {
            lease.shrink_to(text.capacity());
            ProgramOutcome::value(text, lease)
        }
        Err(outcome) => outcome,
    }
}

pub(super) fn execute_and_encode(
    call: FsCall,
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
    match call {
        FsCall::ReadText(args) => {
            match fs_ops::read_text(&args.path, args.encoding.as_deref(), launch, Some(cancel)) {
                Ok(owned) => {
                    let cap = owned.value.capacity();
                    admit_ok(&owned.value, None, cap, launch, &delivery, cancel)
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::ReadBytes(args) => {
            // shortcut: base64-over-JSON for fs.readBytes (<= 4 MiB raw); upgrade to raw binary
            // Outcome::Bytes / WorkerToHost blob only if readBytes cap is raised above 16 MiB.
            match fs_ops::read_bytes(&args.path, launch, Some(cancel)) {
                Ok(raw) => {
                    let enc_len = raw.value.len().div_ceil(3).saturating_mul(4);
                    let pool = launch.memory();
                    let Some(mut lease) = pool.try_acquire(enc_len.max(16)) else {
                        return admit_fs_err(
                            FsError::overload(pool.limit(), "while encoding file bytes"),
                            launch,
                            &delivery,
                        );
                    };
                    let mut b64 = String::with_capacity(enc_len);
                    base64::engine::general_purpose::STANDARD.encode_string(&raw.value, &mut b64);
                    drop(raw);
                    let cap = b64.capacity();
                    admit_ok(&b64, Some(&mut lease), cap, launch, &delivery, cancel)
                }
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::Stat(args) => match fs_ops::stat(&args.path, args.follow_symlinks, launch) {
            Ok(stat) => admit_ok(&stat, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Exists(args) => match fs_ops::exists(&args.path, launch) {
            Ok(exists) => admit_ok(&exists, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Readdir(args) => match fs_ops::readdir(&args.path, launch, Some(cancel)) {
            Ok(entries) => admit_ok(&entries.value, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Resolve(args) => match fs_ops::resolve(&args.path, args.strict, launch) {
            Ok(resolved) => admit_ok(&resolved, None, 0, launch, &delivery, cancel),
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Scan(args) => match scan_dir(args, launch, Some(cancel)) {
            Ok(reply) => {
                let dto = ScanReplyDto::from(reply);
                admit_ok(&dto, None, 0, launch, &delivery, cancel)
            }
            Err(err) => admit_fs_err(err, launch, &delivery),
        },
        FsCall::Glob(args) => {
            let kind = match GlobKind::parse(args.kind.as_deref()) {
                Ok(k) => k,
                Err(err) => return admit_fs_err(err, launch, &delivery),
            };
            let req = GlobRequest {
                pattern: args.pattern,
                root: args.root,
                kind,
                max_results: args.max_results.unwrap_or(DEFAULT_GLOB_MAX_RESULTS),
                walk: WalkOptions {
                    gitignore: args.gitignore,
                    hidden: args.hidden,
                    follow_symlinks: args.follow_symlinks,
                    max_depth: args.max_depth,
                    include: Vec::new(),
                    exclude: args.exclude,
                },
            };
            match search::glob(&req, launch, Some(cancel)) {
                Ok(result) => admit_ok(&result.value, None, 0, launch, &delivery, cancel),
                Err(err) => admit_fs_err(err, launch, &delivery),
            }
        }
        FsCall::Grep(args) => {
            let mut req = GrepRequest::new(args.pattern);
            req.fixed_strings = args.fixed_strings;
            req.case_insensitive = args.case_insensitive;
            req.path = args.path;
            req.walk = WalkOptions {
                gitignore: args.gitignore,
                hidden: args.hidden,
                follow_symlinks: args.follow_symlinks,
                max_depth: args.max_depth,
                include: args.include,
                exclude: args.exclude,
            };
            req.encoding = args.encoding;
            req.context = args.context.unwrap_or(0);
            req.max_matches = args.max_matches.unwrap_or(DEFAULT_GREP_MAX_MATCHES);
            req.max_file_bytes = args.max_file_bytes.unwrap_or(DEFAULT_GREP_MAX_FILE_BYTES);
            match search::grep(&req, launch, Some(cancel)) {
                Ok(result) => admit_ok(&result.value, None, 0, launch, &delivery, cancel),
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
    fn scan_returns_tree_and_pruned_matches_and_roundtrips_dto() {
        let dir = temp_dir("scan-tree");
        let launch = launch_in(&dir);
        fs::create_dir_all(dir.join("sub")).unwrap();
        fs::write(dir.join("a.rs"), "fn a() {}").unwrap();
        fs::write(dir.join("sub/b.rs"), "fn b() {}").unwrap();
        fs::write(dir.join("sub/c.txt"), "text").unwrap();

        let tree_reply = scan_dir(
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
        let tree_dto = ScanReplyDto::from(tree_reply);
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

        let match_reply = scan_dir(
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
        match ScanReplyDto::from(match_reply) {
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

        let reply = scan_dir(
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
            ScanReply::Tree(entries) => {
                assert!(entries.iter().any(|e| e.path == "a/file.txt"));
                assert!(
                    entries
                        .iter()
                        .any(|e| e.path == "a/loop" && e.info.is_symlink)
                );
            }
            ScanReply::Matches(_) => panic!("expected tree reply"),
        }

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
}
