# fastexec design and architecture

Tool schemas, field names, and numeric limits live in [`src/description.md`](../src/description.md), [`src/description-codemode.md`](../src/description-codemode.md), [`src/service/schema.rs`](../src/service/schema.rs), and [`src/config.rs`](../src/config.rs). Platform build and service setup live in [`docs/fastexec-deployment.md`](fastexec-deployment.md).

## Product contract and boundaries

`fastexec` is not a sandbox. Commands run with the server account's permissions. Its security controls prevent cross-user and cross-privilege interference on shared hosts through owner-only runtime directories, separate elevated Windows roots, bearer auth on HTTP, capability URLs on `/t/`, and symlink-free skill reads.

Broad MCP client compatibility is a hard product contract. The server supports both stateful (`initialize` / `notifications/initialized`) and stateless (`server/discover` with inline `_meta`, plus opt-in `FASTEXEC_HTTP_STATELESS=true` for `<= 2025-11-25` HTTP clients) lifecycles over stdio and Streamable HTTP. Newer `2026-07-28` features (MCP Events and optional `SEP-2640` Skills) are strictly isolated from `<= 2025-11-25` clients: older clients see zero capability or method fingerprint and receive `-32601` if they call those methods. Internal refactors drop migration shims and dead code freely while keeping these external MCP surfaces intact.

The server stays on upstream `rmcp` from crates.io with no local fork or patch. That avoids maintaining a parallel MCP SDK, at the cost of leaving SDK-owned allocations outside `fastexec`'s own memory accounting (see the WONT FIX boundary below). The only vendored dependency is Microsoft ConPTY under `vendor/conpty/`.

## Agent and program frontends

`src/service.rs` produces domain results for two distinct consumers whose requirements conflict if merged:

1. Direct MCP calls target an LLM or human reading prose. They omit `structuredContent` and return text and media blocks containing status lines, inline omission or line-cut markers, background footers, and automatic legacy-encoding detection when UTF-8 decoding fails.
2. Nested `codemode` calls target code that parses tool output. They bypass MCP formatting and `CallToolResult` completely, encoding typed objects directly with raw `output` and `text` fields free of injected prose, footers, or inline markers. Program mode preserves NUL bytes in clean output (so `find -print0` and `rg -0` parse intact), disables automatic encoding detection (explicit `encoding` only), and rejects `head_tail` truncation so scripts never parse spliced output silently.

Across both frontends, a non-zero command exit code is a normal result (`isError: false` in MCP, normal resolution in `codemode`). Operational failures (transport loss, capture or log write failure, input write failure, overload, or edit mismatch) return `isError: true` on direct calls and reject with a typed `ToolError` in `codemode`, carrying partial output and task handles when available. Side effects that already ran (a started process, written stdin, or file edit) are never silently rolled back or automatically replayed.

## Memory pools and commit invariants

`fastexec` divides application-owned payload memory into two pools (`src/lease.rs`): a large main active-byte pool for ordinary traffic (file reads, media, terminal output, IPC frames, event streams, and skill responses) and a small independent control reserve. The split prevents control-plane operations (`list`, short `kill` receipts, progress notifications, and overload errors) from stalling behind slow readers, large media transfers, or saturated event streams.

State commits follow an admission-first invariant: reader output cursors, attachment watermarks, reported-task flags, and session event cursors advance only after the response payload has been measured, admitted to memory, and prepared for delivery. If admission fails or a wait is cancelled before delivery, unseen output and pending notices stay available for the next poll. When an operation already ran (such as `start` or `poll` input) and only the reply fails admission, the error returns the task handle and log path so the caller can read output without repeating the action.

Two allocation boundaries are explicitly WONT FIX and sit outside `fastexec`'s byte pools:

- Upstream `rmcp` internals: HTTP body collection, JSON parsing, header decoding, cloned request or response models after handler handoff, SSE framing, and replay caches. Because `fastexec` stays on upstream `rmcp`, the pools cover application-owned buffers ahead of handoff; whole-process HTTP RSS sits outside this accounting. (One upstream-dependent HTTP slow-SSE lease test is marked `#[ignore]`.)
- Opaque native-library scratch: glibc `realpath` allocates internal buffers even when given a caller buffer, and Win32 APIs allocate internal scratch outside caller buffers. `fastexec` accounts for its own caller-owned buffers and target paths.

`tests/dag_axioms.rs` enforces the top-level module DAG, root-inclusive submodule acyclicity, zero non-test `#[allow(...)]` suppressions, per-file production line caps, and third-party crate isolation across the repository.

## Process trees and platform constraints

Each OS requires a different mechanism to own background or detached descendants, and each carries hard platform limits:

- Windows runs every task inside a Job Object with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and breakaway disabled, because Git Bash launches `&` children with breakaway whenever a Job permits it. Windows builds embed and extract Microsoft ConPTY (`conpty.dll` and `OpenConsole.exe`) into a private owner-only directory so terminal output passes through without legacy Windows console re-rendering; if extraction or loading fails, it falls back to system ConPTY (never searching CWD or `PATH`) and warns that transcript lines may be missing. Because a ConPTY bash root can hang after its script finishes, `fastexec` installs an exit-status marker when the shell has no existing `EXIT` trap and forces termination after a 5-second grace period (stepping aside if startup files or the command install their own `EXIT` trap or `exec`). MSYS console readers can also drop a leading byte after a terminal resize ([#5](https://github.com/ImoutoHeaven/fastexec-mcp/issues/5)), so Windows PTY input always warns that delivery to the application is unconfirmed.
- Linux and Android spawn a dedicated task host that leads the session and acts as a subreaper to adopt daemonized descendants. Cleanup pins candidate processes with pidfds before checking ancestry and signalling, and only declares cleanup complete after `waitpid` returns `ECHILD` and the host's pidfd confirms exit. This requires Linux kernel `5.3+`, readable `/proc`, and allowed `pidfd_open`/`pidfd_send_signal` syscalls. On Android, task launch therefore requires Android 12 (API 31) or later with a kernel and policy allowing those syscalls, even though the binary builds against an older NDK API level. Android also uses a `fastexec-<uid>` runtime leaf so an env-preserving `su` never shares runtime state across UIDs.
- FreeBSD uses a kernel reaper (`PROC_REAP_ACQUIRE`, `PROC_REAP_GETPIDS`, `PROC_REAP_KILL`), tracking detached sessions and double forks without procfs and without numeric PID-reuse races. PTY allocation uses `posix_openpt` and `ptsname_r` with a per-call buffer because FreeBSD's `openpty` uses shared `ptsname` storage that races under concurrent starts. Runtime directories publish via FreeBSD 15.1 `renameat2(RENAME_NOREPLACE)` so concurrent starters cannot use a partially initialized directory; filesystems without atomic no-replace directory renames are refused without falling back to an overwrite rename (UFS and ZFS are tested).
- macOS has no orphan-adopting subreaper. The task host polls the process table periodically and tracks descendants by `(pid, start_time)` so a process seen once stays tracked after leaving the session, group, or parent chain. A descendant that detaches and loses its parent before a scan sees it can escape: macOS tree ownership is best effort. Because Darwin sets `O_CLOEXEC` after `pipe()` rather than atomically, task and daemon launches share a process-local lock with Codemode pipe creation so concurrent forks cannot inherit and hold open another task's pipe writer.

On all platforms, native permission errors when signalling a privileged descendant keep the task host alive and surface in `killError`. Processes launched outside the owned tree (for example through a system service manager) are outside cleanup scope.

On Unix, canonical PTY line discipline can silently discard long input lines even when accumulated across multiple polls; callers needing exact long-text delivery must use a pipe or a file.

A fresh bash `start` defaults to `loginShell: false` on top of a once-per-session login-environment snapshot (probed via `bash -l`) so commands get the user's `PATH` and toolchain without paying login-profile startup latency on every call. `loginShell: true` re-sources profiles on demand.

## File writes, transfers, and path rules

`write` and `edit` stage replacement content in a private sibling file, sync it, preserve owner, permissions, ACLs, and extended attributes where the OS permits, and replace the target atomically so a failed write leaves the original intact. That choice imposes deliberate refusals:

- Non-regular files and files with multiple hard links are refused because atomic replacement breaks hard links or replaces special files. Callers that want an in-place update must use `exec`.
- Kernel-managed security labels (`security.*` and `trusted.*` on Linux/Android, `com.apple.provenance`/`macl`/`rootless` on macOS, active vnode MAC labeling on FreeBSD) cannot be safely copied onto a new inode by user space. On FreeBSD with active MAC labeling, existing files are not atomically replaced even by root; elsewhere, custom kernel labels may not transfer. Use `exec` when an in-place update is required to keep them.
- On FreeBSD, `chmod` runs before ACL restoration because ZFS discards restored ACL grants if `chmod` runs afterward.

`edit` matches every hunk in a batch against the original file rather than sequentially, evaluates the whole batch, and reports all failures together so callers can fix multiple mismatches in one turn without partial edits. By default each hunk requires a unique match (optionally scoped to `startLine..=endLine`). Setting `replaceAll: true` on a hunk replaces every greedy left-to-right non-overlapping match in that scope, using exact matches first and falling back to fuzzy matching only when no exact match is found; all matched spans across hunks are still checked for overlap against the original file. `write` and `edit` serialize with each other inside one server process, but do not coordinate with `exec`, `transfer` uploads, or external processes.

Path resolution leaves `..` to the OS kernel instead of lexically collapsing it, so symlinked parent directories resolve the way the filesystem sees them. On Windows, driveless rooted paths like `/tmp/...` are refused (hinting `cygpath -m`) to avoid silently writing to whichever drive happens to be current.

`transfer` publishes a single file at an unauthenticated, short-lived `/t/<id>` capability URL ahead of the `/mcp` bearer check and `/mcp` body cap. That lets external tools like `curl` stream large uploads and downloads with range and resume support without holding bearer tokens or base64-encoding files through JSON-RPC. Uploads to the same open file identity serialize across distinct capability URLs, symlinks, and hard links.

## Daemon, HTTP, events, codemode, and skills

Daemon namespaces hash the running binary's SHA-256 together with `FASTEXEC_NAMESPACE` (or the executable path), so different builds never share a daemon or speak mismatched internal assumptions. Non-HTTP daemons stay alive until stopped unless idle exit is opted in; HTTP daemons never idle-exit. A host that confines children in a no-breakaway Windows Job (including a `fastexec` task) cannot spawn a detached daemon; run `fastexec daemon start` outside the Job or use `fastexec daemon run` under a supervisor. On `--http`, `/t/` connections are capped below the listener's total connection limit so file transfers cannot starve `/mcp` control traffic.

On `--http`, setting `FASTEXEC_HTTP_STATELESS=true` (default `false`) switches `rmcp`'s Streamable HTTP transport out of legacy session mode so `<= 2025-11-25` clients complete `initialize` without an `Mcp-Session-Id` header, `GET`/`DELETE` return `405`, and `initialize` skips allocating a per-request client session. Tool calls resolve to the per-token principal session, and `<= 2025-11-25` version isolation still holds even if a client sends a stale `Mcp-Session-Id` header. Non-`--http` daemons ignore `FASTEXEC_HTTP_STATELESS`.

In `codemode`, JavaScript runs in-process on a dedicated QuickJS thread with no Node, filesystem, or network APIs, while stateful Python runs each turn in a fresh Monty child worker process. The per-turn child process gives clean rollback semantics: a successful turn commits a new snapshot, whereas an exception or kill before commit leaves the previous snapshot intact (while any completed host file or bash side effects keep their own lifetimes). Monty intentionally covers a lightweight async subset; use `tools.exec` with `python3` for CPython or third-party packages.

For MCP Events (`2026-07-28`), webhook subscription methods are intentionally unimplemented because `fastexec` is a single-host server without outbound webhook delivery. `external.event` enforces strict SEP-3415 event fields while ignoring upstream transport wrappers so `mcpcli events stream` pipes directly into `fastexec daemon emit --stream`. On daemon IPC connections, outbound event frames draw only from the main byte pool; when the main pool is full, only that stream terminates (with its termination notice sent from the control reserve) without closing the shared IPC connection or disrupting sibling tool calls.

For Skills over MCP (`SEP-2640`), startup scans and runtime `resources/read` calls open every path relative to an anchored directory handle (`DirFd`) without following symlinks or Windows reparse points (allowing symlinks only in ancestor paths above the root, such as `/var -> /private/var`). Every runtime read re-verifies the cataloged byte length and `sha256` digest so files modified after startup cannot silently serve mismatched content. Non-`--http` local IPC daemons ignore `FASTEXEC_SKILLS_DIR` because stdio endpoints serve skills directly without extending the IPC protocol.
