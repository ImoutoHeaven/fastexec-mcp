# fastexec

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/fastexec-dark.svg">
  <img src="assets/fastexec.svg" alt="fastexec" width="560">
</picture>

`fastexec` is an MCP server for running bash tasks and editing host files. It exposes `exec` for shell commands and `read`, `write`, and `edit` for files, with optional `codemode` (JavaScript and stateful Python) and `transfer` (HTTP file links). Tasks run with the server account's permissions and have no sandbox.

## Quick start

Install GNU bash on Linux, macOS, or FreeBSD, or [Git for Windows](https://git-scm.com/downloads) on Windows. The default Linux build requires kernel `5.3` or newer, readable `/proc`, and pidfd syscalls. To select a specific GNU bash installation, set `FASTEXEC_BASH` to its absolute path.

Download an archive from [Releases](https://github.com/ImoutoHeaven/fastexec-mcp/releases), verify it against `SHA256SUMS`, and extract `fastexec` (`fastexec.exe` on Windows). See [platform prerequisites](docs/fastexec-deployment.md#platform-prerequisites) for Alpine, Android, FreeBSD, and macOS quarantine notes, or [Tier 3 legacy platforms](docs/fastexec-deployment.md#tier-3-legacy-platforms) for `legacy-linux` and `legacy-windows` source builds. Legacy Windows PTYs use a [private winpty fork](vendor/winpty/README.md) to sample a hidden console. Fast changes can disappear between samples. Use pipes for exact logs.

To build from source with Rust 1.98 or newer:

```bash
cargo build --release --locked
```

Register the absolute binary path (`target/release/fastexec`) in your MCP client. For Pi, add an entry in `~/.pi/agent/mcp.json`:

```json
{
  "mcpServers": {
    "fastexec_local": {
      "command": "/absolute/path/to/fastexec",
      "exposure": "direct"
    }
  }
}
```

Start a bash task with `exec`:

```json
{"action": "start", "command": "printf 'ready\\n'; sleep 5; printf 'done\\n'", "waitMs": 1000}
```

If it is still running, poll with the returned `taskId` handle:

```json
{"action": "poll", "taskId": "<returned taskId>", "waitMs": 10000}
```

Reuse the returned `taskId` handle to keep your output cursor. A wait timeout or cancelled request leaves the task running; set `killAfterMs` for a hard deadline or send `action: "kill"` to stop it. Each `start` opens a fresh bash shell, so `cd` and exports do not carry over. Use pipes for standard input, or `pty: true` with `keys` for interactive terminals.

Hosts without progress-aware timeouts need at least `300` seconds per tool call. Avoid passing secrets in tool arguments or typing them into a PTY, because hosts may log arguments and task logs record terminal output and echoed input. After an unconfirmed input write or an oversized Codemode result, inspect task state before retrying.

## Configuration

Set environment variables on the client server entry for stdio, or in the daemon environment before starting an HTTP daemon. Stop an existing daemon before changing its startup settings.

| Variable | Default | Purpose |
| --- | --- | --- |
| `FASTEXEC_BASH` | auto-detect | Set an absolute path to override the search for GNU bash in platform-specific locations and on `PATH`. |
| `FASTEXEC_DAEMON` | `off` | Set `on` to share tasks across stdio sessions in one namespace and keep them running after disconnect. |
| `FASTEXEC_NAMESPACE` | binary path | Namespace name used to group clients onto one daemon. |
| `FASTEXEC_CODEMODE` | `false` | Set `true` to expose `codemode` for JavaScript workflows and stateful Python turns. |
| `FASTEXEC_PATCH` | `off` | Set `on` to enable multi-file Codex patches (`patch`) in `edit` alongside `path` and `edits`. |
| `FASTEXEC_TRANSFER` | `false` | Set `true` to expose `transfer`, publishing files at short-lived `/t/<id>` URLs. Treat each URL as a bearer credential. |
| `FASTEXEC_PUBLIC_URL` | unset | External base URL (such as `https://example.com/mac/`) for `/t/` links behind a reverse proxy or on `0.0.0.0` / `[::]`. |
| `FASTEXEC_HTTP_TOKEN` | unset | Whitespace-separated bearer tokens (each at least `16` visible ASCII characters) required for `--http`. |
| `FASTEXEC_HTTP_ALLOW_REMOTE` | unset | Set `1` for non-loopback `--http` or `FASTEXEC_TRANSFER_ADDR` binds, or behind a reverse proxy that forwards the public `Host`. |
| `FASTEXEC_HTTP_STATELESS` | `false` | Set `true` to serve legacy (`<= 2025-11-25`) `--http` clients without issuing `Mcp-Session-Id` headers. |
| `FASTEXEC_SKILLS_DIR` | unset | Read-only skill directory (containing `SKILL.md`) or parent directory of skills, served on MCP `>= 2026-07-28`. |

Additional options (`FASTEXEC_TRANSFER_ADDR`, `FASTEXEC_YOLO`, `FASTEXEC_IMAGE_COMPRESS`, `FASTEXEC_MAX_MEDIA_BYTES`, `FASTEXEC_INSTRUCTIONS_FILE`, `FASTEXEC_INSTRUCTIONS_TOOL`) are defined in [`src/config.rs`](src/config.rs) and [`src/env.rs`](src/env.rs).

## Shared daemon and HTTP

In default stdio mode, tasks end when the session closes. With `FASTEXEC_DAEMON=on`, clients in the same namespace share one background daemon, managed with `fastexec daemon start`, `fastexec daemon status`, and `fastexec daemon stop`.

To serve Streamable HTTP, set `FASTEXEC_HTTP_TOKEN` and start the daemon:

```bash
fastexec daemon run --http 127.0.0.1:8765
```

Point clients to `/mcp` with `Authorization: Bearer <token>`. Behind a reverse proxy, set `FASTEXEC_HTTP_ALLOW_REMOTE=1`, and when `FASTEXEC_TRANSFER=true` is enabled, set `FASTEXEC_PUBLIC_URL` and forward both `/mcp` and `/t/`. Stopping the HTTP daemon ends its tasks. See [deployment setup](docs/fastexec-deployment.md) for systemd, Windows `nssm`, nginx, and Cloudflare Tunnel examples.

## Codemode

With `FASTEXEC_CODEMODE=true`, `codemode` runs an async JavaScript body by default:

```javascript
const [run, file, shot] = await Promise.all([
  tools.exec({action: "start", command: "printf ready"}),
  tools.read({path: "README.md", limit: 5}),
  tools.read({path: "shot.png"})
]);
text(run.output);
text(file.text);
attach(shot);
```

Pass `language: "python"` to run stateful Python turns (Monty). A successful turn prints `session <id>` in the status line; pass that ID as `sessionId` on the next call to reuse variables and functions:

```json
{"language": "python", "code": "doc = await tools.read(path='README.md')\nlines = doc['text'].splitlines()\nlen(lines)"}
```

```json
{"language": "python", "sessionId": "<id>", "code": "sum(1 for line in lines if line.startswith('#'))"}
```

JavaScript exposes read-only `fs` (`glob`, `grep`, `readText`, `readBytes`, `stat`, `readdir`, `exists`) and `YAML.parse`/`parseAll`. Python exposes `fs` (`glob`, `grep`, `read_text`), read-only `pathlib.Path`/`open`/`os.walk`/`os.scandir`, and `yaml.safe_load`/`safe_load_all`. Neither requires `rg`, `fd`, `jq`, or `yq` on `PATH`. Use `tools.write` or `tools.edit` for file mutations.

`fs.glob` and `fs.grep` honor `.gitignore` by default. Both accept arrays of strings for `exclude`, `types` and `typesNot`. Python uses snake_case for options and result keys.

- `fs.glob` takes one directory (`path`) and a string or array of patterns (`pattern`). For example, `await fs.glob("*.rs", {path: "src"})` can return `src/main.rs`. The returned `root` drops trailing slashes on non-root directories.
- `fs.grep` searches file contents. It accepts one path or an array of paths and an `include` array of filename patterns. Options include `smartCase`, `word`, `mode` (`content`, `files_with_matches`, `files_without_match`, `count`), `maxCount` and `multiline` (`endLine`). Matches omit `before` and `after` when the respective context is empty.

Both return paths relative to the effective working directory with `/` separators. Entries at or outside that directory use absolute paths. A literal leading `~` component gets a `./` prefix so a subsequent read opens the same file. In Python, `await fs.glob`, `await fs.grep` and `await fs.read_text` follow `os.chdir()` for the current turn. Each turn starts in `codemode.cwd` or the session default. Optional arguments treat `None` as omitted. An unexpected keyword raises `TypeError` with the valid keywords.

JavaScript `ToolError` codes are `VALIDATION`, `NOT_FOUND`, `IS_DIR`, `NOT_DIR`, `PERMISSION`, `ENCODING`, `OVERLOAD`, `LIMIT`, `CANCELLED`, `EDIT_FAILED` and `IO`. Python `tools.*` reports these codes in `RuntimeError` messages. Python `fs.*` raises native exceptions such as `FileNotFoundError`.

Both searches use parallel directory walks with anchored prefix pruning and report `walkErrors`, skip counts, error samples and `truncatedReason` when applicable. Streaming `grep` uses a leased 128 KiB buffer per worker, checks the first 8 KiB for binary data and limits physical reads (`bytesRead`) to 256 MiB. It uses `memchr`, `simdutf8` and `regex-automata` for scanning and matching.

Use `tools.exec` with `python3` when you need CPython or third-party packages. Poll or kill running scripts with `exec` using their task handle.

## Patch edits

With `FASTEXEC_PATCH=on` (default `off`), `edit` accepts either `patch` (a non-empty string enclosed in `*** Begin Patch` and `*** End Patch`) or `path` and `edits`:

```json
{
  "patch": "*** Begin Patch\n*** Update File: src/main.rs\n@@\n-let n = 1;\n+let n = 2;\n*** End Patch"
}
```

In `codemode`, call `await tools.edit({patch})` in JavaScript or `await tools.edit(patch=...)` in Python. A patch contains 1 to 64 sections (`*** Add File:`, `*** Update File:` with optional `*** Move to:`, or `*** Delete File:`). `write` and `edit` (both `path`/`edits` and `patch`) default to strict UTF-8 with no encoding auto-detection, and accept an optional ASCII-compatible `encoding` label. Before touching disk, the server pre-checks and computes all patch sections in memory (syntax, paths, matches, encoding, and budgets) before applying them in order; an I/O failure or cancellation during commit stops without undoing earlier sections.

Patch errors report how many sections completed and identify the failing section and patch line when known. When a move changes the file contents, the server saves the source before renaming it. If the move fails after that save, the source keeps the edits and the failed move is excluded from the count. Nested calls report this as `sourceUpdated: true`.

If a reply is lost or exceeds the delivery budget, changes may already be on disk. Inspect the files before retrying. Repeating a patch can apply the same change twice.

## Docs, testing, and license

- Tool contracts: [`src/description.md`](src/description.md) (`exec`), [`src/description-codemode.md`](src/description-codemode.md) (`codemode`)
- Architecture and deployment: [`docs/fastexec-design.md`](docs/fastexec-design.md), [`docs/fastexec-deployment.md`](docs/fastexec-deployment.md)

Run `cargo test` for local tests. On Windows, run `cargo test --no-run` and execute daemon test binaries from a shell outside any Windows Job.

Licensed under [Apache-2.0](LICENSE). Third-party notices are in [NOTICE](NOTICE). Default Windows builds embed [Microsoft ConPTY](vendor/conpty/README.md). The legacy Windows build embeds the winpty agent. Both use the MIT license.
