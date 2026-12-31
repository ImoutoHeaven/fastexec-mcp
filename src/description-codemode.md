Run JavaScript (default) or stateful Python as a task. Prefer this over multi-turn exec or read calls
to combine files, branch on tool results, or filter output. cwd applies to nested starts and relative paths.

- JavaScript ("js"): async function body. Top-level await, Promise.all, Promise.allSettled.
  text(value) writes strings verbatim or JSON. console methods join args with spaces. Returning a
  non-undefined value appends a string or JSON. exit() ends cleanly. Globals: TextEncoder, TextDecoder,
  atob, btoa, sleep(ms). No modules, Node APIs, or callback timers. sh`...` quotes interpolated scalars
  (sh.quote) and expands arrays (sh.join); leave ${...} unquoted. For multiline scripts:
  command: "python3 -", input: String.raw`...`.
- Python ("python"): Monty REPL. Omit sessionId on turn 1; reuse the 12-char ID from the status line
  or exec list (session <id>). One turn per session at a time. Successful turns save globals, functions,
  classes (64 MiB cap); errors, kill, or killAfterMs before commit roll back state (failed turn 1 yields
  no ID). Snapshots share local (64 cap) or daemon (256 cap, 24h idle TTL) namespace; eviction or
  shutdown invalidates IDs. Helpers: print, text(value), top-level await, await tools.read(path="file"),
  await sleep(ms), asyncio.gather(*calls) (positional), sh("cmd {} {}", a, xs), sh.quote/join,
  shlex.quote/join. Final expression displays its value. `tools.*` errors raise
  RuntimeError("ToolError[<code>] <tool>: <message>") with partial JSON when available. Use tools.exec
  with python3 for CPython or third-party packages.
- Read-only `fs` and YAML built-ins inspect files without shell calls (use `tools.write`/`tools.edit`
  to mutate). JS: `await fs.readText(path, {encoding?})` (whole file, `<= 4 MiB`; use `tools.read`
  for slices/media), `fs.readBytes(path)` (`Uint8Array`), `fs.stat(path, {followSymlinks?})`,
  `fs.exists(path)`, `fs.readdir(path)` (`[{name, kind}]`), `fs.glob(pattern?, opts?)`
  (`{root, paths, truncated}`), `fs.grep(pattern, opts?)` (`{matches, files?, counts?, truncated}`;
  match: `{path, line, column, text, before?, after?}`), sync `YAML.parse(text)`/`YAML.parseAll(text)`.
  Python: read-only `open()`, `pathlib.Path`, `os.walk`, `os.scandir`, `await fs.glob(...)`,
  `await fs.grep(...)` (snake_case), `await fs.read_text(path, encoding=...)`, sync
  `yaml.safe_load`/`yaml.safe_load_all`; `await fs.*` follows within-turn `os.chdir`. `glob` and `grep`
  return `cwd`-relative paths (absolute outside `cwd`), defaulting to `gitignore: true`,
  `hidden: false`, with `path`, `exclude`, `followSymlinks`, `maxDepth`, `types`/`typesNot`. `glob`
  accepts string or array `pattern`, `kind` (`file`|`dir`|`any`), `maxResults`. `grep` accepts string
  or array `path`, `include`, `fixedStrings`, `caseInsensitive`, `smartCase`, `word`, `multiline`,
  `context` (`0-10`), `mode` (`content`, `files_with_matches`, `files_without_match`, `count`),
  `maxMatches`, `maxCount`, `maxFileBytes`, `encoding`.
- Await tools.exec/read/write/edit with tool args (Python: dict or keywords). Results keep raw
  output/text separate from diagnostics. exec returns action, taskId, state, exitCode, output, logPath,
  truncation fields (nonzero exitCode is a result). write returns path, bytes. edit returns path,
  replacements, edits. JS ToolError has tool, code, message, and partial result (exec report on IO,
  {path, failures} on EDIT_FAILED, {taskId, logPath} on overload). Codes: VALIDATION, NOT_FOUND,
  IS_DIR, NOT_DIR, PERMISSION, ENCODING, OVERLOAD, LIMIT, CANCELLED, EDIT_FAILED, IO. Bad arg shapes may throw TypeError.
- Nested exec defaults: head (transcript: tail), maxBytes 4194304. Rejects head_tail and list
  maxBytes/truncate. Clean output, outputContains, outputMatches keep NUL; raw keeps ANSI and line
  endings; encoding overrides auto-detect. Window fields: detectedEncoding, encodingErrors,
  omittedLines, omittedRange, cutLines, omittedRows. Invalid bytes become U+FFFD; read logPath for
  captured bytes. Without waitMs/returnWhen, start waits until exit (even with input). Poll waits
  until exit except with resize/input/keys (2000 ms). With returnWhen, waitMs defaults to 30000. For a
  PTY, start with pty and returnWhen, then poll with input or keys. list returns
  {action, totalCount, tasks} plus treeEnded/treeUnconfirmed and Python
  replSessionId/replSessionRolledBack when set; folds children under parents, supports parentTaskId,
  marks only this script's tasks.
- Text read returns path, text, line counts, truncation fields. Omit offset/limit for a strict
  whole-file read (4 MiB max), or pass either for a slice (4 MiB max; UTF-8 default, optional
  ASCII-compatible WHATWG encoding like "gbk", "big5"). Oversized whole reads fail LIMIT; invalid bytes
  fail IO. Media read returns descriptor (kind, path, mimeType, bytes, attachable, optional
  note/sourceBytes). attach(value) accepts a path, attachable descriptor, current-turn nested handle,
  MCP image/audio/resource(blob), or base64 data URL. Outer responses include text and media blocks
  with 1-based attachment indices. Use inputless poll for overflow; reattach with bare taskId and
  deduplicate by index if uncertain.
- waitMs/returnWhen only stop waiting. Poll to continue. Script exit cancels pending calls.
  Completed writes persist. Started tasks keep running. Uncaught errors exit 1 with
  "Script error:". Per-script limits: 256 KiB code, 256 MiB VM memory, 8 concurrent starts, 8
  file/transcript ops, 1024 pending calls, 256 MiB pending bridge data, 64 MiB output, 4096 starts,
  1024 attachments. Shared disk quota: 4 GiB. JS attach throws TypeError (unattachable) or RangeError
  (quota). Concurrency: 4 local, 8 daemon/HTTP. Oversized results can fail after a tool runs; check
  effects before retrying. Literal NUL bytes in code are rejected; use \0 (JS) or \x00 (Python).
