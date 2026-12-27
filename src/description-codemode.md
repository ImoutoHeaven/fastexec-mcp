Run JavaScript (default) or stateful Python as a task. Prefer this over multi-turn exec or read calls
to combine files, branch on tool results, or filter output. cwd applies to nested starts and relative file paths.

- JavaScript ("js") runs an async function body. Use top-level await, Promise.all or
  Promise.allSettled. text(value) writes strings verbatim or JSON. console methods join arguments with
  spaces. A return value other than undefined appends a string or JSON. exit() ends successfully.
  TextEncoder, TextDecoder, atob, btoa and sleep(ms) are available. No modules, Node APIs or callback
  timers. sh`...` quotes interpolated scalars with sh.quote and expands arrays with sh.join. Leave
  ${...} unquoted. For multiline scripts, pass command: "python3 -" and input: String.raw`...`.
- Python ("python") runs a Monty REPL. Omit sessionId on turn 1; reuse the 12-char ID from the final
  status line or exec list (session <id>). One turn per session runs at once. Successful turns save
  globals, functions and classes (64 MiB cap); errors, kill or killAfterMs before commit roll back
  state, and failed turn 1 yields no ID. Snapshots share the local (64 cap) or daemon (256 cap, 24h
  idle TTL) namespace; eviction or shutdown invalidates IDs. Use print, text(value), top-level await,
  await tools.read(path="file"), await sleep(ms), asyncio.gather(*calls) (positional args),
  sh("cmd {} {}", a, xs), sh.quote/join and shlex.quote/join. A final expression displays its value.
  Tool errors raise RuntimeError("ToolError[<code>] <tool>: <message>") with partial JSON when
  available. Use tools.exec with python3 for CPython or third-party packages.
- Read-only `fs` and YAML built-ins cover local inspection without shell calls (use `tools.write`
  or `tools.edit` for mutations). JS exposes `await fs.readText(path, {encoding?})`,
  `fs.readBytes(path)` (`Uint8Array`), `fs.stat(path, {followSymlinks?})`, `fs.exists(path)`,
  `fs.readdir(path)`, `fs.glob(pattern?, opts?)`, `fs.grep(pattern, opts?)`, and sync
  `YAML.parse(text)` / `YAML.parseAll(text)`. Python supports read-only `open()`, `pathlib.Path`,
  `os.walk`, `os.scandir` (`Path.glob`/`rglob`), `await fs.glob(...)`, `await fs.grep(...)`
  (snake_case result), `await fs.read_text(path, encoding=...)`, and sync `yaml.safe_load` /
  `yaml.safe_load_all`. `fs.glob` and `fs.grep` honor `.gitignore` by default; `glob` accepts
  array `pattern`, `include`, and `types`/`typesNot`, and `grep` accepts array `path`,
  `smartCase`/`smart_case`, `word`, `types`/`typesNot`, `mode` (`content`, `files_with_matches`,
  `files_without_match`, `count`), `maxCount`, and `multiline` (`endLine`). Results include
  `bytesRead`/`walkErrors` and sparse `truncatedReason` (snake_case in Python).
- Await tools.exec/read/write/edit with the tool's arguments (Python accepts a dict or keywords).
  Results contain raw output/text and separate diagnostics. exec returns action, taskId, state,
  exitCode, output, logPath and truncation fields. Nonzero exitCode is a result. write returns path and
  bytes. edit returns path, replacements and edits. In JS, ToolError carries tool, code, message and
  available partial result (full exec report on IO, {path, failures} on EDIT_FAILED, {taskId, logPath}
  after exec overload). Codes include VALIDATION, NOT_FOUND, OVERLOAD, LIMIT, CANCELLED, EDIT_FAILED
  and IO. Wrong argument shapes can throw TypeError.
- Nested exec defaults to head (transcript: tail) and maxBytes 4194304. It rejects head_tail and list
  maxBytes/truncate. Clean output, outputContains and outputMatches keep NUL. raw preserves ANSI
  and line endings. encoding overrides auto-detection. detectedEncoding, encodingErrors, omittedLines,
  omittedRange, cutLines and omittedRows describe the window. Invalid bytes become U+FFFD. Read
  logPath for captured bytes. With no waitMs or returnWhen, start waits until exit even with input. Poll
  waits until exit too, except with resize/input/keys (2000 ms). With returnWhen, waitMs defaults
  to 30000 for both. For a PTY, start with pty and returnWhen, then poll with input or keys. list
  returns {action, totalCount, tasks} with treeEnded/treeUnconfirmed and Python
  replSessionId/replSessionRolledBack when set, folds children under parents, and supports
  parentTaskId. It marks only this script's tasks.
- Text read returns path, text, line counts and truncation fields. Omit offset/limit for a strict
  whole-file read up to 4 MiB, or set either for a slice up to 4 MiB (UTF-8 default, no auto-decode;
  optional ASCII-compatible WHATWG encoding, e.g. "gbk", "big5"). Oversized whole-file reads fail
  with LIMIT and invalid bytes with IO. Media read returns a descriptor (kind, path, mimeType,
  bytes, attachable, optional note/sourceBytes). attach(value) takes a path, attachable descriptor,
  current-turn nested attachment handle, MCP image/audio/resource(blob) or base64 data URL. Outer
  responses contain text and media blocks with 1-based attachment indices. Use inputless poll for
  overflow. Reattach with the bare taskId and deduplicate by index if delivery is uncertain.
- waitMs and returnWhen end the caller's wait. Use exec poll to continue, or kill to stop. Ending
  cancels pending calls. Completed file operations stand and started tasks keep running. Uncaught
  errors exit 1 with "Script error:". Limits per script include 256 KiB code, 256 MiB VM memory, 8
  concurrent starts, 8 file/transcript operations, 1024 pending calls, 256 MiB pending bridge data, 64
  MiB output, 4096 starts and 1024 attachments. The 4 GiB disk quota is shared. JS attach throws
  TypeError for an unattachable descriptor and RangeError at quota. Up to 4 scripts run locally or 8 in
  daemon/HTTP. An oversized result can fail after a tool runs. Check effects before retrying.
  Literal NUL bytes in code are rejected; use \0 (JS) or \x00 (Python).
