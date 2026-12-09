# Spec: Python Codemode `sh` Sugar, Transitional `shlex` Shim, and `exec list` Session Visibility

Status: Converged (Round 2 — All 3 Reviewers Pass)  
Target Repo: `/root/fastexec-mcp` (baseline `dfaea56`, v0.19.0)  
Scope: Architecture & specification only

---

## 1. Problem & First-Principles Motivation

Three concrete gaps affect Python stateful REPL (`codemode`, `language: "python"`, Monty `1.7.0`):

1. **`shlex` is unavailable at runtime despite being documented**: `src/description-codemode.md` advertises `shlex.quote/join` for Python `codemode`, and `docs/specs/python-stateful-codemode.md` skipped a Python `sh` helper assuming Monty `1.7.0` bundled `shlex`. In reality, Monty `1.7.0` does not ship `shlex` (upstream [pydantic/monty#1475](https://github.com/pydantic/monty/pull/1475) vendored CPython's `shlex.py` on `main` after `1.7.0` was released, and `1.8.0` is not yet published on crates.io). Importing `shlex` currently falls through `handle_os_call` and raises `ModuleNotFoundError: No module named 'shlex'`.
2. **Python lacks `sh` shell-quoting syntactic sugar**: JavaScript `codemode` provides built-in `sh\`...\``, `sh.quote`, and `sh.join` so callers safely interpolate shell commands without boilerplate. Monty `1.7.0` rejects PEP 750 t-strings (`t"..."`) at parse time, and ordinary f-strings evaluate eagerly before any function can intercept interpolations.
3. **`exec list` hides Python REPL `sessionId`**: `codemode` start, `exec poll`, and `exec kill` already surface `ReplSessionReport` (`Committed(id)` / `RolledBack(id)`), but `exec list` omits it in both agent text (`src/render/list.rs`) and nested JSON (`src/codemode/encode.rs`). After context compaction or background completion, an agent inspecting `exec list` cannot recover a live Python session ID without extra `poll` calls.

---

## 2. Ponytail (`full`) Scope & Explicit Exclusions

This design adds zero new crate dependencies, zero host-worker IPC protocol frames, zero new MCP tools/actions, and zero new lock ordering. All quoting/formatting logic lives in `src/codemode/python_worker.rs` (currently 1,155 production lines, leaving ~345 lines below `tests/dag_axioms.rs`'s 1,500-line cap); `exec list` reuses `ReplSessionReport` already stored on `ScriptControl`.

### Explicitly Skipped (Not Built)

- **Pinning Monty to an unreleased git commit**: Skipped. Keeps `Cargo.toml` on reproducible crates.io releases (`=1.7.0`) and avoids unversioned upstream `main` churn.
- **`shlex.split` / `shlex.shlex` lexer class**: Skipped. `codemode` constructs commands for `tools.exec` rather than lexing shell input; full CPython `shlex` arrives automatically when upgrading to Monty `1.8.0`.
- **Source-level Python preprocessor / AST rewriting for f-strings**: Skipped. Rewriting guest source corrupts line numbers, tracebacks, and REPL semantics.
- **Making `sh(...)` execute bash (`tools.exec`)**: Skipped. Violates separation between command construction and process execution (`cwd`, `pty`, `waitMs`, `returnWhen`) and diverges from JS `sh`.
- **Porting other JS globals (`console`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`, `exit`)**: Skipped. Python/Monty already provides native `print`, `str.encode`/`bytes.decode`, and `base64`; `exit()` remains skipped per `docs/specs/python-stateful-codemode.md`.
- **Live `ReplStore` expiry lookup inside `exec list`**: Skipped. Avoids taking `ReplStore`'s lock on the `exec list` hot path; reusing an evicted/expired `sessionId` already returns a clear error matching `exec poll`.
- **Template format specs (`{x:10}`, `{x!r}`), attribute/index traversal (`{a.b}`, `{a[0]}`), or non-ASCII placeholder identifiers**: Skipped. Quoting owns stringification; disallowing traversal eliminates reflection surface and keeps the parser minimal.

### Intentional Shortcuts

- `shortcut: transitional worker-side OsFunctionCall::Import("shlex") shim exposing str-only quote and join on Monty 1.7.0; delete the shim when bumping monty to >= 1.8.0 (where Monty resolves vendored stdlib shlex.py before suspending to Import).`
- `shortcut: exec list surfaces each finished task's recorded ReplSessionReport without querying ReplStore for post-commit LRU eviction or TTL expiry; upgrade only if callers need live expiry badges in list output.`

---

## 3. MIT Axiomatic Design — Strictly Lower-Triangular Matrix

### Functional Requirements (FRs)

- **FR1 (Safe POSIX Shell Quoting Primitive)**: Quote UTF-8 strings into POSIX single-quoted shell words, rejecting NUL bytes (`\0`), with zero regex ambiguity.
- **FR2 (Python Built-in `sh` Sugar)**: Provide a zero-import global callable `sh` supporting `sh(template, /, *args, **kwargs)`, `sh.quote(value)`, and `sh.join(values)` (accepting `str` and finite `int`/`float` excluding `bool`, expanding `list`/`tuple` via `sh.join`), failing fast on unused template args, isolating `object_id` dispatch, and surviving multi-turn REPL `dump`/`Dump::load` snapshots.
- **FR3 (Transitional `import shlex` Compatibility)**: Support `import shlex` and `from shlex import quote, join` across multi-turn REPL snapshots with **strictly `str`-only** semantics (a strict subset of CPython's `shlex.py`), guaranteeing zero breaking regressions when Monty `1.8.0` lands.
- **FR4 (`exec list` Python Session Visibility)**: Surface committed/rolled-back Python REPL `sessionId` on finished tasks in both agent-facing `exec list` text and nested `ListTaskDto` JSON without introducing new lock-nesting orders, torn `running`+`session` states, or collisions with the daemon `session` field.
- **FR5 (MCP Documentation & Word Budget)**: Update `src/description-codemode.md` (word-neutral or net-negative to preserve cross-platform headroom under `tests/mcp/protocol.rs`'s 3,500-word cap) and sync `README.md` / `docs/fastexec-design.md`.

### Design Parameters (DPs)

- **DP1**: Pure Rust primitive `sh_quote_str(&str) -> Result<String, MontyException>` plus `sh_quote_scalar`, `sh_join_sequence`, and `sh_format_template` in `src/codemode/python_worker.rs`.
- **DP2**: Built-in `sh` host object constructed as a single `MontyObject::class_type("sh", SH_ID, true, false, [("quote", ...), ("join", ...)])` bound via `turn_inputs()` and `resolve_builtin_name()`, with `handle_function_call` dispatching on `(call.object_id, call.function_name.as_str())` first.
- **DP3**: `OsFunctionCall::Import(args)` handler for `args.module == "shlex"` returning `MontyObject::module("shlex", SHLEX_MODULE_ID, [("quote", ...), ("join", ...)])`, plus `str`-only `"shlex.quote"` and `"shlex.join"` arms under `(None, ...)` in `handle_function_call`.
- **DP4**: `ScriptControl::repl_session(&self) -> Option<ReplSessionReport>` in `src/tasks/script.rs`; `pub(crate) repl_session: Option<ReplSessionReport>` on `ListedTask` populated in `Tasks::listed` (`src/tasks/query.rs`) after dropping `self.registry` **only when `snapshot.state != "running"`**; rendered at the start of `TopRow.tail` (`src/render/list.rs`) and serialized as `replSessionId` / `replSessionRolledBack` on `ListTaskDto` (`src/codemode/encode.rs`).
- **DP5**: Word-neutral wording update in `src/description-codemode.md` and doc sync in `README.md` / `docs/fastexec-design.md`, verified against `tests/mcp/protocol.rs` (3,500-word cap across all OS limits).

### Design Matrix (`FR = [A] × DP`)

```
        DP1  DP2  DP3  DP4  DP5
FR1  [   X    0    0    0    0  ]
FR2  [   X    X    0    0    0  ]
FR3  [   X    0    X    0    0  ]
FR4  [   0    0    0    X    0  ]
FR5  [   0    0    0    0    X  ]
```

Every entry above the main diagonal is `0` (**strictly lower-triangular**), `DP1..DP3` (confined to `src/codemode/python_worker.rs`) are completely orthogonal to `DP4` (`tasks` / `render` / `encode`), and `DP2` (`sh` with numeric coercion) is decoupled from `DP3` (`shlex` strictly `str`-only).

---

## 4. Detailed Design

### 4.1 Quoting & Template Formatting (DP1 — `src/codemode/python_worker.rs`)

#### `sh_quote_str(s: &str) -> Result<String, MontyException>`
- If `s.contains('\0')`, return `ValueError("sh.quote string must not contain NUL (U+0000).")` (idiomatic Python `ValueError` for invalid string content, contrasting with JS `prelude.js` which throws `TypeError`).
- Always return POSIX single-quoted form: `'...'` with every `'` replaced by `'\''` (empty string `""` -> `"''"`).

#### `sh_quote_scalar(obj: ObjectRef<'_>) -> Result<String, MontyException>`
Dispatch explicitly on `obj.type_name()` (verified against `monty-types 1.7.0` `ObjectRef` API):
- `"str"` -> `sh_quote_str(obj.as_str().unwrap_or(""))` (Monty strings are Rust UTF-8 `String`, so lone surrogates cannot occur).
- `"int"` -> `sh_quote_str(&obj.to_string())` (`fmt::Display for ObjectRef` renders both `MontyNode::Int(i64)` and `MontyNode::BigInt` in exact decimal, handling `10**100` losslessly).
- `"float"` -> check `obj.as_float().is_some_and(f64::is_finite)`; if non-finite (`NaN`, `inf`, `-inf`), return `TypeError("sh.quote requires a str or finite int/float.")`; otherwise `sh_quote_str(&obj.to_string())` (`fmt::Display` uses Monty's `FormatFloat`, matching CPython `str(float)`: `1.0` -> `'1.0'`, `-0.0` -> `'-0.0'`, `1e20` -> `'1e+20'`).
- `"bool"` and all other types (`NoneType`, `bytes`, `list`, `tuple`, `dict`, etc.) -> `TypeError("sh.quote requires a str or finite int/float.")`.

#### `sh_join_sequence(obj: ObjectRef<'_>, str_only: bool) -> Result<String, MontyException>`
- Accept only `list` or `tuple` (`matches!(obj.type_name(), "list" | "tuple")`). Explicitly reject `str`, `bytes`, `dict`, `set`, and scalars with `TypeError` (e.g., `"sh.join requires a list or tuple."` / `"shlex.join requires a list or tuple of strings."`).
- For each element:
  - If `str_only` (`shlex.join`): require `item.type_name() == "str"` (else `TypeError("shlex.join elements must be str.")`), then call `sh_quote_str`.
  - Otherwise (`sh.join` / `sh(...)` list expansion): call `sh_quote_scalar` (rejecting nested lists/tuples with `TypeError`).
- Join quoted elements with `" "`. Empty `[]` or `()` returns `""`.

#### `sh_format_template(args: &CallArgs) -> Result<String, MontyException>`
- Effective Python signature: **`sh(template, /, *args, **kwargs)`** (positional-only `template`, so `sh("echo {template}", template="x")` works without colliding with the parameter name, while `sh()` or `sh(template="echo hi")` raises `TypeError("sh() requires a template string as its first positional argument.")`).
- `template` must have `type_name() == "str"` (`TypeError` otherwise) and must not contain `\0` (`ValueError("sh template must not contain NUL (U+0000).")`).
- Positional interpolation arguments are `pos_args = args[1..]` (tracked with `used_pos: Vec<bool>`); keyword arguments are `kwargs` (all keys must be `str`, tracked with `used_kw: HashSet<&str>`).
- Single-pass scanner over `template`:
  - `{{` -> emit `{`; `}}` -> emit `}`.
  - Lone `}` -> `ValueError("Single '}' encountered in sh template.")`.
  - Unclosed `{` -> `ValueError("Single '{' encountered in sh template.")`.
  - `{field}` (substring between `{` and `}`):
    - Reject nested `{`, `:`, `!`, `.`, `[`, `]`, whitespace, or invalid syntax -> `ValueError("sh template placeholders only support {}, {0}, or {name}.")`.
    - `field == ""` (auto positional): forbid mixing with explicit numeric indices (`ValueError("Cannot switch from manual to automatic field numbering in sh template.")`); resolve `pos_args[next_idx]`, increment `next_idx`, set `used_pos[idx] = true`. Out of range -> `IndexError`.
    - `field` all ASCII digits (explicit positional, e.g. `{0}`, `{01}`): forbid mixing with auto positional (`ValueError`); parse via `field.parse::<usize>()` mapping overflow to `IndexError` (not panic or `ValueError`); resolve `pos_args[idx]` (out of range -> `IndexError`), set `used_pos[idx] = true`. Reusing the same index (`sh("cp {0} {0}.bak", p)`) is permitted.
    - `field` matches ASCII identifier `^[A-Za-z_][A-Za-z0-9_]*$` (non-ASCII identifiers like `{变量}` intentionally rejected with `ValueError`): look up in `kwargs` (missing -> `KeyError`), insert into `used_kw`. Reusing the same name is permitted.
    - Anything else -> `ValueError`.
  - Formatting each resolved placeholder value:
    - If `matches!(val.type_name(), "list" | "tuple")` -> `sh_join_sequence(val, false)`.
    - Otherwise -> `sh_quote_scalar(val)`.
- **Fail-fast unused-argument check**:
  - After scanning `template`, if any `used_pos` entry is `false` or any kwarg key is absent from `used_kw`, raise `ValueError` reporting the unused positional count and/or unused keyword name(s).

### 4.2 Built-in `sh` Object, Dispatch Isolation & Snapshot Stability (DP2)

- Single deterministic UUID constant (matching `TOOLS_MODULE_ID` pattern):
  - `const SH_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-shobj01");`
- `sh_object() -> MontyObject`:
  ```rust
  MontyObject::class_type(
      "sh",
      SH_ID,
      true,  // host_defined
      false, // is_dataclass (must be false so dataclasses.is_dataclass(sh) is False)
      [
          (MontyObject::string("quote"), MontyObject::function("sh.quote", None)),
          (MontyObject::string("join"), MontyObject::function("sh.join", None)),
      ],
  )
  ```
  Using `MontyObject::class_type` directly avoids an unnecessary second UUID and dummy `class_instance` wrapper: `sh(...)` suspends via `HostClassType::py_call` as `FunctionCall { function_name: "__call__", object_id: Some(SH_ID) }`, while `sh.quote` and `sh.join` resolve directly from eager attributes. (Note: `callable(sh)` returns `False` in Monty `1.7.0` because `HeapData::is_callable` omits host classes; tests should call `sh(...)` directly rather than asserting `callable(sh)`.)
- Bind `"sh"` in `turn_inputs()` and `resolve_builtin_name()`.
- **Strict `call.object_id` isolation in `handle_function_call`**:
  Dispatch on `(call.object_id, call.function_name.as_str())` **before** any global builtin arm so `sh.text(...)`, `sh.sleep(...)`, `sh.attach(...)`, or `sh.nope()` can never hijack top-level builtins or leak `NameError`:
  - `(Some(id), "__call__") if id == SH_ID` -> `sh_format_template(&call.args)`.
  - `(Some(id), attr) if id == SH_ID` -> `AttributeError(format!("'sh' has no attribute '{attr}'"))`.
  - `(Some(_), attr)` -> `AttributeError(format!("object has no attribute '{attr}'"))`.
  - `(None, ...)` -> global/module functions (`tools.*`, `sleep`, `text`, `attach`, `sh.quote`, `sh.join`, `shlex.quote`, `shlex.join`, fallback `ExtFunctionResult::NotFound`).
- Multi-turn safety: storing `s = sh` in Turn 1 persists `SH_ID` across `dump`/`Dump::load`, so `s("echo {}", "hi")`, `s.quote(...)`, and `s.join(...)` continue working in Turn 2+.

### 4.3 Transitional `shlex` Shim (DP3)

- Deterministic UUID: `const SHLEX_MODULE_ID: MontyUuid = MontyUuid::from_bytes(*b"fastexec-shlex01");`
- `shlex_module() -> MontyObject`:
  - `MontyObject::module("shlex", SHLEX_MODULE_ID, [("quote", MontyObject::function("shlex.quote", None)), ("join", MontyObject::function("shlex.join", None))])`.
- In `handle_os_call`:
  - Match `OsFunctionCall::Import(args) if args.module == "shlex"` and resume with `shlex_module()`.
  - All other unknown imports continue falling through to `other.on_no_handler()` (`ModuleNotFoundError`).
  - (Note: Monty `1.7.0` does not cache host-imported modules in `vm.modules`, so repeated `import shlex` statements each consume 1 local worker suspension with 0 host IPC; `from shlex import *` binds `quote` and `join`, `from shlex import split` raises `ImportError`, and `import shlex.sub` raises `ModuleNotFoundError`.)
- In `handle_function_call` under `(None, ...)`:
  - `"shlex.quote"` -> require 1 positional arg, 0 kwargs, `arg.type_name() == "str"` (else `TypeError("shlex.quote requires a str.")`) -> `sh_quote_str`.
  - `"shlex.join"` -> require 1 positional arg, 0 kwargs -> `sh_join_sequence(arg, true)` (strictly `list`/`tuple` of `str`).
- **Monty `1.8.0` migration**: Because `"shlex.quote"` and `"shlex.join"` accept only `str` (a strict subset of CPython's `shlex.py`), upgrading to `monty >= 1.8.0` and deleting the shim cannot break any script that worked on `1.7.0`. Tests for `shlex` should assert POSIX shell round-trip equivalence rather than exact single-quoting of safe ASCII strings (since CPython leaves safe ASCII unquoted).

### 4.4 `exec list` Python REPL Session Visibility (DP4)

1. **`src/tasks/script.rs`**:
   - Add `pub(crate) fn repl_session(&self) -> Option<ReplSessionReport>` returning `lock(&self.ledger).session.clone()`.
2. **`src/tasks/query.rs`**:
   - Add `pub(crate) repl_session: Option<ReplSessionReport>` to `ListedTask` (using `pub(crate)` visibility because `src/tasks.rs` declares `pub(crate) mod script`). Update the 13 existing `ListedTask` struct literals in `src/tasks/tests.rs` (10) and `src/render/tests.rs` (3).
   - In `Tasks::listed`, populate `repl_session` **after** dropping `self.registry` (alongside `populate_held`), **gated on `item.snapshot.state != "running"`**:
     ```rust
     if item.snapshot.state != "running" {
         item.repl_session = item.task.script().and_then(ScriptControl::repl_session);
     }
     ```
     This preserves strict lock ordering and prevents a torn `running` + `replSessionId` row when a Python turn completes between `snapshot_listed_task` and the post-lock pass. All running Python tasks (Turn 1 or resumed Turn 2+) and failed/killed first-turn tasks therefore have `repl_session == None`.
   - Memory lease: `snapshot_listed_task` already reserves `+512` bytes per listed row, covering the 12-char ASCII `sessionId`.
3. **`src/render/list.rs`**:
   - Format optional session segment identically to `src/render/exec.rs:1062-1071`:
     - `ReplSessionReport::Committed(id)` -> ` · session {id}`
     - `ReplSessionReport::RolledBack(id)` -> ` · session {id} (rolled back)`
   - Place the session segment at the start of `TopRow.tail` (right after `elapsed_pty` / `summary`, before `owner` and `command`), preserving `fit_row` tiers 1–7 and `RowAck` while keeping ` · session <id>` ahead of long-command truncation.
4. **`src/codemode/encode.rs`** (currently 1,462 production lines; keep additions concise to stay well under `MAX_PROD_LINES = 1500`):
   - Add two optional flat fields to `ListTaskDto<'a>` (avoiding collision with existing daemon `session: Option<&'a str>`):
     - `#[serde(skip_serializing_if = "Option::is_none")] repl_session_id: Option<&'a str>`
     - `#[serde(skip_serializing_if = "is_false")] repl_session_rolled_back: bool`
   - Populated from `item.repl_session`:
     - `None` -> `(None, false)` (omitted from JSON; zero impact on bash, JS codemode, or running/failed-first-turn Python rows).
     - `Some(Committed(id))` -> `(Some(id.as_str()), false)`.
     - `Some(RolledBack(id))` -> `(Some(id.as_str()), true)`.

### 4.5 Documentation & Word Budget (DP5)

- `tests/mcp/protocol.rs` enforces a 3,500-word budget across `server_instructions`, tool descriptions, and schema descriptions; Linux is currently at ~3,460/3,500 words (and Windows/macOS have even tighter headroom).
- Edits to `src/description-codemode.md` MUST be **word-neutral or net-negative**: tighten existing wording in place to mention `sh("cmd {} {}", a, xs)` / `sh.quote/join` alongside `shlex.quote/join` without increasing total word count.
- Sync `README.md` and `docs/fastexec-design.md` to match code reality (not counted in MCP tool word budget).

---

## 5. Verification & Test Matrix

1. **Worker unit tests (`src/codemode/python_worker.rs`)**:
   - `sh.quote`: empty string, spaces, single quotes, `$HOME`, backticks, newlines, `0`, `-3.5`, `1.0` (`'1.0'`), `-0.0` (`'-0.0'`), `1e20` (`'1e+20'`), huge `BigInt` (`10**100`); rejects `bool`, `None`, `NaN`, `inf`, `-inf`, `bytes`, `list`, NUL `\0` (`ValueError`), wrong arity/kwargs (`TypeError`).
   - `sh.join`: empty list/tuple, mixed scalars, single item; rejects `str`, `bytes`, nested list, `bool` element, NUL element (`ValueError`), wrong arity (`TypeError`).
   - `sh(template, /, *args, **kwargs)`: positional `{}`, indexed `{0}`, reused `{0} {0}`, `{01}`, named `{pat}`, reused `{x} {x}`, `sh("echo {template}", template="x")`, list/tuple expansion, empty list expansion, `{{` / `}}` literal braces (`awk '{{print $1}}' {}`); rejects `sh()` / `sh(template="x")` (`TypeError`), non-`str` template (`TypeError`), mixed `{}` + `{0}` (`ValueError`), missing positional (`IndexError`), overflowing index `{99999999999999999999999999}` (`IndexError`), missing keyword (`KeyError`), unused positional/keyword including `sh("echo {0} {0}", a, b)` (`ValueError`), lone `{`/`}` (`ValueError`), format specs `{x:10}`/`{x!r}` (`ValueError`), attribute/index `{a.b}`/`{a[0]}` (`ValueError`), non-ASCII identifier `{变量}` (`ValueError`), NUL in template or arg (`ValueError`).
   - `sh` object isolation & persistence: `sh.text("hi")`, `sh.sleep(10)`, `sh.attach("x")`, `sh.nope()` all raise `AttributeError` (never invoke global builtins or raise `NameError`); `dataclasses.is_dataclass(sh)` is `False`; `s = sh` survives `dump`/`Dump::load` into Turn 2.
   - `import shlex` & `from shlex import quote, join` & `from shlex import *`: works in Turn 1 and persists across `dump`/`Dump::load` into Turn 2; `shlex.quote(123)` and `shlex.join([123])` raise `TypeError` (strict `str`-only); `shlex.quote("a\0b")` raises `ValueError`; `from shlex import split` raises `ImportError`; `import shlex.sub` and `import nonexistent_pkg` raise `ModuleNotFoundError`.
2. **End-to-end Python codemode & `exec list` tests (`src/codemode/python_tests.rs`, `tests/mcp/codemode.rs`, `src/render/tests.rs`)**:
   - `sh("printf '%s\\n' {}", args)` and `shlex.join(args)` executed via `await tools.exec(...)` round-trip tricky strings verbatim through real bash.
   - `exec list` agent text shows ` · session <id>` for committed Python turn, ` · session <id> (rolled back)` for rolled-back turn, and omits `session` for JS codemode, bash tasks, running Python tasks, and failed first-turn Python tasks.
   - Nested `tools.exec(action="list")` JSON includes `replSessionId` / `replSessionRolledBack` on finished Python tasks with a session and omits them on bash, JS, and running/failed-first-turn Python tasks.
3. **Existing gates**:
   - `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `tests/dag_axioms.rs` (including 1,500-line cap), `tests/mcp/protocol.rs` (3,500-word budget), full `cargo test`.
