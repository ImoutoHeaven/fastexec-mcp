# Deployment and platform setup

## Platform prerequisites

Linux release binaries link musl statically and run on Alpine without a glibc compatibility layer. Install GNU bash with `apk add bash` on Alpine or `pkg install bash` on FreeBSD.

Builds require Rust 1.98 or newer (Rust 2024 edition) and a C compiler. Linux musl builds need `musl-tools`. FreeBSD source builds need FreeBSD 15.1 or newer, `llvm`, and `LIBCLANG_PATH` pointed at its library directory. Android builds run in Termux with GNU bash (`$PREFIX/bin/bash` is checked before `PATH`); running the Termux test suite also requires Clang and Perl.

macOS release binaries are unsigned. After verifying `SHA256SUMS`, clear the quarantine attribute if macOS blocks the extracted binary:

```bash
xattr -d com.apple.quarantine fastexec
```

On macOS, stop a foreground `fastexec daemon run` before replacing or removing its executable. It starts task helpers from that path. Restart the daemon after installing the new binary.

## Tier 3 legacy platforms

Opt-in Cargo features `legacy-linux` and `legacy-windows` support older operating systems from source without changing default builds or shipping release archives.

For Linux kernel 3.10+ (such as CentOS 7 with glibc 2.17), build a static musl binary:

```bash
cargo build --release --locked --features legacy-linux --target x86_64-unknown-linux-musl
```

The legacy build still prefers pidfds. Without them, Fastexec rechecks process ancestry and start time in `/proc` before calling `kill(2)`. PID reuse between that check and the signal remains possible. Without `TIOCGPTPEER`, it opens the PTY slave by name. It probes `locale -a` instead of assuming `C.UTF-8`.

For Windows 7 SP1, 8, and 8.1 x64, install [Git for Windows 2.46.x](https://github.com/git-for-windows/git/releases) (the last series supporting Windows 7) and link against `YY_Thunks_for_Win7.obj` from [YY-Thunks](https://github.com/Chuyu-Team/YY-Thunks/releases):

```powershell
$env:FASTEXEC_YY_THUNKS_OBJ = "C:\path\to\objs\x64\YY_Thunks_for_Win7.obj"
cargo build --release --locked --features legacy-windows
```

Build on Windows with x64 MSVC and the C++ build tools. Cargo compiles the [vendored winpty fork](../vendor/winpty/fastexec/README.md) offline and embeds its agent in `fastexec.exe`. Only the first PTY request extracts the verified executable into a private directory. Each PTY starts one agent and one hidden console. Pipe tasks require neither.

The legacy build uses winpty even on newer hosts. It supports interactive text, native key events, screen waits, resizing and transcripts. The agent samples more frequently during activity and backs off when idle. Rapid redraws, scrollback and alternate-screen history can disappear between samples. Raw PTY output is reconstructed VT. Wrapped rows can stay split when the window widens. The agent reconstructs 16 colors. Unicode width, keyboard modes and terminal queries can lose information. A resync can repeat old text. Use `screenAppears` for new rows. Quiet waits measure observed output. Every transcript carries a warning and structured results set `transcriptIncomplete`. A size that the display or font cannot accommodate fails explicitly. Prefer pipes for exact logs and the default Windows build for modern VT behavior.

The legacy build falls back to breakaway or ToolHelp32 PID cleanup if a Windows 7 parent Job forbids nested Jobs. The PID fallback keeps a handle to each verified descendant and continues tracking it after its parent exits. It can miss a branch if an intermediate process exits before verification. Only a Job guarantees kill-on-close. Run outside that restrictive Job when complete tree ownership matters.

CI runs both legacy platforms under KVM. The Linux job first runs targeted unit tests (`files::`, `platform::tree_linux::`, `platform::unix_pty::`) and a non-root smoke test under [the seccomp profile](../scripts/ci/seccomp-linux-3.10.json), which forces `ENOSYS` on newer syscalls (leaving `statx` and `getrandom` allowed) and `ENOTTY` on `TIOCGPTPEER`. It then boots a cached CentOS 7.9 image (kernel 3.10, XFS, SELinux Enforcing, glibc 2.17, bash 4.2) to run the full prebuilt musl suite and smoke test.

The Windows job runs the standalone native probe and checks the PE headers and imports of both Fastexec and its embedded agent against the Win7 export list, then boots a Windows 7 SP1 KVM guest to run the full prebuilt suite and smoke test. For pull requests from forks, the private Win7 image is unavailable. CI runs the legacy suite and smoke test as SYSTEM on a modern Windows runner, then runs the unprivileged tests there.

CI uses a temporary standard account for the unprivileged tests on Ubuntu, Alpine (amd64 and arm64), CentOS 7.9, FreeBSD 15.1, macOS, Windows x64, Windows 11 ARM64, and Windows 7 SP1. The suite runs file operations, `exec`, and `codemode` without elevation or sudo. It starts and stops a shared daemon in the account's runtime directory and checks that denied writes and edits leave the target unchanged and no temporary files behind. It tests PTY input and resizing, including the legacy winpty backend.

Android CI checks ARMv7, builds ARM64 tests, and runs x86_64 emulator checks as the ADB shell (UID 2000). It does not run the suite under a Termux app UID.

To smoke-test a Windows 7 VMware guest from a host with `vmrun`:

```bash
WIN7_VMX=/path/to/win7.vmx WIN7_SNAPSHOT=clean WIN7_GUEST_USER=user WIN7_GUEST_PASS=pass \
  python3 scripts/ci/run-win7-vm-smoke.py target/release/fastexec.exe
```

## Running HTTP under a service manager

A systemd user unit shares `XDG_RUNTIME_DIR` with the user's shells, so `fastexec daemon status` and `fastexec daemon stop` reach the managed daemon:

```ini
# ~/.config/systemd/user/fastexec.service
[Unit]
Description=fastexec daemon

[Service]
Type=exec
ExecStart=%h/.local/bin/fastexec daemon run --http 127.0.0.1:8765
EnvironmentFile=%h/.config/fastexec.env
WorkingDirectory=%h
Restart=on-failure

[Install]
WantedBy=default.target
```

Put `FASTEXEC_HTTP_TOKEN=<token>` and `FASTEXEC_HTTP_ALLOW_REMOTE=1` in `~/.config/fastexec.env`, then enable the unit and lingering (so it starts without an active login session):

```bash
systemctl --user daemon-reload
systemctl --user enable --now fastexec
loginctl enable-linger <user>
```

On Windows, [nssm](https://nssm.cc/usage) runs the daemon under your user account so tasks inherit your profile and permissions:

```powershell
nssm install fastexec "C:\path\to\fastexec.exe" "daemon run --http 127.0.0.1:8765"
nssm set fastexec AppDirectory "C:\Users\<user>"
nssm set fastexec AppEnvironmentExtra "FASTEXEC_HTTP_TOKEN=<token>" "FASTEXEC_HTTP_ALLOW_REMOTE=1" "LOCALAPPDATA=C:\Users\<user>\AppData\Local"
nssm edit fastexec
nssm start fastexec
```

Use `nssm edit` to set the Log on account instead of passing a password on the command line. Pass all environment entries in a single `AppEnvironmentExtra` call because later calls replace the block. Set `LOCALAPPDATA` explicitly so the service and the user's shell agree on the runtime root. Services run in Session 0 with no desktop, so workloads that need a visible window belong in Task Scheduler ("at logon") instead.

## Behind a reverse proxy

If a reverse proxy forwards the public `Host`, set `FASTEXEC_HTTP_ALLOW_REMOTE=1` even on a loopback bind. Strip any external path prefix before forwarding so `/mcp` and `/t/<id>` reach the daemon.

To expose several machines under one domain, assign each daemon its own prefix and port. Export `FASTEXEC_HTTP_TOKEN` in the shell that starts the daemon. Set `FASTEXEC_PUBLIC_URL` to include the public origin and prefix in transfer links.

```bash
FASTEXEC_TRANSFER=true \
FASTEXEC_PUBLIC_URL=https://example.com/mac/ \
FASTEXEC_HTTP_ALLOW_REMOTE=1 \
fastexec daemon start --http 127.0.0.1:8765
```

```nginx
location /mac/ {
    proxy_pass http://127.0.0.1:8765/;
    proxy_http_version 1.1;
    proxy_set_header Host $http_host;
    proxy_set_header X-Forwarded-Proto $scheme;
    client_max_body_size 4m;
}
```

Clients connect to `https://example.com/mac/mcp`. The nginx limit of 4 MiB per request also applies to uploads. For larger uploads, send each chunk in a separate PUT request with `?offset=<bytes-already-uploaded>` or set a higher `client_max_body_size` in a separate location for `/mac/t/`.

For Cloudflare, use a named tunnel. Quick Tunnels do not support server-sent events. See [Cloudflare's connection limits](https://developers.cloudflare.com/fundamentals/reference/connection-limits/) for plan limits.

## Stateless HTTP mode

Set `FASTEXEC_HTTP_STATELESS=true` (default `false`) when serving legacy (`<= 2025-11-25`) MCP clients over `--http` behind an OAuth gateway or reverse proxy that evicts or drops session bindings across restarts.

In stateless mode, `POST /mcp` handles `initialize` without returning an `Mcp-Session-Id` header, `notifications/initialized` returns `202 Accepted`, and `GET` or `DELETE` on `/mcp` returns `405 Method Not Allowed`. Tool calls return JSON and upgrade to SSE when emitting progress notifications. All stateless callers sharing the same `FASTEXEC_HTTP_TOKEN` share one session for `scope: "session"` task lists and background notices; configure multiple bearer tokens if separate task views are needed.

## Patch policy and session ownership

`FASTEXEC_PATCH` defaults to `off`, accepts only `on` or `off`, and fails startup on any other value. Local stdio reads `FASTEXEC_PATCH` from its own startup environment. Over a shared daemon (`FASTEXEC_DAEMON=on`), each connecting endpoint carries its own launch environment snapshot: the daemon's ambient setting never overrides connected sessions, a missing or invalid snapshot stays `off`, and reused Python REPL sessions evaluate `edit` calls under the calling endpoint's policy. An HTTP server (`--http`) applies its own startup environment to every authenticated principal.

Changing `FASTEXEC_PATCH` requires starting a new stdio endpoint or restarting the HTTP server. Shell exports and `cwd` overrides do not change the active policy.
