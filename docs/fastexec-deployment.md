# Deployment and platform setup

## Platform prerequisites

Linux release binaries link musl statically and run on Alpine without a glibc compatibility layer. Install GNU bash with `apk add bash` on Alpine or `pkg install bash` on FreeBSD.

Builds require Rust 1.98 or newer (Rust 2024 edition) and a C compiler. Linux musl builds need `musl-tools`. FreeBSD source builds need FreeBSD 15.1 or newer, `llvm`, and `LIBCLANG_PATH` pointed at its library directory. Android builds run in Termux with GNU bash (`$PREFIX/bin/bash` is checked before `PATH`); running the Termux test suite also requires Clang and Perl.

macOS release binaries are unsigned. After verifying `SHA256SUMS`, clear the quarantine attribute if macOS blocks the extracted binary:

```bash
xattr -d com.apple.quarantine fastexec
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

To expose several machines under one domain, assign each daemon its own prefix and port, and set `FASTEXEC_PUBLIC_URL` so minted `/t/` links include the external origin and prefix:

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

Clients connect to `https://example.com/mac/mcp`.

For Cloudflare, use a named tunnel. Quick Tunnels do not support server-sent events. See [Cloudflare's connection limits](https://developers.cloudflare.com/fundamentals/reference/connection-limits/) for plan limits.

## Stateless HTTP mode

Set `FASTEXEC_HTTP_STATELESS=true` (default `false`) when serving legacy (`<= 2025-11-25`) MCP clients over `--http` behind an OAuth gateway or reverse proxy that evicts or drops session bindings across restarts.

In stateless mode, `POST /mcp` handles `initialize` without returning an `Mcp-Session-Id` header, `notifications/initialized` returns `202 Accepted`, and `GET` or `DELETE` on `/mcp` returns `405 Method Not Allowed`. Tool calls return JSON and upgrade to SSE when emitting progress notifications. All stateless callers sharing the same `FASTEXEC_HTTP_TOKEN` share one session for `scope: "session"` task lists and background notices; configure multiple bearer tokens if separate task views are needed.
