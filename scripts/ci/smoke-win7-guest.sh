#!/usr/bin/env bash
# Run in Git Bash on the legacy Windows guest; no Python or JSON tools required.
set -eu

if [[ $# != 1 && $# != 2 ]]; then
    echo "usage: $0 <path-to-fastexec.exe> [log-path]" >&2
    exit 2
fi
if [[ $# == 2 ]]; then exec >"$2" 2>&1; fi
BIN=$1
[[ -f "$BIN" ]] || { echo "FAIL: binary not found: $BIN" >&2; exit 1; }

TMP_DIR=$(mktemp -d)
WORK_DIR=$TMP_DIR
if command -v cygpath >/dev/null 2>&1; then WORK_DIR=$(cygpath -m "$TMP_DIR"); fi
export FASTEXEC_NAMESPACE="win7-smoke-$$" FASTEXEC_DAEMON=off
export LOCALAPPDATA="$WORK_DIR/localappdata" XDG_RUNTIME_DIR="$WORK_DIR/runtime"
mkdir -p "$TMP_DIR/localappdata" "$TMP_DIR/runtime"
SERVER_PID=
DAEMON_STARTED=
cleanup() {
    if [[ -n "$SERVER_PID" ]]; then
        kill -KILL "$SERVER_PID" 2>/dev/null || true
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    if [[ -n "$DAEMON_STARTED" ]]; then "$BIN" daemon stop >/dev/null 2>&1 || true; fi
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

coproc MCP { exec "$BIN"; }
SERVER_PID=$MCP_PID
SERVER_IN=${MCP[1]}
SERVER_OUT=${MCP[0]}
NEXT_ID=0
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

request() {
    local method=$1 params=$2 deadline=$((SECONDS + 30))
    NEXT_ID=$((NEXT_ID + 1))
    printf '{"jsonrpc":"2.0","id":%d,"method":"%s","params":%s}\n' "$NEXT_ID" "$method" "$params" >&"$SERVER_IN"
    while (( SECONDS < deadline )) && IFS= read -r -t "$((deadline - SECONDS))" -u "$SERVER_OUT" RESP; do
        if [[ "$RESP" =~ \"id\":$NEXT_ID[,}] ]]; then
            [[ "$RESP" == *'"result":{'* ]] || fail "$method: $RESP"
            return 0
        fi
    done
    fail "no response to $method (id=$NEXT_ID)"
}
call() {
    request tools/call "{\"name\":\"$1\",\"arguments\":$2}"
}
ok() {
    call "$@"
    [[ "$RESP" != *'"isError":true'* && "$RESP" == *'"content":['* ]] || fail "$1: $RESP"
}

request initialize '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"win7-smoke","version":"1"}}'
[[ "$RESP" == *'"name":"fastexec"'* ]] || fail "initialize: $RESP"
printf '{"jsonrpc":"2.0","method":"notifications/initialized"}\n' >&"$SERVER_IN"
echo 'PASS: initialize'

request tools/list '{}'
for tool in exec read write edit; do
    [[ "$RESP" == *"\"name\":\"$tool\""* ]] || fail "tools/list missing $tool"
done
for field in pty rows cols screen keys transcript; do
    [[ "$RESP" == *"\"$field\""* ]] || fail "tools/list missing $field"
done
echo 'PASS: tools/list'

PROBE="$WORK_DIR/probe.txt"
ok write "{\"path\":\"$PROBE\",\"content\":\"win7:before\"}"
ok edit "{\"path\":\"$PROBE\",\"edits\":[{\"oldText\":\"win7:before\",\"newText\":\"win7:after\"}]}"
ok read "{\"path\":\"$PROBE\"}"
[[ "$RESP" == *'"text":"win7:after"'* && $(cat "$TMP_DIR/probe.txt") == win7:after ]] || fail "read: $RESP"
echo 'PASS: write, edit, read'

ok exec "{\"action\":\"start\",\"command\":\"echo PIPE_READY; sleep 60\",\"cwd\":\"$WORK_DIR\",\"loginShell\":false,\"waitMs\":10000,\"killAfterMs\":30000,\"returnWhen\":{\"outputContains\":[\"PIPE_READY\"]}}"
[[ "$RESP" == *PIPE_READY* && "$RESP" =~ \[running\][[:space:]]([[:alnum:]._-]+) ]] || fail "pipe start: $RESP"
TASK_ID=${BASH_REMATCH[1]}
ok exec "{\"action\":\"poll\",\"taskId\":\"$TASK_ID\",\"waitMs\":200}"
[[ "$RESP" == *"[running] $TASK_ID"* ]] || fail "pipe poll: $RESP"
ok exec "{\"action\":\"kill\",\"taskId\":\"$TASK_ID\"}"
[[ "$RESP" == *"[killed] $TASK_ID"* || "$RESP" == *"[killed (exit "*")] $TASK_ID"* ]] || fail "pipe kill: $RESP"
echo 'PASS: pipe exec (start, poll, kill)'

ok exec '{"action":"start","pty":true,"cols":80,"rows":24,"command":"test -t 0 || exit 11; read -rs -p WP_READY secret; echo; echo LENGTH=${#secret}; stty size; exit 17","loginShell":false,"returnWhen":{"screenContains":["WP_READY"]},"waitMs":15000,"killAfterMs":30000}'
[[ "$RESP" == *WP_READY* && "$RESP" =~ \[running\][[:space:]]([[:alnum:]._-]+) ]] || fail "pty start: $RESP"
TASK_ID=${BASH_REMATCH[1]}
ok exec "{\"action\":\"poll\",\"taskId\":\"$TASK_ID\",\"cols\":90,\"rows\":25,\"screen\":true,\"waitMs\":100}"
[[ "$RESP" == *WP_READY* && "$RESP" == *"screen 90x25"* ]] || fail "pty resize: $RESP"
ok exec "{\"action\":\"poll\",\"taskId\":\"$TASK_ID\",\"input\":\"wp-sample\",\"keys\":[\"Enter\"],\"waitMs\":15000}"
[[ "$RESP" == *"[exited 17]"* && "$RESP" == *"LENGTH=9"* && "$RESP" == *"25 90"* && "$RESP" != *wp-sample* ]] || fail "pty input or exit: $RESP"
ok exec "{\"action\":\"transcript\",\"taskId\":\"$TASK_ID\"}"
[[ "$RESP" == *winpty* && "$RESP" == *"lines may be missing"* && "$RESP" == *"LENGTH=9"* && "$RESP" != *wp-sample* ]] || fail "pty transcript: $RESP"
echo 'PASS: winpty screen, resize, hidden input, Enter, exit and transcript'

exec {SERVER_IN}>&-
for ((i=0; i<100; i++)); do
    kill -0 "$SERVER_PID" 2>/dev/null || break
    sleep 0.1
done
! kill -0 "$SERVER_PID" 2>/dev/null || fail 'server did not stop after stdin closed'
wait "$SERVER_PID" || fail 'server exited unsuccessfully'
SERVER_PID=

DAEMON_STARTED=1
"$BIN" daemon start
STATUS=$("$BIN" daemon status)
[[ "$STATUS" == *'epoch '* ]] || fail "daemon status: $STATUS"
"$BIN" daemon stop
STATUS=$("$BIN" daemon status)
[[ "$STATUS" == 'No fastexec daemon'* ]] || fail "daemon still running: $STATUS"
DAEMON_STARTED=
echo 'PASS: daemon start/status/stop'
echo 'PASS: win7 smoke complete'
