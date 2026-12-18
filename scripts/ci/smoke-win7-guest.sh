#!/usr/bin/env bash
# Pure POSIX/Git-Bash smoke test for legacy-windows fastexec.exe (zero Python required).
set -eu

if [ "$#" -ne 1 ]; then
    echo "usage: $0 <path-to-fastexec.exe>" >&2
    exit 2
fi

BIN="$1"
if [ ! -f "$BIN" ]; then
    echo "FAIL: binary not found: $BIN" >&2
    exit 1
fi

TMP_DIR="$(mktemp -d)"
cleanup() {
    if [ -n "${SERVER_PID:-}" ]; then
        kill "$SERVER_PID" 2>/dev/null || true
    fi
    pkill -P $$ tail 2>/dev/null || true
    if [ -n "${SERVER_PID:-}" ]; then
        wait "$SERVER_PID" 2>/dev/null || true
    fi
    FASTEXEC_DAEMON=off "$BIN" daemon stop >/dev/null 2>&1 || true
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

if command -v cygpath >/dev/null 2>&1; then
    WORK_DIR="$(cygpath -m "$TMP_DIR")"
else
    WORK_DIR="$TMP_DIR"
fi

export FASTEXEC_NAMESPACE="win7-smoke-$$"
export FASTEXEC_DAEMON="off"
export LOCALAPPDATA="$WORK_DIR/localappdata"
export XDG_RUNTIME_DIR="$WORK_DIR/runtime"
mkdir -p "$TMP_DIR/localappdata" "$TMP_DIR/runtime"

REQ_FILE="$TMP_DIR/req.jsonl"
RESP_FILE="$TMP_DIR/resp.jsonl"
ERR_FILE="$TMP_DIR/err.log"
: > "$REQ_FILE"
: > "$RESP_FILE"

tail -n +1 -f -s 0.05 "$REQ_FILE" | "$BIN" > "$RESP_FILE" 2> "$ERR_FILE" &
SERVER_PID=$!

NEXT_ID=0
send_req() {
    local method="$1"
    local params="$2"
    NEXT_ID=$((NEXT_ID + 1))
    printf '{"jsonrpc":"2.0","id":%d,"method":"%s","params":%s}\n' "$NEXT_ID" "$method" "$params" >> "$REQ_FILE"
    local i=0
    while [ "$i" -lt 200 ]; do
        local line
        line="$(grep -E "\"id\":${NEXT_ID}[,}]" "$RESP_FILE" | head -n 1 || true)"
        if [ -n "$line" ]; then
            printf '%s\n' "$line"
            return 0
        fi
        sleep 0.1
        i=$((i + 1))
    done
    echo "FAIL: timeout waiting for response id=$NEXT_ID ($method)" >&2
    cat "$ERR_FILE" >&2 || true
    return 1
}

# 1. initialize + notifications/initialized
RESP="$(send_req initialize '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"win7-smoke","version":"1"}}')"
case "$RESP" in
    *'"name":"fastexec"'*) ;;
    *) echo "FAIL: initialize: $RESP" >&2; exit 1 ;;
esac
printf '{"jsonrpc":"2.0","method":"notifications/initialized"}\n' >> "$REQ_FILE"
echo "PASS: initialize"

# 2. tools/list
RESP="$(send_req tools/list '{}')"
for tool in '"exec"' '"read"' '"write"' '"edit"'; do
    case "$RESP" in
        *"$tool"*) ;;
        *) echo "FAIL: tools/list missing $tool: $RESP" >&2; exit 1 ;;
    esac
done
echo "PASS: tools/list"

# 3. read / write / edit
PROBE="$WORK_DIR/probe.txt"
RESP="$(send_req tools/call "{\"name\":\"write\",\"arguments\":{\"path\":\"$PROBE\",\"content\":\"win7:before\\\\n\",\"explanation\":\"write probe\"}}")"
case "$RESP" in *'"isError":true'*) echo "FAIL: write: $RESP" >&2; exit 1 ;; esac

RESP="$(send_req tools/call "{\"name\":\"edit\",\"arguments\":{\"path\":\"$PROBE\",\"edits\":[{\"oldText\":\"win7:before\",\"newText\":\"win7:after\"}],\"explanation\":\"edit probe\"}}")"
case "$RESP" in *'"isError":true'*) echo "FAIL: edit: $RESP" >&2; exit 1 ;; esac

RESP="$(send_req tools/call "{\"name\":\"read\",\"arguments\":{\"path\":\"$PROBE\",\"explanation\":\"read probe\"}}")"
case "$RESP" in
    *'win7:after'*) ;;
    *) echo "FAIL: read: $RESP" >&2; exit 1 ;;
esac
echo "PASS: write, edit, read"

# 4. pipe exec: start + poll + kill
RESP="$(send_req tools/call "{\"name\":\"exec\",\"arguments\":{\"action\":\"start\",\"command\":\"printf 'PIPE_READY\\\\n'; sleep 30\",\"cwd\":\"$WORK_DIR\",\"loginShell\":false,\"waitMs\":5000,\"returnWhen\":{\"outputContains\":[\"PIPE_READY\"]},\"explanation\":\"start pipe task\"}}")"
TASK_ID="$(printf '%s\n' "$RESP" | sed -n 's/.*\[running\] \([^ \\"]*\).*/\1/p')"
if [ -z "$TASK_ID" ]; then
    echo "FAIL: pipe start did not return running taskId: $RESP" >&2
    exit 1
fi
case "$RESP" in
    *'PIPE_READY'*) ;;
    *) echo "FAIL: pipe start missing PIPE_READY: $RESP" >&2; exit 1 ;;
esac

RESP="$(send_req tools/call "{\"name\":\"exec\",\"arguments\":{\"action\":\"poll\",\"taskId\":\"$TASK_ID\",\"waitMs\":200,\"explanation\":\"poll pipe task\"}}")"
case "$RESP" in
    *'[running]'*) ;;
    *) echo "FAIL: pipe poll unexpected: $RESP" >&2; exit 1 ;;
esac

RESP="$(send_req tools/call "{\"name\":\"exec\",\"arguments\":{\"action\":\"kill\",\"taskId\":\"$TASK_ID\",\"explanation\":\"kill pipe task\"}}")"
case "$RESP" in
    *'"isError":true'*) echo "FAIL: pipe kill failed: $RESP" >&2; exit 1 ;;
esac
echo "PASS: pipe exec (start, poll, kill)"

# 5. pty: true returns Unsupported / error cleanly
RESP="$(send_req tools/call "{\"name\":\"exec\",\"arguments\":{\"action\":\"start\",\"pty\":true,\"command\":\"echo hi\",\"cwd\":\"$WORK_DIR\",\"loginShell\":false,\"explanation\":\"verify pty unsupported\"}}")"
case "$RESP" in
    *'"isError":true'*|*'Unsupported'*|*'not supported'*) ;;
    *) echo "FAIL: pty:true did not fail cleanly: $RESP" >&2; exit 1 ;;
esac
echo "PASS: pty:true rejected cleanly"

# Close stdio server before daemon lifecycle test.
pkill -P $$ tail 2>/dev/null || true
wait "$SERVER_PID" 2>/dev/null || true
SERVER_PID=""

# 6. daemon start / status / stop
"$BIN" daemon start
STATUS="$("$BIN" daemon status)"
case "$STATUS" in
    *'epoch '*) ;;
    *) echo "FAIL: daemon status after start: $STATUS" >&2; exit 1 ;;
esac
"$BIN" daemon stop
STATUS_AFTER="$("$BIN" daemon status)"
case "$STATUS_AFTER" in
    *'No fastexec daemon'*) ;;
    *) echo "FAIL: daemon still running after stop: $STATUS_AFTER" >&2; exit 1 ;;
esac
echo "PASS: daemon start/status/stop"
