#!/usr/bin/env bash
set -euo pipefail

# Run the ignored unprivileged:: MCP contract tests under an ephemeral standard Unix user.
# CLI: scripts/ci/run-unix-unprivileged.sh --bin <fastexec_path> --mcp-test <mcp_test_bin> [--log <log_path>]

BIN_PATH=""
MCP_TEST_PATH=""
LOG_PATH=""

usage() {
    echo "Usage: $0 --bin <fastexec_path> --mcp-test <mcp_test_bin> [--log <log_path>]" >&2
    exit 2
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --bin)
            [ "$#" -ge 2 ] || usage
            BIN_PATH="$2"
            shift 2
            ;;
        --mcp-test)
            [ "$#" -ge 2 ] || usage
            MCP_TEST_PATH="$2"
            shift 2
            ;;
        --log)
            [ "$#" -ge 2 ] || usage
            LOG_PATH="$2"
            shift 2
            ;;
        -h|--help)
            usage
            ;;
        *)
            echo "Unknown argument: $1" >&2
            usage
            ;;
    esac
done

[ -n "$BIN_PATH" ] || usage
[ -n "$MCP_TEST_PATH" ] || usage

resolve_path() {
    local target="$1"
    local dir base
    dir="$(cd "$(dirname "$target")" && pwd)"
    base="$(basename "$target")"
    printf '%s/%s\n' "$dir" "$base"
}

[ -f "$BIN_PATH" ] || { echo "FAIL: --bin not found: $BIN_PATH" >&2; exit 1; }
[ -f "$MCP_TEST_PATH" ] || { echo "FAIL: --mcp-test not found: $MCP_TEST_PATH" >&2; exit 1; }

SCRIPT_PATH="$(resolve_path "$0")"
BIN_ABS="$(resolve_path "$BIN_PATH")"
MCP_TEST_ABS="$(resolve_path "$MCP_TEST_PATH")"
LOG_ABS=""
if [ -n "$LOG_PATH" ]; then
    mkdir -p "$(dirname "$LOG_PATH")"
    LOG_ABS="$(resolve_path "$LOG_PATH")"
fi

if [ "$(id -u)" -ne 0 ]; then
    if command -v sudo >/dev/null 2>&1 && sudo -n true >/dev/null 2>&1; then
        reexec_args=(--bin "$BIN_ABS" --mcp-test "$MCP_TEST_ABS")
        if [ -n "$LOG_ABS" ]; then
            reexec_args+=(--log "$LOG_ABS")
        fi
        exec sudo -n "$SCRIPT_PATH" "${reexec_args[@]}"
    fi
    echo "FAIL: must run as root or with passwordless sudo (sudo -n)" >&2
    exit 1
fi

rand_hex() {
    if [ -r /dev/urandom ] && command -v od >/dev/null 2>&1; then
        od -An -tx1 -N3 /dev/urandom | tr -d ' \n'
    elif command -v openssl >/dev/null 2>&1; then
        openssl rand -hex 3
    else
        printf '%06x' "$(( $$ % 16777216 ))"
    fi
}

OS_NAME="$(uname -s)"
HEX="$(rand_hex)"
USER_NAME="fxsmoke_${HEX}"
USER_BACKEND=""
USER_UID=0
STAGE="$(mktemp -d /tmp/fxu-XXXXXX)"

cleanup() {
    local rc=$?
    set +e
    if [ "${USER_UID:-0}" -gt 0 ]; then
        if command -v pkill >/dev/null 2>&1; then
            pkill -KILL -u "$USER_UID" >/dev/null 2>&1
        elif command -v killall >/dev/null 2>&1; then
            killall -KILL -u "$USER_NAME" >/dev/null 2>&1
        fi
        sleep 0.2
    fi
    if [ -n "$USER_BACKEND" ]; then
        case "$USER_BACKEND" in
            useradd) userdel "$USER_NAME" ;;
            adduser) deluser "$USER_NAME" ;;
            pw) pw userdel "$USER_NAME" ;;
            dscl) dscl . -delete "/Users/${USER_NAME}" ;;
        esac || {
            echo "FAIL: could not delete $USER_NAME" >&2
            rc=1
        }
    fi
    cd /
    rm -rf "$STAGE" || rc=1
    if [ "$rc" -eq 0 ]; then
        echo "PASS: unprivileged Unix contract tests passed as $USER_NAME"
    fi
    exit "$rc"
}
trap cleanup EXIT

chmod 0755 "$STAGE"
mkdir -p "$STAGE/bin" "$STAGE/home" "$STAGE/tmp" "$STAGE/work" \
         "$STAGE/fixtures/ro-dir" "$STAGE/fixtures/protected-dir" "$STAGE/fixtures/no-access-dir"

cp "$BIN_ABS" "$STAGE/bin/fastexec"
cp "$MCP_TEST_ABS" "$STAGE/bin/mcp-test"
chmod 0755 "$STAGE/bin" "$STAGE/bin/fastexec" "$STAGE/bin/mcp-test"

printf 'secret\n' > "$STAGE/fixtures/no-read.txt"
printf 'protected-sentinel\n' > "$STAGE/fixtures/protected-dir/protected.txt"
chown -R 0:0 "$STAGE/fixtures"
chmod 0755 "$STAGE/fixtures"
chmod 0000 "$STAGE/fixtures/no-read.txt"
chmod 0555 "$STAGE/fixtures/ro-dir"
chmod 0555 "$STAGE/fixtures/protected-dir"
chmod 0444 "$STAGE/fixtures/protected-dir/protected.txt"
chmod 0000 "$STAGE/fixtures/no-access-dir"

create_user() {
    if [ "$OS_NAME" = "Darwin" ]; then
        local uid=501 users used_uids
        users="$(dscl . -list /Users UniqueID)"
        if grep -Eiq "^$USER_NAME([[:space:]]|$)" <<< "$users"; then
            echo "FAIL: $USER_NAME already exists" >&2
            exit 1
        fi
        used_uids="$(awk '{print $2}' <<< "$users")"
        while grep -qx "$uid" <<< "$used_uids"; do
            uid=$((uid + 1))
        done
        dscl . -create "/Users/${USER_NAME}"
        USER_BACKEND="dscl"
        dscl . -create "/Users/${USER_NAME}" UserShell /bin/sh
        dscl . -create "/Users/${USER_NAME}" RealName "fastexec unprivileged smoke"
        dscl . -create "/Users/${USER_NAME}" UniqueID "$uid"
        dscl . -create "/Users/${USER_NAME}" PrimaryGroupID 20
        dscl . -create "/Users/${USER_NAME}" NFSHomeDirectory "$STAGE/home"
    elif [ "$OS_NAME" = "FreeBSD" ] && command -v pw >/dev/null 2>&1; then
        pw useradd "$USER_NAME" -d "$STAGE/home" -s /bin/sh
        USER_BACKEND="pw"
    elif command -v useradd >/dev/null 2>&1; then
        useradd -M -s /bin/sh "$USER_NAME"
        USER_BACKEND="useradd"
    elif command -v adduser >/dev/null 2>&1; then
        adduser -D -H -s /bin/sh "$USER_NAME"
        USER_BACKEND="adduser"
    else
        echo "FAIL: no supported user creation tool found on $OS_NAME" >&2
        exit 1
    fi
}

create_user

USER_UID="$(id -u "$USER_NAME")"
USER_GID="$(id -g "$USER_NAME")"
chown "$USER_UID:$USER_GID" "$STAGE/home" "$STAGE/tmp" "$STAGE/work"
chmod 0700 "$STAGE/home" "$STAGE/tmp" "$STAGE/work"

RUN_PATH="/usr/bin:/bin:/usr/sbin:/sbin"
if [ -d /usr/local/bin ]; then
    RUN_PATH="${RUN_PATH}:/usr/local/bin"
fi
if [ "$OS_NAME" = "Darwin" ] && [ -d /opt/homebrew/bin ]; then
    RUN_PATH="${RUN_PATH}:/opt/homebrew/bin"
fi

ENV_ARGS=(
    env -i
    "HOME=$STAGE/home"
    "TMPDIR=$STAGE/tmp"
    "PATH=$RUN_PATH"
    "USER=$USER_NAME"
    "LOGNAME=$USER_NAME"
    "FASTEXEC_UNPRIV_BIN=$STAGE/bin/fastexec"
    "FASTEXEC_UNPRIV_EXPECT_USER=$USER_NAME"
    "FASTEXEC_UNPRIV_WORK_DIR=$STAGE/work"
    "FASTEXEC_UNPRIV_NO_READ_FILE=$STAGE/fixtures/no-read.txt"
    "FASTEXEC_UNPRIV_RO_DIR=$STAGE/fixtures/ro-dir"
    "FASTEXEC_UNPRIV_PROTECTED_FILE=$STAGE/fixtures/protected-dir/protected.txt"
    "FASTEXEC_UNPRIV_NO_ACCESS_DIR=$STAGE/fixtures/no-access-dir"
    "$STAGE/bin/mcp-test"
    --ignored
    "unprivileged::"
    --test-threads=1
    --nocapture
)

OUT_LOG="$STAGE/unprivileged.log"
cd "$STAGE/work"
set +e
if command -v su-exec >/dev/null 2>&1; then
    su-exec "$USER_NAME" "${ENV_ARGS[@]}" 2>&1 | tee "$OUT_LOG"
    TEST_RC="${PIPESTATUS[0]}"
elif command -v runuser >/dev/null 2>&1; then
    runuser -u "$USER_NAME" -- "${ENV_ARGS[@]}" 2>&1 | tee "$OUT_LOG"
    TEST_RC="${PIPESTATUS[0]}"
elif [ "$OS_NAME" = "FreeBSD" ] && command -v su >/dev/null 2>&1; then
    CMD_STR=""
    for arg in "${ENV_ARGS[@]}"; do
        escaped="$(printf "%s" "$arg" | sed "s/'/'\\\\''/g")"
        CMD_STR="${CMD_STR} '${escaped}'"
    done
    su -m "$USER_NAME" -c "$CMD_STR" 2>&1 | tee "$OUT_LOG"
    TEST_RC="${PIPESTATUS[0]}"
elif command -v sudo >/dev/null 2>&1; then
    sudo -n -u "$USER_NAME" -- "${ENV_ARGS[@]}" 2>&1 | tee "$OUT_LOG"
    TEST_RC="${PIPESTATUS[0]}"
else
    echo "FAIL: no supported privilege-drop tool found (su-exec, runuser, su, sudo)" >&2
    exit 1
fi
set -e

if [ -n "$LOG_ABS" ]; then
    mkdir -p "$(dirname "$LOG_ABS")"
    cp "$OUT_LOG" "$LOG_ABS"
fi

if [ "$TEST_RC" -ne 0 ]; then
    echo "FAIL: unprivileged test process exited with code $TEST_RC" >&2
    exit 1
fi

for expected in \
    "test unprivileged::ordinary_operations ... ok" \
    "test unprivileged::permission_denied ... ok" \
    "test unprivileged::daemon_lifecycle ... ok"
do
    if ! grep -Fqx "$expected" "$OUT_LOG"; then
        echo "FAIL: missing required pass line: $expected" >&2
        exit 1
    fi
done

if ! grep -Fq "test result: ok. 3 passed; 0 failed; 0 ignored;" "$OUT_LOG"; then
    echo "FAIL: missing required summary line: test result: ok. 3 passed; 0 failed; 0 ignored;" >&2
    exit 1
fi
