#!/usr/bin/env bash
set -euo pipefail

# Stage a checksum-pinned GNU Bash and its Android shared libraries.
assets=$(mktemp -d)
trap 'rm -rf -- "$assets"' EXIT
curl --fail --location --silent --show-error --retry 3 \
  'https://github.com/termux/termux-packages/releases/download/bootstrap-2026.11.29-r1%2Bapt.android-7/bootstrap-x86_64.zip' \
  -o "$assets/bootstrap.zip"
printf '%s  %s\n' b7ac20e2076d36fb286f4f19ac2a9404bf9f9eb4395293f4c9c16cc0a8eb7096 "$assets/bootstrap.zip" | sha256sum --check
python3 - "$assets" <<'PYTHON'
from pathlib import Path
import sys
from zipfile import ZipFile

root = Path(sys.argv[1])
with ZipFile(root / "bootstrap.zip") as archive:
    for source, name in {
        "bin/bash": "bash",
        "lib/libandroid-support.so": "libandroid-support.so",
        "lib/libiconv.so": "libiconv.so",
        "lib/libreadline.so.8.3": "libreadline.so.8",
        "lib/libncursesw.so.6.5": "libncursesw.so.6",
    }.items():
        (root / name).write_bytes(archive.read(source))
PYTHON

# Android grants the ADB shell permission to create Unix sockets under /data/local/tests.
guest=$(adb shell -T 'test "$(id -u)" = 2000 && umask 077 && mktemp -d /data/local/tests/fastexec.XXXXXXXX' | tr -d '\r')
[[ "$guest" =~ ^/data/local/tests/fastexec\.[A-Za-z0-9]+$ ]]
trap 'adb shell rm -rf "$guest" || true; rm -rf -- "$assets"' EXIT

adb push "$1" "$guest/fastexec"
adb push "$2" "$guest/runtime-tests"
adb push "$assets/bash" "$assets"/lib*.so* "$guest/"
adb shell -T "FASTEXEC_TEST_DIR='$guest' sh -s" <<'ANDROID'
set -eu
test "$(id -u)" = 2000
test "$(getprop ro.build.version.sdk)" = 35
test "$(uname -m)" = x86_64
printf 'Android API %s, %s, UID %s\n' "$(getprop ro.build.version.sdk)" "$(uname -smr)" "$(id -u)"

cd "$FASTEXEC_TEST_DIR"
chmod 700 fastexec runtime-tests bash
mkdir -m 700 home tmp runtime
export HOME="$PWD/home" TMPDIR="$PWD/tmp" XDG_RUNTIME_DIR="$PWD/runtime"
export FASTEXEC_NAMESPACE=ci-android-runtime

test_name=platform::runtime::tests::a_lock_is_exclusive_until_it_is_dropped
status=0
report=$(./runtime-tests --exact "$test_name") || status=$?
printf '%s\n' "$report"
test "$status" = 0
printf '%s\n' "$report" | grep -F '1 passed; 0 failed'

# Exclude build-machine checkout paths and FIFO fixtures the ADB shell cannot create.
status=0
report=$(./runtime-tests --test-threads=2 \
  term:: render:: media:: wait:: ipc:: lease:: config:: env:: skills:: events:: \
  transfer:: id:: http_wire:: codemode:: service::schema:: platform::tree_linux:: platform::unix_pty:: \
  --skip config::instructions_file_tests::unix_fifo_fails_without_blocking \
  --skip render::tests::attachments::cancellation_keeps_attachment_worker_memory_and_reader_pinned \
  --skip render::tests::attachments::publish_transfer_formats_agent_result_and_retains_input_owner \
  --skip transfer::transfer_owner_tests::transfer_owner_survives_unpolled_future_and_completed_inspection \
  --skip transfer::transfer_owner_tests::transfer_path_workspace_retains_success_and_error_until_consumed) || status=$?
printf '%s\n' "$report"
test "$status" = 0
printf '%s\n' "$report" | grep -E '^test result: ok\. [1-9][0-9]{2,} passed; 0 failed;'
LD_LIBRARY_PATH="$PWD" ./bash --version | grep -F 'GNU bash'

cleanup() {
    result=$?
    if test "$result" -ne 0; then
        find "$XDG_RUNTIME_DIR" -name daemon.log -exec cat {} \; || true
    fi
    ./fastexec daemon stop >/dev/null 2>&1 || true
    exit "$result"
}
trap cleanup EXIT
./fastexec daemon status | grep -F 'No fastexec daemon'
first=$(./fastexec daemon start --idle-exit off)
printf '%s\n' "$first"
second=$(./fastexec daemon start --idle-exit off)
test "$first" = "$second"
./fastexec daemon status | grep '^pid [1-9][0-9]*$'
./fastexec daemon stop
./fastexec daemon status | grep -F 'No fastexec daemon'
ANDROID

# Drive the actual stdio MCP binary in the guest with its real GNU Bash.
timeout 45 python3 scripts/ci/android-task-smoke.py "$guest"
