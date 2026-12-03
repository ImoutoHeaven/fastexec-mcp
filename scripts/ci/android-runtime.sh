#!/usr/bin/env bash
set -euo pipefail

# Android grants the ADB shell permission to create Unix sockets under /data/local/tests.
guest=$(adb shell -T 'test "$(id -u)" = 2000 && umask 077 && mktemp -d /data/local/tests/fastexec.XXXXXXXX' | tr -d '\r')
[[ "$guest" =~ ^/data/local/tests/fastexec\.[A-Za-z0-9]+$ ]]
trap 'adb shell rm -rf "$guest"' EXIT

adb push "$1" "$guest/fastexec"
adb push "$2" "$guest/runtime-tests"
adb shell -T "FASTEXEC_TEST_DIR='$guest' sh -s" <<'ANDROID'
set -eu
test "$(id -u)" = 2000
test "$(getprop ro.build.version.sdk)" = 35
test "$(uname -m)" = x86_64
printf 'Android API %s, %s, UID %s\n' "$(getprop ro.build.version.sdk)" "$(uname -smr)" "$(id -u)"

cd "$FASTEXEC_TEST_DIR"
chmod 700 fastexec runtime-tests
mkdir -m 700 home tmp runtime
export HOME="$PWD/home" TMPDIR="$PWD/tmp" XDG_RUNTIME_DIR="$PWD/runtime"
export FASTEXEC_NAMESPACE=ci-android-runtime

test_name=platform::runtime::tests::a_lock_is_exclusive_until_it_is_dropped
report=$(./runtime-tests --exact "$test_name")
printf '%s\n' "$report"
printf '%s\n' "$report" | grep -F '1 passed; 0 failed'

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
