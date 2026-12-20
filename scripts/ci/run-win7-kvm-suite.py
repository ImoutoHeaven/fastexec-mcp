#!/usr/bin/env python3
"""Run prebuilt legacy-windows tests and Win7 smoke inside a Win7 SP1 x64 KVM VM."""

import io
import json
import os
from pathlib import Path, PureWindowsPath
import shlex
import socket
import subprocess
import sys
import tarfile
import tempfile
import time

IMAGE = Path("./win7-sp1-ci.qcow2")
SUITE = Path("win7-suite")
# Matches the baked Win7 SP1 CI image: ci:ci SSH account on forwarded port 2227; C:\fx-drive backs subst for non-C workspaces.
PORT = 2227
USER = "ci"
PASS = "ci"
SMOKE_PASS = "PASS: win7 smoke complete"
SSH_OPTS = [
    "-o", "StrictHostKeyChecking=no",
    "-o", "UserKnownHostsFile=/dev/null",
    "-o", "LogLevel=ERROR",
    "-o", "PreferredAuthentications=password",
    "-o", "PubkeyAuthentication=no",
]


def wait_ssh_banner(proc, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f"FAIL: QEMU exited early with code {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", PORT), timeout=2) as sock:
                sock.settimeout(2)
                if sock.recv(64).startswith(b"SSH-2.0-"):
                    return
        except OSError:
            pass
        time.sleep(1)
    raise SystemExit(f"FAIL: timed out waiting {timeout}s for SSH-2.0- banner on port {PORT}")


def pack_suite(tar_path):
    skip_top = {".git", "target", "win7-suite"}
    with tarfile.open(tar_path, "w") as tf:
        for entry in Path(".").iterdir():
            if entry.name in skip_top or entry.suffix == ".qcow2":
                continue
            tf.add(entry, arcname=entry.name)
        tf.add(SUITE / "target", arcname="target")
        tf.add(SUITE / "manifest.json", arcname="manifest.json")


def build_guest_script(manifest):
    win_ws = PureWindowsPath(manifest["workspace"])
    drive = win_ws.drive.rstrip(":").upper()
    rest = "/".join(win_ws.parts[1:])
    if not drive or not rest:
        raise SystemExit(f"FAIL: invalid workspace path in manifest: {manifest['workspace']!r}")

    lines = [
        "set -u",
        'LOGS="$HOME/ci-logs"',
        'rm -rf "$LOGS"',
        'mkdir -p "$LOGS" || exit 1',
    ]
    if drive != "C":
        stage_posix = f"/c/fx-drive/{rest}"
        ws_posix = f"/{drive.lower()}/{rest}"
        lines += [
            "mkdir -p /c/fx-drive || exit 1",
            f"subst {drive}: 'C:\\fx-drive' || exit 1",
        ]
    else:
        stage_posix = f"/c/{rest}"
        ws_posix = stage_posix

    lines += [
        f"mkdir -p {shlex.quote(stage_posix)} || exit 1",
        f'tar -xf "$HOME/suite.tar" -C {shlex.quote(stage_posix)} || exit 1',
        f"cd {shlex.quote(ws_posix)} || exit 1",
        ': > ci-test.log',
        'failed=0',
        'bin_ok=0',
        'test_ok=0',
        'copy_logs() { cp -f ci-test.log ci-*.log win7-smoke.log "$LOGS/" 2>/dev/null || true; }',
        'trap copy_logs EXIT',
    ]

    for item in manifest["executables"]:
        rel = item["rel_path"]
        kinds = item["kind"]
        if isinstance(kinds, str):
            kinds = [kinds]
        stem = Path(rel).stem
        log = f"ci-{stem}.log"
        prefix = "RUST_TEST_THREADS=2 " if stem.partition("-")[0] in ("daemon", "mcp") else ""
        has_bin = 1 if "bin" in kinds else 0
        has_test = 1 if "test" in kinds else 0
        lines += [
            f'echo "$ {prefix}timeout 1200 ./{rel}" | tee -a ci-test.log',
            f'{prefix}timeout 1200 {shlex.quote("./" + rel)} > {shlex.quote(log)} 2>&1',
            "rc=$?",
            f'cat {shlex.quote(log)} >> ci-test.log',
            f'grep -E \'^test result:\' {shlex.quote(log)} || true',
            f'if [ "$rc" -ne 0 ]; then cat {shlex.quote(log)}; failed=1; fi',
            f'echo "exit $rc ({stem})" | tee -a ci-test.log',
            f'if grep -qE \'^test result: ok\\. [1-9][0-9]* passed;\' {shlex.quote(log)}; then',
            f'  if [ {has_bin} -eq 1 ]; then bin_ok=1; fi',
            f'  if [ {has_test} -eq 1 ]; then test_ok=1; fi',
            "fi",
            "copy_logs",
        ]

    lines += [
        'if [ "$bin_ok" -ne 1 ] || [ "$test_ok" -ne 1 ]; then',
        '  echo "FAIL: prebuilt suite must pass nonzero binary unit and integration tests" | tee -a ci-test.log',
        "  failed=1",
        "fi",
        'echo "$ bash scripts/ci/smoke-win7-guest.sh target/release/fastexec.exe win7-smoke.log" | tee -a ci-test.log',
        "bash scripts/ci/smoke-win7-guest.sh target/release/fastexec.exe win7-smoke.log",
        "smoke_rc=$?",
        'if [ -f win7-smoke.log ]; then cat win7-smoke.log | tee -a ci-test.log; fi',
        f'if [ "$smoke_rc" -ne 0 ] || [ "$(tail -n 1 win7-smoke.log 2>/dev/null | tr -d \'\\r\')" != {shlex.quote(SMOKE_PASS)} ]; then',
        '  echo "FAIL: Win7 guest smoke did not complete successfully (exit $smoke_rc)" | tee -a ci-test.log',
        "  failed=1",
        "fi",
        "copy_logs",
        'exit "$failed"',
    ]
    return "\n".join(lines) + "\n"


def main():
    if not IMAGE.is_file():
        raise SystemExit(f"FAIL: missing image {IMAGE}")
    manifest = json.loads((SUITE / "manifest.json").read_text(encoding="utf-8"))
    if not manifest.get("executables"):
        raise SystemExit("FAIL: manifest.json contains no executables")

    qemu_cmd = [
        "qemu-system-x86_64", "-enable-kvm", "-machine", "pc", "-cpu", "host",
        "-smp", "4", "-m", "4096",
        "-drive", f"file={IMAGE},format=qcow2,if=ide",
        "-snapshot",
        "-netdev", f"user,id=n0,hostfwd=tcp:127.0.0.1:{PORT}-:22",
        "-device", "e1000,netdev=n0",
        "-display", "none",
    ]
    proc = subprocess.Popen(qemu_cmd)
    try:
        wait_ssh_banner(proc)
        guest_rc = 1
        with tempfile.TemporaryDirectory() as tmp:
            tar_path = Path(tmp) / "suite.tar"
            pack_suite(tar_path)
            subprocess.run(
                ["sshpass", "-p", PASS, "scp", "-P", str(PORT), *SSH_OPTS,
                 str(tar_path), f"{USER}@127.0.0.1:suite.tar"],
                check=True,
            )
            script = build_guest_script(manifest)
            try:
                res = subprocess.run(
                    ["sshpass", "-p", PASS, "ssh", "-p", str(PORT), *SSH_OPTS,
                     f"{USER}@127.0.0.1", "bash -s"],
                    input=script,
                    text=True,
                    timeout=2400,
                )
                guest_rc = res.returncode
            finally:
                try:
                    logs_res = subprocess.run(
                        ["sshpass", "-p", PASS, "ssh", "-p", str(PORT), *SSH_OPTS,
                         f"{USER}@127.0.0.1", "bash -s"],
                        input=b'tar -cf - -C "$HOME/ci-logs" .\n',
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        check=False,
                        timeout=60,
                    )
                    if logs_res.returncode == 0 and logs_res.stdout:
                        with tarfile.open(fileobj=io.BytesIO(logs_res.stdout), mode="r:") as tf:
                            tf.extractall(".", filter="data")
                    else:
                        print(
                            f"WARN: failed to retrieve ci-logs (exit {logs_res.returncode}): "
                            f"{logs_res.stderr.decode('utf-8', errors='replace').strip()}",
                            file=sys.stderr,
                        )
                except subprocess.TimeoutExpired:
                    print("WARN: timed out retrieving ci-logs from Win7 guest after 60s", file=sys.stderr)
                except tarfile.TarError as err:
                    print(f"WARN: failed to extract ci-logs archive: {err}", file=sys.stderr)
        if guest_rc != 0:
            raise SystemExit(f"FAIL: Win7 KVM suite exited {guest_rc}")
        print("PASS: Win7 SP1 KVM suite and smoke completed")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=15)


if __name__ == "__main__":
    main()
