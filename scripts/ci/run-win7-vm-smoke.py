#!/usr/bin/env python3
"""Run scripts/ci/smoke-win7-guest.sh inside a VMware Windows 7 VM via vmrun."""

import argparse
import os
from pathlib import Path, PureWindowsPath
import subprocess
import sys
import tempfile
import uuid

DEFAULT_GIT_BASH = r"C:\Program Files\Git\bin\bash.exe"
PASS = "PASS: win7 smoke complete"


def cfg(cli_val, env_name, default=None):
    value = cli_val if cli_val is not None else os.environ.get(env_name)
    if value:
        return value
    if default is not None:
        return default
    raise SystemExit(f"missing required option or env var {env_name}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="Path to host fastexec.exe")
    parser.add_argument("--vmrun", help="Path to vmrun (env: VMRUN_BIN)")
    parser.add_argument("--host-type", default=os.environ.get("VMRUN_HOST_TYPE", "ws"),
                        help="vmrun -T host type (default: ws)")
    parser.add_argument("--vmx", help="Path to Win7 .vmx (env: WIN7_VMX)")
    parser.add_argument("--snapshot", help="Snapshot name (env: WIN7_SNAPSHOT)")
    parser.add_argument("--user", help="Guest username (env: WIN7_GUEST_USER)")
    parser.add_argument("--password", help="Guest password (env: WIN7_GUEST_PASS)")
    parser.add_argument("--git-bash", help="Guest bash.exe path (env: WIN7_GIT_BASH)")
    parser.add_argument("--log-out", type=Path, default=Path("win7-smoke.log"),
                        help="Host path for copied guest smoke log")
    args = parser.parse_args()

    bin_path = cfg(args.vmrun, "VMRUN_BIN", "vmrun")
    vmx = cfg(args.vmx, "WIN7_VMX")
    snapshot = cfg(args.snapshot, "WIN7_SNAPSHOT")
    user = cfg(args.user, "WIN7_GUEST_USER")
    password = cfg(args.password, "WIN7_GUEST_PASS")
    git_bash = cfg(args.git_bash, "WIN7_GIT_BASH", DEFAULT_GIT_BASH)
    host_bin = args.binary.resolve(strict=True)
    host_script = Path(__file__).resolve().with_name("smoke-win7-guest.sh")
    log = args.log_out.resolve()

    def vmrun(operation, *params, guest=False, check=True, timeout=60):
        cmd = [bin_path, "-T", args.host_type]
        if guest:
            cmd.extend(["-gu", user, "-gp", password])
        try:
            result = subprocess.run(
                [*cmd, operation, vmx, *params], text=True, errors="replace",
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            print(f"{operation} timed out after {timeout}s", file=sys.stderr)
            if check:
                raise SystemExit(1) from None
            return subprocess.CompletedProcess([], 1, "")
        if result.returncode:
            print(f"{operation} failed ({result.returncode}): "
                  f"{result.stdout.strip().replace(password, '[redacted]')}", file=sys.stderr)
            if check:
                raise SystemExit(1)
        return result

    vmrun("revertToSnapshot", snapshot)
    try:
        vmrun("start", "nogui")
        temp = PureWindowsPath(vmrun("readVariable", "guestEnv", "TEMP", guest=True).stdout.strip())
        if not temp.is_absolute():
            raise SystemExit("vmrun did not return an absolute guest TEMP directory")
        stage = temp / ("fastexec-win7-" + uuid.uuid4().hex)
        guest_bin, script, guest_log = (stage / n for n in ("fastexec.exe", host_script.name, "smoke.log"))
        vmrun("createDirectoryInGuest", str(stage), guest=True)
        try:
            vmrun("copyFileFromHostToGuest", str(host_bin), str(guest_bin), guest=True)
            vmrun("copyFileFromHostToGuest", str(host_script), str(script), guest=True)
            ran = vmrun("runProgramInGuest", git_bash, script.as_posix(), guest_bin.as_posix(),
                        guest_log.as_posix(), guest=True, check=False, timeout=360)
            # The copy destination and guest log must both belong to this invocation.
            with tempfile.TemporaryDirectory(dir=log.parent) as directory:
                copied = Path(directory) / "smoke.log"
                vmrun("copyFileFromGuestToHost", str(guest_log), str(copied), guest=True)
                if not copied.is_file():
                    raise SystemExit("vmrun did not copy the guest smoke log")
                content = copied.read_text(encoding="utf-8", errors="replace")
                copied.replace(log)
            print(content, end="")
            if ran.returncode or content.splitlines()[-1:] != [PASS]:
                raise SystemExit("Win7 guest smoke did not complete successfully")
        finally:
            vmrun("deleteDirectoryInGuest", str(stage), guest=True)
    finally:
        if vmrun("stop", "soft", check=False).returncode:
            vmrun("stop", "hard")


if __name__ == "__main__":
    main()
