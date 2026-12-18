#!/usr/bin/env python3
"""Run scripts/ci/smoke-win7-guest.sh inside a VMware Windows 7 VM via vmrun."""

import argparse
import os
from pathlib import Path
import subprocess
import sys

GUEST_DIR = r"C:\Windows\Temp\fastexec-win7-smoke"
GUEST_BIN = GUEST_DIR + r"\fastexec.exe"
GUEST_SCRIPT = GUEST_DIR + r"\smoke-win7-guest.sh"
GUEST_LOG = GUEST_DIR + r"\smoke.log"
DEFAULT_GIT_BASH = r"C:\Program Files\Git\bin\bash.exe"


def cfg(cli_val, env_name, required=True, default=None):
    val = cli_val if cli_val is not None else os.environ.get(env_name)
    if not val:
        if default is not None:
            return default
        if required:
            raise SystemExit(f"missing required option or env var {env_name}")
    return val


def vmrun(bin_path, host_type, vmx, user, password, args, *, check=True):
    cmd = [bin_path, "-T", host_type]
    if user:
        cmd += ["-gu", user]
    if password:
        cmd += ["-gp", password]
    cmd += args
    return subprocess.run(cmd, check=check, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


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

    vmrun_bin = cfg(args.vmrun, "VMRUN_BIN", required=False, default="vmrun")
    vmx = cfg(args.vmx, "WIN7_VMX")
    snapshot = cfg(args.snapshot, "WIN7_SNAPSHOT")
    user = cfg(args.user, "WIN7_GUEST_USER")
    password = cfg(args.password, "WIN7_GUEST_PASS")
    git_bash = cfg(args.git_bash, "WIN7_GIT_BASH", required=False, default=DEFAULT_GIT_BASH)

    host_bin = args.binary.resolve(strict=True)
    host_script = (Path(__file__).resolve().parent / "smoke-win7-guest.sh").resolve(strict=True)

    vmrun(vmrun_bin, args.host_type, vmx, user, password, ["revertToSnapshot", vmx, snapshot])
    vmrun(vmrun_bin, args.host_type, vmx, user, password, ["start", vmx, "nogui"])
    try:
        vmrun(vmrun_bin, args.host_type, vmx, user, password, [
            "runProgramInGuest", vmx, r"C:\Windows\System32\cmd.exe",
            "/c", f"if not exist {GUEST_DIR} mkdir {GUEST_DIR}",
        ])
        vmrun(vmrun_bin, args.host_type, vmx, user, password, [
            "copyFileFromHostToGuest", vmx, str(host_bin), GUEST_BIN,
        ])
        vmrun(vmrun_bin, args.host_type, vmx, user, password, [
            "copyFileFromHostToGuest", vmx, str(host_script), GUEST_SCRIPT,
        ])
        guest_cmd = (
            f'"{git_bash}" -lc '
            f'"$(cygpath -u \'{GUEST_SCRIPT}\') $(cygpath -u \'{GUEST_BIN}\') > $(cygpath -u \'{GUEST_LOG}\') 2>&1"'
        )
        run = vmrun(
            vmrun_bin, args.host_type, vmx, user, password,
            ["runProgramInGuest", vmx, r"C:\Windows\System32\cmd.exe", "/c", guest_cmd],
            check=False,
        )
        copy_log = vmrun(
            vmrun_bin, args.host_type, vmx, user, password,
            ["copyFileFromGuestToHost", vmx, GUEST_LOG, str(args.log_out.resolve())],
            check=False,
        )
        if args.log_out.exists():
            print(args.log_out.read_text(encoding="utf-8", errors="replace"))
        elif copy_log.returncode != 0:
            print(copy_log.stdout, file=sys.stderr)
        if run.returncode != 0:
            print(run.stdout, file=sys.stderr)
            sys.exit(run.returncode)
    finally:
        stop = vmrun(vmrun_bin, args.host_type, vmx, user, password, ["stop", vmx, "soft"], check=False)
        if stop.returncode != 0:
            vmrun(vmrun_bin, args.host_type, vmx, user, password, ["stop", vmx, "hard"], check=False)


if __name__ == "__main__":
    main()
