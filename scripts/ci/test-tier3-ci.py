"""Regression checks for the prebuilt Linux test gate and the Win7 PE header gate."""

import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import runpy
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

CI = Path(__file__).resolve().parent


def _load_centos7_runner():
    path = CI / "run-centos7-kvm-suite.py"
    spec = importlib.util.spec_from_file_location("run_centos7_kvm_suite", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_win7_runner():
    path = CI / "run-win7-kvm-suite.py"
    spec = importlib.util.spec_from_file_location("run_win7_kvm_suite", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Tier3Tests(unittest.TestCase):
    def test_prebuilt_runs_unit_and_integration_unfiltered_under_checkout_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp, "fastexec-mcp", "fastexec-mcp")
            root.mkdir(parents=True)
            artifacts = []
            for kind, stem in (("bin", "fastexec"), ("test", "mcp")):
                exe = root / (stem + "-abc")
                exe.write_text("#!/bin/sh\n[ \"$#\" = 0 ] || exit 1\n"
                               "echo 'test result: ok. 1 passed; 0 failed;'\n")
                exe.chmod(0o755)
                artifacts.append(json.dumps({"reason": "compiler-artifact", "target": {"kind": [kind]},
                                             "profile": {"test": True}, "executable": str(exe)}))
            artifacts.append(json.dumps({"reason": "build-finished", "success": True}))
            manifest = root / "artifacts.jsonl"
            manifest.write_text("\n".join(artifacts))
            command = [sys.executable, CI / "run-tests.py", "--prebuilt", manifest]
            self.assertEqual(subprocess.run(command, cwd=root, capture_output=True).returncode, 0)
            # Rust diagnostics are UTF-8 even when stdout uses a legacy code page.
            exe.write_text("#!/bin/sh\necho '中 🦀'\necho 'test result: ok. 1 passed; 0 failed;'\n",
                           encoding="utf-8")
            narrow = subprocess.run(command, cwd=root, capture_output=True,
                                    env=dict(os.environ, PYTHONIOENCODING="gbk:strict"))
            self.assertEqual(narrow.returncode, 0, narrow.stderr)
            self.assertIn("中 🦀", (root / "ci-test.log").read_text(encoding="utf-8"))
            self.assertIn(b"PASS", narrow.stdout)
            exe.write_text("#!/bin/sh\necho 'test result: ok. 0 passed; 0 failed;'\n")
            result = subprocess.run(command, cwd=root, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("nonzero binary unit and integration tests", result.stdout)

    def test_filtered_run_requires_a_pass_across_the_selected_executables(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            artifacts = []
            for kind, stem in (("bin", "fastexec"), ("test", "freebsd_pty")):
                exe = root / (stem + "-abc")
                exe.write_text(
                    "#!/bin/sh\n"
                    "case \"$1\" in --list|--help|-h) exit 0 ;; esac\n"
                    "passed=0\n"
                    f'if [ "{stem}" = fastexec ] && [ "$1" = current ]; then passed=1; fi\n'
                    'status=ok\n'
                    f'if [ "{stem}" = fastexec ] && [ "$2" = --color ]; then status="\x1b[32mok\x1b(B\x1b[m"; fi\n'
                    'echo "test result: $status. $passed passed; 0 failed;"\n')
                exe.chmod(0o755)
                artifacts.append(json.dumps({"reason": "compiler-artifact", "target": {"kind": [kind]},
                                             "profile": {"test": True}, "executable": str(exe)}))
            artifacts.append(json.dumps({"reason": "build-finished", "success": True}))
            cargo = root / "cargo"
            cargo.write_text("#!/bin/sh\ncat <<'EOF'\n" + "\n".join(artifacts) + "\nEOF\n")
            cargo.chmod(0o755)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"])
            for args, expected in [
                (["--", "old", "--exact"], 1),
                (["--only", "fastexec", "--", "old", "--color", "always", "--exact"], 1),
                (["--", "current", "--color", "always", "--exact"], 0),
                (["--", "old", "--exact", "--skip", "--list"], 1),
                (["--only", "freebsd_pty"], 1),
                (["--only", "fastexec", "--", "--skip", "current"], 1),
                (["--", "current", "--exact"], 0),  # The platform-only binary has zero tests.
                (["--", "--list"], 0),
                (["--", "--help"], 0),
            ]:
                with self.subTest(args=args):
                    result = subprocess.run([sys.executable, CI / "run-tests.py", *args],
                                            cwd=root, env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                    if expected:
                        self.assertIn("no tests passed", result.stdout)

    def test_win7_pe_requires_x64_and_both_6x_versions(self):
        check = runpy.run_path(str(CI / "check-win7-imports.py"))["check"]
        with tempfile.TemporaryDirectory() as tmp:
            exe, allow = Path(tmp, "fixture.exe"), Path(tmp, "exports.txt")
            allow.write_text("")
            data = bytearray(200)
            data[0:2] = b"MZ"
            struct.pack_into("<I", data, 60, 64)
            data[64:68] = b"PE\0\0"
            struct.pack_into("<H", data, 84, 112)  # SizeOfOptionalHeader
            struct.pack_into("<H", data, 88, 0x20B)
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                for os_ver, sub_ver, expected in [
                    ((6, 0), (6, 1), 0), ((6, 1), (6, 0), 0),
                    ((5, 2), (6, 1), 1), ((6, 2), (6, 1), 1), ((6, 1), (5, 1), 1),
                ]:
                    struct.pack_into("<H", data, 68, 0x8664)
                    struct.pack_into("<2H", data, 128, *os_ver)
                    struct.pack_into("<2H", data, 136, *sub_ver)
                    exe.write_bytes(data)
                    self.assertEqual(check(exe, allow), expected)
                struct.pack_into("<H", data, 68, 0xAA64)
                exe.write_bytes(data)
                with self.assertRaisesRegex(ValueError, "expected AMD64"):
                    check(exe, allow)

    def test_seccomp_linux_310_contract(self):
        profile = json.loads((CI / "seccomp-linux-3.10.json").read_text(encoding="utf-8"))
        enosys = set()
        has_tiocgptpeer = False
        for rule in profile["syscalls"]:
            if rule.get("action") == "SCMP_ACT_ERRNO" and rule.get("errnoRet") == 38:
                enosys.update(rule.get("names", ()))
            if (
                rule.get("action") == "SCMP_ACT_ERRNO"
                and rule.get("errnoRet") == 25
                and "ioctl" in rule.get("names", ())
                and any(
                    arg.get("index") == 1
                    and arg.get("value") == 21569
                    and arg.get("op") == "SCMP_CMP_EQ"
                    for arg in rule.get("args", ())
                )
            ):
                has_tiocgptpeer = True
        required = {
            "pidfd_open", "pidfd_send_signal", "renameat2", "openat2", "close_range",
            "clone3", "faccessat2", "memfd_create",
            "io_uring_setup", "io_uring_enter", "io_uring_register", "copy_file_range",
        }
        self.assertTrue(required <= enosys, f"missing ENOSYS syscalls: {sorted(required - enosys)}")
        self.assertNotIn("statx", enosys)
        self.assertNotIn("getrandom", enosys)
        self.assertTrue(has_tiocgptpeer, "missing ioctl TIOCGPTPEER -> ENOTTY rule")

    def test_centos7_guest_env_validator(self):
        runner = _load_centos7_runner()
        valid = {
            "kernel": "3.10.0-1160.80.1.el7.x86_64",
            "selinux": "Enforcing",
            "df": "Filesystem     Type 1K-blocks    Used Available Use% Mounted on\n"
                  "/dev/vda1      xfs   10474496 1500000   8974496  15% /",
            "bash": "GNU bash, version 4.2.46(2)-release (x86_64-redhat-linux-gnu)",
            "locales": "C\nPOSIX\nen_US.utf8",
        }
        self.assertEqual(runner.validate_guest_env(valid), [])
        for key, bad_value in [
            ("kernel", "6.8.0-45-generic"),
            ("selinux", "Permissive"),
            ("df", "Filesystem Type 1K-blocks Used Available Use% Mounted on\n/dev/vda1 ext4 1 1 1 1% /"),
            ("bash", "GNU bash, version 5.2.21(1)-release"),
            ("locales", "C\nC.UTF-8\nen_US.utf8"),
            ("locales", "C\nc.utf8\nen_US.utf8"),
        ]:
            probe = dict(valid, **{key: bad_value})
            self.assertTrue(runner.validate_guest_env(probe), f"expected failure for {key}={bad_value!r}")

        # Non-UTF-8 locale -a bytes (e.g. ISO-8859-1 "bokmål" = 0xe5) must not crash decoding
        non_utf8_locales = b"C\nPOSIX\nbokm\xe5l\nen_US.utf8\n".decode("utf-8", errors="replace")
        self.assertEqual(runner.validate_guest_env(dict(valid, locales=non_utf8_locales)), [])
        probe_stdout = (
            "===KERNEL===\n" + valid["kernel"] + "\n"
            "===SELINUX===\n" + valid["selinux"] + "\n"
            "===DF===\n" + valid["df"] + "\n"
            "===BASH===\n" + valid["bash"] + "\n"
            "===LOCALES===\n" + non_utf8_locales
        )
        ok_res = subprocess.CompletedProcess([], 0, stdout=probe_stdout, stderr="")
        with mock.patch.object(runner.subprocess, "run", return_value=ok_res) as run_mock:
            runner.assert_guest_env(2222, Path("/tmp/key"))
        kwargs = run_mock.call_args.kwargs
        self.assertEqual(kwargs.get("encoding"), "utf-8")
        self.assertEqual(kwargs.get("errors"), "replace")

    def test_centos7_assert_guest_env_path_and_stderr(self):
        runner = _load_centos7_runner()
        valid_stdout = (
            "===KERNEL===\n3.10.0-1160.80.1.el7.x86_64\n"
            "===SELINUX===\nEnforcing\n"
            "===DF===\nFilesystem Type 1K-blocks Used Available Use% Mounted on\n/dev/vda1 xfs 1 1 1 1% /\n"
            "===BASH===\nGNU bash, version 4.2.46(2)-release\n"
            "===LOCALES===\nC\nPOSIX\nen_US.utf8\n"
        )
        ok_res = subprocess.CompletedProcess([], 0, stdout=valid_stdout, stderr="")
        with mock.patch.object(runner.subprocess, "run", return_value=ok_res) as run_mock:
            runner.assert_guest_env(2222, Path("/tmp/key"))
        probe_script = run_mock.call_args.kwargs["input"]
        path_idx = probe_script.find('export PATH="$PATH:/usr/sbin:/sbin"')
        getenforce_idx = probe_script.find("getenforce")
        self.assertGreaterEqual(path_idx, 0, "probe script must add /usr/sbin and /sbin to PATH")
        self.assertGreater(getenforce_idx, path_idx, "PATH export must precede getenforce")

        missing_selinux = valid_stdout.replace("Enforcing", "")
        fail_res = subprocess.CompletedProcess(
            [], 0, stdout=missing_selinux, stderr="bash: line 5: getenforce: command not found\n"
        )
        with mock.patch.object(runner.subprocess, "run", return_value=fail_res):
            with self.assertRaises(SystemExit) as ctx:
                runner.assert_guest_env(2222, Path("/tmp/key"))
        msg = str(ctx.exception)
        self.assertIn("expected SELinux Enforcing", msg)
        self.assertIn("getenforce: command not found", msg)

    def test_centos7_slim_archive_members(self):
        runner = _load_centos7_runner()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for rel in [
                "Cargo.toml",
                "src/main.rs",
                ".git/HEAD",
                ".centos7-kvm/centos7-ci.qcow2",
                "ci-centos7-logs/old.log",
                "stray.qcow2c",
                "target/x86_64-unknown-linux-musl/debug/fastexec",
                "target/x86_64-unknown-linux-musl/debug/deps/fastexec-abc",
                "target/x86_64-unknown-linux-musl/debug/deps/libfoo.rlib",
                "target/x86_64-unknown-linux-musl/debug/build/out",
                "target/x86_64-unknown-linux-musl/debug/incremental/cache",
            ]:
                p = root / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text("x", encoding="utf-8")
            exe = root / "target/x86_64-unknown-linux-musl/debug/deps/fastexec-abc"
            manifest = root / "ci-legacy-linux-artifacts.json"
            manifest.write_text("\n".join([
                json.dumps({
                    "reason": "compiler-artifact",
                    "target": {"kind": ["bin"]},
                    "profile": {"test": True},
                    "executable": str(exe),
                }),
                json.dumps({"reason": "build-finished", "success": True}),
            ]), encoding="utf-8")
            binary = root / "target/x86_64-unknown-linux-musl/debug/fastexec"
            members = set(runner.slim_archive_members(root, manifest, binary))
            self.assertIn("Cargo.toml", members)
            self.assertIn("src/main.rs", members)
            self.assertIn("ci-legacy-linux-artifacts.json", members)
            self.assertIn("target/x86_64-unknown-linux-musl/debug/fastexec", members)
            self.assertIn("target/x86_64-unknown-linux-musl/debug/deps/fastexec-abc", members)
            for excluded in [
                ".git/HEAD",
                ".centos7-kvm/centos7-ci.qcow2",
                "ci-centos7-logs/old.log",
                "stray.qcow2c",
                "target/x86_64-unknown-linux-musl/debug/deps/libfoo.rlib",
                "target/x86_64-unknown-linux-musl/debug/build/out",
                "target/x86_64-unknown-linux-musl/debug/incremental/cache",
            ]:
                self.assertNotIn(excluded, members)

    def test_centos7_retrieve_logs_and_shutdown_cleanup(self):
        runner = _load_centos7_runner()
        with tempfile.TemporaryDirectory() as tmp:
            logs_dir = Path(tmp) / "logs"
            buf = io.BytesIO()
            with tarfile.open(fileobj=buf, mode="w") as tf:
                payload = b"ok\n"
                info = tarfile.TarInfo("ci-test.log")
                info.size = len(payload)
                tf.addfile(info, io.BytesIO(payload))
            ok_res = subprocess.CompletedProcess([], 0, stdout=buf.getvalue(), stderr=b"")
            with mock.patch.object(runner.subprocess, "run", return_value=ok_res):
                runner.retrieve_logs(2222, Path("/tmp/key"), Path("/ws"), logs_dir)
            self.assertEqual((logs_dir / "ci-test.log").read_text(encoding="utf-8"), "ok\n")

            with mock.patch.object(
                runner.subprocess, "run", side_effect=subprocess.TimeoutExpired("ssh", 30)
            ), contextlib.redirect_stderr(io.StringIO()):
                runner.retrieve_logs(2222, Path("/tmp/key"), Path("/ws"), logs_dir)

            proc = mock.Mock()
            proc.poll.return_value = None
            proc.wait.side_effect = [subprocess.TimeoutExpired("qemu", 15), 0]
            with mock.patch.object(
                runner.subprocess, "run", side_effect=subprocess.TimeoutExpired("ssh", 15)
            ):
                runner.shutdown_qemu(proc, 2222, Path("/tmp/key"))
            proc.terminate.assert_called_once()
            proc.kill.assert_called_once()

    def test_centos7_log_directory_failure_preserves_failure_and_stops_qemu(self):
        runner = _load_centos7_runner()
        file = Path(__file__)
        runner.IMAGE = runner.MANIFEST = runner.BINARY = runner.LOGS_DIR = file
        runner.cargo_version = mock.Mock(return_value="1.2.3")
        runner.slim_archive_members = mock.Mock(return_value=[])
        runner.allocate_port = mock.Mock(return_value=2222)
        runner.prepare_seed_iso = mock.Mock(return_value=("key", "seed"))
        runner.wait_ssh_ready = mock.Mock(side_effect=SystemExit("SSH timeout"))
        runner.shutdown_qemu = mock.Mock()
        with mock.patch.object(runner.subprocess, "Popen") as start, contextlib.redirect_stderr(io.StringIO()) as err:
            with self.assertRaisesRegex(SystemExit, "SSH timeout"):
                runner.run_suite()
        self.assertIn("failed to retrieve guest logs", err.getvalue())
        runner.shutdown_qemu.assert_called_once_with(start.return_value, 2222, "key")

    def test_centos7_provision_script_bash_syntax(self):
        runner = _load_centos7_runner()
        script = runner.build_provision_script()
        res = subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True)
        self.assertEqual(res.returncode, 0, f"bash -n failed: {res.stderr}")
        self.assertIn(runner.PROVISION_POWEROFF_SENTINEL, script)

    def test_win7_guest_script_includes_unprivileged_contract(self):
        runner = _load_win7_runner()
        manifest = {
            "workspace": r"D:\a\fastexec\fastexec",
            "executables": [
                {"rel_path": "target/debug/deps/fastexec-1111.exe", "kind": ["bin"]},
                {"rel_path": "target/debug/deps/mcp-2222.exe", "kind": ["test"]},
            ],
        }
        script = runner.build_guest_script(manifest)
        self.assertIn("run-windows-unprivileged.ps1", script)
        self.assertIn("$unprivCmdArgs -timeoutSec 360", script)
        self.assertIn(r"target\release\fastexec.exe", script)
        self.assertIn(r"D:\a\fastexec\fastexec\target\debug\deps\mcp-2222.exe", script)
        self.assertIn('"$waited" -lt 2500', script)

        with self.assertRaises(SystemExit):
            runner.build_guest_script({
                "workspace": r"D:\a\fastexec\fastexec",
                "executables": [
                    {"rel_path": "target/debug/deps/fastexec-1111.exe", "kind": ["bin"]},
                ],
            })
        with self.assertRaises(SystemExit):
            runner.build_guest_script({
                "workspace": r"D:\a\fastexec\fastexec",
                "executables": [
                    {"rel_path": "target/debug/deps/mcp-2222.exe", "kind": ["test"]},
                    {"rel_path": "target/debug/deps/mcp-3333.exe", "kind": ["test"]},
                ],
            })

    def test_win7_reads_bomless_test_logs_as_utf8(self):
        script = _load_win7_runner().build_guest_script({
            "workspace": r"D:\a\fastexec\fastexec",
            "executables": [{"rel_path": "target/debug/deps/mcp-2222.exe", "kind": ["test"]}],
        })
        for log in ("$logPath", "$smokeLog", "$unprivLog"):
            with self.subTest(log=log):
                self.assertEqual(script.count(f"Get-Content -LiteralPath {log} -Encoding UTF8"), 1)
        self.assertIn("Get-Content -LiteralPath $unprivRunnerLog -ErrorAction", script)

    def test_windows_user_keeps_cleanup_output_out_of_utf8_test_log(self):
        script = (CI / "run-windows-unprivileged.ps1").read_text(encoding="utf-8")
        self.assertEqual(script.count("Get-Content -LiteralPath $outLog -Encoding UTF8"), 2)
        self.assertIn('--nocapture > `"$outLog`" 2>&1', script)
        self.assertIn('-File `"$cleanupPath`" > `"$cleanupLog`" 2>&1', script)
        self.assertIn("Get-Content -LiteralPath $cleanupLog -ErrorAction", script)

    def test_windows_user_cleans_runtime_before_publishing_exit_code(self):
        script = (CI / "run-windows-unprivileged.ps1").read_text(encoding="utf-8")
        self.assertIn(r'$roots = @("$stage\localappdata", "$stage\work", "$stage\tmp")', script)
        self.assertIn("Remove-Item -LiteralPath $dir -Recurse -Force", script)
        self.assertIn(r'$cache = "$stage\localappdata\fastexec\bin"', script)
        self.assertIn(r"\A[0-9a-f]{64}\.exe\z", script)
        self.assertIn('taskkill.exe /F /T /FI "USERNAME eq $owner" /IM $image.Name', script)
        task = script.split("$cmdLines = @(", 1)[1].split("WriteAllText", 1)[0]
        steps = [
            "--ignored unprivileged::",
            'set "rc=%ERRORLEVEL%"',
            'cd /d `"$stage`"',
            'set `"TEMP=$homeDir`"',
            'set `"TMP=$homeDir`"',
            '-File `"$cleanupPath`"',
            'if not "%ERRORLEVEL%"=="0" if "%rc%"=="0" set "rc=1"',
            "echo %rc%",
            "move /Y",
        ]
        positions = [task.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))

    def test_windows_timeout_gives_the_owner_time_to_clean_up_but_still_fails(self):
        script = (CI / "run-windows-unprivileged.ps1").read_text(encoding="utf-8")
        self.assertIn(r'$userFilter = "USERNAME eq $env:COMPUTERNAME\$userName"', script)
        timeout = script.split("$timedOut = -not (Test-Path -LiteralPath $exitFile)", 1)[1]
        self.assertIn("taskkill.exe /F /T /FI $userFilter /IM mcp-test.exe", timeout)
        self.assertIn("$grace -lt 15", timeout)
        self.assertIn('if ($timedOut) {\n        throw "FAIL: unprivileged scheduled task did not finish within 300s"', timeout)

    def test_unix_unprivileged_script_bash_syntax(self):
        script = CI / "run-unix-unprivileged.sh"
        res = subprocess.run(["bash", "-n", str(script)], text=True, capture_output=True)
        self.assertEqual(res.returncode, 0, f"bash -n failed: {res.stderr}")

    def test_save_artifacts_preserves_cargo_bytes(self):
        runner = runpy.run_path(str(CI / "run-tests.py"))
        exe = "/tmp/构建/mcp-abc.exe"
        artifact = json.dumps({
            "reason": "compiler-artifact", "target": {"kind": ["test"]},
            "profile": {"test": True}, "executable": exe,
        }, ensure_ascii=False)
        raw = (artifact + '\r\n{"reason":"build-finished","success":true}\r\n').encode("utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "artifacts.jsonl")
            result = subprocess.CompletedProcess([], 0, stdout=raw)
            with mock.patch.object(subprocess, "run", return_value=result), contextlib.redirect_stdout(io.StringIO()):
                found = runner["test_executables"](io.StringIO(), save_artifacts=path)
            self.assertEqual(found, {exe: ["test"]})
            self.assertEqual(path.read_bytes(), raw)
            self.assertEqual(runner["find_test_executable"](path, "mcp"), exe)

    def test_run_tests_find_test_mcp(self):
        run_tests = CI / "run-tests.py"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)

            def write_manifest(entries):
                lines = [
                    json.dumps({
                        "reason": "compiler-artifact",
                        "target": {"kind": [kind]},
                        "profile": {"test": True},
                        "executable": str(root / name),
                    })
                    for kind, name in entries
                ]
                lines.append(json.dumps({"reason": "build-finished", "success": True}))
                path = root / "artifacts.jsonl"
                path.write_text("\n".join(lines) + "\n", encoding="utf-8")
                return path

            cmd = [sys.executable, str(run_tests), "--prebuilt"]

            zero = write_manifest([("bin", "fastexec-1111")])
            res_zero = subprocess.run(cmd + [str(zero), "--find-test", "mcp"], capture_output=True, text=True)
            self.assertNotEqual(res_zero.returncode, 0)

            one = write_manifest([("bin", "fastexec-1111"), ("test", "mcp-2222")])
            res_one = subprocess.run(cmd + [str(one), "--find-test", "mcp"], capture_output=True, text=True)
            self.assertEqual(res_one.returncode, 0, res_one.stderr)
            self.assertEqual(res_one.stdout.strip(), str(root / "mcp-2222"))

            two = write_manifest([("test", "mcp-2222"), ("test", "mcp-3333")])
            res_two = subprocess.run(cmd + [str(two), "--find-test", "mcp"], capture_output=True, text=True)
            self.assertNotEqual(res_two.returncode, 0)


if __name__ == "__main__":
    unittest.main()
