#!/usr/bin/env python3
"""Host-side smoke contract checks; never starts a VM."""

import contextlib
import io
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("run-win7-vm-smoke.py")
PASS = "PASS: win7 smoke complete"
TEMP = r"C:\Users\Test User\AppData\Local\Temp"


class Win7Smoke(unittest.TestCase):
    def run_smoke(self, mode):
        calls = []
        with tempfile.TemporaryDirectory() as d:
            log = Path(d) / "log"
            log.write_text("PREVIOUS RUN\n" + PASS + "\n")
            output, error = io.StringIO(), io.StringIO()

            def run(cmd, **kwargs):
                op, *params = cmd[cmd.index("test.vmx") - 1:]
                calls.append((op, params[1:]))
                guest = op not in {"start", "stop", "revertToSnapshot"}
                self.assertEqual("-gu" in cmd and "-gp" in cmd, guest)
                self.assertEqual("fixture-password" in cmd, guest)
                rc, text = 0, ""
                if op == "readVariable":
                    self.assertEqual(params[1:], ["guestEnv", "TEMP"])
                    text = TEMP
                elif op == "runProgramInGuest":
                    self.assertEqual(len(params[1:]), 4)
                    self.assertTrue(all(p.startswith(TEMP.replace("\\", "/") + "/")
                                        for p in params[2:]))
                    if mode == "guest-error":
                        rc = 3
                elif op == "copyFileFromGuestToHost":
                    dest = Path(params[-1])
                    self.assertFalse(dest.exists())
                    if mode == "copy-error":
                        rc, text = 4, "fake failure: fixture-password"
                    elif mode != "no-file":
                        dest.write_bytes((PASS + "\r\n" + ("incomplete" if mode == "incomplete" else "")).encode())
                elif op == "stop" and mode == "stop-error":
                    rc = 6
                return subprocess.CompletedProcess(cmd, rc, text)

            argv = [str(SCRIPT), str(SCRIPT), "--vmrun", "vmrun", "--vmx", "test.vmx",
                    "--snapshot", "snapshot", "--user", "user", "--password", "fixture-password",
                    "--log-out", str(log)]
            with patch.object(sys, "argv", argv), patch("subprocess.run", side_effect=run), \
                    contextlib.redirect_stdout(output), contextlib.redirect_stderr(error):
                if mode == "ok":
                    runpy.run_path(str(SCRIPT), run_name="__main__")
                else:
                    with self.assertRaises(SystemExit) as failure:
                        runpy.run_path(str(SCRIPT), run_name="__main__")
                    self.assertNotEqual(failure.exception.code, 0)
            self.assertNotIn("PREVIOUS RUN", output.getvalue())
            self.assertNotIn("fixture-password", error.getvalue())
            return calls, output.getvalue(), error.getvalue()

    def test_fresh_evidence_and_shutdown(self):
        calls, output, _ = self.run_smoke("ok")
        self.assertEqual(output.strip(), PASS)
        self.assertEqual(calls[-1], ("stop", ["soft"]))
        for mode in ["guest-error", "no-file", "copy-error", "incomplete", "stop-error"]:
            with self.subTest(mode=mode):
                calls, _, error = self.run_smoke(mode)
                self.assertEqual(calls[-1], ("stop", ["hard" if mode == "stop-error" else "soft"]))
                if mode == "copy-error":
                    self.assertIn("copyFileFromGuestToHost failed (4)", error)


if __name__ == "__main__":
    unittest.main()
