"""Regression checks for the prebuilt Linux test gate and the Win7 PE header gate."""

import contextlib
import io
import json
from pathlib import Path
import runpy
import struct
import subprocess
import sys
import tempfile
import unittest

CI = Path(__file__).resolve().parent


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
            exe.write_text("#!/bin/sh\necho 'test result: ok. 0 passed; 0 failed;'\n")
            result = subprocess.run(command, cwd=root, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("nonzero binary unit and integration tests", result.stdout)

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


if __name__ == "__main__":
    unittest.main()
