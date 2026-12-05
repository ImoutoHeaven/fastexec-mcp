"""Run pipe and PTY tasks through Fastexec on the Android emulator."""

import json
import shlex
import subprocess
import sys

guest = shlex.quote(sys.argv[1])
command = (
    f"cd {guest} && export HOME=$PWD/home TMPDIR=$PWD/tmp XDG_RUNTIME_DIR=$PWD/runtime "
    "LD_LIBRARY_PATH=$PWD FASTEXEC_BASH=$PWD/bash FASTEXEC_DAEMON=off "
    "&& exec ./fastexec"
)

with subprocess.Popen(
    ["adb", "shell", "-T", command], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
) as process:
    def rpc(method, params=None, request_id=None):
        frame = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            frame["params"] = params
        if request_id is not None:
            frame["id"] = request_id
        print(json.dumps(frame), file=process.stdin, flush=True)
        if request_id is None:
            return None
        for line in process.stdout:
            message = json.loads(line)
            if message.get("id") == request_id:
                assert "error" not in message, message
                return message["result"]
        raise AssertionError(f"Android stdio closed before replying to {method}")

    try:
        rpc(
            "initialize",
            {"protocolVersion": "2025-06-18", "capabilities": {},
             "clientInfo": {"name": "android-smoke", "version": "1"}},
            1,
        )
        rpc("notifications/initialized")
        for request_id, pty in ((2, False), (3, True)):
            result = rpc("tools/call", {
                "name": "exec", "arguments": {
                    "action": "start", "command": "printf 'android-bash-works\\n'", "pty": pty,
                },
            }, request_id)
            assert not result.get("isError"), (pty, result)
            assert "android-bash-works" in result["content"][0]["text"], (pty, result)
            print(f"Android GNU Bash task succeeded (pty={pty})")
        written = rpc("tools/call", {
            "name": "write",
            "arguments": {"path": "smoke.txt", "content": "android-file-works"},
        }, 4)
        assert not written.get("isError"), written
        read = rpc("tools/call", {"name": "read", "arguments": {"path": "smoke.txt"}}, 5)
        assert not read.get("isError") and "android-file-works" in read["content"][0]["text"], read
        print("Android new file write and read succeeded")
        edited = rpc("tools/call", {
            "name": "edit",
            "arguments": {
                "path": "smoke.txt",
                "edits": [{"oldText": "works", "newText": "edited"}],
            },
        }, 6)
        assert not edited.get("isError"), edited
        read = rpc("tools/call", {"name": "read", "arguments": {"path": "smoke.txt"}}, 7)
        assert not read.get("isError") and "android-file-edited" in read["content"][0]["text"], read
        print("Android existing file edit and read succeeded")
        process.stdin.close()
        assert process.wait(timeout=8) == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
