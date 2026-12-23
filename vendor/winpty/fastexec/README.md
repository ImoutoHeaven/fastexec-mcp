# Fastexec's winpty fork

The initial import is the full tree of [rprichard/winpty](https://github.com/rprichard/winpty)
at 7e59fe2d09adf0fa2aa606492e7ca98efbc5184e (0.4.4-dev, MIT).
Keep the [license](../LICENSE) and the copy in the distribution NOTICE.
Only build.bat and its paired static client and agent are supported here.
The fork changes the wire protocol. Never mix components from different builds.

Build in a Windows x64 MSVC environment with an optional Win7 YY-Thunks
object in FASTEXEC_YY_THUNKS_OBJ. Use a dedicated output directory.

```bat
vendor\winpty\fastexec\build.bat out probe
out\winpty-probe.exe
out\winpty-queue.exe
out\winpty-replay.exe
```

The client launches a caller-pinned absolute executable on a hidden console.
The two ends check pipe peers by PID. The fork has no input tracing or debug
flag parser. Spawn returns the suspended root
and primary thread. The caller handles process tracking before resume and
keeps reading until EOF. The agent retains a handle to terminate the root on
disconnect. Close the input pipe after the last whole record. Finish requests
one final scrape and an output drain after the task exits.
The initial response and resize report the measured viewport and buffer
width. Both widths must match the requested columns so the console wraps
at the right edge. Buffer height can include scrollback.
On a successful resize, apply all output through the returned byte count at
the old size. If dimensions match, resize the Rust terminal. Otherwise
invalidate the screen and keyboard state. Call winpty_resume_output in
both cases. A failed resize can leave the dimensions unknown.

Records on the input pipe use little-endian integers. Tag 1 carries text
and tag 3 carries an emulator reply. Each has a u32 byte count followed by
UTF-8. Tag 2 carries a virtual key byte, a modifier byte (Shift 1, Alt 2,
Ctrl 4, enhanced 8) and a u32 character. A zero character is valid for keys
such as F3. The service validates logical input before framing it.

The output pipe carries a single reconstructed VT stream. Adaptive sampling
can miss fast changes. The agent uses 16 colors and emits hard row breaks.
A viewport resync can repeat previously seen text. Prefer screenAppears for
new rows and pipes for exact logs. Every legacy transcript warns of loss.

For an update, compare against the pristine import in Git, review the client,
agent and shared protocol changes together, then rebuild and run the probe
on Win7 before testing the bundled executable. Run the queue and replay
checks above and the [Win7 guest smoke test](../../../docs/fastexec-deployment.md#tier-3-legacy-platforms).
