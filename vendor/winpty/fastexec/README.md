# Fastexec's winpty fork

The initial import is the full tree of [rprichard/winpty](https://github.com/rprichard/winpty)
at 7e59fe2d09adf0fa2aa606492e7ca98efbc5184e (0.4.4-dev, MIT).
Keep the [license](../LICENSE) and the copy in the distribution NOTICE.
The upstream README and packaging scripts describe the original release.
Only build.bat and its paired static client and agent are supported here.
The fork changes the wire protocol. Never mix components from different builds.

Build in a Windows x64 MSVC environment with an optional Win7 YY-Thunks
object in FASTEXEC_YY_THUNKS_OBJ. Use a dedicated output directory.

```bat
vendor\winpty\fastexec\build.bat out probe
out\winpty-probe.exe
```

The client launches a caller-pinned absolute executable on a hidden console.
The two ends authenticate pipe peers by PID. Tracing is disabled even when
the parent enables upstream debug flags. Spawn returns the suspended root
and primary thread. The caller handles process tracking before resume and
keeps reading until EOF. The agent retains a handle to terminate the root on
disconnect. Finish requests one final scrape and an output drain after the
task exits. The initial response and resize report actual viewport sizes.
A failed resize can leave the dimensions unknown.

For an update, compare against the pristine import in Git, review the client,
agent and shared protocol changes together, then rebuild and run the probe
on Win7 before testing the bundled executable. See the
[acceptance criteria](../../../docs/specs/vendored-winpty.md).
