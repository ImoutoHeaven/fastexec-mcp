# Windows console backend for Fastexec

This directory contains a private C++17 fork of
[rprichard/winpty](https://github.com/rprichard/winpty), imported at
7e59fe2d09adf0fa2aa606492e7ca98efbc5184e under the [MIT license](LICENSE).
Only Fastexec uses the static client and hidden console agent. The pair must
come from the same build. The original tree remains in the Git history.

See the [build and protocol notes](fastexec/README.md) and the
[console design](../../docs/fastexec-design.md#process-trees-and-platform-constraints).
