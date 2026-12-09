# Releasing

`fastexec` follows [Semantic Versioning](https://semver.org). The `version` in `Cargo.toml` sets the
release version. Push the annotated tag `vX.Y.Z` to start the release workflow. Before `1.0`,
additions or breaking changes bump the minor version (`0.14.0` to `0.15.0`), and bug-fix releases
bump the patch version (`0.14.0` to `0.14.1`).

## Release

1. On `main`, with CI passing, set `version` in `Cargo.toml`, run `cargo check` to update
   `Cargo.lock`, and commit both as `Release X.Y.Z`. Push `main`.
2. Tag the commit and push the tag:

   ```bash
   git tag -a vX.Y.Z -m "fastexec X.Y.Z"
   git push origin vX.Y.Z
   ```

3. On a pushed tag, `.github/workflows/release.yml` verifies that `vX.Y.Z` matches `Cargo.toml` and
   points to an ancestor of `origin/main`, runs `.github/workflows/ci.yml` on the tagged commit,
   builds all seven platform archives (with smoke tests on Linux, macOS, and Windows), generates
   `SHA256SUMS`, and records the tested commit in the draft GitHub Release notes.
4. Download the seven draft archives and `SHA256SUMS`. Run `sha256sum --check SHA256SUMS` in the
   download directory. Immediately before publishing, check that the release is still a draft and
   compare its "Built and tested commit" with the commit behind the live annotated tag:

   ```bash
   gh release view vX.Y.Z --json isDraft,body
   git ls-remote --exit-code origin 'refs/tags/vX.Y.Z^{}'
   ```

   Publish with `gh release edit vX.Y.Z --verify-tag --draft=false` only if the checksums pass and
   the commit hashes match. If the draft, tag, or tested commit is missing, or the hashes differ,
   stop and start over with the failed release procedure below.

Running the `release` workflow manually (`workflow_dispatch` from Actions) skips `ci` and builds
the seven archives on the selected ref. It smoke-tests the Linux, macOS, and Windows archives,
checks the archive set, and uploads `SHA256SUMS` as the `manual-release-checksums` Actions
artifact. It does not create a draft release.

## MCP compatibility gate

Normal CI and release smoke checks cover both supported MCP lifecycles:
`initialize` / `notifications/initialized` sessions and stateless `server/discover` requests with
inline `_meta`. Keep both the session smoke path and the discovery and `tools/list` probe in
[`scripts/ci/smoke-release.py`](scripts/ci/smoke-release.py) and `.github/workflows/release.yml`.
`supportedVersions` is a set; discovery assertions check membership (such as `"2026-07-28"`) without
restricting the list to a single protocol revision.

## Failed release

Use "Re-run failed jobs" on the same workflow run when a transient runner failure occurs. For a
defect caught before publishing, first check `gh release view vX.Y.Z --json isDraft`. Proceed only
if it reports a draft or you have confirmed that no release exists. Delete the draft if present,
then delete the tag where it exists. Land the fix on `main` and tag again.

```bash
gh release delete vX.Y.Z --yes
git push --delete origin vX.Y.Z
git tag -d vX.Y.Z
```

Never delete a published release or move its tag. Ship fixes in the next patch release.

## Platforms

| Archive | Target | Release runner |
|---|---|---|
| `linux-amd64` | `x86_64-unknown-linux-musl` | `ubuntu-24.04` |
| `linux-arm64` | `aarch64-unknown-linux-musl` | `ubuntu-24.04-arm` |
| `macos-amd64` | `x86_64-apple-darwin` | `macos-15` (cross-compiled) |
| `macos-arm64` | `aarch64-apple-darwin` | `macos-15` |
| `windows-amd64` | `x86_64-pc-windows-msvc` | `windows-latest` |
| `windows-arm64` | `aarch64-pc-windows-msvc` | `windows-11-arm` |
| `freebsd-amd64` | `x86_64-unknown-freebsd` | `ubuntu-24.04` (cross-compiled) |

Every release archive includes the `fastexec` (`fastexec.exe`) binary, `LICENSE`, `NOTICE`, and
`README.md`, with its logo assets and links to the source commit. Windows `.zip` archives also include `vendor/conpty/LICENSE`.
