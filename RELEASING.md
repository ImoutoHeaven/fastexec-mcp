# Releasing

`fastexec` follows [Semantic Versioning](https://semver.org). `Cargo.toml` sets the release version; before `1.0`, additions or breaking changes bump the minor version (`0.14.0` to `0.15.0`) and bug fixes bump the patch version (`0.14.0` to `0.14.1`). Target platforms, runners, and archive packaging are defined in [`.github/workflows/release.yml`](.github/workflows/release.yml).

## Release

1. On `main`, with CI passing, bump `version` in `Cargo.toml`, run `cargo check` to update `Cargo.lock`, commit both as `Release X.Y.Z`, and push `main`.
2. Push an annotated tag to trigger `.github/workflows/release.yml` (which runs CI, builds and smoke-tests the release archives, and creates a draft GitHub Release):

   ```bash
   git tag -a vX.Y.Z -m "fastexec X.Y.Z"
   git push origin vX.Y.Z
   ```

3. Download the draft archives and `SHA256SUMS`, then verify checksums (`sha256sum --check SHA256SUMS`). Before publishing, confirm the release is still a draft and that its "Built and tested commit" matches the live annotated tag:

   ```bash
   gh release view vX.Y.Z --json isDraft,body
   git ls-remote --exit-code origin 'refs/tags/vX.Y.Z^{}'
   ```

4. Publish only when the checksums pass and both commit hashes match:

   ```bash
   gh release edit vX.Y.Z --verify-tag --draft=false
   ```

   If the draft, tag, or tested commit is missing, or the hashes differ, stop and follow the failed release steps below.

## Failed release

For a transient runner failure, use "Re-run failed jobs" on the same workflow run.

For a defect caught before publishing, first confirm the release is still a draft (or absent) with `gh release view vX.Y.Z --json isDraft`. Delete the draft and tag, land the fix on `main`, and tag again:

```bash
gh release delete vX.Y.Z --yes
git push --delete origin vX.Y.Z
git tag -d vX.Y.Z
```

Never delete a published release or move its tag. Ship fixes in the next patch release.
