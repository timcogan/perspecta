# Release Process

This project uses Semantic Versioning and publishes binaries via GitHub Actions.
The release workflow watches for a version bump in `Cargo.toml` on `main` or
`master`, builds all release artifacts, then creates a draft `vX.Y.Z` GitHub
Release. The workflow uploads the files listed by `cargo-dist` and verifies
the attachments before publishing the draft.
If a release needs to be retried, the workflow can also be started manually with
GitHub Actions `workflow_dispatch`.

## Versioning Rules (SemVer)

- **MAJOR** (`X.0.0`): Breaking changes or incompatible behavior.
- **MINOR** (`0.X.0`): Backwards-compatible features.
- **PATCH** (`0.0.X`): Backwards-compatible bug fixes.

## Steps to Publish a Release

1. Create a release branch from the current `main` or `master` branch.
   - Example branch: `release/vX.Y.Z`
2. Update the version in `Cargo.toml`:
   - `version = "X.Y.Z"`
3. Sync `Cargo.lock` if the package version entry changed.
4. Commit the release change:
   - Example message: `chore(release): vX.Y.Z`
5. Push the release branch.
   Open a pull request into `main` or `master`.
6. Wait for the required checks and approvals.
   Merge the pull request.
   Do not push release commits directly to `main` or `master`.
7. After the merge, GitHub Actions will:
   - detect that the package version changed
   - build every platform artifact before creating a GitHub Release
   - create or reuse exactly one draft `vX.Y.Z` release for that commit
   - upload the planned archives, installers, and checksums to the draft
   - verify that each attachment is present with the expected size
   - publish the finished GitHub Release automatically
8. If a build fails, rerun the existing workflow or start the `Release` workflow
   manually from the Actions tab on `main` or `master`; no draft is created until
   every build succeeds. If uploading or publishing fails after draft creation,
   rerun the same commit so the workflow can safely reuse that draft.

## crates.io Package

CI runs `cargo publish --dry-run --locked -p perspecta` after the Rust tests.
This check builds the packaged source without a registry upload.
The Release workflow publishes the source package to crates.io through Trusted Publishing
when the GitHub Release succeeds. It checks out the release tag and skips versions
that already exist in crates.io. A manual Release run on `main` or `master` can retry
crate publication for an existing GitHub Release.

The `publish-crate` job uses the `crates-io` GitHub environment.
It rejects released source outside the triggering workflow commit's Git history.
Manual reviewer approval is optional.
The crates.io Trusted Publisher must specify `crates-io` as its environment.

## Local Prerelease Builds

The release workflow sets `CARGO_PROFILE_DIST_TRIM_PATHS=all` when building
native binaries to remove local source paths. Use the pinned Rust toolchain
and the same setting when checking a distribution archive locally. For example,
on Linux x86-64, run the following from the release branch.

```sh
CARGO_PROFILE_DIST_TRIM_PATHS=all dist build --artifacts=local --target=x86_64-unknown-linux-gnu
```

For frequent local debug builds, keep `Cargo.toml` on the plain `X.Y.Z` version
and use timestamped prerelease suffixes only in the local build environment:

```sh
make run-local
make build-local
make build-release-local
```

The local targets use a UTC `YYYYMMDDHHMMSS` timestamp by default, producing
display/package versions like `vX.Y.Z-YYYYMMDDHHMMSS`. To reproduce a specific
local build ID, set `LOCAL_BUILD_TIMESTAMP=YYYYMMDDHHMMSS`.

## Notes

- Automatic GitHub Release publishing only happens when the version changes
  and the corresponding `vX.Y.Z` release has not already been published.
- A draft is reused only when it is the sole draft for the release tag and its
  target exactly matches the workflow commit. Duplicate drafts or a different
  target commit stop the workflow for manual review.
- Review historical duplicate drafts in the GitHub Releases UI and remove them
  only after confirming that the corresponding published release is complete.
- Release automation only supports plain `X.Y.Z` versions (no suffixes).
- `dist-workspace.toml` does not need a version bump for application releases. Update it when the dist tool, release targets, or build runners change.

## Browser Preview and GitHub Pages

The experimental browser preview is published by the independent `Pages`
workflow from `master` only. A push that changes the site, Rust application
code, Cargo metadata, or the web build scripts rebuilds the release WASM module
and the Hugo site. This deployment does **not** create a tag or GitHub Release
and does not require a `Cargo.toml` version bump. The workflow verifies that its
checkout matches the triggering commit, then records the full commit in the
same-origin asset manifest. The demo footer displays the short commit so the
development build cannot be confused with a tagged desktop
release. The viewer title uses the same seven-character commit as SemVer build
metadata, for example `v0.5.3+web.51e863a`. A manual Pages run selected from
another ref fails before building.

For a local production-equivalent Pages build:

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version "$(awk '/^name = "wasm-bindgen"$/ { found = 1; next } found && /^version = / { gsub(/"/, "", $3); print $3; exit }' Cargo.lock)" --locked
make web-pages
```

The local build requires Hugo, `jq`, `strings`, and either `sha256sum` or
`shasum`. The web package uses the WASM emitted by the matching `wasm-bindgen`
CLI without a separate Binaryen optimization pass, so local and Pages builds
produce equivalent modules. `make web-pages` writes only to `website/static/demo/assets`,
`website/data/demo_assets.json`, and `website/public`; the underlying scripts
reject command-line arguments and symlinked output locations.

The build emits content-hashed JavaScript and WASM files, builds Hugo, and
verifies that the published demo contains no source maps, debug sections,
build-host filesystem paths, Google Analytics or consent bootstrap, enabled
egui persistence, or externally hosted executable resources. Local builds also
record their current commit and append `+dirty` in the footer when
the source tree contains uncommitted changes; their viewer version similarly
ends in `.dirty`. Pull requests run WASM Clippy with the toolchain pinned in
`rust-toolchain.toml`; the Pages workflow uses that same toolchain. The web
build intentionally disables default Cargo features because the native
`openjp2` JPEG 2000 backend does not link on `wasm32-unknown-unknown`; desktop
builds keep JPEG 2000 enabled by default.

The demo CSP includes the SHA-256 hash of the inline file-picker stylesheet
embedded by the exact `rfd` version in `Cargo.lock`. After an `rfd` upgrade,
exercise the browser picker and update that hash if its embedded CSS changed;
do not broaden `style-src` to allow arbitrary inline styles.
