# Releasing

A release ships the **media** variant of `matrix-rtc-ffi` for both mobile
platforms, from this repository:

| Platform | Artifact | Where |
| --- | --- | --- |
| Android | `matrix-rtc-android-<version>.aar` | GitHub Packages Maven repository (always) and Maven Central (only when `maven_central` is checked); also attached to the GitHub Release |
| iOS | `MatrixRtcFFI.xcframework.zip` | Attached to the GitHub Release; the root `Package.swift` points at it and `Sources/MatrixRtc` holds the matching generated Swift |
| Android | `.pom`, `.module`, `-sources.jar`, `-javadoc.jar` | GitHub Release, so that Gradle resolves it as an Ivy repository: the asset names are part of the contract |
| Both | `matrix-rtc-android-<version>-debuginfo.zip`, `SHA256SUMS` | GitHub Release |

The slim (signalling-only) variant is a development build and is not released.

Versions are semver, with one source of truth: `[workspace.package].version` in
the root `Cargo.toml`. Tags are `v<version>`. The Gradle module and
`Package.swift` never carry a hand-edited version.

## Procedure

1. **Release branch.** On `release/<version>`:
   - Bump `[workspace.package].version` in `Cargo.toml` and run `cargo check` so
     `Cargo.lock` follows.
   - In `CHANGELOG.md`, rename `## Unreleased` to `## v<version> - <date>` and
     add a fresh empty `## Unreleased` above it. The release workflow refuses
     to run without a section for the version, and uses it as the release
     notes.
   - Push, and open the PR — but do **not** merge it yet.

2. **Dry run.** Actions → *Release* → *Run workflow* on `release/<version>` with
   the version and `dry_run` **checked**. Every job builds; nothing is
   published. Download the `release-v<version>` artifact and sanity-check it:
   the AAR lists `jni/{arm64-v8a,armeabi-v7a,x86_64}/libmatrix_rtc_ffi.so`
   and `libs/libwebrtc.jar`, the xcframework zip has
   `Headers/MatrixRtcFFI/module.modulemap` in each slice, `Package.swift`
   carries the zip's checksum. The POM printed by the "local Maven" step is
   what consumers will resolve.

3. **Release.** Run the workflow again with `dry_run` **unchecked**. Check
   `maven_central` only if this version must be on Maven Central: each release
   takes about 30 MB of a monthly quota (80 MB in December 2026) shared by the
   whole organization, see the
   [Usage Center](https://central.sonatype.com/publishing/usage). The workflow
   publishes the AAR, commits `Package.swift` + `Sources/MatrixRtc` as
   `Release v<version>` on the release branch, tags that commit, pushes both,
   and creates the GitHub Release with the assets.

4. **Merge the PR with a merge commit.** Not squash, not rebase: either would
   rewrite the commit the tag points at, leaving `v<version>` dangling off a
   commit no longer in `main`'s history and `main`'s `Package.swift`
   disagreeing with the tag. Pull afterwards — the release commit was made by
   the bot.

5. **Announce** the coordinates (see `mobile/PACKAGING.md`, "Consuming a
   release") and, for a breaking release, point integrators at the CHANGELOG's
   *Breaking* section.

## Publishing to Maven Central afterwards

A version released without `maven_central` can be put on Central later, for
instance when an F-Droid build needs it: Actions → *Publish to Maven Central*
with the version. It signs and uploads the assets of the GitHub Release, checked
against `SHA256SUMS`, so Central gets the same bytes. Releases up to 0.6.1 lack
the assets it needs.

By default the deployment waits on the
[Portal](https://central.sonatype.com/publishing/deployments) for a manual
*Publish* (or *Drop*); check `automatic` to skip that. A version on Central can
never be replaced or removed.

## Configuration

Repository secrets read by the workflow:

| Secret | Needed for | Notes |
| --- | --- | --- |
| (none) | GitHub Packages, GitHub Release | Uses the workflow's `GITHUB_TOKEN` |
| `MAVEN_CENTRAL_USERNAME`, `MAVEN_CENTRAL_PASSWORD` | Maven Central | A Central Portal user token; the namespace (`matrixRtcGroup`, default `io.element.android`) must be verified on the Portal. Only used when publishing to Central; a release with `maven_central` checked fails early if unset. |
| `SIGNING_KEY_ID`, `SIGNING_KEY`, `SIGNING_PASSWORD` | Maven Central | ASCII-armoured private key (`gpg --armor --export-secret-keys <id>`), its short id and passphrase. Central rejects unsigned artifacts. |

The Maven group is a Gradle property so the artifact can move namespaces
without a code change: pass `-PmatrixRtcGroup=<group>` (edit the `gradlew`
invocations in `.github/workflows/release.yml`, or change the default in
`mobile/android/matrixrtc/build.gradle`).

Consumers of GitHub Packages need a token with `read:packages`; Maven Central
needs none, but only has the versions released with `maven_central` checked.

## Hotfixes

Branch from the tag, fix, bump the patch version, add a CHANGELOG section,
and dispatch the workflow on that branch. The release commit and tag land on
the hotfix branch; merge it forward afterwards.

## Local equivalents

```bash
# The version the workflow validates against, from the single source of truth.
VERSION="$(cargo metadata --no-deps --format-version 1 \
  | jq -r '.packages[] | select(.name == "matrix-rtc-ffi") | .version')"

# What the android jobs run (one target), then what the publish job runs.
MEDIA=1 ./scripts/build-android-aar.sh --target aarch64-linux-android --profile mobile-release --split-debug
MEDIA=1 ./scripts/build-android-aar.sh --skip-build --skip-codegen --version "$VERSION"

# What the ios job runs.
MEDIA=1 ./scripts/build-ios-xcframework.sh --profile mobile-release --swift-out Sources/MatrixRtc --zip
./scripts/update-package-swift.sh "$VERSION" "$(cat mobile/ios/build/MatrixRtcFFI.xcframework.zip.sha256)"

# Release notes as the workflow will post them.
./scripts/changelog-section.sh "$VERSION"
```

`make release-android` and `make release-ios` run the full-ABI variants of the
first and third commands.
