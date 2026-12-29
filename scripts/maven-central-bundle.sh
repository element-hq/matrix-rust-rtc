#!/usr/bin/env bash
# Copyright 2026 Element Creations Ltd.
#
# SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
# Please see LICENSE in the repository root for full details.

# Builds the Maven Central upload bundle of an already released version from the
# assets of its (immutable) GitHub Release. Nothing is rebuilt: every file is
# checked against the release's SHA256SUMS.
#
# Usage: maven-central-bundle.sh <version> <output.zip>
# Env:   SIGNING_KEY, SIGNING_KEY_ID, SIGNING_PASSWORD
#        RELEASE_URL overrides where the assets are read from (for testing)

set -euo pipefail

version="${1:?usage: $0 <version> <output.zip>}"
output="${2:?usage: $0 <version> <output.zip>}"
: "${SIGNING_KEY:?}" "${SIGNING_KEY_ID:?}"

if ! [[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "error: '$version' is not a version" >&2
  exit 1
fi

repository="${GITHUB_REPOSITORY:-element-hq/matrix-rust-rtc}"
release_url="${RELEASE_URL:-https://github.com/$repository/releases/download/v$version}"
artifact="matrix-rtc-android"
path="io/element/android/$artifact/$version"

status="$(curl -sS -o /dev/null -w '%{http_code}' --head \
  "https://repo1.maven.org/maven2/$path/$artifact-$version.pom")"
if [ "$status" != 404 ]; then
  echo "error: expected $version to be absent from Maven Central (404), got HTTP $status" >&2
  exit 1
fi

work="$(mktemp -d)"
export GNUPGHOME="$work/gnupg"
trap 'gpgconf --kill gpg-agent 2>/dev/null || true; rm -rf "$work"' EXIT
mkdir -m 700 "$GNUPGHOME"
mkdir -p "$work/bundle/$path"

curl -fsSL --retry 3 -o "$work/SHA256SUMS" "$release_url/SHA256SUMS"
for suffix in .aar .pom .module -sources.jar -javadoc.jar; do
  name="$artifact-$version$suffix"
  file="$work/bundle/$path/$name"
  expected="$(awk -v f="$name" '{ sub(/^\*/, "", $2) } $2 == f { print $1 }' "$work/SHA256SUMS")"
  if [ -z "$expected" ]; then
    echo "error: $name is not an asset of the release: it predates late publishing" >&2
    exit 1
  fi
  # The checksum decides, not curl's exit code: some builds return 0 on a 404
  # when --retry is given.
  curl -fsSL --retry 3 -o "$file" "$release_url/$name" || true
  actual="$([ -f "$file" ] && shasum -a 256 "$file" | cut -d' ' -f1 || true)"
  if [ "$expected" != "$actual" ]; then
    echo "error: $name is ${actual:-missing}, SHA256SUMS says $expected" >&2
    exit 1
  fi
done
echo "All files match the GitHub Release"

gpg --batch --quiet --pinentry-mode loopback --passphrase-fd 3 \
  --import 3<<<"${SIGNING_PASSWORD:-}" <<<"$SIGNING_KEY"

# md5 and sha1 are the checksums Central requires; every file counts in its quota.
for file in "$work/bundle/$path"/*; do
  gpg --batch --quiet --pinentry-mode loopback --passphrase-fd 3 \
    --local-user "$SIGNING_KEY_ID!" --armor --detach-sign "$file" 3<<<"${SIGNING_PASSWORD:-}"
  gpg --batch --quiet --trust-model always --verify "$file.asc" "$file" 2>/dev/null
  for algorithm in md5 sha1; do
    openssl dgst "-$algorithm" -r "$file" | cut -d' ' -f1 | tr -d '\n' > "$file.$algorithm"
  done
done

rm -f "$output"
mkdir -p "$(dirname "$output")"
(cd "$work/bundle" && zip -qr "$work/bundle.zip" io)
mv "$work/bundle.zip" "$output"
unzip -l "$output"
