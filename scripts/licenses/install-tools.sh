#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Installs pinned, checksum-verified license tools on release builders.
set -euo pipefail

dest=${1:?usage: install-tools.sh <bin-dir>}
case "$(uname -s)/$(uname -m)" in
  Linux/x86_64)
    target=x86_64-unknown-linux-musl
    about_sha=9099a59e820c38a68b9d65f300662a567d56562f9a10f6aa4c7e86c17c2566af
    deny_sha=9f12ed4c49936e09b48bf862b595cde2fe64fcbd9d74dfacac6131ca824c8d5f ;;
  Linux/aarch64 | Linux/arm64)
    target=aarch64-unknown-linux-musl
    about_sha=af5169282fb6f84e13471493f405437e43ac517744c9ae12fbe2cdf0a6f0e5a8
    deny_sha=995c82be0defc7a025cae49a2aa2644ce8245c9a3318fc4103907c6a285e8c7d ;;
  Darwin/arm64)
    target=aarch64-apple-darwin
    about_sha=ae72f0df0c399a1e96336f696fa55b1b28679fd725632eba8cf8e4568467cc3e
    deny_sha=fe67d82a10d8597a3549364cb733a3f9cc1bfff9031b7ae46384a9f2a72090c3 ;;
  Darwin/x86_64)
    target=x86_64-apple-darwin
    about_sha=
    deny_sha=248da7f581724e470071990c088ffc55c811981715f4cbdb258621fb79f8b7a6 ;;
  *) echo 'unsupported license-tool host' >&2; exit 1 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$dest"

fetch() {
  local pkg="$1-$2-$target" sha=$3
  curl -fsSL -o "$tmp/$pkg.tar.gz" "https://github.com/EmbarkStudios/$1/releases/download/$2/$pkg.tar.gz"
  if command -v sha256sum >/dev/null; then
    echo "$sha  $tmp/$pkg.tar.gz" | sha256sum -c --quiet -
  else
    echo "$sha  $tmp/$pkg.tar.gz" | shasum -a 256 -c -
  fi
  tar -xzf "$tmp/$pkg.tar.gz" -C "$tmp"
  cp "$tmp/$pkg/$1" "$dest/$1"
  chmod 0755 "$dest/$1"
}

if [ -n "$about_sha" ]; then
  fetch cargo-about 0.9.2 "$about_sha"
else
  # cargo-about 0.9.2 has no Intel macOS release archive.
  cargo install --locked --root "$tmp" cargo-about@0.9.2 --features cli
  cp "$tmp/bin/cargo-about" "$dest/cargo-about"
fi
fetch cargo-deny 0.20.2 "$deny_sha"
