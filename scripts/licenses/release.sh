#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

set -euo pipefail
out=${1:?usage: release.sh <out> <ui-licenses> [targets...]}
ui=${2:?usage: release.sh <out> <ui-licenses> [targets...]}
shift 2
features=$(sed -n 's/^features = \[\(.*\)\]$/\1/p' dist-workspace.toml | tr -d '"[:space:]')
[ -n "$features" ] || { echo 'Cannot read release features from dist-workspace.toml' >&2; exit 1; }
[ -s "$ui" ] || { echo 'Build the frontend and its license notices first.' >&2; exit 1; }
if [ "$#" -eq 0 ]; then
  set -- "$(rustc -vV | sed -n 's/^host: //p')"
fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# Source notices do not depend on the target; scan each crate once for all of them. A caller
# can pass its own cache to share it with a later generate.sh run.
if [ -z "${SOURCE_NOTICES_CACHE:-}" ]; then
  SOURCE_NOTICES_CACHE=$tmp.cache
  trap 'rm -rf "$tmp" "$SOURCE_NOTICES_CACHE"' EXIT
fi
export SOURCE_NOTICES_CACHE
mkdir -p "$SOURCE_NOTICES_CACHE"
for target in "$@"; do
  cargo deny --locked --exclude-dev --features "$features" --target "$target" \
    --config deny-release.toml check licenses
  bash scripts/licenses/generate.sh "$tmp/$target" "$ui" "$features" "$target"
done
# Homebrew puts LICENSE.* in its documentation directory; keep notices with it.
cat NOTICE "$tmp"/* > "$out"
sysroot=$(rustc --print sysroot)
cp "$sysroot/share/doc/rust/COPYRIGHT-library.html" \
  "$(dirname "$out")/LICENSE.rust-standard-library.html"
