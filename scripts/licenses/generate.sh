#!/usr/bin/env bash
# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

# Writes THIRD-PARTY-LICENSES for the spurdb binaries: cargo-about's per-license texts
# (about.hbs), then the license files vendored inside crates and the notices embedded in
# their source files, verbatim, then the UI bundle's.
# cargo-about reads only a crate's top-level license files, so it misses the C sources that
# -sys crates bundle (AWS-LC's OpenSSL/SSLeay notices, jemalloc, zstd).
#
#   bash scripts/licenses/generate.sh <out> [ui-licenses] [features|--all-features] [target]
#
# Needs cargo-about, jq and python3. Run from the repository root.
set -euo pipefail

out=${1:?usage: generate.sh <out> [ui-licenses]}
ui=${2:-}
features=${3:---all-features}
target=${4:-}
args=(--locked)
if [ "$features" = --all-features ]; then
  args+=(--all-features)
else
  args+=(--features "$features")
fi
[ -z "$target" ] || args+=(--target "$target")
tmp=$(mktemp "$(dirname "$out")/.third-party.XXXXXX")
[ -z "${SOURCE_NOTICES_CACHE:-}" ] || mkdir -p "$SOURCE_NOTICES_CACHE"
crates=$(mktemp)
trap 'rm -f "$tmp" "$crates"' EXIT

cargo about generate "${args[@]}" --fail about.hbs -o "$tmp"
# Without a license file it can match, cargo-about prints the SPDX template, whose MIT, BSD and
# ISC texts name "<copyright holders>" rather than the crate's: those crates ship their own text.
# about.hbs lists them on "@@template" lines, removed here.
templated=$(awk '$1 == "@@template" && $2 ~ /^(MIT|BSD-2-Clause|BSD-3-Clause|ISC|Zlib|0BSD)$/ {
  for (i = 3; i <= NF; i++) { split($i, c, "@"); print c[1] " " c[2] } }' "$tmp" | sort -u)
grep -v '^@@template ' "$tmp" > "$tmp.about" && mv "$tmp.about" "$tmp"

# A file for a crate version no longer locked means the upgrade needs a fresh review.
locked=$(cargo metadata --format-version 1 --locked --all-features \
  | jq -r '.packages[] | "\(.name)-\(.version)"')
for f in licenses/crates/*.txt; do
  base=$(basename "$f" .txt)
  [ "$base" = README ] && continue
  grep -qxF "${base%.embedded}" <<< "$locked" \
    || { echo "$f matches no locked crate version: review the upgrade and update it" >&2; exit 1; }
done

{
  printf '\n%s\n' "================================================================================"
  printf '%s\n\n' "LICENSE FILES VENDORED INSIDE CRATES (bundled C/C++ and copied sources)"
  # Registry and git crates linked into some binary: build and dev dependencies are not shipped.
  linked=$(cargo tree "${args[@]}" -e normal --prefix none --format '{p}' \
    | awk '{ sub(/^v/, "", $2); print $1 " " $2 }' | sort -u)
  # Metadata accepts --filter-platform rather than tree/about's --target.
  metadata_args=(--locked --all-features)
  [ "$features" = --all-features ] || metadata_args=(--locked --features "$features")
  [ -z "$target" ] || metadata_args+=(--filter-platform "$target")
  cargo metadata --format-version 1 "${metadata_args[@]}" \
    | jq -r '.packages[] | select(.source != null) | "\(.name) \(.version) \(.manifest_path)"' \
    | sort \
    | while read -r name version manifest; do
        grep -qxF "$name $version" <<< "$linked" || continue
        dir=$(dirname "$manifest")
        printf '%s %s %s\n' "$name" "$version" "$dir" >> "$crates"
        if [ "$name" = libduckdb-sys ]; then
          bash scripts/licenses/duckdb.sh "$dir" "$version"
        fi
        own=false
        if grep -qxF "$name $version" <<< "$templated"; then
          own=true
          if [ -z "$(find "$dir" -maxdepth 1 -type f \( -iname 'LICEN[CS]E*' -o -iname 'COPYING*' \) -print -quit)" ]; then
            text=licenses/crates/$name-$version.txt
            [ -f "$text" ] || { echo "$name $version ships no license file: add its upstream text as $text" >&2; exit 1; }
            printf '%s\n' "--------------------------------------------------------------------------------"
            printf '%s %s: upstream license (the crate ships none)\n\n' "$name" "$version"
            cat "$text"
            printf '\n'
          fi
        fi
        # Code a crate copied from a project whose notice it does not carry (zmij, winnow).
        copied=licenses/crates/$name-$version.embedded.txt
        if [ -f "$copied" ]; then
          printf '%s\n' "--------------------------------------------------------------------------------"
          printf '%s %s: notices of code it copied from other projects\n\n' "$name" "$version"
          cat "$copied"
          printf '\n'
        fi
        # release.sh shares a cache across targets: a crate's files are the same for each.
        vendored=/dev/null
        if [ -n "${SOURCE_NOTICES_CACHE:-}" ]; then
          vendored=$SOURCE_NOTICES_CACHE/vendored-$name-$version-$own
          [ -f "$vendored" ] && { cat "$vendored"; continue; }
        fi
        find "$dir" -mindepth 1 \
          \( -name tests -o -name test -o -name examples -o -name benches -o -name docs \) -prune -o \
          -type f \( -iname 'LICEN[CS]E*' -o -iname 'COPYING*' -o -iname 'NOTICE*' \
            -o -iname 'COPYRIGHT*' -o -iname 'AUTHORS*' -o -ipath '*/LICENSES/*' \) -print \
          | sort \
          | while read -r f; do
              rel=${f#"$dir"/}
              # cargo-about supplies root licenses, unless it printed a template; preserve
              # supplemental attribution and third-party licenses too.
              case "$rel" in
                */* | [Nn][Oo][Tt][Ii][Cc][Ee]* | [Cc][Oo][Pp][Yy][Rr][Ii][Gg][Hh][Tt]* | [Aa][Uu][Tt][Hh][Oo][Rr][Ss]*) ;;
                *[Tt][Hh][Ii][Rr][Dd]*[Pp][Aa][Rr][Tt][Yy]*) ;;
                *) $own || continue ;;
              esac
              # zstd is BSD-3-Clause OR GPL-2.0; this is the GPL alternative, which spurdb does not take.
              [ "$name/$rel" = "zstd-sys/zstd/COPYING" ] && continue
              # AWS-LC elects jitterentropy's BSD alternative.
              case "$name/$rel" in */jitterentropy-library/LICENSE.gplv2) continue ;; esac
              printf '%s\n' "--------------------------------------------------------------------------------"
              printf '%s %s: %s\n\n' "$name" "$version" "$rel"
              cat "$f"
              printf '\n'
            done \
          | tee "$vendored"
      done
  # Code copied into a crate keeps its own notice in the source (futures-channel's BSD queue,
  # ring's ISC headers), which no license file covers.
  python3 scripts/licenses/source-notices.py < "$crates"
} >> "$tmp"

# std links crates.io crates its own notice does not list; see licenses/rust-std/README.txt.
toolchain=$(rustc -V)
if [ "$toolchain" != "$(jq -r '.rustc' licenses/rust-std/source.json)" ]; then
  echo "Rust toolchain changed ($toolchain): review and update licenses/rust-std before releasing." >&2
  exit 1
fi
{
  printf '\n%s\n' "================================================================================"
  cat licenses/rust-std/THIRD-PARTY-LICENSES.txt
} >> "$tmp"

if [ -n "$ui" ]; then
  {
    printf '\n%s\n' "================================================================================"
    printf '%s\n\n' "spurdb dashboard: npm packages in the embedded frontend bundle"
    cat "$ui"
  } >> "$tmp"
fi
mv "$tmp" "$out"
