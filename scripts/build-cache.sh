#!/usr/bin/env bash
# What the CI jobs share about their cargo caches: the name of a cache, and
# what is taken out of `target` before it is saved
# (.github/actions/build-cache-restore and build-cache-save).
#
#   scripts/build-cache.sh key  [DIR]          the part of the key after the name;
#                                              DIR is the repository's root
#   scripts/build-cache.sh trim [DIR] [TRIPLE] take the workspace's own output out
#
# DIR holds Cargo.toml and Cargo.lock (default: the current directory). TRIPLE
# is given where the build named a `--target`.
set -euo pipefail

version=1

usage() { sed -n '2,12s/^# \{0,1\}//p' "$0" >&2; exit 2; }

command="${1:-}"
dir="${2:-.}"
triple="${3:-}"

case "$command" in
  # The compiler, every package from outside this repository, and what the
  # root and the fuzz manifest say about dependencies and build profiles. The
  # repository's own packages are left out: they are not in the cache, and
  # their version changes with every release. So are the manifests' other
  # tables: a new test target would give a new set of caches, and 10 GB do not
  # hold two. Raise `version` to drop every cache, for example after a change
  # of what the saving jobs build.
  key)
    compiler=$(rustc -vV | git hash-object --stdin)
    packages=$(
      awk 'BEGIN { RS = ""; ORS = "\n\n" } /^\[\[package\]\]/ && !/\nsource = "/ { next } { print }' "$dir/Cargo.lock" &&
        awk '/^\[/ { keep = /dependencies|features|^\[profile|^\[patch/ } keep && !/^ *(#|$)/ && !/path = "/' \
          "$dir/Cargo.toml" "$dir/fuzz/Cargo.toml"
    )
    packages=$(git hash-object --stdin <<< "$packages")
    echo "v$version-${compiler:0:12}-${packages:0:16}"
    ;;
  # A checkout gives every source file a new time, so cargo builds the
  # repository's own packages again whatever a cache holds. `cargo clean -p`
  # takes them out by name and leaves the dependencies as cargo wrote them.
  trim)
    own=()
    while IFS= read -r name; do
      own+=(-p "$name")
    done < <(cargo metadata --manifest-path "$dir/Cargo.toml" --format-version 1 --locked |
      jq -r '.packages[] | select(.source == null) | .name')
    [[ "${#own[@]}" -gt 0 ]] || { echo "no package of this repository found in $dir" >&2; exit 1; }
    for profile in dev release; do
      cargo clean --manifest-path "$dir/Cargo.toml" --locked --profile "$profile" "${own[@]}"
      if [[ -n "$triple" ]]; then
        cargo clean --manifest-path "$dir/Cargo.toml" --locked --profile "$profile" --target "$triple" "${own[@]}"
      fi
    done
    ;;
  *) usage ;;
esac
