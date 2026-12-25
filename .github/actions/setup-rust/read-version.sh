#!/usr/bin/env bash
# Print the Rust release a rust-toolchain.toml pins, or fail.
#
# Only a full X.Y.Z is accepted. `stable` moves on its own, and the toolchain
# action reads a bare `1.101` as "the newest 1.101", which moves too.
#
# Usage: read-version.sh <rust-toolchain.toml>
set -euo pipefail

file="${1:?usage: read-version.sh <rust-toolchain.toml>}"
[[ -f "$file" ]] || { echo "::error::$file does not exist, so there is no pinned Rust version to install" >&2; exit 1; }
channel="$(sed -n 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"\([^"]*\)"[[:space:]]*$/\1/p' "$file")"
if [[ ! "$channel" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "::error::$file must have one line channel = \"X.Y.Z\" naming a Rust release, found '${channel//$'\n'/ }'" >&2
  exit 1
fi
echo "$channel"
