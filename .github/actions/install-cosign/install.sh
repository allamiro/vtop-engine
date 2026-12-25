#!/usr/bin/env bash
# Install the pinned cosign, or fail and say that the TOOL is missing.
#
# Every workflow that signs a release or checks a signature runs this. On
# 25 December 2026 one download answered HTTP 503 for half a minute, and the
# compatibility nightly was red although nothing it tests had failed.
#
#   - A failed download is tried ATTEMPTS times, with the pauses below.
#   - The file must have the SHA-256 pinned in cosign.sha256 beside this
#     script. A wrong one is not tried again: that is not an outage.
#   - Nothing is put on PATH until both hold, and every failure here says that
#     no signature was checked. A signature that does not verify is reported
#     by the step that checks it, never by this one.
#
# To change the version: set VERSION, and replace cosign.sha256 with these
# four lines of the release's own list:
#   curl -fsSL https://github.com/sigstore/cosign/releases/download/<VERSION>/cosign_checksums.txt \
#     | grep -E ' cosign-(linux|darwin)-(amd64|arm64)$'
#
# Exit codes: 0 installed; 3 could not be downloaded or run; 4 the download is
# not the pinned file.
set -euo pipefail

VERSION=v3.1.5
# Seconds to wait before each further attempt: 2 minutes in all, four times
# the outage above. With the time limit of each download this ends within 10
# minutes, inside the shortest job that uses it (15 minutes).
PAUSES=(5 15 40 60)
ATTEMPTS=$((${#PAUSES[@]} + 1))
DOWNLOAD_SECONDS=90

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dest="$HOME/.cosign"

not_installed() { # <exit code> <what happened>
  echo "::error title=cosign was not installed::cosign $VERSION could not be installed: $2. This is a tool failure, not a failed verification: no signature was checked." >&2
  exit "$1"
}

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) asset=cosign-linux-amd64 ;;
  Linux-aarch64 | Linux-arm64) asset=cosign-linux-arm64 ;;
  Darwin-x86_64) asset=cosign-darwin-amd64 ;;
  Darwin-arm64) asset=cosign-darwin-arm64 ;;
  *) not_installed 3 "there is no pinned build for $(uname -s) $(uname -m)" ;;
esac
want="$(awk -v a="$asset" '$2 == a { print $1 }' "$here/cosign.sha256")"
[[ "$want" =~ ^[0-9a-f]{64}$ ]] || not_installed 3 "cosign.sha256 does not list $asset once"

url="https://github.com/sigstore/cosign/releases/download/$VERSION/$asset"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

attempt=1
until curl -fsSL --proto '=https' --connect-timeout 20 --max-time "$DOWNLOAD_SECONDS" \
  -o "$tmp/cosign" "$url"; do
  if ((attempt == ATTEMPTS)); then
    not_installed 3 "$ATTEMPTS downloads of $url failed (curl's messages are above)"
  fi
  pause="${PAUSES[attempt - 1]}"
  echo "cosign: download $attempt of $ATTEMPTS failed; trying again in $pause seconds" >&2
  sleep "$pause"
  attempt=$((attempt + 1))
done

if command -v sha256sum > /dev/null 2>&1; then
  got="$(sha256sum "$tmp/cosign")"
else
  got="$(shasum -a 256 "$tmp/cosign")"
fi
got="${got%% *}"
[[ "$got" == "$want" ]] || not_installed 4 "$url has SHA-256 $got, and $want is pinned"

chmod +x "$tmp/cosign"
"$tmp/cosign" version > "$tmp/version" 2>&1 || not_installed 3 "the downloaded $asset does not run on this machine"

mkdir -p "$dest"
mv -f "$tmp/cosign" "$dest/cosign"
if [[ -n "${GITHUB_PATH:-}" ]]; then echo "$dest" >> "$GITHUB_PATH"; fi
echo "cosign $VERSION installed in $dest (sha256 $got, download $attempt of $ATTEMPTS)"
