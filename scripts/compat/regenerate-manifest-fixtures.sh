#!/usr/bin/env bash
# Write the manifest fixtures of one release (#743): run scripts/compat/
# manifest-scenario.sh with that release's PUBLISHED vtopctl (fetched and
# verified by fetch-release.sh, never rebuilt) and keep what it wrote under
#
#   crates/vtop-core/tests/fixtures/manifests/<tag>/
#       0.3-unsigned.manifest.json    manifest.write_version "0.3", no key
#       0.3-signed.manifest.json      "0.3", the fixture MAC key
#       0.4-unsigned.manifest.json    "0.4", receipts on, no key
#       0.4-unsigned.receipt.json     its verification receipt
#       0.4-signed.manifest.json      "0.4", receipts on, the fixture MAC key
#       0.4-signed.receipt.json       its verification receipt
#       PROVENANCE                    tag, asset, its SHA-256 from the release's
#                                     SHA256SUMS, command, input, and each
#                                     file's SHA-256 (check_provenance.py)
#
# Each file is copied as the release stored it, never parsed or rewritten;
# only its name is the run's. The files are not reproducible byte for byte
# (batch ids, inodes and times differ per run); the PROVENANCE digests are of
# the files as committed. Nothing in them names this machine: the paths are
# the container's.
#
# Usage: regenerate-manifest-fixtures.sh <tag> [target]
#   target defaults to the Linux archive of this machine's architecture.
# Environment: COSIGN (default `cosign`), COMPAT_CACHE (downloads; default
# a temporary directory), FIXTURE_IMAGE (default: ubuntu 24.04, pinned by digest).
set -euo pipefail

[[ $# -ge 1 && $# -le 2 ]] || { echo "usage: regenerate-manifest-fixtures.sh <tag> [target]" >&2; exit 2; }
TAG="$1"
case "$(uname -m)" in
  x86_64 | amd64) DEFAULT_TARGET=x86_64-unknown-linux-gnu ;;
  arm64 | aarch64) DEFAULT_TARGET=aarch64-unknown-linux-gnu ;;
  *) DEFAULT_TARGET=x86_64-unknown-linux-gnu ;;
esac
TARGET="${2:-$DEFAULT_TARGET}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
IMAGE="${FIXTURE_IMAGE:-ubuntu:24.04@sha256:9c7f200c07e3d4a03e7249d2c16bf66a51120fb876aa2242cf31451412543289}"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/vtop-manifest-fixture.XXXXXX")"
trap 'rm -rf "$scratch"' EXIT
CACHE="${COMPAT_CACHE:-$scratch/cache}"

bindir="$("$here/fetch-release.sh" "$TAG" "$CACHE" "$TARGET")"
VERSION="${TAG#v}"
ASSET="vtop-engine-$VERSION-$TARGET.tar.gz"
digest="$(awk -v a="$ASSET" '$2 == a || $2 == "./" a { print $1 }' "$CACHE/$TAG/SHA256SUMS")"
[[ "$digest" =~ ^[0-9a-f]{64}$ ]] || { echo "$ASSET is not listed once in the release's SHA256SUMS" >&2; exit 1; }

# As the ledger fixtures: the image lacks the shared libraries an older
# release links, so the container installs them as root and runs the
# scenario as a user with no passwd entry and a fixed host name.
mkdir -p "$scratch/out"
chmod 0777 "$scratch/out"
docker run --rm --hostname compat-fixture \
  --cpus=2 --memory=2g \
  -e USER=compat -e HOME=/tmp \
  -v "$bindir:/bin-under-test:ro" \
  -v "$here/manifest-scenario.sh:/manifest-scenario.sh:ro" \
  -v "$scratch/out:/out" \
  "$IMAGE" bash -c '
    set -e
    # Whatever the scenario user wrote under /out is opened up on every exit,
    # a failed scenario included, so whoever ran this can read and remove it
    # (with a rootful Docker on Linux it is not that user). Not /out itself:
    # on a Linux host it belongs to whoever ran this, who cannot chmod it.
    open_up() {
      for d in /out/*/; do
        setpriv --reuid=10001 --regid=10001 --clear-groups chmod -R a+rwX "$d" 2> /dev/null || true
      done
    }
    trap open_up EXIT
    apt-get update -qq > /dev/null
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq libsasl2-2 libssl3t64 libcurl4t64 zlib1g > /dev/null
    setpriv --reuid=10001 --regid=10001 --clear-groups bash /manifest-scenario.sh /bin-under-test/vtopctl /out/run
  '

run="$scratch/out/run"
dest="$root/crates/vtop-core/tests/fixtures/manifests/$TAG"
rm -rf "$dest"
mkdir -p "$dest"
cp "$run"/*.manifest.json "$run"/*.receipt.json "$dest/"

# A name or a host of the person who ran this must not be in a committed file.
if LC_ALL=C grep -rl -a -e "$(id -un)" -e "$(hostname)" "$dest" > /dev/null 2>&1; then
  echo "the fixture mentions this user or host name; not keeping it" >&2
  rm -rf "$dest"
  exit 1
fi

sha() {
  if command -v sha256sum > /dev/null 2>&1; then sha256sum "$1" | awk '{ print $1 }'; else shasum -a 256 "$1" | awk '{ print $1 }'; fi
}
{
  echo "# Written by scripts/compat/regenerate-manifest-fixtures.sh $TAG $TARGET."
  echo "tag: $TAG"
  echo "asset: $ASSET"
  echo "asset_sha256: $digest"
  echo "binary: vtopctl"
  echo "command: >-"
  echo "  scripts/compat/manifest-scenario.sh /bin-under-test/vtopctl: process-once --source file"
  echo "  into a localfs archive, compression none, checksum sha256, once per run:"
  echo "  manifest.write_version \"0.3\" unsigned and signed, \"0.4\" with"
  echo "  verification_receipts unsigned and signed (manifest_mac_key_env, the"
  echo "  fixture key 11 x 32); the release's own verify-manifest passed each"
  echo "input: >-"
  echo "  one line per run, 'released <run> manifest fixture' and a newline,"
  echo "  where <run> is the file name before .manifest.json"
  echo "files:"
  (cd "$dest" && find . -type f ! -name PROVENANCE | sed 's|^\./||' | LC_ALL=C sort) | while read -r f; do
    echo "  $f: $(sha "$dest/$f")"
  done
} > "$dest/PROVENANCE"
echo "wrote $dest" >&2
