#!/usr/bin/env bash
# One release archive, unpacked and checked, for the tests that run on its
# binaries (#741, B4). Prints the directory that holds vtopctl and vtop-node.
#
#   scripts/archive-fetch.sh release vX.Y.Z TARGET DIR
#       a published release, checked as the install page tells a user to:
#       SHA256SUMS and the Sigstore signature (scripts/compat/fetch-release.sh)
#   scripts/archive-fetch.sh run RUN_ID TARGET DIR
#       what a run of the Release workflow built. A dry run signs nothing, so
#       there is no signature to check; GitHub checks the artifact's digest
#
# Either way the archive has to be of this checkout, because the tests are. A
# release's signature names the commit it was built from, and that has to be
# the one checked out. A dry run's archive names none: what is checked is that
# its version is the workspace's and its docs/ this docs/, file for file, so
# a change of the code alone would not be seen. Both binaries have to be for
# TARGET's machine by their own header.
#
# Needs gh with GH_TOKEN (for `run`, one that may read Actions), and for
# `release` cosign v3.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
repo="${FETCH_RELEASE_REPO:-allamiro/vtop-engine}"

die() { echo "archive-fetch: $*" >&2; exit 1; }
[ $# -eq 4 ] || die "usage: archive-fetch.sh release|run TAG|RUN_ID TARGET DIR"
kind="$1" name="$2" target="$3"
mkdir -p "$4"
to="$(cd "$4" && pwd)"
version="$(sed -n 's/^version = "\(.*\)"$/\1/p' "$root/Cargo.toml" | head -n 1)"
[ -n "$version" ] || die "no version in $root/Cargo.toml"

case "$kind" in
  release)
    commit="$(git -C "$root" rev-parse HEAD)"
    dir="$(FETCH_RELEASE_ALLOW_PRERELEASE=1 FETCH_RELEASE_COMMIT="$commit" "$root/scripts/compat/fetch-release.sh" "$name" "$to" "$target")" ;;
  run)
    [[ "$name" =~ ^[0-9]+$ ]] || die "'$name' is not a run id"
    rm -rf "$to/run-$target"
    mkdir -p "$to/run-$target"
    gh run download "$name" --repo "$repo" --name "vtop-engine-$target" --dir "$to/run-$target" >&2
    tar -xzf "$to/run-$target/vtop-engine-$version-$target.tar.gz" -C "$to/run-$target" \
      || die "run $name built no archive of version $version, which this checkout is"
    dir="$to/run-$target/vtop-engine-$version-$target" ;;
  *) die "'$kind' is neither release nor run" ;;
esac

case "$target" in
  *-apple-darwin) machine="${target%%-*}-darwin" ;;
  *-linux-*) machine="${target%%-*}-linux" ;;
  *) die "'$target' is not a target of a release" ;;
esac
for binary in vtopctl vtop-node; do
  is="$(python3 "$root/scripts/archive-suite.py" machine "$dir/$binary")" || die "$binary of $target cannot be read"
  [ "$is" = "$machine" ] || die "$binary in the archive for $target is for $is"
  # Without the token: these are downloaded programs.
  said="$(env -u GH_TOKEN -u GITHUB_TOKEN "$dir/$binary" --version)" || die "$binary of $target does not run here"
  [ "$said" = "$binary $version" ] || die "$binary says '$said'; this checkout is $version"
done
[ -d "$dir/docs" ] || die "the archive has no docs/, so nothing says which commit it is of"
differs="$(diff -rq "$dir/docs" "$root/docs" | head -n 5 || true)"
[ -z "$differs" ] || die "the archive's docs/ is not this checkout's: it was built from another commit
$differs"
echo "archive-fetch: $target of $kind $name, version $version" >&2
echo "$dir"
