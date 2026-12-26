#!/usr/bin/env bash
# The binaries of the Linux release archives on every distribution of
# scripts/archive-platforms.txt (#741, B4). Each distribution's own image runs
# the archive it is listed with; one that fails does not hide the next.
#
#   scripts/archive-linux.sh suite GNU MUSL SUITE OUT
#       the tests that start a binary (scripts/archive-suite-run.sh). SUITE is
#       what `archive-suite.py collect` wrote, below this checkout, from a
#       build in a container that had the checkout at /src and with
#       --trap-log /out/source-build-used. Logs go to OUT/<distribution>.
#   scripts/archive-linux.sh smoke GNU MUSL
#       scripts/e2e-smoke.sh: Kafka, MinIO and the engine in that image
#
# GNU and MUSL are the directories that hold vtopctl and vtop-node of the two
# archives of this machine's architecture. ONLY="debian-12 alpine-3.24" runs
# those distributions alone. Needs Docker.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

die() { echo "archive-linux: $*" >&2; exit 2; }
absolute() { (cd "$1" 2>/dev/null && pwd) || die "$1 is not a directory"; }

# The image, with the programs the tests themselves start. The archive's
# binaries need none of them, except that the engine's S3 client wants the CA
# certificates for an https endpoint. python3 has to be 3.7 or newer for
# scripts/restore-from-bucket.py; AlmaLinux 8's own is 3.6.
with_test_tools() { # <name> <image> -> tag
  local tag="vtop-archive-suite:$1" install
  case "$1" in
    debian-* | ubuntu-*)
      install='apt-get update -q && apt-get install -yq --no-install-recommends ca-certificates procps python3 zstd' ;;
    amazonlinux-2)
      install='yum install -yq ca-certificates procps-ng python3 util-linux zstd' ;;
    almalinux-8)
      install='dnf install -yq ca-certificates procps-ng python39 util-linux zstd && ln -sf /usr/bin/python3.9 /usr/local/bin/python3' ;;
    amazonlinux-* | almalinux-*)
      install='dnf install -yq ca-certificates procps-ng python3 util-linux zstd' ;;
    alpine-*)
      install='apk add --no-cache -q ca-certificates procps python3 zstd' ;;
    *) die "no install command for $1" ;;
  esac
  # Tried three times: a package mirror that is down is not a result.
  local try
  for try in 1 2 3; do
    if printf 'FROM %s\nRUN %s\n' "$2" "$install" | docker build -q -t "$tag" - >&2; then
      echo "$tag"
      return 0
    fi
    echo "archive-linux: preparing $1 failed ($try of 3)" >&2
    sleep 15
  done
  return 1
}

suite_on() { # <name> <image> <archive>
  local tag
  tag="$(with_test_tools "$1" "$2")" || return 1
  mkdir -p "$out/$1"
  # Not root: a test about a directory nobody can read skips itself for root.
  # --init reaps an engine that a failed test left behind.
  docker run --rm --init --user "$(id -u):$(id -g)" \
    -v "$root:/src:ro" -v "$3:/archive:ro" -v "$out/$1:/out" \
    "$tag" sh /src/scripts/archive-suite-run.sh "/src/$suite" /archive /out
}

smoke_on() { # <name> <image> <archive>
  ENGINE_ARCHIVE="$3" ENGINE_IMAGE="$2" "$root/scripts/e2e-smoke.sh"
}

mode="${1:-}"
case "$mode:$#" in suite:5 | smoke:3) ;; *) die "usage: archive-linux.sh suite GNU MUSL SUITE OUT | smoke GNU MUSL" ;; esac
gnu="$(absolute "$2")"
musl="$(absolute "$3")"
if [ "$mode" = suite ]; then
  suite="$(absolute "$4")"
  case "$suite" in "$root"/*) suite="${suite#"$root"/}" ;; *) die "$suite is not below $root" ;; esac
  mkdir -p "$5"
  out="$(absolute "$5")"
fi

ran=0
failed=()
while read -r name archive image; do
  case "$name" in '' | '#'*) continue ;; esac
  if [ -n "${ONLY:-}" ] && [[ " $ONLY " != *" $name "* ]]; then continue; fi
  case "$archive" in
    gnu) dir="$gnu" ;;
    musl) dir="$musl" ;;
    *) die "$name: '$archive' is neither gnu nor musl" ;;
  esac
  ran=$((ran + 1))
  echo "::group::$mode on $name ($archive)"
  status=0
  # stdin from /dev/null: docker would otherwise read the list.
  "${mode}_on" "$name" "$image" "$dir" </dev/null || status=$?
  echo "::endgroup::"
  if [ "$status" -eq 0 ]; then
    echo "ok   $mode on $name ($archive)"
  else
    echo "::error::$mode on $name ($archive) failed"
    failed+=("$name")
  fi
done <"$root/scripts/archive-platforms.txt"
[ "$ran" -gt 0 ] || die "ONLY='${ONLY:-}' names no distribution of scripts/archive-platforms.txt"
if [ "${#failed[@]}" -gt 0 ]; then
  echo "archive-linux: $mode failed on ${#failed[@]} of $ran: ${failed[*]}"
  exit 1
fi
echo "archive-linux: $mode passed on $ran distributions, $(uname -m)"
