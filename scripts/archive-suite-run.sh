#!/bin/sh
# Run the test programs scripts/archive-suite.py collected against the binaries
# of a release archive (#741, B4).
#
#   scripts/archive-suite-run.sh SUITE ARCHIVE OUT
#
#   SUITE    what `archive-suite.py collect` wrote
#   ARCHIVE  the directory that holds the archive's vtopctl and vtop-node
#   OUT      a directory for the logs; the trap log named to `collect` is in it,
#            as OUT/source-build-used
#
# All three are absolute. It fails when
#   - a test fails or is ignored, or a program runs no test at all;
#   - a program never asked for the archive's binary (OUT/archive-used, written
#     by tests/tested_binary.rs);
#   - a test started the binary cargo built from source (the trap log).
#
# POSIX sh, because it runs inside every supported distribution's own image.
# Those need ca-certificates, kill, ps, python3 and zstd, which some tests use.
set -eu

die() { echo "archive-suite: $*" >&2; exit 2; }
[ $# -eq 3 ] || die "usage: archive-suite-run.sh SUITE ARCHIVE OUT"
suite=$1 archive=$2 out=$3
for dir in "$suite" "$archive" "$out"; do
  case "$dir" in /*) ;; *) die "$dir is not an absolute path" ;; esac
  [ -d "$dir" ] || die "$dir is not a directory"
done
for name in vtopctl vtop-node; do
  [ -x "$archive/$name" ] || die "$archive has no $name"
done
# Root reads what nobody may read, and a test about such a directory then
# returns early and counts as passed.
[ "$(id -u)" -ne 0 ] || die "run it as another user than root"
[ -s "$suite/targets" ] || die "$suite/targets names no test program"
while IFS= read -r path; do
  grep -q 'archive-suite trap' "$path" || die "$path is not the trap: a test could start the source build unseen"
done <"$suite/traps"

used="$out/archive-used" trapped="$out/source-build-used"
rm -f "$used" "$trapped"
: >"$used"
mkdir -p "$out/logs"
if [ -r /etc/os-release ]; then
  # shellcheck disable=SC1091
  system="$(. /etc/os-release && echo "$PRETTY_NAME")"
else
  system="$(uname -sr)"
fi
echo "== $system, $(uname -m): $("$archive/vtopctl" --version), $("$archive/vtop-node" --version)"

failed=''
total=0
tab="$(printf '\t')"
while IFS="$tab" read -r name package; do
  log="$out/logs/$name.log"
  status=0
  # stdin from /dev/null: a test program would otherwise read the list.
  (cd "$package" && VTOP_TEST_BIN_DIR="$archive" VTOP_TEST_BIN_LOG="$used" "$suite/bin/$name") \
    >"$log" 2>&1 </dev/null || status=$?
  passed="$(sed -n 's/^test result: [A-Za-z]*\. \([0-9][0-9]*\) passed.*/\1/p' "$log" | tail -n 1)"
  ignored="$(sed -n 's/^test result: .* \([0-9][0-9]*\) ignored;.*/\1/p' "$log" | tail -n 1)"
  asked="$(awk -F "$tab" -v name="$name" '$1 == name { n++ } END { print n + 0 }' "$used")"
  why=''
  if [ "$status" -ne 0 ]; then why="exit status $status"
  elif [ "${passed:-0}" -eq 0 ]; then why="it ran no test"
  elif [ "${ignored:-0}" -ne 0 ]; then why="$ignored of its tests are ignored"
  elif [ "$asked" -eq 0 ]; then why="it never asked for the archive's binary"
  fi
  if [ -n "$why" ]; then
    failed="$failed $name"
    echo "FAIL $name: $why"
    sed 's/^/  | /' "$log"
  else
    total=$((total + passed))
    echo "ok   $name: $passed passed, the archive's binary asked for $asked times"
  fi
done <"$suite/targets"

if [ -s "$trapped" ]; then
  echo "FAIL: tests started the binary cargo built, not the archive's:"
  sort -u "$trapped" | sed 's/^/  | /'
  failed="$failed (source build)"
fi
if [ -n "$failed" ]; then
  echo "archive-suite: FAILED on $system:$failed"
  exit 1
fi
echo "archive-suite: $total tests passed on $system; every program started the archive's binary at least once"
