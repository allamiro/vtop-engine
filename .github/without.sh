# First every test that is named below, with nothing taken out: it must pass. Then
# take one part of the change out at a time: the tests named must fail.
set -uo pipefail
bad=0
must_pass() { # name of the part, cargo test arguments, tests...
  run=$2; shift 2
  out=before-$(echo "$run" | tr -c 'a-z_\n' -).txt
  test -f "$out" || timeout 900 cargo test --locked $run --no-fail-fast > "$out" 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... ok" "$out" && echo "ok: $t passes" || { echo "FAILS WITH EVERYTHING IN PLACE: $t"; tail -n 60 "$out"; bad=1; }
  done
}
must_fail() { # name of the part, cargo test arguments, tests that must fail...
  part=$1 run=$2; shift 2
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"
  git diff crates | grep '^[-+] '
  timeout 900 cargo test --locked $run --no-fail-fast > out.txt 2>&1
  for t in "$@"; do
    grep -Eq "^test (.*::)?$t ... FAILED" out.txt && echo "ok: $t fails without: $part" || { echo "PASSES WITHOUT $part: $t"; tail -n 40 out.txt; bad=1; }
  done
  grep -E '^test .*FAILED|panicked at|^ +(left|right):|^error' out.txt | cut -c1-260
  git checkout -q -- crates
}
W=crates/vtop-observe/src/renewal.rs
R='-p vtop-observe --lib renewal'
YOUNGER=a_ca_younger_than_the_old_certificate_does_not_hide_what_the_top_allows
take_outs() {
part_of $W 's/^        !starts\.iter()\.any(accepts_old) ||/        !starts[..1].iter().any(accepts_old) ||/'
must_fail 'the start of every certificate in the old chain' "$R" $YOUNGER
part_of $W 's/^        !starts\.iter()\.any(accepts_old) ||/        !starts[1..].iter().any(accepts_old) ||/'
must_fail 'the start of the old certificate itself' "$R" a_name_that_a_loaded_ca_does_not_allow_waits_for_a_restart
part_of $W 's/^        \.map(|one| X509Certificate::from_der(one))$/        .filter(|one| one.len() > 1).map(|one| X509Certificate::from_der(one))/'
must_fail 'one that cannot be read waits' "$R" $YOUNGER
}
part_of() { :; }
eval "$(declare -f must_fail | sed '1s/must_fail/really_must_fail/')"
must_fail() { must_pass "$@"; }
take_outs
test $bad = 0 || exit 1
must_fail() { really_must_fail "$@"; }
part_of() { sed -i "$2" "$1"; }
take_outs
exit $bad
