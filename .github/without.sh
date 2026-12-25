# Take one part of the change out at a time; the tests named must fail.
set -uo pipefail
F=crates/vtop-broker/src/fencing_epochs.rs
L=crates/vtop-broker/src/lib.rs
bad=0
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
B="-p vtop-broker --test journal_limits"
sed -i 's/^        self\.held\.store(self\.entries\.len() as u64, Ordering::SeqCst);$//' $F
must_fail 'the count of epochs' "$B" the_fill_is_what_the_journals_hold
sed -i 's/^        self\.entries\.fetch_add(1, Ordering::SeqCst);$//' $L
must_fail 'the count of new producers' "$B" the_fill_is_what_the_journals_hold
sed -i 's/^            entries: Arc::new(AtomicU64::new(entries)),$/            entries: Arc::new(AtomicU64::new(0)),/' $L
must_fail 'the count at the start' "$B" the_fill_is_what_the_journals_hold a_full_producer_journal_refuses_the_next_producer_and_the_next_leader
sed -i 's/^        if let Some(fill) = self\.view\.journal_fill() {$/        if let Some(fill) = None {/' crates/vtop-node/src/observe.rs
must_fail "a candidate's gauge" '-p vtop-node every_role_exports' every_role_exports_how_full_its_journals_are
exit $bad
