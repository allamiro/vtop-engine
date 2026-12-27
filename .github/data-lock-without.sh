# Take one part out at a time; each test named must fail. First all of them must pass.
set -u
bad=0
with_all() { # cargo arguments, tests
  cargo test --locked --no-fail-fast $1 > out.txt 2> err.txt || { tail -n 80 out.txt err.txt; exit 1; }
  shift
  for t in "$@"; do grep -Eq "^test (.*::)?$t \.\.\. ok" out.txt && echo "passes with all parts: $t" || { echo "DID NOT RUN: $t"; exit 1; }; done
}
must_fail() { # cargo arguments, part, message, tests
  local args=$1 part=$2 message=$3; shift 3
  test -n "$(git diff crates)" || { echo "NOTHING WAS TAKEN OUT: $part"; bad=1; return; }
  echo "== without $part"; git diff crates | grep '^[-+] '
  timeout 1500 cargo test --locked --no-fail-fast $args > out.txt 2> err.txt
  grep -E "^error" -A6 err.txt | head -40
  # Without stderr, whose log lines can split the line "test ... FAILED".
  for t in "$@"; do grep -Eq "^test (.*::)?$t \.\.\. FAILED" out.txt && echo "ok: fails without $part: $t" || { echo "DOES NOT FAIL WITHOUT $part: $t"; bad=1; }; done
  cat out.txt err.txt | grep -E "$message" > /dev/null && echo "ok: says $message" || { echo "FAILS FOR ANOTHER REASON WITHOUT $part"; tail -n 60 out.txt err.txt; bad=1; }
  grep -E '^test .*FAILED$|panicked' -A4 out.txt | cut -c1-400 | head -60
}
back() { git checkout -q -- crates; }
swap() { # file, text, text that takes its place; the first must be there once
  python3 - "$@" <<'P' || bad=1
import sys
p, a, b = sys.argv[1:]
s = open(p).read()
if s.count(a) != 1:
    sys.exit(f"NOT THERE ONCE: {a}")
open(p, "w").write(s.replace(a, b))
P
}
D=crates/vtop-node/src/data_node.rs
M=crates/vtop-meta/src/directory_lock.rs
T=crates/vtop-cli/src/node_tools.rs
REAL="-p vtop-node --test data_directory_lock"
SEAL="-p vtop-node --bin vtop-node seal_active"
STAYS="-p vtop-node --bin vtop-node the_directory_stays_locked"
AGAIN="-p vtop-meta --lib a_lock_call_that_was"
TOOL="-p vtop-cli --lib reconfigure_range"
REPAIR="-p vtop-cli --test node_repair_metadata a_repair_is_refused"
paused=an_acknowledged_record_survives_a_process_that_was_paused
ending=a_start_waits_for_a_process_that_is_still_ending
unlocked=a_node_that_cannot_lock_its_directory_says_so_and_serves
seal=seal_active_is_refused_beside_a_data_node
stays=the_directory_stays_locked_after_the_role_has_ended
again=a_lock_call_that_was_interrupted_is_made_again
tool=reconfigure_range_is_refused_beside_a_data_node
repair=a_repair_is_refused_into_a_directory_that_a_data_node_has
with_all "$REAL" $paused $ending $unlocked
with_all "$SEAL" $seal
with_all "$STAYS" $stays
with_all "$AGAIN" $again
with_all "$TOOL" $tool
with_all "$REPAIR" $repair

swap $D 'std::mem::forget(directory_lock::RANGE.take(&config.data_dir).await?);' ''
must_fail "$REAL" "the lock of a data node" 'both ran, and an acknowledged record is gone' $paused; back
swap $D 'std::mem::forget(directory_lock::RANGE.take(&config.data_dir).await?);' 'let _lock = directory_lock::RANGE.take(&config.data_dir).await?;'
must_fail "$STAYS" "that a data node keeps the lock" 'the process still has the directory' $stays; back
swap $D 'let _lock = directory_lock::RANGE.take(data_dir).await?;' 'let _lock = data_dir;'
must_fail "$SEAL" "the lock of seal-active" 'another process holds|panicked' $seal; back
swap $T 'let _range_lock = directory_lock::RANGE.take(data_dir).await?;' ''
must_fail "$TOOL" "the lock of reconfigure-range" 'a data node has the directory' $tool; back
swap $T 'let _range_lock = directory_lock::RANGE.take(into).await?;' ''
must_fail "$REPAIR" "the lock of a repair" 'panicked' $repair; back
swap $T 'Some(name) if name == directory_lock::RANGE.file_name => continue,' ''
must_fail "$REPAIR" "the way for a lock file that a node left" 'is not empty and was not created' $repair; back
swap $T '    refuse_an_occupied_directory(into, entries)?;
    // ONE REPAIR' '    // ONE REPAIR'
must_fail "$REPAIR" "the second look of a repair at the directory" 'panicked' $repair; back
swap $M 'if error.kind() == ErrorKind::Interrupted && since' 'if false && since'
must_fail "$AGAIN" "another try after an interrupted call" 'panicked' $again; back
exit $bad
