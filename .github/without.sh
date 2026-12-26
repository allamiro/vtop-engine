# Each part taken out: the test named for it must fail.
set -uo pipefail
bad=0
judge() { # part, test, what it says (extended regular expression)
  python3 .github/out.py "$1" || { echo "BAD: $1: NOT TAKEN OUT"; bad=1; git checkout -q HEAD -- crates; return; }
  timeout 900 cargo test -p vtop-node --locked --bin vtop-node "$2" >out.txt 2>&1
  if ! grep -q '^test result' out.txt; then echo "BAD: $1: DOES NOT COMPILE OR HANGS"; tail -40 out.txt; bad=1
  elif grep -q "^test .*$2 .*FAILED" out.txt && grep -qE "$3" out.txt; then echo "ok: $1: $2 fails: $(grep -E "$3" out.txt | head -1)"
  else echo "BAD: $1: expected $2 to fail with [$3]"; grep -A6 'panicked at\|^test ' out.txt; bad=1; fi
  git checkout -q HEAD -- crates
}
O=a_candidate_whose_disk_hangs_as_it_opens_the_range_to_lead_goes_on_and_stops
B=a_candidate_whose_disk_hangs_as_it_builds_the_leader_goes_on_and_stops
F=a_demoted_leader_whose_disk_hangs_goes_on_and_stops
V=an_agent_that_waits_for_its_own_replica_leaves_the_threads_to_other_work
judge lead $O "never: two more renewals|did nothing until the read returned"
judge build $B "never: two more renewals|did nothing until the read returned"
judge follow $F "the port answers|did nothing until the read returned|role transition"
for t in $O $B $F; do judge race $t "the node ends"; done
for m in local_committed_offset epoch_starts sealed_prefix_end local_next_offset seen_mark fence_for_probe adopt_attested_history; do
  judge $m $V "$m held the only worker thread"
done
judge agentview $V "the view of the agent held the only worker thread"
for i in $(seq 12); do timeout 600 cargo test -p vtop-node --locked --bin vtop-node -- candidate_drain leader_waits 2>&1 | tee out.txt | grep -E '^test |panicked'; grep -q '^test result: ok. [1-9]' out.txt || bad=1; done
exit $bad
