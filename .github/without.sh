# Each part taken out: the test named for it must fail.
set -uo pipefail
bad=0
judge() { # part, crate, test, what it says (extended regular expression)
  python3 .github/out.py "$1" || { echo "BAD: $1: NOT TAKEN OUT"; bad=1; git checkout -q HEAD -- crates; return; }
  timeout 900 cargo test -p $2 --locked "$3" >out.txt 2>&1
  if ! grep -q '^test result' out.txt; then echo "BAD: $1: DOES NOT COMPILE OR HANGS"; tail -40 out.txt; bad=1
  elif grep -q "^test .*$3 .*FAILED" out.txt && grep -qE "$4" out.txt; then echo "ok: $1: $3 fails: $(grep -E "$4" out.txt | head -1)"
  else echo "BAD: $1: expected $3 to fail with [$4]"; grep -A6 'panicked at\|^test ' out.txt; bad=1; fi
  git checkout -q HEAD -- crates
}
L=a_leader_whose_lease_agent_ended_hands_the_range_back_and_stops
C=a_leading_candidate_whose_lease_agent_ended_hands_the_range_back_and_stops
F=a_following_candidate_whose_lease_agent_ended_stops
W=a_follower_whose_lease_watcher_ended_stops
judge candidate vtop-node $C "the node ends"
judge candidate vtop-node $F "the node ends"
judge leader vtop-node $L "the node ends"
judge follower vtop-node $W "the node ends"
judge standin vtop-node $L "left: Some"
judge standin vtop-node $C "left: Some"
judge drain vtop-node the_server_of_a_leader_or_a_follower_drains_before_the_node_goes_on "told"
judge sweep vtop-kafka a_sweep_that_panics_does_not_end_the_next_ones "nobody sweeps any more"
judge lead vtop-node a_candidate_whose_disk_hangs_as_it_opens_the_range_to_lead_goes_on_and_stops "never: two more renewals|did nothing until the read returned"
judge build vtop-node a_candidate_whose_disk_hangs_as_it_builds_the_leader_goes_on_and_stops "never: two more renewals|did nothing until the read returned"
judge follow vtop-node a_demoted_leader_whose_disk_hangs_goes_on_and_stops "the port answers|did nothing until the read returned|role transition"
for i in $(seq 12); do timeout 600 cargo test -p vtop-node --locked --bin vtop-node -- candidate_drain leader_waits 2>&1 | tee out.txt | grep -E '^test |panicked'; grep -q '^test result: ok. [1-9]' out.txt || bad=1; done
exit $bad
