# The three tests with each place put back to `?`, one at a time, then all.
set -uo pipefail
bad=0
F=crates/vtop-node/src/data_node.rs
run() { # name, places to put back, tests that must fail
  name=$1 places=$2 want=$3
  git checkout -q HEAD -- $F
  python3 - "$places" <<'PY'
import re,sys
p='crates/vtop-node/src/data_node.rs'; s=open(p).read()
pat=re.compile(r"match follow_again\(\) \{\s*Ok\(follower\) => follower,\s*Err\(error\) => \{\s*fatal = Some\(error\);\s*break 'supervisor;\s*\}\s*\}")
places=[int(x) for x in sys.argv[1].split()]; n=[0]
def sub(m):
    n[0]+=1
    return "follow_again()?" if n[0] in places else m.group(0)
s=pat.sub(sub,s); assert n[0]==3,n
open(p,'w').write(s)
PY
  judge "$name" "$want"
}
judge() { # name, tests that must fail
  name=$1 want=$2
  test -n "$(git diff HEAD -- crates)" || { echo "NOTHING WAS TAKEN OUT: $name"; bad=1; return; }
  timeout 900 cargo test -p vtop-node --locked --bin vtop-node candidate_drain_tests >out.txt 2>&1
  if ! grep -q '^test result' out.txt; then echo "BAD: $name: DOES NOT COMPILE"; tail -40 out.txt; bad=1; return; fi
  got=$(grep -E '^test .*candidate_drain_tests::.* FAILED' out.txt | sed -E 's/.*tests::([a-z_]+) .*/\1/' | sort | tr '\n' ' ')
  want=$(echo $want | tr ' ' '\n' | sort | tr '\n' ' ')
  grep -A6 'panicked at' out.txt
  if [ "$got" = "$want" ]; then echo "ok: $name: fails: $got"; else echo "BAD: $name: failed [$got], expected [$want]"; bad=1; fi
}
A=a_candidate_whose_build_failed_hands_the_range_back_before_it_stops
B=a_candidate_that_lost_the_range_in_the_build_hands_it_back_before_it_stops
C=a_demoted_leader_hands_the_range_back_before_it_stops
run "after a failed build" "1" "$A"
run "after an abandoned promotion" "2" "$B"
run "after a demotion" "3" "$C"
run "all three, as before" "1 2 3" "$A $B $C"
# The agent started where it was started before.
git checkout -q HEAD -- $F
python3 - <<'PY'
p='crates/vtop-node/src/data_node.rs'; s=open(p).read()
i=s.index("async fn run_candidate("); head,t=s[:i],s[i:]
a="    let mut agent_task = tokio::spawn(agent.run(release_lease_rx));\n"; assert t.count(a)==1; t=t.replace(a,"")
b="    // --- the Kafka gateway, built once (#751)"; assert t.count(b)==1; t=t.replace(b,a+b)
open(p,'w').write(head+t)
PY
judge "the agent before the files" a_candidate_that_cannot_open_its_files_never_asks_for_the_range
git checkout -q HEAD -- $F
sed -i 's/tokio::time::timeout(limit, agent).await.is_err()/agent.await.is_err()/' $F
judge "the limit of the drain" a_node_does_not_wait_for_ever_for_the_lease_to_be_handed_back
git checkout -q HEAD -- $F
for i in $(seq 12); do timeout 600 cargo test -p vtop-node --locked --bin vtop-node candidate_drain_tests 2>&1 | tee out.txt | grep '^test '; grep -q '^test result: ok' out.txt || bad=1; done
exit $bad
