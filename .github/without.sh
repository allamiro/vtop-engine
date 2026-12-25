# Each of the three calls without stepping aside, then each not waited for.
set -uo pipefail
bad=0
F=crates/vtop-node/src/lease_agent.rs
judge() { # name, the test that must fail, what it must say
  test -n "$(git diff HEAD -- crates)" || { echo "NOTHING WAS TAKEN OUT: $1"; bad=1; return; }
  timeout 900 cargo test -p vtop-node --locked --bin vtop-node "$2" >out.txt 2>&1
  if ! grep -q '^test result' out.txt; then echo "BAD: $1: DOES NOT COMPILE OR HANGS"; tail -40 out.txt; bad=1
  elif grep -q "^test .*$2 .*FAILED" out.txt && grep -qF "$3" out.txt; then echo "ok: $1: $2 fails: $(grep -A5 'panicked at' out.txt | grep -F "$3" | head -1)"
  else echo "BAD: $1: expected $2 to fail with [$3]"; grep -A6 'panicked at\|^test ' out.txt; bad=1; fi
  git checkout -q HEAD -- crates
}
swap() { python3 - "$1" "$2" <<'PY'
import sys
p='crates/vtop-node/src/lease_agent.rs'; s=open(p).read()
assert s.count(sys.argv[1])==1, sys.argv[1]
open(p,'w').write(s.replace(sys.argv[1],sys.argv[2]))
PY
}
P='self.promote_now(fencing_epoch, committed_offset, rivals)'
W=a_leader_that_waits_for_its_lease_view_leaves_the_threads_to_other_work
O=an_agent_sends_nothing_before_its_call_to_the_leader_has_ended
L='let leader = BrokerLeasePublisher::new(Arc::clone(\&self.broker));'; L=${L/\\/}
swap "beside_the_runtime(|| $P);" "$P;"; judge "promote on the worker" $W "promote held the only worker thread"
for c in suspend demote; do
  swap "beside_the_runtime(|| self.${c}_now(fencing_epoch));" "self.${c}_now(fencing_epoch);"; judge "$c on the worker" $W "$c held the only worker thread"
done
swap "beside_the_runtime(|| $P);" "$L let rivals = rivals.to_vec(); std::thread::spawn(move || leader.promote_now(fencing_epoch, committed_offset, &rivals));"
judge "promote not waited for" $O "promote has not ended, and nothing overtook it"
for c in suspend demote; do
  swap "beside_the_runtime(|| self.${c}_now(fencing_epoch));" "$L std::thread::spawn(move || leader.${c}_now(fencing_epoch));"
  judge "$c not waited for" $O "$c has not ended, and nothing overtook it"
done
python3 .github/cand.py
judge "a candidate's promote on the worker" a_candidate_that_waits_for_its_leader_to_stand_leaves_the_threads_to_other_work "promote held the only worker thread"
for i in $(seq 12); do timeout 600 cargo test -p vtop-node --locked --bin vtop-node waits 2>&1 | tee out.txt | grep '^test '; grep -q '^test result: ok. [1-9]' out.txt || bad=1; done
exit $bad
