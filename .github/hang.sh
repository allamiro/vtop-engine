# Which test hangs when nothing keeps the runtime awake, and where its threads are then.
set -uo pipefail
F=crates/vtop-node/src/data_node/candidate_drain_tests.rs
git show HEAD:crates/vtop-node/src/data_node.rs > /tmp/head.rs
build() { cargo test -p vtop-node --locked --bin vtop-node --no-run --message-format=json 2>err.txt | python3 -c "
import sys,json
for l in sys.stdin:
    m=json.loads(l)
    if m.get('executable') and m['target']['name']=='vtop-node' and m['profile']['test']: print(m['executable'])" > exe.txt; test -s exe.txt || { tail -40 err.txt; exit 1; }; cp "$(tail -1 exe.txt)" "$1"; }
sed -i 's/runtime.spawn(async {});/let _ = \&runtime;/' $F
N=crates/vtop-node/src/data_node.rs
test -n "$(git diff HEAD -- $F)" || { echo "NOTHING WAS TAKEN OUT"; exit 1; }
build ./change
python3 - <<'PY'
p='crates/vtop-node/src/data_node.rs'; s=open(p).read()
i=s.index("async fn run_candidate("); head,t=s[:i],s[i:]
a="    let mut agent_task = tokio::spawn(agent.run(release_lease_rx));\n"; assert t.count(a)==1; t=t.replace(a,"")
b="    // --- the Kafka gateway, built once (#751)"; assert t.count(b)==1; t=t.replace(b,a+b)
open(p,'w').write(head+t)
PY
build ./agent_first
git checkout -q HEAD~2 -- $N
python3 - <<'PY'
p='crates/vtop-node/src/data_node.rs'; s=open(p).read()
h=open('/tmp/head.rs').read()
i=h.index("    /// The follower [`live_follower`] serves."); j=h.index("    /// [`live_follower`], and the follower itself",i)
a="    /// [`live_follower`], and the follower itself"; assert s.count(a)==1
s=s.replace(a,h[i:j]+a)
b="#[cfg(test)]\nmod inherited_report_tests;"; assert s.count(b)==1
s=s.replace(b,"#[cfg(test)]\nmod candidate_drain_tests;\n"+b)
open(p,'w').write(s)
PY
build ./main
tests=$(./change --list candidate_drain_tests::a_candidate_that_lost 2>/dev/null | sed -n 's/: test$//p'); echo "$tests"
for bin in change agent_first main; do for t in $tests; do
  hung=0 failed=0 dumped=0
  for n in $(seq 12); do
    ./$bin --exact "$t" > run.txt 2>&1 & p=$!
    for s in $(seq 60); do kill -0 $p 2>/dev/null || break; sleep 1; done
    if kill -0 $p 2>/dev/null; then
      hung=$((hung+1))
      if [ $dumped = 0 ]; then dumped=1; echo "== threads of $bin $t"; sudo gdb -p $p -batch -ex 'thread apply all bt 40' 2>/dev/null | grep -E '^Thread|^#[0-9]+ .*(epoll_wait|FileDesc::read|futex_wait|BreakMarker::read|build_leader_phase|block_on|park_driver|run_candidate)' | cut -c1-150 > dump.txt; head -80 dump.txt; fi
      kill -9 $p; wait $p 2>/dev/null
    else wait $p || { failed=$((failed+1)); grep -A3 'panicked at' run.txt | head -4; }; fi
    [ $hung -ge 6 ] && break
  done
  echo "RESULT $bin $t: runs $n hung $hung failed $failed"
done; done
