import subprocess, sys
G="crates/vtop-kafka/src/groups.rs"
JOIN="a_join_that_waits_when_the_range_is_given_up_is_sent_to_look_for_the_coordinator"; SYNC="a_reset_sends_a_parked_sync_to_look_for_the_coordinator"
RESET="a_reset_releases_a_parked_join_forgets_the_group_and_keeps_admitting"; STOP="shutdown_releases_a_parked_join_and_admits_nobody_after"
def r(a,b,n=1):
    def f(s):
        assert s.count(a)==n,f"{s.count(a)} times: {a[:70]}"
        return s.replace(a,b)
    return f
J="                if let Some(parked) = member.join_waiter.take() {\n                    let _ = parked.send(Err(ErrorCode::NotCoordinator));\n                }\n"
S=J.replace("join_waiter","sync_waiter")
before=r(J,"                member.join_waiter = None;\n")
CASES=[
 ("the join, on the wire",before,JOIN),
 ("the join, at a reset",before,RESET),
 ("the join, at a stop",before,STOP),
 ("the sync",r(S,S.replace("NotCoordinator","RebalanceInProgress")),SYNC),
]
src=open(G).read()
for n,change,_ in CASES:
    try: assert change(src)!=src
    except AssertionError as e: sys.exit(f"{n}: {e}")
if "--check" in sys.argv: print(len(CASES),"apply"); sys.exit()
bad=[]
for n,change,test in CASES:
    open(G,"w").write(change(src))
    out=subprocess.run(["cargo","test","-p","vtop-kafka","--lib","--locked","--",test],capture_output=True,text=True)
    text=out.stdout+out.stderr
    shown=out.returncode!=0 and f"{test} ... FAILED" in text
    print(("shown " if shown else "NOT SHOWN ")+n,flush=True)
    if not shown: bad.append(n); print(text[-1500:])
open(G,"w").write(src)
sys.exit(bool(bad))
