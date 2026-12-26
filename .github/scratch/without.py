import subprocess, sys
G="crates/vtop-kafka/src/gateway.rs"
FAILS="an_offset_store_that_fails_is_asked_again_by_the_client"; GONE="an_offset_fetch_without_the_lease_looks_for_the_coordinator"
def r(a,b,n=1):
    def f(s):
        assert s.count(a)==n,f"{s.count(a)} times: {a[:70]}"
        return s.replace(a,b)
    return f
RET="                    Err(error) if passes(error) => {\n                        self.offsets_refused(&request.group_id, error);\n                        return offsets_not_read(version, ErrorCode::CoordinatorLoadInProgress);\n                    }\n"
CASES=[
 ("the count",r("        let refusal = Refusal::OffsetFetchNotRead;\n        let total = self.refusals.count(refusal);\n","        let refusal = Refusal::OffsetFetchNotRead;\n        let total = self.refusals.get(refusal);\n"),FAILS),
 ("an error of one partition again",r(RET,""),FAILS),
 ("the list of all offsets",r("                    Err(error) if passes(error) => {\n                        self.offsets_refused(&request.group_id, error);\n                        offsets_not_read(version, ErrorCode::CoordinatorLoadInProgress)\n                    }\n",""),FAILS),
 ("the code",r("version, ErrorCode::CoordinatorLoadInProgress)","version, ErrorCode::CoordinatorNotAvailable)",2),FAILS),
 ("v1 stays open",r("    if version < 2 {\n        return Err(format!(","    if version < 1 {\n        return Err(format!("),FAILS),
 ("v1 stays open without the lease",r("    if version < 2 {\n        return Err(format!(","    if version < 1 {\n        return Err(format!("),GONE),
 ("every error passes",r("            | ErrorCode::KafkaStorageError\n    )\n}\n","            | ErrorCode::KafkaStorageError\n            | ErrorCode::UnknownTopicOrPartition\n    )\n}\n"),FAILS),
 ("the code without the lease",r("offsets_not_read(version, ErrorCode::NotCoordinator)","offsets_not_read(version, ErrorCode::CoordinatorNotAvailable)"),GONE),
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
