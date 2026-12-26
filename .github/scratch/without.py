"""Each part taken out alone: a test has to fail."""
import subprocess, sys
A="crates/vtop-meta/src/transport/admin.rs"; G="crates/vtop-node/src/lease_agent.rs"
C="crates/vtop-node/src/lease_watcher.rs"; U="crates/vtop-node/src/unknown_leader.rs"
META=["cargo","test","--locked","-p","vtop-meta","--lib","--","a_leader_that_no_candidate_is_gets_reported"]
NODE=["cargo","test","--locked","-p","vtop-node","--bin","vtop-node","--","metadata_leader_without_an_address"]
IF="if let Some(leader) = self.admin.leader_without_address() {"
NOT="if let (Some(leader), false) = (self.admin.leader_without_address(), true) {"
NOTE="self.note_leader_without_address(self.without_address(&named_leaders));"
ONLY="if matches!(result, Err(TransportError::NotLeader { .. })) {\n            self.note" if "Some(TransportError::NotLeader { .. })) {\n            self.note" not in open(A).read() else "if matches!(last_error, Some(TransportError::NotLeader { .. })) {\n            self.note"
CASES=[
 ("never noted",A,NOTE,"let _ = self.without_address(&named_leaders);",META),
 ("every unlisted leader",A,"if self.is_no_candidate(*leader, named) {","if self.is_no_candidate(*leader, named) || true {",META),
 ("a second listing does not count",A,"named_it || (0..self.candidates.len()).any(has_an_id)","named_it || ((0..self.candidates.len()).any(has_an_id) && false)",META),
 ("only the last one who named it",A,"let named_it = named.iter().any(","let named_it = named.iter().rev().take(1).any(",META),
 ("only the last one named",A,"for (_, leader) in named.iter().rev() {","for (_, leader) in named.iter().rev().take(1) {",META),
 ("not forgotten",A,"self.note_leader_without_address(None);","",META),
 ("no pace",U,"now.duration_since(said) < SAID_AGAIN_AFTER","now.duration_since(said) < SAID_AGAIN_AFTER && false",NODE),
 ("said once only",U,"now.duration_since(said) < SAID_AGAIN_AFTER","now.duration_since(said) < SAID_AGAIN_AFTER * 1000",NODE),
 ("another leader waits",U,"named == leader && ","(named == leader || true) && ",NODE),
 ("an answer does not count in the agent",G,"                    self.unknown_leader = Default::default();\n","",NODE),
 ("an answer does not count in the watcher",C,"                unknown_leader = Default::default();\n","",NODE),
 ("not in the agent",G,IF,NOT,NODE),
 ("not in the watcher",C,IF,NOT,NODE),
]
if "last_error" in ONLY: CASES.append(("set for every failure",A,ONLY,ONLY.replace("{ .. })) {","{ .. })) || true {"),META))
src={f:open(f).read() for f in (A,G,C,U)}
for n,f,a,b,_ in CASES: assert src[f].count(a)==1,(n,src[f].count(a))
if "--check" in sys.argv: sys.exit()
for cmd in (META,NODE):
    r=subprocess.run(cmd,capture_output=True,text=True); print(r.stdout[-400:])
    if r.returncode or ("1 passed" if cmd is META else "3 passed") not in r.stdout: sys.exit("the unchanged code fails\n"+r.stderr[-3000:])
bad=[]
for n,f,a,b,cmd in CASES:
    open(f,"w").write(src[f].replace(a,b)); r=subprocess.run(cmd,capture_output=True,text=True); open(f,"w").write(src[f])
    out=r.stdout+r.stderr; print("="*20,n)
    t=[l for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]; print("\n".join(t)); sys.stdout.flush()
    if not t: print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
