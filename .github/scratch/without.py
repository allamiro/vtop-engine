"""The old order put back at one place: its test has to fail."""
import subprocess, sys
A="crates/vtop-node/src/lease_agent.rs"; L="crates/vtop-node/src/lease_watcher.rs"
def test(crate,*args): return ["cargo","test","--locked","-p",crate,*args]
SERVE=test("vtop-node","--bin","vtop-node","--","a_node_stops_serving_before_it_says_so")
def up(s,first,last,to):
    """The text from `first` through `last` goes in front of `to`, which stands above it."""
    i=s.index(first); assert s.count(first)==1,first; j=s.index(last,i)+len(last)
    k=s.rindex(to,0,i); return s[:k]+s[i:j]+s[k:i]+s[j:]
ROUND='                    if let Some(leader) = self.admin.leader_without_address() {'
END='                    }\n'
def round_first(s):
    i=s.index(ROUND); j=s.index("                    }\n",s.index("} else {",i))
    return up(s,ROUND,s[j-40:j]+END,"                    let mut demoted = None;")
CASES=[
 ("a failed round of the agent",A,round_first,SERVE),
 ("a lost lease",A,lambda s: up(s,'        tracing::warn!(\n            range = %self.range_uuid,\n            fencing_epoch,\n            "range lease lost;','        );\n',"        self.promoter.lost(fencing_epoch);\n        self.state = LeaseState::NotHeld;\n        self.held_until_ms = None;\n"),SERVE),
 ("a released lease",L,lambda s: up(s,'                        tracing::info!(\n                            range = %self.range_uuid,\n                            fencing_epoch = epoch,\n                            "range lease released;','                        );\n',"                        beside_the_runtime(|| self.publisher.demote(epoch));"),SERVE),
 ("a new epoch",L,lambda s: up(s,"                    // After it: a full stderr makes the line wait.\n                    if published != Some(epoch) {","                        );\n                    }\n","                    // The holder first (R8): see `observe_holder`."),SERVE),
 ("a stand-down",A,lambda s: up(s,"                // After the hand-back: a full stderr makes the line wait.\n","                );\n","                // Raced against the release signal exactly as the round"),SERVE),
 ("a second hand-back",A,lambda s: up(s,'                tracing::warn!(\n                    range = %self.range_uuid,\n                    fencing_epoch,\n                    "metadata still names',"                );\n","                self.release().await;\n"),SERVE),
 ("the demotion of the hand-back",A,lambda s: (lambda act: s.replace(act,"",1).replace('"lease release failed; the lease will lapse on its deadline"\n            ),\n        }\n','"lease release failed; the lease will lapse on its deadline"\n            ),\n        }\n'+act,1))("        if was_published {\n            self.publish_lost(fencing_epoch);\n        }\n"),SERVE),
 ("the lines of the hand-back",A,lambda s: up(s,"        if let Some(Some(meta_epoch)) = metadata_view {","\n        }\n","        let was_published = recorded.is_some();"),SERVE),
]
def watcher(s):
    act="                    if let Some(epoch) = published {\n                        beside_the_runtime(|| self.publisher.suspend(epoch));\n                    }\n"
    assert s.count(act)==1; i=s.index(ROUND); e=s.index("                    // Also with no grant",i); s=s[:e]+act+s[e:]
    return s.replace(act,"",1)
CASES.insert(2,("a failed round of the watcher",L,watcher,SERVE))
src={f:open(f).read() for f in (A,L)}
for n,f,change,_ in CASES: assert change(src[f])!=src[f],n
if "--write" in sys.argv:
    n,f,change,_=CASES[int(sys.argv[2])]; open(f,"w").write(change(src[f])); sys.exit()
if "--check" in sys.argv: sys.exit()
for t in (SERVE,):
    r=subprocess.run(t,capture_output=True,text=True); print(r.stdout[-300:])
    if r.returncode or "1 passed" not in r.stdout: sys.exit("the unchanged code fails\n"+r.stdout[-3000:]+r.stderr[-3000:])
bad=[]
for n,f,change,cmd in CASES:
    open(f,"w").write(change(src[f])); r=subprocess.run(cmd,capture_output=True,text=True); open(f,"w").write(src[f])
    out=r.stdout+r.stderr; print("="*20,n)
    t=[l for l in out.splitlines() if (l.startswith("test ") and l.endswith("FAILED")) or "panicked at" in l]
    i=out.find("panicked at"); print("\n".join(t)); print(out[i:i+300] if i>=0 else ""); sys.stdout.flush()
    if not any(l.endswith("FAILED") for l in t): print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
