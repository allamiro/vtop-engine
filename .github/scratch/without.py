"""The change taken out at one place: the test has to fail. A print put back: clippy has to refuse it."""
import subprocess, sys
R="crates/vtop-broker/src/retention_stats.rs"
E="crates/vtop-broker/src/fencing_epochs.rs"
def test(name): return ["cargo","test","--locked","-p","vtop-broker","--lib","--",name]
T=test("a_failed_pass_is_counted_when_its_line_cannot_be_written")
M=test("a_break_mark_is_on_disk_when_its_line_cannot_be_written")
L=test("the_line_about_a_break_says_that_its_mark_is_not_on_disk")
LINE='                    vtop_log::stderr_line!(\n                        "retention on {what} failed:'
SAY='            vtop_log::stderr_line!("error: {}", Self::broken_line(message, saved.as_ref()));'
KEEP="        let saved = self.persist();\n        Self::say(Some(&message), saved);\n"
PROBLEM="            Some(Err(problem)) => format!("
CASES=[("the retention line",R,LINE,LINE.replace("vtop_log::stderr_line!","eprintln!"),T),
 ("the line about the break",E,SAY,SAY.replace("vtop_log::stderr_line!","eprintln!"),M),
 ("the line before the mark, as it was",E,KEEP,'        eprintln!("error: {message}");\n        let _ = self.persist();\n',M),
 ("the line without the problem",E,PROBLEM,"            Some(Err(problem)) if problem.is_empty() => format!(",L)]
for c,f,a in (("log","segment_set.rs","\nuse "),("broker","shorten.rs","\nuse "),("kafka","api.rs","\nuse "),("protocol","lib.rs","\nuse std::io;")):
    for m in ("eprintln","println"):
        CASES.append((f"{m} in vtop-{c}",f"crates/vtop-{c}/src/{f}",a,f'\npub fn scratch_print() {{ {m}!("x"); }}'+a,["cargo","clippy","--locked","-p","vtop-"+c,"--","-D","warnings"]))
src={f:open(f).read() for _,f,_,_,_ in CASES}
assert src[R].count(LINE)==1 and all(src[E].count(x)==1 for x in (SAY,KEEP,PROBLEM))
for n,f,a,b,_ in CASES: assert a in src[f],n
if "--check" in sys.argv: sys.exit()
for t in (T,M,L):
    r=subprocess.run(t,capture_output=True,text=True); print(r.stdout[-400:])
    if r.returncode or "1 passed" not in r.stdout: sys.exit("the unchanged code fails\n"+r.stderr[-3000:])
bad=[]
for n,f,a,b,cmd in CASES:
    open(f,"w").write(src[f].replace(a,b,1)); r=subprocess.run(cmd,capture_output=True,text=True); open(f,"w").write(src[f])
    out=r.stdout+r.stderr; print("="*20,n)
    if cmd[1]=='test': t=[l for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]
    else: t=[l for l in out.splitlines() if l.startswith("error: use of `")]
    print("\n".join(t)); sys.stdout.flush()
    if not t: print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
