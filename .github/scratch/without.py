"""Each fix taken out alone: its test has to fail."""
import subprocess, sys
EN="crates/vtop-cli/src/engine.rs"; CO="crates/vtop-cli/src/config_corpus.rs"
CMD=["cargo","test","--locked","--no-fail-fast","-p","vtop-cli","--no-default-features","--lib","--","the_sqlite_scheme_is_cut_off","a_placeholder_is_replaced","state_store_lock_path","every_yaml_snippet"]
CASES=[
 ("the scheme",EN,"s.get(..p.len())\n            .is_some_and(|start| start.eq_ignore_ascii_case(p))","s.len() >= p.len() && s[..p.len()].eq_ignore_ascii_case(p)"),
 ("the placeholder",CO,".trim_end_matches(|c: char| c.is_ascii_hexdigit())\n                .len();",".rfind(|c: char| !c.is_ascii_hexdigit())\n                .map_or(0, |i| i + 1);"),
]
for n,p,a,b in CASES: assert open(p).read().count(a)==1,n
if "--check" in sys.argv: sys.exit()
r=subprocess.run(CMD,capture_output=True,text=True); print(r.stdout[-900:])
if r.returncode or "4 passed" not in r.stdout: sys.exit("the unchanged code fails\n"+r.stderr[-2000:])
bad=[]
for n,p,a,b in CASES:
    src=open(p).read(); open(p,"w").write(src.replace(a,b)); r=subprocess.run(CMD,capture_output=True,text=True); open(p,"w").write(src)
    print("="*20,n); f=[l for l in r.stdout.splitlines() if l.startswith("test ") and l.endswith("FAILED")]; print("\n".join(f)); sys.stdout.flush()
    if not f: print((r.stdout+r.stderr)[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
