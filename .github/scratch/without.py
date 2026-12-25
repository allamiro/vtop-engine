"""Each part taken out alone: a test has to fail."""
import subprocess, sys
EN="crates/vtop-cli/src/engine.rs"
T=["each_batch_whose_check_got_no_answer","batches_without_a_row_are_named","a_failure_the_ledger_did_not_take","the_line_of_a_failed_batch_names"]
CMD=["cargo","test","--locked","--no-fail-fast","-p","vtop-cli","--no-default-features","--lib","--",*T]
CASES=[
 ("not counted","                    mx.batch_errors_total.with_label_values(&l).inc();\n",""),
 ("no commit counter at 0","                    // At 0 until the stream commits, as for a `FAILED` batch.\n                    let _ = mx.commits_total.with_label_values(&l);\n",""),
 ("counted as failed","mx.batch_errors_total.with_label_values(&l).inc();","mx.failed_total.with_label_values(&l).inc();"),
]
src=open(EN).read()
for n,a,b in CASES: assert src.count(a)==1,(n,src.count(a))
if "--check" in sys.argv: sys.exit()
r=subprocess.run(CMD,capture_output=True,text=True); print(r.stdout[-900:])
if r.returncode or "4 passed" not in r.stdout: sys.exit("the unchanged code fails\n"+r.stderr[-2000:])
bad=[]
for n,a,b in CASES:
    open(EN,"w").write(src.replace(a,b)); r=subprocess.run(CMD,capture_output=True,text=True); open(EN,"w").write(src)
    print("="*20,n); f=[l for l in r.stdout.splitlines() if l.startswith("test ") and l.endswith("FAILED")]; print("\n".join(f)); sys.stdout.flush()
    if not f: print((r.stdout+r.stderr)[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
