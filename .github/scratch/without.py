"""Each part taken out alone: a test has to fail."""
import subprocess, sys
EN="crates/vtop-cli/src/engine.rs"
T=["each_batch_whose_check_got_no_answer","batches_without_a_row_are_named","every_batch_that_has_a_row","a_failure_the_ledger_did_not_take","the_error_of_a_pass_is_logged"]
CMD=["cargo","test","--locked","--no-fail-fast","-p","vtop-cli","--no-default-features","--lib","--",*T]
G="            if let Some(Err(e)) = &queue[i].result {\n                // The pass returns"
L="if batch_id.is_some() || without_row <= MAX_WITHOUT_ROW_NAMED {"
R="let error = crate::batch_list::redact_error(&e.to_string());\n"
def raw(tail): return (R+tail, "let error = e.to_string();\n"+tail)
CASES=[
 ("no line",G,G.replace("if let Some(Err(e)) = &queue[i].result {","if let (Some(Err(e)), false) = (&queue[i].result, true) {")),
 ("the first batch alone",G,G.replace("if let Some(Err(e)) = &queue[i].result {","if let (Some(Err(e)), false) = (&queue[i].result, queue[i].superseded) {")),
 ("no batch id","let batch_id = recorded.as_ref().map(|row| row.batch_id.clone());","let batch_id = None;"),
 ("no range","                        range = %range,\n                        error = %error,\n                        \"batch ended in an error before it was VERIFIED\"\n                    );\n                } else","                        error = %error,\n                        \"batch ended in an error before it was VERIFIED\"\n                    );\n                } else"),
 ("no limit",L,"if batch_id.is_some() || without_row > 0 {"),
 ("the limit for every batch",L,"if i < MAX_WITHOUT_ROW_NAMED {"),
 ("no number of the others","if without_row > MAX_WITHOUT_ROW_NAMED {\n            tracing","if without_row > usize::MAX - 1 {\n            tracing"),
 ("the ledger's reason alone","\"{m}; the ledger did not take it as FAILED: {e}\"","\"the ledger did not take it as FAILED: {e}\""),
 ("a secret from the pass",*raw("                    tracing::error!(%error, source_type = %st, \"process cycle error\");")),
 ("a secret from the flush",*raw("                        tracing::error!(%error, source_type = %st, \"shutdown flush error\");")),
]
src=open(EN).read()
for n,a,b in CASES: assert src.count(a)==1,(n,src.count(a))
if "--check" in sys.argv: sys.exit()
r=subprocess.run(CMD,capture_output=True,text=True); print(r.stdout[-900:])
if r.returncode or "5 passed" not in r.stdout: sys.exit("the unchanged code fails: nothing below would mean anything\n"+r.stderr[-2000:])
bad=[]
for n,a,b in CASES:
    open(EN,"w").write(src.replace(a,b)); r=subprocess.run(CMD,capture_output=True,text=True); open(EN,"w").write(src)
    print("="*20,n); out=r.stdout+r.stderr
    f=[l for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]; print("\n".join(f)); sys.stdout.flush()
    if not f: print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
