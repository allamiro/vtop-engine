"""Each part taken out alone: a test has to fail."""
import subprocess, sys
C="crates/vtop-cli/src/commands.rs"; L="crates/vtop-observe/src/logging.rs"
CLI=["cargo","test","--locked","--no-fail-fast","-p","vtop-cli","--no-default-features","--test","output_not_written","--test","otel_messages","--","an_error_exits","a_summary_that","notes_that_cannot","a_run_with_no_notes","spans_are_sent"]
OBS=["cargo","test","--locked","-p","vtop-observe","--lib","--","a_log_line_that_cannot_be_written_is_dropped"]
TOLD="let told = std::io::stderr().lock().write_all(stderr.as_bytes());"
CASES=[
 ("the error with eprintln",C,'vtop_meta::stderr_line!("error: {error}");\n            1','eprintln!("error: {error}");\n            1',CLI),
 ("the summary with print",C,"    let printed = out.text(stdout).and_then(|()| out.flush());",'    let printed = out.flush();\n    print!("{stdout}");',CLI),
 ("the notes with eprint",C,TOLD,'eprint!("{stderr}");\n    let told = std::io::stderr().lock().write_all(b"");',CLI),
 ("the notes dropped",C,"    printed.and(told)","    let _ = told;\n    printed",CLI),
 ("a line for no notes too",C,TOLD,"let told = std::io::stderr().lock().write_all(format!(\"{stderr}\\n\").as_bytes());",CLI),
 ("internal errors on",L,".log_internal_errors(false)",".log_internal_errors(true)",OBS),
]
src={f:open(f).read() for f in (C,L)}
for n,f,a,b,_ in CASES: assert src[f].count(a)==1,(n,src[f].count(a))
if "--check" in sys.argv: sys.exit()
bad=[]
for n,f,a,b,cmd in CASES:
    open(f,"w").write(src[f].replace(a,b)); r=subprocess.run(cmd,capture_output=True,text=True); open(f,"w").write(src[f])
    out=r.stdout+r.stderr; print("="*20,n)
    t=[l for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]; print("\n".join(t)); sys.stdout.flush()
    if not t: print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
