"""Each part taken out alone: the tests named for it have to fail."""
import subprocess, sys
BL="crates/vtop-cli/src/batch_list.rs"; EN="crates/vtop-cli/src/engine.rs"; MP="crates/vtop-upload/src/multipart.rs"
BASE=["cargo","test","--locked","--no-fail-fast"]
CLI=BASE+["-p","vtop-cli","--no-default-features","--test","ledger_read_commands"]
REC=BASE+["-p","vtop-cli","--no-default-features","--test","integration_state_recovery","--","recovery_keeps_why"]
LIB=BASE+["-p","vtop-cli","--no-default-features","--lib","--","the_line_of_a_failed_batch","batch_list::"]
A="a_failed_batch_is_found_by_state_source_and_time"; W="status_and_list_batches_print_what_the_whole_list_gives"; K="recovery_keeps_why_a_batch_failed"
FIX=(EN,"reason_to_replay(&rec))",'"recovered: replay required")')
CASES=[
 ("recovery writes over the error",[FIX],REC,[K]),
 ("and in the commands",[FIX],CLI,[A]),
 ("recovery keeps the text of a copy",[(EN,"Some(why) if !retired_half_way(rec) => why,","Some(why) => why,")],REC,[K]),
 ("no key id is replaced",[(BL,"vtop_observe::otel::redact_key_ids(&redact_urls(error))","redact_urls(error)")],LIB,["an_error_is_shown_without_its_secrets"]),
 ("the same in the output",[(BL,"vtop_observe::otel::redact_key_ids(&redact_urls(error))","redact_urls(error)")],CLI,[A,W]),
 ("the error is printed as stored",[(BL,"let error = b.error_message.as_deref().map(redact_error);","let error = b.error_message.as_deref().map(str::to_owned);")],CLI,[A,W]),
 ("the JSON error is printed as stored",[(BL,'"error_message": b.error_message.as_deref().map(redact_error)','"error_message": b.error_message')],CLI,[A,W]),
 ("the range is the last read's",[(BL,"match ProgressMarker::spanning(&b.progress_start, &b.progress_end) {","match b.progress_end.clone() {")],CLI,[A]),
 ("a cut list says nothing",[(BL,"let more = ids.len() > most;","let more = false;")],CLI,[A]),
 ("failed alone says nothing",[(BL,"(filter.states == [BatchState::Failed]).then_some(","(filter.states == [BatchState::Verified]).then_some(")],CLI,[A]),
 ("the line names no range",[(EN,"                    range = %window.range_token(),\n                    error = %crate::batch_list::redact_error(&m),","                    error = %crate::batch_list::redact_error(&m),")],LIB,["the_line_of_a_failed_batch_names_its_source_and_range"]),
]
for name,edits,_,_ in CASES:
    for p,a,b in edits: assert open(p).read().count(a)==1,(name,open(p).read().count(a))
if "--check" in sys.argv: sys.exit()
bad=[]
for cmd in (CLI,REC,LIB):
    r=subprocess.run(cmd,capture_output=True,text=True); print(r.stdout[-400:])
    if r.returncode: sys.exit("the unchanged code fails: nothing below would mean anything\n"+r.stdout[-6000:]+r.stderr[-3000:])
for name,edits,cmd,want in CASES:
    kept={p:open(p).read() for p,_,_ in edits}
    for p,a,b in edits:
        t=open(p).read(); open(p,"w").write(t.replace(a,b))
    r=subprocess.run(cmd,capture_output=True,text=True); out=r.stdout+r.stderr
    for p,s in kept.items(): open(p,"w").write(s)
    print("="*20,name)
    if "test result:" not in out: print(out[-3000:]); bad.append(name); continue
    failed=[l for l in out.splitlines() if l.startswith("test ") and l.endswith("FAILED")]
    print("\n".join(failed))
    for t in want:
        if not any(t in l for l in failed): bad.append((name,t))
    sys.stdout.flush()
print("not shown:",bad); sys.exit(bool(bad))
