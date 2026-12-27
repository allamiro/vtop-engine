"""Take one part out, run the tests, put it back. A part whose test still passes is red here."""
import subprocess,sys,re
E='crates/vtop-cli/src/engine.rs'; Q='crates/vtop-state/src/sqlite_store.rs'
PARTS=[
 ('the whole rule: no spool is known as begun again', E, 'self.begun_again.insert(path.clone(), row);', 'let _ = &row;', ['rewritten_spool_failed','rewritten_spool_under_way','rewritten_spool_verified_and_cannot_be_opened']),
 ('a batch of the content before moves the position', E, 'begun.is_some_and(|begun| rec.created_at < begun.created_at)', 'begun.is_some_and(|begun| rec.created_at < begun.created_at && rec.created_at.is_empty())', ['rewritten_spool_twice_and_failed']),
 ('a closed beginning is not held', E, 'if begun.state == BatchState::Superseded {', 'if begun.state == BatchState::Superseded && begun.created_at.is_empty() {', ['rewritten_spool_closed_below_a_verified_batch']),
 ('closed rows are not asked for', Q, "AND json_extract(b.progress_start_json, '$.start_byte') = 0", "AND b.state <> 'superseded' AND json_extract(b.progress_start_json, '$.start_byte') = 0", ['rewritten_spool_failed_and_closed']),
 ('too wide: a batch from before the last commit counts too', Q, [('AND b.created_at > (SELECT','AND \'~\' > (SELECT'),('AND b.rowid > (SELECT','AND 9223372036854775807 > (SELECT')], None, ['a_spool_whose_first_batch_fails_again_was_not_written_over']),
]
if '--main' in sys.argv:
    PARTS.append(('a row that is read below what is committed counts too', Q, "AND json_extract(b.progress_end_json, '$.resume') IS NULL", '', ['a_spool_whose_first_batch_fails_again_was_not_written_over']))
    PARTS.append(('a failed range is judged by what the spool held before', 'crates/vtop-cli/src/engine/owed.rs', 'if self.begun_again.contains_key(window.source()) {', 'if self.begun_again.contains_key("") {', ['rewritten_spool_failed_and_an_old_batch_waits']))
bad=0
for name,f,a,b,want in PARTS:
    s=open(f).read(); t=s
    for x,y in (a if isinstance(a,list) else [(a,b)]):
        assert t.count(x)==1,(name,t.count(x)); t=t.replace(x,y)
    open(f,'w').write(t)
    try:
        o=subprocess.run('cargo test -p vtop-cli --no-default-features --lib --locked --no-fail-fast -- old_seed',shell=True,capture_output=True,text=True)
    finally: open(f,'w').write(s)
    t=o.stdout+o.stderr
    red=sorted(set(re.findall(r'old_seed::(\S+) \.\.\. FAILED',t)))
    lost=[l[:400] for l in t.splitlines() if 'missing: ' in l or 'lost: ' in l]
    lost+=re.findall(r'(?m)^the first batch fails, above committed.{0,200}',t)
    ok='test result' in t and all(w in red for w in want); bad+=not ok
    print(('SHOWN' if ok else 'NOT SHOWN'),'|',name,'| red:',', '.join(red) or 'none','| wanted:',', '.join(want)); print('\n'.join('    '+l for l in lost[:4]))
    if 'test result' not in t: print(t[-3000:])
    sys.stdout.flush()
sys.exit(bad>0)
