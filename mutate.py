import subprocess,sys,re
E='crates/vtop-cli/src/engine.rs'; S='crates/vtop-adapters/src/syslog_spool_source.rs'; F='crates/vtop-adapters/src/file_source.rs'
M=[
('a kept range does not keep its file from being read',E,'.filter(|start| adapter.rewind_blocks(start))','.filter(|start| adapter.rewind_blocks(start) && start.source_type() == SourceType::Kafka)'),
('a window sealed above a kept range is not held',E,'let superseded = kept.is_some();','let superseded = false && kept.is_some();'),
('a window above a range given up stays covered by it',E,'entry.uncovered |= entry.superseded && same_content(&entry.window.start, marker);','entry.uncovered |= entry.superseded && same_content(&entry.window.start, marker) && entry.unit.is_empty();'),
('a stopping engine asks too',E,'        if !self.shutting_down {\n            // The first pass','        if true || !self.shutting_down {\n            // The first pass'),
('a spool\'s higher hand-back passes a lower one over',S,'(*start_byte).min(pending)','(*start_byte).min(pending.max(*start_byte))'),
('a kept range neither keeps its file from being read nor holds what is sealed above it',E,[('.filter(|start| adapter.rewind_blocks(start))','.filter(|start| adapter.rewind_blocks(start) && start.source_type() == SourceType::Kafka)'),('let superseded = kept.is_some();','let superseded = false && kept.is_some();')],None),
('a file\'s higher hand-back passes a lower one over',F,'(*start_byte).min(pending)','(*start_byte).min(pending.max(*start_byte))'),
('the file source\'s position stays above a refused range',F,'.filter(|_| elsewhere)','.filter(|_| elsewhere && path.is_empty())'),
('the spool\'s position stays above a refused range',S,'        if start < self.read_byte && seen','        if start < self.read_byte && start == u64::MAX && seen'),
('a range given up in the run does not fail process-once',E,'                        left.given_up.get_or_insert(e);','                        drop((left, e));'),
('a range that went with its topic does not fail process-once',E,'                left.given_up.get_or_insert_with(|| {\n                    VtopError::RangeGone(format!(\n                        "a failed range of {} is not archived: its topic','                let mut none = None;\n                let _ = left;\n                none.get_or_insert_with(|| {\n                    VtopError::RangeGone(format!(\n                        "a failed range of {} is not archived: its topic'),
('a refused re-read does not fail process-once',E,'                    left.given_up.get_or_insert_with(|| {','                    let mut none = None;\n                    let _ = left;\n                    none.get_or_insert_with(|| {'),
]
bad=0
for name,path,a,b in M:
    src=new=open(path).read()
    for x,y in (a if b is None else [(a,b)]):
        assert src.count(x)==1,(name,src.count(x)); new=new.replace(x,y)
    open(path,'w').write(new)
    print('\n#### WITHOUT:',name,flush=True)
    out=subprocess.run('cargo test -p vtop-cli --no-default-features --features postgres --locked --no-fail-fast --lib --test stable_object_keys -- kept_range a_range_rewritten went_with_its_topic 2>&1; cargo test -p vtop-adapters --locked --lib -- a_hand_back_does_not_pass 2>&1',shell=True,capture_output=True,text=True).stdout
    open(path,'w').write(src)
    if 'could not compile' in out: print(out[-3000:]); bad=1; continue
    failed=sorted(set(re.findall(r'^test (\S+) \.\.\. FAILED',out,re.M)))
    for f in failed: print('  FAILS',f.split('::')[-1])
    for l in re.findall(r'panicked at .*\n.*\n(?:  left.*\n)?',out): print('     ',l.replace('\n',' | ')[:400])
    if not failed: print('  NO TEST FAILS'); bad=1
sys.exit(bad)
