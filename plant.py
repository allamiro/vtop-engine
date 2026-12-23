"""Plant one fault at a time in the Kafka rewind fix; every one must make a test fail."""
import subprocess, sys
P='crates/vtop-adapters/src/kafka_source.rs'
src=open(P).read()
CLAMP='let resume_at = clamp_rewind(from, rewind_frontier(known, first));'
WAIT='.filter(|_| cur.rewound && cur.last_read_offset.is_none());'
FROM='let from = waiting.map_or(*start_offset, |at| at.min(*start_offset));'
F=[
 ('the old logic: a landing is a commit, nothing waits', [(FROM,'let _ = waiting; let from = *start_offset;'),(CLAMP,'let resume_at = clamp_rewind(from, match (known, cur.committed_offset) { (Some(k), Some(m)) => Some(k.max(m)), (Some(k), None) => Some(k), (None, Some(m)) => Some(m), (None, None) => first });')]),
 ('landing counts when the ledger knows the partition', [(CLAMP,'let resume_at = clamp_rewind(from, known.map(|k| cur.committed_offset.map_or(k, |m| k.max(m))).or(first));')]),
 ('landing counts when it does not', [(CLAMP,'let resume_at = clamp_rewind(from, known.or(cur.committed_offset).or(first));')]),
 ('nothing waits', [(FROM,'let _ = waiting; let from = *start_offset;')]),
 ('rewound is never set', [('cur.rewound = true;','')]),
 ('rewound is not looked at', [(WAIT,'.filter(|_| cur.last_read_offset.is_none());')]),
 ('a range read since still waits', [(WAIT,'.filter(|_| cur.rewound);')]),
 ('the waiting range wins over a lower one', [(FROM,'let from = waiting.unwrap_or(*start_offset);')]),
 ('the first answer is not remembered', [('self.group_at_first_rewind.insert(key, answer);','let _ = (key, answer);')]),
 ('the broker is asked again', [('                    && !self.group_at_first_rewind.contains_key(key)\n','')]),
 ('a pinned partition is asked about', [('.is_some_and(|cur| cur.committed_offset.is_some())\n        });\n        let broker','.is_some_and(|_| false)\n        });\n        let broker')]),
 ('the first answer wins over the ledger', [('    known.or(group_at_first)\n','    group_at_first.or(known)\n')]),
 ('the first answer is ignored', [('    known.or(group_at_first)\n','    { let _ = group_at_first; known }\n')]),
 ('every clamp is called archived', [('if known.is_some() {\n                        tracing::info!','if true {\n                        tracing::info!')]),
 ('a waiting range is called archived', [('if resume_at > *start_offset {','if resume_at != *start_offset {')]),
]
survived=[]; bad=[]
for name,edits in F:
    s=src
    for a,b in edits:
        if s.count(a)!=1: bad.append((name,s.count(a),a)); break
        s=s.replace(a,b)
    else:
        open(P,'w').write(s)
        b=subprocess.run('cargo test -p vtop-adapters --lib --features kafka --locked --no-run'.split(),capture_output=True,text=True)
        if b.returncode: bad.append((name,'does not compile',b.stderr[-1500:])); continue
        r=subprocess.run('cargo test -p vtop-adapters --lib --features kafka --locked -- kafka_source'.split(),capture_output=True,text=True)
        failed=sorted({l.split()[1].split('::')[-1] for l in r.stdout.splitlines() if l.startswith('test ') and l.endswith('FAILED')})
        print(f'PLANTED | {name} | {"CAUGHT by "+", ".join(failed) if r.returncode else "SURVIVED"}',flush=True)
        if not r.returncode: survived.append(name)
open(P,'w').write(src)
print('PLANTED-RESULT |',len(F),'planted, survived:',survived,'broken:',bad)
sys.exit(bool(survived or bad))
