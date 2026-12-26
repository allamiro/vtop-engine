"""Each part taken out alone: a test has to fail."""
import subprocess, sys
C="crates/vtop-cli/src/commands.rs"; E="crates/vtop-cli/src/engine.rs"; K="crates/vtop-adapters/src/kafka_source.rs"
def test(*args): return [["cargo","test","--locked","--no-fail-fast","-p","vtop-cli",*args]]
UNIT=lambda name: test("--lib","--",name)
OTHER=test("--test","process_once_messages","--","another_engine_name")
TOPIC=test("--test","process_once_kafka_waits","--","a_topic_the_brokers")
FAILED=test("--test","process_once_kafka_waits","--","only_a_failed_range")
SKIPPED=[["cargo","build","-q","--locked","-p","vtop-cli","--features","failpoints,postgres"],["bash","scripts/kafka-recreated-topic.sh","target/debug/vtopctl","skipped"]]
CASES=[
 ("the note on another engine name",E,"        if !self.held_by_others.is_empty() {","        if false {",OTHER),
 ("only of this source type",E,"others.filter(|held| held.source_type == source_type.as_str())","others.filter(|_| true)",OTHER),
 ("the note on a newer release",E,"        if self.newer_release > 0 {","        if false {",UNIT("a_range_held_for_a_newer_manifest")),
 ("the note on a decision not taken",E,"        if self.undecided > 0 {","        if false {",UNIT("holds_back_the_range_above_it")),
 ("the note on topics not listed",C,"            if !not_listed.is_empty() {","            if false {",TOPIC),
 ("beside the line and not in its place",C,"                beside.push(crate::engine::topics_not_listed_note(&not_listed));","                notes.push(crate::engine::topics_not_listed_note(&not_listed));",TOPIC),
 ("the note on recreated topics",C,"            if source_type == SourceType::Kafka && !recreated.is_empty() {","            if false && !recreated.is_empty() {",SKIPPED),
 ("do not delete a recreated topic",E,"Do not delete the topics: they can still hold these records, \\\n         and no run","No run",UNIT("the_note_on_recreated_topics")),
 ("a topic with only a failed range",K,"        self.topics.in_the_ledger(handed_back.into_iter());\n","        let _ = handed_back;\n",FAILED),
]
src={f:open(f).read() for f in (C,E,K)}
for n,f,a,b,_ in CASES: assert src[f].count(a)==1,(n,src[f].count(a))
if "--check" in sys.argv: sys.exit()
bad=[]
for n,f,a,b,cmds in CASES:
    open(f,"w").write(src[f].replace(a,b))
    for cmd in cmds: r=subprocess.run(cmd,capture_output=True,text=True)
    open(f,"w").write(src[f]); out=r.stdout+r.stderr; print("="*20,n)
    t=[l for l in out.splitlines() if (l.startswith("test ") and l.endswith("FAILED")) or "FAILED: " in l or "panicked at" in l]
    i=out.find("panicked at"); print("\n".join(t)); print(out[i:i+400] if i>=0 else ""); sys.stdout.flush()
    if r.returncode==0 or not t: print(out[-3000:]); bad.append(n)
print("not shown:",bad); sys.exit(bool(bad))
