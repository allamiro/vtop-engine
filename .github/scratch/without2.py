import subprocess, sys
G="crates/vtop-kafka/src/gateway.rs"
HANG="a_disk_that_does_not_answer_holds_one_read_for_a_connection"; WAITS="a_read_that_fails_waits_as_long_as_the_client_allows"
LONG="a_long_poll_up_to_the_ceiling_ends_empty_and_not_as_an_error"; OTHER="a_read_that_hangs_does_not_hold_the_other_topics_of_its_connection"; ROUND="a_group_completes_its_round_when_the_topics_cannot_be_listed"
def r(a,b,n=1):
    def f(s):
        assert s.count(a)==n,f"{s.count(a)} times: {a[:70]}"
        return s.replace(a,b)
    return f
CASES=[
 ("the code of a read that hangs",r("        ErrorCode::RequestTimedOut\n        | ErrorCode::BrokerNotAvailable\n","        ErrorCode::BrokerNotAvailable\n"),HANG),
 ("one read for a connection",r("        let running = self.jobs.blocking(move || {\n            let _turn = turn;\n","        drop(turn);\n        let running = self.jobs.blocking(move || {\n"),HANG),
 ("the count",r("                    self.not_read(topic);\n","                    let _ = topic;\n"),HANG),
 ("a broker behind the bridge",r("        | ErrorCode::BrokerNotAvailable\n        | ErrorCode::LeaderNotAvailable => ErrorCode::KafkaStorageError","        | ErrorCode::BrokerNotAvailable => ErrorCode::KafkaStorageError"),WAITS),
 ("one read for all topics",r("        .entry(topic.to_owned())\n","        .entry(String::new())\n"),OTHER),
 ("a Fetch waits for the read that hangs",r("        let Ok(turn) = turn_of(reads, topic).try_acquire_owned() else {","        let Ok(Ok(turn)) =\n            tokio::time::timeout_at(ceiling, turn_of(reads, topic).acquire_owned()).await\n        else {"),OTHER),
 ("no pace",r("                    failed = true;\n","                    failed = true;\n                    any_error = true;\n"),WAITS),
 ("a failed read is not waited for",r("total >= min_bytes && (total > 0 || !failed)","total >= min_bytes || failed"),WAITS),
 ("tried every poll",r("const FAILED_READ_POLLS: u32 = 10;","const FAILED_READ_POLLS: u32 = 1;"),WAITS),
 ("the wait up to the ceiling",r("self.config.max_fetch_wait * 4 / 5","self.config.max_fetch_wait"),LONG),
 ("SyncGroup needs the list",r("self.served_topics(deadline).await.ok();","Some(self.served_topics(deadline).await.map_err(|error| (error, String::new(), String::new()))?);"),ROUND),
 ("SyncGroup takes anything",r("if !self.known_partition(partition) || absent {","if absent {"),ROUND),
]
src=open(G).read()
for n,change,_ in CASES:
    try: assert change(src)!=src
    except AssertionError as e: sys.exit(f"{n}: {e}")
if "--check" in sys.argv: print(len(CASES),"apply"); sys.exit()
bad=[]
for n,change,test in CASES:
    open(G,"w").write(change(src))
    out=subprocess.run(["cargo","test","-p","vtop-kafka","--lib","--locked","--",test],capture_output=True,text=True)
    text=out.stdout+out.stderr
    shown=out.returncode!=0 and f"{test} ... FAILED" in text
    print(("shown " if shown else "NOT SHOWN ")+n,flush=True)
    if not shown: bad.append(n); print(text[-1500:])
open(G,"w").write(src)
sys.exit(bool(bad))
