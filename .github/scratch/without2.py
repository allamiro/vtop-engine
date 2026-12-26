import subprocess, sys
G="crates/vtop-kafka/src/gateway.rs"; R="crates/vtop-kafka/src/remote.rs"; N="crates/vtop-kafka/src/native.rs"
ONCE="a_lost_answer_of_the_external_cluster_leaves_an_idempotent_batch_there_once"; COMMIT="a_commit_that_is_repeated_while_a_disk_hangs_holds_one_read"; SAID="a_commit_that_fails_is_logged_with_the_code_it_failed_with"; NUMBER="a_refusal_of_the_external_cluster_without_a_name_here_is_logged_with_its_number"
HANG="a_disk_that_does_not_answer_holds_one_read_for_a_connection"; WAITS="a_read_that_fails_waits_as_long_as_the_client_allows"
LONG="a_long_poll_up_to_the_ceiling_ends_empty_and_not_as_an_error"; META="metadata_names_the_leader_while_a_read_of_its_log_hangs"; AWAY="a_cluster_that_is_away_is_asked_again_by_the_client"; EMPTY="a_commit_without_a_bridge_looks_for_the_coordinator"; OTHER="a_read_that_hangs_does_not_hold_the_other_topics_of_its_connection"; ROUND="a_group_completes_its_round_when_the_topics_cannot_be_listed"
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
 ("Metadata reads the log",r("if let Some(served) = resolved.backend.serves(&resolved.backend_topic) {","if let Some(served) = resolved.backend.serves(&resolved.backend_topic).filter(|_| false) {"),META),
 ("Metadata says what the read says",r("            Err(_) => Err(ErrorCode::LeaderNotAvailable),\n","            Err(error) => Err(error),\n"),META),
 ("the same for a cluster that is away",r("            Err(_) => Err(ErrorCode::LeaderNotAvailable),\n","            Err(error) => Err(error),\n"),AWAY),
 ("the code of a Produce",r("                produce_again(code),\n","                code,\n"),AWAY),
 ("a commit beside the read that hangs",r("self.read_in_turn(deadline, reads, &topic.name, move || {","self.read_in_turn(deadline, &Reads::default(), &topic.name, move || {"),COMMIT),
 ("a commit waits for its turn without an end",r("        let Ok(Ok(turn)) = tokio::time::timeout_at(deadline, turn).await else {\n            return Err(ErrorCode::RequestTimedOut);\n        };\n        self.read(deadline, turn, call).await","        let Ok(turn) = turn.await else {\n            return Err(ErrorCode::RequestTimedOut);\n        };\n        self.read(deadline, turn, call).await"),COMMIT),
 ("the log names the code of a commit",r("        if told != error {\n","        if false {\n"),SAID),
 ("the log names a code of the other cluster",r("        if code.as_i16() != raw {\n","        if false {\n"),NUMBER,R),
 ("the node does not say it from memory",r("        Some(self.known(topic))\n","        let _ = topic;\n        None\n"),"a_leader_whose_log_is_closed_says_that_it_serves_its_topic",N),
 ("the repeat is a new producer there",lambda s: r("        Ok(*book.remote_ids.entry(key).or_insert(minted))","        book.remote_ids.insert(key, minted);\n        Ok(minted)")(r("            if let Some(id) = book.remote_ids.get(&key) {","            if let Some(id) = book.remote_ids.get(&key).filter(|_| false) {")(s)),ONCE,R),
 ("a commit that could not be judged",r("        | ErrorCode::KafkaStorageError\n        | ErrorCode::CorruptMessage => ErrorCode::RequestTimedOut,","        | ErrorCode::CorruptMessage => ErrorCode::RequestTimedOut,"),EMPTY),
 ("a commit without a bridge",r("        ErrorCode::NotLeaderOrFollower => ErrorCode::NotCoordinator,\n",""),EMPTY),
 ("a commit to a cluster that is away",r("        ErrorCode::BrokerNotAvailable\n        | ErrorCode::LeaderNotAvailable\n        | ErrorCode::KafkaStorageError\n        | ErrorCode::CorruptMessage","        ErrorCode::LeaderNotAvailable\n        | ErrorCode::KafkaStorageError\n        | ErrorCode::CorruptMessage"),AWAY),
 ("SyncGroup takes anything",r("if !self.known_partition(partition) || absent {","if absent {"),ROUND),
]
CASES=[c if len(c)==4 else c+(G,) for c in CASES]
SRC={p:open(p).read() for p in (G,R,N)}
for n,change,_,p in CASES:
    try: assert change(SRC[p])!=SRC[p]
    except AssertionError as e: sys.exit(f"{n}: {e}")
if "--check" in sys.argv: print(len(CASES),"apply"); sys.exit()
bad=[]
for n,change,test,p in CASES:
    open(p,"w").write(change(SRC[p]))
    out=subprocess.run(["cargo","test","-p","vtop-kafka","--lib","--locked","--",test],capture_output=True,text=True)
    text=out.stdout+out.stderr
    shown=out.returncode!=0 and f"{test} ... FAILED" in text
    print(("shown " if shown else "NOT SHOWN ")+n,flush=True)
    if not shown: bad.append(n); print(text[-1500:])
    open(p,"w").write(SRC[p])
sys.exit(bool(bad))
