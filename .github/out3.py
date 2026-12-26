import sys
D='crates/vtop-node/src/data_node.rs'; B='crates/vtop-broker/src/lib.rs'
T={
'drain':(D,'    let limit = limit.min(time_to_drain(since, agent_drain));\n',''),
'step':(D,'tokio::time::timeout(grace.min(LONGEST_STEP), work)','tokio::time::timeout(grace, work)'),
'order':(D,'    let committed = last_commit(limit, calls_end, move || last.quiesce()).await;\n    broker.stop_acknowledging();\n    hand_back.await;\n','    broker.stop_acknowledging();\n    hand_back.await;\n    let committed = last_commit(limit, calls_end, move || last.quiesce()).await;\n'),
'sessions':(D,'tokio::time::timeout(SESSIONS_LIMIT, why_it_ends)','tokio::time::timeout(SESSIONS_LIMIT * 1000, why_it_ends)'),
'shared':(D,'    let commit = async {\n        calls_end.await;\n','    calls_end.await;\n    let commit = async {\n'),
'total':(D,'.saturating_sub(since.elapsed())','.saturating_sub(since.elapsed() * 0)'),
'since':(D,'self.since.get_or_insert_with(tokio::time::Instant::now);','self.since = Some(tokio::time::Instant::now());'),
'flag':(D,'    broker.stop_acknowledging();\n',''),
'limit':(D,'    match tokio::time::timeout(limit, commit).await {\n        Ok(committed) => {\n            Some(','    match tokio::time::timeout(limit * 1000, commit).await {\n        Ok(committed) => {\n            Some('),
'fsync':(B,'        if let Err((code, message)) = self.may_acknowledge() {\n','        if let Err((code, message)) = self.may_acknowledge().or(Ok::<(), (ErrorCode, &str)>(())) {\n'),
'quorum':(B,'        self.may_acknowledge()?;\n        // Every produce passes here','        // Every produce passes here'),
'zero':(D,'        let done = if grace.is_zero() {','        let done = if false {'),
}
p,a,b=T[sys.argv[1]]; s=open(p).read()
assert s.count(a)==1,(s.count(a),a); open(p,'w').write(s.replace(a,b))
