
// ---- What follows from the wrong term, on the code before the fix. ----

/// Votes for everybody, and keeps what comes before the entries it is sent.
#[derive(Clone, Default)]
struct Voters {
    before: Arc<std::sync::Mutex<Vec<Option<LogId<NodeId>>>>>,
}

impl RaftNetworkFactory<MetaRaftTypeConfig> for Voters {
    type Network = Self;
    async fn new_client(&mut self, _target: NodeId, _node: &EmptyNode) -> Self {
        self.clone()
    }
}

impl RaftNetwork<MetaRaftTypeConfig> for Voters {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendEntriesResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        if !rpc.entries.is_empty() {
            self.before.lock().unwrap().push(rpc.prev_log_id);
        }
        Err(nobody())
    }
    async fn install_snapshot(
        &mut self,
        _rpc: InstallSnapshotRequest<MetaRaftTypeConfig>,
        _option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<NodeId>,
        RPCError<NodeId, EmptyNode, RaftError<NodeId, InstallSnapshotError>>,
    > {
        Err(nobody())
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<NodeId>,
        _option: RPCOption,
    ) -> Result<VoteResponse<NodeId>, RPCError<NodeId, EmptyNode, RaftError<NodeId>>> {
        Ok(VoteResponse {
            vote: rpc.vote,
            vote_granted: true,
            last_log_id: None,
        })
    }
}

/// The node as it is at its second restart.
fn second_restart(sim: &SimStorage, leader: &Leader) -> MetaRaftStore {
    sim.restore(&stopped_at_the_snapshot(&Before::New.disk(), leader));
    let env = sim.env(SEED);
    drop(open(&env, "the first restart"));
    let mut storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
    let entries: Vec<_> = (COVERED + 1..=COVERED_NEXT).map(stored).collect();
    // The vote that came with them.
    storage.save_hard_state(vote_of(LATER_TERM, 2, true)).unwrap();
    storage.append(&entries).unwrap();
    storage.apply_through(COVERED_NEXT).unwrap();
    drop(storage);
    open(&env, "the second restart")
}

async fn raft_of(store: &MetaRaftStore, network: Voters) -> Result<Raft<MetaRaftTypeConfig>, String> {
    let config = Config {
        enable_tick: false,
        enable_heartbeat: false,
        enable_elect: false,
        snapshot_policy: SnapshotPolicy::Never,
        ..Config::default()
    };
    Raft::new(
        NODE,
        Arc::new(config.validate().unwrap()),
        network,
        MetaRaftLogStore::new(store.clone()),
        MetaRaftStateMachine::new(store.clone()),
    )
    .await
    .map_err(|error| error.to_string())
}

/// A debug build stops at the start; a release build sends the wrong term.
#[tokio::test]
async fn follows_what_the_node_does_at_its_second_restart() {
    let leader = Leader::new();
    let sim = SimStorage::new();
    let store = second_restart(&sim, &leader);
    let network = Voters::default();
    let raft = raft_of(&store, network.clone()).await;
    let elected = match &raft {
        Ok(raft) => raft.trigger().elect().await.is_ok(),
        Err(error) => {
            println!("FOLLOWS the start fails: {error}");
            false
        }
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = network.before.lock().unwrap().clone();
    if let Ok(raft) = &raft {
        println!("FOLLOWS {:?}", raft.metrics().borrow());
    }
    println!("FOLLOWS elected: {elected}, sent before the first entry: {before:?}");
    if cfg!(debug_assertions) {
        assert!(before.is_empty(), "a debug build goes on");
    } else {
        let wrong = LogId::new(CommittedLeaderId::new(LATER_TERM, 0), COVERED - 1);
        assert!(before.contains(&Some(wrong)), "{before:?}");
    }
}

/// A follower that holds the entry, and does not know that it is committed.
#[tokio::test]
async fn follows_what_another_follower_does_with_it() {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(FOLLOWER));
    let env = sim.env(SEED);
    let mut storage = MetaStorage::open_with(&env, FOLLOWER, CLUSTER, config()).unwrap();
    storage.ensure_raft_applied_frontier().unwrap();
    let entries: Vec<_> = (1..=COVERED).map(stored).collect();
    storage.append(&entries).unwrap();
    storage.apply_through(3).unwrap();
    drop(storage);
    let store = open(&env, "another follower");
    let raft = start(&store, "another follower").await;
    let door = RaftPeerHandler::new(NODE, raft.clone(), &store);
    let answer = door
        .handle_append(PeerAppendRequest {
            vote: vote_of(LATER_TERM + 1, 2, true),
            prev_log_id: Some(WireLogId {
                term: LATER_TERM,
                index: COVERED,
            }),
            entries: vec![stored(COVERED + 1)],
            leader_commit: None,
        })
        .await
        .unwrap();
    let last = store.with_storage(|storage| storage.log().last_index());
    println!("FOLLOWS it answers {answer:?} and its log ends at {last:?}, before at {COVERED}");
    assert_eq!(last, Some(COVERED - 1));
}
