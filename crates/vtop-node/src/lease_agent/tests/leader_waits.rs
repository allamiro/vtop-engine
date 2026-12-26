//! A leader's publisher waits for the lease view, and an append holds that
//! view's lock over its fsync. So does what the agent asks the replica of its
//! own node. On a disk that hangs the wait has no end the agent could set, so
//! it must cost nobody but the agent (#727).

use super::*;
use crate::wedged_range::{node_id, Metadata, RANGE, TOPIC};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use tokio::runtime::Runtime;

/// What an append on a disk that hangs does to the lease view.
struct HangingAppend {
    release: Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl HangingAppend {
    fn over(view: &vtop_broker::MetaFencingEpoch) -> Self {
        let (held, is_held) = channel();
        let (release, released) = channel::<()>();
        let view = view.clone();
        let thread = std::thread::spawn(move || {
            let _lock = view.hold_for_test();
            held.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(60));
        });
        is_held.recv().unwrap();
        Self { release, thread }
    }

    fn ends(self) {
        self.release.send(()).expect("it was not held for too long");
        self.thread.join().unwrap();
    }
}

/// A node with one CPU has one worker thread.
fn one_worker() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap()
}

type Call = fn(&BrokerLeasePublisher);

const CALLS: [(&str, Call); 3] = [
    ("promote", |publisher| {
        publisher.promote(FENCING_EPOCH, Some(0), &[])
    }),
    ("suspend", |publisher| publisher.suspend(FENCING_EPOCH)),
    ("demote", |publisher| publisher.demote(FENCING_EPOCH)),
];

/// The one worker thread runs `work`, which waits for the lock of `view` that an
/// append holds, and other tasks go on.
fn leaves_the_threads_to_other_work(
    runtime: &Runtime,
    view: &vtop_broker::MetaFencingEpoch,
    name: &str,
    work: impl std::future::Future<Output = ()> + Send + 'static,
) {
    let append = HangingAppend::over(view);
    let (asks, asked) = channel();
    let agent = runtime.spawn(async move {
        asks.send(()).unwrap();
        work.await;
    });
    asked.recv().unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(!agent.is_finished(), "{name} waits for the append");
    let (works, worked) = channel();
    let other = runtime.spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        works.send(()).unwrap();
    });
    let answered = worked.recv_timeout(Duration::from_secs(10));
    append.ends();
    runtime.block_on(async {
        agent.await.unwrap();
        other.await.unwrap();
    });
    assert!(answered.is_ok(), "{name} held the only worker thread");
}

#[test]
fn a_leader_that_waits_for_its_lease_view_leaves_the_threads_to_other_work() {
    let runtime = one_worker();
    let h = replicated_v2_harness();
    let publisher = Arc::new(BrokerLeasePublisher::new(Arc::clone(&h.leader)));
    for (name, call) in CALLS {
        let caller = Arc::clone(&publisher);
        leaves_the_threads_to_other_work(&runtime, &h.meta, name, async move { call(&caller) });
    }
}

/// A replica whose every answer waits for the lock that an append holds over
/// its fsync.
struct Appending(vtop_broker::MetaFencingEpoch);

impl CandidateLocalView for Appending {
    fn local_committed_offset(&self) -> u64 {
        let _lock = self.0.hold_for_test();
        0
    }
    fn epoch_starts(&self) -> Vec<vtop_broker::fencing_epochs::EpochStart> {
        let _lock = self.0.hold_for_test();
        Vec::new()
    }
    fn highest_epoch(&self) -> Option<u64> {
        let _lock = self.0.hold_for_test();
        Some(0)
    }
    fn sealed_prefix_end(&self) -> Option<u64> {
        let _lock = self.0.hold_for_test();
        Some(0)
    }
    fn local_next_offset(&self) -> Option<u64> {
        let _lock = self.0.hold_for_test();
        Some(0)
    }
    fn seen_mark(&self) -> Option<u64> {
        let _lock = self.0.hold_for_test();
        Some(0)
    }
    fn fence_for_probe(&self, _: u64) -> Result<u64, String> {
        let _lock = self.0.hold_for_test();
        Ok(0)
    }
    fn adopt_attested_history(&self, _: u64) -> Result<bool, String> {
        let _lock = self.0.hold_for_test();
        Ok(true)
    }
    fn drop_refused_lineage(&self, _: u64) -> Result<bool, String> {
        let _lock = self.0.hold_for_test();
        Ok(true)
    }
}

/// What the agent asks the replica of its own node, a look at the replicas
/// while a campaign is held back included.
#[test]
fn an_agent_that_waits_for_its_own_replica_leaves_the_threads_to_other_work() {
    type Question = fn(&dyn CandidateLocalView);
    const QUESTIONS: [(&str, Question); 9] = [
        ("local_committed_offset", |view| {
            view.local_committed_offset();
        }),
        ("epoch_starts", |view| {
            view.epoch_starts();
        }),
        ("highest_epoch", |view| {
            view.highest_epoch();
        }),
        ("sealed_prefix_end", |view| {
            view.sealed_prefix_end();
        }),
        ("local_next_offset", |view| {
            view.local_next_offset();
        }),
        ("seen_mark", |view| {
            view.seen_mark();
        }),
        ("fence_for_probe", |view| {
            view.fence_for_probe(FENCING_EPOCH).unwrap();
        }),
        ("adopt_attested_history", |view| {
            view.adopt_attested_history(FENCING_EPOCH).unwrap();
        }),
        ("drop_refused_lineage", |view| {
            view.drop_refused_lineage(FENCING_EPOCH).unwrap();
        }),
    ];
    let runtime = one_worker();
    let append = vtop_broker::MetaFencingEpoch::new(FENCING_EPOCH);
    let replica = || Arc::new(Appending(append.clone())) as Arc<dyn CandidateLocalView>;
    let probe = Arc::new(ReplicaPlaneProbe::new(
        replica(),
        node_id(1),
        vtop_broker::replication::ReplicaStatusClient::plaintext(),
        Vec::new(),
        vtop_protocol::RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: RANGE,
            range_generation: 0,
        },
    ));
    for (name, ask) in QUESTIONS {
        let probe = Arc::clone(&probe);
        leaves_the_threads_to_other_work(&runtime, &append, name, async move { ask(&probe.view) });
    }

    let peeks = Arc::clone(&probe);
    leaves_the_threads_to_other_work(&runtime, &append, "a peek", async move {
        assert_eq!(peeks.peek(None, None).await.len(), 1);
    });
    let asks = Arc::clone(&probe);
    leaves_the_threads_to_other_work(&runtime, &append, "the known epochs", async move {
        assert_eq!(asks.known_epochs(None, &|_| false).await.len(), 1);
    });
    leaves_the_threads_to_other_work(&runtime, &append, "the probe", async move {
        assert_eq!(probe.probe(FENCING_EPOCH).await.len(), 1);
    });

    // A leader without followers has no probe, and gives the agent its view.
    let dir = tempfile::tempdir().unwrap();
    let agent = LeaseAgent::over(
        Metadata::with_the_range() as Arc<dyn LeaseMetadata>,
        race_config(),
        node_id(1),
        TOPIC,
        RANGE,
        Arc::new(BrokerLeasePublisher::new(Arc::new(test_broker(
            dir.path(),
            0,
        )))),
        None,
    )
    .unwrap()
    .with_local_view(replica());
    let view = agent.promoter.local_view.clone().unwrap();
    leaves_the_threads_to_other_work(&runtime, &append, "the view of the agent", async move {
        assert_eq!(view.sealed_prefix_end(), Some(0));
    });
}

/// Where no worker thread can be given up the call does its work on the thread
/// it is on, as it always did: outside a runtime, on a runtime with one
/// thread, on a thread for blocking work, on the thread that runs the node's
/// main task, and inside a call that has stepped aside already.
#[test]
fn a_call_that_cannot_step_aside_does_its_work_where_it_is() {
    fn all_three(leader: &LocalBroker, publisher: &BrokerLeasePublisher) {
        let live = || leader.meta_fencing_epoch().try_snapshot().unwrap();
        for ((name, call), serves) in CALLS.into_iter().zip([true, false, false]) {
            call(publisher);
            assert_eq!(live(), (FENCING_EPOCH, serves), "{name}");
        }
    }
    type Place = fn(Box<dyn FnOnce() + Send>);
    let places: [(&str, Place); 5] = [
        ("no runtime", |work| work()),
        ("a runtime with one thread", |work| {
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(async { work() })
        }),
        ("a thread for blocking work", |work| {
            let runtime = one_worker();
            runtime.block_on(runtime.spawn_blocking(work)).unwrap()
        }),
        ("the main task", |work| {
            one_worker().block_on(async { work() })
        }),
        ("inside another call", |work| {
            let runtime = one_worker();
            let task = runtime.spawn(async { beside_the_runtime(work) });
            runtime.block_on(task).unwrap()
        }),
    ];
    for (place, run) in places {
        let (done, is_done) = channel();
        std::thread::spawn(move || {
            run(Box::new(move || {
                let h = replicated_v2_harness();
                all_three(&h.leader, &BrokerLeasePublisher::new(Arc::clone(&h.leader)));
            }));
            done.send(()).unwrap();
        });
        assert_eq!(
            is_done.recv_timeout(Duration::from_secs(60)),
            Ok(()),
            "{place}"
        );
    }
}

/// Says when a call to the leader begins, and when it has ended.
struct Told {
    leader: BrokerLeasePublisher,
    calls: Sender<(&'static str, &'static str)>,
}

impl Told {
    fn around(&self, name: &'static str, call: impl FnOnce()) {
        let _ = self.calls.send((name, "begins"));
        call();
        let _ = self.calls.send((name, "has ended"));
    }
}

impl LeasePublisher for Told {
    fn promote(&self, epoch: u64, committed: Option<u64>, rivals: &[Rival]) {
        self.around("promote", || self.leader.promote(epoch, committed, rivals));
    }
    fn demote(&self, epoch: u64) {
        self.around("demote", || self.leader.demote(epoch));
    }
    fn suspend(&self, epoch: u64) {
        self.around("suspend", || self.leader.suspend(epoch));
    }
    fn observe_term(&self, epoch: u64, term: LeaseTerm) {
        self.leader.observe_term(epoch, term);
    }
}

/// The other tasks go on while the agent waits; the agent itself does not. A
/// renewal sent before a demotion or a suspension has taken effect would
/// prolong a lease this node must stop serving under, and a call that
/// overtook another would leave the leader in the wrong state.
#[test]
fn an_agent_sends_nothing_before_its_call_to_the_leader_has_ended() {
    let config = race_config();
    for name in ["promote", "suspend", "demote"] {
        let runtime = one_worker();
        let dir = tempfile::tempdir().unwrap();
        let broker = Arc::new(test_broker(dir.path(), 0));
        broker.meta_fencing_epoch().suspend(0);
        let metadata = Metadata::with_the_range();
        // Every command moves the index.
        let commands = || {
            let read = LeaseMetadata::read_range_lease(metadata.as_ref(), TOPIC, RANGE);
            runtime.block_on(read).unwrap().read_at_applied_index
        };
        let (calls, called) = channel();
        // Without a quorum it suspends the epoch it was granted.
        let probe = (name == "suspend").then(|| lagging_probe() as Arc<dyn QuorumProbe>);
        let agent = LeaseAgent::over(
            Arc::clone(&metadata) as Arc<dyn LeaseMetadata>,
            config,
            node_id(1),
            TOPIC,
            RANGE,
            Arc::new(Told {
                leader: BrokerLeasePublisher::new(Arc::clone(&broker)),
                calls,
            }),
            probe,
        )
        .unwrap();
        let (release, released) = tokio::sync::watch::channel(false);
        let next = || called.recv_timeout(Duration::from_secs(20));
        let append;
        let run;
        if name == "demote" {
            run = runtime.spawn(agent.run(released));
            assert_eq!(next(), Ok(("promote", "begins")));
            assert_eq!(next(), Ok(("promote", "has ended")));
            // It cannot renew, and stops serving at the lease's end.
            append = HangingAppend::over(broker.meta_fencing_epoch());
            metadata.cut_off(true);
        } else {
            append = HangingAppend::over(broker.meta_fencing_epoch());
            run = runtime.spawn(agent.run(released));
        }
        assert_eq!(next(), Ok((name, "begins")));
        metadata.cut_off(false);

        let sent = commands();
        assert_eq!(
            called.recv_timeout(3 * config.renew_interval),
            Err(RecvTimeoutError::Timeout),
            "{name} has not ended, and nothing overtook it"
        );
        assert_eq!(
            commands(),
            sent,
            "{name}: a command was sent before it ended"
        );

        append.ends();
        assert_eq!(next(), Ok((name, "has ended")));
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while commands() == sent {
            assert!(
                std::time::Instant::now() < deadline,
                "{name}: the agent goes on once it has ended"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        release.send(true).unwrap();
        runtime
            .block_on(async { tokio::time::timeout(Duration::from_secs(20), run).await })
            .expect("the agent ends")
            .unwrap();
    }
}
