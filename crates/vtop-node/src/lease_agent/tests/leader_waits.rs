//! A leader's publisher waits for the lease view, and an append holds that
//! view's lock over its fsync. On a disk that hangs the wait has no end the
//! agent could set, so it must cost nobody but the agent (#727).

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

#[test]
fn a_leader_that_waits_for_its_lease_view_leaves_the_threads_to_other_work() {
    let runtime = one_worker();
    let h = replicated_v2_harness();
    let publisher = Arc::new(BrokerLeasePublisher::new(Arc::clone(&h.leader)));
    for (name, call) in CALLS {
        let append = HangingAppend::over(&h.meta);
        let (asks, asked) = channel();
        let caller = Arc::clone(&publisher);
        let agent = runtime.spawn(async move {
            asks.send(()).unwrap();
            call(&caller);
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
