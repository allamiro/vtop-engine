//! A candidate's own last epoch is closed to every other member (R8).
//!
//! A candidate follows again at an epoch it held itself: after a leader build
//! that failed and after a lease it lost, and it starts at the configured epoch
//! before its first lease read. Nobody else ever held the lease at such an
//! epoch, and any member of the replica set can copy the number, so its replica
//! plane must refuse every write there.
//!
//! Crash-recovery processes, one of them with a member's certificate and no
//! lease. What is real: the lease agent and its loop, the metadata state
//! machine, and the candidate's publisher, lease view, log and replica plane.
//! What is not: no Raft and no sockets, so a write is a call with the sender
//! the server would have verified, and [`Candidate`] does the supervisor's part
//! of a role change, in its order.

use super::stream_wait_tests::roll;
use super::*;
use crate::lease_agent::{
    virtual_clock, LeaseAgent, LeaseAgentConfig, LeaseMetadata, LeasePublisher, StandDownSignal,
};
use crate::wedged_range::{append, node_id, range, Metadata, RANGE, TOPIC};
use vtop_broker::fencing_epochs::FencingEpochJournal;
use vtop_protocol::{CommittedHwmUpdate, ErrorCode};

/// The candidate under test.
const ME: usize = 0;
/// The member that is granted the lease.
const RIVAL: usize = 1;
/// A member of the replica set that never holds the lease.
const MEMBER: usize = 2;

const CONFIG: LeaseAgentConfig = LeaseAgentConfig {
    lease_duration: Duration::from_secs(2),
    renew_interval: Duration::from_millis(400),
    poll_interval: Duration::from_millis(100),
};

struct Candidate {
    dir: tempfile::TempDir,
    configured_epoch: u64,
    metadata: Arc<Metadata>,
    meta: MetaFencingEpoch,
    publisher: Arc<CandidateLeasePublisher>,
    verdicts: tokio::sync::watch::Receiver<RoleVerdict>,
    handler: SwitchingReplicaHandler,
    follower: Option<Arc<InProcessFollower>>,
    stand_down: Arc<StandDownSignal>,
    /// Keeps the agent's release channel open.
    _release: tokio::sync::watch::Sender<bool>,
}

impl Candidate {
    /// A candidate that follows, as it starts, and its agent, not running yet.
    fn new(configured_epoch: u64) -> (Self, impl std::future::Future<Output = ()>) {
        let metadata = Metadata::with_the_range();
        let meta = MetaFencingEpoch::new_inactive(configured_epoch)
            .on_clock(virtual_clock::of_the_lease());
        let (verdict_tx, verdicts) = tokio::sync::watch::channel(RoleVerdict::Undecided);
        let publisher = Arc::new(CandidateLeasePublisher::new(meta.clone(), verdict_tx));
        let stand_down = Arc::new(StandDownSignal::new());
        let (release, released) = tokio::sync::watch::channel(false);
        let agent = LeaseAgent::over(
            Arc::clone(&metadata) as Arc<dyn LeaseMetadata>,
            CONFIG,
            node_id(ME),
            TOPIC,
            RANGE,
            Arc::clone(&publisher) as Arc<dyn LeasePublisher>,
            None,
        )
        .expect("a valid lease configuration")
        .with_stand_down(Arc::clone(&stand_down));
        let mut candidate = Self {
            dir: tempfile::tempdir().unwrap(),
            configured_epoch,
            metadata,
            meta,
            publisher,
            verdicts,
            handler: SwitchingReplicaHandler::new(node_id(ME)),
            follower: None,
            stand_down,
            _release: release,
        };
        candidate.follow();
        (candidate, agent.run(released))
    }

    fn log(&self) -> (SegmentSet, ProducerEpochJournal) {
        let (set, _) = open_range(
            self.dir.path(),
            Uuid::from_u128(0xE1),
            &range(),
            roll(),
            RangeCreation {
                format: crate::config::SegmentFormatConfig::V1,
                node_uuid: node_id(ME),
                fencing_epoch: self.configured_epoch,
            },
        )
        .expect("the log opens");
        let epochs = ProducerEpochJournal::open(self.dir.path().join("epochs")).unwrap();
        (set, epochs)
    }

    /// Build the follower and install it, as `build_follower` and
    /// `install_follower` do.
    fn follow(&mut self) {
        let (set, epochs) = self.log();
        let follower = Arc::new(
            InProcessFollower::new(
                node_id(ME),
                set,
                epochs,
                range(),
                self.configured_epoch,
                self.meta.clone(),
                ClusterCommittedOffset::new(0),
            )
            .unwrap(),
        );
        follower.set_fencing_epoch_journal(
            FencingEpochJournal::open(self.dir.path().join("fencing-epochs")).unwrap(),
        );
        self.handler
            .install(Arc::clone(&follower) as Arc<dyn ReplicaPeerHandler>);
        self.publisher
            .set_target(Some(Arc::new(FollowerObservationAdapter {
                inner: crate::lease_watcher::FollowerLeasePublisher::new(Arc::clone(&follower)),
            }) as Arc<dyn LeasePublisher>));
        self.follower = Some(follower);
    }

    /// Take the follower down for a leader build.
    fn stop_following(&mut self) {
        self.handler.transitioning();
        self.publisher.set_target(None);
        self.meta.suspend(self.meta.get());
        self.follower = None;
    }

    /// The epoch this node is granted.
    async fn granted(&mut self) -> u64 {
        let lead = |verdict: &RoleVerdict| matches!(verdict, RoleVerdict::Lead { .. });
        match self.verdict(lead).await {
            RoleVerdict::Lead { fencing_epoch, .. } => fencing_epoch,
            other => unreachable!("waited for a grant: {other:?}"),
        }
    }

    async fn deposed(&mut self) {
        self.verdict(|verdict| *verdict == RoleVerdict::Follow)
            .await;
    }

    async fn verdict(&mut self, wanted: impl FnMut(&RoleVerdict) -> bool) -> RoleVerdict {
        let wait = self.verdicts.wait_for(wanted);
        tokio::time::timeout(10 * CONFIG.lease_duration, wait)
            .await
            .expect("the agent decides")
            .expect("the agent runs")
            .clone()
    }

    /// The rival is granted the free lease, and this node's next poll reads it.
    async fn rival_takes_over(&self) -> u64 {
        let epoch = self.metadata.grant(node_id(RIVAL));
        tokio::time::sleep(2 * CONFIG.poll_interval).await;
        epoch
    }

    /// Every verb that changes a replica, sent by `sender` at `epoch`, is
    /// refused as fenced, and nothing is written.
    fn refuses_every_write(&self, sender: usize, epoch: u64) {
        let follower = self.follower.as_ref().expect("this node follows");
        let before = (follower.next_offset(), follower.epoch_starts());
        let peer = Some(node_id(sender));
        let group = [append(epoch, sender, 0), append(epoch, sender, 1)];
        let mark = CommittedHwmUpdate {
            range: range(),
            fencing_epoch: epoch,
            committed_high_watermark: 1,
        };
        let mut answers = vec![
            ("append", self.handler.apply_append(peer, &group[0]).err()),
            ("group", self.handler.apply_append_batch(peer, &group).err()),
            ("mark", self.handler.observe_hwm(peer, &mark).err()),
            (
                "fence",
                self.handler.fence(peer, &range(), epoch, &[]).err(),
            ),
        ];
        answers.retain(|(_, refusal)| !matches!(refusal, Some((ErrorCode::Fenced, _))));
        assert!(
            answers.is_empty(),
            "not refused at epoch {epoch} from node {sender}: {answers:?}"
        );
        assert_eq!((follower.next_offset(), follower.epoch_starts()), before);
    }

    /// The rival leads at `epoch`: this node takes its fence and its record,
    /// and no other member's.
    fn follows_the_rival(&self, epoch: u64) {
        self.refuses_every_write(MEMBER, epoch);
        let rival = Some(node_id(RIVAL));
        self.handler
            .fence(rival, &range(), epoch, &[])
            .expect("the lease holder fences");
        self.handler
            .apply_append(rival, &append(epoch, RIVAL, 0))
            .expect("the lease holder writes");
    }
}

/// The leader build fails (#367): the node hands its epoch back and follows,
/// and the loss of its own epoch reaches the follower's publisher, which serves
/// the epoch it is given.
#[tokio::test(start_paused = true)]
async fn after_a_failed_leader_build_nobody_writes_at_the_nodes_own_epoch() {
    let _clock = virtual_clock::follow();
    let (mut node, agent) = Candidate::new(0);
    let agent = tokio::spawn(agent);
    let own = node.granted().await;
    node.stop_following();
    // The supervisor raises first and installs the follower while the agent
    // hands back. The order in which the loss reaches the follower is the one
    // tested.
    node.follow();
    node.stand_down.raise();
    node.deposed().await;

    assert_eq!(
        node.meta.try_snapshot(),
        Some((own, true)),
        "precondition: the follower serves this node's own epoch"
    );
    node.refuses_every_write(MEMBER, own);
    assert_eq!(node.meta.writes_refused_not_holder(), 4);

    let next = node.rival_takes_over().await;
    assert!(next > own);
    node.follows_the_rival(next);
    agent.abort();
}

/// The leader loses sight of metadata past its lease's deadline and is rebuilt
/// as a follower, at its own epoch and without a live lease. A fence asks for
/// no live lease, and truncates.
#[tokio::test(start_paused = true)]
async fn after_a_lost_lease_nobody_fences_at_the_nodes_own_epoch() {
    let _clock = virtual_clock::follow();
    let (mut node, agent) = Candidate::new(0);
    let agent = tokio::spawn(agent);
    let own = node.granted().await;
    node.stop_following();
    let (set, epochs) = node.log();
    let broker = Arc::new(
        LocalBroker::with_meta_fencing_epoch(set, epochs, range(), own, node.meta.clone()).unwrap(),
    );
    let leading = Arc::new(LeadingDemoteAdapter {
        broker: Arc::clone(&broker),
        inner: Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
            &broker,
        ))),
    });
    assert!(node.publisher.complete_promotion(leading, own, None, &[]));

    node.metadata.cut_off(true);
    node.deposed().await;
    node.handler.transitioning();
    node.publisher.set_target(None);
    broker.quiesce().unwrap();
    drop(broker);
    node.follow();

    assert_eq!(
        node.meta.try_snapshot(),
        Some((own, false)),
        "precondition: this node's own epoch, no longer live"
    );
    node.refuses_every_write(MEMBER, own);
    assert_eq!(
        node.meta.writes_refused_not_holder(),
        1,
        "the fence, by the holder recorded when the lease was acquired; the \
         others by the inactive lease"
    );

    // The grant first, then the sight of it: this node does not campaign.
    let next = node.metadata.grant(node_id(RIVAL));
    node.metadata.cut_off(false);
    tokio::time::sleep(2 * CONFIG.poll_interval).await;
    assert!(next > own);
    node.follows_the_rival(next);
    agent.abort();
}

/// The leader is built after the grant, and on a slow disk or a large log that
/// takes longer than the lease. The agent renews it meanwhile, and the leader
/// must know that when it is installed: until the next renewal it would refuse
/// what it may serve.
#[tokio::test(start_paused = true)]
async fn a_renewal_during_the_leader_build_counts_for_the_leader() {
    let _clock = virtual_clock::follow();
    let (mut node, agent) = Candidate::new(0);
    let agent = tokio::spawn(agent);
    let own = node.granted().await;
    node.stop_following();
    tokio::time::sleep(3 * CONFIG.lease_duration).await;
    assert_eq!(node.meta.standing(own), LeaseStanding::InTime);
    let (set, epochs) = node.log();
    let broker = Arc::new(
        LocalBroker::with_meta_fencing_epoch(set, epochs, range(), own, node.meta.clone()).unwrap(),
    );
    let leading = Arc::new(LeadingDemoteAdapter {
        broker: Arc::clone(&broker),
        inner: Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
            &broker,
        ))),
    });
    assert!(node.publisher.complete_promotion(leading, own, None, &[]));
    let held = vtop_kafka::LeaseState::Held(own);
    assert_eq!(broker_lease(&broker), held, "from its first moment");

    // And the renewals after it.
    tokio::time::sleep(3 * CONFIG.lease_duration).await;
    assert_eq!(broker_lease(&broker), held);
    agent.abort();
}

/// The agent stops serving its epoch while the leader is built, as when it finds
/// metadata older than the replicas. There is no leader yet that it could tell. It says
/// so once and takes no lease after that, so the build must not bring the epoch back.
/// Nor does a promotion that is completed late for a leader that stands.
#[tokio::test(start_paused = true)]
async fn a_leader_is_not_completed_at_an_epoch_that_was_suspended_meanwhile() {
    let _clock = virtual_clock::follow();
    let (mut node, agent) = Candidate::new(0);
    let agent = tokio::spawn(agent);
    let own = node.granted().await;
    agent.abort();
    node.stop_following();
    node.publisher.suspend(own);
    let (set, epochs) = node.log();
    let broker = Arc::new(
        LocalBroker::with_meta_fencing_epoch(set, epochs, range(), own, node.meta.clone()).unwrap(),
    );
    let complete = || {
        let leading = Arc::new(LeadingDemoteAdapter {
            broker: Arc::clone(&broker),
            inner: Arc::new(crate::lease_agent::BrokerLeasePublisher::new(Arc::clone(
                &broker,
            ))),
        });
        node.publisher.complete_promotion(leading, own, None, &[])
    };
    assert!(!complete(), "the agent has stopped serving it");
    assert!(!node.meta.lease_active());

    // A suspension can be over before the build is.
    node.publisher.promote(own, None, &[]);
    assert!(complete());
    assert!(node.meta.lease_active());

    node.publisher.promote(own, None, &[]);
    node.publisher.suspend(own);
    assert!(!complete());
    assert!(!node.meta.lease_active());
}

/// A fresh start. Before its first lease read the node cannot tell the holder
/// of its configured epoch from any other member, so it takes nothing from
/// either; its first poll names the holder, which is served from then on.
#[tokio::test(start_paused = true)]
async fn at_the_configured_epoch_the_first_lease_read_decides_who_writes() {
    let _clock = virtual_clock::follow();
    let (node, agent) = Candidate::new(1);
    let epoch = node.metadata.grant(node_id(RIVAL));
    assert_eq!(
        epoch, 1,
        "precondition: the lease is at the configured epoch"
    );

    node.refuses_every_write(MEMBER, epoch);
    node.refuses_every_write(RIVAL, epoch);
    assert_eq!(
        node.meta.writes_refused_not_holder(),
        0,
        "not yet known to be anybody else's"
    );

    let agent = tokio::spawn(agent);
    tokio::time::sleep(CONFIG.poll_interval / 2).await;
    node.follows_the_rival(epoch);
    agent.abort();
}

/// A certificate that names another node is said at start: nothing else says
/// it before this node leads and its followers refuse its writes.
#[test]
fn a_certificate_that_names_another_node_is_reported_at_start() {
    let dir = tempfile::tempdir().unwrap();
    let paths = |name: &str, common_name: String| {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, common_name);
        let cert = params.self_signed(&key).unwrap().pem();
        let file = |suffix: &str| dir.path().join(format!("{name}.{suffix}"));
        std::fs::write(file("crt"), &cert).unwrap();
        std::fs::write(file("key"), key.serialize_pem()).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(file("key"), std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        crate::config::TlsPaths {
            ca: file("crt"),
            cert: file("crt"),
            key: file("key"),
        }
    };

    let own = paths("own", node_id(ME).to_string());
    assert_eq!(foreign_replica_certificate(&own, node_id(ME)), None);

    let copied = paths("copied", node_id(RIVAL).to_string());
    let warning = foreign_replica_certificate(&copied, node_id(ME)).expect("another node's name");
    for said in [
        copied.cert.display().to_string(),
        node_id(ME).to_string(),
        node_id(RIVAL).to_string(),
    ] {
        assert!(warning.contains(&said));
    }

    let unnamed = paths("unnamed", "replica".to_owned());
    assert!(foreign_replica_certificate(&unnamed, node_id(ME)).is_some());
}

type Call = fn(&CandidateLeasePublisher);
/// Says that what is waited for is held, and returns when it may be let go.
type Hold = Box<dyn Fn() + Send>;

/// On a node with one CPU, `call` waits for what `held_by` holds on another
/// thread, and the only worker thread goes on with other work.
fn leaves_the_threads_to_other_work(
    name: &str,
    publisher: &Arc<CandidateLeasePublisher>,
    call: Call,
    held_by: impl FnOnce(Hold) + Send + 'static,
) {
    use std::sync::mpsc::channel;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (held, is_held) = channel();
    let (release, released) = channel::<()>();
    let holder = std::thread::spawn(move || {
        held_by(Box::new(move || {
            held.send(()).unwrap();
            let _ = released.recv_timeout(Duration::from_secs(60));
        }))
    });
    is_held.recv().unwrap();
    let (asks, asked) = channel();
    let caller = Arc::clone(publisher);
    let agent = runtime.spawn(async move {
        asks.send(()).unwrap();
        call(&caller);
    });
    asked.recv().unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert!(!agent.is_finished(), "{name} waits");
    let (works, worked) = channel();
    let other = runtime.spawn(async move { works.send(()).unwrap() });
    let answered = worked.recv_timeout(Duration::from_secs(10));
    release.send(()).unwrap();
    holder.join().unwrap();
    runtime.block_on(async {
        agent.await.unwrap();
        other.await.unwrap();
    });
    assert!(answered.is_ok(), "{name} held the only worker thread");
}

/// An append on a disk that hangs holds the lease view's lock. A candidate's
/// lease agent takes the same lock on every poll. On a node with one CPU that
/// was the only worker thread, and with it went everything else the process
/// answers, its metadata member included.
#[test]
fn a_candidate_that_waits_for_the_lease_view_leaves_the_threads_to_other_work() {
    let calls: [(&str, Call); 3] = [
        ("demote", |publisher| publisher.demote(2)),
        ("suspend", |publisher| publisher.suspend(2)),
        ("observe_holder", |publisher| {
            publisher.observe_holder(3, node_id(RIVAL))
        }),
    ];
    let (node, _agent) = Candidate::new(1);
    for (name, call) in calls {
        let view = node.meta.clone();
        leaves_the_threads_to_other_work(name, &node.publisher, call, move |hold| {
            let _lock = view.hold_for_test();
            hold();
        });
    }
}

/// A leader whose promotion hangs, as one does that writes its epoch to a disk
/// that hangs.
struct HangingLeader(std::sync::Mutex<Hold>);

impl LeasePublisher for HangingLeader {
    fn promote(&self, _: u64, _: Option<u64>, _: &[Rival]) {
        (self.0.lock().unwrap())();
    }
    fn demote(&self, _: u64) {}
    fn suspend(&self, _: u64) {}
    fn observe_term(&self, _: u64, _: LeaseTerm) {}
}

/// The supervisor completes a promotion under the lock that the agent's calls
/// take, and the completion writes the epoch to disk.
#[test]
fn a_candidate_that_waits_for_its_leader_to_stand_leaves_the_threads_to_other_work() {
    let calls: [(&str, Call); 3] = [
        ("promote", |publisher| publisher.promote(3, None, &[])),
        ("suspend", |publisher| publisher.suspend(2)),
        ("demote", |publisher| publisher.demote(2)),
    ];
    for (name, call) in calls {
        let (node, _agent) = Candidate::new(1);
        let publisher = Arc::clone(&node.publisher);
        leaves_the_threads_to_other_work(name, &node.publisher, call, move |hold| {
            let leader = Arc::new(HangingLeader(std::sync::Mutex::new(hold)));
            assert!(publisher.complete_promotion(leader, 2, None, &[]));
        });
        let verdict = node.verdicts.borrow().clone();
        match name {
            "promote" => assert!(
                matches!(
                    verdict,
                    RoleVerdict::Lead {
                        fencing_epoch: 3,
                        ..
                    }
                ),
                "{verdict:?}"
            ),
            "demote" => assert!(matches!(verdict, RoleVerdict::Follow), "{verdict:?}"),
            _ => assert!(matches!(verdict, RoleVerdict::Undecided), "{verdict:?}"),
        }
    }
}
