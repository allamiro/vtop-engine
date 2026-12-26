//! What a leader's Kafka gateway, its probes and its gauges say about a lease
//! that was not renewed in time (#727).
//!
//! The lease is the default one of 15 s. The leader refuses from 13 s after the
//! last granted request was made, and is over at 17 s.

use super::stream_wait_tests::candidate_kafka::{call, find_coordinator};
use super::stream_wait_tests::{creation, range, roll, EPOCH, SELF};
use super::*;
use crate::kafka_candidate::{CandidateKafka, SlotLeaseView, WatchedHolder};
use crate::observe::{
    BrokerCollector, CandidateCollector, LeaseDeadlineCollector, ReplicaObservation,
};
use prometheus::{Registry, TextEncoder};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Instant;
use vtop_broker::lease_term::{LeaseClock, LeaseExpiry, Moment};
use vtop_kafka::{Decoder, Encoder, LeaseState};
use vtop_protocol::{ErrorCode, FetchRequest, Message, Role, WireFrame};

const LEASE: Duration = Duration::from_secs(15);

/// The time of a broker's lease view, which passes when the test says so.
struct Clock(Arc<Mutex<Moment>>);

impl Clock {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Moment::now())))
    }

    fn of_the_lease(&self) -> LeaseClock {
        let now = Arc::clone(&self.0);
        LeaseClock::from_fn(move || *now.lock().unwrap())
    }

    fn passes(&self, millis: u64) {
        let mut now = self.0.lock().unwrap();
        now.monotonic += Duration::from_millis(millis);
        now.wall_ms += millis as i64;
    }

    /// The lease, granted or renewed on a request that is made now.
    fn lease(&self) -> LeaseTerm {
        LeaseTerm::Until(LeaseExpiry::of_request(*self.0.lock().unwrap(), LEASE))
    }
}

/// A leader that has read that it holds the lease, and has not renewed it.
fn leader(clock: LeaseClock) -> (tempfile::TempDir, Arc<LocalBroker>) {
    let dir = tempfile::tempdir().unwrap();
    let segment = Uuid::from_u128(0xE1);
    let (log, _) = open_range(dir.path(), segment, &range(), roll(), creation(SELF)).unwrap();
    let broker = LocalBroker::with_meta_fencing_epoch(
        log,
        ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
        range(),
        EPOCH,
        MetaFencingEpoch::new_inactive(0).on_clock(clock),
    )
    .unwrap();
    broker.meta_fencing_epoch().set(EPOCH);
    (dir, Arc::new(broker))
}

/// Whether the leader is ready, the lease as its gateway reads it, and the
/// same while an append holds the lease view.
fn reads(broker: &LocalBroker) -> [(bool, LeaseState); 2] {
    let read = || (past_the_deadline(broker).is_none(), broker_lease(broker));
    let idle = read();
    let _append = broker.meta_fencing_epoch().hold_for_test();
    [idle, read()]
}

/// The append that holds the view can be what outlasts the lease, so "busy"
/// must not mean "go on" past the deadline.
#[test]
fn the_gateway_and_the_probes_compare_the_deadline_also_while_the_view_is_busy() {
    let clock = Clock::new();
    let (_dir, broker) = leader(clock.of_the_lease());
    let view = broker.meta_fencing_epoch();
    let serves = [(true, LeaseState::Held(EPOCH)), (true, LeaseState::Unknown)];
    let paused = [(false, LeaseState::Paused(EPOCH)); 2];
    let gone = [(false, LeaseState::Gone); 2];

    assert_eq!(reads(&broker), gone, "read, and not renewed yet");
    let why = past_the_deadline(&broker).unwrap().describe();
    assert!(why.contains("has not renewed its lease since"), "{why}");

    for renewed in ["the first time", "after it was over"] {
        view.observe_term(EPOCH, clock.lease());
        assert_eq!(reads(&broker), serves, "{renewed}");
        clock.passes(12_999);
        assert_eq!(reads(&broker), serves, "{renewed}");
        clock.passes(1);
        assert_eq!(reads(&broker), paused, "{renewed}");
        let why = past_the_deadline(&broker).unwrap().describe();
        assert!(why.contains("did not renew its lease in time"), "{why}");
        clock.passes(3_999);
        assert_eq!(reads(&broker), paused, "{renewed}");
        clock.passes(1);
        assert_eq!(reads(&broker), gone, "{renewed}");
    }

    // Demoted: the probes have their own words for that.
    view.clear_lease(EPOCH);
    let cleared = [(true, LeaseState::Gone), (true, LeaseState::Unknown)];
    assert_eq!(reads(&broker), cleared);

    for (lease, serves) in [
        (LeaseState::Held(EPOCH), true),
        (LeaseState::Unknown, true),
        (LeaseState::Paused(EPOCH), false),
        (LeaseState::Gone, false),
    ] {
        assert_eq!(gateway_serves(lease), serves, "{lease:?}");
    }
}

/// The value of the only series of `name`.
fn scraped(registry: &Registry, name: &str) -> f64 {
    let mut text = Vec::new();
    prometheus::Encoder::encode(&TextEncoder::new(), &registry.gather(), &mut text).unwrap();
    let text = String::from_utf8(text).unwrap();
    let series = format!("{name}{{");
    let line = text.lines().find(|line| line.starts_with(&series));
    let line = line.unwrap_or_else(|| panic!("no {name} in {text}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

/// The gauge follows the deadline, also while an append holds the view, and a
/// refusal is counted.
#[test]
fn a_scrape_shows_the_pause_and_what_was_refused_in_it() {
    let clock = Clock::new();
    let (_dir, broker) = leader(clock.of_the_lease());
    let view = broker.meta_fencing_epoch();
    let observed = Arc::clone(&broker) as Arc<dyn ReplicaObservation>;
    let collectors: [Box<dyn prometheus::core::Collector>; 2] = [
        Box::new(BrokerCollector::new(Arc::clone(&broker), None, Vec::new()).unwrap()),
        Box::new(CandidateCollector::new(observed, &range()).unwrap()),
    ];
    let registries = collectors.map(|collector| {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry.register(collector).unwrap();
        let refused = LeaseDeadlineCollector::new(view.clone(), &range()).unwrap();
        registry.register(Box::new(refused)).unwrap();
        registry
    });
    let fetch = || {
        let message = Message::FetchRequest(FetchRequest {
            range: range(),
            fencing_epoch: EPOCH,
            start_offset: 0,
            max_bytes: 1 << 20,
            max_records: 1,
        });
        let frame = WireFrame {
            request_id: 1,
            stream_id: 1,
            message,
        };
        match broker.handle(Role::Consumer, frame).message {
            Message::Error(error) => Some(error.code),
            _ => None,
        }
    };
    let shows = |active: f64, refused: f64, when: &str| {
        for registry in &registries {
            let gauge = || scraped(registry, "vtop_broker_lease_active");
            assert_eq!(gauge(), active, "{when}");
            let _append = view.hold_for_test();
            assert_eq!(gauge(), active, "{when}, and busy");
            let counter = "vtop_broker_requests_refused_past_lease_deadline_total";
            assert_eq!(scraped(registry, counter), refused, "{when}");
        }
    };

    shows(0.0, 0.0, "not renewed yet");
    view.observe_term(EPOCH, clock.lease());
    assert_eq!(fetch(), None);
    shows(1.0, 0.0, "in time");
    clock.passes(13_000);
    shows(0.0, 0.0, "paused");
    assert_eq!(fetch(), Some(ErrorCode::Fenced));
    shows(0.0, 1.0, "paused, and asked");
    view.observe_term(EPOCH, clock.lease());
    assert_eq!(fetch(), None);
    shows(1.0, 1.0, "renewed");
}

const GROUP: &str = "g";
const RETRY: Duration = Duration::from_millis(100);
const MEMBERS: usize = 2;

const COORDINATOR_NOT_AVAILABLE: i16 = 15;
const NOT_COORDINATOR: i16 = 16;
const UNKNOWN_MEMBER_ID: i16 = 25;

/// JoinGroup v2: the error, and the generation and this member's id.
fn join(addr: SocketAddr, member: &str) -> (i16, i32, String) {
    let mut e = Encoder::new();
    e.string(GROUP);
    e.i32(10_000);
    e.i32(10_000);
    e.string(member);
    e.string("test");
    e.array_len(1);
    e.string("range");
    e.nullable_bytes(Some(b"metadata"));
    let reply = call(addr, 11, 2, e.as_slice());
    let mut d = Decoder::new(&reply);
    d.i32("throttle").unwrap();
    let error = d.i16("error").unwrap();
    let generation = d.i32("generation").unwrap();
    d.string("protocol").unwrap();
    d.string("leader").unwrap();
    (error, generation, d.string("member").unwrap().to_owned())
}

/// SyncGroup v1 without assignments: the error.
fn sync(addr: SocketAddr, generation: i32, member: &str) -> i16 {
    let mut e = Encoder::new();
    e.string(GROUP);
    e.i32(generation);
    e.string(member);
    e.array_len(0);
    let reply = call(addr, 14, 1, e.as_slice());
    let mut d = Decoder::new(&reply);
    d.i32("throttle").unwrap();
    d.i16("error").unwrap()
}

/// Heartbeat v1: the error.
fn heartbeat(addr: SocketAddr, generation: i32, member: &str) -> i16 {
    let mut e = Encoder::new();
    e.string(GROUP);
    e.i32(generation);
    e.string(member);
    let reply = call(addr, 12, 1, e.as_slice());
    let mut d = Decoder::new(&reply);
    d.i32("throttle").unwrap();
    d.i16("error").unwrap()
}

/// A member that was in the group before the node was restarted, as a client
/// goes on: it looks for the coordinator, sends a heartbeat with the id it had,
/// joins again, and after a refusal tries again a moment later. Returns the
/// generations it was in, each with the moment from which it was.
fn member(addr: SocketAddr, had: usize, stop: &AtomicBool) -> Vec<(i32, Instant)> {
    let mut id = format!("before-the-restart-{had}");
    let mut generation = Some(7);
    let mut coordinator_known = false;
    let mut was_in = Vec::new();
    while !stop.load(Ordering::SeqCst) {
        if !coordinator_known {
            coordinator_known = find_coordinator(addr) == (0, 1);
            if !coordinator_known {
                std::thread::sleep(RETRY);
                continue;
            }
        }
        let error = if let Some(generation) = generation {
            heartbeat(addr, generation, &id)
        } else {
            let (mut error, joined, given) = join(addr, &id);
            if error == 0 {
                id = given;
                error = sync(addr, joined, &id);
            }
            if error == 0 {
                generation = Some(joined);
                was_in.push((joined, Instant::now()));
            }
            error
        };
        match error {
            0 => std::thread::sleep(RETRY),
            COORDINATOR_NOT_AVAILABLE | NOT_COORDINATOR => coordinator_known = false,
            other => {
                generation = None;
                if other == UNKNOWN_MEMBER_ID {
                    id = String::new();
                }
            }
        }
    }
    was_in
}

/// How long the members of a group wait after the node took the range up on a
/// lease that it had only read, and the generations each of them was in. The first renewal is granted `renewal` later; with `None`
/// nobody asks for it, as before leaders compared their deadline.
async fn members_wait(renewal: Option<Duration>) -> (Duration, Vec<Vec<i32>>) {
    let (_dir, broker) = leader(LeaseClock::default());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let slot = Arc::new(vtop_broker::BrokerSlot::empty());
    let own = crate::lease_agent::ObservedHolder {
        node_uuid: SELF,
        fencing_epoch: EPOCH,
    };
    let (_holder, seen) = tokio::sync::watch::channel(Some(own));
    let (kafka, gateway) = CandidateKafka::new(
        range().range_id,
        vtop_kafka::GatewayConfig {
            advertised_host: addr.ip().to_string(),
            advertised_port: i32::from(addr.port()),
            node_id: 1,
            groups: vtop_kafka::GroupConfig {
                initial_rebalance_delay: Duration::from_secs(1),
                ..vtop_kafka::GroupConfig::default()
            },
            ..vtop_kafka::GatewayConfig::default()
        },
        kafka_bridge_config(range().topic, Uuid::from_u128(0x6A7E), false),
        Arc::new(SlotLeaseView(Arc::clone(&slot))),
        Arc::new(WatchedHolder::new(seen, vec![(SELF, 1)])),
        None,
    );
    let (stop_gateway, gateway_shutdown) = tokio::sync::watch::channel(false);
    let served = tokio::spawn(gateway.serve(listener, gateway_shutdown));
    let stop = Arc::new(AtomicBool::new(false));
    let members: Vec<_> = (0..MEMBERS)
        .map(|had| {
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || member(addr, had, &stop))
        })
        .collect();

    // The range is taken up on the strength of the read, and then renewed.
    slot.install(Arc::clone(&broker));
    kafka.promote(&broker, EPOCH);
    let taken_up = Instant::now();
    let asked = Moment::now();
    let term = match renewal {
        None => LeaseTerm::NeverLapses,
        Some(answered_after) => {
            tokio::time::sleep(answered_after).await;
            LeaseTerm::Until(LeaseExpiry::of_request(asked, LEASE))
        }
    };
    broker.meta_fencing_epoch().observe_term(EPOCH, term);
    // Long enough for a second round, if one was coming.
    tokio::time::sleep(Duration::from_secs(4)).await;
    stop.store(true, Ordering::SeqCst);
    let was_in = tokio::task::spawn_blocking(move || {
        let ended = members.into_iter().map(|member| member.join().unwrap());
        ended.collect::<Vec<_>>()
    })
    .await
    .unwrap();
    stop_gateway.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(10), served).await;

    let first = |rounds: &Vec<(i32, Instant)>| rounds.first().expect("it is in the group").1;
    let last = was_in.iter().map(first).max().unwrap();
    let generations = |rounds: &Vec<(i32, Instant)>| rounds.iter().map(|round| round.0).collect();
    (
        last.duration_since(taken_up),
        was_in.iter().map(generations).collect(),
    )
}

/// A node that has only read that it holds the lease, because the answer to its
/// request was lost, does not answer for its groups before its first renewal is
/// granted. If that is slow, the members wait for it, which they did not before,
/// and for no more than that. The group is formed once in both cases.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_waits_for_the_first_renewal_of_a_lease_that_was_only_read() {
    let slow = Duration::from_secs(3);
    let (before, formed_before) = members_wait(None).await;
    let (now, formed) = members_wait(Some(slow)).await;
    println!("the members waited {before:?} without a deadline, {now:?} with one");
    let once = vec![vec![1]; MEMBERS];
    assert_eq!(formed_before, once);
    assert_eq!(formed, once, "no round more than without the deadline");
    assert!(now >= slow, "nothing is answered before the renewal");
    assert!(
        now <= before + slow + Duration::from_secs(1),
        "{now:?} against {before:?}"
    );
}
