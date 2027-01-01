use super::*;
use crate::bridge::{Appended, Bridge, Fetched, MemoryBridge, Sequenced};
use crate::gateway::tests::{
    batch_bytes, exchange, fetch_body, logged, produce_body_within, read_fetch, read_produce,
    request, sequenced_batch_bytes,
};
use crate::gateway::{GatewayConfig, GatewayHandle, InLine, ProducerOrder};
use crate::records::RecordBatch;
use crate::refusals::Refusals;
use crate::slot::BridgeSlot;
use crate::turnstile::Turnstile;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::{Condvar, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Long enough for something that is about to happen, and short enough to wait
/// for what must not.
const A_MOMENT: Duration = Duration::from_millis(150);
/// Before a test is given up.
const PATIENCE: Duration = Duration::from_secs(20);
const TIMEOUT_MS: i32 = 15_000;

/// What happened to the set that starts at a sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seen {
    Arrived,
    Placed,
    Ended,
}

#[derive(Default)]
struct Script {
    seen: Vec<(i32, Seen)>,
    places: HashSet<i32>,
    ends: HashMap<i32, Result<(), ErrorCode>>,
    fetches: usize,
}

/// A backend whose sets get their place, and their end, when the test says so.
/// A set that names no producer goes by the sequence -1.
#[derive(Default)]
struct Scripted {
    script: Mutex<Script>,
    changed: Condvar,
}

impl Scripted {
    fn change(&self, change: impl FnOnce(&mut Script)) {
        change(&mut self.script.lock().unwrap());
        self.changed.notify_all();
    }

    /// The set at `first` gets its place in the log's order.
    fn place(&self, first: i32) {
        self.change(|script| {
            script.places.insert(first);
        });
    }

    /// The set at `first` is done. It need not have had its place.
    fn end(&self, first: i32, outcome: Result<(), ErrorCode>) {
        self.change(|script| {
            script.ends.insert(first, outcome);
        });
    }

    fn times(&self, first: i32, what: Seen) -> usize {
        let script = self.script.lock().unwrap();
        script
            .seen
            .iter()
            .filter(|seen| **seen == (first, what))
            .count()
    }

    async fn until(&self, first: i32, what: Seen) {
        self.until_times(first, what, 1).await;
    }

    async fn until_times(&self, first: i32, what: Seen, times: usize) {
        let deadline = Instant::now() + PATIENCE;
        while self.times(first, what) < times {
            assert!(
                Instant::now() < deadline,
                "set {first} was not seen {what:?} {times} time(s): {:?}",
                self.script.lock().unwrap().seen
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The set at `first` does not come, though there is time for it.
    async fn stays_away(&self, first: i32) {
        tokio::time::sleep(A_MOMENT).await;
        assert_eq!(
            self.times(first, Seen::Arrived),
            0,
            "set {first} was handed on too early"
        );
    }

    fn append(
        &self,
        sequenced: Option<Sequenced>,
        ordered: &mut dyn FnMut(),
    ) -> Result<Appended, ErrorCode> {
        let first = sequenced.map_or(-1, |set| set.first_sequence);
        let wait = |ready: &dyn Fn(&Script) -> bool| {
            let (script, late) = self
                .changed
                .wait_timeout_while(self.script.lock().unwrap(), PATIENCE, |s| !ready(s))
                .unwrap();
            assert!(!late.timed_out(), "set {first} was forgotten by its test");
            script
        };
        self.change(|script| script.seen.push((first, Seen::Arrived)));
        let mut script =
            wait(&|script| script.places.contains(&first) || script.ends.contains_key(&first));
        if script.places.remove(&first) {
            script.seen.push((first, Seen::Placed));
            drop(script);
            ordered();
        } else {
            drop(script);
        }
        let mut script = wait(&|script| script.ends.contains_key(&first));
        let outcome = script.ends.remove(&first).unwrap();
        script.seen.push((first, Seen::Ended));
        outcome.map(|()| Appended {
            base_offset: i64::from(first),
            log_append_time_ms: -1,
            log_start_offset: 0,
        })
    }
}

impl Bridge for Scripted {
    fn topics(&self) -> Vec<String> {
        vec!["events".to_owned()]
    }
    fn produce(
        &self,
        _: &str,
        _: &[RecordBatch],
        sequenced: Option<Sequenced>,
    ) -> Result<Appended, ErrorCode> {
        self.append(sequenced, &mut || {})
    }
    fn produce_ordered(
        &self,
        _: &str,
        _: &[RecordBatch],
        sequenced: Option<Sequenced>,
        ordered: &mut dyn FnMut(),
    ) -> Result<Appended, ErrorCode> {
        self.append(sequenced, ordered)
    }
    fn fetch(&self, _: &str, _: i64, _: usize) -> Result<Fetched, ErrorCode> {
        self.change(|script| script.fetches += 1);
        Err(ErrorCode::OffsetOutOfRange)
    }
    fn bounds(&self, _: &str) -> Result<(i64, i64), ErrorCode> {
        Ok((0, 0))
    }
}

/// The same backend without [`Bridge::produce_ordered`] of its own.
struct Plain(Arc<Scripted>);

impl Bridge for Plain {
    fn topics(&self) -> Vec<String> {
        self.0.topics()
    }
    fn produce(
        &self,
        topic: &str,
        batches: &[RecordBatch],
        sequenced: Option<Sequenced>,
    ) -> Result<Appended, ErrorCode> {
        self.0.produce(topic, batches, sequenced)
    }
    fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
        self.0.fetch(topic, offset, max_bytes)
    }
    fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
        self.0.bounds(topic)
    }
}

struct Served {
    addr: SocketAddr,
    stop: watch::Sender<bool>,
    handle: GatewayHandle,
    refusals: Arc<Refusals>,
    extra_produces: Arc<Semaphore>,
    serving: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Served {
    async fn connect(&self) -> TcpStream {
        TcpStream::connect(self.addr).await.unwrap()
    }
}

/// A gateway that lets five sets of a connection in, unless `tune` says
/// otherwise.
async fn serve(bridge: Arc<dyn Bridge>, tune: impl FnOnce(&mut GatewayConfig)) -> Served {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = watch::channel(false);
    let mut config = GatewayConfig {
        advertised_port: i32::from(addr.port()),
        max_produce_wait: PATIENCE,
        max_in_flight_produce: 5,
        ..GatewayConfig::default()
    };
    tune(&mut config);
    let gateway = Gateway::new(bridge, config);
    Served {
        addr,
        stop,
        handle: gateway.handle(),
        refusals: gateway.refusals(),
        extra_produces: Arc::clone(&gateway.extra_produces),
        serving: tokio::spawn(gateway.serve(listener, stopped)),
    }
}

/// The set of one record at sequence `first` of producer 7, as a request with
/// that number.
fn set(first: i32) -> Vec<u8> {
    set_of(&sequenced_batch_bytes(&["x"], 7, 0, first), first)
}

fn set_of(records: &[u8], correlation: i32) -> Vec<u8> {
    let body = produce_body_within("events", 0, -1, None, records, TIMEOUT_MS);
    request(0, 8, correlation, &body)
}

async fn send(socket: &mut TcpStream, sets: impl IntoIterator<Item = i32>) {
    for first in sets {
        socket.write_all(&set(first)).await.unwrap();
    }
}

/// The next answer: which request it is for, and what follows that number.
async fn next_answer(socket: &mut TcpStream) -> (i32, Vec<u8>) {
    let answer = async {
        let len = socket.read_i32().await.unwrap();
        let mut body = vec![0_u8; usize::try_from(len).unwrap()];
        socket.read_exact(&mut body).await.unwrap();
        body
    };
    let body = tokio::time::timeout(PATIENCE, answer).await.unwrap();
    let correlation = i32::from_be_bytes(body[..4].try_into().unwrap());
    (correlation, body[4..].to_vec())
}

/// The next answer to a produce: which request it is for, and its code.
async fn told(socket: &mut TcpStream) -> (i32, i16) {
    let (correlation, body) = next_answer(socket).await;
    (correlation, read_produce(&body, 8).0)
}

async fn nothing_comes(socket: &mut TcpStream) {
    let mut byte = [0_u8; 1];
    let read = tokio::time::timeout(A_MOMENT, socket.peek(&mut byte)).await;
    assert!(read.is_err(), "answered, or closed, too early: {read:?}");
}

async fn is_closed(socket: &mut TcpStream) {
    let mut rest = Vec::new();
    tokio::time::timeout(PATIENCE, socket.read_to_end(&mut rest))
        .await
        .expect("the connection is closed")
        .unwrap();
    assert_eq!(rest, Vec::<u8>::new(), "nothing else is answered");
}

const OK: i16 = ErrorCode::None.as_i16();
const TIMED_OUT: i16 = ErrorCode::RequestTimedOut.as_i16();
const ELSEWHERE: i16 = ErrorCode::NotLeaderOrFollower.as_i16();
const OUT_OF_ORDER: i16 = ErrorCode::OutOfOrderSequenceNumber.as_i16();

/// The order of the log is the order the client sent in: a set is handed on
/// when the one before it has its place, and not earlier. Then it is, without
/// waiting for the answer.
#[tokio::test]
async fn a_later_set_is_not_dispatched_before_the_earlier_one_is_queued() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1, 2]).await;
    bridge.until(0, Seen::Arrived).await;
    bridge.stays_away(1).await;
    assert_eq!(
        served.extra_produces.available_permits(),
        MAX_EXTRA_PRODUCES,
        "the second set waits in the session, where it holds no thread"
    );
    bridge.place(0);
    bridge.until(1, Seen::Arrived).await;
    bridge.stays_away(2).await;
    bridge.place(1);
    bridge.until(2, Seen::Arrived).await;
    assert_eq!(
        bridge.times(0, Seen::Ended),
        0,
        "three sets, none of them answered"
    );
    for first in [0, 1, 2] {
        bridge.end(first, Ok(()));
    }
    for first in [0, 1, 2] {
        assert_eq!(told(&mut socket).await, (first, OK));
    }
}

/// A compressed set is decoded on another thread before it takes its place in
/// line. A plain one that came right behind it would be ready first, and the log
/// would call it out of order.
#[tokio::test]
async fn a_set_that_is_slow_to_decode_is_not_overtaken() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    let big = "0".repeat(8 << 20);
    let plain = sequenced_batch_bytes(&[big.as_str()], 7, 0, 0);
    let slow = crate::records::tests::compressed(crate::codec::ZSTD, &plain);
    for first in [0, 1] {
        bridge.place(first);
        bridge.end(first, Ok(()));
    }
    let both = [set_of(&slow, 0), set(1)].concat();
    socket.write_all(&both).await.unwrap();
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
    let seen = bridge.script.lock().unwrap().seen.clone();
    let arrived: Vec<i32> = seen
        .iter()
        .filter(|(_, what)| *what == Seen::Arrived)
        .map(|(first, _)| *first)
        .collect();
    assert_eq!(arrived, [0, 1]);
}

/// A set that was refused before it had a place is no reason to hold the next
/// one for ever: its end is the signal.
#[tokio::test]
async fn a_set_that_ends_without_a_place_lets_the_next_one_go() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.end(0, Err(ErrorCode::InvalidRecord));
    bridge.end(1, Ok(()));
    assert_eq!(
        told(&mut socket).await,
        (0, ErrorCode::InvalidRecord.as_i16())
    );
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// Kafka's clients match answers to requests by their order.
#[tokio::test]
async fn answers_leave_in_request_order_when_a_later_set_finishes_first() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.place(1);
    bridge.end(1, Ok(()));
    bridge.until(1, Seen::Ended).await;
    nothing_comes(&mut socket).await;
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// The sets behind one that failed are out of order to the log, and not to the
/// client, which sends the failed one again first. Told that they are out of
/// order, a client ends or starts over under a new identity, and can write
/// twice what is in the log already. Once all of them have landed, a set out of
/// order is one, and is told so.
#[tokio::test]
async fn a_set_after_a_failed_one_is_never_told_out_of_order() {
    for (failed, later) in [
        (ErrorCode::RequestTimedOut, TIMED_OUT),
        (ErrorCode::KafkaStorageError, TIMED_OUT),
        (ErrorCode::CorruptMessage, TIMED_OUT),
        (ErrorCode::NotLeaderOrFollower, ELSEWHERE),
    ] {
        let bridge = Arc::new(Scripted::default());
        let served = serve(bridge.clone(), |_| {}).await;
        let mut socket = served.connect().await;
        send(&mut socket, [0, 1, 2]).await;
        for first in [0, 1, 2] {
            bridge.place(first);
        }
        bridge.end(0, Err(failed));
        bridge.end(1, Err(ErrorCode::OutOfOrderSequenceNumber));
        bridge.end(2, Err(ErrorCode::OutOfOrderSequenceNumber));
        assert_eq!(told(&mut socket).await, (0, failed.as_i16()));
        assert_eq!(told(&mut socket).await, (1, later));
        assert_eq!(told(&mut socket).await, (2, later));

        send(&mut socket, [0, 1, 2, 5]).await;
        for first in [0, 1, 2] {
            bridge.place(first);
            bridge.end(first, Ok(()));
        }
        bridge.end(5, Err(ErrorCode::OutOfOrderSequenceNumber));
        for first in [0, 1, 2] {
            assert_eq!(told(&mut socket).await, (first, OK));
        }
        assert_eq!(
            told(&mut socket).await,
            (5, OUT_OF_ORDER),
            "nothing it was told explains this one"
        );
    }
}

/// A set that failed for good is not sent again, so its producer has to hear
/// that the next one is out of order: told to retry, it would do so for ever.
#[tokio::test]
async fn a_permanent_failure_does_not_rewrite_the_later_out_of_order() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.end(0, Err(ErrorCode::InvalidRecord));
    bridge.end(1, Err(ErrorCode::OutOfOrderSequenceNumber));
    assert_eq!(
        told(&mut socket).await,
        (0, ErrorCode::InvalidRecord.as_i16())
    );
    assert_eq!(told(&mut socket).await, (1, OUT_OF_ORDER));
}

/// The same for a set that was first told to come again, as by a node that does
/// not lead yet, and then fails for good: nobody sends it a third time.
#[tokio::test]
async fn a_retry_that_fails_for_good_explains_nothing_any_more() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    for first in [0, 1] {
        bridge.end(first, Err(ErrorCode::NotLeaderOrFollower));
        assert_eq!(told(&mut socket).await, (first, ELSEWHERE));
    }
    send(&mut socket, [0, 1]).await;
    bridge.end(0, Err(ErrorCode::InvalidRecord));
    assert_eq!(
        told(&mut socket).await,
        (0, ErrorCode::InvalidRecord.as_i16())
    );
    bridge.end(1, Err(ErrorCode::OutOfOrderSequenceNumber));
    assert_eq!(told(&mut socket).await, (1, OUT_OF_ORDER));
}

/// Two sets fail. The first is sent again while the answer to the second is
/// still owed, with a new one right behind it, and lands. The new one is then
/// only behind the second, which its client was told to send again.
#[tokio::test]
async fn the_second_failed_set_still_explains_a_later_one() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.place(1);
    bridge.end(0, Err(ErrorCode::RequestTimedOut));
    assert_eq!(told(&mut socket).await, (0, TIMED_OUT));
    send(&mut socket, [0, 2]).await;
    bridge.place(0);
    bridge.place(2);
    bridge.end(1, Err(ErrorCode::RequestTimedOut));
    assert_eq!(told(&mut socket).await, (1, TIMED_OUT));
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    bridge.end(2, Err(ErrorCode::OutOfOrderSequenceNumber));
    assert_eq!(told(&mut socket).await, (2, TIMED_OUT));
}

/// Each set has its own deadline. The appends the gateway no longer waits for
/// run on and keep their place, and the next set lands behind them.
#[tokio::test]
async fn deadline_answers_in_order_while_appends_run_on() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |config| {
        config.max_produce_wait = Duration::from_millis(300);
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.place(1);
    assert_eq!(told(&mut socket).await, (0, TIMED_OUT));
    assert_eq!(told(&mut socket).await, (1, TIMED_OUT));
    assert_eq!(bridge.times(0, Seen::Ended), 0, "its append runs on");
    bridge.end(2, Ok(()));
    send(&mut socket, [2]).await;
    assert_eq!(told(&mut socket).await, (2, OK));
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    bridge.until(1, Seen::Ended).await;
}

/// A set that is out of time before it has its place keeps its turn: the next
/// one is read, and is handed on behind it.
#[tokio::test]
async fn a_set_out_of_time_before_its_place_is_not_overtaken() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |config| {
        config.max_produce_wait = Duration::from_millis(500);
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    assert_eq!(told(&mut socket).await, (0, TIMED_OUT));
    bridge.stays_away(1).await;
    bridge.place(0);
    bridge.until(1, Seen::Arrived).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// A node that lost its lease and won it again has a new broker, and that one
/// knows nothing of a set that failed on the one before. The gateway does.
#[tokio::test]
async fn a_bridge_swap_between_sets_stays_retryable() {
    let old = Arc::new(Scripted::default());
    let slot = Arc::new(BridgeSlot::new(["events"]));
    slot.install(old.clone());
    let served = serve(slot.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    old.until(0, Seen::Arrived).await;
    slot.install(Arc::new(MemoryBridge::with_topics(["events"])));
    old.place(0);
    old.until(0, Seen::Placed).await;
    send(&mut socket, [1]).await;
    nothing_comes(&mut socket).await;
    old.end(0, Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(told(&mut socket).await, (0, ELSEWHERE));
    assert_eq!(told(&mut socket).await, (1, ELSEWHERE));
    assert_eq!(old.times(1, Seen::Arrived), 0, "the new bridge judged it");
    send(&mut socket, [0, 1]).await;
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// A node serves through a slot, which has to pass on what its bridge says.
#[tokio::test]
async fn a_bridge_in_a_slot_gives_places_too() {
    let bridge = Arc::new(Scripted::default());
    let slot = Arc::new(BridgeSlot::new(["events"]));
    slot.install(bridge.clone());
    let served = serve(slot, |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.until(1, Seen::Arrived).await;
    assert_eq!(bridge.times(0, Seen::Ended), 0);
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// What is in the backend at shutdown is answered, in order. A set that was
/// read and not handed on is not started: no bridge call begins after the
/// gateway has closed.
#[tokio::test]
async fn shutdown_answers_what_was_read_and_reads_no_more() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |config| {
        config.drain_timeout = PATIENCE;
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1, 2]).await;
    bridge.place(0);
    bridge.until(1, Seen::Arrived).await;
    tokio::time::sleep(A_MOMENT).await;
    served.stop.send(true).unwrap();
    tokio::time::sleep(A_MOMENT).await;
    bridge.place(1);
    bridge.end(1, Ok(()));
    bridge.until(1, Seen::Ended).await;
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
    is_closed(&mut socket).await;
    assert_eq!(bridge.times(2, Seen::Arrived), 0);
    tokio::time::timeout(PATIENCE, served.serving)
        .await
        .expect("serve returns once the sets are answered")
        .unwrap()
        .unwrap();
}

/// A client that sends its last sets and closes its half of the connection is
/// answered for all of them.
#[tokio::test]
async fn sets_sent_before_the_end_of_the_connection_are_answered() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    socket.shutdown().await.unwrap();
    for first in [0, 1] {
        bridge.place(first);
        bridge.until(first, Seen::Placed).await;
    }
    tokio::time::sleep(A_MOMENT).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
    is_closed(&mut socket).await;
}

/// A connection that is gone leaves its appends behind, and a node that hands
/// its range back waits for every one of them.
#[tokio::test]
async fn a_lost_connection_keeps_its_jobs_counted_for_quiesce() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.until(1, Seen::Arrived).await;
    drop(socket);
    tokio::time::sleep(A_MOMENT).await;
    // Looked at once, so it has counted what is under way.
    let mut quiesced = Box::pin(served.handle.quiesce(|_| {}));
    assert!(futures::poll!(quiesced.as_mut()).is_pending());
    bridge.end(0, Ok(()));
    bridge.until(0, Seen::Ended).await;
    tokio::time::sleep(A_MOMENT).await;
    assert!(
        futures::poll!(quiesced.as_mut()).is_pending(),
        "one set is still in the bridge"
    );
    bridge.end(1, Ok(()));
    let quiesced = tokio::time::timeout(PATIENCE, quiesced).await.unwrap();
    assert_eq!(quiesced.in_flight, 2);
}

/// A client that lost its connection sends its sets again on a new one. They
/// queue behind the ones the old connection left in the backend.
#[tokio::test]
async fn a_retry_on_a_new_connection_queues_behind_the_old_sets() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut lost = served.connect().await;
    send(&mut lost, [0]).await;
    bridge.until(0, Seen::Arrived).await;
    drop(lost);
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    tokio::time::sleep(A_MOMENT).await;
    assert_eq!(bridge.times(0, Seen::Arrived), 1, "the first has no place");
    bridge.place(0);
    bridge.until_times(0, Seen::Arrived, 2).await;
    assert_eq!(
        bridge.script.lock().unwrap().seen,
        [(0, Seen::Arrived), (0, Seen::Placed), (0, Seen::Arrived)],
        "the first has its place before the retry comes"
    );
    bridge.end(0, Ok(()));
    bridge.until(0, Seen::Ended).await;
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
}

/// No more sets of a connection are in the backend than the operator allowed.
#[tokio::test]
async fn the_request_limit_of_a_connection_holds() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |config| config.max_in_flight_produce = 2).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1, 2]).await;
    bridge.place(0);
    bridge.place(1);
    bridge.until(1, Seen::Placed).await;
    bridge.stays_away(2).await;
    bridge.end(0, Ok(()));
    bridge.until(2, Seen::Arrived).await;
    bridge.end(1, Ok(()));
    bridge.end(2, Ok(()));
    for first in [0, 1, 2] {
        assert_eq!(told(&mut socket).await, (first, OK));
    }
}

/// The requests a connection has under way are no larger, together, than one
/// frame may be: what a connection can make the gateway hold does not grow
/// with the limit.
#[tokio::test]
async fn the_byte_limit_of_a_connection_holds() {
    let bridge = Arc::new(Scripted::default());
    let one = set(0).len();
    let served = serve(bridge.clone(), |config| {
        config.max_frame_bytes = one + one / 2;
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    bridge.stays_away(1).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// Every set beside another one takes a permit that all connections share. A
/// connection that gets none waits for its own sets and goes on one at a time,
/// and the wait is counted once.
#[tokio::test]
async fn the_process_limit_holds_and_leaves_every_connection_one_set() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let all = u32::try_from(MAX_EXTRA_PRODUCES).unwrap();
    let taken = Arc::clone(&served.extra_produces)
        .acquire_many_owned(all)
        .await
        .unwrap();
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1, 2]).await;
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    bridge.stays_away(1).await;
    assert_eq!(served.refusals.produces_waited(), 1);
    bridge.end(0, Ok(()));
    bridge.place(1);
    bridge.until(1, Seen::Placed).await;
    drop(taken);
    bridge.end(1, Ok(()));
    bridge.end(2, Ok(()));
    for first in [0, 1, 2] {
        assert_eq!(told(&mut socket).await, (first, OK));
    }
}

/// The permit belongs to the append, not to the answer: a set the gateway gave
/// up on still holds its thread, and so its permit.
#[tokio::test]
async fn a_set_out_of_time_keeps_its_permit_until_its_append_ends() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |config| {
        config.max_produce_wait = Duration::from_millis(300);
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.place(1);
    assert_eq!(told(&mut socket).await, (0, TIMED_OUT));
    assert_eq!(told(&mut socket).await, (1, TIMED_OUT));
    assert_eq!(
        served.extra_produces.available_permits(),
        MAX_EXTRA_PRODUCES - 1
    );
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    let deadline = Instant::now() + PATIENCE;
    while served.extra_produces.available_permits() < MAX_EXTRA_PRODUCES {
        assert!(Instant::now() < deadline, "the permit came back");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A request of another kind is served when nothing is under way, as it always
/// was: a fetch after a produce sees what was produced.
#[tokio::test]
async fn a_non_produce_request_drains_the_pipeline_first() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    let fetch = request(1, 4, 50, &fetch_body(4, "events", 0, 0, 0));
    socket.write_all(&fetch).await.unwrap();
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    tokio::time::sleep(A_MOMENT).await;
    assert_eq!(bridge.script.lock().unwrap().fetches, 0);
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    let (correlation, body) = next_answer(&mut socket).await;
    assert_eq!(correlation, 50);
    assert_eq!(read_fetch(&body, 4).0, ErrorCode::OffsetOutOfRange.as_i16());
}

/// Without sequences the log cannot tell a set that is sent again from a new
/// one, and could not refuse one that overtook another.
#[tokio::test]
async fn a_set_without_a_producer_goes_alone() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    let plain = set_of(&batch_bytes(&["y"], false), 50);
    socket.write_all(&plain).await.unwrap();
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    bridge.stays_away(-1).await;
    bridge.end(0, Ok(()));
    bridge.until(-1, Seen::Arrived).await;
    send(&mut socket, [1]).await;
    bridge.place(-1);
    bridge.stays_away(1).await;
    bridge.end(-1, Ok(()));
    bridge.end(1, Ok(()));
    for expected in [(0, OK), (50, OK), (1, OK)] {
        assert_eq!(told(&mut socket).await, expected);
    }
}

/// A request with one set of producer 7 for each of two partitions. This gateway
/// leads the first of them.
fn of_two_partitions(correlation: i32, first: i32) -> Vec<u8> {
    let mut e = Encoder::new();
    e.nullable_string(None);
    e.i16(-1);
    e.i32(TIMEOUT_MS);
    e.array_len(1);
    e.string("events");
    e.array_len(2);
    for partition in [0, 1] {
        e.i32(partition);
        e.nullable_bytes(Some(&sequenced_batch_bytes(&["x"], 7, 0, first)));
    }
    request(0, 8, correlation, &e.into_vec())
}

/// The sets of one request have one deadline and are appended in turn, so a
/// request with several partitions goes by itself: after the sets before it are
/// done, and the next set comes after it is. Each partition has its own answer.
#[tokio::test]
async fn a_request_for_two_partitions_goes_alone() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    socket.write_all(&of_two_partitions(50, 1)).await.unwrap();
    send(&mut socket, [2]).await;
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    bridge.stays_away(1).await;
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    bridge.until(1, Seen::Arrived).await;
    bridge.place(1);
    bridge.until(1, Seen::Placed).await;
    bridge.stays_away(2).await;
    bridge.end(1, Ok(()));
    bridge.end(2, Ok(()));
    let (correlation, body) = next_answer(&mut socket).await;
    assert_eq!(correlation, 50);
    let mut d = Decoder::new(&body);
    d.array_len("topics").unwrap();
    d.string("topic").unwrap();
    assert_eq!(d.array_len("partitions").unwrap(), Some(2));
    let codes = [0, 1].map(|partition| {
        assert_eq!(d.i32("index").unwrap(), partition);
        let code = d.i16("error").unwrap();
        for field in ["base", "append_time", "log_start"] {
            d.i64(field).unwrap();
        }
        d.array_len("record_errors").unwrap();
        d.nullable_string("message").unwrap();
        code
    });
    let not_there = ErrorCode::UnknownTopicOrPartition.as_i16();
    assert_eq!(codes, [OK, not_there]);
    assert_eq!(told(&mut socket).await, (2, OK));
}

/// A set with `acks=0` ends the connection, as it does with one request at a
/// time: after the sets before it are answered, and neither it nor anything
/// behind it reaches the backend.
#[tokio::test]
async fn an_unacknowledged_set_waits_for_the_ones_before_it_and_ends_the_connection() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    let records = sequenced_batch_bytes(&["x"], 7, 0, 2);
    let unacknowledged = produce_body_within("events", 0, 0, None, &records, TIMEOUT_MS);
    let unacknowledged = request(0, 8, 2, &unacknowledged);
    socket.write_all(&unacknowledged).await.unwrap();
    send(&mut socket, [3]).await;
    for first in [0, 1] {
        bridge.place(first);
        bridge.until(first, Seen::Placed).await;
    }
    bridge.stays_away(3).await;
    nothing_comes(&mut socket).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
    // A close with a request still unread can reach the client as a reset.
    let mut byte = [0_u8; 1];
    let closed = tokio::time::timeout(PATIENCE, socket.read(&mut byte))
        .await
        .expect("the connection is closed");
    assert!(matches!(closed, Ok(0) | Err(_)), "answered: {closed:?}");
    for first in [2, 3] {
        assert_eq!(bridge.times(first, Seen::Arrived), 0, "set {first}");
    }
}

/// The log's sequences do not begin again at 0 after the highest that Kafka has.
/// The set that would pass it is refused for good and never handed on, also while
/// the sets before it are under way. Those keep their places and their answers.
#[tokio::test]
async fn a_set_past_the_highest_sequence_is_refused_behind_the_ones_under_way() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(bridge.clone(), |_| {}).await;
    let mut socket = served.connect().await;
    let last = i32::MAX;
    send(&mut socket, [last - 2, last - 1, last]).await;
    for first in [last - 2, last - 1] {
        bridge.place(first);
        bridge.until(first, Seen::Placed).await;
    }
    bridge.stays_away(last).await;
    nothing_comes(&mut socket).await;
    bridge.end(last - 1, Ok(()));
    bridge.end(last - 2, Ok(()));
    assert_eq!(told(&mut socket).await, (last - 2, OK));
    assert_eq!(told(&mut socket).await, (last - 1, OK));
    let for_good = ErrorCode::InvalidRecord.as_i16();
    assert_eq!(told(&mut socket).await, (last, for_good));
}

/// A backend that does not say when a set has its place gets one set of a
/// producer at a time.
#[tokio::test]
async fn a_bridge_without_produce_ordered_stays_serial() {
    let bridge = Arc::new(Scripted::default());
    let served = serve(Arc::new(Plain(bridge.clone())), |_| {}).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.until(0, Seen::Placed).await;
    bridge.stays_away(1).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// The default is what it was: a request is answered before the next is read.
#[tokio::test]
async fn one_set_at_a_time_is_the_default() {
    let bridge = Arc::new(Scripted::default());
    let default = GatewayConfig::default().max_in_flight_produce;
    assert_eq!(default, 1);
    let served = serve(bridge.clone(), |config| {
        config.max_in_flight_produce = default;
    })
    .await;
    let mut socket = served.connect().await;
    send(&mut socket, [0, 1]).await;
    bridge.place(0);
    bridge.until(0, Seen::Arrived).await;
    bridge.stays_away(1).await;
    bridge.end(0, Ok(()));
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));
    assert_eq!(told(&mut socket).await, (1, OK));
}

/// A connection with a set in the backend is not idle, however long that
/// takes, nor is one whose frame is on its way. One with neither is closed.
#[tokio::test]
async fn only_a_quiet_connection_is_closed_as_idle() {
    let bridge = Arc::new(Scripted::default());
    let idle = Duration::from_millis(300);
    let served = serve(bridge.clone(), |config| config.idle_timeout = idle).await;
    let mut socket = served.connect().await;
    send(&mut socket, [0]).await;
    bridge.place(0);
    tokio::time::sleep(idle * 2).await;
    bridge.end(0, Ok(()));
    assert_eq!(told(&mut socket).await, (0, OK));

    let frame = set(1);
    let (head, tail) = frame.split_at(20);
    socket.write_all(head).await.unwrap();
    tokio::time::sleep(idle * 2).await;
    socket.write_all(tail).await.unwrap();
    bridge.end(1, Ok(()));
    assert_eq!(told(&mut socket).await, (1, OK));
    is_closed(&mut socket).await;
}

/// The other requests of a client are answered as by a serial session, errors
/// that close the connection included.
#[tokio::test]
async fn requests_that_go_alone_are_answered_as_before() {
    let served = serve(Arc::new(MemoryBridge::with_topics(["events"])), |_| {}).await;
    let mut socket = served.connect().await;
    let versions = exchange(&mut socket, &request(18, 0, 1, &[])).await;
    assert!(versions.is_some());
    // Two sets in one request.
    let records = [
        sequenced_batch_bytes(&["a", "b"], 7, 0, 0),
        sequenced_batch_bytes(&["c"], 7, 0, 2),
    ]
    .concat();
    let reply = exchange(&mut socket, &set_of(&records, 2)).await.unwrap();
    assert_eq!(read_produce(&reply[4..], 8).0, OK);
    send(&mut socket, [3]).await;
    assert_eq!(told(&mut socket).await, (3, OK));
    let unacknowledged = produce_body_within("events", 0, 0, None, &records, TIMEOUT_MS);
    let refused = exchange(&mut socket, &request(0, 8, 4, &unacknowledged)).await;
    assert!(refused.is_none(), "acks=0 closes the connection");
}

/// The last of several sets can end when its producer's entry is gone and a
/// newer set has made another. That one stays, with the sets in line on it.
#[test]
fn a_turn_removes_its_own_entry_only() {
    let order = ProducerOrder::default();
    let key = ("events".to_owned(), 7, 0);
    let newer = Arc::new(Turnstile::default());
    order
        .lock()
        .unwrap()
        .insert(key.clone(), Arc::clone(&newer));
    let in_line = |turnstile: &Arc<Turnstile>| InLine {
        order: Arc::clone(&order),
        key: key.clone(),
        turn: Some(turnstile.wait_turn(turnstile.enter())),
        turnstile: Arc::clone(turnstile),
    };
    drop(in_line(&Arc::new(Turnstile::default())));
    assert!(order.lock().unwrap().contains_key(&key), "not its own");
    drop(in_line(&newer));
    assert!(order.lock().unwrap().is_empty());
}

fn lane(producer_id: i64) -> Lane {
    ("events".to_owned(), 0, producer_id, 0)
}

fn judged(told: &mut Told, producer_id: i64, (first, end): (i64, i64), code: ErrorCode) -> i16 {
    let set = Declared {
        lane: lane(producer_id),
        first,
        end,
    };
    let mut answer = ProducePartitionResponse {
        index: 0,
        error: code,
        base_offset: -1,
        log_append_time_ms: -1,
        log_start_offset: -1,
        error_message: None,
    };
    told.judge(&set, &mut answer);
    answer.error.as_i16()
}

/// A failed set counts until it has landed, or one that ends after it. One that
/// ends before it says nothing about it.
#[test]
fn a_failed_set_explains_later_ones_until_it_has_landed() {
    let out_of_order = ErrorCode::OutOfOrderSequenceNumber;
    let mut told = Told::default();
    judged(&mut told, 7, (20, 30), ErrorCode::NotLeaderOrFollower);
    judged(&mut told, 7, (10, 20), ErrorCode::KafkaStorageError);
    assert_eq!(judged(&mut told, 7, (30, 40), out_of_order), TIMED_OUT);
    assert_eq!(judged(&mut told, 8, (30, 40), out_of_order), OUT_OF_ORDER);
    judged(&mut told, 7, (0, 10), ErrorCode::None);
    assert_eq!(judged(&mut told, 7, (20, 30), out_of_order), TIMED_OUT);
    judged(&mut told, 7, (10, 20), ErrorCode::DuplicateSequenceNumber);
    assert_eq!(judged(&mut told, 7, (30, 40), out_of_order), TIMED_OUT);
    judged(&mut told, 7, (30, 40), ErrorCode::None);
    assert!(told.order.is_empty() && told.failed.is_empty());
    assert_eq!(judged(&mut told, 7, (50, 60), out_of_order), OUT_OF_ORDER);
}

/// A set that was told to come again only for the ones before it explains later
/// ones like any other, and the excuse ends with it. Sent again after those have
/// failed for good, it is out of order, and so is the one behind it.
#[test]
fn a_set_that_was_excused_is_remembered_until_it_is_refused() {
    let out_of_order = ErrorCode::OutOfOrderSequenceNumber;
    let mut told = Told::default();
    judged(&mut told, 7, (0, 10), ErrorCode::NotLeaderOrFollower);
    assert_eq!(judged(&mut told, 7, (10, 20), out_of_order), ELSEWHERE);
    judged(&mut told, 7, (0, 10), ErrorCode::None);
    assert_eq!(judged(&mut told, 7, (20, 30), out_of_order), ELSEWHERE);
    assert_eq!(judged(&mut told, 7, (10, 20), out_of_order), OUT_OF_ORDER);
    assert_eq!(judged(&mut told, 7, (20, 30), out_of_order), OUT_OF_ORDER);
    assert!(told.order.is_empty() && told.failed.is_empty());
}

/// What a connection can make the session remember has an end, whatever it
/// calls its producers and topics.
#[test]
fn what_a_session_remembers_is_bounded() {
    let mut told = Told::default();
    let many = i64::try_from(MAX_TOLD).unwrap() + 10;
    for producer in 0..many {
        judged(&mut told, producer, (0, 1), ErrorCode::RequestTimedOut);
    }
    assert_eq!((told.failed.len(), told.order.len()), (MAX_TOLD, MAX_TOLD));
    assert!(!told.failed.contains_key(&lane(9)), "the oldest went");
    assert!(told.failed.contains_key(&lane(10)));

    let many = i64::try_from(MAX_TOLD_SETS).unwrap() + 10;
    for first in (0..many).rev() {
        judged(&mut told, 0, (first, first + 1), ErrorCode::RequestTimedOut);
    }
    let failed = &told.failed[&lane(0)];
    assert_eq!(failed.len(), MAX_TOLD_SETS);
    assert_eq!(failed.first_key_value().unwrap().0, &0, "the lowest stays");
}

/// An operator who sees a client retry can read why.
#[test]
fn a_changed_answer_is_said_on_the_log() {
    let ((), lines) = logged(|| {
        let mut told = Told::default();
        judged(&mut told, 7, (10, 20), ErrorCode::RequestTimedOut);
        judged(&mut told, 7, (20, 30), ErrorCode::OutOfOrderSequenceNumber);
    });
    let said: Vec<&String> = lines
        .iter()
        .filter(|line| line.contains("an earlier set of this producer failed at sequence 10"))
        .collect();
    assert_eq!(said.len(), 1, "{lines:?}");
    assert!(said[0].starts_with("INFO"), "{said:?}");
}

/// The headers alone name a set, also one of several batches, and bytes that
/// are no batch name none.
#[test]
fn a_set_is_known_by_its_batch_headers() {
    let records = [
        sequenced_batch_bytes(&["a", "b"], 7, 3, 40),
        sequenced_batch_bytes(&["c"], 7, 3, 42),
    ]
    .concat();
    assert_eq!(declared_set(&records), Some(((7, 3), 40, 43)));
    assert_eq!(declared_set(&batch_bytes(&["a"], false)), None);
    assert_eq!(declared_set(&records[..60]), None);
    assert_eq!(declared_set(&[]), None);
    assert_eq!(declared_set(&[0xff; 200]), None);
}
