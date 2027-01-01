//! Idempotent producers against every fault at once (#596): lost rounds, late
//! lease renewals, failed syncs of the leader's log, deadlines shorter than an
//! append, a small queue, and connections that are dropped.
//!
//! The clients are written here, and not stock ones, because a stock client
//! hides what it was told, and starts over under a new identity where this one
//! has to fail the test. Each does what its model does after a failure, as far
//! as that decides which set reaches the broker when.
//!
//! What the log must hold is checked against what was sent: every record of
//! each producer once, in its order. No client may be told that it is out of
//! order, or be told to retry for ever. The faults are drawn from a seed; the
//! timing of the threads is not, so a seed that failed may have to be repeated.

use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::AtomicU64;
use vtop_log::env::{DirEntryInfo, OpenMode, RealStorage, Storage, StorageFile};

const PRODUCERS: i64 = 3;
const RECORDS: usize = 300;
/// Without a set acknowledged for this long, a producer is stuck.
const STUCK: Duration = Duration::from_secs(40);

/// Whether the next sync fails, and how many did.
#[derive(Default)]
struct Fault {
    next: AtomicBool,
    failed: AtomicU64,
    /// Those of a commit marker, while the records were synced on another thread.
    of_a_marker: AtomicU64,
}

/// A disk whose next sync fails when it is told to.
struct Flaky {
    disk: RealStorage,
    fault: Arc<Fault>,
}

struct FlakyFile {
    file: Box<dyn StorageFile>,
    fault: Arc<Fault>,
}

fn sync_may_pass(fault: &Fault) -> io::Result<()> {
    if fault.next.swap(false, Ordering::SeqCst) {
        fault.failed.fetch_add(1, Ordering::SeqCst);
        if std::thread::current().name() == Some("commit-marker") {
            fault.of_a_marker.fetch_add(1, Ordering::SeqCst);
        }
        return Err(io::Error::other("this sync was told to fail"));
    }
    Ok(())
}

impl Read for FlakyFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Write for FlakyFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.file.write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for FlakyFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}

impl StorageFile for FlakyFile {
    fn sync_data(&mut self) -> io::Result<()> {
        sync_may_pass(&self.fault)?;
        self.file.sync_data()
    }
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
}

impl Storage for Flaky {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        Ok(Box::new(FlakyFile {
            file: self.disk.open(path, mode)?,
            fault: Arc::clone(&self.fault),
        }))
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.disk.read(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.disk.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.disk.exists(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.disk.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        sync_may_pass(&self.fault)?;
        self.disk.sync_dir(path)
    }
}

/// The same numbers for the same seed.
struct Dice(u64);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % sides
    }

    fn millis(&mut self, from: u64, below: u64) -> Duration {
        Duration::from_millis(from + self.roll(below - from))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Model {
    /// A set that is sent again goes only when it is the lowest unanswered one,
    /// so the failed sets go one at a time. New sets wait while a failed one
    /// has yet to be sent, and not for its answer. This is the rule of the
    /// client's `RecordAccumulator.shouldStopDrainBatchesForPartition`.
    Java,
    /// After a failure nothing is sent until every answer is there, and then
    /// all of it again in order. A set that lands stands for the ones before
    /// it that wait to be sent again.
    Librdkafka,
}

/// One producer, with up to five sets on the wire.
struct Client {
    addr: SocketAddr,
    id: i64,
    model: Model,
    /// It drops its connection now and then.
    drops: bool,
    dice: Dice,
    sets: BTreeMap<i32, Vec<String>>,
    /// Not sent yet.
    fresh: VecDeque<i32>,
    /// To be sent again.
    again: BTreeSet<i32>,
    /// By correlation id, in the order they were sent.
    under_way: VecDeque<(i32, i32)>,
    draining: bool,
    correlation: i32,
    /// What led to the last progress, and what came right after it.
    history: VecDeque<String>,
    since_progress: usize,
}

impl Client {
    fn new(addr: SocketAddr, id: i64, model: Model, drops: bool, mut dice: Dice) -> Self {
        let mut sets = BTreeMap::new();
        let mut first = 0;
        while first < RECORDS {
            // Up to 6 records, and an append takes 4: some sets are split.
            let count = (1 + dice.roll(6) as usize).min(RECORDS - first);
            let values = (first..first + count).map(|i| record(id, i)).collect();
            sets.insert(i32::try_from(first).unwrap(), values);
            first += count;
        }
        Self {
            addr,
            id,
            model,
            drops,
            dice,
            fresh: sets.keys().copied().collect(),
            sets,
            again: BTreeSet::new(),
            under_way: VecDeque::new(),
            draining: false,
            correlation: 0,
            history: VecDeque::new(),
            since_progress: 0,
        }
    }

    fn note(&mut self, line: String) {
        if self.since_progress < 60 {
            self.history.push_back(line);
            self.since_progress += 1;
        }
        if self.history.len() > 120 {
            self.history.pop_front();
        }
    }

    fn next_to_send(&self) -> Option<i32> {
        if self.under_way.len() >= 5 || (self.draining && !self.under_way.is_empty()) {
            return None;
        }
        let Some(again) = self.again.first().copied() else {
            return self.fresh.front().copied();
        };
        let first_under_way = self.under_way.iter().map(|(_, first)| *first).min();
        let waits = self.model == Model::Java && first_under_way.is_some_and(|f| f < again);
        (!waits).then_some(again)
    }

    fn request(&mut self, first: i32) -> Vec<u8> {
        let values: Vec<&str> = self.sets[&first].iter().map(String::as_str).collect();
        let who = Sequenced {
            producer_id: self.id,
            producer_epoch: 0,
            first_sequence: first,
        };
        let timeout_ms = [30, 200, 5_000, 5_000][self.dice.roll(4) as usize];
        self.correlation += 1;
        produce_frame(self.correlation, who, &batch(&values), timeout_ms)
    }

    /// Sends everything, until every set is acknowledged.
    fn run(mut self) {
        let mut progress = Instant::now();
        while !(self.fresh.is_empty() && self.again.is_empty() && self.under_way.is_empty()) {
            self.again
                .extend(self.under_way.drain(..).map(|(_, first)| first));
            self.note("connects".to_owned());
            // An error is a connection that is over, and the next one goes on.
            let _ = self.talk(&mut progress);
        }
    }

    fn talk(&mut self, progress: &mut Instant) -> io::Result<()> {
        let mut socket = TcpStream::connect(self.addr).expect("the gateway listens");
        socket.set_nodelay(true)?;
        socket.set_read_timeout(Some(Duration::from_millis(1)))?;
        let mut heard: Vec<u8> = Vec::new();
        while !(self.fresh.is_empty() && self.again.is_empty() && self.under_way.is_empty()) {
            assert!(
                progress.elapsed() < STUCK,
                "{:?} producer {} is told to retry for ever; again {:?}, under way {:?}, \
                 history {:#?}",
                self.model,
                self.id,
                self.again,
                self.under_way,
                self.history
            );
            self.send_what_may_go(&mut socket)?;
            let mut buffer = [0_u8; 4096];
            match socket.read(&mut buffer) {
                Ok(0) => return Ok(()),
                Ok(read) => heard.extend_from_slice(&buffer[..read]),
                Err(error) => match error.kind() {
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => {}
                    _ => return Err(error),
                },
            }
            while let Some(len) = heard.first_chunk() {
                let end = 4 + usize::try_from(i32::from_be_bytes(*len)).unwrap();
                if heard.len() < end {
                    break;
                }
                let frame: Vec<u8> = heard.drain(..end).collect();
                self.hear(&frame[4..], progress);
            }
        }
        Ok(())
    }

    fn send_what_may_go(&mut self, socket: &mut TcpStream) -> io::Result<()> {
        while let Some(first) = self.next_to_send() {
            self.draining = false;
            if !self.again.remove(&first) {
                self.fresh.pop_front();
            }
            let frame = self.request(first);
            self.note(format!("sends {first} as {}", self.correlation));
            self.under_way.push_back((self.correlation, first));
            if self.drops && self.dice.roll(60) == 0 {
                let some = self.dice.roll(frame.len() as u64 + 1) as usize;
                socket.write_all(&frame[..some])?;
                self.note("drops the connection".to_owned());
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            socket.write_all(&frame)?;
            if self.dice.roll(6) == 0 {
                break;
            }
        }
        Ok(())
    }

    fn hear(&mut self, answer: &[u8], progress: &mut Instant) {
        let (correlation, code, _) = produce_answer(answer);
        let (expected, first) = self.under_way.pop_front().expect("nothing was asked");
        assert_eq!(correlation, expected, "the answers changed their order");
        self.note(format!("{first} ({correlation}) is told {code}"));
        let is = |one: ErrorCode| code == one.as_i16();
        if is(ErrorCode::None) || is(ErrorCode::DuplicateSequenceNumber) {
            *progress = Instant::now();
            self.since_progress = 0;
            if self.model == Model::Librdkafka {
                self.again.retain(|waiting| *waiting > first);
            }
        } else if is(ErrorCode::RequestTimedOut)
            || is(ErrorCode::NotLeaderOrFollower)
            || is(ErrorCode::KafkaStorageError)
        {
            self.again.insert(first);
            self.draining = self.model == Model::Librdkafka;
            std::thread::sleep(self.dice.millis(0, 4));
        } else {
            panic!(
                "{:?} producer {}: set {first} is told {code}; again {:?}, under way {:?}, \
                 history {:#?}",
                self.model, self.id, self.again, self.under_way, self.history
            );
        }
    }
}

fn record(id: i64, index: usize) -> String {
    format!("{id}-{index:05}")
}

/// One sync that fails, or a renewal that is late for some milliseconds, again
/// and again until `done`.
fn trouble(meta: &MetaFencingEpoch, fault: &Fault, done: &AtomicBool, mut dice: Dice) {
    while !done.load(Ordering::SeqCst) {
        std::thread::sleep(dice.millis(20, 80));
        if dice.roll(3) == 0 {
            fault.next.store(true, Ordering::SeqCst);
        } else {
            asked_for_the_lease(meta, 14);
            std::thread::sleep(dice.millis(1, 16));
            asked_for_the_lease(meta, 0);
        }
    }
    fault.next.store(false, Ordering::SeqCst);
}

fn storm(seed: u64, model: Model, format: Format, drops: bool, max_in_flight: usize) -> u64 {
    let what = format!(
        "seed {seed}, {model:?}, {format:?}, connections dropped: {drops}, {max_in_flight} at once"
    );
    let mut dice = Dice::new(seed);
    let fault = Arc::new(Fault::default());
    let disk = Env {
        storage: Arc::new(Flaky {
            disk: RealStorage,
            fault: Arc::clone(&fault),
        }),
        ..Env::real()
    };
    // Seven sets fill the queue, and a group takes two or so of them.
    let small = GroupCommitConfig {
        max_records: 8,
        max_pending_requests: 7,
        ..groups()
    };
    let c = cluster(format, 4).started_on(&disk, Some(small), 4);
    c.rounds.resends.store(true, Ordering::SeqCst);
    c.next_rounds((0..20_000).map(|_| match dice.roll(12) {
        0 => Round::Lost,
        1..=5 => {
            let pause = dice.millis(0, 6);
            Round::Then(Box::new(move || std::thread::sleep(pause)))
        }
        _ => Round::Reached,
    }));
    let (addr, _runtime) = gateway_with(c.bridge.clone(), None, max_in_flight);
    let done = AtomicBool::new(false);
    let ended: Vec<_> = std::thread::scope(|threads| {
        threads.spawn(|| trouble(&c.meta, &fault, &done, Dice::new(seed + 1_000_003)));
        let clients: Vec<_> = (0..PRODUCERS)
            .map(|id| {
                let dice = Dice::new(seed * 31 + id as u64 + 7);
                let client = Client::new(addr, id, model, drops, dice);
                threads.spawn(move || client.run())
            })
            .collect();
        let ended = clients.into_iter().map(|client| client.join()).collect();
        done.store(true, Ordering::SeqCst);
        ended
    });
    assert!(
        ended.iter().all(Result::is_ok),
        "{what}: a producer could not go on, as it says above"
    );

    let log = c.read();
    for id in 0..PRODUCERS {
        let prefix = format!("{id}-");
        let its: Vec<&String> = log.iter().filter(|v| v.starts_with(&prefix)).collect();
        let sent: Vec<String> = (0..RECORDS).map(|i| record(id, i)).collect();
        assert!(
            its.iter().copied().eq(&sent),
            "{what}: producer {id} has {} records in the log: {its:?}",
            its.len()
        );
    }
    let commits = c.broker.group_commit().unwrap().metrics();
    println!(
        "{what}: {} requests in {} groups, {} of them overlapped, {} syncs failed, {} of a marker",
        commits.requests_total(),
        commits.commits_total(),
        commits.overlapped_total(),
        fault.failed.load(Ordering::SeqCst),
        fault.of_a_marker.load(Ordering::SeqCst)
    );
    fault.failed.load(Ordering::SeqCst)
}

/// Both log formats, with and without connections that are dropped.
/// `VTOP_STORM_SEED` starts from another seed.
fn storms(model: Model, max_in_flight: usize) {
    let seed = std::env::var("VTOP_STORM_SEED")
        .map_or(1, |seed| seed.parse().expect("VTOP_STORM_SEED is a number"));
    let mut failed = 0;
    for (i, (format, drops)) in [
        (Format::V1, false),
        (Format::V1, true),
        (Format::V2, false),
        (Format::V2, true),
    ]
    .into_iter()
    .enumerate()
    {
        failed += storm(seed + i as u64, model, format, drops, max_in_flight);
    }
    // One storm alone can be over before a sync was told to fail.
    assert!(failed > 0, "no sync failed in any of the storms");
}

#[test]
fn producers_like_java_keep_their_order_in_a_storm_of_faults() {
    storms(Model::Java, 5);
}

#[test]
fn producers_like_librdkafka_keep_their_order_in_a_storm_of_faults() {
    storms(Model::Librdkafka, 5);
}

#[test]
fn producers_one_set_at_a_time_keep_their_order_in_a_storm_of_faults() {
    storms(Model::Java, 1);
    storms(Model::Librdkafka, 1);
}
