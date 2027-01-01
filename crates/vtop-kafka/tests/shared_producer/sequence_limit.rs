//! A Kafka client numbers its records of a partition from 0 to 2,147,483,647 and
//! then from 0 again. The log counts on, so the gateway refuses the set that
//! reaches the last number. The client has sent more sets behind that one by then,
//! and they begin at 0.
//!
//! No test can write so many records. Here each replica's log is opened with what
//! retention leaves of a range that had them: an empty segment, and beside it the
//! file with the last sequences of each producer. Three records go through the
//! log's writer, it rolls, and retention removes their segment. Then the sequences
//! in that file are raised, and the oldest record is taken out of the retry window
//! ([`renumber`]). The number of records is all that is made up.

use super::*;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use vtop_log::RetentionPolicy;

/// The last number of a client, and the first that the gateway refuses.
const LAST: u64 = i32::MAX as u64;
/// Records of producer 7 that retention removed. Their offsets are spent.
const REMOVED: u64 = 3;

/// Raises the sequences in the file that a range is opened with, so that the
/// next one of its only producer is `next`. Of so many records the retry window has
/// forgotten the oldest, so the first one goes.
fn renumber(dir: &Path, next: u64) {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|name| name == "producers"))
        .collect();
    let path = files.pop().expect("the file of the last segment");
    assert!(files.is_empty(), "{files:?}");
    let mut bytes = std::fs::read(&path).unwrap();

    let u32_at = |bytes: &[u8], at: usize| {
        u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
    };
    // A magic, a version, and an epoch for each producer.
    let mut at = 8 + 2;
    at += 4 + u32_at(&bytes, at) * (16 + 8);
    assert_eq!(u32_at(&bytes, at), 1, "producers");
    at += 4 + 16 + 8;
    let raise = |bytes: &mut [u8], at: usize| {
        let sequence = u64::from_be_bytes(bytes[at..at + 8].try_into().unwrap());
        assert!(sequence < REMOVED);
        bytes[at..at + 8].copy_from_slice(&(sequence + next - REMOVED).to_be_bytes());
    };
    // Its latest sequence, its first, how many records, and the remembered ones.
    raise(&mut bytes, at);
    raise(&mut bytes, at + 8);
    at += 8 + 8 + 8;
    let remembered = u32_at(&bytes, at);
    assert_eq!(remembered as u64, REMOVED);
    bytes[at..at + 4].copy_from_slice(&(REMOVED as u32 - 1).to_be_bytes());
    at += 4;
    let one = 8 + 8 + 32;
    bytes.drain(at..at + one);
    for _ in 1..remembered {
        raise(&mut bytes, at);
        at += one;
    }
    assert_eq!(at, bytes.len());
    std::fs::write(path, bytes).unwrap();
}

/// A cluster that holds what retention left of producer 7, whose next record has
/// the sequence `next`.
fn cluster_at(format: Format, groups: Option<GroupCommitConfig>, next: u64) -> Cluster {
    cluster_over(format, 4096, groups, |dir, range, log| {
        let elsewhere = tempfile::tempdir().unwrap();
        let epochs = ProducerEpochJournal::open(elsewhere.path().join("epochs")).unwrap();
        let broker = Arc::new(LocalBroker::new(log, epochs, range.clone(), EPOCH).unwrap());
        let config = NativeBridgeConfig {
            topic: TOPIC.to_owned(),
            producer_id: PRODUCER,
            durability: Durability::LocalFsync,
            fetch_max_records: 1024,
            max_append_records: 4096,
            max_append_bytes: 4 << 20,
        };
        let bridge = NativeBridge::new(broker, config).unwrap();
        let removed = batch(&["removed"; REMOVED as usize]);
        bridge.produce(TOPIC, &[removed], producer_7(0)).unwrap();
        drop(bridge);

        let mut log = SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the log");
        log.roll_minting().unwrap();
        let end = log.next_offset();
        let nothing = RetentionPolicy { max_total_bytes: 0 };
        log.retain(&nothing, end).unwrap();
        assert!(log.sealed().is_empty());
        drop(log);
        renumber(dir.path(), next);
        SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the log")
    })
}

/// A cluster whose replicas all have the log of a follower of `c`: that one took
/// over and brought the others to its state.
fn led_by_a_follower(c: &Cluster, format: Format, groups: Option<GroupCommitConfig>) -> Cluster {
    cluster_over(format, 4096, groups, |dir, _, log| {
        drop(log);
        for file in std::fs::read_dir(dir.path()).unwrap() {
            std::fs::remove_file(file.unwrap().path()).unwrap();
        }
        for file in std::fs::read_dir(c._dirs[1].path()).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), dir.path().join(file.file_name())).unwrap();
        }
        SegmentSet::open_in(&Env::real(), dir.path())
            .unwrap()
            .expect("the log")
    })
}

/// A client's connection to the gateway, with several requests under way.
struct Client {
    socket: TcpStream,
    under_way: usize,
}

impl Client {
    fn of(addr: SocketAddr) -> Self {
        let socket = TcpStream::connect(addr).unwrap();
        let soon = Some(Duration::from_secs(30));
        socket.set_read_timeout(soon).unwrap();
        Self {
            socket,
            under_way: 0,
        }
    }

    /// A Produce v8 of producer 7 for partition 0.
    fn sends(&mut self, epoch: i16, first_sequence: u64, values: &[&str]) {
        let first_sequence = i32::try_from(first_sequence).unwrap();
        let records = RecordBatch::encode(0, 7, epoch, first_sequence, &batch(values).records);
        let mut e = vtop_kafka::Encoder::new();
        e.i16(0);
        e.i16(8);
        e.i32(0);
        e.string("a client");
        e.nullable_string(None);
        e.i16(-1);
        e.i32(20_000);
        e.array_len(1);
        e.string(TOPIC);
        e.array_len(1);
        e.i32(0);
        e.nullable_bytes(Some(&records));
        let request = e.into_vec();
        let mut frame = (request.len() as i32).to_be_bytes().to_vec();
        frame.extend(request);
        self.socket.write_all(&frame).unwrap();
        self.under_way += 1;
    }

    /// What each request under way is told, in their order: the offset of its
    /// first record, or why it was refused.
    fn hears(&mut self) -> Vec<Result<i64, i16>> {
        let answers = 0..std::mem::take(&mut self.under_way);
        answers
            .map(|_| {
                let mut len = [0_u8; 4];
                self.socket.read_exact(&mut len).expect("an answer");
                let mut answer = vec![0_u8; i32::from_be_bytes(len) as usize];
                self.socket.read_exact(&mut answer).unwrap();
                // Before the code: a correlation id, one topic, its name, one
                // partition, and its index.
                let at = 4 + 4 + 2 + TOPIC.len() + 4 + 4;
                let code = i16::from_be_bytes(answer[at..at + 2].try_into().unwrap());
                let offset = i64::from_be_bytes(answer[at + 2..at + 10].try_into().unwrap());
                if code == 0 {
                    Ok(offset)
                } else {
                    Err(code)
                }
            })
            .collect()
    }
}

/// Both log formats, with one produce request of a connection in the broker at a
/// time and with five (#596).
fn formats_and_requests() -> impl Iterator<Item = (Format, Option<GroupCommitConfig>, usize)> {
    [1, 5].into_iter().flat_map(|at_once| {
        [
            (Format::V1, None, at_once),
            (Format::V2, Some(groups()), at_once),
        ]
    })
}

const REFUSED: Result<i64, i16> = Err(ErrorCode::InvalidRecord as i16);
const AGAIN: Result<i64, i16> = Err(ErrorCode::RequestTimedOut as i16);

/// What is in the log, from the first offset that retention left.
fn kept(c: &Cluster) -> Vec<String> {
    let fetched = c.bridge.fetch(TOPIC, REMOVED as i64, 1 << 20).unwrap();
    common::values(&fetched.records)
}

/// A client has five sets under way when it reaches the last number, as both big
/// clients do. The set that reaches it is refused for good. Those behind it begin at
/// 0 and are not in the log, so they are told to come again. They do so under the
/// next epoch, and then the log has each of them once, in their order.
///
/// Red when the log's "below the retry window" is passed on for them: that means
/// "delivered" to a client, and their records are lost.
#[test]
fn sets_that_count_from_0_again_are_not_called_delivered() {
    for (format, groups, at_once) in formats_and_requests() {
        let c = cluster_at(format, groups, LAST - 2);
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut client = Client::of(addr);
        client.sends(0, LAST - 2, &["a", "b"]);
        client.sends(0, LAST, &["c"]);
        client.sends(0, 0, &["d", "e"]);
        client.sends(0, 2, &["f"]);
        client.sends(0, 3, &["g"]);
        let told = client.hears();
        assert_eq!(
            told,
            [Ok(3), REFUSED, AGAIN, AGAIN, AGAIN],
            "{format:?}, {at_once} at once"
        );
        assert_eq!(kept(&c), ["a", "b"], "{format:?}, {at_once} at once");

        client.sends(1, 0, &["d", "e"]);
        client.sends(1, 2, &["f"]);
        client.sends(1, 3, &["g"]);
        assert_eq!(
            client.hears(),
            [Ok(5), Ok(7), Ok(8)],
            "{format:?}, {at_once} at once"
        );
        assert_eq!(
            kept(&c),
            ["a", "b", "d", "e", "f", "g"],
            "{format:?}, {at_once} at once"
        );
    }
}

/// The set that reaches the last number can end there, or go past it. The next
/// one then begins at 0, or some numbers on.
///
/// Red as above.
#[test]
fn the_set_behind_the_last_number_is_told_to_come_again_wherever_it_begins() {
    let sets = [(LAST - 2, 3, 0), (LAST - 1, 3, 1), (LAST, 4_000, 3_999)];
    let cases = [1, 5].map(|at_once| sets.map(|set| (set, at_once)));
    for ((first, records, next), at_once) in cases.into_iter().flatten() {
        let c = cluster_at(Format::V2, None, first - 1);
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut client = Client::of(addr);
        client.sends(0, first - 1, &["the last one taken"]);
        client.sends(0, first, &vec!["refused"; records]);
        client.sends(0, next, &["behind it"]);
        assert_eq!(
            client.hears(),
            [Ok(3), REFUSED, AGAIN],
            "from {first}, {at_once} at once"
        );
        assert_eq!(
            kept(&c),
            ["the last one taken"],
            "from {first}, {at_once} at once"
        );
    }
}

/// A set that was sent before the last number was reached, and comes again after
/// it, is still told that it is in the log: with its offset, and without one if it
/// is too old for the retry window.
///
/// Red when every set below the window is told to come again: a client would send
/// one that was delivered until it gives it up as failed.
#[test]
fn an_old_set_is_still_called_delivered_when_the_numbers_are_used_up() {
    let delivered = Err(ErrorCode::DuplicateSequenceNumber.as_i16());
    for (format, groups, at_once) in formats_and_requests() {
        let c = cluster_at(format, groups, LAST - 2);
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut client = Client::of(addr);
        client.sends(0, LAST - 2, &["a", "b"]);
        client.sends(0, LAST, &["c"]);
        client.sends(0, 0, &["d"]);
        client.sends(0, LAST - 2, &["a", "b"]);
        client.sends(0, LAST - 2 - REMOVED, &["removed"]);
        let told = client.hears();
        assert_eq!(
            told,
            [Ok(3), REFUSED, AGAIN, Ok(3), delivered],
            "{format:?}, {at_once} at once"
        );
        assert_eq!(kept(&c), ["a", "b"], "{format:?}, {at_once} at once");
    }
}

/// The set before the last number misses its quorum, and the client has sent
/// sets behind it that begin at 0. Both are told to come again. The sets that begin
/// at 0 are lower, but they do not hold the older one back: it lands, and then they
/// do, under the next epoch.
#[test]
fn a_set_that_counts_from_0_again_does_not_hold_back_the_one_that_failed_before_it() {
    for (format, groups, at_once) in formats_and_requests() {
        let what = format!("{format:?}, {at_once} at once");
        let c = cluster_at(format, groups, LAST - 2);
        let (addr, _runtime) = gateway_with(c.bridge.clone(), None, at_once);
        let mut client = Client::of(addr);
        c.next_rounds([Round::Lost]);
        client.sends(0, LAST - 2, &["a", "b"]);
        client.sends(0, LAST, &["c"]);
        client.sends(0, 0, &["d", "e"]);
        client.sends(0, 2, &["f"]);
        assert_eq!(client.hears(), [AGAIN, REFUSED, AGAIN, AGAIN], "{what}");

        client.sends(0, LAST - 2, &["a", "b"]);
        assert_eq!(client.hears(), [Ok(3)], "{what}");
        client.sends(1, 0, &["d", "e"]);
        client.sends(1, 2, &["f"]);
        assert_eq!(client.hears(), [Ok(5), Ok(7)], "{what}");
        assert_eq!(kept(&c), ["a", "b", "d", "e", "f"], "{what}");
    }
}

/// The set that begins at 0 comes to a leader that was started again, or to
/// another one, and the one before it was refused by the leader before. It has an
/// old mark, and more records behind that than the retry window holds. At first no
/// majority answers. Then one does, and the log's word is final.
///
/// Red as above, once the majority is there.
#[test]
fn another_leader_does_not_call_a_set_that_counts_from_0_again_delivered() {
    const SETS: u64 = 17;
    let first = LAST - SETS * 4_096;
    for (format, groups) in [(Format::V1, None), (Format::V2, Some(groups()))] {
        let c = cluster_at(format, groups.clone(), first);
        for set in (0..SETS).map(|n| n * 4_096) {
            let told = c.produce_as(&["x"; 4_096], producer_7(first + set));
            assert_eq!(told, Ok((REMOVED + set) as i64), "{format:?}");
        }
        let end = c.log_end();
        assert!(end - REMOVED > PRODUCER_SEQUENCE_WINDOW);
        let promoted = led_by_a_follower(&c, format, groups.clone());
        let restarted = c.killed_and_started(groups);
        for (c, what) in [(promoted, "promoted"), (restarted, "restarted")] {
            let mark = || c.broker.cluster_committed().unwrap().get();
            assert_eq!(mark(), REMOVED, "{format:?} {what}: where the log begins");
            c.next_rounds([Round::Lost]);
            for committed in [REMOVED, end, end] {
                let told = c.produce_as(&["b"], producer_7(0));
                assert_eq!(told, Err(ErrorCode::RequestTimedOut), "{format:?} {what}");
                assert_eq!(mark(), committed, "{format:?} {what}");
                assert_eq!(c.log_end(), end, "{format:?} {what}");
            }
            let under_a_new_epoch = producer_7(0).map(|client| Sequenced {
                producer_epoch: 1,
                ..client
            });
            let told = c.produce_as(&["b"], under_a_new_epoch);
            assert_eq!(told, Ok(end as i64), "{format:?} {what}");
        }
    }
}
