//! What the engine holds of a Kafka source with more partitions than fit.

use super::*;
use crate::engine::read_memory::{HoldNews, MemoryHold};
use vtop_adapters::base::{held_bytes, ReplayRange, SourceReadOutcome};

const BUDGET: usize = 20_000;

/// A topic of many partitions with a backlog, read the way the Kafka client
/// hands it out: a few records of one partition, then of the next, going on in
/// the next pass where the last one ended.
#[derive(Default)]
struct Partitions {
    /// Per partition, how many records it has. All are of `size` bytes.
    logs: Vec<i64>,
    size: usize,
    /// How many records of one partition come in a row.
    in_a_row: i64,
    next: Vec<i64>,
    committed: Vec<i64>,
    /// Partitions that hand nothing over for now: their leader is away.
    away: std::ops::Range<usize>,
    /// Where a window that is read again ends.
    until: HashMap<usize, i64>,
    turn: usize,
    room: Option<usize>,
    /// Whether the engine said that another pass follows the next one.
    follows: bool,
    seen: Arc<Seen>,
}

/// What the engine asked of it.
#[derive(Default)]
struct Seen {
    listings: AtomicUsize,
    /// Per pass, its room and what it read.
    passes: std::sync::Mutex<Vec<(Option<usize>, usize)>>,
}

impl Seen {
    fn passes(&self) -> Vec<(Option<usize>, usize)> {
        self.passes.lock().unwrap().clone()
    }
}

fn range(partition: usize, start: i64, end: i64) -> ProgressMarker {
    ProgressMarker::Kafka {
        topic: "t".into(),
        partition: i32::try_from(partition).unwrap(),
        start_offset: start,
        end_offset: end,
        consumer_group: "g".into(),
        topic_id: Some("id".into()),
    }
}

fn partition_of(marker: &ProgressMarker) -> usize {
    let partition = crate::rebuild::partition_of(marker).unwrap();
    usize::try_from(partition).unwrap()
}

impl Partitions {
    fn over(logs: &[i64], size: usize, in_a_row: i64) -> Self {
        Self {
            next: vec![0; logs.len()],
            committed: vec![0; logs.len()],
            logs: logs.to_vec(),
            size,
            in_a_row,
            ..Self::default()
        }
    }
}

#[async_trait::async_trait]
impl SourceAdapter for Partitions {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        self.seen.listings.fetch_add(1, Ordering::SeqCst);
        Ok(vec![DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: vtop_core::types::TelemetryFormat::Raw,
        }])
    }

    async fn read_batch_candidates(
        &mut self,
        _source: &DiscoveredSource,
        _max_records: usize,
        _max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        unreachable!("the engine reads all sources in one pass")
    }

    async fn read_all_batch_candidates(
        &mut self,
        _sources: &[DiscoveredSource],
        _max_records: usize,
        _max_bytes: usize,
        _max_wait: Duration,
    ) -> Result<AdapterReadReport, VtopError> {
        self.follows = false;
        let given = self.room.take();
        let room = given.unwrap_or(usize::MAX);
        let from = self.next.clone();
        let (mut read, mut nothing) = (0, 0);
        while read < room && nothing < self.logs.len() {
            let p = self.turn;
            let last = self.until.get(&p).map_or(self.logs[p], |end| end + 1);
            let some = if self.away.contains(&p) {
                0
            } else {
                (last - self.next[p]).min(self.in_a_row)
            };
            nothing = if some == 0 { nothing + 1 } else { 0 };
            for _ in 0..some {
                if read < room {
                    self.next[p] += 1;
                    read += held_bytes(1, self.size);
                }
            }
            if read < room {
                self.turn = (p + 1) % self.logs.len();
            }
        }
        self.seen.passes.lock().unwrap().push((given, read));
        let mut report = AdapterReadReport::nothing();
        let mut reads = Vec::new();
        for (p, (&start, &next)) in from.iter().zip(&self.next).enumerate() {
            if self.until.get(&p) == Some(&(next - 1)) {
                self.until.remove(&p);
            }
            if start < next {
                let record = |n: i64| format!("{n:0>size$}", size = self.size).into_bytes();
                let empty = self.size == 0;
                reads.push(ReadResult {
                    records: (start..next)
                        .map(|n| if empty { Vec::new() } else { record(n) })
                        .collect(),
                    progress_start: range(p, start, start),
                    progress_end: range(p, start, next - 1),
                    first_timestamp: None,
                    last_timestamp: None,
                    verbatim: false,
                });
            }
        }
        report.outcomes.push(SourceReadOutcome {
            source_index: 0,
            result: Ok(reads),
        });
        Ok(report)
    }

    fn limit_next_pass_bytes(&mut self, room: Option<usize>) {
        self.room = room;
    }

    fn another_pass_follows(&mut self) {
        self.follows = true;
    }

    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        let end = i64::try_from(end_position(marker)).unwrap();
        let committed = &mut self.committed[partition_of(marker)];
        *committed = end.max(*committed);
        Ok(())
    }

    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        Some(self.committed[partition_of(marker)].into())
    }

    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.next[partition_of(marker)] = i64::try_from(start_position(marker)).unwrap();
        Ok(())
    }

    fn bound_replays(&mut self, ranges: &[ReplayRange]) -> Vec<bool> {
        for range in ranges {
            let end = i64::try_from(end_position(&range.end)).unwrap() - 1;
            self.until.insert(partition_of(&range.end), end);
        }
        vec![true; ranges.len()]
    }

    fn source_type(&self) -> SourceType {
        SourceType::Kafka
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

/// An engine that may hold [`BUDGET`] bytes, over partitions with `logs`
/// records each.
struct Bounded {
    engine: Engine,
    store: Arc<GatedObjects>,
    seen: Arc<Seen>,
    logs: Vec<i64>,
    size: usize,
    _dir: tempfile::TempDir,
}

impl Bounded {
    async fn new(logs: Vec<i64>, size: usize, in_a_row: i64) -> Self {
        telemetry::init().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = file_config(
            dir.path().join("work").to_str().unwrap(),
            &format!("sqlite://{}", dir.path().join("state.db").display()),
            Vec::new(),
            "mock",
        );
        cfg.sources.file = None;
        cfg.batching.max_bytes = BUDGET / 2;
        cfg.batching.max_concurrent_batches = 2;
        cfg.batching.max_batch_age_seconds = 3_600;
        cfg.batching.source_poll_wait_ms = 20;
        // Far longer than any backlog here takes.
        cfg.batching.idle_poll_interval_ms = 5_000;
        let source = Partitions::over(&logs, size, in_a_row);
        let (seen, store) = (Arc::clone(&source.seen), GatedObjects::new());
        Self {
            engine: Self::engine(cfg, source, &store).await,
            store,
            seen,
            logs,
            size,
            _dir: dir,
        }
    }

    async fn engine(cfg: VtopConfig, source: Partitions, store: &Arc<GatedObjects>) -> Engine {
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        engine.backend = store.clone();
        engine.adapters.insert(SourceType::Kafka, Box::new(source));
        engine
    }

    /// The next start of the engine, over the same topic, ledger and store.
    async fn next_start(self, in_a_row: i64) -> Self {
        let cfg = self.engine.config.clone();
        drop(self.engine);
        let source = Partitions::over(&self.logs, self.size, in_a_row);
        let seen = Arc::clone(&source.seen);
        let engine = Self::engine(cfg, source, &self.store).await;
        Self {
            engine,
            seen,
            ..self
        }
    }

    fn source(&mut self) -> &mut Partitions {
        let source = self.engine.adapters.get_mut(&SourceType::Kafka).unwrap();
        source.as_any_mut().downcast_mut().unwrap()
    }

    /// Everything there is to read is read and sealed in one cycle, as
    /// `process-once` does and as releases without the bound did.
    async fn without_a_bound(&mut self) {
        let _ = Box::pin(self.engine.run_source(SourceType::Kafka, true)).await;
    }

    /// Cycles until there is nothing left to read, and a stop.
    async fn cycles_to_the_end(&mut self) {
        for _ in 0..20_000 {
            self.cycle().await;
            assert!(self.held() <= BUDGET + held_bytes(1, self.size));
            if self.seen.passes().last().is_some_and(|pass| pass.1 == 0) {
                break;
            }
        }
        self.stop().await;
    }

    /// Runs the engine as `run` does until there is nothing left to read, and
    /// stops it.
    async fn run_to_the_end(&mut self) {
        let (stop, requests) = tokio::sync::mpsc::unbounded_channel();
        let seen = Arc::clone(&self.seen);
        let driver = async {
            while seen.passes().last().is_none_or(|pass| pass.1 > 0) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            stop.send("test-stop").unwrap();
        };
        let both = async { tokio::join!(self.engine.run_until(ChannelShutdown(requests)), driver) };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(30), Box::pin(both))
            .await
            .expect("the loop was idle in the middle of a backlog");
        result.unwrap();
    }

    /// One cycle. A cycle that waits for a store that does not answer is not
    /// one that goes on.
    async fn cycle(&mut self) {
        let cycle = self.engine.run_source(SourceType::Kafka, false);
        let _ = tokio::time::timeout(Duration::from_secs(20), Box::pin(cycle))
            .await
            .expect("the cycle waits for the store");
    }

    /// Everything that is buffered is sealed, as at a stop.
    async fn stop(&mut self) {
        self.engine.shutting_down = true;
        let _ = Box::pin(self.engine.run_source(SourceType::Kafka, true)).await;
    }

    /// What is in memory, counted here and not by the engine.
    fn held(&self) -> usize {
        let buffers = self.engine.pending.values();
        let buffered: usize = buffers.map(|buf| buf.batcher.len()).sum();
        let in_flight: u64 = self
            .engine
            .inflight
            .values()
            .flatten()
            .filter_map(|batch| batch.window.record_count)
            .sum();
        let records = buffered + usize::try_from(in_flight).unwrap();
        records * held_bytes(1, self.size)
    }

    fn in_flight(&self) -> usize {
        self.engine
            .inflight
            .get(&SourceType::Kafka)
            .map_or(0, VecDeque::len)
    }

    /// Per partition, the committed ranges in order.
    async fn committed(&self) -> Vec<Vec<(i64, i64)>> {
        let mut of = vec![Vec::new(); self.logs.len()];
        for row in self.engine.store.list_batches().await.unwrap() {
            if row.state == BatchState::SourceCommitted {
                let start = i64::try_from(start_position(&row.progress_start)).unwrap();
                let end = i64::try_from(end_position(&row.progress_end)).unwrap();
                of[partition_of(&row.progress_end)].push((start, end));
            }
        }
        of.iter_mut().for_each(|ranges| ranges.sort_unstable());
        of
    }

    /// Every record of every partition is committed, once and in order.
    async fn assert_archived_once(&self) {
        for (p, ranges) in self.committed().await.iter().enumerate() {
            let mut at = 0;
            for &(start, end) in ranges {
                assert_eq!(start, at, "partition {p}: {ranges:?}");
                at = end;
            }
            assert_eq!(at, self.logs[p], "partition {p}: {ranges:?}");
        }
    }
}

/// A backlog of many times the budget is read within it, by one record of
/// `size` bytes at most, and is archived whole.
async fn a_backlog_drains_within_the_budget(partitions: usize, records: i64, size: usize) {
    let mut topic = Bounded::new(vec![records; partitions], size, 7).await;
    let backlog = partitions * usize::try_from(records).unwrap() * held_bytes(1, size);
    assert!(backlog > 20 * BUDGET, "precondition");
    let bound = BUDGET + held_bytes(1, size);
    let mut read = 0;
    for _ in 0..20_000 {
        let before = (topic.held(), topic.seen.passes().len());
        topic.cycle().await;
        let passes = topic.seen.passes();
        if passes.len() > before.1 {
            let (room, this) = passes[before.1];
            assert!(room.is_some(), "the pass was not told what it may read");
            assert!(before.0 + this <= bound, "{} held, {this} read", before.0);
            read += this;
            // Not a pass for every small batch that ended.
            assert!(
                this >= BUDGET / 8 || read == backlog,
                "a pass for {this} bytes"
            );
        }
        assert!(topic.held() <= bound, "{} bytes held", topic.held());
        if read == backlog {
            break;
        }
    }
    assert_eq!(read, backlog, "the backlog was not read to its end");
    topic.stop().await;
    topic.assert_archived_once().await;
}

#[tokio::test]
async fn a_backlog_of_many_partitions_is_read_within_the_budget() {
    a_backlog_drains_within_the_budget(40, 100, 100).await;
}

/// Records without a payload cost memory too.
#[tokio::test]
async fn a_backlog_of_tombstones_is_read_within_the_budget() {
    a_backlog_drains_within_the_budget(40, 200, 0).await;
}

/// Behind a store that takes nothing reading stops, whatever is still to come.
/// Topics are not listed either, other sources have their turn, and the
/// operator is told once. When the store answers, everything is archived.
#[tokio::test]
async fn reading_stops_behind_a_store_that_takes_nothing_and_goes_on_after_it() {
    let (logs, _guard) = CapturedLogs::start_at(tracing::Level::INFO);
    let said = |what: &str| logs.lines().iter().filter(|l| l.contains(what)).count();
    let mut topic = Bounded::new(vec![100; 40], 100, 7).await;
    let gate = topic.store.gate("");
    assert!(!topic.engine.is_reading_held(&SourceType::Kafka));
    topic.cycle().await;
    assert!(topic.engine.is_reading_held(&SourceType::Kafka));
    let (listings, passes) = (
        topic.seen.listings.load(Ordering::SeqCst),
        topic.seen.passes().len(),
    );
    for _ in 0..10 {
        topic.cycle().await;
        // It would be left for the pass of a stop, which has to give every
        // topic its turn.
        assert!(!topic.source().follows, "said of a pass that is not made");
    }
    assert_eq!(topic.seen.passes().len(), passes, "it read on");
    assert_eq!(topic.seen.listings.load(Ordering::SeqCst), listings);
    assert_eq!(topic.in_flight(), 3, "the pipeline is kept full, no more");
    assert_eq!(said("reading is held for memory"), 1);
    assert_eq!(said("budget_bytes=20000"), 1);
    assert_eq!(said("reading is no longer held"), 0);

    gate.add_permits(1_000_000);
    topic.cycles_to_the_end().await;
    topic.assert_archived_once().await;
    topic.engine.shutting_down = false;
    topic.cycle().await;
    assert!(!topic.engine.is_reading_held(&SourceType::Kafka));
    assert_eq!(
        said("reading is held for memory"),
        1,
        "not for each time it is held"
    );
    assert_eq!(said("reading is no longer held"), 1);
}

/// The largest buffers are sealed, and only as many as it takes: a quiet
/// partition does not get an object of a few records because others are busy.
#[tokio::test]
async fn the_largest_buffers_are_sealed_and_the_small_ones_wait() {
    let mut topic = Bounded::new(vec![4, 4, 4, 4, 4, 60, 80], 100, 100).await;
    for _ in 0..100 {
        topic.cycle().await;
        if topic.committed().await[6].last() == Some(&(0, 42)) && topic.in_flight() == 0 {
            break;
        }
    }
    let committed = topic.committed().await;
    assert_eq!(committed[5], [(0, 60)]);
    assert_eq!(committed[6].first(), Some(&(0, 42)));
    assert!(committed[..5].iter().all(Vec::is_empty), "{committed:?}");
}

/// With an upload width of 1 a cycle seals one buffer and, with a quick store,
/// settles it too: nothing was read and nothing is on the wire. Taken for an
/// idle cycle, each object of the backlog cost `idle_poll_interval_ms`.
#[tokio::test]
async fn a_cycle_that_reads_nothing_because_it_is_held_is_not_idle() {
    let mut topic = Bounded::new(vec![20; 40], 100, 7).await;
    topic.engine.config.batching.max_concurrent_batches = 1;
    topic.engine.config.batching.max_bytes = BUDGET;
    topic.run_to_the_end().await;
    let objects: usize = topic.committed().await.iter().map(Vec::len).sum();
    assert!(objects > 40, "it was never held: {objects} objects");
    topic.assert_archived_once().await;
}

/// How many windows were given up as rebuilds, line by line.
fn released(logs: &CapturedLogs) -> Vec<usize> {
    let of = |line: &String| {
        let (_, count) = line
            .split_once("replay_window_released")?
            .1
            .split_once("windows=")?;
        let end = count.find(|c: char| !c.is_ascii_digit())?;
        count[..end].parse().ok()
    };
    logs.lines().iter().filter_map(of).collect()
}

/// A window that failed is read again as first cut and not sealed before its
/// end (#626). With more of them begun than the budget holds, the memory was
/// full of what could not be sealed: the engine would never read again. As
/// many as it takes are given up together, in one line.
async fn assert_released_and_archived(topic: &Bounded, logs: &CapturedLogs, cut: (i64, i64)) {
    topic.assert_archived_once().await;
    let released = released(logs);
    let windows: usize = released.iter().sum();
    assert!((1..topic.logs.len()).contains(&windows), "{released:?}");
    // From 7/8 of the budget to half of it in one step.
    let least = (BUDGET * 3 / 8) / (usize::try_from(cut.1).unwrap() * held_bytes(1, topic.size));
    assert!(released.iter().all(|&n| n > least), "{released:?}");
    // Only what was released is cut in another place than at first.
    let committed = topic.committed().await;
    let as_first_cut = committed.iter().filter(|cuts| **cuts == [cut]).count();
    assert!(as_first_cut >= topic.logs.len() - windows, "{committed:?}");
}

/// A release without the bound left a window of each partition behind.
#[tokio::test]
async fn windows_of_a_release_without_the_bound_are_read_again_at_a_start() {
    let (logs, _guard) = CapturedLogs::start();
    let mut before = Bounded::new(vec![20; 40], 100, 20).await;
    for _ in 0..40 {
        before.store.refuse_once("");
    }
    before.without_a_bound().await;
    assert!(before.committed().await.iter().all(Vec::is_empty));
    assert!(released(&logs).is_empty());

    let mut topic = before.next_start(2).await;
    topic.run_to_the_end().await;
    assert_released_and_archived(&topic, &logs, (0, 20)).await;
}

/// The budget never changed, and no window is larger than it: in an outage
/// that takes the partitions in turn, what failed adds up.
#[tokio::test]
async fn windows_that_failed_in_turn_are_read_again_together() {
    let (logs, _guard) = CapturedLogs::start();
    let mut topic = Bounded::new(vec![30; 8], 100, 30).await;
    for away in [4..8, 0..4] {
        topic.source().away = away;
        for _ in 0..4 {
            topic.store.refuse_once("");
        }
        topic.without_a_bound().await;
        assert!(topic.held() == 0, "all of them failed");
    }
    assert!(topic.committed().await.iter().all(Vec::is_empty));

    topic.source().away = 0..0;
    topic.source().in_a_row = 2;
    topic.cycles_to_the_end().await;
    assert_released_and_archived(&topic, &logs, (0, 30)).await;
}

/// The operator is told when reading is first held, every ten minutes while it
/// goes on, and when it is over: also in an engine that lets go above half the
/// budget each time and never falls below it.
#[test]
fn a_hold_is_told_again_while_it_goes_on() {
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    let mut hold = MemoryHold::default();
    let secs = Duration::from_secs;
    assert_eq!(hold.observe(99, 100, at(0)), None);
    assert_eq!(hold.observe(100, 100, at(1)), Some(HoldNews::Held(secs(0))));
    for second in 2..601 {
        let held = if second % 2 == 0 { 60 } else { 100 };
        assert_eq!(hold.observe(held, 100, at(second)), None, "{second}");
    }
    let told = hold.observe(100, 100, at(601));
    assert_eq!(told, Some(HoldNews::Held(secs(600))));
    // It lets go at 60 of 100 and is not held again.
    assert_eq!(hold.observe(60, 100, at(1_200)), None);
    let told = hold.observe(60, 100, at(1_201));
    assert_eq!(told, Some(HoldNews::Over(secs(1_200))));
    assert_eq!(hold.observe(60, 100, at(9_000)), None);

    // A run that ends below half the budget, and one soon after, not told of.
    assert!(hold.observe(100, 100, at(9_001)).is_some());
    let told = hold.observe(49, 100, at(9_011));
    assert_eq!(told, Some(HoldNews::Over(secs(10))));
    assert_eq!(hold.observe(100, 100, at(9_012)), None);
    assert_eq!(hold.observe(49, 100, at(9_013)), None);
}

/// A stop while reading is held archives what is buffered and reads nothing
/// more; one that comes while there is room keeps to it.
#[tokio::test]
async fn a_stop_does_not_read_past_the_budget() {
    let mut topic = Bounded::new(vec![100; 40], 100, 7).await;
    let gate = topic.store.gate("");
    topic.cycle().await;
    assert!(topic.engine.is_reading_held(&SourceType::Kafka));
    let passes = topic.seen.passes().len();
    gate.add_permits(1_000_000);
    topic.stop().await;
    assert_eq!(topic.seen.passes().len(), passes, "the stop read on");
    assert_eq!(topic.held(), 0);

    let mut topic = Bounded::new(vec![100; 40], 100, 7).await;
    topic.stop().await;
    let read = topic.seen.passes()[0].1;
    assert!((BUDGET..BUDGET + 200).contains(&read), "{read}");
    assert_eq!(topic.held(), 0);
}

/// A store that asks for fewer requests at once (#102) does not get more and
/// smaller objects for it.
#[tokio::test]
async fn a_narrower_width_does_not_shrink_the_budget() {
    let mut topic = Bounded::new(vec![1], 100, 1).await;
    topic.engine.config.batching.adaptive_width.enabled = true;
    topic.engine.width.observe_cycle(true);
    assert_eq!(topic.engine.upload_width(), 1);
    assert_eq!(topic.engine.memory_budget(), BUDGET);
}
