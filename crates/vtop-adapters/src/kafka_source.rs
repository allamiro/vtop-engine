//! Kafka source adapter (rdkafka, manual offset management).
//!
//! Auto-commit is ALWAYS disabled. The engine commits offsets only after a
//! batch reaches `VERIFIED`. By default a batch never mixes partitions: one
//! batch = one topic + one partition + one offset range.

use crate::base::{
    AdapterReadReport, DiscoveredSource, ReadResult, SourceAdapter, SourceReadOutcome,
    SourceRetentionLoss,
};
use crate::open_transactions::Open;
use crate::stepped_over::Counted;
use crate::unreadable::{from_the_group, is_partition_error, Change, Probe};
use crate::warn_limit::WarnLimiter;
use async_trait::async_trait;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use rdkafka::message::{Headers, Message};
use rdkafka::metadata::Metadata;
use rdkafka::topic_partition_list::TopicPartitionList;
use rdkafka::Offset;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};
use vtop_core::config::KafkaSourceConfig;
use vtop_core::errors::VtopError;
use vtop_core::types::{ProgressMarker, SourceType, TelemetryFormat};

/// Turn the lookup of the password environment variable into either the password
/// or a precise configuration error.
///
/// A referenced-but-missing secret is a configuration error, never a silent
/// fallback to no password. The two failure modes are distinguished so an
/// operator is not told "not set" when the variable IS set but unreadable.
/// Only the variable NAME ever appears in a message - never the value.
///
/// Kept pure (the lookup is passed in) so both branches are unit-testable
/// without mutating the process environment: `std::env::set_var` is unsound
/// while other tests and Tokio runtimes run concurrently in the same binary.
fn require_password_env(
    env_name: &str,
    looked_up: Result<String, std::env::VarError>,
) -> Result<String, VtopError> {
    require_secret_env("sasl_password_env", "the password", env_name, looked_up)
}

/// [`require_password_env`] for any setting that names a secret's variable
/// (`setting`), the secret described as `what` ("the password").
fn require_secret_env(
    setting: &str,
    what: &str,
    env_name: &str,
    looked_up: Result<String, std::env::VarError>,
) -> Result<String, VtopError> {
    match looked_up {
        Ok(pw) => Ok(pw),
        Err(std::env::VarError::NotPresent) => Err(VtopError::Config(format!(
            "{setting} names ${env_name}, but that environment variable is not set; \
             refusing to connect without {what}"
        ))),
        Err(std::env::VarError::NotUnicode(_)) => Err(VtopError::Config(format!(
            "{setting} names ${env_name}, but its value is not valid Unicode; \
             refusing to connect without a usable {}",
            what.trim_start_matches("the ")
        ))),
    }
}

/// How long a watermark query may take before the check is skipped.
///
/// Bounded because it runs on a read path, and an unbounded network call there
/// is the mistake #374 was made of. Skipping is the right failure: a broker
/// that will not answer has not lost records, it has declined to say.
const WATERMARK_TIMEOUT_SECONDS: u64 = 5;

/// The least time each leader gets to answer when several are asked in turn
/// (`list_offsets_by_leader`): enough for a connection and one question.
const LEADER_SHARE: Duration = Duration::from_secs(1);

/// The time one pass may spend, in all, asking the low watermarks of the
/// partitions that have a replay cut (#626, review of PR 3): one query's
/// timeout, not one per partition. The partitions not reached are asked
/// first by the next pass.
const CUT_CHECK_BUDGET: Duration = Duration::from_secs(WATERMARK_TIMEOUT_SECONDS);

/// Why a range is not rebuilt as it was first cut.
const LOG_MOVED_PAST: &str = "the partition's log no longer holds the range (retention or \
                              compaction moved past it); what the client had fetched of it before \
                              can still be archived";

/// How often the retention check runs. Retention moves on the scale of hours;
/// a minute is free and keeps a broker round trip off the per-pass path.
const RETENTION_CHECK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// The same when the group coordinator did not say where the group stands.
const RETENTION_CHECK_RETRY: Duration = Duration::from_secs(10);

/// Where a rewind to `start_offset` should actually land.
///
/// The committed frontier is the offset the partition is committed through. A
/// rewind below it would re-read, and re-archive, what was committed, and
/// recovery asks for exactly that on every restart for a ledger row that a
/// later batch has long since superseded. So a rewind never moves below the
/// committed frontier, the same rule the file and spool adapters apply to
/// their committed byte. When the frontier is not known the requested start is
/// used unchanged.
///
/// The frontier does not show that everything below it is archived: v0.11.0 to
/// v0.12.10 could commit past a range they lost. `vtopctl audit-coverage` tells.
fn clamp_rewind(start_offset: i64, frontier: Option<i64>) -> i64 {
    frontier.map_or(start_offset, |committed| start_offset.max(committed))
}

/// The committed frontier a rewind is clamped to (#614).
///
/// `known` is what the ledger recorded for this partition and group, or what
/// this process committed since it started. When it is there the broker has no
/// say: the group's committed offset is written by any engine that reaches
/// `commit_progress`, including one whose claim on the batch has moved on, and
/// Kafka cannot refuse it (the adapter reads with `assign()`, so the commit
/// carries no group generation). A stale commit that lands AHEAD of a range
/// recovery is about to re-read would clamp that rewind past the range, and
/// the range would never be archived: the clamp must come from the fenced
/// ledger, not from the broker.
///
/// `group_at_first` is the group's committed offset as the broker answered it
/// for the FIRST rewind of a partition the ledger does not know. It is not
/// asked for again: a stale commit made since would raise the clamp past the
/// range being re-read (review of #614 - recovery rewinds every range twice).
///
/// Where an earlier rewind landed is in neither. It is no commit: with two
/// failed batches of one partition, the upper one handed back first, taking
/// its landing for the frontier kept the lower one from ever being read again.
fn rewind_frontier(known: Option<i64>, group_at_first: Option<i64>) -> Option<i64> {
    known.or(group_at_first)
}

/// Records that retention removed between where this cursor wanted to resume
/// and the oldest offset the broker still holds (#361).
///
/// The comparison is against the partition's LOW WATERMARK, read from the
/// broker, and not against anything inferred from delivered offsets. A jump in
/// what arrives is not evidence: compaction produces one, a recreated topic
/// produces one, and a first assignment produces one — none of them is data
/// lost, and a heuristic that cannot tell them apart would cry wolf until it
/// was ignored.
///
/// `None` for a partition with no committed cursor. Nothing has been read, so
/// nothing can have been missed, and reporting a "gap" the size of the whole
/// topic on first assignment is the fastest way to make this signal useless.
/// The cuts (#626: last offset -> first offset of a window being rebuilt) a
/// partition can no longer complete: the log starts above the next offset the
/// window still needs, because retention or compaction moved past it. `next`
/// is the offset this process reads next, if it has one. A cut the read has
/// already passed is not this check's: the pass forgets it.
fn expired_cuts(
    cuts: &BTreeMap<i64, i64>,
    next: Option<i64>,
    low_watermark: i64,
) -> Vec<(i64, i64)> {
    cuts.iter()
        .filter(|&(&end, &start)| {
            let from = next.map_or(start, |n| n.max(start));
            from <= end && low_watermark > from
        })
        .map(|(&end, &start)| (end, start))
        .collect()
}

/// One round of low-watermark queries over `keys` (#626, review of PR 3),
/// starting at `start_at` and wrapping, under ONE deadline `budget` away:
/// each query gets `per_query` or what is left of the round, whichever is
/// less, and the round stops when the deadline passes. So partitions whose
/// leaders do not answer cost the pass at most `budget`, however many there
/// are, and the poll that follows is not held up behind them. Returns the
/// answers and where the next round starts (after the last key asked), so
/// every key is asked in turn.
fn watermark_round<K: Clone>(
    keys: &[K],
    start_at: usize,
    budget: Duration,
    per_query: Duration,
    mut query: impl FnMut(&K, Duration) -> Option<i64>,
) -> (Vec<(K, i64)>, usize) {
    let n = keys.len();
    if n == 0 {
        return (Vec::new(), 0);
    }
    let deadline = Instant::now() + budget;
    let mut found = Vec::new();
    let mut asked = 0;
    while asked < n {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let key = &keys[(start_at + asked) % n];
        asked += 1;
        let timeout = per_query.min(deadline.saturating_duration_since(now));
        if let Some(low) = query(key, timeout) {
            found.push((key.clone(), low));
        }
    }
    (found, (start_at + asked) % n)
}

fn retention_gap(desired_offset: Option<i64>, low_watermark: i64) -> Option<u64> {
    let desired = desired_offset?;
    // A NEGATIVE OFFSET IS A SENTINEL, NOT A POSITION. librdkafka spells
    // Beginning, End, Stored and Invalid as negative numbers, and subtracting
    // one from a watermark produces a gap out of nothing — the first draft of
    // this claimed to handle that in a comment and did not, which a standalone
    // check of the arithmetic caught before CI did.
    if desired < 0 {
        return None;
    }
    if desired >= low_watermark {
        return None;
    }
    // Saturating for the same reason: the subtraction must not be able to
    // wrap, however absurd its inputs.
    Some(low_watermark.saturating_sub(desired).max(0) as u64)
}

/// The portion of a retention gap that has NOT been counted before (#361).
///
/// The periodic check re-observes a gap for as long as the cursor stays
/// behind the low watermark, and a counter fed the full gap on every
/// observation would double-count the same lost records once a minute —
/// `counted` holds the offsets that were counted already, so only the others
/// are new.
///
/// The warn line deliberately still reports the FULL current gap: an
/// operator deciding where to resume needs the whole distance, while a
/// monotonic counter needs each record counted exactly once. Two questions,
/// two numbers.
fn newly_lost(desired_offset: Option<i64>, low_watermark: i64, counted: Option<&Counted>) -> u64 {
    // No gap at all (caught up, sentinel offset, or no cursor) counts
    // nothing, whatever was reported before.
    let (Some(desired), Some(gap)) = (desired_offset, retention_gap(desired_offset, low_watermark))
    else {
        return 0;
    };
    counted.map_or(gap, |counted| counted.missing(desired, low_watermark))
}

/// Build the rdkafka [`ClientConfig`]. Auto-commit is forced to `false`
/// regardless of the input config. Secrets are read from the environment, not
/// logged.
///
/// Fails if the config NAMES a password environment variable that is not set.
/// Silently skipping it would start the engine unauthenticated when the operator
/// explicitly asked for SASL - a downgrade that looks like a working connection
/// until the broker rejects it, or worse, accepts it.
pub fn build_client_config(cfg: &KafkaSourceConfig) -> Result<ClientConfig, VtopError> {
    let mut cc = ClientConfig::new();
    cc.set("bootstrap.servers", cfg.bootstrap_servers.join(","));
    cc.set("group.id", &cfg.consumer_group);
    // The engine NEVER uses Kafka auto-commit.
    cc.set("enable.auto.commit", "false");
    // What the client does when an offset it was given is not in the log. Under
    // `latest` the engine finds each partition's start itself (`start_unplaced`),
    // so that is only a position retention has passed: at the end of the log
    // the client would skip every record that is still there.
    let reset = if resets_to_latest(&cfg.auto_offset_reset) {
        "earliest"
    } else {
        cfg.auto_offset_reset.as_str()
    };
    cc.set("auto.offset.reset", reset);
    // Off by default in librdkafka, on in Kafka's own client: without it a
    // batch that was damaged on the broker's disk is archived as it is, and
    // verified against its damaged copy.
    cc.set("check.crcs", "true");

    if let Some(sp) = &cfg.security_protocol {
        cc.set("security.protocol", sp);
    }
    if let Some(m) = &cfg.sasl_mechanism {
        cc.set("sasl.mechanism", m);
    }
    if let Some(u) = &cfg.sasl_username {
        cc.set("sasl.username", u);
    }
    if let Some(env_name) = &cfg.sasl_password_env {
        let pw = require_password_env(env_name, std::env::var(env_name))?;
        cc.set("sasl.password", pw); // value never logged
    }
    if let Some(ca) = &cfg.ssl_ca_location {
        cc.set("ssl.ca.location", ca);
    }
    // Mutual TLS (#721): the client certificate and its key, checked as a
    // pair over TLS here too, for a caller that did not load the config
    // through `VtopConfig::validate`.
    cfg.validate_mutual_tls()?;
    if let Some(cert) = &cfg.ssl_certificate_location {
        cc.set("ssl.certificate.location", cert);
    }
    if let Some(key) = &cfg.ssl_key_location {
        cc.set("ssl.key.location", key);
    }
    if let Some(env_name) = &cfg.ssl_key_password_env {
        let pw = require_secret_env(
            "ssl_key_password_env",
            "the client key's passphrase",
            env_name,
            std::env::var(env_name),
        )?;
        cc.set("ssl.key.password", pw); // value never logged
    }
    Ok(cc)
}

#[derive(Debug, Clone, Default)]
struct PartitionCursor {
    /// Highest offset read into memory this session (`None` = nothing read yet).
    last_read_offset: Option<i64>,
    /// Where the partition resumes while nothing was read this session
    /// (`None` = no position yet): a commit, the ledger's resume point, a
    /// pinned start, or where a rewind landed. So it is no proof that
    /// anything is committed; `known_committed` is.
    committed_offset: Option<i64>,
    /// A rewind, or the start at the beginning of a recreated topic, put the
    /// partition at `committed_offset`. While nothing was read since
    /// (`last_read_offset` is `None`), the range from there on is still to be
    /// read.
    rewound: bool,
}

/// Records accumulated for one (topic, partition) during a poll pass.
#[derive(Debug)]
struct PartAcc {
    records: Vec<Vec<u8>>,
    start_offset: i64,
    end_offset: i64,
    /// Earliest and latest message timestamp (ms) among the kept records, for
    /// the batch's event-time range (#559). Producer timestamps arrive out of
    /// order, so these are a minimum and a maximum, not the first and last.
    min_ts_ms: Option<i64>,
    max_ts_ms: Option<i64>,
}

/// Record/byte usage of one topic during a poll pass.
#[derive(Debug, Default)]
struct TopicUsage {
    records: usize,
    bytes: usize,
}

/// Demultiplexes one poll pass over MANY topics into per-(topic, partition)
/// accumulators, with the `max_records` / `max_bytes` budgets enforced PER
/// TOPIC — that is the trait contract ("per-source budgets"), and it is what
/// bounds memory: an aggregate budget would let one busy topic consume the
/// whole topic-count multiple (29 topics x 100 MiB = ~2.9 GiB in one unit).
///
/// Topics are identified by their INDEX into the pass's source slice, not by
/// name: the poll loop handles every message, and a `String` key would mean an
/// allocation per message on the read-throughput path. The caller resolves
/// names to indices once via its topic map and back again during demux.
///
/// A message pushed to a topic that is already at budget is REJECTED, not
/// truncated: cursors advance only over kept records, so rejected offsets are
/// simply re-read on the next pass. Rejection is monotonic within a pass (a
/// full topic never becomes un-full), so a partition's kept offsets are always
/// contiguous.
///
/// Kept free of rdkafka types so the demux/budget logic is unit-testable
/// without a broker.
#[derive(Debug)]
struct MultiTopicAcc {
    parts: HashMap<(usize, i32), PartAcc>,
    /// Per partition, the last offset a window being rebuilt may hold (#626):
    /// offsets above it are rejected without counting against the topic's
    /// budget, and read again by the next pass as the next window.
    until: HashMap<(usize, i32), i64>,
    /// Partitions whose first delivered offset this pass was already above
    /// their `until`: the log no longer holds the recorded range (retention
    /// or compaction moved past it), so the bound is dropped and the read
    /// goes on as before.
    unreachable: Vec<(usize, i32, i64)>,
    usage: Vec<TopicUsage>,
    full: Vec<bool>,
    full_topics: usize,
    total_records: usize,
    max_records: usize,
    max_bytes: usize,
}

impl MultiTopicAcc {
    fn new(n_topics: usize, max_records: usize, max_bytes: usize) -> Self {
        Self {
            parts: HashMap::new(),
            until: HashMap::new(),
            unreachable: Vec::new(),
            usage: (0..n_topics).map(|_| TopicUsage::default()).collect(),
            full: vec![false; n_topics],
            full_topics: 0,
            total_records: 0,
            max_records,
            max_bytes,
        }
    }

    /// Keep `payload` for `(topic_idx, partition)` unless the topic is at
    /// budget. Returns whether the message was kept.
    fn push(&mut self, topic_idx: usize, partition: i32, offset: i64, payload: Vec<u8>) -> bool {
        if let Some(&until) = self.until.get(&(topic_idx, partition)) {
            if offset > until {
                if self.parts.contains_key(&(topic_idx, partition)) {
                    // Past the end of the window being rebuilt: the next
                    // window's, read again by the next pass. Not counted
                    // against the topic, so other partitions keep reading.
                    return false;
                }
                // Nothing of the range was delivered: the log no longer
                // holds it. Read on as before.
                self.until.remove(&(topic_idx, partition));
                self.unreachable.push((topic_idx, partition, until));
            }
        }
        if self.full[topic_idx] {
            return false;
        }
        let usage = &mut self.usage[topic_idx];
        if usage.records >= self.max_records
            || payload.len() > self.max_bytes.saturating_sub(usage.bytes)
        {
            self.full[topic_idx] = true;
            self.full_topics += 1;
            return false;
        }
        usage.records += 1;
        usage.bytes += payload.len();
        if usage.records >= self.max_records || usage.bytes >= self.max_bytes {
            self.full[topic_idx] = true;
            self.full_topics += 1;
        }
        self.total_records += 1;
        let acc = self
            .parts
            .entry((topic_idx, partition))
            .or_insert_with(|| PartAcc {
                records: Vec::new(),
                start_offset: offset,
                end_offset: offset,
                min_ts_ms: None,
                max_ts_ms: None,
            });
        acc.end_offset = offset;
        acc.records.push(payload);
        true
    }

    /// Fold a KEPT message's timestamp into its partition's event-time range.
    /// A negative value is Kafka's "no timestamp" and is ignored.
    fn note_timestamp(&mut self, topic_idx: usize, partition: i32, ts_ms: i64) {
        if ts_ms < 0 {
            return;
        }
        if let Some(acc) = self.parts.get_mut(&(topic_idx, partition)) {
            acc.min_ts_ms = Some(acc.min_ts_ms.map_or(ts_ms, |m| m.min(ts_ms)));
            acc.max_ts_ms = Some(acc.max_ts_ms.map_or(ts_ms, |m| m.max(ts_ms)));
        }
    }

    /// Whether a partition being rebuilt has reached the last offset its
    /// window may hold (#626).
    fn at_until(&self, topic_idx: usize, partition: i32) -> bool {
        self.until
            .get(&(topic_idx, partition))
            .zip(self.parts.get(&(topic_idx, partition)))
            .is_some_and(|(until, part)| part.end_offset >= *until)
    }

    /// Whether this topic has reached its budget for the pass.
    fn is_full(&self, topic_idx: usize) -> bool {
        self.full[topic_idx]
    }

    /// Discard a topic's accumulated prefix after a source-local failure.
    /// Other topics in the multiplexed pass remain independently returnable.
    fn fail_topic(&mut self, topic_idx: usize) {
        let keys = self
            .parts
            .keys()
            .filter(|(idx, _)| *idx == topic_idx)
            .copied()
            .collect::<Vec<_>>();
        for key in keys {
            self.parts.remove(&key);
        }
        self.total_records = self
            .total_records
            .saturating_sub(self.usage[topic_idx].records);
        self.usage[topic_idx] = TopicUsage::default();
        if !self.full[topic_idx] {
            self.full[topic_idx] = true;
            self.full_topics += 1;
        }
    }

    /// Leave out what was read of one partition, as if it had delivered
    /// nothing.
    fn discard(&mut self, topic_idx: usize, partition: i32) {
        let of_it = (topic_idx, partition);
        if let Some(part) = self.parts.remove(&of_it) {
            self.total_records -= part.records.len();
        }
        self.unreachable.retain(|&(idx, p, _)| (idx, p) != of_it);
    }

    /// True once every one of the `assigned_topics` topics that can receive
    /// messages has reached its budget — the pass has nothing left to gain
    /// from polling.
    fn all_full(&self, assigned_topics: usize) -> bool {
        assigned_topics > 0 && self.full_topics >= assigned_topics
    }

    /// About what the engine holds if it fills one buffer for each partition
    /// with records like the ones of this pass.
    ///
    /// A buffer is sealed at the same `max_records` and `max_bytes` that end a
    /// topic's part of a pass, so one buffer holds about what the topic gave.
    /// The 64 bytes for each record are what it costs beside its payload.
    fn if_each_partition_is_filled(&self, partitions: &[Vec<i32>]) -> usize {
        let of_topic = |(usage, partitions): (&TopicUsage, &Vec<i32>)| {
            let buffer = usage.bytes.saturating_add(usage.records * 64);
            buffer.saturating_mul(partitions.len())
        };
        let topics = self.usage.iter().zip(partitions).map(of_topic);
        topics.fold(0, usize::saturating_add)
    }

    /// Whether this topic is full, and no other gave a record or failed.
    fn is_full_alone(&self, topic_idx: usize) -> bool {
        self.full[topic_idx]
            && self.full_topics == 1
            && self.parts.keys().all(|(idx, _)| *idx == topic_idx)
    }

    /// Drain into `(topic_idx, partition, acc)` tuples, ordered for
    /// determinism.
    fn into_sorted(self) -> Vec<(usize, i32, PartAcc)> {
        let mut out: Vec<(usize, i32, PartAcc)> = self
            .parts
            .into_iter()
            .map(|((t, p), acc)| (t, p, acc))
            .collect();
        out.sort_by_key(|&(t, p, _)| (t, p));
        out
    }
}

/// Passes in a row an assigned partition must deliver nothing before the
/// stall check looks at it (#623).
///
/// Counted in passes AND in time (`STALL_AFTER`), because neither alone means
/// "the consumer kept asking and got nothing": a pass count alone is reached
/// in under a second with short poll windows, and wall time alone is reached
/// when the engine simply stopped reading for a while (backpressure).
const STALL_PASSES: u32 = 8;

/// How long an assigned partition must deliver nothing before the stall check
/// looks at it (#623). See `STALL_PASSES`.
const STALL_AFTER: Duration = Duration::from_secs(10);

/// How long a pass listens for partitions that look stalled while the client
/// still held records of others (`KafkaSource::listen_for`). The client asks for
/// a partition again up to a second after its queue was full.
const LISTEN_FOR: Duration = Duration::from_millis(1500);

/// How long passes listen one after the other at most. All other partitions are
/// paused meanwhile, and with hundreds that wait it could take minutes until
/// each has given something. What is left then is restarted without it.
const LISTEN_AT_MOST: Duration = Duration::from_secs(10);

/// How long a topic that was paused with its budget full has its turn kept
/// (`KafkaSource::owed`). The client's thread can sleep for a second after the
/// resume. A topic that gives nothing for longer had no more records, or its
/// broker is slow, and does not hold up the others.
const OWED_FOR: Duration = Duration::from_secs(3);

/// How often the starts the group holds as offsets are committed again
/// (`KafkaSource::commit_starts`): a broker forgets the offset of a group
/// without members `offsets.retention.minutes` after its last commit.
const START_RECOMMIT: Duration = Duration::from_secs(600);

/// How soon after its first commit the group's offset is looked at again. Two
/// engines that start together can both find none, and the later commit wins.
const START_LOOK_AGAIN: Duration = Duration::from_secs(10);

/// How soon a start whose commit failed is committed again.
const START_RETRY: Duration = Duration::from_secs(60);

/// What the metadata of a committed start says; the topic's id follows it.
const START_NOTE: &str = "vtop: started here, nothing archived yet; topic id ";

/// The group's committed offset of a partition, as the broker gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupOffset {
    at: i64,
    /// Not the end of a batch, but where an engine began to read under
    /// `latest` (`KafkaSource::commit_starts`). It shows nothing as archived.
    is_start: bool,
    /// The id of the topic that start is of, if it was known.
    topic_id: Option<String>,
}

impl GroupOffset {
    fn new(at: i64, note: &str) -> Self {
        let id = note.strip_prefix(START_NOTE);
        Self {
            at,
            is_start: id.is_some(),
            topic_id: id.filter(|id| !id.is_empty()).map(str::to_owned),
        }
    }

    /// Whether it is a start in another topic than the one that has id `now`.
    fn is_of_another_topic(&self, now: Option<&str>) -> bool {
        let of = self.topic_id.as_deref();
        now.is_some() && of.is_some() && of != now
    }
}

/// A partition that is not assigned yet: since when, and when its start may be
/// asked for again. Without the back-off every pass would wait on the same
/// failing lookups.
#[derive(Debug, Clone, Copy)]
struct LeftOut {
    since: Instant,
    again: Instant,
    /// The lowest end its log was seen to have since, if any.
    end: Option<i64>,
}

/// The most often the stall check asks the broker (#623). It asks only when a
/// partition has been idle for `STALL_PASSES` and `STALL_AFTER`, so a busy
/// consumer never asks at all, and an idle one asks once per interval.
const STALL_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// A run of passes in which one partition delivered nothing.
#[derive(Debug, Clone, Copy)]
struct IdleRun {
    passes: u32,
    since: Instant,
}

/// Per-partition liveness, for finding a partition that has stopped being
/// read while the broker holds records for it (#623).
///
/// The adapter's assignment is sticky, so nothing else re-assigns a partition
/// whose fetcher has died: a fresh assign() happens only when the topic set
/// changes, a record is rejected, or a poll fails. Before this, the only other
/// retry re-assigned EVERY partition after any pass that read nothing while a
/// partition assigned at `Offset::Stored` had not delivered yet. That missed a
/// dead partition while other partitions had traffic, and it could stop the
/// whole consumer: each re-assign restarts every fetcher, the restart does not
/// finish within a short poll window, so that pass also reads nothing, and the
/// next pass re-assigns again, until a restart.
///
/// Kept free of rdkafka types, and the clock is passed in, so the decisions
/// are unit-testable without a broker.
#[derive(Debug, Default)]
struct PartitionLiveness {
    /// Assigned partitions that delivered nothing in the passes since their
    /// last delivery or the last assign().
    idle: HashMap<(String, i32), IdleRun>,
    /// When the stall check last asked the broker.
    last_check: Option<Instant>,
    /// The high watermark at which each partition was last recovered from a
    /// stall, and how many recoveries it has had at that watermark. The first
    /// re-assigns the partition; the second, when the first did not help and
    /// no record has arrived since, rebuilds the consumer, which is what a
    /// restart does (#623: a run of the research benchmark sat at a static
    /// high watermark until a restart). After `MAX_RECOVERIES_PER_HIGH` the
    /// partition is left alone until a new record arrives: it holds records
    /// it cannot deliver (a transaction marker at the end of the log, for
    /// example), not a dead fetcher.
    reassigned_at_high: HashMap<(String, i32), (i64, u8)>,
    /// For a partition that has not delivered since an assign at
    /// `Offset::Stored`, where the group answered that nothing is committed
    /// and `auto.offset.reset` is `latest`: where the fetcher would have
    /// started, which is the end of the log as it was at the assign (review of
    /// #644). The stall check finds it from record timestamps, from the
    /// assign's own time (`end_start_lookup_time`); when the broker cannot
    /// say, nothing is recorded and the next check asks again (a check's own
    /// high watermark is not a start: it would give up every record written
    /// between the assign and that check). A stall re-assigns such a
    /// partition at this offset, never at `Offset::Stored`, which the client
    /// resolves to the beginning of the log if the group has nothing.
    end_baseline: HashMap<(String, i32), i64>,
    /// Wall-clock time (ms since the epoch) of the last assign(), for finding
    /// where a partition assigned at the end of the log started.
    assigned_at_ms: i64,
    /// `STALL_AFTER` unless a live test set another (#792, see
    /// `KafkaSource::hold_off_stall_check_for`). Never set outside tests.
    stall_after: Option<Duration>,
}

impl PartitionLiveness {
    /// A fresh assign() restarts every fetcher, so every idle run starts over,
    /// and a partition assigned at the end of the log starts at a new end.
    fn on_assign(&mut self, assignment: &[(String, i32)]) {
        self.idle.clear();
        self.end_baseline.clear();
        self.reassigned_at_high
            .retain(|key, _| assignment.binary_search(key).is_ok());
        self.assigned_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
    }

    /// Keep only the partitions `keep` names: another log's idle runs,
    /// recoveries and start say nothing about a recreated one.
    fn forget(&mut self, keep: impl Fn(&(String, i32)) -> bool) {
        self.idle.retain(|key, _| keep(key));
        self.reassigned_at_high.retain(|key, _| keep(key));
        self.end_baseline.retain(|key, _| keep(key));
    }

    /// Record where a partition assigned at the end of the log started, unless
    /// already known.
    fn note_baseline(&mut self, key: &(String, i32), start: i64) {
        self.end_baseline.entry(key.clone()).or_insert(start);
    }

    fn has_baseline(&self, key: &(String, i32)) -> bool {
        self.end_baseline.contains_key(key)
    }

    fn baseline(&self, key: &(String, i32)) -> Option<i64> {
        self.end_baseline.get(key).copied()
    }

    /// The offset a due partition would read next: `next` when it is known,
    /// otherwise the end-of-log baseline the start lookup established. With
    /// neither, nothing is known and nothing is decided: the lookup is tried
    /// again at the next check. A check never invents a start (#623, the
    /// flake hunt on #644): taking its own high watermark as one counted every
    /// record written between the assign and that check as before the start,
    /// and a dead fetcher's backlog was given up for good.
    fn next_or_baseline(&self, key: &(String, i32), next: Option<i64>) -> Option<i64> {
        next.or_else(|| self.end_baseline.get(key).copied())
    }

    /// Where a due partition assigned at the end of the log would read next:
    /// the start an earlier lookup established, else what this check's start
    /// lookup answered for it - its first offset since the assign, or `high`
    /// (read BEFORE the lookup) when no record is that new. A failed lookup,
    /// or an answer that omits the partition or carries an error for it,
    /// establishes nothing: the partition stays unresolved and is asked again
    /// at the next check (#623; review of #644).
    fn end_start(
        &mut self,
        key: &(String, i32),
        answer: Option<&HashMap<(String, i32), Option<i64>>>,
        high: i64,
    ) -> Option<i64> {
        if let Some(start) = answer.and_then(|answer| answer.get(key)) {
            self.note_baseline(key, start.unwrap_or(high));
        }
        self.next_or_baseline(key, None)
    }

    /// Record one completed pass over `assigned`, the set given to the last
    /// `on_assign`. A partition progressed only if IT delivered something
    /// (kept or rejected: either way its fetcher is alive). Its topic filling
    /// its budget is not progress: another partition of the topic can fill it
    /// on every pass while this one's fetcher is dead (review of #644), and a
    /// partition that is merely crowded out still has to have records waiting
    /// before the stall check acts on it.
    ///
    /// Delivery also drops the partition's re-assign bookmark and end-of-log
    /// baseline: a partition that reads again is a new case, and a later
    /// stall at the same high watermark must still be recovered.
    ///
    /// Runs on every pass, so it allocates only when a partition starts an
    /// idle run.
    fn record_pass(
        &mut self,
        assigned: &[(String, i32)],
        delivered: impl Fn(&(String, i32)) -> bool,
        now: Instant,
    ) {
        for key in assigned {
            if delivered(key) {
                // Not only when an idle run ends: the stall's own re-assign
                // clears the idle runs, and the first delivery after it is
                // the one that must drop the bookmark.
                self.idle.remove(key);
                if !self.reassigned_at_high.is_empty() {
                    self.reassigned_at_high.remove(key);
                }
                if !self.end_baseline.is_empty() {
                    self.end_baseline.remove(key);
                }
            } else if let Some(run) = self.idle.get_mut(key) {
                run.passes += 1;
            } else {
                self.idle.insert(
                    key.clone(),
                    IdleRun {
                        passes: 1,
                        since: now,
                    },
                );
            }
        }
    }

    /// The partitions idle long enough to ask the broker about, sorted; empty
    /// when the check ran less than `STALL_CHECK_INTERVAL` ago.
    fn due(&mut self, now: Instant) -> Vec<(String, i32)> {
        if self
            .last_check
            .is_some_and(|at| now.saturating_duration_since(at) < STALL_CHECK_INTERVAL)
        {
            return Vec::new();
        }
        let mut due: Vec<(String, i32)> = self
            .idle
            .iter()
            .filter(|(_, run)| {
                run.passes >= STALL_PASSES
                    && now.saturating_duration_since(run.since)
                        >= self.stall_after.unwrap_or(STALL_AFTER)
            })
            .map(|(key, _)| key.clone())
            .collect();
        if !due.is_empty() {
            self.last_check = Some(now);
        }
        due.sort();
        due
    }

    /// Those of `listened` that gave nothing in the pass that listened for them.
    /// They were due before it, so only the interval starts over.
    fn still_idle(&mut self, listened: &[(String, i32)], now: Instant) -> Vec<(String, i32)> {
        self.last_check = Some(now);
        let idle = listened.iter().filter(|key| self.idle.contains_key(*key));
        idle.cloned().collect()
    }

    /// The lag of a due partition that is stalled: the broker holds records at
    /// or past `next`, the offset it would read next, and it has not used up
    /// its recoveries at this high watermark. `None` when `next` is unknown.
    fn stalled_lag(&self, key: &(String, i32), next: Option<i64>, high: i64) -> Option<u64> {
        let next = next.filter(|n| *n >= 0)?;
        if high <= next || self.recoveries_at(key, high) >= MAX_RECOVERIES_PER_HIGH {
            return None;
        }
        Some(high.saturating_sub(next) as u64)
    }

    /// How a stalled partition is recovered this time: a re-assign of it
    /// first, then, if that did not help at the same high watermark, a new
    /// consumer.
    fn recovery(&self, key: &(String, i32), high: i64) -> Recovery {
        if self.recoveries_at(key, high) == 0 {
            Recovery::Reassign
        } else {
            Recovery::RebuildConsumer
        }
    }

    fn recoveries_at(&self, key: &(String, i32), high: i64) -> u8 {
        match self.reassigned_at_high.get(key) {
            Some(&(at, count)) if at == high => count,
            _ => 0,
        }
    }

    fn note_reassigned(&mut self, key: &(String, i32), high: i64) {
        let count = self.recoveries_at(key, high).saturating_add(1);
        self.reassigned_at_high.insert(key.clone(), (high, count));
    }
}

/// One stalled partition found by a stall check, logged once the check knows
/// what it did about it.
struct StallReport {
    key: (String, i32),
    next_offset: i64,
    high: i64,
    lag: u64,
    idle_passes: u32,
    idle_secs: u64,
    recovery: Recovery,
}

/// What a stall check did about one stalled partition, for its log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StallOutcome {
    Reassigned,
    Rebuilt,
    RebuildDeferred,
}

impl StallOutcome {
    /// Logged once the outcome is known, so a deferred rebuild never reads
    /// as a recovery (review of #644).
    fn message(self) -> &'static str {
        match self {
            StallOutcome::Reassigned => {
                "kafka partition re-assigned after stall: it delivered nothing while the broker \
                 holds records for it, so its fetcher is restarted (#623)"
            }
            StallOutcome::Rebuilt => {
                "kafka consumer rebuilt after stall: a re-assign did not bring this partition \
                 back and no record has arrived since, so a new consumer reads it (#623)"
            }
            StallOutcome::RebuildDeferred => {
                "kafka partition still stalled; its consumer rebuild is deferred because where a \
                 partition assigned at the end of the log started could not be established, and \
                 is tried again at the next check (#623)"
            }
        }
    }
}

/// Recoveries of one partition at one high watermark (#623). See
/// `PartitionLiveness::reassigned_at_high`.
const MAX_RECOVERIES_PER_HIGH: u8 = 2;

/// How the stall check recovers a stalled partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recovery {
    /// Restart its fetcher alone: unassign and assign it again, at its own
    /// position, leaving every other partition's fetcher (and the offset an
    /// `Offset::Stored` partition resolved to) as it is.
    Reassign,
    /// Drop the consumer and build a new one, as a restart would.
    RebuildConsumer,
}

/// The offset a partition would read next, for the stall check (#623): where
/// it last delivered up to, or else where `Offset::Stored` resolves - the
/// group's committed offset, or the low watermark when nothing is committed
/// and `auto.offset.reset` starts at the beginning. `None` when none of these
/// is known (a partition that starts at the END of the log): the stall check
/// then measures from `PartitionLiveness::next_or_baseline`.
fn next_read_offset(
    delivered: Option<i64>,
    group_committed: Option<i64>,
    low_watermark: Option<i64>,
    reset_to_earliest: bool,
) -> Option<i64> {
    delivered
        .or(group_committed)
        .or(low_watermark.filter(|_| reset_to_earliest))
}

/// Whether the stall check may measure an unresolved partition from an
/// end-of-log baseline, and pin its recovery there (review of #644): only
/// when the group was asked and answered that nothing is committed, and the
/// policy starts at the end. A failed lookup is "don't know": a pin past a
/// commit the broker could not report would skip the records between them.
/// `error` keeps librdkafka's own behaviour; no start is invented for it.
fn may_measure_from_end(group_answered: bool, has_commit: bool, auto_offset_reset: &str) -> bool {
    group_answered && !has_commit && resets_to_latest(auto_offset_reset)
}

/// The record time from which the stall check looks for where a partition
/// assigned at the end of the log started: the assign itself, with no margin
/// before it (review of #644). A margin finds records written shortly
/// before the assign, which `latest` skips on purpose, and makes a healthy
/// idle partition look stalled and get rewound onto them. The cost is the
/// other direction of clock skew: a record written after the assign by a
/// producer whose clock runs behind this host's carries an earlier time and
/// is not found, so a stall recovery can start past it.
fn end_start_lookup_time(assigned_at_ms: i64) -> i64 {
    assigned_at_ms
}

/// Whether `auto.offset.reset` starts a partition with nothing committed at
/// the end of the log (librdkafka's spellings).
fn resets_to_latest(auto_offset_reset: &str) -> bool {
    matches!(
        auto_offset_reset.to_ascii_lowercase().as_str(),
        "latest" | "largest" | "end"
    )
}

/// Whether `auto.offset.reset` starts a partition with nothing committed at
/// the beginning of the log (librdkafka's spellings).
fn resets_to_earliest(auto_offset_reset: &str) -> bool {
    matches!(
        auto_offset_reset.to_ascii_lowercase().as_str(),
        "earliest" | "smallest" | "beginning"
    )
}

/// The position a partition is held at, when the broker's end offset
/// (`high`) is below it (#675 follow-up). A live log never shrinks below a
/// position read from it: the topic was deleted and recreated (its offsets
/// start at 0 again), or the log was truncated by an unclean leader election.
/// The two cannot be told apart from offsets, and topic ids are not in the
/// metadata this client exposes, so it is reported for the operator, not
/// acted on: re-reading a truncated log from its start would archive it again.
fn end_below_position(position: Option<i64>, high: i64) -> Option<i64> {
    position.filter(|position| *position > high)
}

/// What a ListOffsets answers for each of `partitions`: `at` is
/// `Offset::Beginning` or `Offset::End`, i.e. the low or high watermark, or a
/// time in milliseconds as an offset. One that nothing was said of is absent, as
/// is one that no time was left to ask for by itself.
///
/// The client library gives no answer at all if a leader refused one of the
/// partitions, and one error for all of them. They are then asked again in
/// halves, until those that are refused stand alone (#727: a new leader can
/// refuse the end of its log for as long as nobody writes to it). A leader that
/// refuses does answer, so that is quick; one that does not is not asked again.
/// Every call begins at another partition, so that where the time is not enough
/// it does not leave the same ones out each time.
fn ask_offsets(
    consumer: &BaseConsumer,
    partitions: &[PartitionKey],
    at: impl Fn(&PartitionKey) -> Offset,
    timeout: Duration,
) -> HashMap<PartitionKey, Result<Offset, KafkaError>> {
    let deadline = Instant::now() + timeout;
    let ask = |keys: &[PartitionKey]| {
        let mut tpl = TopicPartitionList::new();
        for key in keys {
            tpl.add_partition_offset(&key.0, key.1, at(key))?;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        consumer.offsets_for_times(tpl, left)
    };
    let mut answers = HashMap::new();
    let mut turned = partitions.to_vec();
    let first = chrono::Utc::now().timestamp_subsec_micros() as usize % turned.len().max(1);
    turned.rotate_left(first);
    let mut to_ask = vec![turned.as_slice()];
    while let Some(keys) = to_ask.pop() {
        if keys.is_empty() {
            continue;
        }
        match ask(keys) {
            Ok(listed) => {
                for key in keys {
                    if let Some(of) = listed.find_partition(&key.0, key.1) {
                        answers.insert(key.clone(), of.error().map(|()| of.offset()));
                    }
                }
            }
            Err(e) if keys.len() > 1 && refusal(&e).is_some() => {
                let (first, second) = keys.split_at(keys.len() / 2);
                to_ask.extend([second, first]);
            }
            Err(e) => answers.extend(keys.iter().map(|key| (key.clone(), Err(e.clone())))),
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    answers
}

/// The code a broker answered with, if `error` is one and not the client
/// library's own, which are negative.
fn refusal(error: &KafkaError) -> Option<RDKafkaErrorCode> {
    error.rdkafka_error_code().filter(|code| *code as i32 > 0)
}

/// Whether a leader refused to look an offset up by time because it never does,
/// and not only now: the Kafka gateway of a VTOP node has no index for it, and a
/// Kafka broker none for a log in the oldest message format.
fn never_looks_up_times(error: &KafkaError) -> bool {
    matches!(
        refusal(error),
        Some(RDKafkaErrorCode::UnsupportedVersion | RDKafkaErrorCode::UnsupportedForMessageFormat)
    )
}

/// The offsets [`ask_offsets`] gets at `at`, without the reasons for the others.
fn list_offsets_within(
    consumer: &BaseConsumer,
    partitions: &[(String, i32)],
    at: Offset,
    timeout: Duration,
) -> HashMap<(String, i32), i64> {
    let answers = ask_offsets(consumer, partitions, |_| at, timeout).into_iter();
    let known = answers.filter_map(|(key, answer)| match answer {
        Ok(Offset::Offset(offset)) => Some((key, offset)),
        _ => None,
    });
    known.collect()
}

/// Those of `answers` that are one.
fn known<E>(answers: HashMap<PartitionKey, Result<i64, E>>) -> HashMap<PartitionKey, i64> {
    let answers = answers.into_iter();
    answers
        .filter_map(|(key, at)| Some((key, at.ok()?)))
        .collect()
}

/// How long one pass waits for the partitions it asks whether they can be read.
/// The consumer is a new one: this includes its connections and logins.
const PROBE_SHARE: Duration = Duration::from_secs(5);

/// Ask each of `partitions` whether it can be read from its offset on. All at
/// once, each on a queue of its own: on the one they share, an error names no
/// partition. `consumer` asks for the group's offsets.
fn probe_partitions(
    cfg: &KafkaSourceConfig,
    consumer: &BaseConsumer,
    partitions: &[((String, i32), Offset)],
) -> Result<Vec<Probe>, VtopError> {
    let mut stored = TopicPartitionList::new();
    for ((topic, partition), _) in partitions.iter().filter(|(_, at)| *at == Offset::Stored) {
        stored.add_partition(topic, *partition);
    }
    let limit = Duration::from_secs(WATERMARK_TIMEOUT_SECONDS);
    let group = match stored.count() {
        0 => Ok(stored),
        _ => consumer.committed_offsets(stored, limit),
    };
    let starts = partitions.iter().map(|((topic, partition), at)| {
        if *at != Offset::Stored {
            return Ok(*at);
        }
        let element = group.as_ref().ok();
        let element = element.and_then(|group| group.find_partition(topic, *partition));
        let element = element.ok_or(Probe::Silent)?;
        from_the_group(element.error().map(|()| element.offset()))
    });
    let mut found = Vec::new();
    let mut to_ask = Vec::new();
    for ((key, _), start) in partitions.iter().zip(starts) {
        found.push(start.as_ref().err().cloned());
        to_ask.extend(start.ok().map(|at| (key.clone(), at)));
    }
    let mut answers = match to_ask.is_empty() {
        true => Vec::new(),
        false => first_answers(cfg, &to_ask)?,
    }
    .into_iter();
    let found = found.into_iter();
    let found = found.map(|known| known.or_else(|| answers.next()).unwrap_or(Probe::Silent));
    Ok(found.collect())
}

/// What each of `partitions` gives first from its offset on.
fn first_answers(
    cfg: &KafkaSourceConfig,
    partitions: &[((String, i32), Offset)],
) -> Result<Vec<Probe>, VtopError> {
    let failed = |e: KafkaError| VtopError::Source(e.to_string());
    let mut config = build_client_config(cfg)?;
    // So that one with no record waiting says so.
    config.set("enable.partition.eof", "true");
    // The queues are bounded one by one, and one answer is enough of each.
    config.set("queued.min.messages", "1");
    config.set("queued.max.messages.kbytes", "1");
    // One of its own: the shared one keeps its assignment and its fetchers.
    let consumer: BaseConsumer = config.create().map_err(failed)?;
    let consumer = std::sync::Arc::new(consumer);
    let mut all = TopicPartitionList::new();
    for ((topic, partition), at) in partitions {
        all.add_partition_offset(topic, *partition, *at)
            .map_err(failed)?;
    }
    consumer.assign(&all).map_err(failed)?;
    let queues: Vec<_> = partitions
        .iter()
        .map(|((topic, partition), _)| consumer.split_partition_queue(topic, *partition))
        .collect();
    let mut found = vec![Probe::Silent; partitions.len()];
    let deadline = Instant::now() + PROBE_SHARE;
    while found.contains(&Probe::Silent) && Instant::now() < deadline {
        // Nothing of a partition comes here. It serves the client's events.
        let _ = consumer.poll(Duration::from_millis(20));
        for (queue, found) in queues.iter().zip(&mut found) {
            if *found != Probe::Silent {
                continue;
            }
            // Its first answer only: the client can go on behind the batch.
            *found = match queue.as_ref().and_then(|queue| queue.poll(Duration::ZERO)) {
                Some(Ok(_) | Err(KafkaError::PartitionEOF(_))) => Probe::Readable,
                Some(Err(e)) if is_partition_error(&e) => Probe::Unreadable(e.to_string()),
                Some(Err(_)) | None => Probe::Silent,
            };
        }
    }
    Ok(found)
}

/// Where the client stands in each assigned partition: past the last offset it
/// has handled, a marker of a transaction included. No call to a broker.
fn positions(consumer: &BaseConsumer) -> HashMap<(String, i32), i64> {
    let Ok(at) = consumer.position() else {
        return HashMap::new();
    };
    let elements = at.elements();
    let known = elements.iter().filter_map(|of| match of.offset() {
        Offset::Offset(at) => Some(((of.topic().to_owned(), of.partition()), at)),
        _ => None,
    });
    known.collect()
}

/// The client that is asked in place of the source's own when that one gets no
/// answer to who the leaders are.
///
/// A client sends that question to one broker, the one it used last. A broker
/// that hangs keeps its connection until the client gives it up, by default
/// after a minute, and until then the next question can go to it as well. A new
/// client uses only a broker that has answered it, also where the one that hangs
/// is the first of the bootstrap servers.
#[derive(Default)]
struct StandIn {
    /// Made once in a pass at most, and closed at its end.
    client: Option<BaseConsumer>,
    warnings: WarnLimiter,
}

impl StandIn {
    fn instead_of<'a>(&'a self, own: &'a BaseConsumer) -> &'a BaseConsumer {
        self.client.as_ref().unwrap_or(own)
    }

    /// Who leads each partition. Waits for `WATERMARK_TIMEOUT_SECONDS` for the
    /// source's own client, once in a pass, and as long again for the new one.
    /// The first has all of its time: where every broker is slow, a new client is
    /// slower still, because it has to connect and log in.
    fn leaders(&mut self, own: &BaseConsumer, cfg: &KafkaSourceConfig) -> Result<Metadata, String> {
        let limit = Duration::from_secs(WATERMARK_TIMEOUT_SECONDS);
        let mut first = None;
        if self.client.is_none() {
            match own.fetch_metadata(None, limit) {
                Ok(metadata) => return Ok(metadata),
                Err(e) => first = Some(e),
            }
            let config = build_client_config(cfg).map_err(|e| e.to_string())?;
            self.client = Some(config.create().map_err(|e| e.to_string())?);
        }
        let metadata = self.instead_of(own).fetch_metadata(None, limit);
        let metadata = metadata.map_err(|e| {
            format!(
                "no broker said who the partition's leader is, over a new connection either: {e}. \
                 A new connection goes to the brokers of bootstrap_servers: list more than one \
                 there. Check them and the network"
            )
        })?;
        if let Some(error) = first {
            if let Some(suppressed) = self.warnings.allow("hangs", Instant::now()) {
                tracing::warn!(
                    %error,
                    suppressed,
                    "a kafka broker that this engine is connected to does not answer. It was \
                     asked who leads the partitions; another broker said it over a new \
                     connection, and the pass goes on. The client library does not say which \
                     broker it was: look for one that is up and hangs. Until its connection is \
                     given up, a pass that asks this can wait a few seconds longer"
                );
            }
        }
        Ok(metadata)
    }
}

/// The offset at `at` for each of `partitions`, or why it is not known. One
/// call for all of them fails as a whole when a single leader does not answer
/// in time, so each leader is asked by itself, in the order of `last`: one that
/// was asked in vain before comes after the others. Each may take its share of
/// the time left, so that one that hangs does not use up that of the next, and
/// at least `LEADER_SHARE`, so that every one is asked.
///
/// `stand_in` is asked where `consumer` gets no answer to who the leaders are.
///
/// The caller waits for all of it: for the leaders' names as
/// [`StandIn::leaders`] says, and up to `WATERMARK_TIMEOUT_SECONDS` for the
/// leaders, or `LEADER_SHARE` for each that does not answer if that is more.
fn list_offsets_by_leader(
    consumer: &BaseConsumer,
    stand_in: Option<(&KafkaSourceConfig, &mut StandIn)>,
    partitions: &[(String, i32)],
    at: Offset,
    last: impl Fn(&(String, i32)) -> Option<Instant>,
) -> HashMap<(String, i32), Result<i64, String>> {
    if partitions.is_empty() {
        return HashMap::new();
    }
    let limit = Duration::from_secs(WATERMARK_TIMEOUT_SECONDS);
    let (metadata, consumer) = match stand_in {
        None => {
            let metadata = consumer.fetch_metadata(None, limit);
            let why = |e: KafkaError| format!("no broker said who the partition's leader is: {e}");
            (metadata.map_err(why), consumer)
        }
        Some((cfg, stand_in)) => {
            let metadata = stand_in.leaders(consumer, cfg);
            (metadata, stand_in.instead_of(consumer))
        }
    };
    let metadata = match metadata {
        Ok(metadata) => metadata,
        Err(why) => {
            let all = partitions.iter();
            return all.map(|key| (key.clone(), Err(why.clone()))).collect();
        }
    };
    let leader_of = |key: &(String, i32)| {
        let topic = metadata.topics().iter().find(|t| t.name() == key.0)?;
        let partition = topic.partitions().iter().find(|p| p.id() == key.1)?;
        Some(partition.leader()).filter(|leader| *leader >= 0)
    };
    let mut answers = HashMap::new();
    let mut by_leader: BTreeMap<i32, Vec<(String, i32)>> = BTreeMap::new();
    for key in partitions {
        match leader_of(key) {
            Some(leader) => by_leader.entry(leader).or_default().push(key.clone()),
            None => {
                let why = "the partition has no leader".to_owned();
                answers.insert(key.clone(), Err(why));
            }
        }
    }
    let mut leaders: Vec<(i32, Vec<(String, i32)>)> = by_leader.into_iter().collect();
    leaders.sort_by_key(|(_, keys)| keys.iter().map(&last).max());
    let deadline = Instant::now() + limit;
    let mut waiting = u32::try_from(leaders.len()).unwrap_or(u32::MAX);
    for (leader, keys) in leaders {
        let left = deadline.saturating_duration_since(Instant::now());
        let share = (left / waiting).max(LEADER_SHARE);
        waiting -= 1;
        let mut found = ask_offsets(consumer, &keys, |_| at, share);
        for key in keys {
            let answer = match found.remove(&key) {
                Some(Ok(Offset::Offset(offset))) => Ok(offset),
                None => Err(format!(
                    "the partition was not reached in time: its leader, broker {leader}, refused \
                     others that were asked for with it, and {:.1} s were over before it was \
                     asked for without them",
                    share.as_secs_f32()
                )),
                other => {
                    let refused = other.and_then(Result::err);
                    Err(match refused.as_ref().and_then(refusal) {
                        Some(code) => format!(
                            "the partition's leader, broker {leader}, answered with an error: \
                             {code}"
                        ),
                        None => format!(
                            "the partition's leader, broker {leader}, did not answer within \
                             {:.1} s",
                            share.as_secs_f32()
                        ),
                    })
                }
            };
            answers.insert(key, answer);
        }
    }
    answers
}

/// The first offset whose record timestamp is at or after `timestamp_ms`, for
/// each of `partitions`: `Some` for an offset, `None` when every record is older
/// (the start is the end of the log). A partition the broker did not answer for
/// is absent. With them, those whose leader never answers such a question.
fn offsets_at_time(
    consumer: &BaseConsumer,
    partitions: &[(String, i32)],
    timestamp_ms: impl Fn(&(String, i32)) -> i64,
) -> (HashMap<PartitionKey, Option<i64>>, HashSet<PartitionKey>) {
    let limit = Duration::from_secs(WATERMARK_TIMEOUT_SECONDS);
    let at = |key: &PartitionKey| Offset::Offset(timestamp_ms(key));
    let (mut answers, mut never) = (HashMap::new(), HashSet::new());
    for (key, answer) in ask_offsets(consumer, partitions, at, limit) {
        match answer {
            Ok(Offset::Offset(offset)) => {
                answers.insert(key, Some(offset));
            }
            Ok(Offset::End) => {
                answers.insert(key, None);
            }
            Err(e) if never_looks_up_times(&e) => {
                never.insert(key);
            }
            _ => {}
        }
    }
    (answers, never)
}

/// A (topic, partition).
type PartitionKey = (String, i32);

/// Where each of `keys`, assigned at the end of the log with nothing
/// committed, started: the first offset since the assign, or the end of the
/// log when no record is that new. `None` when any answer is missing.
/// `high_watermarks` and `first_since_assign` are the broker lookups, passed
/// in so the order they run in can be tested.
///
/// The high watermark is read FIRST (review of #644). Read after the
/// timestamp lookup, a record appended in between would sit below the
/// fallback and be skipped for good, although it arrived after the assign.
/// Read before, any record appended after it carries a time after the
/// assign, so the timestamp lookup finds it and the fallback is not used.
#[cfg(test)]
fn end_of_log_starts(
    keys: &[(String, i32)],
    high_watermarks: impl FnOnce(&[(String, i32)]) -> HashMap<(String, i32), i64>,
    first_since_assign: impl FnOnce(&[(String, i32)]) -> Option<HashMap<(String, i32), Option<i64>>>,
) -> Option<Vec<((String, i32), i64)>> {
    end_of_log_starts_each(keys, high_watermarks, first_since_assign)
        .into_iter()
        .map(|(key, start)| start.map(|start| (key, start)))
        .collect()
}

/// `end_of_log_starts` per partition: `None` for a partition whose answer is
/// missing, so the others can still be pinned (#675 follow-up: one partition
/// whose leader is offline must not hold back every other one).
fn end_of_log_starts_each(
    keys: &[(String, i32)],
    high_watermarks: impl FnOnce(&[(String, i32)]) -> HashMap<(String, i32), i64>,
    first_since_assign: impl FnOnce(&[(String, i32)]) -> Option<HashMap<(String, i32), Option<i64>>>,
) -> Vec<((String, i32), Option<i64>)> {
    let highs = high_watermarks(keys);
    let starts = first_since_assign(keys).unwrap_or_default();
    keys.iter()
        .map(|key| {
            let start = match starts.get(key) {
                Some(Some(start)) => Some(*start),
                Some(None) => highs.get(key).copied(),
                None => None,
            };
            (key.clone(), start)
        })
        .collect()
}

/// Since when records can have come to a partition whose log's end is known
/// `now`: since it had to wait for its start, or since it was `asked` for, if
/// the source's own client got no answer in this pass (`by_new_client`) or the
/// answers took `LEADER_SHARE` or longer. `None` when they were quick.
fn late_since(
    waits: Option<Instant>,
    asked: Instant,
    by_new_client: bool,
    now: Instant,
) -> Option<Instant> {
    let slow = now.saturating_duration_since(asked) >= LEADER_SHARE;
    waits.or_else(|| (by_new_client || slow).then_some(asked))
}

/// One answer of the ledger about where a Kafka partition resumes (#614), as
/// `vtop-state`'s `committed_kafka_offsets` gives it: one per (topic,
/// partition, consumer group, topic id) the ledger holds committed rows of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerResume<'a> {
    pub topic: &'a str,
    pub partition: i32,
    pub consumer_group: &'a str,
    /// The topic id of the rows, or `None` for rows written before it was
    /// recorded.
    pub topic_id: Option<&'a str>,
    /// For a known id the highest committed end of its rows; for no id the
    /// newest row's end.
    pub end_offset: i64,
    /// The end of the newest-created committed row of the partition, on the
    /// answer whose rows include it, and `None` on the others.
    pub newest_end: Option<i64>,
}

/// The last committed offset to resume a partition after, among the ledger's
/// `answers` for it, given the id of the topic as it is now (`current`); `None`
/// when the ledger's rows do not belong to the topic that exists.
///
/// - The id is known: the answer of that id. If there is none but rows of no
///   id exist and no row of ANY known id does, those rows are all the ledger
///   has and keep the rule they were written under (resume after the newest
///   one, which the store already answered). If rows of another known id
///   exist and none of this one, the topic is a new incarnation: `None`, so
///   the partition does not resume at an old log's offset. Rows of no id are
///   never used then either: they predate the rows of the known ids, so they
///   are older still.
/// - The id is unknown (a broker with no topic ids, or one that did not
///   answer): the ledger's rule before ids, the end of the newest committed
///   row itself - not the highest end of the id that holds it, which a
///   topic recreated while this process still held the old id can put above
///   it. Never a maximum across answers.
///
/// A maximum across an unknown and a known id is never taken, and nor is one
/// across two known ids: their offsets are of different logs.
pub(crate) fn resume_end(answers: &[LedgerResume<'_>], current: Option<&str>) -> Option<i64> {
    match current {
        Some(id) => {
            if let Some(known) = answers.iter().find(|a| a.topic_id == Some(id)) {
                return Some(known.end_offset);
            }
            if answers.iter().any(|a| a.topic_id.is_some()) {
                return None;
            }
            answers
                .iter()
                .find(|a| a.topic_id.is_none())
                .map(|a| a.end_offset)
        }
        None => answers.iter().find_map(|a| a.newest_end),
    }
}

/// [`resume_end`] for one partition of a topic whose id is `id`. `recreated`:
/// a row of some partition of the topic has another id. A partition with rows
/// of no id only is then not resumed by them, because they can be of the topic
/// as it was before, and nothing in them tells. Where every row of the topic
/// is of its current id or of none, they are used: a ledger looks like that
/// after an upgrade from a release that recorded no ids.
fn resume_end_in_topic(answers: &[LedgerResume<'_>], id: &str, recreated: bool) -> Option<i64> {
    if recreated && answers.iter().all(|a| a.topic_id.is_none()) {
        return None;
    }
    resume_end(answers, Some(id))
}

/// How long a topic id this process holds is believed before it is asked for
/// again. A recreated topic gets a new id; the next ask finds it. Until then
/// this process goes on in the new log at the position it had in the old one,
/// and records the ranges it reads there under the OLD id: librdkafka takes
/// the new id over without a word, and the broker answers "out of range" only
/// while the new log is shorter than that position. So a found change always
/// starts the new topic again from its beginning
/// (`KafkaSource::topic_recreated`), and the ranges read in between are
/// archived twice. A sign of a recreated topic (`PartitionCache::suspects`)
/// makes the ask due at once. A range handed back is never read on this
/// belief: see `KafkaSource::handed_back`.
const TOPIC_ID_REFRESH: Duration = Duration::from_secs(60);

/// How long after a failed ask the next one waits, so a broker that does not
/// answer DescribeTopics (an older one, or one the principal may not describe
/// topics on) is not asked on every pass.
const TOPIC_ID_RETRY: Duration = Duration::from_secs(30);

/// How long a topic found recreated is left unread before it is read from its
/// beginning. Brokers learn of the new topic one after the other. One that
/// has not yet still serves the old log under the same name, and its records
/// would be archived as the new topic's first ones.
const RECREATED_SETTLE: Duration = Duration::from_secs(5);

/// How many answers in a row bring back an id taken for an older one
/// ([`TopicIds::retired`]) while the topic is not read yet. Nothing is archived
/// twice by it: the wait for the new topic only starts over.
const RETIRED_ANSWERS_SWITCHING: u32 = 2;

/// How many, a minute apart, bring it back while the topic is read. It costs a
/// second read of the whole topic, so each time this happens to a topic the
/// next one needs twice as many answers: a broker that stays cut off from its
/// controller causes at most 8 such reads in a day and 10 in a week. The count
/// is this process's, so a restart begins it again.
const RETIRED_ANSWERS_READING: u32 = 5;

/// After this long without an answer that names a retired id, what the brokers
/// did before is over: the next one starts again at [`RETIRED_ANSWERS_READING`].
/// Without this the right id could need days to be accepted.
const RETIRED_QUIET: Duration = Duration::from_secs(24 * 60 * 60);

/// The id of each topic this process has read or seeded, as the broker last
/// said (`None`: the broker has none for it). See [`crate::kafka_topic_id`].
#[derive(Debug, Default)]
struct TopicIds {
    ids: HashMap<String, Option<String>>,
    /// The ids a topic had before the one it has now. An id never comes back,
    /// so a broker that answers one of these has not learned of the new topic
    /// yet, and its answer is not a change. Unless it is the held id that came
    /// from such a broker: see `given_again`.
    retired: HashMap<String, HashSet<String>>,
    /// The retired id each topic was last given, and how often in a row.
    given_again: HashMap<String, GivenAgain>,
    /// Topics for which a retired id began to be counted while they are read,
    /// with that id and how many answers in a row it needs. To be logged.
    disputed: Vec<(String, String, u32)>,
    asked: Option<Instant>,
    failed: Option<Instant>,
}

/// See [`TopicIds::given_again`].
#[derive(Debug)]
struct GivenAgain {
    id: String,
    answers: u32,
    counted: Instant,
    /// When a retired id was last given.
    last: Instant,
    /// How many times a retired id came back while the topic was read, since
    /// the last [`RETIRED_QUIET`].
    returns: u32,
    /// Whether the count under way was logged.
    said: bool,
}

/// A topic that was deleted and created again: its id changed.
#[derive(Debug, PartialEq, Eq)]
struct TopicRecreated {
    topic: String,
    was: String,
    now: String,
    /// `now` was taken for the id of an older topic before.
    again: bool,
}

impl TopicIds {
    /// Whether an ask for `topics` is due at `now`.
    fn due(&self, topics: &[String], now: Instant) -> bool {
        if self
            .failed
            .is_some_and(|at| now.duration_since(at) < TOPIC_ID_RETRY)
        {
            return false;
        }
        topics.iter().any(|t| !self.ids.contains_key(t))
            || self
                .asked
                .is_none_or(|at| now.duration_since(at) >= TOPIC_ID_REFRESH)
    }

    /// The id of `topic`, if the broker gave one.
    fn current(&self, topic: &str) -> Option<&str> {
        self.ids.get(topic)?.as_deref()
    }

    /// Take the broker's answers to an ask for `asked`. Returns the topics
    /// that were recreated. A topic the broker gave no answer for keeps the
    /// id it had, else has none until the next ask, so it is not asked for on
    /// every pass.
    fn record(
        &mut self,
        asked: &[String],
        answers: HashMap<String, Option<String>>,
        now: Instant,
        switching: impl Fn(&str) -> bool,
    ) -> Vec<TopicRecreated> {
        let changed = self.learn(answers, now, switching);
        for topic in asked {
            self.ids.entry(topic.clone()).or_insert(None);
        }
        self.asked = Some(now);
        self.failed = None;
        changed
    }

    /// Take answers for some of the topics; `switching` says which are not
    /// read yet. An answer without an id says nothing about the id held:
    /// forgetting it here would hide the change that follows.
    fn learn(
        &mut self,
        answers: HashMap<String, Option<String>>,
        now: Instant,
        switching: impl Fn(&str) -> bool,
    ) -> Vec<TopicRecreated> {
        let mut changed = Vec::new();
        for (topic, id) in answers {
            let Some(id) = id else {
                self.ids.entry(topic).or_insert(None);
                continue;
            };
            let again = self.retired.get(&topic).is_some_and(|r| r.contains(&id));
            if again && !self.comes_back(&topic, &id, now, switching(&topic)) {
                continue;
            }
            if let Some(given) = self.given_again.get_mut(&topic) {
                given.answers = 0;
            }
            let held = self.ids.insert(topic.clone(), Some(id.clone())).flatten();
            let Some(was) = held.filter(|held| *held != id) else {
                continue;
            };
            let retired = self.retired.entry(topic.clone()).or_default();
            retired.remove(&id);
            retired.insert(was.clone());
            changed.push(TopicRecreated {
                topic,
                was,
                now: id,
                again,
            });
        }
        changed
    }

    /// Whether `id`, retired for `topic` and given now, is the topic's id
    /// after all: with two recreations in a row, a broker that lags can name
    /// the second topic after another one named the third.
    fn comes_back(&mut self, topic: &str, id: &str, now: Instant, switching: bool) -> bool {
        let given = self
            .given_again
            .entry(topic.to_owned())
            .or_insert_with(|| GivenAgain {
                id: id.to_owned(),
                answers: 0,
                counted: now,
                last: now,
                returns: 0,
                said: false,
            });
        if now.duration_since(given.last) >= RETIRED_QUIET {
            given.answers = 0;
            given.returns = 0;
            given.said = false;
        }
        given.last = now;
        if given.id != id {
            given.id = id.to_owned();
            given.answers = 0;
        }
        let too_soon = now.duration_since(given.counted) < TOPIC_ID_REFRESH;
        if !switching && given.answers > 0 && too_soon {
            return false;
        }
        given.answers += 1;
        given.counted = now;
        let needed = if switching {
            RETIRED_ANSWERS_SWITCHING
        } else {
            RETIRED_ANSWERS_READING.saturating_mul(2_u32.saturating_pow(given.returns))
        };
        if given.answers < needed {
            if !switching && !given.said {
                given.said = true;
                self.disputed
                    .push((topic.to_owned(), id.to_owned(), needed));
            }
            return false;
        }
        if !switching {
            given.returns += 1;
        }
        given.said = false;
        true
    }
}

/// What a partition's position at the start rests on: see
/// [`KafkaSource::judge_topic`].
#[derive(Debug, Default)]
struct ResumedPartition {
    /// The ledger's answers for it: each a [`LedgerResume`].
    rows: Vec<ResumedBy>,
    /// Where the ledger placed it. `None` when it follows the group's offset
    /// or `auto.offset.reset`.
    placed_at: Option<i64>,
    /// The topic ids of the ranges handed back or committed for the start,
    /// which can have moved its position or its frontier.
    handed_back: HashSet<Option<String>>,
    /// Its log ended below that position, so it is read from its beginning,
    /// whatever id comes later.
    other_log: bool,
}

/// Where the ledger has a partition committed to: see
/// [`KafkaSource::resume_points`].
#[derive(Debug)]
struct ResumePoint {
    key: (String, i32),
    /// The last offset committed.
    end: i64,
    /// No row of the partition has a topic id, so nothing tells whether they
    /// are of the topic as it is now.
    without_id: bool,
}

#[derive(Debug)]
struct ResumedBy {
    topic_id: Option<String>,
    end_offset: i64,
    newest_end: Option<i64>,
}

impl ResumedPartition {
    /// An id other than `id` in its rows or in the ranges handed back: the
    /// topic had it before.
    fn other_id(&self, id: &str) -> Option<&str> {
        let rows = self.rows.iter().map(|row| &row.topic_id);
        rows.chain(&self.handed_back)
            .filter_map(Option::as_deref)
            .find(|of| *of != id)
    }

    /// The last offset committed in the topic `id`, by the rule a start that
    /// knows the id follows, when the topic was recreated.
    fn resume_end(&self, id: &str) -> Option<i64> {
        let answers: Vec<LedgerResume<'_>> = self
            .rows
            .iter()
            .map(|row| LedgerResume {
                topic: "",
                partition: 0,
                consumer_group: "",
                topic_id: row.topic_id.as_deref(),
                end_offset: row.end_offset,
                newest_end: row.newest_end,
            })
            .collect();
        resume_end_in_topic(&answers, id, true)
    }
}

/// Which incarnation of its topic a marker was read from, as far as this
/// process can tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Incarnation {
    /// The topic as it is now, or nothing says otherwise.
    Current,
    /// Another one: the topic was deleted and created again since. The
    /// marker's offsets mean nothing in the log that exists.
    Other,
    /// The marker records no id, and the topic is known to have been
    /// recreated: it can be of either.
    Unknown,
}

/// What a partition still has to read again of ranges handed back: see
/// `KafkaSource::handed_back`.
#[derive(Debug)]
struct HandedBack {
    /// The id the topic had when the ranges were read.
    topic_id: String,
    /// The last offset to be read again, as far as it is known.
    through: i64,
    /// When the broker is to be asked for the topic's id. The partition is not
    /// read until the answer is `topic_id`, which makes this `None`.
    ask_at: Option<Instant>,
    /// Whether the broker has named another topic since.
    named: Named,
}

impl HandedBack {
    /// Take the broker's `answer` to an ask for the topic's id: the id, no id
    /// for a topic it describes, no word of the topic, or a failed request.
    /// `retired` are the ids of older topics of this name. Returns why the
    /// partition has to wait, or `None` where it may be read and where a new
    /// id was given, which the next pass acts on.
    fn judge<'e>(
        &mut self,
        answer: Result<Option<Option<&str>>, &'e str>,
        retired: Option<&HashSet<String>>,
        now: Instant,
    ) -> Option<&'e str> {
        self.ask_at = Some(now + TOPIC_ID_RETRY);
        let id = match answer {
            Ok(Some(Some(id))) => id,
            Ok(Some(None)) => {
                return Some(
                    "it knows the topic and gave no id for it, as a broker before Kafka 2.8 does",
                );
            }
            Ok(None) => {
                return Some(
                    "it did not describe the topic: it does not list it, or the engine's \
                     principal may not describe it",
                );
            }
            Err(e) => return Some(e),
        };
        if id == self.topic_id {
            let since = match self.named {
                Named::Another => now,
                Named::OwnSince(at) if now < at + TOPIC_ID_RETRY => at,
                Named::Own | Named::OwnSince(_) => {
                    self.named = Named::Own;
                    self.ask_at = None;
                    return None;
                }
            };
            self.named = Named::OwnSince(since);
            self.ask_at = Some(since + TOPIC_ID_RETRY);
            return Some(
                "it gave the topic another id before and gives the range's again now, which \
                 counts only once it is given a second time",
            );
        }
        if retired.is_some_and(|ids| ids.contains(id)) {
            return Some(
                "it gave the id of an older topic of this name: it has not learned of the later \
                 one yet",
            );
        }
        self.named = Named::Another;
        self.ask_at = Some(now);
        None
    }
}

/// Which id the broker gave a topic with a range to read again, as far as it
/// is not simply the range's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Named {
    /// No other one.
    Own,
    /// Another one, that is not an older topic's: the topic was recreated. Not
    /// every broker has to know it yet. One that lags still answers with the
    /// range's id, while the partition's leader already serves the new log.
    Another,
    /// The range's again since then, first at this instant. One such answer
    /// proves nothing. A second one [`TOPIC_ID_RETRY`] later is believed, so
    /// that a single wrong answer does not stop the partition for good.
    OwnSince(Instant),
}

/// A topic found recreated that is not read yet.
#[derive(Debug)]
struct Switch {
    /// When its beginning may be looked up.
    ready_at: Instant,
    /// The consumer was replaced since the change was found, so nothing it
    /// holds (metadata, leader epochs, fetched records) is of the old topic.
    fresh_consumer: bool,
}

pub struct KafkaSource {
    cfg: KafkaSourceConfig,
    format: TelemetryFormat,
    include: Regex,
    exclude: Regex,
    consumer: Option<BaseConsumer>,
    // key: (topic, partition)
    cursors: HashMap<(String, i32), PartitionCursor>,
    /// Where each partition resumes according to the LEDGER, for this
    /// consumer group: seeded from its committed rows at startup
    /// (`seed_committed_from_ledger`) and raised by every commit this process
    /// makes (#614). A partition in here never asks the broker for its
    /// frontier (see `rewind_frontier`).
    known_committed: HashMap<(String, i32), i64>,
    /// The group's committed offset, as the broker answered it for the first
    /// rewind of a partition that is not in `known_committed`; `None` when it
    /// named none (see `rewind_frontier`). Never asked for twice.
    group_at_first_rewind: HashMap<(String, i32), Option<i64>>,
    /// The topic ids the markers of this process's reads carry, and the
    /// ledger's rows are matched against (`seed_committed_from_ledger`).
    topic_ids: TopicIds,
    /// What the partitions of each topic resumed by, for as long as nothing
    /// shows that the topic was recreated: the first id the broker gives, or a
    /// range handed back, can show it (`judge_topic`).
    resumed_by: HashMap<String, BTreeMap<i32, ResumedPartition>>,
    /// Topics found recreated while this process ran and not read yet: see
    /// `finish_switches`.
    switching: HashMap<String, Switch>,
    /// Partitions of a recreated topic to be read from the beginning of the
    /// log, whatever the group's offset, `auto.offset.reset` or a cursor
    /// says, until that offset is known (`start_from_beginning`).
    from_beginning: HashSet<(String, i32)>,
    /// Partitions whose position holds only if the log reaches that far: where
    /// the group started them, or where the ledger alone placed them, because
    /// the broker gave no offset of the group to compare it with. Not read
    /// before their log is known to reach that far (`start_by_ledger`).
    unproven: HashSet<(String, i32)>,
    /// Topics known to have been recreated, by a change this process saw or
    /// by the ids in the ledger. The group's offsets may be of the old log,
    /// so no rewind is clamped to them.
    recreated: HashSet<String>,
    /// The consumer group's committed offset as this process last read it
    /// from the broker or wrote it there. Only used to put the group's offset
    /// back in step with the ledger, for lag monitoring (#614); nothing here
    /// decides where a partition is read from.
    group_at: HashMap<(String, i32), i64>,
    /// The (topic, partition) set currently assigned on the consumer, sorted.
    ///
    /// Assignment is STICKY: calling assign() resets librdkafka's fetchers,
    /// and with a short poll window the fetch restart eats most of the pass —
    /// measured at ~300 records per 250ms pass against a 3M-record backlog.
    /// While the set is unchanged the consumer stays assigned and fetchers
    /// stay warm; only diverged partitions get an explicit seek().
    assigned: Vec<(String, i32)>,
    /// Next offset librdkafka will deliver per partition (last polled + 1),
    /// including messages the accumulator REJECTED. Where this diverges from
    /// the cursor's desired offset, the pass seeks that partition back.
    delivered: HashMap<(String, i32), i64>,
    /// When retention was last checked (#361). Bounds a broker round trip on
    /// a read path to something retention's own timescale makes free.
    last_retention_check: Option<std::time::Instant>,
    /// When the look is repeated if the group coordinator does not answer. It
    /// doubles, up to [`RETENTION_CHECK_INTERVAL`]: the wait for a coordinator
    /// that hangs takes its time from reading.
    position_retry: Duration,
    /// The offsets per (topic, partition) that have already been COUNTED as
    /// lost to retention (#361). Never cleared on re-assignment — it
    /// tracks a broker-side fact, not assignment state, and clearing it
    /// would re-count the same lost records after every rebalance — but
    /// pruned with the live topic set (`prune_partition_cache`): the
    /// bookmark lives exactly as long as the broker-side subject it
    /// describes.
    counted_lost: HashMap<(String, i32), Counted>,
    /// Offsets a read stepped over, until it is known whether retention
    /// removed what was there.
    stepped_over: crate::stepped_over::SteppedOver,
    /// Where a partition was begun, if its first record came further on. What
    /// was at that offset is not known: a record, or the marker of a
    /// transaction behind the last one that was archived.
    begun_over: HashMap<(String, i32), i64>,
    /// Where the client stands when it has passed the end of a transaction
    /// since the last record: the marker there takes an offset, and is never
    /// handed over. By what `delivered` was then, so that it does not outlive
    /// a seek.
    past_markers: HashMap<(String, i32), (i64, i64)>,
    /// The group's offset of the partitions assigned at `Offset::Stored`,
    /// where the client begins them: they have no other position until the
    /// first record. `delivered` counts from then on. `None`: the group has no
    /// offset there. No entry: the coordinator has not said.
    stored_at: HashMap<(String, i32), Option<i64>>,
    /// The same, with the topic's id then: where a later assign puts them
    /// (`group_stood_at`).
    group_stood: HashMap<(String, i32), (i64, String)>,
    /// Where the log of a partition without a position began at the first look,
    /// but under `latest`. If the group lost its offset, where the ledger ends:
    /// what is below was archived. Only to count what retention removes before
    /// the first record, and only once the group has said that it has nothing
    /// ([`Self::unread_from`]): nothing is read by it. A restart forgets it.
    log_began: HashMap<(String, i32), i64>,
    /// Partitions with records of which nothing is read, by the look for what
    /// retention removed.
    waiting: crate::waiting::Waiting,
    /// Partitions that cannot be read, left out of the assignment.
    unreadable: crate::unreadable::Unreadable,
    /// Partitions that an open transaction holds up.
    open_transactions: crate::open_transactions::OpenTransactions,
    /// The partitions a record of which has come since the start.
    seen: HashSet<(String, i32)>,
    /// Retention loss observed but not yet delivered, per topic (#361). The
    /// bookmark above dedupes OBSERVATION; this accumulator guarantees
    /// DELIVERY: the count reaches the engine only on a pass that returns
    /// `Ok`, the check runs before the poll loop, and the bookmark scores a
    /// re-observed gap zero — so loss observed in a pass that then failed
    /// would otherwise never be counted at all. Whatever a check observes is
    /// owed to the counter, and the first pass that completes pays it.
    /// Deliberately NOT pruned with dead topics: observed loss stays owed
    /// even if its topic died. BTreeMap so delivery order is deterministic.
    pending_lost: BTreeMap<String, u64>,
    /// What each topic's records had that the archive does not keep, as far as
    /// it has been said: once for each in the life of the process.
    said_not_kept: HashMap<String, BTreeSet<NotKept>>,
    /// Partitions paused mid-pass (topic hit its budget); resumed at the
    /// start of the next pass.
    paused: Vec<(String, i32)>,
    /// See [`Self::with_room_for_buffers`].
    room_for_buffers: usize,
    /// Set for one pass by [`SourceAdapter::another_pass_follows`].
    another_pass_follows: bool,
    /// Topics that were paused with their budget full, and since when. The pause
    /// dropped what the client had fetched of them. Until such a topic gives a
    /// record again, or `OWED_FOR` is over, no other one ends a pass alone: it
    /// would go on from what the client holds, pass after pass, and the paused
    /// one would come behind all of it (#1370).
    owed: HashMap<String, Instant>,
    /// The last pass ended while the client could still hold records, and
    /// another one follows. A partition that gave nothing may then only wait
    /// behind them.
    records_left: bool,
    /// Partitions that look stalled after such a pass. The next one listens for
    /// them alone, with all others paused, before the stall check acts.
    listen_for: Vec<(String, i32)>,
    /// Since when each pass has listened; `None` after one that did not.
    listening_since: Option<Instant>,
    /// Per partition, the ends (inclusive) of the windows handed back to be
    /// rebuilt exactly (#626), with each window's start.
    cuts: HashMap<(String, i32), BTreeMap<i64, i64>>,
    /// Partitions that have a range to read again, handed back with a topic id.
    /// For them an id held for up to [`TOPIC_ID_REFRESH`] is not enough: if
    /// the topic was recreated since, its records would be archived as that
    /// range, and nothing would name the range as lost. So the broker is asked
    /// before the range is read, and once more before what was read is kept,
    /// because the topic can be recreated in between. Neither answer says which
    /// log the leader serves: see [`Named::Another`].
    handed_back: HashMap<(String, i32), HandedBack>,
    /// What the last pass over each topic left out of the assignment, because
    /// where it starts is not known yet. `None` for a recreated topic whose
    /// partitions are not listed yet. See [`KafkaSource::partitions_waiting`].
    not_started: BTreeSet<(String, Option<i32>)>,
    /// Answers a test gives in the broker's place, the next one first.
    #[cfg(test)]
    scripted_ids: std::collections::VecDeque<HashMap<String, Option<String>>>,
    /// Windows a read could not rebuild as cut, for the engine to count.
    refused_cuts: Vec<crate::file_source::RefusedCut>,
    /// Where the next round of cut watermark checks starts, in the sorted
    /// list of partitions with a cut, so a round cut short by its budget is
    /// continued rather than restarted (#626).
    cut_check_cursor: usize,
    /// Which assigned partitions have stopped delivering, and since when
    /// (#623).
    ///
    /// Sticky assignment never restarts a fetcher on its own, and a fetcher
    /// can die: `Offset::Stored` resolution needs the group coordinator, which
    /// a FRESH broker creates lazily on the first group operation, and an
    /// assign() that lands before then leaves dead fetchers. The stall check
    /// (`check_stalled_partitions`) re-assigns when a partition has delivered
    /// nothing for `STALL_PASSES` passes and `STALL_AFTER` while the broker
    /// holds records for it, whatever the other partitions do.
    liveness: PartitionLiveness,
    /// How many times this adapter (re)assigned its partitions: each one
    /// restarts every partition's fetcher. For tests.
    assignments: u64,
    /// Re-assigns the stall check has made in this process, for the log.
    stall_reassigns: u64,
    /// Partition ids per topic, cached with a TTL, and what each metadata
    /// answer changed (#675 follow-up: see `PartitionCache`).
    ///
    /// assign() needs the partition list, but fetching metadata on EVERY read
    /// costs a broker round trip per topic per cycle. With a few topics that is
    /// invisible; with 28 topics under load it dominated the cycle and the
    /// engine appeared to stall for minutes at ~0% CPU. A topic's partition
    /// count changes rarely, so cache it and re-check on the TTL.
    partitions: PartitionCache,
    /// Partitions assigned at `Offset::Stored` under `latest` that have not
    /// delivered and hold no position of their own, with the wall-clock time
    /// (ms since the epoch) of the assign that first put them there. Any later
    /// assign of one must pin it where it started, found from this time, or
    /// `Offset::Stored` resolves at the beginning of the log, if the group has
    /// nothing: `latest` is not left to the client, which would take the NEW
    /// end and skip what arrived since (#675 follow-up, `pin_latest_starts`). Kept per partition, not as the
    /// last assign's time, because a partition whose pin is deferred misses
    /// the assigns in between.
    stored_since: HashMap<(String, i32), i64>,
    /// Partitions whose pin could not be established, and when it may be
    /// asked again: left out of the assignment until then, never assigned at
    /// `Offset::Stored`.
    pin_deferred: HashMap<(String, i32), Instant>,
    /// Partitions whose group answered with a committed offset while they
    /// waited at `Offset::Stored`: that resolves to the commit, so they need
    /// no pin and are not asked about again (review of #675). The broker's
    /// offset is never taken as a position here (#614).
    has_commit: HashSet<(String, i32)>,
    /// Partitions left out of the assignment because their start could not be
    /// established (review of #675): see `LeftOut`.
    born_deferred: HashMap<(String, i32), LeftOut>,
    /// Under `latest`, where each partition began that no batch was committed
    /// of yet. The group holds them as its offsets, so that a restart begins
    /// there too, and not at the end the log has then (`commit_starts`).
    starts: BTreeMap<(String, i32), i64>,
    /// When `starts` are committed again; `None` for at once.
    starts_due: Option<Instant>,
    /// How often `starts` were committed since one was added.
    starts_committed: u32,
    /// Topics neither the ledger nor the group knew when this process began to
    /// read them: `latest` starts them at the end of the log.
    first_read: HashSet<String>,
    /// Topics missing from discovery, and since when. Their per-partition
    /// state is forgotten only after `PARTITION_CACHE_TTL`: one listing that
    /// misses a topic (a lagging broker) must not make it look new when it
    /// comes back (review of #675).
    gone_since: HashMap<String, Instant>,
    /// Says which topics the brokers no longer list.
    topics: crate::topics::Topics,
    /// The partition lists the last `discover_sources` saw, handed to the
    /// next read pass so it re-checks partition counts without a request of
    /// its own (#675 follow-up).
    discovered: std::sync::Mutex<Option<HashMap<String, Vec<i32>>>>,
    /// Rate limit for the read path's repeated warnings (#675 follow-up).
    warnings: WarnLimiter,
    stand_in: StandIn,
}

/// How long a cached partition list is trusted.
///
/// While partition counts are re-checked (`recheck_partition_counts`), every
/// re-check refreshes the entries it confirms, so a topic's entry only
/// expires when re-checks stop answering for it.
///
/// Must comfortably exceed a full engine cycle, or the cache expires before it
/// is reused and the metadata storm returns. A cycle reads sources sequentially
/// with a 2s poll each, so ~28 topics is already ~56s - a 60s TTL would expire
/// every entry mid-cycle under exactly the load this cache exists for. Five
/// minutes leaves generous headroom while still picking up a repartitioned topic
/// promptly.
const PARTITION_CACHE_TTL: Duration = Duration::from_secs(300);

impl KafkaSource {
    /// Say once per topic what of its records the archive does not keep.
    /// Returns whether it was news.
    fn say_not_kept(
        &mut self,
        topic: &str,
        what: NotKept,
        (partition, offset): (i32, i64),
    ) -> bool {
        let said = self.said_not_kept.entry(topic.to_owned()).or_default();
        if !said.insert(what) {
            return false;
        }
        count_partition_event(what.event());
        tracing::warn!(
            event = what.event(),
            topic,
            partition,
            offset,
            "topic {topic}: {} (first seen at partition {partition}, offset {offset}). The archive \
             holds the values of the records, one after the other, each ended by a newline: do not \
             let the topic expire if you need more than that back",
            what.what()
        );
        true
    }

    /// The memory that the records of a backlog may take while they wait to be
    /// sealed; no limit unless set. As long as one full buffer for each partition
    /// fits, the topic that ends a pass is not paused, and the next pass goes on
    /// at once with what the client has fetched (#1370).
    ///
    /// Where it does not fit, that topic is paused like one that is full while
    /// the pass goes on. That is slow, but nothing bounds the sum of the buffers,
    /// so a backlog of many partitions is not read faster than it was.
    pub fn with_room_for_buffers(mut self, bytes: usize) -> Self {
        self.room_for_buffers = bytes;
        self
    }

    /// What [`Self::with_room_for_buffers`] was given. For tests.
    #[doc(hidden)]
    pub fn room_for_buffers(&self) -> usize {
        self.room_for_buffers
    }

    /// How many times this adapter has (re)assigned its partitions, each a
    /// restart of every partition's fetcher. For tests: a pass that fills its
    /// budget must not cause one.
    #[doc(hidden)]
    pub fn assignments(&self) -> u64 {
        self.assignments
    }

    pub fn new(cfg: KafkaSourceConfig, format: TelemetryFormat) -> Result<Self, VtopError> {
        let include = Regex::new(&cfg.topic_include_regex)
            .map_err(|e| VtopError::Config(format!("bad topic_include_regex: {e}")))?;
        let exclude = Regex::new(&cfg.topic_exclude_regex)
            .map_err(|e| VtopError::Config(format!("bad topic_exclude_regex: {e}")))?;
        Ok(Self {
            cfg,
            format,
            include,
            exclude,
            consumer: None,
            cursors: HashMap::new(),
            known_committed: HashMap::new(),
            group_at_first_rewind: HashMap::new(),
            topic_ids: TopicIds::default(),
            resumed_by: HashMap::new(),
            switching: HashMap::new(),
            from_beginning: HashSet::new(),
            unproven: HashSet::new(),
            recreated: HashSet::new(),
            group_at: HashMap::new(),
            assigned: Vec::new(),
            delivered: HashMap::new(),
            last_retention_check: None,
            position_retry: RETENTION_CHECK_RETRY,
            counted_lost: HashMap::new(),
            stepped_over: Default::default(),
            begun_over: HashMap::new(),
            past_markers: HashMap::new(),
            stored_at: HashMap::new(),
            group_stood: HashMap::new(),
            log_began: HashMap::new(),
            waiting: crate::waiting::Waiting::default(),
            unreadable: Default::default(),
            open_transactions: Default::default(),
            seen: HashSet::new(),
            pending_lost: BTreeMap::new(),
            said_not_kept: HashMap::new(),
            paused: Vec::new(),
            room_for_buffers: usize::MAX,
            another_pass_follows: false,
            owed: HashMap::new(),
            records_left: false,
            listen_for: Vec::new(),
            listening_since: None,
            cuts: HashMap::new(),
            handed_back: HashMap::new(),
            not_started: BTreeSet::new(),
            #[cfg(test)]
            scripted_ids: std::collections::VecDeque::new(),
            refused_cuts: Vec::new(),
            cut_check_cursor: 0,
            liveness: PartitionLiveness::default(),
            assignments: 0,
            stall_reassigns: 0,
            partitions: PartitionCache::default(),
            stored_since: HashMap::new(),
            pin_deferred: HashMap::new(),
            has_commit: HashSet::new(),
            born_deferred: HashMap::new(),
            starts: BTreeMap::new(),
            starts_due: None,
            starts_committed: 0,
            first_read: HashSet::new(),
            gone_since: HashMap::new(),
            topics: Default::default(),
            discovered: std::sync::Mutex::new(None),
            warnings: WarnLimiter::default(),
            stand_in: StandIn::default(),
        })
    }

    /// Say what retention took, for every assigned partition (#361).
    ///
    /// PERIODIC, NOT ASSIGNMENT-TRIGGERED, and that is the second design this
    /// had. Hooking it to a changed assignment missed both cases it exists
    /// for (review):
    ///
    /// - **After a restart** the desired offset is `Offset::Stored` — the
    ///   group commit is librdkafka's to resolve — so a guard that only
    ///   accepted a concrete offset skipped the primary case entirely.
    /// - **While lagging** the assignment never changes. Retention cannot
    ///   overtake a cursor between two consecutive passes, which is true and
    ///   beside the point: it does so over hundreds of them.
    ///
    /// One mechanism covers both. The offset compared is the one this source
    /// would read NEXT — the in-memory cursor where there is one, the group's
    /// committed offset otherwise — which is exactly the position retention
    /// can have moved past.
    ///
    /// Reports; does not decide. Whether the adapter should REFUSE to resume
    /// past a gap is a deployment question — refusing turns a partial archive
    /// into no archive — and it stays on #361.
    ///
    /// Never fails the pass. A broker that will not answer has not lost
    /// anything; it has only declined to say, and turning that into a read
    /// failure would trade a real archive for a diagnostic.
    ///
    /// Accumulates the records NEWLY observed lost into `pending_lost`, per
    /// topic — deduplicated against what previous checks already counted, so
    /// the counter fed downstream counts each record exactly once however
    /// long the gap persists. Per topic and not one sum, because the topic
    /// names the stream and the stream names the tenant the loss belongs to.
    /// Observation and delivery are split on purpose: the count reaches the
    /// engine only via a pass that returns `Ok`, and this pass can still
    /// fail after the check ran — the accumulator holds the debt until a
    /// pass completes (see `pending_lost`). Passes where the interval gate
    /// skips the check accumulate nothing, which is "nothing new observed",
    /// not "nothing lost".
    fn report_retention_gaps(&mut self) {
        // Retention moves on the scale of hours. Once a minute is free, and
        // an unbounded network call on a read path is the mistake #374 was
        // made of — so both the interval and each query are bounded.
        if self
            .last_retention_check
            .is_some_and(|at| at.elapsed() < RETENTION_CHECK_INTERVAL)
        {
            return;
        }
        let began = Instant::now();
        self.last_retention_check = Some(began);

        // The in-memory cursor is what this process would read next; the group
        // commit is what a fresh one would. Whichever exists is the position
        // retention can have moved past. ONE call for every partition that has
        // no cursor, rather than one per partition.
        let mut next: HashMap<(String, i32), i64> = HashMap::new();
        let mut unread = Vec::new();
        // One that cannot be read is left out, and its log is cut like any
        // other.
        let mut looked_at = self.assigned.clone();
        looked_at.extend(self.unreadable.left_out().cloned());
        for key in &looked_at {
            match self.next_to_read(key) {
                Some(at) => {
                    next.insert(key.clone(), at);
                }
                None => unread.push(key.clone()),
            }
        }
        let answers = match unread.is_empty() {
            true => HashMap::new(),
            false => self.group_committed_answers(&unread).unwrap_or_default(),
        };
        let no_position = unread.iter().filter(|key| !answers.contains_key(*key));
        let no_position = no_position.count();
        // Those read from the start of their logs, whatever that is by then.
        let mut from_start = HashSet::new();
        let latest = resets_to_latest(&self.cfg.auto_offset_reset);
        for (key, at) in answers {
            self.note_group_stands_at(&key, at);
            if let Some(at) = at {
                next.insert(key, at);
            } else if !latest {
                from_start.insert(key);
            }
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return;
        };
        // Each leader is asked once for all of its partitions, and one that
        // does not answer holds the pass up for its share of the time only.
        let assigned = looked_at;
        let mut lows = list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &assigned,
            Offset::Beginning,
            |_| None,
        );
        let answered: Vec<((String, i32), i64)> = assigned
            .iter()
            .filter_map(|key| Some((key.clone(), *lows.get(key)?.as_ref().ok()?)))
            .collect();
        let there: Vec<(String, i32)> = answered.iter().map(|(key, _)| key.clone()).collect();
        let highs = list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &there,
            Offset::End,
            |_| None,
        );
        let stands_at = positions(consumer);
        let mut end_fell: Vec<((String, i32), i64, i64, i64)> = Vec::new();
        for (key, low) in &answered {
            let low = *low;
            let position = next.get(key).copied();
            if let Some(Ok(high)) = highs.get(key) {
                if let Some(position) = end_below_position(position, *high) {
                    end_fell.push((key.clone(), position, low, *high));
                }
            }
            if position.is_none() && !latest {
                self.log_began.entry(key.clone()).or_insert(low);
            }
            if let Some(position) = position.or_else(|| self.unread_from(key)) {
                self.note_lost(key, position, low);
            }
        }
        // One that cannot be read is not assigned, and has a line of its own.
        self.waiting
            .retain(|key| self.assigned.binary_search(key).is_ok());
        for key in &self.assigned {
            // The client can be past markers and aborted records, of which it
            // gives nothing. An assign and a seek set its position back.
            let position = next.get(key).max(stands_at.get(key)).copied();
            self.waiting.read_on(key, position);
            let low = lows.get(key).and_then(|low| low.as_ref().ok());
            let high = highs.get(key).and_then(|high| high.as_ref().ok());
            let (Some(low), Some(high)) = (low, high) else {
                continue;
            };
            if position.is_some() || from_start.contains(key) {
                self.waiting.look(key, position, *low, *high, began);
            }
        }
        self.say_what_waits(began);
        let now = Instant::now();
        let not_known = assigned.len() - answered.len();
        if no_position > 0 {
            // Asked again soon: once a record has come, the gap below it is
            // not seen any more.
            let sooner = RETENTION_CHECK_INTERVAL - self.position_retry;
            self.last_retention_check = now.checked_sub(sooner);
            self.position_retry = (self.position_retry * 2).min(RETENTION_CHECK_INTERVAL);
            if let Some(suppressed) = self.warnings.allow("retention-position", now) {
                tracing::warn!(
                    partitions = no_position,
                    suppressed,
                    "it is not known whether retention has removed unread records of some kafka \
                     partitions, because the group coordinator did not say where the group stands. \
                     It is asked again. Check the coordinator if this repeats"
                );
            }
        } else {
            self.position_retry = RETENTION_CHECK_RETRY;
        }
        if not_known > 0 {
            if let Some(suppressed) = self.warnings.allow("retention-look", now) {
                let mut silent = assigned
                    .iter()
                    .filter_map(|key| Some((key, lows.remove(key)?.err()?)));
                let (first, why) = silent.next().unzip();
                tracing::warn!(
                    partitions = not_known,
                    ?first,
                    why,
                    suppressed,
                    "it is not known whether retention has removed unread records of some kafka \
                     partitions, because their leaders did not say it. They are asked again in a \
                     minute. Check the broker named in why if this repeats"
                );
            }
        }
        // #675 follow-up: an end offset below the position this process holds
        // cannot happen in a live log. Reported, not acted on: see
        // `end_below_position`.
        for ((topic, partition), position, low_watermark, high_watermark) in end_fell {
            count_partition_event("recreated_or_truncated");
            self.partitions.suspects.insert(topic.clone());
            let subject = format!("end:{topic}:{partition}");
            if let Some(suppressed) = self.warnings.allow(&subject, now) {
                tracing::warn!(
                    topic = %topic,
                    partition,
                    position,
                    high_watermark,
                    low_watermark,
                    suppressed,
                    "kafka partition's end offset fell below this consumer's position: the topic \
                     was deleted and recreated, or its log was truncated (unclean leader \
                     election). The engine asks for the topic's id now. If it changed, the \
                     next line says so and the new topic is read from its beginning: nothing \
                     to do. If no such line follows, the broker answers the next fetch out of \
                     range, and the log is read from its start. If the topic was recreated and \
                     the broker gives no topic ids, records of the new topic can be missing \
                     from the archive and a restart does not read them: see \
                     VtopKafkaTopicRecreated in the runbooks (#675)"
                );
            }
        }
    }

    /// Name the partitions that hold records of which nothing is read. The
    /// client is left alone: that is for the stall check.
    fn say_what_waits(&mut self, now: Instant) {
        if let Some(metrics) = vtop_core::telemetry::metrics() {
            let secs = self.waiting.longest(now).as_secs();
            metrics
                .kafka_longest_wait_seconds
                .set(i64::try_from(secs).unwrap_or(i64::MAX));
        }
        let Some(found) = self.waiting.too_long(now) else {
            return;
        };
        if let Some(suppressed) = self.warnings.allow("waiting", now) {
            tracing::warn!(
                partitions = found.partitions,
                longest_secs = found.longest.as_secs(),
                lag = found.lag,
                named = %found.named,
                suppressed,
                "kafka partitions are still waiting: they hold records, and none was read of them \
                 for ten minutes or longer. The ones that wait longest are named. If others have a \
                 backlog, or the store takes less than arrives, they can wait until that is over, \
                 and the topic's retention goes on meanwhile: raise it if it could reach them. If \
                 only one waits and the others are read to their ends, look at its leader and for \
                 other lines that name it"
            );
        }
    }

    /// Take the partitions that cannot be read out of what this pass reads
    /// ([`crate::unreadable`]), and look for the one an error came from.
    fn leave_out_unreadable(&mut self, desired: &mut Vec<(String, i32, Offset)>) {
        if self.unreadable.is_empty() {
            return;
        }
        let wanted: BTreeMap<(String, i32), Offset> = desired
            .iter()
            .map(|(topic, p, at)| ((topic.clone(), *p), *at))
            .collect();
        self.unreadable.wanted(&wanted);
        let to_try = self.unreadable.to_try(Instant::now()).into_iter();
        let to_try: Vec<((String, i32), Offset)> = to_try
            .filter_map(|key| wanted.get(&key).map(|at| (key.clone(), *at)))
            .collect();
        let probes = match (to_try.is_empty(), &self.consumer) {
            (false, Some(consumer)) => probe_partitions(&self.cfg, consumer, &to_try)
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "could not ask which kafka partition cannot be read");
                    vec![Probe::Silent; to_try.len()]
                }),
            _ => vec![Probe::Silent; to_try.len()],
        };
        let now = Instant::now();
        for ((key, at), probe) in to_try.into_iter().zip(probes) {
            match self.unreadable.tried(&key, at, probe, now) {
                Change::None => {}
                Change::BackIn => tracing::info!(
                    topic = %key.0,
                    partition = key.1,
                    offset = ?at,
                    "a kafka partition that could not be read can be read again"
                ),
                Change::NoAnswer => tracing::warn!(
                    topic = %key.0,
                    partition = key.1,
                    offset = ?at,
                    "a kafka partition did not say whether it can be read, after an error that \
                     may be its own. It is read as before, and asked again after the next such \
                     error. Check its leader if this repeats"
                ),
                Change::LeftOut { error, say } => {
                    count_partition_event("unreadable");
                    if say {
                        tracing::error!(
                            topic = %key.0,
                            partition = key.1,
                            offset = ?at,
                            error,
                            "a kafka partition cannot be read from this offset on. It is left out \
                             and tried again every minute, and every other partition is read. \
                             Nothing in it is skipped, so nothing behind the offset is archived \
                             until this is repaired, and the topic's retention goes on: see \
                             VtopKafkaPartitionUnreadable in the runbooks"
                        );
                    }
                }
            }
        }
        desired.retain(|(topic, p, _)| !self.unreadable.leaves_out(&(topic.clone(), *p)));
    }

    /// Where this process has read `key` to: past the last record, and past a
    /// marker of a transaction behind it.
    fn read_to(&self, key: &(String, i32)) -> Option<i64> {
        let read = self.delivered.contains_key(key);
        self.next_to_read(key).filter(|_| read)
    }

    /// The same, and where the group stands for a partition that is assigned
    /// there and has not delivered yet.
    fn next_to_read(&self, key: &(String, i32)) -> Option<i64> {
        let at = self.position_of_record(key)?;
        let past = self.past_markers.get(key).filter(|past| past.0 == at);
        Some(past.map_or(at, |past| past.1.max(at)))
    }

    /// [`Self::next_to_read`], without the markers behind it.
    fn position_of_record(&self, key: &(String, i32)) -> Option<i64> {
        let delivered = self.delivered.get(key).copied();
        // Not assigned, so it delivers nothing. The group's offset can be one
        // from long ago.
        let left_out_at = || self.unreadable.left_out_at(key);
        let stored_at = || self.stored_at.get(key).copied().flatten();
        delivered.or_else(left_out_at).or_else(stored_at)
    }

    /// Where `key` is read from if no record of it was read yet and the group
    /// has nothing of it: where its log began at the first look. Not before the
    /// group has answered: it can stand further on, and what is below that is
    /// not lost.
    fn unread_from(&self, key: &(String, i32)) -> Option<i64> {
        let has_nothing = matches!(self.stored_at.get(key), Some(None));
        let began = self.log_began.get(key).copied();
        began.filter(|_| has_nothing && !self.seen.contains(key))
    }

    /// Count and say what retention removed between `position`, the next
    /// offset to read, and `low`, the oldest one there was then.
    fn note_lost(&mut self, key: &(String, i32), position: i64, low: i64) {
        let Some(lost) = retention_gap(Some(position), low) else {
            return;
        };
        let newly = newly_lost(Some(position), low, self.counted_lost.get(key));
        if newly == 0 {
            return;
        }
        // The ledger and the group end at the last record. What is at the next
        // offset is known only to the process that read past it.
        let unknown = !self.seen.contains(key) || self.begun_over.get(key) == Some(&position);
        let maybe_a_marker = lost == 1 && unknown;
        if !maybe_a_marker {
            *self.pending_lost.entry(key.0.clone()).or_insert(0) += newly;
        }
        // Never taken back: a broker answer whose watermark went backwards
        // (leader change, absurd input) must not re-open loss that was already
        // counted once.
        self.count_as_lost(key, position, low);
        if maybe_a_marker {
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                offset = position,
                "retention removed one offset that this source had not read since its start. If \
                 the topic is written with transactions, it was the marker at the end of one, and \
                 nothing is lost. Otherwise one record is. It is not counted (#361)"
            );
            return;
        }
        tracing::warn!(
            topic = %key.0,
            partition = key.1,
            resuming_from = position,
            oldest_available = low,
            records_lost = lost,
            "retention removed records this source had not read: the commit rule \
             covers records the engine read, and these were never read, never \
             manifested and never verified. records_lost is the most it can be: \
             what the client had fetched before can still be archived. Size retention \
             above worst-case lag and monitor consumer lag independently (#361)"
        );
    }

    fn count_as_lost(&mut self, key: &(String, i32), from: i64, to: i64) {
        self.counted_lost
            .entry(key.clone())
            .or_default()
            .add(from, to);
    }

    /// Count what retention had removed of a step from `from` to `to`, now
    /// that the log starts at `low`.
    fn settle_step(&mut self, key: &(String, i32), low: i64, (from, to): (i64, i64)) {
        // The client goes on where the log starts, so a step that retention
        // made ends there. A log that starts further on has moved since, and
        // may have held one offset more then: the marker of a transaction.
        if low > to && to - from == 1 {
            if newly_lost(Some(from), to, self.counted_lost.get(key)) > 0 {
                self.count_as_lost(key, from, to);
                // A segment of small transactions has many of them.
                let subject = format!("step:{}:{}", key.0, key.1);
                let Some(suppressed) = self.warnings.allow(&subject, Instant::now()) else {
                    return;
                };
                tracing::warn!(
                    topic = %key.0,
                    partition = key.1,
                    offset = from,
                    oldest_available = low,
                    suppressed,
                    "a read stepped over one offset, and retention has removed that part of the \
                     log since. If the topic is written with transactions, it can be the marker \
                     at the end of one, and nothing is lost. Otherwise it can be one record that \
                     was lost. It is not counted (#361)"
                );
            }
            return;
        }
        // What came at `to` was in the log, whatever has gone since.
        self.note_lost(key, from, low.min(to));
    }

    /// Ask where the logs start that a read stepped over offsets of, and count
    /// what retention had removed there. The look once a minute cannot see
    /// that any more: the position is past it.
    fn settle_steps(&mut self) {
        let now = Instant::now();
        let due = self.stepped_over.due(now);
        let Some(consumer) = self.consumer.as_ref().filter(|_| !due.is_empty()) else {
            return;
        };
        let lows = list_offsets_within(consumer, &due, Offset::Beginning, LEADER_SHARE);
        // One leader that hangs fails the question for all.
        let lows = if lows.is_empty() && due.len() > 1 {
            let each = list_offsets_by_leader(
                consumer,
                Some((&self.cfg, &mut self.stand_in)),
                &due,
                Offset::Beginning,
                |_| None,
            );
            known(each)
        } else {
            lows
        };
        let now = Instant::now();
        let not_known = due.len() - lows.len();
        if not_known > 0 {
            if let Some(suppressed) = self.warnings.allow("retention-step", now) {
                tracing::warn!(
                    partitions = not_known,
                    first = ?due.iter().find(|key| !lows.contains_key(*key)),
                    suppressed,
                    "a read stepped over offsets of some kafka partitions, and their leaders did \
                     not say where the log starts, so it is not known whether retention had \
                     removed records there. They are asked again. A stop of the engine before \
                     they answer leaves the loss uncounted"
                );
            }
        }
        for settled in self.stepped_over.answered(&due, &lows, now) {
            for &step in &settled.steps {
                self.settle_step(&settled.key, settled.start, step);
            }
            self.say_steps_not_kept(&settled);
        }
    }

    fn say_steps_not_kept(&mut self, settled: &crate::stepped_over::Settled) {
        if settled.not_kept == 0 {
            return;
        }
        let (topic, partition) = &settled.key;
        let subject = format!("steps:{topic}:{partition}");
        if let Some(suppressed) = self.warnings.allow(&subject, Instant::now()) {
            tracing::warn!(
                topic = %topic,
                partition,
                oldest_available = settled.start,
                steps = settled.not_kept,
                suppressed,
                "reads stepped over offsets of this kafka partition more often than is kept, and \
                 retention has removed that part of the log. The shortest steps were not looked \
                 at. If records were lost there, they are not counted (#361)"
            );
        }
    }

    /// `first` is the first offset a pass got of `key`. Notes what it stepped
    /// over since the one before.
    fn note_first(&mut self, key: &(String, i32), first: i64) {
        let expected = self.next_to_read(key).or_else(|| self.unread_from(key));
        let Some(expected) = expected.filter(|&at| at < first) else {
            return;
        };
        self.note_begun_over(key, expected);
        self.stepped_over.note(key, expected, first);
    }

    /// The process has read no record of `key` yet, so it cannot tell what was
    /// at `at`. Kept, since the leader can answer after the first record.
    fn note_begun_over(&mut self, key: &(String, i32), at: i64) {
        if !self.seen.contains(key) {
            self.begun_over.insert(key.clone(), at);
        }
    }

    /// Refuse the cuts whose remaining range the log no longer holds (#626,
    /// review of PR 3), from each partition's low watermark. A pass that
    /// delivers an offset above the cut finds out by itself
    /// (`MultiTopicAcc::unreachable`); an idle partition delivers nothing, so
    /// without this its window would be held as rebuilding for as long as it
    /// stays idle. Only partitions with a cut are asked, each query bounded,
    /// so a pass without a rebuild makes no call.
    fn refuse_expired_cuts(&mut self) {
        if self.cuts.is_empty() {
            return;
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return;
        };
        let mut keys: Vec<(String, i32)> = self
            .cuts
            .keys()
            .filter(|key| self.assigned.contains(key))
            .cloned()
            .collect();
        // A stable order, so the rotation reaches every partition in turn.
        keys.sort();
        let (answers, next_round) = watermark_round(
            &keys,
            self.cut_check_cursor,
            CUT_CHECK_BUDGET,
            Duration::from_secs(WATERMARK_TIMEOUT_SECONDS),
            // Not both ends: a leader can know its log's start and not the end.
            |key, timeout| {
                let key = std::slice::from_ref(key);
                let low = list_offsets_within(consumer, key, Offset::Beginning, timeout);
                low.into_values().next()
            },
        );
        self.cut_check_cursor = next_round;
        for (key, low_watermark) in answers {
            let next = self.delivered.get(&key).copied();
            let Some(cuts) = self.cuts.get_mut(&key) else {
                continue;
            };
            for (end, start) in expired_cuts(cuts, next, low_watermark) {
                cuts.remove(&end);
                self.refused_cuts.push(crate::file_source::RefusedCut {
                    path: key.0.clone(),
                    partition: Some(key.1),
                    start: u64::try_from(start).unwrap_or_default(),
                    end: u64::try_from(end + 1).unwrap_or_default(),
                    reason: LOG_MOVED_PAST,
                    gone: true,
                });
            }
            if cuts.is_empty() {
                self.cuts.remove(&key);
            }
        }
    }

    /// Convert everything observed-but-undelivered into report entries,
    /// leaving the accumulator empty. Called ONLY on paths that return a
    /// successful report — the empty-assignment early return included,
    /// since a debt whose topic was deleted has no polling pass left to
    /// wait for. A drain on a failing path is exactly the dropped count
    /// `pending_lost` exists to prevent.
    fn take_pending_losses(&mut self) -> Vec<SourceRetentionLoss> {
        std::mem::take(&mut self.pending_lost)
            .into_iter()
            .map(|(source_name, records)| SourceRetentionLoss {
                source_name,
                records,
            })
            .collect()
    }

    /// The id the broker last gave `topic`, if it gave one.
    pub fn topic_id_of(&self, topic: &str) -> Option<String> {
        self.topic_ids.current(topic).map(str::to_owned)
    }

    /// Ask the broker for the ids of `topics` when they are not held or are
    /// due again, and start a topic whose id changed from its beginning.
    /// Never fails the caller: a topic whose id is unknown is archived with
    /// none, as before ids existed, and asked again after [`TOPIC_ID_RETRY`].
    fn refresh_topic_ids(&mut self, topics: &[String]) {
        let now = Instant::now();
        if !self.partitions.suspects.is_empty() {
            self.topic_ids.asked = None;
        }
        if topics.is_empty() || !self.topic_ids.due(topics, now) {
            return;
        }
        // The topics already held are asked again with the new ones, so one
        // call per round refreshes them all.
        let mut ask: Vec<String> = self.topic_ids.ids.keys().cloned().collect();
        for topic in topics {
            if !ask.contains(topic) {
                ask.push(topic.clone());
            }
        }
        match self.describe_topics(&ask) {
            Ok(answers) => {
                self.take_topic_ids(&ask, answers, now);
                self.partitions.suspects.clear();
            }
            Err(e) => {
                self.topic_ids.failed = Some(now);
                if let Some(suppressed) = self.warnings.allow("topic-ids", now) {
                    tracing::warn!(
                        error = %e,
                        suppressed,
                        "could not ask the broker for topic ids. The engine reads on and asks \
                         again shortly, but until it gets an answer it cannot see that a topic \
                         was deleted and recreated: records of the new topic could be skipped, \
                         and new ranges may be recorded without an id, which a restart resumes \
                         by the newest committed row. Check that the brokers are 2.8 or later \
                         and that the engine's principal may describe the topics"
                    );
                }
            }
        }
    }

    /// A replay can take many passes after a restart with smaller batches.
    /// Keep checking its topic id through the recorded end even if the engine
    /// cannot hold the whole window in memory to rebuild its original cut.
    pub fn guard_replay_through(&mut self, end: &ProgressMarker) {
        let ProgressMarker::Kafka {
            topic,
            partition,
            end_offset,
            topic_id,
            ..
        } = end
        else {
            return;
        };
        if self.foreign_group(end).is_some() {
            return;
        }
        if let Some(range) = self.handed_back.get_mut(&(topic.clone(), *partition)) {
            if topic_id.as_ref().is_none_or(|id| id == &range.topic_id) {
                range.through = range.through.max(*end_offset);
            }
        }
    }

    /// The partitions that are not read yet, as `topic[partition]`: where to
    /// start in them is not known, or whether their topic is still the one a
    /// range handed back was read from. A recreated topic whose partitions are
    /// not listed yet is named alone. One that cannot be read is named, and so
    /// are all that are asked whether they can, after an error that is one of
    /// theirs. Finding no records says nothing about any of them.
    pub fn partitions_waiting(&self) -> Vec<String> {
        let ranges = self.handed_back.iter();
        let mut waiting: BTreeSet<(&str, Option<i32>)> = ranges
            .filter(|(_, range)| range.ask_at.is_some())
            .map(|((topic, partition), _)| (topic.as_str(), Some(*partition)))
            .collect();
        let not_started = self.not_started.iter();
        waiting.extend(not_started.map(|(topic, partition)| (topic.as_str(), *partition)));
        let suspects = self.unreadable.suspects();
        waiting.extend(suspects.map(|(topic, partition)| (topic.as_str(), Some(*partition))));
        let name = |(topic, partition): (&str, Option<i32>)| match partition {
            Some(partition) => format!("{topic}[{partition}]"),
            None => topic.to_owned(),
        };
        waiting.into_iter().map(name).collect()
    }

    /// The topics this engine reads or has read that the brokers did not list
    /// when they were last asked. Nothing is read of them, and no read fails.
    pub fn topics_not_listed(&self) -> Vec<String> {
        self.topics.not_listed()
    }

    /// In how long a pass asks which partition gave an error. `None` if there is
    /// nothing to ask.
    pub fn next_search(&self) -> Option<Duration> {
        self.unreadable.next_search(Instant::now())
    }

    /// The partitions of `keys` that an open transaction holds up now, and
    /// those that a broker named both ends of the log for: with open
    /// transactions, and without. In this order, so records that arrive in
    /// between are not taken for one. The start of the log is asked for last,
    /// so one that retention cuts in between is not taken for another.
    fn ask_open_transactions(
        &self,
        keys: &[(String, i32)],
        stand_in: &mut StandIn,
    ) -> (Vec<(String, i32)>, Vec<Open>) {
        let (Some(committed), false) = (&self.consumer, keys.is_empty()) else {
            return (Vec::new(), Vec::new());
        };
        // Of its own, for these questions only: a consumer has one level.
        let with_open: KafkaResult<BaseConsumer> = build_client_config(&self.cfg)
            .map_err(|e| KafkaError::ClientCreation(e.to_string()))
            .and_then(|mut config| config.set("isolation.level", "read_uncommitted").create());
        let Ok(with_open) = with_open else {
            return (Vec::new(), Vec::new());
        };
        // New as it is, it needs no other. One would not read uncommitted records.
        let ends = list_offsets_by_leader(&with_open, None, keys, Offset::End, |_| None);
        let known = |key: &&(String, i32)| ends.get(*key).is_some_and(Result::is_ok);
        let keys: Vec<(String, i32)> = keys.iter().filter(known).cloned().collect();
        let firsts = list_offsets_by_leader(
            committed,
            Some((&self.cfg, &mut *stand_in)),
            &keys,
            Offset::End,
            |_| None,
        );
        let (mut asked, mut held) = (Vec::new(), Vec::new());
        for key in keys {
            let (Some(Ok(end)), Some(Ok(first))) = (ends.get(&key), firsts.get(&key)) else {
                continue;
            };
            if end > first {
                held.push((key.clone(), *first, *end));
            }
            asked.push(key);
        }
        let held_keys: Vec<(String, i32)> = held.iter().map(|(key, ..)| key.clone()).collect();
        let lows = list_offsets_by_leader(
            committed,
            Some((&self.cfg, &mut *stand_in)),
            &held_keys,
            Offset::Beginning,
            |_| None,
        );
        let open = held.into_iter().map(|(key, first, end)| Open {
            low: lows.get(&key).and_then(|low| low.as_ref().ok().copied()),
            key,
            first,
            end,
        });
        let open = open.collect();
        (asked, open)
    }

    /// The partitions with a transaction that is open now, and those that no
    /// broker said it of, as `topic[partition]`. Asks the brokers. Finding no
    /// records says nothing about what is behind the first one of a transaction.
    pub fn transactions_open(&self) -> (Vec<String>, Vec<String>) {
        let mut unknown = self.open_transactions.read();
        let (asked, open) = self.ask_open_transactions(&unknown, &mut StandIn::default());
        let asked: std::collections::HashSet<(String, i32)> = asked.into_iter().collect();
        unknown.retain(|key| !asked.contains(key));
        let name = |key: (String, i32)| format!("{}[{}]", key.0, key.1);
        let open = open.into_iter().map(|open| name(open.key)).collect();
        (open, unknown.into_iter().map(name).collect())
    }

    /// Name a partition that gives nothing because a transaction in it stays
    /// open (audit K7). Asks only for those that have given nothing since the
    /// last look, and never fails the pass.
    fn look_for_open_transactions(&mut self) {
        let keys = self.open_transactions.due(Instant::now());
        if keys.is_empty() {
            return;
        }
        let mut stand_in = std::mem::take(&mut self.stand_in);
        let (asked, open) = self.ask_open_transactions(&keys, &mut stand_in);
        self.stand_in = stand_in;
        let looked = self.open_transactions.looked(&asked, open, Instant::now());
        for (topic, partition) in looked.ended {
            tracing::info!(
                topic,
                partition,
                "the open transaction that held a kafka partition up has ended"
            );
        }
        for (open, say, age) in looked.held {
            count_partition_event("open_transaction");
            if say {
                tracing::warn!(
                    topic = %open.key.0,
                    partition = open.key.1,
                    read_to = open.first,
                    log_end = open.end,
                    seen_for_secs = age.as_secs(),
                    "a kafka partition is not read past a transaction that stays open. Nothing \
                     from there on is archived until it ends, records of other \
                     producers included, and the topic's retention goes on. If its producer is \
                     gone, end it: see VtopKafkaTransactionOpen in the runbooks"
                );
            }
        }
    }

    /// Look for open transactions this often. For live tests.
    #[doc(hidden)]
    pub fn look_for_open_transactions_every(&mut self, every: Duration) {
        self.open_transactions.look_every(every);
    }

    /// Remember which of the partitions `listed` for `sources` are not in
    /// `assigned`.
    fn note_not_started(
        &mut self,
        sources: &[DiscoveredSource],
        listed: &[Vec<i32>],
        assigned: &[(String, i32)],
    ) {
        let assigned: HashSet<(&str, i32)> =
            assigned.iter().map(|(t, p)| (t.as_str(), *p)).collect();
        for (source, partitions) in sources.iter().zip(listed) {
            let topic = &source.source_name;
            self.not_started.retain(|(of, _)| of != topic);
            if self.switching.contains_key(topic) {
                self.not_started.insert((topic.clone(), None));
                continue;
            }
            let left_out = partitions
                .iter()
                .filter(|p| !assigned.contains(&(topic.as_str(), **p)));
            self.not_started
                .extend(left_out.map(|p| (topic.clone(), Some(*p))));
        }
    }

    /// Before a pass reads: ask for the ids of the topics with a range to read
    /// again, where that is due. Also of one the pass does not read, because
    /// the broker does not list it: its range waits, and that is said. A topic
    /// found recreated here is not read, and the engine names the range as lost
    /// at the end of the same pass.
    fn confirm_handed_back(&mut self) {
        let now = Instant::now();
        let due = |range: &HandedBack| range.ask_at.is_some_and(|at| now >= at);
        let ask: BTreeSet<&String> = self
            .handed_back
            .iter()
            .filter(|(_, range)| due(range))
            .map(|((topic, _), _)| topic)
            .collect();
        let ask: Vec<String> = ask.into_iter().cloned().collect();
        if ask.is_empty() {
            return;
        }
        let answers = self.describe_topics(&ask);
        self.judge_handed_back(&ask, &answers);
        match answers {
            Ok(answers) => {
                let switching = &self.switching;
                let changed = self
                    .topic_ids
                    .learn(answers, now, |topic| switching.contains_key(topic));
                self.act_on_topic_ids(changed, now);
            }
            // The next question, for whichever topics, would wait as long. So
            // no range that waits asks before the ones asked for now do: a
            // broker that does not answer holds up the reading once in
            // `TOPIC_ID_RETRY`, not once for each topic that has a range to
            // read again. Two things can still ask, and wait, before that: a
            // range handed back in the meantime, and `finish_switches`.
            Err(_) => {
                let failed = Instant::now();
                self.topic_ids.failed = Some(failed);
                let next = failed + TOPIC_ID_RETRY;
                for range in self.handed_back.values_mut() {
                    range.ask_at = range.ask_at.map(|at| at.max(next));
                }
            }
        }
    }

    /// Whether the ranges to read again of the topics in `asked` may be read,
    /// or kept once read: only where `answers` give the id they were read
    /// under, and give it twice if another one was given before
    /// ([`Named::OwnSince`]). Any other partition waits. An answer that did not
    /// come says nothing, and neither does the id of an older topic, from a
    /// broker that has not learned of this one: both are asked for again a
    /// little later. A new id is asked for again by the next pass, which acts
    /// on it.
    fn judge_handed_back(
        &mut self,
        asked: &[String],
        answers: &Result<HashMap<String, Option<String>>, String>,
    ) {
        let now = Instant::now();
        let of_asked = |((topic, _), _): &(&(String, i32), &mut HandedBack)| asked.contains(topic);
        for ((topic, partition), range) in self.handed_back.iter_mut().filter(of_asked) {
            let answer = match answers {
                Ok(answers) => Ok(answers.get(topic).map(Option::as_deref)),
                Err(e) => Err(e.as_str()),
            };
            let retired = self.topic_ids.retired.get(topic);
            let Some(why) = range.judge(answer, retired, now) else {
                continue;
            };
            count_partition_event("start_deferred");
            let subject = format!("handed-back:{topic}:{partition}");
            if let Some(suppressed) = self.warnings.allow(&subject, now) {
                tracing::warn!(
                    topic = %topic,
                    partition,
                    topic_id = %range.topic_id,
                    why,
                    suppressed,
                    retry_secs = TOPIC_ID_RETRY.as_secs(),
                    "a kafka partition with a failed range to read again is not read yet: the \
                     broker did not confirm that the topic is still the one the range was read \
                     from (see why). If it was deleted and recreated, its records would be \
                     archived as that range. The engine asks again after retry_secs, skips \
                     nothing and reads every other partition. If this repeats, check the \
                     brokers and see VtopKafkaTopicRecreated in the runbooks"
                );
            }
        }
    }

    /// Take the broker's answers to an ask for `asked`, and act on what they
    /// say of a topic.
    fn take_topic_ids(
        &mut self,
        asked: &[String],
        answers: HashMap<String, Option<String>>,
        now: Instant,
    ) {
        let switching = &self.switching;
        let changed = self
            .topic_ids
            .record(asked, answers, now, |topic| switching.contains_key(topic));
        self.act_on_topic_ids(changed, now);
    }

    /// Act on `changed`, and on the first id of a topic resumed without one.
    fn act_on_topic_ids(&mut self, changed: Vec<TopicRecreated>, now: Instant) {
        for (topic, id, needed) in std::mem::take(&mut self.topic_ids.disputed) {
            tracing::warn!(
                topic = %topic,
                given = %id,
                held = self.topic_ids.current(&topic).unwrap_or("unknown"),
                answers_needed = needed,
                "a broker names an id of the kafka topic {topic} that the engine takes for an \
                 older topic's. The engine goes on with the id it holds. Only if this one is \
                 given answers_needed times in a row, a minute apart, does it take it, and then \
                 it reads the whole topic from its beginning again. Look for a broker that has \
                 lost its controller"
            );
        }
        for change in changed {
            self.topic_recreated(&change, now);
        }
        self.judge_resumed(now);
        // A range of another topic than the one that exists is not read again:
        // the engine finds it `source_replaced`.
        let ids = &self.topic_ids;
        self.handed_back
            .retain(|(topic, _), range| ids.current(topic).is_none_or(|id| id == range.topic_id));
    }

    /// The first id of a topic that was resumed without one can show that the
    /// positions its partitions were given are of an older topic.
    fn judge_resumed(&mut self, now: Instant) {
        let known: Vec<(String, String)> = self
            .resumed_by
            .keys()
            .filter_map(|topic| Some((topic.clone(), self.topic_id_of(topic)?)))
            .collect();
        for (topic, id) in known {
            self.judge_topic(&topic, &id, Some(now));
        }
    }

    /// If a row or a range handed back names another id than `id`, the one
    /// `topic` has, put every partition where a start that knows all that is
    /// known now puts it. Until then the newest row decided, whichever topic
    /// it is of, or a range handed back moved the partition.
    ///
    /// - No partition has a row of `id`: the topic was recreated since
    ///   (`topic_recreated`).
    /// - Some have: it was recreated earlier. They go on from there, and every
    ///   other partition starts at its beginning, also one the ledger does not
    ///   name: under `latest` it was assigned at the end.
    ///
    /// Where nothing names another id, the topic is the one that was read, and
    /// its partitions go on where they are.
    ///
    /// `found` is when a running engine found it; `None` while it starts,
    /// before anything is read.
    fn judge_topic(&mut self, topic: &str, id: &str, found: Option<Instant>) {
        let Some(partitions) = self.resumed_by.get(topic) else {
            return;
        };
        let was = partitions.values().find_map(|held| held.other_id(id));
        let Some(was) = was.map(str::to_owned) else {
            return;
        };
        let mut restart = Vec::new();
        let mut lower = Vec::new();
        for (&partition, held) in partitions {
            let Some(end) = held.resume_end(id) else {
                restart.push(partition);
                continue;
            };
            let resume_at = end.saturating_add(1);
            let moved = held.handed_back.iter().any(|of| of.as_deref() != Some(id));
            // One the ledger did not place is read from the start of its log.
            let above = moved || held.placed_at.is_some_and(|at| at > resume_at);
            if above && !held.other_log {
                lower.push((partition, resume_at));
            }
        }
        if let (true, Some(at)) = (restart.len() == partitions.len(), found) {
            let change = TopicRecreated {
                topic: topic.to_owned(),
                was,
                now: id.to_owned(),
                again: false,
            };
            self.topic_recreated(&change, at);
            return;
        }
        if let Some((listed, _)) = self.partitions.entries.get(topic) {
            restart.extend(listed.iter().filter(|p| !partitions.contains_key(*p)));
        }
        self.resumed_by.remove(topic);
        self.recreated_before_start(topic);
        for (partition, resume_at) in lower {
            let key = (topic.to_owned(), partition);
            if self.position(&key).is_some_and(|at| at <= resume_at) {
                self.known_committed.insert(key, resume_at);
                continue;
            }
            tracing::info!(
                topic,
                partition,
                resume_at,
                "the partition was resumed after a range of the topic as it was before it was \
                 recreated, or after one recorded without a topic id; it goes back to where the \
                 ledger has the new topic committed, and what was read since can be archived \
                 twice"
            );
            self.forget_partitions(&|of| *of == key);
            self.known_committed.insert(key.clone(), resume_at);
            let cur = self.cursors.entry(key).or_default();
            cur.committed_offset = Some(resume_at);
            cur.rewound = true;
        }
        if !restart.is_empty() {
            self.warn_read_from_beginning(topic, &restart);
            let keys = restart.into_iter().map(|p| (topic.to_owned(), p));
            let keys: HashSet<(String, i32)> = keys.collect();
            self.forget_partitions(&|of| keys.contains(of));
            self.from_beginning.extend(keys);
        }
    }

    fn warn_read_from_beginning(&self, topic: &str, partitions: &[i32]) {
        tracing::warn!(
            topic,
            partitions = ?partitions,
            topic_id = self.topic_ids.current(topic).unwrap_or("unknown"),
            group = %self.cfg.consumer_group,
            "the kafka topic {topic} was deleted and recreated since the engine last \
             committed these partitions: the ledger holds no committed range of the topic as \
             it is now. The engine reads the new topic from its beginning; records an earlier run read \
             of it may be archived twice. Records of the old topic that were not archived \
             are gone with it. Nothing to do"
        );
    }

    fn describe_topics(
        &mut self,
        topics: &[String],
    ) -> Result<HashMap<String, Option<String>>, String> {
        #[cfg(test)]
        if let Some(answers) = self.scripted_ids.pop_front() {
            return Ok(answers);
        }
        let consumer = self.consumer().map_err(|e| e.to_string())?;
        crate::kafka_topic_id::describe(
            consumer,
            topics,
            Duration::from_secs(WATERMARK_TIMEOUT_SECONDS),
        )
    }

    /// The topic was deleted and created again: forget every position held
    /// for the old one and read the new one from its beginning.
    ///
    /// From the beginning, not from where this process stands: until the
    /// change was found it read the new log at the old log's position
    /// ([`TOPIC_ID_REFRESH`]), and what lies below that was never read. What
    /// it read there is archived twice.
    fn topic_recreated(&mut self, change: &TopicRecreated, now: Instant) {
        let topic = change.topic.as_str();
        // Once per change: the sign that made this ask due was counted.
        if !self.partitions.suspects.contains(topic) {
            count_partition_event("recreated_or_truncated");
        }
        if change.again {
            tracing::warn!(
                topic,
                was = %change.was,
                now = %change.now,
                "the brokers do not agree on the id of the kafka topic {topic}: they keep giving \
                 one the engine had taken for an older topic's. The engine takes it now, dropped \
                 its positions and reads the whole topic from its beginning; records it archived \
                 since the topic was recreated are archived twice. Nothing to do for the \
                 archive. If this comes again, look for a broker that has lost its controller"
            );
        } else {
            tracing::warn!(
                topic,
                was = %change.was,
                now = %change.now,
                "the kafka topic {topic} was deleted and recreated (its id changed). The engine \
                 dropped its positions in the old topic and reads the new one from its \
                 beginning; records it read since may be archived twice. Records of the old topic \
                 that were not archived are gone with it. Nothing to do; if the topic was \
                 recreated by mistake, compare the archive with the producers"
            );
        }
        self.resumed_by.remove(topic);
        self.forget_partitions(&|key| key.0 == topic);
        self.partitions.forget(topic);
        self.recreated.insert(topic.to_owned());
        self.switching.insert(
            topic.to_owned(),
            Switch {
                ready_at: now + RECREATED_SETTLE,
                fresh_consumer: false,
            },
        );
    }

    /// Drop everything held for the partitions `gone` names, whose topic was
    /// recreated. What is assigned on the consumer stays as it is until the
    /// next pass, and so does `paused`: that pass resumes them.
    fn forget_partitions(&mut self, gone: &dyn Fn(&(String, i32)) -> bool) {
        let other = |key: &(String, i32)| !gone(key);
        self.cursors.retain(|key, _| other(key));
        self.known_committed.retain(|key, _| other(key));
        self.group_at_first_rewind.retain(|key, _| other(key));
        self.group_at.retain(|key, _| other(key));
        self.delivered.retain(|key, _| other(key));
        self.counted_lost.retain(|key, _| other(key));
        self.stepped_over.retain(other);
        self.begun_over.retain(|key, _| other(key));
        self.past_markers.retain(|key, _| other(key));
        self.stored_at.retain(|key, _| other(key));
        self.group_stood.retain(|key, _| other(key));
        self.log_began.retain(|key, _| other(key));
        self.seen.retain(other);
        self.unreadable.retain(other);
        self.open_transactions.forget(other);
        self.stored_since.retain(|key, _| other(key));
        self.pin_deferred.retain(|key, _| other(key));
        self.has_commit.retain(|key| other(key));
        self.born_deferred.retain(|key, _| other(key));
        self.starts.retain(|key, _| other(key));
        self.from_beginning.retain(|key| other(key));
        self.unproven.retain(|key| other(key));
        self.liveness.forget(other);
        for (key, cuts) in &self.cuts {
            if other(key) {
                continue;
            }
            for (&end, &start) in cuts {
                self.refused_cuts.push(crate::file_source::RefusedCut {
                    path: key.0.clone(),
                    partition: Some(key.1),
                    start: u64::try_from(start).unwrap_or_default(),
                    end: u64::try_from(end + 1).unwrap_or_default(),
                    reason:
                        "the topic was deleted and recreated, or its log was cut short, and the \
                             range went with it",
                    gone: true,
                });
            }
        }
        self.cuts.retain(|key, _| other(key));
    }

    /// Let the recreated topics among `topics` be read again, once the
    /// brokers had time to learn of them ([`RECREATED_SETTLE`]): with a new
    /// consumer, after asking for the id once more, every partition the new
    /// topic lists is marked to start from its beginning. A topic for which
    /// one of these fails is left out of the pass and tried again after
    /// `STALL_CHECK_INTERVAL`; every other topic is read.
    fn finish_switches(&mut self, topics: &[String]) {
        let now = Instant::now();
        let due: Vec<String> = topics
            .iter()
            .filter(|t| self.switching.get(*t).is_some_and(|s| now >= s.ready_at))
            .cloned()
            .collect();
        if due.is_empty() {
            return;
        }
        // A consumer that knew the old topic can hold its leader epochs,
        // which are higher than a new topic's, and ignores the new leaders.
        let stale = due.iter().any(|t| !self.switching[t].fresh_consumer);
        if stale && !self.rebuild_consumer_after_stall() {
            for topic in &due {
                self.defer_switch(
                    topic,
                    now,
                    "where another partition starts is not known yet",
                );
            }
            return;
        }
        if stale {
            for switch in self.switching.values_mut() {
                switch.fresh_consumer = true;
            }
        }
        let answers = match self.describe_topics(&due) {
            Ok(answers) => answers,
            Err(e) => {
                for topic in &due {
                    self.defer_switch(topic, now, &format!("the topic's id: {e}"));
                }
                return;
            }
        };
        let switching = &self.switching;
        let changed = self
            .topic_ids
            .learn(answers.clone(), now, |topic| switching.contains_key(topic));
        for change in changed {
            // Recreated once more: its new switch starts over.
            self.topic_recreated(&change, now);
        }
        for topic in &due {
            if self.switching.get(topic).is_none_or(|s| now < s.ready_at) {
                continue;
            }
            let confirmed = answers.get(topic).and_then(Option::as_deref);
            if confirmed.is_none() || confirmed != self.topic_ids.current(topic) {
                self.defer_switch(
                    topic,
                    now,
                    "the broker does not give the new topic's id yet",
                );
                continue;
            }
            match self.partitions_for(topic) {
                Ok(ids) if !ids.is_empty() => {
                    self.from_beginning
                        .extend(ids.into_iter().map(|p| (topic.clone(), p)));
                    self.switching.remove(topic);
                }
                Ok(_) => self.defer_switch(topic, now, "the broker lists no partitions for it"),
                Err(e) => self.defer_switch(topic, now, &format!("its partitions: {e}")),
            }
        }
    }

    fn defer_switch(&mut self, topic: &str, now: Instant, waits_for: &str) {
        if let Some(switch) = self.switching.get_mut(topic) {
            switch.ready_at = now + STALL_CHECK_INTERVAL;
        }
        if let Some(suppressed) = self.warnings.allow(&format!("switch:{topic}"), now) {
            tracing::warn!(
                topic,
                waits_for,
                suppressed,
                retry_secs = STALL_CHECK_INTERVAL.as_secs(),
                "the recreated kafka topic {topic} is not read yet: the engine could not \
                 establish what it needs to read it from its beginning (see waits_for). It asks \
                 again after retry_secs, skips nothing and reads every other topic. Check the \
                 brokers if this repeats"
            );
        }
    }

    /// Where each of `keys`, partitions of a recreated topic, starts: at the
    /// first offset its log holds. A concrete offset, not `Offset::Beginning`:
    /// it is the partition's position until something is committed, so a
    /// stall, a renewed assignment or a rewind returns to it and never to the
    /// group's offset, which can be of the old log. A partition whose leader
    /// does not answer is left out and asked again.
    fn start_from_beginning(&mut self, keys: &[(String, i32)]) -> Vec<((String, i32), Offset)> {
        let mut starts = Vec::new();
        for (key, low) in self.ask_leaders(keys, Offset::Beginning) {
            match low {
                Ok(low) => {
                    self.start_at_beginning(&key, low);
                    self.hold_start(&key, low);
                    starts.push((key, Offset::Offset(low)));
                }
                Err(why) => {
                    let waiting = self.leave_out(&key);
                    let subject = format!("beginning:{}:{}", key.0, key.1);
                    if let Some(suppressed) = self.warnings.allow(&subject, Instant::now()) {
                        tracing::warn!(
                            topic = %key.0,
                            partition = key.1,
                            why = %why,
                            waiting_secs = waiting.as_secs(),
                            suppressed,
                            retry_secs = STALL_CHECK_INTERVAL.as_secs(),
                            "a kafka partition to be read from the beginning of its log is not \
                             read yet: where that is could not be asked (see why). It has \
                             waited for waiting_secs and is asked for again after retry_secs; \
                             nothing is skipped, and every partition whose leader answers is \
                             read. Check what why names if this repeats"
                        );
                    }
                }
            }
        }
        starts
    }

    /// Where the logs of those of `keys` that are due have `at`, or why that
    /// is not known (`list_offsets_by_leader`).
    fn ask_leaders(
        &mut self,
        keys: &[(String, i32)],
        at: Offset,
    ) -> Vec<((String, i32), Result<i64, String>)> {
        let due = self.due_to_start(keys);
        if due.is_empty() {
            return Vec::new();
        }
        let failed = |why: String| due.iter().map(|k| (k.clone(), Err(why.clone()))).collect();
        if let Err(e) = self.consumer() {
            return failed(e.to_string());
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return failed("there is no consumer".to_owned());
        };
        let last = |key: &(String, i32)| self.born_deferred.get(key).map(|out| out.again);
        let answers = list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &due,
            at,
            last,
        );
        let mut answers: Vec<_> = answers.into_iter().collect();
        answers.sort_by(|a, b| a.0.cmp(&b.0));
        answers
    }

    /// Those of `keys` whose start may be asked for now.
    fn due_to_start(&self, keys: &[(String, i32)]) -> Vec<(String, i32)> {
        let now = Instant::now();
        let due =
            |key: &&(String, i32)| self.born_deferred.get(*key).is_none_or(|o| now >= o.again);
        keys.iter().filter(due).cloned().collect()
    }

    /// Leave `key` out of the assignment until its start is asked for again,
    /// and count it. Returns how long it has waited. The time to the next
    /// question runs from now, after the wait for the answer that did not
    /// come: a leader that is away must not take up the time of every pass.
    fn leave_out(&mut self, key: &(String, i32)) -> Duration {
        count_partition_event("start_deferred");
        let now = Instant::now();
        let again = now + STALL_CHECK_INTERVAL;
        let end = None;
        let out = LeftOut {
            since: now,
            again,
            end,
        };
        let out = self.born_deferred.entry(key.clone()).or_insert(out);
        out.again = again;
        now.saturating_duration_since(out.since)
    }

    /// The new log of `key` begins at `low`: everything this process holds
    /// for the partition starts there.
    fn start_at_beginning(&mut self, key: &(String, i32), low: i64) {
        tracing::info!(
            topic = %key.0,
            partition = key.1,
            offset = low,
            "kafka partition is read from the beginning of its log"
        );
        self.from_beginning.remove(key);
        self.born_deferred.remove(key);
        self.partitions.settle_born(key);
        self.known_committed.insert(key.clone(), low);
        self.group_at.remove(key);
        let cur = self.cursors.entry(key.clone()).or_default();
        cur.last_read_offset = None;
        cur.committed_offset = Some(low);
        // All of the log is still to be read, so a range handed back above
        // the beginning does not move the partition forward to it.
        cur.rewound = true;
    }

    /// Where each of `keys`, which the ledger alone or a start of the group
    /// placed (`unproven`), starts: there, if the log reaches that far. If it
    /// ends below, the position is of another log: the topic was recreated
    /// while the engine was down, which rows without a topic id cannot show,
    /// or the log was cut short. Such a partition is read from its beginning.
    /// Assigned at the ledger's position, `latest` would skip all of the log;
    /// and kept as the frontier, that position would move every later rewind
    /// above what was read. One whose leader does not say where its log ends
    /// is left out and asked again: it could not be read either.
    fn start_by_ledger(&mut self, keys: &[(String, i32)]) -> Vec<((String, i32), Offset)> {
        let (mut starts, mut other_log) = (Vec::new(), Vec::new());
        for (key, end) in self.ask_leaders(keys, Offset::End) {
            let end = match end {
                Ok(end) => end,
                Err(why) => {
                    let waiting = self.leave_out(&key);
                    let subject = format!("ledger:{}:{}", key.0, key.1);
                    if let Some(suppressed) = self.warnings.allow(&subject, Instant::now()) {
                        tracing::warn!(
                            topic = %key.0,
                            partition = key.1,
                            why = %why,
                            waiting_secs = waiting.as_secs(),
                            suppressed,
                            retry_secs = STALL_CHECK_INTERVAL.as_secs(),
                            "a kafka partition is not read yet: its position is from the ledger \
                             or is where the consumer group started it, and where its log ends, \
                             which shows whether it can be used, could not be asked (see why). It \
                             has waited for waiting_secs and is asked for again after \
                             retry_secs; nothing is skipped, and every partition whose leader \
                             answers is read. Check what why names if this repeats"
                        );
                    }
                    continue;
                }
            };
            match self.position_in_log(&key, end) {
                Some(at) => {
                    self.born_deferred.remove(&key);
                    self.partitions.settle_born(&key);
                    starts.push((key, Offset::Offset(at)));
                }
                None => other_log.push(key),
            }
        }
        starts.extend(self.start_from_beginning(&other_log));
        starts
    }

    /// The position of `key`, one of `unproven`, whose log ends at `end`.
    /// `None` when the log ends below it: everything held for the partition is
    /// dropped, and it is marked to be read from its beginning.
    fn position_in_log(&mut self, key: &(String, i32), end: i64) -> Option<i64> {
        let at = self.position(key).filter(|at| *at <= end);
        if at.is_some() {
            self.unproven.remove(key);
            return at;
        }
        tracing::warn!(
            topic = %key.0,
            partition = key.1,
            ledger_resume_at = self.position(key),
            log_end = end,
            "the log of this kafka partition ends below where the ledger has it committed, or \
             where the consumer group started it if nothing is archived of it: the \
             topic was deleted and recreated while the engine was down, or the log was cut \
             short. The partition is read from the start of its log; records archived before can \
             be archived twice. Check the topic's other partitions if it was recreated: see \
             VtopKafkaTopicRecreated in the runbooks"
        );
        self.forget_partitions(&|of| of == key);
        self.from_beginning.insert(key.clone());
        // A range without a topic id, handed back later, can be of the log
        // before: it must not move the partition forward.
        self.recreated.insert(key.0.clone());
        let held = self.resumed_by.get_mut(&key.0);
        if let Some(held) = held.and_then(|of_topic| of_topic.get_mut(&key.1)) {
            held.other_log = true;
        }
        None
    }

    /// Which incarnation of its topic `marker` was read from.
    fn incarnation(&self, marker: &ProgressMarker) -> Incarnation {
        let ProgressMarker::Kafka {
            topic, topic_id, ..
        } = marker
        else {
            return Incarnation::Current;
        };
        match (self.topic_ids.current(topic), topic_id.as_deref()) {
            (Some(now), Some(of)) if now != of => Incarnation::Other,
            (Some(_), None) if self.recreated.contains(topic) => Incarnation::Unknown,
            _ => Incarnation::Current,
        }
    }

    /// Learn what `markers`, ranges handed back or to commit, say of their
    /// topics: ask for the ids this process has not asked for (at a start,
    /// rows never committed can be the only ones of their topic, and the seed
    /// did not ask for them), and compare. A range of another id shows that
    /// the topic was recreated ([`Self::judge_topic`]). While the id is
    /// unknown the ids are kept, because the range moves its partition's
    /// position or frontier.
    fn learn_incarnations(&mut self, markers: &[ProgressMarker]) {
        let own: Vec<(String, i32, Option<String>)> = markers
            .iter()
            .filter(|marker| self.foreign_group(marker).is_none())
            .filter_map(|marker| match marker {
                ProgressMarker::Kafka {
                    topic,
                    partition,
                    topic_id,
                    ..
                } => Some((topic.clone(), *partition, topic_id.clone())),
                _ => None,
            })
            .collect();
        let mut unheld: Vec<String> = own
            .iter()
            .filter(|(topic, _, id)| id.is_some() && !self.topic_ids.ids.contains_key(topic))
            .map(|(topic, ..)| topic.clone())
            .collect();
        unheld.sort();
        unheld.dedup();
        if !unheld.is_empty() {
            self.refresh_topic_ids(&unheld);
        }
        let mut shown: BTreeMap<String, String> = BTreeMap::new();
        for (topic, partition, of) in own {
            if self.recreated.contains(&topic) {
                continue;
            }
            let current = self.topic_id_of(&topic);
            // Of the ranges of a running engine only one with an id, while
            // the topic's is unknown, says something: the others are its own,
            // and a change of a known id is seen in the broker's answers.
            let running = self.partitions.initial_done;
            if running && (current.is_some() || of.is_none()) || current.is_some() && of == current
            {
                continue;
            }
            if let (Some(id), Some(_)) = (current, &of) {
                shown.insert(topic.clone(), id);
            }
            let held = self.resumed_by.entry(topic).or_default();
            held.entry(partition).or_default().handed_back.insert(of);
        }
        for (topic, id) in shown {
            self.judge_topic(&topic, &id, None);
        }
    }

    /// The ledger shows that `topic` was recreated at some time before this
    /// process read it. A partition nothing says a position for has records
    /// this engine never read, so it is not started at the end of its log.
    fn recreated_before_start(&mut self, topic: &str) {
        self.recreated.insert(topic.to_owned());
        self.partitions.all_born.insert(topic.to_owned());
    }

    /// Resume each partition where the LEDGER says it was committed, not where
    /// the consumer group's committed offset on the broker says (#614).
    ///
    /// `committed` is the ledger's resume answers, one per (topic, partition,
    /// consumer group, topic id) - see [`LedgerResume`]. Rows of another
    /// consumer group are ignored: this group resumes from its own progress,
    /// as `foreign_group` requires (#563).
    ///
    /// Which answer of a partition applies is decided by the topic's id, which
    /// this asks the broker for ([`resume_end`]): the answer of the topic's
    /// CURRENT id, never the highest end across ids - a deleted and recreated
    /// topic numbers its offsets from zero, and the old log's end would skip
    /// the new log's first records. A partition whose ledger rows are all of
    /// another id is a new incarnation nothing is committed of: it is read
    /// from its beginning. So is one whose rows have no id, when a row of
    /// another partition shows that the topic was recreated. Not from the
    /// group's committed offset: an engine that had not yet found the change
    /// committed the old log's positions there, and stopped in that minute.
    ///
    /// Why not the group's committed offset: the adapter reads with
    /// `assign()`, so it is never a group member and its commits carry no
    /// generation Kafka could check. An engine that stalled past its claim
    /// and resumed can still commit, after the batch was reclaimed and
    /// committed further by another engine - Kafka accepts it, and only the
    /// ledger's write is fenced (#557). Resuming from the broker then
    /// re-reads everything after the stale offset, or, if the stale offset is
    /// ahead of a range that failed its re-check, skips that range for good.
    /// The ledger records only commits whose claim was still held, so neither
    /// can happen when it decides. The group's offset is still committed, for
    /// lag monitoring.
    ///
    /// Where the broker does not give the group's offset:
    ///
    /// - It says there is none (the group was deleted, or its offset expired),
    ///   and `auto.offset.reset` is not `latest`: the ledger is not used, and
    ///   the partition is read from the start of its log. Deleting the group
    ///   is how an operator asks for that. Deleting a topic deletes its group
    ///   offsets too, and a ledger row written before topic ids were recorded
    ///   cannot tell a recreated topic from the old one.
    /// - It says so under `latest`: the ledger is used. The end of the log
    ///   would skip every record written while the engine was down.
    /// - It does not answer: the ledger is used, except, not under `latest`,
    ///   for rows without a topic id. Those can be of a topic since recreated,
    ///   and the group's offset, once it can be read, or the start of the log
    ///   skips nothing then.
    ///
    /// A position the ledger alone gives is held against the log before the
    /// partition is read: see [`Self::start_by_ledger`].
    ///
    /// Call before any read. A partition this process has already read or
    /// committed keeps its in-memory position.
    pub fn seed_committed_from_ledger<'a>(
        &mut self,
        committed: impl IntoIterator<Item = LedgerResume<'a>>,
    ) {
        let own = self.resume_points(committed);
        if own.is_empty() {
            return;
        }
        let partitions: Vec<(String, i32)> = own.iter().map(|at| at.key.clone()).collect();
        let broker = self
            .group_committed_answers(&partitions)
            .unwrap_or_default();
        self.place_by_ledger(own, &broker);
    }

    /// The first half of [`Self::seed_committed_from_ledger`], which needs no
    /// answer about the group: the last committed offset of each partition the
    /// ledger resumes. The partitions to be read from their beginning are
    /// marked.
    fn resume_points<'a>(
        &mut self,
        committed: impl IntoIterator<Item = LedgerResume<'a>>,
    ) -> Vec<ResumePoint> {
        let mut by_partition: BTreeMap<(String, i32), Vec<LedgerResume<'a>>> = BTreeMap::new();
        for answer in committed {
            if answer.consumer_group == self.cfg.consumer_group {
                by_partition
                    .entry((answer.topic.to_owned(), answer.partition))
                    .or_default()
                    .push(answer);
            }
        }
        if by_partition.is_empty() {
            return Vec::new();
        }
        let topics: Vec<String> = by_partition
            .keys()
            .map(|(topic, _)| topic.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let allowed: Vec<&String> = topics.iter().filter(|t| self.topic_allowed(t)).collect();
        self.topics.in_the_ledger(allowed.into_iter());
        self.refresh_topic_ids(&topics);
        let mut own: Vec<ResumePoint> = Vec::new();
        let mut from_beginning: BTreeMap<String, Vec<i32>> = BTreeMap::new();
        // By topic: a row of one partition can show that the topic was
        // recreated, and another partition's rows can have no id.
        for topic in &topics {
            let is_other = |a: &LedgerResume<'_>, id: &str| a.topic_id.is_some_and(|of| of != id);
            let current = self.topic_id_of(topic);
            let rows = by_partition.range((topic.clone(), i32::MIN)..=(topic.clone(), i32::MAX));
            let recreated = current.as_deref().is_some_and(|id| {
                rows.clone()
                    .any(|(_, answers)| answers.iter().any(|a| is_other(a, id)))
            });
            if recreated {
                self.recreated_before_start(topic);
            }
            for (key, answers) in rows {
                let end = match current.as_deref() {
                    Some(id) => resume_end_in_topic(answers, id, recreated),
                    None => resume_end(answers, None),
                };
                if !recreated {
                    let rows = answers.iter().map(|a| ResumedBy {
                        topic_id: a.topic_id.map(str::to_owned),
                        end_offset: a.end_offset,
                        newest_end: a.newest_end,
                    });
                    let held = self.resumed_by.entry(topic.clone()).or_default();
                    held.entry(key.1).or_default().rows = rows.collect();
                }
                match end {
                    Some(end) => own.push(ResumePoint {
                        key: key.clone(),
                        end,
                        without_id: answers.iter().all(|a| a.topic_id.is_none()),
                    }),
                    None if recreated => {
                        self.from_beginning.insert(key.clone());
                        from_beginning.entry(topic.clone()).or_default().push(key.1);
                    }
                    None => {}
                }
            }
        }
        for (topic, partitions) in from_beginning {
            self.warn_read_from_beginning(&topic, &partitions);
        }
        own
    }

    /// Place each of `own` after its `end` in the ledger, given what the
    /// `broker` says the group has committed: `None` when it has nothing, and
    /// no entry when it did not answer. When the ledger is not used, see
    /// [`Self::seed_committed_from_ledger`].
    fn place_by_ledger(
        &mut self,
        own: Vec<ResumePoint>,
        broker: &HashMap<(String, i32), Option<i64>>,
    ) {
        let latest = resets_to_latest(&self.cfg.auto_offset_reset);
        let gives_offset = |key: &(String, i32)| matches!(broker.get(key), Some(Some(_)));
        for ResumePoint {
            key,
            end,
            without_id,
        } in own
        {
            let resume_at = end.saturating_add(1);
            let partition = key.1;
            match broker.get(&key) {
                Some(Some(at)) => self.compare_group_offset(&key, resume_at, *at),
                Some(None) if latest => tracing::warn!(
                    topic = %key.0,
                    partition,
                    resume_at,
                    group = %self.cfg.consumer_group,
                    "the consumer group has no committed offset for this partition: it was \
                     deleted, or it expired while the engine was down. The partition is read on \
                     from where the ledger has it committed, because auto.offset.reset (latest) \
                     would skip every record written since"
                ),
                Some(None) => {
                    tracing::warn!(
                        topic = %key.0,
                        partition,
                        ledger_resume_at = resume_at,
                        group = %self.cfg.consumer_group,
                        auto_offset_reset = %self.cfg.auto_offset_reset,
                        "the consumer group has no committed offset for this partition: it was \
                         deleted, or it expired while the engine was down. The partition follows \
                         auto.offset.reset and not the ledger. With earliest it is read from the \
                         start of its log: nothing is skipped, and records below \
                         ledger_resume_at that are still there are archived a second time"
                    );
                    self.stored_at.insert(key.clone(), None);
                    self.log_began.insert(key, resume_at);
                    continue;
                }
                None if latest || !without_id => tracing::warn!(
                    topic = %key.0,
                    partition,
                    resume_at,
                    group = %self.cfg.consumer_group,
                    "could not ask the broker for the consumer group's committed offset: the \
                     partition is read on from where the ledger has it committed"
                ),
                None => {
                    tracing::warn!(
                        topic = %key.0,
                        partition,
                        ledger_resume_at = resume_at,
                        group = %self.cfg.consumer_group,
                        auto_offset_reset = %self.cfg.auto_offset_reset,
                        "could not ask the broker for the consumer group's committed offset, and \
                         the ledger recorded no topic id for this partition, so it cannot tell \
                         whether the topic was recreated since: the partition follows the \
                         group's offset once the broker gives it, and auto.offset.reset if there \
                         is none. Records can be archived twice"
                    );
                    self.log_began.insert(key, resume_at);
                    continue;
                }
            }
            if !gives_offset(&key) {
                self.unproven.insert(key.clone());
            }
            self.known_committed.insert(key.clone(), resume_at);
            let held = self.resumed_by.get_mut(&key.0);
            if let Some(held) = held.and_then(|of_topic| of_topic.get_mut(&partition)) {
                held.placed_at = Some(resume_at);
            }
            let cur = self.cursors.entry(key).or_default();
            if cur.last_read_offset.is_none() && cur.committed_offset.is_none() {
                cur.committed_offset = Some(resume_at);
            }
        }
    }

    /// The group has committed `group_at` where the ledger resumes `key` at
    /// `resume_at`: say so when they differ, and move the group's offset up.
    fn compare_group_offset(&mut self, key: &(String, i32), resume_at: i64, group_at: i64) {
        self.group_at.insert(key.clone(), group_at);
        if group_at < resume_at {
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                ledger_resume_at = resume_at,
                group_committed = group_at,
                "the consumer group's committed offset is BEHIND the ledger (a commit the \
                 ledger did not accept, or an older range committed after a newer one): \
                 resuming from the ledger instead of re-reading archived records, and \
                 moving the group's offset up to it"
            );
            self.advance_group_offset(key, resume_at);
        } else if group_at > resume_at {
            tracing::info!(
                topic = %key.0,
                partition = key.1,
                ledger_resume_at = resume_at,
                group_committed = group_at,
                "the consumer group's committed offset is ahead of the ledger (a commit whose \
                 ledger write did not land): resuming from the ledger; recovery decides the \
                 range in between"
            );
        }
    }

    /// Move the group's committed offset UP to `to`, the ledger's frontier,
    /// so lag monitoring stops reporting archived records as unread (#614).
    ///
    /// Only forward, and only to a frontier the ledger (or this process's own
    /// commits) holds as committed: the batch that ends there is archived and
    /// verified, so this commits nothing the commit rule forbids. A stale
    /// engine can still move the offset back afterwards; that is cosmetic now,
    /// and the next restart puts it right again. A failure is logged, never
    /// returned: the group's offset decides nothing.
    fn advance_group_offset(&mut self, key: &(String, i32), to: i64) {
        let result = self.consumer().and_then(|consumer| {
            let mut tpl = TopicPartitionList::new();
            tpl.add_partition_offset(&key.0, key.1, Offset::Offset(to))
                .map_err(|e| VtopError::Source(format!("tpl: {e}")))?;
            consumer
                .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
                .map_err(|e| VtopError::Source(format!("kafka commit: {e}")))
        });
        match result {
            Ok(()) => {
                self.group_at.insert(key.clone(), to);
            }
            Err(e) => tracing::warn!(
                topic = %key.0,
                partition = key.1,
                to,
                error = %e,
                "could not move the consumer group's offset up to the ledger; lag monitoring \
                 reads it behind until the next commit"
            ),
        }
    }

    /// Re-assign when an assigned partition has stopped being read while the
    /// broker holds records for it, whatever the other partitions do (#623).
    ///
    /// Runs after a completed pass, and asks the broker only for partitions
    /// that have delivered nothing for `STALL_PASSES` passes and
    /// `STALL_AFTER`, at most once per `STALL_CHECK_INTERVAL`: a consumer
    /// whose partitions all deliver never asks at all. At most four bounded
    /// questions, each asked of every leader of a due partition: the high
    /// watermarks, then, for a partition that has not delivered since
    /// `Offset::Stored`, the group's committed offsets and either the low
    /// watermarks (earliest) or the offsets at the assign's time (latest).
    ///
    /// A partition is stalled when it would read next below the high
    /// watermark. A stalled partition is logged and its fetcher alone is
    /// restarted (`reassign_stalled`); if that did not help and no record has
    /// arrived since, the next stall at the same high watermark rebuilds the
    /// consumer (`rebuild_consumer_after_stall`), and after that the
    /// partition is left alone until a record arrives. At most once per
    /// interval.
    ///
    /// After a pass that left records with the client nothing is restarted yet:
    /// the partition's own can be behind them, and a restart would drop them and
    /// put it at the end again (#1370). The next pass listens for such partitions
    /// alone, and `listened` names them then: what is still idle is stalled.
    /// Never fails the pass: a broker that does not answer leaves things as
    /// they are until the next check.
    fn check_stalled_partitions(&mut self, listened: &[(String, i32)]) {
        let due = if listened.is_empty() {
            self.liveness.due(Instant::now())
        } else {
            // The pass can have been full before it had heard of all. Those
            // are listened for again, without the ones that gave something, so
            // in the end a pass runs its full time and only the stalled are left.
            let idle = self.liveness.still_idle(listened, Instant::now());
            let in_time = self
                .listening_since
                .is_some_and(|since| since.elapsed() < LISTEN_AT_MOST);
            let (again, due) = idle
                .into_iter()
                .partition(|key| in_time && (self.records_left || self.paused.contains(key)));
            self.listen_for = again;
            due
        };
        if due.is_empty() {
            return;
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return;
        };
        // Of each leader by itself: one that does not answer, or cannot say
        // where its log ends, must not keep the others from being looked at.
        let highs = known(list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &due,
            Offset::End,
            |_| None,
        ));
        let reset_to_earliest = resets_to_earliest(&self.cfg.auto_offset_reset);
        // Where Offset::Stored resolved is not known here for a partition
        // that has not delivered since the assign: ask the group, then the
        // low watermark when the group has committed nothing.
        let unresolved: Vec<(String, i32)> = due
            .iter()
            .filter(|key| highs.contains_key(*key) && !self.delivered.contains_key(*key))
            .cloned()
            .collect();
        // A partition whose group answer is unknown (the lookup failed, or
        // its answer carried an error) is skipped until the next check: "no
        // answer" is not "nothing committed" (review of #644).
        let answers = self
            .group_committed_answers(&unresolved)
            .unwrap_or_default();
        let committed: HashMap<(String, i32), i64> = answers
            .iter()
            .filter_map(|(key, at)| at.map(|at| (key.clone(), at)))
            .collect();
        let need_low: Vec<(String, i32)> = if reset_to_earliest {
            unresolved
                .iter()
                .filter(|key| matches!(answers.get(*key), Some(None)))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let lows = match self.consumer.as_ref() {
            Some(consumer) => known(list_offsets_by_leader(
                consumer,
                Some((&self.cfg, &mut self.stand_in)),
                &need_low,
                Offset::Beginning,
                |_| None,
            )),
            None => HashMap::new(),
        };
        // A partition that started at the END of the log (latest, the group
        // answered that nothing is committed): find where, from record
        // timestamps, once per assign (review of #644). No record since then
        // means the start is the current end, exactly.
        let may_use_end = |key: &(String, i32)| {
            may_measure_from_end(
                answers.contains_key(key),
                committed.contains_key(key),
                &self.cfg.auto_offset_reset,
            )
        };
        let need_start: Vec<(String, i32)> = unresolved
            .iter()
            .filter(|key| may_use_end(key) && !self.liveness.has_baseline(key))
            .cloned()
            .collect();
        let end_measured: std::collections::HashSet<(String, i32)> = unresolved
            .iter()
            .filter(|key| may_use_end(key))
            .cloned()
            .collect();
        let starts = if need_start.is_empty() {
            None
        } else {
            let since = end_start_lookup_time(self.liveness.assigned_at_ms);
            self.consumer
                .as_ref()
                .map(|consumer| offsets_at_time(consumer, &need_start, |_| since).0)
        };

        let now = Instant::now();
        let mut stalled: Vec<(String, i32)> = Vec::new();
        let mut rebuild: Vec<((String, i32), i64)> = Vec::new();
        let mut reports: Vec<StallReport> = Vec::new();
        for key in &due {
            let Some(&high) = highs.get(key) else {
                continue;
            };
            let delivered = self.read_to(key);
            if delivered.is_none() && !answers.contains_key(key) {
                // Where Stored resolved is unknown this time: no measure, no
                // baseline, no pin. Asked again at the next check.
                continue;
            }
            let resolved = next_read_offset(
                delivered.or_else(|| self.group_stood_at(key)),
                committed.get(key).copied(),
                lows.get(key).copied(),
                reset_to_earliest,
            );
            let next = if resolved.is_none() && end_measured.contains(key) {
                self.liveness.end_start(key, starts.as_ref(), high)
            } else {
                resolved
            };
            let Some(lag) = self.liveness.stalled_lag(key, next, high) else {
                continue;
            };
            if self.records_left && listened.is_empty() {
                self.listen_for.push(key.clone());
                continue;
            }
            // Measured from the end-of-log baseline: re-assign at THAT offset.
            // At Offset::Stored it would be read from the beginning of the log
            // if the group has nothing (review of #644).
            // Pinned like a rewind's landing; never over a position this
            // process already holds, and never from the broker's group offset
            // (#614: the clamp must not come from the broker). Only reached
            // when the group answered that nothing is committed.
            if resolved.is_none() {
                if let Some(start) = next {
                    let cur = self.cursors.entry(key.clone()).or_default();
                    if cur.last_read_offset.is_none() && cur.committed_offset.is_none() {
                        cur.committed_offset = Some(start);
                    }
                }
            }
            let (idle_passes, idle_for) = self
                .liveness
                .idle
                .get(key)
                .map(|run| (run.passes, now.saturating_duration_since(run.since)))
                .unwrap_or_default();
            let recovery = self.liveness.recovery(key, high);
            match recovery {
                Recovery::Reassign => {
                    self.liveness.note_reassigned(key, high);
                    self.stall_reassigns += 1;
                    stalled.push(key.clone());
                }
                // Counted only once the rebuild happens: a deferred one must
                // not use up the partition's last recovery at this watermark.
                Recovery::RebuildConsumer => rebuild.push((key.clone(), high)),
            }
            reports.push(StallReport {
                key: key.clone(),
                next_offset: next.unwrap_or_default(),
                high,
                lag,
                idle_passes,
                idle_secs: idle_for.as_secs(),
                recovery,
            });
        }
        let rebuilt = !rebuild.is_empty() && self.rebuild_consumer_after_stall();
        if rebuilt {
            for (key, high) in &rebuild {
                self.liveness.note_reassigned(key, *high);
                self.stall_reassigns += 1;
            }
        } else if !stalled.is_empty() {
            self.reassign_stalled(&stalled);
        }
        // Logged once the outcome is known (review of #644).
        for report in reports {
            let StallReport {
                key,
                next_offset,
                high,
                lag,
                idle_passes,
                idle_secs,
                recovery,
            } = report;
            let outcome = match (rebuilt, recovery) {
                (true, _) => StallOutcome::Rebuilt,
                (false, Recovery::Reassign) => StallOutcome::Reassigned,
                (false, Recovery::RebuildConsumer) => StallOutcome::RebuildDeferred,
            };
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                next_offset,
                high_watermark = high,
                lag,
                idle_passes,
                idle_secs,
                stall_reassigns_total = self.stall_reassigns,
                outcome = ?outcome,
                "{}",
                outcome.message()
            );
        }
    }

    /// Restart the fetchers of `stalled` partitions ALONE (review of #644):
    /// unassign them and assign them again at their own position. A whole
    /// re-assign would restart every fetcher, and resolve every partition
    /// still at `Offset::Stored` again - for `latest`, not where its first
    /// assign put it. Should the
    /// consumer refuse the incremental calls, the whole assignment is renewed
    /// on the next pass instead, once every partition waiting at the end of
    /// the log is pinned where it started (`pin_latest_starts`, #675); when
    /// that cannot be established the assignment is kept for the next check.
    fn reassign_stalled(&mut self, stalled: &[(String, i32)]) {
        let positions: Vec<((String, i32), Offset)> = stalled
            .iter()
            .map(|key| {
                let cursor = self.cursors.get(key);
                let at = match (
                    cursor.and_then(|c| c.last_read_offset),
                    cursor.and_then(|c| c.committed_offset),
                ) {
                    (Some(read), _) => Offset::Offset(read + 1),
                    (None, Some(committed)) => Offset::Offset(committed),
                    (None, None) => self.where_the_group_stood(key),
                };
                (key.clone(), at)
            })
            .collect();
        let mut plain = TopicPartitionList::new();
        let mut at = TopicPartitionList::new();
        let mut result = Ok(());
        for ((topic, partition), offset) in &positions {
            plain.add_partition(topic, *partition);
            if let Err(e) = at.add_partition_offset(topic, *partition, *offset) {
                result = Err(e);
                break;
            }
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return;
        };
        // Resumed before the partitions are assigned again, not after: a
        // resume sent after the assign can be discarded as outdated by the
        // assign's fetch start (see the whole re-assign in the read pass).
        let result = result.and_then(|()| {
            consumer
                .resume(&plain)
                .and_then(|()| consumer.incremental_unassign(&plain))
                .and_then(|()| consumer.incremental_assign(&at))
        });
        match result {
            Ok(()) => {
                for (key, offset) in positions {
                    self.liveness.idle.remove(&key);
                    match offset {
                        Offset::Offset(next) => self.delivered.insert(key, next),
                        _ => self.delivered.remove(&key),
                    };
                }
            }
            // A whole re-assign resolves every partition still at
            // `Offset::Stored` again, so those that started at the end of the
            // log are pinned first (#675). Without a pin they would be read
            // from the beginning of the log.
            Err(e) => {
                let assigned = self.assigned.clone();
                if self.pin_latest_starts(&assigned).is_empty() {
                    tracing::warn!(
                        error = %e,
                        "kafka could not re-assign the stalled partitions alone; renewing the \
                         whole assignment instead (#623)"
                    );
                    self.assigned.clear();
                } else {
                    tracing::warn!(
                        error = %e,
                        "kafka could not re-assign the stalled partitions alone, and where a \
                         partition assigned at the end of the log started could not be \
                         established, so the assignment is kept; the next check rebuilds the \
                         consumer (#623, #675)"
                    );
                }
            }
        }
    }

    /// Drop the consumer and build a new one on the next pass, as a restart
    /// would (#623): a re-assign of the stalled partition did not bring it
    /// back, and no record has arrived since. Every position this process
    /// holds survives in its cursors. A partition still waiting on
    /// `Offset::Stored` under `latest`, with nothing committed, is first
    /// pinned where it started, so the new consumer does not resolve it
    /// elsewhere (review of #644). When that start cannot be
    /// established - the group or the broker does not answer - the rebuild
    /// waits for a later check and the consumer is kept: a failed lookup is
    /// not permission to discard the assignment. Returns whether it rebuilt.
    fn rebuild_consumer_after_stall(&mut self) -> bool {
        let assigned = self.assigned.clone();
        if !self.pin_latest_starts(&assigned).is_empty() {
            tracing::warn!(
                "kafka consumer rebuild deferred: where a partition assigned at the end of the \
                 log started could not be established, and a new consumer would read its log \
                 from the start; asked again at the next check (#623)"
            );
            return false;
        }
        self.consumer = None;
        self.assigned.clear();
        self.delivered.clear();
        self.paused.clear();
        true
    }

    /// The group has `at` for `key`, a partition of which nothing was read yet.
    fn note_group_stands_at(&mut self, key: &(String, i32), at: Option<i64>) {
        self.stored_at.insert(key.clone(), at);
        if let (Some(at), Some(id)) = (at, self.topic_id_of(&key.0)) {
            self.group_stood.insert(key.clone(), (at, id));
        }
    }

    /// The offset that the group had for `key`: it can have expired since. Not
    /// without the topic's id, or with another one: the topic can have been
    /// created again, and what its log has below the number would be skipped.
    fn group_stood_at(&self, key: &(String, i32)) -> Option<i64> {
        let (at, of) = self.group_stood.get(key)?;
        (self.topic_ids.current(&key.0) == Some(of.as_str())).then_some(*at)
    }

    /// Where `key`, of which nothing was read yet, is assigned: at the group's
    /// offset, by its number if that is known. The client looks `Offset::Stored`
    /// up at every assign, and begins at the oldest record once it has expired.
    fn where_the_group_stood(&self, key: &(String, i32)) -> Offset {
        let at = self.group_stood_at(key);
        at.map_or(Offset::Stored, Offset::Offset)
    }

    /// Before anything assigns partitions again (a whole re-assign, a rebuilt
    /// consumer): pin each of `candidates` that is still waiting on
    /// `Offset::Stored` under `latest` - assigned there before, nothing
    /// delivered, no position of its own - where it started. Assigned at
    /// `Offset::Stored` again, it would not resolve there, but at the
    /// beginning of the log (review of #644; #675).
    ///
    /// Only `candidates` are pinned: a partition leaving the assignment (its
    /// topic deleted, say) needs no start, and asking the broker about it
    /// would only fail (#675 follow-up). Returns the partitions whose start
    /// could not be established; each is asked again no sooner than
    /// `STALL_CHECK_INTERVAL` later. The caller logs what it does about them.
    fn pin_latest_starts(&mut self, candidates: &[(String, i32)]) -> Vec<(String, i32)> {
        if !resets_to_latest(&self.cfg.auto_offset_reset) {
            return Vec::new();
        }
        let now = Instant::now();
        let waiting: Vec<(String, i32)> = candidates
            .iter()
            .filter(|key| {
                self.stored_since.contains_key(*key)
                    && !self.delivered.contains_key(*key)
                    && self.cursors.get(*key).is_none_or(|c| {
                        c.last_read_offset.is_none() && c.committed_offset.is_none()
                    })
            })
            .cloned()
            .collect();
        let (due, mut unpinned): (Vec<_>, Vec<_>) = waiting
            .into_iter()
            .partition(|key| self.pin_deferred.get(key).is_none_or(|at| now >= *at));
        if due.is_empty() {
            return unpinned;
        }
        let (pins, unresolved) = self.latest_starts(&due);
        for (key, start) in pins {
            tracing::info!(
                topic = %key.0,
                partition = key.1,
                offset = start,
                "kafka partition still waiting at the end of the log is pinned at offset \
                 before it is assigned again, so what arrived since is read, not skipped (#675)"
            );
            count_partition_event("pinned_before_renewal");
            self.pin_deferred.remove(&key);
            self.stored_since.remove(&key);
            self.cursors.entry(key).or_default().committed_offset = Some(start);
        }
        for key in unresolved {
            self.pin_deferred
                .insert(key.clone(), now + STALL_CHECK_INTERVAL);
            unpinned.push(key);
        }
        unpinned
    }

    /// Pin each partition in `unkept` - it delivered records this pass, none
    /// of which were kept, starting at the given offset - there, unless it
    /// already holds a position (a read head, a commit, a rewind or the
    /// ledger's resume point always wins). See the call in the read pass.
    fn pin_unkept_deliveries(&mut self, unkept: Vec<((String, i32), i64)>) {
        for (key, first) in unkept {
            let cur = self.cursors.entry(key).or_default();
            if cur.last_read_offset.is_none() && cur.committed_offset.is_none() {
                cur.committed_offset = Some(first);
            }
        }
    }

    /// Where each of `keys`, partitions without a position of their own,
    /// starts (#675 follow-up). `earliest` and the other policies leave that
    /// to `Offset::Stored`. So does `latest` where the group has the end of a
    /// batch as its offset. Otherwise the start is found here, pinned in the
    /// cursor and committed for the group (`commit_starts`):
    ///
    /// - Where an earlier process started the partition, if the group has that
    ///   and the log reaches that far (`start_by_ledger`).
    /// - At the beginning of the log, if everything in it is newer than the
    ///   start `latest` promised: the partition was born after this process
    ///   read its topic, the topic was recreated, or this group has read the
    ///   topic before and nothing was kept of this partition.
    /// - At the end of the log, if this group never read the topic.
    ///
    /// A partition whose start cannot be established (the group or its leader
    /// did not answer) is left out of this pass and asked for again shortly.
    fn start_unplaced(
        &mut self,
        keys: &[(String, i32)],
        asked: Instant,
    ) -> Vec<((String, i32), Offset)> {
        if !resets_to_latest(&self.cfg.auto_offset_reset) {
            for key in keys {
                self.partitions.settle_born(key);
            }
            return keys
                .iter()
                .map(|key| (key.clone(), Offset::Stored))
                .collect();
        }
        let keys = self.due_to_start(keys);
        if keys.is_empty() {
            return Vec::new();
        }
        // With the other partitions of their topics, which can show that the
        // group has read a topic before.
        let mut ask: BTreeSet<(String, i32)> = keys.iter().cloned().collect();
        for (topic, _) in &keys {
            let listed = self.partitions.entries.get(topic);
            let listed = listed.into_iter().flat_map(|(ids, _)| ids);
            ask.extend(listed.map(|&p| (topic.clone(), p)));
        }
        let ask: Vec<(String, i32)> = ask.into_iter().collect();
        let group = self.group_offsets(&ask).unwrap_or_default();
        let recreated = self.recreated_since_a_start(&group);

        let mut starts = Vec::new();
        let (mut beginning, mut end, mut held_start) = (Vec::new(), Vec::new(), Vec::new());
        let coordinator = "the group coordinator did not say what offset the group has";
        for key in keys {
            // Said before, and expired since.
            let stood = self.group_stood_at(&key);
            match group.get(&key) {
                None => self.wait_for_start(&key, asked, coordinator),
                Some(_) if recreated.contains(&key.0) => beginning.push(key),
                Some(Some(held)) if held.is_start => {
                    self.note_unproven_start(&key, held);
                    self.pin_start(&key, held.at);
                    self.unproven.insert(key.clone());
                    held_start.push(key);
                }
                Some(held) if held.is_some() || stood.is_some() => {
                    let at = held.as_ref().map(|held| held.at).or(stood);
                    if self.partitions.is_born(&key) {
                        tracing::info!(
                            topic = %key.0,
                            partition = key.1,
                            offset = at,
                            "kafka partition added after this consumer began reading its topic \
                             is assigned from the group's committed offset (#675)"
                        );
                    }
                    self.born_deferred.remove(&key);
                    self.partitions.settle_born(&key);
                    self.has_commit.insert(key.clone());
                    self.note_group_stands_at(&key, at);
                    starts.push((key, Offset::Stored));
                }
                Some(_) if self.partitions.is_born(&key) => beginning.push(key),
                Some(_) => match self.read_before(&key.0, &group) {
                    Some(true) => beginning.push(key),
                    Some(false) => {
                        self.first_read.insert(key.0.clone());
                        end.push(key);
                    }
                    None => self.wait_for_start(&key, asked, coordinator),
                },
            }
        }
        starts.extend(self.start_by_ledger(&held_start));
        let at_beginning = self.pin_at_beginning(beginning, &recreated, asked);
        let at_end = self.pin_at_end(end, asked);
        for (key, at) in at_beginning.into_iter().chain(at_end) {
            starts.push((key, Offset::Offset(at)));
        }
        starts
    }

    /// The topics that were deleted and created again since the group started
    /// a partition of them: that start names another topic id. What else the
    /// group has for them can be of the old topic too.
    fn recreated_since_a_start(
        &mut self,
        group: &HashMap<(String, i32), Option<GroupOffset>>,
    ) -> BTreeSet<String> {
        let of_another = |(key, held): (&(String, i32), &Option<GroupOffset>)| {
            let now = self.topic_id_of(&key.0);
            let other = held
                .as_ref()
                .is_some_and(|held| held.is_of_another_topic(now.as_deref()));
            other.then(|| key.0.clone())
        };
        let topics: BTreeSet<String> = group.iter().filter_map(of_another).collect();
        for topic in &topics {
            tracing::warn!(
                topic,
                group = %self.cfg.consumer_group,
                "the kafka topic was deleted and recreated since this consumer group started to \
                 read it: where it started names another topic id. The partitions nothing is \
                 archived of are read from the beginning of the new topic. Nothing to do"
            );
            self.recreated_before_start(topic);
        }
        topics
    }

    /// Whether this group has read `topic` before: the ledger has a row of it,
    /// or the group an offset for one of its partitions. `None` when no answer
    /// shows it and one is missing.
    fn read_before(
        &self,
        topic: &str,
        group: &HashMap<(String, i32), Option<GroupOffset>>,
    ) -> Option<bool> {
        if self.first_read.contains(topic) {
            return Some(false);
        }
        let mut placed = self.cursors.keys().filter(|key| key.0 == topic);
        if self.resumed_by.contains_key(topic) || placed.any(|key| self.position(key).is_some()) {
            return Some(true);
        }
        let listed = self.partitions.entries.get(topic);
        let mut answers = listed
            .into_iter()
            .flat_map(|(ids, _)| ids)
            .map(|&p| group.get(&(topic.to_owned(), p)));
        if answers.clone().any(|held| matches!(held, Some(Some(_)))) {
            return Some(true);
        }
        answers.all(|held| held.is_some()).then_some(false)
    }

    /// The broker has not given the topic's id yet, and `held` names one: the
    /// id is held against it when it comes (`judge_topic`).
    fn note_unproven_start(&mut self, key: &(String, i32), held: &GroupOffset) {
        if held.topic_id.is_none() || self.topic_id_of(&key.0).is_some() {
            return;
        }
        let of_topic = self.resumed_by.entry(key.0.clone()).or_default();
        of_topic.entry(key.1).or_default().rows.push(ResumedBy {
            topic_id: held.topic_id.clone(),
            end_offset: held.at - 1,
            newest_end: Some(held.at - 1),
        });
    }

    /// Start each of `keys` at the beginning of its log.
    fn pin_at_beginning(
        &mut self,
        keys: Vec<(String, i32)>,
        recreated: &BTreeSet<String>,
        asked: Instant,
    ) -> Vec<((String, i32), i64)> {
        let Some(consumer) = self.consumer.as_ref() else {
            return Vec::new();
        };
        let last = |key: &(String, i32)| self.born_deferred.get(key).map(|out| out.again);
        let mut lows = list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &keys,
            Offset::Beginning,
            last,
        );
        let to_say = |key: &&(String, i32)| {
            let said = recreated.contains(&key.0) || self.partitions.is_born(key);
            !said && lows.get(*key).is_some_and(Result::is_ok)
        };
        let to_say: Vec<(String, i32)> = keys.iter().filter(to_say).cloned().collect();
        let ends = list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &to_say,
            Offset::End,
            last,
        );
        let end_of = |key: &(String, i32)| ends.get(key)?.as_ref().ok().copied();
        let mut starts = Vec::new();
        for key in keys {
            let low = match lows.remove(&key) {
                Some(Ok(low)) => low,
                Some(Err(why)) => {
                    self.wait_for_start(&key, asked, &why);
                    continue;
                }
                None => continue,
            };
            if self.partitions.is_born(&key) {
                tracing::info!(
                    topic = %key.0,
                    partition = key.1,
                    offset = low,
                    "kafka partition added after this consumer began reading its topic is \
                     assigned from its beginning, with nothing committed for it, so no record \
                     written to it is skipped (#675)"
                );
                count_partition_event("new_partition_from_beginning");
            } else if to_say.contains(&key) && end_of(&key) != Some(low) {
                tracing::warn!(
                    topic = %key.0,
                    partition = key.1,
                    from = low,
                    log_end = end_of(&key),
                    group = %self.cfg.consumer_group,
                    "this consumer group has read the topic before, and has no offset for this \
                     partition: it was added while the engine was stopped, or it had no record \
                     while an older version read it. It is read from the beginning of \
                     its log (offset from, to log_end), because under latest every record \
                     written since would be skipped. To skip them instead, stop the engine, \
                     commit an offset of this group for the partition by hand, and start again \
                     before a batch of it is archived"
                );
                count_partition_event("new_partition_from_beginning");
            }
            self.pin_start(&key, low);
            starts.push((key, low));
        }
        starts
    }

    /// Start each of `keys` where its log ended when it was first asked for:
    /// what came while its leader did not answer is read. That place is found
    /// by the records' timestamps, so one that is older than it should be is
    /// missed: only a partition that had to wait, or whose answers were slow, is
    /// looked up that way (`late_since`).
    ///
    /// Not every leader looks times up. Such a partition starts at the lowest end
    /// that was heard of, and a line names what can be missing. To wait on would
    /// never end, and lose all that is written until a restart. The beginning of
    /// the log would lose nothing, but archive all that `latest` is to leave out,
    /// for the sake of what was written between two questions.
    fn pin_at_end(
        &mut self,
        keys: Vec<(String, i32)>,
        asked: Instant,
    ) -> Vec<((String, i32), i64)> {
        let Some(consumer) = self.consumer.as_ref() else {
            return Vec::new();
        };
        let waiting = &self.born_deferred;
        let last = |key: &(String, i32)| waiting.get(key).map(|out| out.again);
        let mut ends = HashMap::new();
        let mut unanswered = Vec::new();
        for (key, end) in list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &keys,
            Offset::End,
            last,
        ) {
            match end {
                Ok(end) => {
                    let before = waiting.get(&key).and_then(|out| out.end);
                    ends.insert(key, before.map_or(end, |before| before.min(end)));
                }
                Err(why) => unanswered.push((key, why)),
            }
        }
        let mut by_end_alone = HashSet::new();
        let by_new_client = self.stand_in.client.is_some();
        // It knows the leaders of those that have just answered.
        let consumer = self.stand_in.instead_of(consumer);
        let now = Instant::now();
        let late_since = |key: &(String, i32)| {
            let waits = waiting.get(key).map(|out| out.since);
            late_since(waits, asked, by_new_client, now)
        };
        let is_late = |key: &&(String, i32)| ends.contains_key(*key) && late_since(key).is_some();
        let late: Vec<(String, i32)> = keys.iter().filter(is_late).cloned().collect();
        if !late.is_empty() {
            let now_ms = chrono::Utc::now().timestamp_millis();
            let since = |key: &(String, i32)| {
                let waited = late_since(key).map(|since| since.elapsed());
                now_ms - i64::try_from(waited.unwrap_or_default().as_millis()).unwrap_or_default()
            };
            let (found, never) = offsets_at_time(consumer, &late, since);
            let starts = end_of_log_starts_each(&late, |_| ends.clone(), |_| Some(found));
            by_end_alone = never;
            for (key, start) in starts {
                match start {
                    Some(start) => {
                        ends.insert(key, start);
                    }
                    None if by_end_alone.contains(&key) => {}
                    None => {
                        let why = "the partition's leader did not say what was written since";
                        unanswered.push((key, why.to_owned()));
                    }
                }
            }
        }
        let waited = |key: &(String, i32)| Some(now.duration_since(late_since(key)?).as_secs());
        let waited: Vec<Option<u64>> = keys.iter().map(waited).collect();
        for (key, why) in unanswered {
            self.wait_for_start(&key, asked, &why);
            // Not where it starts. If it can only be started at an end, at none
            // that is later than this one.
            let end = ends.remove(&key);
            if let (Some(end), Some(out)) = (end, self.born_deferred.get_mut(&key)) {
                out.end = Some(end);
            }
        }
        let mut starts = Vec::new();
        for (key, waited_secs) in keys.into_iter().zip(waited) {
            let Some(&end) = ends.get(&key) else {
                continue;
            };
            if by_end_alone.contains(&key) {
                tracing::warn!(
                    topic = %key.0,
                    partition = key.1,
                    offset = end,
                    waited_secs,
                    group = %self.cfg.consumer_group,
                    "kafka partition is read from offset, the end of its log: \
                     auto.offset.reset is latest, and this consumer group has never read the \
                     topic. Its leader said where that is at most waited_secs after it was \
                     first asked, and it does not look offsets up by time, so records written in \
                     between can be below offset: those are not read. To read them too, stop \
                     the engine, commit a lower offset of this group for the partition by hand, \
                     and start again before a batch of it is archived"
                );
                self.pin_start(&key, end);
                starts.push((key, end));
                continue;
            }
            tracing::info!(
                topic = %key.0,
                partition = key.1,
                offset = end,
                waited_secs,
                group = %self.cfg.consumer_group,
                "kafka partition is read from the end of its log: auto.offset.reset is latest, \
                 and this consumer group has never read its topic. The offset is committed for \
                 the group, so that a restart does not begin at a later end. With waited_secs, \
                 the brokers took that long to answer, and it is the end the log had before"
            );
            self.pin_start(&key, end);
            starts.push((key, end));
        }
        starts
    }

    /// `key` starts at `at`: the position it is read from, in this process and,
    /// once it is committed for the group, in the next one.
    fn pin_start(&mut self, key: &(String, i32), at: i64) {
        self.cursors
            .entry(key.clone())
            .or_default()
            .committed_offset = Some(at);
        self.born_deferred.remove(key);
        self.partitions.settle_born(key);
        self.hold_start(key, at);
    }

    /// Have the group hold `at` as its offset for `key`, under `latest`.
    fn hold_start(&mut self, key: &(String, i32), at: i64) {
        if resets_to_latest(&self.cfg.auto_offset_reset) {
            self.starts.insert(key.clone(), at);
            self.starts_due = None;
            self.starts_committed = 0;
        }
    }

    /// Leave `key` out of this pass: who is to say where it starts did not
    /// answer. It has waited since it was first `asked` for.
    fn wait_for_start(&mut self, key: &(String, i32), asked: Instant, unanswered: &str) {
        let first = LeftOut {
            since: asked,
            again: asked,
            end: None,
        };
        self.born_deferred.entry(key.clone()).or_insert(first);
        let waiting = self.leave_out(key);
        let subject = format!("born:{}:{}", key.0, key.1);
        if let Some(suppressed) = self.warnings.allow(&subject, Instant::now()) {
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                suppressed,
                unanswered,
                waiting_secs = waiting.as_secs(),
                retry_secs = STALL_CHECK_INTERVAL.as_secs(),
                "kafka partition is not assigned yet: where it starts could not be established \
                 (see unanswered). Asked again after retry_secs, and every other partition is \
                 read. If it is to begin at the end of its log, the records written since it was \
                 first asked for are found by their timestamps and read; one with an older \
                 timestamp, set by the producer or by a clock that is slow, is skipped. If its \
                 leader does not look offsets up by time, another line says so then. Check \
                 what unanswered names if this repeats (#675)"
            );
        }
    }

    /// Commit the `starts` as the group's offsets, with a note that says what
    /// they are, and again every [`START_RECOMMIT`] so that they do not expire.
    ///
    /// Only over nothing, over the same start or a later one, and in a topic
    /// known to be recreated, where the offset can be the old topic's. So of
    /// two engines the lower start wins. If both found nothing and the one with
    /// the higher start committed last, the other puts its own back when it
    /// looks again after [`START_LOOK_AGAIN`]. Any other offset is a batch of
    /// another engine or was set by hand, and stays: this process reads on
    /// from where it is. A batch of its own cannot come in between, because
    /// one pass or one commit has the adapter at a time, and the first batch
    /// committed of a partition ends this. A start is no progress: nothing
    /// that asks what is archived is told of it.
    fn commit_starts(&mut self) {
        let known = &self.known_committed;
        self.starts
            .retain(|key, at| known.get(key).is_none_or(|through| through <= at));
        let now = Instant::now();
        if self.starts.is_empty() || self.starts_due.is_some_and(|due| now < due) {
            return;
        }
        let keys: Vec<(String, i32)> = self.starts.keys().cloned().collect();
        let failed = match self.group_offsets(&keys) {
            Some(group) if keys.iter().all(|key| group.contains_key(key)) => {
                self.commit_starts_over(&group).err()
            }
            _ => Some("the group coordinator did not say what it holds".to_owned()),
        };
        let again = match (&failed, self.starts_committed) {
            (Some(_), _) => START_RETRY,
            (None, 0) => START_LOOK_AGAIN,
            (None, _) => START_RECOMMIT,
        };
        if failed.is_none() {
            self.starts_committed = self.starts_committed.saturating_add(1);
        }
        self.starts_due = Some(Instant::now() + again);
        let Some(error) = failed else {
            return;
        };
        if let Some(suppressed) = self.warnings.allow("starts", now) {
            tracing::warn!(
                error,
                partitions = keys.len(),
                group = %self.cfg.consumer_group,
                suppressed,
                retry_secs = again.as_secs(),
                "could not commit where kafka partitions start as the consumer group's offset. \
                 They are read, and this is tried again after retry_secs. If the engine stops \
                 before that, or before a batch of such a partition is archived, latest starts \
                 it at the end of its log again, and what was written in between is skipped. \
                 Check that the engine may read and commit offsets of its group"
            );
        }
    }

    /// Commit those of the `starts` that what the `group` holds leaves room
    /// for, and give up the others.
    fn commit_starts_over(
        &mut self,
        group: &HashMap<(String, i32), Option<GroupOffset>>,
    ) -> Result<(), String> {
        let mut tpl = TopicPartitionList::new();
        let mut taken = Vec::new();
        for (key, &at) in &self.starts {
            let mut id = self.topic_id_of(&key.0);
            if let Some(Some(held)) = group.get(key) {
                let older_topic =
                    self.recreated.contains(&key.0) || held.is_of_another_topic(id.as_deref());
                if !(older_topic || held.is_start && at <= held.at) {
                    taken.push((key.clone(), at, held.at));
                    continue;
                }
                // Not known yet: the one that is held stays. Without it, the
                // next start could not tell that the topic was recreated.
                if held.is_start && id.is_none() {
                    id.clone_from(&held.topic_id);
                }
                // Looking again, not renewing: what is there is not written
                // over a lower start that another engine puts back just now.
                if self.starts_committed == 1
                    && held.is_start
                    && held.at == at
                    && held.topic_id == id
                {
                    continue;
                }
            }
            let mut start = tpl.add_partition(&key.0, key.1);
            start
                .set_offset(Offset::Offset(at))
                .map_err(|e| e.to_string())?;
            start.set_metadata(format!("{START_NOTE}{}", id.unwrap_or_default()));
        }
        for (key, at, held) in taken {
            tracing::info!(
                topic = %key.0,
                partition = key.1,
                started_at = at,
                group_committed = held,
                group = %self.cfg.consumer_group,
                "the consumer group has an offset for this partition that this process did not \
                 commit: another engine of the group did, or it was set by hand. It is left as \
                 it is, and this process reads on. A restart begins at the group's offset, \
                 unless the ledger has a batch of the partition by then"
            );
            self.starts.remove(&key);
        }
        if tpl.count() == 0 {
            return Ok(());
        }
        let consumer = self.consumer().map_err(|e| e.to_string())?;
        consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| e.to_string())
    }

    /// Where each of `waiting` (assigned, `latest`, nothing delivered or held
    /// in its cursor) started, for pinning before it is assigned again (review
    /// of #644). An end-of-log baseline the stall check already established is
    /// used as it is; otherwise the group is asked, and for a partition with
    /// nothing committed, the broker for the first offset since the assign
    /// that put it at `Offset::Stored` (the end of the log when there is
    /// none). A partition with a commit needs no pin - `Offset::Stored`
    /// resolves to that commit - and stops counting as waiting, so it is not
    /// asked about again (#675 follow-up). Returns the pins, and the
    /// partitions whose start could not be established.
    fn latest_starts(
        &mut self,
        waiting: &[(String, i32)],
    ) -> (Vec<(PartitionKey, i64)>, Vec<PartitionKey>) {
        let mut pins = Vec::new();
        let mut unknown = Vec::new();
        for key in waiting {
            match self.liveness.baseline(key) {
                Some(start) => pins.push((key.clone(), start)),
                None => unknown.push(key.clone()),
            }
        }
        if unknown.is_empty() {
            return (pins, Vec::new());
        }
        let Some(answers) = self.group_committed_answers(&unknown) else {
            return (pins, unknown);
        };
        let mut uncommitted = Vec::new();
        let mut unresolved = Vec::new();
        for key in unknown {
            match answers.get(&key) {
                Some(Some(_committed)) => {
                    self.stored_since.remove(&key);
                    self.has_commit.insert(key);
                }
                Some(None) => uncommitted.push(key),
                None => unresolved.push(key),
            }
        }
        if uncommitted.is_empty() {
            return (pins, unresolved);
        }
        let Some(consumer) = self.consumer.as_ref() else {
            unresolved.extend(uncommitted);
            return (pins, unresolved);
        };
        let fallback = self.liveness.assigned_at_ms;
        let stored_since = &self.stored_since;
        let since = |key: &(String, i32)| {
            end_start_lookup_time(stored_since.get(key).copied().unwrap_or(fallback))
        };
        // The ends first, as `end_of_log_starts` says.
        let highs = known(list_offsets_by_leader(
            consumer,
            Some((&self.cfg, &mut self.stand_in)),
            &uncommitted,
            Offset::End,
            |_| None,
        ));
        let consumer = self.stand_in.instead_of(consumer);
        let (found, never) = offsets_at_time(consumer, &uncommitted, since);
        let mut no_times = Vec::new();
        for (key, start) in end_of_log_starts_each(&uncommitted, |_| highs.clone(), |_| Some(found))
        {
            match (start, highs.get(&key)) {
                (Some(start), _) => pins.push((key, start)),
                (None, Some(&end)) if never.contains(&key) => no_times.push((key, end)),
                _ => unresolved.push(key),
            }
        }
        let (placed, unplaced) = self.starts_without_times(no_times);
        pins.extend(placed);
        unresolved.extend(unplaced);
        (pins, unresolved)
    }

    /// [`Self::latest_starts`] for partitions whose leader never looks offsets up
    /// by time, each with the end of its log. The group had an offset for them
    /// when they were assigned. Known for this topic, that is where they began.
    /// Without it they are read from the beginning, as `start_unplaced` does for
    /// a group that has read the topic: any later place can skip records. So can
    /// an offset above the end of the log, which has been cut short since.
    fn starts_without_times(
        &mut self,
        waiting: Vec<(PartitionKey, i64)>,
    ) -> (Vec<(PartitionKey, i64)>, Vec<PartitionKey>) {
        let mut pins = Vec::new();
        let mut from_beginning = Vec::new();
        for (key, end) in waiting {
            match self.group_stood_at(&key) {
                Some(stood) if stood <= end => {
                    tracing::warn!(
                        topic = %key.0,
                        partition = key.1,
                        offset = stood,
                        log_end = end,
                        group = %self.cfg.consumer_group,
                        "kafka partition is read from offset, where its consumer group stood when \
                         it was assigned. The group's offset for it is gone since, nothing of it \
                         was read yet, and its leader does not look offsets up by time. Nothing \
                         is skipped. Nothing to do"
                    );
                    pins.push((key, stood));
                }
                stood => from_beginning.push((key, end, stood)),
            }
        }
        let keys: Vec<PartitionKey> = from_beginning.iter().map(|at| at.0.clone()).collect();
        let lows = self.consumer.as_ref().map(|consumer| {
            let stand_in = Some((&self.cfg, &mut self.stand_in));
            known(list_offsets_by_leader(
                consumer,
                stand_in,
                &keys,
                Offset::Beginning,
                |_| None,
            ))
        });
        let lows = lows.unwrap_or_default();
        let mut unresolved = Vec::new();
        for (key, end, stood) in from_beginning {
            let Some(&low) = lows.get(&key) else {
                unresolved.push(key);
                continue;
            };
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                from = low,
                log_end = end,
                group_had = stood,
                group = %self.cfg.consumer_group,
                "kafka partition is read from the beginning of its log (offset from, to log_end). \
                 The consumer group's offset for it is gone, nothing of it was read yet, and its \
                 leader does not look offsets up by time, which would show where it was to begin. \
                 Where the group stood cannot be used: no topic id shows that it was in \
                 this log, or, with group_had, the log ends below it. No record \
                 is skipped, but those that the group had passed are archived too. To skip them \
                 instead, stop the engine, commit an offset of this group for the partition by \
                 hand, and start again before a batch of it is archived"
            );
            pins.push((key, low));
        }
        (pins, unresolved)
    }

    /// TEST SEAM (#623): how many stall recoveries this adapter has made, so
    /// a live test can act in the gap right after one is decided.
    #[doc(hidden)]
    pub fn stall_recoveries(&self) -> u64 {
        self.stall_reassigns
    }

    /// TEST SEAM (#792): a partition must deliver nothing for `after`, in
    /// place of `STALL_AFTER`, before the stall check looks at it. A live
    /// test that proves a partition is read WITHOUT the stall check sets it
    /// past the test's own length, so a slow broker or runner cannot let the
    /// check get there first; whether the records arrive is then up to the
    /// path under test alone. The engine never calls this.
    #[doc(hidden)]
    pub fn hold_off_stall_check_for(&mut self, after: Duration) {
        self.liveness.stall_after = Some(after);
    }

    /// TEST SEAM: the offset this adapter expects the partition to deliver
    /// next - where it was assigned, until it delivers - or `None` when it is
    /// not assigned at a known offset. A live test reads it to tell a
    /// partition assigned past records it never read (a skip) from one
    /// assigned at them that has not delivered yet (slow).
    #[doc(hidden)]
    pub fn next_offset_expected(&self, topic: &str, partition: i32) -> Option<i64> {
        self.delivered.get(&(topic.to_string(), partition)).copied()
    }

    /// TEST SEAM (#623): stop one partition's fetcher on the underlying
    /// consumer without the adapter knowing, which is what a dead fetcher
    /// looks like from here. Only the live-broker stall test calls this.
    #[doc(hidden)]
    pub fn stop_fetcher_behind_the_adapter(
        &self,
        topic: &str,
        partition: i32,
    ) -> Result<(), VtopError> {
        let consumer = self
            .consumer
            .as_ref()
            .ok_or_else(|| VtopError::Source("no kafka consumer yet".into()))?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(topic, partition);
        consumer
            .pause(&tpl)
            .map_err(|e| VtopError::Source(format!("pause {topic}-{partition}: {e}")))
    }

    /// The marker's consumer group, when it is not the one this adapter
    /// consumes as.
    fn foreign_group<'m>(&self, marker: &'m ProgressMarker) -> Option<&'m str> {
        match marker {
            ProgressMarker::Kafka { consumer_group, .. }
                if *consumer_group != self.cfg.consumer_group =>
            {
                Some(consumer_group.as_str())
            }
            _ => None,
        }
    }

    /// The group's committed offsets for the stall check, telling "nothing
    /// committed" apart from "could not ask" (review of #644): `None` when
    /// the lookup failed, else per partition `Some(offset)`, or `None` for an
    /// answer of nothing committed. A partition whose answer carries an error
    /// is left out: it is unknown, like a failed lookup.
    fn group_committed_answers(
        &mut self,
        partitions: &[(String, i32)],
    ) -> Option<HashMap<(String, i32), Option<i64>>> {
        let held = self.group_offsets(partitions)?.into_iter();
        Some(
            held.map(|(key, held)| (key, held.map(|held| held.at)))
                .collect(),
        )
    }

    /// [`Self::group_committed_answers`], each with what its metadata says.
    fn group_offsets(
        &mut self,
        partitions: &[(String, i32)],
    ) -> Option<HashMap<(String, i32), Option<GroupOffset>>> {
        if partitions.is_empty() {
            return Some(HashMap::new());
        }
        let consumer = self.consumer().ok()?;
        let mut wanted = TopicPartitionList::new();
        for (topic, partition) in partitions {
            wanted.add_partition(topic, *partition);
        }
        let committed = consumer
            .committed_offsets(wanted, Duration::from_secs(WATERMARK_TIMEOUT_SECONDS))
            .ok()?;
        let mut answers = HashMap::new();
        for (topic, partition) in partitions {
            let Some(element) = committed.find_partition(topic, *partition) else {
                continue;
            };
            if element.error().is_err() {
                continue;
            }
            let held = match element.offset() {
                Offset::Offset(at) => Some(GroupOffset::new(at, element.metadata())),
                _ => None,
            };
            answers.insert((topic.clone(), *partition), held);
        }
        Some(answers)
    }

    /// The next offset a read of `key` would ask for: past what was read
    /// ahead, or the committed or rewound position when nothing has been read
    /// since.
    fn position(&self, key: &(String, i32)) -> Option<i64> {
        let cursor = self.cursors.get(key)?;
        cursor
            .last_read_offset
            .map(|read| read + 1)
            .or(cursor.committed_offset)
    }

    fn consumer(&mut self) -> Result<&BaseConsumer, VtopError> {
        if self.consumer.is_none() {
            let c: BaseConsumer = build_client_config(&self.cfg)?
                .create()
                .map_err(|e| VtopError::Source(format!("creating kafka consumer: {e}")))?;
            self.consumer = Some(c);
        }
        Ok(self.consumer.as_ref().unwrap())
    }

    fn topic_allowed(&self, topic: &str) -> bool {
        self.include.is_match(topic) && !self.exclude.is_match(topic)
    }

    /// The windows a read could not rebuild as cut since the last call
    /// (#626): the engine counts each and reads on as before.
    pub fn take_refused_cuts(&mut self) -> Vec<crate::file_source::RefusedCut> {
        std::mem::take(&mut self.refused_cuts)
    }

    /// Drop per-topic state for topics that no longer exist, so a broker that
    /// churns through many short-lived topics does not grow the caches
    /// without bound. Says which topics are gone.
    pub fn prune_partition_cache(&mut self, live_topics: &[String]) {
        let live: std::collections::HashSet<&str> =
            live_topics.iter().map(|s| s.as_str()).collect();
        for _ in 0..self.topics.listed(&live) {
            count_partition_event("not_listed");
        }
        self.partitions.retain(&live);
        self.not_started
            .retain(|(topic, _)| live.contains(topic.as_str()));
        self.warnings.retain_topics(&live);
        // Per-partition start state is kept through a grace period (review
        // of #675): a listing that misses a topic once (a lagging broker)
        // must not lose where its waiting partitions started.
        let now = Instant::now();
        let mut known: HashSet<String> = self
            .stored_since
            .keys()
            .chain(self.pin_deferred.keys())
            .chain(self.has_commit.iter())
            .chain(self.born_deferred.keys())
            .chain(self.starts.keys())
            .chain(self.group_stood.keys())
            .map(|(topic, _)| topic.clone())
            .collect();
        known.extend(self.gone_since.keys().cloned());
        for topic in known {
            if live.contains(topic.as_str()) {
                self.gone_since.remove(&topic);
            } else {
                self.gone_since.entry(topic).or_insert(now);
            }
        }
        self.gone_since
            .retain(|_, since| now.saturating_duration_since(*since) < PARTITION_CACHE_TTL);
        let keep = |topic: &str| live.contains(topic) || self.gone_since.contains_key(topic);
        self.stored_since.retain(|(topic, _), _| keep(topic));
        self.pin_deferred.retain(|(topic, _), _| keep(topic));
        self.has_commit.retain(|(topic, _)| keep(topic));
        self.said_not_kept.retain(|topic, _| keep(topic));
        self.born_deferred.retain(|(topic, _), _| keep(topic));
        self.starts.retain(|(topic, _), _| keep(topic));
        self.group_stood.retain(|(topic, _), _| keep(topic));
        // The loss bookmark tracks a broker-side fact, so it lives exactly as
        // long as the broker-side subject: a topic absent from live metadata
        // can never report that gap again, and a topic recreated under the
        // same name is a NEW subject whose loss must be counted from its own
        // cursor — a stale bookmark would score the new topic's real loss
        // zero until its watermark happened to pass it. A delete+recreate
        // falling entirely inside one discovery cycle does not show in this
        // listing (names, not topic ids); the change of the id forgets the
        // bookmark then (`topic_recreated`). A watermark regression is not
        // taken for a new incarnation: that would re-count counted loss on
        // every routine leader change. `pending_lost` is deliberately NOT pruned — loss a
        // check already observed is owed to the counter even if its topic
        // died.
        self.counted_lost
            .retain(|(topic, _), _| live.contains(topic.as_str()));
        self.stepped_over
            .retain(|(topic, _)| live.contains(topic.as_str()));
        self.begun_over
            .retain(|(topic, _), _| live.contains(topic.as_str()));
        self.past_markers
            .retain(|(topic, _), _| live.contains(topic.as_str()));
        self.stored_at
            .retain(|(topic, _), _| live.contains(topic.as_str()));
        self.log_began
            .retain(|(topic, _), _| live.contains(topic.as_str()));
        self.seen.retain(|(topic, _)| live.contains(topic.as_str()));
        self.unreadable
            .retain(|(topic, _)| live.contains(topic.as_str()));
        self.open_transactions
            .forget(|(topic, _)| live.contains(topic.as_str()));
    }

    /// Partition ids for `topic`, served from cache when fresh.
    ///
    /// The read path runs once per topic per cycle, so an uncached metadata
    /// round trip here is multiplied by the topic count: with 28 topics it made
    /// each cycle take minutes and looked exactly like a hang.
    fn partitions_for(&mut self, topic: &str) -> Result<Vec<i32>, VtopError> {
        self.consumer()?;
        let consumer = self.consumer.as_ref().expect("consumer built above");
        self.partitions.ids(topic, Instant::now(), |topic| {
            fetch_partition_ids(consumer, topic)
        })
    }

    /// Re-check the partition counts of every cached topic, at most once per
    /// `PARTITION_RECHECK_INTERVAL`, in ONE metadata request (#675 follow-up).
    /// A partition added to a topic this adapter reads was otherwise found
    /// only when the topic's entry expired, up to `PARTITION_CACHE_TTL` later,
    /// and until then it was in no assignment, so the stall check never saw
    /// it either. A failed request changes nothing; the next one is due one
    /// interval later.
    fn recheck_partition_counts(&mut self) {
        let now = Instant::now();
        // Discovery's own listing, when the engine discovered this cycle: no
        // request of our own, and a re-check every cycle.
        let from_discovery = self
            .discovered
            .get_mut()
            .ok()
            .and_then(|discovered| discovered.take());
        if let Some(listed) = from_discovery {
            self.partitions.rechecked(now);
            self.observe_listing(&listed, now);
            return;
        }
        if !self.partitions.recheck_due(now) {
            return;
        }
        let Some(consumer) = self.consumer.as_ref() else {
            return;
        };
        let listed = match consumer.fetch_metadata(None, Duration::from_secs(10)) {
            Ok(md) => md
                .topics()
                .iter()
                .map(|t| {
                    let ids: Vec<i32> = t.partitions().iter().map(|p| p.id()).collect();
                    (t.name().to_string(), ids)
                })
                .collect::<HashMap<String, Vec<i32>>>(),
            Err(e) => {
                if let Some(suppressed) = self.warnings.allow("recheck", now) {
                    tracing::warn!(
                        error = %e,
                        suppressed,
                        "kafka partition re-check failed: partitions added since the last \
                         answer are found at the next re-check or when a topic's cached list \
                         expires; nothing already assigned is affected. Check the broker's \
                         metadata service if this repeats (#675)"
                    );
                }
                return;
            }
        };
        self.observe_listing(&listed, now);
    }

    /// Re-check cached topics against an all-topic listing. Only growth (or
    /// confirmation) is taken from it: a listing comes from whichever broker
    /// answered, and one that has not caught up with a partition increase
    /// lists fewer partitions, which would read as a recreate. A real
    /// shrink is found by the topic's own lookup when its entry expires
    /// (review of #675).
    fn observe_listing(&mut self, listed: &HashMap<String, Vec<i32>>, now: Instant) {
        for topic in self.partitions.cached_topics() {
            let Some(ids) = listed.get(&topic) else {
                continue;
            };
            let covers = self
                .partitions
                .entries
                .get(&topic)
                .is_some_and(|(cached, _)| cached.iter().all(|p| ids.contains(p)));
            if !ids.is_empty() && covers {
                self.partitions.observe(&topic, ids, now);
            }
        }
    }
}

/// What one pass's poll loop saw, when it ended without failing the pass.
#[derive(Debug, Default, PartialEq, Eq)]
struct PollPass {
    /// Messages handed to the pass, kept or not.
    messages: usize,
    /// Transport error events drained from the queue and passed over.
    transport_errors: usize,
    /// The error of one partition that ended the pass after some messages.
    /// The queue keeps the order, so what came before it can be kept.
    stopped_by: Option<KafkaError>,
}

/// Why one pass's poll loop failed the pass.
#[derive(Debug)]
enum PollPassError {
    /// `poll` returned an error that ends the pass: a fatal one, one that is
    /// not about the connection, or transport errors with no message at all
    /// (the broker is still unreachable). `transport_errors` counts the
    /// transport error events the pass drained, this one included if it is
    /// one.
    Poll {
        error: KafkaError,
        transport_errors: usize,
    },
    /// The pass refused a message it was handed.
    Message(VtopError),
}

impl PollPassError {
    /// The count and the reconnect note go only on a transport error: a
    /// fatal or other error that ended the pass after some is not one
    /// librdkafka recovers from on its own (review of #1021).
    fn into_source_error(self) -> VtopError {
        match self {
            PollPassError::Poll {
                error,
                transport_errors,
            } if transport_errors > 1 && is_transport_error(&error) => VtopError::Source(format!(
                "kafka poll error: {error} ({transport_errors} transport error events this pass; \
                 librdkafka reconnects on its own)"
            )),
            PollPassError::Poll { error, .. } => {
                VtopError::Source(format!("kafka poll error: {error}"))
            }
            PollPassError::Message(e) => e,
        }
    }
}

/// An error event librdkafka reports while a broker connection is down or
/// being re-established. They are not fatal: librdkafka reconnects on its
/// own, and one is queued for every failed connect, so an outage leaves a
/// backlog of them on the consumer queue that outlives it.
fn is_transport_error(error: &KafkaError) -> bool {
    matches!(
        error,
        KafkaError::MessageConsumption(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::AllBrokersDown
                | RDKafkaErrorCode::Resolve
        )
    )
}

/// One pass's poll loop: hands every message `poll` returns before
/// `deadline` to `on_message`, which answers whether the pass is full.
///
/// A transport error event does not end the pass: it is counted and the loop
/// polls on, so a backlog queued during an outage is drained within one pass
/// (bounded by `deadline`) instead of one event per pass. The pass still
/// fails if it drained transport errors and was handed no message, so an
/// outage that has not ended is reported as before. An error of one partition's
/// data ends the pass, and what came before it is kept: nothing may be read
/// after it, because librdkafka can go on behind the damaged batch. Any other
/// error, fatal or not, fails the pass at once.
fn poll_pass<M>(
    mut poll: impl FnMut(Duration) -> Option<KafkaResult<M>>,
    deadline: Instant,
    mut on_message: impl FnMut(M) -> Result<bool, VtopError>,
) -> Result<PollPass, PollPassError> {
    let mut seen = PollPass::default();
    let mut last_transport_error = None;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        match poll(remaining) {
            Some(Ok(msg)) => {
                seen.messages += 1;
                if on_message(msg).map_err(PollPassError::Message)? {
                    break;
                }
            }
            Some(Err(error)) if is_transport_error(&error) => {
                seen.transport_errors += 1;
                last_transport_error = Some(error);
            }
            Some(Err(error)) if seen.messages > 0 && is_partition_error(&error) => {
                seen.stopped_by = Some(error);
                break;
            }
            Some(Err(error)) => {
                return Err(PollPassError::Poll {
                    error,
                    transport_errors: seen.transport_errors,
                });
            }
            None => break, // no more messages within the wait window
        }
        if remaining.is_zero() {
            break;
        }
    }
    match last_transport_error {
        Some(error) if seen.messages == 0 => Err(PollPassError::Poll {
            error,
            transport_errors: seen.transport_errors,
        }),
        _ => Ok(seen),
    }
}

/// Move the consumer to where each of `desired` is to be read, wherever that
/// is not what it would deliver next (`delivered`). Only a concrete offset can
/// diverge: `Offset::Stored` means "nothing read or committed this session",
/// which on an unchanged assignment is exactly where the consumer already is.
fn seek_diverged(
    desired: &[(String, i32, Offset)],
    delivered: &mut HashMap<(String, i32), i64>,
    mut seek: impl FnMut(&str, i32, Offset) -> KafkaResult<()>,
) -> Result<(), VtopError> {
    for (topic, p, off) in desired {
        let Offset::Offset(want) = off else { continue };
        let key = (topic.clone(), *p);
        if delivered.get(&key) != Some(want) {
            seek(topic, *p, *off).map_err(|e| {
                VtopError::Source(format!(
                    "seek {topic}-{p}: {e}; the next pass assigns every partition again at its \
                     position"
                ))
            })?;
            delivered.insert(key, *want);
        }
    }
    Ok(())
}

/// The partition ids a metadata request lists for `topic`; empty when the
/// broker does not list the topic or lists it without partitions.
fn fetch_partition_ids(consumer: &BaseConsumer, topic: &str) -> Result<Vec<i32>, VtopError> {
    let md = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(10))
        .map_err(|e| VtopError::Source(format!("fetch_metadata {topic}: {e}")))?;
    let answer = md.topics().iter().find(|t| t.name() == topic).map(|t| {
        let ids: Vec<i32> = t.partitions().iter().map(|p| p.id()).collect();
        (t.error(), ids)
    });
    partition_ids_from_answer(topic, answer)
}

/// The partition ids in one topic's metadata answer (#675 follow-up). No
/// entry, or "unknown topic", is a topic the broker does not know: no
/// partitions. Any other topic-level error with no partitions listed - an
/// authorization failure, a leader election - is a failed lookup, not an
/// absent topic: reporting it as absent would later call the topic
/// recreated and read it from its beginning. Partitions listed beside an
/// error are still its partitions.
fn partition_ids_from_answer(
    topic: &str,
    answer: Option<(Option<rdkafka::types::RDKafkaRespErr>, Vec<i32>)>,
) -> Result<Vec<i32>, VtopError> {
    use rdkafka::types::RDKafkaRespErr::{
        RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART, RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC,
    };
    match answer {
        None => Ok(Vec::new()),
        Some((Some(error), ids))
            if ids.is_empty()
                && error != RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART
                && error != RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC =>
        {
            Err(VtopError::Source(format!(
                "fetch_metadata {topic}: the broker answered {error:?}"
            )))
        }
        Some((_, ids)) => Ok(ids),
    }
}

/// How often the read path re-checks the partition counts of the topics it
/// reads when no discovery listing came since the last re-check (#675
/// follow-up; the engine discovers every cycle, so it re-checks from that
/// listing instead, with no request of its own). One all-topic metadata
/// request per interval,
/// whatever the topic count, rather than a shorter per-topic TTL, which would
/// multiply the per-topic requests the cache exists to avoid. A partition
/// added in between is assigned from its beginning when nothing is committed
/// for it, so the interval bounds how late it is read, not what is read.
const PARTITION_RECHECK_INTERVAL: Duration = Duration::from_secs(30);

/// What a record has that its line in the archive does not. The archive of a
/// topic is the values of its records, each ended by a newline, so nothing
/// read from it can tell these apart again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum NotKept {
    /// No value at all (a tombstone), which an empty value looks like.
    Null,
    /// A newline in the value: one record becomes several lines, or one at the
    /// end of the value is taken for the one that ends the line.
    Newline,
    Key,
    Headers,
}

impl NotKept {
    fn event(self) -> &'static str {
        match self {
            Self::Null => "not_kept_null",
            Self::Newline => "not_kept_newline",
            Self::Key => "not_kept_key",
            Self::Headers => "not_kept_headers",
        }
    }

    fn what(self) -> &'static str {
        match self {
            Self::Null => "records without a value (tombstones) are archived as empty lines",
            Self::Newline => {
                "values that contain a newline are archived as they are, so one record is \
                 several lines, or its last newline is taken for the end of the line"
            }
            Self::Key => "record keys are not archived",
            Self::Headers => "record headers are not archived",
        }
    }

    fn of(value: Option<&[u8]>, key: bool, headers: bool) -> impl Iterator<Item = Self> {
        [
            (value.is_none(), Self::Null),
            (value.is_some_and(|v| v.contains(&b'\n')), Self::Newline),
            (key, Self::Key),
            (headers, Self::Headers),
        ]
        .into_iter()
        .filter_map(|(lost, what)| lost.then_some(what))
    }
}

/// Count one partition-list event (#675), when metrics are on.
fn count_partition_event(event: &str) {
    if let Some(metrics) = vtop_core::telemetry::metrics() {
        metrics
            .kafka_partition_events_total
            .with_label_values(&[event])
            .inc();
    }
}

/// What one metadata answer for a topic changed (#675 follow-up).
#[derive(Debug, Clone, PartialEq, Eq)]
enum PartitionChange {
    /// The same partitions as before.
    Unchanged,
    /// The first answer for the topic in this process.
    First,
    /// The topic listed no partitions.
    NoneListed,
    /// Partitions after an answer that listed none; `recreated` when the
    /// topic had listed partitions before that.
    Appeared { recreated: bool },
    /// More partitions than before; `added` are the new ones.
    Grew {
        from: usize,
        to: usize,
        added: Vec<i32>,
    },
    /// Fewer partitions than before. Kafka cannot remove partitions, so the
    /// topic was deleted and recreated.
    Shrank { from: usize, to: usize },
}

/// Classify an answer listing `ids` for a topic that last listed `previous`
/// (`None`: never answered, or listed nothing), `absent` when the last answer
/// listed nothing, `had_partitions` when it ever listed some.
fn classify_partition_answer(
    previous: Option<&[i32]>,
    absent: bool,
    had_partitions: bool,
    ids: &[i32],
) -> PartitionChange {
    if ids.is_empty() {
        return PartitionChange::NoneListed;
    }
    if absent {
        return PartitionChange::Appeared {
            recreated: had_partitions,
        };
    }
    let Some(previous) = previous else {
        return PartitionChange::First;
    };
    if ids.len() < previous.len() {
        return PartitionChange::Shrank {
            from: previous.len(),
            to: ids.len(),
        };
    }
    let added: Vec<i32> = ids
        .iter()
        .copied()
        .filter(|id| !previous.contains(id))
        .collect();
    if added.is_empty() {
        PartitionChange::Unchanged
    } else {
        PartitionChange::Grew {
            from: previous.len(),
            to: ids.len(),
            added,
        }
    }
}

/// Partition ids per topic, and what the answers that filled it changed
/// (#675 and its follow-up). Kept free of rdkafka types, and the clock and
/// the lookup are passed in, so the decisions are unit-testable.
#[derive(Debug, Default)]
struct PartitionCache {
    /// The last list each topic answered with, and when. Only lists that
    /// name partitions are kept.
    entries: HashMap<String, (Vec<i32>, Instant)>,
    /// Topics whose last answer listed no partitions, and whether they had
    /// listed partitions before that.
    absent: HashMap<String, bool>,
    /// Partitions that did not exist when this process first read their
    /// topic (added later, or the topic was created after it was asked for).
    /// Every record in one is newer than the start `latest` promised, so one
    /// with nothing committed is assigned from its beginning, never at
    /// `Offset::Stored`, which under `latest` resolves to its END and skips
    /// what was written to it before the assign.
    born: HashSet<(String, i32)>,
    /// When the partition counts were last re-checked.
    last_recheck: Option<Instant>,
    /// Set once the first read pass has asked for its topics (the engine's
    /// multi-topic pass asks for every discovered topic; a caller reading one
    /// topic at a time makes only its first topic initial). A topic first
    /// answered for after that was created while this process was reading
    /// (the engine reads every topic discovery lists, every pass), so it is
    /// born too: under `latest` its start is when this process began
    /// reading, not when it got round to the topic (#675 follow-up).
    initial_done: bool,
    /// The topics that first pass asked for: whatever they answer later,
    /// they are not new. Never pruned: a topic missing from one listing must
    /// not look new when it comes back, and the set never grows after the
    /// first pass.
    initial_topics: HashSet<String>,
    /// Topics the ledger shows were recreated before this process first read
    /// them: their partitions count as born, so one nothing was committed for
    /// is not started at the end of its log.
    all_born: HashSet<String>,
    /// Topics that look recreated since their ids were last asked for.
    suspects: HashSet<String>,
    /// Rate limit for repeated lookup warnings.
    warnings: WarnLimiter,
}

impl PartitionCache {
    /// Partition ids for `topic`: from the cache while its entry is younger
    /// than `PARTITION_CACHE_TTL`, else from `lookup`.
    ///
    /// An answer that lists NO partitions is returned but never cached (#675).
    /// A broker answers that way for a topic it does not know yet - one
    /// created moments before, whose metadata the broker has not applied - as
    /// well as for one just deleted. Cached, the topic was left out of every
    /// assignment for the whole TTL, five minutes: none of its records were
    /// read, and the stall check never saw it, since it watches assigned
    /// partitions only.
    ///
    /// A failed lookup serves the last list the topic answered with (#675
    /// follow-up): its partitions cannot have gone - only a recreate changes
    /// them, and that shows as a later answer. Failing instead dropped the
    /// topic from the assignment set, which renewed every other partition's
    /// assignment too. A topic never answered for has nothing to serve.
    fn ids(
        &mut self,
        topic: &str,
        now: Instant,
        lookup: impl FnOnce(&str) -> Result<Vec<i32>, VtopError>,
    ) -> Result<Vec<i32>, VtopError> {
        if let Some((ids, at)) = self.entries.get(topic) {
            if now.saturating_duration_since(*at) < PARTITION_CACHE_TTL {
                return Ok(ids.clone());
            }
        }
        match lookup(topic) {
            Ok(ids) => {
                self.observe(topic, &ids, now);
                Ok(ids)
            }
            Err(e) => {
                count_partition_event("lookup_failed");
                let stale = self
                    .entries
                    .get(topic)
                    .map(|(ids, at)| (ids.clone(), now.saturating_duration_since(*at).as_secs()));
                let held = self.warnings.allow(&format!("lookup:{topic}"), now);
                match stale {
                    Some((ids, age_secs)) => {
                        if let Some(suppressed) = held {
                            tracing::warn!(
                                topic,
                                error = %e,
                                partitions = ids.len(),
                                age_secs,
                                suppressed,
                                "kafka partition lookup failed; serving the topic's last known \
                                 partition list and asking again next pass. Nothing is skipped; \
                                 check the broker's metadata service if this repeats (#675)"
                            );
                        }
                        Ok(ids)
                    }
                    None => {
                        if let Some(suppressed) = held {
                            tracing::warn!(
                                topic,
                                error = %e,
                                suppressed,
                                "kafka partition lookup failed for a topic never answered for; \
                                 it is not read this pass and is asked again next pass. Check \
                                 the broker's metadata service if this repeats (#675)"
                            );
                        }
                        Err(e)
                    }
                }
            }
        }
    }

    /// Record an answer listing `ids` for `topic`, log what it changed, and
    /// mark the partitions that were born after this process read the topic.
    fn observe(&mut self, topic: &str, ids: &[i32], now: Instant) {
        let previous = self.entries.get(topic).map(|(ids, _)| ids.clone());
        let absent = self.absent.get(topic).copied();
        let change = classify_partition_answer(
            previous.as_deref(),
            absent.is_some(),
            absent.unwrap_or(false) || previous.is_some(),
            ids,
        );
        match &change {
            PartitionChange::NoneListed => {
                let had = absent.unwrap_or(false) || previous.is_some();
                self.entries.remove(topic);
                self.absent.insert(topic.to_string(), had);
                count_partition_event("no_partitions");
                if let Some(suppressed) = self.warnings.allow(&format!("none:{topic}"), now) {
                    tracing::warn!(
                        topic,
                        suppressed,
                        "kafka topic listed with no partitions: the broker does not know it \
                         (created moments ago, or deleted). Not cached; asked again next pass. \
                         Once listed, its partitions start from the group's committed offset, \
                         else from their beginning under latest (per auto.offset.reset \
                         otherwise). If the topic should exist, check that it does (#675)"
                    );
                }
                return;
            }
            PartitionChange::Appeared { recreated: false } => {
                tracing::info!(
                    topic,
                    partitions = ids.len(),
                    "kafka topic now lists partitions after listing none: it did not exist when \
                     this consumer asked for it, so its partitions are assigned from the \
                     group's committed offset, else from their beginning (#675)"
                );
                self.born
                    .extend(ids.iter().map(|&p| (topic.to_string(), p)));
            }
            PartitionChange::Appeared { recreated: true } => {
                count_partition_event("recreated_or_truncated");
                self.suspects.insert(topic.to_string());
                tracing::warn!(
                    topic,
                    partitions = ids.len(),
                    "kafka topic lists partitions again after listing none: it was deleted and \
                     recreated, or the brokers did not know it for a moment. The engine asks \
                     for the topic's id now. If it changed, the next line says so and the new \
                     topic is read from its beginning: nothing to do. If the broker gives no \
                     topic ids, a partition read before keeps its old position, and the records \
                     of a new topic below it are skipped without any error; a restart does not \
                     read them: see VtopKafkaTopicRecreated in the runbooks (#675)"
                );
                self.born
                    .extend(ids.iter().map(|&p| (topic.to_string(), p)));
            }
            PartitionChange::Grew { from, to, added } => {
                count_partition_event("grew");
                tracing::info!(
                    topic,
                    from,
                    to,
                    added = ?added,
                    "kafka topic grew: its new partitions are assigned on the next pass, from \
                     the group's committed offset, else from their beginning, so nothing \
                     written to them is skipped (#675)"
                );
                self.born
                    .extend(added.iter().map(|&p| (topic.to_string(), p)));
            }
            PartitionChange::Shrank { from, to } => {
                count_partition_event("recreated_or_truncated");
                self.suspects.insert(topic.to_string());
                tracing::warn!(
                    topic,
                    from,
                    to,
                    "kafka topic lists fewer partitions than before: Kafka cannot remove \
                     partitions, so the topic was deleted and recreated. The engine asks for \
                     the topic's id now; the next line says that it changed, and the new topic \
                     is read from its beginning: nothing to do. If the broker gives no topic \
                     ids, positions held for the old topic are kept, and the records of the new \
                     one below them are skipped without any error; a restart does not read \
                     them: see VtopKafkaTopicRecreated in the runbooks (#675)"
                );
            }
            PartitionChange::First if self.all_born.contains(topic) => {
                self.born
                    .extend(ids.iter().map(|&p| (topic.to_string(), p)));
            }
            PartitionChange::First if self.initial_done && !self.initial_topics.contains(topic) => {
                tracing::info!(
                    topic,
                    partitions = ids.len(),
                    "kafka topic first read after this consumer started: it was created since, \
                     so its partitions are assigned from the group's committed offset, else \
                     from their beginning under latest, and nothing written to it is skipped \
                     (#675)"
                );
                self.born
                    .extend(ids.iter().map(|&p| (topic.to_string(), p)));
            }
            PartitionChange::First | PartitionChange::Unchanged => {}
        }
        self.absent.remove(topic);
        self.entries.insert(topic.to_string(), (ids.to_vec(), now));
    }

    /// Whether a re-check of the cached partition counts is due; the first
    /// call only starts the clock.
    fn recheck_due(&mut self, now: Instant) -> bool {
        match self.last_recheck {
            Some(at) if now.saturating_duration_since(at) < PARTITION_RECHECK_INTERVAL => false,
            Some(_) => {
                self.last_recheck = Some(now);
                true
            }
            None => {
                self.last_recheck = Some(now);
                false
            }
        }
    }

    /// The first read pass has asked for `topics`, the starting topic set.
    fn initial_pass_done<'a>(&mut self, topics: impl Iterator<Item = &'a str>) {
        if !self.initial_done {
            self.initial_done = true;
            self.initial_topics = topics.map(str::to_string).collect();
        }
    }

    /// A partition-count re-check happened now, from discovery's listing.
    fn rechecked(&mut self, now: Instant) {
        self.last_recheck = Some(now);
    }

    fn cached_topics(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    fn is_born(&self, key: &(String, i32)) -> bool {
        self.born.contains(key)
    }

    /// The partition's start is decided (or it has a position of its own).
    fn settle_born(&mut self, key: &(String, i32)) {
        self.born.remove(key);
    }

    /// Forget what `topic` listed: it was recreated, and may have more
    /// partitions than before, or fewer.
    fn forget(&mut self, topic: &str) {
        self.entries.remove(topic);
        self.absent.remove(topic);
        self.born.retain(|key| key.0 != topic);
    }

    /// Keep only `live` topics.
    fn retain(&mut self, live: &std::collections::HashSet<&str>) {
        self.entries
            .retain(|topic, _| live.contains(topic.as_str()));
        self.absent.retain(|topic, _| live.contains(topic.as_str()));
        self.born.retain(|(topic, _)| live.contains(topic.as_str()));
        self.warnings.retain_topics(live);
    }
}

#[async_trait]
impl SourceAdapter for KafkaSource {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        // Build a throwaway consumer to fetch metadata.
        let consumer: BaseConsumer = build_client_config(&self.cfg)?
            .create()
            .map_err(|e| VtopError::Source(format!("creating kafka consumer: {e}")))?;
        let metadata = consumer
            .fetch_metadata(None, Duration::from_secs(10))
            .map_err(|e| VtopError::Source(format!("fetch_metadata: {e}")))?;

        let mut out = Vec::new();
        let mut listed = HashMap::new();
        for t in metadata.topics() {
            if self.topic_allowed(t.name()) {
                listed.insert(
                    t.name().to_string(),
                    t.partitions().iter().map(|p| p.id()).collect::<Vec<i32>>(),
                );
                out.push(DiscoveredSource {
                    source_type: SourceType::Kafka,
                    source_name: t.name().to_string(),
                    format: self.format.clone(),
                });
            }
        }
        // Handed to the next read pass, which re-checks partition counts from
        // it instead of asking again (#675 follow-up).
        if let Ok(mut discovered) = self.discovered.lock() {
            *discovered = Some(listed);
        }
        Ok(out)
    }

    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        // One topic is the degenerate case of the multiplexed pass; a single
        // code path keeps the offset-seeding and demux semantics identical.
        let report = self
            .read_all_batch_candidates(
                std::slice::from_ref(source),
                max_records,
                max_bytes,
                max_wait,
            )
            .await?;
        report
            .outcomes
            .into_iter()
            .next()
            .map(|o| o.result)
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    /// Read EVERY topic in one pass: assign all (topic, partition) pairs once,
    /// then run a SINGLE poll loop and demultiplex messages by (topic,
    /// partition).
    ///
    /// This replaces per-topic reads on the shared consumer, which paid up to
    /// `max_wait` PER TOPIC serially — measured at 87-92% of the read cycle
    /// waiting on empty topics (~61k rec/s while reading vs ~12.7k observed,
    /// #96). One pass pays the wait once for the whole topic set, which is how
    /// a Kafka consumer is designed to be used.
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<AdapterReadReport, VtopError> {
        let group = self.cfg.consumer_group.clone();
        let started = std::time::Instant::now();
        // Taken first: a pass that returns early must not leave it to the next.
        let another_pass_follows = std::mem::take(&mut self.another_pass_follows);
        let mut listen_for = std::mem::take(&mut self.listen_for);
        if !another_pass_follows {
            // Every source has its turn in the last pass.
            listen_for.clear();
        }

        // Demux target: topic name -> index into `sources`.
        let topic_index: HashMap<&str, usize> = sources
            .iter()
            .enumerate()
            .map(|(i, s)| (s.source_name.as_str(), i))
            .collect();

        // ASSIGN every topic's partitions at our tracked offsets. We
        // deliberately use assign() rather than subscribe(): a subscribe() on
        // every read triggers a consumer-group rebalance, and because the
        // engine commits offsets only AFTER verification there is no committed
        // offset to resume from — so each rebalance reseeks to the configured
        // reset (earliest) and the short poll window is spent rebalancing
        // instead of fetching. assign() is rebalance-free and lets us control
        // the exact start offset per partition.
        self.consumer()?;
        // A pass that ended with an error can have left it.
        self.stand_in.client = None;
        self.recheck_partition_counts();
        // The ids of the topics this pass reads are what its markers carry
        // (so a restart can tell a recreated topic from the old one).
        let pass_topics: Vec<String> = sources.iter().map(|s| s.source_name.clone()).collect();
        self.confirm_handed_back();
        self.refresh_topic_ids(&pass_topics);
        self.finish_switches(&pass_topics);
        // A metadata failure for ONE topic must not abort the pass for the
        // others — the serial loop isolated it per source, and so does this:
        // the failing topic is skipped and its outcome carries the error.
        let mut source_errors: Vec<Option<VtopError>> = Vec::with_capacity(sources.len());
        // Partition lists aligned with `sources`, kept so a topic that fills
        // its budget mid-pass can be pause()d without refetching metadata.
        let mut partitions_by_source: Vec<Vec<i32>> = Vec::with_capacity(sources.len());
        // (topic, partition, desired next offset) for every readable partition,
        // plus the sorted set for the sticky-assignment comparison.
        let mut desired: Vec<(String, i32, Offset)> = Vec::new();
        let mut assignment_set: Vec<(String, i32)> = Vec::new();
        // Partitions with no position of their own that were born after this
        // process read their topic, and under `latest` all without one: where
        // they start is decided below.
        let mut unplaced: Vec<(String, i32)> = Vec::new();
        let latest = resets_to_latest(&self.cfg.auto_offset_reset);
        // Partitions of a recreated topic whose beginning is not known yet.
        let mut beginning_waiting: Vec<(String, i32)> = Vec::new();
        // Partitions whose log may not reach the ledger's position.
        let mut ledger_waiting: Vec<(String, i32)> = Vec::new();
        for source in sources {
            let topic = &source.source_name;
            // Recreated, and not ready to be read from its beginning yet.
            if self.switching.contains_key(topic) {
                source_errors.push(None);
                partitions_by_source.push(Vec::new());
                continue;
            }
            // A topic with no partitions (e.g. just deleted) simply contributes
            // nothing to the assignment; its outcome will be empty.
            let partitions = match self.partitions_for(topic) {
                Ok(p) => {
                    source_errors.push(None);
                    p
                }
                Err(e) => {
                    source_errors.push(Some(e));
                    partitions_by_source.push(Vec::new());
                    continue;
                }
            };
            partitions_by_source.push(partitions.clone());
            for p in partitions {
                let key = (topic.clone(), p);
                let range = self.handed_back.get(&key);
                if range.is_some_and(|range| range.ask_at.is_some()) {
                    continue;
                }
                if self.from_beginning.contains(&key) {
                    beginning_waiting.push(key);
                    continue;
                }
                if self.unproven.contains(&key) {
                    ledger_waiting.push(key);
                    continue;
                }
                if self.partitions.is_born(&key) {
                    let cur = self.cursors.entry(key.clone()).or_default();
                    if cur.last_read_offset.is_none() && cur.committed_offset.is_none() {
                        // The group's offset can be the old topic's.
                        if self.recreated.contains(topic) {
                            beginning_waiting.push(key);
                        } else {
                            unplaced.push(key);
                        }
                        continue;
                    }
                    self.partitions.settle_born(&key);
                }
                let cur = self.cursors.entry((topic.clone(), p)).or_default();
                let off = match cur.last_read_offset {
                    // Continue from our in-session read head.
                    Some(lr) => Offset::Offset(lr + 1),
                    None => match cur.committed_offset {
                        // Resume from a position we committed this session,
                        // a rewind, or the ledger's resume point (#614).
                        Some(c) => Offset::Offset(c),
                        // Nothing in memory (fresh process / first read for
                        // this partition): resolve the GROUP'S COMMITTED offset
                        // from the broker, falling back to `auto.offset.reset`
                        // when the group has never committed. Only a partition
                        // the ledger did not seed gets here: a fresh
                        // deployment, a partition with no committed batch, or,
                        // not under `latest`, one whose group offset is gone
                        // (#614, `seed_committed_from_ledger`). Under `latest`
                        // that end of the log is found and kept instead, or
                        // each restart would begin at another one
                        // (`start_unplaced`).
                        //
                        // This must not be Offset::Beginning: subscribe() used
                        // to resume from the committed offset implicitly, and
                        // assign() does not. Starting at Beginning would make
                        // every engine restart re-read the topic from the start
                        // and re-archive already-committed records.
                        None if latest && !self.has_commit.contains(&key) => {
                            unplaced.push(key);
                            continue;
                        }
                        None => Offset::Stored,
                    },
                };
                desired.push((topic.clone(), p, off));
                assignment_set.push((topic.clone(), p));
            }
        }
        let mut starts = self.start_from_beginning(&beginning_waiting);
        starts.extend(self.start_by_ledger(&ledger_waiting));
        // What was asked before this can have taken long as well.
        starts.extend(self.start_unplaced(&unplaced, started));
        self.commit_starts();
        for ((topic, p), off) in starts {
            assignment_set.push((topic.clone(), p));
            desired.push((topic, p, off));
        }
        self.partitions
            .initial_pass_done(sources.iter().map(|s| s.source_name.as_str()));
        self.leave_out_unreadable(&mut desired);
        assignment_set.retain(|key| !self.unreadable.leaves_out(key));
        assignment_set.sort();
        // Time spent resolving metadata is FAILED time when any topic errored:
        // a broker that times out metadata fetches is exactly the wait
        // `read_cycle_profile` exists to expose, and classifying it as
        // productive/empty would hide it.
        let meta_ms = started.elapsed().as_millis() as u64;
        let meta_failed_ms = if source_errors.iter().any(Option::is_some) {
            meta_ms
        } else {
            0
        };

        // A whole re-assign assigns every partition still at `Offset::Stored`
        // again; under `latest`, one assigned there before that has not
        // delivered would resolve at the beginning of the log (#675
        // follow-up). Pin those first. A partition whose start cannot be
        // established is left out of the assignment, never assigned at
        // `Offset::Stored`, and asked again shortly; every other partition is
        // assigned and read. Once it is left out, the set without it matches
        // the assignment, so later passes keep their fetchers warm.
        if self.assigned != assignment_set {
            let unpinned = self.pin_latest_starts(&assignment_set);
            let now = Instant::now();
            for key in &unpinned {
                count_partition_event("start_deferred");
                let subject = format!("pin:{}:{}", key.0, key.1);
                if let Some(suppressed) = self.warnings.allow(&subject, now) {
                    tracing::warn!(
                        topic = %key.0,
                        partition = key.1,
                        suppressed,
                        retry_secs = STALL_CHECK_INTERVAL.as_secs(),
                        "kafka partition still waiting at the end of the log is left out of \
                         the assignment: where it started could not be established (the group \
                         coordinator or the partition's leader did not answer for it), and \
                         assigning it without that would read its log from the start. Asked again \
                         after retry_secs; nothing is skipped, and every other partition is \
                         read. Check the partition's leader and the group coordinator if this \
                         repeats (#675)"
                    );
                }
            }
            if !unpinned.is_empty() {
                desired.retain(|(topic, p, _)| !unpinned.contains(&(topic.clone(), *p)));
                assignment_set.retain(|key| !unpinned.contains(key));
            }
            for (topic, p, off) in &mut desired {
                if matches!(off, Offset::Stored) {
                    let key = (topic.clone(), *p);
                    let cursor = self.cursors.get(&key);
                    *off = match cursor.and_then(|c| c.committed_offset) {
                        Some(pin) => Offset::Offset(pin),
                        None => self.where_the_group_stood(&key),
                    };
                }
            }
        }
        self.note_not_started(sources, &partitions_by_source, &assignment_set);
        // Nothing to assign (no sources, every topic is partitionless, or
        // every partition waits for its start):
        // return without polling. The serial path never waited in this case,
        // and blocking `max_wait` on an empty assignment would turn an idle
        // adapter into a fixed per-cycle stall.
        if assignment_set.is_empty() {
            // Those left out because they cannot be read are looked at here
            // too: their logs are cut like any other.
            if self.unreadable.left_out().next().is_some() {
                // One that was read until now is still in here, and the look
                // would ask for it twice: that is no answer.
                self.assigned.retain(|key| !self.unreadable.leaves_out(key));
                self.report_retention_gaps();
            }
            // Nothing waits that is not read any more.
            self.waiting.retain(|_| false);
            self.say_what_waits(Instant::now());
            // So is what a read stepped over before that. It can wait for an
            // answer, and no other pass would ask while nothing is assigned.
            self.settle_steps();
            self.stand_in.client = None;
            let elapsed = started.elapsed().as_millis() as u64;
            return Ok(AdapterReadReport {
                outcomes: source_errors
                    .into_iter()
                    .enumerate()
                    .map(|(source_index, err)| SourceReadOutcome {
                        source_index,
                        result: match err {
                            Some(e) => Err(e),
                            None => Ok(Vec::new()),
                        },
                    })
                    .collect(),
                productive_ms: 0,
                empty_ms: elapsed.saturating_sub(meta_failed_ms),
                failed_ms: meta_failed_ms,
                // Mostly the retention check has not run on this path: nothing
                // is assigned, so there is no cursor a watermark could have
                // passed. But this IS a successful report, and loss a
                // PREVIOUS pass observed and failed to deliver must not wait
                // for a pass that polls: if the indebted topic was deleted,
                // no such pass ever comes, and the debt would outlive its
                // subject unpaid. Any pass that completes pays it.
                retention_lost: self.take_pending_losses(),
            });
        }
        // Topics that contributed at least one partition to the assignment —
        // the only topics that can ever fill up, so the count the poll loop's
        // all-full early exit must compare against. Counted after the starts
        // are decided: a topic whose every partition waits for its start
        // cannot fill up (review of #675).
        let topics_assigned: HashSet<&str> = assignment_set
            .iter()
            .map(|(topic, _)| topic.as_str())
            .collect();
        let assigned_topics = sources
            .iter()
            .filter(|s| topics_assigned.contains(s.source_name.as_str()))
            .count();
        let consumer = self.consumer.as_ref().expect("consumer built above");

        // STICKY ASSIGNMENT. assign() tears down librdkafka's fetchers; with a
        // short poll window the restart eats the pass (measured: ~300 records
        // per 250ms pass against a 3M-record backlog when re-assigning every
        // pass). While the (topic, partition) set is unchanged, the consumer
        // stays assigned and fetchers stay warm:
        //   - partitions paused by a previous pass's budget stop are resumed;
        //   - a partition is seek()ed ONLY where the desired offset diverges
        //     from what librdkafka would deliver next (i.e. after rejected
        //     messages or an explicit replay rewind).
        if self.assigned != assignment_set {
            let mut tpl = TopicPartitionList::new();
            for (topic, p, off) in &desired {
                tpl.add_partition_offset(topic, *p, *off)
                    .map_err(|e| VtopError::Source(format!("assign tpl {topic}-{p}: {e}")))?;
            }
            // Clear any pause state a retained partition carries BEFORE the
            // re-assign, not after it. librdkafka versions each partition's
            // operations, and the assign's fetch start takes a newer version
            // than a resume sent once `assign` has returned; when the start
            // is handled first, the resume is discarded as outdated and the
            // partition stays paused under the new assignment, reading as an
            // empty topic until the stall check rebuilds the consumer. Seen
            // live: a partition this process had paused (a budget stop, or a
            // test pausing it behind the adapter) delivered nothing after
            // the renewal. `resume` waits until each partition has handled
            // it, so the pause is gone before the assign stops and restarts
            // the fetcher. Every partition of the old and the new assignment
            // is resumed; one the consumer does not know is skipped by
            // librdkafka. A failure is logged, not discarded (#623), and does
            // not fail the pass: one left paused stops delivering, which the
            // stall check re-assigns once records wait for it.
            let mut resume = TopicPartitionList::new();
            for (topic, p) in self.assigned.iter().chain(assignment_set.iter()) {
                if resume.find_partition(topic, *p).is_none() {
                    resume.add_partition(topic, *p);
                }
            }
            if let Err(e) = consumer.resume(&resume) {
                tracing::warn!(
                    error = %e,
                    partitions = resume.count(),
                    "kafka resume before assign failed: a partition left paused is re-assigned \
                     by the stall check once records wait for it (#623)"
                );
            }
            self.assignments += 1;
            consumer.assign(&tpl).map_err(|e| {
                VtopError::Source(format!("assign ({} topics): {e}", sources.len()))
            })?;
            self.liveness.on_assign(&assignment_set);
            // Every partition is started again as it is.
            listen_for.clear();
            // Under `latest`, where each partition assigned at
            // `Offset::Stored` started: any later assign must pin it there.
            if resets_to_latest(&self.cfg.auto_offset_reset) {
                for (topic, p, off) in &desired {
                    let key = (topic.clone(), *p);
                    if matches!(off, Offset::Stored) && !self.has_commit.contains(&key) {
                        self.stored_since
                            .entry(key)
                            .or_insert(self.liveness.assigned_at_ms);
                    }
                }
            }
            self.assigned = assignment_set;
            self.delivered.clear();
            // Where the client begins these is asked before the first poll:
            // after it, a gap below the first record is not seen any more.
            let stored = desired.iter().any(|(topic, p, off)| {
                matches!(off, Offset::Stored) && !self.stored_at.contains_key(&(topic.clone(), *p))
            });
            if stored {
                self.last_retention_check = None;
            }
            // Seed delivered with the offsets just assigned, so idle
            // partitions (which deliver nothing) are not seek-reset on every
            // subsequent pass — that would re-create the fetcher-restart cost
            // for exactly the partitions that never have data.
            for (topic, p, off) in &desired {
                if let Offset::Offset(want) = off {
                    self.delivered.insert((topic.clone(), *p), *want);
                }
            }
            self.paused.clear();
        } else {
            if !self.paused.is_empty() {
                let mut rtpl = TopicPartitionList::new();
                for (topic, p) in &self.paused {
                    rtpl.add_partition(topic, *p);
                }
                consumer
                    .resume(&rtpl)
                    .map_err(|e| VtopError::Source(format!("resume paused: {e}")))?;
                self.paused.clear();
            }
            let sought = seek_diverged(&desired, &mut self.delivered, |topic, p, off| {
                consumer.seek(topic, p, off, Duration::from_secs(5))
            });
            if let Err(e) = sought {
                // A seek that keeps failing (the partition has no leader, or
                // is not the consumer's any more) failed every pass at the
                // same place, and no topic was read. Assigning every
                // partition at its position does what the seek was to do.
                self.assigned.clear();
                return Err(e);
            }
        }

        // AFTER THE ASSIGNMENT IS SETTLED AND BEFORE ANY POLL (#361). Placed
        // at the top of the pass it ran against an empty `self.assigned` on a
        // restart — examining no partitions at all — and then the first poll
        // advanced `delivered` past the gap, masking the group commit for the
        // life of the process. That is the third time this hook has been in
        // the wrong place, and each time for the same reason: the restart is
        // the case the check exists for, and the restart is the case where the
        // state it reads has not been built yet.
        self.report_retention_gaps();
        // Before the pass bounds its partitions: a cut the log no longer
        // holds is not bounded this pass (#626).
        self.refuse_expired_cuts();
        // The check takes `&mut self` (it advances its own clock), which ends
        // the borrow the assignment block held — so the poll loop takes its
        // own.
        let consumer = self.consumer.as_ref().expect("consumer built above");

        // Budgets are PER TOPIC (the trait contract's per-source budgets),
        // enforced inside the accumulator. An aggregate budget would let one
        // busy topic monopolise the whole topic-count multiple in a single
        // in-memory unit. Messages for a full topic are skipped and re-read
        // next pass; the loop stops early once every assigned topic is full.
        let mut acc = MultiTopicAcc::new(sources.len(), max_records, max_bytes);
        // A partition rebuilding a window handed back stops at its recorded
        // end (#626). Cuts the cursor has passed are forgotten.
        for (idx, source) in sources.iter().enumerate() {
            for &p in &partitions_by_source[idx] {
                let key = (source.source_name.clone(), p);
                let next = self
                    .cursors
                    .get(&key)
                    .and_then(|c| c.last_read_offset.map(|o| o + 1).or(c.committed_offset));
                if let Some(cuts) = self.cuts.get_mut(&key) {
                    while cuts
                        .first_key_value()
                        .is_some_and(|(end, _)| next.is_some_and(|n| *end < n))
                    {
                        cuts.pop_first();
                    }
                    if let Some((end, _)) = cuts.first_key_value() {
                        acc.until.insert((idx, p), *end);
                    } else {
                        self.cuts.remove(&key);
                    }
                }
            }
        }
        let mut paused = vec![false; sources.len()];
        let room_for_buffers = self.room_for_buffers;
        self.owed.retain(|_, since| since.elapsed() < OWED_FOR);
        let owed: Vec<bool> = sources
            .iter()
            .map(|source| self.owed.contains_key(&source.source_name))
            .collect();
        let mut records_left = false;
        // The partitions that this pass listens for and has not heard of yet.
        let mut unheard: HashSet<(usize, i32)> = listen_for
            .iter()
            .filter_map(|(topic, p)| Some((*topic_index.get(topic.as_str())?, *p)))
            .collect();
        let listens = !unheard.is_empty();
        if listens {
            self.listening_since.get_or_insert_with(Instant::now);
        } else {
            self.listening_since = None;
        }
        let max_wait = if listens {
            let mut others = TopicPartitionList::new();
            for key in self.assigned.iter().filter(|key| !listen_for.contains(key)) {
                others.add_partition(&key.0, key.1);
                self.paused.push(key.clone());
            }
            if let Err(e) = consumer.pause(&others) {
                tracing::debug!(error = %e, "pause of the partitions that are read failed");
            }
            max_wait.max(LISTEN_FOR)
        } else {
            max_wait
        };
        let stood_at = positions(consumer);
        let mut steps: Vec<((usize, i32), i64, i64)> = Vec::new();
        // Partitions with a record that was not taken in. The client is past
        // it, and it is no marker.
        let mut refused: HashSet<(String, i32)> = HashSet::new();
        // Delivery positions touched THIS pass, keyed by index (no per-message
        // allocation); merged into self.delivered after the loop.
        let mut delivered_local: HashMap<(usize, i32), i64> = HashMap::new();
        // The first offset each partition delivered this pass, kept or not.
        let mut first_delivered: HashMap<(usize, i32), i64> = HashMap::new();
        // Any record rejected after librdkafka delivered it requires a fresh
        // assignment next pass. A concrete cursor can be seek()ed, but a
        // previously unread partition still uses Offset::Stored; keeping the
        // sticky assignment there would continue after the rejected record.
        let mut must_reassign = false;
        let mut poll_source_failed = false;
        // The first record of each topic that has something the archive does
        // not keep, by what it is.
        let mut not_kept: BTreeMap<(usize, NotKept), (i32, i64)> = BTreeMap::new();
        let deadline = std::time::Instant::now() + max_wait;
        // Cursors are only advanced AFTER the loop, so failing the whole pass
        // below abandons nothing: every accumulated offset is re-read on the
        // next cycle.
        let polled = if acc.all_full(assigned_topics) {
            Ok(PollPass::default())
        } else {
            poll_pass(
                |wait| consumer.poll(wait),
                deadline,
                |msg| {
                    // A message for a topic we did not assign should be
                    // impossible; dropping it silently would lose data, so
                    // fail loudly (cursors have not advanced — nothing is
                    // abandoned). librdkafka did advance its internal
                    // delivery head; the failed pass below rebuilds the next
                    // assignment from VTOP's unchanged cursors.
                    let Some(&idx) = topic_index.get(msg.topic()) else {
                        return Err(VtopError::Source(format!(
                            "kafka poll returned unassigned topic {}",
                            msg.topic()
                        )));
                    };
                    let payload = msg.payload().unwrap_or_default();
                    let mut kept = false;
                    if payload.len() > max_bytes {
                        // librdkafka owns the fetched message buffer, but do
                        // not clone an oversized record into engine memory or
                        // advance its cursor. Fail only this topic: valid
                        // results already accumulated for other topics remain
                        // returnable from the shared pass.
                        source_errors[idx] = Some(VtopError::Source(format!(
                            "Kafka record {}-{}@{} is {} bytes, exceeding max_bytes={max_bytes}",
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                            payload.len()
                        )));
                        acc.fail_topic(idx);
                        refused.insert((msg.topic().to_owned(), msg.partition()));
                        must_reassign = true;
                        poll_source_failed = true;
                    } else {
                        // Track what librdkafka delivered — kept OR rejected —
                        // so a concrete cursor can detect divergence. A
                        // rejected record also invalidates sticky assignment
                        // for Offset::Stored partitions below.
                        let at = (idx, msg.partition());
                        let expected = delivered_local.insert(at, msg.offset() + 1);
                        if let Some(expected) = expected.filter(|next| *next < msg.offset()) {
                            steps.push((at, expected, msg.offset()));
                        }
                        first_delivered
                            .entry((idx, msg.partition()))
                            .or_insert(msg.offset());
                        kept = acc.push(idx, msg.partition(), msg.offset(), payload.to_vec());
                        if kept {
                            if let Some(ts_ms) = msg.timestamp().to_millis() {
                                acc.note_timestamp(idx, msg.partition(), ts_ms);
                            }
                            let headers = msg.headers().is_some_and(|h| h.count() > 0);
                            for what in NotKept::of(msg.payload(), msg.key().is_some(), headers) {
                                let at = (msg.partition(), msg.offset());
                                not_kept.entry((idx, what)).or_insert(at);
                            }
                        }
                        // A record left over the budget (or past a rebuilt
                        // window's end, #626) is NOT a reason to re-assign:
                        // the next pass seeks just that partition back to its
                        // first unkept record (the sticky assignment below
                        // seeks wherever the cursor and what was delivered
                        // differ). A re-assign restarted every partition's
                        // fetcher, and the pass after it often read nothing
                        // while the fetch restarted.
                        // A partition whose rebuilt window is complete stops
                        // fetching for the rest of the pass (#626): what
                        // follows is the next window, read next pass.
                        if acc.at_until(idx, msg.partition()) {
                            let mut ptpl = TopicPartitionList::new();
                            ptpl.add_partition(&sources[idx].source_name, msg.partition());
                            if consumer.pause(&ptpl).is_ok() {
                                self.paused
                                    .push((sources[idx].source_name.clone(), msg.partition()));
                            }
                        }
                    }
                    // A full topic keeps DELIVERING otherwise: rdkafka would
                    // go on fetching its tail, and every discarded message is
                    // bandwidth spent on data the next pass refetches anyway.
                    // Pausing its partitions stops the fetcher for the rest of
                    // the pass; the next pass resumes them.
                    //
                    // Not the topic that ends the pass, if there is room for
                    // what is then read (`with_room_for_buffers`). There is no
                    // rest of the pass, and the pause is dear: it drops what
                    // the client has fetched, the resume does not wake the
                    // client's thread, which can sleep for a second, and the
                    // client begins at its first partition again. A backlog
                    // was read at one pass a second, one partition after the
                    // other (#1370). What stays in the client's queue is no
                    // progress: only what a pass returns moves a cursor.
                    //
                    // If another pass follows, a topic also ends the pass when
                    // it is full and no other gave anything. Or one quiet topic
                    // would hold up the backlog of a busy one. Once the client
                    // hands out a record of the other topic, that pass goes on
                    // to its end with the full one paused, so the other topic
                    // has it for itself. Nor while another topic is owed its
                    // turn: of two with a backlog one would have nearly all.
                    //
                    // A record that did not fit is read again, so the next
                    // pass seeks. That wakes the client, and without the pause
                    // this case was slower, not faster.
                    let ends = acc.all_full(assigned_topics);
                    let owed_another = || (0..owed.len()).any(|i| i != idx && owed[i]);
                    let alone =
                        || another_pass_follows && acc.is_full_alone(idx) && !owed_another();
                    let goes_on = kept
                        && (ends || alone())
                        && acc.if_each_partition_is_filled(&partitions_by_source)
                            <= room_for_buffers;
                    if acc.is_full(idx) && !paused[idx] && !goes_on {
                        let topic = &sources[idx].source_name;
                        let mut ptpl = TopicPartitionList::new();
                        for &p in &partitions_by_source[idx] {
                            ptpl.add_partition(topic, p);
                        }
                        if let Err(e) = consumer.pause(&ptpl) {
                            // Fetching a discarded tail is waste, not danger —
                            // never fail the pass over pause.
                            tracing::debug!(topic, error = %e, "pause of full topic failed");
                        }
                        paused[idx] = true;
                    }
                    // A pass that listens ends once every partition it
                    // listens for has given something.
                    unheard.remove(&(idx, msg.partition()));
                    let heard = listens && unheard.is_empty();
                    records_left = another_pass_follows && (goes_on || heard);
                    Ok(ends || goes_on || heard)
                },
            )
        };
        for ((idx, what), at) in not_kept {
            self.say_not_kept(&sources[idx].source_name, what, at);
        }
        let of_a_partition = match &polled {
            Ok(pass) => pass.stopped_by.clone(),
            Err(PollPassError::Poll { error, .. }) if is_partition_error(error) => {
                Some(error.clone())
            }
            Err(_) => None,
        };
        if let Some(error) = of_a_partition {
            // The client can stand behind the batch it did not hand over. The
            // next pass begins at our own positions.
            must_reassign = true;
            let now = Instant::now();
            self.unreadable.suspect(&self.assigned, now);
            if let Some(suppressed) = self.warnings.allow("unreadable", now) {
                tracing::warn!(
                    %error,
                    suppressed,
                    "a kafka partition gave an error in place of its next record, and the client \
                     library does not say which. The next pass asks each of them"
                );
            }
        }
        match polled {
            Ok(PollPass {
                transport_errors: 0,
                ..
            }) => {}
            Ok(pass) => {
                // librdkafka queues one error event per failed connect while
                // the broker is unreachable, and they are still queued when it
                // comes back. Ending the pass at the first of them made
                // recovery take one cycle per queued event (minutes after a
                // 20 s partition); they are drained here instead.
                tracing::info!(
                    transport_errors = pass.transport_errors,
                    messages = pass.messages,
                    "kafka source passed over transport error events queued during a broker outage and read on"
                );
            }
            Err(failure) => {
                // A prior message in this pass may already have advanced
                // librdkafka beyond VTOP's unchanged cursor. Force the next
                // pass to assign from the cursor instead of retaining that
                // delivery position.
                self.assigned.clear();
                return Err(failure.into_source_error());
            }
        }
        // Records read again are kept only if the topic was still the same one
        // after they were read. Otherwise the cursor stays where it is.
        let read_again: Vec<(usize, i32, (String, i32))> = acc
            .parts
            .keys()
            .map(|&(idx, p)| (idx, p, (sources[idx].source_name.clone(), p)))
            .filter(|(_, _, key)| self.handed_back.contains_key(key))
            .collect();
        if !read_again.is_empty() {
            let mut ask: Vec<String> = read_again.iter().map(|(_, _, k)| k.0.clone()).collect();
            ask.sort();
            ask.dedup();
            let answers = self.describe_topics(&ask);
            self.judge_handed_back(&ask, &answers);
            for (idx, p, key) in read_again {
                let range = &self.handed_back[&key];
                if range.ask_at.is_none() {
                    continue;
                }
                acc.discard(idx, p);
                if range.named == Named::Another {
                    tracing::warn!(
                        topic = %key.0,
                        partition = key.1,
                        topic_id = %range.topic_id,
                        "a failed range of this kafka partition was read again, and the broker \
                         then gave the topic another id: it was deleted and recreated. What was \
                         read is dropped and not archived as that range. The partition is not \
                         read yet: the engine asks for the id again at the next pass"
                    );
                }
            }
        }
        let total_records = acc.total_records;

        // Against where each partition stood before this pass.
        for ((idx, p), from, to) in steps {
            let key = (sources[idx].source_name.clone(), p);
            self.stepped_over.note(&key, from, to);
        }
        // Last, so that it is kept: the step in front of a pass is the one that
        // retention makes.
        for (&(idx, p), &first) in &first_delivered {
            self.note_first(&(sources[idx].source_name.clone(), p), first);
        }
        let begun = first_delivered.iter().filter_map(|(&(idx, p), &first)| {
            let key = (sources[idx].source_name.clone(), p);
            let known = self.delivered.contains_key(&key) || self.stored_at.contains_key(&key);
            (!known).then_some((key, first))
        });
        for (key, first) in begun.collect::<Vec<_>>() {
            tracing::warn!(
                topic = %key.0,
                partition = key.1,
                first_record = first,
                "it is not known whether retention had removed unread records of this kafka \
                 partition: it was begun at the group's offset, and the group coordinator had not \
                 said which that is. If the offset was below first_record, compare it with the \
                 last archived one (`vtopctl audit-coverage`) (#361)"
            );
        }

        let gave = |(topic, p): &(String, i32)| {
            let idx = topic_index.get(topic.as_str());
            idx.is_some_and(|&idx| delivered_local.contains_key(&(idx, *p)))
        };
        self.open_transactions
            .passed(&self.assigned, gave, Instant::now());
        if must_reassign {
            self.assigned.clear();
        }

        // Persist the pass's delivery positions and pause state for the next
        // pass's sticky-assignment decisions.
        // A partition with no position of its own whose every record this
        // pass was rejected (its topic filled its budget first) or discarded
        // (an oversized record failed its topic) is pinned at the first one:
        // the forced re-assign would otherwise put it back at
        // `Offset::Stored`, which without an offset of the group is the start
        // of the log (review of #675). Exact, with no broker call.
        let unkept: Vec<((String, i32), i64)> = first_delivered
            .iter()
            .filter(|(key, _)| !acc.parts.contains_key(*key))
            .map(|(&(idx, p), &first)| ((sources[idx].source_name.clone(), p), first))
            .collect();
        self.pin_unkept_deliveries(unkept);
        let progressed: std::collections::HashSet<(usize, i32)> =
            delivered_local.keys().copied().collect();
        for &(idx, p) in &progressed {
            self.stored_since
                .remove(&(sources[idx].source_name.clone(), p));
        }
        for ((idx, p), next) in delivered_local {
            let key = (sources[idx].source_name.clone(), p);
            self.seen.insert(key.clone());
            self.delivered.insert(key, next);
        }
        // Without a record behind it, a step shows only in where the client
        // stands. Only a position that moved in this pass counts: after a seek
        // back the client can still name the one before.
        let stands_at = self.consumer.as_ref().map(positions).unwrap_or_default();
        for (key, at) in stands_at {
            let moved = stood_at.get(&key).is_none_or(|before| at > *before);
            let (Some(record), Some(next)) =
                (self.position_of_record(&key), self.next_to_read(&key))
            else {
                continue;
            };
            if moved && at > next && !refused.contains(&key) {
                // The marker itself, at the last offset, was there.
                self.note_begun_over(&key, next);
                self.stepped_over.note(&key, next, at - 1);
                self.past_markers.insert(key, (record, at));
            }
        }
        self.settle_steps();
        self.records_left = records_left;
        for (idx, _) in &progressed {
            self.owed.remove(&sources[*idx].source_name);
        }
        for (idx, was_paused) in paused.iter().enumerate() {
            if *was_paused {
                let topic = sources[idx].source_name.clone();
                self.owed.insert(topic, Instant::now());
                for &p in &partitions_by_source[idx] {
                    self.paused.push((sources[idx].source_name.clone(), p));
                }
            }
        }
        // Per-partition liveness (#623). This replaces a retry that
        // re-assigned every partition after ANY pass that read nothing while a
        // partition assigned at Offset::Stored had not delivered yet. That
        // retry never fired while other partitions had traffic, and it could
        // stop the whole consumer: the re-assign restarts every fetcher, the
        // restart does not finish within a 250ms window, so the next pass also
        // read nothing and re-assigned again, until a restart.
        if !self.assigned.is_empty() {
            self.liveness.record_pass(
                &self.assigned,
                |(topic, p)| {
                    topic_index
                        .get(topic.as_str())
                        .is_some_and(|&idx| progressed.contains(&(idx, *p)))
                },
                Instant::now(),
            );
            self.check_stalled_partitions(&listen_for);
        }
        self.look_for_open_transactions();
        self.stand_in.client = None;

        // Demux into one ReadResult per (topic, partition), routed to the
        // outcome of the source that owns the topic. The ENGINE isolates
        // batches per topic and partition (`buffer_key`), so mixed reads are
        // safe as long as records are handed back grouped.
        let mut per_source: Vec<Vec<ReadResult>> = vec![Vec::new(); sources.len()];
        // What became of each cut this pass (#626).
        for &(idx, p, until) in &acc.unreachable {
            let key = (sources[idx].source_name.clone(), p);
            if let Some(start) = self.cuts.get_mut(&key).and_then(|c| c.remove(&until)) {
                self.refused_cuts.push(crate::file_source::RefusedCut {
                    path: key.0.clone(),
                    partition: Some(p),
                    start: u64::try_from(start).unwrap_or_default(),
                    end: u64::try_from(until + 1).unwrap_or_default(),
                    reason: LOG_MOVED_PAST,
                    gone: true,
                });
            }
        }
        for (&(idx, p), part) in &acc.parts {
            if acc.until.get(&(idx, p)) == Some(&part.end_offset) {
                let key = (sources[idx].source_name.clone(), p);
                if let Some(cuts) = self.cuts.get_mut(&key) {
                    cuts.remove(&part.end_offset);
                    if cuts.is_empty() {
                        self.cuts.remove(&key);
                    }
                }
            }
        }
        for (idx, p, part) in acc.into_sorted() {
            let topic = &sources[idx].source_name;
            let topic_id = self.topic_id_of(topic);
            let key = (topic.clone(), p);
            let through = self.handed_back.get(&key).map(|range| range.through);
            if through.is_some_and(|through| part.end_offset >= through) {
                self.handed_back.remove(&key);
            }
            let cur = self.cursors.entry(key).or_default();
            if !part.records.is_empty() {
                cur.last_read_offset = Some(part.end_offset);
            }
            let mk = |s: i64, e: i64| ProgressMarker::Kafka {
                topic: topic.clone(),
                partition: p,
                start_offset: s,
                end_offset: e,
                consumer_group: group.clone(),
                topic_id: topic_id.clone(),
            };
            per_source[idx].push(ReadResult {
                progress_start: mk(part.start_offset, part.start_offset),
                progress_end: mk(part.start_offset, part.end_offset.max(part.start_offset)),
                records: part.records,
                first_timestamp: part
                    .min_ts_ms
                    .and_then(vtop_core::event_time::format_millis),
                last_timestamp: part
                    .max_ts_ms
                    .and_then(vtop_core::event_time::format_millis),
                // Kafka messages are newline-framed into the object
                // (offset-based, not byte-exact), so records are re-framed on
                // serialization.
                verbatim: false,
            });
        }

        // One shared wait covered every topic, so the pass's wall-clock beyond
        // the (possibly failed) metadata phase is one bucket: productive if
        // ANY topic yielded, otherwise empty. Splitting it per topic would
        // double-count the shared wait and break the engine's reconciliation
        // of buckets against the phase total.
        let elapsed = started.elapsed().as_millis() as u64;
        let shared = elapsed.saturating_sub(meta_failed_ms);
        let (productive_ms, empty_ms, poll_failed_ms) = if total_records > 0 {
            (shared, 0, 0)
        } else if poll_source_failed {
            (0, 0, shared)
        } else {
            (0, shared, 0)
        };
        // Pay the retention debt HERE and only here: the error returns above
        // drop the report on the floor, and with it any count it carried —
        // the accumulator holds those until a pass gets this far.
        let retention_lost = self.take_pending_losses();
        Ok(AdapterReadReport {
            outcomes: per_source
                .into_iter()
                .zip(source_errors)
                .enumerate()
                .map(|(source_index, (reads, err))| SourceReadOutcome {
                    source_index,
                    result: match err {
                        Some(e) => Err(e),
                        None => Ok(reads),
                    },
                })
                .collect(),
            productive_ms,
            empty_ms,
            failed_ms: meta_failed_ms.saturating_add(poll_failed_ms),
            retention_lost,
        })
    }

    fn another_pass_follows(&mut self) {
        self.another_pass_follows = true;
    }

    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        let ProgressMarker::Kafka {
            topic,
            partition,
            end_offset,
            ..
        } = marker
        else {
            return Err(VtopError::Source(
                "kafka adapter given non-kafka marker".into(),
            ));
        };
        // A range read under another consumer group (the engine's group was
        // renamed since): it is archived and verified, but its offset is that
        // group's. Committing it here would move THIS group's offset to
        // wherever the old group had read, past records this group has not
        // archived; reporting success would mark the row SOURCE_COMMITTED and
        // lose the fact that the old group's offset was never committed - a
        // rollback to that group would then re-read the range. It is an
        // error: the row stays VERIFIED until an engine consuming as that
        // group recovers it (review of #563).
        if let Some(group) = self.foreign_group(marker) {
            return Err(VtopError::Source(format!(
                "range of {topic}[{partition}] was read under consumer group {group}; this engine \
                 consumes as {} and cannot commit {group}'s offset, so the batch stays VERIFIED",
                self.cfg.consumer_group
            )));
        }

        // A range of a topic that was deleted and recreated since: it is
        // archived and verified, and its offsets mean nothing in the log that
        // exists. Committed here, they would move this group past records of
        // the new topic it has not read. Nothing of the old topic is left to
        // commit, so the row is done.
        self.learn_incarnations(std::slice::from_ref(marker));
        if self.incarnation(marker) != Incarnation::Current {
            tracing::info!(
                topic,
                partition,
                end_offset,
                "no kafka offset committed: the range is archived and verified, and was read \
                 from the topic as it was before it was deleted and recreated"
            );
            return Ok(());
        }

        // Committed offset is "next to read" = last consumed + 1.
        let commit_at = end_offset + 1;
        let key = (topic.clone(), *partition);

        // A range the known frontier already covers is SUPERSEDED, not
        // committed again. One engine reaches this on its own: a batch whose
        // Kafka commit failed stays VERIFIED with no rewind, later batches
        // commit past it, and recovery then commits the older row - which
        // moved the group's offset BACKWARDS, so anything that still read it
        // (lag monitoring, a rollback to an older build) saw the archived
        // range as unread. The frontier is the ledger's or this process's own
        // commits (`known_committed`), never a rewind's landing. Success is
        // reported so the row is marked SOURCE_COMMITTED: it is VERIFIED, and
        // everything up to the frontier is committed already. Where the
        // group's offset is known to be behind the frontier, it is moved up to
        // the frontier instead (review of #614: lag monitoring).
        if let Some(&frontier) = self.known_committed.get(&key) {
            if commit_at <= frontier {
                tracing::info!(
                    topic,
                    partition,
                    commit_at,
                    frontier,
                    "kafka commit skipped: the range is superseded by a later committed one, and \
                     committing it would move the group's offset backwards"
                );
                if self.group_at.get(&key).is_some_and(|&at| at < frontier) {
                    self.advance_group_offset(&key, frontier);
                }
                return Ok(());
            }
        }

        let consumer = self.consumer()?;
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(topic, *partition, Offset::Offset(commit_at))
            .map_err(|e| VtopError::Source(format!("tpl: {e}")))?;
        consumer
            .commit(&tpl, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| VtopError::Source(format!("kafka commit: {e}")))?;

        // What THIS process committed: the partition's frontier from now on is
        // known here, and a stale commit by another engine must not be asked
        // for (#614). Never lowered: a rewind can leave the cursor above a
        // range that is committed afterwards, and where this process resumes
        // must not go back below what it has archived.
        self.starts.remove(&key);
        self.group_at.insert(key.clone(), commit_at);
        let known = self.known_committed.entry(key.clone()).or_insert(commit_at);
        *known = (*known).max(commit_at);
        let cur = self.cursors.entry(key).or_default();
        cur.committed_offset = Some(cur.committed_offset.map_or(commit_at, |c| c.max(commit_at)));
        tracing::info!(
            topic,
            partition,
            commit_at,
            "kafka offset committed (post-verify)"
        );
        Ok(())
    }

    /// Record each range's last offset as the end its partition's re-read
    /// stops at (#626). A range read under another consumer group is not
    /// this engine's to rebuild.
    fn bound_replays(&mut self, ranges: &[crate::base::ReplayRange]) -> Vec<bool> {
        ranges
            .iter()
            .map(|range| {
                let (
                    ProgressMarker::Kafka {
                        topic,
                        partition,
                        start_offset,
                        ..
                    },
                    ProgressMarker::Kafka { end_offset, .. },
                ) = (&range.start, &range.end)
                else {
                    return false;
                };
                if self.foreign_group(&range.start).is_some()
                    || end_offset < start_offset
                    || self.incarnation(&range.start) != Incarnation::Current
                {
                    return false;
                }
                self.guard_replay_through(&range.end);
                let cuts = self.cuts.entry((topic.clone(), *partition)).or_default();
                cuts.insert(*end_offset, *start_offset);
                if cuts.len() > 1024 {
                    cuts.pop_first();
                }
                true
            })
            .collect()
    }

    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.replay_from_markers(std::slice::from_ref(marker))
            .await
            .pop()
            .unwrap_or_else(|| Err(VtopError::Source("kafka rewind produced no result".into())))
    }

    /// Each rewind is clamped to the committed frontier (see `clamp_rewind`):
    /// the ledger's, for a partition it has a committed row for (#614; see
    /// `rewind_frontier`), and otherwise the group's committed offset as it
    /// was at the partition's first rewind. The
    /// broker is asked in ONE round trip for the whole batch, however many
    /// partitions it names: asking per partition would cost a bounded wait each
    /// when the broker is slow or down, stalling startup in proportion to the
    /// number of partitions being replayed.
    async fn replay_from_markers(
        &mut self,
        markers: &[ProgressMarker],
    ) -> Vec<Result<(), VtopError>> {
        self.learn_incarnations(markers);
        // The ledger can have nothing committed of the topic. If the brokers do
        // not list it, no read fails and nothing else says that the range waits.
        let handed_back: Vec<&String> = markers
            .iter()
            .filter(|m| self.foreign_group(m).is_none())
            .filter_map(|m| match m {
                ProgressMarker::Kafka { topic, .. } => Some(topic),
                _ => None,
            })
            .filter(|topic| self.topic_allowed(topic))
            .collect();
        self.topics.in_the_ledger(handed_back.into_iter());
        // A recreated topic's group offset can be the old log's (see
        // `topic_recreated`), and a rewind clamped to it would skip.
        let mut partitions: Vec<(String, i32)> = markers
            .iter()
            .filter(|m| self.foreign_group(m).is_none())
            .filter_map(|m| match m {
                ProgressMarker::Kafka {
                    topic, partition, ..
                } => Some((topic.clone(), *partition)),
                _ => None,
            })
            .filter(|key| {
                !self.known_committed.contains_key(key)
                    && !self.group_at_first_rewind.contains_key(key)
            })
            .filter(|key| !self.recreated.contains(&key.0))
            .collect();
        partitions.sort();
        partitions.dedup();
        // A partition this process has given a position of its own (a pinned
        // start, say) is not asked about either.
        let (placed, unplaced): (Vec<_>, Vec<_>) = partitions.into_iter().partition(|key| {
            self.cursors
                .get(key)
                .is_some_and(|cur| cur.committed_offset.is_some())
        });
        // Where an engine started a partition shows nothing as archived.
        let batch_end =
            |held: &Option<GroupOffset>| held.as_ref().filter(|h| !h.is_start).map(|h| h.at);
        let broker = self.group_offsets(&unplaced).unwrap_or_default();
        for key in unplaced {
            let answer = broker.get(&key).map(batch_end);
            if answer.is_none() {
                tracing::warn!(
                    topic = %key.0,
                    partition = key.1,
                    group = %self.cfg.consumer_group,
                    "could not read the consumer group's committed offset for the first rewind of \
                     this partition, and this process has no resume point for it from the ledger or \
                     from a commit of its own: ranges handed back are read again from their start, \
                     which can archive records twice and skips none"
                );
            }
            self.group_at_first_rewind.insert(key, answer.flatten());
        }
        for key in placed {
            self.group_at_first_rewind.insert(key, None);
        }
        // Each marker sets its partition's resume position, so with two
        // markers of one partition in a call the one applied last used to
        // win: a higher start handed back after a lower one moved the cursor
        // above the lower range, which was then never read again. Every
        // marker of a partition lands at the LOWEST start the call names for
        // it, whatever the order.
        let mut lowest: HashMap<(String, i32), i64> = HashMap::new();
        for marker in markers {
            if self.foreign_group(marker).is_some()
                || self.incarnation(marker) == Incarnation::Other
            {
                continue;
            }
            if let ProgressMarker::Kafka {
                topic,
                partition,
                start_offset,
                ..
            } = marker
            {
                lowest
                    .entry((topic.clone(), *partition))
                    .and_modify(|low| *low = (*low).min(*start_offset))
                    .or_insert(*start_offset);
            }
        }
        markers
            .iter()
            .map(|marker| {
                let ProgressMarker::Kafka {
                    topic,
                    partition,
                    start_offset,
                    topic_id,
                    ..
                } = marker
                else {
                    return Err(VtopError::Source(
                        "kafka adapter given non-kafka marker".into(),
                    ));
                };
                // The cursor is keyed by (topic, partition) - it is THIS
                // group's position. A marker from another group (left in the
                // ledger by the engine before its group was renamed) must not
                // move it: recovery rewinds its units in an order that knows
                // nothing of groups, and an old group's rewind landing last
                // would overwrite the active group's lower one and skip
                // records (review of #563). The old group's range is not
                // re-read under this group; this group reads from its own
                // committed offset.
                if let Some(group) = self.foreign_group(marker) {
                    tracing::warn!(
                        topic,
                        partition,
                        marker_group = group,
                        group = %self.cfg.consumer_group,
                        "not rewinding for a range read under another consumer group"
                    );
                    return Ok(());
                }
                let incarnation = self.incarnation(marker);
                if incarnation == Incarnation::Other {
                    return Err(VtopError::Source(format!(
                        "the range {topic}[{partition}] from offset {start_offset} is gone: the \
                         topic was deleted and recreated since it was read. If it was read \
                         shortly after that, it is of the new topic, which is read from its \
                         beginning"
                    )));
                }
                // Reads assign() from the cursor, so rewinding means resetting
                // the cursor: clear the in-memory read head and pin the resume
                // position. The next read assigns the partition at that offset.
                //
                // Never below the committed frontier: see `clamp_rewind`, and
                // `rewind_frontier` for why it is the ledger's and not the
                // broker's wherever the ledger knows the partition (#614).
                let key = (topic.clone(), *partition);
                let start_offset = &lowest.get(&key).copied().unwrap_or(*start_offset);
                let known = self.known_committed.get(&key).copied();
                // The range can be of the new log or of the old one, so it
                // only ever moves the read position back: moved forward for a
                // range of the old log, it would pass over records of the new
                // one. What is read from the position on holds the range too,
                // so a later rewind does not go over it either.
                if incarnation == Incarnation::Unknown
                    && self
                        .position(&key)
                        .is_none_or(|at| clamp_rewind(*start_offset, known) >= at)
                {
                    if let Some(cur) = self.cursors.get_mut(&key) {
                        cur.rewound = true;
                    }
                    return Ok(());
                }
                let first = self.group_at_first_rewind.get(&key).copied().flatten();
                let cur = self.cursors.entry(key.clone()).or_default();
                if let Some(id) = topic_id {
                    let through = cur.last_read_offset.unwrap_or(-1).max(*start_offset);
                    let waiting = self.handed_back.get(&key).map(|range| range.through);
                    // What the broker said of the topic holds for this range
                    // too, whichever partition it was said for.
                    let of_topic = |((of, _), range): &(&(String, i32), &HandedBack)| {
                        of == topic && range.topic_id == *id
                    };
                    let other = self.handed_back.iter().find(of_topic);
                    let range = HandedBack {
                        topic_id: id.clone(),
                        through: waiting.unwrap_or(-1).max(through),
                        ask_at: Some(Instant::now()),
                        named: other.map_or(Named::Own, |(_, range)| range.named),
                    };
                    self.handed_back.insert(key, range);
                }
                // Never forward over a range handed back before and not read
                // since: it would not be read again.
                let waiting = cur
                    .committed_offset
                    .filter(|_| cur.rewound && cur.last_read_offset.is_none());
                let from = waiting.map_or(*start_offset, |at| at.min(*start_offset));
                let resume_at = clamp_rewind(from, rewind_frontier(known, first));
                cur.last_read_offset = None;
                cur.committed_offset = Some(resume_at);
                cur.rewound = true;
                if resume_at > *start_offset {
                    // Neither says that the range is archived: a partition
                    // committed through an offset can have a hole below it.
                    if known.is_some() {
                        tracing::info!(
                            topic,
                            partition,
                            requested = start_offset,
                            committed = resume_at,
                            "kafka rewind clamped to the committed frontier: the range starts \
                             below the offset the ledger, or this process, has committed the \
                             partition through, and is not read again below it"
                        );
                    } else {
                        tracing::warn!(
                            topic,
                            partition,
                            requested = start_offset,
                            group_committed = resume_at,
                            "kafka rewind stops at the offset the consumer group had committed \
                             when this process first rewound the partition; this process has no \
                             resume point for it from the ledger or from a commit of its own, so \
                             nothing here shows that the records below that offset are archived. \
                             Once the partition has committed a batch, run `vtopctl \
                             audit-coverage`: it names the range if it was never archived"
                        );
                    }
                }
                tracing::warn!(topic, partition, resume_at, "kafka rewound for replay");
                Ok(())
            })
            .collect()
    }

    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::Kafka {
            topic, partition, ..
        } = marker
        else {
            return None;
        };
        // This group's cursor says nothing about where another group's
        // range would be read from.
        if self.foreign_group(marker).is_some() || self.incarnation(marker) == Incarnation::Other {
            return None;
        }
        self.position(&(topic.clone(), *partition)).map(i128::from)
    }

    /// The known frontier (`known_committed`): the ledger's highest committed
    /// end for this partition and group among the rows of the topic's current
    /// id (`seed_committed_from_ledger`), or what this process committed
    /// since. Never a rewind's landing, and never the broker's group offset,
    /// which an engine whose claim moved on can still write (#614). Another
    /// group's range is not answered: this group's frontier says nothing
    /// about it.
    fn commit_asks_a_server(&self) -> bool {
        true
    }

    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        let ProgressMarker::Kafka {
            topic, partition, ..
        } = marker
        else {
            return None;
        };
        if self.foreign_group(marker).is_some() || self.incarnation(marker) == Incarnation::Other {
            return None;
        }
        self.known_committed
            .get(&(topic.clone(), *partition))
            .map(|&frontier| i128::from(frontier))
    }

    /// A range of a topic that was deleted and recreated since it was read.
    fn source_replaced(&self, marker: &ProgressMarker) -> bool {
        self.foreign_group(marker).is_none() && self.incarnation(marker) == Incarnation::Other
    }

    fn source_type(&self) -> SourceType {
        SourceType::Kafka
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    /// What an archive of lines cannot give back is said once per topic.
    #[test]
    fn what_the_archive_does_not_keep_of_a_record_is_said_once() {
        let of = |value, key, headers| NotKept::of(value, key, headers).collect::<Vec<_>>();
        assert!(of(Some(b"{}"), false, false).is_empty());
        assert!(of(Some(b""), false, false).is_empty());
        assert_eq!(of(None, true, false), [NotKept::Null, NotKept::Key]);
        for value in ["a\n", "a\nb", "\n"] {
            let not_kept = of(Some(value.as_bytes()), false, true);
            assert_eq!(not_kept, [NotKept::Newline, NotKept::Headers], "{value:?}");
        }
        let mut source = KafkaSource::new(cfg(), TelemetryFormat::Jsonl).unwrap();
        assert!(source.say_not_kept("a", NotKept::Key, (0, 1)));
        assert!(!source.say_not_kept("a", NotKept::Key, (0, 2)));
        assert!(source.say_not_kept("a", NotKept::Null, (0, 3)));
        assert!(source.say_not_kept("b", NotKept::Key, (0, 1)));
    }

    fn tp(topic: &str, partition: i32) -> (String, i32) {
        (topic.to_string(), partition)
    }

    /// A 250ms pass, the engine's default poll window.
    const PASS: Duration = Duration::from_millis(250);

    /// How many times the queue was polled.
    type Polls = std::rc::Rc<std::cell::Cell<usize>>;

    /// A consumer queue that hands back `events` in order, then nothing.
    fn queue(
        events: Vec<KafkaResult<i64>>,
    ) -> (impl FnMut(Duration) -> Option<KafkaResult<i64>>, Polls) {
        let polls = Polls::default();
        let counted = polls.clone();
        let mut events = std::collections::VecDeque::from(events);
        let poll = move |_: Duration| {
            counted.set(counted.get() + 1);
            events.pop_front()
        };
        (poll, polls)
    }

    fn transport(code: RDKafkaErrorCode) -> KafkaResult<i64> {
        Err(KafkaError::MessageConsumption(code))
    }

    /// The soak smoke run behind this (Refs #726): a 20 s partition between
    /// the engine and the broker left ~390 `BrokerTransportFailure` events
    /// queued, each ended a pass, and the engine read nothing for four
    /// minutes after the broker was back. The whole backlog is drained in one
    /// pass and the records behind it are read by that same pass.
    #[test]
    fn a_backlog_of_transport_errors_is_drained_in_one_pass_and_the_records_behind_it_read() {
        let mut events: Vec<KafkaResult<i64>> = (0..390)
            .map(|_| transport(RDKafkaErrorCode::BrokerTransportFailure))
            .collect();
        events.push(transport(RDKafkaErrorCode::AllBrokersDown));
        events.push(transport(RDKafkaErrorCode::Resolve));
        events.extend([Ok(100), Ok(101), Ok(102)]);
        let (poll, polls) = queue(events);
        let mut read = Vec::new();
        let pass = poll_pass(poll, Instant::now() + PASS, |offset| {
            read.push(offset);
            Ok(false)
        })
        .expect("a backlog of transport errors does not fail the pass");
        assert_eq!(read, vec![100, 101, 102]);
        assert_eq!(
            pass,
            PollPass {
                messages: 3,
                transport_errors: 392,
                stopped_by: None,
            }
        );
        // Every queued event, and the empty poll that ended the pass.
        assert_eq!(polls.get(), 392 + 3 + 1);
    }

    /// Transport errors with no message behind them mean the broker is still
    /// unreachable: the pass fails, as it did before, after draining them.
    #[test]
    fn transport_errors_with_no_message_still_fail_the_pass() {
        let (poll, polls) = queue(
            (0..5)
                .map(|_| transport(RDKafkaErrorCode::BrokerTransportFailure))
                .collect(),
        );
        let failed = poll_pass(poll, Instant::now() + PASS, |_| Ok(false))
            .expect_err("an outage that has not ended fails the pass");
        assert_eq!(polls.get(), 6);
        assert!(matches!(
            failed,
            PollPassError::Poll {
                error: KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure),
                transport_errors: 5,
            }
        ));
        let text = failed.into_source_error().to_string();
        assert!(text.contains("kafka poll error"), "{text}");
        assert!(text.contains("5 transport error events"), "{text}");
    }

    /// A fatal error, or one that is not about the connection, ends the pass
    /// at once, even after transport errors and messages: nothing past it is
    /// polled.
    #[test]
    fn a_fatal_or_other_error_still_ends_the_pass_at_once() {
        for stop in [
            KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::BrokerTransportFailure),
            KafkaError::MessageConsumption(RDKafkaErrorCode::NotCoordinator),
        ] {
            let (poll, polls) = queue(vec![
                transport(RDKafkaErrorCode::BrokerTransportFailure),
                Ok(7),
                Err(stop),
                Ok(8),
            ]);
            let mut read = Vec::new();
            let failed = poll_pass(poll, Instant::now() + PASS, |offset| {
                read.push(offset);
                Ok(false)
            })
            .expect_err("a non-transport error fails the pass");
            assert_eq!(read, vec![7]);
            assert_eq!(polls.get(), 3, "nothing is polled past the error");
            assert!(matches!(
                failed,
                PollPassError::Poll {
                    transport_errors: 1,
                    ..
                }
            ));
        }
    }

    /// Audit K8: one batch that cannot be read threw away what the pass had read
    /// of every topic. What came before it is kept, and nothing after it is
    /// taken: the client can go on behind the batch.
    #[test]
    fn an_error_of_one_partition_ends_the_pass_and_keeps_what_came_before_it() {
        for code in [
            RDKafkaErrorCode::BadMessage,
            RDKafkaErrorCode::BadCompression,
            RDKafkaErrorCode::NotImplemented,
            RDKafkaErrorCode::AutoOffsetReset,
        ] {
            let error = || Err(KafkaError::MessageConsumption(code));
            let (poll, polls) = queue(vec![Ok(7), error(), Ok(9)]);
            let mut read = Vec::new();
            let pass = poll_pass(poll, Instant::now() + PASS, |offset| {
                read.push(offset);
                Ok(false)
            })
            .expect("what came before is kept");
            assert_eq!((read, polls.get()), (vec![7], 2), "{code:?}");
            assert_eq!(pass.stopped_by, error().err(), "{code:?}");

            let (poll, _) = queue(vec![error(), Ok(9)]);
            poll_pass(poll, Instant::now() + PASS, |_| Ok(false))
                .expect_err("nothing was read, and that is said");
        }
    }

    /// Review of #1021: a fatal or other error that ends a pass after
    /// several transport errors is reported as itself, without the note that
    /// librdkafka reconnects on its own.
    #[test]
    fn a_fatal_or_other_error_after_transport_errors_is_not_called_recoverable() {
        for stop in [
            KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::BrokerTransportFailure),
            KafkaError::MessageConsumption(RDKafkaErrorCode::NotCoordinator),
        ] {
            let (poll, _) = queue(vec![
                transport(RDKafkaErrorCode::BrokerTransportFailure),
                transport(RDKafkaErrorCode::AllBrokersDown),
                Err(stop),
            ]);
            let failed = poll_pass(poll, Instant::now() + PASS, |_| Ok(false))
                .expect_err("a non-transport error fails the pass");
            assert!(matches!(
                failed,
                PollPassError::Poll {
                    transport_errors: 2,
                    ..
                }
            ));
            let text = failed.into_source_error().to_string();
            assert!(text.contains("kafka poll error"), "{text}");
            assert!(!text.contains("reconnects on its own"), "{text}");
            assert!(!text.contains("transport error events"), "{text}");
        }
    }

    /// Draining is bounded by the pass's deadline: past it, one event is
    /// taken and the pass ends, and the rest wait for the next pass.
    #[test]
    fn draining_stops_at_the_deadline() {
        let (poll, polls) = queue(
            (0..1000)
                .map(|_| transport(RDKafkaErrorCode::BrokerTransportFailure))
                .collect(),
        );
        let failed =
            poll_pass(poll, Instant::now(), |_| Ok(false)).expect_err("no message was read");
        assert_eq!(polls.get(), 1);
        assert!(matches!(
            failed,
            PollPassError::Poll {
                transport_errors: 1,
                ..
            }
        ));
    }

    /// A full pass still stops at the message that filled it, and a message
    /// the pass refuses still fails it.
    #[test]
    fn a_full_pass_stops_and_a_refused_message_fails_it() {
        let (poll, polls) = queue(vec![Ok(1), Ok(2), Ok(3)]);
        let pass = poll_pass(poll, Instant::now() + PASS, |offset| Ok(offset == 2))
            .expect("a full pass is not a failure");
        assert_eq!(pass.messages, 2);
        assert_eq!(polls.get(), 2);

        let (poll, _) = queue(vec![Ok(1)]);
        let failed = poll_pass(poll, Instant::now() + PASS, |_| {
            Err(VtopError::Source("unassigned".into()))
        })
        .expect_err("a refused message fails the pass");
        assert!(matches!(failed, PollPassError::Message(_)));
    }

    /// #623, hypothesis 1: one partition stops delivering while the others
    /// carry traffic. The retry this replaced re-assigned only after a pass
    /// that read NOTHING, which never happens while other partitions deliver,
    /// so the partition stayed unread until a restart. Liveness is per
    /// partition: it is due once it has delivered nothing for STALL_PASSES
    /// passes and STALL_AFTER, whatever the other partitions do.
    #[test]
    fn a_partition_that_stops_while_others_deliver_is_found_stalled() {
        let assigned = vec![tp("a", 0), tp("a", 1), tp("b", 0)];
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        let start = Instant::now();
        let dead = tp("a", 1);
        let passes = (STALL_AFTER.as_millis() / PASS.as_millis()) as u32 + 1;
        let mut due_at = None;
        for pass in 1..=passes {
            let now = start + PASS * pass;
            // a-0 and b-0 deliver on every pass, so no pass reads nothing and
            // the retry this replaced would never have fired.
            live.record_pass(&assigned, |key| *key != dead, now);
            let due = live.due(now);
            if !due.is_empty() && due_at.is_none() {
                assert_eq!(due, vec![dead.clone()], "only the silent partition is due");
                due_at = Some(pass);
            }
        }
        let due_at = due_at.expect("the silent partition must become due");
        assert!(due_at > STALL_PASSES, "not before STALL_PASSES passes");
        assert!(
            PASS * (due_at - 1) >= STALL_AFTER,
            "not before STALL_AFTER of idleness, got {due_at} passes"
        );
        // Records wait for it: it is stalled, with the lag the log reports.
        assert_eq!(live.stalled_lag(&dead, Some(100), 140), Some(40));
    }

    /// #792: the window a live test sets in place of STALL_AFTER is the one
    /// the check uses. A partition silent for longer than STALL_AFTER is not
    /// due inside the wider window, and is due once it has passed.
    #[test]
    fn a_wider_stall_window_holds_off_the_check_until_it_has_passed() {
        let assigned = vec![tp("a", 0)];
        let mut live = PartitionLiveness {
            stall_after: Some(STALL_AFTER * 6),
            ..PartitionLiveness::default()
        };
        live.on_assign(&assigned);
        let start = Instant::now();
        let mut due_at = None;
        for pass in 1..=(STALL_AFTER * 7).as_millis() as u32 / PASS.as_millis() as u32 {
            let now = start + PASS * pass;
            live.record_pass(&assigned, |_| false, now);
            if !live.due(now).is_empty() {
                due_at = Some(PASS * (pass - 1));
                break;
            }
        }
        let due_at = due_at.expect("due once the wider window has passed");
        assert!(
            due_at >= STALL_AFTER * 6,
            "due after {due_at:?} of silence, inside the window"
        );
    }

    /// Review of #644: two partitions of ONE topic, one busy enough to fill
    /// the topic's budget on every pass, the other stopped. The topic being
    /// full must not count as progress for the stopped partition: it is due
    /// like any other silent partition (and the lag check then decides).
    #[test]
    fn a_stopped_partition_next_to_one_that_fills_the_topic_is_found_stalled() {
        let assigned = vec![tp("a", 0), tp("a", 1)];
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        let start = Instant::now();
        let stopped = tp("a", 1);
        let passes = (STALL_AFTER.as_millis() / PASS.as_millis()) as u32 + 1;
        let mut due = Vec::new();
        for pass in 1..=passes {
            let now = start + PASS * pass;
            live.record_pass(&assigned, |key| *key != stopped, now);
            due.extend(live.due(now));
        }
        assert_eq!(due, vec![stopped]);
    }

    /// Review of #644: the "already re-assigned at this high watermark"
    /// bookmark is dropped once the partition delivers again, so a later
    /// stall at the same watermark (a backlog left after a partial read) is
    /// still recovered.
    #[test]
    fn a_partition_that_delivers_again_can_be_recovered_at_the_same_watermark() {
        let key = tp("a", 0);
        let assigned = vec![key.clone()];
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        live.note_reassigned(&key, 100);
        live.note_reassigned(&key, 100);
        assert_eq!(live.stalled_lag(&key, Some(40), 100), None);
        live.record_pass(&assigned, |_| true, Instant::now());
        assert_eq!(live.stalled_lag(&key, Some(60), 100), Some(40));
        assert_eq!(live.recovery(&key, 100), Recovery::Reassign);
    }

    /// #623, from a run of the research benchmark: a partition sat at a
    /// static high watermark (the producer had finished) until a restart. A
    /// re-assign that does not bring it back must not be the last word: the
    /// second recovery at the same watermark builds a new consumer, as a
    /// restart does. A new record starts the ladder over.
    #[test]
    fn a_stall_a_reassign_did_not_clear_rebuilds_the_consumer() {
        let key = tp("a", 0);
        let mut live = PartitionLiveness::default();
        assert_eq!(live.recovery(&key, 655_147), Recovery::Reassign);
        live.note_reassigned(&key, 655_147);
        assert_eq!(live.stalled_lag(&key, Some(77_054), 655_147), Some(578_093));
        assert_eq!(live.recovery(&key, 655_147), Recovery::RebuildConsumer);
        live.note_reassigned(&key, 655_147);
        assert_eq!(live.stalled_lag(&key, Some(77_054), 655_147), None);
        assert_eq!(live.recovery(&key, 655_148), Recovery::Reassign);
    }

    /// Review of #644: the end-of-log fallback is the high watermark read
    /// BEFORE the timestamp lookup. Read after it, a record appended in
    /// between (offset 50 here) lands below the pin and is skipped for good,
    /// although it arrived after the assign; read before, the timestamp
    /// lookup sees that record and the pin stays at or below it.
    #[test]
    fn the_end_of_log_fallback_is_read_before_the_timestamp_lookup() {
        let key = tp("t", 0);
        let log_end = std::cell::Cell::new(50_i64);
        let pins = end_of_log_starts(
            std::slice::from_ref(&key),
            |keys| keys.iter().map(|k| (k.clone(), log_end.get())).collect(),
            |keys| {
                // Nothing since the assign yet - then a producer appends 50.
                let answer = keys.iter().map(|k| (k.clone(), None)).collect();
                log_end.set(51);
                Some(answer)
            },
        );
        assert_eq!(
            pins,
            Some(vec![(key, 50)]),
            "offset 50 arrived after the assign and must still be read"
        );
    }

    /// Review of #644: only an outcome that restarted something says so. A
    /// deferred rebuild must not read as a recovery.
    #[test]
    fn a_deferred_rebuild_is_not_logged_as_a_recovery() {
        let deferred = StallOutcome::RebuildDeferred.message();
        assert!(!deferred.contains("restarted") && !deferred.contains("re-assigned"));
        assert!(deferred.contains("deferred"));
        assert_ne!(
            StallOutcome::Reassigned.message(),
            StallOutcome::Rebuilt.message()
        );
    }

    fn latest_source_assigned_to(keys: &[(String, i32)]) -> KafkaSource {
        let mut cfg = cfg();
        cfg.auto_offset_reset = "latest".into();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        src.assigned = keys.to_vec();
        src.stored_since = keys.iter().map(|key| (key.clone(), 0)).collect();
        src
    }

    /// Review of #644: a rebuild drops the consumer, and every partition
    /// still at `Offset::Stored` resolves again on the new one - under
    /// `latest`, not where it started. One that has not delivered must be
    /// pinned where it started first; when that cannot be established (here
    /// no broker answers), the rebuild waits for a later check instead of
    /// discarding the assignment.
    #[test]
    fn a_rebuild_waits_while_a_latest_start_cannot_be_established() {
        let waiting = tp("t", 0);
        let mut src = latest_source_assigned_to(std::slice::from_ref(&waiting));
        let rebuilt = src.rebuild_consumer_after_stall();
        assert!(!rebuilt, "the rebuild must wait");
        assert_eq!(
            src.assigned,
            vec![waiting.clone()],
            "the assignment is kept for a later check"
        );
        assert!(
            src.cursors
                .get(&waiting)
                .and_then(|c| c.committed_offset)
                .is_none(),
            "nothing is pinned from a lookup that failed"
        );
    }

    /// #675, review: when the consumer refuses the incremental re-assign of a
    /// stalled partition, the fallback renews the whole assignment. Another
    /// partition still waiting at the end of the log (`latest`, nothing
    /// delivered) must be pinned where it started first; at `Offset::Stored`
    /// it would resolve elsewhere. When the client took the new end, it skipped
    /// what arrived since: the #675 CI failure (victim 10 of 10, quiet 0 of 3).
    /// A consumer with no assignment refuses the incremental unassign.
    #[test]
    fn a_whole_reassign_after_a_refused_incremental_one_pins_a_latest_partition() {
        let quiet = tp("q", 0);
        let victim = tp("v", 0);
        let mut src = latest_source_assigned_to(&[quiet.clone(), victim.clone()]);
        src.consumer().expect("consumer");
        src.cursors
            .entry(victim.clone())
            .or_default()
            .committed_offset = Some(0);
        src.liveness.note_baseline(&quiet, 0);
        src.reassign_stalled(std::slice::from_ref(&victim));
        assert!(src.assigned.is_empty(), "the whole assignment is renewed");
        assert_eq!(
            src.cursors.get(&quiet).and_then(|c| c.committed_offset),
            Some(0),
            "the waiting partition is pinned where it started"
        );
    }

    /// #675, review: when that start cannot be established either (here no
    /// broker answers), the assignment is kept rather than renewed unpinned;
    /// the next check escalates to a rebuild, which asks again.
    #[test]
    fn a_refused_incremental_reassign_keeps_the_assignment_while_a_start_is_unknown() {
        let quiet = tp("q", 0);
        let victim = tp("v", 0);
        let assigned = vec![quiet.clone(), victim.clone()];
        let mut src = latest_source_assigned_to(&assigned);
        src.consumer().expect("consumer");
        src.cursors
            .entry(victim.clone())
            .or_default()
            .committed_offset = Some(0);
        src.reassign_stalled(std::slice::from_ref(&victim));
        assert_eq!(src.assigned, assigned, "the assignment is kept");
        assert!(
            src.cursors
                .get(&quiet)
                .and_then(|c| c.committed_offset)
                .is_none(),
            "nothing is pinned from a lookup that failed"
        );
    }

    /// Review of #644: a start the stall check already established (an
    /// end-of-log baseline, recorded only after the group answered that
    /// nothing is committed) is used as it is, without asking the broker
    /// again, and the rebuild goes ahead with the partition pinned there.
    #[test]
    fn a_rebuild_pins_a_latest_partition_at_its_established_baseline() {
        let waiting = tp("t", 0);
        let mut src = latest_source_assigned_to(std::slice::from_ref(&waiting));
        src.liveness.note_baseline(&waiting, 42);
        let rebuilt = src.rebuild_consumer_after_stall();
        assert!(rebuilt);
        assert_eq!(
            src.cursors.get(&waiting).and_then(|c| c.committed_offset),
            Some(42)
        );
        assert!(src.assigned.is_empty() && src.consumer.is_none());
    }

    /// Review of #644: a partition assigned at `Offset::Stored` with nothing
    /// committed and `auto.offset.reset=latest` starts at the end of the log,
    /// so there is no offset to measure lag from until the start lookup (by
    /// record time, see `end_start_lookup_time`) establishes one. Records past
    /// that start are records a dead fetcher did not deliver.
    #[test]
    fn a_partition_started_at_the_end_of_the_log_is_measured_from_a_baseline() {
        let key = tp("a", 0);
        let assigned = vec![key.clone()];
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);

        let first = live.next_or_baseline(&key, None);
        assert_eq!(first, None, "no start until the lookup establishes one");
        assert_eq!(live.stalled_lag(&key, first, 50), None);
        live.note_baseline(&key, 50);
        let quiet = live.next_or_baseline(&key, None);
        assert_eq!(live.stalled_lag(&key, quiet, 50), None, "nothing new: idle");
        let later = live.next_or_baseline(&key, None);
        assert_eq!(live.stalled_lag(&key, later, 57), Some(7));
        // A known offset always wins over the baseline.
        assert_eq!(live.next_or_baseline(&key, Some(40)), Some(40));

        // An established start is not overwritten by a later lookup.
        let other = tp("a", 1);
        live.note_baseline(&other, 3);
        live.note_baseline(&other, 9);
        assert_eq!(live.next_or_baseline(&other, None), Some(3));
        assert_eq!(live.stalled_lag(&other, Some(3), 57), Some(54));

        // Delivery and a fresh assign both drop the baseline.
        live.record_pass(&assigned, |_| true, Instant::now());
        assert_eq!(live.next_or_baseline(&key, None), None);
        live.note_baseline(&key, 60);
        live.on_assign(&assigned);
        assert_eq!(live.next_or_baseline(&key, None), None);
    }

    /// #623, the flake hunt on #644: a partition assigned at the end of the
    /// log (`latest`, nothing committed) whose fetcher died. When the lookup
    /// that finds where it started fails (a broker too slow to answer within
    /// the bound), the check must decide nothing and record nothing. It used
    /// to fall back to the high watermark of that check as the start, which
    /// counts every record written between the assign and the check as
    /// "before the start": those records were never recovered, and with no
    /// later records the partition was never recovered at all. When a later
    /// lookup succeeds, every record since the assign is recovered.
    #[test]
    fn a_failed_start_lookup_gives_up_no_records() {
        let key = tp("a", 0);
        let mut live = PartitionLiveness::default();
        live.on_assign(std::slice::from_ref(&key));

        // First check: 10 records waiting, the start lookup failed.
        let next = live.next_or_baseline(&key, None);
        assert_eq!(live.stalled_lag(&key, next, 10), None, "nothing decided");
        // Later check: 15 records waiting, the lookup failed again.
        let next = live.next_or_baseline(&key, None);
        assert_eq!(live.stalled_lag(&key, next, 15), None, "nothing decided");
        // The lookup succeeds: the partition started at 0.
        live.note_baseline(&key, 0);
        let next = live.next_or_baseline(&key, None);
        assert_eq!(
            live.stalled_lag(&key, next, 15),
            Some(15),
            "every record since the assign is recovered"
        );
    }

    /// Review of #644 (Codex 4533729305): the start lookup for a partition
    /// assigned at the end of the log either (a) fails outright, or (b)
    /// succeeds but omits the partition (or answers it with an error). In
    /// both cases the start stays unresolved and the next check asks again;
    /// nothing is decided from a start the check made up. When an answer for
    /// the partition does arrive, every record since the assign is recovered.
    #[test]
    fn an_unanswered_start_lookup_is_retried_not_replaced() {
        let key = tp("a", 0);
        let answered = |start: Option<i64>| -> HashMap<(String, i32), Option<i64>> {
            [(tp("a", 0), start)].into_iter().collect()
        };
        let omitted: HashMap<(String, i32), Option<i64>> =
            [(tp("other", 0), Some(3))].into_iter().collect();
        for (case, first, second) in [
            ("(a) the lookup failed", None, None),
            (
                "(b) the answer omits the partition",
                Some(&omitted),
                Some(&omitted),
            ),
        ] {
            let mut live = PartitionLiveness::default();
            live.on_assign(std::slice::from_ref(&key));
            // 10 records waiting at the first check, 15 at the second.
            let next = live.end_start(&key, first, 10);
            assert_eq!(
                live.stalled_lag(&key, next, 10),
                None,
                "{case}: first check"
            );
            let next = live.end_start(&key, second, 15);
            assert_eq!(
                live.stalled_lag(&key, next, 15),
                None,
                "{case}: second check"
            );
            // The lookup answers: the partition started at 0.
            let next = live.end_start(&key, Some(&answered(Some(0))), 15);
            assert_eq!(
                live.stalled_lag(&key, next, 15),
                Some(15),
                "{case}: every record since the assign is recovered"
            );
        }
        // An answer of "no record since the assign" is the high watermark
        // read before the lookup: exact, so it is recorded.
        let mut live = PartitionLiveness::default();
        assert_eq!(live.end_start(&key, Some(&answered(None)), 15), Some(15));
    }

    /// Review of #644: an end-of-log baseline (and the recovery pin it leads
    /// to) is allowed only when the group was ASKED and has no committed
    /// offset, and the policy really starts at the end. A failed lookup is
    /// "don't know", not "nothing committed": a pin past an existing commit
    /// would skip the records between them. `error` (or anything that is not
    /// a `latest` spelling) must keep librdkafka's own behaviour.
    #[test]
    fn an_end_of_log_baseline_needs_an_answer_from_the_group_and_latest() {
        assert!(may_measure_from_end(true, false, "latest"));
        assert!(may_measure_from_end(true, false, "Largest"));
        assert!(may_measure_from_end(true, false, "end"));
        assert!(
            !may_measure_from_end(false, false, "latest"),
            "a failed group lookup is not 'nothing committed'"
        );
        assert!(!may_measure_from_end(true, true, "latest"));
        assert!(!may_measure_from_end(true, false, "error"));
        assert!(!may_measure_from_end(true, false, "earliest"));
    }

    /// Review of #644: where a partition assigned at the end of the log
    /// started is looked up from the assign's own time, with no margin
    /// before it. A margin found records written shortly BEFORE the assign,
    /// which `latest` skips on purpose, and made a healthy idle partition
    /// look stalled and get rewound onto them.
    #[test]
    fn the_end_of_log_start_is_looked_up_from_the_assign_not_before_it() {
        assert_eq!(end_start_lookup_time(1_000_000), 1_000_000);
    }

    #[test]
    fn an_idle_partition_is_not_due_until_both_thresholds_pass() {
        let assigned = vec![tp("a", 0)];
        let start = Instant::now();

        // Many passes in a short time: short poll windows, not a stall.
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        for pass in 1..=(STALL_PASSES * 4) {
            live.record_pass(
                &assigned,
                |_| false,
                start + Duration::from_millis(10) * pass,
            );
        }
        assert!(live.due(start + Duration::from_secs(1)).is_empty());

        // A long time with few passes: the engine stopped reading for a
        // while (backpressure), and the partition was not asked often enough
        // to say it is stalled.
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        for pass in 1..STALL_PASSES {
            live.record_pass(&assigned, |_| false, start + STALL_AFTER * pass);
        }
        assert!(live.due(start + STALL_AFTER * STALL_PASSES).is_empty());
        live.record_pass(&assigned, |_| false, start + STALL_AFTER * STALL_PASSES);
        assert_eq!(
            live.due(start + STALL_AFTER * STALL_PASSES),
            vec![tp("a", 0)]
        );
    }

    /// A partition that delivers starts its idle run over. So does every
    /// partition on a fresh assign(), which restarts every fetcher.
    #[test]
    fn delivery_and_a_fresh_assign_each_start_the_idle_run_over() {
        let assigned = vec![tp("a", 0)];
        let start = Instant::now();
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        let idle_until = |live: &mut PartitionLiveness, from: u32| {
            for pass in from..from + STALL_PASSES + 1 {
                live.record_pass(&assigned, |_| false, start + STALL_AFTER * pass);
            }
        };
        idle_until(&mut live, 0);
        live.record_pass(&assigned, |_| true, start + STALL_AFTER * 20);
        assert!(live.due(start + STALL_AFTER * 20).is_empty());

        idle_until(&mut live, 30);
        live.on_assign(&assigned);
        assert!(live.due(start + STALL_AFTER * 40).is_empty());
    }

    /// The broker is asked at most once per STALL_CHECK_INTERVAL, however
    /// many passes run in between.
    #[test]
    fn the_stall_check_asks_the_broker_at_most_once_per_interval() {
        let assigned = vec![tp("a", 0)];
        let start = Instant::now();
        let mut live = PartitionLiveness::default();
        live.on_assign(&assigned);
        for pass in 1..=STALL_PASSES {
            live.record_pass(&assigned, |_| false, start + STALL_AFTER * pass);
        }
        let first = start + STALL_AFTER * STALL_PASSES;
        assert_eq!(live.due(first), vec![tp("a", 0)]);
        assert!(live.due(first + PASS).is_empty());
        assert!(live.due(first + STALL_CHECK_INTERVAL - PASS).is_empty());
        assert_eq!(live.due(first + STALL_CHECK_INTERVAL), vec![tp("a", 0)]);
    }

    /// Stalled means records are waiting: the high watermark is past the
    /// offset the partition would read next. An idle partition that is caught
    /// up is not stalled. At one high watermark a partition is recovered at
    /// most twice (a re-assign, then a new consumer); after that it is left
    /// alone until a new record arrives, so an undeliverable tail (a
    /// transaction marker) cannot restart fetchers once per interval forever.
    #[test]
    fn a_partition_is_stalled_only_while_records_wait_for_it() {
        let key = tp("a", 0);
        let mut live = PartitionLiveness::default();
        assert_eq!(live.stalled_lag(&key, Some(40), 40), None, "caught up");
        assert_eq!(live.stalled_lag(&key, Some(41), 40), None);
        assert_eq!(live.stalled_lag(&key, None, 40), None, "next unknown");
        assert_eq!(
            live.stalled_lag(&key, Some(-1001), 40),
            None,
            "a sentinel offset is not a position"
        );
        assert_eq!(live.stalled_lag(&key, Some(39), 40), Some(1));

        live.note_reassigned(&key, 40);
        live.note_reassigned(&key, 40);
        assert_eq!(live.stalled_lag(&key, Some(39), 40), None);
        assert_eq!(live.stalled_lag(&key, Some(39), 41), Some(2));
        // The bookmark is kept across an assign of the same partition, and
        // dropped with a partition that is no longer assigned.
        live.on_assign(std::slice::from_ref(&key));
        assert_eq!(live.stalled_lag(&key, Some(39), 40), None);
        live.on_assign(&[tp("b", 0)]);
        assert_eq!(live.stalled_lag(&key, Some(39), 40), Some(1));
    }

    #[test]
    fn the_next_offset_is_the_delivery_position_else_where_stored_resolves() {
        assert_eq!(next_read_offset(Some(7), Some(5), Some(0), true), Some(7));
        assert_eq!(next_read_offset(None, Some(5), Some(0), true), Some(5));
        assert_eq!(next_read_offset(None, None, Some(3), true), Some(3));
        assert_eq!(
            next_read_offset(None, None, Some(3), false),
            None,
            "a partition that starts at the end has no backlog to measure"
        );
        assert!(resets_to_earliest("earliest"));
        assert!(resets_to_earliest("smallest"));
        assert!(resets_to_earliest("Beginning"));
        assert!(!resets_to_earliest("latest"));
        assert!(!resets_to_earliest("error"));
    }

    #[test]
    fn a_rewind_never_goes_below_the_groups_committed_offset() {
        // A genuine rewind: nothing committed past the failed range, so it
        // lands where asked.
        assert_eq!(clamp_rewind(100, Some(100)), 100);
        assert_eq!(clamp_rewind(100, Some(40)), 100);
        // A superseded ledger row: the group has committed well past it, and
        // rewinding to it would re-archive everything since.
        assert_eq!(clamp_rewind(100, Some(5_000)), 5_000);
        // Nothing known: the request is honoured.
        assert_eq!(clamp_rewind(100, None), 100);
        assert_eq!(clamp_rewind(0, Some(0)), 0);
    }

    /// #614: where the ledger knows a partition, the broker's committed offset
    /// has no say in the frontier - in either direction. An engine whose claim
    /// moved on can still commit it, and Kafka accepts that commit.
    #[test]
    fn the_ledger_decides_the_frontier_and_a_stale_group_offset_does_not() {
        // A stale commit moved the group BACK to 5: the frontier stays at the
        // ledger's 20, so nothing archived is read again.
        assert_eq!(rewind_frontier(Some(20), Some(5)), Some(20));
        // A stale commit moved the group FORWARD to 20, past a range at 10
        // that recovery is about to re-read: the frontier stays at 10, so the
        // rewind to 10 lands at 10 instead of being clamped past the range.
        assert_eq!(rewind_frontier(Some(10), Some(20)), Some(10));
        assert_eq!(clamp_rewind(10, rewind_frontier(Some(10), Some(20))), 10);
        // A partition known nowhere falls back to the broker, as before.
        assert_eq!(rewind_frontier(None, Some(7)), Some(7));
        assert_eq!(rewind_frontier(None, None), None);
    }

    /// #614: a rewind of a partition the ledger knows is clamped to the
    /// ledger's frontier, and never asks the broker (there is none here: the
    /// test would hang on a broker round trip if it did, and a broker that
    /// cannot be asked must not change the answer).
    #[tokio::test]
    async fn a_rewind_of_a_partition_the_ledger_knows_is_clamped_to_the_ledger() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.known_committed.insert(("t".into(), 0), 20);
        let marker = |start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: "vtop-engine".into(),
            topic_id: None,
        };
        // A superseded row below the ledger's frontier: already archived.
        src.replay_from_marker(&marker(0)).await.unwrap();
        assert_eq!(src.read_position(&marker(0)), Some(20));
        // A range at the frontier is re-read from its first offset.
        src.cursors.clear();
        src.replay_from_marker(&marker(20)).await.unwrap();
        assert_eq!(src.read_position(&marker(20)), Some(20));
    }

    /// Two ranges of one partition handed back in one call, in either order,
    /// resume the partition at the LOWER start. Applied in turn, the second
    /// marker set the cursor: a higher start given last moved it above the
    /// lower range, which was then never read again.
    #[tokio::test]
    async fn two_rewinds_of_one_partition_in_one_call_resume_at_the_lower_start() {
        let marker = |start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: "vtop-engine".into(),
            topic_id: None,
        };
        for order in [[30, 40], [40, 30]] {
            let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
            src.known_committed.insert(("t".into(), 0), 20);
            let markers: Vec<_> = order.iter().map(|&start| marker(start)).collect();
            for result in src.replay_from_markers(&markers).await {
                result.unwrap();
            }
            assert_eq!(
                src.read_position(&marker(30)),
                Some(30),
                "rewinds handed back in the order {order:?} resume above the lower range"
            );
        }
    }

    fn range_of(partition: i32, start: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: "vtop-engine".into(),
            topic_id: None,
        }
    }

    /// What the broker answered for partition 0 at its first rewind, so that
    /// no test asks one.
    fn first_answer(src: &mut KafkaSource, answer: Option<i64>) {
        src.group_at_first_rewind.insert(("t".into(), 0), answer);
    }

    /// Two uploads of one partition fail passes apart, the upper one first.
    /// Where the first rewind landed is not a commit: the second must land at
    /// its own start, whether the ledger knows the partition or not. Clamped
    /// to the first landing, the lower range was never read again, and the
    /// next commit went past it.
    #[tokio::test]
    async fn a_lower_range_handed_back_after_a_higher_one_is_read_again() {
        for (known, group) in [(Some(20), None), (None, Some(20)), (None, None)] {
            let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
            if let Some(known) = known {
                src.known_committed.insert(("t".into(), 0), known);
            }
            first_answer(&mut src, group);
            for start in [40, 30] {
                src.replay_from_marker(&range_of(0, start)).await.unwrap();
                assert_eq!(
                    src.read_position(&range_of(0, start)),
                    Some(i128::from(start)),
                    "ledger {known:?}, group {group:?}: the range from {start} was handed back"
                );
            }
            // What IS committed still clamps.
            src.replay_from_marker(&range_of(0, 5)).await.unwrap();
            let committed = known.or(group).unwrap_or(5);
            assert_eq!(
                src.read_position(&range_of(0, 5)),
                Some(i128::from(committed))
            );
            assert!(src.consumer.is_none(), "the broker was asked again");
        }
    }

    /// The other order: a rewind never moves a partition forward over a range
    /// handed back before it and not read since. Once that range was read
    /// again, a later one is rewound to its own start.
    #[tokio::test]
    async fn a_higher_range_handed_back_before_the_lower_one_was_read_waits_for_it() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.known_committed.insert(("t".into(), 0), 20);
        for start in [30, 40] {
            src.replay_from_marker(&range_of(0, start)).await.unwrap();
            assert_eq!(src.read_position(&range_of(0, 30)), Some(30));
        }
        let cur = src.cursors.get_mut(&("t".into(), 0)).unwrap();
        cur.last_read_offset = Some(59);
        src.replay_from_marker(&range_of(0, 40)).await.unwrap();
        assert_eq!(src.read_position(&range_of(0, 40)), Some(40));
        // A position that is a resume point and not a landing holds nothing
        // back: recovery asks for the ranges above it.
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.known_committed.insert(("t".into(), 0), 20);
        src.cursors
            .entry(("t".into(), 0))
            .or_default()
            .committed_offset = Some(20);
        src.replay_from_marker(&range_of(0, 40)).await.unwrap();
        assert_eq!(src.read_position(&range_of(0, 40)), Some(40));
    }

    /// Four ranges of one partition fail in every order, with or without the
    /// partition being read ahead between two of them and with or without the
    /// first of them committed on the way, beside a second partition: no
    /// range handed back is ever left below the position unread, nothing
    /// committed is read again, and the other partition does not move.
    #[tokio::test]
    async fn no_order_of_failures_leaves_a_range_behind() {
        let starts = [20_i64, 30, 40, 50];
        let mut orders = 0;
        for code in 0..4_usize.pow(4) {
            let order: Vec<usize> = (0..4).map(|i| code / 4_usize.pow(i) % 4).collect();
            if (0..4).any(|n| !order.contains(&n)) {
                continue;
            }
            orders += 1;
            for reads in 0..8_u8 {
                for commit_after in [None, Some(1), Some(2)] {
                    let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
                    src.known_committed.insert(("t".into(), 0), 20);
                    src.known_committed.insert(("t".into(), 1), 7);
                    src.cursors
                        .entry(("t".into(), 1))
                        .or_default()
                        .last_read_offset = Some(99);
                    let mut committed = 20;
                    // Handed back and not read since.
                    let mut waiting: Vec<i64> = Vec::new();
                    for (step, &n) in order.iter().enumerate() {
                        let start = starts[n];
                        if start < committed {
                            continue;
                        }
                        src.replay_from_marker(&range_of(0, start)).await.unwrap();
                        waiting.push(start);
                        let at = src.read_position(&range_of(0, start)).unwrap();
                        let lowest = i128::from(*waiting.iter().min().unwrap());
                        assert_eq!(
                            at, lowest,
                            "order {order:?}, reads {reads:03b}, commit after {commit_after:?}: \
                             step {step}"
                        );
                        assert!(at >= i128::from(committed));
                        if reads & (1 << step) != 0 {
                            // Everything from the position on is read again.
                            let cur = src.cursors.get_mut(&("t".into(), 0)).unwrap();
                            cur.last_read_offset = Some(59);
                            waiting.clear();
                            if commit_after == Some(step) && at == 20 {
                                committed = 30;
                                src.known_committed.insert(("t".into(), 0), 30);
                            }
                        }
                        assert_eq!(src.read_position(&range_of(1, 0)), Some(100));
                    }
                }
            }
        }
        assert_eq!(orders, 24);
    }

    /// #614: recovery rewinds every range twice, and the broker's answer of
    /// the first time stands. A commit by an engine whose claim moved on,
    /// made in between, does not raise the clamp over the range. A partition
    /// this process pinned is not asked about at all.
    #[tokio::test]
    async fn the_broker_is_asked_once_for_a_partition_the_ledger_does_not_know() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.cursors
            .entry(("t".into(), 0))
            .or_default()
            .committed_offset = Some(10);
        for _ in 0..2 {
            src.replay_from_marker(&range_of(0, 10)).await.unwrap();
            assert_eq!(src.read_position(&range_of(0, 10)), Some(10));
        }
        assert!(src.consumer.is_none(), "the broker was asked");
        assert_eq!(src.group_at_first_rewind[&("t".to_string(), 0)], None);
    }

    /// A clamped rewind says what it was clamped to, and never that the range
    /// is archived: a commit further up does not show that.
    #[test]
    fn a_clamped_rewind_says_what_clamped_it() {
        for (known, group, says) in [
            (Some(20), None, "INFO kafka rewind clamped"),
            (None, Some(20), "WARN kafka rewind stops"),
        ] {
            let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
            if let Some(known) = known {
                src.known_committed.insert(("t".into(), 0), known);
            }
            first_answer(&mut src, group);
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let mut rewind = |start: i64| {
                let (result, lines) =
                    logged(|| runtime.block_on(src.replay_from_marker(&range_of(0, start))));
                result.unwrap();
                lines
            };
            // Neither a lower range after a higher one nor one that waits for
            // a lower one is clamped.
            for start in [40, 30, 40] {
                let lines = rewind(start);
                assert!(
                    !lines.iter().any(|l| l.contains("kafka rewind ")),
                    "{lines:#?}"
                );
            }
            let lines = rewind(5);
            one_line(&lines, says);
            assert!(!lines.iter().any(|l| l.contains("already archived")));
        }
    }

    /// A commit between two rewinds, on a broker (librdkafka's mock): what it
    /// committed clamps the next rewind, and where the first one landed does
    /// not. The broker's answer of the first rewind, nothing committed, stands.
    /// The log shows that the broker answered: without that, the rest would
    /// pass on one that never did.
    #[test]
    fn a_commit_between_two_rewinds_clamps_and_a_landing_does_not() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let ((), lines) = logged(|| runtime.block_on(commit_between_two_rewinds()));
        one_line(&lines, "INFO kafka rewind clamped");
        one_line(&lines, "WARN kafka rewind stops");
        assert!(
            !lines.iter().any(|l| l.contains("could not read the")),
            "{lines:#?}"
        );
    }

    async fn commit_between_two_rewinds() {
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        src.replay_from_marker(&range_of(0, 50)).await.unwrap();
        assert_eq!(src.read_position(&range_of(0, 50)), Some(50));
        assert_eq!(src.group_at_first_rewind[&("t".to_string(), 0)], None);
        src.commit_progress(&range_of(0, 20)).await.unwrap();
        assert_eq!(src.known_committed[&("t".to_string(), 0)], 30);
        for (start, lands) in [(40, 40), (30, 30), (20, 30)] {
            src.replay_from_marker(&range_of(0, start)).await.unwrap();
            assert_eq!(src.read_position(&range_of(0, start)), Some(lands));
        }
        // Another engine of the group, new to the partition, is told 30.
        let mut other = KafkaSource::new(src.cfg.clone(), TelemetryFormat::Cef).unwrap();
        other.replay_from_marker(&range_of(0, 20)).await.unwrap();
        assert_eq!(other.read_position(&range_of(0, 20)), Some(30));
    }

    /// A broker that does not answer the first rewind is not one that says
    /// nothing is committed. The range is read again either way, and the log
    /// tells which it was.
    #[test]
    fn a_first_rewind_without_an_answer_is_said_and_skips_nothing() {
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec!["127.0.0.1:1".into()];
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for said in [1, 0] {
            let (result, lines) =
                logged(|| runtime.block_on(src.replay_from_marker(&range_of(0, 40))));
            result.unwrap();
            let warned = lines.iter().filter(|l| l.contains("could not read the"));
            assert_eq!(warned.count(), said, "{lines:#?}");
            assert_eq!(src.read_position(&range_of(0, 40)), Some(40));
        }
    }

    /// #614, one engine on its own: a batch whose Kafka commit failed stays
    /// VERIFIED, later batches commit past it, and recovery commits it last.
    /// That commit is superseded - reported as done, so the row is marked
    /// SOURCE_COMMITTED, but never sent to the broker, where it would move the
    /// group's offset backwards. No broker exists here: sending it would fail.
    #[tokio::test]
    async fn a_commit_below_the_known_frontier_is_superseded_not_sent() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.known_committed.insert(("t".into(), 0), 20);
        let older = ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: 0,
            end_offset: 9,
            consumer_group: "vtop-engine".into(),
            topic_id: None,
        };
        src.commit_progress(&older)
            .await
            .expect("a superseded range is committed already: success, not an error");
        assert!(
            src.consumer.is_none(),
            "the superseded commit reached for the broker"
        );
        assert_eq!(src.known_committed[&("t".to_string(), 0)], 20);
        assert!(
            !src.cursors.contains_key(&("t".to_string(), 0)),
            "a superseded commit must not move where the partition resumes"
        );
    }

    /// #567: the committed point recovery retires a handed-back range against
    /// is the known frontier - the ledger's, or this process's own commits -
    /// never where a rewind landed, and never another consumer group's.
    #[tokio::test]
    async fn the_committed_point_is_the_known_frontier_and_only_this_groups() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let range = |group: &str| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: 0,
            end_offset: 9,
            consumer_group: group.into(),
            topic_id: None,
        };
        assert_eq!(src.committed_through(&range("vtop-engine")), None);
        // A rewind's landing is not a commit.
        src.cursors
            .entry(("t".into(), 0))
            .or_default()
            .committed_offset = Some(50);
        assert_eq!(src.committed_through(&range("vtop-engine")), None);
        src.known_committed.insert(("t".into(), 0), 20);
        assert_eq!(src.committed_through(&range("vtop-engine")), Some(20));
        assert_eq!(src.committed_through(&range("vtop-engine-old")), None);
    }

    /// #614, #563: the ledger's rows of another consumer group never seed this
    /// group's position - and seeding nothing must not ask the broker.
    #[test]
    fn another_groups_ledger_rows_never_seed_this_groups_position() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.seed_committed_from_ledger([answer("t", 0, "vtop-engine-old", None, 700, Some(700))]);
        assert!(src.known_committed.is_empty());
        assert!(src.cursors.is_empty());
        assert!(
            src.consumer.is_none(),
            "nothing to seed must not even build a consumer"
        );
    }

    /// #614: under `earliest`, when the broker cannot be asked for the group's
    /// offset (there is none here), the ledger does not place a partition
    /// whose rows have no topic id: the topic could have been recreated, and
    /// its first records would be skipped. Under `latest`, and for rows with
    /// an id, it does: `a_group_offset_that_is_gone_does_not_skip_what_came_since`.
    #[test]
    fn a_ledger_position_is_not_trusted_when_the_group_offset_cannot_be_read() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.seed_committed_from_ledger([answer("t", 0, "vtop-engine", None, 19, Some(19))]);
        assert!(src.known_committed.is_empty());
        assert_eq!(
            src.cursors
                .get(&("t".to_string(), 0))
                .and_then(|c| c.committed_offset),
            None
        );
    }

    fn answer<'a>(
        topic: &'a str,
        partition: i32,
        group: &'a str,
        topic_id: Option<&'a str>,
        end_offset: i64,
        newest_end: Option<i64>,
    ) -> LedgerResume<'a> {
        LedgerResume {
            topic,
            partition,
            consumer_group: group,
            topic_id,
            end_offset,
            newest_end,
        }
    }

    /// The ledger's answers of one partition, as the store gives them.
    fn rows<'a>(rows: &[(Option<&'a str>, i64, Option<i64>)]) -> Vec<LedgerResume<'a>> {
        rows.iter()
            .map(|&(id, end, newest_end)| answer("t", 0, "g", id, end, newest_end))
            .collect()
    }

    /// The A, B, C sequence: one topic id, a range committed at a higher end
    /// created earlier than one committed at a lower end. The store answers
    /// the highest end of the id, and the partition resumes after it.
    #[test]
    fn a_partition_resumes_after_the_highest_end_of_the_current_topic_id() {
        // B (end 19) was created before C (end 9): the newest row's end is 9.
        let ledger = rows(&[(Some("inc-1"), 19, Some(9))]);
        assert_eq!(resume_end(&ledger, Some("inc-1")), Some(19));
        // The id cannot be learned: the ledger's rule before ids, the newest
        // row's own end (the duplicate this change removes where it can).
        assert_eq!(resume_end(&ledger, None), Some(9));
    }

    /// A topic deleted and created again: the old log's rows end high, the
    /// new log has archived a little. The partition follows the new log and
    /// skips nothing: resuming at the old log's 501 would skip the new log's
    /// records 8 to 500.
    #[test]
    fn a_recreated_topic_resumes_from_the_new_log_and_skips_nothing() {
        let ledger = rows(&[(Some("inc-old"), 500, None), (Some("inc-new"), 7, Some(7))]);
        assert_eq!(resume_end(&ledger, Some("inc-new")), Some(7));
        // The old incarnation is still the current one, as long as its id is.
        assert_eq!(resume_end(&ledger, Some("inc-old")), Some(500));
    }

    /// The topic was recreated and has no committed range yet: every row the
    /// ledger holds is of the old log. Nothing resumes at the old log's end;
    /// the partition follows the group's offset, else `auto.offset.reset`,
    /// like a partition the ledger does not know.
    #[test]
    fn a_topic_with_a_new_id_and_no_rows_of_its_own_is_not_resumed_at_the_old_end() {
        let ledger = rows(&[(Some("inc-old"), 500, Some(500))]);
        assert_eq!(resume_end(&ledger, Some("inc-new")), None);
        // Rows of no id predate every row of a known id: older still.
        let mixed = rows(&[(None, 900, None), (Some("inc-old"), 500, Some(500))]);
        assert_eq!(resume_end(&mixed, Some("inc-new")), None);
    }

    /// Rows written before ids were recorded keep the rule they were written
    /// under: the newest row's end, whatever the topic's id is now, and never
    /// a maximum across them and a known id.
    #[test]
    fn rows_with_no_topic_id_keep_the_old_rule() {
        let legacy = rows(&[(None, 310, Some(310))]);
        assert_eq!(resume_end(&legacy, Some("inc-1")), Some(310));
        assert_eq!(resume_end(&legacy, None), Some(310));
        // Upgraded, with rows of both kinds: the current id's own answer, not
        // the larger end of the rows of no id (nor the other way round).
        let mixed = rows(&[(None, 310, None), (Some("inc-1"), 9, Some(9))]);
        assert_eq!(resume_end(&mixed, Some("inc-1")), Some(9));
        // The id cannot be learned: the answer holding the newest row.
        assert_eq!(resume_end(&mixed, None), Some(9));
        assert_eq!(resume_end(&[], Some("inc-1")), None);
    }

    /// The topic id is cached for up to a minute, so ranges read just after a
    /// recreate can carry the OLD id: an older row ending at 500 and a newer
    /// one ending at 7 share it. When the id then cannot be learned at a
    /// restart, the partition resumes after the NEWEST row's end (7), as the
    /// ledger always did - not after the id's highest end (500), which would
    /// skip the new log's records 8 to 500.
    #[test]
    fn without_an_id_a_newest_row_below_an_older_one_of_its_id_resumes_at_the_newest() {
        let ledger = rows(&[(Some("inc-old"), 500, Some(7))]);
        assert_eq!(resume_end(&ledger, None), Some(7));
    }

    /// An id is asked for when a topic has none held, or when the held ids
    /// are old; a failed ask waits before the next. A changed id is reported,
    /// a topic the broker gave no answer for keeps what it had.
    #[test]
    fn topic_ids_are_asked_for_when_missing_or_old_and_a_change_is_reported() {
        let t0 = Instant::now();
        let mut ids = TopicIds::default();
        let topics = vec!["t".to_string()];
        assert!(ids.due(&topics, t0), "nothing held yet");
        let answers = HashMap::from([("t".to_string(), Some("inc-1".to_string()))]);
        assert!(ids.record(&topics, answers, t0, |_| false).is_empty());
        assert!(!ids.due(&topics, t0 + TOPIC_ID_REFRESH / 2));
        assert!(ids.due(&topics, t0 + TOPIC_ID_REFRESH), "old");
        assert!(
            ids.due(&["new".to_string()], t0),
            "a topic with no id held is asked for at once"
        );
        // Recreated: a different id for a topic whose id was held.
        let answers = HashMap::from([("t".to_string(), Some("inc-2".to_string()))]);
        assert_eq!(
            ids.record(&topics, answers, t0, |_| false),
            vec![recreated("t", "inc-1", "inc-2")]
        );
        // A broker that has not learned of the new topic yet answers the old
        // id: not a change back.
        let answers = HashMap::from([("t".to_string(), Some("inc-1".to_string()))]);
        assert!(ids.record(&topics, answers, t0, |_| false).is_empty());
        assert_eq!(ids.current("t"), Some("inc-2"));
        // An answer without an id does not forget the one held, or the change
        // after it would not be seen.
        let answers = HashMap::from([("t".to_string(), None)]);
        assert!(ids.record(&topics, answers, t0, |_| false).is_empty());
        assert_eq!(ids.current("t"), Some("inc-2"));
        // No answer for a topic: its id stays; a topic never answered for has
        // none and is not asked for on every pass.
        let both = vec!["t".to_string(), "gone".to_string()];
        assert!(ids.record(&both, HashMap::new(), t0, |_| false).is_empty());
        assert_eq!(ids.ids.get("t"), Some(&Some("inc-2".to_string())));
        assert_eq!(ids.ids.get("gone"), Some(&None));
        assert!(!ids.due(&both, t0 + Duration::from_secs(1)));
        // A failed ask is not repeated at once.
        ids.failed = Some(t0 + TOPIC_ID_REFRESH);
        assert!(!ids.due(&both, t0 + TOPIC_ID_REFRESH + Duration::from_secs(1)));
        assert!(ids.due(&both, t0 + TOPIC_ID_REFRESH + TOPIC_ID_RETRY));
    }

    fn recreated(topic: &str, was: &str, now: &str) -> TopicRecreated {
        TopicRecreated {
            topic: topic.to_string(),
            was: was.to_string(),
            now: now.to_string(),
            again: false,
        }
    }

    /// A source that holds the id `inc-2` for topic `t`, fresh, with no
    /// broker: a test that reaches for one fails or shows a consumer.
    fn source_of_a_recreated_topic() -> KafkaSource {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.topic_ids
            .ids
            .insert("t".into(), Some("inc-2".to_string()));
        src.topic_ids.asked = Some(Instant::now());
        src.recreated.insert("t".into());
        src
    }

    fn offsets_of(topic_id: Option<&str>, start: i64, end: i64) -> ProgressMarker {
        offsets_in(0, topic_id, start, end)
    }

    fn offsets_in(partition: i32, topic_id: Option<&str>, start: i64, end: i64) -> ProgressMarker {
        ProgressMarker::Kafka {
            topic: "t".into(),
            partition,
            start_offset: start,
            end_offset: end,
            consumer_group: "vtop-engine".into(),
            topic_id: topic_id.map(str::to_owned),
        }
    }

    /// A range read from the topic as it was before it was recreated is
    /// archived and settles, and moves nothing in the new topic: committed
    /// there, it would skip every record below its end. It is not read again
    /// either: the offsets are another log's.
    #[tokio::test]
    async fn a_range_of_the_old_topic_settles_and_never_touches_the_new_one() {
        let mut src = source_of_a_recreated_topic();
        src.start_at_beginning(&tp("t", 0), 0);
        let old = offsets_of(Some("inc-1"), 40, 59);
        src.commit_progress(&old)
            .await
            .expect("nothing is left to commit, so the row is done");
        assert!(src.consumer.is_none(), "no offset was sent to the broker");
        assert_eq!(src.known_committed[&tp("t", 0)], 0);
        assert_eq!(src.read_position(&offsets_of(Some("inc-2"), 0, 9)), Some(0));

        assert!(src.source_replaced(&old));
        assert_eq!(src.read_position(&old), None);
        assert_eq!(src.committed_through(&old), None);
        assert_eq!(
            src.bound_replays(&[crate::base::ReplayRange {
                start: old.clone(),
                end: old.clone(),
            }]),
            vec![false]
        );
        let refused = src.replay_from_marker(&old).await.unwrap_err().to_string();
        assert!(refused.contains("deleted and recreated"), "{refused}");
        assert_eq!(src.read_position(&offsets_of(Some("inc-2"), 0, 9)), Some(0));
    }

    /// Two failed ranges handed back in one call, the old topic's lower: only
    /// the new topic's moves the read position, and to its own start.
    #[tokio::test]
    async fn a_refused_range_of_the_old_topic_does_not_lower_the_new_ones_rewind() {
        let mut src = source_of_a_recreated_topic();
        src.start_at_beginning(&tp("t", 0), 0);
        src.cursors.get_mut(&tp("t", 0)).unwrap().last_read_offset = Some(49);
        let of_new = offsets_of(Some("inc-2"), 30, 39);
        let results = src
            .replay_from_markers(&[offsets_of(Some("inc-1"), 10, 19), of_new.clone()])
            .await;
        assert!(results[0].is_err() && results[1].is_ok(), "{results:?}");
        assert_eq!(src.read_position(&of_new), Some(30));
    }

    /// A range without an id can be of either topic. Its commit moves
    /// nothing, and its rewind only ever moves the read position back: ahead
    /// would skip records of the new topic, and a re-read is only a
    /// duplicate.
    #[tokio::test]
    async fn a_range_without_an_id_never_moves_a_recreated_topic_ahead() {
        let mut src = source_of_a_recreated_topic();
        src.start_at_beginning(&tp("t", 0), 0);
        src.cursors.get_mut(&tp("t", 0)).unwrap().last_read_offset = Some(29);
        let unknown = |start: i64| offsets_of(None, start, start + 9);
        assert!(!src.source_replaced(&unknown(50)), "it cannot be told");
        src.commit_progress(&unknown(50)).await.unwrap();
        assert!(src.consumer.is_none());
        assert_eq!(src.known_committed[&tp("t", 0)], 0);
        src.replay_from_marker(&unknown(50)).await.unwrap();
        assert_eq!(src.read_position(&unknown(50)), Some(30), "not ahead");
        src.replay_from_marker(&unknown(10)).await.unwrap();
        assert_eq!(src.read_position(&unknown(10)), Some(10), "back");
        // Nothing was read since, so a range above waits for the one at 10.
        src.replay_from_marker(&offsets_of(Some("inc-2"), 20, 29))
            .await
            .unwrap();
        assert_eq!(src.read_position(&unknown(10)), Some(10));
    }

    /// The broker answers `id` for topic `t`.
    fn broker_says(src: &mut KafkaSource, id: &str) -> Vec<String> {
        let ask = ["t".to_string()];
        let answers = HashMap::from([(ask[0].clone(), Some(id.to_string()))]);
        logged(|| src.take_topic_ids(&ask, answers, Instant::now())).1
    }

    /// A source that resumed topic `t` by `rows` (partition, id, end, newest
    /// end) while no broker gave the topic's id, and read ten records of each
    /// partition since.
    fn resumed_without_an_id(rows: &[(i32, Option<&str>, i64, Option<i64>)]) -> KafkaSource {
        let mut src = started("earliest", None, rows, Group::Same);
        for cur in src.cursors.values_mut() {
            cur.last_read_offset = cur.committed_offset.map(|at| at + 9);
        }
        src
    }

    /// A source that has seeded itself from `rows`, as in
    /// `resumed_without_an_id`: with `id` as the broker's answer, or with a
    /// lookup that failed. `group`: what the broker says of the group's offset
    /// in each partition the ledger names.
    fn started(
        policy: &str,
        id: Option<&str>,
        rows: &[(i32, Option<&str>, i64, Option<i64>)],
        group: Group,
    ) -> KafkaSource {
        let mut cfg = cfg();
        cfg.auto_offset_reset = policy.into();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        match id {
            Some(id) => {
                let ids = &mut src.topic_ids;
                ids.ids.insert("t".into(), Some(id.into()));
                ids.asked = Some(Instant::now());
            }
            None => src.topic_ids.failed = Some(Instant::now()),
        }
        let own = src.resume_points(
            rows.iter()
                .map(|&(p, id, end, newest)| answer("t", p, "vtop-engine", id, end, newest)),
        );
        let says = |at: &ResumePoint| match group {
            Group::Same => Some(Some(at.end + 1)),
            Group::Above => Some(Some(at.end + 11)),
            Group::Gone => Some(None),
            Group::NotAnswered => None,
        };
        let broker = own.iter();
        let broker = broker.filter_map(|at| Some((at.key.clone(), says(at)?)));
        let broker = broker.collect();
        src.place_by_ledger(own, &broker);
        assert!(src.consumer.is_none(), "no broker was asked");
        src
    }

    /// The group's offset, beside where the ledger resumes. One below it is in
    /// `a_group_offset_below_the_ledger_or_gone_does_not_decide`, on a broker.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Group {
        Same,
        Above,
        /// Deleted, or expired.
        Gone,
        NotAnswered,
    }

    /// Where the next pass would read a partition from.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Start {
        Beginning,
        At(i64),
        /// The group's offset, else `auto.offset.reset`.
        Reset,
    }

    fn start_of(src: &KafkaSource, partition: i32) -> Start {
        let key = tp("t", partition);
        if src.switching.contains_key("t") || src.from_beginning.contains(&key) {
            return Start::Beginning;
        }
        match src.position(&key) {
            Some(at) => Start::At(at),
            None if src.partitions.is_born(&key) && src.recreated.contains("t") => Start::Beginning,
            None => Start::Reset,
        }
    }

    /// Partition 1 has had no records since an earlier recreation, so its
    /// rows are of the old id only. The first answer then shows no change:
    /// partition 0 goes on where it is, and only partition 1 is read from
    /// its beginning.
    #[test]
    fn an_id_that_comes_late_is_compared_with_each_partitions_own_rows() {
        let mut src = resumed_without_an_id(&[
            (0, Some("inc-1"), 499, None),
            (0, Some("inc-2"), 59, Some(59)),
            (1, Some("inc-1"), 9, Some(9)),
        ]);
        broker_says(&mut src, "inc-2");
        assert!(
            src.switching.is_empty(),
            "the topic was not recreated since"
        );
        assert_eq!(src.position(&tp("t", 0)), Some(70), "goes on");
        assert_eq!(src.known_committed.get(&tp("t", 0)), Some(&60));
        assert_eq!(src.position(&tp("t", 1)), None);
        assert_eq!(src.from_beginning, HashSet::from([tp("t", 1)]));
    }

    /// The newest row has no id: it was written by a start that got none
    /// either, before the topic was recreated. The older rows' id shows it.
    #[test]
    fn a_recreation_behind_a_newest_row_without_an_id_is_found() {
        let rows = [(0, Some("inc-1"), 49, None), (0, None, 59, Some(59))];
        let mut src = resumed_without_an_id(&rows);
        broker_says(&mut src, "inc-2");
        assert_eq!(src.position(&tp("t", 0)), None, "the old position");
        assert!(src.switching.contains_key("t"), "read from its beginning");
        // The same rows while the topic is still the old one: goes on.
        let mut src = resumed_without_an_id(&rows);
        broker_says(&mut src, "inc-1");
        assert_eq!(src.position(&tp("t", 0)), Some(70));
        assert!(src.switching.is_empty() && src.from_beginning.is_empty());
    }

    /// The last batch of the old topic was sealed after the first of the new
    /// one, so the newest row, which a start without an id resumes by, is the
    /// old topic's. The position goes back to the new topic's own end.
    #[test]
    fn a_position_from_the_old_topics_newest_row_goes_back() {
        let mut src = resumed_without_an_id(&[
            (0, Some("inc-1"), 79, Some(79)),
            (0, Some("inc-2"), 19, None),
        ]);
        broker_says(&mut src, "inc-2");
        assert_eq!(src.position(&tp("t", 0)), Some(20), "80 skips 60 records");
        assert_eq!(src.known_committed.get(&tp("t", 0)), Some(&20));
        assert!(src.switching.is_empty() && src.from_beginning.is_empty());
    }

    /// Partition 1's row has no id: written by a release before ids, or while
    /// no broker gave one. Partition 0's row shows that the topic was
    /// recreated since, so partition 1 does not go on at the old topic's end
    /// either, whether the id was known at the start or came later.
    #[test]
    fn a_partition_without_an_id_does_not_hide_that_the_topic_was_recreated() {
        let rows = [(0, Some("inc-1"), 59, Some(59)), (1, None, 19, Some(19))];
        let mut src = resumed_without_an_id(&rows);
        let lines = broker_says(&mut src, "inc-2");
        one_line(&lines, "was deleted and recreated (its id changed)");
        assert!(src.switching.contains_key("t"), "the whole topic");
        assert_eq!(src.position(&tp("t", 1)), None, "20 skips 20 records");

        // Recreated while the engine was stopped. Under `latest` a partition
        // without a position would start at the end of its log.
        for policy in ["earliest", "latest"] {
            let mut src = started(policy, Some("inc-2"), &rows, Group::Same);
            src.partitions.observe("t", &[0, 1], Instant::now());
            for partition in [0, 1] {
                assert_eq!(start_of(&src, partition), Start::Beginning, "{policy}");
            }
        }
    }

    /// The newest row has no id, and the topic was recreated before: a start
    /// without an id resumes after that row, which can be the old topic's.
    /// The position goes back to the new topic's own end, where a start that
    /// knows the id resumes.
    #[test]
    fn a_position_from_a_newest_row_without_an_id_goes_back() {
        let rows = [
            (0, Some("inc-1"), 79, None),
            (0, Some("inc-2"), 19, None),
            (0, None, 99, Some(99)),
        ];
        let mut src = resumed_without_an_id(&rows);
        assert_eq!(src.position(&tp("t", 0)), Some(110));
        broker_says(&mut src, "inc-2");
        assert_eq!(src.position(&tp("t", 0)), Some(20), "100 skips 20 to 79");
        let src = started("earliest", Some("inc-2"), &rows, Group::Same);
        assert_eq!(src.position(&tp("t", 0)), Some(20));
    }

    /// A range of the old topic that was verified and not committed is
    /// committed by the start that does not know the id. The offset it left as
    /// the partition's frontier goes when the id comes: a rewind clamped to it
    /// would pass over the new topic's records.
    #[test]
    fn a_frontier_from_the_old_topic_goes_with_the_position() {
        let rows = [
            (0, Some("inc-1"), 59, None),
            (0, Some("inc-2"), 19, Some(19)),
        ];
        let mut src = started("earliest", None, &rows, Group::Same);
        src.learn_incarnations(&[offsets_of(Some("inc-1"), 60, 79)]);
        src.known_committed.insert(tp("t", 0), 80);
        broker_says(&mut src, "inc-2");
        assert_eq!(src.position(&tp("t", 0)), Some(20));
        assert_eq!(src.known_committed[&tp("t", 0)], 20);
    }

    /// The topic was recreated once, long ago, and the group's offset is gone
    /// since, or cannot be asked for. The ledger says where the partition is.
    #[test]
    fn a_group_offset_that_is_gone_does_not_skip_what_came_since() {
        let rows = [
            (0, Some("inc-1"), 79, None),
            (0, Some("inc-2"), 4_999_999, Some(4_999_999)),
        ];
        let at = Start::At(5_000_000);
        for (policy, group, expected, says) in [
            ("latest", Group::Gone, at, "read on from where the ledger"),
            (
                "earliest",
                Group::Gone,
                Start::Beginning,
                "start of its log",
            ),
            ("latest", Group::NotAnswered, at, "could not ask"),
            ("earliest", Group::NotAnswered, at, "could not ask"),
        ] {
            for once_recreated in [true, false] {
                let rows = &rows[usize::from(!once_recreated)..];
                let (mut src, lines) = logged(|| started(policy, Some("inc-2"), rows, group));
                src.partitions.observe("t", &[0], Instant::now());
                let expected = match expected {
                    // `earliest`, with nothing committed: the same place.
                    Start::Beginning if !once_recreated => Start::Reset,
                    expected => expected,
                };
                assert_eq!(start_of(&src, 0), expected, "{policy}, {group:?}");
                one_line(&lines, says);
            }
        }
        // Rows without an id can be of a topic recreated while the engine was
        // down, whose group offset went with it.
        let bare = [(0, None, 99, Some(99))];
        let src = started("earliest", Some("inc-2"), &bare, Group::NotAnswered);
        assert_eq!(start_of(&src, 0), Start::Reset);
        let src = started("latest", Some("inc-2"), &bare, Group::NotAnswered);
        assert_eq!(start_of(&src, 0), Start::At(100));
    }

    /// The same with answers of a broker (librdkafka's mock): an offset below
    /// the ledger's is moved up to it, and under `latest` a partition the
    /// group has nothing for is read on from the ledger's.
    #[test]
    fn a_group_offset_below_the_ledger_or_gone_does_not_decide() {
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 2, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        cfg.auto_offset_reset = "latest".into();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        let keys = [tp("t", 0), tp("t", 1)];
        src.advance_group_offset(&keys[0], 30);
        let own = src.resume_points([0, 1].map(|partition| {
            let id = Some("inc-2");
            answer("t", partition, "vtop-engine", id, 49, Some(49))
        }));
        let broker = src.group_committed_answers(&keys).unwrap();
        assert_eq!((broker[&keys[0]], broker[&keys[1]]), (Some(30), None));
        src.place_by_ledger(own, &broker);
        for key in &keys {
            assert_eq!(src.position(key), Some(50), "{key:?}");
        }
        let after = src.group_committed_answers(&keys).unwrap();
        assert_eq!(after[&keys[0]], Some(50), "for lag monitoring");
    }

    /// The topic was recreated while the engine was down, and its rows, none
    /// with an id, end far above its log. Read on from there, `latest` skips
    /// the log, and every range that fails later is moved up to that offset
    /// and lost. With answers of a broker, for a group offset that is gone and
    /// for one that could not be asked for.
    #[tokio::test]
    async fn a_ledger_position_above_the_log_places_nothing_and_bounds_no_rewind() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        for answered in [true, false] {
            let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
            cluster.create_topic("t", 1, 1).unwrap();
            let mut cfg = cfg();
            cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
            cfg.auto_offset_reset = "latest".into();
            let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
            for _ in 0..50 {
                let record = BaseRecord::<(), str>::to("t").partition(0).payload("x");
                producer.send(record).unwrap();
            }
            producer.flush(Duration::from_secs(10)).unwrap();

            let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
            let key = tp("t", 0);
            let end = 4_999_999;
            let own = src.resume_points([answer("t", 0, "vtop-engine", None, end, Some(end))]);
            let broker = if answered {
                src.group_committed_answers(std::slice::from_ref(&key))
                    .unwrap()
            } else {
                HashMap::new()
            };
            src.place_by_ledger(own, &broker);
            assert_eq!(
                src.position(&key),
                Some(5_000_000),
                "until the log is asked"
            );
            async fn read(src: &mut KafkaSource) -> ReadResult {
                let topic = DiscoveredSource {
                    source_type: SourceType::Kafka,
                    source_name: "t".into(),
                    format: TelemetryFormat::Raw,
                };
                for _ in 0..20 {
                    let report = src
                        .read_all_batch_candidates(
                            std::slice::from_ref(&topic),
                            10,
                            1 << 20,
                            Duration::from_secs(1),
                        )
                        .await
                        .unwrap();
                    let mut reads = report.outcomes.into_iter().flat_map(|o| o.result.unwrap());
                    if let Some(read) = reads.rfind(|read| !read.is_empty()) {
                        return read;
                    }
                }
                panic!("nothing was read of a log of 50 records");
            }
            let range = |read: &ReadResult| match (&read.progress_start, &read.progress_end) {
                (
                    ProgressMarker::Kafka { start_offset, .. },
                    ProgressMarker::Kafka { end_offset, .. },
                ) => (*start_offset, *end_offset),
                other => panic!("{other:?}"),
            };
            let first = read(&mut src).await;
            assert_eq!(range(&first), (0, 9), "answered: {answered}");
            // Its upload failed.
            src.replay_from_marker(&first.progress_start).await.unwrap();
            assert_eq!(src.position(&key), Some(0), "answered: {answered}");
            let again = read(&mut src).await;
            assert_eq!(range(&again), (0, 9), "answered: {answered}");
            src.commit_progress(&again.progress_end).await.unwrap();
            let group = src.group_committed_answers(std::slice::from_ref(&key));
            assert_eq!(
                group.unwrap()[&key],
                Some(10),
                "the commit is not superseded"
            );
        }
    }

    /// Whether a range handed back may be read again is decided by the id the
    /// broker gives now. No answer, no id and the id of an older topic are not
    /// the range's: they are asked for again later. A new one is, at once.
    #[tokio::test]
    async fn a_range_handed_back_is_read_only_under_the_id_it_was_read_under() {
        let given = |id: Option<&str>| Ok(HashMap::from([("t".into(), id.map(str::to_owned))]));
        type Answer = Result<HashMap<String, Option<String>>, String>;
        let cases: [(&str, Answer, Option<Duration>); 6] = [
            ("the same", given(Some("inc-2")), None),
            ("another", given(Some("inc-3")), Some(Duration::ZERO)),
            ("an older one", given(Some("inc-1")), Some(TOPIC_ID_RETRY)),
            ("no id", given(None), Some(TOPIC_ID_RETRY)),
            ("no such topic", Ok(HashMap::new()), Some(TOPIC_ID_RETRY)),
            ("no answer", Err("timed out".into()), Some(TOPIC_ID_RETRY)),
        ];
        for (what, answers, wait) in cases {
            let mut src = source_of_a_recreated_topic();
            let retired = src.topic_ids.retired.entry("t".into()).or_default();
            retired.insert("inc-1".into());
            src.start_at_beginning(&tp("t", 0), 0);
            let range = offsets_of(Some("inc-2"), 5, 5);
            src.replay_from_marker(&range).await.unwrap();
            let before = Instant::now();
            assert!(src.handed_back[&tp("t", 0)].ask_at.unwrap() <= before);
            src.judge_handed_back(&["other".into()], &answers);
            assert!(src.handed_back[&tp("t", 0)].ask_at.unwrap() <= before);
            src.judge_handed_back(&["t".into()], &answers);
            let after = Instant::now();
            match (src.handed_back[&tp("t", 0)].ask_at, wait) {
                (None, None) => {}
                (Some(at), Some(wait)) => {
                    assert!(before + wait <= at && at <= after + wait, "{what}");
                }
                (at, _) => panic!("{what}: {at:?}"),
            }
        }
    }

    /// The broker does not answer, and each question waits for the timeout. The
    /// ranges of other topics that wait too ask together with the ones asked
    /// for now, not each in a pass of its own.
    #[tokio::test]
    async fn a_question_that_times_out_puts_off_the_next_one_for_every_topic() {
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec!["127.0.0.1:1".into()];
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        let before = Instant::now();
        let range = |ask_at| HandedBack {
            topic_id: "own".into(),
            through: 9,
            ask_at,
            named: Named::Own,
        };
        let soon = before + Duration::from_secs(10);
        for (topic, ask_at) in [("due", Some(before)), ("soon", Some(soon)), ("read", None)] {
            src.handed_back.insert(tp(topic, 0), range(ask_at));
        }
        src.confirm_handed_back();
        for topic in ["due", "soon"] {
            let next = src.handed_back[&tp(topic, 0)].ask_at.unwrap();
            assert!(
                next >= before + TOPIC_ID_RETRY,
                "{topic}: asked for again too soon"
            );
        }
        let read = &src.handed_back[&tp("read", 0)];
        assert_eq!(read.ask_at, None, "a range that is read goes on");
    }

    /// The topic is recreated while its failed range is read again. One broker
    /// names the new topic, and the next question, and the one after that,
    /// reaches a broker that still names the old one. The leader serves the new
    /// log all the while: what it gives is not the failed range.
    #[tokio::test]
    async fn an_old_id_given_after_a_new_one_does_not_let_a_failed_range_be_kept() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for _ in 0..20 {
            let record = BaseRecord::<(), str>::to("t").partition(0);
            producer.send(record.payload("of the new topic")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();

        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        src.topic_ids.ids.insert("t".into(), Some("old".into()));
        src.topic_ids.asked = Some(Instant::now());
        src.start_at_beginning(&tp("t", 0), 0);
        src.cursors.get_mut(&tp("t", 0)).unwrap().last_read_offset = Some(9);
        let range = offsets_of(Some("old"), 0, 0);
        src.replay_from_marker(&range).await.unwrap();
        // Before the read, after it, and the same of the second attempt.
        for id in ["old", "new", "old", "old"] {
            let answer = HashMap::from([("t".to_owned(), Some(id.to_owned()))]);
            src.scripted_ids.push_back(answer);
        }
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        for pass in 0..30 {
            let wait = Duration::from_secs(1);
            let report = src
                .read_all_batch_candidates(std::slice::from_ref(&topic), 10, 1 << 20, wait)
                .await
                .unwrap();
            let kept = report.outcomes.into_iter().flat_map(|o| o.result.unwrap());
            let kept: Vec<ProgressMarker> = kept.map(|read| read.progress_end).collect();
            assert!(
                kept.is_empty(),
                "pass {pass}: records of the new topic were kept as the failed range: {kept:?}"
            );
            // The new id came after a read, and the old one was given since.
            if src.scripted_ids.len() == 1 {
                break;
            }
        }
        assert_eq!(src.scripted_ids.len(), 1, "the range was read, and dropped");
        assert_eq!(src.position(&tp("t", 0)), Some(0));
    }

    /// Once another id was given, the range's own counts only when it is given
    /// twice, [`TOPIC_ID_RETRY`] apart: one wrong answer does not stop the
    /// partition for good. What says nothing in between changes nothing, and
    /// another id starts it again. Each answer that keeps the partition
    /// waiting has its own reason.
    #[test]
    fn after_another_id_the_ranges_own_counts_when_given_twice() {
        let retired = HashSet::from(["older".to_owned()]);
        let mut range = HandedBack {
            topic_id: "own".into(),
            through: 9,
            ask_at: Some(Instant::now()),
            named: Named::Own,
        };
        let start = Instant::now();
        let id = |id| Ok(Some(Some(id)));
        type Answer = Result<Option<Option<&'static str>>, &'static str>;
        // At which second, the answer, when to ask again, and the reason.
        let again = "another id before";
        let steps: [(u64, Answer, Option<u64>, Option<&str>); 13] = [
            (0, id("own"), None, None),
            (1, id("new"), Some(1), None),
            (2, id("own"), Some(32), Some(again)),
            (12, id("own"), Some(32), Some(again)),
            (13, Ok(Some(None)), Some(43), Some("gave no id for it")),
            (14, Ok(None), Some(44), Some("did not describe the topic")),
            (15, Err("timed out"), Some(45), Some("timed out")),
            (16, id("older"), Some(46), Some("the id of an older topic")),
            (20, id("new"), Some(20), None),
            (33, id("own"), Some(63), Some(again)),
            (62, id("own"), Some(63), Some(again)),
            (63, id("own"), None, None),
            (64, id("own"), None, None),
        ];
        let at = |seconds| start + Duration::from_secs(seconds);
        for (now, answer, ask, why) in steps {
            let said = range.judge(answer, Some(&retired), at(now));
            assert_eq!(range.ask_at, ask.map(at), "{answer:?}");
            assert_eq!(said.is_some(), why.is_some(), "{said:?}");
            assert!(said.unwrap_or("").contains(why.unwrap_or("")), "{said:?}");
        }
    }

    /// Another id given for the topic holds for each of its ranges, also one
    /// handed back later, and every partition of it is named as waiting.
    #[tokio::test]
    async fn a_range_handed_back_after_another_id_waits_like_the_others() {
        let given = |id: &str| Ok(HashMap::from([("t".to_owned(), Some(id.to_owned()))]));
        let topics = ["t".to_owned()];
        let mut src = source_of_a_recreated_topic();
        for partition in 0..3 {
            src.start_at_beginning(&tp("t", partition), 0);
        }
        let of = |partition| offsets_in(partition, Some("inc-2"), 5, 5);
        src.replay_from_marker(&of(0)).await.unwrap();
        src.judge_handed_back(&topics, &given("inc-3"));
        for result in src.replay_from_markers(&[of(0), of(1)]).await {
            result.unwrap();
        }
        src.judge_handed_back(&topics, &given("inc-2"));
        assert_eq!(src.partitions_waiting(), ["t[0]", "t[1]"]);
        for range in src.handed_back.values_mut() {
            range.named = Named::Own;
        }
        src.judge_handed_back(&topics, &given("inc-2"));
        assert!(src.partitions_waiting().is_empty());
    }

    /// The way out the runbook gives for a broker that never names the topic
    /// again: a consumer group that was never used, with `earliest`. It is not
    /// asked about the old group's range, and reads the log from its start.
    #[tokio::test]
    async fn a_new_consumer_group_reads_a_range_that_waits_for_an_id() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for _ in 0..20 {
            let record = BaseRecord::<(), str>::to("t").partition(0);
            producer.send(record.payload("x")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let committed = |topic_id| LedgerResume {
            topic: "t",
            partition: 0,
            consumer_group: "vtop-engine",
            topic_id,
            end_offset: 9,
            newest_end: Some(9),
        };
        let mut new_group = cfg.clone();
        new_group.consumer_group = "never-used".into();
        // The mock does not answer when it is asked for ids. A broker before
        // Kafka 2.8 answers, and gives none.
        let runs = [(&cfg, 0), (&new_group, 20)];
        let runs = runs.map(|(cfg, expect)| [(cfg, expect, 0), (cfg, expect, 100)]);
        for (cfg, expect, answers) in runs.into_iter().flatten() {
            let mut src = KafkaSource::new(cfg.clone(), TelemetryFormat::Raw).unwrap();
            let no_id = HashMap::from([("t".to_owned(), None)]);
            src.scripted_ids.extend(vec![no_id; answers]);
            src.seed_committed_from_ledger([committed(Some("inc-1"))]);
            let range = offsets_of(Some("inc-1"), 10, 10);
            src.replay_from_marker(&range).await.unwrap();
            let mut read = Vec::new();
            for _ in 0..if expect == 0 { 5 } else { 30 } {
                let wait = Duration::from_secs(1);
                let report = src
                    .read_all_batch_candidates(std::slice::from_ref(&topic), 1000, 1 << 20, wait)
                    .await
                    .unwrap();
                for batch in report.outcomes.into_iter().flat_map(|o| o.result.unwrap()) {
                    read.push(batch.progress_start.clone());
                    assert_eq!(batch.records.len(), 20, "from the start of the log");
                }
                if !read.is_empty() {
                    break;
                }
            }
            assert_eq!(read.len(), usize::from(expect > 0), "{read:?}");
            assert_eq!(src.partitions_waiting().is_empty(), expect > 0);
        }
    }

    /// Everything read before the hand-back is to be read again, and what the
    /// engine bounds; a range that waits is not forgotten for a later one. A
    /// topic known to be another one drops them all.
    #[tokio::test]
    async fn a_partition_is_asked_about_until_all_that_was_handed_back_is_read_again() {
        let mut src = source_of_a_recreated_topic();
        src.start_at_beginning(&tp("t", 0), 0);
        src.cursors.get_mut(&tp("t", 0)).unwrap().last_read_offset = Some(29);
        let of = |start, end| offsets_of(Some("inc-2"), start, end);
        src.replay_from_marker(&of(10, 10)).await.unwrap();
        assert_eq!(src.handed_back[&tp("t", 0)].through, 29);
        src.replay_from_marker(&of(5, 5)).await.unwrap();
        assert_eq!(src.handed_back[&tp("t", 0)].through, 29);
        let window = crate::base::ReplayRange {
            start: of(20, 20),
            end: of(20, 39),
        };
        assert_eq!(src.bound_replays(&[window]), vec![true]);
        assert_eq!(src.handed_back[&tp("t", 0)].through, 39);

        let now = Instant::now();
        let new = HashMap::from([("t".into(), Some("inc-3".to_owned()))]);
        src.take_topic_ids(&["t".into()], new, now);
        assert!(src.handed_back.is_empty());
    }

    /// A restart has no in-memory read head. The failed range needs its
    /// topic checked even when it is too large to rebuild as one window.
    #[tokio::test]
    async fn a_replay_without_a_cut_keeps_its_topic_guard_through_the_last_offset() {
        let mut src = source_of_a_recreated_topic();
        let key = tp("t", 0);
        src.start_at_beginning(&key, 0);
        let start = offsets_of(Some("inc-2"), 0, 0);
        src.replay_from_marker(&start).await.unwrap();
        src.guard_replay_through(&offsets_of(Some("inc-2"), 0, 49));
        src.guard_replay_through(&offsets_of(Some("inc-2"), 0, 9));
        src.guard_replay_through(&offsets_of(Some("inc-1"), 0, 79));
        let mut other = offsets_of(Some("inc-2"), 0, 99);
        if let ProgressMarker::Kafka { consumer_group, .. } = &mut other {
            *consumer_group = "other".into();
        }
        src.guard_replay_through(&other);
        assert_eq!(src.handed_back[&key].through, 49);
        assert!(src.cuts.is_empty());
    }

    /// With a broker that gives no topic ids (librdkafka's mock), a range that
    /// was read under one is not read: neither when the broker has not said
    /// yet that the topic is the same, nor kept when it stops saying so after
    /// the read. The other partition is read, and the range stays to be read.
    #[tokio::test]
    async fn a_range_handed_back_is_not_kept_without_the_topics_id() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 2, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for i in 0..100 {
            let record = BaseRecord::<(), str>::to("t").partition(i % 2);
            producer.send(record.payload("x")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();

        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        src.topic_ids.ids.insert("t".into(), Some("inc-1".into()));
        src.topic_ids.asked = Some(Instant::now());
        for partition in 0..2 {
            src.start_at_beginning(&tp("t", partition), 0);
        }
        // The failed read took offsets 10 to 19. Without a prior read the
        // partition is still pinned at 0, and a rewind cannot advance it.
        src.cursors.get_mut(&tp("t", 0)).unwrap().last_read_offset = Some(19);
        let range = offsets_of(Some("inc-1"), 10, 10);
        src.replay_from_marker(&range).await.unwrap();
        assert_eq!(src.position(&tp("t", 0)), Some(10));
        assert_eq!(src.handed_back[&tp("t", 0)].through, 19);
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let mut read = BTreeMap::<i32, usize>::new();
        for asked_before in [false, true] {
            if asked_before {
                // The broker had said so when the pass began.
                src.handed_back.get_mut(&tp("t", 0)).unwrap().ask_at = None;
            }
            for _ in 0..if asked_before { 30 } else { 5 } {
                let wait = Duration::from_secs(1);
                let report = src
                    .read_all_batch_candidates(std::slice::from_ref(&topic), 1000, 1 << 20, wait)
                    .await
                    .unwrap();
                let productive = report.productive_ms;
                for batch in report.outcomes.into_iter().flat_map(|o| o.result.unwrap()) {
                    let ProgressMarker::Kafka { partition, .. } = &batch.progress_start else {
                        panic!("{:?}", batch.progress_start);
                    };
                    *read.entry(*partition).or_default() += batch.records.len();
                }
                if asked_before {
                    assert_eq!(productive, 0, "nothing was kept");
                    if src.handed_back[&tp("t", 0)].ask_at.is_some() {
                        break;
                    }
                }
            }
            let held = &src.handed_back[&tp("t", 0)];
            assert!(held.ask_at.is_some_and(|at| at > Instant::now()));
            assert_eq!(src.assigned.contains(&tp("t", 0)), asked_before);
            assert_eq!(src.position(&tp("t", 0)), Some(10));
        }
        assert_eq!(read, BTreeMap::from([(1, 50)]));
    }

    /// Three partitions wait for their logs to be asked: one's leader answers,
    /// one has no leader, one's leader does not answer. The first is read at
    /// once. The others are left out, with the time they have waited, and read
    /// on from the ledger's position when their leaders are back. One call for
    /// all three fails as a whole, and the first would not be read either.
    #[tokio::test]
    async fn a_partition_whose_leader_is_away_does_not_hold_up_the_others() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(2).unwrap();
        cluster.create_topic("t", 3, 1).unwrap();
        // The leader that does not answer is asked before the one that does.
        for (partition, broker) in [(0, 2), (1, 2), (2, 1)] {
            cluster
                .partition_leader("t", partition, Some(broker))
                .unwrap();
        }
        let mut cfg = cfg();
        // Only the one that answers: the source hears of the other from it, and
        // connects to it only to ask it as a leader.
        let servers = cluster.bootstrap_servers();
        cfg.bootstrap_servers = vec![servers.split(',').nth(1).unwrap().to_owned()];
        cfg.auto_offset_reset = "latest".into();
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for partition in 0..3 {
            for _ in 0..50 {
                let record = BaseRecord::<(), str>::to("t");
                producer
                    .send(record.partition(partition).payload("x"))
                    .unwrap();
            }
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        cluster.partition_leader("t", 1, None).unwrap();
        cluster
            .broker_round_trip_time(1, Duration::from_secs(60))
            .unwrap();

        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        let rows = (0..3).map(|p| answer("t", p, "vtop-engine", None, 29, Some(29)));
        let own = src.resume_points(rows);
        src.place_by_ledger(own, &HashMap::new());

        // The one that hangs does not use up the time of the next: every
        // partition has an answer, if only why there is none.
        let all: Vec<(String, i32)> = (0..3).map(|p| tp("t", p)).collect();
        let answers = src.ask_leaders(&all, Offset::End);
        let asked: Vec<&(String, i32)> = answers.iter().map(|(key, _)| key).collect();
        assert_eq!(asked, all.iter().collect::<Vec<_>>());
        assert!(
            answers[1].1.is_err() && answers[2].1.is_err(),
            "{answers:?}"
        );

        /// The first offset read of each partition in one pass.
        async fn pass(src: &mut KafkaSource) -> BTreeMap<i32, i64> {
            let topic = DiscoveredSource {
                source_type: SourceType::Kafka,
                source_name: "t".into(),
                format: TelemetryFormat::Raw,
            };
            let wait = Duration::from_secs(1);
            let report = src
                .read_all_batch_candidates(std::slice::from_ref(&topic), 1000, 1 << 20, wait)
                .await;
            let report = match report {
                Ok(report) => report,
                // The connection to the broker that does not answer was given
                // up in a pass that delivered nothing. The next pass goes on.
                Err(e) if e.to_string().contains("BrokerTransportFailure") => {
                    return BTreeMap::new();
                }
                Err(e) => panic!("{e}"),
            };
            let reads = report.outcomes.into_iter().flat_map(|o| o.result.unwrap());
            let reads = reads.filter(|read| !read.is_empty());
            reads
                .map(|read| match read.progress_start {
                    ProgressMarker::Kafka {
                        partition,
                        start_offset,
                        ..
                    } => (partition, start_offset),
                    other => panic!("{other:?}"),
                })
                .collect()
        }
        let mut read = BTreeMap::new();
        for _ in 0..60 {
            for (partition, from) in pass(&mut src).await {
                read.entry(partition).or_insert(from);
            }
            if !read.is_empty() {
                break;
            }
        }
        assert_eq!(read, BTreeMap::from([(0, 30)]), "the one with a leader");
        let away = [tp("t", 1), tp("t", 2)];
        let left_out: Vec<LeftOut> = away.iter().map(|key| src.born_deferred[key]).collect();
        assert_eq!(src.born_deferred.len(), 2);

        // Asked again in vain: they have waited since the first time.
        let ask_now = |src: &mut KafkaSource| {
            let now = Instant::now();
            src.born_deferred.values_mut().for_each(|o| o.again = now);
        };
        ask_now(&mut src);
        pass(&mut src).await;
        for (key, before) in away.iter().zip(&left_out) {
            let out = src.born_deferred[key];
            assert_eq!(out.since, before.since, "{key:?}");
            assert!(out.again > before.again, "{key:?} was asked for again");
        }

        cluster.partition_leader("t", 1, Some(2)).unwrap();
        cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
        for _ in 0..60 {
            if read.len() == 3 {
                break;
            }
            ask_now(&mut src);
            for (partition, from) in pass(&mut src).await {
                read.entry(partition).or_insert(from);
            }
        }
        assert_eq!(read, BTreeMap::from([(0, 30), (1, 30), (2, 30)]));
        assert!(src.born_deferred.is_empty() && src.unproven.is_empty());
    }

    /// Every way a start can go: what the ledger holds of a partition (rows of
    /// the topic as it is, of the one before, without an id, and which is the
    /// newest), beside a second partition of its own kinds and a third the
    /// ledger does not name; a range handed back, of each kind; the topic's id
    /// known at the start or given later, with records read before it came or
    /// none; what the broker says of the group's offset; both reset policies.
    /// Then ten records that were read and not archived, handed back; and a
    /// second start, on what the first one left.
    ///
    /// The topic is `inc-2`, and each of its partitions holds 0 to 199, or 0 to
    /// 49: rows without an id are then of the log before. Rows of
    /// it are archived up to 19, the old topic's up to 79, those without an id
    /// up to 99. Once anything names `inc-1`, the ones without an id can be of
    /// either topic, so nothing may start above what `inc-2` has committed.
    ///
    /// Not judged, because it is what `latest` asks for: where a partition
    /// starts that no row names, in a topic nothing shows to be recreated. Nor
    /// one whose log ends below an offset that the group has there too: it is
    /// not held against the log.
    #[tokio::test]
    async fn no_start_goes_past_a_record_that_is_not_archived() {
        type Row = (Option<&'static str>, i64);
        const NOW: Row = (Some("inc-2"), 19);
        const OLD: Row = (Some("inc-1"), 79);
        const BARE: Row = (None, 99);
        // The newest row is the last.
        const ONE: [&[Row]; 13] = [
            &[],
            &[NOW],
            &[OLD],
            &[BARE],
            &[OLD, NOW],
            &[NOW, OLD],
            &[BARE, NOW],
            &[NOW, BARE],
            &[BARE, OLD],
            &[OLD, BARE],
            &[BARE, OLD, NOW],
            &[BARE, NOW, OLD],
            &[OLD, NOW, BARE],
        ];
        let groups = [Group::Same, Group::Above, Group::Gone, Group::NotAnswered];
        let mut cells = Vec::new();
        for zero in ONE {
            for one in &ONE[..4] {
                for back in [None, Some(NOW.0), Some(OLD.0), Some(BARE.0)] {
                    for (late, reads) in [(false, false), (true, false), (true, true)] {
                        for policy in ["earliest", "latest"] {
                            for group in groups {
                                for ends in [200, 50] {
                                    let (one, how) = (*one, (late, reads));
                                    cells.push((zero, one, back, how, policy, group, ends));
                                }
                            }
                        }
                    }
                }
            }
        }
        let at_offset = |start: Start, policy: &str, ends: i64| match start {
            Start::Beginning => 0,
            Start::At(at) if at <= ends => at,
            Start::At(_) | Start::Reset if policy == "latest" => ends,
            Start::At(_) | Start::Reset => 0,
        };
        let (mut skips, mut again, mut lost) = (Vec::new(), Vec::new(), Vec::new());
        for cell in &cells {
            let &(zero, one, back, (late, reads), policy, group, ends) = cell;
            let recreated = back == Some(OLD.0) || zero.contains(&OLD) || one.contains(&OLD);
            let of = |partition: i32, rows: &'static [Row]| {
                rows.iter().enumerate().map(move |(n, &(id, end))| {
                    (partition, id, end, (n + 1 == rows.len()).then_some(end))
                })
            };
            let rows: Vec<_> = of(0, zero).chain(of(1, one)).collect();
            let mut src = started(policy, (!late).then_some("inc-2"), &rows, group);
            for partition in [0, 1, 2] {
                src.group_at_first_rewind.insert(tp("t", partition), None);
            }
            if let Some(id) = back {
                // After the last range of its topic; one without an id that
                // can be the old topic's lies past everything.
                let after =
                    |rows: &mut dyn Iterator<Item = &Row>| rows.map(|(_, end)| end + 1).max();
                let start = if recreated && id == NOW.0 {
                    after(&mut zero.iter().filter(|row| **row == NOW)).unwrap_or(0)
                } else {
                    let none = if recreated { 40 } else { 0 };
                    after(&mut zero.iter()).unwrap_or(none)
                };
                let _ = src
                    .replay_from_marker(&offsets_of(id, start, start + 9))
                    .await;
            }
            src.partitions.observe("t", &[0, 1, 2], Instant::now());
            src.partitions.initial_pass_done(["t"].into_iter());
            // The first pass, where every leader answers.
            for key in src.unproven.clone() {
                src.position_in_log(&key, ends);
            }
            if late {
                for key in src.from_beginning.clone() {
                    src.start_at_beginning(&key, 0);
                }
            }
            let mut before = [Start::Reset; 3];
            if late {
                for partition in [0, 1, 2] {
                    let cur = src.cursors.entry(tp("t", partition)).or_default();
                    let from = match cur.committed_offset {
                        Some(at) => at,
                        None if policy == "latest" => ends,
                        None => 0,
                    };
                    if reads {
                        cur.last_read_offset = Some(from + 9);
                    }
                    before[partition as usize] = start_of(&src, partition);
                }
                broker_says(&mut src, "inc-2");
            }
            let mut left = Vec::new();
            for (partition, rows) in [(0, zero), (1, one), (2, &[][..])] {
                let archived = if rows.contains(&BARE) && !recreated && ends == 200 {
                    100
                } else if rows.contains(&NOW) {
                    20
                } else {
                    0
                };
                let start = start_of(&src, partition);
                let from = at_offset(start, policy, ends);
                // What was read since the start is not skipped.
                let read = if late && reads { 10 } else { 0 };
                let follows_policy = !recreated && rows.is_empty();
                let not_held_against_the_log = matches!(start, Start::At(at) if at > ends)
                    && matches!(group, Group::Same | Group::Above);
                let judged = !follows_policy && !not_held_against_the_log;
                if from > archived + read && judged {
                    skips.push(format!("{cell:?}: partition {partition}: {start:?}"));
                }
                // Archived records are read again where the group's offset is
                // gone and the policy is `earliest`, where nothing tells
                // whose the rows are, and otherwise not. Where rows of the
                // topic's id are, those without one do not count.
                let floor = if rows.contains(&NOW) { 20 } else { archived };
                let no_id = rows.iter().all(|row| *row == BARE);
                let asked = policy == "earliest"
                    && (group == Group::Gone || group == Group::NotAnswered && no_id);
                // A log that ends below the ledger's offset is read whole.
                let other_log = rows.iter().any(|(_, end)| *end >= ends);
                if from < floor && !asked && !other_log {
                    again.push(format!("{cell:?}: partition {partition}: {start:?}"));
                }
                // A topic that is read where it should be goes on there: the
                // id alone moves nothing.
                if late && !recreated {
                    let was = before[partition as usize];
                    assert_eq!(start, was, "{cell:?}: partition {partition}");
                }
                // It archives ten records more, and stops.
                let kept = of(partition, rows).filter(|(_, id, ..)| *id != NOW.0);
                left.extend(kept.map(|(partition, id, end, _)| (partition, id, end, None)));
                left.push((partition, NOW.0, from + 9, Some(from + 9)));
            }
            // Ten records are read from there and their upload fails.
            for partition in [0, 1, 2] {
                let key = tp("t", partition);
                let start = start_of(&src, partition);
                let from = at_offset(start, policy, ends);
                if start == Start::Beginning {
                    src.start_at_beginning(&key, 0);
                }
                src.switching.remove("t");
                src.cursors.entry(key.clone()).or_default().last_read_offset = Some(from + 9);
                for id in [None, NOW.0] {
                    let read = offsets_in(partition, id, from, from + 9);
                    src.replay_from_marker(&read).await.unwrap();
                }
                let back_at = src.position(&key).unwrap();
                let held_by_the_group = matches!(start, Start::At(at) if at > ends)
                    && matches!(group, Group::Same | Group::Above);
                if back_at > from && !held_by_the_group {
                    lost.push(format!(
                        "{cell:?}: partition {partition}: {from}, {back_at}"
                    ));
                }
            }
            for id in [Some("inc-2"), None] {
                for policy in ["earliest", "latest"] {
                    let mut second = started(policy, id, &left, Group::Same);
                    second.partitions.observe("t", &[0, 1, 2], Instant::now());
                    second.partitions.initial_pass_done(["t"].into_iter());
                    broker_says(&mut second, "inc-2");
                    for (partition, _, end, _) in left.iter().filter(|row| row.3.is_some()) {
                        let start = start_of(&second, *partition);
                        assert_eq!(start, Start::At(end + 1), "{cell:?}: second start, {id:?}");
                    }
                }
            }
        }
        for (what, found) in [
            ("skip", skips),
            ("read again", again),
            ("do not go back to", lost),
        ] {
            assert!(
                found.is_empty(),
                "{} of {} starts {what} records:\n{}",
                found.len(),
                cells.len(),
                found[..found.len().min(40)].join("\n")
            );
        }
    }

    /// Recreated twice in quick succession: a broker that lags names the
    /// second topic after another one named the third. The third is not
    /// refused for good, or the topic would not be read until a restart.
    #[test]
    fn an_id_taken_for_an_older_one_is_accepted_when_it_is_given_again() {
        let mut src = source_of_a_recreated_topic();
        src.topic_ids.ids.clear();
        for id in ["inc-1", "inc-3", "inc-2", "inc-3"] {
            broker_says(&mut src, id);
        }
        assert_eq!(src.topic_id_of("t").as_deref(), Some("inc-2"), "once");
        let lines = broker_says(&mut src, "inc-3");
        let said = one_line(&lines, "do not agree on the id");
        assert!(said.starts_with("WARN"), "{said}");
        assert_eq!(src.topic_id_of("t").as_deref(), Some("inc-3"));
        assert!(src.switching.contains_key("t"), "from its beginning");
    }

    /// The worst a broker cut off from its controller can do while the topic is
    /// read: it always gives the id that is not held, once a minute, for a
    /// week. Every return of an id is a second read of the whole topic, so it
    /// takes twice as long each time. A broker that is asked in turn with a
    /// good one changes nothing at all.
    #[test]
    fn brokers_that_disagree_cannot_make_the_topic_be_read_again_and_again() {
        let topics = ["t".to_string()];
        let said = |id: &str| HashMap::from([(topics[0].clone(), Some(id.to_string()))]);
        let t0 = Instant::now();
        let held_by_a_broker_that_lags = || {
            let mut ids = TopicIds::default();
            for id in ["inc-1", "inc-2"] {
                ids.record(&topics, said(id), t0, |_| false);
            }
            ids
        };
        let (day, week) = (24 * 60, 7 * 24 * 60);

        let mut ids = held_by_a_broker_that_lags();
        let mut returns = Vec::new();
        for minute in 1..=week {
            let other = match ids.current("t") {
                Some("inc-2") => "inc-1",
                _ => "inc-2",
            };
            let now = t0 + TOPIC_ID_REFRESH * minute;
            for change in ids.record(&topics, said(other), now, |_| false) {
                assert!(change.again, "{change:?}");
                returns.push(minute);
            }
            // Asked again at once (a sign of a recreated topic does that):
            // the same answer does not count twice.
            assert!(ids
                .record(&topics, said(other), now + PASS, |_| false)
                .is_empty());
        }
        assert_eq!(returns[..3], [5, 15, 35]);
        let in_a_day = returns.iter().filter(|at| **at <= day).count();
        assert_eq!((in_a_day, returns.len()), (8, 10), "{returns:?}");

        let mut ids = held_by_a_broker_that_lags();
        for minute in 1..=day {
            let id = if minute % 2 == 0 { "inc-1" } else { "inc-2" };
            let now = t0 + TOPIC_ID_REFRESH * minute;
            assert!(ids.record(&topics, said(id), now, |_| false).is_empty());
        }
        assert_eq!(ids.current("t"), Some("inc-2"));

        // Each ask reaches one of the two by chance, for a week, with the
        // steps of a switch: asked every ten seconds, and read again once the
        // held id is confirmed.
        let mut ids = held_by_a_broker_that_lags();
        let (mut now, mut switching_since, mut reads) = (t0, None, 0);
        let mut chance = 1_u64;
        while now < t0 + TOPIC_ID_REFRESH * week {
            now += if switching_since.is_some() {
                STALL_CHECK_INTERVAL
            } else {
                TOPIC_ID_REFRESH
            };
            chance = chance
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let id = if chance >> 63 == 0 { "inc-1" } else { "inc-2" };
            let changed = ids.record(&topics, said(id), now, |_| switching_since.is_some());
            if !changed.is_empty() {
                switching_since.get_or_insert(now);
            } else if ids.current("t") == Some(id) && switching_since.is_some() {
                let since: Instant = switching_since.take().unwrap();
                assert!(now - since < TOPIC_ID_REFRESH * 5, "not read for long");
                reads += 1;
            }
        }
        assert!((1..=10).contains(&reads), "{reads} reads in a week");
    }

    /// The count of returns is not kept for ever: after a day in which no
    /// broker named an old id, the right one needs five answers again and not
    /// the forty it needed after three returns. The first answer of each count
    /// is said once, with what it leads to.
    #[test]
    fn after_a_quiet_day_an_id_needs_five_answers_again_and_the_count_is_said() {
        let topics = ["t".to_string()];
        let mut src = source_of_a_recreated_topic();
        src.topic_ids
            .retired
            .insert("t".into(), ["inc-1".to_string()].into());
        src.topic_ids.given_again.insert(
            "t".into(),
            GivenAgain {
                id: "inc-1".into(),
                answers: 0,
                counted: Instant::now(),
                last: Instant::now(),
                returns: 3,
                said: false,
            },
        );
        let mut now = Instant::now();
        let mut given = |src: &mut KafkaSource, times: u32, id: &str| {
            let mut said = Vec::new();
            for _ in 0..times {
                now += TOPIC_ID_REFRESH;
                let answers = HashMap::from([(topics[0].clone(), Some(id.to_string()))]);
                said.extend(logged(|| src.take_topic_ids(&topics, answers, now)).1);
            }
            said
        };
        let lines = given(&mut src, 39, "inc-1");
        let said = one_line(&lines, "takes for an older topic's");
        assert!(
            said.starts_with("WARN") && said.contains("answers_needed=40"),
            "{said}"
        );
        assert_eq!(src.topic_id_of("t").as_deref(), Some("inc-2"), "39 of 40");
        // A day of the id that is held, then the other again.
        assert!(given(&mut src, 24 * 60, "inc-2").is_empty());
        let lines = given(&mut src, 4, "inc-1");
        assert!(one_line(&lines, "takes for an older topic's").contains("answers_needed=5"));
        assert_eq!(src.topic_id_of("t").as_deref(), Some("inc-2"));
        given(&mut src, 1, "inc-1");
        assert_eq!(src.topic_id_of("t").as_deref(), Some("inc-1"));
    }

    /// Every position held for the old topic goes when the change is found,
    /// of every partition of it and of no other topic. A window being read
    /// again is refused, so the engine does not wait for it.
    #[test]
    fn a_found_change_drops_every_position_of_that_topic_only() {
        let mut src = source_of_a_recreated_topic();
        for key in [tp("t", 0), tp("t", 1), tp("other", 0)] {
            src.known_committed.insert(key.clone(), 60);
            src.group_at_first_rewind.insert(key.clone(), Some(60));
            src.cursors.entry(key.clone()).or_default().last_read_offset = Some(79);
            src.delivered.insert(key.clone(), 80);
            src.cuts.insert(key, BTreeMap::from([(69, 60)]));
        }
        let ((), lines) = logged(|| {
            src.topic_recreated(&recreated("t", "inc-1", "inc-2"), Instant::now());
        });
        let said = one_line(&lines, "was deleted and recreated");
        assert!(
            said.starts_with("WARN") && said.contains("was=inc-1") && said.contains("now=inc-2"),
            "{said}"
        );
        for held in [
            src.known_committed.keys().cloned().collect::<Vec<_>>(),
            src.group_at_first_rewind.keys().cloned().collect(),
            src.cursors.keys().cloned().collect(),
            src.delivered.keys().cloned().collect(),
            src.cuts.keys().cloned().collect(),
        ] {
            assert_eq!(held, vec![tp("other", 0)]);
        }
        assert!(src.switching.contains_key("t"));
        let mut refused: Vec<_> = src
            .take_refused_cuts()
            .into_iter()
            .map(|cut| (cut.path, cut.partition, cut.start, cut.end))
            .collect();
        refused.sort();
        assert_eq!(
            refused,
            vec![
                ("t".to_string(), Some(0), 60, 70),
                ("t".to_string(), Some(1), 60, 70)
            ]
        );
    }

    /// While the brokers cannot confirm the new topic it is not read, and it
    /// is not forgotten either: said once, asked again later.
    #[test]
    fn a_recreated_topic_waits_until_the_broker_confirms_it() {
        let mut src = source_of_a_recreated_topic();
        let found = Instant::now();
        src.topic_recreated(&recreated("t", "inc-1", "inc-2"), found);
        let topics = ["t".to_string()];
        src.finish_switches(&topics);
        assert!(
            src.consumer.is_none() && src.from_beginning.is_empty(),
            "asked before the brokers had time to learn of the new topic"
        );
        src.switching.get_mut("t").unwrap().ready_at = found;
        let ((), lines) = logged(|| src.finish_switches(&topics));
        let waits = one_line(&lines, "is not read yet");
        assert!(waits.starts_with("WARN"), "{waits}");
        assert!(src.from_beginning.is_empty());
        assert!(src.switching["t"].ready_at > Instant::now(), "backed off");
    }

    /// The ledger holds ranges of another id only: the topic was recreated
    /// while the engine was down. It is read from its beginning, not from the
    /// group's offset, which an engine that had not found the change yet left
    /// at the old log's position. The broker is not even asked for it.
    #[test]
    fn a_topic_recreated_while_stopped_is_read_from_its_beginning() {
        let mut src = source_of_a_recreated_topic();
        src.recreated.clear();
        let ((), lines) = logged(|| {
            src.seed_committed_from_ledger([
                answer("t", 0, "vtop-engine", Some("inc-1"), 59, Some(59)),
                answer("t", 1, "vtop-engine", Some("inc-1"), 9, Some(9)),
            ]);
        });
        assert_eq!(
            src.from_beginning,
            HashSet::from([tp("t", 0), tp("t", 1)]),
            "both partitions"
        );
        assert!(src.known_committed.is_empty() && src.consumer.is_none());
        assert!(src.recreated.contains("t"), "no rewind uses the group");
        let said = one_line(&lines, "was deleted and recreated");
        assert!(said.contains("partitions=[0, 1]"), "once: {said}");
        // A partition the ledger knows nothing of has records nobody read:
        // it counts as born, or `latest` would start it at the end.
        src.partitions.observe("t", &[0, 1, 2], Instant::now());
        assert!(src.partitions.is_born(&tp("t", 2)));
    }

    /// The beginning is a concrete position: a stall, a renewed assignment
    /// and a rewind return to it, never to the group's offset.
    #[tokio::test]
    async fn the_beginning_of_a_recreated_topic_is_a_position_of_its_own() {
        let mut src = source_of_a_recreated_topic();
        src.from_beginning.insert(tp("t", 0));
        src.group_at.insert(tp("t", 0), 60);
        src.start_at_beginning(&tp("t", 0), 3);
        assert!(src.from_beginning.is_empty() && src.group_at.is_empty());
        let of_new = offsets_of(Some("inc-2"), 3, 12);
        assert_eq!(src.read_position(&of_new), Some(3));
        src.replay_from_marker(&of_new).await.unwrap();
        assert_eq!(src.read_position(&of_new), Some(3));
        // A range above it does not take the partition past what is unread.
        src.replay_from_marker(&offsets_of(Some("inc-2"), 40, 49))
            .await
            .unwrap();
        assert_eq!(src.read_position(&of_new), Some(3));
        assert!(src.consumer.is_none(), "the group's offset was asked for");
    }

    /// A list that shrank or came back makes the ask for the topic's id due
    /// at once: every record read until then is read at the old position.
    #[test]
    fn a_partition_list_of_a_recreated_topic_makes_the_id_ask_due() {
        let mut cache = PartitionCache::default();
        let t0 = Instant::now();
        cache.observe("grew", &[0], t0);
        cache.observe("grew", &[0, 1], t0 + PASS);
        assert!(cache.suspects.is_empty(), "Kafka adds partitions");
        cache.observe("shrank", &[0, 1], t0);
        cache.observe("shrank", &[0], t0 + PASS);
        cache.observe("back", &[0], t0);
        cache.observe("back", &[], t0 + PASS);
        cache.observe("back", &[0], t0 + PASS * 2);
        assert_eq!(
            cache.suspects,
            HashSet::from(["shrank".to_string(), "back".to_string()])
        );
    }

    /// A partition that cannot be sought is given up on by the assignment,
    /// not by the pass: the error is the pass's, and where the partitions
    /// before it were moved is kept.
    #[test]
    fn a_seek_moves_only_what_diverged_and_names_the_one_that_failed() {
        let mut delivered = HashMap::from([(tp("a", 0), 5), (tp("b", 0), 7)]);
        let desired = [
            ("a".to_string(), 0, Offset::Offset(5)),
            ("b".to_string(), 0, Offset::Offset(2)),
            ("c".to_string(), 0, Offset::Stored),
            ("d".to_string(), 1, Offset::Offset(9)),
        ];
        let mut asked = Vec::new();
        let failed = seek_diverged(&desired, &mut delivered, |topic, p, off| {
            asked.push((topic.to_string(), p, off));
            if topic == "d" {
                return Err(KafkaError::Seek("Local: Erroneous state".into()));
            }
            Ok(())
        })
        .unwrap_err()
        .to_string();
        assert!(failed.contains("seek d-1"), "{failed}");
        assert_eq!(
            asked,
            vec![
                ("b".to_string(), 0, Offset::Offset(2)),
                ("d".to_string(), 1, Offset::Offset(9))
            ]
        );
        assert_eq!(
            delivered,
            HashMap::from([(tp("a", 0), 5), (tp("b", 0), 2)]),
            "a failed seek is not recorded as done"
        );
    }

    fn cfg() -> KafkaSourceConfig {
        KafkaSourceConfig {
            enabled: true,
            bootstrap_servers: vec!["kafka:9092".into()],
            consumer_group: "vtop-engine".into(),
            topic_include_regex: ".*".into(),
            topic_exclude_regex: "^__.*".into(),
            auto_offset_reset: "earliest".into(),
            enable_auto_commit: false,
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password_env: None,
            ssl_ca_location: None,
            ssl_certificate_location: None,
            ssl_key_location: None,
            ssl_key_password_env: None,
        }
    }

    /// A probe that gets no answer leaves the partition assigned, and the next
    /// one can leave it out. If no other is read, nothing is assigned anew, and
    /// the partition was both assigned and left out: what retention removed was
    /// not counted, because the look asked for it twice. The pass after that has
    /// one of the two to read again.
    #[test]
    fn what_is_removed_is_counted_when_the_last_partition_is_left_out() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 2, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        // The broker keeps 5 MiB. Each record is a batch of its own.
        let large = "x".repeat(900_000);
        let write = |records: usize| {
            for _ in 0..records {
                let record = BaseRecord::<(), str>::to("t").partition(0);
                producer.send(record.payload(&large)).unwrap();
                producer.flush(Duration::from_secs(10)).unwrap();
            }
        };
        write(10);
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        let begins = |src: &mut KafkaSource| {
            let asked = src.consumer().unwrap();
            let ends = asked.fetch_watermarks("t", 0, Duration::from_secs(10));
            ends.unwrap().0
        };
        let low = begins(&mut src);
        assert!(low > 2, "precondition: the broker has removed records");

        let (both, now) = ([tp("t", 0), tp("t", 1)], Instant::now());
        src.assigned = both.to_vec();
        src.unreadable.suspect(&both, now);
        for (key, at) in both.iter().zip([1, 0]) {
            src.cursors.entry(key.clone()).or_default().committed_offset = Some(at);
            let broken = Probe::Unreadable("Bad message format".into());
            src.unreadable.tried(key, Offset::Offset(at), broken, now);
        }
        src.waiting.look(&both[0], Some(1), 0, 5, now);
        src.waiting.age(crate::waiting::NAMED_AFTER);

        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let counts = |src: &mut KafkaSource, expected: i64| {
            let (report, lines) = logged(|| {
                let wait = Duration::from_millis(10);
                let topics = std::slice::from_ref(&topic);
                runtime.block_on(src.read_all_batch_candidates(topics, 10, 1 << 20, wait))
            });
            let lost = report.unwrap().retention_lost;
            let lost: Vec<u64> = lost.iter().map(|of| of.records).collect();
            assert_eq!(lost, [expected as u64], "counted: {lines:?}");
            for wrong in ["partitions are still waiting", "did not answer"] {
                assert!(!lines.iter().any(|line| line.contains(wrong)), "{lines:?}");
            }
        };
        counts(&mut src, low - 1);
        assert_eq!(src.unreadable.left_out().count(), 2, "precondition");

        let readable = Probe::Readable;
        src.unreadable
            .tried(&both[1], Offset::Offset(0), readable, now);
        write(2);
        let further = begins(&mut src);
        assert!(further > low, "precondition");
        src.last_retention_check = None;
        counts(&mut src, further - low);
        assert_eq!(src.assigned, both[1..]);
        assert!(src.unreadable.leaves_out(&both[0]), "precondition");
    }

    /// Nothing was read of a partition yet, and the group has nothing of it.
    /// Retention removes records twice, before the next look and between a look
    /// and the first record. Under `latest` it is not known where the partition
    /// begins.
    #[test]
    fn what_retention_removes_before_the_first_record_is_counted() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        for reset in ["earliest", "latest"] {
            let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
            cluster.create_topic("t", 1, 1).unwrap();
            let mut cfg = cfg();
            cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
            cfg.auto_offset_reset = reset.into();
            let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
            // The broker keeps 5 MiB. Each record is a batch of its own.
            let large = "x".repeat(900_000);
            let write = |records: usize| {
                for _ in 0..records {
                    let record = BaseRecord::<(), str>::to("t").partition(0);
                    producer.send(record.payload(&large)).unwrap();
                    producer.flush(Duration::from_secs(10)).unwrap();
                }
            };
            write(1);
            let key = tp("t", 0);
            let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
            src.consumer().unwrap();
            src.assigned = vec![key.clone()];
            let look = |src: &mut KafkaSource| {
                src.last_retention_check = None;
                logged(|| src.report_retention_gaps()).1
            };
            let begins = |src: &KafkaSource| {
                let asked = src.consumer.as_ref().unwrap();
                let ends = asked.fetch_watermarks("t", 0, Duration::from_secs(10));
                ends.unwrap().0
            };
            // The group's coordinator can need a moment to come up.
            let answered = (0..50).any(|_| {
                look(&mut src);
                std::thread::sleep(Duration::from_millis(20));
                src.stored_at.contains_key(&key)
            });
            assert!(answered, "the group says that it has nothing");
            assert_eq!(begins(&src), 0);

            write(9);
            let low = begins(&src);
            assert!(low > 1, "precondition: the broker has removed records");
            let removed = "retention removed records this source had not read";
            let lines = look(&mut src);
            if reset == "latest" {
                assert!(!lines.iter().any(|line| line.contains(removed)));
                assert!(src.pending_lost.is_empty());
                continue;
            }
            let said = one_line(&lines, removed);
            let expected = format!("resuming_from=0 oldest_available={low} records_lost={low}");
            assert!(said.contains(&expected), "{said}");
            let lost = |src: &KafkaSource| src.pending_lost.get("t").copied().unwrap_or(0);
            assert_eq!(lost(&src), low as u64);
            look(&mut src);
            assert_eq!(lost(&src), low as u64, "counted once");

            write(2);
            let first = begins(&src);
            assert!(first > low + 1, "precondition");
            src.note_first(&key, first);
            src.settle_steps();
            assert_eq!(lost(&src), first as u64);

            // From the first record on this process has a position of its own.
            src.seen.insert(key.clone());
            write(2);
            look(&mut src);
            assert_eq!(lost(&src), first as u64);
        }
    }

    /// The group's coordinator is away at the first look, and retention removes
    /// records before it answers. They are counted then, from the start of the
    /// log at that first look on.
    #[test]
    fn what_retention_removes_before_the_group_answers_is_counted_later() {
        use rdkafka::mocking::MockCoordinator;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(2).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        cluster.partition_leader("t", 0, Some(1)).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let group = MockCoordinator::Group(cfg.consumer_group.clone());
        cluster.coordinator(group, 2).unwrap();
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        // The broker keeps 5 MiB. Each record is a batch of its own.
        let large = "x".repeat(900_000);
        let write = |records: usize| {
            for _ in 0..records {
                let record = BaseRecord::<(), str>::to("t").partition(0);
                producer.send(record.payload(&large)).unwrap();
                producer.flush(Duration::from_secs(10)).unwrap();
            }
        };
        write(1);
        let key = tp("t", 0);
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        src.consumer().unwrap();
        src.assigned = vec![key.clone()];
        let look = |src: &mut KafkaSource| {
            src.last_retention_check = None;
            src.report_retention_gaps();
        };
        cluster.broker_down(2).unwrap();
        // The leader can need a moment to be found.
        let is_kept = (0..5).any(|_| {
            look(&mut src);
            src.log_began.contains_key(&key)
        });
        assert!(is_kept, "the start of the log at the first look");
        assert!(!src.stored_at.contains_key(&key), "precondition: no answer");

        write(9);
        look(&mut src);
        assert!(!src.stored_at.contains_key(&key), "precondition: no answer");
        assert!(
            src.pending_lost.is_empty(),
            "the group can stand further on"
        );

        cluster.broker_up(2).unwrap();
        let answered = (0..50).any(|_| {
            look(&mut src);
            std::thread::sleep(Duration::from_millis(100));
            src.stored_at.contains_key(&key)
        });
        assert!(answered, "the group says that it has nothing");
        let asked = src.consumer.as_ref().unwrap();
        let (low, _) = asked
            .fetch_watermarks("t", 0, Duration::from_secs(10))
            .unwrap();
        assert!(low > 1, "precondition: the broker has removed records");
        let lost = src.pending_lost.get("t").copied();
        assert_eq!(lost, Some(low as u64), "from the first look on");
    }

    /// The group lost its offset, and what the ledger has is archived again from
    /// the start of the log. What retention removes of that is not lost. While the
    /// group does not answer, it can stand further on than the ledger: then
    /// nothing is compared.
    #[test]
    fn what_the_ledger_has_is_not_lost_when_the_group_forgot_it() {
        let key = tp("t", 0);
        for (answered, without_id) in [(true, false), (false, true)] {
            let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
            let own = ResumePoint {
                key: key.clone(),
                end: 99,
                without_id,
            };
            let nothing = answered.then(|| (key.clone(), None));
            src.place_by_ledger(vec![own], &nothing.into_iter().collect());
            assert_eq!(src.next_to_read(&key), None, "read as the reset says");
            assert_eq!(src.unread_from(&key), answered.then_some(100));
            src.stored_at.insert(key.clone(), Some(500));
            assert_eq!(src.unread_from(&key), None, "the group stands at 500");
            src.stored_at.insert(key.clone(), None);
            assert_eq!(src.unread_from(&key), Some(100), "it has nothing");
        }
    }

    /// The log of a topic that was deleted and created again begins anew, so
    /// what was known of the old one counts nothing in it.
    #[test]
    fn where_a_log_began_is_forgotten_with_its_topic() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        for topic in ["again", "gone", "stays"] {
            src.log_began.insert(tp(topic, 0), 7);
        }
        src.forget_partitions(&|key| key.0 == "again");
        src.prune_partition_cache(&["again".into(), "stays".into()]);
        assert_eq!(src.log_began, HashMap::from([(tp("stays", 0), 7)]));
    }

    /// Audit K5: a step is a loss up to where the log starts, and only once.
    /// Steps that compaction makes are none.
    #[test]
    fn a_step_over_offsets_is_counted_only_below_the_start_of_the_log() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        let ((), lines) = logged(|| {
            src.note_lost(&key, 100, 40);
            src.note_lost(&key, 10, 50);
            src.note_lost(&key, 10, 50);
        });
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 40)]));
    }

    /// Two steps in one pass are not settled in the order of their offsets, and
    /// a leader that did not answer settles one after the look has counted what
    /// came later.
    #[test]
    fn a_step_that_is_settled_late_is_counted_too() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        src.seen.insert(key.clone());
        for _ in 0..2 {
            src.settle_step(&key, 80, (60, 80));
            src.settle_step(&key, 80, (10, 50));
        }
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 60)]));
        src.note_lost(&key, 90, 100);
        src.settle_step(&key, 100, (80, 85));
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 75)]));
    }

    /// The marker at 10 was there when the read passed it. Retention removed it
    /// before the leader said where the log starts.
    #[test]
    fn a_marker_that_retention_removed_after_the_step_is_not_a_lost_record() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        src.seen.insert(key.clone());
        let ((), lines) = logged(|| {
            src.settle_step(&key, 12, (10, 11));
            src.settle_step(&key, 12, (10, 11));
        });
        one_line(&lines, "it can be the marker at the end of one");
        assert!(src.pending_lost.is_empty());
        // Where the log starts at the record that came, retention made the step.
        src.settle_step(&key, 21, (20, 21));
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 1)]));
        // More than one offset is never a marker alone.
        src.settle_step(&key, 90, (30, 50));
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 21)]));
    }

    /// Audit K8: a partition that is left out is not assigned any more, so
    /// nothing of it is delivered. What the group had at the start says nothing
    /// about how far it was read.
    #[test]
    fn a_partition_left_out_stands_where_it_was_left_out() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        src.stored_at.insert(key.clone(), Some(0));
        let now = Instant::now();
        src.unreadable.suspect(std::slice::from_ref(&key), now);
        let broken = Probe::Unreadable("Bad message format".into());
        src.unreadable
            .tried(&key, Offset::Offset(1_000), broken, now);
        assert_eq!(src.next_to_read(&key), Some(1_000));
        // Behind its last record is a marker that was read past.
        src.past_markers.insert(key.clone(), (1_000, 1_001));
        assert_eq!(src.next_to_read(&key), Some(1_001));
        assert_eq!(src.read_to(&key), None, "not by this assignment");
    }

    /// The ledger ends at the last record, so after a restart the marker
    /// behind it looks like one record that retention took. Said, not counted.
    /// Once the process has read the partition it knows what was there.
    #[test]
    fn one_offset_that_is_gone_at_a_start_is_said_and_not_counted() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let ((), lines) = logged(|| src.note_lost(&tp("t", 0), 10, 11));
        one_line(&lines, "it was the marker at the end of one");
        assert!(src.pending_lost.is_empty());
        src.seen.insert(tp("t", 1));
        let ((), lines) = logged(|| src.note_lost(&tp("t", 1), 10, 11));
        one_line(&lines, "retention removed records this source had not read");
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 1)]));
    }

    /// A partition can be assigned after the look, or its leader not answer it.
    /// The first record then came past the offset that was gone, and nothing
    /// said so.
    #[test]
    fn one_offset_before_the_first_record_is_said_when_no_look_saw_it() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        src.delivered.insert(key.clone(), 10);
        src.note_first(&key, 11);
        let due = src.stepped_over.due(Instant::now());
        assert_eq!(due, std::slice::from_ref(&key));
        // The record is taken in before the leader answers.
        src.seen.insert(key.clone());
        src.delivered.insert(key.clone(), 12);
        let ((), lines) = logged(|| src.settle_step(&key, 11, (10, 11)));
        one_line(&lines, "it was the marker at the end of one");
        assert!(src.pending_lost.is_empty());
        // From there on the process knows what it passed.
        src.note_first(&key, 13);
        src.settle_step(&key, 13, (12, 13));
        assert_eq!(src.pending_lost, BTreeMap::from([("t".to_owned(), 1)]));
    }

    /// Retention takes a segment of small transactions that was just read.
    #[test]
    fn many_steps_of_one_offset_are_one_line() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        let ((), lines) = logged(|| {
            for at in 0..100 {
                src.settle_step(&key, 1_000, (at * 2, at * 2 + 1));
            }
        });
        one_line(&lines, "it can be the marker at the end of one");
        assert!(src.pending_lost.is_empty());
    }

    #[test]
    fn steps_that_were_not_looked_at_are_said() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let settled = |not_kept| crate::stepped_over::Settled {
            key: tp("t", 0),
            start: 50,
            steps: Vec::new(),
            not_kept,
        };
        let ((), lines) = logged(|| src.say_steps_not_kept(&settled(0)));
        assert!(lines.is_empty(), "{lines:?}");
        let ((), lines) = logged(|| src.say_steps_not_kept(&settled(7)));
        let line = one_line(&lines, "The shortest steps were not looked at");
        assert!(line.contains("steps=7"), "{line}");
    }

    /// Where retention has passed a position, the client goes on at the oldest
    /// record that is left, under `latest` too.
    #[test]
    fn a_position_that_is_gone_is_never_read_on_from_the_end() {
        for (policy, client) in [
            ("earliest", "earliest"),
            ("latest", "earliest"),
            ("largest", "earliest"),
            ("end", "earliest"),
            ("error", "error"),
        ] {
            let mut c = cfg();
            c.auto_offset_reset = policy.into();
            let cc = build_client_config(&c).unwrap();
            assert_eq!(cc.get("auto.offset.reset"), Some(client), "{policy}");
            assert_eq!(cc.get("check.crcs"), Some("true"), "{policy}");
        }
    }

    /// Audit K12: the marker at the end of a transaction takes an offset and is
    /// never handed over. Past it, nothing is unread; after a seek back it is
    /// not taken for read.
    #[test]
    fn a_partition_is_read_to_past_the_marker_of_a_transaction() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        let key = tp("t", 0);
        assert_eq!(src.read_to(&key), None);
        src.delivered.insert(key.clone(), 10);
        assert_eq!(src.read_to(&key), Some(10));
        src.past_markers.insert(key.clone(), (10, 11));
        assert_eq!(src.read_to(&key), Some(11));
        src.delivered.insert(key.clone(), 5);
        assert_eq!(src.read_to(&key), Some(5));
        // Assigned where the group stands, and nothing has come yet.
        src.delivered.clear();
        src.stored_at.insert(key.clone(), Some(10));
        assert_eq!(
            (src.read_to(&key), src.next_to_read(&key)),
            (None, Some(11))
        );
    }

    /// What the client has read past does not wait, even if no record of it came:
    /// aborted ones, or the marker that is left of a transaction. Nor does
    /// anything once no partition is read any more.
    #[tokio::test]
    async fn what_the_client_is_past_does_not_wait() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for _ in 0..5 {
            let record = BaseRecord::<(), str>::to("t").partition(0);
            producer.send(record.payload("x")).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        let mut all = TopicPartitionList::new();
        all.add_partition_offset("t", 0, Offset::Beginning).unwrap();
        src.consumer().unwrap().assign(&all).unwrap();
        src.assigned = vec![tp("t", 0)];
        // Behind the adapter, which hears of no record.
        for (upto, waits) in [(3, "t[0] lag 2"), (5, "")] {
            let deadline = Instant::now() + Duration::from_secs(30);
            while positions(src.consumer().unwrap()).get(&tp("t", 0)) != Some(&upto) {
                assert!(Instant::now() < deadline, "the client is not at {upto}");
                let wait = Duration::from_millis(100);
                let _ = src.consumer().unwrap().poll(wait);
            }
            for _ in 0..2 {
                src.last_retention_check = None;
                src.report_retention_gaps();
                src.waiting.age(crate::waiting::NAMED_AFTER);
            }
            let found = src.waiting.too_long(Instant::now());
            assert_eq!(found.map_or(String::new(), |found| found.named), waits);
        }

        // The registry is of the whole process, and no other test gets there.
        let gauge = &vtop_core::telemetry::init()
            .unwrap()
            .kafka_longest_wait_seconds;
        gauge.set(1_000_000);
        let now = Instant::now();
        src.waiting.look(&tp("t", 0), Some(1), 0, 5, now);
        let wait = Duration::from_millis(10);
        let pass = src.read_all_batch_candidates(&[], 10, 1_000, wait);
        pass.await.unwrap();
        let later = now + crate::waiting::NAMED_AFTER;
        assert_eq!(src.waiting.too_long(later), None, "nothing is read");
        assert_ne!(gauge.get(), 1_000_000, "the gauge stands still");
    }

    /// The line comes once a minute, from the start of one look to the start of
    /// the next, and a wait counts from there too. With the time at which the
    /// brokers had answered, a look that is faster than the one before it would
    /// say nothing.
    #[test]
    fn a_slow_look_does_not_hold_the_next_line_back() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        let record = BaseRecord::<(), str>::to("t").partition(0);
        producer.send(record.payload("x")).unwrap();
        producer.flush(Duration::from_secs(10)).unwrap();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        src.consumer().unwrap();
        src.assigned = vec![tp("t", 0)];
        src.delivered.insert(tp("t", 0), 0);
        // The group's coordinator can need a moment to come up.
        src.report_retention_gaps();
        src.waiting.retain(|_| false);
        let slow = Duration::from_millis(400);
        cluster.broker_round_trip_time(1, slow).unwrap();
        for waited in [Duration::ZERO, crate::waiting::NAMED_AFTER] {
            src.waiting.age(waited);
            src.last_retention_check = None;
            let began = Instant::now();
            src.report_retention_gaps();
            let took = began.elapsed();
            // Not to the millisecond: librdkafka goes by the time of day on
            // macOS, which is corrected while it runs.
            assert!(took >= slow * 3 / 4, "the look has to be slow: {took:?}");
            let longest = src.waiting.longest(began + took);
            assert!(longest >= took - slow / 4, "{longest:?} of {took:?}");
            let said = src.warnings.last.get("waiting");
            assert_eq!(said.is_some(), !waited.is_zero());
            if let Some((at, _)) = said {
                let late = at.duration_since(began);
                assert!(late < slow / 4, "{late:?} after the look began");
            }
        }
    }

    /// The look for what retention removed also names the partitions that wait:
    /// one that was read up to 2 and one that nothing was committed of. Not the
    /// one that was read to its end, nor the empty one, nor the one that is left
    /// out. The client is left alone.
    #[test]
    fn partitions_that_wait_are_named_after_ten_minutes() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        for reset in ["earliest", "latest"] {
            let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
            cluster.create_topic("t", 5, 1).unwrap();
            let mut cfg = cfg();
            cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
            cfg.auto_offset_reset = reset.into();
            let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
            for partition in [0, 1, 2, 4] {
                for _ in 0..5 {
                    let record = BaseRecord::<(), str>::to("t").partition(partition);
                    producer.send(record.payload("x")).unwrap();
                }
            }
            producer.flush(Duration::from_secs(10)).unwrap();
            let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
            src.consumer().unwrap();
            src.assigned = (0..4).map(|partition| tp("t", partition)).collect();
            src.delivered.insert(tp("t", 0), 2);
            src.delivered.insert(tp("t", 2), 5);
            // Partition 4 waited before it was left out: it is not assigned any
            // more, and has a line of its own.
            let (left_out, now) = (tp("t", 4), Instant::now());
            src.unreadable.suspect(std::slice::from_ref(&left_out), now);
            let broken = Probe::Unreadable("Bad message format".into());
            src.unreadable
                .tried(&left_out, Offset::Offset(1), broken, now);
            assert_eq!(src.unreadable.left_out().count(), 1);
            src.waiting.look(&left_out, Some(0), 0, 5, now);
            let assignments = src.assignments;
            let look = |src: &mut KafkaSource| {
                src.last_retention_check = None;
                logged(|| src.report_retention_gaps()).1
            };
            let waits = "kafka partitions are still waiting";
            // The group's coordinator can need a moment to come up.
            let nothing_said = (0..50).all(|_| {
                let lines = look(&mut src);
                src.waiting.age(Duration::from_secs(1));
                std::thread::sleep(Duration::from_millis(20));
                !lines.iter().any(|line| line.contains(waits))
            });
            assert!(nothing_said, "they have waited for less than ten minutes");
            src.waiting.age(crate::waiting::NAMED_AFTER);
            let lines = look(&mut src);
            let said = one_line(&lines, waits);
            assert!(said.starts_with("WARN"), "{said}");
            // Under `latest` it is not known where a partition begins that the
            // group has nothing of: at the end, or where a start was committed.
            let named = match reset {
                "earliest" => "named=t[1] lag 5, t[0] lag 3 ",
                _ => "named=t[0] lag 3 ",
            };
            let either = named.replace("t[1] lag 5, t[0] lag 3", "t[0] lag 3, t[1] lag 5");
            assert!(said.contains(named) || said.contains(&either), "{said}");
            assert_eq!(src.assignments, assignments);

            // It had its turn.
            src.delivered.insert(tp("t", 0), 3);
            src.delivered.insert(tp("t", 1), 1);
            // So had this one, whose leader does not answer: it has none.
            let no_answer = tp("t", 9);
            src.assigned.push(no_answer.clone());
            src.delivered.insert(no_answer.clone(), 2);
            src.waiting.look(&no_answer, Some(1), 0, 5, Instant::now());
            src.waiting.age(crate::waiting::NAMED_AFTER);
            src.warnings.retain(|_| false);
            let lines = look(&mut src);
            assert!(!lines.iter().any(|line| line.contains(waits)), "{lines:?}");
        }
    }

    /// Audit K10: the look asked for each partition in turn, for 5 s each. With
    /// a broker that hangs and 20 partitions on it, the next look was due when
    /// one had ended.
    #[test]
    fn a_leader_that_hangs_does_not_hold_the_retention_look_up() {
        let cluster = rdkafka::mocking::MockCluster::new(2).unwrap();
        cluster.create_topic("t", 20, 1).unwrap();
        for partition in 0..20 {
            cluster.partition_leader("t", partition, Some(1)).unwrap();
        }
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        src.consumer().unwrap();
        for partition in 0..20 {
            src.assigned.push(tp("t", partition));
            src.delivered.insert(tp("t", partition), 0);
        }
        cluster
            .broker_round_trip_time(1, Duration::from_secs(60))
            .unwrap();
        let started = Instant::now();
        let ((), lines) = logged(|| src.report_retention_gaps());
        let took = started.elapsed();
        assert!(took < Duration::from_secs(20), "the look took {took:?}");
        let line = one_line(&lines, "it is not known whether retention has removed");
        assert!(line.contains("partitions=20"), "{line}");
        cluster.broker_round_trip_time(1, Duration::ZERO).unwrap();
    }

    /// Retention overtaking a cursor is measured against the broker's low
    /// watermark, and only when there is a cursor to overtake (#361).
    ///
    /// The commit rule protects records the engine READ. This is the one
    /// failure it cannot see, so the detection has to be exact: a heuristic
    /// that fires on compaction, on a recreated topic, or on first assignment
    /// would be ignored within a week, and then the real event would be too.
    #[test]
    fn a_cursor_below_the_low_watermark_reports_exactly_what_retention_took() {
        assert_eq!(
            retention_gap(Some(100), 350),
            Some(250),
            "the gap is (low watermark - desired), which is the count of records that \
             existed, were never read, and are now unreadable"
        );
        assert_eq!(
            retention_gap(Some(349), 350),
            Some(1),
            "one record lost is still a loss and must be reported as one"
        );

        assert_eq!(
            retention_gap(Some(350), 350),
            None,
            "a cursor exactly at the oldest surviving offset has lost nothing"
        );
        assert_eq!(
            retention_gap(Some(1_000), 350),
            None,
            "and a cursor ahead of it is simply healthy"
        );

        assert_eq!(
            retention_gap(None, 10_000),
            None,
            "a partition with no committed cursor has read nothing, so it can have missed \
             nothing — reporting the whole topic as a gap on first assignment is the \
             fastest way to make this signal ignored"
        );

        // librdkafka spells Beginning, End, Stored and Invalid as negative
        // numbers. Subtracting one from a watermark invents a gap.
        for sentinel in [-1_i64, -2, -1_000, -1_001] {
            assert_eq!(
                retention_gap(Some(sentinel), 10_000),
                None,
                "{sentinel} is a position marker, not an offset, and must not become a gap"
            );
        }
    }

    fn counted_to(end: i64) -> Counted {
        let mut counted = Counted::default();
        counted.add(0, end);
        counted
    }

    /// The counter is fed only what previous checks have not already counted
    /// (#361): the check re-observes a persisting gap once a minute, and a
    /// counter fed the full gap every time would multiply the same lost
    /// records by however long the operator took to notice.
    #[test]
    fn a_gap_is_counted_once_however_often_it_is_observed() {
        assert_eq!(
            newly_lost(Some(100), 350, None),
            250,
            "the first observation counts the whole gap"
        );
        assert_eq!(
            newly_lost(Some(100), 350, Some(&counted_to(350))),
            0,
            "the second observation of the SAME gap counts nothing — this is \
             the double-count a naive counter would add once a minute"
        );
        assert_eq!(
            newly_lost(Some(100), 500, Some(&counted_to(350))),
            150,
            "when the watermark advances further, only the advance is new loss"
        );
        assert_eq!(
            newly_lost(Some(400), 500, Some(&counted_to(350))),
            100,
            "a cursor that advanced past the counted watermark and fell behind \
             again lost only what is behind the CURSOR, not the stale bookmark"
        );
        assert_eq!(
            newly_lost(Some(350), 350, Some(&counted_to(300))),
            0,
            "no current gap means nothing new, whatever was counted before"
        );
        assert_eq!(
            newly_lost(None, 10_000, Some(&counted_to(5_000))),
            0,
            "no cursor still means nothing missed, bookmark or not"
        );
        assert_eq!(
            newly_lost(Some(-2), 10_000, None),
            0,
            "sentinels stay sentinels here too"
        );
    }

    /// Review of #563: the cursor is this group's position. A range left in
    /// the ledger by the engine under its previous group name must neither
    /// rewind it (recovery's order knows nothing of groups, so an old group's
    /// rewind could land last and overwrite the active group's lower one),
    /// nor answer for it, nor be committed under this group.
    #[tokio::test]
    async fn a_range_from_another_consumer_group_never_moves_this_groups_cursor() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.cursors.insert(
            ("t".into(), 0),
            PartitionCursor {
                last_read_offset: None,
                committed_offset: Some(100),
                rewound: false,
            },
        );
        let marker = |group: &str, start: i64| ProgressMarker::Kafka {
            topic: "t".into(),
            partition: 0,
            start_offset: start,
            end_offset: start + 9,
            consumer_group: group.into(),
            topic_id: None,
        };
        let old = marker("vtop-engine-old", 700);

        src.replay_from_marker(&old).await.unwrap();
        assert_eq!(
            src.cursors[&("t".into(), 0)].committed_offset,
            Some(100),
            "another group's range rewound this group's cursor"
        );
        assert_eq!(src.read_position(&old), None);
        assert_eq!(src.read_position(&marker("vtop-engine", 50)), Some(100));

        let refused = src.commit_progress(&old).await;
        assert!(
            refused.as_ref().is_err_and(|e| e
                .to_string()
                .contains("cannot commit vtop-engine-old's offset")),
            "another group's range must not report a commit that did not happen: {refused:?}"
        );
        assert_eq!(
            src.cursors[&("t".into(), 0)].committed_offset,
            Some(100),
            "another group's range was committed as this group's progress"
        );
    }

    /// Audit K6: the engine's list of live topics is what says that a topic of
    /// the ledger is gone, except one the patterns leave out.
    #[test]
    fn a_topic_of_the_ledger_that_is_not_listed_is_said_unless_it_is_excluded() {
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        cfg.topic_exclude_regex = "^old".into();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        src.resume_points(
            ["old-orders", "orders"].map(|topic| answer(topic, 0, "vtop-engine", None, 9, Some(9))),
        );
        let (_, lines) = logged(|| src.prune_partition_cache(&[]));
        let line = one_line(&lines, "do not list");
        assert!(line.contains("do not list: orders."), "{line}");
        assert!(!line.contains("old-orders"), "{line}");
        one_line(&lines, "no kafka topic to read");
        let (_, lines) = logged(|| src.prune_partition_cache(&[]));
        assert!(lines.is_empty(), "said once: {lines:#?}");
    }

    #[test]
    fn prune_drops_dead_topics_and_keeps_live_ones() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        // Seed the cache directly - partitions_for would need a broker.
        src.partitions
            .entries
            .insert("live".into(), (vec![0], std::time::Instant::now()));
        src.partitions
            .entries
            .insert("dead".into(), (vec![0], std::time::Instant::now()));
        src.prune_partition_cache(&["live".to_string()]);
        assert!(
            src.partitions.entries.contains_key("live"),
            "live topic kept"
        );
        assert!(
            !src.partitions.entries.contains_key("dead"),
            "dead topic dropped"
        );
    }

    /// A line that a thread without a subscriber reaches first is captured all
    /// the same. Only a run of this test alone shows the fault it is about: any
    /// other capture in the process can hide it.
    #[test]
    fn a_line_first_reached_by_another_thread_is_captured() {
        fn line() {
            tracing::warn!("reached by two threads");
        }
        let ((), lines) = logged(|| {
            std::thread::spawn(line).join().unwrap();
            line();
        });
        assert_eq!(lines, ["WARN reached by two threads"], "captured lines");
    }

    /// Every event logged while `f` runs, as `LEVEL message field=value ...`
    /// (#675 follow-up: the operator-facing messages are part of the
    /// contract). A minimal subscriber, so no logging crate is needed here.
    fn logged<R>(f: impl FnOnce() -> R) -> (R, Vec<String>) {
        use std::fmt::Write as _;
        use std::sync::{Arc, Mutex};
        use tracing::field::{Field, Visit};

        struct Line(String);
        impl Visit for Line {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    let _ = write!(self.0, " {value:?}");
                } else {
                    let _ = write!(self.0, " {}={value:?}", field.name());
                }
            }
            fn record_str(&mut self, field: &Field, value: &str) {
                if field.name() == "message" {
                    let _ = write!(self.0, " {value}");
                } else {
                    let _ = write!(self.0, " {}={value}", field.name());
                }
            }
        }
        struct Capture(Arc<Mutex<Vec<String>>>);
        impl tracing::Subscriber for Capture {
            fn register_callsite(
                &self,
                _: &'static tracing::Metadata<'static>,
            ) -> tracing::subscriber::Interest {
                tracing::subscriber::Interest::always()
            }
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                let mut line = Line(event.metadata().level().to_string());
                event.record(&mut line);
                self.0.lock().unwrap().push(line.0);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }
        crate::test_logs::keep_every_line_capturable();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let out = tracing::subscriber::with_default(Capture(lines.clone()), f);
        let lines = lines.lock().unwrap().clone();
        (out, lines)
    }

    fn one_line<'a>(lines: &'a [String], needle: &str) -> &'a str {
        let found: Vec<&String> = lines.iter().filter(|l| l.contains(needle)).collect();
        assert_eq!(
            found.len(),
            1,
            "one line containing {needle:?} in {lines:#?}"
        );
        found[0]
    }

    /// #675: a metadata answer that lists no partitions - a topic the broker
    /// does not know yet, moments after it was created - is not cached. The
    /// next pass asks again and gets the partitions; before the fix the empty
    /// answer was served from the cache for `PARTITION_CACHE_TTL`, so the
    /// second lookup below was never made and the topic stayed unassigned for
    /// five minutes. A list that names partitions is cached as before. The
    /// operator is told once, not on every pass.
    #[test]
    fn a_topic_listed_without_partitions_is_asked_again_on_the_next_pass() {
        let mut cache = PartitionCache::default();
        let mut asked = 0;
        let mut answers = [Vec::new(), Vec::new(), vec![0]].into_iter();
        let mut lookup = |_: &str| {
            asked += 1;
            Ok(answers.next().expect("asked at most three times"))
        };
        let t0 = Instant::now();
        let ((first, again, second, third), lines) = logged(|| {
            (
                cache.ids("t", t0, &mut lookup).unwrap(),
                cache.ids("t", t0 + PASS, &mut lookup).unwrap(),
                cache.ids("t", t0 + PASS * 2, &mut lookup).unwrap(),
                cache.ids("t", t0 + PASS * 3, &mut lookup).unwrap(),
            )
        });
        assert!(
            first.is_empty() && again.is_empty(),
            "the broker did not know it yet"
        );
        assert_eq!(second, vec![0], "the next pass asks again");
        assert_eq!(third, vec![0]);
        assert_eq!(asked, 3, "a list with partitions is served from the cache");
        let warned = one_line(&lines, "listed with no partitions");
        assert!(
            warned.starts_with("WARN") && warned.contains("topic=t"),
            "{warned}"
        );
        assert!(warned.contains("asked again next pass"), "{warned}");
        let appeared = one_line(&lines, "now lists partitions after listing none");
        assert!(appeared.starts_with("INFO"), "{appeared}");
        assert!(
            cache.is_born(&tp("t", 0)),
            "a topic that did not exist when asked for is read from its beginning"
        );

        // Once the entry is stale, a topic the broker no longer lists (deleted)
        // is dropped from the cache, not served from it.
        let stale = t0 + PARTITION_CACHE_TTL + PASS * 4;
        let gone = cache.ids("t", stale, |_| Ok(Vec::new())).unwrap();
        assert!(
            gone.is_empty() && !cache.entries.contains_key("t"),
            "a stale entry the broker no longer lists is dropped, not served"
        );
    }

    /// #675 follow-up: a failed lookup for a topic whose cached list has gone
    /// stale keeps serving that list (a topic's partitions cannot disappear;
    /// only a recreate changes them, and that shows as a new answer). Failing
    /// instead dropped the topic from the assignment set, which renewed every
    /// other partition's assignment as well. A topic never answered for is an
    /// error, as before. Repeated failures warn once per `WARN_EVERY`, naming
    /// the error.
    #[test]
    fn a_failed_lookup_serves_the_last_known_partition_list() {
        let mut cache = PartitionCache::default();
        let t0 = Instant::now();
        cache.ids("t", t0, |_| Ok(vec![0, 1])).unwrap();
        let stale = t0 + PARTITION_CACHE_TTL + PASS;
        let failed = |_: &str| Err(VtopError::Source("fetch_metadata t: timed out".into()));
        let ((served, again, never), lines) = logged(|| {
            (
                cache.ids("t", stale, failed),
                cache.ids("t", stale + PASS, failed),
                cache.ids("never", stale, failed),
            )
        });
        assert_eq!(
            served.ok(),
            Some(vec![0, 1]),
            "the last known list is served"
        );
        assert_eq!(again.ok(), Some(vec![0, 1]));
        assert!(
            never.is_err(),
            "a topic never answered for has no list to serve"
        );
        let served = one_line(&lines, "serving the topic's last known partition list");
        assert!(served.starts_with("WARN"), "{served}");
        assert!(
            served.contains("timed out") && served.contains("topic=t"),
            "{served}"
        );
        let never = one_line(&lines, "for a topic never answered for");
        assert!(
            never.contains("topic=never") && never.contains("timed out"),
            "{never}"
        );
    }

    /// #675 follow-up: what one metadata answer changed for a topic.
    #[test]
    fn a_partition_answer_is_classified_against_the_last_one() {
        use PartitionChange::*;
        assert_eq!(classify_partition_answer(None, false, false, &[0]), First);
        assert_eq!(
            classify_partition_answer(Some(&[0, 1]), false, true, &[0, 1]),
            Unchanged
        );
        assert_eq!(
            classify_partition_answer(Some(&[0]), false, true, &[]),
            NoneListed
        );
        assert_eq!(
            classify_partition_answer(Some(&[0]), false, true, &[0, 1, 2]),
            Grew {
                from: 1,
                to: 3,
                added: vec![1, 2]
            }
        );
        // Kafka cannot remove partitions: fewer means deleted and recreated.
        assert_eq!(
            classify_partition_answer(Some(&[0, 1, 2]), false, true, &[0]),
            Shrank { from: 3, to: 1 }
        );
        assert_eq!(
            classify_partition_answer(None, true, false, &[0]),
            Appeared { recreated: false }
        );
        assert_eq!(
            classify_partition_answer(None, true, true, &[0]),
            Appeared { recreated: true }
        );
    }

    /// #675 follow-up: a partition added to a topic this adapter reads is
    /// marked to start from its beginning, and the operator is told; a topic
    /// that shrinks (deleted and recreated) or comes back after listing none
    /// is a warning. The first answer and an unchanged one say nothing.
    #[test]
    fn partition_changes_are_reported_and_new_partitions_marked() {
        let mut cache = PartitionCache::default();
        let t0 = Instant::now();
        let ((), lines) = logged(|| {
            cache.observe("g", &[0], t0);
            cache.observe("g", &[0], t0 + PASS);
            cache.observe("g", &[0, 1, 2], t0 + PASS * 2);
            cache.observe("s", &[0, 1], t0);
            cache.observe("s", &[0], t0 + PASS);
            cache.observe("r", &[0], t0);
            cache.observe("r", &[], t0 + PASS);
            cache.observe("r", &[0], t0 + PASS * 2);
        });
        let grew = one_line(&lines, "kafka topic grew");
        assert!(grew.starts_with("INFO"), "{grew}");
        for field in [
            "topic=g",
            "from=1",
            "to=3",
            "added=[1, 2]",
            "from their beginning",
        ] {
            assert!(grew.contains(field), "{field} in {grew}");
        }
        assert!(
            !cache.is_born(&tp("g", 0)),
            "an existing partition keeps its start"
        );
        assert!(
            cache.is_born(&tp("g", 1)) && cache.is_born(&tp("g", 2)),
            "the added partitions start from their beginning"
        );
        let shrank = one_line(&lines, "fewer partitions than before");
        assert!(
            shrank.starts_with("WARN") && shrank.contains("deleted and recreated"),
            "{shrank}"
        );
        assert!(
            shrank.contains("from=2") && shrank.contains("to=1"),
            "{shrank}"
        );
        let back = one_line(&lines, "lists partitions again after listing none");
        assert!(
            back.starts_with("WARN") && back.contains("topic=r"),
            "{back}"
        );
        assert_eq!(lines.len(), 4, "nothing else is logged: {lines:#?}");
        cache.settle_born(&tp("g", 1));
        assert!(
            !cache.is_born(&tp("g", 1)),
            "a settled start is not decided again"
        );
    }

    /// #675 follow-up: the partition counts are re-checked at most once per
    /// interval; the first pass only starts the clock.
    #[test]
    fn the_partition_recheck_runs_once_per_interval() {
        let mut cache = PartitionCache::default();
        let t0 = Instant::now();
        assert!(
            !cache.recheck_due(t0),
            "the first pass only starts the clock"
        );
        assert!(!cache.recheck_due(t0 + PASS), "not due within the interval");
        assert!(
            cache.recheck_due(t0 + PARTITION_RECHECK_INTERVAL),
            "due after it"
        );
        assert!(
            !cache.recheck_due(t0 + PARTITION_RECHECK_INTERVAL + PASS),
            "a re-check restarts the interval"
        );
        assert!(
            cache.recheck_due(t0 + PARTITION_RECHECK_INTERVAL * 2),
            "due again one interval later"
        );
    }

    /// #675 follow-up: an end offset below the position held for a partition
    /// is a recreated topic or a truncated log; anything else is not.
    #[test]
    fn an_end_offset_below_the_position_is_found() {
        assert_eq!(end_below_position(Some(500), 3), Some(500));
        assert_eq!(end_below_position(Some(3), 3), None, "caught up");
        assert_eq!(end_below_position(Some(2), 3), None, "behind");
        assert_eq!(end_below_position(None, 3), None, "no position yet");
    }

    /// Review of #675: a topic answer that carries an error other than
    /// "unknown topic" and lists no partitions is a failed lookup (served from
    /// the last known list), not an absent topic: calling it absent would
    /// later report the topic recreated and read it from its beginning.
    #[test]
    fn a_topic_answer_with_an_error_is_a_failed_lookup_not_an_absent_topic() {
        use rdkafka::types::RDKafkaRespErr::*;
        assert_eq!(partition_ids_from_answer("t", None).ok(), Some(vec![]));
        assert_eq!(
            partition_ids_from_answer(
                "t",
                Some((Some(RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART), vec![]))
            )
            .ok(),
            Some(vec![]),
            "unknown topic: absent"
        );
        let denied = partition_ids_from_answer(
            "t",
            Some((Some(RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED), vec![])),
        );
        assert!(
            denied
                .as_ref()
                .is_err_and(|e| e.to_string().contains("AUTHORIZATION")),
            "an authorization failure is a failed lookup naming the error: {denied:?}"
        );
        assert_eq!(
            partition_ids_from_answer(
                "t",
                Some((Some(RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE), vec![0, 1]))
            )
            .ok(),
            Some(vec![0, 1]),
            "partitions listed beside an error are still its partitions"
        );
    }

    /// Review of #675: a topic in the first pass's set is not new, whatever it
    /// answers later; a topic first answered for after that was created while
    /// this process was reading, so it starts from its beginning, and the
    /// operator is told.
    #[test]
    fn a_topic_first_read_after_the_first_pass_is_new() {
        let mut cache = PartitionCache::default();
        let t0 = Instant::now();
        let ((), lines) = logged(|| {
            cache.observe("a", &[0], t0);
            cache.initial_pass_done(["a", "b"].into_iter());
            cache.observe("b", &[0], t0 + PASS);
            cache.observe("c", &[0, 1], t0 + PASS);
        });
        assert!(!cache.is_born(&tp("a", 0)), "answered in the first pass");
        assert!(!cache.is_born(&tp("b", 0)), "asked for in the first pass");
        assert!(
            cache.is_born(&tp("c", 0)) && cache.is_born(&tp("c", 1)),
            "a topic first read later starts from its beginning"
        );
        let new = one_line(&lines, "first read after this consumer started");
        assert!(new.starts_with("INFO") && new.contains("topic=c"), "{new}");
        assert_eq!(lines.len(), 1, "nothing else is logged: {lines:#?}");
    }

    /// Review of #675: rate-limit subjects of topics that are gone are
    /// dropped with the topic, so a broker churning through short-lived topics
    /// does not grow the map without bound.
    #[test]
    fn warning_subjects_of_dead_topics_are_dropped() {
        let mut limiter = WarnLimiter::default();
        let t0 = Instant::now();
        for subject in ["none:dead", "pin:dead:0", "none:live", "renewal"] {
            limiter.allow(subject, t0);
        }
        limiter.retain_topics(&["live"].into_iter().collect());
        let mut kept: Vec<&str> = limiter.last.keys().map(String::as_str).collect();
        kept.sort_unstable();
        assert_eq!(kept, vec!["none:live", "renewal"]);
    }

    /// Review of #675: only partitions that stay assigned are pinned before a
    /// renewal. One leaving the assignment (its topic deleted) is not asked
    /// about - asking would only fail, and before this a failure stopped
    /// every pass. One whose start cannot be established (here no broker
    /// answers) is returned to be left out, warned about once, and not asked
    /// about again until `STALL_CHECK_INTERVAL` has passed.
    #[test]
    fn a_pin_is_asked_only_for_partitions_that_stay_and_is_backed_off() {
        let quiet = tp("q", 0);
        let gone = tp("gone", 0);
        let mut src = latest_source_assigned_to(&[quiet.clone(), gone.clone()]);
        src.consumer().expect("consumer");

        let ((first, again, asked_again_in), lines) = logged(|| {
            // `gone` waited too, but is not among the partitions assigned next.
            let first = src.pin_latest_starts(std::slice::from_ref(&quiet));
            let started = Instant::now();
            let again = src.pin_latest_starts(std::slice::from_ref(&quiet));
            (first, again, started.elapsed())
        });
        assert_eq!(first, vec![quiet.clone()], "no start: left out");
        assert_eq!(again, vec![quiet.clone()], "still left out");
        assert!(
            !src.pin_deferred.contains_key(&gone),
            "a partition leaving the assignment is not asked about"
        );
        assert!(
            asked_again_in < Duration::from_secs(1),
            "not asked again within the back-off (took {asked_again_in:?})"
        );
        assert!(
            lines.iter().all(|l| !l.contains("left out")),
            "the caller says what it does about it, not the pin: {lines:#?}"
        );
        assert!(
            src.cursors
                .get(&quiet)
                .and_then(|c| c.committed_offset)
                .is_none(),
            "nothing is pinned from a lookup that failed"
        );
    }

    /// Review of #675: a partition born after this process read its topic,
    /// whose start cannot be established, is not assigned (never at
    /// `Offset::Stored`, which under `latest` would skip what it holds) and
    /// stays marked; under `earliest` it resolves at `Offset::Stored`, which
    /// already starts at its beginning.
    #[test]
    fn a_new_partition_whose_start_is_unknown_waits_and_earliest_needs_none() {
        let key = tp("n", 1);
        let mut src = latest_source_assigned_to(&[]);
        src.consumer().expect("consumer");
        src.partitions.born.insert(key.clone());
        let (starts, lines) =
            logged(|| src.start_unplaced(std::slice::from_ref(&key), Instant::now()));
        assert!(
            starts.is_empty(),
            "not assigned without a start: {starts:?}"
        );
        assert!(src.partitions.is_born(&key), "decided at a later pass");
        let warned = one_line(&lines, "is not assigned yet");
        assert!(
            warned.contains("topic=n") && warned.contains("partition=1"),
            "{warned}"
        );

        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.partitions.born.insert(key.clone());
        let starts = src.start_unplaced(std::slice::from_ref(&key), Instant::now());
        assert_eq!(starts, vec![(key.clone(), Offset::Stored)]);
        assert!(!src.partitions.is_born(&key), "earliest: settled");
    }

    /// librdkafka's mock broker, with two partitions of `t` that hold offsets
    /// 0 to 4, and a source under `latest`.
    struct UnderLatest {
        cluster: rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        cfg: KafkaSourceConfig,
    }

    impl UnderLatest {
        fn new() -> Self {
            let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
            cluster.create_topic("t", 2, 1).unwrap();
            let mut cfg = cfg();
            cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
            cfg.auto_offset_reset = "latest".into();
            let broker = Self { cluster, cfg };
            broker.produce(5);
            broker
        }

        fn produce(&self, to_each: usize) {
            use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
            let producer: BaseProducer = build_client_config(&self.cfg).unwrap().create().unwrap();
            for partition in 0..2 {
                for _ in 0..to_each {
                    let record = BaseRecord::<(), str>::to("t").partition(partition);
                    producer.send(record.payload("x")).unwrap();
                }
            }
            producer.flush(Duration::from_secs(10)).unwrap();
        }

        /// A source that has listed the partitions of `t`, whose id is `id`.
        fn source(&self, id: Option<&str>) -> KafkaSource {
            let mut src = KafkaSource::new(self.cfg.clone(), TelemetryFormat::Raw).unwrap();
            src.partitions.observe("t", &[0, 1], Instant::now());
            src.topic_ids.ids.insert("t".into(), id.map(str::to_owned));
            src.topic_ids.asked = Some(Instant::now());
            src
        }
    }

    /// Where `src` starts both partitions of `t`, and what the group has then.
    fn start_both(src: &mut KafkaSource) -> [(Option<Offset>, Option<GroupOffset>); 2] {
        let keys = [tp("t", 0), tp("t", 1)];
        let starts: HashMap<_, _> = src
            .start_unplaced(&keys, Instant::now())
            .into_iter()
            .collect();
        src.commit_starts();
        let group = src.group_offsets(&keys).unwrap();
        keys.map(|key| (starts.get(&key).copied(), group[&key].clone()))
    }

    fn a_start(at: i64, topic_id: Option<&str>) -> Option<GroupOffset> {
        Some(GroupOffset {
            at,
            is_start: true,
            topic_id: topic_id.map(str::to_owned),
        })
    }

    fn a_batch_end(at: i64) -> Option<GroupOffset> {
        Some(GroupOffset {
            at,
            is_start: false,
            topic_id: None,
        })
    }

    /// The first start under `latest` is the end of the log, and it is kept
    /// for the group. A restart before anything was archived, with five more
    /// records in each log, begins there and reads them. It is no progress:
    /// no range counts as archived for it, and none is moved up to it.
    #[tokio::test]
    async fn under_latest_a_restart_begins_where_the_first_start_was() {
        let broker = UnderLatest::new();
        let mut src = broker.source(Some("inc-1"));
        let start = (Some(Offset::Offset(5)), a_start(5, Some("inc-1")));
        assert_eq!(start_both(&mut src), [start.clone(), start.clone()]);
        broker.produce(5);

        let mut src = broker.source(Some("inc-1"));
        assert_eq!(start_both(&mut src), [start.clone(), start]);
        assert_eq!(src.committed_through(&offsets_of(None, 0, 4)), None);
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let mut read = BTreeMap::new();
        for _ in 0..30 {
            let wait = Duration::from_secs(1);
            let report = src
                .read_all_batch_candidates(std::slice::from_ref(&topic), 1000, 1 << 20, wait)
                .await
                .unwrap();
            for batch in report.outcomes.into_iter().flat_map(|o| o.result.unwrap()) {
                let ProgressMarker::Kafka {
                    partition,
                    start_offset,
                    ..
                } = batch.progress_start
                else {
                    panic!("{:?}", batch.progress_start);
                };
                read.entry(partition).or_insert(start_offset);
            }
            if read.len() == 2 {
                break;
            }
        }
        assert_eq!(read, BTreeMap::from([(0, 5), (1, 5)]));

        // A range below the start, of an engine before, is read again from
        // where it began. Below the end of a batch it is not.
        for (held, from) in [(a_start(5, Some("inc-1")), 2), (a_batch_end(5), 5)] {
            let mut src = broker.source(Some("inc-1"));
            if held == a_batch_end(5) {
                src.advance_group_offset(&tp("t", 0), 5);
            }
            assert_eq!(src.group_offsets(&[tp("t", 0)]).unwrap()[&tp("t", 0)], held);
            let range = offsets_of(Some("inc-1"), 2, 4);
            src.replay_from_marker(&range).await.unwrap();
            assert_eq!(src.position(&tp("t", 0)), Some(from), "{held:?}");
        }
    }

    /// The offsets that one pass reads of each partition of `t`.
    async fn pass_over_t(src: &mut KafkaSource) -> Vec<(i32, i64)> {
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let wait = Duration::from_millis(500);
        let pass = src.read_all_batch_candidates(std::slice::from_ref(&topic), 1000, 1 << 20, wait);
        let reads = pass.await.unwrap().outcomes.into_iter();
        let reads = reads.flat_map(|o| o.result.unwrap());
        reads
            .filter(|read| !read.is_empty())
            .flat_map(|read| match (read.progress_start, read.progress_end) {
                (
                    ProgressMarker::Kafka {
                        partition,
                        start_offset,
                        ..
                    },
                    ProgressMarker::Kafka { end_offset, .. },
                ) => (start_offset..=end_offset).map(move |at| (partition, at)),
                other => panic!("{other:?}"),
            })
            .collect()
    }

    /// A source that stands at the group's offset, 5, the end of both logs. The
    /// ledger has nothing of them, and three records come to each now.
    async fn at_the_groups_offset(reset: &str, id: Option<&str>) -> (UnderLatest, KafkaSource) {
        let mut broker = UnderLatest::new();
        broker.cfg.auto_offset_reset = reset.into();
        let mut src = broker.source(id);
        let keys = [tp("t", 0), tp("t", 1)];
        for key in &keys {
            src.advance_group_offset(key, 5);
        }
        for _ in 0..30 {
            // The coordinator can need a moment to come up.
            src.last_retention_check = None;
            assert_eq!(pass_over_t(&mut src).await, []);
            if keys.iter().all(|key| src.stored_at.contains_key(key)) {
                break;
            }
        }
        broker.produce(3);
        (broker, src)
    }

    /// The group has no offset any more, and both partitions are assigned again:
    /// they have to be read from `first` on.
    async fn reads_on_from(first: i64, mut src: KafkaSource) {
        // A group that never had an offset, in place of one that has lost it.
        src.cfg.consumer_group = "expired".into();
        src.consumer = None;
        src.assigned.clear();
        let mut read = BTreeSet::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline && !(read.contains(&(0, 7)) && read.contains(&(1, 7))) {
            read.extend(pass_over_t(&mut src).await);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let on = |partition| (first..8).map(move |at| (partition, at));
        let since: BTreeSet<(i32, i64)> = on(0).chain(on(1)).collect();
        assert_eq!(read, since);
    }

    /// The group has an offset, set by hand say, and the ledger nothing. The
    /// offset expires before a record has come: nothing below it is read, and
    /// what came since is.
    #[tokio::test]
    async fn a_group_offset_that_expires_is_kept_under_earliest() {
        let (_broker, src) = at_the_groups_offset("earliest", Some("inc-1")).await;
        reads_on_from(5, src).await;
    }

    #[tokio::test]
    async fn a_group_offset_that_expires_is_kept_under_latest() {
        let (_broker, src) = at_the_groups_offset("latest", Some("inc-1")).await;
        reads_on_from(5, src).await;
    }

    /// And the brokers do not list the topic for a moment.
    #[tokio::test]
    async fn a_group_offset_that_expires_is_kept_while_the_topic_is_not_listed() {
        let (_broker, mut src) = at_the_groups_offset("latest", Some("inc-1")).await;
        src.prune_partition_cache(&[]);
        src.prune_partition_cache(&["t".into()]);
        src.partitions.observe("t", &[], Instant::now());
        reads_on_from(5, src).await;
    }

    /// The topic is created again, and its new log is longer than the old number
    /// already. All of it is read: with ids because they differ, and without
    /// them because nothing shows it, so that the group is asked again.
    #[tokio::test]
    async fn a_topic_created_again_is_not_read_from_the_old_group_offset() {
        for reset in ["earliest", "latest"] {
            for id in [None, Some("inc-1")] {
                let (_broker, mut src) = at_the_groups_offset(reset, id).await;
                if id.is_some() {
                    let now = HashMap::from([("t".to_owned(), Some("inc-2".to_owned()))]);
                    // Asked for, and once more before the new log is read.
                    src.scripted_ids.extend([now.clone(), now]);
                    src.topic_ids.asked = None;
                }
                reads_on_from(0, src).await;
            }
        }
    }

    /// A partition that stalls before its first record is assigned again alone,
    /// at the group's offset too.
    #[tokio::test]
    async fn a_stalled_partition_is_assigned_again_at_the_groups_offset() {
        for reset in ["earliest", "latest"] {
            let (_broker, mut src) = at_the_groups_offset(reset, Some("inc-1")).await;
            src.reassign_stalled(&[tp("t", 0)]);
            assert_eq!(src.delivered.get(&tp("t", 0)), Some(&5), "{reset}");
        }
    }

    /// The start is committed again at intervals, so that it does not expire.
    /// That never takes the place of a batch: not one of this process, also
    /// when it lands just before, nor one of another engine of the group, nor
    /// an offset that was set by hand. The engine reads on from where it is.
    #[tokio::test]
    async fn a_start_committed_again_does_not_replace_a_batch_or_an_offset_set_by_hand() {
        let broker = UnderLatest::new();
        let mut src = broker.source(Some("inc-1"));
        start_both(&mut src);
        let keys = [tp("t", 0), tp("t", 1)];
        let held = |src: &mut KafkaSource| {
            let group = src.group_offsets(&keys).unwrap();
            keys.clone().map(|key| group[&key].clone())
        };
        let again = |src: &mut KafkaSource| {
            src.starts_due = None;
            let ((), lines) = logged(|| src.commit_starts());
            lines
        };
        assert!(src.starts_due.is_some(), "not at every pass");
        assert_eq!(again(&mut src), Vec::<String>::new());
        let start = a_start(5, Some("inc-1"));
        assert_eq!(held(&mut src), [start.clone(), start.clone()]);

        // This process's own batch.
        src.commit_progress(&offsets_of(Some("inc-1"), 5, 9))
            .await
            .unwrap();
        assert_eq!(again(&mut src), Vec::<String>::new());
        assert_eq!(held(&mut src), [a_batch_end(10), start]);

        // Another engine's batch, then an offset set by hand, below the start.
        for by_another in [8, 2] {
            src.hold_start(&keys[1], 5);
            let mut other = broker.source(Some("inc-1"));
            other.advance_group_offset(&keys[1], by_another);
            let lines = again(&mut src);
            let said = one_line(&lines, "did not commit");
            assert!(said.contains("partition=1"), "{said}");
            assert_eq!(held(&mut src), [a_batch_end(10), a_batch_end(by_another)]);
            assert_eq!(src.position(&keys[1]), Some(5));
            assert_eq!(again(&mut src), Vec::<String>::new(), "said once");
        }
    }

    /// Two engines start a group together and find different ends: the lower
    /// start is kept, whichever commits last, so a restart skips nothing that
    /// either was to read.
    #[test]
    fn of_two_starts_the_group_keeps_the_lower() {
        let key = tp("t", 0);
        for order in [[3, 5], [5, 3]] {
            let broker = UnderLatest::new();
            for at in order {
                let mut src = broker.source(Some("inc-1"));
                src.hold_start(&key, at);
                src.commit_starts();
            }
            let mut src = broker.source(None);
            let held = src.group_offsets(std::slice::from_ref(&key)).unwrap();
            assert_eq!(held[&key], a_start(3, Some("inc-1")), "{order:?}");
        }
    }

    /// Both engines found no offset, and the one with the higher start commits
    /// last. The other looks again and puts the lower one back. The first one
    /// looking again at the same moment does not write its own over that.
    #[test]
    fn a_lower_start_that_was_written_over_is_put_back() {
        let key = tp("t", 0);
        let broker = UnderLatest::new();
        let (mut low, mut high) = (broker.source(Some("inc-1")), broker.source(Some("inc-1")));
        low.hold_start(&key, 3);
        high.hold_start(&key, 5);
        let holds = |src: &mut KafkaSource| src.group_offsets(std::slice::from_ref(&key)).unwrap();
        let nothing = holds(&mut high);
        assert_eq!(nothing[&key], None);
        low.commit_starts();
        high.commit_starts_over(&nothing).unwrap();
        high.starts_committed = 1;
        let higher = holds(&mut high);
        assert_eq!(higher[&key], a_start(5, Some("inc-1")));

        let due = low.starts_due.unwrap();
        assert!(due <= Instant::now() + START_LOOK_AGAIN, "looks again soon");
        low.starts_due = Some(Instant::now());
        low.commit_starts();
        high.commit_starts_over(&higher).unwrap();
        assert_eq!(holds(&mut low)[&key], a_start(3, Some("inc-1")));
        let due = low.starts_due.unwrap();
        assert!(due > Instant::now() + START_LOOK_AGAIN, "then as usual");
        high.starts_due = None;
        high.commit_starts();
        assert!(high.starts.is_empty(), "the lower one stays");
        assert_eq!(holds(&mut low)[&key], a_start(3, Some("inc-1")));
    }

    /// The log ends below where the group started the partition: it was cut
    /// short, or the topic is another one and no id shows it. It is read from
    /// its beginning, and that is what the group has from then on.
    #[test]
    fn a_start_the_log_does_not_reach_is_not_used() {
        for id in [None, Some("inc-1")] {
            let broker = UnderLatest::new();
            let mut before = broker.source(id);
            before.hold_start(&tp("t", 0), 50);
            before.hold_start(&tp("t", 1), 5);
            before.commit_starts();

            let mut src = broker.source(id);
            let (starts, lines) = logged(|| start_both(&mut src));
            let from_zero = (Some(Offset::Offset(0)), a_start(0, id));
            let as_before = (Some(Offset::Offset(5)), a_start(5, id));
            assert_eq!(starts, [from_zero, as_before], "{id:?}");
            let said = one_line(&lines, "ends below where the ledger has it committed");
            assert!(said.starts_with("WARN") && said.contains("log_end=5"));
            assert!(src.unproven.is_empty());
        }
    }

    /// At a first start one partition has a leader that answers, one has none,
    /// and one's leader hangs. The first is started in the same pass, at the
    /// end of its log, or at the beginning where the group has read the topic.
    /// The others wait, and the time they are looked up from is the one before
    /// the leaders were asked.
    #[test]
    fn under_latest_a_leader_that_is_away_holds_up_only_its_own_partitions() {
        use rdkafka::mocking::MockCoordinator;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        for read_before in [false, true] {
            let cluster = rdkafka::mocking::MockCluster::new(2).unwrap();
            cluster.create_topic("t", 4, 1).unwrap();
            for (partition, broker) in [(0, 2), (1, 2), (2, 1), (3, 2)] {
                cluster
                    .partition_leader("t", partition, Some(broker))
                    .unwrap();
            }
            let mut cfg = cfg();
            // Only the broker that answers: the other is heard of from it.
            let servers = cluster.bootstrap_servers();
            cfg.bootstrap_servers = vec![servers.split(',').nth(1).unwrap().to_owned()];
            cfg.auto_offset_reset = "latest".into();
            let group = MockCoordinator::Group(cfg.consumer_group.clone());
            cluster.coordinator(group, 2).unwrap();
            let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
            for partition in 0..4 {
                for _ in 0..5 {
                    let record = BaseRecord::<(), str>::to("t").partition(partition);
                    producer.send(record.payload("x")).unwrap();
                }
            }
            producer.flush(Duration::from_secs(10)).unwrap();
            let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
            src.partitions.observe("t", &[0, 1, 2, 3], Instant::now());
            src.topic_ids.ids.insert("t".into(), None);
            src.topic_ids.asked = Some(Instant::now());
            if read_before {
                src.advance_group_offset(&tp("t", 3), 4);
            }
            cluster.partition_leader("t", 1, None).unwrap();
            cluster
                .broker_round_trip_time(1, Duration::from_secs(60))
                .unwrap();

            let keys = [tp("t", 0), tp("t", 1), tp("t", 2)];
            let asked = Instant::now();
            let (starts, lines) = logged(|| src.start_unplaced(&keys, Instant::now()));
            // Not to the millisecond, as librdkafka has a clock of its own.
            let took = asked.elapsed();
            assert!(took >= LEADER_SHARE * 3 / 4, "one was waited for: {took:?}");
            let from = if read_before { 0 } else { 5 };
            assert_eq!(starts, [(tp("t", 0), Offset::Offset(from))], "{lines:#?}");
            for (partition, why) in [(1, "has no leader"), (2, "did not answer within")] {
                let since = src.born_deferred[&tp("t", partition)].since;
                let after = since.saturating_duration_since(asked);
                assert!(after < Duration::from_secs(1), "{partition}: {after:?}");
                let said = one_line(&lines, why);
                assert!(said.starts_with("WARN"), "{said}");
                assert!(said.contains(&format!("partition={partition}")), "{said}");
                assert!(said.contains("with an older timestamp"), "{said}");
            }
        }
    }

    /// The end of a log that was answered late is not where the partition
    /// starts: what was written since it was asked for would be skipped.
    #[test]
    fn a_late_answer_counts_from_the_question() {
        let first = Instant::now();
        let after = |ms| first + Duration::from_millis(ms);
        assert_eq!(late_since(None, first, false, after(999)), None);
        assert_eq!(late_since(None, first, false, after(1000)), Some(first));
        // Another client was needed: late, however long it took.
        assert_eq!(late_since(None, first, true, first), Some(first));
        // It has waited since an earlier question.
        for (by_new_client, now) in [(false, after(60_000)), (true, after(70_000))] {
            let since = late_since(Some(first), after(60_000), by_new_client, now);
            assert_eq!(since, Some(first));
        }
    }

    /// What `said`, the line about a start at the end of a log, has as the time
    /// the brokers took to answer.
    fn waited_secs(said: &str) -> Option<u64> {
        let waited = said.split("waited_secs=").nth(1)?;
        Some(waited.split(' ').next()?.parse().unwrap())
    }

    /// The source's own client gets its answers, but slowly: the end of the log
    /// it hears of is no longer the one the log had when the start was asked for.
    /// What was written since then is looked up, as for a partition that waited.
    #[test]
    fn a_slow_first_start_looks_up_what_was_written_meanwhile() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let key = tp("t", 0);
        assert!(src.group_offsets(std::slice::from_ref(&key)).is_some());
        let slow = Duration::from_millis(600);
        broker.cluster.broker_round_trip_time(1, slow).unwrap();

        let keys = std::slice::from_ref(&key);
        let (starts, lines) = logged(|| src.start_unplaced(keys, Instant::now()));
        assert_eq!(starts, [(key.clone(), Offset::Offset(5))], "{lines:#?}");
        assert!(src.stand_in.client.is_none(), "{lines:#?}");
        let said = one_line(&lines, "from the end of its log");
        assert!(waited_secs(said).is_some(), "{said}");
    }

    /// Every answer takes four seconds. That is slow and not a fault: the
    /// partitions are started, by the source's own client. A new one would need as
    /// long for its connection alone, and again for the answer. There are four
    /// answers: the group's offsets, the leaders, the ends of the logs, and what
    /// was written since the question (the mock broker says nothing was).
    #[test]
    fn a_slow_cluster_is_not_taken_for_one_that_hangs() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let keys = [tp("t", 0), tp("t", 1)];
        assert!(
            src.group_offsets(&keys).is_some(),
            "the coordinator is known"
        );
        // The first answer names the brokers, and the client connects to them
        // anew. The second one shows that this connection is up.
        for _ in 0..2 {
            let limit = Duration::from_secs(10);
            src.consumer().unwrap().fetch_metadata(None, limit).unwrap();
        }
        let slow = Duration::from_secs(4);
        broker.cluster.broker_round_trip_time(1, slow).unwrap();

        let asked = Instant::now();
        let (starts, lines) = logged(|| src.start_unplaced(&keys, Instant::now()));
        // Three answers take 12 seconds and four take 16. It is not 16 to the
        // millisecond: librdkafka goes by the time of day on macOS, which is
        // corrected while it runs.
        let took = asked.elapsed();
        assert!(
            took >= slow * 7 / 2,
            "an answer was not asked for: {took:?}"
        );
        let at_the_end = |partition| (tp("t", partition), Offset::Offset(5));
        assert_eq!(starts, [at_the_end(0), at_the_end(1)], "{lines:#?}");
        assert!(src.stand_in.client.is_none(), "{lines:#?}");
        let said = lines
            .iter()
            .filter(|line| line.contains("from the end of its log"));
        let waited: Vec<Option<u64>> = said.map(|said| waited_secs(said)).collect();
        // Three answers of four seconds, in whole seconds and by the other
        // clock. Two would be 8.
        assert!(
            waited.len() == 2 && waited.iter().all(|w| *w >= Some(11)),
            "{waited:?}"
        );
    }

    type Mock = rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>;

    /// Broker 1 hangs. It is the first of the bootstrap servers and leads
    /// partition 2 of `t`. Broker 2 leads the others and is the coordinator. The
    /// source's client gets no answer to who the leaders are.
    fn with_a_broker_that_hangs() -> (Mock, KafkaSource, [(String, i32); 3]) {
        use rdkafka::mocking::MockCoordinator;
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = Mock::new(2).unwrap();
        cluster.create_topic("t", 3, 1).unwrap();
        for (partition, broker) in [(0, 2), (1, 2), (2, 1)] {
            let led = cluster.partition_leader("t", partition, Some(broker));
            led.unwrap();
        }
        let mut cfg = cfg();
        let servers = cluster.bootstrap_servers();
        cfg.bootstrap_servers = servers.split(',').map(str::to_owned).collect();
        cfg.auto_offset_reset = "latest".into();
        let group = MockCoordinator::Group(cfg.consumer_group.clone());
        cluster.coordinator(group, 2).unwrap();
        let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
        for partition in 0..3 {
            for _ in 0..5 {
                let record = BaseRecord::<(), str>::to("t").partition(partition);
                producer.send(record.payload("x")).unwrap();
            }
        }
        producer.flush(Duration::from_secs(10)).unwrap();
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        src.partitions.observe("t", &[0, 1, 2], Instant::now());
        src.topic_ids.ids.insert("t".into(), None);
        src.topic_ids.asked = Some(Instant::now());

        let keys = [tp("t", 0), tp("t", 1), tp("t", 2)];
        assert!(
            src.group_offsets(&keys).is_some(),
            "the coordinator is known"
        );
        let own = src.consumer().unwrap();
        let metadata = own.fetch_metadata(None, Duration::from_secs(5)).unwrap();
        let hangs = metadata.brokers().iter().find(|broker| broker.id() == 1);
        let hangs = format!("{}:{}", hangs.unwrap().host(), hangs.unwrap().port());
        assert!(
            servers.starts_with(&hangs),
            "{hangs} is not the first of {servers}"
        );
        hang_for_the_sources_client(&cluster, &mut src);
        (cluster, src, keys)
    }

    /// From now on no broker tells the source's client who the leaders are, and
    /// broker 2 tells every other client. Which of the two brokers a client asks
    /// is up to the client library, so neither answers this one.
    ///
    /// - Broker 1 answers nothing for a minute.
    /// - Broker 2 answers the requests of one connection in turn. This client
    ///   reads `held` there, which has no more records, and gives such a read
    ///   50 s. Until then nothing that it asks after that is answered.
    ///
    /// The client has a connection of its own to the group's coordinator, and
    /// that one is free. It is a new client, because only these settings make it
    /// wait like that.
    fn hang_for_the_sources_client(cluster: &Mock, src: &mut KafkaSource) {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let limit = Duration::from_secs(10);
        cluster.create_topic("held", 1, 1).unwrap();
        cluster.partition_leader("held", 0, Some(2)).unwrap();
        let mut config = build_client_config(&src.cfg).unwrap();
        let producer: BaseProducer = config.create().unwrap();
        let record = BaseRecord::<(), str>::to("held").payload("x");
        producer.send(record).unwrap();
        producer.flush(limit).unwrap();

        config.set("fetch.wait.max.ms", "50000");
        // The question below stays open, and that must not close the connection.
        config.set("socket.max.fails", "0");
        let own: BaseConsumer = config.create().unwrap();
        let mut asked = TopicPartitionList::new();
        asked.add_partition_offset("t", 0, Offset::End).unwrap();
        let group = own.committed_offsets(asked.clone(), limit);
        group.expect("the coordinator is known");
        let led_by_1 = list_offsets_within(&own, &[tp("t", 2)], Offset::End, limit);
        assert_eq!(led_by_1.len(), 1, "the client is connected to broker 1");

        let mut held = TopicPartitionList::new();
        let from = Offset::Beginning;
        held.add_partition_offset("held", 0, from).unwrap();
        own.assign(&held).unwrap();
        let record = own.poll(limit).expect("the record of `held`");
        record.unwrap();
        // The next read is sent at once. Broker 2 leads partition 0 of `t`.
        let waits = (0..10).any(|_| {
            std::thread::sleep(Duration::from_millis(100));
            let end = own.offsets_for_times(asked.clone(), Duration::from_secs(1));
            let none = RDKafkaErrorCode::OperationTimedOut;
            matches!(end, Err(KafkaError::MetadataFetch(why)) if why == none)
        });
        assert!(waits, "broker 2 answers a client whose read waits there");
        let hangs = Duration::from_secs(60);
        cluster.broker_round_trip_time(1, hangs).unwrap();
        src.consumer = Some(own);
    }

    /// Who the leaders are is asked of another broker. A second question of the
    /// same pass does not wait for the first client again. A partition that is
    /// started after that was asked for before: it is late, however quick the
    /// answers are now.
    #[test]
    fn a_broker_that_hangs_does_not_keep_the_leaders_unknown() {
        let (_cluster, mut src, keys) = with_a_broker_that_hangs();
        let (ends, lines) = logged(|| src.ask_leaders(&keys, Offset::End));
        let known = |key: &(String, i32)| (key.clone(), Ok(5));
        assert_eq!(ends[..2], [known(&keys[0]), known(&keys[1])], "{lines:#?}");
        let why = ends[2].1.as_ref().unwrap_err();
        assert!(why.contains("broker 1, did not answer within"), "{why}");
        let said = one_line(&lines, "that this engine is connected to does not answer");
        assert!(said.starts_with("WARN"), "{said}");

        let asked = Instant::now();
        let again = src.ask_leaders(&keys[..1], Offset::End);
        assert_eq!(again, [known(&keys[0])]);
        assert!(asked.elapsed() < Duration::from_secs(2));

        let (starts, lines) = logged(|| src.start_unplaced(&keys[..1], Instant::now()));
        assert_eq!(starts, [(keys[0].clone(), Offset::Offset(5))]);
        let said = one_line(&lines, "from the end of its log");
        assert!(said.contains("waited_secs="), "{said}");
    }

    /// One pass, from its beginning to its end. Partition 1 is to be read from the
    /// beginning of its log, and asking for that makes the new client. After it,
    /// partition 0 is started at the end its log had when the pass began, not when
    /// its turn came. The new client is closed.
    #[test]
    fn a_pass_starts_what_it_can_and_closes_its_new_client() {
        let (_cluster, mut src, keys) = with_a_broker_that_hangs();
        let listed = HashMap::from([("t".to_owned(), vec![0, 1, 2])]);
        *src.discovered.lock().unwrap() = Some(listed);
        src.from_beginning.insert(keys[1].clone());
        src.first_read.insert("t".into());
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let wait = Duration::from_millis(100);
        let read = src.read_all_batch_candidates(std::slice::from_ref(&topic), 100, 1 << 20, wait);
        let (read, lines) = logged(|| runtime.block_on(read));
        read.unwrap();
        one_line(&lines, "that this engine is connected to does not answer");
        assert!(src.stand_in.client.is_none(), "{lines:#?}");
        assert_eq!(src.assigned, keys[..2], "{lines:#?}");
        let said = one_line(&lines, "from the end of its log");
        assert!(said.contains("partition=0"), "{said}");
        assert!(waited_secs(said) >= Some(5), "{said}");
        let said = one_line(&lines, "kafka partition is not assigned yet");
        assert!(said.contains("partition=2") && said.contains("broker 1, did not answer within"));
    }

    /// A partition the group has nothing for, in a topic it has read: read
    /// from the beginning of its log, with a warning that says which offsets
    /// and how to skip them. The group's offset for another partition shows
    /// it, and so does the ledger. A row of another group does not.
    #[test]
    fn a_partition_with_no_offset_in_a_topic_the_group_has_read_starts_at_its_beginning() {
        for by_ledger in [false, true] {
            let broker = UnderLatest::new();
            let mut src = broker.source(None);
            if by_ledger {
                src.seed_committed_from_ledger([answer("t", 0, "vtop-engine", None, 3, Some(3))]);
            } else {
                src.advance_group_offset(&tp("t", 0), 4);
            }
            let key = tp("t", 1);
            let (starts, lines) =
                logged(|| src.start_unplaced(std::slice::from_ref(&key), Instant::now()));
            assert_eq!(starts, [(key, Offset::Offset(0))]);
            let said = one_line(&lines, "has no offset for this partition");
            assert!(said.starts_with("WARN"), "{said}");
            for field in ["partition=1", "from=0", "log_end=5"] {
                assert!(said.contains(field), "{field}: {said}");
            }
        }

        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        src.seed_committed_from_ledger([answer("t", 0, "another", None, 3, Some(3))]);
        let start = (Some(Offset::Offset(5)), a_start(5, None));
        assert_eq!(start_both(&mut src), [start.clone(), start]);
        // One whose leader answers later is still of the first start.
        src.cursors.remove(&tp("t", 1));
        src.leave_out(&tp("t", 1));
        src.born_deferred.get_mut(&tp("t", 1)).unwrap().again = Instant::now();
        let late = src.start_unplaced(&[tp("t", 1)], Instant::now());
        assert_eq!(late, [(tp("t", 1), Offset::Offset(5))]);
    }

    /// The offsets of the group outlived the topic: its start names the id the
    /// topic had. Every partition is read from the beginning of the new one,
    /// and that is what the group has from then on. If the broker gives the id
    /// only later, the partitions go back then.
    #[test]
    fn a_start_in_a_topic_that_was_recreated_places_nothing() {
        let broker = UnderLatest::new();
        start_both(&mut broker.source(Some("inc-1")));
        broker.source(None).advance_group_offset(&tp("t", 1), 4);

        let mut late = broker.source(None);
        let starts = late.start_unplaced(&[tp("t", 0)], Instant::now());
        assert_eq!(starts, [(tp("t", 0), Offset::Offset(5))]);
        let ids = HashMap::from([("t".to_owned(), Some("inc-2".to_owned()))]);
        late.take_topic_ids(&["t".to_owned()], ids, Instant::now());
        assert_eq!(late.position(&tp("t", 0)), None);
        assert!(late.starts.is_empty(), "the old start is not committed");

        let mut src = broker.source(Some("inc-2"));
        let (starts, lines) = logged(|| start_both(&mut src));
        let start = (Some(Offset::Offset(0)), a_start(0, Some("inc-2")));
        assert_eq!(starts, [start.clone(), start]);
        one_line(&lines, "deleted and recreated since");
        assert_eq!(lines.len(), 1, "{lines:#?}");
    }

    /// The id of the topic is not known at a restart. The one that the held
    /// start names stays with it: without it, a start after that could not tell
    /// that the topic was recreated, and began above the new one's records.
    #[test]
    fn a_held_start_keeps_the_topic_id_while_the_id_is_not_known() {
        let broker = UnderLatest::new();
        start_both(&mut broker.source(Some("inc-1")));
        let mut src = broker.source(None);
        let start = (Some(Offset::Offset(5)), a_start(5, Some("inc-1")));
        assert_eq!(start_both(&mut src), [start.clone(), start.clone()]);
        src.starts_due = Some(Instant::now());
        src.commit_starts();
        let keys = [tp("t", 0), tp("t", 1)];
        let group = src.group_offsets(&keys).unwrap();
        assert_eq!(group[&keys[0]], start.1);
    }

    /// The group takes no commit: the partitions are read, one line says what
    /// that means for a restart, and the commit is tried again.
    #[test]
    fn a_start_that_cannot_be_committed_is_read_and_committed_later() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let refused = RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED;
        broker
            .cluster
            .request_errors(RDKafkaApiKey::OffsetCommit, &[refused]);
        let (starts, lines) = logged(|| start_both(&mut src));
        let start = (Some(Offset::Offset(5)), None);
        assert_eq!(starts, [start.clone(), start]);
        let said = one_line(&lines, "could not commit where kafka partitions start");
        assert!(said.starts_with("WARN") && said.contains("partitions=2"));
        assert_eq!(src.position(&tp("t", 0)), Some(5));

        src.commit_starts();
        assert_eq!(src.group_offsets(&[tp("t", 0)]).unwrap()[&tp("t", 0)], None);
        src.starts_due = Some(Instant::now());
        src.commit_starts();
        let held = src.group_offsets(&[tp("t", 0)]).unwrap();
        assert_eq!(held[&tp("t", 0)], a_start(5, None));
    }

    /// The next questions for offsets that a broker gets are answered with these
    /// codes, in turn; 0 is an answer.
    fn answer_offsets_with(cluster: &Mock, codes: &[i32]) {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let codes = codes.iter().map(|&code| RDKafkaRespErr::try_from(code));
        let codes: Vec<_> = codes.map(Result::unwrap).collect();
        cluster.request_errors(RDKafkaApiKey::ListOffsets, &codes);
    }

    const NOT_LEADER: i32 = 6;
    const UNSUPPORTED_VERSION: i32 = 35;
    const OFFSET_NOT_AVAILABLE: i32 = 78;

    /// #727: a new leader refuses the end of its log for a while, and it never
    /// looks offsets up by time, as the Kafka gateway of a VTOP node. The
    /// partition starts once the end is told, with a line that says what can be
    /// missing. Before, it was asked for the time again and again, and nothing of
    /// it was read until a restart, which skipped what had come by then.
    #[test]
    fn under_latest_a_leader_that_looks_no_times_up_does_not_hold_the_start_up_for_good() {
        // In between, a leader that knows the end cannot look the time up now.
        for held in [false, true] {
            let broker = UnderLatest::new();
            let mut src = broker.source(None);
            let key = tp("t", 0);
            let keys = std::slice::from_ref(&key);
            assert!(src.group_offsets(keys).is_some(), "the coordinator is up");

            answer_offsets_with(&broker.cluster, &[OFFSET_NOT_AVAILABLE]);
            let (starts, refused) = logged(|| src.start_unplaced(keys, Instant::now()));
            assert_eq!(starts, [], "{refused:#?}");
            broker.produce(3);

            if held {
                src.born_deferred.get_mut(&key).unwrap().again = Instant::now();
                answer_offsets_with(&broker.cluster, &[0, NOT_LEADER]);
                assert_eq!(src.start_unplaced(keys, Instant::now()), []);
                broker.produce(2);
            }

            src.born_deferred.get_mut(&key).unwrap().again = Instant::now();
            answer_offsets_with(&broker.cluster, &[0, UNSUPPORTED_VERSION]);
            let (starts, lines) = logged(|| src.start_unplaced(keys, Instant::now()));
            // The first end that was told, not the one of now.
            assert_eq!(starts, [(key.clone(), Offset::Offset(8))], "{lines:#?}");
            assert!(src.born_deferred.is_empty());
            let said = one_line(&lines, "does not look offsets up by time");
            assert!(said.starts_with("WARN"), "{said}");
            assert!(said.contains("offset=8"), "{said}");
            assert!(waited_secs(said).is_some(), "{said}");
            let said = one_line(&refused, "is not assigned yet");
            assert!(said.contains("answered with an error"), "{said}");
        }
    }

    /// The same for a partition that was assigned where the group stood, and
    /// whose group offset is gone before a record came: it was left out of every
    /// later assignment. It is read from where the group stood if the topic is
    /// known to be the same, and else from the beginning, so nothing is skipped.
    #[test]
    fn a_waiting_partition_is_pinned_also_where_no_times_are_looked_up() {
        let (known, other) = (Some("inc-1"), Some("inc-2"));
        let (mut pinned, mut wanted, mut warnings) = (Vec::new(), Vec::new(), Vec::new());
        // The topic's id when the group was asked and now, what it had then,
        // whether that was still so at the last look, and the start.
        for (then, now, stood, looked_again, from) in [
            (known, known, 3, false, 3),
            // The look at what retention removed finds the group's offset gone.
            (known, known, 3, true, 3),
            // The log was cut short: what it has below its end was never read.
            (known, known, 9, false, 0),
            // Created again, or nothing shows that it was not.
            (known, other, 3, false, 0),
            (known, None, 3, false, 0),
            (None, known, 3, false, 0),
            (None, None, 3, false, 0),
            (None, None, 9, true, 0),
        ] {
            let case = format!("{then:?}, {now:?}, {stood}, {looked_again}");
            let broker = UnderLatest::new();
            let mut src = broker.source(then);
            let key = tp("t", 0);
            let keys = std::slice::from_ref(&key);
            assert!(src.group_offsets(keys).is_some(), "the coordinator is up");
            src.stored_since.insert(key.clone(), 0);
            src.note_group_stands_at(&key, Some(stood));
            if looked_again {
                src.note_group_stands_at(&key, None);
            }
            src.topic_ids.ids.insert("t".into(), now.map(str::to_owned));

            answer_offsets_with(&broker.cluster, &[0, UNSUPPORTED_VERSION]);
            let (unpinned, lines) = logged(|| src.pin_latest_starts(keys));
            assert_eq!(unpinned, [], "{case}: {lines:#?}");
            pinned.push((case.clone(), src.position(&key)));
            wanted.push((case, Some(from)));
            warnings.push(one_line(&lines, "does not look offsets up by time").to_owned());
        }
        assert_eq!(pinned, wanted);
        for (said, (case, from)) in warnings.iter().zip(wanted) {
            assert!(said.starts_with("WARN"), "{case}: {said}");
            let at_beginning = said.contains("from the beginning of its log");
            assert_eq!(at_beginning, from == Some(0), "{case}: {said}");
        }
    }

    /// Where the log begins is not known now: the partition waits, and is not
    /// pinned at a place that can skip records.
    #[test]
    fn a_waiting_partition_is_not_pinned_while_the_beginning_is_not_known() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let key = tp("t", 0);
        let keys = std::slice::from_ref(&key);
        assert!(src.group_offsets(keys).is_some(), "the coordinator is up");
        src.stored_since.insert(key.clone(), 0);
        src.note_group_stands_at(&key, Some(3));

        let codes = [0, UNSUPPORTED_VERSION, OFFSET_NOT_AVAILABLE];
        answer_offsets_with(&broker.cluster, &codes);
        assert_eq!(src.pin_latest_starts(keys), keys);
        assert_eq!(src.position(&key), None);
    }

    /// Where the time is not enough for all, it is not the same partitions that
    /// are left out every time.
    #[test]
    fn another_partition_is_asked_for_first_each_time() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let keys = [tp("t", 0), tp("t", 1)];
        let limit = Duration::from_secs(5);
        let mut refused = BTreeSet::new();
        for _ in 0..40 {
            let code = OFFSET_NOT_AVAILABLE;
            answer_offsets_with(&broker.cluster, &[code, code, 0]);
            let ends = list_offsets_within(src.consumer().unwrap(), &keys, Offset::End, limit);
            assert_eq!(ends.len(), 1);
            refused.extend(keys.iter().filter(|key| !ends.contains_key(*key)));
        }
        assert_eq!(refused.len(), 2, "{refused:?}");
    }

    /// The leader refuses both together. The time is over while the first is asked
    /// for by itself, and the other is not said to have had no answer.
    #[test]
    fn a_partition_that_was_not_reached_in_time_is_said_to_be_that() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let keys = [tp("t", 0), tp("t", 1)];
        // The second time the connection is known to be up.
        for _ in 0..2 {
            let known = src.ask_leaders(&keys, Offset::End);
            assert!(known.iter().all(|(_, end)| *end == Ok(5)), "{known:?}");
        }

        // More than half of the time for a question, so that the second runs out of
        // it, and as little as that allows: a busy host may be late with the first.
        let slow = Duration::from_millis(2_600);
        broker.cluster.broker_round_trip_time(1, slow).unwrap();
        answer_offsets_with(&broker.cluster, &[OFFSET_NOT_AVAILABLE]);
        let answers = src.ask_leaders(&keys, Offset::End);
        for why in ["did not answer within", "was not reached in time"] {
            let said = |end: &Result<i64, String>| end.as_ref().is_err_and(|e| e.contains(why));
            let count = answers.iter().filter(|(_, end)| said(end)).count();
            assert_eq!(count, 1, "{why}: {answers:?}");
        }
    }

    /// One partition whose leader refuses the end of its log for as long as it is
    /// idle must not switch the stall check off for the others (#623, #727). The
    /// client library answers for none of them if one is refused.
    #[test]
    fn a_partition_that_is_refused_does_not_hide_the_stall_of_another() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let keys = [tp("t", 0), tp("t", 1)];
        src.consumer().unwrap();
        src.assigned = keys.to_vec();
        src.liveness.stall_after = Some(Duration::ZERO);
        for key in &keys {
            src.delivered.insert(key.clone(), 2);
            let run = IdleRun {
                passes: STALL_PASSES,
                since: Instant::now(),
            };
            src.liveness.idle.insert(key.clone(), run);
        }
        // Both together, and then each by itself.
        let refused = OFFSET_NOT_AVAILABLE;
        answer_offsets_with(&broker.cluster, &[refused, refused, 0]);
        let ((), lines) = logged(|| src.check_stalled_partitions(&[]));
        assert_eq!(src.stall_recoveries(), 1, "{lines:#?}");
        one_line(&lines, "after stall");
    }

    /// Whether the log still holds what a window needs is known from its start
    /// alone. A leader that refuses its end must not keep the window waiting.
    #[test]
    fn a_window_that_retention_has_cut_is_refused_without_the_end_of_the_log() {
        let broker = UnderLatest::new();
        let mut src = broker.source(None);
        let key = tp("t", 0);
        src.consumer().unwrap();
        src.assigned = vec![key.clone()];
        // The mock broker's logs start at 0, so the window has to start below.
        src.cuts.insert(key, BTreeMap::from([(4, -1)]));
        answer_offsets_with(&broker.cluster, &[0, OFFSET_NOT_AVAILABLE]);
        src.refuse_expired_cuts();
        assert_eq!(src.refused_cuts.len(), 1);
        assert!(src.cuts.is_empty());
    }

    /// Audit K8, with answers of a broker: an error that passes ends one pass.
    /// No partition is left out for it, and every record is read once.
    #[tokio::test]
    async fn a_passing_error_of_a_fetch_leaves_no_partition_out() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
        let mut broker = UnderLatest::new();
        broker.cfg.auto_offset_reset = "earliest".into();
        broker.cluster.request_errors(
            RDKafkaApiKey::Fetch,
            &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_INVALID_MSG],
        );
        let mut src = broker.source(Some("inc-1"));
        let topic = DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: "t".into(),
            format: TelemetryFormat::Raw,
        };
        let mut read = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        while read.len() < 10 && Instant::now() < deadline {
            let wait = Duration::from_secs(1);
            let topics = std::slice::from_ref(&topic);
            let pass = src.read_all_batch_candidates(topics, 1000, 1 << 20, wait);
            // The pass that gets the error fails.
            let outcomes = pass
                .await
                .map_or_else(|_| Vec::new(), |report| report.outcomes);
            for batch in outcomes
                .into_iter()
                .flat_map(|o| o.result.unwrap_or_default())
            {
                if let ProgressMarker::Kafka {
                    partition,
                    start_offset,
                    end_offset,
                    ..
                } = batch.progress_end
                {
                    read.extend((start_offset..=end_offset).map(|at| (partition, at)));
                }
            }
            assert!([0, 1]
                .iter()
                .all(|p| !src.unreadable.leaves_out(&tp("t", *p))));
        }
        read.sort_unstable();
        let all: Vec<(i32, i64)> = (0..2).flat_map(|p| (0..5).map(move |at| (p, at))).collect();
        assert_eq!(read, all);
        let said = src.warnings.allow("unreadable", Instant::now());
        assert!(said.is_none(), "the error did come");
    }

    /// `earliest` finds the beginning of the log at every start: nothing is
    /// asked for and nothing committed.
    #[test]
    fn under_earliest_no_start_is_committed() {
        let mut broker = UnderLatest::new();
        broker.cfg.auto_offset_reset = "earliest".into();
        let mut src = broker.source(Some("inc-1"));
        let start = (Some(Offset::Stored), None);
        assert_eq!(start_both(&mut src), [start.clone(), start]);
        src.from_beginning.insert(tp("t", 0));
        src.start_from_beginning(&[tp("t", 0)]);
        assert!(src.starts.is_empty());
    }

    /// Review of #675: a partition whose records in a pass were all rejected
    /// (its topic filled its budget first) or discarded is pinned at the
    /// first of them, so the forced re-assign does not put it back at
    /// `Offset::Stored`, which under `latest` resolves past them. A partition
    /// that already holds a position keeps it.
    #[test]
    fn a_partition_whose_records_were_all_rejected_is_pinned_at_the_first() {
        let mut src = latest_source_assigned_to(&[]);
        src.cursors
            .entry(tp("read", 0))
            .or_default()
            .last_read_offset = Some(9);
        src.cursors
            .entry(tp("ledger", 0))
            .or_default()
            .committed_offset = Some(4);
        src.pin_unkept_deliveries(vec![
            (tp("fresh", 0), 17),
            (tp("read", 0), 10),
            (tp("ledger", 0), 7),
        ]);
        let pin = |key: &(String, i32)| src.cursors.get(key).and_then(|c| c.committed_offset);
        assert_eq!(
            pin(&tp("fresh", 0)),
            Some(17),
            "pinned at the first rejected record"
        );
        assert_eq!(pin(&tp("read", 0)), None, "a read head wins");
        assert_eq!(
            pin(&tp("ledger", 0)),
            Some(4),
            "a commit or ledger position wins"
        );
    }

    /// The report carries one entry per topic (#361): the topic names the
    /// stream, and the stream names the tenant the loss is charged to — one
    /// adapter-wide sum could only ever land on the engine default.
    #[test]
    fn losses_on_two_topics_are_reported_separately_not_as_one_sum() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        // Seed the accumulator as report_retention_gaps does: once per
        // (topic, partition) observation, merged by topic.
        *src.pending_lost.entry("t_a".into()).or_insert(0) += 3;
        *src.pending_lost.entry("t_a".into()).or_insert(0) += 4;
        *src.pending_lost.entry("t_b".into()).or_insert(0) += 5;

        let delivered = src.take_pending_losses();
        let entries: Vec<(&str, u64)> = delivered
            .iter()
            .map(|l| (l.source_name.as_str(), l.records))
            .collect();
        assert_eq!(
            entries,
            vec![("t_a", 7), ("t_b", 5)],
            "partitions of one topic merge (they share a stream and a tenant), \
             topics never do — a single sum would charge t_b's loss to \
             whatever tenant t_a resolves to, or both to the engine default"
        );
    }

    /// The bookmark lives exactly as long as the broker-side subject it
    /// describes (#361): a topic recreated under a pruned name starts from
    /// its own cursor, while the pending count — loss already OBSERVED — is
    /// owed to the counter even after its topic died.
    #[test]
    fn a_dead_topics_loss_bookmark_is_dropped_so_a_recreated_topic_counts_its_own_loss() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        src.counted_lost.insert(("live".into(), 0), counted_to(350));
        src.counted_lost.insert(("dead".into(), 0), counted_to(350));
        src.pending_lost.insert("dead".into(), 9);

        src.prune_partition_cache(&["live".to_string()]);

        assert_eq!(
            src.counted_lost.get(&("live".into(), 0)),
            Some(&counted_to(350)),
            "a live topic's bookmark must survive the prune, or every \
             discovery cycle would re-count its whole standing gap"
        );
        assert!(
            !src.counted_lost.contains_key(&("dead".into(), 0)),
            "a topic absent from live metadata can never report that gap \
             again — keeping its bookmark would score a recreated topic's \
             real loss zero until the new watermark passed the stale one"
        );
        assert_eq!(
            src.pending_lost.get("dead"),
            Some(&9),
            "observed loss is owed to the counter even if its topic died; \
             pruning it would drop a count the warn line already announced"
        );
    }

    /// REGRESSION shape for the delivery half of #361: the check observes a
    /// gap and advances the bookmark, but its count reaches the engine only
    /// on a pass that returns Ok — and the bookmark scores the same gap zero
    /// on every later check. Without the accumulator, a pass that failed
    /// after the check turned "counted exactly once" into "at most once".
    #[test]
    fn a_count_observed_in_a_failed_pass_is_delivered_by_the_next_successful_one() {
        let mut src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        // Stage what a failed pass leaves behind: the observation accrued and
        // the bookmark advanced, then the pass returned Err and the report —
        // the only vehicle to the engine — was dropped.
        *src.pending_lost.entry("t".into()).or_insert(0) += 250;
        src.counted_lost.insert(("t".into(), 0), counted_to(350));

        assert_eq!(
            newly_lost(Some(100), 350, Some(&counted_to(350))),
            0,
            "the next check scores the unchanged gap zero — the bookmark \
             dedupes observation, so delivery cannot rely on re-observing"
        );
        let delivered = src.take_pending_losses();
        let entries: Vec<(&str, u64)> = delivered
            .iter()
            .map(|l| (l.source_name.as_str(), l.records))
            .collect();
        assert_eq!(
            entries,
            vec![("t", 250)],
            "the first pass that completes pays the debt: the counter must \
             never read 0 while the warn line said 250 records were lost"
        );
        assert!(
            src.take_pending_losses().is_empty(),
            "the drain empties the accumulator, so a second successful pass \
             delivers nothing — anything else double-counts the same loss"
        );
    }

    /// #721: the client certificate and key reach librdkafka as its own
    /// settings, and a half-configured pair is refused before a connection.
    #[test]
    fn mutual_tls_settings_reach_the_client() {
        let mut c = cfg();
        c.security_protocol = Some("SSL".into());
        c.ssl_ca_location = Some("/etc/kafka/ca.pem".into());
        c.ssl_certificate_location = Some("/etc/kafka/client.pem".into());
        c.ssl_key_location = Some("/etc/kafka/client.key".into());
        let cc = build_client_config(&c).unwrap();
        assert_eq!(
            cc.get("ssl.certificate.location"),
            Some("/etc/kafka/client.pem")
        );
        assert_eq!(cc.get("ssl.key.location"), Some("/etc/kafka/client.key"));
        assert_eq!(cc.get("ssl.key.password"), None);
        assert_eq!(cc.get("security.protocol"), Some("SSL"));
        c.ssl_key_location = None;
        assert!(
            build_client_config(&c).is_err(),
            "a certificate without its key"
        );
        let err = require_secret_env(
            "ssl_key_password_env",
            "the client key's passphrase",
            "KEY_PW",
            Err(std::env::VarError::NotPresent),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("ssl_key_password_env names $KEY_PW"), "{err}");
        assert!(err.contains("without the client key's passphrase"), "{err}");
    }

    #[test]
    fn never_enables_auto_commit() {
        let cc = build_client_config(&cfg()).expect("config without secrets builds");
        assert_eq!(cc.get("enable.auto.commit"), Some("false"));
    }

    /// A codec that is not built in stops the read pass at the first batch
    /// compressed with it, for every topic.
    #[test]
    fn every_kafka_codec_is_built_in() {
        let config = build_client_config(&cfg()).unwrap();
        let config = config.create_native_config().unwrap();
        let features = config.get("builtin.features").unwrap();
        let features: Vec<_> = features.split(',').map(str::trim).collect();
        for codec in ["gzip", "snappy", "lz4", "zstd"] {
            assert!(features.contains(&codec), "{codec}: {features:?}");
        }
    }

    #[test]
    fn missing_password_env_is_a_config_error_not_a_silent_downgrade() {
        // The operator asked for SASL by naming an env var. If that var is not
        // set we must REFUSE, not connect without a password.
        let err = require_password_env("VTOP_PW_VAR", Err(std::env::VarError::NotPresent))
            .expect_err("missing secret must fail");
        assert!(
            matches!(err, VtopError::Config(_)),
            "must be a Config error, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("VTOP_PW_VAR"),
            "should name the variable: {msg}"
        );
        assert!(msg.contains("not set"), "should say it is not set: {msg}");
    }

    #[test]
    #[cfg(unix)]
    fn non_unicode_password_env_is_reported_as_such_not_as_missing() {
        use std::os::unix::ffi::OsStringExt;
        let bad = std::ffi::OsString::from_vec(vec![0xff, 0xfe]);
        let err = require_password_env("VTOP_PW_VAR", Err(std::env::VarError::NotUnicode(bad)))
            .expect_err("unreadable secret must fail");
        assert!(matches!(err, VtopError::Config(_)));
        let msg = err.to_string();
        assert!(msg.contains("VTOP_PW_VAR"));
        assert!(
            msg.contains("Unicode"),
            "a set-but-unreadable value must not be reported as 'not set': {msg}"
        );
    }

    #[test]
    fn password_env_that_is_set_is_applied() {
        let pw = require_password_env("VTOP_PW_VAR", Ok("hunter2".to_string()))
            .expect("present secret resolves");
        assert_eq!(pw, "hunter2");
    }

    #[test]
    fn topic_filters_apply() {
        let src = KafkaSource::new(cfg(), TelemetryFormat::Cef).unwrap();
        assert!(src.topic_allowed("app_events"));
        assert!(!src.topic_allowed("__consumer_offsets"));
    }

    // The single poll loop (#96 A1) interleaves messages from EVERY topic and
    // partition; MultiTopicAcc is the demux that turns that stream back into
    // per-(topic, partition) units. These tests pin the demux and budget logic
    // without a broker.

    /// #626: a partition rebuilding a window stops at the window's last
    /// offset. Offsets above it are rejected without counting against the
    /// topic's budget (another partition of the topic keeps reading), the
    /// kept offsets stay contiguous, and a partition whose first delivered
    /// offset is already past the end (retention moved past the range) drops
    /// the bound and reads on.
    #[test]
    fn multi_topic_acc_stops_a_rebuilt_partition_at_its_until_offset() {
        let mut acc = MultiTopicAcc::new(1, 10, usize::MAX);
        acc.until.insert((0, 0), 11);
        acc.until.insert((0, 2), 4);
        assert!(acc.push(0, 0, 10, b"a".to_vec()));
        assert!(acc.push(0, 0, 11, b"b".to_vec()));
        assert!(acc.at_until(0, 0));
        assert!(!acc.push(0, 0, 12, b"next window".to_vec()), "past the end");
        assert!(!acc.is_full(0), "a rejected offset is not counted");
        assert!(acc.push(0, 1, 0, b"other partition".to_vec()));
        // Partition 2's range [.., 4] is gone: its first offset is 9.
        assert!(!acc.is_full(0));
        assert_eq!(acc.unreachable, vec![]);
        let kept_9 = acc.push(0, 2, 9, b"after retention".to_vec());
        assert!(kept_9, "the bound is dropped, the read goes on");
        assert_eq!(acc.unreachable, vec![(0, 2, 4)]);
        let parts = acc.into_sorted();
        let p0 = parts.iter().find(|(_, p, _)| *p == 0).unwrap();
        assert_eq!((p0.2.start_offset, p0.2.end_offset), (10, 11));
        assert_eq!(p0.2.records.len(), 2);
    }

    /// Review of #626 PR 3: a window being rebuilt whose remaining offsets
    /// the log no longer holds is refused from the low watermark alone, so an
    /// idle partition does not hold it for ever. A cut whose remaining range
    /// is still held, or that the read has passed, is left alone.
    /// Review of #626 PR 3: partitions whose leaders do not answer cost a
    /// pass at most the round's budget, however many there are, so the poll
    /// of the healthy partitions that follows is not held up behind them; and
    /// the rotation reaches every partition, the healthy one included. Five
    /// of six queries stall for the whole timeout they are given.
    ///
    /// How many stalled queries fit in one round depends on how closely the
    /// OS keeps to a 200 ms sleep: on a loaded macOS runner it overshoots by
    /// more than the 50 ms the budget leaves, so a round asks one partition,
    /// not two. The rotation is therefore checked round by round from the
    /// partitions each round asked (it starts where the last stopped, skips
    /// none, and asks at least one), not from a round count that assumes two
    /// fit; six rounds of at least one each reach all six partitions.
    #[test]
    fn a_round_of_stalled_watermark_queries_is_bounded_and_rotates() {
        let keys: Vec<(String, i32)> = (0..6).map(|p| ("t".to_owned(), p)).collect();
        let per_query = Duration::from_millis(200);
        let budget = Duration::from_millis(250);
        let stalled = |key: &(String, i32), timeout: Duration| {
            if key.1 == 5 {
                Some(7)
            } else {
                std::thread::sleep(timeout);
                None
            }
        };
        let mut at = 0;
        let mut asked_in_all: Vec<i32> = Vec::new();
        let mut healthy = None;
        for round in 0..keys.len() {
            let mut asked: Vec<i32> = Vec::new();
            let started = Instant::now();
            let (found, next) = watermark_round(
                &keys,
                at,
                budget,
                per_query,
                |key: &(String, i32), timeout: Duration| {
                    asked.push(key.1);
                    stalled(key, timeout)
                },
            );
            let took = started.elapsed();
            assert!(
                took < Duration::from_millis(500),
                "round {round} stops at its budget, not at 5 x the query timeout: {took:?}"
            );
            assert!(!asked.is_empty(), "round {round} asked no partition");
            let in_turn: Vec<i32> = (0..asked.len())
                .map(|i| ((at + i) % keys.len()) as i32)
                .collect();
            assert_eq!(
                asked, in_turn,
                "round {round} starts at partition {at}, where the last one stopped, and skips none"
            );
            assert_eq!(
                next,
                (at + asked.len()) % keys.len(),
                "round {round} asked {asked:?}: the next round starts after the last one asked"
            );
            asked_in_all.extend(&asked);
            at = next;
            if let Some(answer) = found.iter().find(|(k, _)| k.1 == 5) {
                healthy = Some(answer.1);
                break;
            }
            assert!(found.is_empty(), "only partition 5 answers: {found:?}");
        }
        assert_eq!(
            healthy,
            Some(7),
            "every partition is asked in turn; asked {asked_in_all:?} over six rounds"
        );
        assert!(
            (0..6).all(|p| asked_in_all.contains(&p)),
            "every partition was asked before the healthy one answered: {asked_in_all:?}"
        );
    }

    #[test]
    fn expired_cuts_are_found_from_the_low_watermark() {
        let cuts: BTreeMap<i64, i64> = [(19, 0), (39, 20)].into_iter().collect();
        // Ten of the first window read; the log now starts at 20.
        assert_eq!(expired_cuts(&cuts, Some(10), 20), vec![(19, 0)]);
        // The log still holds offset 10 on: nothing expired.
        assert_eq!(expired_cuts(&cuts, Some(10), 10), vec![]);
        // Nothing read yet, the log starts at 5: the first window is short.
        assert_eq!(expired_cuts(&cuts, None, 5), vec![(19, 0)]);
        // The log starts at 25: both windows' remaining ranges are short.
        assert_eq!(expired_cuts(&cuts, Some(10), 25), vec![(19, 0), (39, 20)]);
        // The read is past the first window: only the second is judged.
        assert_eq!(expired_cuts(&cuts, Some(30), 31), vec![(39, 20)]);
    }

    #[test]
    fn multi_topic_acc_demuxes_by_topic_and_partition() {
        // Topic indices: 0 = "t_a", 1 = "t_b" (the caller maps names once).
        let mut acc = MultiTopicAcc::new(2, usize::MAX, usize::MAX);
        // Interleaved arrival order across two topics and two partitions.
        assert!(acc.push(0, 0, 10, b"a0".to_vec()));
        assert!(acc.push(1, 0, 5, b"b0".to_vec()));
        assert!(acc.push(0, 1, 20, b"a1".to_vec()));
        assert!(acc.push(0, 0, 11, b"a0b".to_vec()));
        assert_eq!(acc.total_records, 4);

        let sorted = acc.into_sorted();
        let keys: Vec<(usize, i32)> = sorted.iter().map(|&(t, p, _)| (t, p)).collect();
        // Deterministic order: by topic index, then partition.
        assert_eq!(keys, vec![(0, 0), (0, 1), (1, 0)]);
        // Same partition accumulates in arrival order and tracks the offset range.
        let (_, _, a0) = &sorted[0];
        assert_eq!(a0.records, vec![b"a0".to_vec(), b"a0b".to_vec()]);
        assert_eq!((a0.start_offset, a0.end_offset), (10, 11));
        // Different partitions of the same topic never mix.
        let (_, _, a1) = &sorted[1];
        assert_eq!(a1.records, vec![b"a1".to_vec()]);
        assert_eq!((a1.start_offset, a1.end_offset), (20, 20));
    }

    #[test]
    fn multi_topic_acc_enforces_record_budget_per_topic() {
        // Budget of 2 records PER TOPIC: a busy topic (idx 0) must not eat
        // another topic's allowance (an aggregate budget would let one topic
        // take topic_count x max_bytes in a single unit — P1 review on #106).
        let (busy, quiet) = (0usize, 1usize);
        let mut acc = MultiTopicAcc::new(2, 2, usize::MAX);
        assert!(acc.push(busy, 0, 0, b"r".to_vec()));
        assert!(!acc.is_full(busy));
        assert!(acc.push(busy, 0, 1, b"r".to_vec()));
        assert!(acc.is_full(busy), "at budget after the second record");
        // busy is now at budget: further messages are REJECTED, not kept.
        assert!(!acc.push(busy, 0, 2, b"r".to_vec()));
        assert!(
            !acc.push(busy, 1, 0, b"r".to_vec()),
            "budget spans the topic's partitions"
        );
        // The quiet topic still has its own full allowance.
        assert!(acc.push(quiet, 0, 0, b"r".to_vec()));
        assert!(!acc.all_full(2), "quiet topic below budget");
        assert!(acc.push(quiet, 0, 1, b"r".to_vec()));
        assert!(acc.all_full(2), "both topics at budget ends the pass");
        // The rejected offset 2 was never recorded: busy p0 ends at offset 1,
        // so the cursor advance re-reads offset 2 next pass (no gap, no loss).
        let sorted = acc.into_sorted();
        let busy_p0 = sorted
            .iter()
            .find(|&&(t, p, _)| t == busy && p == 0)
            .unwrap();
        assert_eq!(busy_p0.2.end_offset, 1);
        assert_eq!(busy_p0.2.records.len(), 2);
    }

    #[test]
    fn the_buffers_of_all_partitions_are_reckoned_from_the_pass() {
        let mut acc = MultiTopicAcc::new(2, usize::MAX, usize::MAX);
        let partitions = [vec![0, 1, 2], vec![0]];
        assert_eq!(acc.if_each_partition_is_filled(&partitions), 0);
        assert!(acc.push(0, 0, 0, vec![0; 36]));
        assert!(acc.push(0, 1, 0, vec![0; 100]));
        assert!(acc.push(1, 0, 0, Vec::new()));
        // Three partitions of 136 bytes and two records, one of one record.
        let filled = 3 * (136 + 2 * 64) + 64;
        assert_eq!(acc.if_each_partition_is_filled(&partitions), filled);
    }

    #[test]
    fn a_topic_is_full_alone_while_no_other_gave_a_record_or_failed() {
        let full = |others: fn(&mut MultiTopicAcc)| {
            let mut acc = MultiTopicAcc::new(2, 1, 100);
            assert!(!acc.is_full_alone(0));
            assert!(acc.push(0, 0, 0, vec![0]));
            others(&mut acc);
            (acc.is_full_alone(0), acc.is_full_alone(1))
        };
        assert_eq!(full(|_| ()), (true, false));
        assert_eq!(full(|acc| acc.fail_topic(1)), (false, false));
        assert_eq!(
            full(|acc| assert!(acc.push(1, 0, 0, vec![0]))),
            (false, false)
        );
        let mut acc = MultiTopicAcc::new(2, 2, 100);
        assert!(acc.push(1, 0, 0, vec![0]));
        assert!(acc.push(0, 0, 0, vec![0]) && acc.push(0, 0, 1, vec![0]));
        assert!(!acc.is_full_alone(0), "the other gave one and is not full");
    }

    /// #1370: a topic without a record does not hold up the backlog of another:
    /// the pass ends with the full topic, and nothing is paused. Not if no other
    /// pass follows: then the pass lasts as long as it may, for the other topic.
    /// And not once the other topic gives something.
    #[tokio::test]
    async fn a_quiet_topic_does_not_hold_up_a_backlog() {
        let (_cluster, mut src, sources, send) = on_topics(&["busy", "quiet"], 1);
        send("busy", 0, 60);
        // The records of both topics in the next full pass, and what is paused.
        async fn full_pass(
            src: &mut KafkaSource,
            sources: &[DiscoveredSource],
            follows: bool,
        ) -> (Vec<usize>, Vec<(String, i32)>) {
            for _ in 0..20 {
                let gave = pass_of_five(src, sources, follows, Duration::from_secs(2)).await;
                if gave[0] == 5 {
                    return (gave, src.paused.clone());
                }
            }
            panic!("no pass was full");
        }
        let paused = vec![tp("busy", 0)];
        for _ in 0..3 {
            let pass = full_pass(&mut src, &sources, true).await;
            assert_eq!(pass, (vec![5, 0], Vec::new()));
        }
        // It holds for one pass only.
        let pass = full_pass(&mut src, &sources, false).await;
        assert_eq!(pass, (vec![5, 0], paused.clone()), "no pass follows");
        // The pause emptied the client's queue, so both topics are fetched now.
        send("quiet", 0, 3);
        let mut of_quiet = 0;
        for _ in 0..8 {
            let (gave, now_paused) = full_pass(&mut src, &sources, true).await;
            // Its records can come behind those that fill the busy topic. Then
            // they are the first of the next pass.
            let expected = if gave[1] > 0 { &paused } else { &Vec::new() };
            assert_eq!(&now_paused, expected, "{gave:?}");
            of_quiet += gave[1];
            if of_quiet == 3 {
                return;
            }
        }
        panic!("{of_quiet} of 3 records of the quiet topic");
    }

    /// A source over topics on a cluster in this process, and a way to write to
    /// a partition of them.
    #[allow(clippy::type_complexity)]
    fn on_topics(
        names: &[&str],
        partitions: i32,
    ) -> (
        rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
        KafkaSource,
        Vec<DiscoveredSource>,
        impl Fn(&str, i32, usize),
    ) {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
        for name in names {
            cluster.create_topic(name, partitions, 1).unwrap();
        }
        // All that is sent at once is one batch, so the client has all of it.
        let mut of_producer = build_client_config(&cfg).unwrap();
        of_producer.set("linger.ms", "500");
        let producer: BaseProducer = of_producer.create().unwrap();
        let send = move |name: &str, partition: i32, records: usize| {
            for _ in 0..records {
                let record = BaseRecord::<(), str>::to(name).partition(partition);
                producer.send(record.payload("x")).unwrap();
            }
            producer.flush(Duration::from_secs(10)).unwrap();
        };
        let sources = names.iter().map(|name| DiscoveredSource {
            source_type: SourceType::Kafka,
            source_name: name.to_string(),
            format: TelemetryFormat::Raw,
        });
        let src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        (cluster, src, sources.collect(), send)
    }

    /// The records each topic gave in one pass of at most five for each.
    async fn pass_of_five(
        src: &mut KafkaSource,
        sources: &[DiscoveredSource],
        follows: bool,
        wait: Duration,
    ) -> Vec<usize> {
        if follows {
            src.another_pass_follows();
        }
        let report = src.read_all_batch_candidates(sources, 5, 1000, wait).await;
        let mut gave = vec![0; sources.len()];
        for outcome in report.unwrap().outcomes {
            let reads = outcome.result.unwrap();
            gave[outcome.source_index] = reads.iter().map(|read| read.records.len()).sum();
        }
        gave
    }

    /// #1370: of two topics with a backlog the one that is full first in a pass
    /// is paused, and the client drops what it holds of it. The other one does
    /// not go on alone then, though its next records are there at once: the
    /// paused topic is owed its turn. Not for ever: it can have had no more.
    #[tokio::test]
    async fn a_paused_topic_has_its_turn_before_another_goes_on_alone() {
        let (_cluster, mut src, sources, send) = on_topics(&["a", "b"], 1);
        send("a", 0, 200);
        send("b", 0, 200);
        let long = Duration::from_secs(10);
        for round in 0..3 {
            // Both are full, and the one that was full first is paused.
            let mut both = false;
            for _ in 0..5 {
                both = pass_of_five(&mut src, &sources, false, long).await == [5, 5];
                if both {
                    break;
                }
            }
            assert!(both, "round {round}: no pass in which both are full");
            assert_eq!(src.paused.len(), 1, "round {round}: {:?}", src.paused);
            let gave = pass_of_five(&mut src, &sources, true, long).await;
            assert_eq!(gave, [5, 5], "round {round}");
        }
        // Three seconds later nothing is owed any more.
        assert_eq!(src.owed.len(), 1);
        let long_ago = Instant::now().checked_sub(OWED_FOR).unwrap();
        src.owed.values_mut().for_each(|since| *since = long_ago);
        let gave = pass_of_five(&mut src, &sources, true, long).await;
        assert!(gave.contains(&0) && gave.contains(&5), "{gave:?}");
    }

    /// #1370: a partition whose records wait in the client behind the backlog of
    /// another one looks like a stalled one. The next pass listens for it alone
    /// before anything is restarted: that would drop the records, and put it at
    /// the end again. One that is stalled is still restarted, during the backlog.
    #[tokio::test]
    async fn a_partition_behind_a_backlog_is_listened_for_before_it_is_restarted() {
        let (_cluster, mut src, sources, send) = on_topics(&["busy", "small"], 1);
        src.hold_off_stall_check_for(Duration::ZERO);
        let short = Duration::from_millis(250);
        send("busy", 0, 2000);
        while pass_of_five(&mut src, &sources, true, short).await[0] == 0 {}
        // Behind what the client holds of the busy topic: 400 passes.
        send("small", 0, 3);
        tokio::time::sleep(Duration::from_secs(1)).await;
        src.liveness.last_check = None;
        let mut passes = 0;
        loop {
            let gave = pass_of_five(&mut src, &sources, true, short).await;
            passes += 1;
            if gave[1] > 0 {
                break;
            }
            assert!(passes < 100, "nothing of the small topic");
        }
        assert_eq!(src.stall_recoveries(), 0, "after {passes} passes");
        assert!(src.paused.contains(&tp("busy", 0)), "{:?}", src.paused);
        // Not in a last pass: every topic has its turn in it.
        src.listen_for = vec![tp("small", 0)];
        let wait = Duration::from_secs(5);
        let gave = pass_of_five(&mut src, &sources, false, wait).await;
        assert_eq!(gave[0], 5, "a last pass");

        // Paused behind the adapter: it gives nothing, however long.
        while pass_of_five(&mut src, &sources, true, short).await[1] > 0 {}
        let mut stopped = TopicPartitionList::new();
        stopped.add_partition("small", 0);
        src.consumer.as_ref().unwrap().pause(&stopped).unwrap();
        send("small", 0, 3);
        src.liveness.last_check = None;
        let mut of_small = 0;
        let mut of_busy = 0;
        for _ in 0..150 {
            let gave = pass_of_five(&mut src, &sources, true, short).await;
            of_busy += gave[0];
            of_small += gave[1];
            if of_small > 0 {
                break;
            }
            if src.stall_recoveries() > 0 {
                // What it gives now can come behind the backlog again.
                src.liveness.last_check = None;
            }
        }
        assert!(of_small > 0, "it was not restarted");
        assert!(src.stall_recoveries() > 0);
        assert!(of_busy > 0, "the backlog was read meanwhile");
    }

    /// #1370: a pass that listens can be full before it has heard of every
    /// partition. The next one listens for the others alone, and so on, so a
    /// stalled one among them is found while the backlog lasts.
    #[tokio::test]
    async fn a_stalled_partition_is_found_behind_one_that_is_listened_for_as_well() {
        let names = ["busy", "live", "stopped"];
        let (_cluster, mut src, sources, send) = on_topics(&names, 1);
        src.hold_off_stall_check_for(Duration::ZERO);
        let short = Duration::from_millis(250);
        send("busy", 0, 2000);
        while pass_of_five(&mut src, &sources, true, short).await[0] == 0 {}
        // Paused behind the adapter.
        let mut stopped = TopicPartitionList::new();
        stopped.add_partition("stopped", 0);
        src.consumer.as_ref().unwrap().pause(&stopped).unwrap();
        send("live", 0, 200);
        send("stopped", 0, 3);
        tokio::time::sleep(Duration::from_secs(1)).await;
        src.liveness.last_check = None;
        let mut passes = 0;
        while pass_of_five(&mut src, &sources, true, short).await[1] == 0 {
            passes += 1;
            assert!(passes < 100, "nothing of the live topic");
        }
        assert_eq!(src.stall_recoveries(), 0);
        assert_eq!(src.listen_for, [tp("stopped", 0)]);
        // Nothing else to listen for, so this one runs its full time.
        let gave = pass_of_five(&mut src, &sources, true, short).await;
        assert_eq!(gave, [0, 0, 0]);
        assert_eq!(src.stall_recoveries(), 1);
        assert!(src.listen_for.is_empty(), "{:?}", src.listen_for);
    }

    /// #1370: passes do not listen one after the other for ever. After ten
    /// seconds what gave nothing is restarted, though the pass was full.
    #[tokio::test]
    async fn after_ten_seconds_of_listening_the_rest_is_restarted() {
        let (_cluster, mut src, sources, send) = on_topics(&["live", "stopped"], 1);
        send("live", 0, 200);
        let short = Duration::from_millis(250);
        while pass_of_five(&mut src, &sources, true, short).await[0] == 0 {}
        // Paused behind the adapter.
        let mut stopped = TopicPartitionList::new();
        stopped.add_partition("stopped", 0);
        src.consumer.as_ref().unwrap().pause(&stopped).unwrap();
        send("stopped", 0, 3);
        for (listening, restarted) in [(Duration::ZERO, 0), (LISTEN_AT_MOST, 1)] {
            src.listen_for = vec![tp("live", 0), tp("stopped", 0)];
            src.listening_since = Instant::now().checked_sub(listening);
            let gave = pass_of_five(&mut src, &sources, true, short).await;
            assert_eq!(gave, [5, 0], "{listening:?}");
            assert_eq!(src.stall_recoveries(), restarted, "{listening:?}");
            assert_eq!(src.listen_for.is_empty(), restarted == 1, "{listening:?}");
        }
        // The next time they listen, the ten seconds begin again.
        pass_of_five(&mut src, &sources, true, short).await;
        assert_eq!(src.listening_since, None);
    }

    /// #1370: nor is a partition taken for a stalled one because the pass that
    /// listened for it paused its topic: another partition had filled it.
    #[tokio::test]
    async fn a_partition_is_listened_for_again_if_its_topic_was_paused() {
        let (_cluster, src, sources, send) = on_topics(&["t"], 2);
        // No room, so a full topic is always paused.
        let mut src = src.with_room_for_buffers(0);
        send("t", 0, 200);
        let long = Duration::from_secs(10);
        assert_eq!(pass_of_five(&mut src, &sources, true, long).await, [5]);
        src.listen_for = vec![tp("t", 0), tp("t", 1)];
        assert_eq!(pass_of_five(&mut src, &sources, true, long).await, [5]);
        assert_eq!(src.listen_for, [tp("t", 1)]);
        let short = Duration::from_millis(250);
        assert_eq!(pass_of_five(&mut src, &sources, true, short).await, [0]);
        assert!(src.listen_for.is_empty(), "{:?}", src.listen_for);
    }

    /// #1370: the topic whose budget ends the pass is not paused while there is
    /// room for a full buffer of each partition, and is with one byte less. It
    /// is as well after a record that did not fit: five of 4 bytes fill 20, and
    /// the sixth is over 22. A topic that is full before the pass ends is paused
    /// either way. Every record is read once and in order.
    #[tokio::test]
    async fn the_topic_that_ends_a_pass_is_paused_only_without_room() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        // (topics, max_records, max_bytes, room, whether the last is paused):
        // records of 4 bytes, three partitions of six for each topic.
        let by_records = |topics: usize| topics * 3 * 5 * (4 + 64);
        for (topics, max_records, max_bytes, room, pauses) in [
            (1, 5, 1 << 20, by_records(1), false),
            (1, 5, 1 << 20, by_records(1) - 1, true),
            (1, 1000, 20, by_records(1), false),
            (1, 1000, 22, usize::MAX, true),
            (2, 5, 1 << 20, by_records(2), false),
            (2, 5, 1 << 20, by_records(2) - 1, true),
        ] {
            let case = format!("{topics} topic(s), {max_records}, {max_bytes}, {room}");
            let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
            let names: Vec<String> = (0..topics).map(|i| format!("t{i}")).collect();
            let mut cfg = cfg();
            cfg.bootstrap_servers = vec![cluster.bootstrap_servers()];
            for name in &names {
                cluster.create_topic(name, 3, 1).unwrap();
            }
            let producer: BaseProducer = build_client_config(&cfg).unwrap().create().unwrap();
            for i in 0..18 {
                for name in &names {
                    let payload = format!("{i:04}");
                    let record = BaseRecord::<(), str>::to(name).partition(i % 3);
                    producer.send(record.payload(&payload)).unwrap();
                }
            }
            producer.flush(Duration::from_secs(10)).unwrap();
            let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw)
                .unwrap()
                .with_room_for_buffers(room);
            let sources: Vec<_> = names
                .iter()
                .map(|name| DiscoveredSource {
                    source_type: SourceType::Kafka,
                    source_name: name.clone(),
                    format: TelemetryFormat::Raw,
                })
                .collect();
            let mut read = BTreeMap::<(String, i32), Vec<i32>>::new();
            let mut full_passes = 0;
            for _ in 0..200 {
                let report = src
                    .read_all_batch_candidates(
                        &sources,
                        max_records,
                        max_bytes,
                        Duration::from_secs(2),
                    )
                    .await
                    .unwrap();
                let mut gave = BTreeMap::<String, usize>::new();
                for batch in report.outcomes.into_iter().flat_map(|o| o.result.unwrap()) {
                    let ProgressMarker::Kafka {
                        topic, partition, ..
                    } = &batch.progress_start
                    else {
                        panic!("{:?}", batch.progress_start);
                    };
                    *gave.entry(topic.clone()).or_default() += batch.records.len();
                    let of_it = read.entry((topic.clone(), *partition)).or_default();
                    of_it.extend(batch.records.iter().map(|payload| {
                        let payload = std::str::from_utf8(payload).unwrap();
                        payload.parse::<i32>().unwrap()
                    }));
                }
                // Not the last pass: no record comes that does not fit.
                if read.values().map(Vec::len).sum::<usize>() >= topics * 18 {
                    break;
                }
                if gave.len() == topics && gave.values().all(|n| *n == 5) {
                    full_passes += 1;
                    let mut paused: Vec<&str> =
                        src.paused.iter().map(|(topic, _)| topic.as_str()).collect();
                    paused.dedup();
                    let expected = if pauses { topics } else { topics - 1 };
                    assert_eq!(paused.len(), expected, "{case}: {:?}", src.paused);
                    // A topic is paused with its last record, not once one more
                    // has come that then has to be read again.
                    for (key, next) in &src.delivered {
                        let refused = Some(*next) != src.position(key);
                        assert!(!refused || max_bytes == 22, "{case}: {key:?}");
                    }
                }
            }
            assert!(full_passes > 0, "{case}: no pass was full");
            for name in &names {
                for partition in 0..3 {
                    let all: Vec<i32> = (0..18).filter(|i| i % 3 == partition).collect();
                    assert_eq!(read[&(name.clone(), partition)], all, "{case}");
                }
            }
        }
    }

    #[test]
    fn multi_topic_acc_enforces_byte_budget_per_topic() {
        let (t_a, t_b) = (0usize, 1usize);
        let mut acc = MultiTopicAcc::new(2, usize::MAX, 10);
        // 6 bytes accepted; the next push would cross the 10-byte budget and
        // is rejected without recording its offset.
        assert!(acc.push(t_a, 0, 0, vec![0u8; 6]));
        assert!(!acc.push(t_a, 0, 1, vec![0u8; 6]));
        // The topic is then full and continues to reject.
        assert!(!acc.push(t_a, 0, 2, vec![0u8; 1]));
        // Other topics are unaffected by t_a's bytes.
        assert!(acc.push(t_b, 0, 0, vec![0u8; 6]));
        assert_eq!(acc.full_topics, 1, "only t_a is at its byte budget");
        assert!(!acc.all_full(2), "t_b still has allowance");
    }

    #[test]
    fn multi_topic_acc_failure_discards_only_the_failed_topic() {
        let mut acc = MultiTopicAcc::new(2, usize::MAX, usize::MAX);
        assert!(acc.push(0, 0, 10, b"discard".to_vec()));
        assert!(acc.push(1, 0, 20, b"preserve".to_vec()));

        acc.fail_topic(0);

        assert!(acc.is_full(0));
        assert_eq!(acc.total_records, 1);
        let sorted = acc.into_sorted();
        assert_eq!(sorted.len(), 1);
        assert_eq!((sorted[0].0, sorted[0].1), (1, 0));
        assert_eq!(sorted[0].2.records, vec![b"preserve".to_vec()]);
    }

    /// #559: a partition's records carry the earliest and latest message
    /// timestamp of what was KEPT - out-of-order producer times give a range,
    /// a rejected message does not widen it, and "no timestamp" is ignored.
    #[test]
    fn a_partition_reports_the_time_range_of_the_records_it_kept() {
        let mut acc = MultiTopicAcc::new(1, 3, usize::MAX);
        for (offset, ts) in [(0, 2_000), (1, 1_000), (2, -1)] {
            assert!(acc.push(0, 0, offset, b"r".to_vec()));
            acc.note_timestamp(0, 0, ts);
        }
        // At budget: rejected, and the caller only notes kept messages.
        assert!(!acc.push(0, 0, 3, b"r".to_vec()));
        let parts = acc.into_sorted();
        assert_eq!(parts[0].2.min_ts_ms, Some(1_000));
        assert_eq!(parts[0].2.max_ts_ms, Some(2_000));
    }
}
