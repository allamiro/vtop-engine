//! The listener (#225): Kafka frames in, the bridge behind, and every gap a
//! refusal by name.
//!
//! What is served is exactly what the engine can honestly back today:
//! Metadata over the bridge's topics with one partition each, Produce of
//! uncompressed non-transactional v2 batches without headers, Fetch with the
//! long-poll emulated here (the broker returns immediately at the watermark),
//! ListOffsets LATEST and EARLIEST (the watermark and the retained floor;
//! by-timestamp has no index behind it), and — #457 — InitProducerId for
//! idempotent producers: a batch carrying the id and epoch minted here is
//! appended under that producer's own sequences, so a retry after a timeout
//! appends once. Everything else is refused with the code a client's retry
//! policy can act on, and the reason is logged where an operator reads —
//! never a silent drop, never a plausible lie.

use crate::api::{
    decode_fetch, decode_init_producer_id, decode_list_offsets, decode_metadata, decode_produce,
    encode_api_versions, encode_fetch, encode_init_producer_id, encode_list_offsets,
    encode_metadata, encode_produce, FetchPartitionResponse, FetchRequest, FetchTopicResponse,
    InitProducerIdRequest, ListOffsetsPartitionResponse, ListOffsetsRequest,
    ListOffsetsTopicResponse, MetadataBroker, MetadataRequest, MetadataResponse, MetadataTopic,
    ProducePartitionResponse, ProduceRequest, ProduceTopicResponse, TIMESTAMP_EARLIEST,
    TIMESTAMP_LATEST,
};
use crate::api_groups::{
    consumer_assignment_partitions, decode_find_coordinator, decode_heartbeat, decode_join_group,
    decode_leave_group, decode_offset_commit, decode_offset_fetch, decode_sync_group,
    encode_error_only, encode_find_coordinator, encode_join_group, encode_offset_commit,
    encode_offset_fetch, encode_sync_group, FindCoordinatorRequest, FindCoordinatorResponse,
    JoinGroupRequest, JoinGroupResponse, OffsetCommitRequest, OffsetCommitTopicResponse,
    OffsetFetchPartitionResponse, OffsetFetchRequest, OffsetFetchResponse,
    OffsetFetchTopicResponse, SyncGroupRequest, SyncGroupResponse, MAX_OFFSET_METADATA_BYTES,
};
use crate::bridge::{Bridge, Fetched, LogEnd, Sequenced};
use crate::groups::{Coordinator, GroupConfig, JoinRequest, Joined, SyncStanding};
use crate::lease::{HolderView, LeaseState, LeaseView, RangeHolder};
use crate::messages::{
    frame, unserved_api_name, write_response_header, ApiKey, ErrorCode, HeaderVerdict,
    RequestHeader, SERVED_APIS, UNSERVED_API_NAMES,
};
use crate::offsets::{Committed, OffsetStore};
use crate::records::{BatchError, RecordBatch};
use crate::refusals::{Refusal, Refusals};
use crate::topics::{Resolved, TopicMap};
use crate::turnstile::{Turn, Turnstile};
use crate::wire::{Decoder, Encoder};
use futures::FutureExt;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

mod pipeline;

/// How the gateway presents itself and bounds what it does.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// What Metadata tells clients to connect to: this listener as clients
    /// reach it, which is not always the address it bound.
    pub advertised_host: String,
    pub advertised_port: i32,
    /// The broker id this gateway answers as; the leader of every partition.
    pub node_id: i32,
    pub cluster_id: Option<String>,
    /// The partition this gateway leads (#457 slice 3). A range is a Kafka
    /// partition: this gateway serves exactly one, and every produce, fetch
    /// or list-offsets for another is refused by name so the client goes to
    /// the broker that does lead it. Offset commits for a group this gateway
    /// coordinates are a different path (#457 slice 4b): they cover every
    /// partition of the topic. Zero, and the only partition, unless a
    /// topology says otherwise.
    pub partition: i32,
    /// Every partition of the topic and the broker leading it, this one
    /// included (#457 slice 3). EMPTY means the shape every deployment has
    /// today: one partition, this gateway's, and Metadata says so — the
    /// behaviour is unchanged for anyone who never sets this.
    pub partitions: Vec<PartitionLeader>,
    /// Every member of the cluster that may serve this range, this node
    /// included (#751): what Metadata lists so a client told about a dead
    /// broker has somewhere to go. EMPTY means the brokers the topology
    /// names, which is every deployment before candidates served Kafka. The
    /// list is the same on every member; the node validates that before this
    /// gateway is built.
    pub brokers: Vec<KafkaBroker>,
    /// A request frame above this is a closed connection, not an allocation.
    pub max_frame_bytes: usize,
    /// The longest a fetch waits for data, whatever the client asked: the
    /// broker returns immediately at the watermark, so `fetch.max.wait.ms`
    /// is emulated here by polling, and this caps it.
    pub max_fetch_wait: Duration,
    pub fetch_poll_interval: Duration,
    /// The longest a produce is waited for, whatever the client's
    /// `timeout_ms`: the append itself cannot be cancelled (a real backend
    /// fsyncs), so past this the client is told `REQUEST_TIMED_OUT` while the
    /// append runs on — and a retry may then duplicate, which is the
    /// single-writer limitation the native bridge documents.
    pub max_produce_wait: Duration,
    /// The longest a request body may take to arrive once its length is
    /// read (review): a frame is read as it comes, never allocated in full
    /// on the announced length, and a peer that announces a length and
    /// stops sending is closed here rather than held.
    pub frame_read_timeout: Duration,
    /// A connection with no request for this long is closed, as Kafka's
    /// own `connections.max.idle.ms` closes one.
    pub idle_timeout: Duration,
    /// Sessions open at once. One over is accepted and closed, with a
    /// warning, so what a peer can hold here is bounded by
    /// `max_sessions * max_frame_bytes` and not by how many sockets it opens.
    pub max_sessions: usize,
    /// How long `serve` waits, after the accept loop stops, for every
    /// session to finish the request it is in and close (review): an
    /// embedder that hands its range back after `serve` returns knows no
    /// append is still in flight through the gateway.
    pub drain_timeout: Duration,
    /// How the group coordinator bounds and paces itself (#457 slice 2).
    pub groups: GroupConfig,
    /// The group protocol's ceiling (review): the longest an offset store —
    /// or a bridge call made on the group protocol's behalf: the topics a
    /// commit, a fetch or an assignment is checked against, a commit's
    /// watermark — is waited for. A commit or a fetch not answered by then is
    /// `REQUEST_TIMED_OUT`, and the embedder's drain, which adds this to its
    /// budget, never returns while such a call can still be running. Under
    /// the shortest session by default (review): a member commits on the
    /// connection it heartbeats on, so a heartbeat queued behind a commit is
    /// read after it — 5 s under Kafka's 6 s minimum, as Kafka's own
    /// `offsets.commit.timeout.ms` sits under its `group.min.session.timeout.ms`.
    pub max_offset_wait: Duration,
    /// How many produce requests of ONE connection may be in the backend at a
    /// time (#596). At 1 a session answers each request before it reads the
    /// next. Above it, the sets of an idempotent producer are handed on as soon
    /// as the one before has its place in the log's order, and are answered in
    /// the order they came. Kafka's idempotent producers keep at most 5.
    pub max_in_flight_produce: usize,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            advertised_host: "127.0.0.1".to_owned(),
            advertised_port: 9092,
            node_id: 1,
            partition: 0,
            partitions: Vec::new(),
            brokers: Vec::new(),
            cluster_id: Some("vtop".to_owned()),
            max_frame_bytes: 32 * 1024 * 1024,
            max_fetch_wait: Duration::from_secs(5),
            fetch_poll_interval: Duration::from_millis(50),
            max_produce_wait: Duration::from_secs(30),
            frame_read_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(600),
            max_sessions: 256,
            drain_timeout: Duration::from_secs(5),
            groups: GroupConfig::default(),
            max_offset_wait: Duration::from_secs(5),
            max_in_flight_produce: 1,
        }
    }
}

/// A frame's buffer starts this large and grows with the bytes received.
const INITIAL_FRAME_CAPACITY: usize = 64 * 1024;

/// What ListOffsets answers as the timestamp of a boundary lookup: unknown.
const TIMESTAMP_UNKNOWN: i64 = -1;

/// Write one framed reply, giving up when the peer has not taken it within
/// `limit`. `Ok(false)` is the give-up; a write error is the error.
async fn write_reply<W>(socket: &mut W, body: &[u8], limit: Duration) -> std::io::Result<bool>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    match tokio::time::timeout(limit, socket.write_all(&frame(body))).await {
        Ok(written) => written.map(|()| true),
        Err(_) => Ok(false),
    }
}

/// The most one Fetch response may carry, whatever `max_bytes` and each
/// partition's `partition_max_bytes` ask for (50 MiB, the default of Kafka's
/// own `fetch.max.bytes`).
///
/// Both numbers come off the wire as an `i32`. Taken as they stand, one
/// request could ask a node to read, copy and encode up to 2 GiB of log into
/// a single response, and a client can send such a request on every session
/// it holds.
const MAX_FETCH_RESPONSE_BYTES: usize = 50 * 1024 * 1024;

/// The byte budget for a whole Fetch response: what the client asked for,
/// at least one byte (the at-least-one-batch rule), at most
/// [`MAX_FETCH_RESPONSE_BYTES`].
fn fetch_response_budget(requested: i32) -> usize {
    usize::try_from(requested.max(1))
        .unwrap_or(usize::MAX)
        .min(MAX_FETCH_RESPONSE_BYTES)
}

/// Resolves when `shutdown` reads `true`; never on a dropped sender, which
/// is not a signal (see `serve`).
async fn shutdown_signalled(shutdown: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// A bridge call awaited only until `ceiling` (review). The call itself
/// cannot be cancelled — a real backend may be behind an fsync or a held
/// lock — so past the ceiling the client is told `REQUEST_TIMED_OUT` while
/// the call runs on, and the configured maximum is a bound the response
/// honours rather than a hope.
/// Work the gateway hands to another task — a bridge call on the blocking
/// pool, a store write driven past its request — counted so the drain can
/// wait for it (review): `serve` returning means no such work still holds
/// the bridge or the store, not merely that no session is open. A deadline
/// abandons the WAIT for a call, never the call, which cannot be cancelled.
///
/// The count is kept twice (#751): in total, which the shutdown drain waits
/// on because nothing new can arrive then, and per GENERATION, which a
/// demotion waits on. A node that demotes keeps listening, so clients keep
/// sending requests, and every one of them is a job. A drain of the total
/// could be held open for ever by traffic that never touches the retired
/// bridge; a drain of the generation that was running when the slot was
/// cleared ends when that work does, whatever arrives after.
#[derive(Default)]
struct Jobs {
    active: std::sync::atomic::AtomicUsize,
    idle: tokio::sync::Notify,
    generation: std::sync::Mutex<Arc<Generation>>,
    /// Closed generations that still had jobs when a later rotation looked,
    /// kept so that a quiesce which was cancelled, or which runs beside
    /// another, still waits for work an earlier rotation closed: that work
    /// may hold the retired bridge. Locked only while the `generation` lock
    /// is held, and pruned of generations that have ended on every rotation.
    retired: std::sync::Mutex<Vec<Arc<Generation>>>,
}

/// The jobs started between two rotations.
#[derive(Default)]
struct Generation {
    active: std::sync::atomic::AtomicUsize,
    idle: tokio::sync::Notify,
}

impl Generation {
    fn active(&self) -> usize {
        self.active.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Resolves once every job of this generation has ended. The wakeup is
    /// registered before the count is read, so a job ending in between is not
    /// missed.
    async fn idle(&self) {
        loop {
            let notified = self.idle.notified();
            if self.active() == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Jobs {
    /// Count a job in, in the current generation and in total. Counted
    /// under the generation's lock, so a rotation sees the job either in the
    /// generation it closes or not at all: it joins the next.
    fn enter(self: &Arc<Self>) -> JobDone {
        let generation = {
            let current = self
                .generation
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            current
                .active
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.active
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Arc::clone(&current)
        };
        JobDone {
            jobs: Arc::clone(self),
            generation,
        }
    }

    /// Close the current generation and start the next, returning every
    /// generation closed so far that still has a job running, this one
    /// included: the jobs that were running or queued when this was called,
    /// and any an earlier rotation closed whose quiesce was cancelled or is
    /// still waiting.
    fn rotate(&self) -> Closed {
        let mut current = self
            .generation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let closed = std::mem::take(&mut *current);
        let mut retired = self
            .retired
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        retired.push(closed);
        // A closed generation takes no new job, so a count of zero is final.
        retired.retain(|generation| generation.active() > 0);
        Closed(retired.clone())
    }

    fn blocking<T: Send + 'static>(
        self: &Arc<Self>,
        call: impl FnOnce() -> T + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        let done = self.enter();
        tokio::task::spawn_blocking(move || {
            let _done = done;
            call()
        })
    }

    fn spawn<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl std::future::Future<Output = T> + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        let done = self.enter();
        tokio::spawn(async move {
            let _done = done;
            work.await
        })
    }

    fn active(&self) -> usize {
        self.active.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Resolves once no job is running. The wakeup is registered before the
    /// count is read, so a job ending in between is not missed.
    async fn idle(&self) {
        loop {
            let notified = self.idle.notified();
            if self.active() == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// Say that the session of `peer` ended on a panic, at powers of two of the
/// `failed` ones so far. Nothing the client sent is in the line.
fn session_failed(peer: std::net::SocketAddr, failed: u64) {
    if failed.is_power_of_two() {
        tracing::warn!(
            %peer,
            failed,
            "the kafka session of {peer} ended on a panic. The connection is closed, and the \
             gateway goes on serving every other session. This is a fault of the node, not of the \
             client: report it. vtop_kafka_sessions_failed_total counts them"
        );
    }
}

/// The generations a quiesce waits for.
struct Closed(Vec<Arc<Generation>>);

impl Closed {
    fn active(&self) -> usize {
        self.0.iter().map(|generation| generation.active()).sum()
    }

    async fn idle(&self) {
        for generation in &self.0 {
            generation.idle().await;
        }
    }
}

/// What a quiesce found (#751).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quiesced {
    /// Calls handed to another task and still running when the wait began:
    /// the ones the wait was for.
    pub in_flight: usize,
    /// How long the wait took.
    pub waited: Duration,
    /// Whether the wait passed the ceiling before the last call ended. The
    /// wait does not stop there: a call that has not ended still holds the
    /// bridge, and the directory behind it must have one owner.
    pub passed_ceiling: bool,
}

/// The gateway's in-flight work, for the node that owns the gateway's
/// leadership (#751). `serve` consumes the gateway, so this is how a node
/// that demotes while the gateway keeps listening waits for the bridge calls
/// the gateway handed out.
#[derive(Clone)]
pub struct GatewayHandle {
    jobs: Arc<Jobs>,
    groups: Arc<Coordinator>,
    ceiling: Duration,
}

impl GatewayHandle {
    /// Calls handed to another task that have not ended: a bridge call on
    /// the blocking pool, a store write driven past its request.
    pub fn in_flight(&self) -> usize {
        self.jobs.active()
    }

    /// The longest the gateway's own ceilings let one such call run: the
    /// produce, fetch and offset waits and the drain, the sum `serve` waits
    /// for at shutdown.
    pub fn ceiling(&self) -> Duration {
        self.ceiling
    }

    /// Forget every consumer group this gateway coordinates and release the
    /// joins and syncs parked on them (#751). A node calls this when its
    /// leadership ends, so members stop waiting on a round that cannot finish
    /// here and go to the new coordinator, and again when a new leadership
    /// begins, so no group from an earlier one is judged against. Joins are
    /// admitted afterwards; committed offsets are in the offset store and are
    /// not touched.
    pub fn reset_groups(&self) {
        self.groups.reset();
    }

    /// Wait until every call that was in flight when this was called has
    /// ended.
    ///
    /// The caller empties the [`crate::slot::BridgeSlot`] FIRST: every call
    /// that starts after that is refused without touching a bridge, so a call
    /// that could hold the retired bridge began before it, and is counted in
    /// the generation this closes. Work that arrives while this waits (a
    /// follower still answers Metadata, and every request is a job) joins the
    /// next generation and is never waited for: draining the gateway's total
    /// would let unrelated traffic hold a demotion open for ever. When this
    /// returns no call holds the retired bridge and the caller may drop it.
    ///
    /// This does NOT give up at the ceiling. A call that outlives its ceiling
    /// is a bug the node reports (`on_ceiling` runs once, with the count of
    /// that generation still running, when the wait passes it), and the wait
    /// goes on, because dropping the broker under a running call is the one
    /// outcome this exists to prevent.
    pub async fn quiesce(&self, on_ceiling: impl FnOnce(usize)) -> Quiesced {
        let started = std::time::Instant::now();
        let closed = self.jobs.rotate();
        let in_flight = closed.active();
        let mut passed_ceiling = false;
        if tokio::time::timeout(self.ceiling, closed.idle())
            .await
            .is_err()
        {
            passed_ceiling = true;
            on_ceiling(closed.active());
            closed.idle().await;
        }
        Quiesced {
            in_flight,
            waited: started.elapsed(),
            passed_ceiling,
        }
    }
}

struct JobDone {
    jobs: Arc<Jobs>,
    generation: Arc<Generation>,
}

impl Drop for JobDone {
    fn drop(&mut self) {
        if self
            .generation
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
            == 1
        {
            self.generation.idle.notify_waiters();
        }
        if self
            .jobs
            .active
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
            == 1
        {
            self.jobs.idle.notify_waiters();
        }
    }
}

async fn until<T>(
    ceiling: tokio::time::Instant,
    call: tokio::task::JoinHandle<Result<T, ErrorCode>>,
) -> Result<T, ErrorCode> {
    match tokio::time::timeout_at(ceiling, call).await {
        Ok(Ok(outcome)) => outcome,
        // Panicked, or past the ceiling: the same answer.
        Ok(Err(_)) | Err(_) => Err(ErrorCode::RequestTimedOut),
    }
}

/// The topics a connection has a bridge read running for. A read cannot be
/// cancelled, so a connection has one at a time for a topic. A further request
/// does not start another beside one that hangs. Past the ceiling the read runs
/// on, on a thread of its own, until it has ended. A read that ends in time makes
/// nobody wait: the requests of a connection, and the partitions of a request, are
/// served one after the other anyway.
type Reads = std::sync::Mutex<HashMap<String, Arc<tokio::sync::Semaphore>>>;

/// The turn of `topic` in `reads`: taken for as long as its read runs.
fn turn_of(reads: &Reads, topic: &str) -> Arc<tokio::sync::Semaphore> {
    let mut reads = reads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    reads.retain(|_, turn| turn.available_permits() == 0);
    let turn = reads
        .entry(topic.to_owned())
        .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)));
    Arc::clone(turn)
}

/// What a Fetch answers for a read that gave no verdict about the partition: it
/// was not done in time, or a broker behind the bridge did not answer. Clients
/// repeat `KAFKA_STORAGE_ERROR`; the Java consumer ends on the others.
fn read_again(error: ErrorCode) -> ErrorCode {
    match error {
        ErrorCode::RequestTimedOut
        | ErrorCode::BrokerNotAvailable
        | ErrorCode::LeaderNotAvailable => ErrorCode::KafkaStorageError,
        other => other,
    }
}

/// What an OffsetCommit answers when the bridge or the store gave no verdict about
/// the offset. The Java client repeats the two codes; the others of a partition
/// are "unexpected" in a commit, and `commitSync` throws.
fn commit_again(error: ErrorCode) -> ErrorCode {
    match error {
        ErrorCode::NotLeaderOrFollower => ErrorCode::NotCoordinator,
        ErrorCode::BrokerNotAvailable
        | ErrorCode::LeaderNotAvailable
        | ErrorCode::KafkaStorageError
        | ErrorCode::CorruptMessage => ErrorCode::RequestTimedOut,
        other => other,
    }
}

/// The same for a Produce: the Java producer gives the records of a
/// `BROKER_NOT_AVAILABLE` back to the application as failed, and repeats a
/// timeout.
///
/// The cluster behind the bridge may have written the records when only its answer
/// was lost. The repeat of an idempotent producer goes there with the same producer
/// id and sequence, and is stored once. Without idempotence it can be stored twice,
/// as after a timeout, and as on a Kafka cluster that the producer asks itself.
fn produce_again(error: ErrorCode) -> ErrorCode {
    match error {
        ErrorCode::BrokerNotAvailable => ErrorCode::RequestTimedOut,
        other => other,
    }
}

/// How many poll intervals pass before a read that failed is tried again within
/// one Fetch.
const FAILED_READ_POLLS: u32 = 10;

/// A broker Metadata lists (#751): a member of the cluster a client may be
/// sent to, with the address clients reach it at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaBroker {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

/// A fencing epoch as Kafka carries a leader epoch: an `i32`. An epoch past
/// `i32::MAX` is not one this engine reaches (one per promotion), and is
/// saturated rather than wrapped to a smaller number a client would read as
/// older than the one it holds.
fn leader_epoch(epoch: u64) -> i32 {
    i32::try_from(epoch).unwrap_or(i32::MAX)
}

/// A leader epoch carried by a request for which the node has no answer: the
/// client sent none.
const NO_LEADER_EPOCH: i32 = -1;

/// How long a fetch is held while nobody leads, at most: what clients allow by
/// default (`fetch.max.wait.ms`).
const NO_LEADER_HOLD: Duration = Duration::from_millis(500);

/// A partition of the served topic and the broker that leads it (#457 slice
/// 3): what Metadata tells a client so it sends each partition's traffic to
/// the node holding that range's lease. The group's coordinator is chosen
/// from this same list (#457 slice 4b), so every gateway with the topology
/// names the same broker for a group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionLeader {
    pub index: i32,
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

/// Which partition's leader coordinates `group` (#457 slice 4b).
///
/// Java `String.hashCode` over UTF-16, then Kafka's `Utils.abs` (MIN_VALUE
/// maps to 0), then modulo the partition count. Every gateway given the same
/// topology computes the same answer, so a group does not split across
/// brokers. A single-partition deployment has one slot and every group lands
/// on it, which is today's behaviour.
pub fn coordinator_partition_index(group: &str, partitions: usize) -> usize {
    if partitions == 0 {
        return 0;
    }
    let mut hash: i32 = 0;
    for unit in group.encode_utf16() {
        hash = hash.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    let abs = if hash == i32::MIN {
        0
    } else {
        hash.unsigned_abs() as usize
    };
    abs % partitions
}

/// What a request produced: a framed reply, or a closed connection with the
/// reason on the log — the protocol's own form of a refusal it cannot answer.
enum Answer {
    Reply(Vec<u8>),
    Close(String),
    /// Close without a further log line: the refusal was already logged
    /// and counted where it was decided (#596), under its own rate limit.
    Refused,
}

/// One idempotent producer on one topic, as the gateway orders its sets.
type ProducerKey = (String, i64, i16);

/// Every producer with a set in line: see [`Gateway::producer_order`].
type ProducerOrder = Arc<std::sync::Mutex<HashMap<ProducerKey, Arc<Turnstile>>>>;

/// A producer's turn, from when it is served. Dropping it passes the turn on,
/// and removes the producer's entry if nobody is in line behind it.
struct InLine {
    order: ProducerOrder,
    key: ProducerKey,
    turnstile: Arc<Turnstile>,
    turn: Option<Turn>,
}

impl Drop for InLine {
    fn drop(&mut self) {
        drop(self.turn.take());
        // Under the map lock, so a set arriving now either finds the entry and
        // takes a ticket (and it stays) or finds none. Only the entry this turn
        // was of: the sets that came after may have emptied and removed it
        // already, and the next one made another.
        let mut order = self
            .order
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ours = order
            .get(&self.key)
            .is_some_and(|entry| Arc::ptr_eq(entry, &self.turnstile));
        if ours && self.turnstile.idle() {
            order.remove(&self.key);
        }
    }
}

/// What the partitions of one produce request share.
struct ProduceRun {
    /// ONE deadline for the request (review): the client's `timeout_ms`
    /// under the gateway's cap — the appends run one after another, and N of
    /// them must not take N budgets.
    deadline: tokio::time::Instant,
    /// The topics served: enumerated once for the request, and only if a
    /// redirect is ever considered.
    served: Option<Result<Vec<String>, ErrorCode>>,
    /// ONE decompression budget for the request (#596, review): every
    /// compressed batch of every partition entry draws it down, so a
    /// request may expand to no more than one uncompressed field carries,
    /// however many entries (repeated ones included) it lists.
    budget: usize,
    /// Given by a session that sends on without waiting for the answer.
    pipelined: Option<pipeline::Pipelined>,
}

pub struct Gateway {
    /// Each idempotent producer's place in line (#457, review): the ticket is
    /// taken in the session's request order, BEFORE the append is handed to
    /// the blocking pool — a pool may start two queued tasks in either order,
    /// so a ticket taken inside the task could reverse two sets of one
    /// producer, a reordering the client never made and reads as fatal. The
    /// task then waits its turn on the pool, and a set behind a timed-out one
    /// waits until that append is done, or, in a pipelined session, until it
    /// has its place in the log's order (#596). An entry lives while a ticket
    /// is outstanding.
    producer_order: ProducerOrder,
    /// The consumer groups this gateway coordinates (#457 slice 2).
    groups: Arc<Coordinator>,
    /// Where committed offsets live; `None` refuses commits by name.
    offsets: Option<Arc<dyn OffsetStore>>,
    /// Whether this node still holds the range (review). `None` where nothing
    /// can take the range away — an embedder with no lease at all — and the
    /// gateway speaks for it unconditionally, as it did before this existed.
    lease: Option<Arc<dyn LeaseView>>,
    /// Who holds the range while this node does not (#751). `None` keeps the
    /// answer every gateway gave before: a node that does not hold the range
    /// names no leader. With it, Metadata names the holder, so a client that
    /// asked this node is redirected by the answer itself.
    holders: Option<Arc<dyn HolderView>>,
    /// Each group's commits in turn (review): a commit is judged under its
    /// generation and then written, and a slow write must not let a later
    /// commit — a newer generation's, after the member lapsed — be judged,
    /// written and then overtaken by the older one landing last. One turn
    /// per group, held from the judgment through the store's answer under
    /// the request deadline; an entry lives while a turn is outstanding.
    commit_order: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    /// Every call handed to another task, for the drain (review).
    jobs: Arc<Jobs>,
    /// Every refusal counted by API and reason (#596), exported by the node
    /// as `vtop_kafka_requests_refused_total`. The OffsetCommit warning is
    /// paced on the same total it reports; the unserved-api warning on a
    /// per-key count (below), whose sum is the exported total.
    refusals: Arc<Refusals>,
    /// Requests for an unserved api key, per named key and one slot for any
    /// other (#596): each named key gets its own rate limit, so a client's
    /// CreateTopics retries do not hide its first DescribeConfigs.
    unserved_by_key: [std::sync::atomic::AtomicU64; UNSERVED_API_NAMES.len() + 1],
    /// Commits answered with another code than the one they failed with
    /// ([`commit_again`]), for the pace of the line that names it.
    commits_again: std::sync::atomic::AtomicU64,
    /// Which backend answers each Kafka topic (#458): one bridge for every
    /// name unless a topic map was given.
    topics: TopicMap,
    config: GatewayConfig,
    sessions: Arc<tokio::sync::Semaphore>,
    /// One permit for each set that is in the backend beside another one of
    /// its connection (#596), over all sessions.
    extra_produces: Arc<tokio::sync::Semaphore>,
    refused_sessions: std::sync::atomic::AtomicU64,
    /// Set once `serve` stops accepting (review): a frame completed after
    /// that is dropped, never answered, so nothing starts a bridge call
    /// after the embedder was told the gateway is done.
    closed: std::sync::atomic::AtomicBool,
}

impl Gateway {
    /// The store committed offsets go to. Without one, OffsetCommit is
    /// refused by name and OffsetFetch answers that nothing is committed —
    /// both true — rather than the gateway remembering what it would forget.
    pub fn with_offsets(mut self, store: Arc<dyn OffsetStore>) -> Self {
        self.offsets = Some(store);
        self
    }

    /// The lease behind everything this gateway says about the range
    /// (review): once it is gone, the gateway stops claiming to lead the
    /// partition and to coordinate its groups, so a stock client refreshes
    /// its metadata and finds the node that holds it now. Without this, a
    /// fenced listener that stays reachable would keep answering
    /// FindCoordinator with itself and a consumer would retry there for good.
    pub fn with_lease(mut self, lease: Arc<dyn LeaseView>) -> Self {
        self.lease = Some(lease);
        self
    }

    /// Who holds the range while this node does not (#751). Metadata then
    /// names the holder as the partition's leader, at the epoch it holds the
    /// range at, so a client that asked a candidate that follows is told where
    /// to go instead of being refused with nowhere to go. A holder this node
    /// has no Kafka endpoint for is not named: the client is told the leader
    /// is not available, and asks again.
    pub fn with_holder(mut self, holders: Arc<dyn HolderView>) -> Self {
        self.holders = Some(holders);
        self
    }

    /// A handle that outlives `serve` taking the gateway: what a node uses to
    /// wait for the work still in flight before it hands the range back
    /// (#751).
    pub fn handle(&self) -> GatewayHandle {
        GatewayHandle {
            jobs: Arc::clone(&self.jobs),
            groups: Arc::clone(&self.groups),
            ceiling: self.config.max_produce_wait
                + self.config.max_fetch_wait
                + self.config.max_offset_wait
                + self.config.drain_timeout,
        }
    }

    /// The refusal totals (#596), for the node's metrics collector: shared,
    /// so they stay readable after `serve` takes the gateway.
    pub fn refusals(&self) -> Arc<Refusals> {
        Arc::clone(&self.refusals)
    }

    /// The partitions this gateway advertises: the topology it was given, or
    /// itself as the only partition when it was given none.
    fn partition_map(&self) -> Vec<PartitionLeader> {
        if self.config.partitions.is_empty() {
            return vec![PartitionLeader {
                index: self.config.partition,
                node_id: self.config.node_id,
                host: self.config.advertised_host.clone(),
                port: self.config.advertised_port,
            }];
        }
        self.config.partitions.clone()
    }

    /// `not_ours`, but for a topic that may not exist (review). The
    /// topology describes the partitions of the topics this gateway SERVES,
    /// so a partition index appearing in it says nothing about a name nobody
    /// has: answering `NOT_LEADER_OR_FOLLOWER` there sends the client to
    /// another broker, which has the same topology and makes the same
    /// mistake, and the client loops. The enumeration is fetched at most once
    /// per request and reused. A failed enumeration is not evidence a topic
    /// is absent, so the topology answers then, as it did before.
    async fn not_ours_for(
        &self,
        topic: &str,
        partition: i32,
        served: &mut Option<Result<Vec<String>, ErrorCode>>,
        deadline: tokio::time::Instant,
    ) -> ErrorCode {
        if served.is_none() {
            *served = Some(self.served_topics(deadline).await);
        }
        if matches!(served, Some(Ok(names)) if !names.iter().any(|name| name == topic)) {
            return ErrorCode::UnknownTopicOrPartition;
        }
        self.not_ours(partition)
    }

    /// Whether this gateway leads a partition — the only one it may produce,
    /// fetch or list offsets for. Offset commits for a group it coordinates
    /// are not this question (#457 slice 4b).
    fn leads(&self, partition: i32) -> bool {
        partition == self.config.partition
    }

    /// Whether `partition` is one this topology names — this node's, or
    /// another broker's. A coordinator accepts commits and assignments for
    /// every such partition; one nobody named is not this topic's at all.
    fn known_partition(&self, partition: i32) -> bool {
        if self.config.partitions.is_empty() {
            partition == self.config.partition
        } else {
            self.config
                .partitions
                .iter()
                .any(|peer| peer.index == partition)
        }
    }

    /// The broker that coordinates `group` (#457 slice 4b): the leader of
    /// the partition `coordinator_partition_index` selects, from the same
    /// topology Metadata advertises. Looked up by index, not by cloning the
    /// topology — FindCoordinator and every group request take this path,
    /// and a host string copied for each of them is work nobody asked for.
    fn elected_coordinator(&self, group: &str) -> Option<PartitionLeader> {
        if self.config.partitions.is_empty() {
            return Some(PartitionLeader {
                index: self.config.partition,
                node_id: self.config.node_id,
                host: self.config.advertised_host.clone(),
                port: self.config.advertised_port,
            });
        }
        let slot = coordinator_partition_index(group, self.config.partitions.len()) as i32;
        self.config
            .partitions
            .iter()
            .find(|peer| peer.index == slot)
            .cloned()
    }

    /// The refusal a group-protocol request gets when this gateway is not
    /// that group's coordinator, or is the coordinator but no longer holds
    /// the lease that made it one. `NOT_COORDINATOR` is how a client finds
    /// the right broker; `COORDINATOR_NOT_AVAILABLE` is how it waits out a
    /// handoff of this one.
    fn not_this_groups_coordinator(&self, api: &str, group: &str) -> Option<ErrorCode> {
        let Some(coordinator) = self.elected_coordinator(group) else {
            tracing::warn!(
                api,
                group,
                this = self.config.node_id,
                "kafka {api} refused: the topology does not name the elected partition index; the \
                 client retries"
            );
            return Some(ErrorCode::CoordinatorNotAvailable);
        };
        if coordinator.node_id != self.config.node_id {
            tracing::warn!(
                api,
                group,
                this = self.config.node_id,
                coordinator = coordinator.node_id,
                "kafka {api} refused: this gateway is not the group's coordinator; the client \
                 finds the one the topology elects"
            );
            return Some(ErrorCode::NotCoordinator);
        }
        self.fenced(api)
    }

    /// What to answer for a partition this gateway does not lead: the
    /// topology's own answer. A partition another broker leads is
    /// `NOT_LEADER_OR_FOLLOWER`, which a client answers by refreshing its
    /// metadata and going there; a partition no broker leads is not a
    /// partition of this topic at all.
    fn not_ours(&self, partition: i32) -> ErrorCode {
        // By reference (review): one request may name 4 096 partitions, and
        // cloning the topology — every host string in it — for each of them
        // turns a bounded request into quadratic work.
        if self.known_partition(partition) {
            ErrorCode::NotLeaderOrFollower
        } else {
            ErrorCode::UnknownTopicOrPartition
        }
    }

    /// Whether this gateway still speaks for its range. `Unknown` is not
    /// evidence of a handoff — a busy broker view is not a lost lease — so it
    /// keeps serving and the commit path answers retryably. Neither is
    /// `Paused`: a renewal that is a few seconds late must not end the groups.
    fn speaks_for_the_range(&self) -> bool {
        !matches!(
            self.lease.as_ref().map(|lease| lease.lease()),
            Some(LeaseState::Gone)
        )
    }

    /// Why this node cannot serve its own partition under the leader epoch a
    /// client names (#751), or `None` when it can.
    ///
    /// The lease is read here and not left to the bridge. A node whose lease
    /// is gone is deposed: its bridge may still answer a read, and a read from
    /// a deposed leader can miss records the new leader has acknowledged. So
    /// can one from a leader whose lease was not renewed in time. A client that
    /// names an epoch is held to it as Kafka holds it: older than this node's
    /// is `FENCED_LEADER_EPOCH` (the client is behind a failover),
    /// newer is `UNKNOWN_LEADER_EPOCH` (this node is the one behind). Both are
    /// answered by a metadata refresh, and neither touches the bridge. A busy
    /// view is no evidence of either, and a node with no lease view has no
    /// epoch to hold a client to.
    fn not_serving(&self, requested_epoch: i32) -> Option<ErrorCode> {
        match self.lease.as_ref()?.lease() {
            LeaseState::Gone | LeaseState::Paused(_) => Some(ErrorCode::NotLeaderOrFollower),
            LeaseState::Held(epoch) => {
                let held = leader_epoch(epoch);
                if requested_epoch < 0 || requested_epoch == held {
                    None
                } else if requested_epoch < held {
                    Some(ErrorCode::FencedLeaderEpoch)
                } else {
                    Some(ErrorCode::UnknownLeaderEpoch)
                }
            }
            LeaseState::Unknown => None,
        }
    }

    /// A request for this node's own partition answered
    /// `NOT_LEADER_OR_FOLLOWER`: counted, and said under a rate limit (#751).
    /// A client retries this on its own, so the line is for an operator who
    /// sees it persist: it names the holder this node last read and the one
    /// command that checks the lease.
    fn not_leader(&self, refusal: Refusal, topic: &str) {
        let total = self.refusals.count(refusal);
        if !total.is_power_of_two() {
            return;
        }
        let holder = self
            .holders
            .as_ref()
            .and_then(|holders| holders.holder())
            .map_or_else(
                || "unknown".to_owned(),
                |h| format!("broker {}", h.broker_id),
            );
        let api = refusal.api();
        tracing::warn!(
            api,
            topic,
            refused = total,
            // Between the previous line and this one, `total / 2 - 1` were
            // counted and not said.
            suppressed = (total / 2).saturating_sub(1),
            %holder,
            "kafka {api} refused topic={topic}: this node does not hold the range (lease holder: \
             {holder}). Answered NOT_LEADER_OR_FOLLOWER; the client refreshes metadata and goes to \
             the holder. Nothing is needed unless it persists; if it does, check the lease with \
             `vtopctl meta`."
        );
    }

    /// An OffsetFetch refused because the store could not be read: counted, and
    /// said under a rate limit. A client that waits for its offsets asks again
    /// and again, and shows nothing.
    fn offsets_refused(&self, group: &str, error: ErrorCode) {
        let refusal = Refusal::OffsetFetchNotRead;
        let total = self.refusals.count(refusal);
        if !total.is_power_of_two() {
            return;
        }
        tracing::warn!(
            api = refusal.api(),
            group,
            ?error,
            refused = total,
            suppressed = (total / 2).saturating_sub(1),
            "kafka OffsetFetch refused: the committed offsets cannot be read now, so consumers that \
             joined their group wait and ask again (`group` is this request's). If it persists, \
             look at the metadata nodes."
        );
    }

    /// The code a failed commit is answered with ([`commit_again`]). A client
    /// repeats it and shows a timeout at most, so the code it failed with is said
    /// here, under a rate limit.
    fn commit_refused(&self, group: &str, topic: &str, error: ErrorCode) -> ErrorCode {
        let told = commit_again(error);
        if told != error {
            let total = 1 + self
                .commits_again
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if total.is_power_of_two() {
                tracing::warn!(
                    api = "OffsetCommit",
                    group,
                    topic,
                    ?error,
                    ?told,
                    refused = total,
                    suppressed = (total / 2).saturating_sub(1),
                    "kafka OffsetCommit refused topic={topic}: it failed with `error` and was \
                     not acknowledged. The client was answered `told`, which it repeats. If it \
                     persists, `error` is what to look for."
                );
            }
        }
        told
    }

    /// A Fetch answered `KAFKA_STORAGE_ERROR`: counted, and said under a rate
    /// limit. A client repeats it without a word, so this is where a disk that
    /// does not answer shows.
    fn not_read(&self, topic: &str) {
        let refusal = Refusal::FetchNotRead;
        let total = self.refusals.count(refusal);
        if !total.is_power_of_two() {
            return;
        }
        tracing::warn!(
            api = refusal.api(),
            topic,
            refused = total,
            suppressed = (total / 2).saturating_sub(1),
            "kafka fetch refused topic={topic}: the log could not be read, or the read was not done \
             after {:?}. Answered KAFKA_STORAGE_ERROR; the consumer asks again and skips nothing. \
             If it persists, look at the disk that holds the range.",
            self.config.max_fetch_wait
        );
    }

    /// Say that a produce was refused, once for each request only where that
    /// cannot be one of many.
    fn produce_refused(&self, topic: &str, partition: i32, error: ErrorCode, reason: &str) {
        let paused = matches!(
            self.lease.as_ref().map(|lease| lease.lease()),
            Some(LeaseState::Paused(_))
        );
        if error == ErrorCode::NotLeaderOrFollower && self.leads(partition) {
            // Its own counted, rate-limited line (#751): a client hammering a
            // follower must not write one line per request.
            self.not_leader(Refusal::ProduceNotLeader, topic);
        } else if error == ErrorCode::RequestTimedOut && paused {
            // Behind a set that line was written for: each retry of the client
            // meets it again until the lease is renewed.
            tracing::debug!(topic, partition, reason, "kafka produce told to wait");
        } else {
            tracing::warn!(
                topic,
                partition,
                code = error.as_i16(),
                reason,
                "kafka produce refused"
            );
        }
    }

    /// The refusal a fenced gateway gives the group protocol: retriable, and
    /// the client's next FindCoordinator (here or at another broker) is what
    /// finds the holder.
    fn fenced(&self, api: &str) -> Option<ErrorCode> {
        (!self.speaks_for_the_range()).then(|| {
            tracing::warn!(
                api,
                "kafka {api} refused: this node no longer holds the range's lease, so it does not \
                 coordinate its groups; the client finds the holder"
            );
            ErrorCode::CoordinatorNotAvailable
        })
    }

    pub fn new(bridge: Arc<dyn Bridge>, config: GatewayConfig) -> Self {
        Self::from_topics(TopicMap::single(bridge), config)
    }

    /// Serve the given topic map (#458): Metadata is the catalog, and every
    /// produce, fetch, list-offsets, commit and fetch of offsets is routed
    /// through it.
    pub fn from_topics(topics: TopicMap, config: GatewayConfig) -> Self {
        if config.groups.min_session_timeout <= config.max_fetch_wait.max(config.max_offset_wait) {
            // Said once, at construction (review): a session may be shorter
            // than one long poll or one commit, and a heartbeat queued behind
            // either on the same connection is read after the session it
            // keeps alive has lapsed.
            tracing::warn!(
                min_session_timeout = ?config.groups.min_session_timeout,
                max_fetch_wait = ?config.max_fetch_wait,
                max_offset_wait = ?config.max_offset_wait,
                "kafka gateway: the minimum session timeout does not clear the fetch or offset ceiling; a heartbeat queued behind a long poll or a commit can outlive its session"
            );
        }
        let group_config = config.groups.clone();
        let sessions = Arc::new(tokio::sync::Semaphore::new(config.max_sessions.max(1)));
        Self {
            topics,
            config,
            sessions,
            extra_produces: Arc::new(tokio::sync::Semaphore::new(pipeline::MAX_EXTRA_PRODUCES)),
            refused_sessions: std::sync::atomic::AtomicU64::new(0),
            producer_order: Arc::new(std::sync::Mutex::new(HashMap::new())),
            groups: Arc::new(Coordinator::new(group_config)),
            offsets: None,
            lease: None,
            holders: None,
            commit_order: Arc::new(std::sync::Mutex::new(HashMap::new())),
            jobs: Arc::new(Jobs::default()),
            refusals: Arc::new(Refusals::default()),
            unserved_by_key: Default::default(),
            commits_again: Default::default(),
            closed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The backend that answers `topic`, and the name to use on it.
    fn resolve(&self, topic: &str) -> Result<Resolved, ErrorCode> {
        self.topics
            .resolve(topic)
            .ok_or(ErrorCode::UnknownTopicOrPartition)
    }

    /// Serve until `shutdown` reads `true`. A dropped sender is not a signal
    /// (it would drain a healthy gateway an embedder merely stopped watching);
    /// only a real `true` stops the listener.
    pub async fn serve(
        self,
        listener: TcpListener,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let accept = || async {
            let accepted = listener.accept().await;
            if let Ok((socket, _)) = &accepted {
                crate::no_delay::no_delay("listener", socket.set_nodelay(true));
            }
            accepted
        };
        self.serve_from(accept, shutdown).await
    }

    /// [`Self::serve`], with the connections that `accept` answers.
    async fn serve_from<F, Fut>(
        self,
        mut accept: F,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::io::Result<()>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = std::io::Result<(TcpStream, std::net::SocketAddr)>>,
    {
        let gateway = Arc::new(self);
        // A receiver already reading `true` never changes again (review):
        // judged before the first accept, not after a change that will not
        // come.
        if *shutdown.borrow() {
            return Ok(());
        }
        // The coordinator's clock (#457 slice 2): lapsed sessions, rounds
        // whose window closed, minted ids nobody came back for. Stops with
        // the listener; a dropped shutdown sender is not a signal here either.
        let sweeper = {
            let groups = Arc::clone(&gateway.groups);
            tokio::spawn(sweep_until(shutdown.clone(), move |now| groups.sweep(now)))
        };
        let mut watching = true;
        loop {
            tokio::select! {
                changed = shutdown.changed(), if watching => {
                    match changed {
                        Ok(()) if *shutdown.borrow() => break,
                        Ok(()) => {}
                        Err(_) => watching = false,
                    }
                }
                accepted = crate::accept::accept_retrying(
                    "kafka listener",
                    crate::accept::ACCEPT_RETRY_DELAY,
                    &mut accept,
                ) => {
                    let (socket, peer) = accepted;
                    // One slot per session (review); none free is a closed
                    // socket, at once, and a warning that thins out as the
                    // refusals pile up rather than one line per attempt.
                    let permit = match Arc::clone(&gateway.sessions).try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            let refused = gateway
                                .refused_sessions
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                                + 1;
                            if refused.is_power_of_two() {
                                tracing::warn!(
                                    %peer,
                                    open = gateway.config.max_sessions,
                                    refused,
                                    "kafka session refused: every session slot is open; connection closed"
                                );
                            }
                            drop(socket);
                            continue;
                        }
                    };
                    let gateway = Arc::clone(&gateway);
                    let session_shutdown = shutdown.clone();
                    tokio::spawn(async move {
                        let _slot = permit;
                        let refusals = gateway.refusals();
                        // What a session shares with others has to bear a
                        // panic in any task, as under the runtime's own catch.
                        let session =
                            AssertUnwindSafe(gateway.session(socket, session_shutdown));
                        match session.catch_unwind().await {
                            Ok(Ok(())) => {}
                            Ok(Err(error)) => {
                                tracing::debug!(%peer, %error, "kafka session ended")
                            }
                            Err(_) => session_failed(peer, refusals.session_failed()),
                        }
                    });
                }
            }
        }
        // Closed before the drain (review): a request already read is
        // answered, one still arriving is dropped, and none starts a bridge
        // call after this. The drain then waits for the answers in flight:
        // every session closes between frames and its slot comes back.
        // Holding every slot is holding proof that no request is in flight;
        // past `drain_timeout` the embedder is told, and what is still in a
        // bridge call holds the broker's own lock, which the embedder's
        // final commit takes after it.
        sweeper.abort();
        // Parked joins and syncs are released now (review), so the drain
        // below is bounded by the produce and fetch ceilings, never by a
        // rebalance timeout.
        gateway.groups.shutdown();
        gateway
            .closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Every session ends within the ceilings — `max_produce_wait`,
        // `max_fetch_wait` and `max_offset_wait` bound the calls (review),
        // and shutdown is heard between frames — so waiting for every slot is
        // bounded by config,
        // not by hope (review): `drain_timeout` is where the wait is
        // reported, and the sum of the ceilings past it is where a session
        // still open is a bug, said at error. `serve` returning is the
        // proof the embedder relies on before it hands its range back.
        let slots = u32::try_from(gateway.config.max_sessions.max(1)).unwrap_or(u32::MAX);
        let open = |gateway: &Gateway| {
            slots - u32::try_from(gateway.sessions.available_permits()).unwrap_or(0)
        };
        let drain = gateway.sessions.acquire_many(slots);
        tokio::pin!(drain);
        if tokio::time::timeout(gateway.config.drain_timeout, &mut drain)
            .await
            .is_err()
        {
            tracing::warn!(
                open = open(&gateway),
                "kafka gateway still draining past drain_timeout: a session is inside a bridge \
                 call, which ends at its own ceiling"
            );
            let ceilings = gateway.config.max_produce_wait
                + gateway.config.max_fetch_wait
                + gateway.config.max_offset_wait
                + gateway.config.drain_timeout;
            if tokio::time::timeout(ceilings, &mut drain).await.is_err() {
                tracing::error!(
                    open = open(&gateway),
                    "kafka gateway stopped with sessions still open past every ceiling; a \
                     session that outlives its bridge call's ceiling is a bug"
                );
            }
        }
        // Then the work the sessions handed off (review): a bridge call a
        // deadline abandoned, a store write driven past its request. The
        // drain HOLDS until every one has ended (review): `serve` returning
        // is the embedder's proof that none still holds the bridge or the
        // store, so it is not given early. A call still running past every
        // ceiling is a bug, said at error while the wait goes on; what bounds
        // and reports a call that never ends is the embedder's own budget
        // around `serve`, not this returning without the proof.
        let ceilings = gateway.config.max_produce_wait
            + gateway.config.max_fetch_wait
            + gateway.config.max_offset_wait
            + gateway.config.drain_timeout;
        if tokio::time::timeout(ceilings, gateway.jobs.idle())
            .await
            .is_err()
        {
            tracing::error!(
                jobs = gateway.jobs.active(),
                "kafka gateway waiting on bridge or store calls still running past every \
                 ceiling; a call that outlives its ceiling is a bug — the drain holds until \
                 they end"
            );
            gateway.jobs.idle().await;
        }
        Ok(())
    }

    async fn session(
        self: Arc<Self>,
        mut socket: TcpStream,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        if self.config.max_in_flight_produce > 1 {
            return Box::pin(self.pipelined_session(socket, shutdown)).await;
        }
        let reads = Reads::default();
        loop {
            // Between frames is where shutdown is heard (review): a request
            // already read is answered before the connection closes.
            let read = tokio::select! {
                read = tokio::time::timeout(self.config.idle_timeout, socket.read_i32()) => read,
                _ = shutdown_signalled(&mut shutdown) => {
                    tracing::debug!("kafka session closed on shutdown");
                    return Ok(());
                }
            };
            let len = match read {
                Err(_) => {
                    tracing::debug!("kafka session idle past the limit; connection closed");
                    return Ok(());
                }
                Ok(Ok(len)) => len,
                Ok(Err(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Ok(())
                }
                Ok(Err(error)) => return Err(error),
            };
            let Some(len) = self.frame_length(len) else {
                return Ok(());
            };
            let mut body = Vec::with_capacity(len.min(INITIAL_FRAME_CAPACITY));
            // A frame still arriving when shutdown comes is dropped (review):
            // it was never a request, and waiting for its tail would hold
            // the drain for `frame_read_timeout`.
            let whole = tokio::select! {
                whole = self.read_body(&mut socket, len, &mut body) => whole?,
                _ = shutdown_signalled(&mut shutdown) => {
                    tracing::debug!(len, received = body.len(), "kafka session closed on shutdown mid-frame");
                    return Ok(());
                }
            };
            if !whole {
                return Ok(());
            }
            // Read whole, but after the gateway closed (review): dropped, so
            // no bridge call starts past the point the embedder was told
            // none would.
            if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
                tracing::debug!("kafka request arrived after the gateway closed; dropped");
                return Ok(());
            }
            match self.answer(&body, &reads).await {
                Answer::Reply(bytes) => {
                    // A peer that stops reading holds this session, and a
                    // slot, only for the idle limit: the reads are bounded
                    // by it, so the write is too.
                    if !write_reply(&mut socket, &bytes, self.config.idle_timeout).await? {
                        tracing::warn!(
                            "kafka response not accepted within the idle limit; connection closed"
                        );
                        return Ok(());
                    }
                }
                Answer::Close(reason) => {
                    tracing::warn!(%reason, "kafka request refused; connection closed");
                    return Ok(());
                }
                Answer::Refused => return Ok(()),
            }
        }
    }

    /// The length a frame announced, or `None`, said on the log, for one
    /// outside the bound: the connection is closed.
    fn frame_length(&self, len: i32) -> Option<usize> {
        let within = usize::try_from(len)
            .ok()
            .filter(|len| *len <= self.config.max_frame_bytes);
        if within.is_none() {
            tracing::warn!(
                len,
                max = self.config.max_frame_bytes,
                "kafka request frame refused: length outside the bound; connection closed"
            );
        }
        within
    }

    /// The body of a frame as it arrives (review): the buffer grows with the
    /// bytes received, never with the length announced, and the wait
    /// for the rest of a frame has an end. A peer that announces
    /// 32 MiB and stops holds what it sent, for `frame_read_timeout`.
    ///
    /// `false` when it did not come whole: the connection is over.
    async fn read_body<R>(
        &self,
        socket: &mut R,
        len: usize,
        body: &mut Vec<u8>,
    ) -> std::io::Result<bool>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        let mut rest = socket.take(len as u64);
        let read = rest.read_to_end(body);
        match tokio::time::timeout(self.config.frame_read_timeout, read).await {
            Err(_) => {
                tracing::warn!(
                    len,
                    received = body.len(),
                    "kafka request body not delivered within the frame read timeout; connection closed"
                );
                Ok(false)
            }
            Ok(Err(error)) => Err(error),
            // Short, when the peer went away mid-frame: a session over, not a
            // request.
            Ok(Ok(received)) => Ok(received == len),
        }
    }

    async fn answer(&self, body: &[u8], reads: &Reads) -> Answer {
        let mut d = Decoder::new(body);
        let header = match RequestHeader::decode(&mut d) {
            Ok(HeaderVerdict::Serve(header)) => header,
            Ok(HeaderVerdict::Refuse {
                header,
                code,
                reason,
            }) => {
                // ApiVersions is answered whatever the version, by protocol
                // rule: the v0 response carries the error and the served
                // ranges, so the client can downgrade. Anything else refused
                // at the header has no body this gateway can shape a reply
                // in, and is closed by name.
                if header.api_key == ApiKey::ApiVersions.as_i16() {
                    let mut out = Encoder::new();
                    write_response_header(&mut out, header.correlation_id, false);
                    encode_api_versions(&mut out, 0, code);
                    return Answer::Reply(out.into_vec());
                }
                if ApiKey::from_i16(header.api_key).is_none() {
                    self.unserved_api(header.api_key, header.correlation_id);
                    return Answer::Refused;
                }
                return Answer::Close(format!("{reason} (correlation {})", header.correlation_id));
            }
            Err(error) => return Answer::Close(format!("malformed request header: {error}")),
        };
        let key =
            ApiKey::from_i16(header.api_key).expect("the header gate admits served keys only");
        let version = header.api_version;
        let mut out = Encoder::new();
        // No served version is flexible, so no response header carries
        // tagged fields; the gate above pins that.
        write_response_header(&mut out, header.correlation_id, false);
        let served = match key {
            ApiKey::ApiVersions => {
                encode_api_versions(&mut out, version, ErrorCode::None);
                Ok(None)
            }
            ApiKey::Metadata => match consumed(decode_metadata(&mut d, version), &d, "Metadata") {
                Ok(request) => match self.metadata(request, reads).await {
                    Ok(response) => {
                        encode_metadata(&mut out, version, &response);
                        Ok(None)
                    }
                    Err(close) => Ok(Some(close)),
                },
                Err(error) => Err(error),
            },
            ApiKey::Produce => match consumed(decode_produce(&mut d, version), &d, "Produce") {
                Ok(request) => match self.produce(request, None).await {
                    Ok(topics) => {
                        encode_produce(&mut out, version, &topics);
                        Ok(None)
                    }
                    Err(close) => Ok(Some(close)),
                },
                Err(error) => Err(error),
            },
            ApiKey::Fetch => match consumed(decode_fetch(&mut d, version), &d, "Fetch") {
                Ok(request) => {
                    let topics = self.fetch(request, reads).await;
                    encode_fetch(&mut out, version, &topics);
                    Ok(None)
                }
                Err(error) => Err(error),
            },
            ApiKey::ListOffsets => {
                match consumed(decode_list_offsets(&mut d, version), &d, "ListOffsets") {
                    Ok(request) => {
                        let topics = self.list_offsets(request, version, reads).await;
                        encode_list_offsets(&mut out, version, &topics);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::InitProducerId => {
                match consumed(
                    decode_init_producer_id(&mut d, version),
                    &d,
                    "InitProducerId",
                ) {
                    Ok(request) => {
                        let (error, producer_id, producer_epoch) = self.init_producer_id(request);
                        encode_init_producer_id(
                            &mut out,
                            version,
                            error,
                            producer_id,
                            producer_epoch,
                        );
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::FindCoordinator => {
                match consumed(
                    decode_find_coordinator(&mut d, version),
                    &d,
                    "FindCoordinator",
                ) {
                    Ok(request) => {
                        let response = self.find_coordinator(request);
                        encode_find_coordinator(&mut out, version, &response);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::JoinGroup => {
                match consumed(decode_join_group(&mut d, version), &d, "JoinGroup") {
                    Ok(request) => {
                        let response = self
                            .join_group(request, version, header.client_id.as_deref())
                            .await;
                        encode_join_group(&mut out, version, &response);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::SyncGroup => {
                match consumed(decode_sync_group(&mut d, version), &d, "SyncGroup") {
                    Ok(request) => {
                        let response = self.sync_group(request).await;
                        encode_sync_group(&mut out, version, &response);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::Heartbeat => match consumed(decode_heartbeat(&mut d, version), &d, "Heartbeat")
            {
                Ok(request) => {
                    let error = self
                        .not_this_groups_coordinator("Heartbeat", &request.group_id)
                        .unwrap_or_else(|| {
                            self.groups
                                .heartbeat(
                                    &request.group_id,
                                    request.generation_id,
                                    &request.member_id,
                                )
                                .err()
                                .unwrap_or(ErrorCode::None)
                        });
                    encode_error_only(&mut out, version, error);
                    Ok(None)
                }
                Err(error) => Err(error),
            },
            ApiKey::LeaveGroup => {
                match consumed(decode_leave_group(&mut d, version), &d, "LeaveGroup") {
                    Ok(request) => {
                        let error = self
                            .not_this_groups_coordinator("LeaveGroup", &request.group_id)
                            .unwrap_or_else(|| {
                                self.groups
                                    .leave(&request.group_id, &request.member_id)
                                    .err()
                                    .unwrap_or(ErrorCode::None)
                            });
                        encode_error_only(&mut out, version, error);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::OffsetCommit => {
                match consumed(decode_offset_commit(&mut d, version), &d, "OffsetCommit") {
                    Ok(request) => {
                        let topics = self.offset_commit(request, reads).await;
                        encode_offset_commit(&mut out, version, &topics);
                        Ok(None)
                    }
                    Err(error) => Err(error),
                }
            }
            ApiKey::OffsetFetch => {
                match consumed(decode_offset_fetch(&mut d, version), &d, "OffsetFetch") {
                    Ok(request) => match self.offset_fetch(request, version).await {
                        Ok(response) => {
                            encode_offset_fetch(&mut out, version, &response);
                            Ok(None)
                        }
                        Err(close) => Ok(Some(close)),
                    },
                    Err(error) => Err(error),
                }
            }
        };
        match served {
            Ok(None) => Answer::Reply(out.into_vec()),
            Ok(Some(close)) => Answer::Close(close),
            Err(error) => Answer::Close(format!(
                "malformed {} v{version} body (correlation {}): {error}",
                key.name(),
                header.correlation_id
            )),
        }
    }

    /// Off the runtime's threads (review): a real bridge answers from the
    /// broker, behind the lock an append holds across its fsync, and a
    /// Metadata storm must not park every worker behind it. The caller's
    /// deadline is the ceiling (#457 review): a ListOffsets or Metadata that
    /// already spent time enumerating topics must not start a fresh
    /// `max_fetch_wait` per partition.
    async fn log_start(
        &self,
        name: &str,
        deadline: tokio::time::Instant,
        reads: &Reads,
    ) -> Result<i64, ErrorCode> {
        let resolved = self.resolve(name)?;
        self.read_in_turn(deadline, reads, name, move || {
            resolved.backend.log_start(&resolved.backend_topic)
        })
        .await
    }

    /// The end of `name`'s log, for ListOffsets LATEST. Refused for as long as a
    /// fetch at the mark is (#727): a client that reads up to the end would stop
    /// at the mark, and miss acknowledged records without an error.
    ///
    /// On a v1 range that nobody writes to, this can last until the next record.
    /// The mark is not told after a while instead: it is as wrong then as before.
    /// Nor is the end that waits: another leader may still cut the log below it,
    /// and a client that kept it as its position would skip what is written there.
    async fn latest(
        &self,
        name: &str,
        deadline: tokio::time::Instant,
        reads: &Reads,
    ) -> Result<i64, ErrorCode> {
        let resolved = self.resolve(name)?;
        self.read_in_turn(deadline, reads, name, move || {
            let end = resolved.backend.end(&resolved.backend_topic)?;
            if end.mark_waits {
                return Err(ErrorCode::OffsetNotAvailable);
            }
            Ok(end.high_watermark)
        })
        .await
    }

    /// One bridge read of `topic`, after the one that the connection has running
    /// for it ([`Reads`]). `deadline` bounds both.
    async fn read_in_turn<T: Send + 'static>(
        &self,
        deadline: tokio::time::Instant,
        reads: &Reads,
        topic: &str,
        call: impl FnOnce() -> Result<T, ErrorCode> + Send + 'static,
    ) -> Result<T, ErrorCode> {
        let turn = turn_of(reads, topic).acquire_owned();
        let Ok(Ok(turn)) = tokio::time::timeout_at(deadline, turn).await else {
            return Err(ErrorCode::RequestTimedOut);
        };
        self.read(deadline, turn, call).await
    }

    /// Whether this node serves `name`, for Metadata. The bridge says it from
    /// memory where it can: a node whose disk does not answer still leads the
    /// range. A client told of an error for the topic drops it, and the leader of
    /// a consumer group then starts a round that assigns nothing. Where the bridge
    /// has to ask, an answer that does not come is `LEADER_NOT_AVAILABLE`. The Java
    /// client asks again after that one and the three below it, and after no other
    /// that a bridge gives.
    async fn serves(
        &self,
        name: &str,
        deadline: tokio::time::Instant,
        reads: &Reads,
    ) -> Result<(), ErrorCode> {
        let resolved = self.resolve(name)?;
        if let Some(served) = resolved.backend.serves(&resolved.backend_topic) {
            return served;
        }
        // Not the end of the log: a leader that cannot say it yet does lead.
        match self.log_start(name, deadline, reads).await {
            Ok(_) => Ok(()),
            Err(
                error @ (ErrorCode::UnknownTopicOrPartition
                | ErrorCode::NotLeaderOrFollower
                | ErrorCode::KafkaStorageError),
            ) => Err(error),
            Err(_) => Err(ErrorCode::LeaderNotAvailable),
        }
    }

    /// One bridge read, awaited to `ceiling` at most. It holds its topic's turn
    /// ([`Reads`]) until it has ended.
    async fn read<T: Send + 'static>(
        &self,
        ceiling: tokio::time::Instant,
        turn: tokio::sync::OwnedSemaphorePermit,
        call: impl FnOnce() -> Result<T, ErrorCode> + Send + 'static,
    ) -> Result<T, ErrorCode> {
        let running = self.jobs.blocking(move || {
            let _turn = turn;
            call()
        });
        until(ceiling, running).await
    }

    /// The same for one partition of a Fetch. It does not wait for a read of the
    /// topic that an earlier Fetch gave up: the topics behind it in the request
    /// would get no time, in every request, for as long as that one hangs.
    async fn read_partition(
        &self,
        ceiling: tokio::time::Instant,
        reads: &Reads,
        topic: &str,
        call: impl FnOnce() -> Result<Fetched, ErrorCode> + Send + 'static,
    ) -> Result<Fetched, ErrorCode> {
        let Ok(turn) = turn_of(reads, topic).try_acquire_owned() else {
            return Err(ErrorCode::KafkaStorageError);
        };
        // Started now, it would be late on any disk.
        if tokio::time::Instant::now() >= ceiling {
            return Err(ErrorCode::KafkaStorageError);
        }
        self.read(ceiling, turn, call).await.map_err(read_again)
    }

    /// `Err` closes the connection: a Metadata naming no topics has no slot
    /// for a code when the bridge does not enumerate its topics in time
    /// (audit) — an empty list would read as "no topics", which is not known.
    async fn metadata(
        &self,
        request: MetadataRequest,
        reads: &Reads,
    ) -> Result<MetadataResponse, String> {
        let ceiling = tokio::time::Instant::now() + self.config.max_fetch_wait;
        let names = match request.topics {
            Some(names) => names,
            // Under the same ceiling as the lookups below (review): a
            // Metadata naming no topics waits on the bridge no longer than one
            // naming them all. Not done in time: the connection closes
            // (audit), the protocol's form of a refusal it cannot answer, and
            // the client's next metadata refresh asks again.
            None => match self.served_topics(ceiling).await {
                Ok(names) => names,
                Err(error) => {
                    return Err(format!(
                        "Metadata naming no topics: the bridge did not enumerate its topics \
                         within the ceiling ({error:?})"
                    ))
                }
            },
        };
        // One entry per topic NAMED, however often it is named (review). A
        // client may put the same name in 1 024 times, and each occurrence
        // would materialise the whole topology behind it — 256 brokers is
        // the widest validation accepts — turning one small unauthenticated
        // request into a multi-megabyte answer. Kafka's own broker answers
        // from a map for the same reason. First-occurrence order is kept, so
        // a well-formed request is unchanged.
        let names = {
            let mut seen = std::collections::HashSet::new();
            let deduplicated: Vec<String> = names
                .into_iter()
                .filter(|name| seen.insert(name.clone()))
                .collect();
            deduplicated
        };
        // A fenced gateway leads nothing (review): its own partition is
        // answered `NOT_LEADER_OR_FOLLOWER`. A single-partition topic carries
        // that at the topic, which is the code every stock client answers by
        // refreshing its metadata elsewhere. A multi-partition topology still
        // names the healthy peers, so a client bootstrapped only here can
        // find them.
        // One reading of the lease and of the holder for the whole answer
        // (#751): a Metadata that read them per topic could name this node as
        // the leader of one topic and a peer as the leader of the next.
        let state = self.lease.as_ref().map(|lease| lease.lease());
        let leads = !matches!(state, Some(LeaseState::Gone | LeaseState::Paused(_)));
        let own_epoch = match state {
            Some(LeaseState::Held(epoch)) => leader_epoch(epoch),
            _ => NO_LEADER_EPOCH,
        };
        let brokers = self.listed_brokers();
        let holder = self.reachable_holder(&brokers);
        let mut topics = Vec::with_capacity(names.len());
        for name in names {
            let served = self.serves(&name, ceiling, reads).await;
            // A node that can name the holder answers for a topic it cannot
            // read itself (#751): its bridge is empty, or its lease is gone,
            // and the client is told where the range is rather than that
            // this node is not it. `NOT_LEADER_OR_FOLLOWER` from the bridge is
            // the topic existing and not being led here, which is exactly
            // what this branch is for; any other refusal is the topic's own.
            let held_here = leads && served.is_ok();
            if self.holders.is_some()
                && !held_here
                && matches!(served, Ok(()) | Err(ErrorCode::NotLeaderOrFollower))
            {
                topics.push(self.topic_behind_the_holder(name, state, holder));
                continue;
            }
            topics.push(match served {
                Ok(()) if !leads => {
                    let map = self.partition_map();
                    if map.len() <= 1 {
                        MetadataTopic {
                            error: ErrorCode::NotLeaderOrFollower,
                            name,
                            partitions: Vec::new(),
                        }
                    } else {
                        MetadataTopic {
                            error: ErrorCode::None,
                            name,
                            partitions: map
                                .into_iter()
                                .map(|partition| crate::api::MetadataPartition {
                                    index: partition.index,
                                    leader: if partition.index == self.config.partition {
                                        -1
                                    } else {
                                        partition.node_id
                                    },
                                    leader_epoch: NO_LEADER_EPOCH,
                                    error: if partition.index == self.config.partition {
                                        ErrorCode::NotLeaderOrFollower
                                    } else {
                                        ErrorCode::None
                                    },
                                })
                                .collect(),
                        }
                    }
                }
                Ok(()) => MetadataTopic {
                    error: ErrorCode::None,
                    name,
                    partitions: self
                        .partition_map()
                        .into_iter()
                        .map(|partition| crate::api::MetadataPartition {
                            index: partition.index,
                            leader: partition.node_id,
                            // This node's own partition carries the epoch it
                            // holds the range at; another broker's partition
                            // carries none, because this node cannot know it.
                            leader_epoch: if partition.index == self.config.partition {
                                own_epoch
                            } else {
                                NO_LEADER_EPOCH
                            },
                            error: ErrorCode::None,
                        })
                        .collect(),
                },
                // Never created here, whatever `allow_auto_topic_creation`
                // said: a topic is a range the metadata plane granted, not
                // a name a producer typed.
                Err(ErrorCode::UnknownTopicOrPartition) => MetadataTopic {
                    error: ErrorCode::UnknownTopicOrPartition,
                    name,
                    partitions: Vec::new(),
                },
                // A topic the bridge knows but cannot vouch for right now
                // (review) — fenced, overloaded, storage trouble — keeps its
                // own code and no leader: the client retries its metadata,
                // instead of reading an existing range as absent.
                Err(error) => MetadataTopic {
                    error,
                    name,
                    partitions: Vec::new(),
                },
            });
        }
        Ok(MetadataResponse {
            // Every broker this node lists (#751, #457 slice 3), so a client
            // can reach the partition it wants and the node that holds it
            // after a failover.
            brokers,
            cluster_id: self.config.cluster_id.clone(),
            controller_id: self.config.node_id,
            topics,
        })
    }

    /// Every broker Metadata lists (#751): the members the node configured,
    /// then any broker the topology names that they did not. Deduplicated in
    /// linear time (review): a topology may name 4 096 partitions and this is
    /// an unauthenticated path, so scanning the growing list once per
    /// partition would be eight million comparisons a request. The node
    /// refuses a list that reuses a broker id, so in a validated deployment
    /// nothing is ever dropped here; a library caller that builds its own
    /// config still gets the first entry for an id.
    fn listed_brokers(&self) -> Vec<MetadataBroker> {
        let mut seen = std::collections::HashSet::new();
        self.config
            .brokers
            .iter()
            .map(|broker| (broker.node_id, broker.host.clone(), broker.port))
            .chain(
                self.partition_map()
                    .into_iter()
                    .map(|partition| (partition.node_id, partition.host, partition.port)),
            )
            .filter(|(node_id, _, _)| seen.insert(*node_id))
            .map(|(node_id, host, port)| MetadataBroker {
                node_id,
                host,
                port,
            })
            .collect()
    }

    /// The holder's listed endpoint, when there is one to name (#751).
    fn holder_endpoint(&self) -> Option<MetadataBroker> {
        let brokers = self.listed_brokers();
        let holder = self.reachable_holder(&brokers)?;
        brokers
            .into_iter()
            .find(|broker| broker.node_id == holder.broker_id)
    }

    /// The holder, when naming it would help: another node than this one, and
    /// one a client can be told the address of.
    fn reachable_holder(&self, brokers: &[MetadataBroker]) -> Option<RangeHolder> {
        self.holders
            .as_ref()?
            .holder()
            .filter(|holder| holder.broker_id != self.config.node_id)
            .filter(|holder| brokers.iter().any(|b| b.node_id == holder.broker_id))
    }

    /// A topic this node cannot lead right now, answered from the holder
    /// (#751). Its own partition is led by the holder at the holder's epoch,
    /// or has no leader this node can name (`LEADER_NOT_AVAILABLE`, which a
    /// client answers by asking again). A node that holds the lease while its
    /// bridge is not installed yet (a promotion's last step) names itself to
    /// nobody: the client asks again a moment later and finds it installed. The
    /// same for one whose lease was not renewed in time: there is no leader
    /// until it is, or until another node has the range.
    fn topic_behind_the_holder(
        &self,
        name: String,
        state: Option<LeaseState>,
        holder: Option<RangeHolder>,
    ) -> MetadataTopic {
        let own = self.config.partition;
        let none = crate::api::MetadataPartition {
            index: own,
            leader: -1,
            leader_epoch: NO_LEADER_EPOCH,
            error: ErrorCode::LeaderNotAvailable,
        };
        let own_entry = match (state, holder) {
            (Some(LeaseState::Held(_) | LeaseState::Paused(_)), _) | (_, None) => none,
            (_, Some(holder)) => crate::api::MetadataPartition {
                index: own,
                leader: holder.broker_id,
                leader_epoch: leader_epoch(holder.epoch),
                error: ErrorCode::None,
            },
        };
        let mut partitions: Vec<crate::api::MetadataPartition> = self
            .partition_map()
            .into_iter()
            .filter(|partition| partition.index != own)
            .map(|partition| crate::api::MetadataPartition {
                index: partition.index,
                leader: partition.node_id,
                leader_epoch: NO_LEADER_EPOCH,
                error: ErrorCode::None,
            })
            .collect();
        partitions.push(own_entry);
        partitions.sort_by_key(|partition| partition.index);
        MetadataTopic {
            error: ErrorCode::None,
            name,
            partitions,
        }
    }

    /// `Err` closes the connection: the one produce shape with no answer.
    /// The bridge's topics, off the runtime's threads (review): a backend's
    /// `topics()` may wait on a lock or storage — and no longer than the
    /// caller's deadline (review): an enumeration not done by then is
    /// `REQUEST_TIMED_OUT`, so no request waits on the bridge past its
    /// ceiling, and the drain's budget holds.
    async fn served_topics(
        &self,
        deadline: tokio::time::Instant,
    ) -> Result<Vec<String>, ErrorCode> {
        // Nothing is spawned past the deadline (review): a blocking task
        // cannot be cancelled, and a deadline the turn or the membership
        // check already spent must not leave one behind.
        if tokio::time::Instant::now() >= deadline {
            return Err(ErrorCode::RequestTimedOut);
        }
        let map = self.topics.clone();
        tokio::time::timeout_at(deadline, self.jobs.blocking(move || map.names()))
            .await
            .map(|joined| joined.map_err(|_| ErrorCode::RequestTimedOut))
            .unwrap_or(Err(ErrorCode::RequestTimedOut))
    }

    /// FindCoordinator (#457 slice 4b): the broker the topology elects for
    /// this group, the same answer from every gateway that has the topology.
    /// This gateway names itself only when it is that broker and still holds
    /// the lease; a fenced coordinator does not send clients to a node that
    /// cannot take their commits, and names the lease holder instead when it
    /// knows one (#751). A gateway that is not the group's still
    /// answers with the elected broker — that is how a client finds it. A
    /// transaction key is out of scope, by name; an empty key names no group.
    fn find_coordinator(&self, request: FindCoordinatorRequest) -> FindCoordinatorResponse {
        let refused = |error: ErrorCode, message: &str| FindCoordinatorResponse {
            error,
            error_message: Some(message.to_owned()),
            node_id: -1,
            host: String::new(),
            port: -1,
        };
        if request.key_type != 0 {
            tracing::warn!(
                key = %request.key,
                key_type = request.key_type,
                "kafka FindCoordinator refused: transactions are out of scope (#457 non-goal); \
                 groups (key_type 0) are coordinated here"
            );
            return refused(
                ErrorCode::UnsupportedForMessageFormat,
                "transactions are out of scope; this gateway coordinates groups only",
            );
        }
        if request.key.is_empty() {
            return refused(
                ErrorCode::InvalidGroupId,
                "an empty group id names no group",
            );
        }
        let Some(elected) = self.elected_coordinator(&request.key) else {
            return refused(
                ErrorCode::CoordinatorNotAvailable,
                "the topology does not name the elected partition; retry FindCoordinator",
            );
        };
        if elected.node_id == self.config.node_id {
            // A candidate that does not hold the range names the node that
            // does (#751): its coordinator moved with the lease, and a
            // consumer told "not available" by every member but the holder
            // would find it only by luck of which member it asked.
            if !self.speaks_for_the_range() {
                if let Some(holder) = self.holder_endpoint() {
                    return FindCoordinatorResponse {
                        error: ErrorCode::None,
                        error_message: None,
                        node_id: holder.node_id,
                        host: holder.host,
                        port: holder.port,
                    };
                }
            }
            if let Some(error) = self.fenced("FindCoordinator") {
                return refused(
                    error,
                    "this node no longer holds the range's lease; ask another broker for the coordinator",
                );
            }
        }
        FindCoordinatorResponse {
            error: ErrorCode::None,
            error_message: None,
            node_id: elected.node_id,
            host: elected.host,
            port: elected.port,
        }
    }

    /// JoinGroup: held by the coordinator until the round completes.
    async fn join_group(
        &self,
        request: JoinGroupRequest,
        version: i16,
        client_id: Option<&str>,
    ) -> JoinGroupResponse {
        if let Some(error) = self.not_this_groups_coordinator("JoinGroup", &request.group_id) {
            return JoinGroupResponse {
                error,
                generation_id: -1,
                protocol_name: String::new(),
                leader: String::new(),
                member_id: request.member_id,
                members: Vec::new(),
            };
        }
        let millis = |ms: i32| Duration::from_millis(u64::try_from(ms).unwrap_or(0));
        let member_id_sent = request.member_id.clone();
        let joined = self
            .groups
            .join(JoinRequest {
                group_id: request.group_id,
                member_id: request.member_id,
                client_id: client_id.unwrap_or("client").to_owned(),
                protocol_type: request.protocol_type,
                protocols: request.protocols,
                session_timeout: millis(request.session_timeout_ms),
                rebalance_timeout: millis(request.rebalance_timeout_ms),
                require_member_id: version >= 4,
            })
            .await;
        match joined {
            Ok(Joined::Complete(outcome)) => JoinGroupResponse {
                error: ErrorCode::None,
                generation_id: outcome.generation,
                protocol_name: outcome.protocol_name,
                leader: outcome.leader,
                member_id: outcome.member_id,
                members: outcome.members,
            },
            Ok(Joined::MemberIdRequired(member_id)) => JoinGroupResponse {
                error: ErrorCode::MemberIdRequired,
                generation_id: -1,
                protocol_name: String::new(),
                leader: String::new(),
                member_id,
                members: Vec::new(),
            },
            Err(error) => JoinGroupResponse {
                error,
                generation_id: -1,
                protocol_name: String::new(),
                leader: String::new(),
                member_id: member_id_sent,
                members: Vec::new(),
            },
        }
    }

    /// SyncGroup: the leader's assignments are the client-side assignor's,
    /// run through this gateway's topic map before any member sees them.
    async fn sync_group(&self, request: SyncGroupRequest) -> SyncGroupResponse {
        if let Some(error) = self.not_this_groups_coordinator("SyncGroup", &request.group_id) {
            return SyncGroupResponse {
                error,
                assignment: Vec::new(),
            };
        }
        // Membership, generation, state and leadership first (review): a
        // stale member's retry hears the coordinator's own code, not a
        // verdict on assignments it is not entitled to make. Only the leader
        // of a completing round has its assignments judged, and only a
        // consumer group's are readable; `sync` judges again under its lock
        // when it applies them.
        match self
            .groups
            .check_sync(&request.group_id, request.generation_id, &request.member_id)
        {
            Err(error) => {
                return SyncGroupResponse {
                    error,
                    assignment: Vec::new(),
                }
            }
            Ok(SyncStanding::Leader)
                if self.groups.protocol_type(&request.group_id).as_deref() == Some("consumer") =>
            {
                // The check's bridge call waits on the group protocol's
                // ceiling (review), as a commit's does — and is made once per
                // request (review), not once per assignment.
                let deadline = tokio::time::Instant::now() + self.config.max_offset_wait;
                let members = self.groups.member_ids(&request.group_id);
                if let Err((error, member, reason)) = self
                    .assignments_served(&request.assignments, &members, deadline)
                    .await
                {
                    tracing::warn!(
                        group = %request.group_id,
                        member = %member,
                        ?error,
                        %reason,
                        "kafka SyncGroup refused"
                    );
                    // The round the assignment was for is over (review): the
                    // followers parked on it rejoin now, not at the sync
                    // deadline.
                    self.groups.assignment_refused(
                        &request.group_id,
                        request.generation_id,
                        &request.member_id,
                    );
                    return SyncGroupResponse {
                        error,
                        assignment: Vec::new(),
                    };
                }
            }
            Ok(_) => {}
        }
        match self
            .groups
            .sync(
                &request.group_id,
                request.generation_id,
                &request.member_id,
                request.assignments,
            )
            .await
        {
            Ok(assignment) => SyncGroupResponse {
                error: ErrorCode::None,
                assignment,
            },
            Err(error) => SyncGroupResponse {
                error,
                assignment: Vec::new(),
            },
        }
    }

    /// Every partition a consumer-protocol assignment names must be one this
    /// group's coordinator can place: a partition of the topology, of a topic
    /// behind the bridge (#457 slice 4b) — the assignment covers every
    /// partition of the topic, not only the one this node leads. Every
    /// assignment judged against ONE enumeration of the topics (review), made
    /// only when an assignment names anything, so a SyncGroup of a thousand
    /// assignments is one bridge call, not a thousand. An assignment that
    /// names more is `InconsistentGroupProtocol`, with the member it was for.
    /// A bridge that did not enumerate its topics by the deadline says nothing
    /// about the assignment, so its topics are taken as they are: the Java
    /// client ends on a code such as `RequestTimedOut` here, and every code it
    /// does not end on starts the next round, which would fail the same way. A
    /// topic that is not served is refused when it is fetched. Only assignments
    /// for current `members` are judged (review): one for an id that is not a
    /// member is ignored when applied, as Kafka ignores it, so its bytes carry
    /// no verdict for the group.
    async fn assignments_served(
        &self,
        assignments: &[(String, Vec<u8>)],
        members: &[String],
        deadline: tokio::time::Instant,
    ) -> Result<(), (ErrorCode, String, String)> {
        let mut decoded = Vec::new();
        // One budget for the request (review) — topic entries and partitions —
        // across every assignment: judged as each decodes, so nothing beyond
        // it is built.
        let mut budget = crate::api_groups::AssignmentBudget::default();
        // A member named twice: the last entry wins (review), as `sync`
        // applies them, so only the effective assignment is judged and charged.
        let mut effective: HashMap<&String, &Vec<u8>> = HashMap::new();
        for (member, assignment) in assignments {
            if members.contains(member) {
                effective.insert(member, assignment);
            }
        }
        let mut effective: Vec<(&String, &Vec<u8>)> = effective.into_iter().collect();
        effective.sort_by(|a, b| a.0.cmp(b.0));
        for (member, assignment) in effective {
            if assignment.is_empty() {
                continue;
            }
            let partitions =
                consumer_assignment_partitions(assignment, &mut budget).map_err(|error| {
                    (
                        ErrorCode::InconsistentGroupProtocol,
                        member.clone(),
                        format!("malformed assignment: {error}"),
                    )
                })?;
            decoded.push((member, partitions));
        }
        if decoded.is_empty() {
            return Ok(());
        }
        let served = self.served_topics(deadline).await.ok();
        if served.is_none() {
            tracing::warn!(
                "kafka SyncGroup: the topics could not be listed within {:?}, so the assignment is \
                 taken without a look at its topics; one that is not served is refused when it is \
                 fetched",
                self.config.max_offset_wait
            );
        }
        for (member, topics) in decoded {
            for (topic, partitions) in topics {
                for partition in partitions {
                    let absent = served.as_ref().is_some_and(|names| !names.contains(&topic));
                    if !self.known_partition(partition) || absent {
                        return Err((
                            ErrorCode::InconsistentGroupProtocol,
                            member.clone(),
                            format!(
                                "partition {partition} of {topic:?}: this coordinator places \
                                 partitions of {served:?} named by the topology"
                            ),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// An OffsetCommit this gateway cannot keep (#596): counted, and logged
    /// at each power of two with the running total. INVALID_REQUEST is the
    /// answer because OffsetCommit has no error-message field, so the client
    /// can show only the code's own text, and 42's ends "See the broker logs
    /// for more details", which points here. The code it replaced, 43,
    /// reads as a message-format mismatch and sent an operator looking at
    /// record versions.
    fn no_offset_store(&self, group: &str) {
        let refused = self.refusals.count(Refusal::OffsetCommitWithoutStore);
        if refused.is_power_of_two() {
            tracing::warn!(
                api = "OffsetCommit",
                group,
                refused,
                code = ErrorCode::InvalidRequest.as_i16(),
                "kafka OffsetCommit refused: this node runs without a metadata plane (a static \
                 leader or a standalone node), so there is no durable offset store. Nothing was \
                 stored and the client was answered INVALID_REQUEST; produce and fetch are \
                 unaffected. OffsetCommit requests refused so far, across all groups: {refused} \
                 (`group` is this request's). To keep committed offsets, run the node as a leased \
                 leader on a metadata plane (a `lease:` block, docs/PRODUCTION_HA.md). For a read \
                 that does not need them, set `enable.auto.commit=false` on the consumer."
            );
        }
    }

    /// A request for an api key this gateway does not serve (#596): counted,
    /// logged at each power of two per named key with the running total, and
    /// the connection is closed as before. The key is the client's, so it is
    /// a log field and never a metric label.
    fn unserved_api(&self, api_key: i16, correlation_id: i32) {
        self.refusals.count(Refusal::UnservedApi);
        let slot = UNSERVED_API_NAMES
            .iter()
            .position(|(key, _)| *key == api_key)
            .unwrap_or(UNSERVED_API_NAMES.len());
        let refused =
            self.unserved_by_key[slot].fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        if !refused.is_power_of_two() {
            return;
        }
        match unserved_api_name(api_key) {
            Some(api) => tracing::warn!(
                api,
                api_key,
                correlation_id,
                refused,
                "kafka request refused: {api} (api key {api_key}) is not served by this gateway, \
                 and the connection was closed ({refused} so far). This gateway serves the topics \
                 named in its node config (`kafka.topic` or `kafka.topics`); a VTOP topic is \
                 created on the metadata plane (`vtopctl meta create-topic`), not through the \
                 Kafka API. Create or change topics there and point the client at the existing \
                 topic."
            ),
            None => tracing::warn!(
                api_key,
                correlation_id,
                refused,
                "kafka request refused: api key {api_key} is not served by this gateway, and the \
                 connection was closed ({refused} so far across keys it does not name). It \
                 serves {SERVED_APIS}. Use a client feature that needs only those."
            ),
        }
    }

    /// OffsetCommit: a member's commit under its generation, or a simple
    /// consumer's; every partition judged by name, then the store's. A
    /// group's commits take turns (review): judgment and write are one turn,
    /// held until every write has ENDED — not merely until the request's
    /// deadline (review): a write the deadline abandoned may still land, and
    /// nothing newer is judged or written before it has.
    async fn offset_commit(
        &self,
        request: OffsetCommitRequest,
        reads: &Reads,
    ) -> Vec<OffsetCommitTopicResponse> {
        // One deadline for the whole request (review): the cap bounds the
        // request, not each of up to 4 096 entries in turn — the turn, the
        // topic enumeration, the watermark lookups and the waits on the
        // store's writes all wait on it.
        let deadline = tokio::time::Instant::now() + self.config.max_offset_wait;
        let order = self.commit_turn(&request.group_id);
        let Ok(turn) = tokio::time::timeout_at(deadline, Arc::clone(&order).lock_owned()).await
        else {
            commit_turn_done(&self.commit_order, &request.group_id, order);
            return every_partition(&request, ErrorCode::RequestTimedOut);
        };
        let (topics, outstanding) = self.commit_in_turn(&request, deadline, reads).await;
        if outstanding.is_empty() {
            drop(turn);
            commit_turn_done(&self.commit_order, &request.group_id, order);
        } else {
            // Writes the deadline abandoned: the turn goes with them and is
            // handed back when the last has ended; the drain waits for this.
            let orders = Arc::clone(&self.commit_order);
            let group = request.group_id.clone();
            self.jobs.spawn(async move {
                for write in outstanding {
                    let _ = write.await;
                }
                drop(turn);
                commit_turn_done(&orders, &group, order);
            });
        }
        topics
    }

    /// The group's turn for commits: one per group, made on first use.
    fn commit_turn(&self, group: &str) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(
            self.commit_order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .entry(group.to_owned())
                .or_default(),
        )
    }

    /// The commit itself, under the group's turn: the answers, and the
    /// writes still running when the deadline passed.
    async fn commit_in_turn(
        &self,
        request: &OffsetCommitRequest,
        deadline: tokio::time::Instant,
        reads: &Reads,
    ) -> (
        Vec<OffsetCommitTopicResponse>,
        Vec<tokio::task::JoinHandle<Result<(), ErrorCode>>>,
    ) {
        // The whole validated commit is one job (#751, review): membership is
        // judged against the coordinator of the leadership running now, and
        // the store is resolved later, after awaits that are not jobs of
        // their own. A demotion's quiesce must not end between the two, or
        // a promotion that follows could install the next leadership's store
        // and this commit, judged by a coordinator since forgotten, would be
        // written through it. Counted from before the judgment to the last
        // write it starts, so a demotion waits for it, and a commit that
        // starts after the demotion began is judged by the reset coordinator.
        let _validated = self.jobs.enter();
        let mut outstanding = Vec::new();
        if let Some(error) = self.not_this_groups_coordinator("OffsetCommit", &request.group_id) {
            return (every_partition(request, error), outstanding);
        }
        // Membership first (review): a stale generation or an unknown member
        // is answered as such whatever the bridge does next — a client acts
        // on that code, rejoining or correcting its identity, and a bridge
        // error in its place would read as a transient storage fault.
        if let Err(error) =
            self.groups
                .check_commit(&request.group_id, request.generation_id, &request.member_id)
        {
            return (every_partition(request, error), outstanding);
        }
        // A commit naming a static instance (v7) is an unknown member's
        // (review), judged after the group id and the membership as every
        // group operation judges them: no static member exists on this
        // gateway — the versions that admit one are not served — so the
        // instance it names is not one this coordinator knows.
        if request.group_instance_id.is_some() {
            return (
                every_partition(request, ErrorCode::UnknownMemberId),
                outstanding,
            );
        }
        // No store (review): refused by name before any bridge work — the
        // answer can be nothing else, so a busy bridge must not turn a
        // deterministic refusal into a timeout, nor a client's routine
        // auto-commits into backend work that cannot succeed.
        let Some(store) = self.offsets.as_ref() else {
            self.no_offset_store(&request.group_id);
            return (
                every_partition(request, ErrorCode::InvalidRequest),
                outstanding,
            );
        };
        // Judged by name first (review): what no bridge can change — a
        // partition this gateway never serves, a negative offset, metadata
        // over the cap — is decided before the bridge is asked anything, so a
        // deterministic refusal never turns into a bridge error, and a commit
        // that cannot succeed costs no bridge work.
        let by_name = |p: &crate::api_groups::OffsetCommitPartition| -> Option<ErrorCode> {
            if !self.known_partition(p.partition) {
                Some(ErrorCode::UnknownTopicOrPartition)
            } else if p.offset < 0 {
                // -1 is the wire's "nothing committed"; a position below zero
                // is not one a consumer resumes from (review).
                Some(ErrorCode::OffsetOutOfRange)
            } else if p
                .metadata
                .as_ref()
                .is_some_and(|m| m.len() > MAX_OFFSET_METADATA_BYTES)
            {
                Some(ErrorCode::OffsetMetadataTooLarge)
            } else {
                None
            }
        };
        let mut verdicts: Vec<Vec<Option<ErrorCode>>> = request
            .topics
            .iter()
            .map(|topic| topic.partitions.iter().map(by_name).collect())
            .collect();
        let answered = |verdicts: &[Vec<Option<ErrorCode>>], fill: ErrorCode| {
            request
                .topics
                .iter()
                .zip(verdicts)
                .map(|(topic, decided)| OffsetCommitTopicResponse {
                    name: topic.name.clone(),
                    partitions: topic
                        .partitions
                        .iter()
                        .zip(decided)
                        .map(|(p, verdict)| (p.partition, verdict.unwrap_or(fill)))
                        .collect(),
                })
                .collect::<Vec<_>>()
        };
        // A redirect needs the bridge too (review): `NOT_LEADER_OR_FOLLOWER`
        // no longer applies to OffsetCommit — the coordinator stores every
        // partition of the group — so this flag is kept for a code a name
        // check cannot produce here, and the enumeration still runs whenever
        // something was left undecided.
        let redirected = verdicts.iter().any(|decided| {
            decided
                .iter()
                .any(|verdict| verdict == &Some(ErrorCode::NotLeaderOrFollower))
        });
        let needs_bridge = redirected
            || verdicts
                .iter()
                .any(|decided| decided.iter().any(Option::is_none));
        if !needs_bridge {
            return (answered(&verdicts, ErrorCode::None), outstanding);
        }
        let served = match self.served_topics(deadline).await {
            Ok(served) => served,
            Err(error) => {
                // The bridge's code for what was left to it; what was decided
                // by name keeps its own.
                for decided in verdicts.iter_mut() {
                    for verdict in decided.iter_mut() {
                        verdict.get_or_insert(error);
                    }
                }
                return (answered(&verdicts, error), outstanding);
            }
        };
        // A redirect stands only for a topic that exists (review). The
        // topology names the partitions of the topics this gateway serves,
        // so for a name nobody has it says nothing, and sending the client
        // to another broker would only have it answer the same way.
        for (topic, decided) in request.topics.iter().zip(verdicts.iter_mut()) {
            if served.contains(&topic.name) {
                continue;
            }
            for verdict in decided.iter_mut() {
                if verdict == &Some(ErrorCode::NotLeaderOrFollower) {
                    *verdict = Some(ErrorCode::UnknownTopicOrPartition);
                }
            }
        }
        // The watermark of partitions this gateway LEADS (review, #468): a
        // committed offset is the next one to consume, so it may reach the
        // watermark and no further. The head of a partition another broker
        // leads is not known here — the coordinator's bridge is the wrong
        // log — and the plane's lineage CAS is what bounds that commit
        // (#457 slice 4c). Each lookup waits on the request deadline. A
        // topic decided whole by name, or not served, is not looked up.
        // With each, whether an offset above it is only not proven yet.
        let mut watermarks: HashMap<String, Result<(i64, bool), ErrorCode>> = HashMap::new();
        for (topic, decided) in request.topics.iter().zip(&verdicts) {
            let needs_ours = topic
                .partitions
                .iter()
                .zip(decided.iter())
                .any(|(p, v)| v.is_none() && self.leads(p.partition));
            if !needs_ours || !served.contains(&topic.name) || watermarks.contains_key(&topic.name)
            {
                continue;
            }
            // Nothing is spawned for a topic the deadline has already passed
            // (review): a blocking task cannot be cancelled, so a lookup that
            // ate the deadline must not leave one behind for each of up to
            // 1 024 topics — those are answered as the timed-out one was.
            let watermark = if tokio::time::Instant::now() >= deadline {
                Err(ErrorCode::RequestTimedOut)
            } else {
                match self.resolve(&topic.name) {
                    Err(error) => Err(error),
                    Ok(resolved) => {
                        self.read_in_turn(deadline, reads, &topic.name, move || {
                            let topic = &resolved.backend_topic;
                            match resolved.backend.end(topic) {
                                Ok(end) => Ok((end.high_watermark, end.mark_waits)),
                                // The groups go on while a renewal of the
                                // lease is late (`LeaseState::Paused`). What is
                                // below the mark can be committed. Whether the
                                // log goes on above it, nobody can say now.
                                Err(ErrorCode::NotLeaderOrFollower) => resolved
                                    .backend
                                    .high_watermark(topic)
                                    .map(|mark| (mark, true)),
                                // Another cluster's log whose leader waits, and
                                // does not say where. Stored as it is, like the
                                // offset of a partition of another broker.
                                Err(ErrorCode::OffsetNotAvailable) => Ok((i64::MAX, false)),
                                Err(error) => Err(error),
                            }
                        })
                        .await
                    }
                }
            };
            watermarks.insert(topic.name.clone(), watermark);
        }
        let mut topics = Vec::with_capacity(request.topics.len());
        for (topic, decided) in request.topics.iter().zip(verdicts) {
            let mut partitions = Vec::with_capacity(topic.partitions.len());
            for (p, verdict) in topic.partitions.iter().zip(decided) {
                let watermark = watermarks.get(&topic.name);
                let refused = verdict.or_else(|| {
                    if !served.contains(&topic.name) {
                        Some(ErrorCode::UnknownTopicOrPartition)
                    } else if !self.leads(p.partition) {
                        // Another broker's partition: the coordinator stores
                        // it without a local watermark (#457 slice 4c).
                        None
                    } else if let Some(Err(error)) = watermark {
                        // A watermark the bridge refused, or did not give
                        // before the deadline: its code, not a guess.
                        Some(*error)
                    } else {
                        match watermark {
                            // The consumer may have read this far from the
                            // last leader (#727): it commits again later.
                            Some(Ok((w, true))) if p.offset > *w => {
                                Some(ErrorCode::RequestTimedOut)
                            }
                            // Past the watermark: not a position a consumer
                            // can resume from.
                            Some(Ok((w, false))) if p.offset > *w => {
                                Some(ErrorCode::OffsetOutOfRange)
                            }
                            _ => None,
                        }
                    }
                });
                let error = match refused {
                    Some(error) => error,
                    // Nothing is started past the deadline (review); a write
                    // started is driven to its end in a task of its own, so
                    // the deadline abandons the WAIT, never the write — which
                    // the turn then outlives.
                    None if tokio::time::Instant::now() >= deadline => ErrorCode::RequestTimedOut,
                    None => {
                        let store = Arc::clone(store);
                        let group = request.group_id.clone();
                        let name = topic.name.clone();
                        let partition = p.partition;
                        let committed = Committed {
                            offset: p.offset,
                            metadata: p.metadata.clone(),
                        };
                        let mut write = self.jobs.spawn(async move {
                            store.commit(&group, &name, partition, committed).await
                        });
                        match tokio::time::timeout_at(deadline, &mut write).await {
                            Ok(Ok(Ok(()))) => ErrorCode::None,
                            Ok(Ok(Err(error))) => error,
                            // Panicked: no answer to give but the timeout's.
                            Ok(Err(_)) => ErrorCode::RequestTimedOut,
                            Err(_) => {
                                outstanding.push(write);
                                ErrorCode::RequestTimedOut
                            }
                        }
                    }
                };
                let told = self.commit_refused(&request.group_id, &topic.name, error);
                partitions.push((p.partition, told));
            }
            topics.push(OffsetCommitTopicResponse {
                name: topic.name.clone(),
                partitions,
            });
        }
        (topics, outstanding)
    }

    /// OffsetFetch: what the store holds; without a store, nothing is
    /// committed anywhere, and -1 says so truthfully, so a client falls back
    /// to its reset policy instead of failing.
    ///
    /// A store that does not answer is not "nothing committed", and not an
    /// error of one partition: see [`offsets_not_read`]. `Err` closes the
    /// connection.
    async fn offset_fetch(
        &self,
        request: OffsetFetchRequest,
        version: i16,
    ) -> Result<OffsetFetchResponse, String> {
        let deadline = tokio::time::Instant::now() + self.config.max_offset_wait;
        if request.group_id.is_empty() {
            // Every asked partition says so (review): v1 has no group-level
            // field to carry the code, and an empty answer there would read
            // as success.
            return Ok(OffsetFetchResponse {
                error: ErrorCode::InvalidGroupId,
                topics: every_asked(
                    request.topics.unwrap_or_default(),
                    ErrorCode::InvalidGroupId,
                ),
            });
        }
        if self
            .not_this_groups_coordinator("OffsetFetch", &request.group_id)
            .is_some()
        {
            // Always this code: to `COORDINATOR_NOT_AVAILABLE` on this request
            // the Java client up to 3.7 throws.
            return offsets_not_read(version, ErrorCode::NotCoordinator);
        }
        // Named topics, or — a null list at v2+ — every partition the group
        // has COMMITTED (review): what the store holds for the group, not the
        // topics served; with no store, nothing is committed anywhere.
        let asked: Vec<(String, Vec<i32>)> = match request.topics {
            Some(asked) => asked,
            None => {
                // A null topic list at v2+: every partition the group has
                // COMMITTED, answered from the stored rows themselves
                // (review) — a committed offset for a topic this gateway no
                // longer serves is still what the group committed. With no
                // store, nothing is committed anywhere.
                let Some(store) = &self.offsets else {
                    return Ok(OffsetFetchResponse {
                        error: ErrorCode::None,
                        topics: Vec::new(),
                    });
                };
                // Bounded in what it answers (review): as many partitions as
                // a request may name; a group that has committed more is
                // refused by name — a client names the partitions it wants,
                // as every stock consumer does, and the null form is tooling's.
                let at_most = crate::api::MAX_PARTITIONS_PER_REQUEST;
                // The listing is handed to a task of its own, like a write
                // (audit): the deadline abandons the wait, the listing ends on
                // its own and counts in the drain.
                let listing = {
                    let store = Arc::clone(store);
                    let group = request.group_id.clone();
                    self.jobs
                        .spawn(async move { store.committed(&group, at_most).await })
                };
                return match tokio::time::timeout_at(deadline, listing)
                    .await
                    .map(|joined| joined.unwrap_or(Err(ErrorCode::RequestTimedOut)))
                    .unwrap_or(Err(ErrorCode::RequestTimedOut))
                {
                    Ok(rows) if rows.len() > at_most => {
                        tracing::warn!(
                            group = %request.group_id,
                            at_most,
                            "kafka OffsetFetch naming no topics: the group has committed more \
                             partitions than one answer carries; name the partitions wanted"
                        );
                        Ok(OffsetFetchResponse {
                            error: ErrorCode::InvalidRequest,
                            topics: Vec::new(),
                        })
                    }
                    Ok(rows) => {
                        // Grouped by topic in one pass (review): a map, not
                        // a scan of every topic seen so far for each row.
                        let mut by_topic: std::collections::BTreeMap<
                            String,
                            Vec<OffsetFetchPartitionResponse>,
                        > = std::collections::BTreeMap::new();
                        for (topic, partition, committed) in rows {
                            if !wire_carries_topic(&request.group_id, &topic) {
                                continue;
                            }
                            let metadata = carried_metadata(
                                &request.group_id,
                                &topic,
                                partition,
                                committed.metadata,
                            );
                            by_topic
                                .entry(topic)
                                .or_default()
                                .push(OffsetFetchPartitionResponse {
                                    partition,
                                    offset: committed.offset,
                                    metadata,
                                    error: ErrorCode::None,
                                });
                        }
                        let topics: Vec<OffsetFetchTopicResponse> = by_topic
                            .into_iter()
                            .map(|(name, partitions)| OffsetFetchTopicResponse { name, partitions })
                            .collect();
                        Ok(OffsetFetchResponse {
                            error: ErrorCode::None,
                            topics,
                        })
                    }
                    Err(error) if passes(error) => {
                        self.offsets_refused(&request.group_id, error);
                        offsets_not_read(version, ErrorCode::CoordinatorLoadInProgress)
                    }
                    Err(error) => Ok(OffsetFetchResponse {
                        error,
                        topics: Vec::new(),
                    }),
                };
            }
        };
        // A named partition is the store's answer (review), whatever this
        // gateway serves today: a committed offset for a topic that moved on
        // is still what the group committed, as the null-topic answer above
        // already holds, and a client naming its assignment must be able to
        // resume by it. The bridge is not consulted; nothing here waits on it.
        let mut topics = Vec::with_capacity(asked.len());
        for (name, parts) in asked {
            let mut partitions = Vec::with_capacity(parts.len());
            for partition in parts {
                let none = |error: ErrorCode| OffsetFetchPartitionResponse {
                    partition,
                    offset: -1,
                    metadata: None,
                    error,
                };
                // A read handed to a task of its own, like a write (audit):
                // the deadline abandons the WAIT, the read ends on its own and
                // counts in the drain; nothing is started past the deadline.
                let read = match &self.offsets {
                    None => Ok(None),
                    Some(_) if tokio::time::Instant::now() >= deadline => {
                        Err(ErrorCode::RequestTimedOut)
                    }
                    Some(store) => {
                        let store = Arc::clone(store);
                        let group = request.group_id.clone();
                        let topic = name.clone();
                        let read = self
                            .jobs
                            .spawn(async move { store.fetch(&group, &topic, partition).await });
                        match tokio::time::timeout_at(deadline, read).await {
                            Ok(Ok(read)) => read,
                            Ok(Err(_)) | Err(_) => Err(ErrorCode::RequestTimedOut),
                        }
                    }
                };
                partitions.push(match read {
                    Ok(Some(committed)) => OffsetFetchPartitionResponse {
                        partition,
                        offset: committed.offset,
                        metadata: carried_metadata(
                            &request.group_id,
                            &name,
                            partition,
                            committed.metadata,
                        ),
                        error: ErrorCode::None,
                    },
                    Ok(None) => none(ErrorCode::None),
                    Err(error) if passes(error) => {
                        self.offsets_refused(&request.group_id, error);
                        return offsets_not_read(version, ErrorCode::CoordinatorLoadInProgress);
                    }
                    Err(error) => none(error),
                });
            }
            topics.push(OffsetFetchTopicResponse { name, partitions });
        }
        Ok(OffsetFetchResponse {
            error: ErrorCode::None,
            topics,
        })
    }

    /// An idempotent producer's id and epoch (#457): minted here, unique in
    /// this process and across its restarts on a sane clock, epoch zero. A
    /// transactional id is refused by name — transactions are out of scope —
    /// with the code the produce path gives them, so a client fails at the
    /// first step rather than at its first commit.
    fn init_producer_id(&self, request: InitProducerIdRequest) -> (ErrorCode, i64, i16) {
        if let Some(transactional_id) = request.transactional_id {
            tracing::warn!(
                %transactional_id,
                "kafka InitProducerId refused: transactions are out of scope (#457 non-goal); \
                 idempotence without a transactional id is served"
            );
            return (ErrorCode::UnsupportedForMessageFormat, -1, -1);
        }
        // The node id becomes the low byte of the minted id: an id that does
        // not fit is not truncated into another gateway's byte (review), it
        // is a gateway that cannot mint — refused by name, and the node's
        // config check refuses such an id before a gateway is ever built.
        let Ok(node_id) = u8::try_from(self.config.node_id) else {
            tracing::warn!(
                node_id = self.config.node_id,
                "kafka InitProducerId refused: node_id is outside 0..=255, the byte every minted \
                 producer id carries; this gateway cannot mint idempotent producers apart"
            );
            return (ErrorCode::UnsupportedForMessageFormat, -1, -1);
        };
        let producer_id = mint_producer_id(node_id);
        tracing::debug!(
            producer_id,
            "kafka InitProducerId: minted an idempotent producer id"
        );
        (ErrorCode::None, producer_id, 0)
    }

    async fn produce(
        &self,
        request: ProduceRequest,
        pipelined: Option<pipeline::Pipelined>,
    ) -> Result<Vec<ProduceTopicResponse>, String> {
        if request.acks == 0 {
            // acks=0 has no representation here: the broker acknowledges what
            // it durably appended and nothing else, and a client sending
            // acks=0 does not read the answer that would say so.
            return Err(
                "acks=0 refused by name: this gateway acknowledges what it durably appended, \
                 and acks=0 asks it not to; produce with acks=1 or acks=all (#225)"
                    .to_owned(),
            );
        }
        let refused_whole = request.transactional_id.as_ref().map(|id| {
            format!("transactional produce (transactional_id {id:?}) is out of scope (#225)")
        });
        let timeout = Duration::from_millis(request.timeout_ms.max(1) as u64);
        let mut run = ProduceRun {
            deadline: tokio::time::Instant::now() + timeout.min(self.config.max_produce_wait),
            served: None,
            budget: crate::wire::MAX_FIELD_BYTES,
            pipelined,
        };
        let mut topics = Vec::with_capacity(request.topics.len());
        for topic in request.topics {
            let mut partitions = Vec::with_capacity(topic.partitions.len());
            for partition in topic.partitions {
                let outcome = match &refused_whole {
                    Some(reason) => Err((ErrorCode::UnsupportedForMessageFormat, reason.clone())),
                    None => {
                        self.produce_partition(
                            &topic.name,
                            partition.index,
                            partition.records.as_deref(),
                            &mut run,
                        )
                        .await
                    }
                };
                partitions.push(match outcome {
                    Ok(appended) => ProducePartitionResponse {
                        index: partition.index,
                        error: ErrorCode::None,
                        base_offset: appended.base_offset,
                        log_append_time_ms: appended.log_append_time_ms,
                        log_start_offset: appended.log_start_offset,
                        error_message: None,
                    },
                    Err((error, reason)) => {
                        self.produce_refused(&topic.name, partition.index, error, &reason);
                        ProducePartitionResponse {
                            index: partition.index,
                            error,
                            base_offset: -1,
                            log_append_time_ms: -1,
                            log_start_offset: -1,
                            error_message: Some(reason),
                        }
                    }
                });
            }
            topics.push(ProduceTopicResponse {
                name: topic.name,
                partitions,
            });
        }
        Ok(topics)
    }

    async fn produce_partition(
        &self,
        topic: &str,
        partition: i32,
        records: Option<&[u8]>,
        run: &mut ProduceRun,
    ) -> Result<crate::bridge::Appended, (ErrorCode, String)> {
        let ProduceRun {
            deadline,
            served,
            budget,
            pipelined,
        } = run;
        let deadline = *deadline;
        if !self.leads(partition) {
            return Err((
                self.not_ours_for(topic, partition, served, deadline).await,
                format!(
                    "partition {partition}: this gateway leads partition {}",
                    self.config.partition
                ),
            ));
        }
        // A deposed leader is refused before the bridge is asked (#751): the
        // broker behind it would refuse the append on its own epoch, and this
        // refusal is the same answer without the work. A paused one goes on to
        // the bridge: the broker refuses the append, and the bridge remembers
        // which set of an idempotent producer is missing. Refused here, its
        // next set could arrive after the renewal and be called out of order.
        if !self.speaks_for_the_range() {
            return Err((
                ErrorCode::NotLeaderOrFollower,
                "this node does not hold the range's lease".to_owned(),
            ));
        }
        let Some(records) = records else {
            return Err((
                ErrorCode::InvalidRecord,
                "no records in the produce".to_owned(),
            ));
        };
        // Judged by name before any decoding (#596, review): a topic this
        // gateway does not serve costs no decompression.
        let kafka_topic = topic.to_owned();
        let resolved = self.resolve(topic).map_err(|error| {
            (
                error,
                format!("topic {kafka_topic:?} is not in this gateway's topic map"),
            )
        })?;
        if tokio::time::Instant::now() >= deadline {
            return Err((
                ErrorCode::RequestTimedOut,
                "the request's deadline passed before this partition was reached".to_owned(),
            ));
        }
        // EVERY batch the field carries (review): a RECORDS field may hold
        // several back to back, and the decoder stops at the first one's
        // declared length by design. All are decoded and judged before any
        // is appended, so a refusal appends nothing. A compressed field is
        // decompressed on the blocking pool whatever its size (#596,
        // review): its cost is its output, up to the request's budget, and
        // a small input says nothing about that. Nothing is held across the
        // wait, and the copy is the field's compressed size.
        let (batches, used) = if any_compressed(records) {
            let owned = records.to_vec();
            let left = *budget;
            // Tracked, so the drain waits for it, and bounded by the
            // request's deadline (review): a saturated blocking pool must not
            // hold the request past its timeout. A decode that outlives the
            // deadline runs on, counted by the drain; its result is dropped
            // and nothing is appended.
            let slot = pipelined.as_ref().and_then(|set| set.slot.clone());
            let decode = self.jobs.blocking(move || {
                let _slot = slot;
                split_batches(&owned, left)
            });
            let Ok(joined) = tokio::time::timeout_at(deadline, decode).await else {
                *budget = 0;
                return Err((
                    ErrorCode::RequestTimedOut,
                    "the request's deadline passed while this partition's batches were being \
                     decompressed; nothing was appended"
                        .to_owned(),
                ));
            };
            match joined {
                // A refused compressed field may have decompressed up to
                // what was left before it failed, and how much is not
                // returned. The rest of the request gets no more (review):
                // otherwise each repeated entry of a bad request could cost
                // a full budget again.
                Ok(decoded) => decoded.inspect_err(|_| *budget = 0)?,
                Err(error) if error.is_panic() => {
                    tracing::error!(
                        topic,
                        partition,
                        error = %vtop_surface::task_ended(true, &error),
                        "kafka produce: the batch decoder panicked, which is a gateway fault, not \
                         the client's; nothing was appended and the client was answered \
                         UNKNOWN_SERVER_ERROR. Report it with the producer's library and codec."
                    );
                    return Err((
                        ErrorCode::UnknownServerError,
                        "the gateway failed decoding this partition's batches; nothing was appended"
                            .to_owned(),
                    ));
                }
                Err(_) => {
                    return Err((
                        ErrorCode::RequestTimedOut,
                        "the gateway stopped before this partition's batches were decoded; \
                         nothing was appended"
                            .to_owned(),
                    ))
                }
            }
        } else {
            split_batches(records, *budget)?
        };
        *budget -= used;
        if batches.is_empty() {
            return Err((
                ErrorCode::InvalidRecord,
                "no batches in the produce".to_owned(),
            ));
        }
        for (which, batch) in batches.iter().enumerate() {
            if batch.records.is_empty() {
                // An empty batch has nothing to acknowledge (review): refused,
                // so no backend can answer it with an offset it never took.
                return Err((
                    ErrorCode::InvalidRecord,
                    format!("batch {which} carries no records"),
                ));
            }
            if let Some(index) = batch.records.iter().position(|r| !r.headers.is_empty()) {
                // Refused rather than dropped: a record's headers have
                // nowhere to go in the native log today, and losing them
                // silently is not a translation.
                return Err((
                    ErrorCode::InvalidRecord,
                    format!(
                        "batch {which} record {index} carries {} header(s), and the native log has \
                         nowhere to keep them (#225): headers are refused rather than dropped",
                        batch.records[index].headers.len()
                    ),
                ));
            }
        }
        // An idempotent set's identity, judged whole before the bridge sees
        // it (#457): one producer, contiguous sequences, or a refusal that
        // appends nothing.
        let sequenced = sequenced_identity(&batches)?;
        // The bridge is synchronous and a real one fsyncs: off the runtime's
        // threads, the way the broker's own session loop does it. The SET is
        // one append (review) — whole or not at all — and the wait for it
        // is bounded by the client's `timeout_ms` under the gateway's cap:
        // the append cannot be cancelled, so past the bound the client is
        // told it timed out while the append runs on — and an idempotent
        // producer's retry of it then appends nothing. Judged BEFORE a place
        // in line is taken (review): a ticket taken and never served would
        // hold every later set of the producer forever.
        if tokio::time::Instant::now() >= deadline {
            return Err((
                ErrorCode::RequestTimedOut,
                "the request's deadline passed before this partition was reached".to_owned(),
            ));
        }
        // The place in line, taken now — in this session's request order —
        // and waited for on the pool (review). The ticket is taken INSIDE
        // the map's critical section: between finding the entry and taking
        // a ticket, a finished append could find the entry idle and remove
        // it, and a second entry for the same producer would be a second
        // queue running beside the first.
        let place = sequenced.map(|sequenced| {
            let key: ProducerKey = (
                kafka_topic.clone(),
                sequenced.producer_id,
                sequenced.producer_epoch,
            );
            let mut order = self
                .producer_order
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let entry = Arc::clone(order.entry(key.clone()).or_default());
            let ticket = entry.enter();
            drop(order);
            (key, entry, ticket)
        });
        let order = Arc::clone(&self.producer_order);
        let pipelined = pipelined.take();
        let append = self.jobs.blocking(move || {
            let mut in_line = place.map(|(key, turnstile, ticket)| InLine {
                turn: Some(turnstile.wait_turn(ticket)),
                order,
                key,
                turnstile,
            });
            let (backend, topic) = (resolved.backend, resolved.backend_topic);
            match pipelined {
                // The turn is held until the set is done.
                None => backend.produce(&topic, &batches, sequenced),
                // Here only until the backend says that the next one may come,
                // or is done without having said so.
                Some(pipeline::Pipelined {
                    ordered,
                    slot: _slot,
                }) => {
                    let mut ordered = Some(ordered);
                    backend.produce_ordered(&topic, &batches, sequenced, &mut || {
                        drop(in_line.take());
                        if let Some(ordered) = ordered.take() {
                            // Nobody listens when the session has ended.
                            let _ = ordered.send(());
                        }
                    })
                }
            }
        });
        match tokio::time::timeout_at(deadline, append).await {
            Ok(Ok(Ok(appended))) => Ok(appended),
            Ok(Ok(Err(code))) => Err((
                produce_again(code),
                format!("the bridge refused the append with {code:?}"),
            )),
            Ok(Err(join)) => Err((
                ErrorCode::RequestTimedOut,
                format!(
                    "produce task failed: {}",
                    vtop_surface::task_ended(join.is_panic(), &join)
                ),
            )),
            Err(_) => Err((
                ErrorCode::RequestTimedOut,
                "the append did not finish by the request's deadline; it runs on, and a retry may \
                     duplicate what it appends (#225 single-writer limitation)"
                    .to_owned(),
            )),
        }
    }

    async fn fetch(&self, request: FetchRequest, reads: &Reads) -> Vec<FetchTopicResponse> {
        // Read committed is served as read uncommitted, honestly: with no
        // transactions anywhere the stable offset IS the high watermark, so
        // the two isolation levels see the same records.
        //
        // The wait ends before the ceiling, so that its last read has time: a
        // read that starts at the ceiling is late on any disk.
        let wait = Duration::from_millis(request.max_wait_ms.max(0) as u64)
            .min(self.config.max_fetch_wait * 4 / 5);
        let deadline = tokio::time::Instant::now() + wait;
        // Every bridge call of this request is awaited to the configured
        // maximum at most (review), whatever the client asked: a bridge
        // stuck behind a slow fsync is answered for at the ceiling instead of
        // holding the response open.
        let ceiling = tokio::time::Instant::now() + self.config.max_fetch_wait;
        let min_bytes = usize::try_from(request.min_bytes.max(0)).unwrap_or(usize::MAX);
        // Not longer, whatever the client allows: a node that is cut off from
        // metadata never reads who leads next, and would keep its consumers.
        let hold = deadline.min(tokio::time::Instant::now() + NO_LEADER_HOLD);
        // Enumerated at most once for the whole fetch, long poll included:
        // a redirect decision must not cost a bridge call per turn.
        let mut served = None;
        loop {
            let mut topics = Vec::with_capacity(request.topics.len());
            // ONE budget for the whole response (review), not one per
            // partition: the first partition with data keeps its
            // at-least-one-batch guarantee, and once the budget is spent the
            // rest report their watermarks without asking for records.
            let mut remaining = fetch_response_budget(request.max_bytes);
            let mut total = 0_usize;
            let mut any_error = false;
            // A read that failed, and that can work a moment later.
            let mut failed = false;
            let mut not_read = None;
            let mut no_leader = false;
            // Whether another node can be named, looked up once for each turn.
            let mut named = None;
            for topic in &request.topics {
                let mut partitions = Vec::with_capacity(topic.partitions.len());
                for partition in &topic.partitions {
                    let outcome = if !self.leads(partition.index) {
                        // Another broker's partition, or none of this topic's
                        // (#457 slice 3): the topology answers, not a guess —
                        // and only for a topic that exists.
                        Err(self
                            .not_ours_for(&topic.name, partition.index, &mut served, ceiling)
                            .await)
                    } else if let Some(error) = self.not_serving(partition.current_leader_epoch) {
                        Err(error)
                    } else if remaining == 0 {
                        // No budget left: the watermarks without records —
                        // but an offset outside the log is still refused
                        // (review), not masked as an empty success.
                        match self.resolve(&topic.name) {
                            Err(error) => Err(error),
                            Ok(resolved) => {
                                let offset = partition.fetch_offset;
                                self.read_partition(ceiling, reads, &topic.name, move || {
                                    let LogEnd {
                                        log_start_offset,
                                        high_watermark,
                                        mark_waits,
                                    } = resolved.backend.end(&resolved.backend_topic)?;
                                    if offset >= high_watermark && mark_waits {
                                        // As a fetch with a budget is told
                                        // then (#727), also at the mark: an
                                        // empty answer there says that the
                                        // log ends.
                                        return Err(ErrorCode::OffsetNotAvailable);
                                    }
                                    if offset < log_start_offset || offset > high_watermark {
                                        return Err(ErrorCode::OffsetOutOfRange);
                                    }
                                    Ok(Fetched {
                                        records: Vec::new(),
                                        high_watermark,
                                        log_start_offset,
                                    })
                                })
                                .await
                            }
                        }
                    } else {
                        match self.resolve(&topic.name) {
                            Err(error) => Err(error),
                            Ok(resolved) => {
                                let offset = partition.fetch_offset;
                                let budget = usize::try_from(partition.max_bytes.max(1))
                                    .unwrap_or(usize::MAX)
                                    .min(remaining);
                                self.read_partition(ceiling, reads, &topic.name, move || {
                                    resolved
                                        .backend
                                        .fetch(&resolved.backend_topic, offset, budget)
                                })
                                .await
                            }
                        }
                    };
                    partitions.push(match outcome {
                        Ok(Fetched {
                            records,
                            high_watermark,
                            log_start_offset,
                        }) => {
                            total += records.len();
                            remaining = remaining.saturating_sub(records.len());
                            FetchPartitionResponse {
                                index: partition.index,
                                error: ErrorCode::None,
                                high_watermark,
                                log_start_offset,
                                records,
                            }
                        }
                        Err(error) => {
                            if error == ErrorCode::KafkaStorageError {
                                not_read = Some(&topic.name);
                            }
                            // An error is an answer; do not wait on it, but for
                            // two kinds that a client repeats at once.
                            match error {
                                // They wait for the poll to end, or for the read
                                // to work. The longer pause between two looks is
                                // for all topics of the request.
                                ErrorCode::KafkaStorageError | ErrorCode::OffsetNotAvailable => {
                                    failed = true;
                                }
                                // This node does not lead and knows nobody else
                                // who does, as while its lease was not renewed in
                                // time. The other brokers still name this one
                                // then, so the client would ask it again
                                // at once.
                                ErrorCode::NotLeaderOrFollower
                                    if self.leads(partition.index)
                                        && !*named.get_or_insert_with(|| {
                                            self.reachable_holder(&self.listed_brokers()).is_some()
                                        }) =>
                                {
                                    no_leader = true;
                                }
                                _ => any_error = true,
                            }
                            FetchPartitionResponse {
                                index: partition.index,
                                error,
                                high_watermark: -1,
                                log_start_offset: -1,
                                records: Vec::new(),
                            }
                        }
                    });
                }
                topics.push(FetchTopicResponse {
                    name: topic.name.clone(),
                    partitions,
                });
            }
            // The long poll, emulated (#225 surface map): the broker answers
            // "nothing yet" at once, so waiting for `max_wait_ms` happens
            // here, by asking again until `min_bytes` is met (review) — zero
            // returns at once — or the wait is up, when whatever is there is
            // the answer.
            let now = tokio::time::Instant::now();
            let enough = total >= min_bytes && (total > 0 || !(failed || no_leader));
            let answer_by = if no_leader { hold } else { deadline };
            if any_error || enough || now >= answer_by {
                if let Some(topic) = not_read {
                    self.not_read(topic);
                }
                for topic in &topics {
                    for partition in &topic.partitions {
                        if partition.error == ErrorCode::NotLeaderOrFollower
                            && self.leads(partition.index)
                        {
                            self.not_leader(Refusal::FetchNotLeader, &topic.name);
                        }
                    }
                }
                return topics;
            }
            let pause = if failed {
                self.config.fetch_poll_interval * FAILED_READ_POLLS
            } else {
                self.config.fetch_poll_interval
            };
            tokio::time::sleep(pause.min(answer_by - now)).await;
        }
    }

    async fn list_offsets(
        &self,
        request: ListOffsetsRequest,
        version: i16,
        reads: &Reads,
    ) -> Vec<ListOffsetsTopicResponse> {
        // One ceiling for the request, and one topic enumeration under it,
        // fetched only if a redirect is ever considered.
        let ceiling = tokio::time::Instant::now() + self.config.max_fetch_wait;
        let mut served = None;
        let mut topics = Vec::with_capacity(request.topics.len());
        for topic in request.topics {
            let mut partitions = Vec::with_capacity(topic.partitions.len());
            for partition in topic.partitions {
                let (error, offset) = if !self.leads(partition.index) {
                    (
                        self.not_ours_for(&topic.name, partition.index, &mut served, ceiling)
                            .await,
                        -1,
                    )
                } else if let Some(error) = self.not_serving(partition.current_leader_epoch) {
                    (error, -1)
                } else if partition.timestamp == TIMESTAMP_LATEST {
                    match self.latest(&topic.name, ceiling, reads).await {
                        Ok(high_watermark) => (ErrorCode::None, high_watermark),
                        Err(error) => (error, -1),
                    }
                } else if partition.timestamp == TIMESTAMP_EARLIEST {
                    // The retained floor, `-o beginning` on a stock client. It
                    // is right also while the mark waits.
                    match self.log_start(&topic.name, ceiling, reads).await {
                        Ok(log_start) => (ErrorCode::None, log_start),
                        Err(error) => (error, -1),
                    }
                } else {
                    // By-timestamp has no index behind it: refused by name,
                    // not answered with a scan.
                    tracing::warn!(
                        topic = %topic.name,
                        timestamp = partition.timestamp,
                        "kafka ListOffsets refused: only LATEST (-1) and EARLIEST (-2) are served in phase 1 (#225)"
                    );
                    (ErrorCode::UnsupportedVersion, -1)
                };
                // Version 5 brought `OFFSET_NOT_AVAILABLE`. A Kafka broker sends an
                // older client this in its place.
                let error = match error {
                    ErrorCode::OffsetNotAvailable if version < 5 => ErrorCode::LeaderNotAvailable,
                    error => error,
                };
                if error == ErrorCode::NotLeaderOrFollower && self.leads(partition.index) {
                    self.not_leader(Refusal::ListOffsetsNotLeader, &topic.name);
                }
                partitions.push(ListOffsetsPartitionResponse {
                    index: partition.index,
                    error,
                    // A boundary lookup has no timestamp of its own (review):
                    // Kafka answers -1, unknown, never the request's sentinel.
                    timestamp: if error == ErrorCode::None {
                        TIMESTAMP_UNKNOWN
                    } else {
                        partition.timestamp
                    },
                    offset,
                });
            }
            topics.push(ListOffsetsTopicResponse {
                name: topic.name,
                partitions,
            });
        }
        topics
    }
}

/// A decoded body must be the WHOLE body (review): trailing bytes are a
/// schema this gateway does not know — an extension, or a misframed request
/// — and accepting them silently would serve a request it did not read.
fn consumed<T>(
    decoded: Result<T, crate::wire::WireError>,
    d: &Decoder<'_>,
    api: &'static str,
) -> Result<T, crate::wire::WireError> {
    let request = decoded?;
    d.expect_consumed(api)?;
    Ok(request)
}

/// Every batch in a RECORDS field, each decoded and judged, in order.
/// A produce set's producer identity (#457): `None` when no batch names a
/// producer (the shared, non-idempotent path), the shared id, epoch and
/// first sequence when every batch names the same producer and their
/// sequences run contiguously across the set. Anything between is refused
/// with the code a client acts on: a set is idempotent whole or not at all.
fn sequenced_identity(batches: &[RecordBatch]) -> Result<Option<Sequenced>, (ErrorCode, String)> {
    let first = &batches[0];
    if first.producer_id < 0 {
        if first.producer_id != -1 {
            return Err((
                ErrorCode::InvalidRecord,
                format!(
                    "batch 0 names producer id {}, which is neither -1 (no producer) nor an id \
                     InitProducerId minted",
                    first.producer_id
                ),
            ));
        }
        if let Some(which) = batches.iter().position(|batch| batch.producer_id != -1) {
            return Err((
                ErrorCode::InvalidRecord,
                format!(
                    "batch {which} names producer {} while batch 0 names none: a set is idempotent \
                     whole or not at all",
                    batches[which].producer_id
                ),
            ));
        }
        return Ok(None);
    }
    if first.producer_epoch < 0 {
        return Err((
            ErrorCode::InvalidProducerEpoch,
            format!(
                "batch 0 names producer {} with epoch {}: an idempotent batch's epoch is 0 or more",
                first.producer_id, first.producer_epoch
            ),
        ));
    }
    if first.base_sequence < 0 {
        return Err((
            ErrorCode::OutOfOrderSequenceNumber,
            format!(
                "batch 0 names producer {} with base sequence {}: sequences start at 0",
                first.producer_id, first.base_sequence
            ),
        ));
    }
    let mut expected = i64::from(first.base_sequence);
    for (which, batch) in batches.iter().enumerate() {
        if (batch.producer_id, batch.producer_epoch) != (first.producer_id, first.producer_epoch) {
            return Err((
                ErrorCode::InvalidRecord,
                format!(
                    "batch {which} names producer {}/{} while batch 0 names {}/{}: one set, one \
                     producer",
                    batch.producer_id,
                    batch.producer_epoch,
                    first.producer_id,
                    first.producer_epoch
                ),
            ));
        }
        if i64::from(batch.base_sequence) != expected {
            return Err((
                ErrorCode::OutOfOrderSequenceNumber,
                format!(
                    "batch {which} starts at sequence {} where {expected} was expected: sequences \
                     run contiguously across a set",
                    batch.base_sequence
                ),
            ));
        }
        expected += batch.records.len() as i64;
    }
    if expected > i64::from(i32::MAX) {
        // Kafka's sequences wrap at i32::MAX; the native log's do not. A
        // producer that far into one session is refused rather than
        // wrapped into a sequence the log would read as a gap.
        return Err((
            ErrorCode::InvalidRecord,
            format!(
                "the set's sequences would pass {}: this gateway does not wrap a producer's \
                 sequences (#457)",
                i32::MAX
            ),
        ));
    }
    Ok(Some(Sequenced {
        producer_id: first.producer_id,
        producer_epoch: first.producer_epoch,
        first_sequence: first.base_sequence,
    }))
}

/// An idempotent producer id (#457): microseconds since the epoch, bumped
/// past the previous mint when two are minted in one instant — unique in
/// this process, and across its restarts on any sane clock — with this
/// gateway's node id in the low byte (review), so the leaders a range has
/// over its life mint apart even in the same microsecond: the identity a
/// batch carries lives in the range's replicated log, which every one of
/// them appends to in turn. The id is a byte by type, never by truncation.
fn mint_producer_id(node_id: u8) -> i64 {
    static LAST_MICROS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX >> 9))
        .unwrap_or(1);
    let mut previous = LAST_MICROS.load(std::sync::atomic::Ordering::SeqCst);
    loop {
        let candidate = now.max(previous.saturating_add(1));
        match LAST_MICROS.compare_exchange(
            previous,
            candidate,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        ) {
            Ok(_) => return (candidate << 8) | i64::from(node_id),
            Err(seen) => previous = seen,
        }
    }
}

/// Whether any batch in a records field declares a codec, read from the
/// headers alone. Framing is not judged here: `split_batches` does that.
fn any_compressed(mut bytes: &[u8]) -> bool {
    while bytes.len() >= 23 {
        if crate::records::declared_codec(bytes) != 0 {
            return true;
        }
        let declared = i32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
        match usize::try_from(declared)
            .ok()
            .and_then(|n| n.checked_add(12))
            .filter(|n| *n <= bytes.len())
        {
            Some(len) => bytes = &bytes[len..],
            None => return false,
        }
    }
    false
}

/// Every batch a records field carries, decoded and judged.
///
/// The compressed batches draw on `budget` (#596), the request's: together
/// they may expand to what is left of it, and the bytes used are returned
/// beside the batches. A per-batch cap alone would let many small batches,
/// each just under it, expand one request without bound.
fn split_batches(
    mut bytes: &[u8],
    mut budget: usize,
) -> Result<(Vec<RecordBatch>, usize), (ErrorCode, String)> {
    let mut batches = Vec::new();
    let start = budget;
    while !bytes.is_empty() {
        if bytes.len() < 12 {
            return Err((
                ErrorCode::InvalidRecord,
                format!("{} trailing byte(s) after the last batch", bytes.len()),
            ));
        }
        let declared = i32::from_be_bytes(bytes[8..12].try_into().expect("four bytes"));
        let len = usize::try_from(declared)
            .ok()
            .and_then(|n| n.checked_add(12))
            .filter(|n| *n <= bytes.len())
            .ok_or_else(|| {
                (
                    ErrorCode::InvalidRecord,
                    format!(
                        "batch {} declares {declared} byte(s) but {} remain",
                        batches.len(),
                        bytes.len() - 12
                    ),
                )
            })?;
        let which = batches.len();
        let (batch, expanded) =
            RecordBatch::decode_within(&bytes[..len], budget).map_err(|error| {
                let code = match &error {
                    BatchError::CodecNotServed { .. } | BatchError::UnknownCodec { .. } => {
                        ErrorCode::UnsupportedCompressionType
                    }
                    BatchError::CorruptCompressed { .. } => ErrorCode::CorruptMessage,
                    BatchError::DecompressedTooLarge { .. } => ErrorCode::MessageTooLarge,
                    BatchError::Transactional | BatchError::Control => {
                        ErrorCode::UnsupportedForMessageFormat
                    }
                    BatchError::CrcMismatch { .. } => ErrorCode::CorruptMessage,
                    BatchError::UnsupportedMagic { .. } => ErrorCode::UnsupportedForMessageFormat,
                    _ => ErrorCode::InvalidRecord,
                };
                (code, refusal_reason(which, &error))
            })?;
        budget -= expanded;
        batches.push(batch);
        bytes = &bytes[len..];
    }
    Ok((batches, start - budget))
}

/// What a refused batch is reported as, to the client (Produce v8 carries it)
/// and in the gateway's WARN. A compression refusal says what happened, what
/// the gateway did and what to do (#596); every other refusal names the
/// batch and the decoder's reason, as before.
fn refusal_reason(which: usize, error: &BatchError) -> String {
    let name = |codec: &i16| crate::codec::name(*codec);
    match error {
        BatchError::CodecNotServed { codec } => format!(
            "batch {which} uses compression codec {codec} ({}), which this gateway does not \
             serve. Nothing from this partition's records was appended; the client was answered \
             UNSUPPORTED_COMPRESSION_TYPE. Set the producer's compression.type to one of {}, or \
             upgrade the gateway",
            name(codec),
            crate::codec::served_list()
        ),
        BatchError::UnknownCodec { codec } => format!(
            "batch {which} declares compression codec {codec}, which Kafka does not define. \
             Nothing from this partition's records was appended; the client was answered \
             UNSUPPORTED_COMPRESSION_TYPE. Set the producer's compression.type to one of {}",
            crate::codec::served_list()
        ),
        BatchError::DecompressedTooLarge { codec, .. } => format!(
            "batch {which} expands past what is left of the {} bytes one produce request may \
             decompress to, across all its partitions and batches, after {} decompression. This \
             partition's records were refused whole and nothing from them was appended \
             (MESSAGE_TOO_LARGE). Send smaller batches: lower the producer's batch.size or \
             linger.ms",
            crate::wire::MAX_FIELD_BYTES,
            name(codec)
        ),
        BatchError::CorruptCompressed { codec, reason } => format!(
            "batch {which}'s {} stream does not decompress ({reason}) although its CRC \
             matched, so the client compressed it badly. Nothing was appended; the client was \
             answered CORRUPT_MESSAGE. Check the producer library and its compression settings",
            name(codec)
        ),
        other => format!("batch {which}: {other}"),
    }
}

/// The turn is over; an entry nobody else holds is dropped, so the map
/// names the groups committing now, not every group ever named.
fn commit_turn_done(
    orders: &std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    group: &str,
    order: Arc<tokio::sync::Mutex<()>>,
) {
    let mut orders = orders
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Ours and the map's: nobody else is waiting or holding.
    if Arc::strong_count(&order) == 2 {
        orders.remove(group);
    }
}

/// Whether a topic name a store returned can go on the wire at all (review):
/// a name over the STRING bound names nothing a client could ask for, so the
/// row is a store fault — skipped, and said at error — rather than the
/// encoder's bound ending the session.
fn wire_carries_topic(group: &str, topic: &str) -> bool {
    if topic.len() > crate::wire::MAX_STRING_BYTES {
        tracing::error!(
            group,
            bytes = topic.len(),
            cap = crate::wire::MAX_STRING_BYTES,
            "kafka OffsetFetch: the store returned a topic name the wire cannot carry; the row \
             is not answered — a store must hold the commit path's line"
        );
        return false;
    }
    true
}

/// Metadata a store returned, as the wire can carry it (review): the
/// gateway's own commits never store more than `MAX_OFFSET_METADATA_BYTES`,
/// and a store holds the same line — so metadata over it is a store fault,
/// not a position to hide. The offset is kept, the metadata is dropped and
/// the fault is said, rather than the encoder's string bound ending the
/// session.
fn carried_metadata(
    group: &str,
    topic: &str,
    partition: i32,
    metadata: Option<String>,
) -> Option<String> {
    match metadata {
        Some(m) if m.len() > MAX_OFFSET_METADATA_BYTES => {
            tracing::error!(
                group,
                topic,
                partition,
                bytes = m.len(),
                cap = MAX_OFFSET_METADATA_BYTES,
                "kafka OffsetFetch: the store returned metadata over the cap; the offset is \
                 answered without it — a store must hold the commit path's line"
            );
            None
        }
        other => other,
    }
}

/// The answer to an OffsetFetch that cannot be served now: the store did not
/// answer (`COORDINATOR_LOAD_IN_PROGRESS`, which Kafka gives while a coordinator
/// loads its offsets), or this node does not coordinate the group
/// (`NOT_COORDINATOR`). The whole request is refused. What the clients make of
/// the other ways, from their sources:
///
/// - An error on a partition is final. librdkafka reports it and does not read
///   the partition until it is assigned again: the consumer stays a member of
///   its group and is silent. The Java client throws out of `poll`.
/// - The first code is the only one for a failed read that the Java client
///   retries in all versions and librdkafka from 2.0 on; 1.6 to 1.9 take it as
///   final. With
///   `COORDINATOR_NOT_AVAILABLE` the Java client throws up to 3.7, and
///   librdkafka looks for the coordinator and drops the read.
/// - v1 has no field for the group. librdkafka up to 1.5 asks with v1 and does
///   not look at the error of a partition: it takes the offset -1 beside it for
///   "nothing committed" and forgets where the group was. So the connection is
///   closed. The client connects anew and asks again, twice, and then reports an
///   error and reads nothing until it is restarted. It sets the pace
///   (`reconnect.backoff.ms`, 100 ms and doubled up to 10 s in librdkafka 1.0 to
///   1.5). No other call of this connection is running then: its requests are
///   served one after the other.
fn offsets_not_read(version: i16, error: ErrorCode) -> Result<OffsetFetchResponse, String> {
    if version < 2 {
        return Err(format!(
            "OffsetFetch v{version} has no way to say that the offsets cannot be read now \
             ({error:?}); the client connects anew and asks again"
        ));
    }
    Ok(OffsetFetchResponse {
        error,
        topics: Vec::new(),
    })
}

/// Whether a failure of the offset store can be over a moment later: it did not
/// answer, this node's place for a store is empty while its leadership begins or
/// ends, or a cutover could not write its journal. The rest says something about
/// the one partition.
fn passes(error: ErrorCode) -> bool {
    matches!(
        error,
        ErrorCode::CoordinatorNotAvailable
            | ErrorCode::NotCoordinator
            | ErrorCode::RequestTimedOut
            | ErrorCode::KafkaStorageError
    )
}

/// Every partition an OffsetFetch asked for, answered with one code and no
/// offset.
fn every_asked(asked: Vec<(String, Vec<i32>)>, error: ErrorCode) -> Vec<OffsetFetchTopicResponse> {
    asked
        .into_iter()
        .map(|(name, parts)| OffsetFetchTopicResponse {
            name,
            partitions: parts
                .into_iter()
                .map(|partition| OffsetFetchPartitionResponse {
                    partition,
                    offset: -1,
                    metadata: None,
                    error,
                })
                .collect(),
        })
        .collect()
}

/// Every partition of an OffsetCommit answered with one code.
fn every_partition(
    request: &OffsetCommitRequest,
    error: ErrorCode,
) -> Vec<OffsetCommitTopicResponse> {
    request
        .topics
        .iter()
        .map(|topic| OffsetCommitTopicResponse {
            name: topic.name.clone(),
            partitions: topic
                .partitions
                .iter()
                .map(|p| (p.partition, error))
                .collect(),
        })
        .collect()
}

/// Call `sweep` four times a second until `shutdown` reads `true`.
///
/// One that panics ends only itself: without the next ones no lapsed member
/// would leave its group, and no round would complete, until a restart.
async fn sweep_until(
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    sweep: impl Fn(std::time::Instant),
) {
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let mut watching = true;
    let mut failed: u64 = 0;
    loop {
        tokio::select! {
            _ = tick.tick() => {
                let sweep = std::panic::AssertUnwindSafe(|| sweep(std::time::Instant::now()));
                if std::panic::catch_unwind(sweep).is_err() {
                    failed += 1;
                    if failed.is_power_of_two() {
                        tracing::error!(
                            failed,
                            "a sweep of the kafka consumer groups stopped unexpectedly, and the \
                             next one runs as usual. If this repeats, members that are gone may \
                             stay in their groups; restart the node"
                        );
                    }
                }
            }
            changed = shutdown.changed(), if watching => match changed {
                Ok(()) if *shutdown.borrow() => break,
                Ok(()) => {}
                Err(_) => watching = false,
            },
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::bridge::MemoryBridge;
    use crate::records::{crc32c, Record};
    use std::net::SocketAddr;

    async fn start(bridge: Arc<dyn Bridge>) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
        start_with(bridge, |_| {}).await
    }

    async fn start_with(
        bridge: Arc<dyn Bridge>,
        tune: impl FnOnce(&mut GatewayConfig),
    ) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let mut config = GatewayConfig {
            advertised_port: addr.port() as i32,
            max_fetch_wait: Duration::from_millis(500),
            fetch_poll_interval: Duration::from_millis(10),
            ..GatewayConfig::default()
        };
        tune(&mut config);
        let gateway = Gateway::new(bridge, config);
        tokio::spawn(gateway.serve(listener, rx));
        (addr, tx)
    }

    /// After a failed accept the listener accepts and serves the next
    /// connection.
    #[tokio::test]
    async fn the_listener_retries_a_failed_accept() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: i32::from(addr.port()),
                ..GatewayConfig::default()
            },
        );
        let serving = tokio::spawn(async move {
            let mut fails = true;
            let accept = || {
                let fails = std::mem::take(&mut fails);
                let listener = &listener;
                async move {
                    if fails {
                        return Err(std::io::Error::from_raw_os_error(24)); // EMFILE
                    }
                    listener.accept().await
                }
            };
            gateway.serve_from(accept, stopped).await
        });
        let reply = tokio::time::timeout(
            Duration::from_secs(10),
            call(
                addr,
                0,
                3,
                1,
                &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
            ),
        )
        .await
        .expect("the next connection is served")
        .unwrap();
        assert_eq!(read_produce(&reply, 3).0, 0);
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(10), serving)
            .await
            .expect("it still stops when it is told to")
            .unwrap()
            .unwrap();
    }

    /// A session that panics ends alone: it is counted, and the next one is
    /// served.
    #[tokio::test]
    async fn a_session_that_panics_is_counted_and_the_next_is_served() {
        struct FailsOnce(std::sync::atomic::AtomicBool);
        impl LeaseView for FailsOnce {
            fn lease(&self) -> LeaseState {
                let failed = self.0.swap(true, std::sync::atomic::Ordering::SeqCst);
                assert!(failed, "the first session");
                LeaseState::Held(1)
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: i32::from(addr.port()),
                ..GatewayConfig::default()
            },
        )
        .with_lease(Arc::new(FailsOnce(false.into())));
        let refusals = gateway.refusals();
        tokio::spawn(gateway.serve(listener, stopped));
        let mut metadata = Encoder::new();
        metadata.array_len(1);
        metadata.string("events");
        metadata.bool(true);

        let first = call(addr, 3, 4, 1, metadata.as_slice()).await;
        assert!(first.is_none(), "the failed session answers nothing");
        let second = call(addr, 3, 4, 2, metadata.as_slice()).await;
        assert!(second.is_some(), "the next session is served");
        for _ in 0..500 {
            if refusals.sessions_failed() == 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the failed session was not counted once");
    }

    /// Two backends, two Kafka names (#458): Metadata is the catalog, a
    /// produce of each name lands on its own log, and a name in neither is
    /// unknown by name.
    #[tokio::test]
    async fn a_topic_map_routes_each_name_and_refuses_one_in_neither() {
        let events = Arc::new(MemoryBridge::with_topics(["events.v1"]));
        let audit = Arc::new(MemoryBridge::with_topics(["audit.log"]));
        let map = crate::topics::TopicMap::routed(vec![
            crate::topics::TopicBinding {
                name: "events".to_owned(),
                backend: Arc::clone(&events) as Arc<dyn Bridge>,
                backend_topic: "events.v1".to_owned(),
            },
            crate::topics::TopicBinding {
                name: "audit".to_owned(),
                backend: Arc::clone(&audit) as Arc<dyn Bridge>,
                backend_topic: "audit.log".to_owned(),
            },
        ])
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::from_topics(
            map,
            GatewayConfig {
                advertised_port: addr.port() as i32,
                max_fetch_wait: Duration::from_millis(500),
                ..GatewayConfig::default()
            },
        );
        tokio::spawn(gateway.serve(listener, rx));
        let reply = call(
            addr,
            0,
            3,
            2,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 3).0, 0);
        assert_eq!(events.bounds("events.v1").unwrap(), (0, 1));
        assert_eq!(audit.bounds("audit.log").unwrap(), (0, 0));
        let reply = call(
            addr,
            0,
            3,
            3,
            &produce_body("nope", 0, -1, None, &batch_bytes(&["x"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 3).0,
            ErrorCode::UnknownTopicOrPartition.as_i16()
        );
    }

    /// A bridge whose FIRST append takes `pause` — a backend behind a slow
    /// quorum, once — over memory.
    struct SlowProduce {
        inner: MemoryBridge,
        pause: Duration,
        slept: std::sync::atomic::AtomicBool,
    }
    impl Bridge for SlowProduce {
        fn topics(&self) -> Vec<String> {
            self.inner.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            if !self.slept.swap(true, std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(self.pause);
            }
            self.inner.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.inner.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.inner.bounds(topic)
        }
    }

    /// A bridge that delegates to memory after a pause — a backend behind
    /// a slow fsync — or answers `bounds` with a code of its own.
    struct Behind {
        inner: MemoryBridge,
        pause: Duration,
        bounds: Option<ErrorCode>,
    }
    impl Bridge for Behind {
        fn topics(&self) -> Vec<String> {
            self.inner.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.inner.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            std::thread::sleep(self.pause);
            self.inner.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            std::thread::sleep(self.pause);
            match self.bounds {
                Some(code) => Err(code),
                None => self.inner.bounds(topic),
            }
        }
    }

    /// A body is read as it arrives and waited for only so long (review):
    /// a peer that announces a frame and stops sending is closed, not held
    /// with the announced length allocated.
    #[tokio::test]
    async fn a_frame_announced_and_not_sent_is_closed_at_the_read_timeout() {
        let (addr, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
            c.frame_read_timeout = Duration::from_millis(100)
        })
        .await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket
            .write_all(&(16 * 1024 * 1024_i32).to_be_bytes())
            .await
            .unwrap();
        socket.write_all(&[0_u8; 8]).await.unwrap(); // and then nothing
        let started = std::time::Instant::now();
        let mut rest = Vec::new();
        let read =
            tokio::time::timeout(Duration::from_secs(3), socket.read_to_end(&mut rest)).await;
        assert!(matches!(read, Ok(Ok(0))), "closed by the gateway: {read:?}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "at the timeout, not later"
        );
    }

    /// Sessions over the cap are closed at once (review), and a slot freed
    /// is a slot served.
    #[tokio::test]
    async fn sessions_over_the_cap_are_closed_and_a_freed_slot_is_served() {
        let (addr, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
            c.max_sessions = 1
        })
        .await;
        let mut first = TcpStream::connect(addr).await.unwrap();
        assert!(exchange(&mut first, &request(18, 0, 1, &[]))
            .await
            .is_some());
        let mut second = TcpStream::connect(addr).await.unwrap();
        assert!(
            exchange(&mut second, &request(18, 0, 2, &[]))
                .await
                .is_none(),
            "the second session is refused while the first holds the slot"
        );
        drop(first);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut third = TcpStream::connect(addr).await.unwrap();
        assert!(
            exchange(&mut third, &request(18, 0, 3, &[]))
                .await
                .is_some(),
            "the slot the first session freed serves the third"
        );
    }

    /// A connection that a request was answered on, opened again and again
    /// until one is, or `None` once `limit` has passed. For a slot a closed
    /// session gives back: the permit is released when the session's task
    /// ends, not when the client sees the close.
    async fn served_within(addr: SocketAddr, limit: Duration) -> Option<TcpStream> {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            if exchange(&mut socket, &request(18, 0, 2, &[]))
                .await
                .is_some()
            {
                return Some(socket);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// A silent session is closed at `idle_timeout` and its slot freed
    /// (threat K5, #730). Without the limit a client that connects and says
    /// nothing holds a session slot for as long as it likes, and
    /// `max_sessions` such clients hold the gateway. Both shapes are tried:
    /// a session that never sent a request, and one that sent one and went
    /// quiet. With one slot, the next client is served only if the silent one
    /// was really closed.
    #[tokio::test]
    async fn a_silent_session_is_closed_at_the_idle_timeout_and_its_slot_freed() {
        let idle = Duration::from_millis(300);
        for spoke_first in [false, true] {
            // A gateway per case, so no slot from the previous case is
            // still being given back when this one connects.
            let (addr, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
                c.max_sessions = 1;
                c.idle_timeout = idle;
            })
            .await;
            let mut silent = TcpStream::connect(addr).await.unwrap();
            if spoke_first {
                assert!(
                    exchange(&mut silent, &request(18, 0, 1, &[]))
                        .await
                        .is_some(),
                    "the first request is answered before the session goes quiet"
                );
            }
            let started = std::time::Instant::now();
            let mut rest = Vec::new();
            let read =
                tokio::time::timeout(Duration::from_secs(5), silent.read_to_end(&mut rest)).await;
            let waited = started.elapsed();
            assert!(
                matches!(read, Ok(Ok(0))),
                "a silent session (spoke first: {spoke_first}) is closed by the gateway, \
                 not held: {read:?} after {waited:?}"
            );
            // Not before the limit: a close for another reason (the slot
            // refused, a decode error) would also read as EOF here.
            assert!(
                waited >= idle - Duration::from_millis(50),
                "closed after {waited:?}, before the {idle:?} idle limit (spoke first: {spoke_first})"
            );
            assert!(
                waited < Duration::from_secs(3),
                "closed after {waited:?}, long past the {idle:?} idle limit (spoke first: {spoke_first})"
            );
            // The slot is back: the next session is served. The permit is
            // released when the session task ends, a moment after the close
            // the client saw, so retry until served, within a bound.
            let freed = served_within(addr, Duration::from_secs(3)).await;
            assert!(
                freed.is_some(),
                "the slot the silent session held serves the next client within 3 s \
                 (spoke first: {spoke_first})"
            );
        }
    }

    /// A Metadata request that names one topic many times gets one entry for
    /// it (threat K9, #730). Each entry carries the topic's partitions and
    /// leaders, so a request repeating a name up to the decoder's 1 024-name
    /// cap would otherwise multiply the answer by that much for one small
    /// unauthenticated frame. First-occurrence order is kept.
    #[tokio::test]
    async fn a_metadata_request_repeating_a_topic_returns_one_entry_per_name() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events", "audit"]))).await;
        let mut names = vec!["events"; crate::api::MAX_TOPICS];
        names[1] = "audit";
        names[crate::api::MAX_TOPICS - 1] = "audit";
        let mut body = Encoder::new();
        body.array_len(names.len());
        for name in &names {
            body.string(name);
        }
        body.bool(false); // allow_auto_topic_creation (v4)
        let reply = call(addr, 3, 4, 7, body.as_slice())
            .await
            .expect("a repeated-name Metadata is answered, not refused");
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        let brokers = d.array_len("brokers").unwrap().unwrap();
        for _ in 0..brokers {
            d.i32("node").unwrap();
            d.string("host").unwrap();
            d.i32("port").unwrap();
            d.nullable_string("rack").unwrap();
        }
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        let count = d.array_len("topics").unwrap();
        let mut answered = Vec::new();
        for _ in 0..count.unwrap_or(0) {
            assert_eq!(d.i16("error").unwrap(), 0);
            answered.push(d.string("name").unwrap().to_owned());
            d.bool("internal").unwrap();
            for _ in 0..d.array_len("partitions").unwrap().unwrap_or(0) {
                d.i16("partition error").unwrap();
                d.i32("index").unwrap();
                d.i32("leader").unwrap();
                for _ in 0..d.array_len("replicas").unwrap().unwrap_or(0) {
                    d.i32("replica").unwrap();
                }
                for _ in 0..d.array_len("isr").unwrap().unwrap_or(0) {
                    d.i32("isr").unwrap();
                }
            }
        }
        assert!(d.is_empty(), "{} bytes after the last topic", d.remaining());
        assert_eq!(
            answered,
            ["events", "audit"],
            "{} names asked ({} distinct); expected one entry per distinct name, in \
             first-occurrence order",
            names.len(),
            2
        );
    }

    /// Shutdown drains (review): a request in flight is answered, an idle
    /// session is closed, and `serve` returns only after both.
    #[tokio::test]
    async fn shutdown_answers_the_request_in_flight_closes_idle_sessions_and_then_returns() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                max_fetch_wait: Duration::from_secs(2),
                fetch_poll_interval: Duration::from_millis(10),
                ..GatewayConfig::default()
            },
        );
        let serving = tokio::spawn(gateway.serve(listener, rx));

        let mut idle = TcpStream::connect(addr).await.unwrap();
        assert!(exchange(&mut idle, &request(18, 0, 1, &[])).await.is_some());
        let mut busy = TcpStream::connect(addr).await.unwrap();
        // A long poll at the watermark: in flight when the signal comes.
        busy.write_all(&request(1, 4, 2, &fetch_body(4, "events", 0, 0, 600)))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        stop.send(true).unwrap();

        let started = std::time::Instant::now();
        let len = busy
            .read_i32()
            .await
            .expect("the in-flight fetch is answered");
        let mut reply = vec![0_u8; len as usize];
        busy.read_exact(&mut reply).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(1_000),
            "answered when its own poll ends, not held past it: {:?}",
            started.elapsed()
        );
        let mut rest = Vec::new();
        assert_eq!(
            idle.read_to_end(&mut rest).await.unwrap(),
            0,
            "the idle session is closed"
        );
        tokio::time::timeout(Duration::from_secs(3), serving)
            .await
            .expect("serve returns once the sessions are gone")
            .unwrap()
            .unwrap();
    }

    /// ListOffsets EARLIEST is the retained floor and LATEST the watermark
    /// (review): what a stock consumer's `-o beginning` and `-o end` ask.
    #[tokio::test]
    async fn list_offsets_serves_the_retained_floor_as_earliest_and_the_watermark_as_latest() {
        let memory = Arc::new(MemoryBridge::with_topics(["events"]));
        let bridge: Arc<dyn Bridge> = memory.clone();
        let (addr, _stop) = start(bridge).await;
        let three = RecordBatch::decode(&batch_bytes(&["a", "b", "c"], false)).unwrap();
        memory.produce("events", &[three], None).unwrap();
        let (floor, watermark) = memory.bounds("events").unwrap();
        for (timestamp, expected, what) in [
            (TIMESTAMP_EARLIEST, floor, "EARLIEST is the retained floor"),
            (TIMESTAMP_LATEST, watermark, "LATEST is the watermark"),
        ] {
            let mut body = Encoder::new();
            body.i32(-1); // replica_id
            body.array_len(1);
            body.string("events");
            body.array_len(1);
            body.i32(0); // partition
            body.i64(timestamp);
            let reply = call(addr, 2, 1, 9, body.as_slice()).await.unwrap();
            let mut d = Decoder::new(&reply);
            assert_eq!(d.array_len("topics").unwrap(), Some(1));
            assert_eq!(d.string("name").unwrap(), "events");
            assert_eq!(d.array_len("partitions").unwrap(), Some(1));
            assert_eq!(d.i32("partition").unwrap(), 0);
            assert_eq!(d.i16("error").unwrap(), 0, "{what}");
            assert_eq!(
                d.i64("timestamp").unwrap(),
                TIMESTAMP_UNKNOWN,
                "a boundary lookup answers an unknown timestamp, not its own sentinel"
            );
            assert_eq!(d.i64("offset").unwrap(), expected, "{what}");
        }
    }

    /// A frame still arriving when shutdown comes is dropped, not answered
    /// (review), and the drain does not wait for its tail.
    #[tokio::test]
    async fn a_frame_arriving_across_shutdown_is_dropped_and_the_drain_does_not_wait_for_it() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                frame_read_timeout: Duration::from_secs(30),
                ..GatewayConfig::default()
            },
        );
        let serving = tokio::spawn(gateway.serve(listener, rx));
        let mut slow = TcpStream::connect(addr).await.unwrap();
        let whole = request(18, 0, 7, &[]);
        slow.write_all(&whole[..6]).await.unwrap(); // the length and a byte or two
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.send(true).unwrap();
        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(3), serving)
            .await
            .expect("serve returns without waiting out the frame read timeout")
            .unwrap()
            .unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        // The rest of the frame finds a closed connection, not an answer.
        let _ = slow.write_all(&whole[6..]).await;
        let mut rest = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(2), slow.read_to_end(&mut rest)).await;
        assert!(
            matches!(read, Ok(Ok(0)) | Ok(Err(_))),
            "closed, not answered: {read:?}"
        );
    }

    /// A bridge stuck past the fetch ceiling is answered for at the ceiling
    /// (review), whatever `max_wait_ms` asked, with a code the Java consumer
    /// repeats.
    #[tokio::test]
    async fn a_bridge_stuck_past_the_ceiling_is_answered_for_at_the_ceiling() {
        let (addr, _stop) = start(Arc::new(Behind {
            inner: MemoryBridge::with_topics(["events"]),
            pause: Duration::from_millis(1_200),
            bounds: None,
        }))
        .await;
        let started = std::time::Instant::now();
        let reply = call(addr, 1, 4, 1, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        let (error, _, _) = read_fetch(&reply, 4);
        assert_eq!(error, ErrorCode::KafkaStorageError.as_i16());
        assert!(
            started.elapsed() < Duration::from_millis(1_000),
            "answered at the 500 ms ceiling, not after the 1.2 s bridge: {:?}",
            started.elapsed()
        );
    }

    /// A bridge whose reads take what the test says: each takes the first of
    /// `script`, a pause and a code, and works at once when it is empty.
    struct Disk {
        inner: MemoryBridge,
        script: std::sync::Mutex<Vec<(Duration, Option<ErrorCode>)>>,
        reads: std::sync::atomic::AtomicUsize,
        running: std::sync::atomic::AtomicUsize,
        most: std::sync::atomic::AtomicUsize,
        /// It says from memory which topics it serves.
        knows: std::sync::atomic::AtomicBool,
    }
    impl Disk {
        fn new(script: Vec<(Duration, Option<ErrorCode>)>) -> Arc<Self> {
            let inner = MemoryBridge::with_topics(["events", "audit"]);
            let batch = RecordBatch::decode(&batch_bytes(&["a"], false)).unwrap();
            inner.produce("events", &[batch], None).unwrap();
            Arc::new(Self {
                inner,
                script: std::sync::Mutex::new(script),
                reads: Default::default(),
                running: Default::default(),
                most: Default::default(),
                knows: Default::default(),
            })
        }
        fn reads(&self) -> usize {
            self.reads.load(std::sync::atomic::Ordering::SeqCst)
        }
        fn read<T>(
            &self,
            then: impl FnOnce(&MemoryBridge) -> Result<T, ErrorCode>,
        ) -> Result<T, ErrorCode> {
            use std::sync::atomic::Ordering::SeqCst;
            self.reads.fetch_add(1, SeqCst);
            self.most
                .fetch_max(self.running.fetch_add(1, SeqCst) + 1, SeqCst);
            let next = {
                let mut script = self.script.lock().unwrap();
                (!script.is_empty()).then(|| script.remove(0))
            };
            let (pause, error) = next.unwrap_or_default();
            std::thread::sleep(pause);
            self.running.fetch_sub(1, SeqCst);
            error.map_or_else(|| then(&self.inner), Err)
        }
    }
    impl Bridge for Disk {
        fn topics(&self) -> Vec<String> {
            self.inner.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.inner.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.read(|inner| inner.fetch(topic, offset, max_bytes))
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.read(|inner| inner.bounds(topic))
        }
        fn serves(&self, topic: &str) -> Option<Result<(), ErrorCode>> {
            self.knows
                .load(std::sync::atomic::Ordering::SeqCst)
                .then(|| self.inner.bounds(topic).map(|_| ()))
        }
    }

    /// A gateway over `disk`, and its refusals.
    async fn start_on(
        disk: Arc<Disk>,
    ) -> (SocketAddr, Arc<Refusals>, tokio::sync::watch::Sender<bool>) {
        start_on_within(disk, Duration::from_millis(500)).await
    }

    /// The same with `max_fetch_wait` as the ceiling of a fetch.
    async fn start_on_within(
        disk: Arc<Disk>,
        max_fetch_wait: Duration,
    ) -> (SocketAddr, Arc<Refusals>, tokio::sync::watch::Sender<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            disk,
            GatewayConfig {
                advertised_port: i32::from(addr.port()),
                max_fetch_wait,
                fetch_poll_interval: Duration::from_millis(10),
                ..GatewayConfig::default()
            },
        );
        let refusals = gateway.refusals();
        tokio::spawn(gateway.serve(listener, stopped));
        (addr, refusals, stop)
    }

    /// Reads that do not come back: the client is told a code it repeats, the
    /// node counts it, and a client that repeats it on its connection holds one
    /// read, not one for each try. When the disk answers again, so does the
    /// node, with the record that was asked for.
    #[tokio::test]
    async fn a_disk_that_does_not_answer_holds_one_read_for_a_connection() {
        let disk = Disk::new(vec![(Duration::from_millis(1_600), None)]);
        let (addr, refusals, _stop) = start_on(Arc::clone(&disk)).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        for turn in 1..=2 {
            let started = std::time::Instant::now();
            let reply = exchange(
                &mut stream,
                &request(1, 4, turn, &fetch_body(4, "events", 0, 0, 400)),
            )
            .await
            .unwrap();
            assert_eq!(
                read_fetch(&reply[4..], 4).0,
                ErrorCode::KafkaStorageError.as_i16()
            );
            assert!(
                started.elapsed() >= Duration::from_millis(390),
                "not at once: {:?}",
                started.elapsed()
            );
            assert_eq!(disk.reads(), 1, "no second read beside the first");
            assert_eq!(refusals.get(Refusal::FetchNotRead), turn as u64);
            if turn == 1 {
                // What a client asks after that error.
                let mut named = Encoder::new();
                named.array_len(1);
                named.string("events");
                exchange(&mut stream, &request(3, 1, 9, &named.into_vec()))
                    .await
                    .unwrap();
                assert_eq!(disk.reads(), 1, "nor one for the metadata");
            }
        }
        let reply = exchange(
            &mut stream,
            &request(1, 4, 3, &fetch_body(4, "events", 0, 0, 400)),
        )
        .await
        .unwrap();
        let (error, watermark, records) = read_fetch(&reply[4..], 4);
        assert_eq!((error, watermark), (0, 1));
        assert!(!records.is_empty(), "the record it asked for at first");
        assert_eq!(disk.most.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(refusals.get(Refusal::FetchNotRead), 2);
    }

    /// The same for a consumer that commits: the look at the end of the log is a
    /// read too. The client is told a code it repeats, in the time a commit has,
    /// and its repeats hold one read. A commit for another topic is taken
    /// meanwhile, and the first one when the disk answers again.
    #[tokio::test]
    async fn a_commit_that_is_repeated_while_a_disk_hangs_holds_one_read() {
        let disk = Disk::new(vec![(Duration::from_millis(2_000), None)]);
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let (addr, _stop) = start_groups_tuned(
            Arc::clone(&disk) as Arc<dyn Bridge>,
            Some(store),
            |config| {
                config.max_offset_wait = Duration::from_millis(600);
            },
        )
        .await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let commit = offset_commit_body(7, "g", -1, "", "events", 0, 1, None);
        for turn in 1..=2 {
            let started = std::time::Instant::now();
            let reply = exchange(&mut stream, &request(8, 7, turn, &commit))
                .await
                .unwrap();
            assert_eq!(
                read_offset_commit(&reply[4..], 7),
                vec![(0, ErrorCode::RequestTimedOut.as_i16())]
            );
            let took = started.elapsed();
            assert!(took < Duration::from_millis(900), "in its time: {took:?}");
            assert_eq!(disk.reads(), 1, "no second read beside the first");
        }
        let other = offset_commit_body(7, "g", -1, "", "audit", 0, 0, None);
        let started = std::time::Instant::now();
        let reply = exchange(&mut stream, &request(8, 7, 3, &other))
            .await
            .unwrap();
        assert_eq!(read_offset_commit(&reply[4..], 7), vec![(0, 0)]);
        let took = started.elapsed();
        assert!(took < Duration::from_millis(300), "at once: {took:?}");
        assert_eq!(disk.reads(), 2, "one for each topic");
        let mut told = Vec::new();
        for turn in 4..=8 {
            let reply = exchange(&mut stream, &request(8, 7, turn, &commit))
                .await
                .unwrap();
            told = read_offset_commit(&reply[4..], 7);
            if told == vec![(0, 0)] {
                break;
            }
        }
        assert_eq!(told, vec![(0, 0)], "taken when the disk answers again");
        assert_eq!(disk.reads(), 3);
    }

    /// Metadata while a read of the log hangs, asked on the connection the read
    /// belongs to and on another one. A bridge that knows its topics names this
    /// node as the leader at once. From one that has to ask, the topic has no
    /// leader for now, which a client asks about again.
    #[tokio::test]
    async fn metadata_names_the_leader_while_a_read_of_its_log_hangs() {
        for knows in [true, false] {
            let disk = Disk::new(vec![(Duration::from_millis(1_800), None); 8]);
            disk.knows.store(knows, std::sync::atomic::Ordering::SeqCst);
            let (addr, _, _stop) = start_on(Arc::clone(&disk)).await;
            let mut stream = TcpStream::connect(addr).await.unwrap();
            exchange(
                &mut stream,
                &request(1, 4, 1, &fetch_body(4, "events", 0, 0, 0)),
            )
            .await
            .unwrap();
            let mut other = TcpStream::connect(addr).await.unwrap();
            for socket in [&mut stream, &mut other] {
                let mut named = Encoder::new();
                named.array_len(2);
                named.string("events");
                named.string("absent");
                let started = std::time::Instant::now();
                let reply = exchange(socket, &request(3, 1, 2, &named.into_vec()))
                    .await
                    .unwrap();
                let mut d = Decoder::new(&reply[4..]);
                assert_eq!(d.array_len("brokers").unwrap(), Some(1));
                let node = d.i32("node").unwrap();
                d.string("host").unwrap();
                d.i32("port").unwrap();
                d.nullable_string("rack").unwrap();
                d.i32("controller").unwrap();
                assert_eq!(d.array_len("topics").unwrap(), Some(2));
                let error = d.i16("error").unwrap();
                assert_eq!(d.string("name").unwrap(), "events");
                d.bool("internal").unwrap();
                let partitions = d.array_len("partitions").unwrap();
                if knows {
                    assert_eq!((error, partitions), (0, Some(1)));
                    assert_eq!(d.i16("error").unwrap(), 0);
                    assert_eq!(d.i32("index").unwrap(), 0);
                    assert_eq!(d.i32("leader").unwrap(), node);
                    assert!(
                        started.elapsed() < Duration::from_millis(250),
                        "it does not wait for the read: {:?}",
                        started.elapsed()
                    );
                    for list in ["replicas", "in sync"] {
                        for _ in 0..d.array_len(list).unwrap().unwrap() {
                            d.i32(list).unwrap();
                        }
                    }
                    assert_eq!(
                        d.i16("error").unwrap(),
                        ErrorCode::UnknownTopicOrPartition.as_i16(),
                        "a topic that is not served stays unknown"
                    );
                } else {
                    let later = ErrorCode::LeaderNotAvailable.as_i16();
                    assert_eq!((error, partitions), (later, Some(0)));
                }
            }
        }
    }

    /// The read of one topic hangs, and it comes first in every request. The
    /// others get no time in the request whose read it is, and are served in the
    /// next one, while it still hangs.
    #[tokio::test]
    async fn a_read_that_hangs_does_not_hold_the_other_topics_of_its_connection() {
        let disk = Disk::new(vec![(Duration::from_millis(2_000), None)]);
        let (addr, _, _stop) = start_on(Arc::clone(&disk)).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let hangs = ErrorCode::KafkaStorageError.as_i16();
        let both = [("events", 0, 0), ("audit", 0, 0)];
        for (turn, expected) in [(1, vec![hangs, hangs]), (2, vec![hangs, 0])] {
            let body = fetch_body_sized(4, &both, 0, 1, 1 << 20);
            let reply = exchange(&mut stream, &request(1, 4, turn, &body))
                .await
                .unwrap();
            let codes: Vec<i16> = read_fetch_all(&reply[4..], 4)
                .into_iter()
                .map(|(error, _, _)| error)
                .collect();
            assert_eq!(codes, expected, "request {turn}");
        }
        assert_eq!(
            disk.running.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the first read still hangs"
        );
    }

    /// A read that fails at once is not answered at once: the Java consumer
    /// repeats these codes without a pause. The answer waits as an empty one
    /// does, and the read is tried again in that time. A client that does not
    /// want to wait is answered at once.
    #[tokio::test]
    async fn a_read_that_fails_waits_as_long_as_the_client_allows() {
        for (code, told, counted) in [
            (
                ErrorCode::KafkaStorageError,
                ErrorCode::KafkaStorageError,
                1,
            ),
            (ErrorCode::RequestTimedOut, ErrorCode::KafkaStorageError, 1),
            (
                ErrorCode::BrokerNotAvailable,
                ErrorCode::KafkaStorageError,
                1,
            ),
            (
                ErrorCode::LeaderNotAvailable,
                ErrorCode::KafkaStorageError,
                1,
            ),
            (
                ErrorCode::OffsetNotAvailable,
                ErrorCode::OffsetNotAvailable,
                0,
            ),
        ] {
            let disk = Disk::new(vec![(Duration::ZERO, Some(code)); 100]);
            let (addr, refusals, _stop) = start_on(Arc::clone(&disk)).await;
            let started = std::time::Instant::now();
            let reply = call(addr, 1, 4, 1, &fetch_body(4, "events", 0, 0, 250))
                .await
                .unwrap();
            assert_eq!(read_fetch(&reply, 4).0, told.as_i16(), "{code:?}");
            assert!(
                started.elapsed() >= Duration::from_millis(250),
                "{code:?} answered after {:?}",
                started.elapsed()
            );
            assert!(disk.reads() <= 4, "{code:?}: {} reads", disk.reads());
            assert_eq!(refusals.get(Refusal::FetchNotRead), counted, "{code:?}");
            // No wait allowed, and none given.
            let reads = disk.reads();
            call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 0, 0))
                .await
                .unwrap();
            assert_eq!(disk.reads(), reads + 1);
        }
        // It works again while the client waits: the record, not the error.
        let disk = Disk::new(vec![(Duration::ZERO, Some(ErrorCode::KafkaStorageError))]);
        let (addr, refusals, _stop) = start_on(disk).await;
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "events", 0, 0, 400))
            .await
            .unwrap();
        let (error, _, records) = read_fetch(&reply, 4);
        assert_eq!((error, records.is_empty()), (0, false));
        assert_eq!(refusals.get(Refusal::FetchNotRead), 0);
    }

    /// A client that waits as long as the ceiling, or longer, at the end of the
    /// log: an empty answer. The last read of the poll has time to be done: a
    /// fifth of the ceiling, which is 600 ms here. With the 100 ms of the other
    /// tests a read of 20 ms was late on a busy macOS runner.
    #[tokio::test]
    async fn a_long_poll_up_to_the_ceiling_ends_empty_and_not_as_an_error() {
        let disk = Disk::new(vec![(Duration::from_millis(20), None); 200]);
        let (addr, refusals, _stop) = start_on_within(disk, Duration::from_secs(3)).await;
        for wait in [3_000, 30_000] {
            let started = std::time::Instant::now();
            let reply = call(addr, 1, 4, 1, &fetch_body(4, "events", 0, 1, wait))
                .await
                .unwrap();
            let (error, watermark, records) = read_fetch(&reply, 4);
            let took = started.elapsed();
            assert_eq!(
                (error, watermark, records.len()),
                (0, 1, 0),
                "asked for {wait} ms, answered after {took:?}"
            );
            assert!(took >= Duration::from_millis(2_350), "{took:?}");
        }
        assert_eq!(refusals.get(Refusal::FetchNotRead), 0);
    }

    /// The topics cannot be listed in time: the group's round completes with
    /// the leader's assignment. A code here ends a Java consumer, or starts a
    /// round that fails the same way. What is wrong without the list is refused
    /// as before, and so is every use of a topic that is not served.
    #[tokio::test]
    async fn a_group_completes_its_round_when_the_topics_cannot_be_listed() {
        let (addr, _stop) = start_groups_tuned(
            Arc::new(StalledTopicsBridge(MemoryBridge::with_topics(["events"]))),
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
            |c| c.max_offset_wait = Duration::from_millis(100),
        )
        .await;
        let protocols: &[(&str, &[u8])] = &[("range", b"s")];
        for (group, topic, partition, expected) in [
            ("good", "events", 0, ErrorCode::None),
            ("bad", "events", 5, ErrorCode::InconsistentGroupProtocol),
            ("absent", "absent", 0, ErrorCode::None),
        ] {
            let joined = call(addr, 11, 2, 1, &join_body(2, group, "", protocols))
                .await
                .unwrap();
            let joined = read_join(&joined, 2);
            assert_eq!(joined.error, 0);
            let assignment = consumer_assignment(topic, &[partition]);
            let reply = call(
                addr,
                14,
                1,
                2,
                &sync_body(
                    1,
                    group,
                    joined.generation,
                    &joined.member_id,
                    &[(&joined.member_id, &assignment)],
                ),
            )
            .await
            .unwrap();
            let (error, given) = read_sync(&reply, 1);
            assert_eq!(error, expected.as_i16(), "{group}");
            if expected == ErrorCode::None {
                assert_eq!(given, assignment);
            }
        }
        let unknown = ErrorCode::UnknownTopicOrPartition.as_i16();
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "absent", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).0, unknown, "Fetch");
        let mut offsets = Encoder::new();
        offsets.i32(-1);
        offsets.array_len(1);
        offsets.string("absent");
        offsets.array_len(1);
        offsets.i32(0);
        offsets.i64(TIMESTAMP_EARLIEST);
        let reply = call(addr, 2, 1, 4, offsets.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.array_len("topics").unwrap();
        d.string("name").unwrap();
        d.array_len("partitions").unwrap();
        d.i32("partition").unwrap();
        assert_eq!(d.i16("error").unwrap(), unknown, "ListOffsets");
        // The topics cannot be listed, so a commit is refused, and not kept.
        let commit = offset_commit_body(7, "other", -1, "", "absent", 0, 7, None);
        let reply = call(addr, 8, 7, 5, &commit).await.unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        let asked = offset_fetch_body(5, "other", Some(&[("absent", &[0])]));
        let reply = call(addr, 9, 5, 6, &asked).await.unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("absent".to_owned(), vec![(0, -1, None, 0)])])
        );
    }

    /// The external cluster behind a bridge does not answer. Each request gets a
    /// code that the Java client repeats: `BROKER_NOT_AVAILABLE` is none of them.
    #[tokio::test]
    async fn a_cluster_that_is_away_is_asked_again_by_the_client() {
        let remote = crate::remote::RemoteBridge::new(crate::remote::RemoteConfig {
            bootstrap: vec!["127.0.0.1:1".to_owned()],
            topics: vec!["events".to_owned()],
            timeout: Duration::from_millis(50),
        })
        .unwrap();
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let (addr, _stop) = start_groups(Arc::new(remote), Some(store)).await;
        let mut named = Encoder::new();
        named.array_len(1);
        named.string("events");
        let reply = call(addr, 3, 1, 1, &named.into_vec()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.array_len("brokers").unwrap();
        d.i32("node").unwrap();
        d.string("host").unwrap();
        d.i32("port").unwrap();
        d.nullable_string("rack").unwrap();
        d.i32("controller").unwrap();
        d.array_len("topics").unwrap();
        assert_eq!(
            d.i16("error").unwrap(),
            ErrorCode::LeaderNotAvailable.as_i16()
        );
        let again = ErrorCode::RequestTimedOut.as_i16();
        let body = produce_body("events", 0, -1, None, &batch_bytes(&["a"], false));
        let reply = call(addr, 0, 8, 2, &body).await.unwrap();
        assert_eq!(read_produce(&reply, 8).0, again, "no identity");
        let body = produce_body(
            "events",
            0,
            -1,
            None,
            &sequenced_batch_bytes(&["a"], 7, 0, 0),
        );
        let reply = call(addr, 0, 8, 5, &body).await.unwrap();
        assert_eq!(read_produce(&reply, 8).0, again, "idempotent");
        let body = offset_commit_body(7, "g", -1, "", "events", 0, 0, None);
        let reply = call(addr, 8, 7, 3, &body).await.unwrap();
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, again)]);
        let reply = call(addr, 1, 4, 4, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(
            read_fetch(&reply, 4).0,
            ErrorCode::KafkaStorageError.as_i16()
        );
    }

    /// An external cluster that writes the records of the first Produce request, and
    /// whose answer to it never arrives.
    async fn cluster_that_loses_an_answer() -> (
        Arc<MemoryBridge>,
        crate::remote::RemoteConfig,
        tokio::sync::watch::Sender<bool>,
    ) {
        let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = relay.local_addr().unwrap().port();
        let log = Arc::new(MemoryBridge::with_topics(["events"]));
        // The cluster names the relay as its leader, so everything goes through it.
        let (cluster, stop) = start_with(Arc::clone(&log) as Arc<dyn Bridge>, |config| {
            config.advertised_port = i32::from(port);
        })
        .await;
        tokio::spawn(async move {
            let mut lost = false;
            loop {
                let (mut client, _) = relay.accept().await.unwrap();
                let mut len = [0_u8; 4];
                client.read_exact(&mut len).await.unwrap();
                let mut asked = len.to_vec();
                asked.resize(4 + u32::from_be_bytes(len) as usize, 0);
                client.read_exact(&mut asked[4..]).await.unwrap();
                let mut leader = TcpStream::connect(cluster).await.unwrap();
                leader.write_all(&asked).await.unwrap();
                leader.read_exact(&mut len).await.unwrap();
                let mut reply = len.to_vec();
                reply.resize(4 + u32::from_be_bytes(len) as usize, 0);
                leader.read_exact(&mut reply[4..]).await.unwrap();
                // Produce is API key 0. The cluster has answered, so it has written.
                if asked[4..6] == [0, 0] && !lost {
                    lost = true;
                    continue;
                }
                client.write_all(&reply).await.unwrap();
            }
        });
        let config = crate::remote::RemoteConfig {
            bootstrap: vec![format!("127.0.0.1:{port}")],
            topics: vec!["events".to_owned()],
            timeout: Duration::from_secs(5),
        };
        (log, config, stop)
    }

    /// The external cluster writes a batch and its answer is lost. An idempotent
    /// producer is told to send the batch again, and it stays there once: the
    /// repeat carries the same producer id and sequence to that cluster.
    #[tokio::test]
    async fn a_lost_answer_of_the_external_cluster_leaves_an_idempotent_batch_there_once() {
        let (log, config, _cluster) = cluster_that_loses_an_answer().await;
        let remote = crate::remote::RemoteBridge::new(config.clone()).unwrap();
        let (addr, _stop) = start(Arc::new(remote)).await;
        let first = produce_body(
            "events",
            0,
            -1,
            None,
            &sequenced_batch_bytes(&["a", "b"], 7, 0, 0),
        );
        let reply = call(addr, 0, 8, 1, &first).await.unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            ErrorCode::RequestTimedOut.as_i16()
        );
        assert_eq!(log.bounds("events"), Ok((0, 2)), "it is written");
        let reply = call(addr, 0, 8, 2, &first).await.unwrap();
        let (error, base, _) = read_produce(&reply, 8);
        assert_eq!((error, base), (0, 0), "the offset of the first time");
        assert_eq!(log.bounds("events"), Ok((0, 2)), "and it is there once");
        let next = produce_body(
            "events",
            0,
            -1,
            None,
            &sequenced_batch_bytes(&["c"], 7, 0, 2),
        );
        let reply = call(addr, 0, 8, 3, &next).await.unwrap();
        let (error, base, _) = read_produce(&reply, 8);
        assert_eq!((error, base), (0, 2));

        // The id that the external cluster knows the producer by is in memory. A
        // gateway that started again takes a new one, and the repeat is a new batch.
        let restarted = crate::remote::RemoteBridge::new(config).unwrap();
        let (addr, _stop) = start(Arc::new(restarted)).await;
        let reply = call(addr, 0, 8, 4, &next).await.unwrap();
        let (error, base, _) = read_produce(&reply, 8);
        assert_eq!((error, base), (0, 3));
    }

    /// The same for a producer without idempotence. Nothing recognises its repeat, so
    /// the batch is there twice: what the gateway does not promise, and says.
    #[tokio::test]
    async fn a_lost_answer_of_the_external_cluster_can_store_a_batch_twice_without_idempotence() {
        let (log, config, _cluster) = cluster_that_loses_an_answer().await;
        let remote = crate::remote::RemoteBridge::new(config).unwrap();
        let (addr, _stop) = start(Arc::new(remote)).await;
        let body = produce_body("events", 0, -1, None, &batch_bytes(&["a"], false));
        let reply = call(addr, 0, 8, 1, &body).await.unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            ErrorCode::RequestTimedOut.as_i16()
        );
        assert_eq!(log.bounds("events"), Ok((0, 1)), "it is written");
        let reply = call(addr, 0, 8, 2, &body).await.unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0);
        assert_eq!(log.bounds("events"), Ok((0, 2)), "a second time");
    }

    /// A commit that comes while this node's place for a bridge is empty, between
    /// a lease and its bridge: the client looks for the coordinator again. An
    /// offset that is wrong is refused as before.
    #[tokio::test]
    async fn a_commit_without_a_bridge_looks_for_the_coordinator() {
        for (code, told) in [
            (ErrorCode::NotLeaderOrFollower, ErrorCode::NotCoordinator),
            (ErrorCode::LeaderNotAvailable, ErrorCode::RequestTimedOut),
            (ErrorCode::KafkaStorageError, ErrorCode::RequestTimedOut),
            (ErrorCode::OffsetOutOfRange, ErrorCode::OffsetOutOfRange),
        ] {
            let bridge = Arc::new(Behind {
                inner: MemoryBridge::with_topics(["events"]),
                pause: Duration::ZERO,
                bounds: Some(code),
            });
            let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
            let (addr, _stop) = start_groups(bridge, Some(store)).await;
            let body = offset_commit_body(7, "g", -1, "", "events", 0, 0, None);
            let reply = call(addr, 8, 7, 1, &body).await.unwrap();
            assert_eq!(
                read_offset_commit(&reply, 7),
                vec![(0, told.as_i16())],
                "{code:?}"
            );
        }
    }

    /// A topic the bridge knows but cannot vouch for keeps the bridge's code
    /// in Metadata (review): fenced is not absent.
    #[tokio::test]
    async fn metadata_keeps_a_transient_bridge_error_instead_of_calling_the_topic_unknown() {
        let (addr, _stop) = start(Arc::new(Behind {
            inner: MemoryBridge::with_topics(["events"]),
            pause: Duration::ZERO,
            bounds: Some(ErrorCode::NotLeaderOrFollower),
        }))
        .await;
        let mut body = Encoder::new();
        body.array_len(1);
        body.string("events");
        body.bool(true);
        let reply = call(addr, 3, 4, 2, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        d.array_len("brokers").unwrap();
        d.i32("node").unwrap();
        d.string("host").unwrap();
        d.i32("port").unwrap();
        d.nullable_string("rack").unwrap();
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        d.array_len("topics").unwrap();
        assert_eq!(
            d.i16("error").unwrap(),
            ErrorCode::NotLeaderOrFollower.as_i16()
        );
        assert_eq!(d.string("name").unwrap(), "events");
        d.bool("internal").unwrap();
        assert_eq!(d.array_len("partitions").unwrap(), Some(0));
    }

    pub(super) fn request(key: i16, version: i16, correlation: i32, body: &[u8]) -> Vec<u8> {
        let mut e = Encoder::new();
        e.i16(key);
        e.i16(version);
        e.i32(correlation);
        e.nullable_string(Some("test-client"));
        e.raw(body);
        frame(e.as_slice())
    }

    /// Send one request; `None` when the gateway closed the connection
    /// instead of answering.
    pub(super) async fn exchange(socket: &mut TcpStream, bytes: &[u8]) -> Option<Vec<u8>> {
        socket.write_all(bytes).await.unwrap();
        let len = socket.read_i32().await.ok()?;
        let mut body = vec![0_u8; len as usize];
        socket.read_exact(&mut body).await.ok()?;
        Some(body)
    }

    async fn call(
        addr: SocketAddr,
        key: i16,
        version: i16,
        correlation: i32,
        body: &[u8],
    ) -> Option<Vec<u8>> {
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let reply = exchange(&mut socket, &request(key, version, correlation, body)).await?;
        let mut d = Decoder::new(&reply);
        assert_eq!(d.i32("correlation").unwrap(), correlation);
        Some(reply[4..].to_vec())
    }

    pub(super) fn batch_bytes(values: &[&str], headers: bool) -> Vec<u8> {
        let records: Vec<Record> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Record {
                offset: i as i64,
                timestamp_millis: 1_700_000_000_000 + i as i64,
                key: None,
                value: Some(v.as_bytes().to_vec()),
                headers: if headers {
                    vec![("h".to_owned(), Some(b"v".to_vec()))]
                } else {
                    Vec::new()
                },
            })
            .collect();
        RecordBatch::encode(0, -1, -1, -1, &records)
    }

    /// A batch as an idempotent producer sends it: its id, epoch and base
    /// sequence in the batch header.
    pub(super) fn sequenced_batch_bytes(
        values: &[&str],
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
    ) -> Vec<u8> {
        let records: Vec<Record> = values
            .iter()
            .enumerate()
            .map(|(i, v)| Record {
                offset: i as i64,
                timestamp_millis: 1_700_000_000_000 + i as i64,
                key: None,
                value: Some(v.as_bytes().to_vec()),
                headers: Vec::new(),
            })
            .collect();
        RecordBatch::encode(0, producer_id, producer_epoch, base_sequence, &records)
    }
    fn init_producer_id_body(transactional: Option<&str>) -> Vec<u8> {
        let mut e = Encoder::new();
        e.nullable_string(transactional);
        e.i32(60_000);
        e.into_vec()
    }
    /// (error code, producer id, producer epoch).
    fn read_init_producer_id(reply: &[u8]) -> (i16, i64, i16) {
        let mut d = Decoder::new(reply);
        d.i32("throttle").unwrap();
        let error = d.i16("error").unwrap();
        let producer_id = d.i64("producer_id").unwrap();
        let producer_epoch = d.i16("producer_epoch").unwrap();
        assert!(d.is_empty(), "trailing bytes");
        (error, producer_id, producer_epoch)
    }
    fn produce_body(
        topic: &str,
        partition: i32,
        acks: i16,
        transactional: Option<&str>,
        records: &[u8],
    ) -> Vec<u8> {
        produce_body_within(topic, partition, acks, transactional, records, 1_500)
    }

    /// [`produce_body`] with the client's `timeout_ms` given: for a test
    /// whose request does more work than the 1.5 s default is meant for.
    pub(super) fn produce_body_within(
        topic: &str,
        partition: i32,
        acks: i16,
        transactional: Option<&str>,
        records: &[u8],
        timeout_ms: i32,
    ) -> Vec<u8> {
        let mut e = Encoder::new();
        e.nullable_string(transactional);
        e.i16(acks);
        e.i32(timeout_ms);
        e.array_len(1);
        e.string(topic);
        e.array_len(1);
        e.i32(partition);
        e.nullable_bytes(Some(records));
        e.into_vec()
    }

    /// (error code, base offset, message) of the first partition.
    pub(super) fn read_produce(reply: &[u8], version: i16) -> (i16, i64, Option<String>) {
        let mut d = Decoder::new(reply);
        d.array_len("topics").unwrap();
        d.string("topic").unwrap();
        d.array_len("partitions").unwrap();
        d.i32("index").unwrap();
        let error = d.i16("error").unwrap();
        let base = d.i64("base").unwrap();
        if version >= 2 {
            d.i64("append_time").unwrap();
        }
        if version >= 5 {
            d.i64("log_start").unwrap();
        }
        let message = if version >= 8 {
            d.array_len("record_errors").unwrap();
            d.nullable_string("message").unwrap().map(str::to_owned)
        } else {
            None
        };
        (error, base, message)
    }

    pub(super) fn fetch_body(
        version: i16,
        topic: &str,
        partition: i32,
        offset: i64,
        max_wait_ms: i32,
    ) -> Vec<u8> {
        fetch_body_sized(
            version,
            &[(topic, partition, offset)],
            max_wait_ms,
            1,
            1 << 20,
        )
    }

    fn fetch_body_sized(
        version: i16,
        partitions: &[(&str, i32, i64)],
        max_wait_ms: i32,
        min_bytes: i32,
        max_bytes: i32,
    ) -> Vec<u8> {
        let mut e = Encoder::new();
        e.i32(-1);
        e.i32(max_wait_ms);
        e.i32(min_bytes);
        e.i32(max_bytes);
        e.i8(1); // read_committed: served as the watermark, honestly
        if version >= 7 {
            e.i32(0);
            e.i32(-1);
        }
        e.array_len(partitions.len());
        for (topic, partition, offset) in partitions {
            e.string(topic);
            e.array_len(1);
            e.i32(*partition);
            if version >= 9 {
                e.i32(-1);
            }
            e.i64(*offset);
            if version >= 5 {
                e.i64(0);
            }
            e.i32(1 << 20);
        }
        if version >= 7 {
            e.array_len(0);
        }
        if version >= 11 {
            e.string("");
        }
        e.into_vec()
    }

    /// (error, high watermark, records bytes) of the first partition.
    pub(super) fn read_fetch(reply: &[u8], version: i16) -> (i16, i64, Vec<u8>) {
        read_fetch_all(reply, version).remove(0)
    }

    /// (error, high watermark, records bytes) of every partition, in order.
    fn read_fetch_all(reply: &[u8], version: i16) -> Vec<(i16, i64, Vec<u8>)> {
        let mut d = Decoder::new(reply);
        d.i32("throttle").unwrap();
        if version >= 7 {
            d.i16("error").unwrap();
            d.i32("session").unwrap();
        }
        let mut out = Vec::new();
        let topics = d.array_len("topics").unwrap().unwrap();
        for _ in 0..topics {
            d.string("topic").unwrap();
            let partitions = d.array_len("partitions").unwrap().unwrap();
            for _ in 0..partitions {
                d.i32("index").unwrap();
                let error = d.i16("error").unwrap();
                let hwm = d.i64("hwm").unwrap();
                d.i64("lso").unwrap();
                if version >= 5 {
                    d.i64("log_start").unwrap();
                }
                d.array_len("aborted").unwrap();
                if version >= 11 {
                    d.i32("preferred").unwrap();
                }
                let records = d.nullable_bytes("records").unwrap().unwrap_or(&[]).to_vec();
                out.push((error, hwm, records));
            }
        }
        out
    }

    fn decode_all(mut bytes: &[u8]) -> Vec<RecordBatch> {
        let mut out = Vec::new();
        while !bytes.is_empty() {
            let len = i32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize + 12;
            out.push(RecordBatch::decode(&bytes[..len]).unwrap());
            bytes = &bytes[len..];
        }
        out
    }

    #[tokio::test]
    async fn api_versions_answers_every_version_and_names_the_served_ranges() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        // v3 is flexible and not served: answered anyway, in v0 form, with the
        // error and the ranges, so the client can downgrade.
        let mut refused = Encoder::new();
        refused.i16(18);
        refused.i16(3);
        refused.i32(9);
        refused.nullable_string(Some("c"));
        refused.i8(0); // header v2 tagged fields
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let reply = exchange(&mut socket, &frame(refused.as_slice()))
            .await
            .unwrap();
        let mut d = Decoder::new(&reply);
        assert_eq!(d.i32("correlation").unwrap(), 9);
        assert_eq!(
            d.i16("error").unwrap(),
            ErrorCode::UnsupportedVersion.as_i16()
        );
        assert_eq!(d.array_len("keys").unwrap(), Some(13));

        // v0 on the same connection: served.
        let reply = exchange(&mut socket, &request(18, 0, 10, &[]))
            .await
            .unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("correlation").unwrap();
        assert_eq!(d.i16("error").unwrap(), 0);
    }

    #[tokio::test]
    async fn metadata_names_this_gateway_as_the_leader_of_one_partition_per_topic() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events", "audit"]))).await;
        for version in [1_i16, 8] {
            let mut body = Encoder::new();
            body.i32(-1); // null: every topic
            if version >= 4 {
                body.bool(true);
            }
            if version >= 8 {
                body.bool(false);
                body.bool(false);
            }
            let reply = call(addr, 3, version, 1, body.as_slice()).await.unwrap();
            let mut d = Decoder::new(&reply);
            if version >= 3 {
                d.i32("throttle").unwrap();
            }
            assert_eq!(d.array_len("brokers").unwrap(), Some(1));
            assert_eq!(d.i32("node").unwrap(), 1);
            assert_eq!(d.string("host").unwrap(), "127.0.0.1");
            assert_eq!(d.i32("port").unwrap(), addr.port() as i32);
            d.nullable_string("rack").unwrap();
            if version >= 2 {
                assert_eq!(d.nullable_string("cluster").unwrap(), Some("vtop"));
            }
            assert_eq!(d.i32("controller").unwrap(), 1);
            assert_eq!(d.array_len("topics").unwrap(), Some(2));
            assert_eq!(d.i16("error").unwrap(), 0);
            assert_eq!(d.string("name").unwrap(), "audit", "sorted");
        }
        // A named unknown topic is unknown, never auto-created.
        let mut body = Encoder::new();
        body.array_len(1);
        body.string("nope");
        body.bool(true);
        let reply = call(addr, 3, 4, 2, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        d.array_len("brokers").unwrap();
        d.i32("node").unwrap();
        d.string("host").unwrap();
        d.i32("port").unwrap();
        d.nullable_string("rack").unwrap();
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        d.array_len("topics").unwrap();
        assert_eq!(
            d.i16("error").unwrap(),
            ErrorCode::UnknownTopicOrPartition.as_i16()
        );
        assert_eq!(d.string("name").unwrap(), "nope");
        d.bool("internal").unwrap();
        assert_eq!(d.array_len("partitions").unwrap(), Some(0));
    }

    #[tokio::test]
    async fn produce_fetch_and_list_offsets_round_trip_across_served_versions() {
        let bridge = Arc::new(MemoryBridge::with_topics(["events"]));
        let (addr, _stop) = start(bridge).await;

        let reply = call(
            addr,
            0,
            3,
            1,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a", "b"], false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 3), (0, 0, None));
        let reply = call(
            addr,
            0,
            8,
            2,
            &produce_body("events", 0, 1, None, &batch_bytes(&["c"], false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8), (0, 2, None));

        for version in [4_i16, 7, 11] {
            let reply = call(addr, 1, version, 3, &fetch_body(version, "events", 0, 0, 0))
                .await
                .unwrap();
            let (error, hwm, records) = read_fetch(&reply, version);
            assert_eq!((error, hwm), (0, 3));
            let batches = decode_all(&records);
            assert_eq!(batches.len(), 2);
            let values: Vec<&[u8]> = batches
                .iter()
                .flat_map(|b| b.records.iter())
                .map(|r| r.value.as_deref().unwrap())
                .collect();
            assert_eq!(values, vec![b"a".as_slice(), b"b", b"c"]);
            assert_eq!(batches[1].base_offset, 2);
        }

        for version in [1_i16, 5] {
            let mut body = Encoder::new();
            body.i32(-1);
            if version >= 2 {
                body.i8(0);
            }
            body.array_len(1);
            body.string("events");
            body.array_len(1);
            body.i32(0);
            if version >= 4 {
                body.i32(-1);
            }
            body.i64(TIMESTAMP_LATEST);
            let reply = call(addr, 2, version, 4, body.as_slice()).await.unwrap();
            let mut d = Decoder::new(&reply);
            if version >= 2 {
                d.i32("throttle").unwrap();
            }
            d.array_len("topics").unwrap();
            d.string("topic").unwrap();
            d.array_len("partitions").unwrap();
            d.i32("index").unwrap();
            assert_eq!(d.i16("error").unwrap(), 0);
            d.i64("timestamp").unwrap();
            assert_eq!(d.i64("offset").unwrap(), 3, "LATEST is the next offset");
        }
    }

    /// A RECORDS field holding two batches appends both (review): the
    /// decoder's stop at the first declared length is not the set's end.
    /// InitProducerId (#457) mints a distinct, increasing id per call with
    /// epoch zero, in v0 and v1; a transactional id is refused by name; the
    /// flexible v2 is outside the served range and closed at the header.
    #[tokio::test]
    async fn init_producer_id_mints_distinct_ids_and_refuses_a_transactional_one() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let mut minted = Vec::new();
        for version in [0, 1] {
            let reply = call(addr, 22, version, 1, &init_producer_id_body(None))
                .await
                .unwrap();
            let (error, producer_id, producer_epoch) = read_init_producer_id(&reply);
            assert_eq!((error, producer_epoch), (0, 0));
            assert!(producer_id > 0);
            minted.push(producer_id);
        }
        assert!(minted[1] > minted[0], "distinct, increasing: {minted:?}");
        assert_eq!(
            minted[0] & 0xff,
            minted[1] & 0xff,
            "the low byte is this gateway's node id, on every mint"
        );
        assert!(
            minted[1] >> 8 > minted[0] >> 8,
            "the microseconds above it increase"
        );
        // A node id that does not fit the byte is not truncated into another
        // gateway's: it cannot mint, and says so.
        let (wide, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
            c.node_id = 257;
        })
        .await;
        let reply = call(wide, 22, 1, 4, &init_producer_id_body(None))
            .await
            .unwrap();
        assert_eq!(
            read_init_producer_id(&reply),
            (ErrorCode::UnsupportedForMessageFormat.as_i16(), -1, -1)
        );
        let reply = call(addr, 22, 1, 2, &init_producer_id_body(Some("tx-1")))
            .await
            .unwrap();
        assert_eq!(
            read_init_producer_id(&reply),
            (ErrorCode::UnsupportedForMessageFormat.as_i16(), -1, -1)
        );
        // v2 is flexible: refused at the header, and the connection closed.
        let mut refused = Encoder::new();
        refused.i16(22);
        refused.i16(2);
        refused.i32(3);
        refused.nullable_string(Some("c"));
        refused.i8(0);
        let mut socket = TcpStream::connect(addr).await.unwrap();
        assert!(exchange(&mut socket, &frame(refused.as_slice()))
            .await
            .is_none());
    }

    /// The acceptance (#457): an idempotent producer's retried batch appends
    /// once. Through the wire: the same bytes twice are one append and the
    /// same base offset; the next sequence appends; a gap, a mixed set, a
    /// non-contiguous set and a bad epoch are refused by the code a client
    /// acts on, and append nothing.
    #[tokio::test]
    async fn an_idempotent_retry_is_acknowledged_once_with_its_original_offset() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let produce = |correlation: i32, set: Vec<u8>| async move {
            let reply = call(
                addr,
                0,
                8,
                correlation,
                &produce_body("events", 0, -1, None, &set),
            )
            .await
            .unwrap();
            read_produce(&reply, 8)
        };
        let watermark = || async move {
            let reply = call(addr, 1, 4, 99, &fetch_body(4, "events", 0, 0, 0))
                .await
                .unwrap();
            read_fetch(&reply, 4).1
        };
        let first = sequenced_batch_bytes(&["a", "b"], 7, 0, 0);
        assert_eq!(produce(1, first.clone()).await, (0, 0, None));
        assert_eq!(produce(2, first.clone()).await, (0, 0, None), "the retry");
        assert_eq!(watermark().await, 2, "appended once");
        assert_eq!(
            produce(3, sequenced_batch_bytes(&["c"], 7, 0, 2)).await,
            (0, 2, None)
        );
        let (error, _, message) = produce(4, sequenced_batch_bytes(&["x"], 7, 0, 5)).await;
        assert_eq!(error, ErrorCode::OutOfOrderSequenceNumber.as_i16());
        assert!(message.is_some());
        // Two batches in one set, contiguous: one identity, one append.
        let mut set = sequenced_batch_bytes(&["d"], 7, 0, 3);
        set.extend_from_slice(&sequenced_batch_bytes(&["e"], 7, 0, 4));
        assert_eq!(produce(5, set).await, (0, 3, None));
        assert_eq!(watermark().await, 5);
        // Not contiguous: refused whole.
        let mut set = sequenced_batch_bytes(&["f"], 7, 0, 5);
        set.extend_from_slice(&sequenced_batch_bytes(&["g"], 7, 0, 7));
        let (error, _, message) = produce(6, set).await;
        assert_eq!(error, ErrorCode::OutOfOrderSequenceNumber.as_i16());
        assert!(message.unwrap().contains("batch 1 starts at sequence 7"));
        // Mixed with a batch naming no producer: refused whole.
        let mut set = sequenced_batch_bytes(&["f"], 7, 0, 5);
        set.extend_from_slice(&batch_bytes(&["g"], false));
        let (error, _, message) = produce(7, set).await;
        assert_eq!(error, ErrorCode::InvalidRecord.as_i16());
        assert!(message.unwrap().contains("one set, one producer"));
        let (error, _, _) = produce(8, sequenced_batch_bytes(&["f"], 7, -1, 5)).await;
        assert_eq!(error, ErrorCode::InvalidProducerEpoch.as_i16());
        let (error, _, message) = produce(10, sequenced_batch_bytes(&["f"], -2, -1, -1)).await;
        assert_eq!(
            error,
            ErrorCode::InvalidRecord.as_i16(),
            "-2 is nobody's producer id"
        );
        assert!(message.unwrap().contains("neither -1"));
        assert_eq!(watermark().await, 5, "every refusal appended nothing");
        // A set naming no producer is the shared path, unchanged.
        assert_eq!(produce(9, batch_bytes(&["h"], false)).await, (0, 5, None));
    }

    /// A set behind a timed-out one waits for it and lands after (review):
    /// the first set's append outlives the gateway's produce cap, the client
    /// is told it timed out, and its next set arrives while the first is
    /// still appending. Its place in line was taken in request order, so it
    /// waits for the first set to land and then lands at the offset after it
    /// — never before it, where its sequence would be a gap. The wait is
    /// short of the second set's own deadline here; a client whose wait is
    /// not retries, and the retry meets the same order.
    #[tokio::test]
    async fn a_set_behind_a_timed_out_one_waits_for_it_and_lands_after() {
        let bridge = Arc::new(SlowProduce {
            inner: MemoryBridge::with_topics(["events"]),
            pause: Duration::from_millis(600),
            slept: Default::default(),
        });
        let (addr, _stop) = start_with(bridge, |c| {
            c.max_produce_wait = Duration::from_millis(400);
        })
        .await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let first = produce_body(
            "events",
            0,
            -1,
            None,
            &sequenced_batch_bytes(&["a", "b"], 7, 0, 0),
        );
        let reply = exchange(&mut socket, &request(0, 8, 1, &first))
            .await
            .unwrap();
        assert_eq!(
            read_produce(&reply[4..], 8).0,
            ErrorCode::RequestTimedOut.as_i16(),
            "the first set outlives the cap"
        );
        let started = tokio::time::Instant::now();
        let second = produce_body(
            "events",
            0,
            -1,
            None,
            &sequenced_batch_bytes(&["c"], 7, 0, 2),
        );
        let reply = exchange(&mut socket, &request(0, 8, 2, &second))
            .await
            .unwrap();
        let (error, base, _) = read_produce(&reply[4..], 8);
        assert_eq!(
            (error, base),
            (0, 2),
            "landed after the first set, not before it"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "it waited for the first set's append to finish"
        );
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 3, "three records, in order");
    }

    // ---- the group protocol on the wire (#457 slice 2) ----
    async fn start_groups(
        bridge: Arc<dyn Bridge>,
        store: Option<Arc<dyn OffsetStore>>,
    ) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
        start_groups_tuned(bridge, store, |_| {}).await
    }
    async fn start_groups_tuned(
        bridge: Arc<dyn Bridge>,
        store: Option<Arc<dyn OffsetStore>>,
        tune: impl FnOnce(&mut GatewayConfig),
    ) -> (SocketAddr, tokio::sync::watch::Sender<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let mut config = GatewayConfig {
            advertised_port: addr.port() as i32,
            groups: GroupConfig {
                initial_rebalance_delay: Duration::from_millis(50),
                ..GroupConfig::default()
            },
            ..GatewayConfig::default()
        };
        tune(&mut config);
        let mut gateway = Gateway::new(bridge, config);
        if let Some(store) = store {
            gateway = gateway.with_offsets(store);
        }
        tokio::spawn(gateway.serve(listener, rx));
        (addr, tx)
    }
    fn find_coordinator_body(version: i16, key: &str, key_type: i8) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(key);
        if version >= 1 {
            e.i8(key_type);
        }
        e.into_vec()
    }
    /// (error, node id, host, port)
    fn read_find_coordinator(reply: &[u8], version: i16) -> (i16, i32, String, i32) {
        let mut d = Decoder::new(reply);
        if version >= 1 {
            d.i32("throttle").unwrap();
        }
        let error = d.i16("error").unwrap();
        if version >= 1 {
            d.nullable_string("message").unwrap();
        }
        let node = d.i32("node").unwrap();
        let host = d.string("host").unwrap().to_owned();
        let port = d.i32("port").unwrap();
        assert!(d.is_empty());
        (error, node, host, port)
    }
    fn join_body(version: i16, group: &str, member: &str, protocols: &[(&str, &[u8])]) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.i32(10_000);
        if version >= 1 {
            e.i32(10_000);
        }
        e.string(member);
        if version >= 5 {
            e.nullable_string(None);
        }
        e.string("consumer");
        e.array_len(protocols.len());
        for (name, metadata) in protocols {
            e.string(name);
            e.nullable_bytes(Some(metadata));
        }
        e.into_vec()
    }
    struct JoinRead {
        error: i16,
        generation: i32,
        protocol: String,
        leader: String,
        member_id: String,
        members: Vec<(String, Vec<u8>)>,
    }
    fn read_join(reply: &[u8], version: i16) -> JoinRead {
        let mut d = Decoder::new(reply);
        if version >= 2 {
            d.i32("throttle").unwrap();
        }
        let error = d.i16("error").unwrap();
        let generation = d.i32("generation").unwrap();
        let protocol = d.string("protocol").unwrap().to_owned();
        let leader = d.string("leader").unwrap().to_owned();
        let member_id = d.string("member").unwrap().to_owned();
        let count = d.array_len("members").unwrap().unwrap_or(0);
        let mut members = Vec::new();
        for _ in 0..count {
            let id = d.string("id").unwrap().to_owned();
            if version >= 5 {
                d.nullable_string("instance").unwrap();
            }
            let metadata = d
                .nullable_bytes("metadata")
                .unwrap()
                .unwrap_or_default()
                .to_vec();
            members.push((id, metadata));
        }
        assert!(d.is_empty(), "trailing bytes");
        JoinRead {
            error,
            generation,
            protocol,
            leader,
            member_id,
            members,
        }
    }
    fn sync_body(
        version: i16,
        group: &str,
        generation: i32,
        member: &str,
        assignments: &[(&str, &[u8])],
    ) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.i32(generation);
        e.string(member);
        if version >= 3 {
            e.nullable_string(None);
        }
        e.array_len(assignments.len());
        for (member, assignment) in assignments {
            e.string(member);
            e.nullable_bytes(Some(assignment));
        }
        e.into_vec()
    }
    fn read_sync(reply: &[u8], version: i16) -> (i16, Vec<u8>) {
        let mut d = Decoder::new(reply);
        if version >= 1 {
            d.i32("throttle").unwrap();
        }
        let error = d.i16("error").unwrap();
        let assignment = d
            .nullable_bytes("assignment")
            .unwrap()
            .unwrap_or_default()
            .to_vec();
        assert!(d.is_empty());
        (error, assignment)
    }
    fn heartbeat_body(version: i16, group: &str, generation: i32, member: &str) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.i32(generation);
        e.string(member);
        if version >= 3 {
            e.nullable_string(None);
        }
        e.into_vec()
    }
    fn leave_body(group: &str, member: &str) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.string(member);
        e.into_vec()
    }
    fn read_error_only(reply: &[u8], version: i16) -> i16 {
        let mut d = Decoder::new(reply);
        if version >= 1 {
            d.i32("throttle").unwrap();
        }
        let error = d.i16("error").unwrap();
        assert!(d.is_empty());
        error
    }
    /// A `ConsumerProtocolAssignment` as a leader's assignor writes it.
    fn consumer_assignment(topic: &str, partitions: &[i32]) -> Vec<u8> {
        let mut e = Encoder::new();
        e.i16(0);
        e.array_len(1);
        e.string(topic);
        e.array_len(partitions.len());
        for p in partitions {
            e.i32(*p);
        }
        e.nullable_bytes(None);
        e.into_vec()
    }
    #[allow(clippy::too_many_arguments)]
    fn offset_commit_body(
        version: i16,
        group: &str,
        generation: i32,
        member: &str,
        topic: &str,
        partition: i32,
        offset: i64,
        metadata: Option<&str>,
    ) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.i32(generation);
        e.string(member);
        if version >= 7 {
            e.nullable_string(None);
        }
        e.array_len(1);
        e.string(topic);
        e.array_len(1);
        e.i32(partition);
        e.i64(offset);
        if version >= 6 {
            e.i32(-1);
        }
        e.nullable_string(metadata);
        e.into_vec()
    }
    /// A commit of partition 0 of several topics, v7.
    fn offset_commit_many_body(group: &str, topics: &[(&str, i64)]) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        e.i32(-1);
        e.string("");
        e.nullable_string(None);
        e.array_len(topics.len());
        for (topic, offset) in topics {
            e.string(topic);
            e.array_len(1);
            e.i32(0);
            e.i64(*offset);
            e.i32(-1);
            e.nullable_string(None);
        }
        e.into_vec()
    }
    fn read_offset_commit(reply: &[u8], version: i16) -> Vec<(i32, i16)> {
        let mut d = Decoder::new(reply);
        if version >= 3 {
            d.i32("throttle").unwrap();
        }
        let topics = d.array_len("topics").unwrap().unwrap_or(0);
        let mut out = Vec::new();
        for _ in 0..topics {
            d.string("name").unwrap();
            let partitions = d.array_len("partitions").unwrap().unwrap_or(0);
            for _ in 0..partitions {
                out.push((d.i32("partition").unwrap(), d.i16("error").unwrap()));
            }
        }
        assert!(d.is_empty());
        out
    }
    fn offset_fetch_body(version: i16, group: &str, topics: Option<&[(&str, &[i32])]>) -> Vec<u8> {
        let mut e = Encoder::new();
        e.string(group);
        match topics {
            None => {
                assert!(version >= 2, "a null topic list is v2+");
                e.i32(-1);
            }
            Some(topics) => {
                e.array_len(topics.len());
                for (name, partitions) in topics {
                    e.string(name);
                    e.array_len(partitions.len());
                    for p in *partitions {
                        e.i32(*p);
                    }
                }
            }
        }
        e.into_vec()
    }
    type FetchedOffsets = Vec<(String, Vec<(i32, i64, Option<String>, i16)>)>;
    /// (group-level error, topics with (partition, offset, metadata, error))
    fn read_offset_fetch(reply: &[u8], version: i16) -> (i16, FetchedOffsets) {
        let mut d = Decoder::new(reply);
        if version >= 3 {
            d.i32("throttle").unwrap();
        }
        let count = d.array_len("topics").unwrap().unwrap_or(0);
        let mut topics = Vec::new();
        for _ in 0..count {
            let name = d.string("name").unwrap().to_owned();
            let partitions = d.array_len("partitions").unwrap().unwrap_or(0);
            let mut out = Vec::new();
            for _ in 0..partitions {
                let partition = d.i32("partition").unwrap();
                let offset = d.i64("offset").unwrap();
                if version >= 5 {
                    d.i32("epoch").unwrap();
                }
                let metadata = d.nullable_string("metadata").unwrap().map(str::to_owned);
                let error = d.i16("error").unwrap();
                out.push((partition, offset, metadata, error));
            }
            topics.push((name, out));
        }
        let error = if version >= 2 {
            d.i16("error").unwrap()
        } else {
            0
        };
        assert!(d.is_empty());
        (error, topics)
    }

    /// FindCoordinator names this gateway for every group, at every served
    /// version; a transaction key and an empty key are refused by name.
    #[tokio::test]
    async fn find_coordinator_names_this_gateway_for_every_group() {
        let (addr, _stop) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        for version in [0, 1, 2] {
            let reply = call(
                addr,
                10,
                version,
                1,
                &find_coordinator_body(version, "g", 0),
            )
            .await
            .unwrap();
            let (error, node, host, port) = read_find_coordinator(&reply, version);
            assert_eq!((error, node), (0, 1), "v{version}");
            assert_eq!((host.as_str(), port), ("127.0.0.1", i32::from(addr.port())));
        }
        let reply = call(addr, 10, 2, 2, &find_coordinator_body(2, "tx", 1))
            .await
            .unwrap();
        assert_eq!(
            read_find_coordinator(&reply, 2).0,
            ErrorCode::UnsupportedForMessageFormat.as_i16()
        );
        let reply = call(addr, 10, 1, 3, &find_coordinator_body(1, "", 0))
            .await
            .unwrap();
        assert_eq!(
            read_find_coordinator(&reply, 1).0,
            ErrorCode::InvalidGroupId.as_i16()
        );
        // v3 is flexible: outside the served range, closed at the header.
        let mut refused = Encoder::new();
        refused.i16(10);
        refused.i16(3);
        refused.i32(4);
        refused.nullable_string(Some("c"));
        refused.i8(0);
        let mut socket = TcpStream::connect(addr).await.unwrap();
        assert!(exchange(&mut socket, &frame(refused.as_slice()))
            .await
            .is_none());
    }

    /// One member over the wire: a v5 join without an id is told to come back
    /// with one; the rejoin completes with the member as leader at
    /// generation 1 and its own metadata in the member list; its sync hands
    /// back the assignment it wrote; heartbeats at the generation are fine, a
    /// stale generation is illegal, a stranger is unknown; a leave ends it.
    #[tokio::test]
    async fn a_group_forms_syncs_heartbeats_and_leaves_over_the_wire() {
        let (addr, _stop) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        let protocols: &[(&str, &[u8])] = &[("range", b"sub-events")];
        let reply = exchange(
            &mut socket,
            &request(11, 4, 1, &join_body(4, "g", "", protocols)),
        )
        .await
        .unwrap();
        let first = read_join(&reply[4..], 4);
        assert_eq!(first.error, ErrorCode::MemberIdRequired.as_i16());
        assert!(
            first.member_id.starts_with("test-client-"),
            "{}",
            first.member_id
        );
        let id = first.member_id;
        let reply = exchange(
            &mut socket,
            &request(11, 4, 2, &join_body(4, "g", &id, protocols)),
        )
        .await
        .unwrap();
        let joined = read_join(&reply[4..], 4);
        assert_eq!((joined.error, joined.generation), (0, 1));
        assert_eq!(
            (joined.leader.as_str(), joined.member_id.as_str()),
            (id.as_str(), id.as_str())
        );
        assert_eq!(joined.protocol, "range");
        assert_eq!(joined.members, vec![(id.clone(), b"sub-events".to_vec())]);
        let assignment = consumer_assignment("events", &[0]);
        let reply = exchange(
            &mut socket,
            &request(14, 2, 3, &sync_body(2, "g", 1, &id, &[(&id, &assignment)])),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply[4..], 2), (0, assignment.clone()));
        let reply = exchange(
            &mut socket,
            &request(12, 2, 4, &heartbeat_body(2, "g", 1, &id)),
        )
        .await
        .unwrap();
        assert_eq!(read_error_only(&reply[4..], 2), 0);
        let reply = exchange(
            &mut socket,
            &request(12, 0, 5, &heartbeat_body(0, "g", 0, &id)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_error_only(&reply[4..], 0),
            ErrorCode::IllegalGeneration.as_i16()
        );
        let reply = exchange(
            &mut socket,
            &request(12, 1, 6, &heartbeat_body(1, "g", 1, "nobody")),
        )
        .await
        .unwrap();
        assert_eq!(
            read_error_only(&reply[4..], 1),
            ErrorCode::UnknownMemberId.as_i16()
        );
        let reply = exchange(&mut socket, &request(13, 1, 7, &leave_body("g", &id)))
            .await
            .unwrap();
        assert_eq!(read_error_only(&reply[4..], 1), 0);
        let reply = exchange(
            &mut socket,
            &request(12, 2, 8, &heartbeat_body(2, "g", 1, &id)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_error_only(&reply[4..], 2),
            ErrorCode::UnknownMemberId.as_i16(),
            "gone"
        );
    }

    /// Two members of one group over one partition (the acceptance's shape,
    /// on one range): both join one generation, the leader sees both, the
    /// follower's sync is parked until the leader's, the assignor gives the
    /// one partition to one member and none to the other; the leader leaves,
    /// the follower's heartbeat says rebalance, its rejoin leads generation
    /// 2, and an assignment naming a partition this gateway does not serve is
    /// refused.
    #[tokio::test]
    async fn two_members_one_partition_and_the_assignor_gives_it_to_one() {
        let (addr, _stop) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
        let mut a = TcpStream::connect(addr).await.unwrap();
        let mut b = TcpStream::connect(addr).await.unwrap();
        let join_a = request(11, 2, 1, &join_body(2, "g", "", protocols));
        let join_b = request(11, 2, 2, &join_body(2, "g", "", protocols));
        let (ra, rb) = tokio::join!(exchange(&mut a, &join_a), async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            exchange(&mut b, &join_b).await
        });
        let ja = read_join(&ra.unwrap()[4..], 2);
        let jb = read_join(&rb.unwrap()[4..], 2);
        assert_eq!(
            (ja.error, jb.error, ja.generation, jb.generation),
            (0, 0, 1, 1)
        );
        assert_eq!(ja.leader, jb.leader);
        let (leader, follower, mut ls, mut fs) = if ja.leader == ja.member_id {
            (ja, jb, a, b)
        } else {
            (jb, ja, b, a)
        };
        assert_eq!(leader.members.len(), 2);
        assert!(follower.members.is_empty());
        let p0 = consumer_assignment("events", &[0]);
        let follower_sync = request(14, 1, 3, &sync_body(1, "g", 1, &follower.member_id, &[]));
        let leader_sync = request(
            14,
            1,
            4,
            &sync_body(
                1,
                "g",
                1,
                &leader.member_id,
                &[(&leader.member_id, &p0), (&follower.member_id, &[])],
            ),
        );
        let (rf, rl) = tokio::join!(exchange(&mut fs, &follower_sync), async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            exchange(&mut ls, &leader_sync).await
        });
        assert_eq!(
            read_sync(&rl.unwrap()[4..], 1),
            (0, p0.clone()),
            "the leader has the partition"
        );
        assert_eq!(
            read_sync(&rf.unwrap()[4..], 1),
            (0, Vec::new()),
            "the follower has none"
        );
        let reply = exchange(
            &mut fs,
            &request(12, 1, 5, &heartbeat_body(1, "g", 1, &follower.member_id)),
        )
        .await
        .unwrap();
        assert_eq!(read_error_only(&reply[4..], 1), 0);
        // The leader leaves; the follower must rejoin, and leads.
        let reply = exchange(
            &mut ls,
            &request(13, 1, 6, &leave_body("g", &leader.member_id)),
        )
        .await
        .unwrap();
        assert_eq!(read_error_only(&reply[4..], 1), 0);
        let reply = exchange(
            &mut fs,
            &request(12, 1, 7, &heartbeat_body(1, "g", 1, &follower.member_id)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_error_only(&reply[4..], 1),
            ErrorCode::RebalanceInProgress.as_i16()
        );
        let reply = exchange(
            &mut fs,
            &request(11, 2, 8, &join_body(2, "g", &follower.member_id, protocols)),
        )
        .await
        .unwrap();
        let again = read_join(&reply[4..], 2);
        assert_eq!((again.error, again.generation), (0, 2));
        assert_eq!(again.leader, follower.member_id);
        // A partition this gateway does not serve: refused, and the round the
        // assignment was for is over (review) — the leader rejoins and
        // assigns again in the generation that follows.
        let p5 = consumer_assignment("events", &[5]);
        let reply = exchange(
            &mut fs,
            &request(
                14,
                1,
                9,
                &sync_body(
                    1,
                    "g",
                    2,
                    &follower.member_id,
                    &[(&follower.member_id, &p5)],
                ),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            read_sync(&reply[4..], 1).0,
            ErrorCode::InconsistentGroupProtocol.as_i16()
        );
        let reply = exchange(
            &mut fs,
            &request(
                14,
                1,
                10,
                &sync_body(
                    1,
                    "g",
                    2,
                    &follower.member_id,
                    &[(&follower.member_id, &p0)],
                ),
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            read_sync(&reply[4..], 1).0,
            ErrorCode::RebalanceInProgress.as_i16(),
            "the round the refused assignment was for is over"
        );
        let reply = exchange(
            &mut fs,
            &request(
                11,
                2,
                11,
                &join_body(2, "g", &follower.member_id, protocols),
            ),
        )
        .await
        .unwrap();
        let third = read_join(&reply[4..], 2);
        assert_eq!((third.error, third.generation), (0, 3));
        let reply = exchange(
            &mut fs,
            &request(
                14,
                1,
                12,
                &sync_body(
                    1,
                    "g",
                    3,
                    &follower.member_id,
                    &[(&follower.member_id, &p0)],
                ),
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply[4..], 1), (0, p0));
    }

    /// A bridge whose topic list parks once armed, so a test can hold an
    /// OffsetCommit between its membership check and its store write.
    struct ParkedTopics {
        inner: MemoryBridge,
        entered: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<()>>>,
        release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl Bridge for ParkedTopics {
        fn topics(&self) -> Vec<String> {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                let release = self.release.lock().unwrap().take().unwrap();
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            self.inner.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<crate::bridge::Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.inner.produce(topic, batches, sequenced)
        }
        fn fetch(
            &self,
            topic: &str,
            offset: i64,
            max_bytes: usize,
        ) -> Result<crate::bridge::Fetched, ErrorCode> {
            self.inner.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.inner.bounds(topic)
        }
    }

    /// A demotion's quiesce covers the whole validated OffsetCommit, not only
    /// the bridge and store calls it hands out (#751, review). Between the
    /// membership check and the store write a commit awaits work that ends
    /// before it resumes; a quiesce that returned in that gap would let the
    /// next promotion install its store first, and the commit, judged by a
    /// coordinator since forgotten, would be written through it. Here the
    /// commit is held in that stretch while a quiesce starts: when the
    /// quiesce returns, the write has already reached the store. Red when
    /// the commit is not counted as a job of its own: the quiesce then ends
    /// with the topic list, before the commit resumes.
    #[tokio::test]
    async fn a_quiesce_waits_for_the_whole_validated_offset_commit() {
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let bridge = Arc::new(ParkedTopics {
            inner: MemoryBridge::with_topics(["events"]),
            entered: std::sync::Mutex::new(Some(entered_tx)),
            release: std::sync::Mutex::new(Some(release_rx)),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let gateway = Gateway::new(
            bridge,
            GatewayConfig {
                advertised_port: addr.port() as i32,
                ..GatewayConfig::default()
            },
        )
        .with_offsets(Arc::clone(&store) as Arc<dyn OffsetStore>);
        let handle = gateway.handle();
        let (_stop, rx) = tokio::sync::watch::channel(false);
        tokio::spawn(gateway.serve(listener, rx));

        let commit = tokio::spawn(async move {
            call(
                addr,
                8,
                7,
                1,
                &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
            )
            .await
            .unwrap()
        });
        // The commit has passed its membership check and is listing topics.
        entered_rx.recv().await.unwrap();
        let quiesce = tokio::spawn(async move { handle.quiesce(|_| {}).await });
        tokio::task::yield_now().await;
        release_tx.send(()).unwrap();
        quiesce.await.unwrap();
        assert_eq!(
            store.fetch("g", "events", 0).await,
            Ok(Some(Committed {
                offset: 0,
                metadata: None
            })),
            "the quiesce returned before the validated commit reached its store"
        );
        assert_eq!(read_offset_commit(&commit.await.unwrap(), 7), vec![(0, 0)]);
    }

    /// Committed offsets live in the store: a commit is read back, survives a
    /// gateway rebuilt over the same store, is judged by name per partition
    /// and by membership; without a store, a commit is refused by name and a
    /// fetch says nothing is committed — which is true.
    #[tokio::test]
    async fn offsets_live_in_the_store_and_are_refused_by_name_without_one() {
        let store: Arc<dyn OffsetStore> = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let bridge = Arc::new(MemoryBridge::with_topics(["events", "audit"]));
        let (addr, _stop) = start_groups(bridge.clone(), Some(Arc::clone(&store))).await;
        // Fifty records, so a commit up to 50 is a position that exists.
        let values: Vec<String> = (0..50).map(|i| format!("v{i}")).collect();
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let reply = call(
            addr,
            0,
            8,
            100,
            &produce_body("events", 0, -1, None, &batch_bytes(&refs, false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0);
        // Past the watermark is not a position (review, #468); the watermark
        // itself — the next offset to consume — is.
        let reply = call(
            addr,
            8,
            7,
            101,
            &offset_commit_body(7, "g", -1, "", "events", 0, 51, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::OffsetOutOfRange.as_i16())]
        );
        let reply = call(
            addr,
            8,
            7,
            102,
            &offset_commit_body(7, "g", -1, "", "events", 0, 50, None),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, 0)]);
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 42, Some("m")),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, 0)]);
        let reply = call(
            addr,
            9,
            5,
            2,
            &offset_fetch_body(5, "g", Some(&[("events", &[0, 3])])),
        )
        .await
        .unwrap();
        let (error, topics) = read_offset_fetch(&reply, 5);
        assert_eq!(error, 0);
        assert_eq!(
            topics,
            vec![(
                "events".to_owned(),
                vec![(0, 42, Some("m".to_owned()), 0), (3, -1, None, 0)]
            )]
        );
        // A null topic list at v2+: what the group COMMITTED — events, not
        // the served-but-uncommitted audit.
        let reply = call(addr, 9, 2, 3, &offset_fetch_body(2, "g", None))
            .await
            .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 2).1,
            vec![("events".to_owned(), vec![(0, 42, Some("m".to_owned()), 0)])]
        );
        // A gateway that no longer serves the topic still answers a
        // null-topic fetch with what the group committed there.
        let (moved, _stop5) = start_groups(
            Arc::new(MemoryBridge::with_topics(["other"])),
            Some(Arc::clone(&store)),
        )
        .await;
        let reply = call(moved, 9, 2, 13, &offset_fetch_body(2, "g", None))
            .await
            .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 2).1,
            vec![("events".to_owned(), vec![(0, 42, Some("m".to_owned()), 0)])]
        );
        // A negative offset is not a position: refused, nothing stored.
        let reply = call(
            addr,
            8,
            7,
            12,
            &offset_commit_body(7, "g", -1, "", "events", 0, -5, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::OffsetOutOfRange.as_i16())]
        );
        // An empty group id commits nothing, even as a simple consumer.
        let reply = call(
            addr,
            8,
            7,
            11,
            &offset_commit_body(7, "", -1, "", "events", 0, 1, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::InvalidGroupId.as_i16())]
        );
        // Metadata over the cap; a membership the group does not know.
        let long = "x".repeat(MAX_OFFSET_METADATA_BYTES + 1);
        let reply = call(
            addr,
            8,
            7,
            4,
            &offset_commit_body(7, "g", -1, "", "events", 0, 43, Some(&long)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::OffsetMetadataTooLarge.as_i16())]
        );
        let reply = call(
            addr,
            8,
            7,
            5,
            &offset_commit_body(7, "g", 7, "someone", "events", 0, 43, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::IllegalGeneration.as_i16())]
        );
        // A gateway rebuilt over the same store: the offset is the store's.
        let (again, _stop2) = start_groups(bridge, Some(store)).await;
        let reply = call(
            again,
            9,
            1,
            6,
            &offset_fetch_body(1, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_fetch(&reply, 1).1[0].1[0].1, 42);
        // No store: a commit is refused by name, a fetch has nothing.
        let (bare, _stop3) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        let reply = call(
            bare,
            8,
            7,
            7,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::InvalidRequest.as_i16())]
        );
        let reply = call(
            bare,
            9,
            5,
            8,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("events".to_owned(), vec![(0, -1, None, 0)])])
        );
    }

    /// A bridge whose watermark lookup stalls: the commit is
    /// `REQUEST_TIMED_OUT` at the cap (review), not held for as long as the
    /// bridge takes — and the lookups it counts are ONE (review): once the
    /// deadline has passed, no further blocking task is spawned.
    struct StalledWatermarkBridge(MemoryBridge, std::sync::atomic::AtomicUsize);
    impl Bridge for StalledWatermarkBridge {
        fn topics(&self) -> Vec<String> {
            self.0.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.0.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.0.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            // Far past the cap; short enough that the runtime's shutdown is
            // not held on it for long.
            std::thread::sleep(Duration::from_secs(2));
            self.0.bounds(topic)
        }
    }
    #[tokio::test]
    async fn a_stalled_watermark_lookup_is_timed_out_at_the_cap() {
        let topics: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
        let bridge = Arc::new(StalledWatermarkBridge(
            MemoryBridge::with_topics(topics.clone()),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let (addr, _stop) = start_groups_tuned(
            Arc::clone(&bridge) as Arc<dyn Bridge>,
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
            |c| c.max_offset_wait = Duration::from_millis(100),
        )
        .await;
        let started = tokio::time::Instant::now();
        let named: Vec<(&str, i64)> = topics.iter().map(|t| (t.as_str(), 0)).collect();
        let reply = call(addr, 8, 7, 1, &offset_commit_many_body("g", &named))
            .await
            .unwrap();
        let answers = read_offset_commit(&reply, 7);
        assert_eq!(answers.len(), 10);
        assert!(
            answers
                .iter()
                .all(|(_, error)| *error == ErrorCode::RequestTimedOut.as_i16()),
            "{answers:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "bounded by the cap, not by the bridge"
        );
        assert_eq!(
            bridge.1.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "one lookup ate the deadline; none was spawned after it"
        );
    }

    /// A bridge that counts its enumerations: a SyncGroup of several
    /// assignments is judged against one (review).
    struct CountingTopicsBridge(MemoryBridge, std::sync::atomic::AtomicUsize);
    impl Bridge for CountingTopicsBridge {
        fn topics(&self) -> Vec<String> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.0.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.0.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.0.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.0.bounds(topic)
        }
    }
    #[tokio::test]
    async fn a_sync_group_enumerates_the_topics_once() {
        let bridge = Arc::new(CountingTopicsBridge(
            MemoryBridge::with_topics(["events"]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let (addr, _stop) = start_groups(Arc::clone(&bridge) as Arc<dyn Bridge>, None).await;
        let reply = call(
            addr,
            11,
            2,
            1,
            &join_body(2, "g", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        let joined = read_join(&reply, 2);
        assert_eq!((joined.error, joined.generation), (0, 1));
        let before = bridge.1.load(std::sync::atomic::Ordering::SeqCst);
        let assignment = consumer_assignment("events", &[0]);
        let reply = call(
            addr,
            14,
            1,
            2,
            &sync_body(
                1,
                "g",
                1,
                &joined.member_id,
                &[
                    (joined.member_id.as_str(), assignment.as_slice()),
                    ("someone-else", assignment.as_slice()),
                    ("a-third", assignment.as_slice()),
                ],
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply, 1).0, 0);
        assert_eq!(
            bridge.1.load(std::sync::atomic::Ordering::SeqCst) - before,
            1,
            "three assignments, one enumeration"
        );
    }

    /// A deadline already spent spawns no enumeration (review): the answer
    /// is `REQUEST_TIMED_OUT` and the bridge is not asked.
    #[tokio::test]
    async fn a_spent_deadline_spawns_no_enumeration() {
        let bridge = Arc::new(CountingTopicsBridge(
            MemoryBridge::with_topics(["events"]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let gateway = Gateway::new(
            Arc::clone(&bridge) as Arc<dyn Bridge>,
            GatewayConfig::default(),
        );
        let spent = tokio::time::Instant::now() - Duration::from_millis(1);
        assert_eq!(
            gateway.served_topics(spent).await,
            Err(ErrorCode::RequestTimedOut)
        );
        assert_eq!(bridge.1.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(gateway
            .served_topics(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
            .is_ok());
        assert_eq!(bridge.1.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A SyncGroup is judged on membership before its assignments (review):
    /// a stale generation carrying a malformed assignment is
    /// `ILLEGAL_GENERATION`, a stranger's is `UNKNOWN_MEMBER_ID`, and the
    /// bridge is not asked for either.
    #[tokio::test]
    async fn a_sync_group_is_judged_on_membership_before_its_assignments() {
        let bridge = Arc::new(CountingTopicsBridge(
            MemoryBridge::with_topics(["events"]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let (addr, _stop) = start_groups(Arc::clone(&bridge) as Arc<dyn Bridge>, None).await;
        let reply = call(
            addr,
            11,
            2,
            1,
            &join_body(2, "g", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        let joined = read_join(&reply, 2);
        assert_eq!((joined.error, joined.generation), (0, 1));
        let before = bridge.1.load(std::sync::atomic::Ordering::SeqCst);
        let garbage = b"not an assignment".to_vec();
        let reply = call(
            addr,
            14,
            1,
            2,
            &sync_body(
                1,
                "g",
                7,
                &joined.member_id,
                &[(joined.member_id.as_str(), garbage.as_slice())],
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            read_sync(&reply, 1).0,
            ErrorCode::IllegalGeneration.as_i16()
        );
        let reply = call(
            addr,
            14,
            1,
            3,
            &sync_body(1, "g", 1, "stranger", &[("stranger", garbage.as_slice())]),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply, 1).0, ErrorCode::UnknownMemberId.as_i16());
        assert_eq!(
            bridge.1.load(std::sync::atomic::Ordering::SeqCst),
            before,
            "no enumeration for a member not entitled to assign"
        );
    }

    /// A gateway serves only the partition it leads (#457 slice 3), and its
    /// Metadata names every broker of the topology so a client can reach the
    /// others. A partition another broker leads is `NOT_LEADER_OR_FOLLOWER`,
    /// which a stock client answers by refreshing and going there; a
    /// partition no broker leads is not this topic's at all. With no
    /// topology configured nothing changes: one partition, this gateway's.
    #[tokio::test]
    async fn a_gateway_serves_only_the_partition_it_leads() {
        let topology = vec![
            PartitionLeader {
                index: 0,
                node_id: 7,
                host: "other.example".to_owned(),
                port: 9092,
            },
            PartitionLeader {
                index: 1,
                node_id: 9,
                host: "127.0.0.1".to_owned(),
                port: 0,
            },
        ];
        let (addr, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
            c.node_id = 9;
            c.partition = 1;
            c.partitions = topology.clone();
        })
        .await;
        // Metadata: both brokers, both partitions, each with its own leader.
        let mut body = Encoder::new();
        body.array_len(1);
        body.string("events");
        body.bool(true);
        let reply = call(addr, 3, 4, 1, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        assert_eq!(d.array_len("brokers").unwrap(), Some(2));
        let mut brokers = Vec::new();
        for _ in 0..2 {
            let node = d.i32("node").unwrap();
            let host = d.string("host").unwrap().to_owned();
            let port = d.i32("port").unwrap();
            d.nullable_string("rack").unwrap();
            brokers.push((node, host, port));
        }
        assert_eq!(brokers[0].0, 7);
        assert_eq!(brokers[0].1, "other.example");
        assert_eq!(brokers[1].0, 9);
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        assert_eq!(d.array_len("topics").unwrap(), Some(1));
        assert_eq!(d.i16("topic error").unwrap(), 0);
        assert_eq!(d.string("topic name").unwrap(), "events");
        d.bool("internal").unwrap();
        assert_eq!(d.array_len("partitions").unwrap(), Some(2));
        let mut leaders = Vec::new();
        for _ in 0..2 {
            assert_eq!(d.i16("partition error").unwrap(), 0);
            let index = d.i32("partition index").unwrap();
            let leader = d.i32("leader").unwrap();
            d.array_len("replicas").unwrap();
            d.i32("replica").unwrap();
            d.array_len("isr").unwrap();
            d.i32("isr node").unwrap();
            // offline_replicas is v5+; this reads v4.
            leaders.push((index, leader));
        }
        assert_eq!(
            leaders,
            vec![(0, 7), (1, 9)],
            "each partition names its own leader"
        );
        // Produce: ours is served, another broker's is redirected, and one
        // nobody leads is not this topic's.
        let reply = call(
            addr,
            0,
            8,
            2,
            &produce_body("events", 1, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            0,
            "the partition this gateway leads"
        );
        let reply = call(
            addr,
            0,
            8,
            3,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            ErrorCode::NotLeaderOrFollower.as_i16(),
            "another broker's partition"
        );
        let reply = call(
            addr,
            0,
            8,
            4,
            &produce_body("events", 5, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            ErrorCode::UnknownTopicOrPartition.as_i16(),
            "no broker leads partition 5"
        );
        // Fetch and ListOffsets answer the same way.
        let reply = call(addr, 1, 4, 5, &fetch_body(4, "events", 0, 0, 1_048_576))
            .await
            .unwrap();
        assert_eq!(
            read_fetch(&reply, 4).0,
            ErrorCode::NotLeaderOrFollower.as_i16()
        );
        let reply = call(addr, 1, 4, 6, &fetch_body(4, "events", 1, 0, 1_048_576))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).0, 0);
        // And with no topology at all, the shape every deployment has today.
        let (plain, _stop2) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let reply = call(
            plain,
            0,
            8,
            7,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0, "partition 0 unchanged");
    }

    /// The topology names the partitions of the topics this gateway SERVES,
    /// so it says nothing about a name nobody has (review). Answering
    /// `NOT_LEADER_OR_FOLLOWER` for partition 0 of a topic that does not
    /// exist would send the client to a broker holding the same topology,
    /// which would answer the same way, and the client would loop. And a
    /// client that names one topic many times is answered once for it: each
    /// occurrence would otherwise expand the whole topology behind it.
    #[tokio::test]
    async fn a_partition_of_a_topic_nobody_has_is_unknown_not_elsewhere() {
        let topology = vec![
            PartitionLeader {
                index: 0,
                node_id: 7,
                host: "other.example".to_owned(),
                port: 9092,
            },
            PartitionLeader {
                index: 1,
                node_id: 9,
                host: "127.0.0.1".to_owned(),
                port: 0,
            },
        ];
        let (addr, _stop) = start_with(Arc::new(MemoryBridge::with_topics(["events"])), |c| {
            c.node_id = 9;
            c.partition = 1;
            c.partitions = topology.clone();
        })
        .await;
        let unknown = ErrorCode::UnknownTopicOrPartition.as_i16();
        // Produce, fetch and list offsets: partition 0 IS in the topology,
        // and `absent` is not.
        let reply = call(
            addr,
            0,
            8,
            1,
            &produce_body("absent", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 8).0,
            unknown,
            "a topic nobody has is not another broker's"
        );
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "absent", 0, 0, 1_048_576))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).0, unknown);
        // The existing topic still redirects, so the narrowing did not
        // swallow the routing this slice is for.
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "events", 0, 0, 1_048_576))
            .await
            .unwrap();
        assert_eq!(
            read_fetch(&reply, 4).0,
            ErrorCode::NotLeaderOrFollower.as_i16()
        );
        // Metadata: one entry for a name given four times.
        let mut body = Encoder::new();
        body.array_len(4);
        for _ in 0..4 {
            body.string("events");
        }
        body.bool(true);
        let reply = call(addr, 3, 4, 4, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        assert_eq!(d.array_len("brokers").unwrap(), Some(2));
        for _ in 0..2 {
            d.i32("node").unwrap();
            d.string("host").unwrap();
            d.i32("port").unwrap();
            d.nullable_string("rack").unwrap();
        }
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        assert_eq!(
            d.array_len("topics").unwrap(),
            Some(1),
            "one answer per topic named, however often it is named"
        );
    }

    /// A fenced gateway stops claiming the range (review): it no longer names
    /// itself the coordinator, no longer leads the partition in its Metadata,
    /// and refuses the group protocol as unavailable — so a stock client
    /// refreshes and finds the node that holds the lease now, rather than
    /// retrying for good at a listener that can take nothing. A view that is
    /// merely busy is not a handoff: the gateway keeps serving.
    #[tokio::test]
    async fn a_fenced_gateway_stops_claiming_the_range() {
        struct View(std::sync::Mutex<crate::lease::LeaseState>);
        impl crate::lease::LeaseView for View {
            fn lease(&self) -> crate::lease::LeaseState {
                *self.0.lock().unwrap()
            }
        }
        let view = Arc::new(View(std::sync::Mutex::new(crate::lease::LeaseState::Held(
            3,
        ))));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                groups: GroupConfig {
                    initial_rebalance_delay: Duration::from_millis(50),
                    ..GroupConfig::default()
                },
                ..GatewayConfig::default()
            },
        )
        .with_lease(Arc::clone(&view) as Arc<dyn crate::lease::LeaseView>);
        tokio::spawn(gateway.serve(listener, rx));
        // Metadata v4: topics, then two booleans the version carries.
        let named = || {
            let mut e = Encoder::new();
            e.array_len(1);
            e.string("events");
            e.bool(true);
            e.into_vec()
        };
        let topic_error = |reply: &[u8]| {
            let mut d = Decoder::new(reply);
            d.i32("throttle").unwrap();
            d.array_len("brokers").unwrap();
            d.i32("node").unwrap();
            d.string("host").unwrap();
            d.i32("port").unwrap();
            d.nullable_string("rack").unwrap();
            d.nullable_string("cluster").unwrap();
            d.i32("controller").unwrap();
            d.array_len("topics").unwrap();
            d.i16("topic error").unwrap()
        };
        // Holding: it is the coordinator and it leads the partition.
        let reply = call(addr, 10, 1, 1, &find_coordinator_body(1, "g", 0))
            .await
            .unwrap();
        assert_eq!(read_find_coordinator(&reply, 1).0, 0);
        let reply = call(addr, 3, 4, 2, &named()).await.unwrap();
        assert_eq!(topic_error(&reply), 0, "holding: it leads the partition");
        // Fenced: it claims nothing.
        *view.0.lock().unwrap() = crate::lease::LeaseState::Gone;
        let reply = call(addr, 10, 1, 3, &find_coordinator_body(1, "g", 0))
            .await
            .unwrap();
        assert_eq!(
            read_find_coordinator(&reply, 1).0,
            ErrorCode::CoordinatorNotAvailable.as_i16()
        );
        let reply = call(
            addr,
            11,
            2,
            4,
            &join_body(2, "g", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        assert_eq!(
            read_join(&reply, 2).error,
            ErrorCode::CoordinatorNotAvailable.as_i16()
        );
        let reply = call(addr, 12, 1, 5, &heartbeat_body(1, "g", 1, "m"))
            .await
            .unwrap();
        assert_eq!(
            read_error_only(&reply, 1),
            ErrorCode::CoordinatorNotAvailable.as_i16()
        );
        let reply = call(addr, 13, 1, 6, &leave_body("g", "m")).await.unwrap();
        assert_eq!(
            read_error_only(&reply, 1),
            ErrorCode::CoordinatorNotAvailable.as_i16()
        );
        let reply = call(addr, 3, 4, 7, &named()).await.unwrap();
        assert_eq!(
            topic_error(&reply),
            ErrorCode::NotLeaderOrFollower.as_i16(),
            "a fenced gateway leads nothing"
        );
        // Busy is not a handoff.
        *view.0.lock().unwrap() = crate::lease::LeaseState::Unknown;
        let reply = call(addr, 10, 1, 8, &find_coordinator_body(1, "g", 0))
            .await
            .unwrap();
        assert_eq!(read_find_coordinator(&reply, 1).0, 0);
    }

    /// A renewal that is a few seconds late does not end the groups: a member
    /// with a short session would be thrown out by the first refused heartbeats,
    /// and the group would rebalance after the leader is back.
    #[tokio::test]
    async fn a_gateway_whose_renewal_is_late_keeps_its_groups() {
        struct View(std::sync::Mutex<LeaseState>);
        impl crate::lease::LeaseView for View {
            fn lease(&self) -> LeaseState {
                *self.0.lock().unwrap()
            }
        }
        let view = Arc::new(View(std::sync::Mutex::new(LeaseState::Held(3))));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                groups: GroupConfig {
                    initial_rebalance_delay: Duration::from_millis(50),
                    ..GroupConfig::default()
                },
                ..GatewayConfig::default()
            },
        )
        .with_lease(Arc::clone(&view) as Arc<dyn crate::lease::LeaseView>);
        tokio::spawn(gateway.serve(listener, rx));
        let range = [("range", b"m".as_slice())];
        let join = join_body(2, "g", "", &range);
        let joined = read_join(&call(addr, 11, 2, 1, &join).await.unwrap(), 2);
        assert_eq!(joined.error, 0);
        let member = joined.member_id.as_str();
        let assignment = consumer_assignment("events", &[0]);
        let sync = sync_body(1, "g", joined.generation, member, &[(member, &assignment)]);
        let synced = call(addr, 14, 1, 2, &sync).await.unwrap();
        assert_eq!(read_sync(&synced, 1).0, 0);
        let heartbeat = heartbeat_body(1, "g", joined.generation, member);
        for (state, error) in [
            (LeaseState::Held(3), 0),
            (LeaseState::Paused(3), 0),
            (LeaseState::Held(3), 0),
            (
                LeaseState::Gone,
                ErrorCode::CoordinatorNotAvailable.as_i16(),
            ),
        ] {
            *view.0.lock().unwrap() = state;
            let answer = call(addr, 12, 1, 3, &heartbeat).await.unwrap();
            assert_eq!(read_error_only(&answer, 1), error, "{state:?}");
            let answer = call(addr, 10, 1, 4, &find_coordinator_body(1, "g", 0)).await;
            let coordinator = read_find_coordinator(&answer.unwrap(), 1).0;
            assert_eq!(coordinator, error, "{state:?}");
        }
    }

    /// While nobody leads, a fetch is held for as long as the client allows, at
    /// most [`NO_LEADER_HOLD`], and not refused at once: the other brokers still
    /// name this one, so the client would ask again at once. It is answered when
    /// the leader goes on, and as soon as another one can be named.
    #[tokio::test]
    async fn a_fetch_waits_while_nobody_leads() {
        struct View(std::sync::Mutex<(LeaseState, Option<RangeHolder>)>);
        impl crate::lease::LeaseView for View {
            fn lease(&self) -> LeaseState {
                self.0.lock().unwrap().0
            }
        }
        impl HolderView for View {
            fn holder(&self) -> Option<RangeHolder> {
                self.0.lock().unwrap().1
            }
        }
        let holder = |broker_id| {
            Some(RangeHolder {
                broker_id,
                epoch: 3,
            })
        };
        let view = Arc::new(View(std::sync::Mutex::new((
            LeaseState::Held(3),
            holder(1),
        ))));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                brokers: (1..=2)
                    .map(|node_id| KafkaBroker {
                        node_id,
                        host: addr.ip().to_string(),
                        port: i32::from(addr.port()),
                    })
                    .collect(),
                ..GatewayConfig::default()
            },
        )
        .with_lease(Arc::clone(&view) as Arc<dyn crate::lease::LeaseView>)
        .with_holder(Arc::clone(&view) as Arc<dyn HolderView>);
        let refusals = gateway.refusals();
        tokio::spawn(gateway.serve(listener, rx));
        let record = produce_body("events", 0, 1, None, &batch_bytes(&["a"], false));
        let answer = call(addr, 0, 3, 1, &record).await.unwrap();
        assert_eq!(read_produce(&answer, 3).0, 0);
        let refused = ErrorCode::NotLeaderOrFollower.as_i16();
        let fetch = |wait: Duration| async move {
            let asked = std::time::Instant::now();
            let body = fetch_body(4, "events", 0, 0, wait.as_millis() as i32);
            let answer = call(addr, 1, 4, 1, &body).await.unwrap();
            (read_fetch(&answer, 4).0, asked.elapsed())
        };
        let wait = Duration::from_millis(400);
        for state in [LeaseState::Paused(3), LeaseState::Gone] {
            *view.0.lock().unwrap() = (state, holder(1));
            let before = refusals.get(Refusal::FetchNotLeader);
            let (error, took) = fetch(wait).await;
            assert_eq!(error, refused, "{state:?}");
            assert!(took >= wait, "{state:?}: refused after {took:?}");
            let counted = refusals.get(Refusal::FetchNotLeader) - before;
            assert_eq!(counted, 1, "{state:?}: one request, one refusal");
        }

        // A client that allows more is not kept for that long.
        let long = Duration::from_secs(4);
        let (error, took) = fetch(long).await;
        assert_eq!(error, refused);
        assert!(took >= NO_LEADER_HOLD && took < long, "{took:?}");

        // The renewal lands while the fetch waits: the client sees no error.
        let soon = Duration::from_millis(100);
        *view.0.lock().unwrap() = (LeaseState::Paused(3), holder(1));
        let renewed = async {
            tokio::time::sleep(soon).await;
            *view.0.lock().unwrap() = (LeaseState::Held(3), holder(1));
        };
        let ((error, took), ()) = tokio::join!(fetch(NO_LEADER_HOLD), renewed);
        assert!(error == 0 && took >= soon, "{error}, {took:?}");

        // Another node has the range: the client is sent there without a wait.
        *view.0.lock().unwrap() = (LeaseState::Gone, holder(2));
        let (error, took) = fetch(long).await;
        assert!(error == refused && took < long, "{error}, {took:?}");
    }

    #[tokio::test]
    async fn metadata_keeps_peer_partitions_when_this_lease_is_gone() {
        struct View(std::sync::Mutex<crate::lease::LeaseState>);
        impl crate::lease::LeaseView for View {
            fn lease(&self) -> crate::lease::LeaseState {
                *self.0.lock().unwrap()
            }
        }
        let view = Arc::new(View(std::sync::Mutex::new(crate::lease::LeaseState::Gone)));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_host: "127.0.0.1".to_owned(),
                advertised_port: addr.port() as i32,
                node_id: 9,
                partition: 1,
                partitions: vec![
                    PartitionLeader {
                        index: 0,
                        node_id: 7,
                        host: "other.example".to_owned(),
                        port: 9092,
                    },
                    PartitionLeader {
                        index: 1,
                        node_id: 9,
                        host: "127.0.0.1".to_owned(),
                        port: addr.port() as i32,
                    },
                ],
                ..GatewayConfig::default()
            },
        )
        .with_lease(view as Arc<dyn crate::lease::LeaseView>);
        tokio::spawn(gateway.serve(listener, rx));
        let mut body = Encoder::new();
        body.array_len(1);
        body.string("events");
        body.bool(true);
        let reply = call(addr, 3, 4, 1, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        d.array_len("brokers").unwrap();
        for _ in 0..2 {
            d.i32("node").unwrap();
            d.string("host").unwrap();
            d.i32("port").unwrap();
            d.nullable_string("rack").unwrap();
        }
        d.nullable_string("cluster").unwrap();
        d.i32("controller").unwrap();
        d.array_len("topics").unwrap();
        assert_eq!(d.i16("topic error").unwrap(), 0, "the topic still exists");
        assert_eq!(d.string("name").unwrap(), "events");
        d.bool("internal").unwrap();
        assert_eq!(d.array_len("partitions").unwrap(), Some(2));
        let mut errors = Vec::new();
        for _ in 0..2 {
            let error = d.i16("p error").unwrap();
            let index = d.i32("index").unwrap();
            let leader = d.i32("leader").unwrap();
            d.array_len("replicas").unwrap();
            d.i32("replica").unwrap();
            d.array_len("isr").unwrap();
            d.i32("isr").unwrap();
            errors.push((index, error, leader));
        }
        assert_eq!(
            errors,
            vec![(0, 0, 7), (1, ErrorCode::NotLeaderOrFollower.as_i16(), -1),]
        );
    }

    /// Java `String.hashCode` of ASCII "g" is 103; Kafka's abs then mod 2
    /// elects partition 1. A single slot always elects 0, which is today's
    /// one-partition coordinator.
    #[test]
    fn coordinator_election_is_stable_and_java_compatible_for_ascii() {
        assert_eq!(coordinator_partition_index("g", 1), 0);
        assert_eq!(coordinator_partition_index("g", 2), 1);
        assert_eq!(coordinator_partition_index("b", 2), 0);
        assert_eq!(
            coordinator_partition_index("g", 2),
            coordinator_partition_index("g", 2),
            "stable"
        );
    }

    /// The election is by partition INDEX, not by the order the operator
    /// wrote the topology: two gateways given the same peers reversed still
    /// name the same coordinator, which is how a group does not split.
    #[tokio::test]
    async fn coordinator_election_does_not_follow_the_topology_order() {
        let (addr, _stop) =
            start_groups_tuned(Arc::new(MemoryBridge::with_topics(["events"])), None, |c| {
                c.node_id = 9;
                c.partition = 1;
                let mut peers = two_partition_topology(c.advertised_port);
                peers.reverse();
                c.partitions = peers;
            })
            .await;
        let reply = call(addr, 10, 1, 1, &find_coordinator_body(1, "g", 0))
            .await
            .unwrap();
        let (error, node, _, _) = read_find_coordinator(&reply, 1);
        assert_eq!(
            (error, node),
            (0, 9),
            "\"g\" elects partition 1 however the peers are listed"
        );
        let reply = call(addr, 10, 1, 2, &find_coordinator_body(1, "b", 0))
            .await
            .unwrap();
        let (error, node, host, port) = read_find_coordinator(&reply, 1);
        assert_eq!(
            (error, node, host.as_str(), port),
            (0, 7, "other.example", 9092)
        );
    }

    #[tokio::test]
    async fn a_gap_in_the_topology_is_coordinator_not_available_not_a_panic() {
        let group = (0..64)
            .map(|i| format!("g{i}"))
            .find(|g| coordinator_partition_index(g, 2) == 1)
            .expect("some group elects slot 1");
        let (addr, _stop) =
            start_groups_tuned(Arc::new(MemoryBridge::with_topics(["events"])), None, |c| {
                c.node_id = 9;
                c.partition = 0;
                c.partitions = vec![
                    PartitionLeader {
                        index: 0,
                        node_id: 9,
                        host: "127.0.0.1".to_owned(),
                        port: c.advertised_port,
                    },
                    PartitionLeader {
                        index: 2,
                        node_id: 7,
                        host: "other.example".to_owned(),
                        port: 9092,
                    },
                ];
            })
            .await;
        let reply = call(addr, 10, 1, 1, &find_coordinator_body(1, &group, 0))
            .await
            .unwrap();
        let (error, _, _, _) = read_find_coordinator(&reply, 1);
        assert_eq!(error, ErrorCode::CoordinatorNotAvailable.as_i16());
    }

    fn two_partition_topology(this_port: i32) -> Vec<PartitionLeader> {
        vec![
            PartitionLeader {
                index: 0,
                node_id: 7,
                host: "other.example".to_owned(),
                port: 9092,
            },
            PartitionLeader {
                index: 1,
                node_id: 9,
                host: "127.0.0.1".to_owned(),
                port: this_port,
            },
        ]
    }

    /// One coordinator per group, chosen the same way from the topology
    /// (#457 slice 4b): FindCoordinator names the elected broker even when
    /// it is not this gateway; a gateway that is not the group's answers
    /// `NOT_COORDINATOR` on the group protocol, which is how a client finds
    /// the right one; a SyncGroup covering every partition of the topic is
    /// accepted, not only the one this node leads; and the coordinator
    /// stores a commit for a partition it does not lead.
    #[tokio::test]
    async fn one_coordinator_per_group_covers_every_partition() {
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let (addr, _stop) = start_groups_tuned(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::clone(&store) as Arc<dyn OffsetStore>),
            |c| {
                c.node_id = 9;
                c.partition = 1;
                c.partitions = two_partition_topology(c.advertised_port);
            },
        )
        .await;
        // "g" elects partition 1 — this gateway. "b" elects partition 0.
        let reply = call(addr, 10, 1, 1, &find_coordinator_body(1, "g", 0))
            .await
            .unwrap();
        let (error, node, host, port) = read_find_coordinator(&reply, 1);
        assert_eq!((error, node, port), (0, 9, i32::from(addr.port())));
        assert_eq!(host, "127.0.0.1");
        let reply = call(addr, 10, 1, 2, &find_coordinator_body(1, "b", 0))
            .await
            .unwrap();
        let (error, node, host, port) = read_find_coordinator(&reply, 1);
        assert_eq!(
            (error, node, host.as_str(), port),
            (0, 7, "other.example", 9092)
        );
        let reply = call(
            addr,
            11,
            2,
            3,
            &join_body(2, "b", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        assert_eq!(
            read_join(&reply, 2).error,
            ErrorCode::NotCoordinator.as_i16(),
            "a group this topology elects elsewhere is not coordinated here"
        );
        let reply = call(addr, 12, 1, 4, &heartbeat_body(1, "b", 1, "m"))
            .await
            .unwrap();
        assert_eq!(
            read_error_only(&reply, 1),
            ErrorCode::NotCoordinator.as_i16()
        );
        let reply = call(
            addr,
            8,
            7,
            5,
            &offset_commit_body(7, "b", -1, "", "events", 0, 1, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::NotCoordinator.as_i16())]
        );
        let reply = call(
            addr,
            9,
            3,
            51,
            &offset_fetch_body(3, "b", Some(&[("events", &[0][..])])),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 3).0,
            ErrorCode::NotCoordinator.as_i16()
        );
        let reply = call(addr, 13, 0, 52, &leave_body("b", "m")).await.unwrap();
        assert_eq!(
            read_error_only(&reply, 0),
            ErrorCode::NotCoordinator.as_i16()
        );

        // One member of "g": the leader's assignor covers both partitions,
        // not only the one this node leads.
        let protocols: &[(&str, &[u8])] = &[("range", b"sub-events")];
        let reply = call(addr, 11, 2, 6, &join_body(2, "g", "", protocols))
            .await
            .unwrap();
        let joined = read_join(&reply, 2);
        assert_eq!(joined.error, 0);
        let assignment = consumer_assignment("events", &[0, 1]);
        let reply = call(
            addr,
            14,
            1,
            8,
            &sync_body(
                1,
                "g",
                joined.generation,
                &joined.member_id,
                &[(joined.member_id.as_str(), assignment.as_slice())],
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            read_sync(&reply, 1).0,
            0,
            "an assignment covering every partition of the topic is this coordinator's to place"
        );

        // A commit for partition 0 — which this gateway does not lead — is
        // stored here, because this gateway coordinates the group.
        let reply = call(
            addr,
            8,
            7,
            9,
            &offset_commit_body(
                7,
                "g",
                joined.generation,
                &joined.member_id,
                "events",
                0,
                11,
                None,
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, 0)]);
        let reply = call(
            addr,
            8,
            7,
            10,
            &offset_commit_body(
                7,
                "g",
                joined.generation,
                &joined.member_id,
                "events",
                1,
                0,
                None,
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&reply, 7), vec![(1, 0)]);
        assert_eq!(
            store.fetch("g", "events", 0).await.unwrap().unwrap().offset,
            11
        );
        assert_eq!(
            store.fetch("g", "events", 1).await.unwrap().unwrap().offset,
            0
        );
    }
    /// (review): an offset committed for a topic this gateway no longer
    /// serves is still what the group committed, and a client naming its
    /// assignment resumes by it.
    #[tokio::test]
    async fn a_named_fetch_is_the_stores_answer_whatever_the_gateway_serves() {
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        store
            .commit(
                "g",
                "audit",
                0,
                crate::offsets::Committed {
                    offset: 7,
                    metadata: None,
                },
            )
            .await
            .unwrap();
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(store as Arc<dyn OffsetStore>),
        )
        .await;
        let reply = call(
            addr,
            9,
            5,
            1,
            &offset_fetch_body(5, "g", Some(&[("audit", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("audit".to_owned(), vec![(0, 7, None, 0)])])
        );
    }

    /// A consumer that rides through a failover (#751) arrives at a
    /// coordinator whose memory was reset: the groups are forgotten, the
    /// committed offsets are not. Its next Heartbeat, SyncGroup and
    /// OffsetCommit under the generation it held are refused by name and at
    /// once, never parked: `UNKNOWN_MEMBER_ID` or `ILLEGAL_GENERATION`, the
    /// codes on which a stock consumer rejoins. The refused commit moves
    /// nothing, and OffsetFetch still answers the offset committed before the
    /// reset, which is where the rejoined member resumes. Generations restart
    /// with the coordinator's memory, so the new round is generation 1 again:
    /// the old member is refused for its id, not only for its number.
    #[tokio::test]
    async fn a_member_from_before_a_reset_is_refused_by_name_and_its_commit_survives() {
        let unknown_member = ErrorCode::UnknownMemberId.as_i16();
        let illegal_generation = ErrorCode::IllegalGeneration.as_i16();
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                groups: GroupConfig {
                    initial_rebalance_delay: Duration::from_millis(50),
                    ..GroupConfig::default()
                },
                ..GatewayConfig::default()
            },
        )
        .with_offsets(Arc::clone(&store) as Arc<dyn OffsetStore>);
        let handle = gateway.handle();
        tokio::spawn(gateway.serve(listener, stopped));
        // Every answer below is a refusal or a read; none may wait.
        let answer = move |key: i16, version: i16, correlation: i32, body: Vec<u8>| async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                call(addr, key, version, correlation, &body),
            )
            .await
            .expect("answered at once, not parked")
            .expect("answered, not closed")
        };

        let reply = answer(
            0,
            3,
            1,
            produce_body("events", 0, -1, None, &batch_bytes(&["a", "b", "c"], false)),
        )
        .await;
        assert_eq!(read_produce(&reply, 3), (0, 0, None));
        let protocols: &[(&str, &[u8])] = &[("range", b"sub-events")];
        let joined = read_join(&answer(11, 2, 2, join_body(2, "g", "", protocols)).await, 2);
        assert_eq!((joined.error, joined.generation), (0, 1));
        let old = joined.member_id;
        let assignment = consumer_assignment("events", &[0]);
        let reply = answer(
            14,
            1,
            3,
            sync_body(1, "g", 1, &old, &[(old.as_str(), assignment.as_slice())]),
        )
        .await;
        assert_eq!(read_sync(&reply, 1).0, 0);
        let reply = answer(
            8,
            7,
            4,
            offset_commit_body(7, "g", 1, &old, "events", 0, 2, None),
        )
        .await;
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, 0)]);

        // The failover: this node's leadership ended, or a new one began.
        handle.reset_groups();

        let reply = answer(12, 1, 5, heartbeat_body(1, "g", 1, &old)).await;
        assert_eq!(read_error_only(&reply, 1), unknown_member, "heartbeat");
        let reply = answer(14, 1, 6, sync_body(1, "g", 1, &old, &[])).await;
        assert_eq!(read_sync(&reply, 1).0, unknown_member, "sync");
        let reply = answer(
            8,
            7,
            7,
            offset_commit_body(7, "g", 1, &old, "events", 0, 3, None),
        )
        .await;
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, illegal_generation)],
            "no group here has the generation the commit names"
        );
        let fetch = offset_fetch_body(3, "g", Some(&[("events", &[0][..])]));
        let reply = answer(9, 3, 8, fetch.clone()).await;
        assert_eq!(
            read_offset_fetch(&reply, 3),
            (0, vec![("events".to_owned(), vec![(0, 2, None, 0)])]),
            "the offset committed before the reset, not moved by the refused commit"
        );

        // The member rejoins as a new one, at generation 1 again.
        let rejoined = read_join(&answer(11, 2, 9, join_body(2, "g", "", protocols)).await, 2);
        assert_eq!((rejoined.error, rejoined.generation), (0, 1));
        assert_ne!(rejoined.member_id, old, "a fresh id, not the old one");
        let reply = answer(
            14,
            1,
            10,
            sync_body(
                1,
                "g",
                1,
                &rejoined.member_id,
                &[(rejoined.member_id.as_str(), assignment.as_slice())],
            ),
        )
        .await;
        assert_eq!(read_sync(&reply, 1).0, 0);
        // Same generation number, old id: still refused.
        let reply = answer(12, 1, 11, heartbeat_body(1, "g", 1, &old)).await;
        assert_eq!(read_error_only(&reply, 1), unknown_member);
        let reply = answer(
            8,
            7,
            12,
            offset_commit_body(7, "g", 1, &old, "events", 0, 3, None),
        )
        .await;
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, unknown_member)]);
        let reply = answer(9, 3, 13, fetch).await;
        assert_eq!(
            read_offset_fetch(&reply, 3),
            (0, vec![("events".to_owned(), vec![(0, 2, None, 0)])])
        );
        // The rejoined member commits and moves it.
        let reply = answer(
            8,
            7,
            14,
            offset_commit_body(7, "g", 1, &rejoined.member_id, "events", 0, 3, None),
        )
        .await;
        assert_eq!(read_offset_commit(&reply, 7), vec![(0, 0)]);
    }

    /// A member that waits in a JoinGroup when the node gives up its range is
    /// answered `NOT_COORDINATOR`, at once and with the member id it sent.
    /// `REBALANCE_IN_PROGRESS` ends a Java client before 2.8 there, and is an
    /// error for an application on librdkafka.
    #[tokio::test]
    async fn a_join_that_waits_when_the_range_is_given_up_is_sent_to_look_for_the_coordinator() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                groups: GroupConfig {
                    initial_rebalance_delay: Duration::from_secs(60),
                    ..GroupConfig::default()
                },
                ..GatewayConfig::default()
            },
        );
        let handle = gateway.handle();
        tokio::spawn(gateway.serve(listener, stopped));
        let protocols: &[(&str, &[u8])] = &[("range", b"sub-events")];
        let first = call(addr, 11, 4, 1, &join_body(4, "g", "", protocols))
            .await
            .unwrap();
        let member = read_join(&first, 4).member_id;
        let body = join_body(4, "g", &member, protocols);
        let mut waits = tokio::spawn(async move { call(addr, 11, 4, 2, &body).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut waits)
                .await
                .is_err(),
            "the join waits for its round"
        );
        handle.reset_groups();
        let reply = tokio::time::timeout(Duration::from_secs(5), waits)
            .await
            .expect("answered at the reset, not at the end of the round")
            .unwrap()
            .expect("answered, not closed");
        let refused = read_join(&reply, 4);
        assert_eq!(refused.error, ErrorCode::NotCoordinator.as_i16());
        assert_eq!((refused.generation, refused.member_id), (-1, member));
    }

    /// The default minimum session clears every wait a heartbeat can queue
    /// behind on one connection (review): the fetch ceiling and the offset
    /// ceiling, so the heartbeat is read before the session it keeps alive
    /// can lapse.
    #[test]
    fn the_default_minimum_session_clears_every_wait_a_heartbeat_can_queue_behind() {
        let gateway = GatewayConfig::default();
        let minimum = GroupConfig::default().min_session_timeout;
        assert!(minimum > gateway.max_fetch_wait);
        assert!(minimum > gateway.max_offset_wait);
    }

    /// The drain waits for a bridge call the deadline abandoned (review): a
    /// watermark lookup that sleeps past a 100 ms cap is answered
    /// `REQUEST_TIMED_OUT` at the cap, and `serve` returns only once the
    /// lookup itself has ended — never with the bridge still in a call.
    #[tokio::test]
    async fn the_drain_waits_for_a_bridge_call_the_deadline_abandoned() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let config = GatewayConfig {
            advertised_port: addr.port() as i32,
            drain_timeout: Duration::from_millis(50),
            max_offset_wait: Duration::from_millis(100),
            ..GatewayConfig::default()
        };
        let bridge = Arc::new(StalledWatermarkBridge(
            MemoryBridge::with_topics(["events"]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let gateway = Gateway::new(bridge as Arc<dyn Bridge>, config)
            .with_offsets(Arc::new(crate::offsets::MemoryOffsetStore::default()));
        let serve = tokio::spawn(gateway.serve(listener, rx));
        let begun = tokio::time::Instant::now();
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        tx.send(true).unwrap();
        serve.await.unwrap().unwrap();
        let ended = begun.elapsed();
        assert!(
            ended >= Duration::from_millis(1_500) && ended < Duration::from_secs(10),
            "returned only when the abandoned lookup ended: {ended:?}"
        );
    }

    /// The turn outlives a write the deadline abandoned (review): a write
    /// that takes a second under a 150 ms cap is abandoned by its request but
    /// driven to its end; a commit behind it waits for the turn and is
    /// `REQUEST_TIMED_OUT` rather than written first; one after the write
    /// has landed succeeds. The store saw 10 then 30, never 20.
    #[tokio::test]
    async fn a_turn_outlives_the_write_the_deadline_abandoned() {
        let store = Arc::new(SlowFirstStore::default());
        let (addr, _stop) = start_groups_tuned(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::clone(&store) as Arc<dyn OffsetStore>),
            |c| c.max_offset_wait = Duration::from_millis(150),
        )
        .await;
        let values: Vec<String> = (0..50).map(|i| format!("v{i}")).collect();
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let reply = call(
            addr,
            0,
            8,
            100,
            &produce_body("events", 0, -1, None, &batch_bytes(&refs, false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0);
        let abandoned = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 10, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&abandoned, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        let behind = call(
            addr,
            8,
            7,
            2,
            &offset_commit_body(7, "g", -1, "", "events", 0, 20, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&behind, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())],
            "waited for the turn the abandoned write still holds"
        );
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        let after = call(
            addr,
            8,
            7,
            3,
            &offset_commit_body(7, "g", -1, "", "events", 0, 30, None),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&after, 7), vec![(0, 0)]);
        let landed: Vec<i64> = store
            .landed
            .lock()
            .unwrap()
            .iter()
            .filter(|(g, _)| g == "g")
            .map(|(_, offset)| *offset)
            .collect();
        assert_eq!(
            landed,
            vec![10, 30],
            "the abandoned write landed first; 20 never did"
        );
        let reply = call(
            addr,
            9,
            5,
            4,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_fetch(&reply, 5).1[0].1[0].1, 30);
    }

    /// A null-topic fetch answers at most as many partitions as a request
    /// may name (review): a group with 4 097 committed partitions is refused
    /// by name, one with 4 096 is answered whole.
    #[tokio::test]
    async fn a_null_topic_fetch_over_the_partition_cap_is_refused_by_name() {
        let cap = crate::api::MAX_PARTITIONS_PER_REQUEST;
        let store = Arc::new(crate::offsets::MemoryOffsetStore::default());
        for (group, rows) in [("over", cap + 1), ("whole", cap)] {
            for i in 0..rows {
                store
                    .commit(
                        group,
                        &format!("t{i}"),
                        0,
                        crate::offsets::Committed {
                            offset: 1,
                            metadata: None,
                        },
                    )
                    .await
                    .unwrap();
            }
        }
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(store as Arc<dyn OffsetStore>),
        )
        .await;
        let reply = call(addr, 9, 5, 1, &offset_fetch_body(5, "over", None))
            .await
            .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (ErrorCode::InvalidRequest.as_i16(), Vec::new())
        );
        let reply = call(addr, 9, 5, 2, &offset_fetch_body(5, "whole", None))
            .await
            .unwrap();
        let (error, topics) = read_offset_fetch(&reply, 5);
        assert_eq!(error, 0);
        assert_eq!(topics.len(), cap, "answered whole");
    }

    /// A store that returns metadata over the cap: the offset is answered
    /// without it (review), by name and by the null-topic listing alike, and
    /// the session lives on.
    struct OversizeMetadataStore;
    #[async_trait::async_trait]
    impl OffsetStore for OversizeMetadataStore {
        async fn commit(
            &self,
            _: &str,
            _: &str,
            _: i32,
            _: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            Ok(())
        }
        async fn fetch(
            &self,
            _: &str,
            _: &str,
            _: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            Ok(Some(crate::offsets::Committed {
                offset: 9,
                metadata: Some("m".repeat(40_000)),
            }))
        }
        async fn committed(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            Ok(vec![(
                "events".to_owned(),
                0,
                crate::offsets::Committed {
                    offset: 9,
                    metadata: Some("m".repeat(40_000)),
                },
            )])
        }
    }
    /// A store whose listing carries a topic name over the STRING bound: the
    /// row is skipped, the rest answered, the session alive.
    struct OversizeNameStore;
    #[async_trait::async_trait]
    impl OffsetStore for OversizeNameStore {
        async fn commit(
            &self,
            _: &str,
            _: &str,
            _: i32,
            _: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            Ok(())
        }
        async fn fetch(
            &self,
            _: &str,
            _: &str,
            _: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            Ok(None)
        }
        async fn committed(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            let row = crate::offsets::Committed {
                offset: 3,
                metadata: None,
            };
            Ok(vec![
                ("n".repeat(40_000), 0, row.clone()),
                ("events".to_owned(), 0, row),
            ])
        }
    }
    #[tokio::test]
    async fn an_uncarriable_topic_name_from_the_store_is_skipped_not_fatal() {
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::new(OversizeNameStore)),
        )
        .await;
        let reply = call(addr, 9, 5, 1, &offset_fetch_body(5, "g", None))
            .await
            .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("events".to_owned(), vec![(0, 3, None, 0)])])
        );
    }

    #[tokio::test]
    async fn oversize_store_metadata_is_dropped_not_fatal() {
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::new(OversizeMetadataStore)),
        )
        .await;
        let reply = call(
            addr,
            9,
            5,
            1,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("events".to_owned(), vec![(0, 9, None, 0)])])
        );
        let reply = call(addr, 9, 5, 2, &offset_fetch_body(5, "g", None))
            .await
            .unwrap();
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("events".to_owned(), vec![(0, 9, None, 0)])])
        );
    }

    /// A leader naming a member twice: the last entry wins (review), as the
    /// coordinator applies it, so a malformed earlier entry is not judged.
    #[tokio::test]
    async fn a_duplicate_assignment_entry_is_judged_last_wins() {
        let (addr, _stop) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        let reply = call(
            addr,
            11,
            2,
            1,
            &join_body(2, "g", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        let joined = read_join(&reply, 2);
        assert_eq!((joined.error, joined.generation), (0, 1));
        let p0 = consumer_assignment("events", &[0]);
        let reply = call(
            addr,
            14,
            1,
            2,
            &sync_body(
                1,
                "g",
                1,
                &joined.member_id,
                &[
                    (joined.member_id.as_str(), b"not an assignment".as_slice()),
                    (joined.member_id.as_str(), p0.as_slice()),
                ],
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply, 1), (0, p0));
    }

    /// An assignment for an id that is not a member is ignored, not judged
    /// (review): the leader's SyncGroup carrying a malformed one for a
    /// stranger is applied for the members it names.
    #[tokio::test]
    async fn a_foreign_assignment_is_ignored_not_judged() {
        let (addr, _stop) =
            start_groups(Arc::new(MemoryBridge::with_topics(["events"])), None).await;
        let reply = call(
            addr,
            11,
            2,
            1,
            &join_body(2, "g", "", &[("range", b"m".as_slice())]),
        )
        .await
        .unwrap();
        let joined = read_join(&reply, 2);
        assert_eq!((joined.error, joined.generation), (0, 1));
        let p0 = consumer_assignment("events", &[0]);
        let reply = call(
            addr,
            14,
            1,
            2,
            &sync_body(
                1,
                "g",
                1,
                &joined.member_id,
                &[
                    (joined.member_id.as_str(), p0.as_slice()),
                    ("stranger", b"not an assignment".as_slice()),
                ],
            ),
        )
        .await
        .unwrap();
        assert_eq!(read_sync(&reply, 1), (0, p0));
    }

    /// Static membership is not served (review): JoinGroup v5, SyncGroup v3
    /// and Heartbeat v3 — the versions that carry `group.instance.id` — are
    /// outside the served range and closed at the header, and an OffsetCommit
    /// v7 naming an instance is an unknown member's, no static member existing
    /// here.
    #[tokio::test]
    async fn static_membership_versions_are_not_served() {
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
        )
        .await;
        let protocols: &[(&str, &[u8])] = &[("range", b"m")];
        assert!(call(addr, 11, 5, 1, &join_body(5, "g", "", protocols))
            .await
            .is_none());
        assert!(call(addr, 14, 3, 2, &sync_body(3, "g", 1, "m", &[]))
            .await
            .is_none());
        assert!(call(addr, 12, 3, 3, &heartbeat_body(3, "g", 1, "m"))
            .await
            .is_none());
        let mut e = Encoder::new();
        e.string("g");
        e.i32(-1);
        e.string("");
        e.nullable_string(Some("instance-1"));
        e.array_len(1);
        e.string("events");
        e.array_len(1);
        e.i32(0);
        e.i64(0);
        e.i32(-1);
        e.nullable_string(None);
        let reply = call(addr, 8, 7, 4, &e.into_vec()).await.unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::UnknownMemberId.as_i16())]
        );
        // The group id is judged first (review): empty, it is invalid whatever
        // instance the commit names.
        let mut e = Encoder::new();
        e.string("");
        e.i32(-1);
        e.string("");
        e.nullable_string(Some("instance-1"));
        e.array_len(1);
        e.string("events");
        e.array_len(1);
        e.i32(0);
        e.i64(0);
        e.i32(-1);
        e.nullable_string(None);
        let reply = call(addr, 8, 7, 5, &e.into_vec()).await.unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::InvalidGroupId.as_i16())]
        );
    }

    /// A Metadata naming no topics closes the connection when the bridge does
    /// not enumerate its topics in time (audit): it has no slot for a code,
    /// and an empty list would read as "no topics". Named topics still
    /// answer, per topic, at the bounds ceiling.
    #[tokio::test]
    async fn a_metadata_naming_no_topics_closes_when_the_bridge_does_not_answer() {
        let (addr, _stop) = start_groups_tuned(
            Arc::new(StalledTopicsBridge(MemoryBridge::with_topics(["events"]))),
            None,
            |c| c.max_fetch_wait = Duration::from_millis(100),
        )
        .await;
        let started = tokio::time::Instant::now();
        let mut all = Encoder::new();
        all.i32(-1);
        assert!(
            call(addr, 3, 1, 1, &all.into_vec()).await.is_none(),
            "closed, not answered with none"
        );
        assert!(started.elapsed() < Duration::from_secs(1), "at the ceiling");
        let mut named = Encoder::new();
        named.array_len(1);
        named.string("events");
        assert!(call(addr, 3, 1, 2, &named.into_vec()).await.is_some());
    }

    /// A commit refused by name asks the bridge nothing (review): a partition
    /// this gateway never serves, a negative offset and metadata over the cap
    /// are answered at once on a bridge whose enumeration stalls — and in a
    /// request mixing one of them with a partition left to judge, the one
    /// decided by name keeps its code while the other hears the bridge's.
    #[tokio::test]
    async fn a_commit_refused_by_name_asks_the_bridge_nothing() {
        let (addr, _stop) = start_groups_tuned(
            Arc::new(StalledTopicsBridge(MemoryBridge::with_topics(["events"]))),
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
            |c| c.max_offset_wait = Duration::from_millis(100),
        )
        .await;
        let started = tokio::time::Instant::now();
        let long = "x".repeat(MAX_OFFSET_METADATA_BYTES + 1);
        for (correlation, partition, offset, metadata, expected) in [
            (
                1,
                0,
                0,
                Some(long.as_str()),
                ErrorCode::OffsetMetadataTooLarge,
            ),
            (2, 3, 0, None, ErrorCode::UnknownTopicOrPartition),
            (3, 0, -5, None, ErrorCode::OffsetOutOfRange),
        ] {
            let reply = call(
                addr,
                8,
                7,
                correlation,
                &offset_commit_body(7, "g", -1, "", "events", partition, offset, metadata),
            )
            .await
            .unwrap();
            assert_eq!(
                read_offset_commit(&reply, 7),
                vec![(partition, expected.as_i16())]
            );
        }
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "decided by name, the bridge never asked: {:?}",
            started.elapsed()
        );
        // Mixed: one decided by name, one left to the bridge, which stalls.
        let mut e = Encoder::new();
        e.string("g");
        e.i32(-1);
        e.string("");
        e.nullable_string(None);
        e.array_len(1);
        e.string("events");
        e.array_len(2);
        e.i32(0);
        e.i64(0);
        e.i32(-1);
        e.nullable_string(Some(&long));
        e.i32(0);
        e.i64(0);
        e.i32(-1);
        e.nullable_string(None);
        let reply = call(addr, 8, 7, 4, &e.into_vec()).await.unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![
                (0, ErrorCode::OffsetMetadataTooLarge.as_i16()),
                (0, ErrorCode::RequestTimedOut.as_i16())
            ]
        );
    }

    /// `logged` gets a line that a thread without a subscriber reached first.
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

    /// While the lease is not renewed, each retry of a producer is refused. That
    /// is counted, and not written once for each. An error that no renewal ends
    /// is written always.
    #[test]
    fn a_pause_does_not_write_a_line_for_each_refused_produce() {
        struct View(LeaseState);
        impl crate::lease::LeaseView for View {
            fn lease(&self) -> LeaseState {
                self.0
            }
        }
        let warnings = |state, error| {
            let bridge = Arc::new(MemoryBridge::with_topics(["events"]));
            let gateway =
                Gateway::new(bridge, GatewayConfig::default()).with_lease(Arc::new(View(state)));
            let ((), lines) = logged(|| {
                for _ in 0..1_000 {
                    gateway.produce_refused("events", 0, error, "why");
                }
            });
            lines.iter().filter(|line| line.starts_with("WARN")).count()
        };
        let (paused, held) = (LeaseState::Paused(3), LeaseState::Held(3));
        // 1, 2, 4 ... 512.
        assert_eq!(warnings(paused, ErrorCode::NotLeaderOrFollower), 10);
        assert_eq!(warnings(paused, ErrorCode::RequestTimedOut), 0);
        assert_eq!(warnings(held, ErrorCode::RequestTimedOut), 1_000);
        assert_eq!(warnings(paused, ErrorCode::InvalidRecord), 1_000);
    }

    /// Every event logged while `f` runs, as `LEVEL message field=value ...`
    /// (#596: the operator-facing refusals are part of the contract). A
    /// minimal subscriber, so the crate needs no logging dependency.
    pub(crate) fn logged<R>(f: impl FnOnce() -> R) -> (R, Vec<String>) {
        use std::fmt::Write as _;
        use std::sync::Mutex;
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

    /// A gateway with no offset store, served, with its refusal totals in
    /// hand (they outlive the move into `serve`).
    async fn start_offsetless() -> (SocketAddr, Arc<Refusals>, tokio::sync::watch::Sender<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig {
                advertised_port: addr.port() as i32,
                ..GatewayConfig::default()
            },
        );
        let refusals = gateway.refusals();
        tokio::spawn(gateway.serve(listener, rx));
        (addr, refusals, tx)
    }

    /// #596: without a store, OffsetCommit answers INVALID_REQUEST (42),
    /// whose client text points at the broker logs, not
    /// UNSUPPORTED_FOR_MESSAGE_FORMAT (43), which sent phase 1 of the Kafka
    /// comparison looking at record versions. Every refusal is counted.
    #[tokio::test]
    async fn offset_commit_without_a_store_answers_invalid_request() {
        let (addr, refusals, _stop) = start_offsetless().await;
        for correlation in 1..=3 {
            let reply = call(
                addr,
                8,
                7,
                correlation,
                &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
            )
            .await
            .unwrap();
            assert_eq!(
                read_offset_commit(&reply, 7),
                vec![(0, ErrorCode::InvalidRequest.as_i16())]
            );
        }
        assert_eq!(refusals.get(Refusal::OffsetCommitWithoutStore), 3);
        assert_eq!(refusals.get(Refusal::UnservedApi), 0);
    }

    /// A commit answered with a code the client repeats: the node names the one it
    /// failed with, at powers of two. A refusal that is passed on says nothing.
    #[test]
    fn a_commit_that_fails_is_logged_with_the_code_it_failed_with() {
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig::default(),
        );
        let ((), lines) = logged(|| {
            for _ in 0..4 {
                gateway.commit_refused("billing", "events", ErrorCode::KafkaStorageError);
            }
            for passed in [ErrorCode::None, ErrorCode::OffsetOutOfRange] {
                assert_eq!(gateway.commit_refused("billing", "events", passed), passed);
            }
        });
        let said: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("kafka OffsetCommit refused"))
            .collect();
        assert_eq!(said.len(), 3, "logged at 1, 2 and 4: {lines:#?}");
        for part in [
            "WARN",
            "topic=events",
            "group=billing",
            "error=KafkaStorageError",
            "told=RequestTimedOut",
            "refused=1",
        ] {
            assert!(said[0].contains(part), "{part:?} missing from {}", said[0]);
        }
    }

    /// A refusal of the external cluster that has no name here, such as 29 (not
    /// authorized): the node says the number, at powers of two.
    #[test]
    fn a_refusal_of_the_external_cluster_without_a_name_here_is_logged_with_its_number() {
        let remote = crate::remote::RemoteBridge::new(crate::remote::RemoteConfig {
            bootstrap: vec!["127.0.0.1:1".to_owned()],
            topics: vec!["events".to_owned()],
            timeout: Duration::from_millis(50),
        })
        .unwrap();
        let (codes, lines) =
            logged(|| [29, 29, 29, 6].map(|raw| remote.refused("ListOffsets", "events", raw)));
        let unnamed = ErrorCode::KafkaStorageError;
        assert_eq!(
            codes,
            [unnamed, unnamed, unnamed, ErrorCode::NotLeaderOrFollower]
        );
        let said: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("kafka remote"))
            .collect();
        assert_eq!(said.len(), 2, "logged at 1 and 2: {lines:#?}");
        for part in ["WARN", "code=29", "topic=events", "ListOffsets"] {
            assert!(said[0].contains(part), "{part:?} missing from {}", said[0]);
        }
    }

    /// The refusal's log line says what happened, what the gateway did and
    /// what to do, with the group and the code as fields, and repeats only
    /// at powers of two with the running total.
    #[test]
    fn the_refusal_log_names_the_cause_the_action_and_the_remedy() {
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig::default(),
        );
        let ((), lines) = logged(|| {
            for _ in 0..4 {
                gateway.no_offset_store("billing");
            }
        });
        let refusals: Vec<&String> = lines
            .iter()
            .filter(|l| l.contains("kafka OffsetCommit refused"))
            .collect();
        assert_eq!(refusals.len(), 3, "logged at 1, 2 and 4: {lines:#?}");
        let first = refusals[0];
        for part in [
            "WARN",
            "without a metadata plane",
            "no durable offset store",
            "Nothing was stored",
            "INVALID_REQUEST",
            "produce and fetch are unaffected",
            "leased leader on a metadata plane",
            "across all groups: 1",
            "enable.auto.commit=false",
            "api=OffsetCommit",
            "group=billing",
            "code=42",
            "refused=1",
        ] {
            assert!(first.contains(part), "{part:?} missing from {first}");
        }
        assert!(
            !first.contains("live-chaos"),
            "operators are pointed at docs: {first}"
        );
        assert!(refusals[2].contains("refused=4"), "{}", refusals[2]);
        assert!(!first.contains("#457"), "stale text: {first}");
        assert_eq!(gateway.refusals().get(Refusal::OffsetCommitWithoutStore), 4);
    }

    /// #596: an admin request the gateway does not serve is logged by name,
    /// with the operator path, rate-limited per key so one tool's retries
    /// do not hide another's first request; every one is counted under the
    /// single bounded `unserved` label.
    #[test]
    fn an_unserved_api_log_names_createtopics_and_describeconfigs() {
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig::default(),
        );
        let ((), lines) = logged(|| {
            gateway.unserved_api(19, 1);
            gateway.unserved_api(19, 2);
            gateway.unserved_api(19, 3);
            gateway.unserved_api(32, 4);
            gateway.unserved_api(57, 5);
        });
        let named = |needle: &str| -> Vec<&String> {
            lines.iter().filter(|l| l.contains(needle)).collect()
        };
        let create = named("CreateTopics (api key 19)");
        assert_eq!(create.len(), 2, "logged at 1 and 2, not 3: {lines:#?}");
        for part in [
            "WARN",
            "is not served by this gateway",
            "the connection was closed",
            "vtopctl meta create-topic",
            "kafka.topics",
            "api=CreateTopics",
            "api_key=19",
        ] {
            assert!(
                create[0].contains(part),
                "{part:?} missing from {}",
                create[0]
            );
        }
        assert_eq!(
            named("DescribeConfigs (api key 32)").len(),
            1,
            "its own rate limit: {lines:#?}"
        );
        let other = named("api key 57 is not served");
        assert_eq!(other.len(), 1, "{lines:#?}");
        assert!(
            other[0].contains("OffsetFetch"),
            "names what is served: {}",
            other[0]
        );
        assert_eq!(gateway.refusals().get(Refusal::UnservedApi), 5);
    }

    /// On the wire: CreateTopics closes the connection, as before, and is
    /// counted.
    #[tokio::test]
    async fn an_unserved_api_closes_the_connection_and_is_counted() {
        let (addr, refusals, _stop) = start_offsetless().await;
        let mut socket = TcpStream::connect(addr).await.unwrap();
        assert_eq!(exchange(&mut socket, &request(19, 4, 9, &[])).await, None);
        assert_eq!(refusals.get(Refusal::UnservedApi), 1);
    }

    /// Without a store, a commit is refused by name before the bridge is
    /// asked anything (review): the answer can be nothing else, and a busy
    /// bridge must not turn it into a timeout.
    #[tokio::test]
    async fn an_offsetless_commit_is_refused_before_the_bridge_is_asked() {
        let bridge = Arc::new(CountingTopicsBridge(
            MemoryBridge::with_topics(["events"]),
            std::sync::atomic::AtomicUsize::new(0),
        ));
        let (addr, _stop) = start_groups(Arc::clone(&bridge) as Arc<dyn Bridge>, None).await;
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::InvalidRequest.as_i16())]
        );
        assert_eq!(
            bridge.1.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no enumeration for a commit that cannot be taken"
        );
    }

    /// An empty group id on OffsetFetch is refused per partition (review):
    /// v1 has no group-level field, so the code rides on every asked
    /// partition; v2+ carries it in both places.
    #[tokio::test]
    async fn an_empty_group_id_on_offset_fetch_is_refused_per_partition() {
        let (addr, _stop) = start_groups(
            Arc::new(MemoryBridge::with_topics(["events"])),
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
        )
        .await;
        for version in [1i16, 5] {
            let reply = call(
                addr,
                9,
                version,
                i32::from(version),
                &offset_fetch_body(version, "", Some(&[("events", &[0])])),
            )
            .await
            .unwrap();
            let (error, topics) = read_offset_fetch(&reply, version);
            assert_eq!(
                topics,
                vec![(
                    "events".to_owned(),
                    vec![(0, -1, None, ErrorCode::InvalidGroupId.as_i16())]
                )],
                "v{version}"
            );
            if version >= 2 {
                assert_eq!(error, ErrorCode::InvalidGroupId.as_i16());
            }
        }
    }

    /// A bridge whose topic enumeration stalls (review): a commit and a fetch
    /// are `REQUEST_TIMED_OUT` at the cap, every partition of them, not held
    /// for as long as the bridge takes.
    struct StalledTopicsBridge(MemoryBridge);
    impl Bridge for StalledTopicsBridge {
        fn topics(&self) -> Vec<String> {
            std::thread::sleep(Duration::from_secs(2));
            self.0.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.0.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.0.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            self.0.bounds(topic)
        }
    }
    #[tokio::test]
    async fn a_stalled_topic_enumeration_is_timed_out_at_the_cap() {
        let (addr, _stop) = start_groups_tuned(
            Arc::new(StalledTopicsBridge(MemoryBridge::with_topics(["events"]))),
            Some(Arc::new(crate::offsets::MemoryOffsetStore::default())),
            |c| c.max_offset_wait = Duration::from_millis(100),
        )
        .await;
        let started = tokio::time::Instant::now();
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        // A stale membership is answered as such, not as the bridge's
        // timeout (review).
        let reply = call(
            addr,
            8,
            7,
            3,
            &offset_commit_body(7, "g", 7, "someone", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::IllegalGeneration.as_i16())]
        );
        let reply = call(
            addr,
            9,
            5,
            2,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        // A fetch is the store's answer and never asks the bridge (review):
        // nothing committed, at once.
        assert_eq!(
            read_offset_fetch(&reply, 5),
            (0, vec![("events".to_owned(), vec![(0, -1, None, 0)])])
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "bounded by the cap, not by the bridge"
        );
    }

    /// A store whose first write for group "g" is slow (review): the group's
    /// commits take turns, so the slow one lands first and the one behind it
    /// last — never overtaken — while another group's commit is not held
    /// behind it.
    #[derive(Default)]
    struct SlowFirstStore {
        landed: std::sync::Mutex<Vec<(String, i64)>>,
        slowed: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl OffsetStore for SlowFirstStore {
        async fn commit(
            &self,
            group: &str,
            _: &str,
            _: i32,
            committed: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            if group == "g" && !self.slowed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(1_000)).await;
            }
            self.landed
                .lock()
                .unwrap()
                .push((group.to_owned(), committed.offset));
            Ok(())
        }
        async fn fetch(
            &self,
            group: &str,
            _: &str,
            _: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            Ok(self
                .landed
                .lock()
                .unwrap()
                .iter()
                .rev()
                .find(|(g, _)| g == group)
                .map(|(_, offset)| crate::offsets::Committed {
                    offset: *offset,
                    metadata: None,
                }))
        }
        async fn committed(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            Ok(Vec::new())
        }
    }
    #[tokio::test]
    async fn a_groups_commits_take_turns_and_another_groups_do_not_wait() {
        let store = Arc::new(SlowFirstStore::default());
        let bridge = Arc::new(MemoryBridge::with_topics(["events"]));
        let (addr, _stop) =
            start_groups(bridge, Some(Arc::clone(&store) as Arc<dyn OffsetStore>)).await;
        // Fifty records, so the commits below are positions that exist.
        let values: Vec<String> = (0..50).map(|i| format!("v{i}")).collect();
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let reply = call(
            addr,
            0,
            8,
            100,
            &produce_body("events", 0, -1, None, &batch_bytes(&refs, false)),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0);
        let slow = {
            let body = offset_commit_body(7, "g", -1, "", "events", 0, 10, None);
            tokio::spawn(async move { call(addr, 8, 7, 1, &body).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        let started = tokio::time::Instant::now();
        let behind = {
            let body = offset_commit_body(7, "g", -1, "", "events", 0, 20, None);
            tokio::spawn(async move { call(addr, 8, 7, 2, &body).await.unwrap() })
        };
        let other = call(
            addr,
            8,
            7,
            3,
            &offset_commit_body(7, "h", -1, "", "events", 0, 5, None),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_commit(&other, 7), vec![(0, 0)]);
        assert!(
            started.elapsed() < Duration::from_millis(600),
            "another group's turn is its own"
        );
        assert_eq!(read_offset_commit(&slow.await.unwrap(), 7), vec![(0, 0)]);
        assert_eq!(read_offset_commit(&behind.await.unwrap(), 7), vec![(0, 0)]);
        let landed: Vec<i64> = store
            .landed
            .lock()
            .unwrap()
            .iter()
            .filter(|(g, _)| g == "g")
            .map(|(_, offset)| *offset)
            .collect();
        assert_eq!(landed, vec![10, 20], "in request order: the slow one first");
        let reply = call(
            addr,
            9,
            5,
            4,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        assert_eq!(read_offset_fetch(&reply, 5).1[0].1[0].1, 20);
    }

    /// A store whose write lands late: the request abandons its wait at the
    /// cap, the write is driven to its end, and the drain waits for it.
    #[derive(Default)]
    struct LateStore(std::sync::Mutex<Vec<i64>>);
    #[async_trait::async_trait]
    impl OffsetStore for LateStore {
        async fn commit(
            &self,
            _: &str,
            _: &str,
            _: i32,
            committed: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            tokio::time::sleep(Duration::from_millis(1_500)).await;
            self.0.lock().unwrap().push(committed.offset);
            Ok(())
        }
        async fn fetch(
            &self,
            _: &str,
            _: &str,
            _: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            Ok(None)
        }
        async fn committed(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            Ok(Vec::new())
        }
    }

    /// The drain waits for an abandoned write to END (review), not merely
    /// for the offset ceiling: with produce, fetch and drain ceilings of
    /// 50 ms and an offset ceiling of 200 ms, a write that takes 1.5 s is
    /// abandoned by its request at the cap and `serve` returns only once it
    /// has landed — never with the store still inside the write.
    #[tokio::test]
    async fn the_drain_waits_for_an_abandoned_write_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let config = GatewayConfig {
            advertised_port: addr.port() as i32,
            max_produce_wait: Duration::from_millis(50),
            max_fetch_wait: Duration::from_millis(50),
            drain_timeout: Duration::from_millis(50),
            max_offset_wait: Duration::from_millis(200),
            ..GatewayConfig::default()
        };
        let store = Arc::new(LateStore::default());
        let gateway = Gateway::new(Arc::new(MemoryBridge::with_topics(["events"])), config)
            .with_offsets(Arc::clone(&store) as Arc<dyn OffsetStore>);
        let serve = tokio::spawn(gateway.serve(listener, rx));
        let begun = tokio::time::Instant::now();
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        assert!(
            begun.elapsed() < Duration::from_secs(1),
            "abandoned at the cap"
        );
        tx.send(true).unwrap();
        serve.await.unwrap().unwrap();
        let ended = begun.elapsed();
        assert!(
            ended >= Duration::from_millis(1_400) && ended < Duration::from_secs(10),
            "returned only once the abandoned write ended: {ended:?}"
        );
        assert_eq!(
            *store.0.lock().unwrap(),
            vec![0],
            "the write landed before serve returned"
        );
    }

    /// A store whose reads fail as set, over what is committed in it.
    #[derive(Default)]
    struct FailingStore {
        fails: std::sync::Mutex<Option<(&'static str, ErrorCode)>>,
        inner: crate::offsets::MemoryOffsetStore,
    }
    impl FailingStore {
        fn check(&self, topic: &str) -> Result<(), ErrorCode> {
            match *self.fails.lock().unwrap() {
                Some((failing, error)) if topic.starts_with(failing) => Err(error),
                _ => Ok(()),
            }
        }
    }
    #[async_trait::async_trait]
    impl OffsetStore for FailingStore {
        async fn commit(
            &self,
            group: &str,
            topic: &str,
            partition: i32,
            committed: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            self.inner.commit(group, topic, partition, committed).await
        }
        async fn fetch(
            &self,
            group: &str,
            topic: &str,
            partition: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            self.check(topic)?;
            self.inner.fetch(group, topic, partition).await
        }
        async fn committed(
            &self,
            group: &str,
            at_most: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            self.check("")?;
            self.inner.committed(group, at_most).await
        }
    }

    /// A store that cannot be read now refuses the whole OffsetFetch with the
    /// code both stock clients retry, and says of no partition that nothing is
    /// committed or that its error is final. Once it can be read, the committed
    /// offset is there.
    #[tokio::test]
    async fn an_offset_store_that_fails_is_asked_again_by_the_client() {
        let store = Arc::new(FailingStore::default());
        for (topic, offset) in [("a", 7), ("b", 9)] {
            let committed = crate::offsets::Committed {
                offset,
                metadata: None,
            };
            store.commit("g", topic, 0, committed).await.unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, stopped) = tokio::sync::watch::channel(false);
        let config = GatewayConfig {
            advertised_port: i32::from(addr.port()),
            ..GatewayConfig::default()
        };
        let gateway = Gateway::new(Arc::new(MemoryBridge::with_topics(["a", "b"])), config)
            .with_offsets(Arc::clone(&store) as Arc<dyn OffsetStore>);
        let refusals = gateway.refusals();
        tokio::spawn(gateway.serve(listener, stopped));
        let both: &[(&str, &[i32])] = &[("a", &[0]), ("b", &[0])];
        let ask = |version: i16, topics| async move {
            let body = offset_fetch_body(version, "g", topics);
            let reply = call(addr, 9, version, 1, &body).await?;
            Some(read_offset_fetch(&reply, version))
        };
        let rows = |a: (i64, i16), b: (i64, i16)| {
            vec![
                ("a".to_owned(), vec![(0, a.0, None, a.1)]),
                ("b".to_owned(), vec![(0, b.0, None, b.1)]),
            ]
        };
        let wait = ErrorCode::CoordinatorLoadInProgress.as_i16();
        assert_eq!(wait, 14);
        for error in [
            ErrorCode::CoordinatorNotAvailable,
            ErrorCode::NotCoordinator,
            ErrorCode::RequestTimedOut,
            ErrorCode::KafkaStorageError,
        ] {
            // Only the second partition fails: a part of the offsets is not an
            // answer either.
            *store.fails.lock().unwrap() = Some(("b", error));
            assert_eq!(ask(1, Some(both)).await, None, "{error:?} v1: closed");
            for version in 2..=5 {
                let answer = ask(version, Some(both)).await;
                assert_eq!(answer, Some((wait, vec![])), "{error:?} v{version}");
            }
            *store.fails.lock().unwrap() = Some(("", error));
            assert_eq!(ask(5, None).await, Some((wait, vec![])), "{error:?}, all");
        }
        assert_eq!(refusals.get(Refusal::OffsetFetchNotRead), 4 * 6);
        // What is wrong with one partition for good is said of that one.
        let gone = ErrorCode::UnknownTopicOrPartition;
        *store.fails.lock().unwrap() = Some(("b", gone));
        let one = rows((7, 0), (-1, gone.as_i16()));
        assert_eq!(ask(5, Some(both)).await, Some((0, one)));
        assert_eq!(refusals.get(Refusal::OffsetFetchNotRead), 4 * 6);

        *store.fails.lock().unwrap() = None;
        for version in 1..=5 {
            let answer = ask(version, Some(both)).await;
            assert_eq!(answer, Some((0, rows((7, 0), (9, 0)))), "v{version}");
        }
    }

    /// A gateway that does not coordinate the group sends the client to look for
    /// the one that does: with the code all versions of the Java client take on
    /// this request, and without an offset of -1 to read as "nothing committed".
    #[tokio::test]
    async fn an_offset_fetch_without_the_lease_looks_for_the_coordinator() {
        struct Gone;
        impl crate::lease::LeaseView for Gone {
            fn lease(&self) -> LeaseState {
                LeaseState::Gone
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let config = GatewayConfig {
            advertised_port: addr.port() as i32,
            ..GatewayConfig::default()
        };
        let gateway = Gateway::new(Arc::new(MemoryBridge::with_topics(["events"])), config)
            .with_offsets(Arc::new(crate::offsets::MemoryOffsetStore::default()))
            .with_lease(Arc::new(Gone));
        tokio::spawn(gateway.serve(listener, rx));
        for version in 1..=5 {
            let body = offset_fetch_body(version, "g", Some(&[("events", &[0])]));
            let reply = call(addr, 9, version, 1, &body).await;
            let answer = reply.map(|reply| read_offset_fetch(&reply, version));
            let elsewhere = (ErrorCode::NotCoordinator.as_i16(), vec![]);
            assert_eq!(answer, (version > 1).then_some(elsewhere), "v{version}");
        }
    }

    /// A store that never answers (review): the commit is `REQUEST_TIMED_OUT`
    /// and the fetch `COORDINATOR_LOAD_IN_PROGRESS`, both
    /// answered at the gateway's offset cap, not held for good.
    struct HangingStore;
    #[async_trait::async_trait]
    impl OffsetStore for HangingStore {
        async fn commit(
            &self,
            _: &str,
            _: &str,
            _: i32,
            _: crate::offsets::Committed,
        ) -> Result<(), ErrorCode> {
            std::future::pending::<()>().await;
            Ok(())
        }
        async fn fetch(
            &self,
            _: &str,
            _: &str,
            _: i32,
        ) -> Result<Option<crate::offsets::Committed>, ErrorCode> {
            std::future::pending::<()>().await;
            Ok(None)
        }
        async fn committed(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<(String, i32, crate::offsets::Committed)>, ErrorCode> {
            std::future::pending::<()>().await;
            Ok(Vec::new())
        }
    }
    #[tokio::test]
    async fn a_store_that_never_answers_is_timed_out_at_the_cap() {
        let topics: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
        let mut served = vec!["events".to_owned()];
        served.extend(topics.iter().cloned());
        let (addr, _stop) = start_groups_tuned(
            Arc::new(MemoryBridge::with_topics(served)),
            Some(Arc::new(HangingStore)),
            |c| c.max_offset_wait = Duration::from_millis(100),
        )
        .await;
        let started = tokio::time::Instant::now();
        let reply = call(
            addr,
            8,
            7,
            1,
            &offset_commit_body(7, "g", -1, "", "events", 0, 0, None),
        )
        .await
        .unwrap();
        assert_eq!(
            read_offset_commit(&reply, 7),
            vec![(0, ErrorCode::RequestTimedOut.as_i16())]
        );
        let reply = call(
            addr,
            9,
            5,
            2,
            &offset_fetch_body(5, "g", Some(&[("events", &[0])])),
        )
        .await
        .unwrap();
        let not_read = (ErrorCode::CoordinatorLoadInProgress.as_i16(), Vec::new());
        assert_eq!(read_offset_fetch(&reply, 5), not_read);
        let reply = call(addr, 9, 5, 3, &offset_fetch_body(5, "g", None))
            .await
            .unwrap();
        assert_eq!(read_offset_fetch(&reply, 5), not_read);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "bounded by the cap, thrice"
        );
        // Many entries, one cap (review): the second and later entries find
        // the request's deadline spent and are timed out at once.
        let started = tokio::time::Instant::now();
        let many: Vec<(&str, i64)> = topics.iter().map(|t| (t.as_str(), 0)).collect();
        let reply = call(addr, 8, 7, 4, &offset_commit_many_body("g", &many))
            .await
            .unwrap();
        let answers = read_offset_commit(&reply, 7);
        assert_eq!(answers.len(), 10);
        assert_eq!(answers[0].1, ErrorCode::RequestTimedOut.as_i16());
        assert!(
            started.elapsed() < Duration::from_millis(1_500),
            "ten topics, one cap: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn every_batch_in_a_produce_set_is_appended_in_order() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let mut set = batch_bytes(&["a", "b"], false);
        set.extend_from_slice(&batch_bytes(&["c"], false));
        let reply = call(addr, 0, 3, 1, &produce_body("events", 0, -1, None, &set))
            .await
            .unwrap();
        assert_eq!(
            read_produce(&reply, 3),
            (0, 0, None),
            "the first batch's base offset"
        );
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        let (_, hwm, records) = read_fetch(&reply, 4);
        assert_eq!(hwm, 3);
        let batches = decode_all(&records);
        assert_eq!((batches.len(), batches[1].base_offset), (2, 2));

        // A bad batch anywhere in the set appends nothing.
        let mut set = batch_bytes(&["d"], false);
        set.extend_from_slice(&batch_bytes(&["e"], true));
        let reply = call(addr, 0, 8, 3, &produce_body("events", 0, -1, None, &set))
            .await
            .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::InvalidRecord.as_i16());
        assert!(message.unwrap().starts_with("batch 1 record 0"));
        let reply = call(addr, 1, 4, 4, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 3, "nothing appended");
    }

    /// A peer that never reads its reply is given up on at the limit, not
    /// waited for for ever; one that reads it gets it.
    #[tokio::test]
    async fn a_reply_the_peer_never_reads_is_given_up_on() {
        use tokio::io::AsyncReadExt;
        let body = vec![7_u8; 4096];
        // A pipe holding 64 bytes, and a far end that never reads.
        let (mut near, _far) = tokio::io::duplex(64);
        let taken = write_reply(&mut near, &body, Duration::from_millis(100))
            .await
            .unwrap();
        assert!(!taken, "the write must end at the limit");
        // The same pipe, with a reader draining it.
        let (mut near, mut far) = tokio::io::duplex(64);
        let drain = tokio::spawn(async move {
            let mut sink = Vec::new();
            far.read_to_end(&mut sink).await.unwrap();
            sink.len()
        });
        let taken = write_reply(&mut near, &body, Duration::from_secs(10))
            .await
            .unwrap();
        assert!(taken);
        drop(near);
        assert_eq!(drain.await.unwrap(), body.len() + 4);
    }

    /// A Fetch that asks for the most an `i32` can name is served at most
    /// [`MAX_FETCH_RESPONSE_BYTES`], and one that asks for little keeps its
    /// own budget, never less than one byte.
    #[test]
    fn a_fetch_response_budget_is_capped() {
        assert_eq!(fetch_response_budget(i32::MAX), MAX_FETCH_RESPONSE_BYTES);
        assert_eq!(
            fetch_response_budget(MAX_FETCH_RESPONSE_BYTES as i32 + 1),
            MAX_FETCH_RESPONSE_BYTES
        );
        assert_eq!(fetch_response_budget(1 << 20), 1 << 20);
        assert_eq!(fetch_response_budget(0), 1);
        assert_eq!(fetch_response_budget(i32::MIN), 1);
    }

    /// One byte budget per response (review): the second partition gets
    /// what the first left, and reports its watermark when nothing is left.
    #[tokio::test]
    async fn the_fetch_budget_is_spent_once_across_partitions() {
        let bridge = Arc::new(MemoryBridge::with_topics(["a", "b"]));
        let (addr, _stop) = start(bridge).await;
        let one = batch_bytes(&["0123456789"], false);
        call(addr, 0, 3, 1, &produce_body("a", 0, -1, None, &one))
            .await
            .unwrap();
        call(addr, 0, 3, 2, &produce_body("b", 0, -1, None, &one))
            .await
            .unwrap();
        let body = fetch_body_sized(4, &[("a", 0, 0), ("b", 0, 0)], 0, 1, one.len() as i32);
        let reply = call(addr, 1, 4, 3, &body).await.unwrap();
        let parts = read_fetch_all(&reply, 4);
        assert_eq!(parts.len(), 2);
        assert_eq!(
            (parts[0].0, parts[0].1, parts[0].2.len()),
            (0, 1, one.len())
        );
        assert_eq!(
            (parts[1].0, parts[1].1, parts[1].2.len()),
            (0, 1, 0),
            "budget spent: watermark only"
        );
        let body = fetch_body_sized(4, &[("a", 0, 0), ("b", 0, 0)], 0, 1, 2 * one.len() as i32);
        let reply = call(addr, 1, 4, 4, &body).await.unwrap();
        assert!(read_fetch_all(&reply, 4)
            .iter()
            .all(|p| p.2.len() == one.len()));
    }

    /// One deadline for the whole request (review): two slow partitions do
    /// not take two budgets.
    #[tokio::test]
    async fn a_produce_request_has_one_deadline_across_its_partitions() {
        struct Slow(MemoryBridge);
        impl Bridge for Slow {
            fn topics(&self) -> Vec<String> {
                self.0.topics()
            }
            fn produce(
                &self,
                topic: &str,
                batches: &[RecordBatch],
                sequenced: Option<Sequenced>,
            ) -> Result<crate::bridge::Appended, ErrorCode> {
                std::thread::sleep(Duration::from_millis(300));
                self.0.produce(topic, batches, sequenced)
            }
            fn fetch(
                &self,
                topic: &str,
                offset: i64,
                max_bytes: usize,
            ) -> Result<Fetched, ErrorCode> {
                self.0.fetch(topic, offset, max_bytes)
            }
            fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
                self.0.bounds(topic)
            }
        }
        let (addr, _stop) = start(Arc::new(Slow(MemoryBridge::with_topics(["a", "b"])))).await;
        let one = batch_bytes(&["x"], false);
        let mut body = Encoder::new();
        body.nullable_string(None);
        body.i16(-1);
        body.i32(200); // timeout_ms
        body.array_len(2);
        for topic in ["a", "b"] {
            body.string(topic);
            body.array_len(1);
            body.i32(0);
            body.nullable_bytes(Some(&one));
        }
        let started = std::time::Instant::now();
        let reply = call(addr, 0, 8, 1, body.as_slice()).await.unwrap();
        let held = started.elapsed();
        assert!(
            held < Duration::from_millis(500),
            "one budget, not one per partition: {held:?}"
        );
        let mut d = Decoder::new(&reply);
        assert_eq!(d.array_len("topics").unwrap(), Some(2));
        let mut codes = Vec::new();
        for _ in 0..2 {
            d.string("topic").unwrap();
            d.array_len("partitions").unwrap();
            d.i32("index").unwrap();
            codes.push(d.i16("error").unwrap());
            d.i64("base").unwrap();
            d.i64("append_time").unwrap();
            d.i64("log_start").unwrap();
            d.array_len("record_errors").unwrap();
            d.nullable_string("message").unwrap();
        }
        assert_eq!(codes, vec![ErrorCode::RequestTimedOut.as_i16(); 2]);
    }

    /// An empty batch is refused (review): no backend answers it with an
    /// offset it never took.
    #[tokio::test]
    async fn an_empty_batch_is_refused() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let empty = RecordBatch::encode(0, -1, -1, -1, &[]);
        let reply = call(addr, 0, 8, 1, &produce_body("events", 0, -1, None, &empty))
            .await
            .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::InvalidRecord.as_i16());
        assert!(message.unwrap().contains("no records"));
    }

    /// With the budget spent, an offset outside the log is still refused
    /// (review), not answered as an empty success.
    #[tokio::test]
    async fn a_spent_budget_does_not_mask_an_offset_out_of_range() {
        let bridge = Arc::new(MemoryBridge::with_topics(["a", "b"]));
        let (addr, _stop) = start(bridge).await;
        let one = batch_bytes(&["0123456789"], false);
        call(addr, 0, 3, 1, &produce_body("a", 0, -1, None, &one))
            .await
            .unwrap();
        call(addr, 0, 3, 2, &produce_body("b", 0, -1, None, &one))
            .await
            .unwrap();
        let body = fetch_body_sized(4, &[("a", 0, 0), ("b", 0, 9)], 0, 1, one.len() as i32);
        let reply = call(addr, 1, 4, 3, &body).await.unwrap();
        let parts = read_fetch_all(&reply, 4);
        assert_eq!(parts[0].0, 0);
        assert_eq!(parts[1].0, ErrorCode::OffsetOutOfRange.as_i16());
    }

    const PROVEN: &str = "proven";
    /// A leader whose mark may be behind what the last one showed: at 1, until it
    /// does not wait any more. The one of the topic [`PROVEN`] never waits.
    struct MarkWaits {
        inner: MemoryBridge,
        waits: std::sync::atomic::AtomicBool,
    }
    impl Bridge for MarkWaits {
        fn topics(&self) -> Vec<String> {
            self.inner.topics()
        }
        fn produce(
            &self,
            topic: &str,
            batches: &[RecordBatch],
            sequenced: Option<Sequenced>,
        ) -> Result<crate::bridge::Appended, ErrorCode> {
            self.inner.produce(topic, batches, sequenced)
        }
        fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<Fetched, ErrorCode> {
            self.inner.fetch(topic, offset, max_bytes)
        }
        fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
            let end = self.end(topic)?;
            Ok((end.log_start_offset, end.high_watermark))
        }
        fn end(&self, topic: &str) -> Result<LogEnd, ErrorCode> {
            let mark_waits =
                topic != PROVEN && self.waits.load(std::sync::atomic::Ordering::SeqCst);
            let end = self.inner.end(topic)?;
            Ok(LogEnd {
                high_watermark: end
                    .high_watermark
                    .min(if mark_waits { 1 } else { i64::MAX }),
                mark_waits,
                ..end
            })
        }
    }

    /// #727: a consumer that read ahead of the mark a new leader has so far is
    /// told to come back, not that its position does not exist. A client told
    /// the second moves its position, and reads records twice or skips them.
    /// Once the mark is proven, a position above it is out of range again.
    #[tokio::test]
    async fn a_position_above_a_mark_that_waits_is_retryable_not_out_of_range() {
        let inner = MemoryBridge::with_topics(["a", "b"]);
        let bridge = Arc::new(MarkWaits {
            inner,
            waits: std::sync::atomic::AtomicBool::new(true),
        });
        let store: Arc<dyn OffsetStore> = Arc::new(crate::offsets::MemoryOffsetStore::default());
        let served = Arc::clone(&bridge) as Arc<dyn Bridge>;
        let (addr, _stop) = start_groups(served, Some(store)).await;
        let one = batch_bytes(&["0123456789"], false);
        for topic in ["a", "b", "b"] {
            call(addr, 0, 3, 1, &produce_body(topic, 0, -1, None, &one))
                .await
                .unwrap();
        }
        // The first partition spends the budget, so the second is answered
        // from its bounds alone.
        let fetch = |offset| {
            let partitions = [("a", 0, 0), ("b", 0, offset)];
            fetch_body_sized(4, &partitions, 0, 1, one.len() as i32)
        };
        let commit = |offset| offset_commit_body(7, "g", -1, "", "b", 0, offset, None);
        for (waits, fetched, at_the_mark, committed) in [
            (
                true,
                ErrorCode::OffsetNotAvailable,
                (ErrorCode::OffsetNotAvailable, -1),
                ErrorCode::RequestTimedOut,
            ),
            (
                false,
                ErrorCode::OffsetOutOfRange,
                (ErrorCode::None, 2),
                ErrorCode::OffsetOutOfRange,
            ),
        ] {
            bridge
                .waits
                .store(waits, std::sync::atomic::Ordering::SeqCst);
            let reply = call(addr, 1, 4, 3, &fetch(9)).await.unwrap();
            assert_eq!(
                read_fetch_all(&reply, 4)[1].0,
                fetched.as_i16(),
                "a fetch at 9 of 2 records, mark waits: {waits}"
            );
            // An empty answer without an error says that the log ends here, and
            // a client that reads up to the end stops.
            let reply = call(addr, 1, 4, 3, &fetch(1)).await.unwrap();
            let (error, high_watermark, records) = read_fetch_all(&reply, 4).remove(1);
            assert_eq!(
                (error, high_watermark, records.len()),
                (at_the_mark.0.as_i16(), at_the_mark.1, 0),
                "a fetch at the mark, mark waits: {waits}"
            );
            let reply = call(addr, 8, 7, 4, &commit(9)).await.unwrap();
            assert_eq!(
                read_offset_commit(&reply, 7),
                [(0, committed.as_i16())],
                "a commit of 9 with 2 records, mark waits: {waits}"
            );
            let reply = call(addr, 8, 7, 5, &commit(1)).await.unwrap();
            assert_eq!(read_offset_commit(&reply, 7), [(0, 0)], "at the mark");
        }
    }

    /// #727: while the mark waits, the end of the log is not known, and LATEST
    /// says so. The mark in its place would end a client that reads up to the end
    /// before records that were acknowledged. Version 5 has a code for it; an older
    /// one gets the code that a Kafka broker sends in its place. EARLIEST is known
    /// all the time, and a lookup by timestamp is refused all the time.
    #[tokio::test]
    async fn the_latest_offset_is_retryable_while_the_mark_waits_and_then_the_end() {
        const MAX_TIMESTAMP: i64 = -3;
        let bridge = Arc::new(MarkWaits {
            inner: MemoryBridge::with_topics(["a"]),
            waits: std::sync::atomic::AtomicBool::new(true),
        });
        let (addr, _stop) = start(Arc::clone(&bridge) as Arc<dyn Bridge>).await;
        let one = batch_bytes(&["0123456789"], false);
        for _ in 0..2 {
            call(addr, 0, 3, 1, &produce_body("a", 0, -1, None, &one))
                .await
                .unwrap();
        }
        let refused = ErrorCode::UnsupportedVersion;
        let (oldest, newest) = ApiKey::ListOffsets.version_range();
        for waits in [true, false] {
            bridge
                .waits
                .store(waits, std::sync::atomic::Ordering::SeqCst);
            for version in oldest..=newest {
                let latest = match (waits, version) {
                    (true, 5..) => (ErrorCode::OffsetNotAvailable, -1),
                    (true, _) => (ErrorCode::LeaderNotAvailable, -1),
                    (false, _) => (ErrorCode::None, 2),
                };
                for (timestamp, (error, offset)) in [
                    (TIMESTAMP_LATEST, latest),
                    (TIMESTAMP_EARLIEST, (ErrorCode::None, 0)),
                    (MAX_TIMESTAMP, (refused, -1)),
                    (1_700_000_000_000, (refused, -1)),
                ] {
                    for isolation in [0, 1] {
                        let mut body = Encoder::new();
                        body.i32(-1);
                        if version >= 2 {
                            body.i8(isolation);
                        }
                        body.array_len(1);
                        body.string("a");
                        body.array_len(1);
                        body.i32(0);
                        if version >= 4 {
                            body.i32(-1);
                        }
                        body.i64(timestamp);
                        let reply = call(addr, 2, version, 2, body.as_slice()).await.unwrap();
                        let mut d = Decoder::new(&reply);
                        if version >= 2 {
                            d.i32("throttle").unwrap();
                        }
                        d.array_len("topics").unwrap();
                        d.string("topic").unwrap();
                        d.array_len("partitions").unwrap();
                        d.i32("index").unwrap();
                        let answer = d.i16("error").unwrap();
                        d.i64("timestamp").unwrap();
                        assert_eq!(
                            (answer, d.i64("offset").unwrap()),
                            (error.as_i16(), offset),
                            "v{version}, timestamp {timestamp}, isolation {isolation}, mark \
                             waits: {waits}"
                        );
                    }
                }
            }
        }
    }

    /// #727: the answers of one request are each about their own partition. One
    /// that is refused takes nothing from the others, whichever comes first.
    #[tokio::test]
    async fn a_partition_whose_mark_waits_does_not_refuse_the_others_of_the_request() {
        let bridge = Arc::new(MarkWaits {
            inner: MemoryBridge::with_topics(["a", PROVEN]),
            waits: std::sync::atomic::AtomicBool::new(true),
        });
        let (addr, _stop) = start(bridge).await;
        let one = batch_bytes(&["0123456789"], false);
        for topic in ["a", "a", PROVEN, PROVEN] {
            call(addr, 0, 3, 1, &produce_body(topic, 0, -1, None, &one))
                .await
                .unwrap();
        }
        let asked = [
            ("a", TIMESTAMP_LATEST, ErrorCode::OffsetNotAvailable, -1),
            (PROVEN, TIMESTAMP_LATEST, ErrorCode::None, 2),
            ("a", TIMESTAMP_EARLIEST, ErrorCode::None, 0),
            (PROVEN, TIMESTAMP_EARLIEST, ErrorCode::None, 0),
            ("a", TIMESTAMP_LATEST, ErrorCode::OffsetNotAvailable, -1),
        ];
        let mut body = Encoder::new();
        body.i32(-1);
        body.i8(0);
        body.array_len(asked.len());
        for (topic, timestamp, ..) in asked {
            body.string(topic);
            body.array_len(1);
            body.i32(0);
            body.i32(-1);
            body.i64(timestamp);
        }
        let reply = call(addr, 2, 5, 2, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.i32("throttle").unwrap();
        assert_eq!(d.array_len("topics").unwrap(), Some(asked.len()));
        for (topic, timestamp, error, offset) in asked {
            assert_eq!(d.string("topic").unwrap(), topic);
            d.array_len("partitions").unwrap();
            d.i32("index").unwrap();
            let answer = d.i16("error").unwrap();
            d.i64("timestamp").unwrap();
            let told = d.i64("offset").unwrap();
            d.i32("leader epoch").unwrap();
            assert_eq!(
                (answer, told),
                (error.as_i16(), offset),
                "{topic} at {timestamp}"
            );
        }
    }

    /// `min_bytes` gates the poll (review): above what exists it holds to
    /// the deadline and answers with what there is; zero answers at once.
    #[tokio::test]
    async fn min_bytes_holds_the_poll_and_zero_does_not() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        call(
            addr,
            0,
            3,
            1,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();
        let started = std::time::Instant::now();
        let body = fetch_body_sized(4, &[("events", 0, 0)], 200, 1 << 20, 1 << 20);
        let reply = call(addr, 1, 4, 2, &body).await.unwrap();
        assert!(
            !read_fetch(&reply, 4).2.is_empty(),
            "what there is, at the deadline"
        );
        assert!(started.elapsed() >= Duration::from_millis(150));
        let started = std::time::Instant::now();
        let body = fetch_body_sized(4, &[("events", 0, 1)], 2_000, 0, 1 << 20);
        let reply = call(addr, 1, 4, 3, &body).await.unwrap();
        assert!(read_fetch(&reply, 4).2.is_empty());
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "min_bytes 0 returns at once"
        );
    }

    #[tokio::test]
    async fn a_fetch_at_the_watermark_long_polls_and_wakes_on_a_produce() {
        let bridge = Arc::new(MemoryBridge::with_topics(["events"]));
        let (addr, _stop) = start(bridge).await;
        call(
            addr,
            0,
            3,
            1,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], false)),
        )
        .await
        .unwrap();

        // Nothing at offset 1: the fetch holds for max_wait, then answers empty.
        let started = std::time::Instant::now();
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 1, 200))
            .await
            .unwrap();
        let (error, hwm, records) = read_fetch(&reply, 4);
        assert_eq!((error, hwm, records.len()), (0, 1, 0));
        let held = started.elapsed();
        assert!(
            held >= Duration::from_millis(150) && held < Duration::from_millis(600),
            "{held:?}"
        );

        // A produce during the poll wakes it before max_wait.
        let producer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            call(
                addr,
                0,
                3,
                3,
                &produce_body("events", 0, -1, None, &batch_bytes(&["b"], false)),
            )
            .await
            .unwrap();
        });
        let started = std::time::Instant::now();
        let reply = call(addr, 1, 4, 4, &fetch_body(4, "events", 0, 1, 2_000))
            .await
            .unwrap();
        let (_, hwm, records) = read_fetch(&reply, 4);
        assert_eq!(hwm, 2);
        assert_eq!(
            decode_all(&records)[0].records[0].value.as_deref(),
            Some(b"b".as_slice())
        );
        assert!(
            started.elapsed() < Duration::from_millis(1_000),
            "woken by the produce, not the cap"
        );
        producer.await.unwrap();

        // Beyond the watermark is out of range, at once.
        let reply = call(addr, 1, 4, 5, &fetch_body(4, "events", 0, 9, 200))
            .await
            .unwrap();
        assert_eq!(
            read_fetch(&reply, 4).0,
            ErrorCode::OffsetOutOfRange.as_i16()
        );
    }

    /// A batch built from `values` as `batch_bytes` builds it, its records
    /// section compressed with `codec` (#596).
    fn compressed_batch_bytes(codec: i16, plain: &[u8]) -> Vec<u8> {
        crate::records::tests::compressed(codec, plain)
    }

    /// The records of a fetched batch, decoded, with the batch's codec bits.
    fn fetched_records(bytes: &[u8]) -> (i16, Vec<Record>) {
        let codec = i16::from_be_bytes([bytes[21], bytes[22]]) & 0x07;
        let batch = RecordBatch::decode(bytes).expect("a fetched batch decodes, CRC and all");
        (codec, batch.records)
    }

    /// #596: a zstd batch is decompressed on Produce and stored as native
    /// records; Fetch serves them as an uncompressed v2 batch whose CRC is
    /// valid, with contiguous offsets and the producer's create times.
    #[tokio::test]
    async fn a_zstd_batch_is_stored_and_fetched_uncompressed_with_offsets_and_create_time_intact() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let plain = batch_bytes(&["alpha", "beta", "gamma"], false);
        let sent = RecordBatch::decode(&plain).unwrap().records;
        for (correlation, codec) in [(1, crate::codec::ZSTD), (2, crate::codec::GZIP)] {
            let reply = call(
                addr,
                0,
                8,
                correlation,
                &produce_body(
                    "events",
                    0,
                    -1,
                    None,
                    &compressed_batch_bytes(codec, &plain),
                ),
            )
            .await
            .unwrap();
            assert_eq!(
                read_produce(&reply, 8),
                (0, i64::from(correlation - 1) * 3, None),
                "{}",
                crate::codec::name(codec)
            );
        }
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        let (error, watermark, bytes) = read_fetch(&reply, 4);
        assert_eq!((error, watermark), (0, 6));
        let mut fetched = Vec::new();
        let mut rest = &bytes[..];
        while !rest.is_empty() {
            let len = i32::from_be_bytes(rest[8..12].try_into().unwrap()) as usize + 12;
            let (codec, records) = fetched_records(&rest[..len]);
            assert_eq!(codec, 0, "fetch serves uncompressed batches");
            fetched.extend(records);
            rest = &rest[len..];
        }
        assert_eq!(fetched.len(), 6);
        for (i, record) in fetched.iter().enumerate() {
            assert_eq!(record.offset, i as i64, "contiguous");
            assert_eq!(record.value, sent[i % 3].value);
            assert_eq!(
                record.timestamp_millis,
                sent[i % 3].timestamp_millis,
                "the create time survives"
            );
        }
    }

    /// One request carrying a plain batch then a compressed one gets one
    /// contiguous run of offsets across both.
    #[tokio::test]
    async fn a_mixed_request_of_plain_and_compressed_batches_gets_contiguous_offsets() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let mut set = batch_bytes(&["a", "b"], false);
        set.extend(compressed_batch_bytes(
            crate::codec::ZSTD,
            &batch_bytes(&["c", "d", "e"], false),
        ));
        let reply = call(addr, 0, 8, 1, &produce_body("events", 0, -1, None, &set))
            .await
            .unwrap();
        assert_eq!(read_produce(&reply, 8), (0, 0, None));
        let reply = call(
            addr,
            0,
            8,
            2,
            &produce_body("events", 0, -1, None, &batch_bytes(&["f"], false)),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 8),
            (0, 5, None),
            "five appended before"
        );
    }

    /// An idempotent producer's compressed batch, sent twice with the same
    /// id, epoch and sequence, is appended once: the identity is in the
    /// batch header, which compression leaves plain.
    #[tokio::test]
    async fn an_idempotent_retry_of_a_compressed_batch_is_deduplicated() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let set = compressed_batch_bytes(
            crate::codec::ZSTD,
            &sequenced_batch_bytes(&["a", "b"], 7, 0, 0),
        );
        for correlation in [1, 2] {
            let reply = call(
                addr,
                0,
                8,
                correlation,
                &produce_body("events", 0, -1, None, &set),
            )
            .await
            .unwrap();
            assert_eq!(
                read_produce(&reply, 8),
                (0, 0, None),
                "attempt {correlation}"
            );
        }
        let reply = call(addr, 1, 4, 3, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 2, "appended once");
    }

    /// Codec 7 is not Kafka's: refused with UNSUPPORTED_COMPRESSION_TYPE,
    /// naming the codec and what to set instead, and nothing is appended.
    #[tokio::test]
    async fn a_batch_with_an_unknown_codec_is_refused_naming_it() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let plain = batch_bytes(&["a"], false);
        let batch = crate::records::tests::with_records_section(7, &plain, &plain[61..]);
        let reply = call(addr, 0, 8, 1, &produce_body("events", 0, -1, None, &batch))
            .await
            .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::UnsupportedCompressionType.as_i16());
        let message = message.unwrap();
        for part in [
            "codec 7",
            "Kafka does not define",
            "Nothing from this partition's records was appended",
            "gzip, zstd, none",
        ] {
            assert!(message.contains(part), "{part:?} missing from {message}");
        }
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 0);
    }

    /// Until snappy and lz4 are served, a batch in either is refused with
    /// UNSUPPORTED_COMPRESSION_TYPE and a message naming the codecs that are.
    #[tokio::test]
    async fn an_interim_gateway_refuses_a_codec_it_does_not_serve_with_the_served_list() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let plain = batch_bytes(&["a"], false);
        for (correlation, codec) in [(1, crate::codec::SNAPPY), (2, crate::codec::LZ4)] {
            let batch = crate::records::tests::with_records_section(codec, &plain, &plain[61..]);
            let reply = call(
                addr,
                0,
                8,
                correlation,
                &produce_body("events", 0, -1, None, &batch),
            )
            .await
            .unwrap();
            let (error, _, message) = read_produce(&reply, 8);
            assert_eq!(error, ErrorCode::UnsupportedCompressionType.as_i16());
            let message = message.unwrap();
            let named = format!("codec {codec} ({})", crate::codec::name(codec));
            for part in [
                named.as_str(),
                "does not serve",
                "compression.type",
                "gzip, zstd, none",
            ] {
                assert!(message.contains(part), "{part:?} missing from {message}");
            }
        }
    }

    /// The compressed batches of one request share one budget: several, each
    /// well under the cap, that together expand past it are refused whole
    /// with MESSAGE_TOO_LARGE, and nothing is appended. The field is over
    /// the inline bound, so this also runs the blocking-pool path.
    ///
    /// The requests carry a 30 s `timeout_ms` (the gateway's default cap),
    /// as the two budget tests below do, not `produce_body`'s 1.5 s: the
    /// first one decompresses about 16 MiB of zstd, which in a debug build
    /// beside the rest of the suite took longer than 1.5 s on the macOS
    /// x86_64 nightly runner (2026-12-08, run 48112592100), and the request's
    /// deadline answered REQUEST_TIMED_OUT before the budget was reached.
    /// The deadline is not what this test is about.
    #[tokio::test]
    async fn compressed_batches_share_one_expansion_budget_per_request() {
        const TIMEOUT_MS: i32 = 30_000;
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        // Each batch: one record of 6 MiB of zeros, a few KiB compressed.
        let big = "\0".repeat(6 * 1024 * 1024);
        let one = compressed_batch_bytes(crate::codec::ZSTD, &batch_bytes(&[big.as_str()], false));
        let mut set = Vec::new();
        while set.len() <= 64 * 1024 {
            set.extend_from_slice(&one);
        }
        assert!(super::any_compressed(&set));
        let reply = call(
            addr,
            0,
            8,
            1,
            &produce_body_within("events", 0, -1, None, &set, TIMEOUT_MS),
        )
        .await
        .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::MessageTooLarge.as_i16(), "{message:?}");
        let message = message.unwrap();
        assert!(message.contains("batch 2 expands past"), "{message}");
        assert!(message.contains("batch.size"), "{message}");
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 0, "refused whole");
        // Two of them fit: each is under the cap and so is their sum.
        let two = [one.clone(), one].concat();
        let reply = call(
            addr,
            0,
            8,
            3,
            &produce_body_within("events", 0, -1, None, &two, TIMEOUT_MS),
        )
        .await
        .unwrap();
        assert_eq!(read_produce(&reply, 8).0, 0);
    }

    /// One request listing the gateway's partition many times, each entry a
    /// small zstd stream that expands to 6 MiB: the entries share the
    /// request's one budget (review), so the third is refused, and the work
    /// is bounded by the budget, not by how many entries fit in a frame.
    #[tokio::test]
    async fn repeated_partition_entries_share_the_request_budget() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let big = "\0".repeat(6 * 1024 * 1024);
        let one = compressed_batch_bytes(crate::codec::ZSTD, &batch_bytes(&[big.as_str()], false));
        assert!(
            one.len() < 64 * 1024,
            "small on the wire: {} bytes",
            one.len()
        );
        let mut body = Encoder::new();
        body.nullable_string(None);
        body.i16(-1);
        body.i32(30_000);
        body.array_len(1);
        body.string("events");
        body.array_len(4);
        for _ in 0..4 {
            body.i32(0);
            body.nullable_bytes(Some(&one));
        }
        let reply = call(addr, 0, 8, 1, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.array_len("topics").unwrap();
        d.string("topic").unwrap();
        assert_eq!(d.array_len("partitions").unwrap(), Some(4));
        let mut codes = Vec::new();
        for _ in 0..4 {
            d.i32("index").unwrap();
            codes.push(d.i16("error").unwrap());
            d.i64("base_offset").unwrap();
            d.i64("log_append_time").unwrap();
            d.i64("log_start_offset").unwrap();
            d.array_len("record_errors").unwrap();
            let message = d.nullable_string("error_message").unwrap();
            if codes.len() == 3 {
                assert!(
                    message
                        .unwrap_or_default()
                        .contains("one produce request may decompress"),
                    "the third entry names the request budget"
                );
            }
        }
        let too_large = ErrorCode::MessageTooLarge.as_i16();
        assert_eq!(codes, vec![0, 0, too_large, too_large]);
    }

    /// A compressed entry that fails (here, one that expands past the whole
    /// budget) spends what is left of the request's budget (review): the
    /// entries after it are refused without decompressing anything, so a
    /// request of repeated failing entries costs one budget, not one each.
    #[tokio::test]
    async fn a_failed_compressed_entry_spends_the_rest_of_the_request_budget() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let zeros = vec![0_u8; crate::wire::MAX_FIELD_BYTES + 4096];
        let plain = batch_bytes(&["a"], false);
        let bomb = crate::records::tests::with_records_section(
            crate::codec::ZSTD,
            &plain,
            &zstd::encode_all(&zeros[..], 19).unwrap(),
        );
        let small = compressed_batch_bytes(crate::codec::ZSTD, &batch_bytes(&["b"], false));
        let mut body = Encoder::new();
        body.nullable_string(None);
        body.i16(-1);
        body.i32(30_000);
        body.array_len(1);
        body.string("events");
        body.array_len(3);
        for records in [&bomb, &bomb, &small] {
            body.i32(0);
            body.nullable_bytes(Some(records));
        }
        let reply = call(addr, 0, 8, 1, body.as_slice()).await.unwrap();
        let mut d = Decoder::new(&reply);
        d.array_len("topics").unwrap();
        d.string("topic").unwrap();
        d.array_len("partitions").unwrap();
        let mut codes = Vec::new();
        for _ in 0..3 {
            d.i32("index").unwrap();
            codes.push(d.i16("error").unwrap());
            d.i64("base_offset").unwrap();
            d.i64("log_append_time").unwrap();
            d.i64("log_start_offset").unwrap();
            d.array_len("record_errors").unwrap();
            d.nullable_string("error_message").unwrap();
        }
        let too_large = ErrorCode::MessageTooLarge.as_i16();
        assert_eq!(codes, vec![too_large, too_large, too_large]);
    }

    /// The decompression wait is bounded by the request's deadline (review):
    /// a compressed field whose decode cannot finish in time is answered
    /// REQUEST_TIMED_OUT, and nothing is appended.
    #[tokio::test]
    async fn a_decode_past_the_deadline_is_a_timeout() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        // timeout_ms 20: the deadline passes while many gzip batches, 15 MiB
        // in all, are still decompressing (a debug build takes far longer).
        let big = "\0".repeat(1536 * 1024);
        let one = compressed_batch_bytes(crate::codec::GZIP, &batch_bytes(&[big.as_str()], false));
        let set: Vec<u8> = std::iter::repeat_n(one, 10).flatten().collect();
        let mut body = Encoder::new();
        body.nullable_string(None);
        body.i16(-1);
        body.i32(20);
        body.array_len(1);
        body.string("events");
        body.array_len(1);
        body.i32(0);
        body.nullable_bytes(Some(&set));
        let reply = call(addr, 0, 8, 1, body.as_slice()).await.unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::RequestTimedOut.as_i16(), "{message:?}");
        assert!(
            message
                .unwrap_or_default()
                .contains("while this partition's batches were being decompressed"),
            "the wait on the decoder is what timed out"
        );
        let reply = call(addr, 1, 4, 2, &fetch_body(4, "events", 0, 0, 0))
            .await
            .unwrap();
        assert_eq!(read_fetch(&reply, 4).1, 0, "nothing appended");
    }

    #[tokio::test]
    async fn every_gap_is_refused_by_name() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let plain = batch_bytes(&["a"], false);

        // Headers have nowhere to go: refused, not dropped.
        let reply = call(
            addr,
            0,
            8,
            1,
            &produce_body("events", 0, -1, None, &batch_bytes(&["a"], true)),
        )
        .await
        .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::InvalidRecord.as_i16());
        assert!(message.unwrap().contains("header"));

        // Transactions are out of scope.
        let reply = call(
            addr,
            0,
            8,
            2,
            &produce_body("events", 0, -1, Some("tx-1"), &plain),
        )
        .await
        .unwrap();
        let (error, _, message) = read_produce(&reply, 8);
        assert_eq!(error, ErrorCode::UnsupportedForMessageFormat.as_i16());
        assert!(message.unwrap().contains("transactional"));

        // A codec Kafka does not define is refused with the compression
        // code, not as corrupt (#596: gzip, the case here before, is served).
        let mut compressed = plain.clone();
        compressed[21..23].copy_from_slice(&7_i16.to_be_bytes());
        let crc = crc32c(&compressed[21..]);
        compressed[17..21].copy_from_slice(&crc.to_be_bytes());
        let reply = call(
            addr,
            0,
            3,
            3,
            &produce_body("events", 0, -1, None, &compressed),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 3).0,
            ErrorCode::UnsupportedCompressionType.as_i16()
        );

        // A corrupt batch is corrupt.
        let mut corrupt = plain.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xff;
        let reply = call(
            addr,
            0,
            3,
            4,
            &produce_body("events", 0, -1, None, &corrupt),
        )
        .await
        .unwrap();
        assert_eq!(
            read_produce(&reply, 3).0,
            ErrorCode::CorruptMessage.as_i16()
        );

        // One partition per topic; an unknown topic is unknown.
        let reply = call(addr, 0, 3, 5, &produce_body("events", 1, -1, None, &plain))
            .await
            .unwrap();
        assert_eq!(
            read_produce(&reply, 3).0,
            ErrorCode::UnknownTopicOrPartition.as_i16()
        );
        let reply = call(addr, 0, 3, 6, &produce_body("nope", 0, -1, None, &plain))
            .await
            .unwrap();
        assert_eq!(
            read_produce(&reply, 3).0,
            ErrorCode::UnknownTopicOrPartition.as_i16()
        );

        // By-timestamp: LATEST and EARLIEST are served, nothing else.
        for timestamp in [1_700_000_000_000_i64] {
            let mut body = Encoder::new();
            body.i32(-1);
            body.array_len(1);
            body.string("events");
            body.array_len(1);
            body.i32(0);
            body.i64(timestamp);
            let reply = call(addr, 2, 1, 7, body.as_slice()).await.unwrap();
            let mut d = Decoder::new(&reply);
            d.array_len("topics").unwrap();
            d.string("topic").unwrap();
            d.array_len("partitions").unwrap();
            d.i32("index").unwrap();
            assert_eq!(
                d.i16("error").unwrap(),
                ErrorCode::UnsupportedVersion.as_i16()
            );
        }

        // Closed, by name: acks=0, an api key outside phase 1, a version below
        // the served range.
        assert!(
            call(addr, 0, 3, 8, &produce_body("events", 0, 0, None, &plain))
                .await
                .is_none()
        );
        assert!(call(addr, 19, 0, 9, &[]).await.is_none());
        assert!(call(addr, 0, 2, 10, &[]).await.is_none());
        // And a frame above the bound.
        let mut socket = TcpStream::connect(addr).await.unwrap();
        socket.write_all(&(i32::MAX).to_be_bytes()).await.unwrap();
        let mut probe = [0_u8; 1];
        assert!(matches!(socket.read(&mut probe).await, Ok(0) | Err(_)));
    }

    /// Trailing bytes after a served body close the connection (review): a
    /// schema this gateway does not know is not served by accident.
    #[tokio::test]
    async fn a_body_with_trailing_bytes_is_refused() {
        let (addr, _stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        let mut body = Encoder::new();
        body.i32(-1); // every topic
        body.i8(7); // not Metadata v1's schema
        assert!(call(addr, 3, 1, 1, body.as_slice()).await.is_none());
        // The same body without the tail is served.
        let mut body = Encoder::new();
        body.i32(-1);
        assert!(call(addr, 3, 1, 2, body.as_slice()).await.is_some());
    }

    /// A shutdown already signalled stops the listener before its first
    /// accept (review).
    #[tokio::test]
    async fn a_shutdown_signalled_before_serve_stops_it_at_once() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (tx, rx) = tokio::sync::watch::channel(true);
        let gateway = Gateway::new(
            Arc::new(MemoryBridge::with_topics(["events"])),
            GatewayConfig::default(),
        );
        tokio::time::timeout(Duration::from_secs(2), gateway.serve(listener, rx))
            .await
            .expect("returns without waiting for a change")
            .unwrap();
        drop(tx);
    }

    #[tokio::test]
    async fn shutdown_stops_the_listener_and_a_dropped_sender_does_not() {
        let (addr, stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        assert!(call(addr, 18, 0, 1, &[]).await.is_some());
        stop.send(true).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            TcpStream::connect(addr).await.is_err(),
            "the listener is gone"
        );

        let (addr, stop) = start(Arc::new(MemoryBridge::with_topics(["events"]))).await;
        drop(stop);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(call(addr, 18, 0, 1, &[]).await.is_some(), "still serving");
    }
    /// `fuzz/corpus/kafka_request`, where the fuzz target's committed seeds
    /// live (#729).
    fn fuzz_seed_dir() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/kafka_request")
    }

    /// A request as `answer` receives it: the header, then the body, without
    /// the length prefix the socket read strips.
    fn unframed(key: i16, version: i16, body: &[u8]) -> Vec<u8> {
        let mut e = Encoder::new();
        e.i16(key);
        e.i16(version);
        e.i32(7);
        e.nullable_string(Some("seed-client"));
        e.raw(body);
        e.into_vec()
    }

    /// The seeds: every served api at its lowest and highest served version,
    /// with bodies the gateway's own tests send.
    fn fuzz_seeds() -> Vec<(String, Vec<u8>)> {
        let metadata = |version: i16| {
            let mut e = Encoder::new();
            e.array_len(1);
            e.string("events");
            if version >= 4 {
                e.bool(false);
            }
            if version >= 8 {
                e.bool(false);
                e.bool(false);
            }
            e.into_vec()
        };
        let list_offsets = |version: i16| {
            let mut e = Encoder::new();
            e.i32(-1);
            if version >= 2 {
                e.i8(0);
            }
            e.array_len(1);
            e.string("events");
            e.array_len(1);
            e.i32(0);
            if version >= 4 {
                e.i32(-1);
            }
            e.i64(-2);
            e.into_vec()
        };
        let records = batch_bytes(&["one", "two"], true);
        let sequenced = sequenced_batch_bytes(&["three"], 5, 1, 0);
        let mut both = records.clone();
        both.extend_from_slice(&sequenced);
        let assignment = consumer_assignment("events", &[0, 1]);
        let mut seeds = Vec::new();
        for key in [
            ApiKey::Produce,
            ApiKey::Fetch,
            ApiKey::ListOffsets,
            ApiKey::Metadata,
            ApiKey::ApiVersions,
            ApiKey::InitProducerId,
            ApiKey::FindCoordinator,
            ApiKey::JoinGroup,
            ApiKey::SyncGroup,
            ApiKey::Heartbeat,
            ApiKey::LeaveGroup,
            ApiKey::OffsetCommit,
            ApiKey::OffsetFetch,
        ] {
            let (low, high) = key.version_range();
            for version in [low, high] {
                let body = match key {
                    ApiKey::Produce => produce_body("events", 0, -1, None, &both),
                    ApiKey::Fetch => fetch_body(version, "events", 0, 0, 100),
                    ApiKey::ListOffsets => list_offsets(version),
                    ApiKey::Metadata => metadata(version),
                    ApiKey::ApiVersions => Vec::new(),
                    ApiKey::InitProducerId => init_producer_id_body(None),
                    ApiKey::FindCoordinator => find_coordinator_body(version, "group-a", 0),
                    ApiKey::JoinGroup => {
                        join_body(version, "group-a", "", &[("range", &b"\x00\x01"[..])])
                    }
                    ApiKey::SyncGroup => sync_body(
                        version,
                        "group-a",
                        1,
                        "member-1",
                        &[("member-1", assignment.as_slice())],
                    ),
                    ApiKey::Heartbeat => heartbeat_body(version, "group-a", 1, "member-1"),
                    ApiKey::LeaveGroup => leave_body("group-a", "member-1"),
                    ApiKey::OffsetCommit => offset_commit_body(
                        version,
                        "group-a",
                        1,
                        "member-1",
                        "events",
                        0,
                        42,
                        Some("seed"),
                    ),
                    ApiKey::OffsetFetch => {
                        offset_fetch_body(version, "group-a", Some(&[("events", &[0, 1][..])]))
                    }
                };
                seeds.push((
                    format!("api-{:02}-v{version}", key.as_i16()),
                    unframed(key.as_i16(), version, &body),
                ));
            }
        }
        // The RECORDS field on its own, which the target also decodes raw.
        seeds.push(("records-two-batches".to_owned(), both));
        seeds
    }

    /// Rewrites the committed seeds. Run on purpose after a format change:
    /// `cargo test -p vtop-kafka -- --ignored write_fuzz_seeds`.
    #[test]
    #[ignore = "writes fuzz/corpus/kafka_request; run on purpose"]
    fn write_fuzz_seeds() {
        let dir = fuzz_seed_dir();
        std::fs::create_dir_all(&dir).unwrap();
        for (name, bytes) in fuzz_seeds() {
            std::fs::write(dir.join(format!("{name}.seed")), bytes).unwrap();
        }
    }

    /// #729: every committed request seed decodes, header and whole body, as
    /// the gateway dispatches it, so the fuzzer starts inside every decoder;
    /// and every served api has one.
    #[test]
    fn the_committed_fuzz_seeds_decode() {
        let mut served = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(fuzz_seed_dir()).unwrap() {
            let path = entry.unwrap().path();
            // Only the committed seeds: a local fuzzing run leaves the inputs it
            // found here too (git-ignored), and those may rightly not decode.
            if path.extension().and_then(|e| e.to_str()) != Some("seed") {
                continue;
            }
            let bytes = std::fs::read(&path).unwrap();
            let name = path.display().to_string();
            if name.contains("records-") {
                assert!(!decode_all(&bytes).is_empty(), "{name}");
                continue;
            }
            let mut d = Decoder::new(&bytes);
            let Ok(HeaderVerdict::Serve(header)) = RequestHeader::decode(&mut d) else {
                panic!("{name}: the header is not served");
            };
            let key = ApiKey::from_i16(header.api_key).unwrap();
            let version = header.api_version;
            let decoded = match key {
                ApiKey::ApiVersions => Ok(()),
                ApiKey::Metadata => consumed(decode_metadata(&mut d, version), &d, "m").map(drop),
                ApiKey::Produce => consumed(decode_produce(&mut d, version), &d, "p").map(drop),
                ApiKey::Fetch => consumed(decode_fetch(&mut d, version), &d, "f").map(drop),
                ApiKey::ListOffsets => {
                    consumed(decode_list_offsets(&mut d, version), &d, "l").map(drop)
                }
                ApiKey::InitProducerId => {
                    consumed(decode_init_producer_id(&mut d, version), &d, "i").map(drop)
                }
                ApiKey::FindCoordinator => {
                    consumed(decode_find_coordinator(&mut d, version), &d, "c").map(drop)
                }
                ApiKey::JoinGroup => {
                    consumed(decode_join_group(&mut d, version), &d, "j").map(drop)
                }
                ApiKey::SyncGroup => {
                    consumed(decode_sync_group(&mut d, version), &d, "s").map(drop)
                }
                ApiKey::Heartbeat => consumed(decode_heartbeat(&mut d, version), &d, "h").map(drop),
                ApiKey::LeaveGroup => {
                    consumed(decode_leave_group(&mut d, version), &d, "v").map(drop)
                }
                ApiKey::OffsetCommit => {
                    consumed(decode_offset_commit(&mut d, version), &d, "o").map(drop)
                }
                ApiKey::OffsetFetch => {
                    consumed(decode_offset_fetch(&mut d, version), &d, "e").map(drop)
                }
            };
            decoded.unwrap_or_else(|error| panic!("{name}: {error}"));
            served.insert(header.api_key);
        }
        assert_eq!(served.len(), 13, "a served api has no seed: {served:?}");
    }

    /// The clock of the groups goes on after a sweep that panics, and stops when
    /// it is told to.
    #[tokio::test]
    async fn a_sweep_that_panics_does_not_end_the_next_ones() {
        let (stop, stopped) = tokio::sync::watch::channel(false);
        let sweeps = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let swept = Arc::clone(&sweeps);
        let sweeper = tokio::spawn(sweep_until(stopped, move |_| {
            let earlier = swept.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            assert!(earlier > 1, "the first two fail");
        }));
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while sweeps.load(std::sync::atomic::Ordering::SeqCst) < 4 {
            assert!(!sweeper.is_finished(), "nobody sweeps any more");
            assert!(std::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(20), sweeper)
            .await
            .expect("it ends")
            .unwrap();
    }
}
