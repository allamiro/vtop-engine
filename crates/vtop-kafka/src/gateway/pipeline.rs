//! A session with several produce requests in the backend at once (#596).
//!
//! [`Gateway::session`] answers each request before it reads the next, so a
//! producer that keeps five requests on the wire still has one in the broker,
//! and every one of them pays an fsync and a quorum round of its own. With
//! `max_in_flight_produce` above 1 a connection is served here instead.
//!
//! What a client can see stays as it was:
//!
//! - **Records keep the order they were sent in.** A set is handed to the
//!   backend only after the one before it has its place in the log's order
//!   ([`Bridge::produce_ordered`]).
//! - **Answers keep the order of the requests.** Only the oldest is written.
//! - **Only an idempotent producer's sets go side by side**, one partition to a
//!   request. Everything else waits until nothing is under way and is then
//!   served as [`Gateway::session`] serves it: without sequences the log could
//!   not tell a set that is sent again from a new one.
//!
//! What can go wrong is that an early set fails while later ones are already
//! on their way. The log takes nothing past a hole, so it refuses them as out
//! of order, and that is the one answer a client may not get for it: it tells a
//! producer that its own count is wrong, and some end there. The client did
//! nothing wrong and is about to send the early set again. [`Told`] knows that,
//! because it sees the answers in the order of the requests.
//!
//! Everything here is bounded: requests and bytes of a connection, and the
//! sets beside others over all connections. The records of one producer are
//! bounded by the backend, which knows its log's retry window.

use super::{
    consumed, shutdown_signalled, write_reply, Answer, Gateway, Reads, INITIAL_FRAME_CAPACITY,
};
use crate::api::{decode_produce, encode_produce, ProducePartitionResponse, ProduceRequest};
use crate::api::{ProduceTopic, ProduceTopicResponse};
use crate::messages::{write_response_header, ApiKey, ErrorCode, HeaderVerdict, RequestHeader};
use crate::wire::{Decoder, Encoder};
use futures::stream::FuturesOrdered;
use futures::{FutureExt, StreamExt};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Sets that may be under way beside another one of their connection, over all
/// connections.
///
/// Each holds a thread of the runtime's blocking pool until its quorum
/// answers, and the replica plane needs threads of the same pool to reach that
/// quorum. Every session has its first set for free, as it always had, so
/// nothing waits for a permit for ever. 256 sessions and these stay well below
/// the 512 threads the pool has.
pub(super) const MAX_EXTRA_PRODUCES: usize = 128;

/// Producers a session remembers failed sets of, at most.
const MAX_TOLD: usize = 1024;

/// Failed sets a session remembers of one producer, at most. A Kafka client
/// has five under way; of more than this the highest is forgotten.
const MAX_TOLD_SETS: usize = 16;

/// The longest topic name Kafka allows. A longer one is no topic of this
/// gateway, and is not worth remembering.
const MAX_TOPIC_NAME: usize = 249;

/// What a set that goes side by side with others carries to the backend.
pub(super) struct Pipelined {
    /// Used once the next set may follow. Dropped without that, it says the
    /// same: the set is done, whatever became of it.
    pub(super) ordered: oneshot::Sender<()>,
    /// Its share of [`MAX_EXTRA_PRODUCES`]. It lives as long as the work on the
    /// blocking pool, not as long as the client waits.
    pub(super) slot: Option<Arc<OwnedSemaphorePermit>>,
}

/// An idempotent producer's place in one partition.
type Lane = (String, i32, i64, i16);

/// What the headers of a partition's batches say about its set, before
/// anything is judged or decompressed: a set that is refused on the way to the
/// backend has to be known as well.
struct Declared {
    lane: Lane,
    first: i64,
    end: i64,
}

/// A Produce request that could be decoded.
struct Produce {
    correlation_id: i32,
    version: i16,
    request: ProduceRequest,
    /// One for each partition entry, in order.
    sets: Vec<Option<Declared>>,
    /// It may go beside other ones.
    joins: bool,
}

/// A request that has been read and not started.
struct Held {
    request: Request,
    /// Its bytes, counted against the connection's.
    bytes: OwnedSemaphorePermit,
    /// It has been counted as one that waited for a permit.
    waited: bool,
}

enum Request {
    Produce(Produce),
    /// Any other one, or one that cannot be decoded: [`Gateway::answer`] says
    /// what is wrong with it.
    Other(Vec<u8>),
}

/// A set that went beside others, done.
struct Done {
    correlation_id: i32,
    version: i16,
    sets: Vec<Option<Declared>>,
    topics: Result<Vec<ProduceTopicResponse>, String>,
    _bytes: OwnedSemaphorePermit,
}

enum Start {
    Beside(Option<Arc<OwnedSemaphorePermit>>),
    /// By itself, as a session of one request at a time would serve it.
    Alone,
    Later,
}

enum Event {
    Answered(Option<Done>),
    /// The newest set has its place.
    Ordered,
    Read(std::io::Result<Option<Held>>),
    Idle,
    Shutdown,
}

impl Gateway {
    pub(super) async fn pipelined_session(
        self: Arc<Self>,
        socket: TcpStream,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        let reads = Reads::default();
        let mut told = Told::default();
        let (reader, mut writer) = socket.into_split();
        let bytes = Arc::new(Semaphore::new(
            self.config.max_frame_bytes.min(Semaphore::MAX_PERMITS),
        ));
        // A frame's length has come, and its body is on the way.
        let arriving = AtomicBool::new(false);
        // A stream, because a frame that is half read must go on where it was
        // after another branch of the `select!` was taken.
        let frames = {
            let (gateway, bytes, arriving) = (&*self, &bytes, &arriving);
            futures::stream::unfold(reader, move |mut reader| async move {
                let read = gateway.read_frame(&mut reader, bytes, arriving).await;
                Some((read, reader))
            })
        };
        tokio::pin!(frames);
        // Cleared at the end of the connection, and at shutdown.
        let mut reading = true;
        let mut held: Option<Held> = None;
        let mut in_flight = FuturesOrdered::new();
        // Of the newest set, until it has its place.
        let mut ordering: Option<oneshot::Receiver<()>> = None;
        let mut quiet_since = Instant::now();
        loop {
            if let Some(mut next) = held.take() {
                match self.may_start(&mut next, in_flight.is_empty(), ordering.is_none()) {
                    // Read whole, but after the gateway closed: dropped, as by
                    // `session`, so that no bridge call starts after that.
                    _ if self.closed.load(Ordering::SeqCst) => reading = false,
                    Start::Beside(slot) => {
                        let (ordered, is_ordered) = oneshot::channel();
                        ordering = Some(is_ordered);
                        let gateway = Arc::clone(&self);
                        let set = async move { gateway.append(next, ordered, slot).await };
                        in_flight.push_back(set.boxed());
                    }
                    Start::Alone => {
                        let answer = self.answer_alone(next.request, &reads, &mut told).await;
                        if !self.send(&mut writer, answer).await? {
                            return Ok(());
                        }
                        quiet_since = Instant::now();
                    }
                    Start::Later => held = Some(next),
                }
            }
            if !reading && held.is_none() && in_flight.is_empty() {
                return Ok(());
            }
            let room = in_flight.len() < self.config.max_in_flight_produce;
            let may_read = reading && held.is_none() && room;
            let quiet = may_read && in_flight.is_empty() && !arriving.load(Ordering::SeqCst);
            let event = tokio::select! {
                done = in_flight.next(), if !in_flight.is_empty() => Event::Answered(done),
                () = placed(&mut ordering), if ordering.is_some() => Event::Ordered,
                read = frames.next(), if may_read => {
                    Event::Read(read.unwrap_or(Ok(None)))
                }
                () = tokio::time::sleep_until(quiet_since + self.config.idle_timeout), if quiet => {
                    Event::Idle
                }
                () = shutdown_signalled(&mut shutdown), if reading => Event::Shutdown,
            };
            match event {
                Event::Answered(None) => {}
                Event::Answered(Some(done)) => {
                    let answer =
                        told.answer(done.correlation_id, done.version, &done.sets, done.topics);
                    if !self.send(&mut writer, answer).await? {
                        return Ok(());
                    }
                    quiet_since = Instant::now();
                }
                Event::Ordered => ordering = None,
                Event::Read(Ok(Some(next))) => held = Some(next),
                // The client sends no more, or nothing that can be read. What
                // it sent before that is still answered.
                Event::Read(Ok(None)) => reading = false,
                // Gone. What is under way runs on, and is counted in `jobs`.
                Event::Read(Err(error)) => return Err(error),
                // The length came while this was waited for.
                Event::Idle if arriving.load(Ordering::SeqCst) => {}
                Event::Idle => {
                    tracing::debug!("kafka session idle past the limit; connection closed");
                    return Ok(());
                }
                // Every set in the backend is answered, within its own
                // deadline, and nothing else is started.
                Event::Shutdown => {
                    tracing::debug!(
                        in_flight = in_flight.len(),
                        "kafka session stops reading on shutdown"
                    );
                    reading = false;
                    held = None;
                }
            }
        }
    }

    /// The next request, or `None` when there is none: the client closed the
    /// connection, or sent a frame that is refused.
    async fn read_frame(
        &self,
        socket: &mut OwnedReadHalf,
        bytes: &Arc<Semaphore>,
        arriving: &AtomicBool,
    ) -> std::io::Result<Option<Held>> {
        let len = match socket.read_i32().await {
            Ok(len) => len,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error),
        };
        arriving.store(true, Ordering::SeqCst);
        let Some(len) = self.frame_length(len) else {
            return Ok(None);
        };
        // Before the body is read, so the connection holds no more than one
        // frame may have. A frame of the largest size waits until it is alone.
        let share = u32::try_from(len).unwrap_or(u32::MAX);
        let bytes = Arc::clone(bytes)
            .acquire_many_owned(share)
            .await
            .map_err(|_closed| std::io::Error::other("the connection takes no more requests"))?;
        let mut body = Vec::with_capacity(len.min(INITIAL_FRAME_CAPACITY));
        if !self.read_body(socket, len, &mut body).await? {
            return Ok(None);
        }
        arriving.store(false, Ordering::SeqCst);
        Ok(Some(Held {
            request: self.parse(body),
            bytes,
            waited: false,
        }))
    }

    fn parse(&self, body: Vec<u8>) -> Request {
        let mut d = Decoder::new(&body);
        let header = match RequestHeader::decode(&mut d) {
            Ok(HeaderVerdict::Serve(header)) if header.api_key == ApiKey::Produce.as_i16() => {
                header
            }
            _ => return Request::Other(body),
        };
        let decoded = decode_produce(&mut d, header.api_version);
        let Ok(request) = consumed(decoded, &d, "Produce") else {
            return Request::Other(body);
        };
        let sets = declared_sets(&request.topics);
        // One partition: the sets of a request share its deadline and are
        // appended one after another, so the second could not be given its
        // place before the first is done.
        let joins = request.acks != 0
            && request.transactional_id.is_none()
            && matches!(sets.as_slice(), [Some(set)] if self.leads(set.lane.1));
        Request::Produce(Produce {
            correlation_id: header.correlation_id,
            version: header.api_version,
            request,
            sets,
            joins,
        })
    }

    /// How `next` is served now, if it is. `first` says that nothing is under
    /// way, `placed` that the newest set has its place.
    fn may_start(&self, next: &mut Held, first: bool, placed: bool) -> Start {
        let joins = matches!(&next.request, Request::Produce(produce) if produce.joins);
        match (joins, first) {
            (false, true) => Start::Alone,
            (true, true) => Start::Beside(None),
            (true, false) if placed => {
                if let Ok(slot) = Arc::clone(&self.extra_produces).try_acquire_owned() {
                    return Start::Beside(Some(Arc::new(slot)));
                }
                // It is looked at again after each answer of this connection,
                // and after the last it needs no permit.
                if !std::mem::replace(&mut next.waited, true) {
                    self.refusals.produce_waited();
                }
                Start::Later
            }
            _ => Start::Later,
        }
    }

    async fn append(
        &self,
        next: Held,
        ordered: oneshot::Sender<()>,
        slot: Option<Arc<OwnedSemaphorePermit>>,
    ) -> Done {
        let Request::Produce(produce) = next.request else {
            unreachable!("only a decoded Produce goes beside others");
        };
        Done {
            correlation_id: produce.correlation_id,
            version: produce.version,
            sets: produce.sets,
            topics: self
                .produce(produce.request, Some(Pipelined { ordered, slot }))
                .await,
            _bytes: next.bytes,
        }
    }

    async fn answer_alone(&self, request: Request, reads: &Reads, told: &mut Told) -> Answer {
        match request {
            Request::Other(body) => self.answer(&body, reads).await,
            // What a set is told when it goes alone counts for the later ones
            // as well: the next may be one that joins others.
            Request::Produce(produce) => {
                let topics = self.produce(produce.request, None).await;
                told.answer(
                    produce.correlation_id,
                    produce.version,
                    &produce.sets,
                    topics,
                )
            }
        }
    }

    /// Write one answer. `false` when the connection is over.
    async fn send(&self, writer: &mut OwnedWriteHalf, answer: Answer) -> std::io::Result<bool> {
        match answer {
            Answer::Reply(body) => {
                let taken = write_reply(writer, &body, self.config.idle_timeout).await?;
                if !taken {
                    tracing::warn!(
                        "kafka response not accepted within the idle limit; connection closed"
                    );
                }
                Ok(taken)
            }
            Answer::Close(reason) => {
                tracing::warn!(%reason, "kafka request refused; connection closed");
                Ok(false)
            }
            Answer::Refused => Ok(false),
        }
    }
}

/// Resolves when the set behind `ordering` has its place, or is done.
async fn placed(ordering: &mut Option<oneshot::Receiver<()>>) {
    match ordering {
        Some(ordering) => {
            let _ = ordering.await;
        }
        None => std::future::pending().await,
    }
}

/// The set of each partition entry of a request, in order.
fn declared_sets(topics: &[ProduceTopic]) -> Vec<Option<Declared>> {
    let mut sets = Vec::new();
    for topic in topics {
        for partition in &topic.partitions {
            let set = partition.records.as_deref().and_then(declared_set);
            sets.push(set.map(|(producer, first, end)| Declared {
                lane: (topic.name.clone(), partition.index, producer.0, producer.1),
                first,
                end,
            }));
        }
    }
    sets
}

/// The producer id and epoch, the first sequence and the one after the last,
/// as the headers of a field's batches have them. `None` for a field that names
/// no producer. A field that is malformed may get any answer: it is refused for
/// good, and nothing is remembered of it.
fn declared_set(mut bytes: &[u8]) -> Option<((i64, i16), i64, i64)> {
    /// A v2 batch up to its records: the field offsets are in `records`.
    const HEADER: usize = 61;
    fn at<const N: usize>(batch: &[u8], offset: usize) -> Option<[u8; N]> {
        batch.get(offset..offset + N)?.try_into().ok()
    }
    let mut set: Option<((i64, i16), i64, i64)> = None;
    while bytes.len() >= HEADER && bytes[16] == 2 {
        let producer = (
            i64::from_be_bytes(at(bytes, 43)?),
            i16::from_be_bytes(at(bytes, 51)?),
        );
        let first = i64::from(i32::from_be_bytes(at(bytes, 53)?));
        let records = i64::from(i32::from_be_bytes(at(bytes, 57)?).max(0));
        if producer.0 < 0 || producer.1 < 0 || first < 0 {
            return None;
        }
        let (_, _, end) = set.get_or_insert((producer, first, first));
        *end += records;
        let declared = i32::from_be_bytes(at(bytes, 8)?);
        let len = usize::try_from(declared).ok()?.checked_add(12)?;
        bytes = bytes.get(len..)?;
    }
    set
}

/// The codes a client answers by sending the same set again, with the same
/// sequences: retriable for the Java producer and for librdkafka both.
fn sent_again(code: ErrorCode) -> bool {
    matches!(
        code,
        ErrorCode::RequestTimedOut
            | ErrorCode::NotLeaderOrFollower
            | ErrorCode::LeaderNotAvailable
            | ErrorCode::KafkaStorageError
            | ErrorCode::UnknownTopicOrPartition
            | ErrorCode::CorruptMessage
    )
}

/// What this connection's producers were told, as far as it explains later
/// answers: for each, the sets that failed in a way it will send again, until
/// they have landed.
///
/// A later set that the log then calls out of order is only behind one of
/// those. It is told to come again as well, and is remembered like them: when
/// the first one lands, the rest is still to come. Wherever the earlier set
/// failed (in the broker, at the gateway's own deadline, or on a bridge that
/// has been replaced since) the client heard of it here, before it hears of the
/// later one.
///
/// A set that then fails for good is forgotten: the client will not send it
/// again, and has to hear that the ones after it are out of order.
#[derive(Default)]
struct Told {
    /// By the first sequence of each set.
    failed: HashMap<Lane, BTreeMap<i64, ErrorCode>>,
    order: VecDeque<Lane>,
}

impl Told {
    /// The answer to a request, from what became of its sets.
    fn answer(
        &mut self,
        correlation_id: i32,
        version: i16,
        sets: &[Option<Declared>],
        topics: Result<Vec<ProduceTopicResponse>, String>,
    ) -> Answer {
        let mut topics = match topics {
            Ok(topics) => topics,
            Err(close) => return Answer::Close(close),
        };
        let answers = topics
            .iter_mut()
            .flat_map(|topic| topic.partitions.iter_mut());
        for (set, answer) in sets.iter().zip(answers) {
            if let Some(set) = set {
                self.judge(set, answer);
            }
        }
        let mut out = Encoder::new();
        write_response_header(&mut out, correlation_id, false);
        encode_produce(&mut out, version, &topics);
        Answer::Reply(out.into_vec())
    }

    /// Note what `set` is about to be told, or change it.
    fn judge(&mut self, set: &Declared, answer: &mut ProducePartitionResponse) {
        let before = self.failed.get(&set.lane).and_then(|failed| {
            let (first, code) = failed.range(..set.first).next()?;
            Some((*first, *code))
        });
        match (answer.error, before) {
            // Delivered, and with it everything before it: the log has no
            // holes.
            (ErrorCode::None | ErrorCode::DuplicateSequenceNumber, _) => {
                self.forget(&set.lane, |first| first < set.end);
            }
            (ErrorCode::OutOfOrderSequenceNumber, Some((first, code))) => {
                tracing::info!(
                    topic = set.lane.0,
                    partition = set.lane.1,
                    producer_id = set.lane.2,
                    producer_epoch = set.lane.3,
                    first_sequence = set.first,
                    missing = first,
                    "kafka produce told to retry, not that it is out of order: an earlier set of \
                     this producer failed at sequence {first}, and is to come again first"
                );
                answer.error = code;
                answer.error_message = Some(format!(
                    "an earlier set of this producer failed at sequence {first} and has to be \
                     sent again before this one"
                ));
                self.remember(set, code);
            }
            // Only the two codes that say what to do about it: another broker
            // may be the one to ask, or this one, later.
            (ErrorCode::NotLeaderOrFollower, _) => {
                self.remember(set, ErrorCode::NotLeaderOrFollower);
            }
            (code, _) if sent_again(code) => self.remember(set, ErrorCode::RequestTimedOut),
            _ => self.forget(&set.lane, |first| first == set.first),
        }
    }

    fn remember(&mut self, set: &Declared, code: ErrorCode) {
        if set.lane.0.len() > MAX_TOPIC_NAME {
            return;
        }
        if !self.failed.contains_key(&set.lane) {
            self.order.push_back(set.lane.clone());
            if self.order.len() > MAX_TOLD {
                if let Some(oldest) = self.order.pop_front() {
                    self.failed.remove(&oldest);
                }
            }
        }
        let failed = self.failed.entry(set.lane.clone()).or_default();
        failed.insert(set.first, code);
        if failed.len() > MAX_TOLD_SETS {
            failed.pop_last();
        }
    }

    fn forget(&mut self, lane: &Lane, which: impl Fn(i64) -> bool) {
        let Some(failed) = self.failed.get_mut(lane) else {
            return;
        };
        failed.retain(|first, _| !which(*first));
        if failed.is_empty() {
            self.failed.remove(lane);
            self.order.retain(|other| other != lane);
        }
    }
}

#[cfg(test)]
mod tests;
