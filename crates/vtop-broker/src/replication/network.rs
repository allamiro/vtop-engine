//! Persistent mTLS leader→follower replication streams (#186).
//!
//! [`NetworkedReplicaSet`] implements [`ReplicaSet`] over pipelined VTOP wire
//! frames. Per-follower outstanding-batch / byte windows bound memory and keep
//! a slow non-quorum replica from stalling producer acks indefinitely.
//! Reconnect probes follower status and retransmits from a bounded buffer when
//! the gap is still covered; sealed-segment transfer remains deferred.

use super::follower_position::Confirmed;
use super::{FollowerLink, InProcessFollower, ReplicaQuorumResult, ReplicaSet};
use crate::fencing_epochs::EpochStart;
use crate::inherited::FencedHistory;
use crate::memory_budget::{FollowerBudget, FollowerReservation, MemoryBudgetPool};
use crate::missing_records::{
    has_records_of_another_history, MissingRecords, AN_EMPTY_LOG, GIVES_WAY_FOR,
};
use crate::BrokerResult;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::{Handle, Runtime};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout, timeout_at};
use tokio_rustls::client::TlsStream as ClientTlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use uuid::Uuid;
use vtop_meta::transport::tls::shown;
use vtop_meta::transport::{
    judge_dialect, tls_handshake_hint, warn_rate_limited, with_tls_handshake_hint, ConnectionLimit,
    DialectVerdict, MaybeTls, DEFAULT_MAX_REPLICA_CONNECTIONS,
};
use vtop_meta::FollowerPosition;
use vtop_protocol::{
    read_frame, write_frame, CommittedHwmUpdate, ErrorCode, ErrorResponse, Message, ProtocolError,
    ProtocolLimits, RangeIdentity, ReplicaAppendBatchRequest, ReplicaAppendRequest,
    ReplicaAppendResponse, ReplicaStatusRequest, ReplicaStatusResponse, WireFrame,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_RECORDS,
};

pub(crate) const REPLICA_LIMITS: ProtocolLimits = ProtocolLimits {
    max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
    max_records: DEFAULT_MAX_RECORDS,
};

/// mTLS material for a replica peer (leader client or follower server).
pub struct ReplicaTlsMaterial {
    pub certificate_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub trust_roots: RootCertStore,
}

/// Per-follower flow-control and timeout knobs.
#[derive(Clone, Debug)]
pub struct FlowControlConfig {
    pub max_inflight_batches: usize,
    pub max_inflight_bytes: usize,
    pub ack_timeout: Duration,
    pub connect_timeout: Duration,
    pub reconnect_backoff: Duration,
    /// Bound of recently sent batches retained for reconnect catch-up.
    pub max_retransmission_bytes: usize,
    /// How this leader opens each follower session (#634): the hello it
    /// sends and the finalized level it holds followers to.
    pub version: super::version::ReplicaVersionPolicy,
}

impl Default for FlowControlConfig {
    fn default() -> Self {
        Self {
            max_inflight_batches: 16,
            max_inflight_bytes: 4 * 1024 * 1024,
            ack_timeout: Duration::from_secs(2),
            connect_timeout: Duration::from_secs(2),
            reconnect_backoff: Duration::from_millis(50),
            max_retransmission_bytes: 8 * 1024 * 1024,
            version: super::version::ReplicaVersionPolicy::default(),
        }
    }
}

impl FlowControlConfig {
    /// How long a session with `unanswered` bytes on the way may be silent,
    /// or one write may take, before the session is closed and opened again.
    /// A follower that hangs, or a path that drops packets without a reset,
    /// never ends the stream by itself, and the kernel takes about 15 minutes
    /// to give it up. Not a verdict on a slow follower: every answer starts the
    /// time again, and a slow link gets the time its bytes need.
    fn silence_allowed(&self, unanswered: usize) -> Duration {
        const SLOWEST_BYTES_PER_SECOND: f64 = 128.0 * 1024.0;
        self.ack_timeout * 5 + Duration::from_secs_f64(unanswered as f64 / SLOWEST_BYTES_PER_SECOND)
    }
}

/// Dial target for one follower replica.
#[derive(Clone, Debug)]
pub struct NetworkFollowerConfig {
    pub node_id: Uuid,
    /// Where the follower was, last time its name was looked up.
    pub addr: SocketAddr,
    /// The `host:port` this follower was configured under, when it was a name.
    ///
    /// Kept because `addr` goes stale (#367). A follower whose pod is replaced
    /// returns at a different address, and a leader that resolved the name
    /// once at startup reconnects to the old one for the rest of its life —
    /// with a bounded connect timeout and a reconnect backoff, so it looks
    /// exactly like a follower that is merely down, forever, and quorum
    /// silently shrinks by one.
    ///
    /// `None` for a follower given as a literal address, which is what the
    /// deterministic harnesses do: there is nothing to look up again.
    pub host: Option<String>,
    /// Expected server certificate name (SNI / rustls ServerName).
    pub server_name: String,
}

/// How often one follower's name may be looked up again.
///
/// The reconnect loop retries on a 50 ms backoff, and re-resolving on each
/// would be twenty name queries a second for a follower that is simply down.
/// A quarter second still finds a follower that moved within one connect
/// timeout of it happening.
const FOLLOWER_RERESOLVE_INTERVAL: Duration = Duration::from_millis(250);

/// The address `host` names now, or `None` if the lookup gave nothing in time.
///
/// A lookup that fails is deliberately not an answer: the caller keeps the
/// address it had, because a resolver hiccup is not evidence that a peer
/// moved and replacing a working address with nothing would make a reachable
/// replica unreachable.
///
/// BOUNDED, and the bound is the caller's (review). Every caller of this sits
/// on a path that already has a deadline — a connect timeout, a probe budget
/// — and an unbounded name lookup would quietly become the longest thing on
/// it. A resolver that stalls costs `within` and no more; the next attempt
/// asks again.
pub async fn address_now(host: &str, within: Duration) -> Option<SocketAddr> {
    match tokio::time::timeout(within, tokio::net::lookup_host(host)).await {
        Ok(Ok(mut addrs)) => addrs.next(),
        Ok(Err(error)) => {
            // Said rather than swallowed: a misspelt peer and a transient DNS
            // race look identical from the outside, and only one of them is
            // worth an operator's attention (review).
            vtop_log::stderr_line!("could not resolve replica peer {host:?}: {error}");
            None
        }
        Err(_) => {
            vtop_log::stderr_line!("resolving replica peer {host:?} exceeded {within:?}");
            None
        }
    }
}

/// What a leader's follower sessions reconcile against (#641): the range, the
/// epoch this leader holds, and which epoch wrote each stretch of its log,
/// read at the moment a session opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderLineageSnapshot {
    pub range: RangeIdentity,
    pub fencing_epoch: u64,
    pub epoch_starts: Vec<crate::fencing_epochs::EpochStart>,
}

/// The leader a [`NetworkedReplicaSet`] replicates for, as its follower
/// sessions need to see it (#641). See
/// [`NetworkedReplicaSet::reconcile_followers_against`].
pub trait LeaderLineage: Send + Sync {
    /// `None` while this leader holds no live grant at the epoch it would
    /// fence at. May block briefly; the driver calls it off the runtime.
    fn leader_lineage(&self) -> Option<LeaderLineageSnapshot>;

    /// Read this leader's own log from `from`, as appends a follower can
    /// apply, for a follower whose gap the session's retransmission buffer
    /// does not cover (#881). At most about `max_bytes` of record payload.
    ///
    /// The default reads nothing, which leaves such a follower exactly where
    /// it was before log catch-up existed. May block briefly; the driver
    /// calls it off the runtime.
    fn read_catch_up(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        let _ = (from, max_bytes);
        CatchUpRead::Unavailable("this leader cannot read its log for catch-up".to_owned())
    }

    /// [`Self::read_catch_up`] for a request that only compares
    /// ([`ReplicaPeerHandler::compare`]): the records as they are stored. In a
    /// v1 range that is a hash in place of the producer and its epoch, so the
    /// leader need not know the producer.
    fn read_to_compare(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        let _ = (from, max_bytes);
        CatchUpRead::Unavailable("this leader cannot read its log to compare it".to_owned())
    }

    /// The replica `holder`, as it answered the session fence, holds records past
    /// the end of this leader's log, and those below `acknowledged` were
    /// acknowledged. The leader stops if that one can take over
    /// ([`crate::missing_records`]), and says what it did. `same_through` is where
    /// the last records of this log end that the holder was found to hold too, if it
    /// was asked. Returns whether it has to be: only then this is not decided.
    ///
    /// Waits for the locks of an append; the driver calls it off the runtime.
    fn lacks_acknowledged_records(
        &self,
        holder: &FencedHistory,
        acknowledged: u64,
        same_through: Option<u64>,
    ) -> bool {
        let _ = (holder, acknowledged, same_through);
        false
    }

    /// A follower lost records that it confirmed, and gets them again only once
    /// metadata has its position ([`super::follower_position`]). So the next lease
    /// renewal should come soon. Must not block.
    fn ask_for_a_renewal(&self) {}
}

/// What a leader's log holds for a follower behind it (#881). See
/// [`LeaderLineage::read_catch_up`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatchUpRead {
    /// The next appends, contiguous from the offset asked for, at the
    /// leader's current epoch.
    Appends(Vec<ReplicaAppendRequest>),
    /// The leader holds nothing at or above the offset asked for: its own log
    /// ends at `log_end`, which can be below that offset.
    UpToDate { log_end: u64 },
    /// Retention reclaimed the offset asked for: the log starts at
    /// `log_start`, so no append can close the gap. The follower needs a
    /// rebuild (`vtopctl node repair`) — the catch-up horizon is this
    /// leader's log start.
    BelowLogStart { log_start: u64 },
    /// Not readable now: no live grant at the epoch this leader serves, a
    /// v1 range, or a storage error. The session goes on as it would have
    /// without log catch-up.
    Unavailable(String),
}

/// The most records one catch-up read returns, well inside one replica
/// frame's record limit.
const CATCH_UP_MAX_RECORDS: usize = 1_024;

/// Payload bytes one catch-up read aims for, well inside one replica frame.
const CATCH_UP_MAX_BYTES: usize = 1024 * 1024;

/// The most one record read alone may take: what one replica frame carries,
/// less room for the frame around it.
const CATCH_UP_MAX_SINGLE_RECORD_BYTES: usize = DEFAULT_MAX_FRAME_BYTES as usize - 64 * 1024;

/// Why a leader without acknowledged records goes on that wrote others in their place.
const BOTH_SIDES_HAVE_RECORDS: &str =
    "its log has records of its own where the missing ones were, or no history that rules it \
     out. The other replica could then not lead the range, and nobody would";

impl LeaderLineage for crate::LocalBroker {
    fn leader_lineage(&self) -> Option<LeaderLineageSnapshot> {
        // Only a history that is on disk (#727): while a write to it is owed
        // this leader has none to send, and an empty one would let every
        // follower in uncompared.
        //
        // Only an epoch this broker serves, judged as produce judges it. A
        // session fence at someone else's epoch would install a dispute that
        // the real leader of that epoch then settles with its ordinary
        // appends, discarding records it holds and may have acknowledged.
        // A candidate's broker is built before it adopts its grant, holding
        // the configured epoch; this keeps its sessions waiting until then.
        //
        // Epoch 0 is not refused here (#649 review): a static range
        // configured at `fencing_epoch: 0` serves at it with an active lease
        // view, and refusing it left every follower session unopened. A
        // lease-driven broker waiting for its first grant is caught by the
        // inactive lease view instead, whatever epoch it holds.
        let fencing_epoch = {
            let meta = self.meta_fencing_epoch().lock();
            let held = self.held_fencing_epoch();
            if !meta.lease_active || meta.fencing_epoch != held || self.may_acknowledge().is_err() {
                return None;
            }
            held
        };
        // The epoch before the history. An adoption between the two reads
        // puts a newer epoch in the history than the one fenced at, and the
        // follower then treats that entry as this leader's own tail adoption:
        // it keeps a disputed suffix rather than discarding it, the safe side.
        Some(LeaderLineageSnapshot {
            range: self.range().clone(),
            fencing_epoch,
            epoch_starts: self.epoch_starts_if_written()?,
        })
    }

    fn ask_for_a_renewal(&self) {
        self.meta_fencing_epoch().ask_for_a_renewal();
    }

    fn read_catch_up(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        self.read_for_a_follower(from, max_bytes, true)
    }

    fn read_to_compare(&self, from: u64, max_bytes: usize) -> CatchUpRead {
        self.read_for_a_follower(from, max_bytes, false)
    }

    fn lacks_acknowledged_records(
        &self,
        holder: &FencedHistory,
        acknowledged: u64,
        same_through: Option<u64>,
    ) -> bool {
        // As in `read_for_a_follower`. Held until this leader has stopped, so no
        // append can put a record where the missing ones were: with one of its own
        // there, this node could not follow the replica that holds them.
        let view = self.meta_fencing_epoch();
        let meta = view.lock();
        let epoch = self.held_fencing_epoch();
        if !meta.lease_active || meta.fencing_epoch != epoch || self.may_acknowledge().is_err() {
            return false;
        }
        let (_, log_end) = self.local_offsets();
        if log_end >= acknowledged {
            // It wrote there since. The next session compares those records.
            return false;
        }
        let held_by = holder.node_id;
        let wrote_there = || {
            let own = self.written_epoch_starts().unwrap_or_default();
            has_records_of_another_history(&own, &holder.epoch_starts, log_end)
                || same_through.is_some_and(|same| same != log_end)
        };
        let replicas = self.replicas.as_ref().map(|set| set.replication_factor());
        let is_empty = log_end == 0 && replicas.is_some_and(|count| count > 2);
        let goes_on = view
            .give_way
            .refusal(epoch, view.terms.lapses(epoch), log_end)
            .or(is_empty.then_some(AN_EMPTY_LOG))
            .or_else(|| wrote_there().then_some(BOTH_SIDES_HAVE_RECORDS));
        if goes_on.is_none() && same_through.is_none() {
            return true;
        }
        if goes_on.is_none() {
            self.stop_acknowledging();
            view.give_way.give_way(MissingRecords {
                held_by,
                epoch,
                log_end,
                acknowledged,
            });
        }
        // Printed with the view free again: a full stderr makes it wait.
        drop(meta);
        let range = format!("{}/{}", self.range().topic, self.range().range_id);
        let found = format!(
            "range {range}: replica {held_by} holds acknowledged records up to offset \
             {acknowledged} at least, and the log of this leader ends at offset {log_end}. This \
             leader is missing acknowledged records: its disk is an older copy or lost what it \
             had synced, or the disk of a replica that voted for it did"
        );
        match goes_on {
            None => warn_rate_limited(
                &format!("leader-gives-way:{range}"),
                &format!(
                    "{found}. It has stopped serving the range at fencing epoch {epoch}, hands \
                     the lease back, and does not ask for it again until it has those records, or \
                     for {} seconds, so that a replica that holds them leads. If {held_by} takes \
                     over, the others copy the records from it. One that cannot, because \
                     retention there has removed the first record it needs, has to be rebuilt \
                     from it: vtop_broker_follower_below_catch_up_horizon on {held_by} is then 1 \
                     for it, and writes wait for a majority. If {held_by} is down or unreachable, \
                     bring it back within that time. After it this node may lead without the \
                     records, and new ones then take their offsets: to prevent that, stop this \
                     node until the range has a leader",
                    GIVES_WAY_FOR.as_secs()
                ),
            ),
            Some(why) => warn_rate_limited(
                &format!("leader-goes-on:{range}:{held_by}"),
                &format!(
                    "{found}. It goes on all the same, because {why}. Its new records take the \
                     offsets of the missing ones, and the replica counts for no majority. Stop \
                     the producers, keep every replica's directory, and decide which side is to \
                     stay: see \"When the leader is the one missing records\" in the runbook of \
                     VtopRangeShortOfReplicas"
                ),
            ),
        };
        false
    }
}

impl crate::LocalBroker {
    /// `to_append`: with the producers' identities, which an append needs.
    pub(crate) fn read_for_a_follower(
        &self,
        from: u64,
        max_bytes: usize,
        to_append: bool,
    ) -> CatchUpRead {
        // Lock order: the lease view, then the state, as on the produce
        // path. Held through the read, so every record goes out under an
        // epoch this broker served it under and no grant can move between
        // the check and the read.
        let meta = self.meta_fencing_epoch().lock();
        let fencing_epoch = self.held_fencing_epoch();
        if !meta.lease_active || meta.fencing_epoch != fencing_epoch {
            return CatchUpRead::Unavailable(format!(
                "this leader holds no live grant at epoch {fencing_epoch}"
            ));
        }
        if let Err(refusal) = self.may_acknowledge() {
            return CatchUpRead::Unavailable(refusal.message.to_owned());
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let log_start = state.segment.base_offset();
        if from < log_start {
            return CatchUpRead::BelowLogStart { log_start };
        }
        // Only what this leader holds durably: a follower is never handed a
        // record its leader could still lose to a crash.
        let committed = state.segment.committed_offset();
        if from >= committed {
            return CatchUpRead::UpToDate { log_end: committed };
        }
        // A record larger than one read's target still goes, alone (review):
        // the produce path admits any record one replica frame can carry,
        // and a catch-up that could not pass one would strand the follower
        // in front of it.
        let fetched = state
            .segment
            .fetch_through(from, max_bytes.max(1), CATCH_UP_MAX_RECORDS, committed)
            .and_then(|fetched| {
                if fetched.records.is_empty() {
                    state.segment.fetch_through(
                        from,
                        CATCH_UP_MAX_SINGLE_RECORD_BYTES,
                        1,
                        committed,
                    )
                } else {
                    Ok(fetched)
                }
            });
        self.log_health.note_read(
            &self.replica_name(),
            crate::log_health::LogRead {
                from,
                max_bytes: max_bytes.max(1),
                max_records: CATCH_UP_MAX_RECORDS,
                through: committed,
            },
            &fetched,
        );
        let fetched = match fetched {
            Ok(fetched) => fetched,
            Err(vtop_log::LogError::OffsetBelowRange { earliest, .. }) => {
                return CatchUpRead::BelowLogStart {
                    log_start: earliest,
                }
            }
            Err(problem) => {
                return CatchUpRead::Unavailable(format!("reading the log failed: {problem}"))
            }
        };
        // The group bound the range's appends were written under: a rebuilt
        // append may not exceed it, or the follower refuses it as the
        // oversized group no producer ever sent (#881 soak).
        // And one group must fit one segment: the follower rolls once for a
        // group that does not fit its tail, never splits it (review).
        // A v1 segment has the same three limits, in its own header: read
        // through `config()` there, or a v1 range's consecutive produces are
        // merged into one append no follower's append path accepts, and the
        // catch-up is rebuilt the same way at every reconnect.
        let active = state.segment.active();
        let (max_group_bytes, max_group_records) = match active.config_v2() {
            Some(config) => (
                config.max_group_bytes.min(config.max_segment_bytes),
                config.max_segment_records,
            ),
            None => {
                let config = active.config();
                (
                    config.max_group_bytes.min(config.max_segment_bytes),
                    config.max_segment_records,
                )
            }
        };
        // A v1 frame stores the producer identity MERGED with its epoch, and
        // the merge is a hash, so the identity a replica append carries is
        // not in the log: it is recovered below from the producers this
        // leader has admitted (#599). Taken under the lock; the search is not.
        let known_producers = (to_append && self.segment_format() == crate::SegmentFormat::V1)
            .then(|| state.producer_epochs.producers());
        drop(state);
        drop(meta);
        let fetched_records = match known_producers {
            Some(producers) => match resolve_v1_identities(&fetched.records, &producers) {
                Ok(records) => records,
                Err(offset) => {
                    return CatchUpRead::Unavailable(format!(
                        "the record at offset {offset} of a v1 range names a producer this \
                         leader no longer knows, so its identity cannot be re-sent in a \
                         replica append"
                    ))
                }
            },
            None => fetched.records,
        };
        let appends = appends_from_log(
            self.range(),
            fencing_epoch,
            self.node_id(),
            from,
            &fetched_records,
            GroupBound {
                bytes: max_group_bytes,
                records: max_group_records,
            },
        );
        if appends.is_empty() {
            return CatchUpRead::Unavailable(format!(
                "the record at offset {from} cannot be re-sent as a replica append"
            ));
        }
        CatchUpRead::Appends(appends)
    }
}

/// The most epochs tried per known producer when a v1 log's merged
/// identities are resolved (#599), newest first. A producer's epoch is the
/// session counter a client bumps when it restarts, so the one that wrote a
/// record not yet on a follower is at or near its current one.
const V1_IDENTITY_EPOCHS_TRIED: u64 = 256;

/// A v1 range's records with the producer identity and epoch each was
/// admitted under, for re-sending as replica appends (#599).
///
/// A v1 frame holds `storage_producer_id(producer, epoch)` and no epoch. The
/// hash cannot be inverted, but it can be tested against the producers this
/// leader's epoch journal knows: it holds each one's current epoch, and a
/// record not yet on a follower was written by a producer at or near it.
/// Each distinct stored identity is matched, newest epoch first, to the one
/// producer and epoch that hashes to it. `Err(offset)` names the first record
/// whose identity no known producer and epoch accounts for: the caller then
/// sends nothing, as it did for every v1 range before this.
pub(crate) fn resolve_v1_identities(
    records: &[vtop_log::FetchedRecord],
    producers: &[(Uuid, u64)],
) -> Result<Vec<vtop_log::FetchedRecord>, u64> {
    let mut wanted: HashMap<Uuid, Option<(Uuid, u64)>> = records
        .iter()
        .map(|fetched| (fetched.record.producer_id, None))
        .collect();
    for (producer, current) in producers {
        let lowest = current.saturating_sub(V1_IDENTITY_EPOCHS_TRIED - 1);
        for epoch in (lowest..=*current).rev() {
            if let Some(slot) = wanted.get_mut(&crate::storage_producer_id(*producer, epoch)) {
                slot.get_or_insert((*producer, epoch));
            }
        }
        if wanted.values().all(Option::is_some) {
            break;
        }
    }
    records
        .iter()
        .map(|fetched| {
            let (producer_id, producer_epoch) = wanted
                .get(&fetched.record.producer_id)
                .copied()
                .flatten()
                .ok_or(fetched.offset)?;
            let mut resolved = fetched.clone();
            resolved.record.producer_id = producer_id;
            resolved.record.producer_epoch = producer_epoch;
            Ok(resolved)
        })
        .collect()
}

/// The most one rebuilt append may carry: what one group of the range may
/// hold and one segment can take, by encoded bytes and by records.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GroupBound {
    pub(crate) bytes: u64,
    pub(crate) records: u64,
}

/// The part of `appends` below `end`, where the queued stream resumes
/// (#881, review). An append straddling `end` is cut at it, not kept whole:
/// kept whole it would carry the follower into the middle of the queued
/// append, which the follower then refuses for ever (its base below the
/// follower's tip, its end not yet durable there).
pub(crate) fn appends_below(
    appends: Vec<ReplicaAppendRequest>,
    end: u64,
) -> Vec<ReplicaAppendRequest> {
    appends
        .into_iter()
        .filter_map(|mut append| {
            let room = end.checked_sub(append.expected_base_offset)?;
            if room == 0 {
                return None;
            }
            append
                .records
                .truncate(usize::try_from(room).unwrap_or(usize::MAX));
            Some(append)
        })
        .collect()
}

/// Group records read from a leader's log into the replica appends that
/// wrote them: one request per run of records with the same producer, the
/// same producer epoch, and consecutive sequences — the shape a produce
/// replicates, so the follower validates them exactly as it validated the
/// original (#881).
///
/// Stops at the first record no replica append can carry (a non-zero
/// attribute byte: the wire record has none) or the first gap in offsets,
/// so the result is always a contiguous run from `from`. A run is also cut
/// where it would pass `bound`, the limits every group in the range was
/// appended under: consecutive produces from one producer are one run in
/// the log but were never one group.
pub(crate) fn appends_from_log(
    range: &RangeIdentity,
    fencing_epoch: u64,
    leader_node_id: Uuid,
    from: u64,
    records: &[vtop_log::FetchedRecord],
    bound: GroupBound,
) -> Vec<ReplicaAppendRequest> {
    let mut appends: Vec<ReplicaAppendRequest> = Vec::new();
    let mut group_bytes = 0_u64;
    for (index, fetched) in records.iter().enumerate() {
        let record = &fetched.record;
        if Some(fetched.offset) != from.checked_add(index as u64) || record.attributes != 0 {
            break;
        }
        let wire = vtop_protocol::ProduceRecord {
            timestamp_millis: record.timestamp_millis,
            key: record.key.clone(),
            value: record.value.clone(),
        };
        let encoded = vtop_log::RECORD_FRAME_OVERHEAD_BYTES_V2
            .saturating_add(record.key.len() as u64)
            .saturating_add(record.value.len() as u64);
        let extends = appends.last().is_some_and(|last| {
            last.producer_id == record.producer_id
                && last.producer_epoch == record.producer_epoch
                && last
                    .first_sequence
                    .checked_add(last.records.len() as u64)
                    .is_some_and(|next| next == record.sequence)
        }) && group_bytes.saturating_add(encoded) <= bound.bytes
            && appends
                .last()
                .is_some_and(|last| (last.records.len() as u64) < bound.records);
        if extends {
            group_bytes = group_bytes.saturating_add(encoded);
            appends
                .last_mut()
                .expect("checked above")
                .records
                .push(wire);
        } else {
            group_bytes = encoded;
            appends.push(ReplicaAppendRequest {
                range: range.clone(),
                fencing_epoch,
                leader_node_id,
                expected_base_offset: fetched.offset,
                producer_id: record.producer_id,
                producer_epoch: record.producer_epoch,
                first_sequence: record.sequence,
                records: vec![wire],
            });
        }
    }
    appends
}

/// What a follower tells a leader that opens a session: see
/// [`InProcessFollower::session_status`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionStatus {
    /// Where the leader begins to compare.
    pub compare_from: u64,
    /// Where the records that are durable here end, and the comparison.
    pub durable: u64,
    /// Whether the record at `compare_from` was acknowledged, so that a leader
    /// without one there has lost it.
    pub acknowledged_there: bool,
}

/// What a replica says about the highest fencing epoch it knows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HighestEpoch {
    /// Nothing: it is of an older release, or it refused the question. The last
    /// epoch in its history is all there is to go by.
    #[default]
    NotTold,
    /// That it cannot tell: there may be a higher one than its history names.
    Unknown,
    /// At least this one; 0 when it knows none.
    AtLeast(u64),
}

impl HighestEpoch {
    /// The stream that answers [`vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM`].
    fn stream(self) -> u64 {
        match self {
            Self::NotTold => vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM,
            Self::Unknown => vtop_protocol::REPLICA_HIGHEST_EPOCH_UNKNOWN,
            Self::AtLeast(epoch) => epoch,
        }
    }

    fn from_stream(stream_id: u64) -> Self {
        match stream_id {
            // An older replica answers on the stream it was asked on.
            vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM => Self::NotTold,
            vtop_protocol::REPLICA_HIGHEST_EPOCH_UNKNOWN => Self::Unknown,
            epoch => Self::AtLeast(epoch),
        }
    }
}

/// What a replica answers when it is asked for its fencing epochs.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplicaEpochs {
    /// Its epoch history. Empty means unknown, never "no leadership changes".
    pub epoch_starts: Vec<vtop_protocol::ReplicaEpochStart>,
    /// The highest epoch it knows, which can be higher than the last one in its
    /// history.
    pub highest_epoch: HighestEpoch,
}

impl From<crate::fencing_epochs::KnownEpochs> for ReplicaEpochs {
    fn from(known: crate::fencing_epochs::KnownEpochs) -> Self {
        Self {
            epoch_starts: known
                .epoch_starts
                .into_iter()
                .map(|entry| vtop_protocol::ReplicaEpochStart {
                    epoch: entry.epoch,
                    start_offset: entry.start_offset,
                })
                .collect(),
            highest_epoch: known
                .highest_epoch
                .map_or(HighestEpoch::Unknown, HighestEpoch::AtLeast),
        }
    }
}

/// Apply surface hosted by a follower peer server.
pub trait ReplicaPeerHandler: Send + Sync {
    fn node_id(&self) -> Uuid;
    /// Append `request`, sent by `peer`.
    ///
    /// The write verbs (this one, [`Self::apply_append_batch`],
    /// [`Self::observe_hwm`] and [`Self::fence`]) are given what
    /// [`Self::authorize_writer`] is: that method knows the replica set, and
    /// only the replica knows which node of it holds the range's lease (R8).
    /// The fencing epoch in the frame does not say, since any member can copy
    /// it. A handler that delegates passes `peer` on; there is no form of
    /// these without it, so it cannot be lost on the way.
    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)>;
    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)>;
    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)>;
    fn status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<ReplicaStatusResponse, (ErrorCode, String)>;

    /// The answer to the status request a leader opens a session with
    /// ([`vtop_protocol::REPLICA_COMPARE_STREAM`]): see
    /// [`InProcessFollower::session_status`]. The default is [`Self::status`],
    /// which leaves nothing to compare. A handler that passes requests on to a
    /// follower has to pass this one on, and [`Self::compare`].
    fn session_status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<SessionStatus, (ErrorCode, String)> {
        let status = self.status(range)?;
        Ok(SessionStatus {
            compare_from: status.local_committed_offset,
            durable: status.next_offset,
            acknowledged_there: false,
        })
    }

    /// Compare the leader's records with this replica's own, and append nothing
    /// ([`vtop_protocol::REPLICA_COMPARE_STREAM`]): see
    /// [`InProcessFollower::compare_sent_by`].
    fn compare(
        &self,
        _peer: Option<Uuid>,
        _requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this replica has no log to compare".to_owned(),
        ))
    }

    /// Whether the connection's peer may drive this replica's WRITE path: an
    /// append, a high-water-mark update or a fence.
    ///
    /// `peer` is the UUID in the verified certificate's common name, and
    /// `None` on a plaintext plane, which has no identity to judge. A
    /// certificate that chains to the plane's CA proves the peer is trusted
    /// by it, not that it is a member of this range's replica set: where one
    /// CA also signs client certificates, any client would otherwise be able
    /// to append to, or fence, a follower.
    ///
    /// Defaults to allowing, as the plane always did, so a handler that keeps
    /// no replica set is unchanged. The cluster node's handler overrides it.
    fn authorize_writer(&self, _peer: Option<Uuid>) -> Result<(), (ErrorCode, String)> {
        Ok(())
    }

    /// Which fencing epoch wrote each stretch of this replica's log (#240).
    ///
    /// Defaults to empty, which means UNKNOWN rather than "no leadership
    /// changes" — the same answer a replica gives when its vector is absent or
    /// broken, and the same decision it licenses: do not reconcile this
    /// replica's offsets by epoch. Defaulted so a handler that does not track
    /// history is honest by construction instead of failing to compile.
    fn epoch_history(
        &self,
        _range: &vtop_protocol::RangeIdentity,
    ) -> Result<Vec<vtop_protocol::ReplicaEpochStart>, (ErrorCode, String)> {
        Ok(Vec::new())
    }

    /// [`Self::epoch_history`], with the highest epoch this replica knows
    /// ([`vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM`]). One call, so both
    /// come from one role of a node that changes it.
    ///
    /// The default says that it cannot tell the highest epoch. A handler that
    /// passes requests on to a replica has to pass this one on.
    fn known_epochs(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<ReplicaEpochs, (ErrorCode, String)> {
        Ok(ReplicaEpochs {
            epoch_starts: self.epoch_history(range)?,
            highest_epoch: HighestEpoch::Unknown,
        })
    }

    /// Fence this replica and report what it holds at that instant (#240).
    ///
    /// Unlike [`Self::epoch_history`], this defaults to REFUSING rather than to
    /// a benign empty value, and the asymmetry is deliberate. An unknown
    /// history is a fact a caller can safely act on — it means "do not
    /// reconcile me by epoch". An unknown fence is not: the whole point is that
    /// a fenced replica has stopped moving, and a handler that silently
    /// reported success without fencing anything would have its offset counted
    /// toward a promotion boundary while a deposed leader kept writing to it.
    /// That is the bug this message exists to close, so the default must be the
    /// answer that cannot be mistaken for success.
    fn fence(
        &self,
        _peer: Option<Uuid>,
        _range: &vtop_protocol::RangeIdentity,
        _fencing_epoch: u64,
        _leader_epoch_starts: &[crate::fencing_epochs::EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this replica cannot be fenced; its offset must not be counted toward a promotion \
             boundary"
                .to_owned(),
        ))
    }

    /// Which sealed segments of `range` this peer serves for transfer (#270).
    ///
    /// Defaults to refusing, like [`Self::fence`] and unlike
    /// [`Self::epoch_history`], because there is no benign empty answer here:
    /// an empty listing means "nothing sealed", and a peer that reported it
    /// without holding the range would send a repairing follower away
    /// believing there was nothing to fetch.
    fn list_sealed_segments(
        &self,
        _peer: Uuid,
        _range: &vtop_protocol::RangeIdentity,
        _fencing_epoch: u64,
    ) -> Result<Vec<vtop_protocol::SealedSegmentEntry>, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer does not serve sealed-segment transfer".to_owned(),
        ))
    }

    /// Bounded read of one artifact of one sealed segment (#270).
    fn fetch_segment_chunk(
        &self,
        _peer: Uuid,
        _request: &vtop_protocol::FetchSegmentChunkRequest,
    ) -> Result<vtop_protocol::FetchSegmentChunkResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer does not serve sealed-segment transfer".to_owned(),
        ))
    }

    /// Seal the active tail so the sealed prefix reaches the leader's
    /// position (#306).
    ///
    /// Defaults to REFUSING, in the [`Self::fence`] camp: sealing is a
    /// WRITE, and a peer that silently "succeeded" without sealing would
    /// report a tail transferable that is still moving — the answer that
    /// can be mistaken for success is the one this default must not give.
    fn seal_tail(
        &self,
        _peer: Uuid,
        _range: &vtop_protocol::RangeIdentity,
        _fencing_epoch: u64,
    ) -> Result<vtop_protocol::SealTailResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer does not serve sealed-segment transfer".to_owned(),
        ))
    }
}

impl ReplicaPeerHandler for InProcessFollower {
    fn node_id(&self) -> Uuid {
        InProcessFollower::node_id(self)
    }

    fn apply_append(
        &self,
        peer: Option<Uuid>,
        request: &ReplicaAppendRequest,
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.apply_append_sent_by(peer, request)
    }

    fn apply_append_batch(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.apply_append_batch_sent_by(peer, requests)
    }

    fn observe_hwm(
        &self,
        peer: Option<Uuid>,
        update: &CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        self.observe_hwm_sent_by(peer, update)
    }

    fn fence(
        &self,
        peer: Option<Uuid>,
        range: &vtop_protocol::RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[crate::fencing_epochs::EpochStart],
    ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
        if range != self.range() {
            return Err((
                ErrorCode::WrongRange,
                "fence range identity does not match this follower".to_owned(),
            ));
        }
        let outcome = self.fence_sent_by(peer, fencing_epoch, leader_epoch_starts)?;
        Ok(fence_response(outcome))
    }

    fn status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
        if range != self.range() {
            return Err((
                ErrorCode::WrongRange,
                "replica status range identity does not match this follower".to_owned(),
            ));
        }
        self.reopen_if_closed()?;
        // Capped at a kept dispute's start (#611, #616 review): the leader
        // prunes its reconnect buffer by this answer.
        let (local_committed_offset, next_offset) = self.replication_status();
        Ok(ReplicaStatusResponse {
            local_committed_offset,
            next_offset,
        })
    }

    fn session_status(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<SessionStatus, (ErrorCode, String)> {
        // For what it refuses.
        ReplicaPeerHandler::status(self, range)?;
        Ok(InProcessFollower::session_status(self))
    }

    fn compare(
        &self,
        peer: Option<Uuid>,
        requests: &[ReplicaAppendRequest],
    ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
        self.compare_sent_by(peer, requests)
    }

    fn epoch_history(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<Vec<vtop_protocol::ReplicaEpochStart>, (ErrorCode, String)> {
        ReplicaPeerHandler::known_epochs(self, range).map(|known| known.epoch_starts)
    }

    fn known_epochs(
        &self,
        range: &vtop_protocol::RangeIdentity,
    ) -> Result<ReplicaEpochs, (ErrorCode, String)> {
        if range != self.range() {
            return Err((
                ErrorCode::WrongRange,
                "epoch history range identity does not match this follower".to_owned(),
            ));
        }
        Ok(InProcessFollower::known_epochs(self).into())
    }
}

fn fence_response(outcome: super::FenceOutcome) -> vtop_protocol::ReplicaFenceResponse {
    vtop_protocol::ReplicaFenceResponse {
        fencing_epoch: outcome.fencing_epoch,
        local_committed_offset: outcome.local_committed_offset,
        next_offset: outcome.next_offset,
        epoch_starts: outcome
            .epoch_starts
            .into_iter()
            .map(|entry| vtop_protocol::ReplicaEpochStart {
                epoch: entry.epoch,
                start_offset: entry.start_offset,
            })
            .collect(),
        truncated_records: outcome.truncated_records,
    }
}

/// How far a PLAINTEXT replica endpoint may be reachable.
///
/// The same two-value shape the metadata planes use (#294 slices 1 and 2).
/// Three planes making the same decision three different ways would be worse
/// than any one of the ways.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlaintextExposure {
    /// The default, and a refusal rather than a warning: loopback or nothing.
    LoopbackOnly,
    /// Explicitly acknowledged at the call site.
    AnyInterface,
}

/// Accepts persistent replication streams and dispatches wire messages.
///
/// mTLS by default; plaintext is possible (#294 slice 3) and costs a specific
/// authorization, described on [`ReplicaPeerServer::plaintext`].
pub struct ReplicaPeerServer {
    /// `None` means plaintext, built deliberately — never a TLS setup that
    /// failed.
    acceptor: Option<TlsAcceptor>,
    local_id: Uuid,
    handler: Arc<dyn ReplicaPeerHandler>,
    exposure: PlaintextExposure,
    /// The finalized level dialers are held to (#634); unknown until the
    /// node that owns this server reads one.
    cluster_level: super::version::ClusterFeatureLevel,
    /// How many connections are served at once (#732, R7), as the native
    /// plane caps its sessions.
    limit: Arc<ConnectionLimit>,
    /// Whose turn it is on this replica's log. Requests that use the log wait
    /// here, off the runtime's threads: they wait for one lock in the handler
    /// anyway, and there each would hold a thread. While a disk hangs, the
    /// leader closes the silent session and opens the next every few seconds,
    /// and soon no thread was left to answer anything in this process.
    turn: Arc<tokio::sync::Mutex<()>>,
}

/// How long a request waits for its turn before its session is closed. The
/// leader has long given such a session up; without a limit each would keep
/// its connection slot for as long as the disk hangs.
const LONGEST_WAIT_FOR_A_TURN: Duration = Duration::from_secs(30);

/// Whether a request takes the replica's log or its fencing state.
fn uses_the_log(message: &Message) -> bool {
    matches!(
        message,
        Message::ReplicaAppendRequest(_)
            | Message::ReplicaAppendBatchRequest(_)
            | Message::CommittedHwmUpdate(_)
            | Message::ReplicaFenceRequest(_)
            | Message::ReplicaStatusRequest(_)
            | Message::ReplicaEpochHistoryRequest(_)
            | Message::ListSealedSegmentsRequest(_)
            | Message::FetchSegmentChunkRequest(_)
            | Message::SealTailRequest(_)
    )
}

/// Run `work`, which waits for a disk or for a lock held over a disk's work,
/// so that the runtime's other tasks go on. A worker thread that hangs in it
/// takes everything else on it along, and a node with two CPUs has two.
pub fn beside_the_runtime<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    match Handle::try_current().map(|runtime| runtime.runtime_flavor()) {
        Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(work),
        // Nobody else's thread, or one that cannot be given up.
        _ => work(),
    }
}

/// Let the kernel find out that the other end of a quiet connection is gone.
/// A quiet range sends nothing, so a limit on silence would be wrong here, and
/// a firewall that drops the connection tells neither side.
fn keep_alive(tcp: &TcpStream) {
    let probes = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(60))
        .with_interval(Duration::from_secs(10));
    if let Err(error) = socket2::SockRef::from(tcp).set_tcp_keepalive(&probes) {
        warn_rate_limited(
            "replica-keepalive",
            &format!("a replica connection goes without TCP keepalive: {error}"),
        );
    }
}

impl ReplicaPeerServer {
    pub fn new(
        material: ReplicaTlsMaterial,
        local_id: Uuid,
        handler: Arc<dyn ReplicaPeerHandler>,
    ) -> BrokerResult<Self> {
        Ok(Self {
            acceptor: Some(build_server_acceptor(material)?),
            local_id,
            handler,
            exposure: PlaintextExposure::LoopbackOnly,
            cluster_level: super::version::ClusterFeatureLevel::unknown(),
            limit: Arc::new(ConnectionLimit::replica(DEFAULT_MAX_REPLICA_CONNECTIONS)),
            turn: Arc::default(),
        })
    }

    /// Hold dialers to the cluster's finalized feature level as `level`
    /// reads it (#634). Without this the server judges against an unknown
    /// level and refuses no peer, which is what a static range wants.
    pub fn with_cluster_level(mut self, level: super::version::ClusterFeatureLevel) -> Self {
        self.cluster_level = level;
        self
    }

    /// Serve at most `max` connections at once (#732, R7); the default is
    /// [`DEFAULT_MAX_REPLICA_CONNECTIONS`]. A connection over the cap is
    /// closed at accept and counted on [`ReplicaPeerServer::connection_limit`].
    pub fn with_max_connections(mut self, max: usize) -> Self {
        self.limit = Arc::new(
            ConnectionLimit::replica(max).with_handshake_deadline(self.limit.handshake_deadline()),
        );
        self
    }

    /// Close a connection that has not sent its first frame within
    /// `deadline` of accept (default
    /// [`vtop_meta::transport::DEFAULT_HANDSHAKE_DEADLINE`]), so a silent
    /// socket cannot hold a slot.
    pub fn with_handshake_deadline(mut self, deadline: Duration) -> Self {
        self.limit =
            Arc::new(ConnectionLimit::replica(self.limit.max()).with_handshake_deadline(deadline));
        self
    }

    /// The cap and its refusal count, for the node's metrics.
    pub fn connection_limit(&self) -> Arc<ConnectionLimit> {
        Arc::clone(&self.limit)
    }

    /// A replica endpoint with NO TLS, on loopback only (#294 slice 3).
    ///
    /// # What this gives up, and what it therefore refuses
    ///
    /// On this plane the certificate CN is the peer's node UUID, and it is an
    /// AUTHORIZATION input: `authorize_transfer` matches it against the
    /// leader's followers plus the UUIDs named in `transfer_peers`, because a
    /// sealed-segment transfer hands over a whole range's bytes and "any
    /// certificate this cluster trusts" is the wrong granularity for that.
    ///
    /// With no TLS there is no CN, so there is no UUID, so that allowlist has
    /// nothing to match. Slice 1 set the rule for exactly this situation: a
    /// policy that cannot be enforced must not be accepted quietly. So rather
    /// than starting and silently permitting every transfer, a plaintext
    /// replica plane REFUSES the three transfer RPCs — list, fetch, seal —
    /// naming the reason. Replication appends still work, because they are
    /// gated by the fencing epoch rather than by peer identity.
    ///
    /// Fencing is refused for the same reason and it costs more, so it is
    /// worth stating plainly: a fence truncates this replica's log against the
    /// caller's epoch history, so it must come from an identified leader.
    /// Promotion fences its followers, which means **a plaintext replica plane
    /// replicates but does not fail over**. That is the boundary of the mode,
    /// and TLS is what moves it.
    ///
    /// What remains is still worth having: a plaintext dev cluster replicates,
    /// serves reads, and is observable through `vtopctl node status`. Only the
    /// two privileged verbs — transfer and fence — wait for an identity.
    ///
    /// # The whole envelope, verb by verb
    ///
    /// Stated completely rather than partially, because "appends are exposed"
    /// was true and left three other verbs unaccounted for:
    ///
    /// | verb | on a plaintext plane |
    /// |---|---|
    /// | `ReplicaAppend`, `ReplicaAppendBatch` | ACCEPTED at the granted epoch. Anything reaching this port can feed this replica records the leader never wrote. This is the mode's headline cost. |
    /// | `CommittedHwmUpdate` | ACCEPTED, and bounded twice over: it is checked against the granted epoch, clamped to this replica's own durable offset, and advances monotonically. So it can make already-durable records visible early, but cannot expose records this replica does not hold and cannot move the bound backwards — which matters, because that bound is what stops a truncation from discarding acknowledged records. |
    /// | `ReplicaStatus`, `ReplicaEpochHistory` | ACCEPTED, read-only. They disclose offsets and epoch history. `status` must stay reachable or the mode is unobservable. |
    /// | `ListSealedSegments`, `FetchSegmentChunk`, `SealTail` | REFUSED. A transfer hands over a whole range's bytes. |
    /// | `ReplicaFence` | REFUSED. It truncates against the caller's history. |
    ///
    /// The line between the two halves is not "reads versus writes" — it is
    /// whether an unidentified caller can cause something UNRECOVERABLE. An
    /// append can be reconciled away by a legitimate leader; a high-water mark
    /// cannot exceed what is already on disk; a transfer or a truncation
    /// cannot be undone.
    pub fn plaintext(local_id: Uuid, handler: Arc<dyn ReplicaPeerHandler>) -> Self {
        Self {
            acceptor: None,
            local_id,
            handler,
            exposure: PlaintextExposure::LoopbackOnly,
            cluster_level: super::version::ClusterFeatureLevel::unknown(),
            limit: Arc::new(ConnectionLimit::replica(DEFAULT_MAX_REPLICA_CONNECTIONS)),
            turn: Arc::default(),
        }
    }

    /// Plaintext replication on a NON-LOOPBACK address, acknowledged
    /// explicitly.
    ///
    /// Separate constructor rather than a boolean, because the risk deserves a
    /// name at the call site. Replication appends carry the range's data and
    /// are gated only by the fencing epoch, which is a number an attacker on
    /// this port can read from any reply — so anything that can reach it can
    /// feed a follower records the leader never wrote.
    ///
    /// Legitimate on a trusted segment or inside a sidecar mesh supplying the
    /// authentication this plane is giving up.
    pub fn plaintext_on_any_interface(
        local_id: Uuid,
        handler: Arc<dyn ReplicaPeerHandler>,
    ) -> Self {
        let mut server = Self::plaintext(local_id, handler);
        server.exposure = PlaintextExposure::AnyInterface;
        server
    }

    /// Serve until the listener fails or `shutdown` fires (#280).
    ///
    /// Mirrors [`crate::NativeServer::serve`]: on shutdown the accept loop
    /// stops, in-flight connection tasks are aborted, and every task is
    /// drained before returning. Aborting mid-append is crash-equivalent by
    /// design — a replica acks only after fsync, so anything an abort
    /// interrupts was never acknowledged and the next open recovers it.
    pub async fn serve(
        self,
        listener: TcpListener,
        mut shutdown: tokio::sync::oneshot::Receiver<()>,
    ) -> BrokerResult<()> {
        // CHECKED AT BIND TIME, not per connection (#294 slices 1 and 2 set
        // this): the question is about the address this endpoint is reachable
        // on, so answering it once means a misconfigured deployment fails to
        // start rather than replicating until the first unwanted peer arrives.
        if self.acceptor.is_none() {
            let bound = listener
                .local_addr()
                .map_err(|source| crate::BrokerError::Io {
                    path: std::path::PathBuf::from("replica-peer-listener"),
                    source,
                })?;
            if self.exposure == PlaintextExposure::LoopbackOnly && !bound.ip().is_loopback() {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "refusing to serve a plaintext replica endpoint on {bound}: it is not a \
                     loopback address, and a plaintext replica endpoint has no certificate and \
                     therefore no peer UUID — anything that can reach this port can feed a \
                     follower records the leader never wrote, since appends are gated by the \
                     fencing epoch alone and that number is readable from any reply. Bind to \
                     127.0.0.1 for local use, enable TLS to expose it, or construct the server \
                     with `plaintext_on_any_interface` if that is genuinely intended."
                )));
            }
            vtop_log::stderr_line!(
                "warning: replica endpoint {bound} is PLAINTEXT: peers carry no certificate, so \
                 no peer UUID exists. Sealed-segment transfers are REFUSED on this endpoint \
                 because the transfer allowlist has nothing to match; fencing is refused for \
                 the same reason, and promotion fences its followers — so this plane \
                 REPLICATES but does NOT FAIL OVER. TLS is what moves that boundary. \
                 Replication appends are served and are authenticated only by the fencing \
                 epoch."
            );
        }
        let mut connections = tokio::task::JoinSet::new();
        let result = loop {
            tokio::select! {
                _ = &mut shutdown => break Ok(()),
                _ = connections.join_next(), if !connections.is_empty() => {}
                accepted = crate::accept::accept_retrying(
                    "replica listener",
                    crate::accept::ACCEPT_RETRY_DELAY,
                    || listener.accept(),
                ) => {
                    let (tcp, peer) = accepted;
                    vtop_meta::transport::no_delay("replica listener", tcp.set_nodelay(true));
                    keep_alive(&tcp);
                    // Over the cap: closed now, before the handshake, and
                    // counted (#732, R7).
                    let Some(slot) = self.limit.admit(peer) else {
                        drop(tcp);
                        continue;
                    };
                    let acceptor = self.acceptor.clone();
                    let handler = Arc::clone(&self.handler);
                    let version = super::version::ReplicaVersionPolicy::new(
                        self.local_id,
                        self.cluster_level.clone(),
                    );
                    let limit = Arc::clone(&self.limit);
                    let turn = Arc::clone(&self.turn);
                    connections.spawn(async move {
                        let _slot = slot;
                        // A session that ends on a protocol refusal is SAID
                        // (#453): the leader on the other end sees only a
                        // missing ack, and without this line nobody sees why.
                        // Ordinary ends — a leader gone, a reset — stay quiet,
                        // as before.
                        match serve_follower_connection(acceptor, tcp, handler, version, &limit, &turn, peer)
                            .await
                        {
                            // A leader gone, a reset: an ordinary end, quiet.
                            Ok(()) | Err(crate::BrokerError::Protocol(ProtocolError::Io(_))) => {}
                            Err(crate::BrokerError::Protocol(ProtocolError::Limit(what))) => {
                                warn_rate_limited(
                                    "replica-server",
                                    &format!(
                                        "replica session from {peer} refused a frame over the \
                                         plane's limits and closed ({what}); the leader sees a \
                                         missing ack, not this refusal (#453)"
                                    ),
                                );
                            }
                            Err(crate::BrokerError::Protocol(problem)) => {
                                warn_rate_limited(
                                    "replica-server",
                                    &format!(
                                        "replica session from {peer} closed on a protocol \
                                         error: {problem}"
                                    ),
                                );
                            }
                            // Said, like a protocol refusal (#634): the peer
                            // is told, but the operator who has to upgrade
                            // it reads this side's log.
                            Err(crate::BrokerError::ReplicaVersion(why)) => {
                                warn_rate_limited(
                                    "replica-server",
                                    &format!("replica session from {peer} refused: {why}"),
                                );
                            }
                            Err(_) => {}
                        }
                    });
                }
            }
        };
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        result
    }
}

async fn serve_follower_connection(
    acceptor: Option<TlsAcceptor>,
    tcp: TcpStream,
    handler: Arc<dyn ReplicaPeerHandler>,
    version: super::version::ReplicaVersionPolicy,
    limit: &ConnectionLimit,
    turn: &tokio::sync::Mutex<()>,
    peer: SocketAddr,
) -> BrokerResult<()> {
    // One deadline from accept to the first frame (#732): the connection
    // holds a slot, and one that never speaks must not hold it forever.
    let deadline = tokio::time::Instant::now() + limit.handshake_deadline();
    let established = tokio::time::timeout_at(deadline, async {
        // Judged before the handshake or the first frame (#294 slice 6): a
        // peer speaking the other transport is refused by name instead of
        // failing as a bad magic here and a reset there.
        let verdict = judge_dialect(&tcp, "replica", "replica_transport", acceptor.is_some())
            .await
            .map_err(|source| crate::BrokerError::Io {
                path: std::path::PathBuf::from("replica-peer-accept"),
                source,
            })?;
        if let DialectVerdict::Refused(message) = verdict {
            return Err(crate::BrokerError::CrossMode(message));
        }
        Ok(match acceptor {
            Some(acceptor) => {
                let tls = acceptor
                    .accept(tcp)
                    .await
                    .map_err(|source| crate::BrokerError::Io {
                        path: std::path::PathBuf::from("replica-peer-accept"),
                        source,
                    })?;
                MaybeTls::Tls(Box::new(tls.into()))
            }
            None => MaybeTls::Plain(tcp),
        })
    })
    .await;
    let Ok(established) = established else {
        limit.handshake_expired(peer);
        return Ok(());
    };
    let mut stream = established?;
    // `None` here means the plane is plaintext and NO identity exists — not
    // that a certificate was unreadable, which stays an error. The two want
    // opposite treatment, and `dispatch_replica_frame` is where that is spent.
    let peer_id = peer_uuid_from_server_stream(&stream)?;
    // The FIRST frame says which release dialed (#634): a hello is answered
    // and the session continues at the version both speak; anything else is
    // a dialer before the handshake, whose first request is served as it
    // always was - unless the cluster's finalized level has moved past what
    // such a peer can run, and then it is refused by name.
    //
    // `session` is the version the session runs at: what a later wire
    // change (one only a peer at a newer protocol may be sent) branches on,
    // and what every later frame is judged by.
    let Ok(opening) = timeout_at(deadline, read_frame(&mut stream, REPLICA_LIMITS)).await else {
        limit.handshake_expired(peer);
        return Ok(());
    };
    let (mut first, session) = match opening {
        Ok(Some(frame)) => {
            match super::version::accept_session(&mut stream, frame, &version).await? {
                super::version::Accepted::Hello(peer) => (None, peer),
                super::version::Accepted::Legacy(frame) => {
                    (Some(*frame), super::version::PeerVersion::Legacy)
                }
                super::version::Accepted::Refused(why) => {
                    return Err(crate::BrokerError::ReplicaVersion(why))
                }
            }
        }
        Ok(None) => return Ok(()),
        Err(problem) => return Err(problem.into()),
    };
    loop {
        let frame = match first.take() {
            Some(frame) => frame,
            None => match read_frame(&mut stream, REPLICA_LIMITS).await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(()),
                Err(problem) => return Err(problem.into()),
            },
        };
        // Re-judged on EVERY frame, not only the first (#634 review): the
        // finalized level can rise while this session is open, and a peer it
        // leaves behind must stop being served now, not on its next connect.
        if let Err(why) = super::version::judge_peer(version.cluster_level.get(), session) {
            write_frame(
                &mut stream,
                &super::version::refusal(frame.request_id, frame.stream_id, why.clone()),
                REPLICA_LIMITS,
            )
            .await
            .map_err(crate::BrokerError::from)?;
            return Err(crate::BrokerError::ReplicaVersion(why));
        }
        let my_turn = if uses_the_log(&frame.message) {
            match timeout(LONGEST_WAIT_FOR_A_TURN, turn.lock()).await {
                Ok(my_turn) => Some(my_turn),
                Err(_) => return Ok(()),
            }
        } else {
            None
        };
        let response =
            beside_the_runtime(|| dispatch_replica_frame(handler.as_ref(), peer_id, frame));
        drop(my_turn);
        if let Some(response) = response {
            write_frame(&mut stream, &response, REPLICA_LIMITS)
                .await
                .map_err(crate::BrokerError::from)?;
        }
    }
}

/// `peer` is the UUID the client certificate carries, already authenticated by
/// the TLS layer.
///
/// PASSED TO THE TRANSFER RPCS, not discarded. It used to be dropped at the
/// accept site, which was harmless while every peer refused transfer and is
/// not once one serves it: a sealed-segment fetch hands over a whole range's
/// bytes, so "any certificate this cluster trusts" is the wrong granularity
/// for it even though it is the right one for an append.
/// Refusal for a transfer RPC on a plane that cannot authorize one.
///
/// The alternative was to start refusing at construction time, which would
/// have made plaintext useless for the replication it CAN do safely, or to
/// permit transfers to an unnamed peer, which hands a whole range's bytes to
/// anything that connects. Refusing the specific operations whose allowlist
/// has nothing to match is the narrow answer, and it follows slice 1's rule
/// that a policy which cannot be enforced must not be silently dropped.
/// Refusal for a FENCE on a plane that cannot authorize one.
///
/// This was the privileged verb the plane left ungated (review). `fence`
/// refuses an epoch above the one metadata granted — a replica will not fence
/// itself on a caller's word alone — but it then reconciles against the
/// caller's OWN epoch-start vector and TRUNCATES whatever disagrees. So at any
/// epoch metadata has legitimately granted, an unauthenticated caller can hand
/// over a bogus history and make a follower discard records it already holds.
///
/// That is strictly worse than the append exposure this mode documents and
/// accepts: an append adds records a leader never wrote, and reconciliation
/// can still undo it; this destroys records that were already durable.
fn fence_needs_identity() -> Message {
    error_message(
        vtop_protocol::ErrorCode::InvalidRequest,
        "fencing a replica is refused on a PLAINTEXT replica endpoint: a fence raises this \
         replica's epoch and truncates its log against the caller's epoch history, so it must \
         come from an identified leader. A plaintext peer presents no certificate and therefore \
         no identity to authorize. Enable TLS on the replica plane to fence, and so to promote."
            .to_owned(),
    )
}

fn transfer_needs_identity(what: &str) -> Message {
    error_message(
        vtop_protocol::ErrorCode::InvalidRequest,
        format!(
            "{what} is refused on a PLAINTEXT replica endpoint: a transfer hands over a whole \
             range's bytes and is limited to this leader's followers and the UUIDs named in \
             `transfer_peers`, but a plaintext peer presents no certificate and therefore no \
             UUID for that allowlist to match. Enable TLS on the replica plane to repair by \
             transfer."
        ),
    )
}

fn dispatch_replica_frame(
    handler: &dyn ReplicaPeerHandler,
    peer: Option<Uuid>,
    frame: WireFrame,
) -> Option<WireFrame> {
    let WireFrame {
        request_id,
        stream_id,
        message,
    } = frame;
    let compare = stream_id == vtop_protocol::REPLICA_COMPARE_STREAM;
    let mut answer_stream = stream_id;
    let message =
        match message {
            Message::ReplicaAppendRequest(request) => {
                match handler.authorize_writer(peer).and_then(|()| {
                    if compare {
                        handler.compare(peer, std::slice::from_ref(&request))
                    } else {
                        handler.apply_append(peer, &request)
                    }
                }) {
                    Ok(response) => Message::ReplicaAppendResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::ReplicaAppendBatchRequest(batch) => {
                match handler.authorize_writer(peer).and_then(|()| {
                    if compare {
                        handler.compare(peer, &batch.requests)
                    } else {
                        handler.apply_append_batch(peer, &batch.requests)
                    }
                }) {
                    Ok(response) => Message::ReplicaAppendResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::CommittedHwmUpdate(update) => {
                // No answer to an update, so a refusal is silent too.
                if handler.authorize_writer(peer).is_ok() {
                    let _ = handler.observe_hwm(peer, &update);
                }
                return None;
            }
            Message::ReplicaEpochHistoryRequest(request) => {
                match handler.known_epochs(&request.range) {
                    Ok(known) => {
                        if stream_id == vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM {
                            answer_stream = known.highest_epoch.stream();
                        }
                        Message::ReplicaEpochHistoryResponse(
                            vtop_protocol::ReplicaEpochHistoryResponse {
                                epoch_starts: known.epoch_starts,
                            },
                        )
                    }
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::ReplicaStatusRequest(request) => {
                let status = if compare {
                    handler.session_status(&request.range).map(|status| {
                        // Says that this replica can compare.
                        answer_stream = u64::from(status.acknowledged_there);
                        ReplicaStatusResponse {
                            local_committed_offset: status.compare_from,
                            next_offset: status.durable,
                        }
                    })
                } else {
                    handler.status(&request.range)
                };
                match status {
                    Ok(response) => Message::ReplicaStatusResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::ListSealedSegmentsRequest(request) => {
                let Some(peer) = peer else {
                    return Some(WireFrame {
                        request_id,
                        stream_id,
                        message: transfer_needs_identity("listing sealed segments"),
                    });
                };
                match handler.list_sealed_segments(peer, &request.range, request.fencing_epoch) {
                    Ok(segments) => Message::ListSealedSegmentsResponse(
                        vtop_protocol::ListSealedSegmentsResponse { segments },
                    ),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::FetchSegmentChunkRequest(request) => {
                let Some(peer) = peer else {
                    return Some(WireFrame {
                        request_id,
                        stream_id,
                        message: transfer_needs_identity("fetching a segment chunk"),
                    });
                };
                match handler.fetch_segment_chunk(peer, &request) {
                    Ok(response) => Message::FetchSegmentChunkResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::SealTailRequest(request) => {
                let Some(peer) = peer else {
                    return Some(WireFrame {
                        request_id,
                        stream_id,
                        message: transfer_needs_identity("sealing the tail for a transfer"),
                    });
                };
                match handler.seal_tail(peer, &request.range, request.fencing_epoch) {
                    Ok(response) => Message::SealTailResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            Message::ReplicaFenceRequest(request) => {
                if peer.is_none() {
                    return Some(WireFrame {
                        request_id,
                        stream_id,
                        message: fence_needs_identity(),
                    });
                }
                let leader_epoch_starts: Vec<crate::fencing_epochs::EpochStart> = request
                    .leader_epoch_starts
                    .iter()
                    .map(|entry| crate::fencing_epochs::EpochStart {
                        epoch: entry.epoch,
                        start_offset: entry.start_offset,
                    })
                    .collect();
                match handler.authorize_writer(peer).and_then(|()| {
                    handler.fence(
                        peer,
                        &request.range,
                        request.fencing_epoch,
                        &leader_epoch_starts,
                    )
                }) {
                    Ok(response) => Message::ReplicaFenceResponse(response),
                    Err((code, message)) => error_message(code, message),
                }
            }
            _ => error_message(
                ErrorCode::InvalidRequest,
                "unsupported replica peer message".to_owned(),
            ),
        };
    Some(WireFrame {
        request_id,
        stream_id: answer_stream,
        message,
    })
}

fn error_message(code: ErrorCode, message: String) -> Message {
    Message::Error(ErrorResponse {
        code,
        retryable: matches!(code, ErrorCode::Overloaded | ErrorCode::Storage),
        message,
    })
}

/// A leader's mark that no round carries (#727); see
/// [`ReplicaSet::announce_mark`].
#[derive(Clone, Debug)]
struct IdleMark {
    update: CommittedHwmUpdate,
    announced: tokio::time::Instant,
}

/// How often an [`IdleMark`] is sent again while the epoch has no round. A
/// mark has no answer, so when a follower that has lost sight of metadata for a
/// moment refuses it, only that follower's log and metric say so, and on a range
/// nobody writes to nothing else would bring it the mark. One small frame per
/// follower, and none once a round's mark is out.
const IDLE_MARK_REPEAT: Duration = Duration::from_secs(10);

/// How long a follower may lack records it was meant to take, with nothing on
/// the way to it, before they are sent again. Every try that brings it nothing
/// doubles the pause, up to [`IDLE_MARK_REPEAT`]. See [`Shortfall`].
const RESEND_PAUSE: Duration = Duration::from_secs(1);

/// Networked RF=N replica set (leader is external).
pub struct NetworkedReplicaSet {
    runtime: RuntimeBinding,
    followers: Vec<Arc<FollowerChannel>>,
    flow: FlowControlConfig,
    _shutdown: Vec<mpsc::Sender<()>>,
    /// The leader every follower session reconciles against (#641); unset
    /// until [`Self::reconcile_followers_against`]. Shared with the drivers.
    lineage: LineageCell,
    /// The lowest base offset this replica set was asked to replicate, or
    /// [`NO_ROUND_YET`]; it bounds the mark each driver sends (#599, see
    /// [`mark_cap`]). Shared with the drivers.
    tenure_start: Arc<AtomicU64>,
}

/// `tenure_start` before the first round: no mark is capped.
const NO_ROUND_YET: u64 = u64::MAX;

/// The highest committed mark one follower may be sent (#599), or `None`
/// for no bound: the start of this leader's tenure, or further where the
/// follower has acked this leader's records.
///
/// A follower applies a mark as `min(mark, its own log)`, without looking at
/// the bytes under it. A follower that held records the restarted leader
/// lost, and took the leader's mark before the leader's append over them,
/// put its own records under the mark; the append then conflicted below the
/// mark, the truncation was refused, and the follower kept records no
/// quorum acknowledged as committed. Below the tenure's first round are the
/// records the leader recovered, which its followers took from the same
/// appends; from there on, only what the follower acked as the leader's is
/// covered. A follower that acks every append is sent every mark, one ack
/// later at most.
fn mark_cap(tenure_start: u64, agreed_through: u64) -> Option<u64> {
    if tenure_start == NO_ROUND_YET {
        None
    } else {
        Some(tenure_start.max(agreed_through))
    }
}

/// `update`, lowered to `cap`.
fn capped_mark(update: CommittedHwmUpdate, cap: Option<u64>) -> CommittedHwmUpdate {
    match cap {
        Some(cap) => CommittedHwmUpdate {
            committed_high_watermark: update.committed_high_watermark.min(cap),
            ..update
        },
        None => update,
    }
}

/// Where a driver finds the leader it reconciles followers against (#641).
/// Weak: the leader's broker holds this replica set, so a strong reference
/// back would keep both alive forever.
type LineageCell = Arc<LineageSource>;

/// The attached leader, and the one lineage read in flight for the whole
/// set (#649 review).
#[derive(Default)]
struct LineageSource {
    leader: std::sync::OnceLock<std::sync::Weak<dyn LeaderLineage>>,
    /// A read that outlived its caller's deadline. A blocking task cannot be
    /// cancelled, so it is kept here and the next session awaits it rather
    /// than starting another: a lease lock stalled behind a slow fsync then
    /// costs one blocked thread, not one per reconnect.
    in_flight: tokio::sync::Mutex<Option<tokio::task::JoinHandle<Option<LeaderLineageSnapshot>>>>,
}

impl LineageSource {
    fn attached(&self) -> bool {
        self.leader.get().is_some()
    }

    /// The leader's lineage, read off the runtime: the broker reads its lease
    /// view under the lock its produce path holds through an fsync, and a
    /// stalled disk must not park a runtime worker. `None` when it is not
    /// available within `within`, or the leader holds no live grant.
    async fn read(
        &self,
        leader: Arc<dyn LeaderLineage>,
        within: Duration,
    ) -> Option<LeaderLineageSnapshot> {
        timeout(within, async {
            let mut slot = self.in_flight.lock().await;
            let read = slot.get_or_insert_with(|| {
                tokio::task::spawn_blocking(move || leader.leader_lineage())
            });
            // Polled through the slot, so a deadline that fires here leaves
            // the read where the next session finds it.
            let outcome = read.await;
            *slot = None;
            outcome.ok().flatten()
        })
        .await
        .ok()
        .flatten()
    }
}

enum RuntimeBinding {
    Owned(Runtime),
    External(Handle),
}

impl RuntimeBinding {
    fn handle(&self) -> Handle {
        match self {
            Self::Owned(runtime) => runtime.handle().clone(),
            Self::External(handle) => handle.clone(),
        }
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        match self {
            Self::Owned(runtime) => runtime.block_on(future),
            Self::External(handle) => handle.block_on(future),
        }
    }
}

impl NetworkedReplicaSet {
    /// Build channels and spawn driver tasks on a dedicated multi-thread runtime.
    pub fn start(
        followers: Vec<NetworkFollowerConfig>,
        leader_tls: ReplicaTlsMaterial,
        flow: FlowControlConfig,
    ) -> BrokerResult<Self> {
        Self::start_with_memory(followers, leader_tls, flow, None)
    }

    /// Like [`Self::start`], sharing a broker-wide [`MemoryBudgetPool`].
    pub fn start_with_memory(
        followers: Vec<NetworkFollowerConfig>,
        leader_tls: ReplicaTlsMaterial,
        flow: FlowControlConfig,
        memory: Option<Arc<MemoryBudgetPool>>,
    ) -> BrokerResult<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .thread_name("vtop-replica")
            .build()
            .map_err(|source| crate::BrokerError::Io {
                path: std::path::PathBuf::from("replica-runtime"),
                source,
            })?;
        Self::start_on(
            RuntimeBinding::Owned(runtime),
            followers,
            Some(leader_tls),
            flow,
            memory,
        )
    }

    /// Build channels on an existing Tokio handle (tests / embedded runtimes).
    pub fn start_on_handle(
        handle: Handle,
        followers: Vec<NetworkFollowerConfig>,
        leader_tls: ReplicaTlsMaterial,
        flow: FlowControlConfig,
    ) -> BrokerResult<Self> {
        Self::start_on_handle_with_memory(handle, followers, leader_tls, flow, None)
    }

    /// A leader that replicates to its followers in PLAINTEXT (#294 slice 3).
    ///
    /// The outbound counterpart to [`ReplicaPeerServer::plaintext`], and it
    /// exists because a plane that can only be SERVED without TLS is the
    /// "looks configurable, isn't" failure #294 is meant to remove — a
    /// replicated range needs both ends.
    ///
    /// What it gives up is named at the dial site: with no certificate there
    /// is nothing to check `assert_peer_uuid` against, so this leader will
    /// replicate into whichever replica answers the configured address. Under
    /// mTLS a reused address or a drifted config is caught; here it is not.
    pub fn start_plaintext_on_handle(
        handle: Handle,
        followers: Vec<NetworkFollowerConfig>,
        flow: FlowControlConfig,
        memory: Option<Arc<MemoryBudgetPool>>,
    ) -> BrokerResult<Self> {
        Self::start_on(
            RuntimeBinding::External(handle),
            followers,
            None,
            flow,
            memory,
        )
    }

    /// Like [`Self::start_on_handle`], sharing a broker-wide [`MemoryBudgetPool`].
    pub fn start_on_handle_with_memory(
        handle: Handle,
        followers: Vec<NetworkFollowerConfig>,
        leader_tls: ReplicaTlsMaterial,
        flow: FlowControlConfig,
        memory: Option<Arc<MemoryBudgetPool>>,
    ) -> BrokerResult<Self> {
        Self::start_on(
            RuntimeBinding::External(handle),
            followers,
            Some(leader_tls),
            flow,
            memory,
        )
    }

    fn start_on(
        runtime: RuntimeBinding,
        followers: Vec<NetworkFollowerConfig>,
        leader_tls: Option<ReplicaTlsMaterial>,
        flow: FlowControlConfig,
        memory: Option<Arc<MemoryBudgetPool>>,
    ) -> BrokerResult<Self> {
        if flow.max_inflight_batches == 0 || flow.max_inflight_bytes == 0 {
            return Err(crate::BrokerError::InvalidConfig(
                "replica flow control windows must be non-zero".to_owned(),
            ));
        }
        let memory = match memory {
            Some(pool) => pool,
            None => MemoryBudgetPool::new(crate::memory_budget::MemoryBudgetConfig {
                per_follower_bytes: flow.max_inflight_bytes.max(1) as u64,
                catch_up_bytes: flow
                    .max_retransmission_bytes
                    .min(flow.max_inflight_bytes.max(1))
                    .max(1) as u64,
                ..crate::memory_budget::MemoryBudgetConfig::default()
            })
            .map_err(crate::BrokerError::InvalidConfig)?,
        };
        // `None` is plaintext, chosen by the caller — never a TLS setup that
        // failed, which stays an error.
        let connector = match leader_tls {
            Some(material) => Some(build_client_connector(material)?),
            None => None,
        };
        let handle = runtime.handle();
        let lineage: LineageCell = Arc::new(LineageSource::default());
        let tenure_start = Arc::new(AtomicU64::new(NO_ROUND_YET));
        let mut channels = Vec::with_capacity(followers.len());
        let mut shutdown = Vec::with_capacity(followers.len());
        for config in followers {
            let (cmd_tx, cmd_rx) = mpsc::channel(flow.max_inflight_batches.max(1) * 2);
            // LATEST-WINS, not a queue. The committed high-water mark is a
            // monotonic value, and a follower only ever needs the newest one —
            // so a `watch` cell cannot fill up and cannot drop the update that
            // matters. It used to ride the bounded command queue on a
            // `try_send` whose result was discarded, which meant a follower
            // under load silently stopped learning what had been acknowledged
            // (#264). That is not cosmetic: a follower's high-water mark is the
            // bound that stops truncation from discarding acknowledged records,
            // so a stale one permits a truncation it should refuse.
            let (hwm_tx, hwm_rx) = watch::channel(None::<CommittedHwmUpdate>);
            let (stop_tx, stop_rx) = mpsc::channel(1);
            let budget = Arc::new(memory.open_follower());
            let channel = Arc::new(FollowerChannel {
                node_id: config.node_id,
                durable_offset: AtomicU64::new(0),
                agreed_through: AtomicU64::new(0),
                confirmed: Confirmed::default(),
                meant_through: AtomicU64::new(0),
                connected: AtomicBool::new(false),
                below_catch_up_horizon: AtomicBool::new(false),
                protocol: AtomicU16::new(0),
                another_epoch_since: Mutex::new(None),
                cmd_tx,
                hwm_tx,
                idle_mark: Mutex::new(None),
                fenced: Mutex::new(None),
                budget: Arc::clone(&budget),
            });
            let driver = FollowerDriver {
                resolved_at: None,
                config,
                connector: connector.clone(),
                flow: flow.clone(),
                channel: Arc::clone(&channel),
                budget,
                cmd_rx,
                hwm_rx: MarkCell::new(hwm_rx),
                stop_rx,
                lineage: Arc::clone(&lineage),
                tenure_start: Arc::clone(&tenure_start),
                fences_unanswered: AtomicU32::new(0),
                shortfall: None,
                log_unread: false,
            };
            handle.spawn(driver.run());
            channels.push(channel);
            shutdown.push(stop_tx);
        }
        Ok(Self {
            runtime,
            followers: channels,
            flow,
            _shutdown: shutdown,
            lineage,
            tenure_start,
        })
    }

    /// Reconcile every follower against `leader` before it takes anything
    /// from this replica set (#641). Returns false if a leader was already
    /// attached; the first one stays.
    ///
    /// A replica that was absent from the election that made this leader
    /// was never fenced by it. A deposed leader is the usual case: it comes
    /// back holding records it wrote under its old epoch, some of them never
    /// acknowledged, at offsets the new leader has since written. Nothing
    /// told it those records lost. Its reconnect status then counted them as
    /// held, the new leader's high-water mark put them under the committed
    /// mark, and its appends at those offsets were acked as duplicates over
    /// different bytes (#261).
    ///
    /// So every session opens with the same fence a promotion probe sends:
    /// this leader's epoch and its epoch history, before the status probe
    /// and before any record or high-water mark. The follower runs the
    /// fence's reconciliation against it. A suffix this leader provably
    /// supersedes is discarded there. One it cannot yet prove is kept as a
    /// dispute (#611), which caps the status the leader prunes its buffer by
    /// and is discarded by this leader's first append or mark over it. That
    /// first write is the proof: only an established leader writes under its
    /// epoch. Nothing at or below the follower's own high-water mark is ever
    /// touched; the fence refuses instead. A follower that holds records
    /// but has no history to compare gets no session at all (#649 review),
    /// so it takes nothing and acks nothing until it is repaired.
    ///
    /// Sessions opened before this call carried no fence. Each is dropped
    /// before it carries a record or a mark, so the next one opens fenced.
    ///
    /// Plaintext sessions skip the fence: a plaintext replica refuses it,
    /// since it truncates against the caller's word and needs an identified
    /// caller. A plaintext plane does not fail over (`refuse_plaintext_promotion`
    /// in vtop-node), so it has no deposed leader to reconcile. They do
    /// catch a follower up from the leader's log (#599), which needs the
    /// range and the epoch's live grant but not the fence.
    pub fn reconcile_followers_against(&self, leader: std::sync::Weak<dyn LeaderLineage>) -> bool {
        if self.lineage.leader.set(leader).is_err() {
            return false;
        }
        for follower in &self.followers {
            follower.connected.store(false, Ordering::SeqCst);
            // Best effort: a full queue still reaches the session's own check
            // before its next write.
            let _ = follower.cmd_tx.try_send(FollowerCmd::DropConnection);
        }
        true
    }

    pub fn follower_durable_offset(&self, node_id: Uuid) -> Option<u64> {
        self.followers
            .iter()
            .find(|follower| follower.node_id == node_id)
            .map(|follower| follower.durable_offset.load(Ordering::SeqCst))
    }

    /// The replica protocol `node_id`'s latest session negotiated (#634):
    /// [`vtop_protocol::REPLICA_PROTOCOL_LEGACY`] for a follower that
    /// predates the handshake, 0 before any session opened.
    /// Whether this follower is behind the leader's catch-up horizon — durable
    /// only below the leader's log start, where retention has reclaimed the
    /// records it lacks and no append can catch it up (#881). `None` for a
    /// node that is not one of this set's followers.
    pub fn follower_below_catch_up_horizon(&self, node_id: Uuid) -> Option<bool> {
        self.followers
            .iter()
            .find(|follower| follower.node_id == node_id)
            .map(|follower| follower.below_catch_up_horizon.load(Ordering::SeqCst))
    }

    pub fn follower_protocol(&self, node_id: Uuid) -> Option<u16> {
        self.followers
            .iter()
            .find(|follower| follower.node_id == node_id)
            .map(|follower| follower.protocol.load(Ordering::SeqCst))
    }

    pub fn follower_connected(&self, node_id: Uuid) -> Option<bool> {
        self.followers
            .iter()
            .find(|follower| follower.node_id == node_id)
            .map(|follower| follower.connected.load(Ordering::SeqCst))
    }

    /// Drop the live stream for `node_id` so the driver reconnects (tests).
    pub fn force_reconnect(&self, node_id: Uuid) -> bool {
        let Some(follower) = self
            .followers
            .iter()
            .find(|follower| follower.node_id == node_id)
        else {
            return false;
        };
        follower.connected.store(false, Ordering::SeqCst);
        follower
            .cmd_tx
            .try_send(FollowerCmd::DropConnection)
            .is_ok()
    }
}

impl ReplicaSet for NetworkedReplicaSet {
    fn replication_factor(&self) -> usize {
        1 + self.followers.len()
    }

    fn replicate_append_batch(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> ReplicaQuorumResult {
        // Queued on every follower before anything is awaited (#599).
        let queued = self.queue_round(requests, leader_committed_offset);
        self.runtime.block_on(self.await_quorum(queued))
    }

    fn propagate_committed_hwm(&self, update: &CommittedHwmUpdate) {
        for follower in &self.followers {
            // `send_replace` cannot fail on a full channel — there is no queue
            // to fill. It returns the previous value, which nothing needs: a
            // superseded high-water mark has no use.
            follower.hwm_tx.send_replace(Some(update.clone()));
        }
    }

    /// Kept apart from the rounds' marks, so what bounds those does not change.
    /// Below `start` lies what the session fence compared; above it only the
    /// follower's acks count, and they come with rounds.
    fn announce_mark(&self, update: &CommittedHwmUpdate, start: u64) {
        let mark = IdleMark {
            update: capped_mark(update.clone(), Some(start)),
            announced: tokio::time::Instant::now(),
        };
        for follower in &self.followers {
            *follower
                .idle_mark
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(mark.clone());
            // Wakes the driver, which picks the mark its session may send.
            follower.hwm_tx.send_modify(|_| {});
        }
    }

    fn follower_histories(&self) -> Vec<FencedHistory> {
        self.followers
            .iter()
            .filter_map(|follower| {
                follower
                    .fenced
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
            })
            .collect()
    }

    fn follower_links(&self) -> Vec<FollowerLink> {
        self.followers
            .iter()
            .map(|follower| FollowerLink {
                node_id: follower.node_id,
                durable_offset: follower.durable_offset.load(Ordering::SeqCst),
                connected: follower.connected.load(Ordering::SeqCst),
                below_catch_up_horizon: follower.below_catch_up_horizon.load(Ordering::SeqCst),
                behind_confirmed: follower.confirmed.is_behind(),
            })
            .collect()
    }

    fn confirmed_under(&self, epoch: u64) -> Option<Vec<(Uuid, u64)>> {
        let followers = self.followers.iter();
        Some(
            followers
                .map(|follower| (follower.node_id, follower.confirmed.to_report(epoch)))
                .collect(),
        )
    }

    fn confirmed_recorded(&self, epoch: u64, positions: Option<&[FollowerPosition]>) {
        for follower in &self.followers {
            let offset = positions.map(|positions| {
                positions
                    .iter()
                    .find(|position| position.node_uuid == follower.node_id)
                    .map_or(0, |position| position.confirmed.offset)
            });
            follower.confirmed.recorded(epoch, offset);
        }
    }
}

impl NetworkedReplicaSet {
    /// Put one round in every follower's queue, in the caller's order and
    /// before anything is awaited (#599).
    ///
    /// The round used to be queued by a task per follower, and the quorum
    /// wait aborted every task still running once a majority had acked. A
    /// task the runtime had not yet polled never queued its round, so a
    /// follower could miss it with nothing to say so, and two rounds could
    /// reach a queue out of offset order. Queueing is synchronous, so it
    /// happens here, and only the wait for each ack is left to cancel.
    fn queue_round(
        &self,
        requests: &[ReplicaAppendRequest],
        leader_committed_offset: u64,
    ) -> Vec<(Arc<FollowerChannel>, QueuedRound)> {
        // Before the round is queued, so no mark published for it is sent
        // uncapped (see `mark_cap`).
        if let Some(base) = requests
            .iter()
            .map(|request| request.expected_base_offset)
            .min()
        {
            self.tenure_start.fetch_min(base, Ordering::SeqCst);
        }
        if self.followers.is_empty() {
            return Vec::new();
        }
        let batch = Arc::new(requests.to_vec());
        let bytes = approx_batch_bytes(requests);
        self.followers
            .iter()
            .filter_map(|follower| {
                follower
                    .enqueue(Arc::clone(&batch), leader_committed_offset, bytes)
                    .map(|round| (Arc::clone(follower), round))
            })
            .collect()
    }

    /// Wait for a majority of the queued rounds' acks. A follower whose
    /// round could not be queued is a missed ack.
    async fn await_quorum(
        &self,
        queued: Vec<(Arc<FollowerChannel>, QueuedRound)>,
    ) -> ReplicaQuorumResult {
        let rf = self.replication_factor();
        let majority_followers = super::write_quorum_followers(rf);
        let ack_timeout = self.flow.ack_timeout;
        let mut set = JoinSet::new();
        for (follower, round) in queued {
            set.spawn(async move { round.acked(&follower, ack_timeout).await });
        }
        let mut follower_acks = 0usize;
        while let Some(joined) = set.join_next().await {
            if let Ok(true) = joined {
                follower_acks += 1;
            }
            if follower_acks >= majority_followers {
                break;
            }
        }
        // Only the waits stop here. Each round is already in its follower's
        // queue, and the driver sends it whether or not anyone still waits.
        set.abort_all();
        ReplicaQuorumResult {
            follower_acks,
            replication_factor: rf,
        }
    }
}

struct FollowerChannel {
    node_id: Uuid,
    durable_offset: AtomicU64,
    /// Through which offset this follower acked this leader's records: the
    /// `leader_committed_offset` of a round it acked as covering, or the end
    /// of a catch-up that began at or below its cap. Raised only, by the
    /// driver; the mark this follower is sent stops here (#599, see
    /// [`mark_cap`]).
    agreed_through: AtomicU64,
    /// The same by the grant it was confirmed under, and whether the follower
    /// still holds it.
    confirmed: Confirmed,
    /// How far the rounds meant for this follower reach, also the ones it
    /// refused and the ones its full queue or window dropped. See
    /// [`Shortfall`].
    meant_through: AtomicU64,
    connected: AtomicBool,
    /// Set when the follower is durable only below this leader's log start,
    /// where no append can reach it (#881); cleared once a session catches
    /// it up. Exported as `vtop_broker_follower_below_catch_up_horizon`.
    below_catch_up_horizon: AtomicBool,
    /// The replica protocol the current session negotiated (#634); 0 before
    /// the first session.
    protocol: AtomicU16,
    /// The epoch for which this follower has refused every append, and since
    /// when (#727); `None` after an ack. Only the log depends on it.
    another_epoch_since: Mutex<Option<(u64, Instant)>>,
    cmd_tx: mpsc::Sender<FollowerCmd>,
    /// Newest committed high-water mark for this follower; see the construction
    /// site for why this is a cell rather than a queued command.
    hwm_tx: watch::Sender<Option<CommittedHwmUpdate>>,
    /// The mark announced without a round (#727), for a session fenced at its
    /// epoch only: see [`ReplicaSet::announce_mark`].
    idle_mark: Mutex<Option<IdleMark>>,
    /// What this follower returned from the last session fence it accepted
    /// (#727). It outlives the session: the follower takes nothing older than
    /// that epoch any more, connected or not.
    fenced: Mutex<Option<FencedHistory>>,
    budget: Arc<FollowerBudget>,
}

impl FollowerChannel {
    /// Queue one round for this follower's driver, without waiting. `None`
    /// is a missed ack: the follower's inflight budget or its queue is full,
    /// so a slow follower can neither grow memory nor stall the quorum.
    fn enqueue(
        &self,
        requests: Arc<Vec<ReplicaAppendRequest>>,
        leader_committed_offset: u64,
        bytes: usize,
    ) -> Option<QueuedRound> {
        self.meant_through
            .fetch_max(leader_committed_offset, Ordering::SeqCst);
        let queued = self.try_queue(requests, leader_committed_offset, bytes);
        if queued.is_none() {
            // The driver hears of a dropped round here only, and on a quiet
            // range nothing else wakes it: it now lacks something ([`Shortfall`]).
            self.hwm_tx.send_modify(|_| {});
        }
        queued
    }

    fn try_queue(
        &self,
        requests: Arc<Vec<ReplicaAppendRequest>>,
        leader_committed_offset: u64,
        bytes: usize,
    ) -> Option<QueuedRound> {
        let reservation = self.budget.try_reserve_inflight(bytes as u64).ok()?;
        let (response_tx, response_rx) = oneshot::channel();
        let cmd = FollowerCmd::Replicate {
            requests,
            leader_committed_offset,
            bytes,
            response_tx,
            catch_up_charged: false,
        };
        // On a full queue the reservation is released with this return.
        self.cmd_tx.try_send(cmd).ok()?;
        Some(QueuedRound {
            response_rx,
            leader_committed_offset,
            reservation,
        })
    }

    /// The mark this follower may be sent now (#599).
    fn mark_cap(&self, tenure_start: &AtomicU64) -> Option<u64> {
        mark_cap(
            tenure_start.load(Ordering::SeqCst),
            self.agreed_through.load(Ordering::SeqCst),
        )
    }

    /// The follower holds this leader's records through `offset`, which were sent
    /// to it under `epoch`.
    fn agreed(&self, epoch: u64, offset: u64) {
        self.agreed_through.fetch_max(offset, Ordering::SeqCst);
        self.confirmed.confirm(epoch, offset);
    }

    fn took_an_append(&self) {
        *self
            .another_epoch_since
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    /// The follower refused `epoch` once more: see [`refused_for_too_long`].
    fn refuses_for_too_long(&self, epoch: u64, now: Instant) -> Option<Duration> {
        let mut since = self
            .another_epoch_since
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        refused_for_too_long(&mut since, epoch, now)
    }
}

/// A round in one follower's queue, and the wait for its ack. Dropping it
/// (a quorum wait that stopped) leaves the round queued.
struct QueuedRound {
    response_rx: oneshot::Receiver<FollowerReplicateResult>,
    leader_committed_offset: u64,
    /// The follower's inflight charge, released when the wait ends: the
    /// driver accounts the bytes on the wire through its flow windows.
    reservation: FollowerReservation,
}

impl QueuedRound {
    /// Whether `channel`'s follower acked the round through the leader's
    /// commit point within `ack_timeout`.
    async fn acked(self, channel: &FollowerChannel, ack_timeout: Duration) -> bool {
        let QueuedRound {
            response_rx,
            leader_committed_offset,
            reservation,
        } = self;
        let acked = match timeout(ack_timeout, response_rx).await {
            Ok(Ok(FollowerReplicateResult::Acked {
                local_committed_offset,
            })) => {
                channel
                    .durable_offset
                    .fetch_max(local_committed_offset, Ordering::SeqCst);
                local_committed_offset >= leader_committed_offset
            }
            _ => false,
        };
        drop(reservation);
        acked
    }
}

enum FollowerCmd {
    Replicate {
        requests: Arc<Vec<ReplicaAppendRequest>>,
        leader_committed_offset: u64,
        bytes: usize,
        response_tx: oneshot::Sender<FollowerReplicateResult>,
        /// True when this batch still owns a catch-up charge taken while it
        /// sat in the retransmission buffer. The charge TRANSFERS with the
        /// batch — releasing it while `pending` still holds the same record
        /// buffers would let a stalled follower hide most of
        /// `max_retransmission_bytes` from the process ceiling.
        catch_up_charged: bool,
    },
    DropConnection,
}

enum FollowerReplicateResult {
    Acked { local_committed_offset: u64 },
}

struct Inflight {
    requests: Arc<Vec<ReplicaAppendRequest>>,
    leader_committed_offset: u64,
    bytes: usize,
    response_tx: oneshot::Sender<FollowerReplicateResult>,
}

struct BufferedBatch {
    requests: Arc<Vec<ReplicaAppendRequest>>,
    leader_committed_offset: u64,
    bytes: usize,
}

struct FollowerDriver {
    config: NetworkFollowerConfig,
    /// When this follower's name was last looked up, so a follower that is
    /// down is not a name query on the reconnect backoff (#367).
    resolved_at: Option<std::time::Instant>,
    /// `None` means this leader dials its followers in plaintext (#294 slice 3).
    connector: Option<TlsConnector>,
    flow: FlowControlConfig,
    channel: Arc<FollowerChannel>,
    budget: Arc<FollowerBudget>,
    cmd_rx: mpsc::Receiver<FollowerCmd>,
    hwm_rx: MarkCell,
    stop_rx: mpsc::Receiver<()>,
    lineage: LineageCell,
    /// The replica set's `tenure_start`, for this follower's mark cap.
    tenure_start: Arc<AtomicU64>,
    /// Fences in a row that this follower took and did not answer: it hangs.
    fences_unanswered: AtomicU32,
    /// Set while the follower lacks records it was meant to take. It outlives
    /// the session, so that a new one does not start the pause again.
    shortfall: Option<Shortfall>,
    /// The last catch-up could not read this leader's log, so what the follower
    /// lacks of it is not known.
    log_unread: bool,
}

/// A follower that holds less than the rounds meant for it reach
/// ([`FollowerChannel::meant_through`]), as after a round it refused as
/// `Fenced`, or one dropped because its queue or window was full. A follower
/// that the log could not be read for when its session opened counts as well:
/// a new leader has sent no round that says how much it lacks.
///
/// With traffic the next round ends that: it does not begin where the
/// follower's log ends, so the session opens again and brings what is missing.
/// On a quiet range nothing did, and the acknowledged records had one copy too
/// few for as long as nobody wrote. So once nothing is on the way to the
/// follower, this leader's log is read from where the follower is and sent, on
/// the session there is: a new one would ask a follower that refuses for its
/// fence at every reconnect.
#[derive(Clone, Copy, Debug)]
struct Shortfall {
    /// Where the follower's log ended when this was last set.
    held: u64,
    since: tokio::time::Instant,
    pause: Duration,
    due: tokio::time::Instant,
}

impl Shortfall {
    /// `current`, judged again: `None` if the follower has it all, and a new
    /// one if it got further since.
    fn judge(
        current: Option<Self>,
        held: u64,
        meant: u64,
        now: tokio::time::Instant,
    ) -> Option<Self> {
        if held >= meant {
            return None;
        }
        current
            .filter(|current| current.held == held)
            .or(Some(Self {
                held,
                since: now,
                pause: RESEND_PAUSE,
                due: now + RESEND_PAUSE,
            }))
    }

    /// The next try, after one that begins `now`.
    fn put_off(&mut self, now: tokio::time::Instant) {
        self.pause = (self.pause * 2).min(IDLE_MARK_REPEAT);
        self.due = now + self.pause;
    }
}

/// A follower driver's view of the published committed mark: the watch
/// receiver, and whether a publication woke the session loop since the mark
/// was last judged.
///
/// `watch::Receiver::changed` marks the value it wakes for as seen, so the
/// loop's top, which asks `has_changed` to tell a republished mark from one
/// it already sent, read every publication that woke it as no publication at
/// all. A mark the follower refused (an epoch it had not adopted yet) and the
/// leader then republished unchanged was never sent again, leaving committed
/// visibility stale until a different mark or a reconnect (review of #957).
struct MarkCell {
    rx: watch::Receiver<Option<CommittedHwmUpdate>>,
    woke: bool,
}

impl MarkCell {
    fn new(rx: watch::Receiver<Option<CommittedHwmUpdate>>) -> Self {
        Self { rx, woke: false }
    }

    /// Wait for a publication, and remember that one came.
    async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.rx.changed().await?;
        self.woke = true;
        Ok(())
    }

    /// Whether a mark was published since the last call: one that woke the
    /// loop, or one not yet seen at all. Marks the current value seen.
    fn take_published(&mut self) -> (bool, Option<CommittedHwmUpdate>) {
        let published = std::mem::take(&mut self.woke) || self.rx.has_changed().unwrap_or(false);
        // The guard is a temporary of this statement: no await can hold it.
        let current = self.rx.borrow_and_update().clone();
        (published, current)
    }
}

/// How a session opened, as far as reconciliation goes (#641).
#[derive(Clone, Copy, PartialEq, Eq)]
enum SessionFence {
    /// No leader was attached, or the plane is plaintext: nothing to
    /// reconcile against.
    NotRequired,
    /// The follower was fenced at this leader's epoch and history.
    Reconciled {
        /// That epoch. A session can outlive it: a leader whose lease lapsed
        /// and was granted again serves a newer one over the same sessions.
        epoch: u64,
        /// Whether both sides had a history to compare, or the follower
        /// nothing to compare it for.
        compared: bool,
    },
}

impl SessionFence {
    /// Whether the follower's log was compared with this leader's at `epoch`.
    fn compared_at(self, epoch: u64) -> bool {
        self == SessionFence::Reconciled {
            epoch,
            compared: true,
        }
    }

    /// Whether the follower may be sent what this leader's log gave. A follower
    /// files a record of the log by the history the fence brought, and one read
    /// after the next grant under that grant's epoch, which did not write it
    /// (#640).
    fn covers(self, read: &CatchUpRead) -> bool {
        match (self, read) {
            (SessionFence::Reconciled { epoch, .. }, CatchUpRead::Appends(appends)) => {
                appends.iter().all(|append| append.fencing_epoch == epoch)
            }
            _ => true,
        }
    }

    fn is_older_than(self, epoch: u64) -> bool {
        matches!(self, SessionFence::Reconciled { epoch: fenced, .. } if fenced < epoch)
    }

    /// Whether another node may have led between the fence and `epoch`, both of
    /// this leader. Then the follower may hold records of that node.
    fn may_have_missed_a_leader(self, epoch: u64) -> bool {
        matches!(self, SessionFence::Reconciled { epoch: fenced, .. }
            if fenced.saturating_add(1) < epoch)
    }
}

impl FollowerDriver {
    async fn run(mut self) {
        let mut next_request_id = 1u64;
        let mut retransmission = VecDeque::<BufferedBatch>::new();
        let mut retransmission_bytes = 0usize;
        let mut pending: VecDeque<FollowerCmd> = VecDeque::new();

        loop {
            match self
                .connect_and_session(
                    &mut next_request_id,
                    &mut retransmission,
                    &mut retransmission_bytes,
                    &mut pending,
                )
                .await
            {
                SessionOutcome::Shutdown => {
                    release_pending_catch_up(&mut pending, &self.budget);
                    return;
                }
                SessionOutcome::Disconnected
                | SessionOutcome::NotNow
                | SessionOutcome::BelowItsLog => {
                    self.channel.connected.store(false, Ordering::SeqCst);
                    let pause = self.pause_before_the_next();
                    // The stop too: a session that is never established does
                    // not come to the place that reads it.
                    tokio::select! {
                        _ = self.stop_rx.recv() => {
                            release_pending_catch_up(&mut pending, &self.budget);
                            return;
                        }
                        _ = sleep(pause) => {}
                    }
                }
            }
        }
    }

    /// The pause before the next session. It grows while the follower takes
    /// fences and answers none: each holds a thread of a follower from before
    /// v0.13.0 for as long as its disk hangs.
    fn pause_before_the_next(&self) -> Duration {
        const FIRST: Duration = Duration::from_millis(500);
        const LONGEST: Duration = Duration::from_secs(10);
        match self.fences_unanswered.load(Ordering::Relaxed) {
            0 => self.flow.reconnect_backoff,
            n => (FIRST * (1 << n.min(6)))
                .min(LONGEST)
                .max(self.flow.reconnect_backoff),
        }
    }

    /// The follower `holds` its log up to there, and nothing was sent to it in this
    /// session. Whether metadata has to hear first that it held more once: see
    /// [`super::follower_position`]. This asks for the renewal that says it.
    fn waits_for_its_position(&self, fence: SessionFence, holds: u64) -> bool {
        let epoch = match fence {
            SessionFence::Reconciled { epoch, .. } => Some(epoch),
            SessionFence::NotRequired => None,
        };
        let Some(went_back) = self
            .channel
            .confirmed
            .holds(epoch, holds, self.newest_mark())
        else {
            return false;
        };
        if went_back.is_new {
            vtop_log::stderr_line!(
                "warning: replica {} at {}: it confirmed this leader's records up to offset {} and \
                 now holds them up to offset {holds} only. Its disk went back to an older copy or \
                 was replaced. This leader sends it the lost records again, and until then it \
                 counts for no majority. If nobody replaced or restored that disk, find out what \
                 happened to it: docs/operate/lost-replica-disk.md. \
                 vtop_broker_follower_behind_confirmed is 1 for it meanwhile",
                self.channel.node_id,
                self.config.addr,
                went_back.confirmed
            );
        }
        if went_back.waits {
            let leader = self.lineage.leader.get().and_then(std::sync::Weak::upgrade);
            if let Some(leader) = leader {
                leader.ask_for_a_renewal();
            }
        }
        went_back.waits
    }

    /// The newest mark this leader published, 0 if none.
    fn newest_mark(&self) -> u64 {
        let of_a_round = self.hwm_rx.rx.borrow();
        let of_a_round = of_a_round.as_ref().map(|it| it.committed_high_watermark);
        let idle = self
            .channel
            .idle_mark
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let idle = idle.as_ref().map(|it| it.update.committed_high_watermark);
        of_a_round.max(idle).unwrap_or(0)
    }

    /// Look the name up if it is due, then dial whatever address we hold.
    ///
    /// One future so the caller can put one deadline over both.
    async fn resolve_and_connect(&mut self) -> std::io::Result<TcpStream> {
        self.re_resolve_if_due().await;
        let tcp = TcpStream::connect(self.config.addr).await?;
        vtop_meta::transport::no_delay("replica client", tcp.set_nodelay(true));
        Ok(tcp)
    }

    async fn re_resolve_if_due(&mut self) {
        let Some(host) = self.config.host.clone() else {
            return;
        };
        if self
            .resolved_at
            .is_some_and(|at| at.elapsed() < FOLLOWER_RERESOLVE_INTERVAL)
        {
            return;
        }
        // Claimed before the await, so a resolver that has stopped answering
        // cannot be asked again on the next backoff while the first query is
        // still outstanding (review).
        self.resolved_at = Some(std::time::Instant::now());
        // HALF the shared budget, not all of it. The caller now puts one
        // deadline over the lookup and the dial together, so a lookup allowed
        // to consume the whole thing would leave nothing for the connection it
        // exists to prepare — and the cached address is often still reachable
        // (review).
        if let Some(addr) = address_now(&host, self.flow.connect_timeout / 2).await {
            self.config.addr = addr;
        }
    }

    /// True when this session opened before there was a leader (`alone`) and one
    /// has been attached since (#641). It must end before it writes a record or
    /// a mark, so the next session opens fenced, and its follower is compared.
    /// The second goes for a plaintext plane too, which sends no fence.
    fn session_predates_lineage(&self, alone: bool) -> bool {
        alone && self.lineage.attached()
    }

    /// The current mark, capped for this follower (#599, see [`mark_cap`]),
    /// when it was published since the last pass or its cap moved it off the
    /// one this session last sent (`sent`, as epoch and mark). Marks the
    /// cell's value seen. A republished mark is sent again, as it always
    /// was: a follower that refused it (an epoch it had not yet adopted)
    /// gets another chance.
    ///
    /// The mark announced without a round (#727) counts too, if this session
    /// was compared at its epoch; the newer of the two goes out. Neither goes
    /// above `compared`, while the follower holds records that were not.
    fn mark_due(
        &mut self,
        fence: SessionFence,
        sent: Option<(u64, u64)>,
        compared: Option<u64>,
    ) -> Option<CommittedHwmUpdate> {
        let (published, current) = self.hwm_rx.take_published();
        let round =
            current.map(|mark| capped_mark(mark, self.channel.mark_cap(&self.tenure_start)));
        let idle = self
            .channel
            .idle_mark
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .map(|mark| mark.update)
            .filter(|mark| fence.compared_at(mark.fencing_epoch));
        let update = round
            .into_iter()
            .chain(idle)
            .max_by_key(|mark| (mark.fencing_epoch, mark.committed_high_watermark))?;
        let update = capped_mark(update, compared);
        if !published && sent == Some((update.fencing_epoch, update.committed_high_watermark)) {
            None
        } else {
            Some(update)
        }
    }

    /// The mark announced without a round (#727), while no round of its epoch
    /// has sent one: from then on this follower hears of every new mark.
    fn idle_mark_awaited(&self) -> Option<IdleMark> {
        let idle = self
            .channel
            .idle_mark
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()?;
        let overtaken = self
            .hwm_rx
            .rx
            .borrow()
            .as_ref()
            .is_some_and(|round| round.fencing_epoch >= idle.update.fencing_epoch);
        (!overtaken).then_some(idle)
    }

    /// Open the session with the fence a promotion probe sends (#641; see
    /// [`NetworkedReplicaSet::reconcile_followers_against`]): this leader's
    /// epoch and history, so the follower reconciles its log against this
    /// leader before it reports a status, takes a mark, or acks a record.
    ///
    /// Returns the range the fence named, for the status probe. Any refusal
    /// ends the session; the driver retries after its backoff. A follower
    /// whose metadata view has not reached this leader's grant refuses until
    /// it has, and it would refuse this leader's appends until then anyway.
    async fn fence_session(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
    ) -> Result<(SessionFence, Option<RangeIdentity>), SessionOutcome> {
        let Some(cell) = self.lineage.leader.get() else {
            return Ok((SessionFence::NotRequired, None));
        };
        // Plaintext: no fence is sent (see `reconcile_followers_against`),
        // but the session still needs the range, so the status probe can ask
        // where the follower is and the leader's log can catch it up (#599).
        // A leader with no live grant to read it from leaves the session as
        // it was: no probe, nothing carried from the log.
        if self.connector.is_none() {
            let Some(leader) = cell.upgrade() else {
                return Err(SessionOutcome::Disconnected);
            };
            let range = self
                .lineage
                .read(leader, self.flow.connect_timeout)
                .await
                .map(|lineage| lineage.range);
            // Without a probe nothing would be compared either.
            if range.is_none() {
                return Err(SessionOutcome::Disconnected);
            }
            return Ok((SessionFence::NotRequired, range));
        }
        // The leader is gone: this replica set is being torn down.
        let Some(leader) = cell.upgrade() else {
            return Err(SessionOutcome::Disconnected);
        };
        // No live grant (yet, or any more), or no answer in time: nothing to
        // replicate under. At most one read is in flight for the set.
        let Some(lineage) = self.lineage.read(leader, self.flow.connect_timeout).await else {
            return Err(SessionOutcome::Disconnected);
        };
        let request_id = *next_request_id;
        *next_request_id = next_request_id.wrapping_add(1);
        let frame = WireFrame {
            request_id,
            stream_id: 0,
            message: Message::ReplicaFenceRequest(vtop_protocol::ReplicaFenceRequest {
                range: lineage.range.clone(),
                fencing_epoch: lineage.fencing_epoch,
                leader_epoch_starts: lineage
                    .epoch_starts
                    .iter()
                    .map(|entry| vtop_protocol::ReplicaEpochStart {
                        epoch: entry.epoch,
                        start_offset: entry.start_offset,
                    })
                    .collect(),
            }),
        };
        if self.send(stream, &frame, 0).await.is_err() {
            return Err(SessionOutcome::Disconnected);
        }
        let reply = match timeout(
            self.flow.connect_timeout,
            read_frame(stream, REPLICA_LIMITS),
        )
        .await
        {
            Ok(Ok(Some(frame))) => frame,
            Err(_) => {
                self.fences_unanswered.fetch_add(1, Ordering::Relaxed);
                return Err(SessionOutcome::Disconnected);
            }
            _ => return Err(SessionOutcome::Disconnected),
        };
        self.fences_unanswered.store(0, Ordering::Relaxed);
        if reply.request_id != request_id {
            return Err(SessionOutcome::Disconnected);
        }
        let refusal = match reply.message {
            // Exactly this leader's epoch, as the promotion probe requires: a
            // higher one means a newer grant overtook this leader.
            // A replica that holds records but has no history this leader
            // can compare against (no journal, or a broken one) gets no
            // session (#649 review). Its fence left it as it was, since
            // nothing there can tell which of its records match this
            // leader's. Given a session, it would report all of them as held,
            // so this leader would prune what it must send, and its mark and
            // appends would land over records that may differ (#261). Keeping
            // a dispute from its mark instead would discard records it may
            // hold validly, which this leader can re-send only while its
            // bounded buffer still has them. Refused, it keeps its log, takes
            // nothing, and acks nothing until `vtopctl node repair` installs
            // a history. A leader with no history of its own compares nothing
            // and refuses nobody; an empty replica has nothing to dispute.
            Message::ReplicaFenceResponse(response)
                if response.fencing_epoch == lineage.fencing_epoch
                    && !lineage.epoch_starts.is_empty()
                    && response.epoch_starts.is_empty()
                    && response.next_offset > 0 =>
            {
                format!(
                    "it holds {} record(s) but has no epoch history this leader can compare; \
                     it gets no session until `vtopctl node repair` installs one",
                    response.next_offset
                )
            }
            Message::ReplicaFenceResponse(response)
                if response.fencing_epoch == lineage.fencing_epoch =>
            {
                let compared = !lineage.epoch_starts.is_empty()
                    && (!response.epoch_starts.is_empty() || response.next_offset == 0);
                // Before the session sends anything (#727): what an older
                // session returned must not speak for this follower any more.
                *self
                    .channel
                    .fenced
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(FencedHistory {
                    node_id: self.config.node_id,
                    fencing_epoch: lineage.fencing_epoch,
                    epoch_starts: response
                        .epoch_starts
                        .iter()
                        .map(|entry| crate::fencing_epochs::EpochStart {
                            epoch: entry.epoch,
                            start_offset: entry.start_offset,
                        })
                        .collect(),
                    next_offset: response.next_offset,
                });
                // After it: a full stderr makes the line wait.
                if response.truncated_records > 0 {
                    vtop_log::stderr_line!(
                        "replica {}: discarded {} record(s) from offset {} that this leader \
                         (epoch {}) supersedes, before the session carried anything (#641)",
                        self.config.node_id,
                        response.truncated_records,
                        response.next_offset,
                        lineage.fencing_epoch
                    );
                }
                return Ok((
                    SessionFence::Reconciled {
                        epoch: lineage.fencing_epoch,
                        compared,
                    },
                    Some(lineage.range),
                ));
            }
            Message::ReplicaFenceResponse(response) => format!(
                "it answered at epoch {} rather than this leader's {}",
                response.fencing_epoch, lineage.fencing_epoch
            ),
            Message::Error(error) => format!("{:?} {}", error.code, error.message),
            other => format!("unexpected reply {other:?}"),
        };
        warn_rate_limited(
            "replica-driver",
            &format!(
                "replica {} at {}: the session fence at epoch {} was refused ({refusal}); no \
                 record or mark is sent until it reconciles against this leader (#641)",
                self.config.node_id, self.config.addr, lineage.fencing_epoch
            ),
        );
        Err(SessionOutcome::Disconnected)
    }

    async fn connect_and_session(
        &mut self,
        next_request_id: &mut u64,
        retransmission: &mut VecDeque<BufferedBatch>,
        retransmission_bytes: &mut usize,
        pending: &mut VecDeque<FollowerCmd>,
    ) -> SessionOutcome {
        // ASK WHERE THE FOLLOWER IS BEFORE DIALLING WHERE IT WAS (#367), under
        // ONE budget with the dial. Bounding them separately let a stalled
        // resolver spend a full connect timeout before the cached address —
        // which may be perfectly reachable — was tried at all, so a follower
        // stream took twice as long to come back as the number that was tuned
        // for it (review). Finding out where a peer is, is part of reaching
        // it.
        // The budget covers the whole of ESTABLISHMENT — lookup, dial and
        // handshake — because they are one thing from the caller's side and
        // splitting them lets each pay the full price in turn (review). The
        // deadline is computed once and the remainder carried forward, so a
        // slow name lookup shortens the handshake's share rather than granting
        // it a fresh one.
        let budget = self.flow.connect_timeout;
        let deadline = tokio::time::Instant::now() + budget;
        let tcp = match timeout(budget, self.resolve_and_connect()).await {
            Ok(Ok(tcp)) => tcp,
            _ => return SessionOutcome::Disconnected,
        };
        keep_alive(&tcp);
        let mut stream = match self.connector.as_ref() {
            Some(connector) => {
                let server_name = match ServerName::try_from(self.config.server_name.clone()) {
                    Ok(name) => name,
                    Err(_) => return SessionOutcome::Disconnected,
                };
                let tls =
                    match tokio::time::timeout_at(deadline, connector.connect(server_name, tcp))
                        .await
                    {
                        Ok(Ok(stream)) => stream,
                        Ok(Err(error)) => {
                            // Named, once per window (review): this dialer
                            // retries every backoff, and a transport
                            // mismatch was a silent reconnect loop with the
                            // hint nowhere.
                            warn_rate_limited(
                                // Keyed by the PLANE (review), like the server side: one
                                // line per window for the whole replication plane, not
                                // one per follower.
                                "replica-driver",
                                &format!(
                                    "replica {} at {}: TLS handshake failed: {error}{}",
                                    self.config.node_id,
                                    self.config.addr,
                                    tls_handshake_hint(&error)
                                ),
                            );
                            return SessionOutcome::Disconnected;
                        }
                        Err(_) => return SessionOutcome::Disconnected,
                    };
                // Skipped EXPLICITLY under plaintext below, not folded into a
                // helper that tolerates a missing certificate: this check is
                // what stops a leader replicating into whichever replica now
                // answers a reused address, and its absence is a fact worth
                // seeing at the call site.
                if assert_peer_uuid(peer_certs_client(&tls), self.config.node_id).is_err() {
                    return SessionOutcome::Disconnected;
                }
                MaybeTls::Tls(Box::new(tls.into()))
            }
            None => MaybeTls::Plain(tcp),
        };
        // The version exchange opens every session (#634), inside the same
        // establishment budget. A follower that predates it answers with a
        // typed refusal and is spoken to as before; one the cluster's level
        // has left behind is refused by name, and this driver keeps retrying
        // on its backoff until the follower is upgraded.
        let peer = match tokio::time::timeout_at(
            deadline,
            super::version::open_session(&mut stream, &self.flow.version),
        )
        .await
        {
            Ok(Ok(peer)) => {
                self.channel
                    .protocol
                    .store(peer.protocol(), Ordering::SeqCst);
                peer
            }
            Ok(Err(error)) => {
                if matches!(error, crate::BrokerError::ReplicaVersion(_)) {
                    warn_rate_limited(
                        "replica-driver",
                        &format!(
                            "replica {} at {}: {error}",
                            self.config.node_id, self.config.addr
                        ),
                    );
                }
                return SessionOutcome::Disconnected;
            }
            Err(_) => return SessionOutcome::Disconnected,
        };
        // Reconcile before anything else (#641): the status probe below
        // prunes the retransmission buffer by what the follower reports, and
        // it must report a log already judged against this leader.
        let (session_fence, fenced_range) =
            match self.fence_session(&mut stream, next_request_id).await {
                Ok(fenced) => fenced,
                Err(outcome) => return outcome,
            };
        let alone = fenced_range.is_none();
        // Catch-up probe + bounded retransmission. Mark connected only after the
        // optional status exchange succeeds so tests do not observe a false ready.
        let range = fenced_range.or_else(|| {
            retransmission
                .front()
                .and_then(|batch| batch.requests.first().map(|r| r.range.clone()))
                .or_else(|| {
                    pending.iter().find_map(|cmd| match cmd {
                        FollowerCmd::Replicate { requests, .. } => {
                            requests.first().map(|r| r.range.clone())
                        }
                        _ => None,
                    })
                })
        });
        // A leader attached while this session was opening unfenced: it ends
        // before its status read can prune the buffer (#649 review).
        if self.session_predates_lineage(alone) {
            return SessionOutcome::Disconnected;
        }
        // What the buffer cannot cover, the log can (#881) - to a follower this
        // session fenced: the fence is what reconciled its log against this
        // leader's (#641) and gave it the history the records are filed under
        // (#640).
        //
        // A plaintext plane has no fence to send and no failover to reconcile
        // after (`reconcile_followers_against`): its leader is the only writer
        // its followers have ever had. Without the catch-up a restarted leader,
        // whose buffer is empty, could never reach a follower behind the records
        // it fsynced but never got acknowledged (#599).
        let from_log =
            matches!(session_fence, SessionFence::Reconciled { .. }) || self.connector.is_none();
        // A fence compares epochs. A leader that served one epoch twice, as one
        // with a configured epoch does, can have written two records at one
        // offset in it, and no fence sees that. Neither does the fence of a
        // leader that got its epoch from a lease later. The records show it.
        let mut compare = from_log && self.lineage.attached();
        let mut comparison = Comparison::default();
        if let Some(range) = range {
            let request_id = *next_request_id;
            *next_request_id = next_request_id.wrapping_add(1);
            let status_frame = WireFrame {
                request_id,
                stream_id: if compare {
                    vtop_protocol::REPLICA_COMPARE_STREAM
                } else {
                    0
                },
                message: Message::ReplicaStatusRequest(ReplicaStatusRequest { range }),
            };
            if self.send(&mut stream, &status_frame, 0).await.is_err() {
                return SessionOutcome::Disconnected;
            }
            let reply = read_frame(&mut stream, REPLICA_LIMITS);
            let reply = match timeout(self.flow.silence_allowed(0), reply).await {
                Ok(Ok(Some(frame))) => frame,
                _ => return SessionOutcome::Disconnected,
            };
            if reply.request_id != request_id {
                return SessionOutcome::Disconnected;
            }
            match reply.message {
                Message::ReplicaStatusResponse(mut status) => {
                    if self.waits_for_its_position(session_fence, status.next_offset) {
                        return SessionOutcome::NotNow;
                    }
                    // An older replica repeats the stream id, and cannot compare.
                    compare &= reply.stream_id != vtop_protocol::REPLICA_COMPARE_STREAM;
                    // Where the acknowledged records end, as far as it says.
                    let acknowledged = status
                        .local_committed_offset
                        .saturating_add(u64::from(reply.stream_id == 1));
                    if compare {
                        // What it acked to this leader since this leader
                        // started needs no second look.
                        let agreed = self.channel.agreed_through.load(Ordering::SeqCst);
                        status.local_committed_offset = status
                            .local_committed_offset
                            .max(agreed.min(status.next_offset));
                    }
                    self.channel
                        .durable_offset
                        .store(status.local_committed_offset, Ordering::SeqCst);
                    // Drop buffer entries already covered; retransmit the
                    // rest. Covered means held AND acked as this leader's
                    // (review of #957): a round the follower applied whose
                    // ack the dropped connection lost is durable there but
                    // not agreed (`agreed_through`), and pruning it left the
                    // follower's mark capped below it on a quiet range,
                    // since the log catch-up starts at its durable offset
                    // and finds nothing to send. Resent, it is compared byte
                    // for byte and acked as a retry (or its conflicting
                    // tail replaced), and the ack lifts the cap.
                    let cap = self.channel.mark_cap(&self.tenure_start);
                    while let Some(front) = retransmission.front() {
                        let agreed = cap.is_none_or(|cap| front.leader_committed_offset <= cap);
                        if agreed && front.leader_committed_offset <= status.local_committed_offset
                        {
                            if let Some(done) = retransmission.pop_front() {
                                *retransmission_bytes =
                                    retransmission_bytes.saturating_sub(done.bytes);
                                self.budget.release_catch_up(done.bytes as u64);
                            }
                        } else {
                            break;
                        }
                    }
                    // Move the remaining buffer back into pending for
                    // retransmission. The catch-up charge is released here
                    // and re-taken by `push_retransmission` when a batch is
                    // actually re-sent, so every byte is charged exactly once
                    // while it occupies the retransmission buffer.
                    drain_retransmission_to_pending(pending, retransmission, retransmission_bytes);
                    if let SessionFence::Reconciled { epoch, .. } = session_fence {
                        drop_superseded(pending, epoch, &self.budget);
                    }
                    if from_log {
                        comparison = Comparison {
                            through: status.local_committed_offset,
                            to: if compare {
                                status.next_offset
                            } else {
                                status.local_committed_offset
                            },
                            acknowledged,
                        };
                        match self
                            .catch_up_from_log(
                                &mut stream,
                                next_request_id,
                                session_fence,
                                &mut comparison,
                                pending,
                            )
                            .await
                        {
                            Ok(read) => self.log_unread = !read && self.may_read_later(),
                            Err(outcome) => return outcome,
                        }
                    }
                }
                _ => return SessionOutcome::Disconnected,
            }
        }
        if self.session_predates_lineage(alone) {
            return SessionOutcome::Disconnected;
        }
        self.channel.connected.store(true, Ordering::SeqCst);

        let mut inflight: HashMap<u64, Inflight> = HashMap::new();
        let mut inflight_bytes = 0usize;
        // The mark this session last sent, as (epoch, mark). `None` on every
        // fresh session, so the current mark is sent again: `changed()` only
        // fires on NEW values, and a follower that was down when the last
        // update was published would otherwise sit on a stale high-water
        // mark until the next one happened to arrive, which on a quiet range
        // may be never.
        let mut mark_sent: Option<(u64, u64)> = None;
        // When an announced mark is next looked after; see `IDLE_MARK_REPEAT`.
        let mut idle_due = tokio::time::Instant::now() + IDLE_MARK_REPEAT;
        // Since when an answer is due: the last one, or the first frame that
        // was sent when none was. See `silence_allowed`.
        let mut answer_due_since: Option<tokio::time::Instant> = None;
        // Where a newer epoch than the one this session is fenced at starts.
        let mut newer_start: Option<EpochStart> = None;
        // A round waits for the next session: see `needs_a_new_fence`. What is
        // in flight is answered first, since its producers wait for that.
        let mut fence_first = false;

        'session: loop {
            // Two reasons an open session ends before it writes anything,
            // judged in this order so a session closes once, for the reason
            // that outlasts the other: a peer the finalized level no longer
            // admits (#634; refused, and said, until it is upgraded), then a
            // leader attached after this session opened unfenced (#641; the
            // next session is fenced and proceeds).
            if !self.still_admitted(peer) || self.session_predates_lineage(alone) {
                requeue_inflight(pending, &mut inflight, retransmission);
                return SessionOutcome::Disconnected;
            }
            // A range nobody writes to (#727). The announced mark goes out
            // again, or, if this session was fenced at an older epoch and may
            // not carry it, the session ends once: the next one is fenced at
            // this epoch. That also brings this follower's history, which a
            // leader may be waiting for. Not before the mark has waited a
            // full interval, by which time a range with traffic has sent a
            // round, so a new grant costs it no reconnect.
            let idle = self.idle_mark_awaited();
            let now = tokio::time::Instant::now();
            if let Some(idle) = idle.as_ref().filter(|_| idle_due <= now) {
                idle_due = now + IDLE_MARK_REPEAT;
                if !session_fence.is_older_than(idle.update.fencing_epoch) {
                    mark_sent = None;
                } else if idle.announced + IDLE_MARK_REPEAT <= now {
                    requeue_inflight(pending, &mut inflight, retransmission);
                    return SessionOutcome::Disconnected;
                }
            }
            if self.look_at_the_shortfall().is_some_and(|due| due <= now)
                && inflight.is_empty()
                && pending.is_empty()
            {
                let buffered = retransmission
                    .back()
                    .map_or(0, |batch| batch.leader_committed_offset);
                if let Err(outcome) = self
                    .send_what_it_lacks(
                        &mut stream,
                        next_request_id,
                        session_fence,
                        &mut comparison,
                        pending,
                        buffered,
                    )
                    .await
                {
                    return outcome;
                }
                // That took a while, so the checks above come first again.
                continue 'session;
            }
            // Nor does a mark go over records of another leader.
            let announced = self.hwm_rx.rx.borrow().as_ref().map(|it| it.fencing_epoch);
            if announced.is_some_and(|epoch| session_fence.may_have_missed_a_leader(epoch)) {
                fence_first = true;
            }
            if fence_first && inflight.is_empty() {
                return SessionOutcome::Disconnected;
            }
            // The mark, judged on every pass rather than when it is
            // published (#599): it is capped at what this follower has acked
            // of this leader's records, so a mark held back by the cap goes
            // out on the pass after the ack that lifts it.
            let compared = comparison.unfinished().then_some(comparison.through);
            let due = match fence_first {
                true => None,
                false => self.mark_due(session_fence, mark_sent, compared),
            };
            if let Some(update) = due {
                // Published since it was looked at above.
                if session_fence.may_have_missed_a_leader(update.fencing_epoch) {
                    fence_first = true;
                    continue 'session;
                }
                let sent = (update.fencing_epoch, update.committed_high_watermark);
                let frame = WireFrame {
                    request_id: 0,
                    stream_id: 0,
                    message: Message::CommittedHwmUpdate(update),
                };
                if self
                    .send(&mut stream, &frame, inflight_bytes)
                    .await
                    .is_err()
                {
                    requeue_inflight(pending, &mut inflight, retransmission);
                    return SessionOutcome::Disconnected;
                }
                mark_sent = Some(sent);
            }
            // Drain pending catch-up / deferred replicates while the window allows.
            while !fence_first && can_send(&inflight, inflight_bytes, &self.flow) {
                if comparison.awaits(pending.front()) {
                    // It is the only one that speaks on the stream.
                    if !inflight.is_empty() {
                        break;
                    }
                    if let Err(outcome) = self
                        .catch_up_from_log(
                            &mut stream,
                            next_request_id,
                            session_fence,
                            &mut comparison,
                            pending,
                        )
                        .await
                    {
                        return outcome;
                    }
                    if comparison.awaits(pending.front()) {
                        // This leader's log does not hold its own round yet.
                        return SessionOutcome::Disconnected;
                    }
                    // The mark may go further now.
                    continue 'session;
                }
                if let Some(FollowerCmd::Replicate { requests, .. }) = pending.front() {
                    fence_first = self
                        .needs_a_new_fence(session_fence, &mut newer_start, requests)
                        .await;
                    if fence_first {
                        continue 'session;
                    }
                }
                let Some(FollowerCmd::Replicate {
                    requests,
                    leader_committed_offset,
                    bytes,
                    response_tx,
                    catch_up_charged,
                }) = pending.pop_front()
                else {
                    break;
                };
                let refused = !self.still_admitted(peer);
                if refused || !window_allows(inflight.len(), inflight_bytes, bytes, &self.flow) {
                    pending.push_front(FollowerCmd::Replicate {
                        requests,
                        leader_committed_offset,
                        bytes,
                        response_tx,
                        catch_up_charged,
                    });
                    if refused {
                        requeue_inflight(pending, &mut inflight, retransmission);
                        return SessionOutcome::Disconnected;
                    }
                    break;
                }
                if let Err(outcome) = self
                    .send_replicate(
                        &mut stream,
                        &mut SessionSendState {
                            next_request_id,
                            inflight: &mut inflight,
                            inflight_bytes: &mut inflight_bytes,
                            retransmission,
                            retransmission_bytes,
                        },
                        OutboundBatch {
                            requests,
                            leader_committed_offset,
                            bytes,
                            response_tx,
                            catch_up_charged,
                        },
                    )
                    .await
                {
                    requeue_inflight(pending, &mut inflight, retransmission);
                    return outcome;
                }
            }

            let resend_due = self
                .look_at_the_shortfall()
                .filter(|_| inflight.is_empty() && pending.is_empty());
            let silent_since = match inflight.is_empty() {
                true => {
                    answer_due_since = None;
                    tokio::time::Instant::now()
                }
                false => *answer_due_since.get_or_insert_with(tokio::time::Instant::now),
            };
            let silence_allowed = self.flow.silence_allowed(inflight_bytes);
            tokio::select! {
                // In this order: after a pause of this process an answer and
                // the end of the wait for it are both there, and the answer
                // counts. At most a window of answers comes before the rest.
                biased;
                _ = self.stop_rx.recv() => {
                    fail_inflight(&mut inflight);
                    return SessionOutcome::Shutdown;
                }
                frame = read_frame(&mut stream, REPLICA_LIMITS), if !inflight.is_empty() => {
                    match frame {
                        // An ack from a peer the level has since left behind
                        // is not counted (#634 review): the session closes,
                        // and what it had in flight is sent again elsewhere.
                        Ok(Some(_)) if !self.still_admitted(peer) => {
                            requeue_inflight(pending, &mut inflight, retransmission);
                            return SessionOutcome::Disconnected;
                        }
                        Ok(Some(frame)) => {
                            answer_due_since = None;
                            if handle_response(
                                frame,
                                &mut inflight,
                                &mut inflight_bytes,
                                &self.channel,
                            ) == ResponseOutcome::Resync
                            {
                                requeue_inflight(pending, &mut inflight, retransmission);
                                return SessionOutcome::Disconnected;
                            }
                        }
                        _ => {
                            requeue_inflight(pending, &mut inflight, retransmission);
                            return SessionOutcome::Disconnected;
                        }
                    }
                }
                _ = tokio::time::sleep_until(silent_since + silence_allowed), if !inflight.is_empty() => {
                    self.say_silent(silence_allowed);
                    requeue_inflight(pending, &mut inflight, retransmission);
                    return SessionOutcome::Disconnected;
                }
                // A new high-water mark. `changed()` yields once per update and
                // always exposes the newest value, so a burst collapses to a
                // single frame instead of a queue that can overflow. This arm
                // only wakes the loop: its top sends the mark, capped (#599),
                // after the checks every write passes there (#634, #641). The
                // cell remembers the wake, so the top sends a republished
                // mark equal to the last one sent (review of #957).
                changed = self.hwm_rx.changed() => {
                    if changed.is_err() {
                        // Every sender is gone, which means the replica set is
                        // being torn down. The command channel governs
                        // lifecycle, so let that arm decide; this one simply
                        // stops producing.
                        std::future::pending::<()>().await;
                    }
                }
                _ = tokio::time::sleep_until(idle_due), if idle.is_some() => {}
                _ = tokio::time::sleep_until(resend_due.unwrap_or(idle_due)), if resend_due.is_some() => {}
                // Not while the session waits to end: rounds stay in the bounded
                // queue, and a full one is a missed ack, as for any slow
                // follower. `pending` has no bound of its own.
                cmd = self.cmd_rx.recv(), if !fence_first => {
                    match cmd {
                        None => {
                            fail_inflight(&mut inflight);
                            return SessionOutcome::Shutdown;
                        }
                        Some(FollowerCmd::DropConnection) => {
                            requeue_inflight(pending, &mut inflight, retransmission);
                            return SessionOutcome::Disconnected;
                        }
                        Some(FollowerCmd::Replicate {
                            requests,
                            leader_committed_offset,
                            bytes,
                            response_tx,
                            catch_up_charged,
                        }) => {
                            // Re-judged before every batch (#634 review): the
                            // level can rise while a session is open, and a
                            // peer it leaves behind must stop taking part now,
                            // not when it next reconnects. Judged before the
                            // #641 lineage check below: the batch is missed, as
                            // a slow follower's is, since this peer is refused
                            // until it is upgraded, while a session that only
                            // predates the lineage keeps it for the next one.
                            if !self.still_admitted(peer) {
                                if catch_up_charged {
                                    self.budget.release_catch_up(bytes as u64);
                                }
                                drop((requests, leader_committed_offset, response_tx));
                                requeue_inflight(pending, &mut inflight, retransmission);
                                return SessionOutcome::Disconnected;
                            }
                            // Kept for the next, fenced session (#641).
                            if self.session_predates_lineage(alone) {
                                pending.push_front(FollowerCmd::Replicate {
                                    requests,
                                    leader_committed_offset,
                                    bytes,
                                    response_tx,
                                    catch_up_charged,
                                });
                                requeue_inflight(pending, &mut inflight, retransmission);
                                return SessionOutcome::Disconnected;
                            }
                            // Behind the round that waits, if one does.
                            fence_first = fence_first
                                || self
                                    .needs_a_new_fence(session_fence, &mut newer_start, &requests)
                                    .await;
                            // The top of the loop compares first, or ends the
                            // session.
                            if fence_first || comparison.unfinished() {
                                pending.push_back(FollowerCmd::Replicate {
                                    requests,
                                    leader_committed_offset,
                                    bytes,
                                    response_tx,
                                    catch_up_charged,
                                });
                                continue;
                            }
                            if !window_allows(inflight.len(), inflight_bytes, bytes, &self.flow) {
                                // Slow follower: miss this ack rather than stall.
                                // A transferred charge dies with the dropped
                                // batch, so release it here.
                                if catch_up_charged {
                                    self.budget.release_catch_up(bytes as u64);
                                }
                                drop(response_tx);
                                continue;
                            }
                            if let Err(outcome) = self
                                .send_replicate(
                                    &mut stream,
                                    &mut SessionSendState {
                                        next_request_id,
                                        inflight: &mut inflight,
                                        inflight_bytes: &mut inflight_bytes,
                                        retransmission,
                                        retransmission_bytes,
                                    },
                                    OutboundBatch {
                                        requests,
                                        leader_committed_offset,
                                        bytes,
                                        response_tx,
                                        catch_up_charged,
                                    },
                                )
                                .await
                            {
                                requeue_inflight(pending, &mut inflight, retransmission);
                                return outcome;
                            }
                        }
                    }
                }
            }
        }
    }

    /// Whether a round has to wait for a session that is fenced at its epoch.
    ///
    /// The leader was granted its range again while this session stayed open, and
    /// a producer sends a record from before that once more. The follower has no
    /// history of the new epoch, which a fence brings, so it would file the record
    /// under the epoch it has adopted meanwhile. That epoch did not write it. A
    /// later leader with that history then cut the record from the log of the
    /// replica that wrote it, where it was acknowledged (#727).
    ///
    /// The records of the new epoch itself keep their session. A follower that
    /// lacks one from before them refuses them for their offset. That holds only
    /// if nobody else led since the fence: with a record of another leader where
    /// this one has its own, the follower's log can end at the right offset, and
    /// it would take what follows on top.
    ///
    /// `newer_start` keeps the answer of the leader for the rounds that follow. If
    /// it has none the round waits too: that is one reconnect while the lease is
    /// live, and otherwise a wait until it is. A leader without any history has
    /// none to bring, so nothing waits for it, unless another node may have led in
    /// between.
    async fn needs_a_new_fence(
        &self,
        fence: SessionFence,
        newer_start: &mut Option<EpochStart>,
        requests: &[ReplicaAppendRequest],
    ) -> bool {
        let newest = requests.iter().map(|request| request.fencing_epoch).max();
        let Some(epoch) = newest.filter(|epoch| fence.is_older_than(*epoch)) else {
            return false;
        };
        if fence.may_have_missed_a_leader(epoch) {
            return true;
        }
        if newer_start.is_none_or(|start| start.epoch != epoch) {
            let leader = self.lineage.leader.get().and_then(std::sync::Weak::upgrade);
            let lineage = match leader {
                Some(leader) => self.lineage.read(leader, self.flow.connect_timeout).await,
                None => None,
            };
            *newer_start = lineage.and_then(|lineage| {
                if lineage.epoch_starts.is_empty() {
                    let start_offset = 0;
                    return Some(EpochStart {
                        epoch,
                        start_offset,
                    });
                }
                let mut starts = lineage.epoch_starts.into_iter();
                starts.find(|start| start.epoch == epoch)
            });
        }
        newer_start.is_none_or(|start| {
            requests
                .iter()
                .any(|request| request.expected_base_offset < start.start_offset)
        })
    }

    /// Whether a log that could not be read for this follower may be later: not
    /// without a leader, nor where retention took what it lacks.
    fn may_read_later(&self) -> bool {
        self.lineage.attached() && !self.channel.below_catch_up_horizon.load(Ordering::SeqCst)
    }

    /// When the follower is next sent what it lacks; `None` if it lacks nothing.
    fn look_at_the_shortfall(&mut self) -> Option<tokio::time::Instant> {
        let meant = if self.log_unread {
            u64::MAX
        } else {
            self.channel.meant_through.load(Ordering::SeqCst)
        };
        self.shortfall = Shortfall::judge(
            self.shortfall,
            self.channel.durable_offset.load(Ordering::SeqCst),
            meant,
            tokio::time::Instant::now(),
        );
        self.shortfall.map(|shortfall| shortfall.due)
    }

    /// Send the follower what it lacks of the rounds meant for it; see
    /// [`Shortfall`]. Only with nothing in flight and nothing pending: it is
    /// the only one that speaks on the stream, and the follower's log ends
    /// where it last said, or is compared from there first. `buffered` is where
    /// the retransmission buffer ends. `Err` ends the session.
    async fn send_what_it_lacks(
        &mut self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        comparison: &mut Comparison,
        pending: &mut VecDeque<FollowerCmd>,
        buffered: u64,
    ) -> Result<(), SessionOutcome> {
        let Some(shortfall) = self.shortfall.as_mut() else {
            return Ok(());
        };
        let (from, since) = (shortfall.held, shortfall.since);
        shortfall.put_off(tokio::time::Instant::now());
        if let Some(leader) = self.lineage.leader.get() {
            let Some(leader) = leader.upgrade() else {
                return Err(SessionOutcome::Disconnected);
            };
            // No live grant now: nothing to send under, and no session would
            // open either.
            let Some(lineage) = self.lineage.read(leader, self.flow.connect_timeout).await else {
                return Ok(());
            };
            // The records may be older than this epoch, and only a fence at it
            // tells the follower which epoch to file them under (#640). That
            // takes a new session. A follower that has not read the new grant
            // yet refuses the fence, so it gets the time that takes first.
            if fence.is_older_than(lineage.fencing_epoch) {
                if since.elapsed() < EPOCH_CHANGE_TAKES {
                    return Ok(());
                }
                // The next session can send them, so it does not wait long.
                self.shortfall = None;
                return Err(SessionOutcome::Disconnected);
            }
        }
        if !comparison.unfinished() {
            *comparison = Comparison {
                through: from,
                to: from,
                acknowledged: from,
            };
        }
        let read = match self
            .catch_up_from_log(stream, next_request_id, fence, comparison, pending)
            .await
        {
            Ok(read) => read,
            Err(SessionOutcome::NotNow) => return Ok(()),
            Err(outcome) => return Err(outcome),
        };
        self.log_unread = !read && self.may_read_later();
        // The log cannot give them. A new session sends them from the
        // retransmission buffer, if that has them, and would find the same if
        // not, as when retention took them.
        if read || buffered <= from {
            Ok(())
        } else {
            Err(SessionOutcome::Disconnected)
        }
    }

    /// Whether the peer of an OPEN session may still take part (#634
    /// review). A session is judged when it opens, but the finalized level
    /// can rise while it stays open; a peer the new level refuses must stop
    /// receiving batches and stop counting toward quorum now, or the gate
    /// would hold only for sessions opened after the raise.
    fn still_admitted(&self, peer: super::version::PeerVersion) -> bool {
        match super::version::judge_peer(self.flow.version.cluster_level.get(), peer) {
            Ok(()) => true,
            Err(why) => {
                warn_rate_limited(
                    "replica-driver",
                    &format!(
                        "replica {} at {}: open session closed: {why}",
                        self.config.node_id, self.config.addr
                    ),
                );
                false
            }
        }
    }

    /// Close the gap between where the follower is and where this session's
    /// stream resumes, from this leader's own log (#881).
    ///
    /// The retransmission buffer holds only what THIS session's driver sent.
    /// A follower missing records this leader never streamed to it — a
    /// deposed leader that missed what its successor received while it was
    /// itself a follower, or any follower behind a leader whose buffer was
    /// born empty at its promotion or restart — had no way back: every
    /// append failed the follower's base-offset check, the session
    /// re-synchronised, and the status probe found nothing in the buffer to
    /// resend, for ever. Under retention it then fell below every peer's log
    /// start and the range ran a replica short.
    ///
    /// Runs only on a session this leader fenced, after the status probe, so
    /// the follower has already reconciled against this leader (#641) and
    /// taken its history (#640): the records sent here are filed under the epochs that wrote
    /// them, exactly as retransmitted ones are, and a suffix it kept in
    /// dispute (#611) is settled by the first append over it. Records go out
    /// in order from the offset the follower reported, as appends at this
    /// leader's epoch, each awaited before the next; the follower applies
    /// them through its ordinary append path, so every check that path makes
    /// still holds. Bounded by the follower's catch-up budget and by where
    /// the queued stream begins, so it never resends what the stream will.
    ///
    /// A follower below this leader's log start cannot be caught up by any
    /// append; it is flagged (`below_catch_up_horizon`) and needs a rebuild.
    ///
    /// `comparison` comes first: see [`Self::compare_logs`]. If this log ends
    /// below the follower's, nothing is carried from it: the rest is compared
    /// when this leader has written there ([`Comparison::awaits`]). A queued
    /// round that begins in what was compared is answered here and not sent. It
    /// could begin below the follower's tail and end above it, and the follower
    /// refuses that.
    ///
    /// Returns whether this leader's log could be read.
    async fn catch_up_from_log(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        comparison: &mut Comparison,
        pending: &mut VecDeque<FollowerCmd>,
    ) -> Result<bool, SessionOutcome> {
        if !self.lineage.attached() {
            return Ok(false);
        }
        // Where the queued stream resumes; everything below it is this
        // read's to send, and nothing at or above it. Not where a round begins
        // that belongs to what is compared. The first round counts, not the
        // lowest: a resend can wait behind records that came after it, and the
        // follower refuses those as long as it lacks what is resent.
        let resume_at = pending
            .iter()
            .filter_map(round_base)
            .find(|base| *base >= comparison.to)
            .unwrap_or(u64::MAX);
        let sent_from = self
            .compare_logs(stream, next_request_id, fence, comparison)
            .await?;
        let mut from = comparison.through;
        // Whether this leader's log reaches down to where the follower is.
        let mut reaches = true;
        while !comparison.unfinished() && from < resume_at {
            let read =
                move |leader: &dyn LeaderLineage| leader.read_catch_up(from, CATCH_UP_MAX_BYTES);
            let appends = match self.read_leader(fence, read).await? {
                CatchUpRead::Appends(appends) => appends,
                CatchUpRead::UpToDate { .. } => break,
                CatchUpRead::BelowLogStart { log_start } => {
                    self.channel
                        .below_catch_up_horizon
                        .store(true, Ordering::SeqCst);
                    warn_rate_limited(
                        "replica-catch-up",
                        &format!(
                            "replica {} at {}: it is durable only through offset {from}, below \
                             this leader's log start {log_start}; retention reclaimed the \
                             records it lacks, so no append can catch it up and it stays out \
                             of the quorum. Rebuild it from this leader (`vtopctl node \
                             repair`); see the replica-below-catch-up-horizon runbook (#881)",
                            self.channel.node_id, self.config.addr
                        ),
                    );
                    reaches = false;
                    break;
                }
                CatchUpRead::Unavailable(reason) => {
                    warn_rate_limited(
                        "replica-catch-up",
                        &format!(
                            "replica {} at {}: it is durable only through offset {from} and \
                             this leader could not read its log to catch it up ({reason}); \
                             this is tried again (#881)",
                            self.channel.node_id, self.config.addr
                        ),
                    );
                    reaches = false;
                    break;
                }
            };
            let mut appends = appends_below(appends, resume_at);
            if appends.is_empty() {
                break;
            }
            let charged = self.charge_what_fits(&mut appends);
            let end = appends_end(from, &appends);
            let epoch = appends.first().map_or(0, |append| append.fencing_epoch);
            // Judged before the frame goes: whether the follower's log below
            // `from` is already agreed with this leader's (#599).
            let agreed_below = self.agreed_below(from);
            let outcome = self
                .send_from_log(stream, next_request_id, 0, appends)
                .await;
            self.budget.release_catch_up(charged);
            let durable = outcome?;
            self.channel
                .durable_offset
                .fetch_max(durable, Ordering::SeqCst);
            if durable < end || durable <= from {
                // Acked short of what was sent: the follower is not taking
                // these, and resending them would only spin.
                return Err(SessionOutcome::Disconnected);
            }
            // The follower holds this leader's records through `end`, and
            // its mark may reach that far (#599) - unless the catch-up began
            // above its cap. It began where the follower said it was, and
            // records it holds between its cap and there may be ones no
            // quorum acknowledged, which a round queued behind this catch-up
            // has yet to replace.
            if agreed_below {
                self.channel.agreed(epoch, end);
            }
            from = durable;
        }
        if reaches {
            self.channel
                .below_catch_up_horizon
                .store(false, Ordering::SeqCst);
        }
        self.answer_from_log(pending, sent_from, from);
        Ok(reaches)
    }

    /// Send the follower this leader's records from its committed mark to its
    /// tail, to compare only ([`InProcessFollower::compare_sent_by`]). It keeps
    /// what is the same and cuts its log at the first record that differs.
    ///
    /// Without all of that there is no session, so no write, no mark and no
    /// majority counts the follower. If this log ends below the follower's, the
    /// comparison stops there, unfinished. Returns where it began.
    async fn compare_logs(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        comparison: &mut Comparison,
    ) -> Result<u64, SessionOutcome> {
        let mut began = comparison.through;
        while comparison.unfinished() {
            let from = comparison.through;
            let read =
                move |leader: &dyn LeaderLineage| leader.read_to_compare(from, CATCH_UP_MAX_BYTES);
            let appends = match self.read_leader(fence, read).await? {
                CatchUpRead::Appends(appends) => appends,
                // The mark says that a majority had the records up to there, and
                // this leader was one of it.
                CatchUpRead::UpToDate { log_end }
                    if log_end < from.max(comparison.acknowledged) =>
                {
                    let acknowledged = from.max(comparison.acknowledged);
                    let told = self
                        .tell_what_is_missing(stream, next_request_id, fence, acknowledged)
                        .await;
                    if !matches!(told, Ok(true)) {
                        self.say_what_is_missing(acknowledged);
                    }
                    return Err(told.err().unwrap_or(SessionOutcome::Disconnected));
                }
                CatchUpRead::UpToDate { .. } => break,
                // Those below were acknowledged before retention took them here,
                // and there is nothing left to compare them with.
                CatchUpRead::BelowLogStart { log_start } => {
                    warn_rate_limited(
                        "replica-compare",
                        &format!(
                            "replica {} at {}: its records from offset {from} to {log_start} \
                             cannot be compared, because this leader's retention has removed \
                             its own",
                            self.channel.node_id, self.config.addr
                        ),
                    );
                    comparison.through = log_start.min(comparison.to);
                    began = comparison.through;
                    self.channel
                        .durable_offset
                        .fetch_max(began, Ordering::SeqCst);
                    continue;
                }
                CatchUpRead::Unavailable(reason) => {
                    warn_rate_limited(
                        "replica-compare",
                        &format!(
                            "replica {} at {}: it holds records from offset {from} to {} that \
                             this leader has to compare with its own, and this leader could not \
                             read them ({reason}). It counts for no majority until that is \
                             done. This is tried again",
                            self.channel.node_id, self.config.addr, comparison.to
                        ),
                    );
                    return Err(SessionOutcome::Disconnected);
                }
            };
            let mut appends = appends_below(appends, comparison.to);
            let charged = self.charge_what_fits(&mut appends);
            let end = appends_end(from, &appends);
            let epoch = appends.first().map_or(0, |append| append.fencing_epoch);
            let agreed_below = self.agreed_below(from);
            let outcome = self
                .send_from_log(
                    stream,
                    next_request_id,
                    vtop_protocol::REPLICA_COMPARE_STREAM,
                    appends,
                )
                .await;
            self.budget.release_catch_up(charged);
            let same = outcome?;
            if same < from || same > end || end <= from {
                return Err(SessionOutcome::Disconnected);
            }
            if same < end {
                // It cut its log there.
                comparison.to = same;
            }
            comparison.through = same;
            self.channel
                .durable_offset
                .fetch_max(same, Ordering::SeqCst);
            if agreed_below {
                self.channel.agreed(epoch, same);
            }
        }
        Ok(began)
    }

    /// Read this leader's log, off the runtime. The leader is held for the read
    /// only: the answer of a follower can take a while, and a leader that steps
    /// down meanwhile has to be gone. A new grant can come between any two
    /// reads, so each is judged: see [`SessionFence::covers`].
    async fn read_leader(
        &self,
        fence: SessionFence,
        read: impl FnOnce(&dyn LeaderLineage) -> CatchUpRead + Send + 'static,
    ) -> Result<CatchUpRead, SessionOutcome> {
        let read = self.ask_leader(read).await?.unwrap_or_else(|| {
            let allowed = self.flow.silence_allowed(0);
            CatchUpRead::Unavailable(format!("its disk did not answer for {allowed:?}"))
        });
        if fence.covers(&read) {
            Ok(read)
        } else {
            Err(SessionOutcome::NotNow)
        }
    }

    /// This leader lacks records, and has not said so itself: it does not know whether
    /// to stop, and goes on.
    fn say_what_is_missing(&self, acknowledged: u64) {
        warn_rate_limited(
            &format!("leader-goes-on-unasked:{}", self.channel.node_id),
            &format!(
                "replica {} at {}: it holds acknowledged records up to offset {acknowledged} at \
                 least, and the log of this leader ends before them. This leader is missing \
                 acknowledged records. It goes on for now, because it could not compare the end \
                 of its log with that replica's, and only if the two are the same can that \
                 replica lead in its place. This is tried again. If a line before this one says \
                 that the replica refused the comparison, that will not change: decide which \
                 side is to stay, see \"When the leader is the one missing records\" in the \
                 runbook of VtopRangeShortOfReplicas. Until then the replica counts for no \
                 majority",
                self.channel.node_id, self.config.addr
            ),
        );
    }

    /// Tell this leader that the follower holds records it lacks, which were
    /// acknowledged through `acknowledged`. Returns whether it has decided what to do,
    /// and then it has said so.
    ///
    /// Within one epoch only the records show whether the leader wrote others in
    /// their place. The follower then refuses to compare them, as it does for any
    /// record that differs from an acknowledged one, and the leader goes on.
    async fn tell_what_is_missing(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        acknowledged: u64,
    ) -> Result<bool, SessionOutcome> {
        let holder = self
            .channel
            .fenced
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            // Without a fence nobody knows its history.
            .unwrap_or(FencedHistory {
                node_id: self.channel.node_id,
                fencing_epoch: 0,
                epoch_starts: Vec::new(),
                next_offset: 0,
            });
        let asked = holder.clone();
        let ask = move |leader: &dyn LeaderLineage| {
            leader.lacks_acknowledged_records(&asked, acknowledged, None)
        };
        let to_compare = self.ask_leader(ask).await?;
        if to_compare != Some(true) {
            return Ok(to_compare.is_some());
        }
        let same_through = self
            .compare_the_end(stream, next_request_id, fence, acknowledged)
            .await?;
        let decided = self
            .ask_leader(move |leader| {
                leader.lacks_acknowledged_records(&holder, acknowledged, Some(same_through))
            })
            .await?;
        Ok(decided.is_some())
    }

    /// Have the follower compare the last records of this leader's log, which ends
    /// below `acknowledged`. Returns where they end.
    ///
    /// The last ones are enough: what the leader wrote after it lost records is at
    /// the end of its log. So its own retention may have taken the first of those, and
    /// not all of them: with nothing to compare, nobody knows.
    ///
    /// The follower's retention may have taken the first of them as well, and it refuses
    /// those. Nobody here knows where its log begins, so then the very last record
    /// decides. If that one is gone too, nobody knows either.
    async fn compare_the_end(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        acknowledged: u64,
    ) -> Result<u64, SessionOutcome> {
        let end = |leader: &dyn LeaderLineage| leader.read_to_compare(u64::MAX, CATCH_UP_MAX_BYTES);
        let CatchUpRead::UpToDate { log_end } = self.read_leader(fence, end).await? else {
            return Err(SessionOutcome::Disconnected);
        };
        let end = log_end.min(acknowledged);
        if end == 0 {
            return Ok(0);
        }
        let from = end.saturating_sub(CATCH_UP_MAX_RECORDS as u64);
        match self
            .compare_from(stream, next_request_id, fence, from, end)
            .await
        {
            Err(SessionOutcome::BelowItsLog) => {
                self.compare_from(stream, next_request_id, fence, end - 1, end)
                    .await
            }
            compared => compared,
        }
    }

    /// Have the follower compare this leader's records from `from`, or from where its
    /// log begins if that is later, to `end`. Returns where they end.
    async fn compare_from(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        fence: SessionFence,
        mut from: u64,
        end: u64,
    ) -> Result<u64, SessionOutcome> {
        let mut is_compared = false;
        while from < end {
            let read =
                move |leader: &dyn LeaderLineage| leader.read_to_compare(from, CATCH_UP_MAX_BYTES);
            let appends = match self.read_leader(fence, read).await? {
                CatchUpRead::Appends(appends) => appends_below(appends, end),
                CatchUpRead::BelowLogStart { log_start } if log_start > from => {
                    from = log_start;
                    continue;
                }
                _ => return Err(SessionOutcome::Disconnected),
            };
            let sent = appends_end(from, &appends);
            let stream_id = vtop_protocol::REPLICA_COMPARE_STREAM;
            let same = self
                .send_from_log(stream, next_request_id, stream_id, appends)
                .await?;
            if same != sent || sent <= from {
                return Err(SessionOutcome::Disconnected);
            }
            is_compared = true;
            from = sent;
        }
        if is_compared {
            Ok(from)
        } else {
            Err(SessionOutcome::Disconnected)
        }
    }

    /// Ask this leader, off the runtime. `None` if it does not answer in time.
    async fn ask_leader<T: Send + 'static>(
        &self,
        ask: impl FnOnce(&dyn LeaderLineage) -> T + Send + 'static,
    ) -> Result<Option<T>, SessionOutcome> {
        let leader = self.lineage.leader.get().and_then(std::sync::Weak::upgrade);
        let Some(leader) = leader else {
            return Err(SessionOutcome::Disconnected);
        };
        let asked = tokio::task::spawn_blocking(move || ask(leader.as_ref()));
        match timeout(self.flow.silence_allowed(0), asked).await {
            Ok(Ok(answer)) => Ok(Some(answer)),
            Ok(Err(_)) => Err(SessionOutcome::Disconnected),
            Err(_) => Ok(None),
        }
    }

    /// Whether this follower's log below `from` is agreed with this leader's.
    fn agreed_below(&self, from: u64) -> bool {
        self.channel
            .mark_cap(&self.tenure_start)
            .is_none_or(|cap| from <= cap)
    }

    /// Charge `appends` to the catch-up budget, which the retransmission buffer
    /// shares (review): a frame that does not fit sheds its last appends until
    /// it does, so a small budget means smaller steps, not a follower that can
    /// never be caught up. Returns what was charged.
    ///
    /// A single append that does not fit goes uncharged. It cannot wait for
    /// room: the rounds that hold the budget are sent after it, and one record
    /// can be larger than the whole budget. A session awaits each before it reads
    /// the next, and one is no larger than a frame, 8 MiB. It is in memory twice
    /// while it is sent, as records and as the encoded frame, so this holds about
    /// 16 MiB for each follower. A data node has one range, so for the process it
    /// is that times the followers.
    fn charge_what_fits(&self, appends: &mut Vec<ReplicaAppendRequest>) -> u64 {
        let mut bytes = approx_batch_bytes(appends) as u64;
        while let Err(full) = self.budget.try_charge_catch_up(bytes) {
            if appends.len() <= 1 {
                warn_rate_limited(
                    &format!("replica-uncharged {}", self.config.node_id),
                    &format!(
                        "replica {} at {}: {bytes} bytes of this leader's log are sent to it \
                         beside the memory budget, which has no room for them ({}). One frame \
                         at a time, so nothing to do",
                        self.config.node_id,
                        self.config.addr,
                        full.as_str()
                    ),
                );
                return 0;
            }
            appends.truncate(appends.len().div_ceil(2));
            bytes = approx_batch_bytes(appends) as u64;
        }
        bytes
    }

    /// Answer the queued rounds whose records the follower just took from this
    /// leader's log, which began at `from` and is agreed through `through`.
    fn answer_from_log(&self, pending: &mut VecDeque<FollowerCmd>, from: u64, through: u64) {
        for cmd in std::mem::take(pending) {
            let base = round_base(&cmd);
            match cmd {
                FollowerCmd::Replicate {
                    leader_committed_offset,
                    bytes,
                    response_tx,
                    catch_up_charged,
                    ..
                } if base.is_some_and(|base| base >= from)
                    && leader_committed_offset <= through =>
                {
                    if catch_up_charged {
                        self.budget.release_catch_up(bytes as u64);
                    }
                    let _ = response_tx.send(FollowerReplicateResult::Acked {
                        local_committed_offset: through,
                    });
                }
                kept => pending.push_back(kept),
            }
        }
    }

    /// One frame of this leader's log, awaited: the offset the follower answers
    /// with. `stream_id` says whether it appends or only compares.
    async fn send_from_log(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        next_request_id: &mut u64,
        stream_id: u64,
        appends: Vec<ReplicaAppendRequest>,
    ) -> Result<u64, SessionOutcome> {
        let request_id = *next_request_id;
        *next_request_id = next_request_id.wrapping_add(1);
        let Some((range, epoch)) = appends
            .first()
            .map(|append| (append.range.clone(), append.fencing_epoch))
        else {
            return Err(SessionOutcome::Disconnected);
        };
        let bytes = approx_batch_bytes(&appends);
        let what = if stream_id == vtop_protocol::REPLICA_COMPARE_STREAM {
            "a comparison"
        } else {
            "a catch-up append"
        };
        let message = if appends.len() == 1 {
            Message::ReplicaAppendRequest(appends.into_iter().next().expect("one append"))
        } else {
            Message::ReplicaAppendBatchRequest(ReplicaAppendBatchRequest { requests: appends })
        };
        let frame = WireFrame {
            request_id,
            stream_id,
            message,
        };
        if self.send(stream, &frame, bytes).await.is_err() {
            return Err(SessionOutcome::Disconnected);
        }
        let allowed = self.flow.silence_allowed(bytes);
        let reply = match timeout(allowed, read_frame(stream, REPLICA_LIMITS)).await {
            Ok(Ok(Some(reply))) => reply,
            Ok(_) => return Err(SessionOutcome::Disconnected),
            Err(_) => {
                self.say_silent(allowed);
                return Err(SessionOutcome::Disconnected);
            }
        };
        if reply.request_id != request_id {
            return Err(SessionOutcome::Disconnected);
        }
        match reply.message {
            Message::ReplicaAppendResponse(ReplicaAppendResponse {
                local_committed_offset,
            }) => {
                self.channel.took_an_append();
                Ok(local_committed_offset)
            }
            Message::Error(ErrorResponse { code, message, .. }) => {
                // As for a round ([`refused_append`]).
                if message != super::ANOTHER_EPOCH
                    || self
                        .channel
                        .refuses_for_too_long(epoch, Instant::now())
                        .is_some()
                {
                    warn_rate_limited(
                        &refusal_key(&range, self.channel.node_id, code, &message),
                        &format!(
                            "replica {} at {}: it refused {what} from this leader's \
                             log ({code:?}: {message}) for range {}/{}; this is tried again \
                             (#881)",
                            self.channel.node_id, self.config.addr, range.topic, range.range_id
                        ),
                    );
                }
                Err(if code == ErrorCode::Fenced {
                    SessionOutcome::NotNow
                } else if message.ends_with(super::BELOW_ITS_LOG) {
                    SessionOutcome::BelowItsLog
                } else {
                    SessionOutcome::Disconnected
                })
            }
            _ => Err(SessionOutcome::Disconnected),
        }
    }

    /// Write one frame, for as long as [`FlowControlConfig::silence_allowed`]:
    /// a peer that no longer reads lets the socket fill, and then the write
    /// itself never ends. The stream is unusable after an error.
    async fn send(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        frame: &WireFrame,
        unanswered: usize,
    ) -> Result<(), ProtocolError> {
        let allowed = self.flow.silence_allowed(unanswered);
        match timeout(allowed, write_frame(stream, frame, REPLICA_LIMITS)).await {
            Ok(written) => written,
            Err(_) => {
                self.say_silent(allowed);
                Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into())
            }
        }
    }

    fn say_silent(&self, waited: Duration) {
        warn_rate_limited(
            &format!("replica-driver-silent {}", self.config.node_id),
            &format!(
                "replica {} at {}: nothing came back for {waited:?}, so its stream is closed and \
                 opened again. The follower hangs (its process or its disk), or the network \
                 between the nodes drops the connection without closing it",
                self.config.node_id, self.config.addr
            ),
        );
    }

    async fn send_replicate(
        &self,
        stream: &mut MaybeTls<TcpStream>,
        state: &mut SessionSendState<'_>,
        batch: OutboundBatch,
    ) -> Result<(), SessionOutcome> {
        let OutboundBatch {
            requests,
            leader_committed_offset,
            bytes,
            response_tx,
            catch_up_charged,
        } = batch;
        let request_id = *state.next_request_id;
        *state.next_request_id = state.next_request_id.wrapping_add(1);
        let message = if requests.len() <= 1 {
            match requests.first() {
                Some(request) => Message::ReplicaAppendRequest(request.clone()),
                None => {
                    let local = self.channel.durable_offset.load(Ordering::SeqCst);
                    let _ = response_tx.send(FollowerReplicateResult::Acked {
                        local_committed_offset: local,
                    });
                    return Ok(());
                }
            }
        } else {
            Message::ReplicaAppendBatchRequest(ReplicaAppendBatchRequest {
                requests: requests.as_ref().clone(),
            })
        };
        let frame = WireFrame {
            request_id,
            stream_id: 0,
            message,
        };
        let unanswered = state.inflight_bytes.saturating_add(bytes);
        if let Err(problem) = self.send(stream, &frame, unanswered).await {
            if catch_up_charged {
                // The batch never re-entered the buffer; its transferred
                // charge dies with this session.
                self.budget.release_catch_up(bytes as u64);
            }
            drop(response_tx);
            if let ProtocolError::Limit(what) = &problem {
                // A frame the plane cannot carry is refused HERE, once (#453):
                // as a disconnect it would be requeued and retransmitted on
                // every reconnect, poisoning the session for good. The batch
                // gets no ack and the session goes on. The leader's own
                // pre-check keeps its appends under the limits, so this is a
                // frame from somewhere else.
                warn_rate_limited(
                    "replica-driver",
                    &format!(
                        "replica {}: an append the plane cannot frame was refused before it was \
                         sent ({what}); it gets no ack and is not retried (#453)",
                        self.channel.node_id
                    ),
                );
                return Ok(());
            }
            return Err(SessionOutcome::Disconnected);
        }
        push_retransmission(
            state.retransmission,
            state.retransmission_bytes,
            self.flow.max_retransmission_bytes,
            BufferedBatch {
                requests: Arc::clone(&requests),
                leader_committed_offset,
                bytes,
            },
            &self.budget,
            catch_up_charged,
        );
        *state.inflight_bytes = state.inflight_bytes.saturating_add(bytes);
        state.inflight.insert(
            request_id,
            Inflight {
                requests,
                leader_committed_offset,
                bytes,
                response_tx,
            },
        );
        Ok(())
    }
}

/// How far a session compared the follower's log with this leader's own.
#[derive(Debug, Default)]
struct Comparison {
    /// The two agree up to here.
    through: u64,
    /// Where the follower's log ends, or at most did.
    to: u64,
    /// A leader whose log ends below this has lost acknowledged records.
    acknowledged: u64,
}

impl Comparison {
    /// Whether the follower still holds records that were not compared. This
    /// leader's log ends below them, so there was nothing to compare them with.
    fn unfinished(&self) -> bool {
        self.through < self.to
    }

    /// Whether `next` has records for offsets the follower holds something
    /// else at, for all this leader knows.
    fn awaits(&self, next: Option<&FollowerCmd>) -> bool {
        self.unfinished()
            && matches!(next, Some(FollowerCmd::Replicate { leader_committed_offset, .. })
                if *leader_committed_offset > self.through)
    }
}

/// Where `appends`, read from offset `from`, end.
fn appends_end(from: u64, appends: &[ReplicaAppendRequest]) -> u64 {
    appends.last().map_or(from, |last| {
        last.expected_base_offset + last.records.len() as u64
    })
}

/// Where the records of a queued round begin.
fn round_base(cmd: &FollowerCmd) -> Option<u64> {
    match cmd {
        FollowerCmd::Replicate { requests, .. } => {
            requests.first().map(|request| request.expected_base_offset)
        }
        FollowerCmd::DropConnection => None,
    }
}

/// One batch handed to [`FollowerDriver::send_replicate`]. Grouped so the
/// send path keeps a readable signature as the batch grows fields.
struct OutboundBatch {
    requests: Arc<Vec<ReplicaAppendRequest>>,
    leader_committed_offset: u64,
    bytes: usize,
    response_tx: oneshot::Sender<FollowerReplicateResult>,
    catch_up_charged: bool,
}

struct SessionSendState<'a> {
    next_request_id: &'a mut u64,
    inflight: &'a mut HashMap<u64, Inflight>,
    inflight_bytes: &'a mut usize,
    retransmission: &'a mut VecDeque<BufferedBatch>,
    retransmission_bytes: &'a mut usize,
}

enum SessionOutcome {
    Shutdown,
    Disconnected,
    /// Records of this leader's log did not reach the follower's: it answered
    /// with `Fenced`, or they were read at an epoch this session is not fenced
    /// at. The stream is in order, so a caller that can wait may keep it.
    NotNow,
    /// The follower was asked to compare records that its retention has removed. The
    /// stream is in order.
    BelowItsLog,
}

fn can_send(
    inflight: &HashMap<u64, Inflight>,
    inflight_bytes: usize,
    flow: &FlowControlConfig,
) -> bool {
    inflight.len() < flow.max_inflight_batches && inflight_bytes < flow.max_inflight_bytes
}

fn window_allows(
    inflight_len: usize,
    inflight_bytes: usize,
    next_bytes: usize,
    flow: &FlowControlConfig,
) -> bool {
    // Always admit at least one in-flight batch so an oversized payload cannot
    // deadlock a follower channel.
    if inflight_len == 0 {
        return true;
    }
    inflight_len < flow.max_inflight_batches
        && inflight_bytes.saturating_add(next_bytes) <= flow.max_inflight_bytes
}

/// Whether this response means the session must re-synchronise.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ResponseOutcome {
    Continue,
    Resync,
}

/// The rate-limit key of a refused append, whether it came with a round or from
/// this leader's log: one per range and follower, so that a process with several
/// such ranges names each of them. The refusals that do not pass by themselves
/// have a key of their own, so that one which does cannot keep them out of the
/// log.
fn refusal_key(range: &RangeIdentity, follower: Uuid, code: ErrorCode, refusal: &str) -> String {
    let kind = if code != ErrorCode::Fenced {
        ":resync"
    } else if names_a_producer(refusal) || names_another_holder(refusal) {
        ""
    } else {
        ":view"
    };
    format!(
        "replica-refusal:{}/{}:{follower}{kind}",
        range.topic, range.range_id
    )
}

/// Whether a `Fenced` answer is about the producer of the records and not
/// about the leader's own epoch. The protocol has one code for both, so the
/// follower's text decides; a text this does not know only costs the log line.
fn names_a_producer(refusal: &str) -> bool {
    refusal.starts_with("producer ")
}

/// Whether a `Fenced` answer says that this node does not hold the range's
/// lease (R8). Metadata binds an epoch to one node, so it does not pass
/// either: the leader's certificate does not name it, or it writes without
/// the lease. As above, only the log line depends on it.
fn names_another_holder(refusal: &str) -> bool {
    refusal.contains(super::ONLY_THE_LEASE_HOLDER)
}

/// For how long a follower may refuse a leader's epoch before the leader says
/// so (#727). It reads a grant within one poll of metadata, 2 s by default, and
/// until then it refuses: that is every change of leader, and no fault.
const EPOCH_CHANGE_TAKES: Duration = Duration::from_secs(10);

/// For how long a follower has refused `epoch`, once that is longer than a
/// change of leader takes. `since` is the first refusal after an ack. A new
/// epoch counts anew: it is another change, however long ago the last one was.
fn refused_for_too_long(
    since: &mut Option<(u64, Instant)>,
    epoch: u64,
    now: Instant,
) -> Option<Duration> {
    let first = match *since {
        Some((refused, first)) if refused == epoch => first,
        _ => {
            *since = Some((epoch, now));
            now
        }
    };
    let lasted = now.saturating_duration_since(first);
    (lasted >= EPOCH_CHANGE_TAKES).then_some(lasted)
}

/// The leader's log line about an append that a follower refused, with its
/// rate-limit key ([`refusal_key`]); `None` for one that says nothing new (#727).
fn refused_append(
    requests: &[ReplicaAppendRequest],
    channel: &FollowerChannel,
    code: ErrorCode,
    refusal: &str,
    now: Instant,
) -> Option<(String, String)> {
    let first = requests.first()?;
    let key = refusal_key(&first.range, channel.node_id, code, refusal);
    let end = requests.last().map_or(first.expected_base_offset, |last| {
        last.expected_base_offset
            .saturating_add(last.records.len() as u64)
    });
    let said = format!(
        "replica {}: it refused an append of range {}/{}, so the write is not acknowledged \
         there ({refusal})",
        channel.node_id, first.range.topic, first.range.range_id
    );
    let which = format!(
        "offsets {} to {end}, fencing epoch {}",
        first.expected_base_offset, first.fencing_epoch
    );
    if code != ErrorCode::Fenced {
        return Some((
            key,
            format!(
                "{said}: {code:?}, {which}. The session is opened again, and the replica gets \
                 what it lacks from where its log ends. If this repeats, look at that replica's \
                 log and disk (#727)"
            ),
        ));
    }
    if names_a_producer(refusal) {
        return Some((key, format!("{said} (#727)")));
    }
    if names_another_holder(refusal) {
        return Some((key, format!("{said} (R8)")));
    }
    let lasting = if refusal == super::ANOTHER_EPOCH {
        let lasted = channel.refuses_for_too_long(first.fencing_epoch, now)?;
        format!(" It has refused every append at this epoch for {lasted:.0?}.")
    } else {
        String::new()
    };
    // Only the first of the two passes by itself for certain.
    let advice = if refusal == super::INACTIVE_VIEW {
        "The replica gets the records again by itself. This passes once it has read from \
         metadata that this node holds the range's lease. If it goes on, look at that replica's \
         log and its connection to the metadata nodes"
    } else {
        "Either the replica has not read the newest grant yet, or this node no longer holds the \
         range's lease, or the replica has no `lease` block. Compare the epoch here with the one \
         metadata has granted"
    };
    Some((
        key,
        format!("{said}: {which}.{lasting} The session stays open. {advice} (#727)"),
    ))
}

fn handle_response(
    frame: WireFrame,
    inflight: &mut HashMap<u64, Inflight>,
    inflight_bytes: &mut usize,
    channel: &FollowerChannel,
) -> ResponseOutcome {
    let Some(entry) = inflight.remove(&frame.request_id) else {
        return ResponseOutcome::Continue;
    };
    *inflight_bytes = inflight_bytes.saturating_sub(entry.bytes);
    match frame.message {
        Message::ReplicaAppendResponse(ReplicaAppendResponse {
            local_committed_offset,
        }) => {
            channel
                .durable_offset
                .fetch_max(local_committed_offset, Ordering::SeqCst);
            channel.took_an_append();
            // Acked as covering the round: the follower holds this leader's
            // records through the round's commit point, so its mark may
            // reach that far (#599). Here, not in the round's waiter, which
            // a quorum met elsewhere cancels and a retransmission never had.
            if local_committed_offset >= entry.leader_committed_offset {
                let epoch = entry.requests.first().map_or(0, |sent| sent.fencing_epoch);
                channel.agreed(epoch, entry.leader_committed_offset);
            }
            let _ = entry.response_tx.send(FollowerReplicateResult::Acked {
                local_committed_offset,
            });
            ResponseOutcome::Continue
        }
        // A refusal MAY be a divergence signal rather than just a missed ack —
        // but only some of them are, and treating them alike thrashes.
        //
        // This used to drop the waiter and send the next batch, which the
        // follower refused identically — forever. A follower that misses one
        // batch is off the leader's contiguous sequence, and every subsequent
        // append fails the same base-offset check, so the replica was stranded
        // permanently at whatever offset it had reached. It stayed connected,
        // so the reconnect catch-up that exists precisely to repair this never
        // ran. In the failure that exposed it, a replica sat at offset 0
        // rejecting 124 consecutive batches while reporting a healthy session.
        //
        // Re-synchronising means dropping the session, which sends the loop
        // through the status probe: the follower reports where it actually is,
        // covered buffer entries are discarded, and the rest is retransmitted
        // from its true position. `reconnect_backoff` bounds the retry, so a
        // follower that is genuinely fenced by a newer epoch retries at a
        // fixed cadence rather than spinning — and recovers on its own once it
        // adopts that epoch, instead of needing a restart.
        // `Fenced` means the follower is serving a different epoch. It will
        // stop saying so on its own — a follower-side watcher adopts the
        // granted epoch within a poll interval — and it stored nothing, so its
        // position has not moved. Resyncing here would drop and re-establish
        // the session on every batch for the whole adoption window, and with
        // every follower doing it at once the leader cannot assemble a quorum
        // at all: the producer stalls at zero acks rather than briefly lagging.
        // Treat it as a plain miss and let the next batch decide, or, if none
        // comes, what it lacks is sent again on this session (`Shortfall`).
        //
        // A follower also answers `Fenced` when it holds a newer epoch of the
        // record's producer. That does not pass, and nothing else says why
        // the write got no acknowledgement (#727). Nor does the answer to a
        // sender it does not take for the lease holder (R8). And a follower
        // that cannot read metadata answers `Fenced` at the right epoch: with a
        // second replica down, that is the write that fails, and the log named
        // only the replica that was down. So all are logged, except the one an
        // epoch change always brings, for as long as one takes.
        Message::Error(ErrorResponse {
            code: code @ ErrorCode::Fenced,
            message,
            ..
        }) => {
            let now = Instant::now();
            if let Some((key, line)) = refused_append(&entry.requests, channel, code, &message, now)
            {
                warn_rate_limited(&key, &line);
            }
            drop(entry.response_tx);
            ResponseOutcome::Continue
        }
        // Anything else is divergence: the follower is refusing on its own
        // terms, and the canonical case is a base-offset mismatch — it has
        // fallen off the leader's contiguous sequence and every subsequent
        // append fails the same check. That does not heal by waiting, which is
        // exactly how a replica ended up stranded at offset 0 for 124
        // consecutive batches while its session looked healthy.
        answer => {
            let (code, refusal) = match answer {
                Message::Error(ErrorResponse { code, message, .. }) => (code, message),
                _ => (
                    ErrorCode::InvalidRequest,
                    "it answered with a message that is no answer to an append".to_owned(),
                ),
            };
            let now = Instant::now();
            if let Some((key, line)) = refused_append(&entry.requests, channel, code, &refusal, now)
            {
                warn_rate_limited(&key, &line);
            }
            drop(entry.response_tx);
            ResponseOutcome::Resync
        }
    }
}

fn fail_inflight(inflight: &mut HashMap<u64, Inflight>) {
    for (_, entry) in inflight.drain() {
        drop(entry.response_tx);
    }
}

/// Preserve in-flight batches across reconnect so a dropped socket does not
/// permanently skip a follower. Batches still held by the retransmission
/// buffer stay there (charged exactly once) and are re-queued by the
/// reconnect catch-up drain; only batches the buffer no longer holds —
/// charge-failed or evicted — are re-queued here, so a re-send cannot
/// duplicate a buffer entry or charge the same bytes twice.
fn requeue_inflight(
    pending: &mut VecDeque<FollowerCmd>,
    inflight: &mut HashMap<u64, Inflight>,
    retransmission: &VecDeque<BufferedBatch>,
) {
    let mut batches: Vec<Inflight> = inflight.drain().map(|(_, entry)| entry).collect();
    // Preserve original send order by request_id.
    batches.sort_by_key(|entry| {
        entry
            .requests
            .first()
            .map(|request| request.expected_base_offset)
            .unwrap_or(0)
    });
    for entry in batches.into_iter().rev() {
        drop(entry.response_tx);
        if retransmission
            .iter()
            .any(|batch| Arc::ptr_eq(&batch.requests, &entry.requests))
        {
            continue;
        }
        pending.push_front(FollowerCmd::Replicate {
            requests: entry.requests,
            leader_committed_offset: entry.leader_committed_offset,
            bytes: entry.bytes,
            response_tx: oneshot::channel().0,
            // Batches still held in the retransmission buffer keep their
            // charge there (skipped above); anything reaching here was never
            // buffered, so it carries no charge.
            catch_up_charged: false,
        });
    }
}

fn push_retransmission(
    buffer: &mut VecDeque<BufferedBatch>,
    buffer_bytes: &mut usize,
    max_bytes: usize,
    batch: BufferedBatch,
    budget: &FollowerBudget,
    already_charged: bool,
) {
    // Prefer failing closed on catch-up budget before growing the buffer. A
    // batch carrying a transferred charge is already accounted for: charging
    // again would double-count it against the ceiling.
    if !already_charged && budget.try_charge_catch_up(batch.bytes as u64).is_err() {
        return;
    }
    buffer.push_back(batch);
    *buffer_bytes = buffer_bytes.saturating_add(buffer.back().map(|b| b.bytes).unwrap_or(0));
    while *buffer_bytes > max_bytes {
        if let Some(evicted) = buffer.pop_front() {
            *buffer_bytes = buffer_bytes.saturating_sub(evicted.bytes);
            budget.release_catch_up(evicted.bytes as u64);
        } else {
            break;
        }
    }
}

/// Move buffered batches back into `pending` for retransmission after a
/// reconnect, TRANSFERRING their catch-up charges with them. The bytes are
/// still owned (the same record buffers now sit in `pending`, without
/// producer-side inflight reservations), so releasing here would let a
/// stalled follower keep most of `max_retransmission_bytes` unaccounted
/// while other allocations are admitted past the process ceiling. Each
/// charge is released exactly once: when the bytes are acknowledged,
/// evicted from the buffer, or dropped with their session.
fn drain_retransmission_to_pending(
    pending: &mut VecDeque<FollowerCmd>,
    buffer: &mut VecDeque<BufferedBatch>,
    buffer_bytes: &mut usize,
) {
    while let Some(batch) = buffer.pop_back() {
        *buffer_bytes = buffer_bytes.saturating_sub(batch.bytes);
        pending.push_front(FollowerCmd::Replicate {
            requests: batch.requests,
            leader_committed_offset: batch.leader_committed_offset,
            bytes: batch.bytes,
            // Catch-up has no producer waiter; durable_offset still advances.
            response_tx: oneshot::channel().0,
            catch_up_charged: true,
        });
    }
}

/// Drop the queued batches of epochs older than `epoch`, at which the follower
/// was just fenced: it refuses them for good, however often they are sent, and
/// the batches behind them then do not begin where its log ends. This leader's
/// log has their records, and [`FollowerDriver::catch_up_from_log`] sends them
/// at the new epoch.
fn drop_superseded(pending: &mut VecDeque<FollowerCmd>, epoch: u64, budget: &FollowerBudget) {
    pending.retain(|cmd| match cmd {
        FollowerCmd::Replicate {
            requests,
            bytes,
            catch_up_charged,
            ..
        } if requests.iter().any(|request| request.fencing_epoch < epoch) => {
            if *catch_up_charged {
                budget.release_catch_up(*bytes as u64);
            }
            false
        }
        _ => true,
    });
}

/// Release any catch-up charges still carried by queued batches. Called when
/// a session ends so transferred charges never outlive the bytes.
fn release_pending_catch_up(pending: &mut VecDeque<FollowerCmd>, budget: &FollowerBudget) {
    for cmd in pending.iter_mut() {
        if let FollowerCmd::Replicate {
            bytes,
            catch_up_charged,
            ..
        } = cmd
        {
            if *catch_up_charged {
                budget.release_catch_up(*bytes as u64);
                *catch_up_charged = false;
            }
        }
    }
}

fn approx_batch_bytes(requests: &[ReplicaAppendRequest]) -> usize {
    requests
        .iter()
        .map(|request| {
            request
                .records
                .iter()
                .map(|record| record.key.len() + record.value.len() + 64)
                .sum::<usize>()
                .max(64)
        })
        .sum::<usize>()
        .max(64)
}

/// One-shot client for the replica-status RPC (#224).
///
/// The leader keeps a long-lived session per follower and reads status as part
/// of its catch-up handshake. This is the operator's path instead: connect, ask
/// one replica where its disk actually is, disconnect. Reusing the leader's
/// dialer for that would mean starting a replication session as a side effect
/// of running a status command.
///
/// The replica's certificate CN is checked against the node UUID the caller
/// expected, so `vtopctl node status` cannot silently report a different
/// replica's offsets after an address is reused or a config drifts.
pub struct ReplicaStatusClient {
    /// `None` is a plaintext plane, chosen deliberately.
    connector: Option<TlsConnector>,
    timeout: Duration,
    /// How each one-shot session opens (#634).
    version: super::version::ReplicaVersionPolicy,
}

impl ReplicaStatusClient {
    pub fn new(material: ReplicaTlsMaterial) -> BrokerResult<Self> {
        Ok(Self {
            connector: Some(build_client_connector(material)?),
            timeout: Duration::from_secs(5),
            version: super::version::ReplicaVersionPolicy::default(),
        })
    }

    /// A status client for a PLAINTEXT replica plane (#294 slice 3).
    ///
    /// Without this, `vtopctl node status` cannot reach a plaintext range at
    /// all — the mode would replicate but be unobservable, which is the
    /// "looks configurable, isn't" failure one level down (review).
    ///
    /// It carries the same loss the dialer does and it is worth naming: the
    /// expected node UUID cannot be checked against a certificate, so this
    /// reports the offsets of whatever replica answers the address. On a
    /// plaintext plane that is the most any client can know.
    pub fn plaintext() -> Self {
        Self {
            connector: None,
            timeout: Duration::from_secs(5),
            version: super::version::ReplicaVersionPolicy::default(),
        }
    }

    /// Deadline covering connect, handshake, and the round trip.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Open each session with this node's identity, holding the replica to
    /// the finalized level it reads (#634). Without it, the hello names no
    /// node and no replica is refused - what an operator's one-shot tool
    /// wants, since the replica judges the tool anyway.
    pub fn with_version_policy(mut self, version: super::version::ReplicaVersionPolicy) -> Self {
        self.version = version;
        self
    }

    /// The TLS name for a dial, parsed only when a connector exists — a
    /// plaintext client has no TLS name to validate — and BEFORE dialing
    /// (review): an invalid name is a deterministic configuration error,
    /// and discovering it only after a connect can cost the full timeout
    /// against a silently dropping endpoint and read as a network fault.
    /// One helper, because the parse/expect invariant tripled across the
    /// status-plane methods and a triplet drifts (review).
    fn tls_name(
        &self,
        server_name: &str,
    ) -> BrokerResult<Option<rustls::pki_types::ServerName<'static>>> {
        match self.connector.as_ref() {
            Some(_) => rustls::pki_types::ServerName::try_from(server_name.to_owned())
                .map(Some)
                .map_err(|error| {
                    crate::BrokerError::InvalidConfig(format!(
                        "server name {server_name:?}: {error}"
                    ))
                }),
            None => Ok(None),
        }
    }

    pub async fn status(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
    ) -> BrokerResult<ReplicaStatusResponse> {
        // One deadline for the whole exchange: a replica whose disk has stopped
        // answering will also stop answering here, and an operator running a
        // status command during an incident needs it to return.
        let tls_name = self.tls_name(server_name)?;
        timeout(self.timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("replica-status"),
                    source,
                })?;
            vtop_meta::transport::no_delay("replica client", tcp.set_nodelay(true));
            // Skipped EXPLICITLY on a plaintext plane: there is no
            // certificate, so the expected node UUID cannot be confirmed and
            // this reports whatever replica answered the address.
            let mut stream = match self.connector.as_ref() {
                Some(connector) => {
                    let name = tls_name.expect("a connector implies a parsed TLS name");
                    let tls = connector.connect(name, tcp).await.map_err(|source| {
                        crate::BrokerError::Io {
                            path: PathBuf::from("replica-status-tls"),
                            source: with_tls_handshake_hint(source),
                        }
                    })?;
                    assert_peer_uuid(peer_certs_client(&tls), expected_node)?;
                    MaybeTls::Tls(Box::new(tls.into()))
                }
                None => MaybeTls::Plain(tcp),
            };
            super::version::open_session(&mut stream, &self.version).await?;
            let frame = WireFrame {
                request_id: 1,
                stream_id: 0,
                message: Message::ReplicaStatusRequest(ReplicaStatusRequest {
                    range: range.clone(),
                }),
            };
            write_frame(&mut stream, &frame, REPLICA_LIMITS).await?;
            let reply = read_frame(&mut stream, REPLICA_LIMITS)
                .await?
                .ok_or_else(|| {
                    crate::BrokerError::InvalidConfig(
                        "replica closed the session without answering".to_owned(),
                    )
                })?;
            match reply.message {
                Message::ReplicaStatusResponse(status) => Ok(status),
                Message::Error(error) => Err(crate::BrokerError::InvalidConfig(format!(
                    "replica refused the status request: {:?} {}",
                    error.code, error.message
                ))),
                other => Err(crate::BrokerError::InvalidConfig(format!(
                    "unexpected reply to a status request: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("replica status"))?
    }

    /// Fence a replica and read it in the same round trip (#240).
    ///
    /// Every failure is an ERROR here, with no degraded path — the opposite of
    /// [`Self::epoch_history`], and deliberately so. "Unknown history" is a
    /// usable answer: it tells the caller not to reconcile by epoch. "Unknown
    /// whether it is fenced" is not, because the only thing a caller does with
    /// this reply is count the replica toward a promotion boundary, and a
    /// replica that was never fenced may still be taking a deposed leader's
    /// writes. Turning that into an empty or default value would put the moving
    /// target back into the quorum by another route.
    ///
    /// So an older peer that does not know the message, one whose metadata view
    /// has not yet caught up to the grant, and one that is simply unreachable
    /// all fail alike. The caller retries, or promotes on a quorum of the
    /// replicas it did manage to fence.
    pub async fn fence(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
        leader_epoch_starts: &[vtop_protocol::ReplicaEpochStart],
    ) -> BrokerResult<vtop_protocol::ReplicaFenceResponse> {
        let tls_name = self.tls_name(server_name)?;
        timeout(self.timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("replica-fence"),
                    source,
                })?;
            vtop_meta::transport::no_delay("replica client", tcp.set_nodelay(true));
            // Same explicit skip as `status`: no certificate on a plaintext
            // plane means the expected node UUID cannot be confirmed.
            let mut stream = match self.connector.as_ref() {
                Some(connector) => {
                    let name = tls_name.expect("a connector implies a parsed TLS name");
                    let tls = connector.connect(name, tcp).await.map_err(|source| {
                        crate::BrokerError::Io {
                            path: PathBuf::from("replica-fence-tls"),
                            source: with_tls_handshake_hint(source),
                        }
                    })?;
                    assert_peer_uuid(peer_certs_client(&tls), expected_node)?;
                    MaybeTls::Tls(Box::new(tls.into()))
                }
                None => MaybeTls::Plain(tcp),
            };
            super::version::open_session(&mut stream, &self.version).await?;
            let frame = WireFrame {
                request_id: 1,
                stream_id: 0,
                message: Message::ReplicaFenceRequest(vtop_protocol::ReplicaFenceRequest {
                    range: range.clone(),
                    fencing_epoch,
                    leader_epoch_starts: leader_epoch_starts.to_vec(),
                }),
            };
            write_frame(&mut stream, &frame, REPLICA_LIMITS).await?;
            let reply = read_frame(&mut stream, REPLICA_LIMITS)
                .await?
                .ok_or_else(|| {
                    crate::BrokerError::InvalidConfig(
                        "replica closed the session without answering the fence".to_owned(),
                    )
                })?;
            match reply.message {
                Message::ReplicaFenceResponse(response) => {
                    // EXACTLY the requested epoch, not merely at least it.
                    //
                    // Lower is obvious: the replica is not fenced to the epoch
                    // being promoted at. Higher is the subtle one and is just
                    // as disqualifying — it means something granted a NEWER
                    // epoch between this replica adopting and answering, so
                    // this candidate has already been superseded and the
                    // snapshot describes a log fenced under someone else's
                    // grant. Counting it would establish a boundary from a
                    // measurement taken for a different leader.
                    if response.fencing_epoch != fencing_epoch {
                        return Err(crate::BrokerError::InvalidConfig(format!(
                            "replica reported epoch {} after being asked to fence at \
                             {fencing_epoch}; only an exact match is a fence at this epoch",
                            response.fencing_epoch
                        )));
                    }
                    Ok(response)
                }
                Message::Error(error) => Err(crate::BrokerError::InvalidConfig(format!(
                    "replica refused the fence: {:?} {}",
                    error.code, error.message
                ))),
                other => Err(crate::BrokerError::InvalidConfig(format!(
                    "unexpected reply to a fence request: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("replica fence"))?
    }

    /// Ask a replica which fencing epoch wrote each stretch of its log (#240).
    ///
    /// A replica that cannot answer — one whose vector is absent or broken and
    /// refuses, or an older peer that does not know the message kind and simply
    /// drops the connection — yields an EMPTY history rather than an error.
    /// That is deliberate: "unknown" is a state promotion must handle anyway,
    /// and turning a peer's ignorance into a failed probe would make a
    /// mixed-version cluster unable to elect at all. The caller must never read
    /// empty as "this replica had no leadership changes".
    ///
    /// A malformed reply, a TLS failure, or a wrong peer identity is still an
    /// error: those are faults, not answers.
    pub async fn epoch_history(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
    ) -> BrokerResult<Vec<vtop_protocol::ReplicaEpochStart>> {
        self.known_epochs(addr, server_name, expected_node, range)
            .await
            .map(|known| known.epoch_starts)
    }

    /// [`Self::epoch_history`], with the highest epoch the replica knows. A
    /// replica that does not know the message, or refuses it, did not tell.
    pub async fn known_epochs(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
    ) -> BrokerResult<ReplicaEpochs> {
        let tls_name = self.tls_name(server_name)?;
        timeout(self.timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("replica-epoch-history"),
                    source,
                })?;
            vtop_meta::transport::no_delay("replica client", tcp.set_nodelay(true));
            // Same explicit skip as `status`: no certificate on a plaintext
            // plane means the expected node UUID cannot be confirmed.
            let mut stream = match self.connector.as_ref() {
                Some(connector) => {
                    let name = tls_name.expect("a connector implies a parsed TLS name");
                    let tls = connector.connect(name, tcp).await.map_err(|source| {
                        crate::BrokerError::Io {
                            path: PathBuf::from("replica-epoch-history-tls"),
                            source: with_tls_handshake_hint(source),
                        }
                    })?;
                    assert_peer_uuid(peer_certs_client(&tls), expected_node)?;
                    MaybeTls::Tls(Box::new(tls.into()))
                }
                None => MaybeTls::Plain(tcp),
            };
            super::version::open_session(&mut stream, &self.version).await?;
            let frame = WireFrame {
                request_id: 1,
                stream_id: vtop_protocol::REPLICA_HIGHEST_EPOCH_STREAM,
                message: Message::ReplicaEpochHistoryRequest(
                    vtop_protocol::ReplicaEpochHistoryRequest {
                        range: range.clone(),
                    },
                ),
            };
            write_frame(&mut stream, &frame, REPLICA_LIMITS).await?;
            let Some(reply) = read_frame(&mut stream, REPLICA_LIMITS).await? else {
                // A peer that does not know kind 67 fails in ITS read_frame,
                // before any handler runs, and drops the connection without
                // writing a reply. So the mixed-version case arrives here as a
                // clean EOF, not as an Error frame — handling only the latter
                // would promise a degraded path and not deliver one.
                //
                // This conflates "too old to answer" with "died mid-request",
                // which is safe because it is not this call's job to tell them
                // apart: liveness is established by the status probe, which
                // still fails loudly. Both mean the same thing for the value
                // being returned — we do not know this replica's history — and
                // unknown only ever disables epoch reconciliation, never
                // authorises a truncation.
                return Ok(ReplicaEpochs::default());
            };
            match reply.message {
                Message::ReplicaEpochHistoryResponse(response) => Ok(ReplicaEpochs {
                    epoch_starts: response.epoch_starts,
                    highest_epoch: HighestEpoch::from_stream(reply.stream_id),
                }),
                // Refusal is "unknown", not a probe failure — see above.
                Message::Error(_) => Ok(ReplicaEpochs::default()),
                other => Err(crate::BrokerError::InvalidConfig(format!(
                    "unexpected reply to an epoch-history request: {other:?}"
                ))),
            }
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("replica epoch history"))?
    }
}

fn build_server_acceptor(material: ReplicaTlsMaterial) -> BrokerResult<TlsAcceptor> {
    let provider = vtop_meta::transport::tls::crypto_provider();
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(material.trust_roots),
        Arc::clone(&provider),
    )
    .build()
    .map_err(|error| {
        crate::BrokerError::InvalidConfig(format!("replica client verifier: {error}"))
    })?;
    let certificate = shown(material.certificate_chain, material.private_key, &provider)?;
    let config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(certificate);
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub(crate) fn build_client_connector(material: ReplicaTlsMaterial) -> BrokerResult<TlsConnector> {
    let provider = vtop_meta::transport::tls::crypto_provider();
    let certificate = shown(material.certificate_chain, material.private_key, &provider)?;
    let config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(material.trust_roots)
        .with_client_cert_resolver(certificate);
    Ok(TlsConnector::from(Arc::new(config)))
}

pub(crate) fn peer_certs_client(
    stream: &ClientTlsStream<TcpStream>,
) -> Option<Vec<CertificateDer<'static>>> {
    let (_, conn) = stream.get_ref();
    conn.peer_certificates().map(|certs| certs.to_vec())
}

/// The authenticated peer UUID, or `None` when the plane carries no TLS.
///
/// `None` is not "the certificate was unreadable" — that stays an error below.
/// It is "this plane is plaintext, so no identity exists", which callers must
/// treat as an unauthorizable peer rather than as an authorized one whose name
/// they failed to read.
fn peer_uuid_from_server_stream(stream: &MaybeTls<TcpStream>) -> BrokerResult<Option<Uuid>> {
    match stream {
        MaybeTls::Plain(_) => Ok(None),
        MaybeTls::Tls(_) => {
            let leaf = stream
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| {
                    crate::BrokerError::InvalidConfig(
                        "replica peer presented no certificate".to_owned(),
                    )
                })?;
            uuid_from_cert(leaf).map(Some)
        }
    }
}

pub(crate) fn assert_peer_uuid(
    certs: Option<Vec<CertificateDer<'static>>>,
    expected: Uuid,
) -> BrokerResult<()> {
    let leaf = certs.as_ref().and_then(|c| c.first()).ok_or_else(|| {
        crate::BrokerError::InvalidConfig("replica peer presented no certificate".to_owned())
    })?;
    let actual = uuid_from_cert(leaf)?;
    if actual != expected {
        return Err(crate::BrokerError::InvalidConfig(format!(
            "replica peer certificate CN maps to {actual}, expected {expected}"
        )));
    }
    Ok(())
}

/// Whether `certificate`'s CN is `node`'s UUID, the name it has on the replica
/// plane; the error says what it is instead.
pub fn certificate_names_node(certificate: &CertificateDer<'_>, node: Uuid) -> BrokerResult<()> {
    let named = uuid_from_cert(certificate)?;
    if named != node {
        return Err(crate::BrokerError::InvalidConfig(format!(
            "its CN is {named}, not {node}"
        )));
    }
    Ok(())
}

fn uuid_from_cert(der: &CertificateDer<'_>) -> BrokerResult<Uuid> {
    use x509_parser::prelude::*;
    let (_, cert) = X509Certificate::from_der(der.as_ref()).map_err(|error| {
        crate::BrokerError::InvalidConfig(format!("parse replica leaf cert: {error}"))
    })?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|attr| attr.as_str().ok())
        .ok_or_else(|| {
            crate::BrokerError::InvalidConfig("replica leaf cert missing CN".to_owned())
        })?;
    Uuid::parse_str(cn).map_err(|_| {
        crate::BrokerError::InvalidConfig(format!("replica leaf cert CN {cn:?} is not a UUID"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory_budget::MemoryBudgetConfig;
    use vtop_protocol::{ProduceRecord, RangeIdentity};

    /// #732 (R7): the replica plane serves at most `max_replica_connections`,
    /// as the native plane caps its sessions. The connection over the cap is
    /// closed at accept and counted, the open one is untouched, and a freed
    /// slot is served again.
    #[tokio::test]
    async fn a_replica_connection_over_the_cap_is_closed_and_counted() {
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        struct Silent;
        impl ReplicaPeerHandler for Silent {
            fn node_id(&self) -> Uuid {
                Uuid::from_u128(1)
            }
            fn apply_append(
                &self,
                _peer: Option<Uuid>,
                _: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("no frame is sent")
            }
            fn apply_append_batch(
                &self,
                _peer: Option<Uuid>,
                _: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("no frame is sent")
            }
            fn observe_hwm(
                &self,
                _peer: Option<Uuid>,
                _: &CommittedHwmUpdate,
            ) -> Result<(), (ErrorCode, String)> {
                unreachable!("no frame is sent")
            }
            fn status(
                &self,
                _: &RangeIdentity,
            ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
                unreachable!("no frame is sent")
            }
        }
        async fn eventually(what: &str, done: impl Fn() -> bool) {
            for _ in 0..500 {
                if done() {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
            panic!("timed out waiting until {what}");
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ReplicaPeerServer::plaintext(Uuid::from_u128(1), Arc::new(Silent))
            .with_max_connections(1);
        let limit = server.connection_limit();
        assert_eq!(limit.label(), "replica");
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.serve(listener, stopped));

        let held = TcpStream::connect(addr).await.unwrap();
        eventually("the first connection holds the slot", || limit.open() == 1).await;
        let mut over = TcpStream::connect(addr).await.unwrap();
        let mut byte = [0_u8; 1];
        assert!(
            matches!(
                timeout(Duration::from_secs(5), over.read(&mut byte)).await,
                Ok(Ok(0)) | Ok(Err(_))
            ),
            "the connection over the cap was not closed"
        );
        assert_eq!(limit.refused_total(), 1);
        assert_eq!(limit.open(), 1, "the held connection is untouched");
        drop(held);
        eventually("the first connection's slot is freed", || limit.open() == 0).await;
        let _next = TcpStream::connect(addr).await.unwrap();
        eventually("a new connection takes the freed slot", || {
            limit.open() == 1
        })
        .await;
        assert_eq!(limit.refused_total(), 1, "the freed slot was served");

        stop.send(()).unwrap();
        task.await.unwrap().unwrap();

        // Review of #732: a connection that sends nothing loses its slot at
        // the handshake deadline, so silent sockets cannot lock the plane out.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = ReplicaPeerServer::plaintext(Uuid::from_u128(1), Arc::new(Silent))
            .with_max_connections(1)
            .with_handshake_deadline(Duration::from_millis(200));
        let limit = server.connection_limit();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(server.serve(listener, stopped));
        let mut silent = TcpStream::connect(addr).await.unwrap();
        eventually("the silent connection holds the slot", || limit.open() == 1).await;
        assert!(
            matches!(
                timeout(Duration::from_secs(5), silent.read(&mut byte)).await,
                Ok(Ok(0)) | Ok(Err(_))
            ),
            "the silent connection was not closed at its deadline"
        );
        assert_eq!(limit.handshake_timeouts_total(), 1);
        eventually("the slot is freed", || limit.open() == 0).await;
        let _next = TcpStream::connect(addr).await.unwrap();
        eventually("a new connection takes the freed slot", || {
            limit.open() == 1
        })
        .await;
        assert_eq!(limit.refused_total(), 0);
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
    }

    /// Audit C3, review: a leader closes a session its follower leaves
    /// without an answer and opens the next. While the follower's disk hangs
    /// each of them sends a request that needs the log, and each held one of
    /// the runtime's threads until none was left for anything else. The first
    /// alone is enough on a node with one CPU.
    #[test]
    fn requests_behind_a_hanging_disk_leave_the_threads_to_other_work() {
        struct Hanging {
            log: Arc<Mutex<()>>,
            entered: Arc<AtomicU16>,
        }
        impl ReplicaPeerHandler for Hanging {
            fn node_id(&self) -> Uuid {
                Uuid::from_u128(1)
            }
            fn apply_append(
                &self,
                _peer: Option<Uuid>,
                _: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("no append is sent")
            }
            fn apply_append_batch(
                &self,
                _peer: Option<Uuid>,
                _: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("no append is sent")
            }
            fn observe_hwm(
                &self,
                _peer: Option<Uuid>,
                _: &CommittedHwmUpdate,
            ) -> Result<(), (ErrorCode, String)> {
                unreachable!("no mark is sent")
            }
            fn status(
                &self,
                _: &RangeIdentity,
            ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
                self.entered.fetch_add(1, Ordering::SeqCst);
                let _log = self.log.lock();
                Err((ErrorCode::Storage, "the disk is back".to_owned()))
            }
        }
        let log = Arc::new(Mutex::new(()));
        let entered = Arc::new(AtomicU16::new(0));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        // Declared after the runtime, so a failing assertion lets its threads
        // go before it waits for them.
        let hangs = log.lock().unwrap();
        let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Hanging {
            log: Arc::clone(&log),
            entered: Arc::clone(&entered),
        };
        let server = ReplicaPeerServer::plaintext(Uuid::from_u128(1), Arc::new(handler));
        let (_stop, stopped) = oneshot::channel();
        runtime.spawn(server.serve(listener, stopped));

        // Sent from outside the runtime, whose threads may all be taken.
        let client = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut sessions: Vec<TcpStream> = client.block_on(async {
            let mut sessions = Vec::new();
            for request_id in 1..=6 {
                let mut session = TcpStream::connect(addr).await.unwrap();
                let status = WireFrame {
                    request_id,
                    stream_id: 1,
                    message: Message::ReplicaStatusRequest(vtop_protocol::ReplicaStatusRequest {
                        range: catch_up_range(),
                    }),
                };
                write_frame(&mut session, &status, REPLICA_LIMITS)
                    .await
                    .unwrap();
                sessions.push(session);
            }
            sleep(Duration::from_millis(500)).await;
            sessions
        });
        assert_eq!(entered.load(Ordering::SeqCst), 1, "one at a time");
        let (done, other_work) = std::sync::mpsc::channel();
        runtime.spawn(async move { done.send(()) });
        other_work
            .recv_timeout(Duration::from_secs(5))
            .expect("no thread is left for other work");

        // The disk comes back: every one of them is answered.
        drop(hangs);
        client.block_on(async {
            for session in &mut sessions {
                let answer =
                    timeout(Duration::from_secs(10), read_frame(session, REPLICA_LIMITS)).await;
                assert!(matches!(answer, Ok(Ok(Some(_)))), "{answer:?}");
            }
        });
        assert_eq!(entered.load(Ordering::SeqCst), 6);
    }

    /// A leader that gives its range up ends its streams, also one that waits
    /// to dial a follower again. That used to be read only in an open session,
    /// so a stream whose follower was away went on dialing.
    #[test]
    fn a_stream_that_waits_to_reconnect_ends_with_its_leader() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        // Nothing listens on port 1, and the system never gives it out.
        let follower = NetworkFollowerConfig {
            node_id: Uuid::from_u128(2),
            addr: "127.0.0.1:1".parse().unwrap(),
            host: None,
            server_name: "localhost".to_owned(),
        };
        let flow = FlowControlConfig {
            reconnect_backoff: Duration::from_secs(600),
            ..FlowControlConfig::default()
        };
        let set = NetworkedReplicaSet::start_plaintext_on_handle(
            runtime.handle().clone(),
            vec![follower],
            flow,
            None,
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(500));
        let alive = || runtime.metrics().num_alive_tasks();
        assert!(alive() > 0, "the stream waits");
        drop(set);
        for _ in 0..500 {
            if alive() == 0 {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the stream outlives its leader by more than 5 s");
    }

    /// #294 slice 6: a TLS hello on a plaintext replica plane is refused by
    /// name before the handler is asked anything.
    #[tokio::test]
    async fn a_tls_hello_on_a_plaintext_replica_plane_is_refused_naming_both_sides() {
        use tokio::io::AsyncWriteExt;
        struct Unreached;
        impl ReplicaPeerHandler for Unreached {
            fn node_id(&self) -> Uuid {
                Uuid::from_u128(1)
            }
            fn apply_append(
                &self,
                _peer: Option<Uuid>,
                _: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("refused before any frame")
            }
            fn apply_append_batch(
                &self,
                _peer: Option<Uuid>,
                _: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("refused before any frame")
            }
            fn observe_hwm(
                &self,
                _peer: Option<Uuid>,
                _: &CommittedHwmUpdate,
            ) -> Result<(), (ErrorCode, String)> {
                unreachable!("refused before any frame")
            }
            fn status(
                &self,
                _: &RangeIdentity,
            ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
                unreachable!("refused before any frame")
            }
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (tcp, _) = listener.accept().await.unwrap();
        client
            .write_all(&[0x16, 0x03, 0x01, 0x00, 0x40])
            .await
            .unwrap();
        let refused = serve_follower_connection(
            None,
            tcp,
            Arc::new(Unreached),
            super::super::version::ReplicaVersionPolicy::default(),
            &ConnectionLimit::replica(1),
            &tokio::sync::Mutex::new(()),
            client.local_addr().unwrap(),
        )
        .await
        .unwrap_err();
        let crate::BrokerError::CrossMode(message) = refused else {
            panic!("expected a cross-mode refusal, got {refused}")
        };
        assert!(
            message.contains("opened a TLS handshake")
                && message.contains("`replica_transport: plaintext`")
                && message.contains("`transport: plaintext`"),
            "{message}"
        );
        drop(client);
    }

    /// A peer the handler does not authorize as a writer cannot append, send
    /// a high-water mark or fence: the handler's write methods are not called.
    #[test]
    fn a_peer_that_is_not_authorized_to_write_reaches_no_write_method() {
        struct Gated;
        impl ReplicaPeerHandler for Gated {
            fn node_id(&self) -> Uuid {
                Uuid::from_u128(1)
            }
            fn apply_append(
                &self,
                _peer: Option<Uuid>,
                _: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                panic!("an unauthorized peer reached apply_append")
            }
            fn apply_append_batch(
                &self,
                _peer: Option<Uuid>,
                _: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                panic!("an unauthorized peer reached apply_append_batch")
            }
            fn observe_hwm(
                &self,
                _peer: Option<Uuid>,
                _: &CommittedHwmUpdate,
            ) -> Result<(), (ErrorCode, String)> {
                panic!("an unauthorized peer reached observe_hwm")
            }
            fn status(
                &self,
                _: &RangeIdentity,
            ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
                panic!("status is not under test")
            }
            fn fence(
                &self,
                _peer: Option<Uuid>,
                _: &RangeIdentity,
                _: u64,
                _: &[crate::fencing_epochs::EpochStart],
            ) -> Result<vtop_protocol::ReplicaFenceResponse, (ErrorCode, String)> {
                panic!("an unauthorized peer reached fence")
            }
            fn authorize_writer(&self, peer: Option<Uuid>) -> Result<(), (ErrorCode, String)> {
                Err((
                    ErrorCode::InvalidRequest,
                    format!("{peer:?} is not in the replica set"),
                ))
            }
        }
        let range = RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        };
        let frame = |message| WireFrame {
            request_id: 1,
            stream_id: 1,
            message,
        };
        let peer = Some(Uuid::from_u128(0xBAD));
        let append = Message::ReplicaAppendRequest(ReplicaAppendRequest {
            range: range.clone(),
            fencing_epoch: 1,
            leader_node_id: Uuid::from_u128(0xBAD),
            expected_base_offset: 0,
            producer_id: Uuid::from_u128(0xBAD),
            producer_epoch: 1,
            first_sequence: 0,
            records: Vec::new(),
        });
        let reply = dispatch_replica_frame(&Gated, peer, frame(append)).expect("answered");
        assert!(matches!(reply.message, Message::Error(_)), "{reply:?}");
        let fence = Message::ReplicaFenceRequest(vtop_protocol::ReplicaFenceRequest {
            range: range.clone(),
            fencing_epoch: 1,
            leader_epoch_starts: Vec::new(),
        });
        let reply = dispatch_replica_frame(&Gated, peer, frame(fence)).expect("answered");
        assert!(matches!(reply.message, Message::Error(_)), "{reply:?}");
        let hwm = Message::CommittedHwmUpdate(CommittedHwmUpdate {
            range,
            fencing_epoch: 1,
            committed_high_watermark: 5,
        });
        assert!(dispatch_replica_frame(&Gated, peer, frame(hwm)).is_none());
    }

    /// R8 at the server's dispatch: a member of the replica set that does not
    /// hold the range's lease is refused an append, a high-water mark and a
    /// fence, judged by the peer identity the TLS layer verified rather than
    /// by the `leader_node_id` its frame declares; the holder is served.
    #[test]
    fn a_replica_set_member_without_the_lease_is_refused_by_its_verified_identity() {
        use vtop_log::{ActiveSegment, KeyRange, RangeLineage, SegmentConfig, SegmentDescriptor};
        const HOLDER: Uuid = Uuid::from_u128(0xA1);
        const MEMBER: Uuid = Uuid::from_u128(0xA3);
        const EPOCH: u64 = 7;
        let dir = tempfile::tempdir().unwrap();
        let range = RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        };
        let segment = ActiveSegment::create(
            dir.path().join("range.active"),
            SegmentDescriptor {
                segment_id: Uuid::from_u128(0xE1),
                topic: range.topic.clone(),
                topic_epoch: 1,
                lineage: RangeLineage {
                    range_id: range.range_id,
                    generation: 0,
                    key_range: KeyRange::full(),
                    parents: Vec::new(),
                },
                base_offset: 0,
            },
            SegmentConfig::default(),
        )
        .unwrap();
        let meta = crate::MetaFencingEpoch::new(EPOCH);
        let follower = InProcessFollower::new(
            Uuid::from_u128(0xA2),
            segment,
            crate::ProducerEpochJournal::open(dir.path().join("epochs")).unwrap(),
            range.clone(),
            EPOCH,
            meta.clone(),
            crate::replication::ClusterCommittedOffset::new(0),
        )
        .unwrap();
        follower.set_fencing_epoch_journal(
            crate::fencing_epochs::FencingEpochJournal::open(dir.path().join("fencing-epochs"))
                .unwrap(),
        );
        meta.observe_holder(EPOCH, HOLDER);

        let frame = |message| WireFrame {
            request_id: 1,
            stream_id: 1,
            message,
        };
        let append = Message::ReplicaAppendRequest(ReplicaAppendRequest {
            range: range.clone(),
            fencing_epoch: EPOCH,
            // The member names the holder; its certificate names the member.
            leader_node_id: HOLDER,
            expected_base_offset: 0,
            producer_id: Uuid::from_u128(0xB1),
            producer_epoch: 1,
            first_sequence: 0,
            records: vec![ProduceRecord {
                timestamp_millis: 1_000,
                key: b"k".to_vec(),
                value: b"v".to_vec(),
            }],
        });
        let reply = dispatch_replica_frame(&follower, Some(MEMBER), frame(append.clone()))
            .expect("an append is answered");
        match &reply.message {
            Message::Error(error) => {
                assert_eq!(error.code, ErrorCode::Fenced, "{error:?}");
                assert!(error.message.contains(&HOLDER.to_string()), "{error:?}");
                // What the leader's log line depends on.
                assert!(names_another_holder(&error.message), "{error:?}");
                assert!(!names_a_producer(&error.message), "{error:?}");
            }
            other => panic!("a member without the lease must be refused: {other:?}"),
        }
        let fence = Message::ReplicaFenceRequest(vtop_protocol::ReplicaFenceRequest {
            range: range.clone(),
            fencing_epoch: EPOCH,
            leader_epoch_starts: Vec::new(),
        });
        let reply = dispatch_replica_frame(&follower, Some(MEMBER), frame(fence.clone()))
            .expect("a fence is answered");
        assert!(
            matches!(&reply.message, Message::Error(error) if error.code == ErrorCode::Fenced),
            "{reply:?}"
        );
        let hwm = Message::CommittedHwmUpdate(CommittedHwmUpdate {
            range: range.clone(),
            fencing_epoch: EPOCH,
            committed_high_watermark: 1,
        });
        assert!(dispatch_replica_frame(&follower, Some(MEMBER), frame(hwm)).is_none());
        assert_eq!(meta.writes_refused_not_holder(), 3);
        assert_eq!(follower.next_offset(), 0, "nothing reached the log");

        let reply = dispatch_replica_frame(&follower, Some(HOLDER), frame(append))
            .expect("an append is answered");
        assert!(
            matches!(reply.message, Message::ReplicaAppendResponse(_)),
            "the lease holder is served: {reply:?}"
        );
        let reply = dispatch_replica_frame(&follower, Some(HOLDER), frame(fence))
            .expect("a fence is answered");
        assert!(
            matches!(reply.message, Message::ReplicaFenceResponse(_)),
            "the lease holder fences: {reply:?}"
        );
        assert_eq!(follower.next_offset(), 1);
        assert_eq!(meta.writes_refused_not_holder(), 3);
    }

    /// The plaintext status plane never evaluates TLS naming (#410): an
    /// empty `server_name` used to fail with `InvalidConfig` BEFORE
    /// dialing, which read as a configuration bug on a plane that has no
    /// TLS name to configure. The name is parsed only inside the TLS arm
    /// now, so the plaintext failure here must be the dial itself.
    #[test]
    fn a_plaintext_status_client_never_parses_the_tls_name() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let refused = runtime
            .block_on(ReplicaStatusClient::plaintext().status(
                "127.0.0.1:1".parse().unwrap(),
                "",
                Uuid::from_u128(0xA1),
                &RangeIdentity {
                    topic: "events.v1".to_owned(),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(0xC1),
                    range_generation: 0,
                },
            ))
            .expect_err("nothing listens at port 1");
        assert!(
            !refused.to_string().contains("server name"),
            "the failure must be the dial, never TLS naming on a plaintext plane: {refused}"
        );
    }

    /// A transfer RPC is REFUSED on a plaintext replica plane, and says why
    /// (#294 slice 3).
    ///
    /// The alternative designs were both worse: refusing the whole mode makes
    /// plaintext useless for the replication it can do safely, and permitting
    /// the transfer hands a whole range's bytes to anything that connects.
    /// Refusing exactly the operations whose allowlist has nothing to match is
    /// the narrow answer, and it follows slice 1's rule that a policy which
    /// cannot be enforced must not be silently dropped.
    #[test]
    fn a_plaintext_peer_is_refused_a_sealed_segment_transfer() {
        let message = transfer_needs_identity("listing sealed segments");
        let Message::Error(error) = message else {
            panic!("a refusal must be an error message");
        };
        assert_eq!(error.code, vtop_protocol::ErrorCode::InvalidRequest);
        assert!(
            error.message.contains("PLAINTEXT"),
            "the refusal must name the mode that caused it, or an operator sees \
             an authorization failure and goes looking for a missing UUID: {}",
            error.message
        );
        assert!(
            error.message.contains("transfer_peers"),
            "and it must name the allowlist that could not be matched: {}",
            error.message
        );
        assert!(
            error.message.contains("Enable TLS"),
            "and the way out, since the operation is not broken — it is \
             unauthorizable on this plane: {}",
            error.message
        );
    }

    /// A self-signed certificate with Common Name `cn`, and its key.
    fn self_signed(cn: &str) -> (CertificateDer<'static>, Vec<u8>) {
        self_signed_by(cn, rcgen::KeyPair::generate().unwrap())
    }

    fn self_signed_by(cn: &str, key: rcgen::KeyPair) -> (CertificateDer<'static>, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = rcgen::DistinguishedName::new();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        let cert = params.self_signed(&key).unwrap();
        (cert.der().clone(), key.serialize_der())
    }

    fn pkcs8(key: &[u8]) -> PrivateKeyDer<'static> {
        rustls::pki_types::PrivatePkcs8KeyDer::from(key.to_vec()).into()
    }

    /// One handshake over loopback: the SERVER's verdict, with its error.
    /// Under TLS 1.3 a client finishes its side before the server has
    /// judged its certificate, so the client's result is not the verdict;
    /// its stream is held until the server is done.
    async fn server_verdict(acceptor: TlsAcceptor, connector: TlsConnector) -> Result<(), String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acceptor
                .accept(tcp)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        let client = async move {
            let tcp = TcpStream::connect(addr).await.unwrap();
            connector
                .connect(ServerName::try_from("localhost").unwrap(), tcp)
                .await
        };
        let (verdict, _client) = timeout(Duration::from_secs(10), async {
            tokio::join!(server, client)
        })
        .await
        .expect("the handshake did not finish within 10 s");
        verdict
    }

    /// A renewed certificate (#727) is shown by both sides of the replica
    /// plane and by the native plane from the next handshake on. A connection
    /// that is open goes on.
    #[tokio::test]
    async fn a_renewed_certificate_is_shown_from_the_next_handshake_on() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        struct Nobody;
        impl crate::SessionAuthorizer for Nobody {
            fn authorize(&self, _: &[Vec<u8>], _: Uuid, _: vtop_protocol::Role) -> bool {
                false
            }
        }
        let ((server, server_key), (client, client_key)) = (self_signed("1"), self_signed("2"));
        let trusts = |certificate: &CertificateDer<'static>| {
            let mut roots = RootCertStore::empty();
            roots.add(certificate.clone()).unwrap();
            roots
        };
        let material = || ReplicaTlsMaterial {
            certificate_chain: vec![server.clone()],
            private_key: pkcs8(&server_key),
            trust_roots: trusts(&client),
        };
        // Each connector is new, and so has no TLS session to resume: that
        // would show the certificate of the connection before.
        let connector = || {
            build_client_connector(ReplicaTlsMaterial {
                certificate_chain: vec![client.clone()],
                private_key: pkcs8(&client_key),
                trust_roots: trusts(&server),
            })
            .unwrap()
        };
        let connect = |acceptor: TlsAcceptor, connector: TlsConnector| async move {
            let (near, far) = tokio::io::duplex(1 << 16);
            let name = ServerName::try_from("localhost").unwrap();
            let (accepted, connected) =
                tokio::join!(acceptor.accept(near), connector.connect(name, far));
            let (accepted, connected) = (accepted.unwrap(), connected.unwrap());
            let leaf =
                |certificates: Option<&[CertificateDer<'static>]>| certificates.unwrap()[0].clone();
            let of_client = leaf(accepted.get_ref().1.peer_certificates());
            let of_server = leaf(connected.get_ref().1.peer_certificates());
            ((of_server, of_client), accepted, connected)
        };

        let provider = vtop_meta::transport::tls::crypto_provider();
        let register = |certificate: &CertificateDer<'static>, key: &[u8]| {
            let chain = vec![certificate.clone()];
            vtop_meta::transport::tls::renewable(chain, pkcs8(key), &provider).unwrap()
        };
        let shown = [
            register(&server, &server_key),
            register(&client, &client_key),
        ];
        let replica = build_server_acceptor(material()).unwrap();
        let native = crate::NativeServer::over_slot(
            Arc::new(crate::BrokerSlot::empty()),
            crate::ServerTlsMaterial {
                certificate_chain: material().certificate_chain,
                private_key: material().private_key,
                client_roots: material().trust_roots,
            },
            Arc::new(Nobody),
            crate::ServerConfig::default(),
        );
        let native = native.unwrap().acceptor.unwrap();
        let (seen, mut near, mut far) = connect(replica.clone(), connector()).await;
        assert_eq!(seen, (server.clone(), client.clone()));

        // Whoever trusts a self-signed certificate trusts one with its key.
        let renew = |cn: &str, key: &[u8]| {
            let (certificate, _) = self_signed_by(cn, rcgen::KeyPair::try_from(key).unwrap());
            let chain = vec![certificate.clone()];
            let key = rustls::sign::CertifiedKey::from_der(chain, pkcs8(key), &provider);
            (certificate, key.unwrap())
        };
        let renewed = [renew("1", &server_key), renew("2", &client_key)];
        assert!(renewed[0].0 != server && renewed[1].0 != client);
        let expected = (renewed[0].0.clone(), renewed[1].0.clone());
        for (shown, (_, key)) in shown.iter().zip(renewed) {
            shown.renew(key);
        }
        for (plane, acceptor) in [("replica", replica), ("native", native)] {
            let (seen, ..) = connect(acceptor, connector()).await;
            assert_eq!(seen, expected, "{plane}");
        }
        far.write_all(b"on").await.unwrap();
        far.flush().await.unwrap();
        let mut read = [0; 2];
        near.read_exact(&mut read).await.unwrap();
        assert_eq!(&read, b"on");
    }

    /// Threat T1 (#730), on the replica plane: the acceptor
    /// `ReplicaPeerServer::new` builds refuses, in the handshake, a client
    /// with no certificate and one whose certificate its trust roots did
    /// not issue, under the Common Name of a trusted node. The trusted
    /// node's certificate is accepted by the same acceptor, so a refusal is
    /// the certificate and not a broken listener.
    #[tokio::test]
    async fn the_replica_acceptor_refuses_no_client_certificate_and_one_from_another_ca() {
        let peer = Uuid::from_u128(0xA9).to_string();
        let (server_cert, server_key) = self_signed(&Uuid::from_u128(0xA1).to_string());
        let (client_cert, client_key) = self_signed(&peer);
        let (stranger_cert, stranger_key) = self_signed(&peer);
        let mut trusts_client = RootCertStore::empty();
        trusts_client.add(client_cert.clone()).unwrap();
        let mut trusts_server = RootCertStore::empty();
        trusts_server.add(server_cert.clone()).unwrap();
        let acceptor = build_server_acceptor(ReplicaTlsMaterial {
            certificate_chain: vec![server_cert],
            private_key: pkcs8(&server_key),
            trust_roots: trusts_client,
        })
        .unwrap();

        let trusted = build_client_connector(ReplicaTlsMaterial {
            certificate_chain: vec![client_cert],
            private_key: pkcs8(&client_key),
            trust_roots: trusts_server.clone(),
        })
        .unwrap();
        let verdict = server_verdict(acceptor.clone(), trusted).await;
        assert!(verdict.is_ok(), "the trusted node is accepted: {verdict:?}");

        let bare =
            ClientConfig::builder_with_provider(vtop_meta::transport::tls::crypto_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(trusts_server.clone())
                .with_no_client_auth();
        let verdict = server_verdict(acceptor.clone(), TlsConnector::from(Arc::new(bare))).await;
        // Refused for the reason named, not for any handshake failure:
        // rustls's `NoCertificatesPresented`.
        assert!(
            matches!(&verdict, Err(error) if error.contains("peer sent no certificates")),
            "a client with no certificate must be refused for presenting none: {verdict:?}"
        );

        let stranger = build_client_connector(ReplicaTlsMaterial {
            certificate_chain: vec![stranger_cert],
            private_key: pkcs8(&stranger_key),
            trust_roots: trusts_server,
        })
        .unwrap();
        let verdict = server_verdict(acceptor, stranger).await;
        // rustls's `InvalidCertificate`: the chain does not lead to a root
        // the replica plane trusts.
        assert!(
            matches!(&verdict, Err(error) if error.contains("invalid peer certificate")),
            "a client certificate from a CA the replica plane does not trust must be refused \
             as an invalid certificate: {verdict:?}"
        );
    }

    /// Fencing is refused on a plaintext plane (#294 slice 3, review).
    ///
    /// This was the privileged verb the first version left ungated, and it is
    /// the destructive one: `fence` will not accept an epoch above the one
    /// metadata granted, but it then truncates the replica's log against the
    /// CALLER's epoch history. At any legitimately granted epoch an
    /// unauthenticated caller could therefore make a follower discard records
    /// it already held — worse than the append exposure this mode documents
    /// and accepts, because an append can be reconciled away and destroyed
    /// records cannot.
    #[test]
    fn a_plaintext_peer_is_refused_a_fence() {
        let Message::Error(error) = fence_needs_identity() else {
            panic!("a refusal must be an error message");
        };
        assert_eq!(error.code, vtop_protocol::ErrorCode::InvalidRequest);
        assert!(
            error.message.contains("truncates"),
            "the refusal must name the destructive part, not just say no: {}",
            error.message
        );
        assert!(
            error.message.contains("PLAINTEXT"),
            "and the mode that caused it: {}",
            error.message
        );
        assert!(
            error.message.contains("promote"),
            "and the consequence an operator will meet next — no fence means no \
             promotion on this plane: {}",
            error.message
        );
    }

    /// #634: how a dialer recognizes a replica that predates the version
    /// handshake. Such a replica hands the hello (a kind-1 `ClientHello`) to
    /// THIS dispatcher's catch-all arm, unchanged since the plane existed,
    /// which answers `InvalidRequest` and keeps the session open. If the arm
    /// ever answered differently, a new leader would stop recognizing - and
    /// stop replicating to - every replica still on an older release.
    #[test]
    fn a_dispatcher_before_the_handshake_answers_a_hello_with_a_typed_refusal() {
        struct NoReplica;
        impl ReplicaPeerHandler for NoReplica {
            fn node_id(&self) -> Uuid {
                Uuid::nil()
            }
            fn apply_append(
                &self,
                _peer: Option<Uuid>,
                _: &ReplicaAppendRequest,
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("a hello is not an append")
            }
            fn apply_append_batch(
                &self,
                _peer: Option<Uuid>,
                _: &[ReplicaAppendRequest],
            ) -> Result<ReplicaAppendResponse, (ErrorCode, String)> {
                unreachable!("a hello is not an append")
            }
            fn observe_hwm(
                &self,
                _peer: Option<Uuid>,
                _: &CommittedHwmUpdate,
            ) -> Result<(), (ErrorCode, String)> {
                unreachable!("a hello is not a high-water mark")
            }
            fn status(
                &self,
                _: &RangeIdentity,
            ) -> Result<ReplicaStatusResponse, (ErrorCode, String)> {
                unreachable!("a hello is not a status request")
            }
        }
        let hello = super::super::version::local_hello(Uuid::from_u128(1));
        let reply = dispatch_replica_frame(
            &NoReplica,
            None,
            WireFrame {
                request_id: 0,
                stream_id: 0,
                message: hello.to_message(),
            },
        )
        .expect("the catch-all answers");
        assert!(
            matches!(
                reply.message,
                Message::Error(ErrorResponse {
                    code: ErrorCode::InvalidRequest,
                    ..
                })
            ),
            "{:?}",
            reply.message
        );
    }

    fn test_budget() -> (Arc<MemoryBudgetPool>, Arc<FollowerBudget>) {
        let pool = MemoryBudgetPool::new(MemoryBudgetConfig::default()).unwrap();
        let budget = Arc::new(pool.open_follower());
        (pool, budget)
    }

    fn test_batch(base_offset: u64, bytes: usize) -> BufferedBatch {
        BufferedBatch {
            requests: Arc::new(vec![ReplicaAppendRequest {
                range: RangeIdentity {
                    topic: "events.v1".to_owned(),
                    topic_epoch: 1,
                    range_id: Uuid::from_u128(0xC1),
                    range_generation: 0,
                },
                fencing_epoch: 1,
                leader_node_id: Uuid::from_u128(0xA1),
                expected_base_offset: base_offset,
                producer_id: Uuid::from_u128(0xB1),
                producer_epoch: 1,
                first_sequence: 0,
                records: vec![ProduceRecord {
                    timestamp_millis: 1,
                    key: b"k".to_vec(),
                    value: b"v".to_vec(),
                }],
            }]),
            leader_committed_offset: base_offset + 1,
            bytes,
        }
    }

    /// A follower's channel with no driver: the test holds its queue.
    /// Review of #957: a publication that wakes the session loop is still
    /// reported as one when the loop's top judges the mark, so a mark
    /// republished unchanged (the follower refused it the first time) is
    /// sent again. `watch::Receiver::changed` marks the value seen; asked
    /// after it, `has_changed` alone said nothing was published.
    #[tokio::test]
    async fn a_republished_mark_that_woke_the_loop_is_still_published() {
        let mark = CommittedHwmUpdate {
            range: catch_up_range(),
            fencing_epoch: 3,
            committed_high_watermark: 7,
        };
        let (tx, rx) = watch::channel(None::<CommittedHwmUpdate>);
        let mut cell = MarkCell::new(rx);
        tx.send_replace(Some(mark.clone()));
        assert_eq!(cell.take_published(), (true, Some(mark.clone())));
        assert_eq!(cell.take_published(), (false, Some(mark.clone())));

        // The same mark again, and the loop's select wakes for it.
        tx.send_replace(Some(mark.clone()));
        cell.changed().await.unwrap();
        assert!(
            !cell.rx.has_changed().unwrap(),
            "changed() marks the value seen: the cell must remember the wake"
        );
        assert_eq!(
            cell.take_published(),
            (true, Some(mark.clone())),
            "a republication that woke the loop was read as no publication"
        );
        assert_eq!(cell.take_published(), (false, Some(mark)));
    }

    fn test_channel() -> (FollowerChannel, mpsc::Receiver<FollowerCmd>) {
        let (_pool, budget) = test_budget();
        let (cmd_tx, cmd_rx) = mpsc::channel(4);
        let (hwm_tx, _hwm_rx) = watch::channel(None);
        let channel = FollowerChannel {
            node_id: Uuid::from_u128(0xA2),
            durable_offset: AtomicU64::new(0),
            agreed_through: AtomicU64::new(0),
            confirmed: Confirmed::default(),
            meant_through: AtomicU64::new(0),
            connected: AtomicBool::new(false),
            below_catch_up_horizon: AtomicBool::new(false),
            protocol: AtomicU16::new(0),
            another_epoch_since: Mutex::new(None),
            cmd_tx,
            hwm_tx,
            idle_mark: Mutex::new(None),
            fenced: Mutex::new(None),
            budget,
        };
        (channel, cmd_rx)
    }

    #[test]
    fn a_follower_that_lacks_records_is_tried_at_a_growing_pause_until_it_has_them() {
        let start = tokio::time::Instant::now();
        let after = |seconds: u64| start + Duration::from_secs(seconds);
        assert!(Shortfall::judge(None, 5, 5, start).is_none());
        assert!(Shortfall::judge(None, 6, 5, start).is_none());
        let mut lacks = Shortfall::judge(None, 4, 5, start).unwrap();
        for due in [1, 3, 7, 15, 25, 35] {
            // A look in between moves nothing, also when more is lacking.
            lacks = Shortfall::judge(Some(lacks), 4, 5 + due, after(due)).unwrap();
            assert_eq!((lacks.due, lacks.since), (after(due), start));
            lacks.put_off(after(due));
        }
        // It got further, so the pause starts again.
        let further = Shortfall::judge(Some(lacks), 5, 6, after(36)).unwrap();
        assert_eq!((further.held, further.due), (5, after(37)));
        assert!(Shortfall::judge(Some(further), 6, 6, after(38)).is_none());
    }

    /// A round that finds no room is still meant for the follower, and wakes its
    /// driver, which sees nothing of it otherwise.
    #[tokio::test]
    async fn a_dropped_round_counts_as_one_the_follower_lacks() {
        let (channel, _cmd_rx) = test_channel();
        let mut woken = channel.hwm_tx.subscribe();
        for through in 1..=6 {
            let queued = channel.enqueue(Arc::new(Vec::new()), through, 64);
            assert_eq!(queued.is_some(), through <= 4, "the queue holds four");
            assert_eq!(woken.has_changed().unwrap(), through > 4);
            woken.mark_unchanged();
            assert_eq!(channel.meant_through.load(Ordering::SeqCst), through);
        }
        // A resend of older records asks for no less.
        let _ = channel.enqueue(Arc::new(Vec::new()), 2, 64);
        assert_eq!(channel.meant_through.load(Ordering::SeqCst), 6);
    }

    /// #599: a round is in every follower's queue once the enqueue returns,
    /// with nothing awaited, and a wait the quorum cancels leaves it there.
    /// Before, each follower's round was queued by a task, and the quorum
    /// aborted the tasks still running: a task not yet polled never queued
    /// its round, and that follower never got it.
    #[tokio::test]
    async fn a_round_is_queued_on_every_follower_before_any_wait_and_a_cancelled_wait_keeps_it() {
        let (first, mut first_queue) = test_channel();
        let (second, mut second_queue) = test_channel();
        let (first, second) = (Arc::new(first), Arc::new(second));
        let batch = test_batch(5, 100);
        let first_round = first
            .enqueue(Arc::clone(&batch.requests), 6, 100)
            .expect("the first follower's queue has room");
        let second_round = second
            .enqueue(Arc::clone(&batch.requests), 6, 100)
            .expect("the second follower's queue has room");

        // No await since the enqueue: the round is already queued.
        let Ok(FollowerCmd::Replicate {
            leader_committed_offset,
            response_tx,
            ..
        }) = first_queue.try_recv()
        else {
            panic!("the first follower's round must be queued when the enqueue returns");
        };
        assert_eq!(leader_committed_offset, 6);

        // The quorum wait: the second follower's wait is cancelled, as a
        // quorum met by the first cancels it.
        let first_wait = tokio::spawn({
            let channel = Arc::clone(&first);
            async move { first_round.acked(&channel, Duration::from_secs(10)).await }
        });
        let second_wait = tokio::spawn({
            let channel = Arc::clone(&second);
            async move { second_round.acked(&channel, Duration::from_secs(10)).await }
        });
        second_wait.abort();
        assert!(second_wait
            .await
            .expect_err("the cancelled wait cannot have ended on its own")
            .is_cancelled());
        let Ok(FollowerCmd::Replicate {
            leader_committed_offset,
            ..
        }) = second_queue.try_recv()
        else {
            panic!("a cancelled wait must leave its round in the follower's queue");
        };
        assert_eq!(leader_committed_offset, 6);
        assert_eq!(
            second.budget.inflight_used_bytes(),
            0,
            "the cancelled wait released its inflight charge"
        );

        // The first follower's ack still reaches its wait.
        assert!(
            response_tx
                .send(FollowerReplicateResult::Acked {
                    local_committed_offset: 6,
                })
                .is_ok(),
            "the first wait is still listening"
        );
        assert!(first_wait.await.unwrap());
        assert_eq!(first.durable_offset.load(Ordering::SeqCst), 6);
        assert_eq!(first.budget.inflight_used_bytes(), 0);
    }

    /// #599: the mark a follower is sent stops at what it acked of this
    /// leader's records. Unbounded before the replica set replicates
    /// anything; at the tenure's first base offset before an ack; at a
    /// round's commit point once the follower acks it as covering.
    #[test]
    fn a_followers_mark_stops_where_it_acked_this_leaders_records() {
        let (channel, _queue) = test_channel();
        let tenure_start = AtomicU64::new(NO_ROUND_YET);
        let mark = |committed_high_watermark| CommittedHwmUpdate {
            range: test_batch(0, 1).requests[0].range.clone(),
            fencing_epoch: 1,
            committed_high_watermark,
        };
        assert_eq!(channel.mark_cap(&tenure_start), None);
        assert_eq!(
            capped_mark(mark(6), channel.mark_cap(&tenure_start)).committed_high_watermark,
            6,
            "no round replicated yet: the mark goes as it was published"
        );

        // A round at base 5, nothing acked.
        tenure_start.fetch_min(5, Ordering::SeqCst);
        assert_eq!(channel.mark_cap(&tenure_start), Some(5));
        assert_eq!(
            capped_mark(mark(6), channel.mark_cap(&tenure_start)).committed_high_watermark,
            5,
            "a mark over a round the follower has not acked stops at the round's base"
        );

        let ack = |inflight: &mut HashMap<u64, Inflight>, local_committed_offset| {
            let batch = test_batch(5, 100);
            inflight.insert(
                7,
                Inflight {
                    requests: batch.requests,
                    leader_committed_offset: batch.leader_committed_offset,
                    bytes: batch.bytes,
                    response_tx: oneshot::channel().0,
                },
            );
            let mut inflight_bytes = batch.bytes;
            let outcome = handle_response(
                WireFrame {
                    request_id: 7,
                    stream_id: 0,
                    message: Message::ReplicaAppendResponse(ReplicaAppendResponse {
                        local_committed_offset,
                    }),
                },
                inflight,
                &mut inflight_bytes,
                &channel,
            );
            assert!(outcome == ResponseOutcome::Continue);
        };
        let mut inflight = HashMap::new();
        // Acked short of the round's commit point (6): nothing agreed.
        ack(&mut inflight, 5);
        assert_eq!(channel.mark_cap(&tenure_start), Some(5));
        // Acked through it.
        ack(&mut inflight, 6);
        assert_eq!(channel.mark_cap(&tenure_start), Some(6));
        assert_eq!(
            capped_mark(mark(6), channel.mark_cap(&tenure_start)).committed_high_watermark,
            6
        );
        assert_eq!(
            capped_mark(mark(9), channel.mark_cap(&tenure_start)).committed_high_watermark,
            6,
            "a later mark waits for the follower's ack of the records under it"
        );
    }

    /// A v2 log's own refusal of a stale producer; `networked_replication.rs`
    /// has the one a v1 follower makes, and an epoch change.
    #[test]
    fn a_v2_logs_refusal_of_a_stale_producer_is_recognised() {
        let refusal = vtop_log::LogError::ProducerFenced {
            producer_id: Uuid::from_u128(7),
            latest_epoch: 2,
            actual_epoch: 1,
        };
        assert!(names_a_producer(&refusal.to_string()));
    }

    /// A follower that has not read a new grant yet refuses every append for
    /// its epoch. That is every change of leader and stays out of the log, but
    /// not for ever: a follower that never reads the grant was refusing in
    /// silence (#727). An ack ends it.
    #[test]
    fn a_refused_epoch_is_logged_once_it_lasts_longer_than_a_change_of_leader() {
        let (channel, _queue) = test_channel();
        let requests = test_batch(5, 100).requests;
        let began = Instant::now();
        let mut next_tenure = test_batch(6, 100).requests.to_vec();
        for request in &mut next_tenure {
            request.fencing_epoch += 1;
        }
        let refused = |requests: &[ReplicaAppendRequest], after: Duration| {
            let said = crate::replication::ANOTHER_EPOCH;
            refused_append(requests, &channel, ErrorCode::Fenced, said, began + after)
                .map(|(_, line)| line)
        };
        let line = |after: Duration| refused(&requests, after);
        assert_eq!(line(Duration::ZERO), None);
        assert_eq!(line(EPOCH_CHANGE_TAKES - Duration::from_millis(1)), None);
        let said = line(EPOCH_CHANGE_TAKES).expect("it lasts too long");
        assert!(
            said.contains("every append at this epoch for 10s"),
            "{said}"
        );
        assert!(said.contains("no longer holds the range's lease"), "{said}");

        let mut inflight = HashMap::new();
        let batch = test_batch(5, 100);
        let mut inflight_bytes = batch.bytes;
        inflight.insert(
            7,
            Inflight {
                requests: batch.requests,
                leader_committed_offset: batch.leader_committed_offset,
                bytes: batch.bytes,
                response_tx: oneshot::channel().0,
            },
        );
        let ack = WireFrame {
            request_id: 7,
            stream_id: 0,
            message: Message::ReplicaAppendResponse(ReplicaAppendResponse {
                local_committed_offset: 6,
            }),
        };
        let outcome = handle_response(ack, &mut inflight, &mut inflight_bytes, &channel);
        assert!(outcome == ResponseOutcome::Continue);
        assert_eq!(line(EPOCH_CHANGE_TAKES * 2), None, "counted from the ack");

        // An idle range, and another change of leader an hour later.
        let later = Duration::from_secs(3_600);
        assert_eq!(refused(&next_tenure, later), None, "a new epoch");
        assert!(refused(&next_tenure, later + EPOCH_CHANGE_TAKES).is_some());
    }

    /// Every other refusal is logged at once, says which records it is about,
    /// and does not share its rate limit with one that needs an operator.
    #[test]
    fn every_other_refused_append_is_logged_at_once_under_a_key_of_its_own() {
        let (channel, _queue) = test_channel();
        let requests = test_batch(5, 100).requests;
        let logged = |code, refusal: &str| {
            refused_append(&requests, &channel, code, refusal, Instant::now())
                .unwrap_or_else(|| panic!("{refusal}: nothing is logged"))
        };
        let inactive = logged(ErrorCode::Fenced, crate::replication::INACTIVE_VIEW);
        let superseded = logged(
            ErrorCode::Fenced,
            "a replica append at fencing epoch 5 is superseded: metadata has granted this range's \
             lease to 7 at epoch 6",
        );
        let unknown = logged(ErrorCode::Fenced, "a text of another release");
        let diverged = logged(
            ErrorCode::InvalidRequest,
            "follower next_offset 3 does not match expected_base_offset 5",
        );
        let producer = logged(ErrorCode::Fenced, "producer 7 epoch 1 is fenced");
        for (_, line) in [&inactive, &superseded, &unknown, &diverged] {
            assert!(line.contains("offsets 5 to 6"), "{line}");
            assert!(line.contains(&channel.node_id.to_string()), "{line}");
        }
        assert!(
            inactive.1.contains("connection to the metadata"),
            "{inactive:?}"
        );
        assert!(
            diverged.1.contains("The session is opened again"),
            "{diverged:?}"
        );
        // Only a view that is not active is promised to pass.
        assert!(inactive.1.contains("This passes"), "{inactive:?}");
        for (_, line) in [&superseded, &unknown] {
            assert!(!line.contains("This passes"), "{line}");
            assert!(line.contains("no longer holds the range's lease"), "{line}");
        }
        assert_eq!([&superseded.0, &unknown.0], [&inactive.0; 2]);
        // Nor does the other refusal that lasts, and for records from the log
        // the keys are the same.
        let holder = logged(
            ErrorCode::Fenced,
            &format!("this node {} it", crate::replication::ONLY_THE_LEASE_HOLDER),
        );
        assert_eq!(holder.0, producer.0);
        let keys = std::collections::BTreeSet::from([inactive.0, diverged.0, producer.0]);
        assert_eq!(keys.len(), 3, "{keys:?}");
    }

    #[test]
    fn reconnect_drain_releases_charge_until_resend() {
        let (_pool, budget) = test_budget();
        let mut buffer = VecDeque::new();
        let mut buffer_bytes = 0usize;
        let mut pending = VecDeque::new();
        push_retransmission(
            &mut buffer,
            &mut buffer_bytes,
            1_024,
            test_batch(0, 100),
            &budget,
            false,
        );
        assert_eq!(budget.catch_up_used_bytes(), 100);
        assert_eq!(buffer_bytes, 100);

        // Reconnect: buffered entries move to pending CARRYING their catch-up
        // charge — the bytes are still resident, now owned by `pending`.
        drain_retransmission_to_pending(&mut pending, &mut buffer, &mut buffer_bytes);
        assert!(buffer.is_empty());
        assert_eq!(buffer_bytes, 0);
        assert_eq!(budget.catch_up_used_bytes(), 100);
        assert_eq!(pending.len(), 1);

        // The re-send re-buffers without charging again (no double charge, no
        // duplicated buffer entry).
        let Some(FollowerCmd::Replicate {
            requests,
            leader_committed_offset,
            bytes,
            catch_up_charged,
            ..
        }) = pending.pop_front()
        else {
            panic!("expected replicate command");
        };
        assert!(catch_up_charged);
        push_retransmission(
            &mut buffer,
            &mut buffer_bytes,
            1_024,
            BufferedBatch {
                requests,
                leader_committed_offset,
                bytes,
            },
            &budget,
            catch_up_charged,
        );
        assert_eq!(budget.catch_up_used_bytes(), 100);
        assert_eq!(buffer.len(), 1);
        assert_eq!(buffer_bytes, 100);
    }

    #[test]
    fn reconnect_drain_transfers_catch_up_charges_instead_of_releasing_them() {
        let (_pool, budget) = test_budget();
        let mut buffer = VecDeque::new();
        let mut buffer_bytes = 0usize;
        for index in 0..3 {
            push_retransmission(
                &mut buffer,
                &mut buffer_bytes,
                1_024,
                test_batch(index, 100),
                &budget,
                false,
            );
        }
        assert_eq!(budget.catch_up_used_bytes(), 300);

        // Draining for retransmission must not release: `pending` now owns
        // the same record buffers, so the bytes are still resident.
        let mut pending = VecDeque::new();
        drain_retransmission_to_pending(&mut pending, &mut buffer, &mut buffer_bytes);
        assert_eq!(pending.len(), 3);
        assert_eq!(buffer_bytes, 0);
        assert_eq!(
            budget.catch_up_used_bytes(),
            300,
            "charges transfer with the batches"
        );
        assert!(pending.iter().all(|cmd| matches!(
            cmd,
            FollowerCmd::Replicate {
                catch_up_charged: true,
                ..
            }
        )));

        // Re-buffering a transferred batch must not double-charge it.
        if let Some(FollowerCmd::Replicate { bytes, .. }) = pending.pop_front() {
            push_retransmission(
                &mut buffer,
                &mut buffer_bytes,
                1_024,
                test_batch(9, bytes),
                &budget,
                true,
            );
        }
        assert_eq!(budget.catch_up_used_bytes(), 300);

        // Ending the session releases whatever the queue still carries.
        release_pending_catch_up(&mut pending, &budget);
        assert_eq!(budget.catch_up_used_bytes(), 100);
        release_pending_catch_up(&mut pending, &budget);
        assert_eq!(
            budget.catch_up_used_bytes(),
            100,
            "release is idempotent per batch"
        );
    }

    #[test]
    fn a_batch_of_an_older_epoch_is_dropped_with_its_charge_once_a_newer_one_is_fenced() {
        let (_pool, budget) = test_budget();
        let of_epoch = |epoch: u64, charged: bool| {
            let batch = test_batch(epoch, 100);
            let mut requests = batch.requests.as_ref().clone();
            requests[0].fencing_epoch = epoch;
            if charged {
                budget.try_charge_catch_up(100).unwrap();
            }
            FollowerCmd::Replicate {
                requests: Arc::new(requests),
                leader_committed_offset: batch.leader_committed_offset,
                bytes: 100,
                response_tx: oneshot::channel().0,
                catch_up_charged: charged,
            }
        };
        let mut pending =
            VecDeque::from([of_epoch(1, true), of_epoch(1, false), of_epoch(2, true)]);
        drop_superseded(&mut pending, 1, &budget);
        assert_eq!((pending.len(), budget.catch_up_used_bytes()), (3, 200));
        drop_superseded(&mut pending, 2, &budget);
        assert_eq!((pending.len(), budget.catch_up_used_bytes()), (1, 100));
        assert_eq!(pending.front().and_then(round_base), Some(2));
    }

    #[test]
    fn requeue_inflight_skips_batches_still_charged_in_buffer() {
        let (_pool, budget) = test_budget();
        let mut buffer = VecDeque::new();
        let mut buffer_bytes = 0usize;
        push_retransmission(
            &mut buffer,
            &mut buffer_bytes,
            1_024,
            test_batch(0, 100),
            &budget,
            false,
        );
        let buffered_requests = Arc::clone(&buffer.front().unwrap().requests);
        // An inflight entry the buffer does not hold (charge-failed / evicted).
        let unbuffered = test_batch(1, 100);

        let mut inflight = HashMap::new();
        let (tx_buffered, _rx) = oneshot::channel();
        inflight.insert(
            1,
            Inflight {
                requests: buffered_requests,
                leader_committed_offset: 1,
                bytes: 100,
                response_tx: tx_buffered,
            },
        );
        let (tx_unbuffered, _rx2) = oneshot::channel();
        inflight.insert(
            2,
            Inflight {
                requests: Arc::clone(&unbuffered.requests),
                leader_committed_offset: unbuffered.leader_committed_offset,
                bytes: unbuffered.bytes,
                response_tx: tx_unbuffered,
            },
        );

        let mut pending = VecDeque::new();
        requeue_inflight(&mut pending, &mut inflight, &buffer);

        // Only the batch missing from the buffer is re-queued; the buffered
        // one stays charged exactly once and is left to the reconnect drain.
        assert_eq!(pending.len(), 1);
        assert_eq!(budget.catch_up_used_bytes(), 100);
        match pending.pop_front() {
            Some(FollowerCmd::Replicate { requests, .. }) => {
                assert!(Arc::ptr_eq(&requests, &unbuffered.requests));
            }
            _ => panic!("expected replicate command"),
        }
    }

    /// #649 review (cubic P2). A blocking lineage read cannot be cancelled.
    /// Each session used to start its own and abandon it at the deadline, so
    /// a lease lock stalled behind a slow fsync gathered one blocked thread
    /// per reconnect. Now the set keeps one read in flight: later sessions
    /// wait on it instead of starting another, and its answer is used once
    /// it comes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stalled_lineage_read_is_awaited_again_not_started_again() {
        struct Stalled {
            calls: std::sync::atomic::AtomicUsize,
            release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        }
        impl LeaderLineage for Stalled {
            fn leader_lineage(&self) -> Option<LeaderLineageSnapshot> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let _ = self
                    .release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10));
                Some(LeaderLineageSnapshot {
                    range: RangeIdentity {
                        topic: "t".to_owned(),
                        topic_epoch: 1,
                        range_id: Uuid::from_u128(1),
                        range_generation: 0,
                    },
                    fencing_epoch: 7,
                    epoch_starts: Vec::new(),
                })
            }
        }
        let (release, stalled) = std::sync::mpsc::channel();
        let leader = Arc::new(Stalled {
            calls: std::sync::atomic::AtomicUsize::new(0),
            release: std::sync::Mutex::new(stalled),
        });
        let source = LineageSource::default();
        for attempt in 0..3 {
            let read = source
                .read(
                    Arc::clone(&leader) as Arc<dyn LeaderLineage>,
                    Duration::from_millis(30),
                )
                .await;
            assert!(
                read.is_none(),
                "attempt {attempt} got an answer from a stalled read"
            );
        }
        assert_eq!(
            leader.calls.load(Ordering::SeqCst),
            1,
            "each timed-out session started its own blocking read"
        );
        release.send(()).unwrap();
        let read = source
            .read(
                Arc::clone(&leader) as Arc<dyn LeaderLineage>,
                Duration::from_secs(5),
            )
            .await;
        assert_eq!(read.map(|lineage| lineage.fencing_epoch), Some(7));
        assert_eq!(leader.calls.load(Ordering::SeqCst), 1);
    }

    fn catch_up_range() -> RangeIdentity {
        RangeIdentity {
            topic: "events.v1".to_owned(),
            topic_epoch: 1,
            range_id: Uuid::from_u128(0xC1),
            range_generation: 0,
        }
    }

    fn one_producer_append(base: u64, records: u64) -> ReplicaAppendRequest {
        ReplicaAppendRequest {
            range: catch_up_range(),
            fencing_epoch: 4,
            leader_node_id: Uuid::from_u128(0xA1),
            expected_base_offset: base,
            producer_id: Uuid::from_u128(0xB1),
            producer_epoch: 1,
            first_sequence: base,
            records: (0..records)
                .map(|index| ProduceRecord {
                    timestamp_millis: 1,
                    key: Vec::new(),
                    value: format!("v{}", base + index).into_bytes(),
                })
                .collect(),
        }
    }

    /// #881 review (P1): a catch-up read of 0..1024 while the queued stream
    /// resumes at 1000 must stop at 1000. Sent whole, the append carried the
    /// follower to 1024, into the middle of the queued append at 1000..1100,
    /// which the follower then refused for ever.
    #[test]
    fn a_catch_up_append_straddling_the_queued_stream_is_cut_where_the_stream_resumes() {
        let trimmed = appends_below(
            vec![one_producer_append(0, 600), one_producer_append(600, 424)],
            1_000,
        );
        assert_eq!(trimmed.len(), 2);
        assert_eq!(trimmed[0].records.len(), 600);
        assert_eq!(trimmed[1].expected_base_offset, 600);
        assert_eq!(
            trimmed[1].records.len(),
            400,
            "the append straddling the resume offset must end exactly there"
        );
        assert_eq!(trimmed[1].records.last().unwrap().value, b"v999");
        // Nothing at or above the resume offset, and nothing when it is the start.
        assert!(appends_below(vec![one_producer_append(1_000, 5)], 1_000).is_empty());
        assert_eq!(
            appends_below(vec![one_producer_append(0, 5)], u64::MAX)[0]
                .records
                .len(),
            5
        );
    }

    /// #881 soak: consecutive produces from one producer are one run in the
    /// log but were separate groups, each within the range's group bound.
    /// Rebuilt as one append, the run passed the follower's bound and every
    /// catch-up was refused; it is cut where the bound would be passed.
    #[test]
    fn a_rebuilt_append_never_exceeds_the_ranges_group_bound() {
        let records: Vec<vtop_log::FetchedRecord> = (0..10_u64)
            .map(|offset| vtop_log::FetchedRecord {
                offset,
                record: vtop_log::LogRecord {
                    producer_id: Uuid::from_u128(0xB1),
                    producer_epoch: 1,
                    sequence: offset,
                    timestamp_millis: 1,
                    attributes: 0,
                    key: Vec::new(),
                    value: vec![0; 100],
                },
            })
            .collect();
        let one = vtop_log::RECORD_FRAME_OVERHEAD_BYTES_V2 + 100;
        let appends = appends_from_log(
            &catch_up_range(),
            4,
            Uuid::from_u128(0xA1),
            0,
            &records,
            GroupBound {
                bytes: 3 * one,
                records: u64::MAX,
            },
        );
        assert_eq!(
            appends
                .iter()
                .map(|append| append.records.len())
                .collect::<Vec<_>>(),
            vec![3, 3, 3, 1]
        );
        for append in &appends {
            assert_eq!(append.first_sequence, append.expected_base_offset);
        }
        // Review: by records too, since one group must fit one segment.
        let by_records = appends_from_log(
            &catch_up_range(),
            4,
            Uuid::from_u128(0xA1),
            0,
            &records,
            GroupBound {
                bytes: u64::MAX,
                records: 4,
            },
        );
        assert_eq!(
            by_records
                .iter()
                .map(|append| append.records.len())
                .collect::<Vec<_>>(),
            vec![4, 4, 2]
        );
    }

    /// #881 review (P2): a record bigger than one catch-up read's target, but
    /// one a replica frame carries, is still read and re-sent, alone. Before,
    /// the read returned nothing for it and the follower stayed stranded in
    /// front of it.
    #[test]
    fn a_record_larger_than_a_catch_up_read_is_still_caught_up_alone() {
        let dir = tempfile::tempdir().unwrap();
        let range = catch_up_range();
        let mut segment = vtop_log::ActiveSegment::create_v2(
            dir.path().join("range.active"),
            vtop_log::SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(9),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage: vtop_log::RangeLineage {
                    range_id: range.range_id,
                    generation: range.range_generation,
                    key_range: vtop_log::KeyRange::full(),
                    parents: Vec::new(),
                },
                base_offset: 0,
                segment_generation: 0,
                creation_node_id: Uuid::from_u128(0xA1),
                creation_fencing_epoch: 4,
            },
            vtop_log::SegmentConfigV2::default(),
        )
        .unwrap();
        let big = vec![7_u8; 2 * 1024 * 1024];
        for (sequence, value) in [b"small".to_vec(), big.clone(), b"after".to_vec()]
            .into_iter()
            .enumerate()
        {
            segment
                .append(
                    vtop_log::LogRecord {
                        producer_id: Uuid::from_u128(0xB1),
                        producer_epoch: 1,
                        sequence: sequence as u64,
                        timestamp_millis: 1,
                        attributes: 0,
                        key: Vec::new(),
                        value,
                    },
                    vtop_log::Durability::Fsync,
                )
                .unwrap();
        }
        let epochs = crate::ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let broker = crate::LocalBroker::new(segment, epochs, range, 4).unwrap();

        let CatchUpRead::Appends(first) = broker.read_catch_up(0, CATCH_UP_MAX_BYTES) else {
            panic!("the small record reads")
        };
        let end = first
            .iter()
            .map(|append| append.records.len() as u64)
            .sum::<u64>();
        assert_eq!(end, 1, "the read stops before the record it cannot fit");
        let CatchUpRead::Appends(alone) = broker.read_catch_up(1, CATCH_UP_MAX_BYTES) else {
            panic!("a record larger than the read's target must still be read, alone")
        };
        assert_eq!(alone.len(), 1);
        assert_eq!(alone[0].expected_base_offset, 1);
        assert_eq!(alone[0].records.len(), 1);
        assert_eq!(alone[0].records[0].value, big);
        assert!(matches!(
            broker.read_catch_up(2, CATCH_UP_MAX_BYTES),
            CatchUpRead::Appends(rest) if rest[0].expected_base_offset == 2
        ));
        assert_eq!(
            broker.read_catch_up(3, CATCH_UP_MAX_BYTES),
            CatchUpRead::UpToDate { log_end: 3 }
        );
    }

    /// #923 review (P2): a v1 range's catch-up honours the range's group and
    /// segment limits. The bounds were read through `config_v2()` only, which
    /// is `None` for v1, so every consecutive produce of one producer was
    /// merged into one append that no follower accepts, and the rebuilt
    /// append was the same at every reconnect.
    #[test]
    fn a_v1_catch_up_splits_appends_at_the_ranges_group_and_record_limits() {
        use vtop_protocol::{Durability, Message, Role, WireFrame};
        let dir = tempfile::tempdir().unwrap();
        let range = catch_up_range();
        // Two records of this size fit one group, three do not (a v1 frame is
        // two bytes smaller than the v2 frame the estimate is taken from).
        let record_bytes = vtop_log::RECORD_FRAME_OVERHEAD_BYTES_V2 + 1 + 2;
        let config = vtop_log::SegmentConfig {
            max_record_bytes: 64,
            max_group_bytes: 2 * record_bytes + 8,
            max_segment_bytes: 1024 * 1024,
            max_segment_records: 100,
            index_stride: 2,
        };
        let segment = vtop_log::ActiveSegment::create(
            dir.path().join("range.active"),
            vtop_log::SegmentDescriptor {
                segment_id: Uuid::from_u128(9),
                topic: range.topic.clone(),
                topic_epoch: range.topic_epoch,
                lineage: vtop_log::RangeLineage {
                    range_id: range.range_id,
                    generation: range.range_generation,
                    key_range: vtop_log::KeyRange::full(),
                    parents: Vec::new(),
                },
                base_offset: 0,
            },
            config,
        )
        .unwrap();
        let epochs = crate::ProducerEpochJournal::open(dir.path().join("epochs")).unwrap();
        let broker = crate::LocalBroker::new(segment, epochs, range.clone(), 4).unwrap();
        let producer = Uuid::from_u128(0xB1);
        for sequence in 0..7_u64 {
            let frame = WireFrame {
                request_id: sequence + 1,
                stream_id: 1,
                message: Message::ProduceRequest(vtop_protocol::ProduceRequest {
                    range: range.clone(),
                    fencing_epoch: 4,
                    producer_id: producer,
                    producer_epoch: 1,
                    first_sequence: sequence,
                    durability: Durability::LocalFsync,
                    records: vec![ProduceRecord {
                        timestamp_millis: 1,
                        key: b"k".to_vec(),
                        value: format!("v{sequence}").into_bytes(),
                    }],
                }),
            };
            assert!(
                matches!(
                    broker.handle(Role::Producer, frame).message,
                    Message::ProduceResponse(_)
                ),
                "produce {sequence} is acknowledged"
            );
        }

        let CatchUpRead::Appends(appends) = broker.read_catch_up(0, CATCH_UP_MAX_BYTES) else {
            panic!("a v1 range is caught up from its log")
        };
        assert_eq!(
            appends.iter().map(|a| a.records.len()).sum::<usize>(),
            7,
            "every record is carried"
        );
        for append in &appends {
            assert!(
                append.records.len() <= 2,
                "an append of {} records exceeds the range's max_group_bytes of {}: the \
                 follower would refuse it for ever",
                append.records.len(),
                config.max_group_bytes
            );
            assert_eq!(append.producer_id, producer);
            assert_eq!(append.producer_epoch, 1);
        }
        assert_eq!(
            appends.iter().map(|a| a.records.len()).collect::<Vec<_>>(),
            vec![2, 2, 2, 1]
        );
    }

    fn v1_record(
        offset: u64,
        producer: Uuid,
        epoch: u64,
        sequence: u64,
    ) -> vtop_log::FetchedRecord {
        vtop_log::FetchedRecord {
            offset,
            record: vtop_log::LogRecord {
                producer_id: crate::storage_producer_id(producer, epoch),
                producer_epoch: 0,
                sequence,
                timestamp_millis: 0,
                attributes: 0,
                key: Vec::new(),
                value: vec![sequence as u8],
            },
        }
    }

    #[test]
    fn a_v1_record_is_matched_to_the_producer_and_epoch_that_wrote_it() {
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let records = [
            v1_record(7, first, 3, 0),
            v1_record(8, first, 2, 1),
            v1_record(9, second, 0, 0),
        ];
        let resolved = resolve_v1_identities(&records, &[(first, 3), (second, 0)]).unwrap();
        let identities: Vec<_> = resolved
            .iter()
            .map(|fetched| {
                (
                    fetched.offset,
                    fetched.record.producer_id,
                    fetched.record.producer_epoch,
                )
            })
            .collect();
        assert_eq!(
            identities,
            vec![(7, first, 3), (8, first, 2), (9, second, 0)]
        );
    }

    #[test]
    fn a_v1_record_no_known_producer_accounts_for_names_its_offset() {
        let (known, stranger) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let records = [v1_record(4, known, 1, 0), v1_record(5, stranger, 1, 0)];
        assert_eq!(
            resolve_v1_identities(&records, &[(known, 1)]).unwrap_err(),
            5
        );
        // An epoch beyond the search is not guessed at either.
        let records = [v1_record(6, known, 0, 0)];
        assert_eq!(
            resolve_v1_identities(&records, &[(known, V1_IDENTITY_EPOCHS_TRIED + 10)]).unwrap_err(),
            6
        );
    }
}
