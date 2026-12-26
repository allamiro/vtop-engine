//! Sealed-segment transfer over the replica plane (#270).
//!
//! The repair path for a follower that fell below the leader's retransmission
//! window: the reconnect catch-up in [`super::network`] can only replay what
//! its bounded buffer still holds, and a follower behind that window is
//! stranded without a way to receive history. This module ships the leader's
//! SEALED prefix — `.segment` + `.manifest.json` + `.producers`, verbatim —
//! over the same mTLS peer plane, into a [`SegmentReceiver`] that validates
//! and lands them. Follower ADOPTION of the received set is deliberately not
//! here; it is the next slice.
//!
//! [`LeaderSegmentTransferHandler`] is the leader-side server: it answers the
//! listing and bounded chunk reads from the broker's sealed prefix only, and
//! refuses everything else by name. [`SegmentTransferClient`] is the
//! receiving side's one-shot puller, shaped like
//! [`super::network::ReplicaStatusClient`]: connect, verify the peer's
//! certificate identity, pull, disconnect.

use super::network::{
    assert_peer_uuid, build_client_connector, peer_certs_client, ReplicaPeerHandler,
    ReplicaTlsMaterial, REPLICA_LIMITS,
};
use crate::{BrokerResult, LocalBroker, SealedSegmentHandle};
use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::client::TlsStream as ClientTlsStream;
use tokio_rustls::TlsConnector;
use uuid::Uuid;
use vtop_log::{
    sealed_artifact_path, SegmentPresence, SegmentReceiver, StagedSegment, TransferArtifact,
};
use vtop_meta::transport::with_tls_handshake_hint;
use vtop_protocol::{
    read_frame, write_frame, ErrorCode, FetchSegmentChunkRequest, FetchSegmentChunkResponse,
    ListSealedSegmentsRequest, Message, RangeIdentity, SealedSegmentEntry, SegmentArtifact,
    WireFrame, MAX_SEGMENT_CHUNK_BYTES,
};

/// Serves a leader's sealed prefix to repairing peers.
///
/// Wraps the broker rather than the segment set because the refusals need
/// what only the broker knows: the range identity, the lease view for
/// fencing, and the ACTIVE tail's id — so a request for the tail is refused
/// by name instead of reported as an unknown segment.
pub struct LeaderSegmentTransferHandler {
    broker: Arc<LocalBroker>,
}

impl LeaderSegmentTransferHandler {
    pub fn new(broker: Arc<LocalBroker>) -> Self {
        Self { broker }
    }

    /// Epoch discipline, identical in shape to the append plane's
    /// `check_follower_fencing`: the request must carry exactly the granted
    /// epoch and the lease must be live. A transfer served under a stale
    /// epoch would repair a follower onto a deposed leader's history — the
    /// same split-brain write the epoch exists to prevent, delivered as
    /// files instead of appends.
    fn check_fencing(&self, request_epoch: u64) -> Result<(), (ErrorCode, String)> {
        // ONE snapshot, under ONE lock, and the HELD epoch sampled last.
        //
        // Reading `lease_active()` and `get()` through separate acquisitions
        // let a release land between them, so the pair examined here never
        // existed as a state: a live lease from before the release and a
        // matching epoch from after it, and a deposed leader serves repair
        // bytes.
        //
        // Sampling `held` last is the other half, and it is not cosmetic.
        // `adopt_fencing_epoch` and the metadata publish are deliberately
        // allowed to land in either order — produce refuses whenever the two
        // disagree, so the window refuses rather than admits. Reading `held`
        // FIRST reopened exactly that window here: adopt moves held to 6 while
        // metadata still reads 5, and a stale `held` of 5 then matches a
        // `granted` of 5, admitting a request under an epoch this leader has
        // already superseded. Both values are monotonic, so taking `held`
        // after `granted` can only ever make them disagree — which is the
        // direction that refuses.
        //
        // This check runs per chunk, not once per transfer, so a lease lost
        // mid-transfer stops the very next chunk rather than at the end.
        let (granted, lease_active, held) = {
            let state = self.broker.meta_fencing_epoch().lock();
            (
                state.fencing_epoch,
                state.lease_active,
                self.broker.held_fencing_epoch(),
            )
        };
        if request_epoch != held {
            return Err((
                ErrorCode::Fenced,
                format!(
                    "transfer request carries fencing epoch {request_epoch}; this leader holds \
                     {held}"
                ),
            ));
        }
        if !lease_active || granted != held {
            return Err((
                ErrorCode::Fenced,
                "this leader's lease is inactive or fenced by a newer metadata grant".to_owned(),
            ));
        }
        self.broker
            .may_acknowledge()
            .map_err(|refusal| (refusal.code, refusal.message.to_owned()))
    }

    fn check_range(&self, range: &RangeIdentity) -> Result<(), (ErrorCode, String)> {
        if range != self.broker.range() {
            return Err((
                ErrorCode::WrongRange,
                "transfer request range identity does not match this leader".to_owned(),
            ));
        }
        Ok(())
    }

    /// Resolve a sealed segment by IDENTITY, freshly, on every chunk.
    ///
    /// Not once per transfer, and not by the path the listing implied. A
    /// truncation can remove a sealed segment while a transfer is walking it,
    /// and the listing is a snapshot that stops being true the moment it is
    /// sent. Re-resolving by `segment_id` against the current sealed prefix is
    /// what makes that fail CLOSED: the segment is simply no longer there, the
    /// chunk is refused as `WrongLineage`, and the receiver abandons a partial
    /// copy it was never going to be able to finish.
    ///
    /// The receiver's retry is the whole transfer, not the chunk, and it is
    /// idempotent — `presence` skips what already landed and verified — so
    /// there is nothing to resume into a hole.
    fn sealed_handle(&self, segment_id: Uuid) -> Result<SealedSegmentHandle, (ErrorCode, String)> {
        if let Some(handle) = self
            .broker
            .sealed_segment_handles()
            .into_iter()
            .find(|handle| handle.segment_id == segment_id)
        {
            return Ok(handle);
        }
        // Two different refusals on purpose. The tail is a segment this
        // leader HAS — refusing it as "unknown" would read as corruption and
        // invite a retry that can never succeed. It is refused as what it is:
        // a request outside the transfer plane's contract.
        if segment_id == self.broker.active_segment_id() {
            return Err((
                ErrorCode::InvalidRequest,
                format!(
                    "segment {segment_id} is this range's active tail; only the sealed prefix \
                     is served, because tail bytes can be superseded by truncation while the \
                     transfer is in flight"
                ),
            ));
        }
        Err((
            ErrorCode::WrongLineage,
            format!("this leader holds no sealed segment {segment_id}"),
        ))
    }
}

/// Byte size of `path`, where absence is a NAMED size of zero only for the
/// frontier — any other artifact of a sealed segment must exist.
///
/// ABSENCE means `NotFound` and nothing else. Treating every error as absence
/// reported a permission or I/O failure on the leader's own disk as "this
/// segment inherited no frontier", which is a claim about the DATA rather than
/// about this process's ability to read it. The receiver would then transfer a
/// rolled segment without the frontier it needs, and be told by verification
/// that the segment is broken — with the leader's storage fault nowhere in the
/// account.
fn artifact_size(path: &std::path::Path, required: bool) -> Result<u64, (ErrorCode, String)> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(source) if !required && source.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(source) => Err((
            ErrorCode::Storage,
            format!("cannot stat sealed artifact {}: {source}", path.display()),
        )),
    }
}

impl ReplicaPeerHandler for LeaderSegmentTransferHandler {
    fn node_id(&self) -> Uuid {
        self.broker.node_id()
    }

    fn apply_append(
        &self,
        _peer: Option<Uuid>,
        _request: &vtop_protocol::ReplicaAppendRequest,
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer is a range leader; it replicates out, it does not accept replica appends"
                .to_owned(),
        ))
    }

    fn apply_append_batch(
        &self,
        _peer: Option<Uuid>,
        _requests: &[vtop_protocol::ReplicaAppendRequest],
    ) -> Result<vtop_protocol::ReplicaAppendResponse, (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer is a range leader; it replicates out, it does not accept replica appends"
                .to_owned(),
        ))
    }

    fn observe_hwm(
        &self,
        _peer: Option<Uuid>,
        _update: &vtop_protocol::CommittedHwmUpdate,
    ) -> Result<(), (ErrorCode, String)> {
        Err((
            ErrorCode::InvalidRequest,
            "this peer is a range leader; the committed high-water mark flows FROM it".to_owned(),
        ))
    }

    fn status(
        &self,
        range: &RangeIdentity,
    ) -> Result<vtop_protocol::ReplicaStatusResponse, (ErrorCode, String)> {
        self.check_range(range)?;
        let (local_committed_offset, next_offset) = self.broker.local_offsets();
        Ok(vtop_protocol::ReplicaStatusResponse {
            local_committed_offset,
            next_offset,
        })
    }

    fn seal_tail(
        &self,
        // Same division of labour as the transfer RPCs: authorization
        // belongs to the node that installs this handler.
        _peer: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<vtop_protocol::SealTailResponse, (ErrorCode, String)> {
        // Fencing is checked INSIDE the broker, under the produce path's own
        // lock discipline, held through the roll. A check out here — this
        // handler's one-shot check_fencing — leaves a window between the
        // check and the seal where a grant or release can land, and sealing
        // is a write a deposed leader must not perform (review P1).
        let (sealed_end, records_sealed) = self.broker.seal_tail(range, fencing_epoch)?;
        Ok(vtop_protocol::SealTailResponse {
            sealed_end,
            records_sealed,
        })
    }

    fn list_sealed_segments(
        &self,
        // This handler serves whoever reaches it; the authorization decision
        // belongs to the node that installs it, which is the only place that
        // knows which peers are legitimate repair destinations.
        _peer: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> Result<Vec<SealedSegmentEntry>, (ErrorCode, String)> {
        self.check_range(range)?;
        self.check_fencing(fencing_epoch)?;
        // While this leader waits for its disk it answers that its history is
        // unknown, and a repair takes that for a legal answer: it would
        // install the records without a history, and the repaired replica
        // could prove none of them (#727 review). Every repair lists before
        // it transfers, and again after it read the history. This leader
        // writes its journal only when its epoch changes or its log is cut,
        // so one that listed at this epoch does not start to wait before the
        // second listing, which is fenced at the same epoch.
        if self.broker.retry_epoch_history_write() {
            return Err((
                ErrorCode::Storage,
                "this leader waits for its own disk: a write to its epoch history was refused, \
                 so it cannot say yet which leader wrote its records, and a replica repaired \
                 from it now could not either. Nothing was copied. Free space on this leader's \
                 data directory, wait until it logs that its epoch history is written, then \
                 run the same repair again (#727)"
                    .to_owned(),
            ));
        }
        let storage_error = |problem: vtop_log::LogError| {
            (
                ErrorCode::Storage,
                format!("cannot resolve sealed artifact paths: {problem}"),
            )
        };
        self.broker
            .sealed_segment_handles()
            .into_iter()
            .map(|handle| {
                let manifest =
                    sealed_artifact_path(&handle.segment_path, TransferArtifact::Manifest)
                        .map_err(storage_error)?;
                let producers =
                    sealed_artifact_path(&handle.segment_path, TransferArtifact::Producers)
                        .map_err(storage_error)?;
                Ok(SealedSegmentEntry {
                    segment_id: handle.segment_id,
                    base_offset: handle.base_offset,
                    next_offset: handle.next_offset,
                    segment_bytes: artifact_size(&handle.segment_path, true)?,
                    manifest_bytes: artifact_size(&manifest, true)?,
                    // Zero means absent, and only the frontier may be: a
                    // range's first segment inherited nothing.
                    producers_bytes: artifact_size(&producers, false)?,
                })
            })
            .collect()
    }

    fn fetch_segment_chunk(
        &self,
        _peer: Uuid,
        request: &FetchSegmentChunkRequest,
    ) -> Result<FetchSegmentChunkResponse, (ErrorCode, String)> {
        self.check_range(&request.range)?;
        self.check_fencing(request.fencing_epoch)?;
        let handle = self.sealed_handle(request.segment_id)?;
        let artifact = match request.artifact {
            SegmentArtifact::Segment => TransferArtifact::Segment,
            SegmentArtifact::Manifest => TransferArtifact::Manifest,
            SegmentArtifact::Producers => TransferArtifact::Producers,
        };
        let path = sealed_artifact_path(&handle.segment_path, artifact).map_err(|problem| {
            (
                ErrorCode::Storage,
                format!("cannot resolve sealed artifact path: {problem}"),
            )
        })?;
        if matches!(request.artifact, SegmentArtifact::Producers) && !path.exists() {
            return Err((
                ErrorCode::InvalidRequest,
                format!(
                    "sealed segment {} has no inherited producer frontier; the listing \
                     advertised zero bytes for it",
                    request.segment_id
                ),
            ));
        }
        let io = |source: std::io::Error| {
            (
                ErrorCode::Storage,
                format!("cannot read sealed artifact {}: {source}", path.display()),
            )
        };
        let mut file = std::fs::File::open(&path).map_err(io)?;
        let total_bytes = file.metadata().map_err(io)?.len();
        if request.offset > total_bytes {
            return Err((
                ErrorCode::InvalidRequest,
                format!(
                    "chunk offset {} is beyond the {total_bytes}-byte artifact",
                    request.offset
                ),
            ));
        }
        let length = u64::from(request.length).min(total_bytes - request.offset);
        file.seek(SeekFrom::Start(request.offset)).map_err(io)?;
        let mut bytes = vec![0_u8; length as usize];
        file.read_exact(&mut bytes).map_err(io)?;
        Ok(FetchSegmentChunkResponse { total_bytes, bytes })
    }
}

/// What a sealed-prefix transfer actually delivered (#407).
///
/// The `prefix_end` is the one honest bound for installing the transferred
/// epoch history: it is the end of the prefix THIS transfer listed, verified,
/// and holds — where a listing taken after the transfer can include segments
/// the source sealed in between, and a bound from it would install lineage
/// for records the replica does not have.
#[derive(Debug)]
pub struct TransferredPrefix {
    /// Bundles installed by this run. A resumed transfer skips segments
    /// already present and matching, so this can be shorter than the
    /// listing while the prefix is complete.
    pub installed: Vec<PathBuf>,
    /// Max `next_offset` across every segment this transfer verified present
    /// — freshly fetched or already matching. `None` when the source listed
    /// nothing sealed.
    pub prefix_end: Option<u64>,
}

/// One-shot puller of a leader's sealed prefix into a [`SegmentReceiver`].
///
/// Shaped like [`super::network::ReplicaStatusClient`] rather than the
/// leader's persistent dialer, and for the same reason: a repair is an
/// operation with a beginning and an end, not a session, and reusing the
/// replication dialer would start a replication stream as a side effect of
/// running one.
pub struct SegmentTransferClient {
    connector: TlsConnector,
    /// Deadline PER ROUND TRIP, not per transfer: a sealed prefix can be
    /// arbitrarily large, and the failure this bounds is a peer that stops
    /// answering, which any single exchange detects.
    request_timeout: Duration,
    /// How each pull opens its session (#634).
    version: super::version::ReplicaVersionPolicy,
}

impl SegmentTransferClient {
    pub fn new(material: ReplicaTlsMaterial) -> BrokerResult<Self> {
        Ok(Self {
            connector: build_client_connector(material)?,
            request_timeout: Duration::from_secs(5),
            version: super::version::ReplicaVersionPolicy::default(),
        })
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Open each session with this node's identity and finalized level
    /// (#634); see [`super::network::ReplicaStatusClient::with_version_policy`].
    ///
    /// `vtopctl node repair` deliberately keeps the default: an operator's
    /// tool has no metadata connection to read the level from, and needs
    /// none to be held to it - the source it pulls from judges the tool's
    /// hello against the level that node read, and refuses a tool below it.
    /// What the default skips is the tool refusing a SOURCE below the level,
    /// and a source below it is one the cluster's own peers already refuse.
    pub fn with_version_policy(mut self, version: super::version::ReplicaVersionPolicy) -> Self {
        self.version = version;
        self
    }

    /// The version exchange every session opens with (#634), bounded like
    /// any other round trip.
    async fn open<S>(&self, stream: &mut S) -> BrokerResult<()>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        timeout(
            self.request_timeout,
            super::version::open_session(stream, &self.version),
        )
        .await
        .map_err(|_| crate::BrokerError::Timeout("replica version hello"))??;
        Ok(())
    }

    /// Ask the leader to seal its active tail, so the sealed prefix reaches
    /// its actual position (#306).
    ///
    /// Fenced like every mutating request: a deposed leader refuses rather
    /// than sealing a tail the cluster has moved past. Returns
    /// `(sealed_end, records_sealed)`; zero records sealed means the tail
    /// was already empty and the sealed prefix already reached the leader's
    /// position — an idempotent no-op, not a failure.
    pub async fn seal_tail(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> BrokerResult<(u64, u64)> {
        let name = rustls::pki_types::ServerName::try_from(server_name.to_owned())
            .map_err(|error| {
                crate::BrokerError::InvalidConfig(format!("server name {server_name:?}: {error}"))
            })?
            .to_owned();
        let mut stream = timeout(self.request_timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("seal-tail"),
                    source,
                })?;
            vtop_meta::transport::no_delay("segment client", tcp.set_nodelay(true));
            self.connector
                .connect(name, tcp)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("seal-tail-tls"),
                    source: with_tls_handshake_hint(source),
                })
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("seal tail connect"))??;
        assert_peer_uuid(peer_certs_client(&stream), expected_node)?;
        self.open(&mut stream).await?;
        let mut request_id = 1_u64;
        match self
            .round_trip(
                &mut stream,
                &mut request_id,
                Message::SealTailRequest(vtop_protocol::SealTailRequest {
                    range: range.clone(),
                    fencing_epoch,
                }),
            )
            .await?
        {
            Message::SealTailResponse(response) => {
                Ok((response.sealed_end, response.records_sealed))
            }
            Message::Error(error) => Err(crate::BrokerError::InvalidConfig(format!(
                "leader refused to seal its tail: {:?} {}",
                error.code, error.message
            ))),
            other => Err(crate::BrokerError::InvalidConfig(format!(
                "unexpected reply to a seal-tail request: {other:?}"
            ))),
        }
    }

    /// Pull every sealed segment `receiver` does not already hold.
    ///
    /// Returns the installed primary paths, oldest first. Idempotent across
    /// interruptions: a segment whose primary already landed is skipped (the
    /// primary renames last, so its presence proves the bundle verified), and
    /// a segment that was mid-receive left only ignorable staging debris the
    /// receiver swept at open.
    /// The source's sealed-segment listing, served UNDER THE FENCING CHECK.
    ///
    /// The fencing check is what this call exists for (#315): it makes the
    /// call a proof — a source that lost its lease or adopted a newer epoch
    /// since the transfer refuses it, so a repair that fetches the
    /// (unfenced) epoch history and THEN succeeds here knows the source
    /// held the credential epoch across the whole exchange. Epochs are
    /// strictly monotonic, so there is no lose-and-regain path around that
    /// proof. It is a PROOF and nothing more: the sealed-prefix end that
    /// bounds an installed epoch history comes from the transfer's own
    /// [`TransferredPrefix::prefix_end`], because the source can seal new
    /// segments between the transfer's listing and this one, and a bound
    /// taken here would cover records the transfer never copied (#407).
    pub async fn list_sealed_segments(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
    ) -> BrokerResult<Vec<vtop_protocol::SealedSegmentEntry>> {
        let name = rustls::pki_types::ServerName::try_from(server_name.to_owned())
            .map_err(|error| {
                crate::BrokerError::InvalidConfig(format!("server name {server_name:?}: {error}"))
            })?
            .to_owned();
        let mut stream = timeout(self.request_timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("segment-listing"),
                    source,
                })?;
            vtop_meta::transport::no_delay("segment client", tcp.set_nodelay(true));
            self.connector
                .connect(name, tcp)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("segment-listing-tls"),
                    source: with_tls_handshake_hint(source),
                })
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("segment listing connect"))??;
        assert_peer_uuid(peer_certs_client(&stream), expected_node)?;
        self.open(&mut stream).await?;
        let mut request_id = 1_u64;
        match self
            .round_trip(
                &mut stream,
                &mut request_id,
                Message::ListSealedSegmentsRequest(ListSealedSegmentsRequest {
                    range: range.clone(),
                    fencing_epoch,
                }),
            )
            .await?
        {
            Message::ListSealedSegmentsResponse(response) => Ok(response.segments),
            Message::Error(error) => Err(crate::BrokerError::InvalidConfig(format!(
                "leader refused the sealed-segment listing: {:?} {}",
                error.code, error.message
            ))),
            other => Err(crate::BrokerError::InvalidConfig(format!(
                "unexpected reply to a sealed-segment listing: {other:?}"
            ))),
        }
    }

    pub async fn transfer_sealed_prefix(
        &self,
        addr: SocketAddr,
        server_name: &str,
        expected_node: Uuid,
        range: &RangeIdentity,
        fencing_epoch: u64,
        receiver: &SegmentReceiver,
    ) -> BrokerResult<TransferredPrefix> {
        let name = rustls::pki_types::ServerName::try_from(server_name.to_owned())
            .map_err(|error| {
                crate::BrokerError::InvalidConfig(format!("server name {server_name:?}: {error}"))
            })?
            .to_owned();
        let mut stream = timeout(self.request_timeout, async {
            let tcp = TcpStream::connect(addr)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("segment-transfer"),
                    source,
                })?;
            vtop_meta::transport::no_delay("segment client", tcp.set_nodelay(true));
            self.connector
                .connect(name, tcp)
                .await
                .map_err(|source| crate::BrokerError::Io {
                    path: PathBuf::from("segment-transfer-tls"),
                    source: with_tls_handshake_hint(source),
                })
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("segment transfer connect"))??;
        assert_peer_uuid(peer_certs_client(&stream), expected_node)?;
        self.open(&mut stream).await?;

        let mut request_id = 1_u64;
        let listing = match self
            .round_trip(
                &mut stream,
                &mut request_id,
                Message::ListSealedSegmentsRequest(ListSealedSegmentsRequest {
                    range: range.clone(),
                    fencing_epoch,
                }),
            )
            .await?
        {
            Message::ListSealedSegmentsResponse(response) => response.segments,
            Message::Error(error) => {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "leader refused the sealed-segment listing: {:?} {}",
                    error.code, error.message
                )))
            }
            other => {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "unexpected reply to a sealed-segment listing: {other:?}"
                )))
            }
        };

        let receiver_error = |problem: vtop_log::LogError| {
            crate::BrokerError::InvalidConfig(format!("transfer receiver: {problem}"))
        };
        let mut installed = Vec::new();
        let mut prefix_end = None;
        for entry in listing {
            // Every entry this loop completes — freshly fetched or already
            // matching — is part of the prefix THIS transfer verified, and
            // its end is the one honest bound for the epoch-history install
            // (#407): a listing taken after the transfer can reach further
            // than what was actually copied.
            prefix_end = prefix_end.max(Some(entry.next_offset));
            // Identity, not just the offset. A segment already present at this
            // base offset can be from a previous incarnation of the range, and
            // skipping the fetch would leave this replica holding somebody
            // else's history while the transfer reported success.
            //
            // Foreign is DISCARDED here rather than left for `install` to trip
            // over. `install` refuses to replace a sealed segment — sealed
            // means immutable, and that refusal is right — so without an
            // explicit discard the two halves contradicted each other: the
            // resume check said "re-fetch and overwrite", publication said
            // "this name is taken", and a follower holding a stale or torn
            // segment at that offset could never be repaired, which is the
            // case this whole mechanism exists for. Replacement is safe only
            // because the receiver owns this directory and every byte in it is
            // re-fetchable, so it is named as its own step rather than being
            // smuggled into publication.
            match receiver
                .presence(entry.base_offset, entry.segment_id)
                .map_err(receiver_error)?
            {
                SegmentPresence::Matching => continue,
                SegmentPresence::Absent => {}
                SegmentPresence::Foreign => {
                    receiver
                        .discard(entry.base_offset)
                        .map_err(receiver_error)?;
                }
            }
            let mut staged = receiver.begin(entry.base_offset).map_err(receiver_error)?;
            for (wire, local, expected) in [
                (
                    SegmentArtifact::Segment,
                    TransferArtifact::Segment,
                    entry.segment_bytes,
                ),
                (
                    SegmentArtifact::Manifest,
                    TransferArtifact::Manifest,
                    entry.manifest_bytes,
                ),
                (
                    SegmentArtifact::Producers,
                    TransferArtifact::Producers,
                    entry.producers_bytes,
                ),
            ] {
                // Zero means the artifact does not exist (a first segment's
                // frontier), never "empty file": fetching it would be refused
                // by name on the other side.
                if expected == 0 {
                    continue;
                }
                self.fetch_artifact(
                    &mut stream,
                    &mut request_id,
                    range,
                    fencing_epoch,
                    &entry,
                    wire,
                    local,
                    expected,
                    &mut staged,
                )
                .await?;
                staged.finish_artifact(local).map_err(receiver_error)?;
            }
            installed.push(staged.install().map_err(receiver_error)?);
        }
        Ok(TransferredPrefix {
            installed,
            prefix_end,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn fetch_artifact(
        &self,
        stream: &mut ClientTlsStream<TcpStream>,
        request_id: &mut u64,
        range: &RangeIdentity,
        fencing_epoch: u64,
        entry: &SealedSegmentEntry,
        wire: SegmentArtifact,
        local: TransferArtifact,
        expected_bytes: u64,
        staged: &mut StagedSegment,
    ) -> BrokerResult<()> {
        let receiver_error = |problem: vtop_log::LogError| {
            crate::BrokerError::InvalidConfig(format!("transfer receiver: {problem}"))
        };
        let mut offset = 0_u64;
        while offset < expected_bytes {
            let length = (expected_bytes - offset).min(u64::from(MAX_SEGMENT_CHUNK_BYTES)) as u32;
            let reply = self
                .round_trip(
                    stream,
                    request_id,
                    Message::FetchSegmentChunkRequest(FetchSegmentChunkRequest {
                        range: range.clone(),
                        fencing_epoch,
                        segment_id: entry.segment_id,
                        artifact: wire,
                        offset,
                        length,
                    }),
                )
                .await?;
            let chunk = match reply {
                Message::FetchSegmentChunkResponse(chunk) => chunk,
                Message::Error(error) => {
                    return Err(crate::BrokerError::InvalidConfig(format!(
                        "leader refused a segment chunk: {:?} {}",
                        error.code, error.message
                    )))
                }
                other => {
                    return Err(crate::BrokerError::InvalidConfig(format!(
                        "unexpected reply to a segment chunk request: {other:?}"
                    )))
                }
            };
            // Sealed artifacts are immutable, so the size the listing
            // advertised is a fact, not an estimate. A different total means
            // the directory is being rewritten under the leader — abandon the
            // copy rather than land a chimera of two histories.
            if chunk.total_bytes != expected_bytes {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "sealed artifact changed size mid-transfer: listed {expected_bytes} bytes, \
                     chunk reply claims {}",
                    chunk.total_bytes
                )));
            }
            if chunk.bytes.is_empty() || chunk.bytes.len() as u64 > u64::from(length) {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "segment chunk reply carried {} bytes for a {length}-byte request",
                    chunk.bytes.len()
                )));
            }
            staged
                .append_artifact(local, &chunk.bytes)
                .map_err(receiver_error)?;
            offset += chunk.bytes.len() as u64;
        }
        Ok(())
    }

    async fn round_trip(
        &self,
        stream: &mut ClientTlsStream<TcpStream>,
        request_id: &mut u64,
        message: Message,
    ) -> BrokerResult<Message> {
        let id = *request_id;
        *request_id += 1;
        timeout(self.request_timeout, async {
            write_frame(
                stream,
                &WireFrame {
                    request_id: id,
                    stream_id: 0,
                    message,
                },
                REPLICA_LIMITS,
            )
            .await?;
            let reply = read_frame(stream, REPLICA_LIMITS).await?.ok_or_else(|| {
                crate::BrokerError::InvalidConfig(
                    "leader closed the session mid-transfer".to_owned(),
                )
            })?;
            if reply.request_id != id {
                return Err(crate::BrokerError::InvalidConfig(format!(
                    "transfer reply answered request {} while {id} was pending",
                    reply.request_id
                )));
            }
            Ok(reply.message)
        })
        .await
        .map_err(|_| crate::BrokerError::Timeout("segment transfer round trip"))?
    }
}
