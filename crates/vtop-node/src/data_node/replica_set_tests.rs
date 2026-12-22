//! A node says that the replica set recorded for its range is not the one it
//! is configured with, while another node leads (#727).

use super::*;
use vtop_meta::transport::{
    AdminMembershipResponse, AdminProposeResponse, AdminReadRangeReplicaSetRequest,
    AdminReadRangeReplicaSetResponse, AdminReadSegmentPlacementRequest,
    AdminReadSegmentPlacementResponse, TransportError, TransportResult,
};

const NODE: Uuid = Uuid::from_u128(0xA1);
const OTHERS: [Uuid; 2] = [Uuid::from_u128(0xB2), Uuid::from_u128(0xC3)];
const TOPIC: Uuid = Uuid::from_u128(0x70);

/// What metadata does with a read of the range's replica set.
#[derive(Clone)]
enum Answer {
    Recorded(Vec<Uuid>),
    Fails,
    /// A leader from before the read (before feature level 5).
    Predates,
}

/// Metadata that knows the range's replica set and little else.
struct Metadata(std::sync::Mutex<Answer>);

impl Metadata {
    fn new(answer: Answer) -> Arc<Self> {
        Arc::new(Self(std::sync::Mutex::new(answer)))
    }
    fn answer(&self) -> Answer {
        self.0.lock().unwrap().clone()
    }
    fn now(&self, answer: Answer) {
        *self.0.lock().unwrap() = answer;
    }
}

fn unused() -> TransportError {
    TransportError::Protocol("not served by this fake".into())
}

#[async_trait::async_trait]
impl vtop_meta::AdminHandler for Metadata {
    async fn status(&self) -> TransportResult<vtop_meta::AdminStatusResponse> {
        Ok(vtop_meta::AdminStatusResponse {
            server_state: "Leader".to_owned(),
            ..vtop_meta::transport::stub_status(vtop_meta::MetaNodeId(1))
        })
    }
    async fn propose(
        &self,
        _: vtop_meta::MetadataCommand,
    ) -> TransportResult<AdminProposeResponse> {
        Err(unused())
    }
    async fn init(&self, _: Vec<u64>) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn add_learner(&self, _: u64) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn change_membership(
        &self,
        _: Vec<u64>,
        _: bool,
    ) -> TransportResult<AdminMembershipResponse> {
        Err(unused())
    }
    async fn read_range_lease(
        &self,
        _: vtop_meta::AdminReadRangeLeaseRequest,
    ) -> TransportResult<vtop_meta::AdminReadRangeLeaseResponse> {
        // An older leader proves with this read that it has its quorum.
        if !matches!(self.answer(), Answer::Predates) {
            return Err(unused());
        }
        Ok(vtop_meta::AdminReadRangeLeaseResponse {
            found: true,
            range_generation: 0,
            fencing_epoch: 1,
            lease: None,
            read_at_applied_index: 9,
        })
    }
    async fn read_segment_placement(
        &self,
        _: AdminReadSegmentPlacementRequest,
    ) -> TransportResult<AdminReadSegmentPlacementResponse> {
        Err(unused())
    }
    async fn read_range_replica_set(
        &self,
        request: AdminReadRangeReplicaSetRequest,
    ) -> TransportResult<AdminReadRangeReplicaSetResponse> {
        assert_eq!(request.topic_uuid, TOPIC);
        assert_eq!(request.range_uuid, stream_wait_tests::range().range_id);
        let members = match self.answer() {
            Answer::Recorded(members) => members,
            Answer::Fails => return Err(TransportError::Protocol("no quorum".into())),
            Answer::Predates => {
                return Err(TransportError::UnexpectedKind(
                    vtop_meta::transport::wire::KIND_ADMIN_READ_RANGE_REPLICA_SET_REQ,
                ))
            }
        };
        Ok(AdminReadRangeReplicaSetResponse {
            range_found: true,
            replica_set: Some(vtop_meta::transport::AdminRangeReplicaSetView {
                generation: 2,
                members,
                recorded_at_epoch: 5,
            }),
            read_at_applied_index: 9,
        })
    }
}

async fn serve_metadata(metadata: Arc<Metadata>) -> (std::net::SocketAddr, Aborting) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap();
    let server = vtop_meta::AdminServer::plaintext(
        metadata as Arc<dyn vtop_meta::AdminHandler>,
        vtop_meta::transport::AdminAuthorizer::permissive(),
    )
    .unwrap();
    let serving = Aborting(tokio::spawn(async move {
        let _ = server.serve(listener).await;
    }));
    (endpoint, serving)
}

/// What a running follower exports for the set metadata recorded.
async fn exported(recorded: Vec<Uuid>) -> Option<String> {
    use prometheus::Encoder as _;

    let (endpoint, _metadata) = serve_metadata(Metadata::new(Answer::Recorded(recorded))).await;

    let dir = tempfile::tempdir().unwrap();
    let range = stream_wait_tests::range();
    let config: DataNodeConfig = serde_yaml::from_str(&format!(
        "role: follower\n\
         node_uuid: {NODE}\n\
         cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
         data_dir: {}\n\
         fencing_epoch: 1\n\
         range: {{ topic: {}, topic_epoch: 1, range_id: {}, range_generation: 0 }}\n\
         segment_id: aaaaaaaa-0000-0000-0000-0000000000e0\n\
         replica_listen: \"127.0.0.1:0\"\n\
         replica_transport: plaintext\n\
         lease:\n\
         \x20 admin_endpoint: \"{endpoint}\"\n\
         \x20 server_name: localhost\n\
         \x20 topic_uuid: {TOPIC}\n\
         \x20 transport: plaintext\n",
        dir.path().display(),
        range.topic,
        range.range_id,
    ))
    .expect("the test's follower config parses");

    let observability = NodeObservability::new("follower", &NODE.to_string()).unwrap();
    let series = format!(
        "vtop_broker_replica_set_mismatch{{range=\"{}\",topic=\"{}\"}} ",
        range.range_id, range.topic
    );
    let scraped = async {
        loop {
            let mut text = Vec::new();
            prometheus::TextEncoder::new()
                .encode(&observability.registry.gather(), &mut text)
                .unwrap();
            let text = String::from_utf8(text).unwrap();
            if let Some(value) = text.lines().find_map(|line| line.strip_prefix(&series)) {
                return value.to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    tokio::select! {
        served = serve(config, &observability, None, shutdown) => panic!("the node ended: {served:?}"),
        scraped = tokio::time::timeout(Duration::from_secs(10), scraped) => scraped.ok(),
    }
}

#[tokio::test]
async fn a_node_outside_the_recorded_replica_set_exports_it_without_campaigning() {
    let [b, c] = OTHERS;
    assert_eq!(
        exported(vec![NODE, b, c]).await.as_deref(),
        Some("0"),
        "the recorded set names this node"
    );
    assert_eq!(
        exported(vec![b, c]).await.as_deref(),
        Some("1"),
        "the recorded set leaves this node out"
    );
}

/// A read that fails says nothing about the sets, and metadata from before the
/// read cannot hold a recorded one.
#[tokio::test]
async fn a_failed_read_keeps_the_last_answer_and_metadata_before_the_read_gives_0() {
    let metadata = Metadata::new(Answer::Fails);
    let (endpoint, _serving) = serve_metadata(Arc::clone(&metadata)).await;
    let agreement = Arc::<crate::replica_set_watch::ReplicaSetAgreement>::default();
    let watch = crate::replica_set_watch::ReplicaSetWatch {
        admin: vtop_meta::AdminClient::plaintext(vec![vtop_meta::AdminCandidate {
            node_id: None,
            endpoint,
            host: None,
            server_name: String::new(),
            plaintext: true,
        }])
        .unwrap(),
        node_uuid: NODE,
        topic_uuid: TOPIC,
        range_uuid: stream_wait_tests::range().range_id,
        configured: crate::replica_set_watch::ConfiguredSet::OnlySelf(NODE),
        agreement: Arc::clone(&agreement),
        request_timeout: Duration::from_secs(10),
    };
    let mut log = Default::default();
    let with_this_node = Answer::Recorded(vec![NODE, OTHERS[0]]);
    let without_it = Answer::Recorded(OTHERS.to_vec());
    for (answer, differs, why) in [
        (Answer::Fails, None, "nothing was ever read"),
        (without_it.clone(), Some(true), "this node is left out"),
        (Answer::Fails, Some(true), "a failed read keeps a 1"),
        (with_this_node, Some(false), "this node is in the set"),
        (Answer::Fails, Some(false), "a failed read keeps a 0"),
        (without_it, Some(true), "this node is left out again"),
        (Answer::Predates, Some(false), "nothing can be recorded"),
    ] {
        metadata.now(answer);
        watch.read(&mut log).await;
        assert_eq!(agreement.differs(), differs, "{why}");
    }
}
