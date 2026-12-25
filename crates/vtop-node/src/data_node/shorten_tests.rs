//! Every role looks after the length of its producer epoch journal (#727),
//! without a restart and without a request.

use super::certificate_tests::Files;
use super::stream_wait_tests::{closed_port, creation, range, roll, EPOCH, SELF};
use super::*;
use std::time::Instant;

/// More than the few it is not worth looking at.
const PRODUCERS: u128 = 4_200;

/// A range whose journal has many producers, and whose log has a record of
/// none of them.
fn planted() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let segment = Uuid::from_u128(0xE0);
    drop(open_range(dir.path(), segment, &range(), roll(), creation(SELF)).unwrap());
    // Made on a simulated disk, where an fsync for each costs nothing.
    let disk = vtop_log::sim::SimStorage::new();
    disk.create_dir_all("/made".as_ref());
    let env = disk.env(1);
    let mut journal = ProducerEpochJournal::open_in(&env, "/made/epochs").unwrap();
    for producer in 0..PRODUCERS {
        journal.accept(Uuid::from_u128(producer), 0).unwrap();
    }
    let bytes = env.storage.read("/made/epochs".as_ref()).unwrap();
    std::fs::write(dir.path().join("epochs"), bytes).unwrap();
    dir
}

/// Run a node with `role` until the entries are gone.
async fn shortens(role: &str, of_the_role: &str) {
    let dir = planted();
    let journal = dir.path().join("epochs");
    let range = range();
    let config: DataNodeConfig = serde_yaml::from_str(&format!(
        "role: {role}\n\
         node_uuid: {SELF}\n\
         cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
         data_dir: {}\n\
         fencing_epoch: {EPOCH}\n\
         range: {{ topic: {}, topic_epoch: 1, range_id: {}, range_generation: 0 }}\n\
         segment_id: {}\n\
         {of_the_role}",
        dir.path().display(),
        range.topic,
        range.range_id,
        Uuid::from_u128(0xE0),
    ))
    .expect("the test's config parses");
    let observability = NodeObservability::new(role, &SELF.to_string()).unwrap();
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    let long = || std::fs::metadata(&journal).unwrap().len();
    assert!(long() > 56 * 4_000);
    let shorter = async {
        let started = Instant::now();
        while long() > 10 {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "a {role} keeps {} bytes",
                long()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::select! {
        served = serve(config, &observability, None, shutdown) => panic!("a {role} ended: {served:?}"),
        () = shorter => {}
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_shortens_its_producer_journal() {
    let of_the_role = "replica_listen: \"127.0.0.1:0\"\nreplica_transport: plaintext\n";
    shortens("follower", of_the_role).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leader_shortens_its_producer_journal() {
    let of_the_role = format!(
        "native_listen: \"127.0.0.1:0\"\nnative_transport: plaintext\nprincipal_id: {SELF}\n"
    );
    shortens("standalone", &of_the_role).await;
}

/// It waits for a metadata node that is not there, as a follower.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_candidate_shortens_its_producer_journal() {
    let files = Files::new();
    files.issue(SELF, 4_000_000_000);
    let tls = files.of(SELF);
    let nobody = closed_port();
    let of_the_role = format!(
        "native_listen: \"127.0.0.1:0\"\nnative_transport: plaintext\nprincipal_id: {SELF}\n\
         replica_listen: \"127.0.0.1:0\"\nreplica_transport: tls\n\
         replica_tls: {{ ca: \"{}\", cert: \"{}\", key: \"{}\" }}\n\
         peers:\n\
         \x20 - {{ node_uuid: {SELF}, addr: \"127.0.0.1:1\", server_name: localhost }}\n\
         \x20 - {{ node_uuid: {}, addr: \"{}\", server_name: localhost }}\n\
         lease:\n\
         \x20 admin_endpoint: \"{}\"\n\
         \x20 server_name: localhost\n\
         \x20 topic_uuid: {}\n\
         \x20 transport: plaintext\n",
        tls.ca.display(),
        tls.cert.display(),
        tls.key.display(),
        Uuid::from_u128(0xF2),
        nobody.addr,
        nobody.addr,
        Uuid::from_u128(0x70),
    );
    shortens("candidate", &of_the_role).await;
}
