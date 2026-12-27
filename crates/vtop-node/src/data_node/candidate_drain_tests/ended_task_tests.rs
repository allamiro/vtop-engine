//! The lease agent, or a follower's lease watcher, ends although nobody told it
//! to. Without it the node learns nothing more about the lease of its range, so
//! it stops, the way it does when it is told to, and says why (#727).

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

/// Ends a task by a panic: the first warning from `module` once `armed`.
///
/// The agent and the watcher write one for a round that failed, so metadata
/// fails while this is armed.
struct EndsATask {
    module: &'static str,
    armed: Arc<AtomicBool>,
}

impl tracing::Subscriber for EndsATask {
    fn enabled(&self, line: &tracing::Metadata<'_>) -> bool {
        line.target() == self.module && *line.level() == tracing::Level::WARN
    }
    fn event(&self, _: &tracing::Event<'_>) {
        if self.armed.swap(false, Ordering::SeqCst) {
            panic!("ended by the test");
        }
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

const AGENT: &str = "vtop_node::lease_agent";
const WATCHER: &str = "vtop_node::lease_watcher";

/// Run `test`, which ends the task that writes the warnings of `module` with
/// what it is given.
fn with_a_task_to_end<F: std::future::Future<Output = ()>>(
    module: &'static str,
    test: impl FnOnce(Arc<AtomicBool>) -> F,
) {
    let armed = Arc::new(AtomicBool::new(false));
    let log = tracing::Dispatch::new(EndsATask {
        module,
        armed: Arc::clone(&armed),
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        // For as long as the thread lives.
        .on_thread_start(move || std::mem::forget(tracing::dispatcher::set_default(&log)))
        .build()
        .unwrap();
    runtime.block_on(test(armed));
}

/// Started as a `role`, while the rival leads.
async fn launch(role: DataRole) -> Running {
    let dir = tempfile::tempdir().unwrap();
    Running::launch_with(dir, On::AWorker, |config| {
        config.role = role;
        if role != DataRole::Candidate {
            config.peers.clear();
        }
        if role == DataRole::Standalone {
            config.replica_listen = None;
        }
    })
    .await
}

/// It ends with an error that names `task`. Answers who holds the lease at that
/// moment, and why the node is not ready.
async fn ends_without(running: Running, armed: &Arc<AtomicBool>, task: &str) -> (Lease, String) {
    let observability = Arc::clone(&running.observability);
    running.metadata.0.lock().unwrap().fails = Arc::clone(armed);
    armed.store(true, Ordering::SeqCst);
    let (error, lease) = running.ends(Duration::from_secs(30)).await;
    assert!(!armed.load(Ordering::SeqCst), "nothing was ended");
    let panicked = format!("{task} task failed: it panicked");
    assert!(error.contains(&panicked), "{error}");
    assert!(!error.contains("ended by the test"), "{error}");
    let not_ready = match observability.gate.get() {
        vtop_observe::Readiness::NotReady(why) => why,
        vtop_observe::Readiness::Ready => String::new(),
    };
    (lease, not_ready)
}

async fn renews(running: &Running) {
    let before = running.metadata.renewals();
    running
        .wait_for("a renewal", || running.metadata.renewals() > before)
        .await;
}

#[test]
fn a_leader_whose_lease_agent_ended_hands_the_range_back_and_stops() {
    with_a_task_to_end(AGENT, |armed| async move {
        let running = launch(DataRole::Standalone).await;
        running.metadata.is_free();
        renews(&running).await;
        let (lease, not_ready) = ends_without(running, &armed, "lease agent").await;
        assert_eq!(lease, None);
        assert!(not_ready.contains("lease agent"), "{not_ready}");
    });
}

#[test]
fn a_leading_candidate_whose_lease_agent_ended_hands_the_range_back_and_stops() {
    with_a_task_to_end(AGENT, |armed| async move {
        let running = launch(DataRole::Candidate).await;
        running.metadata.is_free();
        running.exports("vtop_broker_follower_connected").await;
        let (lease, _) = ends_without(running, &armed, "lease agent").await;
        assert_eq!(lease, None);
    });
}

/// It holds nothing, and leaves the lease of the one that does alone.
#[test]
fn a_following_candidate_whose_lease_agent_ended_stops() {
    with_a_task_to_end(AGENT, |armed| async move {
        let running = launch(DataRole::Candidate).await;
        running.exports("vtop_broker_local_committed_offset").await;
        let (lease, _) = ends_without(running, &armed, "lease agent").await;
        assert_eq!(lease, Some((RIVAL, EPOCH - 1)));
    });
}

#[test]
fn a_follower_whose_lease_watcher_ended_stops() {
    with_a_task_to_end(WATCHER, |armed| async move {
        let running = launch(DataRole::Follower).await;
        running.exports("vtop_broker_local_committed_offset").await;
        let (lease, not_ready) = ends_without(running, &armed, "lease watcher").await;
        assert_eq!(lease, Some((RIVAL, EPOCH - 1)));
        assert!(not_ready.contains("lease watcher"), "{not_ready}");
    });
}

/// The agent and the watcher live through a lease that is lost and won, and
/// end in order when the node is told to stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lease_that_changes_hands_does_not_end_the_node_and_a_stop_is_no_error() {
    for role in [
        DataRole::Standalone,
        DataRole::Candidate,
        DataRole::Follower,
    ] {
        let running = launch(role).await;
        let metadata = Arc::clone(&running.metadata);
        let last = if role == DataRole::Follower {
            running.exports("vtop_broker_local_committed_offset").await;
            Some((RIVAL, EPOCH + 1))
        } else {
            metadata.is_free();
            renews(&running).await;
            None
        };
        {
            let mut leases = metadata.0.lock().unwrap();
            leases.now = Some((RIVAL, EPOCH + 1));
            leases.highest = EPOCH + 1;
        }
        // Four looks at the lease.
        tokio::time::sleep(Duration::from_secs(2)).await;
        if last.is_none() {
            metadata.is_free();
            renews(&running).await;
            assert_eq!(metadata.lease(), Some((SELF, EPOCH + 2)), "{role:?}");
        }
        assert!(!(running.has_ended)(), "{role:?}");
        running.shutdown.send(true).unwrap();
        let (ended, lease) = running.result(Duration::from_secs(30)).await;
        assert_eq!((ended, lease), (Ok(()), last), "{role:?}");
    }
}

/// Whatever ends first, the others drain, and only what went wrong is an error.
#[tokio::test(start_paused = true)]
async fn the_server_of_a_leader_or_a_follower_drains_before_the_node_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let config = stream_wait_tests::candidate_config_with(dir.path(), "");
    let drains = |mut stopping: tokio::sync::watch::Receiver<bool>, last: Result<(), String>| async move {
        stopping.wait_for(|stop| *stop).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
        last
    };
    let failed = || Err("the disk is gone".to_owned());
    // What ends the node, how its server ends, and what the node ends with.
    let cases = [
        ("told", Ok(()), None),
        ("told", failed(), Some("server exited: the disk is gone")),
        ("task", Ok(()), Some("a task ended")),
        ("task", failed(), Some("a task ended")),
        ("server", failed(), Some("server exited: the disk is gone")),
        ("server", Ok(()), Some("server exited early")),
    ];
    for (first, last, expected) in cases {
        let observability = NodeObservability::new("data", &SELF.to_string()).unwrap();
        let (tell, told) = tokio::sync::watch::channel(first == "told");
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let began = tokio::time::Instant::now();
        let server = async {
            if first == "server" {
                last
            } else {
                drains(stopping.clone(), last).await
            }
        };
        let task = async {
            if first != "task" {
                std::future::pending::<()>().await;
            }
            "a task ended".to_owned()
        };
        let ended = serve_until_stopped(
            &config,
            &observability,
            told,
            &stop,
            ("server", server, || 1),
            task,
        )
        .await;
        assert_eq!(ended.fatal.as_deref(), expected);
        assert!(*stopping.borrow(), "{first}: the others were never told");
        let waited = began.elapsed() >= Duration::from_secs(3);
        assert_eq!(waited, first != "server", "{first}");
        drop(tell);
    }
}
