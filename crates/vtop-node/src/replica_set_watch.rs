//! Whether the replica set this node is configured with is the one metadata
//! recorded for its range (#727).
//!
//! A node whose set differs refuses to lead (#553), but it found that out, and
//! said so, only when it tried to: while the range had a leader, nothing showed
//! that a replica could not take over from it. This reads the recorded set on a
//! slow poll in every role, and reports the difference as a gauge and in the
//! log. It decides nothing: the check that counts is still the one the lease
//! agent makes before each promotion.
//!
//! Which followers have a session needs no reading here. A leader opens
//! sessions to its configured set only, and reports each of them
//! (`vtop_broker_follower_connected`).

use crate::config::{DataNodeConfig, DataRole};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
use vtop_meta::AdminClient;

/// How often the recorded set is read. It changes when an operator changes it.
pub const POLL_INTERVAL: Duration = Duration::from_secs(30);

/// How long a difference may last before it is a warning, and how often the
/// warning is repeated. A change of the set makes the nodes differ from the
/// record for a while, whichever goes first. `VtopReplicaSetMismatch` waits as
/// long.
const WARN_AFTER: Duration = Duration::from_secs(3600);

/// How long the reads may fail before that is a warning. An election of the
/// metadata leader is over much sooner. It is repeated every [`WARN_AFTER`].
const UNREAD_WARN_AFTER: Duration = Duration::from_secs(300);

/// What the last answered read said, for the gauge.
#[derive(Debug, Default)]
pub struct ReplicaSetAgreement(AtomicU8);

impl ReplicaSetAgreement {
    const UNREAD: u8 = 0;
    const AGREES: u8 = 1;
    const DIFFERS: u8 = 2;

    fn set(&self, differs: bool) {
        let state = if differs { Self::DIFFERS } else { Self::AGREES };
        self.0.store(state, Ordering::Relaxed);
    }

    /// `None` until metadata has answered once.
    pub fn differs(&self) -> Option<bool> {
        match self.0.load(Ordering::Relaxed) {
            Self::UNREAD => None,
            state => Some(state == Self::DIFFERS),
        }
    }
}

/// The replicas this node is configured with.
#[derive(Debug)]
pub enum ConfiguredSet {
    /// The whole set, sorted: what this node counts a majority of.
    Whole(Vec<Uuid>),
    /// A node with the fixed role `follower` is not told the others.
    OnlySelf(Uuid),
}

impl ConfiguredSet {
    pub fn of(config: &DataNodeConfig) -> Self {
        let others = match config.role {
            DataRole::Follower => return Self::OnlySelf(config.node_uuid),
            DataRole::Candidate => &config.peers,
            DataRole::Leader => &config.followers,
            DataRole::Standalone => return Self::Whole(vec![config.node_uuid]),
        };
        let mut members: Vec<Uuid> = others.iter().map(|peer| peer.node_uuid).collect();
        members.push(config.node_uuid);
        members.sort_unstable();
        // A candidate's `peers` names the node itself as well.
        members.dedup();
        Self::Whole(members)
    }

    fn difference(&self, recorded: &[Uuid]) -> Difference {
        let (configured, whole) = match self {
            Self::Whole(members) => (members.as_slice(), true),
            Self::OnlySelf(node) => (std::slice::from_ref(node), false),
        };
        let without = |of: &[Uuid], other: &[Uuid]| -> Vec<Uuid> {
            of.iter()
                .copied()
                .filter(|member| !other.contains(member))
                .collect()
        };
        Difference {
            only_recorded: if whole {
                without(recorded, configured)
            } else {
                Vec::new()
            },
            only_configured: without(configured, recorded),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Difference {
    /// In the recorded set and not in this node's configuration.
    only_recorded: Vec<Uuid>,
    /// In this node's configuration and not in the recorded set.
    only_configured: Vec<Uuid>,
}

impl Difference {
    fn is_empty(&self) -> bool {
        self.only_recorded.is_empty() && self.only_configured.is_empty()
    }
}

/// What a read gives the log to say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Report {
    Nothing,
    /// The sets differ now, or differ in another way than before.
    Began,
    /// They have differed for [`WARN_AFTER`], and this was not said within it.
    Lasting,
    /// They agree again.
    Ended,
}

/// What the log has said, so that it says each thing once.
#[derive(Debug, Default)]
pub(crate) struct Log {
    differing: Option<Differing>,
    unread: Option<Unread>,
}

#[derive(Debug)]
struct Differing {
    since: Instant,
    how: Difference,
    warned: Option<Instant>,
}

/// Reads that have failed since the last answer.
#[derive(Debug)]
struct Unread {
    since: Instant,
    warned: Option<Instant>,
}

impl Log {
    /// A read failed. Whether to warn of it.
    fn read_failed(&mut self, now: Instant) -> bool {
        let unread = self.unread.get_or_insert(Unread {
            since: now,
            warned: None,
        });
        let due = match unread.warned {
            None => unread.since + UNREAD_WARN_AFTER,
            Some(warned) => warned + WARN_AFTER,
        };
        if now < due {
            return false;
        }
        unread.warned = Some(now);
        true
    }

    /// A read was answered. Whether a warning said that they were not.
    fn read_answered(&mut self) -> bool {
        self.unread
            .take()
            .is_some_and(|unread| unread.warned.is_some())
    }

    fn report(&mut self, how: &Difference, now: Instant) -> Report {
        if how.is_empty() {
            return match self.differing.take() {
                Some(_) => Report::Ended,
                None => Report::Nothing,
            };
        }
        let Some(differing) = self.differing.as_mut() else {
            self.differing = Some(Differing {
                since: now,
                how: how.clone(),
                warned: None,
            });
            return Report::Began;
        };
        // One change of the set can show more than one difference. The time
        // runs from the first, or a node that never agrees would never warn.
        let changed = differing.how != *how;
        if changed {
            differing.how = how.clone();
        }
        let since_said = now.saturating_duration_since(differing.warned.unwrap_or(differing.since));
        if since_said >= WARN_AFTER {
            differing.warned = Some(now);
            Report::Lasting
        } else if changed {
            Report::Began
        } else {
            Report::Nothing
        }
    }
}

/// Reads the recorded set until the node stops.
pub struct ReplicaSetWatch {
    pub admin: AdminClient,
    pub node_uuid: Uuid,
    pub topic_uuid: Uuid,
    pub range_uuid: Uuid,
    pub configured: ConfiguredSet,
    pub agreement: Arc<ReplicaSetAgreement>,
    /// Bounds one read, as the lease watcher's.
    pub request_timeout: Duration,
}

impl ReplicaSetWatch {
    pub async fn run(self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut log = Log::default();
        while !*shutdown.borrow() {
            self.read(&mut log).await;
            tokio::select! {
                () = tokio::time::sleep(POLL_INTERVAL) => {}
                changed = shutdown.changed() => {
                    // A closed watch never fires again: the node is gone.
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// One poll. A read that fails leaves the last answer standing, and it can
    /// be out of date: the record can change while only this node is cut off
    /// from metadata.
    pub(crate) async fn read(&self, log: &mut Log) {
        let read = self
            .admin
            .read_range_replica_set(self.topic_uuid, self.range_uuid);
        let recorded = match tokio::time::timeout(self.request_timeout, read).await {
            // Metadata from before the read, or no set in its answer: none was
            // ever recorded, and then the configured one is counted (#553).
            Ok(Ok(answer)) => answer.and_then(|answer| answer.replica_set),
            Ok(Err(error)) => return self.not_read(log, &error.to_string()),
            Err(_) => {
                self.admin.prefer_next_candidate();
                let error = format!("no answer within {:?}", self.request_timeout);
                return self.not_read(log, &error);
            }
        };
        if log.read_answered() {
            tracing::info!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                "the replica set metadata records for the range is read again"
            );
        }
        let (generation, difference) = match &recorded {
            Some(set) => (set.generation, self.configured.difference(&set.members)),
            None => (0, Difference::default()),
        };
        self.agreement.set(!difference.is_empty());
        self.say(
            log.report(&difference, Instant::now()),
            generation,
            &difference,
        );
    }

    fn not_read(&self, log: &mut Log, error: &str) {
        if log.read_failed(Instant::now()) {
            tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                %error,
                "the replica set metadata records for the range could not be read for over 5 \
                 minutes. vtop_broker_replica_set_mismatch keeps the last answer, which can be \
                 out of date if the set was changed meanwhile, and has no series if there never \
                 was one. Check that this node reaches the metadata endpoints in its `lease` block"
            );
        } else {
            tracing::debug!(range = %self.range_uuid, %error, "the recorded replica set was not read");
        }
    }

    fn say(&self, report: Report, recorded_generation: u64, difference: &Difference) {
        let Difference {
            only_recorded,
            only_configured,
        } = difference;
        match report {
            Report::Nothing => {}
            Report::Began => tracing::info!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_generation,
                ?only_recorded,
                ?only_configured,
                "this node's configured replica set is not the one metadata records for the \
                 range, so this node cannot lead it. That is normal for a while when the set is \
                 being changed: record it now if it is not recorded yet, and restart the old \
                 leader only after the new member has caught up. If it is not being changed, \
                 configure this node with the recorded set (`vtopctl meta replica-set` prints \
                 it) and restart it"
            ),
            Report::Lasting => tracing::warn!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_generation,
                ?only_recorded,
                ?only_configured,
                "this node's configured replica set has differed from the one metadata records \
                 for the range for over an hour. This node cannot lead the range, so the range \
                 has fewer replicas that can take over than it seems. If the set is being \
                 changed, record it now if it is not recorded yet, and restart the old leader only \
                 after the new member has caught up. If not, configure this node with the recorded \
                 set (`vtopctl meta replica-set` prints it) and restart it, or stop it if it was \
                 removed from the set; docs/operate/runbooks.md, VtopReplicaSetMismatch"
            ),
            Report::Ended => tracing::info!(
                range = %self.range_uuid,
                node = %self.node_uuid,
                recorded_generation,
                "this node's configured replica set is the one metadata records for the range \
                 again"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: Uuid = Uuid::from_u128(1);
    const B: Uuid = Uuid::from_u128(2);
    const C: Uuid = Uuid::from_u128(3);
    const D: Uuid = Uuid::from_u128(4);
    const MINUTE: Duration = Duration::from_secs(60);

    fn config(role: &str, node: Uuid, sets: &str) -> DataNodeConfig {
        serde_yaml::from_str(&format!(
            "role: {role}\n\
             node_uuid: {node}\n\
             cluster_id: aaaaaaaa-0000-0000-0000-0000000000c0\n\
             data_dir: /nowhere\n\
             fencing_epoch: 1\n\
             range: {{ topic: t, topic_epoch: 1, range_id: {C}, range_generation: 0 }}\n\
             segment_id: aaaaaaaa-0000-0000-0000-0000000000e0\n\
             {sets}"
        ))
        .expect("the test's config parses")
    }

    fn list(name: &str, nodes: &[Uuid]) -> String {
        let entries: Vec<String> = nodes
            .iter()
            .map(|node| format!("{{ node_uuid: {node}, addr: \"127.0.0.1:1\", server_name: n }}"))
            .collect();
        format!("{name}: [{}]\n", entries.join(", "))
    }

    fn differs(config: &DataNodeConfig, recorded: &[Uuid]) -> (Vec<Uuid>, Vec<Uuid>) {
        let difference = ConfiguredSet::of(config).difference(recorded);
        (difference.only_recorded, difference.only_configured)
    }

    /// Every role compares the set it counts a majority of, in any order.
    #[test]
    fn each_role_compares_the_set_it_is_configured_with() {
        let candidate = config("candidate", A, &list("peers", &[C, A, B]));
        let leader = config("leader", A, &list("followers", &[C, B]));
        for replica in [&candidate, &leader] {
            assert_eq!(differs(replica, &[A, B, C]), (vec![], vec![]));
            assert_eq!(differs(replica, &[A, B, C, D]), (vec![D], vec![]));
            assert_eq!(differs(replica, &[A, B]), (vec![], vec![C]));
            // As many members, and still another set.
            assert_eq!(differs(replica, &[A, B, D]), (vec![D], vec![C]));
        }

        let standalone = config("standalone", A, "");
        assert_eq!(differs(&standalone, &[A]), (vec![], vec![]));
        assert_eq!(differs(&standalone, &[A, B]), (vec![B], vec![]));

        // A fixed follower knows of itself only, and does not guess the rest.
        let follower = config("follower", A, "");
        assert_eq!(differs(&follower, &[A, B, C]), (vec![], vec![]));
        assert_eq!(differs(&follower, &[B, C]), (vec![], vec![A]));
    }

    fn only_recorded(member: Uuid) -> Difference {
        Difference {
            only_recorded: vec![member],
            only_configured: Vec::new(),
        }
    }

    /// A change of the set is no warning: a follower restarted with the new
    /// set waits for the record, the old leader for its restart.
    #[test]
    fn a_change_that_is_finished_within_the_hour_does_not_warn() {
        let mut log = Log::default();
        let start = Instant::now();
        assert_eq!(log.report(&only_recorded(D), start), Report::Began);
        for minute in 1..60 {
            assert_eq!(
                log.report(&only_recorded(D), start + MINUTE * minute),
                Report::Nothing,
                "minute {minute}"
            );
        }
        let done = start + MINUTE * 60;
        assert_eq!(log.report(&Difference::default(), done), Report::Ended);
        assert_eq!(log.report(&Difference::default(), done), Report::Nothing);
        // The next change starts its own hour.
        assert_eq!(log.report(&only_recorded(D), done), Report::Began);
        assert_eq!(
            log.report(&only_recorded(D), done + MINUTE * 59),
            Report::Nothing
        );
    }

    /// One that lasts warns after an hour and then once an hour. A difference
    /// that only changes shape does not start the hour again.
    #[test]
    fn a_difference_that_lasts_warns_once_an_hour() {
        let mut log = Log::default();
        let start = Instant::now();
        let mut warned = Vec::new();
        for minute in 0..=180 {
            let how = only_recorded(if minute < 30 { D } else { C });
            match log.report(&how, start + MINUTE * minute) {
                Report::Lasting => warned.push(minute),
                Report::Began => assert!([0, 30].contains(&minute), "minute {minute}"),
                Report::Nothing => {}
                Report::Ended => panic!("minute {minute}: the sets never agreed"),
            }
        }
        assert_eq!(warned, [60, 120, 180]);
    }

    /// Reads that keep failing warn after five minutes and then once an hour,
    /// and the end of that is said once. A short outage is not.
    #[test]
    fn reads_that_keep_failing_warn_and_a_short_outage_does_not() {
        let mut log = Log::default();
        let start = Instant::now();
        for minute in 0..5 {
            assert!(!log.read_failed(start + MINUTE * minute), "minute {minute}");
        }
        assert!(!log.read_answered(), "no warning was given");

        let again = start + MINUTE * 10;
        let warned: Vec<u32> = (0..=130)
            .filter(|minute| log.read_failed(again + MINUTE * *minute))
            .collect();
        assert_eq!(warned, [5, 65, 125]);
        assert!(log.read_answered());
        assert!(!log.read_answered());
    }
}
