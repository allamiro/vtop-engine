//! What a data node says when it goes to another metadata voter (#727).
//!
//! A node has several metadata clients: the lease agent's, a follower's lease
//! watcher's, the replica-set watch's, the version report's and the Kafka offset
//! store's. All of them are built in one place and report here, so the process
//! logs each change of voter once and counts it in
//! `vtop_meta_client_voter_changes_total`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use vtop_meta::transport::{PassedOver, VoterChange, VoterChangeHook};

/// Changes of voter, by why the voter before was left.
#[derive(Debug, Default)]
pub struct VoterChanges([AtomicU64; PassedOver::ALL.len()]);

/// Those of every metadata client in this process.
pub static VOTER_CHANGES: VoterChanges = VoterChanges::new();

impl VoterChanges {
    pub const fn new() -> Self {
        Self([const { AtomicU64::new(0) }; PassedOver::ALL.len()])
    }

    fn count(&self, reason: PassedOver) {
        for (known, count) in PassedOver::ALL.iter().zip(&self.0) {
            if *known == reason {
                count.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Every reason with its count, also those at 0.
    pub fn snapshot(&self) -> impl Iterator<Item = (&'static str, u64)> + '_ {
        PassedOver::ALL
            .iter()
            .zip(&self.0)
            .map(|(reason, count)| (reason.as_str(), count.load(Ordering::Relaxed)))
    }
}

/// The hook every metadata client of a data node is built with.
pub fn reporting() -> VoterChangeHook {
    Arc::new(|change| report(&VOTER_CHANGES, change))
}

fn report(changes: &VoterChanges, change: &VoterChange) {
    changes.count(change.reason);
    let (from, to, reason) = (change.from, change.to, change.reason.as_str());
    let detail = change.detail.as_str();
    if change.reason == PassedOver::NotLeader {
        tracing::info!(
            %from,
            %to,
            reason,
            detail,
            "the metadata leader is another voter now; this node asks that one from here on, and \
             nothing needs to be done"
        );
    } else {
        tracing::warn!(
            %from,
            %to,
            reason,
            detail,
            "a metadata voter did not serve this node, so it asks another one from here on and \
             goes on working. Look at the voter in `from`: its process, its disk and its log"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every reason has its own count, exported from the start.
    #[test]
    fn each_change_is_counted_under_its_reason() {
        let changes = VoterChanges::new();
        for (times, reason) in (1..).zip(PassedOver::ALL) {
            for _ in 0..times {
                report(
                    &changes,
                    &VoterChange {
                        from: "127.0.0.1:1".parse().unwrap(),
                        to: "127.0.0.1:2".parse().unwrap(),
                        reason,
                        detail: String::new(),
                    },
                );
            }
        }
        let counted: Vec<_> = changes.snapshot().collect();
        assert_eq!(
            counted,
            [
                ("unreachable", 1),
                ("no_answer", 2),
                ("error", 3),
                ("not_leader", 4)
            ]
        );
    }
}
