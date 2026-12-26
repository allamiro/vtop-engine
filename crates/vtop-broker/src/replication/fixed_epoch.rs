//! What a replica says that keeps to the fencing epoch of its config, when a
//! leader with a newer one writes to it.
//!
//! A node without a `lease` block reads no epoch from metadata. A leader with one
//! gets a new epoch with every grant, so such a replica refuses it until somebody
//! changes the config. To the node it looks the same when an operator has raised
//! the epoch of a range without leases on the leader first, so the line names both.

use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The least time between two of these lines.
const SAID_AGAIN_AFTER: Duration = Duration::from_secs(60);

/// When the last line was said.
#[derive(Debug, Default)]
pub(super) struct FixedEpoch(Mutex<Option<Instant>>);

impl FixedEpoch {
    /// The line for a refusal of a `what` at `epoch` by `replica`, which keeps to
    /// `configured`. `None` for an epoch that is not newer, and within a minute of
    /// the last line.
    pub(super) fn refused(
        &self,
        replica: &str,
        configured: u64,
        epoch: u64,
        what: &str,
        now: Instant,
    ) -> Option<String> {
        if epoch <= configured {
            return None;
        }
        let mut said = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if said.is_some_and(|said| now.saturating_duration_since(said) < SAID_AGAIN_AFTER) {
            return None;
        }
        *said = Some(now);
        Some(format!(
            "warning: {replica}: refused a {what} at fencing epoch {epoch}. This node has no \
             `lease` block, so it keeps to the `fencing_epoch` of its config, {configured}, and \
             takes nothing from a leader with a newer one until the config is changed. If the \
             leader has a `lease` block, add one here too, with `fencing_epoch: 0`, and restart \
             this node. If it has none, give both the same `fencing_epoch`. This is said again \
             after a minute if it lasts"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// At once, then once a minute, and only for a newer epoch: an older one is a
    /// leader that was replaced.
    #[test]
    fn a_replica_that_keeps_to_its_configured_epoch_names_the_missing_lease_block() {
        let fixed = FixedEpoch::default();
        let began = Instant::now();
        let refused = |epoch, seconds| {
            let now = began + Duration::from_secs(seconds);
            fixed.refused("replica 7 of range events/1", 1, epoch, "fence", now)
        };
        assert_eq!(refused(1, 0), None, "its own epoch");
        assert_eq!(refused(0, 0), None, "an older leader's");
        let line = refused(2, 0).expect("said at once");
        for part in [
            "replica 7 of range events/1: refused a fence at fencing epoch 2",
            "has no `lease` block",
            "the `fencing_epoch` of its config, 1,",
            "add one here too",
        ] {
            assert!(line.contains(part), "{part:?} is missing: {line}");
        }
        assert_eq!(refused(2, 59), None);
        assert_eq!(refused(3, 59), None, "the pace is that of the replica");
        assert!(refused(3, 60).is_some(), "said again after a minute");
        assert_eq!(refused(3, 61), None);
    }
}
