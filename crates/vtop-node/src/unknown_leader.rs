//! What a data node says when the metadata leader is a voter it has no address
//! for.
//!
//! A metadata voter that does not lead names the leader by its node id, and the
//! address comes from `lease.admin_peers`. Without an entry there, every round
//! fails until another voter leads, however healthy the metadata group is. A
//! round comes as often as `poll_interval_ms` says, so this line has a pace of
//! its own.

use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
use vtop_meta::MetaNodeId;

/// The least time between two of these lines about the same leader.
const SAID_AGAIN_AFTER: Duration = Duration::from_secs(60);

/// What the last line for one range said, and when.
///
/// A round that is served starts this anew, with the default value: when the
/// metadata leader is out of reach again after that, it is said at once.
#[derive(Debug, Default)]
pub struct UnknownLeader {
    said: Option<(MetaNodeId, Instant)>,
}

impl UnknownLeader {
    /// A round of `range` failed because `leader` has no address here.
    pub fn report(&mut self, range: Uuid, leader: MetaNodeId) {
        let now = Instant::now();
        if self.said.is_some_and(|(named, said)| {
            named == leader && now.duration_since(said) < SAID_AGAIN_AFTER
        }) {
            return;
        }
        self.said = Some((leader, now));
        tracing::warn!(
            %range,
            "the metadata leader is node {leader}, and lease.admin_peers has no entry for it, so \
             this node cannot ask it. Until it has one, or another voter leads, this node cannot \
             take the range or keep it, and as a follower it refuses the leader's writes. Add \
             every metadata voter to lease.admin_peers and restart this node. This is said \
             again after a minute if it lasts"
        );
    }
}
