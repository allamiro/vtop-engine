//! `TCP_NODELAY` on every stream of the cluster's planes.
//!
//! Without it the kernel holds a small write back while an earlier one is
//! unacknowledged, and the other side delays the acknowledgement of a frame
//! it does not answer by 40 ms (Linux). The leader sends such a frame, the
//! committed mark, right before the next batch, so a producer sending one
//! batch at a time waited those 40 ms on most quorum produces. Every plane
//! writes whole frames, so there is nothing for the kernel to merge.

/// Take the result of `set_nodelay` on a stream of `plane`. A stream without
/// the option works, only slower, so a failure is a warning (rate limited: a
/// peer that hangs up before it is served can cause it) and never an error.
///
/// `crates/vtop-broker/tests/every_stream_sends_at_once.rs` fails for a
/// `connect` or `accept` without this call.
pub fn no_delay(plane: &str, set: std::io::Result<()>) {
    if let Err(error) = set {
        super::warn_rate_limited(
            &format!("no_delay {plane}"),
            &format!(
                "{plane}: could not set TCP_NODELAY on a connection ({error}); it is used \
                 without, and a small message on it can wait 40 ms"
            ),
        );
    }
}
