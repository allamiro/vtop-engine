//! How full the two journals of a replica are (#727).
//!
//! Both have a limit. The epoch history takes an entry for every change of
//! leader, and nothing shortens it. The producer epoch journal shortens itself,
//! but keeps what is still needed, which can be too much. All replicas of a range
//! record the same, so they reach a limit at about the same time. Nothing said
//! so before it was reached.

use crate::fencing_epochs::MAX_ENTRIES;
use crate::{EPOCH_ENTRY_BYTES, EPOCH_HEADER_BYTES, MAX_EPOCH_JOURNAL_BYTES};

/// The most entries a producer epoch journal takes: about 1.2 million.
pub const MAX_PRODUCER_EPOCH_ENTRIES: u64 =
    (MAX_EPOCH_JOURNAL_BYTES - EPOCH_HEADER_BYTES) / EPOCH_ENTRY_BYTES;

/// From 0 (empty) to 1 (it takes nothing more). Exported as
/// `vtop_broker_journal_fill_ratio`, one series per field.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct JournalFill {
    /// The history of fencing epochs. At 1 the next change of leader marks it
    /// broken.
    pub epoch_history: f64,
    /// The epoch of every producer. At 1 every new one is refused.
    pub producer_epochs: f64,
}

impl JournalFill {
    pub(crate) fn of(epoch_history_entries: u64, producer_epoch_entries: u64) -> Self {
        Self {
            epoch_history: epoch_history_entries as f64 / MAX_ENTRIES as f64,
            producer_epochs: producer_epoch_entries as f64 / MAX_PRODUCER_EPOCH_ENTRIES as f64,
        }
    }
}
