//! Durable marker for a segment roll in flight (#727).
//!
//! A roll seals the tail and then creates its successor. A crash in between
//! leaves sealed segments and no tail, and so does deleting the newest
//! segment's files. Those records may have been acknowledged, so a start must
//! refuse the second case, and without this marker it had to refuse both.
//!
//! The marker is written before the seal and removed before the roll returns.
//! It therefore proves that the successor never took a record: an append to
//! it commits by renaming its boundary into place and syncing the directory,
//! which also makes the marker's earlier removal durable.
//!
//! **That holds only while every release that writes here knows the marker.**
//! One that does not ignores the file, as discovery ignores any name it does
//! not recognise. It can finish the roll, store records in the successor and
//! leave the marker behind, which then speaks of a successor that never took
//! one. So the marker must be deleted before an older release is started on
//! the directory, which `docs/reference/compatibility.md` says under
//! "Downgrade", and a file that can hold records is never deleted because of a
//! marker.

use crate::{LogError, VtopLogResult};
use uuid::Uuid;

pub(crate) const ROLL_INTENT_FILE: &str = "range.roll-intent";

const MAGIC: &[u8; 8] = b"VTOPLIN1";
const VERSION: u16 = 1;
const ENCODED_LEN: usize = 8 + 2 + 16 + 8 + 32;

/// The segment being sealed, and where its successor begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RollIntent {
    pub(crate) sealing: Uuid,
    pub(crate) successor_base: u64,
}

fn corrupt(reason: &str) -> LogError {
    LogError::InvalidDescriptor(format!("roll intent: {reason}"))
}

impl RollIntent {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(ENCODED_LEN);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_be_bytes());
        out.extend_from_slice(self.sealing.as_bytes());
        out.extend_from_slice(&self.successor_base.to_be_bytes());
        let checksum = blake3::hash(&out);
        out.extend_from_slice(checksum.as_bytes());
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> VtopLogResult<Self> {
        if bytes.len() != ENCODED_LEN {
            return Err(corrupt("wrong length"));
        }
        let (body, checksum) = bytes.split_at(ENCODED_LEN - 32);
        if blake3::hash(body).as_bytes() != checksum {
            return Err(corrupt("checksum mismatch"));
        }
        if &body[..8] != MAGIC {
            return Err(corrupt("bad magic"));
        }
        let version = u16::from_be_bytes(body[8..10].try_into().expect("fixed width"));
        if version != VERSION {
            return Err(corrupt(&format!("unsupported version {version}")));
        }
        Ok(Self {
            sealing: Uuid::from_slice(&body[10..26]).expect("fixed width"),
            successor_base: u64::from_be_bytes(body[26..34].try_into().expect("fixed width")),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_refuses_every_flipped_byte_and_every_cut() {
        let intent = RollIntent {
            sealing: Uuid::from_u128(7),
            successor_base: 400,
        };
        let encoded = intent.encode();
        assert_eq!(RollIntent::decode(&encoded).unwrap(), intent);
        for at in 0..encoded.len() {
            let mut flipped = encoded.clone();
            flipped[at] ^= 0x01;
            assert!(RollIntent::decode(&flipped).is_err(), "byte {at}");
            assert!(RollIntent::decode(&encoded[..at]).is_err(), "cut at {at}");
        }
    }
}
