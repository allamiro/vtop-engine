//! Pinned golden vectors for every durable byte format the crate writes —
//! hard state, log chunk header, entry frame, and snapshot file — plus
//! corruption, trailing-byte, oversize, and unknown-version rejection for
//! each. The vectors are produced through the sim storage seam, so they pin
//! the exact bytes the production write paths emit.

use std::io::Write;
use std::path::Path;
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};
use vtop_log::sim::SimStorage;
use vtop_meta::{
    AnswerLineage, Attribution, CommandActor, CommandEnvelope, ConfirmedOffset, FollowerPosition,
    HardState, HardStateFile, MetaLog, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaMembership,
    MetaNodeId, MetaSnapshots, MetaStateMachine, MetaStoreError, MetadataCommand,
    PromotionAttestation, PromotionOutcome, QuorumAnswer, RecordedOffset,
    LINEAGE_VERDICTS_FEATURE_LEVEL,
};

const ROOT: &str = "/meta";
const SEED: u64 = 0x5eed_0093;

/// SetFeatureLevel (#554), derived by hand from the layout rather than taken
/// from the encoder: kind 36, the envelope (request id, issued-at), the level.
const GOLDEN_SET_FEATURE_LEVEL_HEX: &str = concat!(
    "0024",                             // kind 36
    "00112233445566778899aabbccddee04", // request id
    "0102030405060708",                 // issued_at_ms
    "00000004",                         // feature level 4
);

/// Attributed (#706), derived by hand from the layout: kind 40, the actor
/// (tag 1, a certificate name as a length-prefixed string), the peer (0: none),
/// the vouching node and the leader's clock, the subject tag (1: a command),
/// and the subject encoded as its own kind - here the SetFeatureLevel vector
/// above.
const GOLDEN_ATTRIBUTED_NAMED_HEX: &str = concat!(
    "0028",                             // kind 40
    "01",                               // actor: named
    "0003",                             // name: 3 bytes
    "6f7073",                           // "ops"
    "00",                               // no peer
    "0000000000000001",                 // vouched by meta node 1
    "0102030405060708",                 // recorded_at_ms
    "01",                               // subject: a command
    "0024",                             // subject kind 36
    "00112233445566778899aabbccddee04", // its request id
    "0102030405060708",                 // its issued_at_ms
    "00000004",                         // its feature level 4
);

/// The same wrapper for a data node asking from an IPv4 address: actor tag 2
/// and the node's uuid, peer tag 4 and the four octets.
const GOLDEN_ATTRIBUTED_NODE_V4_HEX: &str = concat!(
    "0028",                             // kind 40
    "02",                               // actor: a data node
    "bbbbbbbb000000000000000000000031", // its uuid
    "04",                               // peer: IPv4
    "0a000001",                         // 10.0.0.1
    "0000000000000002",                 // vouched by meta node 2
    "0102030405060708",                 // recorded_at_ms
    "01",                               // subject: a command
    "0024",                             // subject kind 36
    "00112233445566778899aabbccddee04", // its request id
    "0102030405060708",                 // its issued_at_ms
    "00000004",                         // its feature level 4
);

/// A membership intent (#706, feature level 10), derived by hand from the
/// layout: kind 40 and the attribution as above, subject tag 2, then the
/// intent's own envelope, its operation (1: add-learner) and the node id.
const GOLDEN_MEMBERSHIP_INTENT_ADD_LEARNER_HEX: &str = concat!(
    "0028",                             // kind 40
    "01",                               // actor: named
    "0003",                             // name: 3 bytes
    "6f7073",                           // "ops"
    "00",                               // no peer
    "0000000000000001",                 // vouched by meta node 1
    "0102030405060708",                 // recorded_at_ms
    "02",                               // subject: a membership intent
    "00112233445566778899aabbccddee0a", // its request id
    "0102030405060708",                 // its issued_at_ms
    "01",                               // operation: add-learner
    "0000000000000004",                 // node 4
);

/// The change-membership intent: operation 2, the voter count (u16) and the
/// voters, and whether removed voters stay as learners.
const GOLDEN_MEMBERSHIP_INTENT_CHANGE_HEX: &str = concat!(
    "0028",                             // kind 40
    "01",                               // actor: named
    "0003",                             // name: 3 bytes
    "6f7073",                           // "ops"
    "04",                               // peer: IPv4
    "c0000201",                         // 192.0.2.1
    "0000000000000001",                 // vouched by meta node 1
    "0102030405060708",                 // recorded_at_ms
    "02",                               // subject: a membership intent
    "00112233445566778899aabbccddee0b", // its request id
    "0102030405060708",                 // its issued_at_ms
    "02",                               // operation: change-membership
    "0003",                             // three voters
    "0000000000000001",                 // voter 1
    "0000000000000002",                 // voter 2
    "0000000000000003",                 // voter 3
    "01",                               // removed voters stay as learners
);

/// SetRangeReplicaSet (#553), derived by hand from the layout: kind 37, the
/// envelope, topic, range, the member count and members, the expected
/// generation.
const GOLDEN_SET_RANGE_REPLICA_SET_HEX: &str = concat!(
    "0025",                             // kind 37
    "00112233445566778899aabbccddee05", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "0002",                             // two members
    "bbbbbbbb000000000000000000000031", // member
    "bbbbbbbb000000000000000000000032", // member
    "0000000000000003",                 // expected generation 3
);

/// A holder's own release (#732), kind 41: kind 5's fields with the holder
/// between the range and the epoch. Hand-derived from the layout.
const GOLDEN_RELEASE_AS_HOLDER_HEX: &str = concat!(
    "0029",                             // kind 41
    "00112233445566778899aabbccddee41", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // holder
    "0000000000000007",                 // expected fencing epoch
);

/// A renewal with positions (from v0.14.0), kind 42: kind 29's fields, then
/// the holder's log end, the mark and the followers, each place as an offset
/// and the epoch of the record before it. Hand-derived from the layout.
const GOLDEN_RENEW_WITH_POSITIONS_HEX: &str = concat!(
    "002a",                             // kind 42
    "00112233445566778899aabbccddee42", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // holder
    "0000000000000007",                 // expected fencing epoch 7
    "0000000000003a98",                 // lease duration 15000 ms
    "0000000000000208",                 // the holder's log ends at 520
    "00000000000001f4",                 // the mark: 500,
    "0000000000000007",                 // of epoch 7
    "0002",                             // two followers
    "bbbbbbbb000000000000000000000032",
    "00000000000001f4", // confirmed 500,
    "0000000000000007", // of epoch 7
    "bbbbbbbb000000000000000000000033",
    "0000000000000140", // confirmed 320,
    "0000000000000005", // of epoch 5
);

/// An attestation that accepts lost records (from v0.14.0), kind 43: kind 39's
/// fields and the mark that was accepted, as an offset and the epoch of the
/// record before it. Hand-derived from the layout.
const GOLDEN_ACCEPT_LOST_RECORDS_HEX: &str = concat!(
    "002b",                             // kind 43
    "00112233445566778899aabbccddee43", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // the replica to start again from
    "0003",                             // operator: 3 bytes
    "6f7073",                           // "ops"
    "00000000000001f4",                 // accepted mark 500,
    "0000000000000007",                 // of epoch 7
);

/// A promotion whose record says that a loss was accepted (from v0.14.0):
/// outcome tag 5, which is tag 4 with the accepted mark behind the attestation,
/// and an answer may say 0 for "no verdict". Hand-derived from the layout.
const GOLDEN_REPORT_PROMOTION_ACCEPTED_LOSS_HEX: &str = concat!(
    "001e",                             // kind 30
    "00112233445566778899aabbccddee0a", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // holder
    "0000000000000007",                 // fencing epoch 7
    "05",                               // established, with an accepted loss
    "01",
    "0000000000000190", // boundary 400
    "00",               // no sealed prefix end
    "0002",             // two answers
    "bbbbbbbb000000000000000000000031",
    "0000000000000191", // the holder at 401
    "00",               // no verdict recorded
    "bbbbbbbb000000000000000000000032",
    "0000000000000190",                 // a replica at 400
    "00",                               // no verdict recorded
    "00000002",                         // votes
    "00000002",                         // required
    "00112233445566778899aabbccddee43", // attestation id
    "bbbbbbbb000000000000000000000031", // the replica it names
    "0003",                             // operator: 3 bytes
    "6f7073",                           // "ops"
    "0102030405060708",                 // attested_at_ms
    "00000000000001f4",                 // accepted mark 500,
    "0000000000000006",                 // of epoch 6
);

/// A snapshot payload of the two records level 12 adds, and no request
/// answered: value tag 28 under the key of the plain attestation, and value
/// tag 27 under a key of its own. Hand-derived from the layout.
const GOLDEN_POSITIONS_PAYLOAD_HEX: &str = concat!(
    "0001",                             // payload version 1
    "00000002",                         // two records
    "0023",                             // key: 35 bytes
    "000016",                           // shard 0, category 22: the attestation
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "0000003e",                         // value: 62 bytes
    "1c",                               // tag 28: it accepts lost records
    "00112233445566778899aabbccddee43", // attestation id
    "bbbbbbbb000000000000000000000031", // the replica it names
    "0003",                             // operator: 3 bytes
    "6f7073",                           // "ops"
    "0102030405060708",                 // attested_at_ms
    "00000000000001f4",                 // accepted mark 500,
    "0000000000000007",                 // of epoch 7
    "0023",                             // key: 35 bytes
    "000018",                           // shard 0, category 24: the positions
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "0000007b",                         // value: 123 bytes
    "1b",                               // tag 27
    "0000000000000007",                 // reported under epoch 7
    "0102030405060708",                 // reported_at_ms
    "00000000000001f4",                 // the mark: 500,
    "0000000000000007",                 // of epoch 7,
    "0000000000000007",                 // confirmed under grant 7
    "0002",                             // two positions, sorted by node
    "bbbbbbbb000000000000000000000031",
    "00000000000001f4", // 500,
    "0000000000000007", // of epoch 7,
    "0000000000000007", // confirmed under grant 7
    "bbbbbbbb000000000000000000000033",
    "0000000000000140", // 320,
    "0000000000000004", // of epoch 4,
    "0000000000000005", // confirmed under grant 5
    "00000000",         // no answered request
);

/// AttestUnprovenPromotion (#636), derived by hand from the layout: kind 39,
/// the envelope, topic, range, the attested replica, the operator as a
/// length-prefixed string.
const GOLDEN_ATTEST_UNPROVEN_PROMOTION_HEX: &str = concat!(
    "0027",                             // kind 39
    "00112233445566778899aabbccddee07", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // attested replica
    "0003",                             // operator: 3 bytes
    "6f7073",                           // "ops"
);

/// ReportNodeVersion (#634), derived by hand from the layout: kind 38, the
/// envelope, the node, the release as a u16-length string, the max replica
/// protocol (u16) and the supported feature level (u32).
const GOLDEN_REPORT_NODE_VERSION_HEX: &str = concat!(
    "0026",                             // kind 38
    "00112233445566778899aabbccddee07", // request id
    "0102030405060708",                 // issued_at_ms
    "bbbbbbbb000000000000000000000031", // node
    "0005",                             // release length 5
    "302e382e30",                       // "0.8.0"
    "0002",                             // max replica protocol 2
    "00000007",                         // supported feature level 7
);

/// ReportPromotionOutcome (kind 30) as every release since v0.5.0 writes it -
/// derived by hand from the v0.5.0 layout, NOT taken from the encoder under
/// test, so a change that moved these bytes would fail here rather than agree
/// with itself (#577): kind, envelope, topic, range, holder, epoch, outcome
/// tag 1 (established), boundary present, no sealed prefix, two answers of
/// (node, offset), votes, required.
const GOLDEN_REPORT_PROMOTION_V050_HEX: &str = concat!(
    "001e",                             // kind 30
    "00112233445566778899aabbccddee06", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // holder
    "0000000000000007",                 // fencing epoch 7
    "01",                               // established, no verdicts
    "01",
    "0000000000000190", // boundary 400
    "00",               // no sealed prefix end
    "0002",             // two answers
    "bbbbbbbb000000000000000000000031",
    "0000000000000191", // the holder at 401
    "bbbbbbbb000000000000000000000032",
    "0000000000000190", // a replica at 400
    "00000002",         // votes
    "00000002",         // required
);

/// The same report with a lineage verdict after each answer (#577), derived
/// by hand: outcome tag 3, then per answer (node, offset, verdict) where the
/// verdict is 1 agreed, 2 reconciled + u64 records discarded, 3 unknown.
const GOLDEN_REPORT_PROMOTION_WITH_LINEAGE_HEX: &str = concat!(
    "001e",                             // kind 30
    "00112233445566778899aabbccddee07", // request id
    "0102030405060708",                 // issued_at_ms
    "ffeeddccbbaa99887766554433221100", // topic
    "0f1e2d3c4b5a69788796a5b4c3d2e1f0", // range
    "bbbbbbbb000000000000000000000031", // holder
    "0000000000000007",                 // fencing epoch 7
    "03",                               // established, with verdicts
    "01",
    "0000000000000190", // boundary 400
    "00",               // no sealed prefix end
    "0003",             // three answers
    "bbbbbbbb000000000000000000000031",
    "0000000000000191", // the holder at 401
    "01",               // agreed
    "bbbbbbbb000000000000000000000032",
    "0000000000000190", // a replica at 400
    "02",               // reconciled
    "0000000000000002", // after discarding two records
    "bbbbbbbb000000000000000000000033",
    "00000000000001f4", // a replica at 500
    "03",               // unknown: not counted
    "00000002",         // votes
    "00000002",         // required
);

/// The pinned SplitRange command (#473): request ...ee02, barrier 0x280,
/// CAS 1, holder bbbbbbbb…31 at epoch 1.
const GOLDEN_SPLIT_COMMAND_HEX: &str = concat!(
    "002300112233445566778899aabbccddee020102030405060708ffeeddccbbaa99887766",
    "5544332211000f1e2d3c4b5a69788796a5b4c3d2e1f0aaaaaaaa00000000000000000000",
    "0041aaaaaaaa000000000000000000000042cccccccc0000000000000000000000770000",
    "0000000002800000000000000001bbbbbbbb000000000000000000000031000000000000",
    "0001",
);
/// The snapshot payload after the pinned split: the sealed parent under
/// the v3 range tag, both children with parents on record, and the
/// lineage-transition record, exactly as the production snapshot writes
/// them.
const GOLDEN_SPLIT_STATE_PAYLOAD_HEX: &str = concat!(
    "0001000000080013000002bbbbbbbb000000000000000000000031000000190c00076e31",
    "3a39323030010000000000000000000000000064000b00000361756469742e7631000000",
    "1903ffeeddccbbaa9988776655443322110000000000000000010013000004ffeeddccbb",
    "aa998877665544332211000000001b02000861756469742e763100000000000000010000",
    "0000000000000023000005ffeeddccbbaa998877665544332211000f1e2d3c4b5a697887",
    "96a5b4c3d2e1f00000005d14000000000000000200000000000000000000000000000000",
    "01000000000000000000010000000000000280cccccccc00000000000000000000007701",
    "bbbbbbbb0000000000000000000000310000000000000001000000000000000300230000",
    "05ffeeddccbbaa99887766554433221100aaaaaaaa000000000000000000000041000000",
    "351400000000000000000000000000000000010000000000000000000000000000000101",
    "0f1e2d3c4b5a69788796a5b4c3d2e1f000000023000005ffeeddccbbaa99887766554433",
    "221100aaaaaaaa0000000000000000000000420000003514000000000000000080000000",
    "000000000100000000000000000000000000000001010f1e2d3c4b5a69788796a5b4c3d2",
    "e1f00000002b000012ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5",
    "b4c3d2e1f0000000000000000100000034130000000000000000000000000000000100bb",
    "bbbbbb000000000000000000000031020000000000000000000000000000000300002300",
    "0013ffeeddccbbaa99887766554433221100cccccccc0000000000000000000000770000",
    "0049150f1e2d3c4b5a69788796a5b4c3d2e1f00000000000000280aaaaaaaa0000000000",
    "00000000000041aaaaaaaa00000000000000000000004200000000000000010102030405",
    "0607080000000400112233445566778899aabbccddeeff0000002a0002ffeeddccbbaa99",
    "88776655443322110000000000000000010f1e2d3c4b5a69788796a5b4c3d2e1f0001122",
    "33445566778899aabbccddee030000000a00010000000000000000001122334455667788",
    "99aabbccddee010000000a0003000000000000000100112233445566778899aabbccddee",
    "020000000a00010000000000000002",
);

/// v1 hard state: term 3, vote for node 7 committed, generation 1.
const GOLDEN_HARD_STATE_HEX: &str = concat!(
    "56544f504d48533100010000000000000003010000000000000007010000000000000001",
    "185d717dbe6c4b3ccc4e0d711d1281258a1249a80449bfa1d1d12a1f2dff7df3"
);

/// v1 chunk header: cluster c1c1c1c1-0000-4000-8000-000000000001, shard 0,
/// first index 1.
const GOLDEN_CHUNK_HEADER_HEX: &str = concat!(
    "56544f504d4c47310001c1c1c1c100004000800000000000000100000000000000000001",
    "3e89b7d489076fcec0818eb1a0ca5b09a1abe2191996003a2c22592c9ca9c79a"
);

/// v1 Normal entry frame: term 2, index 1, payload = the pinned CreateTopic
/// command from the command-codec golden test.
const GOLDEN_ENTRY_FRAME_HEX: &str = concat!(
    "56544f504d4c4531000000790000000000000002000000000000000101000000",
    "44000300112233445566778899aabbccddeeff0102030405060708000861756469742e76",
    "31ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1f0",
    "745d281bdd16296fb0e9fbbd3b4aa5fca1a5d4393926b110ad558a6a2ca83b94"
);

/// v1 state-machine snapshot payload after applying the pinned CreateTopic
/// at index 1 (records plus the one-entry dedup FIFO).
const GOLDEN_STATE_PAYLOAD_HEX: &str = concat!(
    "000100000003000b00000361756469742e76310000001903ffeeddccbbaa998877665544",
    "3322110000000000000000010013000004ffeeddccbbaa99887766554433221100000000",
    "1b02000861756469742e7631000000000000000100000000000000000023000005ffeedd",
    "ccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1f00000001b040000",
    "000000000000000000000000000000000000000000000000000000010011223344556677",
    "8899aabbccddeeff0000002a0002ffeeddccbbaa99887766554433221100000000000000",
    "00010f1e2d3c4b5a69788796a5b4c3d2e1f0"
);

/// v1 snapshot file: coverage (1, 2), voters {1,2,3}, learner (4, n4:9200),
/// snapshot id "golden-snap", payload = the golden state payload.
const GOLDEN_SNAPSHOT_FILE_HEX: &str = concat!(
    "56544f504d534e310001c1c1c1c100004000800000000000000100000000000000000001",
    "00000000000000020000002d000300000000000000010000000000000002000000000000",
    "00030001000000000000000400076e343a39323030000b676f6c64656e2d736e61700000",
    "0000000000ea000100000003000b00000361756469742e76310000001903ffeeddccbbaa",
    "9988776655443322110000000000000000010013000004ffeeddccbbaa99887766554433",
    "2211000000001b02000861756469742e7631000000000000000100000000000000000023",
    "000005ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1f000",
    "00001b040000000000000000000000000000000000000000000000000000000000010011",
    "2233445566778899aabbccddeeff0000002a0002ffeeddccbbaa99887766554433221100",
    "00000000000000010f1e2d3c4b5a69788796a5b4c3d2e1f0990634000023b9e4ec91533a",
    "b39964e2e2f1464a7da8fc9791a37d0e4375834e"
);

/// v1 state-machine snapshot payload containing the stage-8b retention
/// records: a tier-copy evidence record and a topic retention policy, plus
/// the node/topic/range/segment records and dedup FIFO that produced them —
/// and, since the grant at index 3 now mints one (#240 item 5), the range
/// transition record (value tag 19) that grant left. Pins tags 17, 18 and
/// 19 byte-exactly.
const GOLDEN_RETENTION_PAYLOAD_HEX: &str = concat!(
    "000100000008001300000211111111222243338444555555555555000000190c00076e31",
    "3a39323030010000000000000000000000000064000b00000361756469742e7631000000",
    "1903ffeeddccbbaa9988776655443322110000000000000000010013000004ffeeddccbb",
    "aa998877665544332211000000001b02000861756469742e763100000000000000010000",
    "0000000000000023000005ffeeddccbbaa998877665544332211000f1e2d3c4b5a697887",
    "96a5b4c3d2e1f00000003b04000000000000000200000000000000000000000000000000",
    "010111111111222243338444555555555555000000000000000100000000000000030033",
    "000006ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1f0aa",
    "aaaaaabbbb4ccc8dddeeeeeeeeeeee000000420500000000000000010000000000000000",
    "0000000000000080abababababababababababababababababababababababababababab",
    "abababab0200000000000000010033000010ffeeddccbbaa998877665544332211000f1e",
    "2d3c4b5a69788796a5b4c3d2e1f0aaaaaaaabbbb4ccc8dddeeeeeeeeeeee000000db1100",
    "000000000000000000000000000001ababababababababababababababababababababab",
    "ababababababababababab0000000000001000000973332d6e6174697665002973333a2f",
    "2f746965722f6e61746976652f61756469742e76312f7365676d656e742e7365676d656e",
    "7401002033734c346b71434a6f3035714f574268427170664f464164543464524a567656",
    "5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d01111111",
    "112222433384445555555555550000000000000006000000000000000200000000000000",
    "010013000011ffeeddccbbaa998877665544332211000000000a12000000000000000000",
    "002b000012ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1",
    "f00000000000000001000000341300000000000000000000000000000001001111111122",
    "224333844455555555555502010203040506070800000000000000030000000007000000",
    "000000000000009300000000010000000a00010000000000000000000000000000000000",
    "009300000000020000002a0002ffeeddccbbaa9988776655443322110000000000000000",
    "010f1e2d3c4b5a69788796a5b4c3d2e1f000000000000000000000930000000003000000",
    "0a00030000000000000001000000000000000000009300000000040000000a0001000000",
    "0000000002000000000000000000009300000000050000000a0001000000000000000100",
    "0000000000000000009300000000060000000a0001000000000000000000000000000000",
    "0000009300000000070000000a00010000000000000000",
);

/// The same fixture's payload as the version BEFORE transition records
/// existed (the pinned bytes of the previous golden vector): a snapshot an
/// older node wrote, which the current node must still decode and re-encode
/// as a fixed point — one record short of what the fixture produces today,
/// because the grant left no transition then.
const GOLDEN_RETENTION_PAYLOAD_HEX_BEFORE_TRANSITIONS: &str = concat!(
    "000100000007001300000211111111222243338444555555555555000000190c00076e31",
    "3a39323030010000000000000000000000000064000b00000361756469742e7631000000",
    "1903ffeeddccbbaa9988776655443322110000000000000000010013000004ffeeddccbb",
    "aa998877665544332211000000001b02000861756469742e763100000000000000010000",
    "0000000000000023000005ffeeddccbbaa998877665544332211000f1e2d3c4b5a697887",
    "96a5b4c3d2e1f00000003b04000000000000000200000000000000000000000000000000",
    "010111111111222243338444555555555555000000000000000100000000000000030033",
    "000006ffeeddccbbaa998877665544332211000f1e2d3c4b5a69788796a5b4c3d2e1f0aa",
    "aaaaaabbbb4ccc8dddeeeeeeeeeeee000000420500000000000000010000000000000000",
    "0000000000000080abababababababababababababababababababababababababababab",
    "abababab0200000000000000010033000010ffeeddccbbaa998877665544332211000f1e",
    "2d3c4b5a69788796a5b4c3d2e1f0aaaaaaaabbbb4ccc8dddeeeeeeeeeeee000000db1100",
    "000000000000000000000000000001ababababababababababababababababababababab",
    "ababababababababababab0000000000001000000973332d6e6174697665002973333a2f",
    "2f746965722f6e61746976652f61756469742e76312f7365676d656e742e7365676d656e",
    "7401002033734c346b71434a6f3035714f574268427170664f464164543464524a567656",
    "5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d01111111",
    "112222433384445555555555550000000000000006000000000000000200000000000000",
    "010013000011ffeeddccbbaa998877665544332211000000000a12000000000000000000",
    "00000007000000000000000000009300000000010000000a000100000000000000000000",
    "00000000000000009300000000020000002a0002ffeeddccbbaa99887766554433221100",
    "00000000000000010f1e2d3c4b5a69788796a5b4c3d2e1f0000000000000000000009300",
    "000000030000000a00030000000000000001000000000000000000009300000000040000",
    "000a00010000000000000002000000000000000000009300000000050000000a00010000",
    "000000000001000000000000000000009300000000060000000a00010000000000000000",
    "000000000000000000009300000000070000000a00010000000000000000",
);

fn cluster_id() -> Uuid {
    Uuid::parse_str("c1c1c1c1-0000-4000-8000-000000000001").unwrap()
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn from_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}

fn sim_env() -> (SimStorage, Env) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    (sim, env)
}

fn write_sim_file(env: &Env, name: &str, bytes: &[u8]) {
    let path = Path::new(ROOT).join(name);
    let mut file = env.storage.open(&path, OpenMode::CreateNew).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_data().unwrap();
    env.storage.sync_dir(Path::new(ROOT)).unwrap();
}

fn golden_command() -> MetadataCommand {
    MetadataCommand::CreateTopic {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddeeff").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        name: "audit.v1".to_owned(),
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        root_range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
    }
}

/// The pinned SplitRange command (#473 slice 1): every field a distinct
/// byte pattern, so a swapped pair cannot cancel out in the vector.
fn golden_split_command() -> MetadataCommand {
    MetadataCommand::SplitRange {
        env: CommandEnvelope {
            // A request id of its OWN: the dedup FIFO replays a reused id
            // with the first command answer, which is exactly what it is
            // for and exactly not what a golden vector wants.
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee02").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        parent_range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
        left_range_uuid: Uuid::parse_str("aaaaaaaa-0000-0000-0000-000000000041").unwrap(),
        right_range_uuid: Uuid::parse_str("aaaaaaaa-0000-0000-0000-000000000042").unwrap(),
        transition_id: Uuid::parse_str("cccccccc-0000-0000-0000-000000000077").unwrap(),
        barrier_offset: 0x0000_0000_0000_0280,
        expected_range_generation: 0x0000_0000_0000_0001,
        holder_node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
        fencing_epoch: 0x0000_0000_0000_0001,
    }
}

#[test]
fn set_feature_level_command_matches_golden_vector() {
    let command = MetadataCommand::SetFeatureLevel {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee04").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        feature_level: 4,
    };
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_SET_FEATURE_LEVEL_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
}

fn set_feature_level_4() -> MetadataCommand {
    MetadataCommand::SetFeatureLevel {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee04").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        feature_level: 4,
    }
}

/// #706: kind 40 is the SetFeatureLevel vector behind an actor, and nothing
/// else about the subject moves: the subject's bytes are its own encoding.
#[test]
fn attributed_command_matches_golden_vectors() {
    let named = MetadataCommand::Attributed {
        attribution: Attribution {
            actor: CommandActor::Named("ops".to_owned()),
            peer: None,
            vouched_by: 1,
            recorded_at_ms: 0x0102_0304_0506_0708,
        },
        subject: Box::new(set_feature_level_4()),
    };
    let encoded = named.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_ATTRIBUTED_NAMED_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), named);
    assert!(
        to_hex(&encoded).ends_with(GOLDEN_SET_FEATURE_LEVEL_HEX),
        "the subject is carried as its own kind, byte for byte"
    );
    assert_eq!(
        named.feature_level(),
        9,
        "gated: older voters cannot decode it"
    );
    assert_eq!(named.envelope(), set_feature_level_4().envelope());

    let node = MetadataCommand::Attributed {
        attribution: Attribution {
            actor: CommandActor::Node(
                Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
            ),
            peer: Some("10.0.0.1".parse().unwrap()),
            vouched_by: 2,
            recorded_at_ms: 0x0102_0304_0506_0708,
        },
        subject: Box::new(set_feature_level_4()),
    };
    let encoded = node.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_ATTRIBUTED_NODE_V4_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), node);
}

/// #706, level 10: a membership intent is kind 40 with subject tag 2, so a
/// level-9 reader (which knows kind 40 and only subject 1) refuses it as a
/// newer format rather than misreading it.
#[test]
fn membership_intent_matches_golden_vectors() {
    use vtop_meta::{MembershipChange, MEMBERSHIP_INTENT_FEATURE_LEVEL};
    let ops = |peer: Option<std::net::IpAddr>| Attribution {
        actor: CommandActor::Named("ops".to_owned()),
        peer,
        vouched_by: 1,
        recorded_at_ms: 0x0102_0304_0506_0708,
    };
    let envelope = |last: u8| CommandEnvelope {
        request_id: Uuid::parse_str(&format!("00112233-4455-6677-8899-aabbccddee{last:02x}"))
            .unwrap(),
        issued_at_ms: 0x0102_0304_0506_0708,
    };
    for (command, golden) in [
        (
            MetadataCommand::Attributed {
                attribution: ops(None),
                subject: Box::new(MetadataCommand::MembershipIntent {
                    env: envelope(0x0a),
                    change: MembershipChange::AddLearner { node_id: 4 },
                }),
            },
            GOLDEN_MEMBERSHIP_INTENT_ADD_LEARNER_HEX,
        ),
        (
            MetadataCommand::Attributed {
                attribution: ops(Some("192.0.2.1".parse().unwrap())),
                subject: Box::new(MetadataCommand::MembershipIntent {
                    env: envelope(0x0b),
                    change: MembershipChange::ChangeMembership {
                        voters: vec![1, 2, 3],
                        retain_removed_as_learners: true,
                    },
                }),
            },
            GOLDEN_MEMBERSHIP_INTENT_CHANGE_HEX,
        ),
    ] {
        let encoded = command.encode().unwrap();
        assert_eq!(to_hex(&encoded), golden);
        assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
        assert_eq!(command.feature_level(), MEMBERSHIP_INTENT_FEATURE_LEVEL);
        assert_eq!(MEMBERSHIP_INTENT_FEATURE_LEVEL, 10);
    }
}

#[test]
fn release_as_holder_command_matches_golden_vector() {
    let command = MetadataCommand::ReleaseRangeLeaseAsHolder {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee41").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
        holder_node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
        expected_fencing_epoch: 7,
    };
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_RELEASE_AS_HOLDER_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(
        command.feature_level(),
        9,
        "gated: older voters cannot decode it"
    );
}

#[test]
fn the_positions_commands_match_their_golden_vectors() {
    let env = |last: &str| CommandEnvelope {
        request_id: Uuid::parse_str(&format!("00112233-4455-6677-8899-aabbccddee{last}")).unwrap(),
        issued_at_ms: 0x0102_0304_0506_0708,
    };
    let node =
        |last: &str| Uuid::parse_str(&format!("bbbbbbbb-0000-0000-0000-0000000000{last}")).unwrap();
    let topic_uuid = Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap();
    let range_uuid = Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap();
    let at = |offset, epoch| ConfirmedOffset { offset, epoch };
    let renewal = MetadataCommand::RenewRangeLeaseWithPositions {
        env: env("42"),
        topic_uuid,
        range_uuid,
        holder_node_uuid: node("31"),
        expected_fencing_epoch: 7,
        lease_duration_ms: 15_000,
        holder_log_end: 520,
        mark: at(500, 7),
        followers: vec![
            FollowerPosition {
                node_uuid: node("32"),
                confirmed: at(500, 7),
            },
            FollowerPosition {
                node_uuid: node("33"),
                confirmed: at(320, 5),
            },
        ],
    };
    let accepts = MetadataCommand::AcceptLostRecords {
        env: env("43"),
        topic_uuid,
        range_uuid,
        replica_node_uuid: node("31"),
        operator: "ops".to_owned(),
        accepted_mark: at(500, 7),
    };
    for (command, golden) in [
        (renewal, GOLDEN_RENEW_WITH_POSITIONS_HEX),
        (accepts, GOLDEN_ACCEPT_LOST_RECORDS_HEX),
    ] {
        let encoded = command.encode().unwrap();
        assert_eq!(to_hex(&encoded), golden);
        assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
        assert_eq!(
            command.feature_level(),
            12,
            "gated: older voters cannot decode it"
        );
    }
}

/// A promotion that is recorded with an accepted loss, gated like the command
/// that accepts one.
#[test]
fn a_promotion_report_with_an_accepted_loss_matches_golden_vector() {
    let holder = "bbbbbbbb-0000-0000-0000-000000000031";
    let mut command = golden_report(
        "00112233-4455-6677-8899-aabbccddee0a",
        vec![
            answer(holder, 401, None),
            answer("bbbbbbbb-0000-0000-0000-000000000032", 400, None),
        ],
    );
    if let MetadataCommand::ReportPromotionOutcome {
        outcome: PromotionOutcome::Established { attestation, .. },
        ..
    } = &mut command
    {
        *attestation = Some(PromotionAttestation {
            attestation_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee43").unwrap(),
            replica_node_uuid: Uuid::parse_str(holder).unwrap(),
            operator: "ops".to_owned(),
            attested_at_ms: 0x0102_0304_0506_0708,
            accepted_mark: Some(ConfirmedOffset {
                offset: 500,
                epoch: 6,
            }),
        });
    }
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_REPORT_PROMOTION_ACCEPTED_LOSS_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(command.feature_level(), 12);
}

/// The records of level 12 in a snapshot: read, and written again as the same
/// bytes.
#[test]
fn the_positions_snapshot_payload_is_pinned() {
    let node =
        |last: &str| Uuid::parse_str(&format!("bbbbbbbb-0000-0000-0000-0000000000{last}")).unwrap();
    let topic_uuid = Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap();
    let range_uuid = Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap();
    let golden = from_hex(GOLDEN_POSITIONS_PAYLOAD_HEX);
    let state = MetaStateMachine::decode_snapshot(&golden).unwrap();

    let attestation = state.promotion_attestation(topic_uuid, range_uuid).unwrap();
    assert_eq!(attestation.replica_node_uuid, node("31"));
    assert_eq!(attestation.operator, "ops");
    assert_eq!(
        attestation.accepted_mark,
        Some(ConfirmedOffset {
            offset: 500,
            epoch: 7,
        })
    );

    let record = state
        .range_replica_positions(topic_uuid, range_uuid)
        .unwrap();
    let at = |offset, epoch, confirmed_under| RecordedOffset {
        offset,
        epoch,
        confirmed_under,
    };
    assert_eq!(record.reported_under, 7);
    assert_eq!(record.reported_at_ms, 0x0102_0304_0506_0708);
    assert_eq!(record.mark, at(500, 7, 7));
    assert_eq!(record.position_of(node("31")), Some(&at(500, 7, 7)));
    assert_eq!(record.position_of(node("32")), None);
    assert_eq!(record.position_of(node("33")), Some(&at(320, 4, 5)));

    assert_eq!(state.encode_snapshot().unwrap(), golden);
}

#[test]
fn attest_unproven_promotion_command_matches_golden_vector() {
    let command = MetadataCommand::AttestUnprovenPromotion {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee07").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
        replica_node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
        operator: "ops".to_owned(),
    };
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_ATTEST_UNPROVEN_PROMOTION_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(
        command.feature_level(),
        8,
        "gated: older voters cannot decode it"
    );
}

#[test]
fn set_range_replica_set_command_matches_golden_vector() {
    let command = MetadataCommand::SetRangeReplicaSet {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee05").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
        members: vec![
            Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
            Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000032").unwrap(),
        ],
        expected_generation: 3,
    };
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_SET_RANGE_REPLICA_SET_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(
        command.feature_level(),
        5,
        "gated: older voters cannot decode it"
    );
}

#[test]
fn report_node_version_command_matches_golden_vector() {
    let command = MetadataCommand::ReportNodeVersion {
        env: CommandEnvelope {
            request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee07").unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
        release: "0.8.0".to_owned(),
        max_replica_protocol: 2,
        supported_feature_level: 7,
    };
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_REPORT_NODE_VERSION_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(
        command.feature_level(),
        7,
        "gated: older voters cannot decode it"
    );
}

fn golden_report(request: &str, quorum: Vec<QuorumAnswer>) -> MetadataCommand {
    MetadataCommand::ReportPromotionOutcome {
        env: CommandEnvelope {
            request_id: Uuid::parse_str(request).unwrap(),
            issued_at_ms: 0x0102_0304_0506_0708,
        },
        topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
        range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
        holder_node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
        fencing_epoch: 7,
        outcome: PromotionOutcome::Established {
            boundary_offset: Some(400),
            sealed_prefix_end: None,
            quorum,
            votes: 2,
            required: 2,
            attestation: None,
        },
    }
}

fn answer(node: &str, offset: u64, lineage: Option<AnswerLineage>) -> QuorumAnswer {
    QuorumAnswer {
        node_uuid: Uuid::parse_str(node).unwrap(),
        offset,
        lineage,
    }
}

/// #577: a report written before lineage verdicts existed still decodes -
/// every answer with NO verdict, which readers judge by offset exactly as
/// they always did - re-encodes to the same bytes, and needs only the
/// level that introduced the kind.
#[test]
fn a_promotion_report_without_verdicts_decodes_as_it_was_written() {
    let bytes = from_hex(GOLDEN_REPORT_PROMOTION_V050_HEX);
    let decoded = MetadataCommand::decode(&bytes).unwrap();
    let expected = golden_report(
        "00112233-4455-6677-8899-aabbccddee06",
        vec![
            answer("bbbbbbbb-0000-0000-0000-000000000031", 401, None),
            answer("bbbbbbbb-0000-0000-0000-000000000032", 400, None),
        ],
    );
    assert_eq!(decoded, expected);
    assert_eq!(
        to_hex(&expected.encode().unwrap()),
        GOLDEN_REPORT_PROMOTION_V050_HEX
    );
    assert_eq!(decoded.feature_level(), 2);
}

/// #577: the verdict-carrying report, pinned, and gated at its own level.
#[test]
fn a_promotion_report_with_verdicts_matches_golden_vector() {
    let command = golden_report(
        "00112233-4455-6677-8899-aabbccddee07",
        vec![
            answer(
                "bbbbbbbb-0000-0000-0000-000000000031",
                401,
                Some(AnswerLineage::Agreed),
            ),
            answer(
                "bbbbbbbb-0000-0000-0000-000000000032",
                400,
                Some(AnswerLineage::Reconciled {
                    truncated_records: 2,
                }),
            ),
            answer(
                "bbbbbbbb-0000-0000-0000-000000000033",
                500,
                Some(AnswerLineage::Unknown),
            ),
        ],
    );
    let encoded = command.encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_REPORT_PROMOTION_WITH_LINEAGE_HEX);
    assert_eq!(MetadataCommand::decode(&encoded).unwrap(), command);
    assert_eq!(
        command.feature_level(),
        LINEAGE_VERDICTS_FEATURE_LEVEL,
        "gated: older voters cannot decode it"
    );
}

#[test]
fn split_range_command_matches_golden_vector() {
    let encoded = golden_split_command().encode().unwrap();
    assert_eq!(to_hex(&encoded), GOLDEN_SPLIT_COMMAND_HEX);
    assert_eq!(
        MetadataCommand::decode(&encoded).unwrap(),
        golden_split_command(),
        "the pinned bytes must decode back to the pinned command"
    );
}

/// The snapshot payload after a split (#473): pins the v3 range tag with
/// parents and seal, the children, and the lineage-transition record as the
/// production snapshot path writes them. A replica snapshotted by this build
/// and restored by a later one reads exactly these bytes.
#[test]
fn split_state_snapshot_matches_golden_vector() {
    let mut machine = MetaStateMachine::new();
    machine.apply(1, &golden_command());
    machine.apply(
        2,
        &MetadataCommand::RegisterNode {
            env: CommandEnvelope {
                request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee03").unwrap(),
                issued_at_ms: 0,
            },
            node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
            addr: "n1:9200".to_owned(),
            expected_generation: None,
        },
    );
    machine.apply(
        3,
        &MetadataCommand::GrantRangeLease {
            env: CommandEnvelope {
                request_id: Uuid::parse_str("00112233-4455-6677-8899-aabbccddee01").unwrap(),
                issued_at_ms: 0,
            },
            topic_uuid: Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap(),
            range_uuid: Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap(),
            holder_node_uuid: Uuid::parse_str("bbbbbbbb-0000-0000-0000-000000000031").unwrap(),
            expected_range_generation: 0,
        },
    );
    let split = machine.apply(4, &golden_split_command());
    assert!(
        matches!(split, vtop_meta::MetadataResponse::Ack { .. }),
        "the golden split must land or the vector pins a refusal: {split:?}"
    );
    let payload = machine.encode_snapshot().unwrap();
    assert_eq!(to_hex(&payload), GOLDEN_SPLIT_STATE_PAYLOAD_HEX);
    MetaStateMachine::decode_snapshot(&payload).unwrap();
}

fn golden_entry() -> MetaLogEntry {
    MetaLogEntry {
        term: 2,
        index: 1,
        payload: MetaLogPayload::Normal(golden_command()),
    }
}

#[test]
fn v1_hard_state_file_matches_golden_vector() {
    let (sim, env) = sim_env();
    let mut file = HardStateFile::open_in(&env, "/meta/meta.hardstate").unwrap();
    file.save(HardState {
        term: 3,
        voted_for: Some(MetaNodeId(7)),
        vote_committed: true,
    })
    .unwrap();
    let durable = &sim.snapshot().files[Path::new("/meta/meta.hardstate")];
    assert_eq!(to_hex(durable), GOLDEN_HARD_STATE_HEX);
}

#[test]
fn v1_hard_state_rejects_corruption_trailing_truncation_and_unknown_version() {
    let golden = from_hex(GOLDEN_HARD_STATE_HEX);

    // Every single-byte flip must be rejected, never silently defaulted.
    for byte_index in 0..golden.len() {
        let (_sim, env) = sim_env();
        let mut mutated = golden.clone();
        mutated[byte_index] ^= 0xff;
        write_sim_file(&env, "meta.hardstate", &mutated);
        assert!(
            HardStateFile::open_in(&env, "/meta/meta.hardstate").is_err(),
            "flip at byte {byte_index} was accepted"
        );
    }

    let (_sim, env) = sim_env();
    let mut trailing = golden.clone();
    trailing.push(0);
    write_sim_file(&env, "meta.hardstate", &trailing);
    assert!(HardStateFile::open_in(&env, "/meta/meta.hardstate").is_err());

    let (_sim, env) = sim_env();
    let mut truncated = golden.clone();
    truncated.pop();
    write_sim_file(&env, "meta.hardstate", &truncated);
    assert!(HardStateFile::open_in(&env, "/meta/meta.hardstate").is_err());

    // A future version with a valid checksum must be refused, not guessed at.
    let (_sim, env) = sim_env();
    let mut future = golden.clone();
    future[8..10].copy_from_slice(&2_u16.to_be_bytes());
    let checksum = *blake3::hash(&future[..36]).as_bytes();
    future[36..].copy_from_slice(&checksum);
    write_sim_file(&env, "meta.hardstate", &future);
    assert!(matches!(
        HardStateFile::open_in(&env, "/meta/meta.hardstate"),
        Err(MetaStoreError::UnsupportedVersion { version: 2, .. })
    ));
}

#[test]
fn v1_log_chunk_header_and_entry_frame_match_golden_vectors() {
    assert_eq!(
        to_hex(&golden_entry().encode_frame().unwrap()),
        GOLDEN_ENTRY_FRAME_HEX
    );

    let (sim, env) = sim_env();
    let mut log = MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default()).unwrap();
    log.append(&[golden_entry()]).unwrap();
    let durable = &sim.snapshot().files[Path::new("/meta/log-00000000000000000001.vmlog")];
    assert_eq!(to_hex(&durable[..68]), GOLDEN_CHUNK_HEADER_HEX);
    assert_eq!(
        to_hex(durable),
        format!("{GOLDEN_CHUNK_HEADER_HEX}{GOLDEN_ENTRY_FRAME_HEX}")
    );
}

#[test]
fn v1_log_rejects_corruption_trailing_oversize_unknown_version_and_foreign_cluster() {
    // Two entries so the first frame is provably not the tail.
    let second_entry = MetaLogEntry {
        term: 2,
        index: 2,
        payload: MetaLogPayload::Blank,
    };
    let header = from_hex(GOLDEN_CHUNK_HEADER_HEX);
    let first_frame = from_hex(GOLDEN_ENTRY_FRAME_HEX);
    let second_frame = second_entry.encode_frame().unwrap();
    let mut pristine = header.clone();
    pristine.extend_from_slice(&first_frame);
    pristine.extend_from_slice(&second_frame);
    let chunk_name = "log-00000000000000000001.vmlog";
    let original_entries = [golden_entry(), second_entry.clone()];
    // A flip inside a frame-length field can make the frame claim to run
    // past EOF, which is byte-indistinguishable from a genuine tear; the
    // frozen tail policy then truncates. Everywhere else corruption must be
    // a hard error.
    let length_field_bytes: Vec<usize> = [header.len(), header.len() + first_frame.len()]
        .into_iter()
        .flat_map(|frame_start| frame_start + 8..frame_start + 12)
        .collect();

    for byte_index in 0..pristine.len() {
        let (_sim, env) = sim_env();
        let mut mutated = pristine.clone();
        mutated[byte_index] ^= 0xff;
        write_sim_file(&env, chunk_name, &mutated);
        let opened = MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default());
        let tail_extent = byte_index >= header.len() + first_frame.len();
        match opened {
            Err(_) => {}
            Ok(log) if length_field_bytes.contains(&byte_index) || tail_extent => {
                // Tear-shaped outcome: only a strict prefix of the original
                // entries may survive, byte-identical; corrupted bytes must
                // never be served as valid entries.
                let count = log.entry_count();
                assert!(count < 2, "flip at byte {byte_index} kept both entries");
                let recovered = if count == 0 {
                    Vec::new()
                } else {
                    log.read_range(1, 1 + count as u64).unwrap()
                };
                assert_eq!(recovered, original_entries[..count]);
            }
            Ok(_) => panic!("flip at byte {byte_index} was accepted"),
        }
    }

    // Trailing garbage after the last frame is corruption (a tear always
    // leaves a prefix of a real frame, and 'X' is no such prefix).
    let (_sim, env) = sim_env();
    let mut trailing = pristine.clone();
    trailing.push(b'X');
    write_sim_file(&env, chunk_name, &trailing);
    assert!(matches!(
        MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default()),
        Err(MetaStoreError::Corrupt { .. })
    ));

    // A frame length above the payload bound is rejected outright.
    let (_sim, env) = sim_env();
    let mut oversized = header.clone();
    oversized.extend_from_slice(b"VTOPMLE1");
    oversized.extend_from_slice(&((53 + 512 * 1024 + 1) as u32).to_be_bytes());
    write_sim_file(&env, chunk_name, &oversized);
    assert!(matches!(
        MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default()),
        Err(MetaStoreError::Corrupt { .. })
    ));

    // An unknown header version with a valid checksum is refused by version,
    // even though the file is otherwise pristine.
    let (_sim, env) = sim_env();
    let mut future = header.clone();
    future[8..10].copy_from_slice(&2_u16.to_be_bytes());
    let checksum = *blake3::hash(&future[..36]).as_bytes();
    future[36..].copy_from_slice(&checksum);
    write_sim_file(&env, chunk_name, &future);
    assert!(matches!(
        MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default()),
        Err(MetaStoreError::UnsupportedVersion { version: 2, .. })
    ));

    // A chunk from another cluster must never be adopted.
    let (_sim, env) = sim_env();
    write_sim_file(&env, chunk_name, &pristine);
    assert!(matches!(
        MetaLog::open_in(&env, ROOT, Uuid::from_u128(0xbad), MetaLogConfig::default()),
        Err(MetaStoreError::Corrupt { .. })
    ));

    // An unknown entry kind with a correct checksum is corruption.
    let (_sim, env) = sim_env();
    let mut unknown_kind = header.clone();
    let mut frame = Vec::new();
    frame.extend_from_slice(b"VTOPMLE1");
    frame.extend_from_slice(&53_u32.to_be_bytes());
    frame.extend_from_slice(&2_u64.to_be_bytes());
    frame.extend_from_slice(&1_u64.to_be_bytes());
    frame.push(9);
    frame.extend_from_slice(&0_u32.to_be_bytes());
    let checksum = *blake3::hash(&frame).as_bytes();
    frame.extend_from_slice(&checksum);
    unknown_kind.extend_from_slice(&frame);
    write_sim_file(&env, chunk_name, &unknown_kind);
    assert!(matches!(
        MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default()),
        Err(MetaStoreError::Corrupt { .. })
    ));
}

/// Drive the deterministic command sequence that produces the stage-8b
/// retention records: register node, create topic, grant, seal, verify,
/// commit tier evidence, set the retention policy.
fn retention_machine() -> MetaStateMachine {
    let env = |request: u128| CommandEnvelope {
        request_id: Uuid::from_u128(0x9300_0000_0000 + request),
        issued_at_ms: 0x0102_0304_0506_0708,
    };
    let node = Uuid::parse_str("11111111-2222-4333-8444-555555555555").unwrap();
    let topic = Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap();
    let range = Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap();
    let segment = Uuid::parse_str("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee").unwrap();
    let mut machine = MetaStateMachine::new();
    machine.apply(
        1,
        &MetadataCommand::RegisterNode {
            env: env(1),
            node_uuid: node,
            addr: "n1:9200".to_owned(),
            expected_generation: None,
        },
    );
    machine.apply(
        2,
        &MetadataCommand::CreateTopic {
            env: env(2),
            name: "audit.v1".to_owned(),
            topic_uuid: topic,
            root_range_uuid: range,
        },
    );
    machine.apply(
        3,
        &MetadataCommand::GrantRangeLease {
            env: env(3),
            topic_uuid: topic,
            range_uuid: range,
            holder_node_uuid: node,
            expected_range_generation: 0,
        },
    );
    machine.apply(
        4,
        &MetadataCommand::RegisterSealedSegment {
            env: env(4),
            topic_uuid: topic,
            range_uuid: range,
            segment_uuid: segment,
            segment_generation: 0,
            base_offset: 0,
            next_offset: 128,
            content_root: [0xab; 32],
            sealed_by_epoch: 1,
            expected_range_generation: 1,
        },
    );
    machine.apply(
        5,
        &MetadataCommand::MarkSegmentVerified {
            env: env(5),
            topic_uuid: topic,
            range_uuid: range,
            segment_uuid: segment,
            content_root: [0xab; 32],
            expected_generation: 0,
        },
    );
    machine.apply(
        6,
        &MetadataCommand::CommitTierEvidence {
            env: env(6),
            topic_uuid: topic,
            range_uuid: range,
            segment_uuid: segment,
            expected_segment_generation: 1,
            content_root: [0xab; 32],
            byte_length: 4096,
            backend_id: "s3-native".to_owned(),
            object_uri: "s3://tier/native/audit.v1/segment.segment".to_owned(),
            object_version_id: None,
            manifest_version_id: Some("3sL4kqCJo05qOWBhBqpfOFAdT4dRJVvV".to_owned()),
            manifest_core_digest: [0x5d; 32],
            verification_method: vtop_meta::VerificationMethod::AuthenticatedContentRoot,
            verifier_node_uuid: node,
            fencing_epoch: 1,
            verified_term: 2,
        },
    );
    machine.apply(
        7,
        &MetadataCommand::SetTopicRetentionPolicy {
            env: env(7),
            topic_uuid: topic,
            unarchived_deletion_allowed: false,
            expected_generation: None,
        },
    );
    machine
}

#[test]
fn v1_snapshot_payload_with_retention_records_matches_golden_vector() {
    let payload = retention_machine().encode_snapshot().unwrap();
    assert_eq!(to_hex(&payload), GOLDEN_RETENTION_PAYLOAD_HEX);

    // The pinned bytes decode back to the identical machine (fixed point),
    // and the new value tags are actually present in the vector.
    let decoded = MetaStateMachine::decode_snapshot(&payload).unwrap();
    assert_eq!(decoded.encode_snapshot().unwrap(), payload);
    assert_eq!(decoded, retention_machine());
    let topic = Uuid::parse_str("ffeeddcc-bbaa-9988-7766-554433221100").unwrap();
    let range = Uuid::parse_str("0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0").unwrap();
    let transitions = decoded.range_transitions(topic, range, 0, 8);
    assert_eq!(
        transitions.len(),
        1,
        "the grant at index 3 minted exactly one transition record (#240 item 5)"
    );
    assert_eq!(transitions[0].epoch_to, 1);
    assert!(matches!(
        transitions[0].outcome,
        vtop_meta::TransitionOutcome::Pending
    ));

    // A snapshot written BEFORE transition records existed still decodes,
    // is still a fixed point, and differs from today's fixture by exactly
    // the record the grant now leaves — an older node's snapshot opens
    // under the current binary with nothing invented.
    let before = from_hex(GOLDEN_RETENTION_PAYLOAD_HEX_BEFORE_TRANSITIONS);
    let older = MetaStateMachine::decode_snapshot(&before).unwrap();
    assert_eq!(older.encode_snapshot().unwrap(), before);
    assert_eq!(older.record_count() + 1, decoded.record_count());
    assert!(older.range_transitions(topic, range, 0, 8).is_empty());

    // An unknown verification-method tag inside the tier record must refuse
    // to decode, never default. The method byte immediately follows the
    // 32-byte manifest core digest (0x5d repeated), which appears exactly
    // once in the payload.
    let digest_start = payload
        .windows(32)
        .position(|window| window == [0x5d_u8; 32])
        .expect("manifest core digest present exactly once");
    let method_at = digest_start + 32;
    assert_eq!(payload[method_at], 1);
    let mut mutated = payload.clone();
    mutated[method_at] = 9;
    assert!(MetaStateMachine::decode_snapshot(&mutated).is_err());

    // Trailing bytes are rejected as everywhere else.
    let mut trailing = payload.clone();
    trailing.push(0);
    assert!(MetaStateMachine::decode_snapshot(&trailing).is_err());
}

#[test]
fn v1_snapshot_file_matches_golden_vector() {
    let mut machine = MetaStateMachine::new();
    machine.apply(1, &golden_command());
    let payload = machine.encode_snapshot().unwrap();
    assert_eq!(to_hex(&payload), GOLDEN_STATE_PAYLOAD_HEX);

    let (sim, env) = sim_env();
    let mut snapshots = MetaSnapshots::open_in(&env, ROOT, cluster_id()).unwrap();
    let membership = MetaMembership {
        voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
        learners: vec![(MetaNodeId(4), "n4:9200".to_owned())],
        joint_outgoing: None,
    };
    let meta = snapshots
        .write(1, 2, membership, "golden-snap", &payload, None)
        .unwrap();
    assert_eq!(
        meta.path,
        Path::new(ROOT).join("snapshot-00000000000000000001-00000000000000000002.vmsnap")
    );
    let durable = &sim.snapshot().files[&meta.path];
    assert_eq!(to_hex(durable), GOLDEN_SNAPSHOT_FILE_HEX);
}

#[test]
fn membership_codec_preserves_legacy_bytes_and_joint_quorum() {
    let legacy = MetaMembership {
        voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)],
        learners: vec![(MetaNodeId(4), "n4:9200".to_owned())],
        joint_outgoing: None,
    };
    let legacy_bytes = legacy.encode().unwrap();
    assert_eq!(
        to_hex(&legacy_bytes),
        "00030000000000000001000000000000000200000000000000030001000000000000000400076e343a39323030"
    );
    assert_eq!(MetaMembership::decode(&legacy_bytes).unwrap(), legacy);

    let joint = MetaMembership {
        voters: vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3), MetaNodeId(4)],
        learners: vec![(MetaNodeId(5), String::new())],
        joint_outgoing: Some(vec![MetaNodeId(1), MetaNodeId(2), MetaNodeId(3)]),
    };
    let joint_bytes = joint.encode().unwrap();
    assert_eq!(MetaMembership::decode(&joint_bytes).unwrap(), joint);

    let mut unknown_extension = legacy_bytes;
    unknown_extension.push(2);
    assert!(MetaMembership::decode(&unknown_extension).is_err());
}

#[test]
fn v1_snapshot_rejects_corruption_trailing_oversize_unknown_version_and_mismatches() {
    let golden = from_hex(GOLDEN_SNAPSHOT_FILE_HEX);
    let snapshot_name = "snapshot-00000000000000000001-00000000000000000002.vmsnap";

    // Every single-byte flip fails the trailer checksum (or, inside the
    // trailer, the comparison) and must be rejected at scan time.
    for byte_index in 0..golden.len() {
        let (_sim, env) = sim_env();
        let mut mutated = golden.clone();
        mutated[byte_index] ^= 0xff;
        write_sim_file(&env, snapshot_name, &mutated);
        assert!(
            MetaSnapshots::open_in(&env, ROOT, cluster_id()).is_err(),
            "flip at byte {byte_index} was accepted"
        );
    }

    let (_sim, env) = sim_env();
    let mut trailing = golden.clone();
    trailing.push(0);
    write_sim_file(&env, snapshot_name, &trailing);
    assert!(MetaSnapshots::open_in(&env, ROOT, cluster_id()).is_err());

    // Unknown version with a recomputed trailer is refused by version.
    // v2 is supported (membership LogId); probe with v3.
    let (_sim, env) = sim_env();
    let mut future = golden.clone();
    future[8..10].copy_from_slice(&3_u16.to_be_bytes());
    let body_len = future.len() - 32;
    let checksum = *blake3::hash(&future[..body_len]).as_bytes();
    future[body_len..].copy_from_slice(&checksum);
    write_sim_file(&env, snapshot_name, &future);
    assert!(matches!(
        MetaSnapshots::open_in(&env, ROOT, cluster_id()),
        Err(MetaStoreError::UnsupportedVersion { version: 3, .. })
    ));

    // A membership block length over its bound is rejected even with a
    // valid trailer.
    let (_sim, env) = sim_env();
    let mut oversized = golden.clone();
    oversized[44..48].copy_from_slice(&(65 * 1024_u32).to_be_bytes());
    let body_len = oversized.len() - 32;
    let checksum = *blake3::hash(&oversized[..body_len]).as_bytes();
    oversized[body_len..].copy_from_slice(&checksum);
    write_sim_file(&env, snapshot_name, &oversized);
    assert!(matches!(
        MetaSnapshots::open_in(&env, ROOT, cluster_id()),
        Err(MetaStoreError::Corrupt { .. })
    ));

    // Foreign cluster id.
    let (_sim, env) = sim_env();
    write_sim_file(&env, snapshot_name, &golden);
    assert!(matches!(
        MetaSnapshots::open_in(&env, ROOT, Uuid::from_u128(0xbad)),
        Err(MetaStoreError::Corrupt { .. })
    ));

    // Coverage in the header must match the file name it was published as.
    let (_sim, env) = sim_env();
    write_sim_file(
        &env,
        "snapshot-00000000000000000009-00000000000000000002.vmsnap",
        &golden,
    );
    assert!(matches!(
        MetaSnapshots::open_in(&env, ROOT, cluster_id()),
        Err(MetaStoreError::Corrupt { .. })
    ));
}

/// The `meta_decode` fuzz target's golden seeds (#743): the pinned vectors
/// above, each behind the selector byte the target reads (`0` a command,
/// `3` a snapshot payload, `4` log entry frames). The seeds for every
/// command and response kind are written by `vtop-meta`'s own tests.
fn golden_fuzz_seeds() -> Vec<(&'static str, Vec<u8>)> {
    let with = |selector: u8, hex: &str| {
        let mut bytes = vec![selector];
        bytes.extend_from_slice(&from_hex(hex));
        bytes
    };
    vec![
        (
            "golden-command-set-feature-level",
            with(0, GOLDEN_SET_FEATURE_LEVEL_HEX),
        ),
        (
            "golden-command-set-range-replica-set",
            with(0, GOLDEN_SET_RANGE_REPLICA_SET_HEX),
        ),
        (
            "golden-command-attest-unproven-promotion",
            with(0, GOLDEN_ATTEST_UNPROVEN_PROMOTION_HEX),
        ),
        (
            "golden-command-report-node-version",
            with(0, GOLDEN_REPORT_NODE_VERSION_HEX),
        ),
        (
            "golden-command-report-promotion-v050",
            with(0, GOLDEN_REPORT_PROMOTION_V050_HEX),
        ),
        (
            "golden-command-report-promotion-with-lineage",
            with(0, GOLDEN_REPORT_PROMOTION_WITH_LINEAGE_HEX),
        ),
        (
            "golden-command-split-range",
            with(0, GOLDEN_SPLIT_COMMAND_HEX),
        ),
        (
            "golden-command-attributed-named",
            with(0, GOLDEN_ATTRIBUTED_NAMED_HEX),
        ),
        (
            "golden-command-attributed-node-v4",
            with(0, GOLDEN_ATTRIBUTED_NODE_V4_HEX),
        ),
        (
            "golden-command-release-as-holder",
            with(0, GOLDEN_RELEASE_AS_HOLDER_HEX),
        ),
        (
            "golden-command-membership-intent-add-learner",
            with(0, GOLDEN_MEMBERSHIP_INTENT_ADD_LEARNER_HEX),
        ),
        (
            "golden-command-membership-intent-change",
            with(0, GOLDEN_MEMBERSHIP_INTENT_CHANGE_HEX),
        ),
        ("golden-snapshot-state", with(3, GOLDEN_STATE_PAYLOAD_HEX)),
        (
            "golden-snapshot-split-state",
            with(3, GOLDEN_SPLIT_STATE_PAYLOAD_HEX),
        ),
        (
            "golden-snapshot-retention",
            with(3, GOLDEN_RETENTION_PAYLOAD_HEX),
        ),
        (
            "golden-snapshot-retention-before-transitions",
            with(3, GOLDEN_RETENTION_PAYLOAD_HEX_BEFORE_TRANSITIONS),
        ),
        (
            "golden-command-renew-with-positions",
            with(0, GOLDEN_RENEW_WITH_POSITIONS_HEX),
        ),
        (
            "golden-command-accept-lost-records",
            with(0, GOLDEN_ACCEPT_LOST_RECORDS_HEX),
        ),
        (
            "golden-command-report-promotion-accepted-loss",
            with(0, GOLDEN_REPORT_PROMOTION_ACCEPTED_LOSS_HEX),
        ),
        (
            "golden-snapshot-replica-positions",
            with(3, GOLDEN_POSITIONS_PAYLOAD_HEX),
        ),
        ("golden-frames-entry", with(4, GOLDEN_ENTRY_FRAME_HEX)),
    ]
}

fn golden_fuzz_seed_dir() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/corpus/meta_decode")
}

/// Rewrites the golden seeds. Run on purpose after a format change:
/// `cargo test -p vtop-meta --test codec_golden -- --ignored write_golden_fuzz_seeds`.
#[test]
#[ignore = "writes fuzz/corpus/meta_decode; run on purpose"]
fn write_golden_fuzz_seeds() {
    let dir = golden_fuzz_seed_dir();
    std::fs::create_dir_all(&dir).unwrap();
    for (name, bytes) in golden_fuzz_seeds() {
        std::fs::write(dir.join(format!("{name}.seed")), bytes).unwrap();
    }
}

/// The committed golden seeds are the pinned vectors, and each decodes with
/// the decoder the target gives it, so the fuzzer starts from bytes this
/// build accepts.
#[test]
fn the_committed_golden_fuzz_seeds_are_the_pinned_vectors_and_decode() {
    for (name, bytes) in golden_fuzz_seeds() {
        let path = golden_fuzz_seed_dir().join(format!("{name}.seed"));
        let committed = std::fs::read(&path).unwrap_or_else(|error| {
            panic!("{}: {error}; run write_golden_fuzz_seeds", path.display())
        });
        assert_eq!(
            committed, bytes,
            "{name}: stale; run write_golden_fuzz_seeds"
        );
        let payload = &bytes[1..];
        match bytes[0] {
            0 => {
                MetadataCommand::decode(payload).unwrap_or_else(|error| panic!("{name}: {error}"));
            }
            3 => {
                MetaStateMachine::decode_snapshot(payload)
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
            }
            4 => {
                let (sim, env) = sim_env();
                drop(sim);
                let mut chunk = from_hex(GOLDEN_CHUNK_HEADER_HEX);
                chunk.extend_from_slice(payload);
                write_sim_file(&env, "log-00000000000000000001.vmlog", &chunk);
                let log = MetaLog::open_in(&env, ROOT, cluster_id(), MetaLogConfig::default())
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
                assert_eq!(log.entry_count(), 1, "{name}");
            }
            other => panic!("{name}: selector {other}"),
        }
    }
}
