use super::*;
use vtop_meta::{RangeReplicaPositionsRecord, RecordedOffset};

const ME: Uuid = Uuid::from_u128(1);
const OTHER: Uuid = Uuid::from_u128(2);

fn start(epoch: u64, start_offset: u64) -> ReplicaEpochStart {
    ReplicaEpochStart {
        epoch,
        start_offset,
    }
}

/// A mark at 500 of `epoch`, reported under 3, and a boundary at 450.
fn shown(epoch: u64, holds: Vec<(Uuid, Holds)>) -> Shown {
    Shown {
        named: Named {
            topic: Uuid::from_u128(0x70),
            range: Uuid::from_u128(0x71),
            replica: ME,
        },
        recorded: AdminReadRangeReplicaPositionsResponse {
            range_found: true,
            feature_level: vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL,
            positions: Some(RangeReplicaPositionsRecord {
                reported_under: 3,
                reported_at_ms: 1_000,
                mark: RecordedOffset {
                    offset: 500,
                    epoch,
                    confirmed_under: 3,
                },
                positions: Vec::new(),
            }),
            read_at_applied_index: 9,
        },
        published: Some((2, 450)),
        holds,
    }
}

/// The operator sees what the named replica lacks, by the rule it goes by itself,
/// and the command that accepts that and nothing else.
#[test]
fn what_is_lost_is_shown_before_it_can_be_accepted() {
    let history = vec![start(1, 0), start(2, 300)];
    for (epoch, holds, finding, said) in [
        (3, None, None, "did not say what it holds"),
        (
            3,
            Some(Err("refused".to_owned())),
            None,
            "did not say what it holds",
        ),
        (
            3,
            Some(Ok((420, history.clone()))),
            Some("ends_below"),
            "80 acknowledged record(s), from offset 420 to 499, are lost",
        ),
        (
            3,
            Some(Ok((500, history.clone()))),
            Some("another_record"),
            "another one before offset 500: of epoch 2, and not of epoch 3",
        ),
        (
            1,
            Some(Ok((500, history.clone()))),
            Some("another_epoch"),
            "It leads without this command once every replica answers",
        ),
        (
            2,
            Some(Ok((500, history.clone()))),
            Some("holds_the_mark"),
            "nothing says that it lacks an acknowledged record",
        ),
    ] {
        let mut asked = vec![(OTHER, Ok((7, Vec::new())))];
        asked.extend(holds.map(|holds| (ME, holds)));
        let shown = shown(epoch, asked);
        let text = shown.lines("THE COMMAND").join("\n");
        for part in [
            "mark offset 500",
            "published boundary offset 450 at epoch 2",
            "holds records up to offset 7 now, no epoch history",
            said,
            "copy every replica's data directory aside",
            "Delete no file",
            "To accept the loss: THE COMMAND",
            "nothing was recorded",
        ] {
            assert!(text.contains(part), "{part:?} is not in: {text}");
        }
        let json = shown.json();
        assert_eq!(json["replica_finding"], serde_json::json!(finding));
        assert_eq!(json["accepted_mark_to_pass"], format!("500@{epoch}"));
        assert_eq!(json["loss_accepted"], false);
        assert_eq!(json["published_boundary"], 450);
    }
}

/// A log can have parted from the acknowledged one before it ends. Node 1 led epoch 2
/// up to 480 and got nothing above 300 to anybody. Epoch 3 began there, and its records
/// were acknowledged up to 500. Node 2 followed it, up to 400. So node 1 has the longer
/// log and lacks more: what ends it is not all that it lacks, and the operator has to
/// see that before choosing it.
#[test]
fn a_log_that_parted_from_the_acknowledged_one_lacks_more_than_its_end_says() {
    let parted = Ok((480, vec![start(1, 0), start(2, 100), start(3, 480)]));
    let followed = Ok((400, vec![start(1, 0), start(2, 100), start(3, 300)]));
    let shown = shown(3, vec![(ME, parted), (OTHER, followed)]);
    let text = shown.lines("THE COMMAND").join("\n");
    for part in [
        "at least 20 acknowledged record(s)",
        "from offset 300 on may be others",
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
}

/// Nobody gives records up that a replica still has. The one that holds the mark is
/// named, whichever one the operator chose, and there is no command to copy.
#[test]
fn no_loss_is_offered_while_a_replica_holds_the_mark() {
    let whole = || Ok((500, vec![start(1, 0), start(3, 300)]));
    let short = || Ok((420, vec![start(1, 0), start(3, 300)]));
    for (mine, theirs, holder) in [(short(), whole(), OTHER), (whole(), short(), ME)] {
        let shown = shown(3, vec![(ME, mine), (OTHER, theirs)]);
        let text = shown.lines("THE COMMAND").join("\n");
        assert!(!text.contains("THE COMMAND"), "{text}");
        let named = format!("{holder} holds the mark");
        assert!(text.contains(&named), "{named:?} is not in: {text}");
        assert!(text.contains("nothing was recorded"), "{text}");
        let json = shown.json();
        assert!(json["accepted_mark_to_pass"].is_null(), "{json}");
    }
}

/// The boundary of a promotion can be above the mark, and binds as well. Without a
/// mark there is still the boundary, and below the level there is nothing to accept.
#[test]
fn a_published_boundary_counts_without_a_mark_and_the_level_is_named() {
    let mut above = shown(3, vec![(ME, Ok((520, vec![start(3, 0)])))]);
    above.published = Some((3, 600));
    let text = above.lines("again").join("\n");
    assert!(text.contains("from offset 520 to 599, are lost"), "{text}");

    above.recorded.positions = None;
    assert_eq!(mark_text(above.mark()), "0@0");
    let text = above.lines("again").join("\n");
    assert!(text.contains("from offset 520 to 599, are lost"), "{text}");
    assert!(text.contains("To accept the loss: again"), "{text}");

    above.recorded.feature_level = vtop_meta::REPLICA_POSITIONS_FEATURE_LEVEL - 1;
    let text = above.lines("again").join("\n");
    assert!(
        text.contains("no loss can be accepted below metadata feature level 12"),
        "{text}"
    );
    assert!(!text.contains("again"), "{text}");
    assert!(above.json()["accepted_mark_to_pass"].is_null());
}

/// Nothing is sent without both: that records are lost, and which.
#[test]
fn a_loss_is_accepted_by_both_flags_or_not_at_all() {
    let mark = parse_mark("500@3").unwrap();
    assert_eq!((mark.offset, mark.epoch), (500, 3));
    assert_eq!(accepted(None, false), Ok(None));
    assert_eq!(accepted(Some(mark), true), Ok(Some(mark)));
    let refused = accepted(Some(mark), false).unwrap_err();
    assert!(refused.contains("--i-accept-data-loss"), "{refused}");
    let refused = accepted(None, true).unwrap_err();
    assert!(refused.contains("--accepted-mark"), "{refused}");
    for wrong in ["500", "500@", "@3", "500@3@1", "500@x", ""] {
        assert!(parse_mark(wrong).is_err(), "{wrong:?}");
    }
}
