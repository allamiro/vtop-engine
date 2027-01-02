use super::*;
use vtop_meta::{RangeReplicaPositionsRecord, RecordedOffset};

const ME: Uuid = Uuid::from_u128(1);
const OTHER: Uuid = Uuid::from_u128(2);

fn start(epoch: u64, start_offset: u64) -> EpochStart {
    EpochStart {
        epoch,
        start_offset,
    }
}

/// A mark at 500 of `epoch`, reported under 3, and a boundary at 450. Nobody holds the
/// lease.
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
        published: vec![(2, 450)],
        holder: None,
        live: Ok(None),
        holds: Some(holds),
    }
}

/// The operator sees what the named replica lacks, by the rule it goes by itself,
/// and the command that accepts that and nothing else.
#[test]
fn what_is_lost_is_shown_before_it_can_be_accepted() {
    let history = vec![start(1, 0), start(2, 300)];
    for (epoch, holds, finding, said) in [
        (
            3,
            Ok((420, history.clone())),
            Some("ends_below"),
            "at least 80 acknowledged record(s), from offset 420 to 499, are lost",
        ),
        (
            3,
            Ok((500, history.clone())),
            Some("another_record"),
            "another one before offset 500: of epoch 2, and not of epoch 3",
        ),
        (
            1,
            Ok((500, history.clone())),
            Some("another_epoch"),
            "It leads without this command once every replica answers",
        ),
    ] {
        let shown = shown(epoch, vec![(OTHER, Ok((7, Vec::new()))), (ME, holds)]);
        let text = shown.lines("THE COMMAND").join("\n");
        for part in [
            "mark offset 500",
            "published boundary offset 450 at epoch 2",
            "nobody holds the lease",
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
        assert_eq!(json["holds_now"][0]["finding"], "ends_below");
        assert_eq!(json["holds_now"][1]["finding"], json["replica_finding"]);
        assert_eq!(json["accepted_mark_to_pass"], format!("500@{epoch}"));
        assert!(json["withheld"].is_null());
        assert_eq!(json["loss_accepted"], false);
        assert_eq!(json["published_boundary"], 450);
    }
}

/// A loss is a comparison of what the named replica holds with what was acknowledged. It
/// did not say what it holds, so nothing is known to be lost, and it may hold the mark
/// itself. Who else may have the records is said all the same.
#[test]
fn no_loss_is_offered_while_the_named_replica_does_not_answer() {
    let holds = vec![
        (OTHER, Ok((7, Vec::new()))),
        (ME, Err("refused".to_owned())),
        (Uuid::from_u128(3), Err("refused".to_owned())),
    ];
    let shown = shown(3, holds);
    let text = shown.lines("THE COMMAND").join("\n");
    for part in [
        &format!("{ME} did not say what it holds"),
        "Start it, or run this where it can be reached",
        "00000000-0000-0000-0000-000000000003 did not say what it holds: it may hold the records",
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    assert!(!text.contains("THE COMMAND"), "{text}");
    let json = shown.json();
    assert!(json["accepted_mark_to_pass"].is_null(), "{json}");
    assert!(json["withheld"].is_string(), "{json}");
    assert!(json["replica_finding"].is_null(), "{json}");
}

/// Metadata has no positions of a range right after the raise, if its leader was gone
/// before the first report, and for the child of a split. A replica that did not answer
/// may have the records then as well, and the boundary alone says that some are lost.
#[test]
fn a_replica_without_a_recorded_position_may_hold_the_records_too() {
    let silent = Uuid::from_u128(3);
    let holds = vec![
        (ME, Ok((520, vec![start(3, 0)]))),
        (silent, Err("refused".to_owned())),
    ];
    let mut shown = shown(3, holds);
    shown.recorded.positions = None;
    shown.published = vec![(3, 600)];
    let text = shown.lines("THE COMMAND").join("\n");
    for part in [
        "To accept the loss: THE COMMAND",
        &format!("{silent} did not say what it holds: it may hold the records"),
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    assert_eq!(
        shown.json()["may_hold_the_records"],
        serde_json::json!([silent])
    );
}

/// That no record is lost is said only of a log whose record at the mark was compared by
/// its epoch, where the mark is all that is known to be acknowledged. Not where metadata
/// does not know the epoch: two replicas can reach the mark with other records. Nor where
/// a promotion published a boundary above the mark: the records in between were compared
/// with nothing.
#[test]
fn that_nothing_is_lost_is_said_only_of_a_log_that_was_compared() {
    let of = |epoch: u64, published: Vec<(u64, u64)>, end: u64| {
        let holds = vec![
            (ME, Ok((end, vec![start(1, 0), start(2, 300)]))),
            (OTHER, Ok((end, vec![start(1, 0), start(3, 300)]))),
        ];
        let mut shown = shown(epoch, holds);
        shown.published = published;
        shown
    };
    for (epoch, published, end, is_compared) in [
        (3, vec![(2, 450)], 500, true),
        (0, vec![(2, 450)], 500, false),
        (3, vec![(4, 600)], 600, false),
    ] {
        let shown = of(epoch, published, end);
        let why = shown.withheld().expect("a replica reaches the mark");
        let by_offset = why.contains(&format!("{OTHER} holds the mark by its offset"));
        assert_eq!(by_offset, !is_compared, "{epoch}, {end}: {why}");
        assert_eq!(
            why.contains("is lost"),
            is_compared,
            "{epoch}, {end}: {why}"
        );
    }
}

/// Where one replica holds the mark another one may have more, so those that said nothing
/// are named there as well, to a person and to a script.
#[test]
fn who_did_not_answer_is_said_beside_a_replica_that_holds_the_mark() {
    let silent = Uuid::from_u128(4);
    let holds = vec![
        (ME, Ok((420, vec![start(1, 0)]))),
        (OTHER, Ok((500, vec![start(1, 0), start(3, 300)]))),
        (silent, Err("refused".to_owned())),
    ];
    let shown = shown(3, holds);
    let may_hold = format!("{silent} did not say what it holds: it may hold the records");
    let text = shown.lines("THE COMMAND").join("\n");
    assert!(text.contains(&may_hold), "{may_hold:?} is not in: {text}");
    let json = shown.json();
    assert!(json["withheld"].as_str().unwrap().contains(&may_hold));
    assert_eq!(json["may_hold_the_records"], serde_json::json!([silent]));
}

/// Nobody gives records up without having asked the replicas for them. One that was asked
/// and did not answer, or is not in the file, does not stand in the way: its disk may be
/// the one that is gone. It is named, and so is one that keeps the named replica waiting.
#[test]
fn who_may_hold_the_records_is_said_before_the_loss_is_accepted() {
    let mut nobody = shown(3, Vec::new());
    nobody.holds = None;
    let text = nobody.lines("THE COMMAND").join("\n");
    assert!(
        text.contains("nobody asked the replicas what they hold"),
        "{text}"
    );
    assert!(text.contains("--replicas"), "{text}");
    assert!(!text.contains("THE COMMAND"), "{text}");
    assert!(nobody.json()["accepted_mark_to_pass"].is_null());

    let (silent, absent) = (Uuid::from_u128(3), Uuid::from_u128(4));
    let short = |end| Ok((end, vec![start(1, 0), start(3, 300)]));
    let holds = vec![
        (ME, short(420)),
        (OTHER, short(440)),
        (silent, Err("refused".to_owned())),
    ];
    let mut shown = shown(3, holds);
    let record = shown.recorded.positions.as_mut().unwrap();
    let confirmed = record.mark;
    record.positions = [ME, OTHER, silent, absent]
        .map(|node_uuid| vtop_meta::RecordedPosition {
            node_uuid,
            confirmed,
        })
        .to_vec();
    let text = shown.lines("THE COMMAND").join("\n");
    for part in [
        &format!("{silent} did not say what it holds: it may hold the records"),
        &format!("{absent} is not in the --replicas file: it may hold the records"),
        &format!("{OTHER} ends at offset 440, above {ME}. While it answers, {ME} leads only if"),
        "To accept the loss: THE COMMAND",
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    assert_eq!(
        shown.json()["may_hold_the_records"],
        serde_json::json!([silent, absent])
    );
}

/// A replica that reaches the mark and may have other records below it, or another name
/// for the one before it, leads under a plain attestation. So no loss has to be accepted
/// for it, and its line says so. One that is known to lack the record is none of them.
#[test]
fn a_replica_that_may_have_the_records_needs_no_accepted_loss() {
    let enough = "`vtopctl node promote-unproven` is enough for it. That accepts no loss up to \
                  offset 500";
    for (epoch, published, is_enough) in [
        (1, vec![(2, 450)], true),
        // The mark is an offset only, and a promotion was not followed.
        (0, vec![(4, 450)], true),
        (3, vec![(2, 450)], false),
    ] {
        let holds = vec![
            (ME, Ok((420, vec![start(1, 0)]))),
            (OTHER, Ok((500, vec![start(1, 0), start(2, 300)]))),
        ];
        let mut shown = shown(epoch, holds);
        shown.published = published;
        let text = shown.lines("THE COMMAND").join("\n");
        assert_eq!(text.contains(enough), is_enough, "{epoch}: {text}");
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

/// From where on the records of a log may be others than the acknowledged ones, by each
/// thing that tells. The log has epoch 1 up to 300 and epoch 2 behind it.
#[test]
fn what_tells_that_a_log_parted_from_the_acknowledged_one() {
    let mine = vec![start(1, 0), start(2, 300)];
    let of = |end, mark_epoch, published: Vec<(u64, u64)>, theirs: Vec<EpochStart>| {
        let holds = vec![(ME, Ok((end, mine.clone()))), (OTHER, Ok((490, theirs)))];
        let mut shown = shown(mark_epoch, holds);
        shown.published = published;
        shown.judged(ME).unwrap().may_differ_from
    };
    // A promotion that it did not follow. The one of its own newest epoch is none.
    assert_eq!(of(480, 3, vec![(2, 300), (3, 450)], vec![]), Some(450));
    assert_eq!(
        of(480, 3, vec![(3, 450), (4, 320), (5, 470)], vec![]),
        Some(320)
    );
    assert_eq!(of(480, 3, vec![(3, 480)], vec![]), None);
    // Another replica has records of a newer epoch there. Older ones prove nothing.
    assert_eq!(
        of(480, 3, vec![], vec![start(1, 0), start(3, 200)]),
        Some(200)
    );
    assert_eq!(of(480, 3, vec![], vec![start(1, 0), start(2, 350)]), None);
    assert_eq!(of(480, 3, vec![], vec![start(1, 0), start(3, 480)]), None);
    // The record at the mark is of another epoch. An older one than its own shows that
    // none of its records of epoch 2 is right.
    assert_eq!(of(500, 3, vec![], vec![]), Some(499));
    assert_eq!(of(500, 1, vec![], vec![]), Some(300));
    // It was compared up to the mark by its epoch, so only what is above can differ.
    assert_eq!(of(520, 2, vec![(3, 450)], vec![]), Some(500));
    assert_eq!(of(500, 2, vec![(3, 450)], vec![]), None);
}

/// A replica says less than it has while it keeps records apart that the last candidate
/// did not have. Its history shows that, so it is not taken for one that lacks them.
#[test]
fn records_that_a_replica_keeps_in_dispute_are_seen() {
    let keeps = Ok((420, vec![start(1, 0), start(3, 300), start(4, 500)]));
    let short = Ok((420, vec![start(1, 0), start(3, 300)]));
    let shown = shown(3, vec![(ME, short), (OTHER, keeps)]);
    let text = shown.lines("THE COMMAND").join("\n");
    for part in [
        "up to offset 420 now, newest epoch 4. Its disk has more, up to offset 500",
        &format!("{OTHER} holds the mark"),
    ] {
        assert!(text.contains(part), "{part:?} is not in: {text}");
    }
    let holds = &shown.json()["holds_now"];
    assert_eq!(
        (&holds[0]["offset"], &holds[0]["offset_on_disk"]),
        (&420.into(), &420.into())
    );
    assert_eq!(
        (&holds[1]["offset"], &holds[1]["offset_on_disk"]),
        (&420.into(), &500.into())
    );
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
        let why = json["withheld"].as_str().unwrap();
        assert!(why.contains(&named), "{why}");
    }
    // By its offset alone it may be the one as well, and an attestation is enough for it.
    let shown = shown(3, vec![(ME, short()), (OTHER, Ok((500, Vec::new())))]);
    let why = shown.withheld().unwrap();
    assert!(
        why.contains(&format!("{OTHER} holds the mark by its offset")),
        "{why}"
    );
    assert!(why.contains("vtopctl node promote-unproven"), "{why}");
    // Its offset does not show that nothing is lost.
    assert!(!why.contains("is lost"), "{why}");
}

/// A range that is led loses nothing, and the acceptance would be left for a later
/// failure. A lease that ran out, or a holder that was never promoted, is shown and
/// stops nobody.
#[test]
fn no_loss_is_offered_while_somebody_leads() {
    let short = || Ok((420, vec![start(1, 0), start(3, 300)]));
    for (is_live, was_promoted, said, is_withheld) in [
        (true, true, "holds the lease of epoch 7, and leads", true),
        (
            true,
            true,
            "leads the range at epoch 7, so there is no loss to accept",
            true,
        ),
        (
            true,
            false,
            "holds the lease of epoch 7, and was not promoted yet",
            false,
        ),
        (
            false,
            true,
            "holds the lease of epoch 7, which has run out",
            false,
        ),
    ] {
        let mut shown = shown(3, vec![(ME, short())]);
        shown.holder = Some(Holder {
            lease: AdminLeaseView {
                holder_node_uuid: OTHER,
                fencing_epoch: 7,
                expires_at_ms: Some(1_750_000_000_000),
            },
            is_live,
            read_at_ms: 1_749_999_990_500,
            was_promoted,
        });
        let text = shown.lines("THE COMMAND").join("\n");
        assert!(text.contains(&format!("{OTHER} {said}")), "{text}");
        assert_eq!(!text.contains("THE COMMAND"), is_withheld, "{text}");
        assert_eq!(shown.json()["lease"]["live"], is_live);
        let until = "Its lease runs until 2025-06-15T15:06:40Z, 10 s from now by the clock of \
                     this machine. If that node is gone, run this again after that";
        assert_eq!(text.contains(until), is_withheld, "{text}");

        shown.holder.as_mut().unwrap().lease.expires_at_ms = None;
        let text = shown.lines("THE COMMAND").join("\n");
        let release = "Its lease has no end. If that node is gone, release the lease first";
        assert_eq!(text.contains(release), is_withheld, "{text}");
    }
}

/// Without an answer of the named replica there is nothing to decide on, and nothing to
/// accept where nothing was acknowledged.
#[test]
fn no_loss_is_offered_for_a_replica_that_is_not_named_or_a_range_without_records() {
    let other = shown(3, vec![(OTHER, Ok((7, Vec::new())))]);
    let why = other.withheld().unwrap();
    assert!(
        why.contains("not one of the replicas in the --replicas file"),
        "{why}"
    );
    let mut empty = shown(3, vec![(ME, Ok((0, Vec::new())))]);
    empty.recorded.positions = None;
    empty.published = Vec::new();
    let why = empty.withheld().unwrap();
    assert!(why.contains("no acknowledged record"), "{why}");
}

fn stated(id: u128, replica: Uuid, accepted_mark: Option<ConfirmedOffset>) -> PromotionAttestation {
    PromotionAttestation {
        attestation_id: Uuid::from_u128(id),
        replica_node_uuid: replica,
        operator: "oncall".to_owned(),
        attested_at_ms: 5,
        accepted_mark,
    }
}

/// What was accepted and not used yet is in the preview. Metadata answers a request id
/// that it knows without a look at the command, so a changed one is stopped here.
#[test]
fn an_earlier_acceptance_is_shown_and_its_id_is_not_used_for_another() {
    let mark = parse_mark("500@3").unwrap();
    let mut shown = shown(3, vec![(ME, Ok((7, Vec::new())))]);
    for (live, said) in [
        (
            Ok(Some(stated(9, OTHER, Some(mark)))),
            "an accepted loss up to 500@3 is recorded for",
        ),
        (
            Ok(Some(stated(9, OTHER, None))),
            "a plain attestation, which accepts no loss, is",
        ),
        (
            Err("closed".to_owned()),
            "whether a loss was accepted is not known: closed",
        ),
    ] {
        shown.live = live;
        let text = shown.lines("THE COMMAND").join("\n");
        assert!(text.contains(said), "{said:?} is not in: {text}");
    }

    let id = Uuid::from_u128(9);
    let used = AdminTransitionView {
        epoch_from: 3,
        epoch_to: 4,
        holder_from: None,
        holder_to: ME,
        grant: vtop_meta::GrantKind::Election,
        granted_at_ms: 1,
        granted_apply_index: 1,
        outcome: TransitionOutcome::Reported {
            outcome: PromotionOutcome::Established {
                boundary_offset: Some(7),
                sealed_prefix_end: None,
                quorum: Vec::new(),
                votes: 2,
                required: 2,
                attestation: Some(stated(9, ME, Some(mark))),
            },
            reported_at_ms: 2,
            reported_apply_index: 2,
        },
        mac: None,
    };
    let live = stated(9, ME, Some(mark));
    assert_eq!(earlier(id, ME, mark, None, &[]), Ok(Earlier::None));
    assert_eq!(
        earlier(Uuid::from_u128(8), ME, mark, Some(&live), &[]),
        Ok(Earlier::None)
    );
    assert_eq!(earlier(id, ME, mark, Some(&live), &[]), Ok(Earlier::Live));
    let chain = [used];
    assert_eq!(earlier(id, ME, mark, None, &chain), Ok(Earlier::UsedAt(4)));
    let more = parse_mark("510@3").unwrap();
    for (replica, mark) in [(OTHER, mark), (ME, more)] {
        for (live, chain) in [(Some(&live), &[][..]), (None, &chain[..])] {
            let refused = earlier(id, replica, mark, live, chain).unwrap_err();
            assert!(
                refused.contains("a loss up to 500@3 was accepted"),
                "{refused}"
            );
            assert!(refused.contains("to get a new id"), "{refused}");
        }
    }
}

/// The command can be copied into a shell whatever the path is.
#[test]
fn a_path_is_quoted_for_a_shell() {
    for (path, expected) in [
        ("/etc/vtop/meta-1.yaml", "/etc/vtop/meta-1.yaml"),
        ("/etc/my files/$x.yaml", "'/etc/my files/$x.yaml'"),
        ("it's.yaml", r"'it'\''s.yaml'"),
    ] {
        assert_eq!(quoted(Path::new(path)), expected);
    }
}

/// The boundary of a promotion can be above the mark, and binds as well. So it is what
/// the operator accepts then. Without a mark there is still the boundary, and below the
/// level there is nothing to accept.
#[test]
fn a_published_boundary_counts_without_a_mark_and_the_level_is_named() {
    let mut above = shown(3, vec![(ME, Ok((520, vec![start(3, 0)])))]);
    above.published = vec![(3, 600), (4, 600)];
    assert_eq!(mark_text(above.mark()), "600@3");
    let text = above.lines("again").join("\n");
    assert!(text.contains("from offset 520 to 599, are lost"), "{text}");

    above.recorded.positions = None;
    assert_eq!(mark_text(above.mark()), "600@3");
    assert_eq!(above.json()["accepted_mark_to_pass"], "600@3");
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
