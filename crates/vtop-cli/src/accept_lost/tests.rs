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
        took_part: Vec::new(),
        replica_set: Ok(Vec::new()),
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

/// So may one that took part in a promotion once, and one of the replica set. Each is
/// named once. If the set cannot be read, that is said.
#[test]
fn everyone_who_ever_had_a_part_may_hold_the_records() {
    let [asked, led, member] = [3, 4, 5].map(Uuid::from_u128);
    let holds = vec![
        (ME, Ok((420, vec![start(3, 0)]))),
        (OTHER, Ok((410, vec![start(3, 0)]))),
        (asked, Err("refused".to_owned())),
    ];
    let mut shown = shown(3, holds);
    shown.took_part = vec![ME, OTHER, led, member, asked];
    shown.replica_set = Ok(vec![ME, member]);
    let json = shown.json();
    let may_hold = serde_json::json!([asked, member, led]);
    assert_eq!(json["may_hold_the_records"], may_hold);
    assert!(json["replica_set_error"].is_null());
    let text = shown.lines("THE COMMAND").join("\n");
    assert!(text.contains("THE COMMAND"), "{text}");
    for node in [member, led] {
        let said = format!("{node} is not in the --replicas file: it may hold the records");
        assert_eq!(text.matches(&said).count(), 1, "{said:?} in: {text}");
    }
    shown.replica_set = Err("closed".to_owned());
    assert_eq!(shown.json()["replica_set_error"], "closed");
    let text = shown.lines("THE COMMAND").join("\n");
    assert!(
        text.contains("the replica set of the range could not be read: closed"),
        "{text}"
    );
}

/// Those that took part in a promotion are its holder and the ones that answered it. A
/// grant that came to nothing has neither.
#[test]
fn who_took_part_is_read_from_the_promotions() {
    let answer = |node_uuid| vtop_meta::QuorumAnswer {
        node_uuid,
        offset: 7,
        lineage: None,
    };
    let view = |holder_to, outcome| AdminTransitionView {
        epoch_from: 3,
        epoch_to: 4,
        holder_from: None,
        holder_to,
        grant: vtop_meta::GrantKind::Election,
        granted_at_ms: 1,
        granted_apply_index: 1,
        outcome,
        mac: None,
    };
    let led = TransitionOutcome::Reported {
        outcome: PromotionOutcome::Established {
            boundary_offset: Some(7),
            sealed_prefix_end: None,
            quorum: vec![answer(OTHER), answer(Uuid::from_u128(3))],
            votes: 2,
            required: 2,
            attestation: None,
        },
        reported_at_ms: 1,
        reported_apply_index: 1,
    };
    let chain = [
        view(Uuid::from_u128(9), TransitionOutcome::Pending),
        view(ME, led.clone()),
        view(OTHER, led),
    ];
    assert_eq!(took_part(&chain), [ME, OTHER, Uuid::from_u128(3)]);
}

/// Up to a boundary a majority held the records, and nobody knows whether a producer
/// was told so. Up to a mark that a leader reported one was.
#[test]
fn records_up_to_a_boundary_alone_may_not_have_been_acknowledged() {
    let holds = vec![(ME, Ok((420, vec![start(3, 0)])))];
    let mut shown = shown(3, holds);
    shown.published = vec![(3, 600)];
    for is_reported in [true, false] {
        if !is_reported {
            shown.recorded.positions = None;
        }
        let text = shown.lines("THE COMMAND").join("\n");
        let said = "at least 180 record(s) that were acknowledged, or could have been, from \
                    offset 420 to 599, are lost";
        assert!(text.contains(said), "{said:?} is not in: {text}");
    }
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
        // The replicas go by the same: they use no acceptance while it answers.
        let unused = format!("While it answers, no loss that is accepted for {ME} is used");
        assert_eq!(text.contains(&unused), is_enough, "{epoch}: {text}");
    }
}

/// The history of the other replica begins after the mark, so it does not show which
/// record it has there, and none of the replicas uses an accepted loss while it answers.
/// One that ends below the mark is only longer than the named one.
#[test]
fn a_replica_that_keeps_an_acceptance_from_being_used_is_named() {
    let unused = format!("While it answers, no loss that is accepted for {ME} is used");
    let longer = format!("While it answers, {ME} leads only if a majority");
    for (end, is_kept) in [(520, true), (499, false)] {
        let holds = vec![
            (ME, Ok((420, vec![start(1, 0)]))),
            (OTHER, Ok((end, vec![start(4, 500)]))),
        ];
        let mut shown = shown(3, holds);
        shown.published = Vec::new();
        if !is_kept {
            shown.holds.as_mut().unwrap()[1].1 = Ok((end, vec![start(1, 0)]));
        }
        let text = shown.lines("THE COMMAND").join("\n");
        assert_eq!(text.contains(&unused), is_kept, "{text}");
        assert_eq!(text.contains(&longer), !is_kept, "{text}");
        assert!(text.contains("To accept the loss: THE COMMAND"), "{text}");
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

/// The printed command is the whole one. It asks the same replicas for as long, and it
/// names the statement that it takes the place of.
#[test]
fn the_printed_command_is_the_one_that_was_made() {
    let mut shown = shown(3, vec![(ME, Ok((420, vec![start(3, 0)])))]);
    let (config, replicas) = (Path::new("meta.yaml"), Path::new("the replicas.yaml"));
    let printed = shown.again(config, Some(replicas), 5);
    let whole = format!(
        "vtopctl node accept-lost-records --meta-config meta.yaml --topic {} --range {} --replica \
         {ME} --replicas 'the replicas.yaml' --accepted-mark 500@3 --i-accept-data-loss",
        shown.named.topic, shown.named.range
    );
    assert_eq!(printed, whole);
    let printed = shown.again(config, Some(replicas), 90);
    assert!(printed.contains(" --timeout-seconds 90 "), "{printed}");
    shown.live = Ok(Some(attested(9, OTHER, None)));
    let printed = shown.again(config, Some(replicas), 5);
    let replaces = Uuid::from_u128(9);
    assert!(
        printed.contains(&format!(" --replaces {replaces} ")),
        "{printed}"
    );
    assert_eq!(shown.json()["replaces_to_pass"], replaces.to_string());
}

/// What somebody else stated is not replaced without a word, and neither is what could
/// not be read.
#[test]
fn a_statement_is_replaced_only_if_it_is_named() {
    let mark = parse_mark("500@3").unwrap();
    let theirs = Uuid::from_u128(9);
    for accepted in [None, Some(mark)] {
        let live = Ok(Some(attested(9, OTHER, accepted)));
        assert_eq!(is_replaced_unseen(&live, Some(theirs)), None);
        for wrong in [None, Some(Uuid::from_u128(8))] {
            let why = is_replaced_unseen(&live, wrong).expect("it is not named");
            for part in [
                &format!("--replaces {theirs}"),
                "oncall",
                &OTHER.to_string(),
            ] {
                assert!(why.contains(part), "{part:?} is not in: {why}");
            }
        }
    }
    let unread = Err("closed".to_owned());
    for named in [None, Some(theirs)] {
        let why = is_replaced_unseen(&unread, named).expect("nobody knows");
        assert!(why.contains("could not be read: closed"), "{why}");
    }
    // The one that was shown has been used since, and nothing is replaced.
    assert_eq!(is_replaced_unseen(&Ok(None), Some(theirs)), None);
    assert_eq!(is_replaced_unseen(&Ok(None), None), None);
}

/// A lease that goes on is one that is renewed, and then the clock is wrong. A newer
/// epoch is an election, and says nothing about a clock.
#[test]
fn a_renewal_and_an_election_are_told_apart() {
    let lease = |holder_node_uuid, fencing_epoch, expires_at_ms| AdminLeaseView {
        holder_node_uuid,
        fencing_epoch,
        expires_at_ms,
    };
    let was = lease(OTHER, 7, Some(1_000));
    assert_eq!(what_became_of(&was, &was), None);
    let renewed = what_became_of(&was, &lease(OTHER, 7, Some(2_000))).unwrap();
    assert!(renewed.contains("the clock of this machine is ahead"));
    assert!(renewed.contains(&format!("{OTHER} holds epoch 7")));
    for holder in [ME, OTHER] {
        let elected = what_became_of(&was, &lease(holder, 8, Some(2_000))).unwrap();
        let said = format!("{holder} was granted epoch 8 meanwhile");
        assert!(elected.contains(&said), "{elected}");
        assert!(!elected.contains("clock"), "{elected}");
    }
    let held = what_became_of(&was, &lease(OTHER, 7, None)).unwrap();
    assert!(!held.contains("clock"), "{held}");
}

/// A script sees what could not be read, and until when the lease runs.
#[test]
fn a_script_sees_what_is_not_known() {
    let mut shown = shown(3, vec![(ME, Ok((420, vec![start(3, 0)])))]);
    assert!(shown.json()["live_attestation_error"].is_null());
    shown.live = Err("closed".to_owned());
    shown.holder = Some(Holder {
        lease: AdminLeaseView {
            holder_node_uuid: OTHER,
            fencing_epoch: 7,
            expires_at_ms: Some(1_750_000_000_000),
        },
        is_live: false,
        read_at_ms: 1_750_000_000_001,
        was_promoted: true,
    });
    let json = shown.json();
    assert!(json["live_attestation"].is_null());
    assert_eq!(json["live_attestation_error"], "closed");
    assert_eq!(json["lease"]["expires_at_ms"], 1_750_000_000_000_i64);
}

/// Metadata answers an id that it knows as the first time. So a refusal under one that
/// was given may be an old one. Another error says what it is about by itself.
#[test]
fn a_refusal_under_a_given_id_may_be_an_old_one() {
    let id = Uuid::from_u128(9);
    let rejected = crate::meta_tools::REJECTED;
    let said = explain_refusal(rejected, Some(id));
    assert!(said.contains(&id.to_string()), "{said}");
    assert!(
        said.contains("Leave --request-id out to ask anew"),
        "{said}"
    );
    assert_eq!(explain_refusal(rejected, None), rejected);
    assert_eq!(explain_refusal("closed", Some(id)), "closed");
}

fn attested(
    id: u128,
    replica: Uuid,
    accepted_mark: Option<ConfirmedOffset>,
) -> PromotionAttestation {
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
            Ok(Some(attested(9, OTHER, Some(mark)))),
            "an accepted loss up to 500@3 is recorded for",
        ),
        (
            Ok(Some(attested(9, OTHER, None))),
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
                attestation: Some(attested(9, ME, Some(mark))),
            },
            reported_at_ms: 2,
            reported_apply_index: 2,
        },
        mac: None,
    };
    let live = attested(9, ME, Some(mark));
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
