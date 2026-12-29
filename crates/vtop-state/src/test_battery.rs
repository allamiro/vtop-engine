//! Backend-agnostic behavioural contract for any [`StateStore`].
//!
//! This is the single battery of assertions every backend must pass. SQLite runs
//! it today; the Postgres backend (Phase 3) runs the *same* functions, so the
//! two cannot diverge on the invariant or the CRUD semantics. Because the guard
//! that forbids committing before VERIFIED lives once in
//! [`vtop_core::state_machine`], the battery is really checking that a backend
//! routes its transitions through that guard rather than inventing its own.
//!
//! Available to in-crate tests (`cfg(test)`) and, for cross-crate use such as a
//! Postgres integration test, behind the `test-support` feature.
//!
//! [`run_all`] assumes it is handed a FRESH, empty store; each check uses
//! uniquely-prefixed `batch_id`s so they remain independent on a shared store.

use crate::path_walk::PathWalk;
use crate::store::CommittedLimits;
use crate::{
    BatchFilter, BatchPatch, BatchRecord, CommittedCursor, CommittedKafkaOffset, CommittedOver,
    Newest, StateStore, VerificationClass,
};
use vtop_core::errors::VtopError;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType, TelemetryFormat};

/// A minimal valid record in the initial `Batching` state, with a Kafka marker.
pub fn sample_record(id: &str) -> BatchRecord {
    let now = chrono::Utc::now().to_rfc3339();
    let marker = ProgressMarker::Kafka {
        topic: "app_events".into(),
        partition: 0,
        start_offset: 0,
        end_offset: 10,
        consumer_group: "vtop-engine".into(),
        topic_id: None,
    };
    BatchRecord {
        batch_id: id.into(),
        tenant: "default".into(),
        source_type: SourceType::Kafka,
        source_name: "app_events".into(),
        format: TelemetryFormat::Cef,
        state: BatchState::Batching,
        progress_start: marker.clone(),
        progress_end: marker,
        object_uri: None,
        manifest_uri: None,
        object_sha256: None,
        manifest_sha256: None,
        manifest_version_id: None,
        object_size_bytes: None,
        verification_class: None,
        sealed_at: None,
        record_count: None,
        error_message: None,
        owner: None,
        lease_expires_at: None,
        created_at: now.clone(),
        updated_at: now,
        resume: None,
    }
}

/// The full legal path from first save to committed.
const LEGAL_WALK: [BatchState; 7] = [
    BatchState::Sealed,
    BatchState::Compressed,
    BatchState::Checksummed,
    BatchState::ObjectUploaded,
    BatchState::ManifestUploaded,
    BatchState::Verified,
    BatchState::SourceCommitted,
];

/// Run every contract check against a FRESH, empty store. Panics (via
/// `assert!`) on any violation, so call it from a `#[tokio::test]`.
pub async fn run_all(store: &dyn StateStore) {
    empty_store_is_empty(store).await;
    save_and_reload(store).await;
    duplicate_save_is_rejected(store).await;
    insert_refuses_any_state_but_batching(store).await;
    get_missing_returns_none(store).await;
    rejects_commit_before_verified(store).await;
    full_legal_walk_commits(store).await;
    mark_failed_from_any_state(store).await;
    lists_incomplete_and_failed(store).await;
    max_committed_end_bytes_aggregates_in_store(store).await;
    committed_cursors_never_mix_the_offsets_of_two_files(store).await;
    committed_cursors_carry_the_newest_rows_content_fingerprint(store).await;
    committed_cursors_tell_a_read_beside_a_failed_window(store).await;
    committed_cursors_carry_the_newest_rows_prefix_digest(store).await;
    a_row_below_the_position_carries_where_its_file_resumes(store).await;
    committed_cursors_say_when_the_file_of_the_newest_row_was_made(store).await;
    committed_over_answers_the_newest_and_the_overlapping_rows_of_one_file(store).await;
    a_walk_through_a_path_holds_while_the_ledger_changes(store).await;
    a_file_is_committed_from_where_its_first_row_begins(store).await;
    committed_kafka_offsets_of_rows_with_no_topic_id_are_the_newest_row_of_each_partition_and_group(
        store,
    )
    .await;
    a_kafka_range_committed_below_a_newer_one_never_lowers_the_resume_point(store).await;
    a_recreated_topic_resumes_from_its_own_incarnation(store).await;
    rows_with_no_topic_id_are_never_compared_with_rows_of_a_known_one(store).await;
    the_first_committed_offset_is_answered_for_each_topic_id(store).await;
    the_newest_rows_own_end_is_carried_when_it_ends_below_an_older_row_of_its_id(store).await;
    a_truncated_log_under_one_topic_id_falls_back_to_the_newest_row(store).await;
    claims_respect_live_leases_and_take_over_expired_ones(store).await;
    committed_cursors_by_file_answer_each_file_that_lived_at_a_path(store).await;
    each_content_a_file_held_before_is_answered_by_its_last_committed_row(store).await;
    every_row_of_a_file_gives_its_range_newest_first(store).await;
    the_seal_instant_is_written_with_the_row_and_read_back_by_every_read(store).await;
    committed_batches_with_digest_are_the_committed_rows_of_one_source(store).await;
    committed_batches_of_a_path_are_read_a_page_at_a_time(store).await;
    the_older_of_two_rows_is_told_by_the_ledger(store).await;
    reads_a_row_or_a_page_at_a_time_give_the_whole_list(store).await;
    a_filter_gives_the_ids_of_the_rows_that_pass_it(store).await;
    the_newest_object_uris_are_the_committed_ones_of_a_bucket(store).await;
    the_open_rows_of_one_source_are_all_that_are_not_terminal(store).await;
    // Last: it claims every claimable row on the shared store.
    a_superseded_row_is_terminal_and_never_recovery_work(store).await;
}

/// `newest_created_at` reads every row, whatever its state (#714): an engine
/// stamps its rows above it. For an empty ledger of its own.
pub async fn newest_created_at_is_the_latest_of_all_rows(store: &dyn StateStore) {
    assert_eq!(store.newest_created_at().await.unwrap(), None);
    for (id, created_at) in [
        ("stamp-1", "2020-01-01T00:00:00Z"),
        ("stamp-3", "2020-01-01T00:00:00.000000002+00:00"),
        ("stamp-2", "2020-01-01T01:00:00.000000001+01:00"),
    ] {
        let mut rec = sample_record(id);
        rec.created_at = created_at.into();
        rec.updated_at = "2020-01-01T00:00:00Z".into();
        store.save_batch_state(&rec).await.unwrap();
    }
    store.mark_failed("stamp-3", "of any state").await.unwrap();
    assert_eq!(
        store.newest_created_at().await.unwrap(),
        Some("2020-01-01T00:00:00.000000002Z".parse().unwrap())
    );
}

/// #557: the claim fence. Two handles onto ONE ledger stand for two engines
/// (or one engine before and after a stall); each backend runs this with two
/// connections to the same database.
///
/// A lease is a lock with a timeout, not a fence: an engine that stalls past its
/// lease and then resumes used to write over a row another engine had claimed
/// and moved on, whenever the new owner happened to be in the state the stale
/// one expected. Every claim now bumps a generation on the row and a writer
/// that holds an older one is refused.
pub async fn run_fencing_battery(a: &dyn StateStore, b: &dyn StateStore) {
    const EXPIRED: &str = "2000-01-01T00:00:00+00:00";
    const NOW: &str = "2050-01-01T00:00:00+00:00";
    const LATER: &str = "2100-01-01T00:00:00+00:00";
    let refused = |result: Result<(), VtopError>, id: &str| match result {
        Err(e) => assert!(
            e.to_string().contains("claimed by another engine") && e.to_string().contains(id),
            "must be refused as a lost claim, naming the batch: {e}"
        ),
        Ok(()) => panic!("{id}: a write from an engine that lost its claim was accepted"),
    };
    let batch = |id: &str, owner: &str| {
        let mut rec = sample_record(id);
        rec.owner = Some(owner.into());
        rec.lease_expires_at = Some(EXPIRED.into());
        rec
    };
    let patch = BatchPatch::default();

    // 1. The stalled engine. A creates a batch and works on it; its lease
    //    lapses (it stalls); B claims the batch and takes it forward.
    a.save_batch_state(&batch("fence-stalled", "engine-a"))
        .await
        .unwrap();
    a.update_batch_state("fence-stalled", BatchState::Sealed, &patch)
        .await
        .unwrap();
    let claimed = b
        .claim_incomplete_batches("engine-b", NOW, LATER)
        .await
        .unwrap();
    assert!(claimed.iter().any(|r| r.batch_id == "fence-stalled"));
    // A resumes. Its next transition is legal for the state the row is in, and
    // the state guard alone would let it through; the claim generation does not.
    refused(
        a.update_batch_state("fence-stalled", BatchState::Compressed, &patch)
            .await,
        "fence-stalled",
    );
    refused(
        a.mark_failed("fence-stalled", "stale").await,
        "fence-stalled",
    );
    assert_eq!(
        b.get_batch("fence-stalled").await.unwrap().unwrap().state,
        BatchState::Sealed,
        "the stale write changed nothing"
    );
    // B, the owner, proceeds — including to the same transition A tried.
    b.update_batch_state("fence-stalled", BatchState::Compressed, &patch)
        .await
        .unwrap();

    // 2. Two engines that share an `owner` string are still fenced apart: the
    //    claim predicate accepts `owner = $1`, so a name match must not stand in
    //    for holding the claim.
    a.save_batch_state(&batch("fence-shared-name", "shared"))
        .await
        .unwrap();
    let claimed = b
        .claim_incomplete_batches("shared", NOW, LATER)
        .await
        .unwrap();
    assert!(claimed.iter().any(|r| r.batch_id == "fence-shared-name"));
    refused(
        a.update_batch_state("fence-shared-name", BatchState::Sealed, &patch)
            .await,
        "fence-shared-name",
    );
    // A claims it back (a restart, say): now B is the stale one.
    let claimed = a
        .claim_incomplete_batches("shared", NOW, LATER)
        .await
        .unwrap();
    assert!(claimed.iter().any(|r| r.batch_id == "fence-shared-name"));
    refused(
        b.update_batch_state("fence-shared-name", BatchState::Sealed, &patch)
            .await,
        "fence-shared-name",
    );
    a.update_batch_state("fence-shared-name", BatchState::Sealed, &patch)
        .await
        .unwrap();

    // 3. A process that holds no claim on a row - it neither created nor
    //    claimed it, or dropped the token - is refused, not let through
    //    unfenced: an unchecked write is exactly what a stalled writer whose
    //    token went missing would make (review of #569). The creator's own
    //    later writes are unaffected, because nothing moved the generation.
    a.save_batch_state(&batch("fence-tool", "engine-a"))
        .await
        .unwrap();
    match b
        .update_batch_state("fence-tool", BatchState::Sealed, &patch)
        .await
    {
        Err(e) => assert!(
            e.to_string().contains("not claimed by this engine")
                && e.to_string().contains("fence-tool"),
            "must be refused as not held, naming the batch: {e}"
        ),
        Ok(()) => panic!("fence-tool: a write from a process holding no claim was accepted"),
    }
    a.update_batch_state("fence-tool", BatchState::Sealed, &patch)
        .await
        .unwrap();

    // 3b. #624 (review): before the running engine moves a source for a row
    //     it has held a while, it renews its claim - fenced, in one write - so
    //     the row cannot be claimed away between the check and the move. A
    //     process that still holds the row extends its lease; one whose claim
    //     moved on is told so and changes nothing.
    a.save_batch_state(&batch("fence-renew", "engine-a"))
        .await
        .unwrap();
    a.update_batch_state("fence-renew", BatchState::Sealed, &patch)
        .await
        .unwrap();
    assert!(
        a.renew_claim("fence-renew", LATER).await.unwrap(),
        "the creator holds its row and renews the claim"
    );
    assert_eq!(
        a.get_batch("fence-renew")
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at
            .as_deref()
            .map(|at| chrono::DateTime::parse_from_rfc3339(at).unwrap()),
        Some(chrono::DateTime::parse_from_rfc3339(LATER).unwrap()),
        "the renewal extends the lease"
    );
    // A renewed lease is live: B cannot claim the row before it runs out...
    let claimed = b
        .claim_incomplete_batches("engine-b", NOW, LATER)
        .await
        .unwrap();
    assert!(
        !claimed.iter().any(|r| r.batch_id == "fence-renew"),
        "a row whose claim was just renewed was claimed away"
    );
    // ...and once it has, the old holder's renewal is refused.
    let after = "2200-01-01T00:00:00+00:00";
    let claimed = b
        .claim_incomplete_batches("engine-b", after, "2300-01-01T00:00:00+00:00")
        .await
        .unwrap();
    assert!(claimed.iter().any(|r| r.batch_id == "fence-renew"));
    let before = b.get_batch("fence-renew").await.unwrap().unwrap();
    assert!(
        !a.renew_claim("fence-renew", "2400-01-01T00:00:00+00:00")
            .await
            .unwrap(),
        "a process whose claim moved on renewed it"
    );
    assert_eq!(
        b.get_batch("fence-renew")
            .await
            .unwrap()
            .unwrap()
            .lease_expires_at,
        before.lease_expires_at,
        "a refused renewal changed the new owner's lease"
    );
    assert!(
        b.renew_claim("fence-renew", "2400-01-01T00:00:00+00:00")
            .await
            .unwrap(),
        "the new owner holds it"
    );
    assert!(
        !a.renew_claim("no-such-batch", LATER).await.unwrap(),
        "nothing is held for a row that does not exist"
    );

    // 4. A committed batch is finished: no claim, no fence.
    a.save_batch_state(&batch("fence-done", "engine-a"))
        .await
        .unwrap();
    for st in LEGAL_WALK {
        a.update_batch_state("fence-done", st, &patch)
            .await
            .unwrap();
    }
    assert_eq!(
        a.get_batch("fence-done").await.unwrap().unwrap().state,
        BatchState::SourceCommitted
    );
}

/// #128 prune contract, separated from [`run_all`] because pruning DELETEs
/// rows: it is a MAINTENANCE-identity operation. The PostgreSQL battery runs
/// it with the migrator/owner connection; the runtime role is denied DELETE
/// by design and must keep failing it.
pub async fn run_prune_battery(store: &dyn StateStore) {
    prune_preserves_cursor_seeds_and_bounds_deletion(store).await;
    prune_keeps_the_max_end_row_of_each_topic_incarnation(store).await;
    pruning_does_not_move_the_answer_that_holds_the_newest_kafka_row(store).await;
    pruning_keeps_the_rows_that_show_a_truncation_until_the_log_has_passed_them(store).await;
    listed_prune_deletes_only_what_was_listed(store).await;
    superseded_rows_are_pruned_like_committed_history(store).await;
    prune_keeps_what_shows_a_failed_range_archived_until_its_row_is_closed(store).await;
    a_walk_begins_again_when_a_row_that_it_kept_is_pruned(store).await;
    prune_never_touches_the_audit_table(store).await;
}

/// The audit table (#694), as every backend must keep it: a row reads back
/// exactly as appended, each row chains to the one before it, and the whole
/// table's chain verifies. Unkeyed only, so a database that runs the battery
/// again (a reused PostgreSQL) chains to the earlier runs' rows.
pub async fn run_audit_battery(store: &dyn StateStore) {
    let run = chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let mut appended = Vec::new();
    for (i, outcome) in ["attempt", "success", "refused"].iter().enumerate() {
        let audit_id = format!("battery-{run}-{i}");
        let record = format!(
            r#"{{"audit_version":1,"audit_id":"{audit_id}","time":"2026-11-14T00:00:0{i}.000Z","action":"ledger.prune","stage":"local","outcome":"{outcome}","actor":{{"kind":"os","uid":1000,"name":"ops","source":"os"}},"target":{{"kind":"ledger"}}}}"#
        );
        let row = crate::audit::AuditInsert::from_record(&record).unwrap();
        let stored = store.append_audit(&row, &Default::default()).await.unwrap();
        assert_eq!(stored.audit_id, audit_id);
        assert_eq!(stored.actor.as_deref(), Some("ops"));
        assert_eq!(stored.chain, "blake3");
        if let Some(previous) = appended.last() {
            let previous: &crate::audit::AuditRow = previous;
            assert!(stored.seq > previous.seq, "seq orders the chain");
            assert_eq!(stored.prev_hash.as_deref(), Some(previous.hash.as_str()));
        }
        appended.push(stored);
    }
    // Read back exactly as appended.
    let first = appended[0].seq;
    let listed = store.list_audit(first - 1, 10).await.unwrap();
    assert_eq!(&listed[..3], &appended[..], "rows read back as appended");
    // A page boundary returns the rest in order.
    let page = store.list_audit(first, 1).await.unwrap();
    assert_eq!(page, vec![appended[1].clone()]);
    // The whole table's chain verifies, earlier runs' rows included.
    let mut all = Vec::new();
    let mut after = 0;
    loop {
        let page = store.list_audit(after, 500).await.unwrap();
        let Some(last) = page.last() else { break };
        after = last.seq;
        all.extend(page);
    }
    let report = crate::audit::verify_chain(&all, &Default::default());
    assert!(report.passed(), "{:?}", report.problems);
    assert_eq!(report.last_hash.as_deref(), Some(appended[2].hash.as_str()));
    // An audit_id is unique: a record is stored once.
    let again = crate::audit::AuditInsert::from_record(&appended[0].record).unwrap();
    store
        .append_audit(&again, &Default::default())
        .await
        .expect_err("an audit_id is stored once");
}

/// D11 of the #694 plan: `prune-ledger` deletes ledger rows and never an
/// audit row, however old.
async fn prune_never_touches_the_audit_table(store: &dyn StateStore) {
    let record = r#"{"audit_version":1,"audit_id":"prune-keeps-me","time":"2000-01-01T00:00:00.000Z","action":"ledger.prune","stage":"local","outcome":"success","actor":{"kind":"os","uid":0,"source":"os"},"target":{"kind":"ledger"}}"#;
    let row = crate::audit::AuditInsert::from_record(record).unwrap();
    // A reused database may hold it from an earlier run.
    let _ = store.append_audit(&row, &Default::default()).await;
    let count = |rows: Vec<crate::audit::AuditRow>| rows.len();
    let before = count(store.list_audit(0, 100_000).await.unwrap());
    store
        .prune_committed_history("2100-01-01T00:00:00+00:00", 1000)
        .await
        .unwrap();
    let after = count(store.list_audit(0, 100_000).await.unwrap());
    assert_eq!(before, after, "prune-ledger must not delete audit rows");
    assert!(store
        .list_audit(0, 100_000)
        .await
        .unwrap()
        .iter()
        .any(|r| r.audit_id == "prune-keeps-me"));
}

/// #664: the state machine lets a row leave VERIFIED (FAILED, REPLAY_REQUIRED)
/// and come back through BATCHING to VERIFIED. The engine never takes that
/// path - a replay is a new batch with a new id - but the store allows it, so
/// it must not leave the first verification's class on the second: the
/// transition to VERIFIED writes the class it is given, `None` included.
async fn a_reverified_row_takes_the_class_of_its_new_verification(store: &dyn StateStore) {
    let id = "vclass-reverified";
    store.save_batch_state(&sample_record(id)).await.unwrap();
    let walk_to_verified = |class: Option<VerificationClass>| async move {
        for st in &LEGAL_WALK[..5] {
            store
                .update_batch_state(id, *st, &BatchPatch::default())
                .await
                .unwrap();
        }
        match class {
            Some(class) => store.mark_verified(id, class).await.unwrap(),
            None => store
                .update_batch_state(id, BatchState::Verified, &BatchPatch::default())
                .await
                .unwrap(),
        }
    };
    let back_to_batching = || async move {
        store.mark_failed(id, "re-check failed").await.unwrap();
        // Leaving VERIFIED keeps the class it was verified with.
        let failed = store.get_batch(id).await.unwrap().unwrap();
        assert_eq!(failed.state, BatchState::Failed);
        store
            .update_batch_state(id, BatchState::ReplayRequired, &BatchPatch::default())
            .await
            .unwrap();
        claim_again(store, id).await;
        store
            .update_batch_state(id, BatchState::Batching, &BatchPatch::default())
            .await
            .unwrap();
        failed.verification_class
    };
    walk_to_verified(Some(VerificationClass::SizeOnly)).await;
    assert_eq!(back_to_batching().await, Some(VerificationClass::SizeOnly));
    walk_to_verified(Some(VerificationClass::Strong)).await;
    let got = store.get_batch(id).await.unwrap().unwrap();
    assert_eq!(
        got.verification_class,
        Some(VerificationClass::Strong),
        "a second verification records its own class, not the first's"
    );
    assert_eq!(back_to_batching().await, Some(VerificationClass::Strong));
    walk_to_verified(None).await;
    let got = store.get_batch(id).await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.verification_class),
        (BatchState::Verified, None),
        "a verification with no class (an older writer) leaves none, not the last one's"
    );
    store.mark_failed(id, "done").await.unwrap();
}

/// #664 with #567: a row that was VERIFIED, failed its re-check and was
/// handed back, then retired as SUPERSEDED, keeps the class it was verified
/// with - the record of what admitted it - and is never recovery work again.
async fn a_retired_row_keeps_its_class_and_is_never_recovery_work(store: &dyn StateStore) {
    let id = "vclass-superseded";
    store.save_batch_state(&sample_record(id)).await.unwrap();
    for st in &LEGAL_WALK[..5] {
        store
            .update_batch_state(id, *st, &BatchPatch::default())
            .await
            .unwrap();
    }
    store
        .mark_verified(id, VerificationClass::SizeOnly)
        .await
        .unwrap();
    store.mark_failed(id, "re-check failed").await.unwrap();
    store
        .update_batch_state(id, BatchState::ReplayRequired, &BatchPatch::default())
        .await
        .unwrap();
    claim_again(store, id).await;
    store
        .update_batch_state(id, BatchState::Superseded, &BatchPatch::default())
        .await
        .unwrap();
    let got = store.get_batch(id).await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.verification_class),
        (BatchState::Superseded, Some(VerificationClass::SizeOnly))
    );
    let incomplete = store.list_incomplete_batches().await.unwrap();
    assert!(
        incomplete.iter().all(|row| row.batch_id != id),
        "a retired row is never recovery work: {incomplete:?}"
    );
}

/// #626: the instant a batch's contents were fixed is written with the row's
/// first write and read back by every read that returns whole rows - the
/// claim recovery makes above all, which is where a replay takes it from. A
/// row written without one (every release before #626, which never names
/// the column) reads `None`, and a later transition leaves the instant as
/// it was.
async fn the_seal_instant_is_written_with_the_row_and_read_back_by_every_read(
    store: &dyn StateStore,
) {
    const SEALED: &str = "2026-03-04T05:59:59.900+00:00";
    const NOW: &str = "2090-01-01T00:00:00+00:00";
    const LEASE: &str = "2090-01-01T00:05:00+00:00";
    let mut sealed = sample_record("sealed-at-recorded");
    sealed.sealed_at = Some(SEALED.into());
    store.save_batch_state(&sealed).await.unwrap();
    store
        .save_batch_state(&sample_record("sealed-at-legacy"))
        .await
        .unwrap();
    for id in ["sealed-at-recorded", "sealed-at-legacy"] {
        for st in &LEGAL_WALK[..3] {
            store
                .update_batch_state(id, *st, &BatchPatch::default())
                .await
                .unwrap();
        }
    }
    let expect = |id: &str| (id == "sealed-at-recorded").then(|| SEALED.to_string());
    for id in ["sealed-at-recorded", "sealed-at-legacy"] {
        let got = store.get_batch(id).await.unwrap().unwrap();
        assert_eq!(got.sealed_at, expect(id), "get_batch {id}");
    }
    let all = store.list_batches().await.unwrap();
    let incomplete = store.list_incomplete_batches().await.unwrap();
    for rows in [&all, &incomplete] {
        for id in ["sealed-at-recorded", "sealed-at-legacy"] {
            let row = rows
                .iter()
                .find(|row| row.batch_id == id)
                .unwrap_or_else(|| panic!("{id} missing: {rows:?}"));
            assert_eq!(row.sealed_at, expect(id), "{id}");
        }
    }
    store
        .mark_failed("sealed-at-recorded", "upload failed")
        .await
        .unwrap();
    let failed = store.list_failed_batches().await.unwrap();
    let row = failed
        .iter()
        .find(|row| row.batch_id == "sealed-at-recorded")
        .unwrap();
    assert_eq!(row.sealed_at.as_deref(), Some(SEALED), "kept across FAILED");
    let claimed = store
        .claim_incomplete_batches("engine-sealed-at", NOW, LEASE)
        .await
        .unwrap();
    for id in ["sealed-at-recorded", "sealed-at-legacy"] {
        let row = claimed
            .iter()
            .find(|row| row.batch_id == id)
            .unwrap_or_else(|| panic!("the claim did not return {id}: {claimed:?}"));
        assert_eq!(row.sealed_at, expect(id), "claimed {id}");
    }
}

/// Rows for [`every_read_path_returns_whole_rows`]: one VERIFIED with a class,
/// one FAILED. Call once, on a store no other battery claims from afterwards.
pub async fn seed_rows_for_every_read_path(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("reads-verified"))
        .await
        .unwrap();
    for st in &LEGAL_WALK[..5] {
        store
            .update_batch_state("reads-verified", *st, &BatchPatch::default())
            .await
            .unwrap();
    }
    store
        .mark_verified("reads-verified", VerificationClass::SizeOnly)
        .await
        .unwrap();
    store
        .save_batch_state(&sample_record("reads-failed"))
        .await
        .unwrap();
    store
        .mark_failed("reads-failed", "upload failed")
        .await
        .unwrap();
}

/// What a newer release can leave in the ledger: an open batch of a source type
/// that this one does not know, held by another engine name. Seed it, run
/// [`A_LATER_SOURCE_TYPE`], and call [`a_held_row_of_a_later_source_type_is_counted`].
pub async fn seed_a_held_row(store: &dyn StateStore) {
    let mut row = sample_record("held-later-type");
    row.owner = Some("engine-later".into());
    row.lease_expires_at = Some("2100-01-01T00:00:00+00:00".into());
    store.save_batch_state(&row).await.unwrap();
}

pub const A_LATER_SOURCE_TYPE: &str =
    "UPDATE batches SET source_type = 'journal' WHERE batch_id = 'held-later-type'";

/// Each start asks this, and must not fail on it.
pub async fn a_held_row_of_a_later_source_type_is_counted(store: &dyn StateStore) {
    let now = "2050-01-01T00:00:00+00:00";
    let held = store.batches_held_by_others("engine-b", now).await.unwrap();
    let mut held = held.into_iter();
    let held = held.find(|held| held.owner == "engine-later").unwrap();
    assert_eq!((held.source_type.as_str(), held.batches), ("journal", 1));
}

/// Every read that returns whole rows returns the rows
/// [`seed_rows_for_every_read_path`] wrote, class included. Run it, have
/// ANOTHER connection add a column to `batches` (as `vtopctl migrate`, or a
/// newer release opening a SQLite file, does while this one runs), and run it
/// again on the same store (review of #664): a statement that reads `*` was
/// prepared against the old column list, and failed on the new one - on
/// Postgres "cached plan must not change result type" until the connection
/// was replaced, on SQLite a panic in the driver and an empty answer.
pub async fn every_read_path_returns_whole_rows(store: &dyn StateStore) {
    const NOW: &str = "2080-01-01T00:00:00+00:00";
    const LEASE: &str = "2080-01-01T00:05:00+00:00";
    let class = Some(VerificationClass::SizeOnly);
    let got = store.get_batch("reads-verified").await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.verification_class),
        (BatchState::Verified, class)
    );
    let has = |rows: &[BatchRecord], id: &str| rows.iter().any(|row| row.batch_id == id);
    let all = store.list_batches().await.unwrap();
    assert!(
        has(&all, "reads-verified") && has(&all, "reads-failed"),
        "list_batches: {all:?}"
    );
    let incomplete = store.list_incomplete_batches().await.unwrap();
    assert!(has(&incomplete, "reads-verified"), "{incomplete:?}");
    let failed = store.list_failed_batches().await.unwrap();
    assert!(has(&failed, "reads-failed"), "{failed:?}");
    let claimed = store
        .claim_incomplete_batches("engine-reads", NOW, LEASE)
        .await
        .unwrap();
    let row = claimed
        .iter()
        .find(|row| row.batch_id == "reads-verified")
        .unwrap_or_else(|| panic!("the claim did not return reads-verified: {claimed:?}"));
    assert_eq!(row.verification_class, class);
    // Nothing is old enough to prune; the statement must still run.
    store
        .prune_candidates("2000-01-01T00:00:00+00:00", 10)
        .await
        .unwrap();
    // Nothing of these rows is committed; the statement must still run.
    store
        .committed_batches_with_digest(SourceType::Kafka, "app_events", "reads-digest")
        .await
        .unwrap();
}

/// Every row `for_each_batch` gives, in its order.
async fn visited(store: &dyn StateStore) -> Vec<BatchRecord> {
    let mut rows = Vec::new();
    store
        .for_each_batch(&mut |row| {
            rows.push(row);
            Ok(())
        })
        .await
        .unwrap();
    rows
}

/// A row's whole content, for comparing two reads of it.
fn text(row: &BatchRecord) -> String {
    serde_json::to_string(row).unwrap()
}

/// #736: the reads that do not hold the whole ledger give what
/// `list_batches` gives. Rows with an equal `created_at` have no defined
/// order on PostgreSQL, so the order is compared by that column here; the
/// SQLite tests hold it to the row.
pub async fn reads_a_row_or_a_page_at_a_time_give_the_whole_list(store: &dyn StateStore) {
    // A failed row, so that not every row looks alike, and ids that a
    // database collation may order differently from their bytes.
    for id in ["Page-B", "page-a", "page_C", "page-\u{e9}"] {
        store.save_batch_state(&sample_record(id)).await.unwrap();
    }
    store.mark_failed("page-a", "upload failed").await.unwrap();

    let list = store.list_batches().await.unwrap();
    let mut whole: Vec<String> = list.iter().map(text).collect();
    whole.sort();
    let sorted = |rows: &[BatchRecord]| {
        let mut rows: Vec<String> = rows.iter().map(text).collect();
        rows.sort();
        rows
    };

    let rows = visited(store).await;
    assert_eq!(sorted(&rows), whole, "for_each_batch");
    let created = |rows: &[BatchRecord]| -> Vec<String> {
        rows.iter().map(|row| row.created_at.clone()).collect()
    };
    assert_eq!(created(&rows), created(&list), "for_each_batch: the order");

    // An error of the visitor ends the read and comes back as it is, and the
    // connection it was reading from can be used again (an in-memory SQLite
    // ledger has one).
    for _ in 0..8 {
        let mut seen = 0;
        let stopped = store
            .for_each_batch(&mut |_| {
                seen += 1;
                Err(vtop_core::errors::VtopError::Other("test: enough".into()))
            })
            .await
            .unwrap_err()
            .to_string();
        assert_eq!((seen, stopped.contains("test: enough")), (1, true));
    }

    let ids = store.batch_ids_newest_first().await.unwrap();
    let by_id: std::collections::HashMap<&str, &BatchRecord> = list
        .iter()
        .map(|row| (row.batch_id.as_str(), row))
        .collect();
    let ids_created: Vec<String> = ids
        .iter()
        .map(|id| by_id[id.as_str()].created_at.clone())
        .collect();
    assert_eq!(ids_created, created(&list), "batch_ids_newest_first");
    let distinct: std::collections::HashSet<&String> = ids.iter().collect();
    assert_eq!(distinct.len(), list.len(), "an id twice, or one missing");

    assert!(store.batches_by_ids(&[]).await.unwrap().is_empty());
    let asked = vec![
        "page-a".to_owned(),
        "no-such-row".to_owned(),
        "page-\u{e9}".to_owned(),
    ];
    let found = store.batches_by_ids(&asked).await.unwrap();
    assert_eq!(
        sorted(&found),
        sorted(&[by_id["page-a"].clone(), by_id["page-\u{e9}"].clone()]),
        "batches_by_ids leaves an id with no row out"
    );
    assert_eq!(sorted(&store.batches_by_ids(&ids).await.unwrap()), whole);
}

/// What `list-batches` filters by. The store's answer is held to the rows, and
/// to [`BatchFilter::matches`], which the command applies to each page again.
pub(crate) async fn a_filter_gives_the_ids_of_the_rows_that_pass_it(store: &dyn StateStore) {
    // `%` and `_` are no wildcards, and case counts.
    for (id, source, created_at) in [
        (
            "filter-1",
            "/srv/filter/app_1.log",
            "2001-05-01T10:00:00+00:00",
        ),
        (
            "filter-2",
            "/srv/filter/appX1.log",
            "2001-05-01T10:00:01.5+00:00",
        ),
        (
            "filter-3",
            "/srv/filter/App_1.log",
            "2001-05-01T12:00:02+02:00",
        ),
        (
            "filter-4",
            "/srv/filter/100%/\u{e9}.log",
            "2001-05-01T10:00:03Z",
        ),
    ] {
        let mut row = sample_record(id);
        row.source_name = source.into();
        row.created_at = created_at.into();
        store.save_batch_state(&row).await.unwrap();
    }
    store.mark_failed("filter-1", "no answer").await.unwrap();
    store.mark_failed("filter-3", "no answer").await.unwrap();
    store
        .update_batch_state(
            "filter-3",
            BatchState::ReplayRequired,
            &BatchPatch::default(),
        )
        .await
        .unwrap();

    let at = |text: &str| Some(text.parse::<chrono::DateTime<chrono::Utc>>().unwrap());
    let of = |states: &[BatchState], source: &str, since: Option<_>| BatchFilter {
        states: states.to_vec(),
        source: Some(source.to_owned()),
        created_since: since,
    };
    let unfinished = [BatchState::Failed, BatchState::ReplayRequired];
    let cases: [(BatchFilter, Option<u32>, &[&str]); 13] = [
        (of(&[], "/filter/", None), None, &["4", "3", "2", "1"]),
        (of(&[], "/filter/", None), Some(2), &["4", "3"]),
        (of(&[], "/filter/", None), Some(0), &[]),
        (of(&unfinished, "/filter/", None), None, &["3", "1"]),
        (of(&unfinished, "/filter/", None), Some(1), &["3"]),
        (of(&unfinished[..1], "/filter/", None), None, &["1"]),
        (of(&[], "app_1", None), None, &["1"]),
        (of(&[], "filter/100%/\u{e9}", None), None, &["4"]),
        // The second counts, not its fraction.
        (
            of(&[], "/filter/", at("2001-05-01T10:00:01.9Z")),
            None,
            &["4", "3", "2"],
        ),
        (
            of(&[], "/filter/", at("2001-05-01T12:00:00+02:00")),
            None,
            &["4", "3", "2", "1"],
        ),
        (of(&[], "/filter/", at("2001-05-01T10:00:04Z")), None, &[]),
        (
            of(&unfinished, "_1", at("2001-05-01T10:00:01Z")),
            None,
            &["3"],
        ),
        (of(&[], "no such source", None), None, &[]),
    ];
    let list = store.list_batches().await.unwrap();
    for (filter, limit, expected) in cases {
        let expected: Vec<String> = expected.iter().map(|n| format!("filter-{n}")).collect();
        let ids = store.batch_ids_matching(&filter, limit).await.unwrap();
        assert_eq!(ids, expected, "{filter:?}, limit {limit:?}");
        let mut by_row: Vec<String> = list
            .iter()
            .filter(|row| filter.matches(row))
            .map(|row| row.batch_id.clone())
            .collect();
        by_row.truncate(limit.map_or(usize::MAX, |limit| limit as usize));
        assert_eq!(by_row, expected, "matches: {filter:?}, limit {limit:?}");
    }
    let every = store
        .batch_ids_matching(&BatchFilter::default(), None)
        .await
        .unwrap();
    assert_eq!(every.len(), list.len(), "the empty filter");
}

/// The newest objects of one bucket, or of all, for finding out whether an
/// archive is where the ledger says.
pub async fn the_newest_object_uris_are_the_committed_ones_of_a_bucket(store: &dyn StateStore) {
    for (at, id, uri, to) in [
        (3, "uri-old", "s3://uris/a", BatchState::SourceCommitted),
        (5, "uri-new", "s3://uris/b", BatchState::SourceCommitted),
        (4, "uri-near", "s3://uris-2/c", BatchState::SourceCommitted),
        // Uploaded, not committed: the newest of all.
        (6, "uri-open", "s3://uris/d", BatchState::ObjectUploaded),
    ] {
        let mut row = sample_record(id);
        // A topic of its own: other checks look at the shared one.
        let marker = ProgressMarker::Kafka {
            topic: "uris".into(),
            partition: 0,
            start_offset: at,
            end_offset: at,
            consumer_group: "vtop-engine".into(),
            topic_id: None,
        };
        row.source_name = "uris".into();
        (row.progress_start, row.progress_end) = (marker.clone(), marker);
        row.created_at = format!("2020-02-0{at}T00:00:00+00:00");
        store.save_batch_state(&row).await.unwrap();
        for state in LEGAL_WALK {
            let patch = BatchPatch {
                object_uri: (state == BatchState::ObjectUploaded).then(|| uri.to_owned()),
                ..Default::default()
            };
            store.update_batch_state(id, state, &patch).await.unwrap();
            if state == to {
                break;
            }
        }
    }
    let newest = |under: Option<&'static str>, limit| async move {
        store.newest_object_uris(under, limit).await.unwrap()
    };
    assert_eq!(
        newest(Some("s3://uris/"), 10).await,
        ["s3://uris/b", "s3://uris/a"]
    );
    assert_eq!(newest(Some("s3://uris/"), 1).await, ["s3://uris/b"]);
    // The text as it is, not a pattern.
    assert!(newest(Some("s3://uri_/"), 10).await.is_empty());
    let all = newest(None, 100_000).await;
    let ours: Vec<&String> = all.iter().filter(|uri| uri.contains("//uris")).collect();
    assert_eq!(ours, ["s3://uris/b", "s3://uris-2/c", "s3://uris/a"]);
    assert_eq!(newest(None, 1).await, all[..1]);
    store.mark_failed("uri-open", "done with").await.unwrap();
}

/// #736: `for_each_batch` gives the ledger of one instant, however the
/// ledger changes while it is read. `change` runs after the first row, on
/// another connection, and must have committed when it returns: it deletes
/// `instant-0`, fails `instant-1` and inserts `instant-new`. Call it on a
/// store that [`seed_an_instant`] has written to.
pub async fn a_read_of_every_row_is_one_instant(
    store: &dyn StateStore,
    change: &mut (dyn FnMut() + Send),
) {
    let before: Vec<String> = store
        .list_batches()
        .await
        .unwrap()
        .iter()
        .map(text)
        .collect();
    let mut rows = Vec::new();
    store
        .for_each_batch(&mut |row| {
            if rows.is_empty() {
                change();
            }
            rows.push(text(&row));
            Ok(())
        })
        .await
        .unwrap();
    let after: Vec<String> = store
        .list_batches()
        .await
        .unwrap()
        .iter()
        .map(text)
        .collect();
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    let (before, after) = (sorted(before), sorted(after));
    assert_ne!(before, after, "the change did not reach the ledger");
    assert_eq!(sorted(rows), before, "a read that is not of one instant");
}

/// The rows [`a_read_of_every_row_is_one_instant`] reads: more than a driver
/// buffers ahead of its reader.
pub async fn seed_an_instant(store: &dyn StateStore) {
    for row in 0..300 {
        store
            .save_batch_state(&sample_record(&format!("instant-{row}")))
            .await
            .unwrap();
    }
}

/// The verified rows [`verification_class_before_restart`] leaves, and the
/// class each was verified with: `None` is a legacy row, VERIFIED through
/// `update_batch_state` with no class, as every release before #664 wrote it.
const CLASS_ROWS: [(&str, Option<VerificationClass>); 3] = [
    ("vclass-size-only", Some(VerificationClass::SizeOnly)),
    ("vclass-strong", Some(VerificationClass::Strong)),
    ("vclass-legacy", None),
];

/// #664, the half before a restart: the class a batch was verified with is
/// written with its VERIFIED transition, and only with that transition.
///
/// Leaves the [`CLASS_ROWS`] VERIFIED and ownerless, for
/// [`verification_class_after_restart`] to recover through another handle on
/// the same ledger - a reopened SQLite file, a new Postgres connection -
/// standing for the engine after a restart. Run the two on a store no other
/// battery claims from afterwards: the second claims every claimable row.
pub async fn verification_class_before_restart(store: &dyn StateStore) {
    let to_manifest_uploaded = &LEGAL_WALK[..5];
    for (id, class) in CLASS_ROWS {
        store.save_batch_state(&sample_record(id)).await.unwrap();
        for st in to_manifest_uploaded {
            // Refused on every transition before VERIFIED, and the row is
            // left as it was: the class describes the verification that
            // admitted the row, and nothing else.
            let refused = store
                .update_batch_state(
                    id,
                    *st,
                    &BatchPatch {
                        verification_class: Some(VerificationClass::SizeOnly),
                        ..Default::default()
                    },
                )
                .await;
            assert!(
                refused.is_err(),
                "{id}: a verification class written with the transition to {st} was accepted"
            );
            store
                .update_batch_state(id, *st, &BatchPatch::default())
                .await
                .unwrap();
        }
        match class {
            Some(class) => store.mark_verified(id, class).await.unwrap(),
            None => store
                .update_batch_state(id, BatchState::Verified, &BatchPatch::default())
                .await
                .unwrap(),
        }
        let got = store.get_batch(id).await.unwrap().unwrap();
        assert_eq!(got.state, BatchState::Verified, "{id}");
        assert_eq!(
            got.verification_class, class,
            "{id}: the class read back is not the class it was verified with"
        );
    }
    // Nor on the commit: a committed row keeps the class it was verified
    // with, and a commit cannot rewrite it.
    store
        .save_batch_state(&sample_record("vclass-commit"))
        .await
        .unwrap();
    for st in to_manifest_uploaded {
        store
            .update_batch_state("vclass-commit", *st, &BatchPatch::default())
            .await
            .unwrap();
    }
    store
        .mark_verified("vclass-commit", VerificationClass::Strong)
        .await
        .unwrap();
    let refused = store
        .update_batch_state(
            "vclass-commit",
            BatchState::SourceCommitted,
            &BatchPatch {
                verification_class: Some(VerificationClass::SizeOnly),
                ..Default::default()
            },
        )
        .await;
    assert!(
        refused.is_err(),
        "a verification class written with the commit was accepted"
    );
    store.mark_source_committed("vclass-commit").await.unwrap();
    let got = store.get_batch("vclass-commit").await.unwrap().unwrap();
    assert_eq!(
        (got.state, got.verification_class),
        (BatchState::SourceCommitted, Some(VerificationClass::Strong)),
        "a committed row keeps the class it was verified with"
    );
}

/// #664, the half after a restart: recovery's claim returns each VERIFIED row
/// with the class it was verified with before the restart (`None` for a
/// legacy row), and committing it keeps the class.
pub async fn verification_class_after_restart(store: &dyn StateStore) {
    const NOW: &str = "2070-01-01T00:00:00+00:00";
    const LEASE: &str = "2070-01-01T00:05:00+00:00";
    let claimed = store
        .claim_incomplete_batches("engine-restarted", NOW, LEASE)
        .await
        .unwrap();
    for (id, class) in CLASS_ROWS {
        let row = claimed
            .iter()
            .find(|row| row.batch_id == id)
            .unwrap_or_else(|| panic!("{id}: recovery did not claim the VERIFIED row"));
        assert_eq!(row.state, BatchState::Verified, "{id}");
        assert_eq!(
            row.verification_class, class,
            "{id}: recovery read a class other than the one the row was verified with"
        );
        store.mark_source_committed(id).await.unwrap();
        let got = store.get_batch(id).await.unwrap().unwrap();
        assert_eq!(
            (got.state, got.verification_class),
            (BatchState::SourceCommitted, class),
            "{id}: the commit after recovery changed the class"
        );
    }
    // Both claim the rows they hand back, as recovery does.
    a_reverified_row_takes_the_class_of_its_new_verification(store).await;
    a_retired_row_keeps_its_class_and_is_never_recovery_work(store).await;
}

/// Claims `id` again after REPLAY_REQUIRED released this handle's claim on
/// it, as recovery does.
/// A row in each state a row can be in, of two sources: the open ones of one
/// source are listed, and no others.
async fn the_open_rows_of_one_source_are_all_that_are_not_terminal(store: &dyn StateStore) {
    let mut reached = vec![BatchState::Batching];
    reached.extend(LEGAL_WALK);
    reached.extend([
        BatchState::Failed,
        BatchState::ReplayRequired,
        BatchState::Superseded,
    ]);
    let of = [
        (SourceType::File, "open-file"),
        (SourceType::Kafka, "open-topic"),
    ];
    for (source_type, name) in &of {
        for state in &reached {
            let mut rec = sample_record(&format!("{name}-{state}"));
            rec.source_type = source_type.clone();
            if *source_type == SourceType::File {
                rec.progress_start = provable_file_marker("/open.log", 7, 0, 0);
                rec.progress_end = provable_file_marker("/open.log", 7, 0, 100);
            }
            store.save_batch_state(&rec).await.unwrap();
            let walk: Vec<BatchState> = match LEGAL_WALK.iter().position(|s| s == state) {
                Some(last) => LEGAL_WALK[..=last].to_vec(),
                None if *state == BatchState::Batching => Vec::new(),
                None if *state == BatchState::Failed => vec![BatchState::Failed],
                None => vec![BatchState::Failed, BatchState::ReplayRequired],
            };
            for next in walk {
                let patch = BatchPatch::default();
                let written = store.update_batch_state(&rec.batch_id, next, &patch).await;
                written.unwrap();
            }
        }
    }
    claim_again(store, "open-file-superseded").await;
    for (_, name) in &of {
        let (id, patch) = (format!("{name}-superseded"), BatchPatch::default());
        let written = store.update_batch_state(&id, BatchState::Superseded, &patch);
        written.await.unwrap();
    }
    for (source_type, name) in of {
        let mut want: Vec<String> = reached
            .iter()
            .filter(|state| !state.is_terminal())
            .map(|state| format!("{name}-{state}"))
            .collect();
        want.sort();
        let rows = store.list_incomplete_batches_of(source_type.clone()).await;
        let rows = rows.unwrap();
        assert!(rows.iter().all(|row| row.source_type == source_type));
        let ids = rows.into_iter().map(|row| row.batch_id);
        let mut got: Vec<String> = ids.filter(|id| id.starts_with("open-")).collect();
        got.sort();
        assert_eq!(got, want);
        assert_eq!(got.len(), 9);
    }
}

async fn claim_again(store: &dyn StateStore, id: &str) {
    let claimed = store
        .claim_incomplete_batches(
            "engine-restarted",
            "2070-01-01T00:00:00+00:00",
            "2070-01-01T00:05:00+00:00",
        )
        .await
        .unwrap();
    assert!(
        claimed.iter().any(|row| row.batch_id == id),
        "{id}: {claimed:?}"
    );
}

/// #567: a FAILED / REPLAY_REQUIRED row whose range its source has since
/// committed past is retired as SUPERSEDED - once. Before the state existed
/// such a row never reached a terminal state: every restart claimed it again,
/// wrote FAILED and REPLAY_REQUIRED over it and re-planned its rewind.
async fn a_superseded_row_is_terminal_and_never_recovery_work(store: &dyn StateStore) {
    const NOW: &str = "2060-01-01T00:00:00+00:00";
    const LEASE: &str = "2060-01-01T00:05:00+00:00";
    const AFTER_LEASE: &str = "2061-01-01T00:00:00+00:00";
    let p = BatchPatch::default();

    // A stale REPLAY_REQUIRED row, as an engine leaves one: writing
    // REPLAY_REQUIRED releases its claim, so recovery claims it again first.
    store
        .save_batch_state(&sample_record("sup-replay"))
        .await
        .unwrap();
    store
        .mark_failed("sup-replay", "upload failed")
        .await
        .unwrap();
    store
        .update_batch_state("sup-replay", BatchState::ReplayRequired, &p)
        .await
        .unwrap();
    // And a FAILED row, retired straight from FAILED.
    store
        .save_batch_state(&sample_record("sup-failed"))
        .await
        .unwrap();
    store
        .mark_failed("sup-failed", "upload failed")
        .await
        .unwrap();
    // Neither in-flight nor VERIFIED work may be retired: only a range that
    // was already handed back.
    store
        .save_batch_state(&sample_record("sup-inflight"))
        .await
        .unwrap();
    let refused = store
        .update_batch_state("sup-inflight", BatchState::Superseded, &p)
        .await;
    assert!(
        matches!(
            refused,
            Err(VtopError::IllegalStateTransition {
                from: BatchState::Batching,
                to: BatchState::Superseded,
            })
        ),
        "BATCHING -> SUPERSEDED must be refused, got {refused:?}"
    );
    // A VERIFIED row holds an archived object whose commit is still to be
    // decided: it is never retired directly (review).
    store
        .save_batch_state(&sample_record("sup-verified"))
        .await
        .unwrap();
    for st in &LEGAL_WALK[..6] {
        store
            .update_batch_state("sup-verified", *st, &p)
            .await
            .unwrap();
    }
    let refused = store
        .update_batch_state("sup-verified", BatchState::Superseded, &p)
        .await;
    assert!(
        matches!(
            refused,
            Err(VtopError::IllegalStateTransition {
                from: BatchState::Verified,
                to: BatchState::Superseded,
            })
        ),
        "VERIFIED -> SUPERSEDED must be refused, got {refused:?}"
    );

    let claimed = store
        .claim_incomplete_batches("sup-engine", NOW, LEASE)
        .await
        .unwrap();
    let ids: Vec<&str> = claimed.iter().map(|r| r.batch_id.as_str()).collect();
    // Both handed-back states are recovery work until retired (review: the
    // FAILED row's own token would otherwise hide a backend that skipped it).
    assert!(ids.contains(&"sup-replay"), "{ids:?}");
    assert!(ids.contains(&"sup-failed"), "{ids:?}");
    for id in ["sup-replay", "sup-failed"] {
        store
            .update_batch_state(id, BatchState::Superseded, &p)
            .await
            .unwrap_or_else(|e| panic!("{id}: retiring a handed-back range: {e}"));
        let row = store.get_batch(id).await.unwrap().unwrap();
        assert_eq!(row.state, BatchState::Superseded, "{id}");
        assert!(
            !row.is_incomplete(),
            "{id}: a superseded row is not incomplete"
        );
    }

    // Never recovery work again: not listed, and not claimed - by this engine,
    // or by another once every lease has run out.
    let listed: Vec<String> = store
        .list_incomplete_batches()
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.batch_id)
        .collect();
    for (owner, at) in [("sup-engine", NOW), ("sup-other", AFTER_LEASE)] {
        let reclaimed: Vec<String> = store
            .claim_incomplete_batches(owner, at, AFTER_LEASE)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.batch_id)
            .collect();
        for id in ["sup-replay", "sup-failed"] {
            assert!(
                !listed.contains(&id.to_owned()),
                "{id} is listed as incomplete: {listed:?}"
            );
            assert!(
                !reclaimed.contains(&id.to_owned()),
                "{id} was claimed again by {owner}: {reclaimed:?}"
            );
        }
    }

    // Terminal: nothing moves it, and it is no way into SOURCE_COMMITTED.
    let before = store.get_batch("sup-replay").await.unwrap().unwrap();
    for to in [
        BatchState::Failed,
        BatchState::ReplayRequired,
        BatchState::Batching,
        BatchState::Verified,
    ] {
        let result = store.update_batch_state("sup-replay", to, &p).await;
        assert!(
            matches!(
                result,
                Err(VtopError::IllegalStateTransition {
                    from: BatchState::Superseded,
                    ..
                })
            ),
            "SUPERSEDED -> {to:?} must be refused, got {result:?}"
        );
    }
    let result = store.mark_source_committed("sup-replay").await;
    assert!(
        matches!(
            result,
            Err(VtopError::CommitBeforeVerified {
                actual: BatchState::Superseded
            })
        ),
        "a superseded row must not commit, got {result:?}"
    );
    let after = store.get_batch("sup-replay").await.unwrap().unwrap();
    assert_eq!(after.state, BatchState::Superseded);
    assert_eq!(
        after.updated_at, before.updated_at,
        "a refused write changed the row"
    );
}

/// #567: retention deletes SUPERSEDED rows as it deletes committed history,
/// and lists them for the digest first - including one newer than every
/// committed row of its source, which a committed row would never be (the
/// newest committed row is the restart cursor). A superseded row is never a
/// cursor, so pruning it moves none.
async fn superseded_rows_are_pruned_like_committed_history(store: &dyn StateStore) {
    let marker = |start: u64, end: u64| ProgressMarker::File {
        path: "/logs/superseded".into(),
        inode: Some(7),
        start_byte: start,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let row = |id: &str, start: u64, end: u64, created: &str| {
        let mut rec = sample_record(id);
        rec.source_type = SourceType::File;
        rec.source_name = "superseded-src".into();
        rec.progress_start = marker(start, end);
        rec.progress_end = marker(start, end);
        rec.created_at = created.into();
        rec
    };
    let p = BatchPatch::default();
    // The commit that covers the stale ranges: the only committed row of its
    // path, so it is the cursor and never a prune candidate.
    store
        .save_batch_state(&row("sp-commit", 0, 30, "2030-01-01T00:00:02Z"))
        .await
        .unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state("sp-commit", st, &p).await.unwrap();
    }
    // Two retired ranges: one read before the commit, and one created after
    // it (the newest row of the path).
    for (id, start, end, created) in [
        ("sp-old", 0, 10, "2030-01-01T00:00:01Z"),
        ("sp-new", 10, 20, "2030-01-01T00:00:03Z"),
    ] {
        store
            .save_batch_state(&row(id, start, end, created))
            .await
            .unwrap();
        store.mark_failed(id, "upload failed").await.unwrap();
        store
            .update_batch_state(id, BatchState::Superseded, &p)
            .await
            .unwrap();
    }
    let cursors_before = store.committed_cursors(SourceType::File).await.unwrap();

    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    let past = "1970-01-01T00:00:00+00:00";
    let ours = |rows: Vec<BatchRecord>| -> Vec<String> {
        let mut ids: Vec<String> = rows
            .into_iter()
            .map(|r| r.batch_id)
            .filter(|id| id.starts_with("sp-"))
            .collect();
        ids.sort();
        ids
    };
    // Listed for the digest, and the age cutoff still protects them.
    assert_eq!(
        ours(store.prune_candidates(&future, 10_000).await.unwrap()),
        ["sp-new", "sp-old"],
        "both superseded rows are prune candidates, the committed cursor row is not"
    );
    assert!(ours(store.prune_candidates(past, 10_000).await.unwrap()).is_empty());
    assert_eq!(
        store
            .prune_listed(past, &["sp-old".into(), "sp-new".into()])
            .await
            .unwrap(),
        0,
        "rows younger than the cutoff are not deleted"
    );
    // Deleted by the listed prune, as the engine's retention pass does...
    assert_eq!(
        store
            .prune_listed(&future, &["sp-old".into(), "sp-commit".into()])
            .await
            .unwrap(),
        1,
        "only the superseded row goes; the cursor row stays though named"
    );
    assert!(store.get_batch("sp-old").await.unwrap().is_none());
    // ...and by the unlisted one.
    while store.prune_committed_history(&future, 100).await.unwrap() > 0 {}
    assert!(store.get_batch("sp-new").await.unwrap().is_none());
    assert_eq!(
        store.get_batch("sp-commit").await.unwrap().map(|r| r.state),
        Some(BatchState::SourceCommitted),
        "the cursor row survives every prune"
    );
    assert_eq!(
        store.committed_cursors(SourceType::File).await.unwrap(),
        cursors_before,
        "pruning superseded rows moves no restart cursor"
    );
}

/// A committed Kafka row of `topic`/`partition` for group "g": `[start, end]`,
/// read from incarnation `topic_id` of the topic (`None` for a row written
/// before the id was recorded), created at `created`.
fn kafka_row(
    topic: &str,
    partition: i32,
    topic_id: Option<&str>,
    id: &str,
    (start, end): (i64, i64),
    created: &str,
) -> BatchRecord {
    let marker = ProgressMarker::Kafka {
        topic: topic.into(),
        partition,
        start_offset: start,
        end_offset: end,
        consumer_group: "g".into(),
        topic_id: topic_id.map(str::to_owned),
    };
    let mut r = sample_record(id);
    r.source_name = topic.into();
    r.progress_start = marker.clone();
    r.progress_end = marker;
    r.created_at = created.into();
    r
}

/// Walk `rec` to SOURCE_COMMITTED.
async fn commit_kafka_row(store: &dyn StateStore, rec: &BatchRecord) {
    store.save_batch_state(rec).await.unwrap();
    for st in LEGAL_WALK {
        store
            .update_batch_state(&rec.batch_id, st, &BatchPatch::default())
            .await
            .unwrap();
    }
}

/// `answer` as far as a restart resumes by it. A prune keeps that and may move
/// `first_start`, which
/// [`the_first_committed_offset_is_answered_for_each_topic_id`] checks.
fn resume_only(answer: CommittedKafkaOffset) -> CommittedKafkaOffset {
    CommittedKafkaOffset {
        first_start: None,
        ..answer
    }
}

/// The ledger's resume answers for one partition of group "g" of `topic`,
/// sorted by topic id (no id first).
async fn kafka_answers(
    store: &dyn StateStore,
    topic: &str,
    partition: i32,
) -> Vec<CommittedKafkaOffset> {
    let mut answers: Vec<CommittedKafkaOffset> = store
        .committed_kafka_offsets()
        .await
        .unwrap()
        .into_iter()
        .filter(|o| o.topic == topic && o.partition == partition && o.consumer_group == "g")
        .map(resume_only)
        .collect();
    answers.sort_by(|a, b| a.topic_id.cmp(&b.topic_id));
    answers
}

fn kafka_answer(
    topic: &str,
    partition: i32,
    topic_id: Option<&str>,
    end: i64,
    newest_end: Option<i64>,
) -> CommittedKafkaOffset {
    CommittedKafkaOffset {
        topic: topic.into(),
        partition,
        consumer_group: "g".into(),
        topic_id: topic_id.map(str::to_owned),
        end_offset: end,
        newest_end,
        first_start: None,
        passed_over: None,
    }
}

/// #614: the Kafka adapter resumes each partition from the ledger, not from
/// the group's committed offset, which an engine whose claim has moved on can
/// still overwrite. The answer is per (topic, partition, consumer group, topic
/// id): not a row of another partition or group, and not a row that is only
/// VERIFIED.
///
/// This test's rows carry NO topic id, as every row written before the id was
/// recorded: they keep the rule the ledger always had, the NEWEST committed
/// row's end, never a maximum - a topic recreated under the same name numbers
/// its offsets from zero again, and rows with no id cannot say which
/// incarnation they are of. The known-id rules are in
/// [`a_kafka_range_committed_below_a_newer_one_never_lowers_the_resume_point`]
/// and [`a_recreated_topic_resumes_from_its_own_incarnation`].
async fn committed_kafka_offsets_of_rows_with_no_topic_id_are_the_newest_row_of_each_partition_and_group(
    store: &dyn StateStore,
) {
    let topic = "kafka_resume_614";
    let row = |id: &str, partition: i32, group: &str, end: i64, created: &str| {
        let mut r = kafka_row(topic, partition, None, id, (0, end), created);
        let marker = ProgressMarker::Kafka {
            topic: topic.into(),
            partition,
            start_offset: 0,
            end_offset: end,
            consumer_group: group.into(),
            topic_id: None,
        };
        r.progress_start = marker.clone();
        r.progress_end = marker;
        r
    };
    let committed = [
        row("ko-p0-a", 0, "g", 9, "2030-01-01T00:00:01Z"),
        row("ko-p0-b", 0, "g", 19, "2030-01-01T00:00:02Z"),
        row("ko-p1", 1, "g", 4, "2030-01-01T00:00:03Z"),
        row("ko-p0-old-group", 0, "g-old", 99, "2030-01-01T00:00:04Z"),
        // Partition 2's topic was recreated: the newer row ends LOWER.
        row("ko-p2-old-topic", 2, "g", 500, "2030-01-01T00:00:05Z"),
        row("ko-p2-new-topic", 2, "g", 7, "2030-01-01T00:00:06Z"),
    ];
    for rec in &committed {
        commit_kafka_row(store, rec).await;
    }
    // Newer and higher, but only VERIFIED: never a resume point.
    let verified = row("ko-p0-verified", 0, "g", 29, "2030-01-01T00:00:09Z");
    store.save_batch_state(&verified).await.unwrap();
    for st in &LEGAL_WALK[..6] {
        store
            .update_batch_state("ko-p0-verified", *st, &BatchPatch::default())
            .await
            .unwrap();
    }

    let mut got: Vec<CommittedKafkaOffset> = store
        .committed_kafka_offsets()
        .await
        .unwrap()
        .into_iter()
        .filter(|o| o.topic == topic)
        .map(resume_only)
        .collect();
    got.sort_by(|a, b| (a.partition, &a.consumer_group).cmp(&(b.partition, &b.consumer_group)));
    let want = |partition: i32, group: &str, end: i64| CommittedKafkaOffset {
        topic: topic.into(),
        partition,
        consumer_group: group.into(),
        topic_id: None,
        end_offset: end,
        newest_end: Some(end),
        first_start: None,
        passed_over: None,
    };
    assert_eq!(
        got,
        vec![
            want(0, "g", 19),
            want(0, "g-old", 99),
            want(1, "g", 4),
            want(2, "g", 7),
        ],
        "one resume point per (topic, partition, consumer group) for rows with no topic id: the \
         newest committed row's"
    );
}

/// The Kafka window ranges and rows of the sequence a state-machine model
/// found reachable on one unit, shared by the resume and the prune checks.
/// `r0` is offsets 0..=9, `r1` is 10..=19. Every row is of the topic
/// incarnation `topic_id`.
///
/// 1. A (r0) reaches VERIFIED and its source commit fails; B (r1) reaches
///    VERIFIED. Crash.
/// 2. A's stored object is damaged while the engine is down.
/// 3. Recovery's re-check of A fails: A is FAILED, then REPLAY_REQUIRED, the
///    rewind goes to r0, and B is held.
/// 4. r0 is re-read as a NEW row C, created after B. C verifies and commits.
/// 5. Recovery retires A (SUPERSEDED) and commits B.
///
/// B (end 19) is committed with the higher end and was created earlier; C
/// (end 9) is committed with the lower end and was created later. `base` is
/// the day the rows are created on (`"2030-02-01"`), so a test can order two
/// incarnations.
async fn commit_the_a_b_c_sequence(
    store: &dyn StateStore,
    topic: &str,
    partition: i32,
    topic_id: Option<&str>,
    base: &str,
) {
    let row = |id: &str, range: (i64, i64), at: &str| {
        kafka_row(
            topic,
            partition,
            topic_id,
            id,
            range,
            &format!("{base}T{at}Z"),
        )
    };
    let p = BatchPatch::default();
    let a = format!("{topic}-a");
    let b = format!("{topic}-b");
    let c = format!("{topic}-c");
    // 1. A and B both reach VERIFIED; A's source commit failed.
    for (id, range, at) in [(&a, (0, 9), "00:00:01"), (&b, (10, 19), "00:00:02")] {
        store.save_batch_state(&row(id, range, at)).await.unwrap();
        for st in &LEGAL_WALK[..6] {
            store.update_batch_state(id, *st, &p).await.unwrap();
        }
    }
    // 3. A fails its re-check and is rewound.
    store.mark_failed(&a, "object damaged").await.unwrap();
    // 4. r0 is re-read as a new row, created after B, and commits.
    store
        .save_batch_state(&row(&c, (0, 9), "00:00:03"))
        .await
        .unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state(&c, st, &p).await.unwrap();
    }
    // 5. Recovery retires A and commits B.
    store
        .update_batch_state(&a, BatchState::Superseded, &p)
        .await
        .unwrap();
    store
        .update_batch_state(&b, BatchState::SourceCommitted, &p)
        .await
        .unwrap();
}

/// The resume point after the A, B, C sequence is B's end, not C's, when the
/// rows are of one topic id. Resuming from C re-archives r1, which B already
/// committed.
async fn a_kafka_range_committed_below_a_newer_one_never_lowers_the_resume_point(
    store: &dyn StateStore,
) {
    let topic = "kafka_resume_a_b_c";
    commit_the_a_b_c_sequence(store, topic, 0, Some("inc-1"), "2030-02-01").await;
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        vec![kafka_answer(topic, 0, Some("inc-1"), 19, Some(9))],
        "B committed r1 (end 19) although C, created after it, ended at 9: the adapter resumes \
         at end + 1, so 20 is right and 10 re-archives r1"
    );
}

/// A topic deleted and created again under the same name numbers its offsets
/// from zero, and the maximum over both logs would skip the new one's first
/// records. The ledger answers once per incarnation, each its own highest
/// end, and the adapter takes the one of the current topic id.
async fn a_recreated_topic_resumes_from_its_own_incarnation(store: &dyn StateStore) {
    let topic = "kafka_resume_recreated";
    // The old topic reached offset 500; the new one, a different id, started
    // at 0 and has archived 0..=7.
    for rec in [
        kafka_row(
            topic,
            0,
            Some("inc-old"),
            "rc-old-1",
            (0, 99),
            "2030-03-01T00:00:01Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-old"),
            "rc-old-2",
            (100, 500),
            "2030-03-01T00:00:02Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-new"),
            "rc-new-1",
            (0, 7),
            "2030-03-02T00:00:01Z",
        ),
    ] {
        commit_kafka_row(store, &rec).await;
    }
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        vec![
            kafka_answer(topic, 0, Some("inc-new"), 7, Some(7)),
            kafka_answer(topic, 0, Some("inc-old"), 500, None),
        ],
        "each incarnation keeps its own highest end, and the one holding the newest row is \
         marked: resuming at the old topic's 501 would skip the new topic's records 8 to 500"
    );
}

/// The adapter holds a topic's id for up to a minute, so ranges read just
/// after a recreate can carry the OLD id: an older row ending at 500 and a
/// newer row ending at 7 then share one id. The id's answer is 500 (its highest
/// end), and the fallback for an adapter that cannot learn the current id is
/// the newest row's own end, 7, as the ledger always resumed - never 500, which
/// would skip the new log's records 8 to 500.
async fn the_newest_rows_own_end_is_carried_when_it_ends_below_an_older_row_of_its_id(
    store: &dyn StateStore,
) {
    let topic = "kafka_resume_cache_window";
    for rec in [
        kafka_row(
            topic,
            0,
            Some("inc-old"),
            "cw-1",
            (100, 500),
            "2030-06-01T00:00:01Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-old"),
            "cw-2",
            (0, 7),
            "2030-06-02T00:00:01Z",
        ),
    ] {
        commit_kafka_row(store, &rec).await;
    }
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        vec![kafka_answer(topic, 0, Some("inc-old"), 500, Some(7))],
        "the answer of the id is its highest end, and it carries the newest row's own end"
    );
}

/// Where the committed ranges of each incarnation begin: a recreated topic
/// whose own ranges begin where the old one's end was not read from its
/// beginning. The lowest start the ledger holds, whatever the order the rows
/// were written in, and per topic id.
async fn the_first_committed_offset_is_answered_for_each_topic_id(store: &dyn StateStore) {
    let topic = "kafka_first_start";
    for (id, topic_id, range, at) in [
        ("fs-old", "inc-old", (0, 19), "2030-04-01T00:00:01Z"),
        ("fs-new-2", "inc-new", (30, 39), "2030-04-01T00:00:02Z"),
        ("fs-new-1", "inc-new", (20, 29), "2030-04-01T00:00:03Z"),
    ] {
        commit_kafka_row(store, &kafka_row(topic, 0, Some(topic_id), id, range, at)).await;
    }
    let mut starts: Vec<(Option<String>, Option<i64>)> = store
        .committed_kafka_offsets()
        .await
        .unwrap()
        .into_iter()
        .filter(|o| o.topic == topic)
        .map(|o| (o.topic_id, o.first_start))
        .collect();
    starts.sort();
    assert_eq!(
        starts,
        vec![
            (Some("inc-new".to_owned()), Some(20)),
            (Some("inc-old".to_owned()), Some(0)),
        ]
    );
}

/// Rows with no topic id and rows with one are never ranked against each
/// other, in either order: which incarnation an unknown row is of cannot be
/// told.
async fn rows_with_no_topic_id_are_never_compared_with_rows_of_a_known_one(store: &dyn StateStore) {
    let topic = "kafka_resume_mixed";
    // Written before the upgrade: no id, the higher end, the older row.
    // Written after it: an id, a lower end (the topic was recreated, or the
    // rows are simply newer - the ledger cannot tell).
    for rec in [
        kafka_row(
            topic,
            0,
            None,
            "mx-legacy-high",
            (0, 300),
            "2030-04-01T00:00:01Z",
        ),
        kafka_row(
            topic,
            0,
            None,
            "mx-legacy-low",
            (301, 310),
            "2030-04-01T00:00:02Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "mx-known-low",
            (0, 9),
            "2030-04-02T00:00:01Z",
        ),
    ] {
        commit_kafka_row(store, &rec).await;
    }
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        vec![
            kafka_answer(topic, 0, None, 310, None),
            kafka_answer(topic, 0, Some("inc-1"), 9, Some(9)),
        ],
        "no maximum across an unknown and a known id: the unknown rows answer with their \
         newest row's end, the known id with its own"
    );
}

async fn empty_store_is_empty(store: &dyn StateStore) {
    assert!(
        store.list_batches().await.unwrap().is_empty(),
        "a fresh store must start empty"
    );
}

async fn save_and_reload(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("save-1"))
        .await
        .unwrap();
    let got = store.get_batch("save-1").await.unwrap().unwrap();
    assert_eq!(got.state, BatchState::Batching);
    assert_eq!(got.source_name, "app_events");
    assert_eq!(got.tenant, "default");
}

async fn duplicate_save_is_rejected(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("dup-1"))
        .await
        .unwrap();
    // A second insert of the same batch_id must FAIL, never silently overwrite a
    // row that might already be committed.
    let err = store.save_batch_state(&sample_record("dup-1")).await;
    assert!(err.is_err(), "duplicate batch_id must be rejected");
}

/// #625: the insert is the one write that does not go through the state
/// machine, so a row born in any state but BATCHING skips every check behind
/// it - born VERIFIED, it can be committed without ever having been verified.
async fn insert_refuses_any_state_but_batching(store: &dyn StateStore) {
    let not_initial = [
        BatchState::Discovered,
        BatchState::Sealed,
        BatchState::Compressed,
        BatchState::Checksummed,
        BatchState::ObjectUploaded,
        BatchState::ManifestUploaded,
        BatchState::Verified,
        BatchState::SourceCommitted,
        BatchState::Failed,
        BatchState::ReplayRequired,
        BatchState::Superseded,
    ];
    for st in not_initial {
        let id = format!("born-{}", st.as_str());
        let mut rec = sample_record(&id);
        rec.state = st;
        let result = store.save_batch_state(&rec).await;
        assert!(
            matches!(
                result,
                Err(VtopError::InvalidStateForOperation {
                    expected: BatchState::Batching,
                    actual,
                }) if actual == st
            ),
            "an insert as {st:?} must be refused as not BATCHING, got {result:?}"
        );
        assert!(
            store.get_batch(&id).await.unwrap().is_none(),
            "a refused insert as {st:?} must leave no row"
        );
    }
    store
        .save_batch_state(&sample_record("born-batching"))
        .await
        .expect("an insert as BATCHING must be accepted");
    assert_eq!(
        store
            .get_batch("born-batching")
            .await
            .unwrap()
            .unwrap()
            .state,
        BatchState::Batching
    );
}

async fn get_missing_returns_none(store: &dyn StateStore) {
    assert!(store.get_batch("does-not-exist").await.unwrap().is_none());
}

async fn rejects_commit_before_verified(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("early-1"))
        .await
        .unwrap();
    let p = BatchPatch::default();
    // SOURCE_COMMITTED is reachable ONLY from VERIFIED, so commit must be refused
    // from EVERY state that precedes it - not just the initial one. A backend
    // that guards Batching but slips on, say, ManifestUploaded would still be a
    // data-loss bug. Walk through each pre-verified state and assert refusal at
    // each, confirming the state is left unchanged.
    let pre_verified = [
        BatchState::Batching, // the initial state (no advance needed)
        BatchState::Sealed,
        BatchState::Compressed,
        BatchState::Checksummed,
        BatchState::ObjectUploaded,
        BatchState::ManifestUploaded,
    ];
    for st in pre_verified {
        if st != BatchState::Batching {
            store.update_batch_state("early-1", st, &p).await.unwrap();
        }
        let err = store.mark_source_committed("early-1").await.unwrap_err();
        assert!(
            matches!(err, VtopError::CommitBeforeVerified { .. }),
            "commit must be refused from {st:?}, got {err:?}"
        );
        let cur = store.get_batch("early-1").await.unwrap().unwrap().state;
        assert_eq!(cur, st, "a rejected commit must leave the state unchanged");
    }
    // From VERIFIED - and only from VERIFIED - the commit is finally allowed.
    store
        .update_batch_state("early-1", BatchState::Verified, &p)
        .await
        .unwrap();
    store.mark_source_committed("early-1").await.unwrap();
    assert_eq!(
        store.get_batch("early-1").await.unwrap().unwrap().state,
        BatchState::SourceCommitted
    );
}

async fn full_legal_walk_commits(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("walk-1"))
        .await
        .unwrap();
    let p = BatchPatch::default();
    for st in LEGAL_WALK {
        store.update_batch_state("walk-1", st, &p).await.unwrap();
    }
    let got = store.get_batch("walk-1").await.unwrap().unwrap();
    assert_eq!(got.state, BatchState::SourceCommitted);
    assert!(!got.is_incomplete(), "a committed batch is not incomplete");
}

async fn mark_failed_from_any_state(store: &dyn StateStore) {
    // FAILED is legal from any non-terminal state.
    store
        .save_batch_state(&sample_record("fail-1"))
        .await
        .unwrap();
    store.mark_failed("fail-1", "boom").await.unwrap();
    let got = store.get_batch("fail-1").await.unwrap().unwrap();
    assert_eq!(got.state, BatchState::Failed);
    assert_eq!(got.error_message.as_deref(), Some("boom"));
}

async fn lists_incomplete_and_failed(store: &dyn StateStore) {
    store
        .save_batch_state(&sample_record("list-inc"))
        .await
        .unwrap();
    store
        .save_batch_state(&sample_record("list-fail"))
        .await
        .unwrap();
    store.mark_failed("list-fail", "nope").await.unwrap();

    let incomplete = store.list_incomplete_batches().await.unwrap();
    // Everything saved by earlier checks that has not reached SOURCE_COMMITTED is
    // incomplete; assert the two we just added are present rather than an exact
    // count, so the check is independent of the others on a shared store.
    let inc_ids: Vec<_> = incomplete.iter().map(|b| b.batch_id.as_str()).collect();
    assert!(inc_ids.contains(&"list-inc"));
    assert!(inc_ids.contains(&"list-fail"));
    assert!(
        !inc_ids.contains(&"walk-1"),
        "committed batch must not be incomplete"
    );

    let failed = store.list_failed_batches().await.unwrap();
    let fail_ids: Vec<_> = failed.iter().map(|b| b.batch_id.as_str()).collect();
    assert!(fail_ids.contains(&"list-fail"));
    assert!(fail_ids.contains(&"fail-1"));
}

/// The rows the engine checks before it commits a VERIFIED row that waited
/// (the `verification-failed` DR drill): the COMMITTED rows of one source
/// whose object has one digest. Not a row that is only VERIFIED (it has not
/// committed anything), not a row of another source or source type, and not
/// a row with another digest or none. Public so `store.rs` runs it against
/// the trait's default as well, which neither SQL store uses.
pub async fn committed_batches_with_digest_are_the_committed_rows_of_one_source(
    store: &dyn StateStore,
) {
    // A file row carries a file marker; a Kafka row keeps the sample's.
    let row = |id: &str, source_type: SourceType, name: &str| {
        let mut r = sample_record(id);
        if source_type == SourceType::File {
            let marker = |at: u64| ProgressMarker::File {
                path: name.into(),
                inode: Some(7),
                start_byte: at,
                end_byte: at,
                file_size: 10,
                mtime: String::new(),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: None,
                prefix_digest: None,
                born: None,
            };
            r.progress_start = marker(0);
            r.progress_end = marker(10);
        }
        r.source_type = source_type;
        r.source_name = name.into();
        r
    };
    // Walk a row to `to`, recording `digest` with its object.
    let walk = |id: &'static str, digest: Option<&'static str>, to: BatchState| async move {
        for st in LEGAL_WALK {
            let patch = BatchPatch {
                object_uri: (st == BatchState::ObjectUploaded).then(|| format!("s3://b/{id}")),
                object_sha256: digest
                    .filter(|_| st == BatchState::ObjectUploaded)
                    .map(str::to_owned),
                ..Default::default()
            };
            store.update_batch_state(id, st, &patch).await.unwrap();
            if st == to {
                break;
            }
        }
    };
    for (id, source_type, name, digest, to) in [
        // The two this source committed with the digest.
        (
            "dig-a",
            SourceType::File,
            "/dig.log",
            Some("d1"),
            BatchState::SourceCommitted,
        ),
        (
            "dig-b",
            SourceType::File,
            "/dig.log",
            Some("d1"),
            BatchState::SourceCommitted,
        ),
        // Only VERIFIED: it has committed nothing.
        (
            "dig-verified",
            SourceType::File,
            "/dig.log",
            Some("d1"),
            BatchState::Verified,
        ),
        // Another digest, and none.
        (
            "dig-other",
            SourceType::File,
            "/dig.log",
            Some("d2"),
            BatchState::SourceCommitted,
        ),
        (
            "dig-none",
            SourceType::File,
            "/dig.log",
            None,
            BatchState::SourceCommitted,
        ),
        // Another source, and another source type of the same name.
        (
            "dig-elsewhere",
            SourceType::File,
            "/other.log",
            Some("d1"),
            BatchState::SourceCommitted,
        ),
        (
            "dig-kafka",
            SourceType::Kafka,
            "/dig.log",
            Some("d1"),
            BatchState::SourceCommitted,
        ),
    ] {
        store
            .save_batch_state(&row(id, source_type, name))
            .await
            .unwrap();
        walk(id, digest, to).await;
    }
    let mut found: Vec<String> = store
        .committed_batches_with_digest(SourceType::File, "/dig.log", "d1")
        .await
        .unwrap()
        .into_iter()
        .map(|r| {
            assert_eq!(r.state, BatchState::SourceCommitted, "{r:?}");
            assert_eq!(r.object_uri, Some(format!("s3://b/{}", r.batch_id)));
            r.batch_id
        })
        .collect();
    found.sort();
    assert_eq!(
        found,
        ["dig-a", "dig-b"],
        "the committed rows of /dig.log with digest d1, and only those"
    );
    assert!(
        store
            .committed_batches_with_digest(SourceType::File, "/dig.log", "nothing")
            .await
            .unwrap()
            .is_empty(),
        "a digest no row has finds nothing"
    );
}

/// Which of two rows was made first. Rows of one time, a row and itself, and a
/// row that is gone have no order. Public for the trait's default.
pub async fn the_older_of_two_rows_is_told_by_the_ledger(store: &dyn StateStore) {
    for (id, second) in [("made-1", 1), ("made-2", 2), ("made-3", 2)] {
        let mut row = sample_record(id);
        row.created_at = format!("2026-01-01T00:00:{second:02}.000000000+00:00");
        store.save_batch_state(&row).await.unwrap();
    }
    for (older, newer, is_before) in [
        ("made-1", "made-2", true),
        ("made-1", "made-3", true),
        ("made-2", "made-1", false),
        ("made-2", "made-3", false),
        ("made-3", "made-2", false),
        ("made-1", "made-1", false),
        ("made-1", "made-gone", false),
        ("made-gone", "made-1", false),
    ] {
        let told = store.was_made_before(older, newer).await.unwrap();
        assert_eq!(told, is_before, "{older} before {newer}");
    }
    // The same for all of them at once, where more than the time is kept.
    let ids = ["made-3", "made-1", "made-gone", "made-2"].map(str::to_owned);
    if let Some(order) = store.written_order(&ids).await.unwrap() {
        assert_eq!(order.len(), 3, "{order:?}");
        let is_rising = order["made-1"] < order["made-2"] && order["made-2"] < order["made-3"];
        assert!(is_rising, "{order:?}");
    }
}

/// The committed rows of one path, the newest first, each once whatever the
/// size of a page, also where two were created at the same time. Not a row that
/// is only VERIFIED, and not one of another path or source type. A row is of
/// the path its marker names, whatever its source name. Public for the trait's
/// default, as the test above.
pub async fn committed_batches_of_a_path_are_read_a_page_at_a_time(store: &dyn StateStore) {
    let at = |second: u32| format!("2026-01-01T00:00:{second:02}.000000000+00:00");
    for (id, source_type, name, path, second, to) in [
        (
            "of-1",
            SourceType::File,
            "/of.log",
            "/of.log",
            1,
            "committed",
        ),
        (
            "of-2",
            SourceType::File,
            "a name",
            "/of.log",
            2,
            "committed",
        ),
        (
            "of-3",
            SourceType::File,
            "/of.log",
            "/of.log",
            2,
            "committed",
        ),
        (
            "of-4",
            SourceType::File,
            "/of.log",
            "/of.log",
            3,
            "committed",
        ),
        (
            "of-5",
            SourceType::File,
            "/of.log",
            "/of.log",
            4,
            "verified",
        ),
        (
            "of-6",
            SourceType::File,
            "/of.log",
            "/of.log.1",
            5,
            "committed",
        ),
        (
            "of-7",
            SourceType::SyslogSpool,
            "/of.log",
            "/of.log",
            6,
            "committed",
        ),
    ] {
        let mut row = sample_record(id);
        let marker = |end: u64| ProgressMarker::File {
            path: path.into(),
            inode: Some(7),
            start_byte: 0,
            end_byte: end,
            file_size: 10,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        (row.progress_start, row.progress_end) = (marker(0), marker(10));
        row.source_type = source_type;
        row.source_name = name.into();
        row.created_at = at(second);
        store.save_batch_state(&row).await.unwrap();
        for state in LEGAL_WALK {
            if to == "verified" && state == BatchState::SourceCommitted {
                break;
            }
            let patch = BatchPatch::default();
            store.update_batch_state(id, state, &patch).await.unwrap();
        }
    }
    for limit in [1, 2, 3, 100] {
        let mut found: Vec<String> = Vec::new();
        let mut below: Option<(String, String)> = None;
        loop {
            let page = store
                .committed_batches_of_path(
                    SourceType::File,
                    "/of.log",
                    below.as_ref().map(|(at, id)| (at.as_str(), id.as_str())),
                    limit,
                )
                .await
                .unwrap();
            assert!(page.len() <= limit as usize, "a page of {limit}");
            let Some(last) = page.last() else { break };
            below = Some((last.created_at.clone(), last.batch_id.clone()));
            found.extend(page.into_iter().map(|row| row.batch_id));
            assert!(found.len() < 8, "the pages do not end: {found:?}");
        }
        assert_eq!(found, ["of-4", "of-3", "of-2", "of-1"], "pages of {limit}");
    }
    // The same of the closed ones, which are not among those.
    for id in ["of-1", "of-3"] {
        let mut row = store.get_batch(id).await.unwrap().unwrap();
        row.batch_id = format!("closed-{id}");
        row.state = BatchState::Batching;
        store.save_batch_state(&row).await.unwrap();
        for state in [BatchState::Failed, BatchState::Superseded] {
            let patch = BatchPatch::default();
            let to = store.update_batch_state(&row.batch_id, state, &patch);
            to.await.unwrap();
        }
    }
    let of = SourceType::File;
    let all = store.superseded_batches_of_path(of.clone(), "/of.log", None, 100);
    let all = all.await.unwrap();
    let ids: Vec<&str> = all.iter().map(|row| row.batch_id.as_str()).collect();
    assert_eq!(ids, ["closed-of-3", "closed-of-1"]);
    let below = Some((all[0].created_at.as_str(), all[0].batch_id.as_str()));
    for (below, is) in [(None, "closed-of-3"), (below, "closed-of-1")] {
        let page = store.superseded_batches_of_path(of.clone(), "/of.log", below, 1);
        let page = page.await.unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].batch_id, is);
    }
}

/// #77: recovery seeds byte-offset cursors from a store-side aggregate, so
/// the aggregate must return the per-path MAX over COMMITTED rows only —
/// uncommitted progress must never advance a cursor.
async fn max_committed_end_bytes_aggregates_in_store(store: &dyn StateStore) {
    let file_marker = |path: &str, end: u64| ProgressMarker::File {
        path: path.into(),
        inode: None,
        start_byte: 0,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let mk = |id: &str, path: &str, end: u64| {
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.source_name = path.to_string();
        r.progress_start = file_marker(path, 0);
        r.progress_end = file_marker(path, end);
        r
    };
    // Two committed generations for /a.log (100 then 250), one for /b.log,
    // and an UNCOMMITTED 999 for /a.log that must not win.
    for (id, path, end, commit) in [
        ("agg-1", "/a.log", 100, true),
        ("agg-2", "/a.log", 250, true),
        ("agg-3", "/b.log", 40, true),
        ("agg-4", "/a.log", 999, false),
    ] {
        store.save_batch_state(&mk(id, path, end)).await.unwrap();
        if commit {
            let p = BatchPatch::default();
            for st in LEGAL_WALK {
                store.update_batch_state(id, st, &p).await.unwrap();
            }
        }
    }

    let mut got = store
        .max_committed_end_bytes(SourceType::File)
        .await
        .unwrap();
    got.sort();
    got.retain(|(p, _)| p == "/a.log" || p == "/b.log");
    assert_eq!(
        got,
        vec![("/a.log".to_string(), 250), ("/b.log".to_string(), 40)],
        "per-path MAX over committed rows only (uncommitted 999 must not win)"
    );
    // Kafka rows exist in the store (from earlier checks) but are a different
    // source_type: they must not appear in a File aggregate.
    assert!(
        store
            .max_committed_end_bytes(SourceType::Kafka)
            .await
            .unwrap()
            .iter()
            .all(|(p, _)| !p.is_empty()),
        "kafka markers have no path field; the aggregate must not fabricate one"
    );
}

/// #748: the digest of every byte below the end that the NEWEST committed
/// row of a file recorded (newest by `created_at`, then `batch_id`, as the
/// cursor queries order them) is handed to the seed and to the copy proof by
/// both cursor queries and both backends, read out of the stored JSON. A newest
/// row without one (written before the field) answers "unknown", never an
/// older row's digest, and so does a stored value no writer produces.
async fn committed_cursors_carry_the_newest_rows_prefix_digest(store: &dyn StateStore) {
    use vtop_core::checksum::PrefixChain;
    use vtop_core::types::PrefixDigest;
    let digest = |bytes: &[u8]| {
        let mut chain = PrefixChain::new();
        chain.update(bytes);
        chain.digest()
    };
    let file = |path: &str, end: u64, prefix: Option<PrefixDigest>| ProgressMarker::File {
        path: path.into(),
        inode: Some(21),
        start_byte: 0,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: prefix,
        born: None,
    };
    let (older, newer) = (digest(b"one\n"), digest(b"one\ntwo\n"));
    let p = BatchPatch::default();
    let commit = |id: &'static str, marker: ProgressMarker| {
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.progress_start = marker.clone();
        r.progress_end = marker;
        r
    };
    for (id, marker) in [
        ("pd-1", file("/pd.log", 4, Some(older.clone()))),
        ("pd-2", file("/pd.log", 8, Some(newer.clone()))),
        ("pd-3", file("/pd-legacy.log", 4, Some(older.clone()))),
        ("pd-4", file("/pd-legacy.log", 8, None)),
    ] {
        store.save_batch_state(&commit(id, marker)).await.unwrap();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // A stored value this build does not write (another block size: a later
    // release, or a corruption) is stored as it is, and read as unknown.
    let odd = PrefixDigest {
        block: 4096,
        ..newer.clone()
    };
    store
        .save_batch_state(&commit("pd-5", file("/pd-odd.log", 8, Some(odd))))
        .await
        .unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state("pd-5", st, &p).await.unwrap();
    }
    let by_path = store.committed_cursors(SourceType::File).await.unwrap();
    let by_file = store
        .committed_cursors_by_file(SourceType::File)
        .await
        .unwrap();
    for (query, rows) in [("by path", &by_path), ("by file", &by_file)] {
        let of = |path: &str| {
            rows.iter()
                .find(|c| c.path == path)
                .unwrap_or_else(|| panic!("{query}: no cursor for {path}: {rows:?}"))
                .prefix_digest
                .clone()
        };
        assert_eq!(
            of("/pd.log"),
            Some(newer.clone()),
            "{query}: the newest row's"
        );
        assert_eq!(
            of("/pd-legacy.log"),
            None,
            "{query}: the newest row predates the field: unknown, not an older row's digest"
        );
        assert_eq!(
            of("/pd-odd.log"),
            None,
            "{query}: not one this build writes"
        );
    }
}

/// A row of a file or a spool over `start..end`, as an adapter marks it.
fn range_row(id: &str, spool: bool, path: &str, inode: u64, start: u64, end: u64) -> BatchRecord {
    let last = id.bytes().last().unwrap_or(b'0') as char;
    let marker = |at: u64| {
        if spool {
            ProgressMarker::SyslogSpool {
                spool_id: "spool".into(),
                path: path.into(),
                inode: Some(inode),
                start_byte: start,
                end_byte: at,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(end),
                content_fingerprint: None,
                born: None,
            }
        } else {
            ProgressMarker::File {
                path: path.into(),
                inode: Some(inode),
                start_byte: start,
                end_byte: at,
                file_size: end,
                mtime: format!("2026-01-01T00:00:0{last}+00:00"),
                content_fingerprint: None,
                tail_fingerprint: None,
                ctime: Some(format!("2026-01-01T00:01:0{last}+00:00")),
                prefix_digest: None,
                born: None,
            }
        }
    };
    let mut r = sample_record(id);
    r.source_type = if spool {
        SourceType::SyslogSpool
    } else {
        SourceType::File
    };
    r.source_name = "dir-src".into();
    r.progress_start = marker(start);
    r.progress_end = marker(end);
    r
}

async fn walk_to_committed(store: &dyn StateStore, rec: &BatchRecord) {
    let mut rec = rec.clone();
    rec.created_at = chrono::Utc::now().to_rfc3339();
    store.save_batch_state(&rec).await.unwrap();
    for st in LEGAL_WALK {
        store
            .update_batch_state(&rec.batch_id, st, &BatchPatch::default())
            .await
            .unwrap();
    }
    // Rows of one battery are told apart by when they were created.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
}

/// A committed row of a range below the position of its file moves no restart
/// back: both cursor queries answer the marker the row carries, and every
/// read of the row gives it back. A row after it stands for itself again.
async fn a_row_below_the_position_carries_where_its_file_resumes(store: &dyn StateStore) {
    for spool in [false, true] {
        let source_type = if spool {
            SourceType::SyslogSpool
        } else {
            SourceType::File
        };
        let path = format!("/resume-{spool}.log");
        let id = |n: u32| format!("rs-{spool}-{n}");
        let high = range_row(&id(1), spool, &path, 7, 60, 90);
        walk_to_committed(store, &high).await;
        // Two of them, one after the other: the second carries what the first
        // does, not the first one's own end.
        for (n, start, end) in [(2, 0, 30), (3, 30, 60)] {
            let mut low = range_row(&id(n), spool, &path, 7, start, end);
            low.resume = Some(high.progress_end.clone());
            walk_to_committed(store, &low).await;
            let read = store.get_batch(&id(n)).await.unwrap().unwrap();
            assert_eq!(read.resume.as_ref(), Some(&high.progress_end));
            assert_eq!(read.progress_end, low.progress_end, "its own end stays");
            assert_eq!(read.resumes_from(), &high.progress_end);
            for (query, rows) in [
                (
                    "by path",
                    store.committed_cursors(source_type.clone()).await,
                ),
                (
                    "by file",
                    store.committed_cursors_by_file(source_type.clone()).await,
                ),
            ] {
                let rows = rows.unwrap();
                let cursor = rows.iter().find(|c| c.path == path).unwrap();
                assert_eq!(cursor.end_byte, 90, "{query}, row {n}: {cursor:?}");
                assert_eq!(cursor.observed_size, Some(90), "{query}, row {n}");
                assert_eq!(cursor.inode, Some(7), "{query}, row {n}");
                assert_eq!(cursor.batch_records, None, "{query}, row {n}");
                if !spool {
                    let mtime = Some("2026-01-01T00:00:01+00:00");
                    let ctime = Some("2026-01-01T00:01:01+00:00");
                    assert_eq!(cursor.observed_mtime.as_deref(), mtime, "{query}");
                    assert_eq!(cursor.observed_ctime.as_deref(), ctime, "{query}");
                }
            }
        }
        // Not in what is hashed, signed or listed: the ledger only.
        let row = store.get_batch(&id(3)).await.unwrap().unwrap();
        assert!(!serde_json::to_string(&row).unwrap().contains("\"resume\""));
        walk_to_committed(store, &range_row(&id(4), spool, &path, 7, 90, 120)).await;
        let rows = store.committed_cursors(source_type).await.unwrap();
        let cursor = rows.iter().find(|c| c.path == path).unwrap();
        assert_eq!(cursor.end_byte, 120, "the next batch of the file");
    }
}

/// The time the file was made is the one of the newest row's end marker, or of
/// the marker its file resumes from. A row without one, or with text that is no
/// time, does not take an older row's: that can be of another file.
async fn committed_cursors_say_when_the_file_of_the_newest_row_was_made(store: &dyn StateStore) {
    let at = |second: u32| Some(format!("2026-01-01T00:00:{second:02}.000000005+00:00"));
    for (kind, spool) in [("file", false), ("spool", true)] {
        let path = format!("/made-{kind}.log");
        let mut resumes = range_row("made-r", spool, &path, 7, 0, 50);
        resumes.progress_end = resumes.progress_end.with_born(at(9));
        for (n, born, resume, want) in [
            (0, None, None, None),
            (1, at(1), None, at(1)),
            (2, at(2), None, at(2)),
            (3, Some("yesterday".to_owned()), None, None),
            (4, at(4), Some(resumes.progress_end.clone()), at(9)),
            (5, None, None, None),
        ] {
            let id = format!("made-{kind}-{n}");
            let mut row = range_row(&id, spool, &path, 7, n * 10, n * 10 + 10);
            // Of the end alone: the start of a file's row has none.
            row.progress_end = row.progress_end.with_born(born);
            row.resume = resume;
            let source_type = row.source_type.clone();
            walk_to_committed(store, &row).await;
            for cursors in [
                store.committed_cursors(source_type.clone()).await,
                store.committed_cursors_by_file(source_type).await,
            ] {
                let cursors = cursors.unwrap();
                let cursor = cursors.iter().find(|c| c.path == path).unwrap();
                assert_eq!(cursor.observed_born, want, "{id}: {cursor:?}");
            }
        }
    }
}

/// `newest_of_file` and `committed_over`: the newest committed row of the file
/// asked about, and the ones that overlap the range, oldest first; no row of another file, another
/// inode, another source or another state, none that only touches it, and none
/// that does not come after the one named.
pub async fn committed_over_answers_the_newest_and_the_overlapping_rows_of_one_file(
    store: &dyn StateStore,
) {
    let path = "/over.log";
    for rec in [
        range_row("ov-below", false, path, 3, 0, 10),
        range_row("ov-in", false, path, 3, 10, 20),
        range_row("ov-across", false, path, 3, 15, 40),
        range_row("ov-inode", false, path, 4, 10, 40),
        range_row("ov-path", false, "/over.log.1", 3, 10, 40),
        range_row("ov-spool", true, path, 3, 10, 40),
        range_row("ov-above", false, path, 3, 40, 50),
    ] {
        walk_to_committed(store, &rec).await;
    }
    for (id, state) in [("ov-failed", true), ("ov-open", false)] {
        let rec = range_row(id, false, path, 3, 10, 40);
        store.save_batch_state(&rec).await.unwrap();
        if state {
            store.mark_failed(id, "refused").await.unwrap();
        }
    }
    let ids = |rows: &[BatchRecord]| -> Vec<String> {
        rows.iter().map(|row| row.batch_id.clone()).collect()
    };
    let ask = |inode, range| store.committed_over(SourceType::File, path, inode, range, ("", ""));
    for (inode, range, over) in [
        (3, 10..40, vec!["ov-in", "ov-across"]),
        (4, 0..5, vec![]),
        (5, 0..50, vec![]),
    ] {
        let answer = ask(inode, range).await.unwrap();
        assert!(matches!(answer, CommittedOver::All(_)), "{answer:?}");
        assert_eq!(ids(answer.found()), over, "inode {inode}");
    }
    let of_kind = [SourceType::File, SourceType::SyslogSpool];
    let [file, spool] = of_kind;
    // The path has five rows of files. So many are looked at.
    for (of, inode, limit, newest) in [
        (&file, 3, 5, Some("ov-above")),
        (&file, 4, 5, Some("ov-inode")),
        (&file, 5, 5, None),
        (&spool, 3, 5, Some("ov-spool")),
        (&spool, 4, 5, None),
    ] {
        let answer = store.newest_of_file(of.clone(), path, inode, None, limit);
        match (answer.await.unwrap(), newest) {
            (Newest::Is(rows), Some(newest)) => assert_eq!(ids(&rows), [newest]),
            (Newest::Absent, None) => {}
            (answer, _) => panic!("{of} {inode}: {answer:?}, not {newest:?}"),
        }
    }
    let answer = store.newest_of_file(file, path, 5, None, 4).await.unwrap();
    assert!(
        matches!(answer, Newest::NotKnown),
        "of more rows: {answer:?}"
    );
    // By the time first and then by the id, as the rows are ordered.
    let first = store.get_batch("ov-in").await.unwrap().unwrap().created_at;
    for (id, over) in [
        ("ov-im", vec!["ov-in", "ov-across"]),
        ("ov-in", vec!["ov-across"]),
        ("ov-io", vec!["ov-across"]),
    ] {
        let after = (first.as_str(), id);
        let answer = store.committed_over(SourceType::File, path, 3, 10..40, after);
        let answer = answer.await.unwrap();
        assert_eq!(ids(answer.found()), over, "after {id}");
    }
}

/// The rows of many files as they can come to be in a ledger: ranges in a line,
/// with gaps, over one another and from the first byte again; files that were
/// renamed, inodes that were used again, windows that failed, rows created in
/// one second or at one instant, and clocks that were set back. In the order
/// they are written. The same ones at each call.
fn histories() -> Vec<Vec<BatchRecord>> {
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut below = move |limit: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) % limit
    };
    let day = chrono::DateTime::parse_from_rfc3339("2026-01-01T12:00:00Z").unwrap();
    let mut all = Vec::new();
    for history in 0..60 {
        let spool = history % 4 == 3;
        let (mut inode, mut at, mut clock) = (7, 0_u64, 0_i64);
        let mut rows = Vec::new();
        for _ in 0..24 {
            match below(12) {
                0 | 1 => (inode, at) = (7 + below(3), 0),
                2 => at += below(30),
                3 | 4 => at = at.saturating_sub(below(60)),
                _ => {}
            }
            // In milliseconds: most rows are near one another.
            clock += match below(10) {
                0 => -(below(20_000) as i64),
                1..=3 => 0,
                4..=7 => below(400) as i64,
                _ => below(5_000) as i64,
            };
            let name = if below(6) == 0 { ".1" } else { "" };
            let path = format!("/gen-{history}.log{name}");
            let kind = if below(6) == 0 { "failed" } else { "kept" };
            let id = format!("gen-{kind}-{:05}-{}", below(100_000), rows.len());
            let end = at + 1 + below(40);
            let mut row = range_row(&format!("{id}-{history}"), spool, &path, inode, at, end);
            row.created_at = (day + chrono::Duration::milliseconds(clock)).to_rfc3339();
            row.created_at = crate::store::canonical_created_at(&row.created_at);
            rows.push(row);
            at = end;
        }
        all.push(rows);
    }
    all
}

/// Write the rows of the histories; the store's test then runs
/// [`COMMIT_THE_HISTORIES`].
pub async fn write_the_histories(store: &dyn StateStore) {
    for row in histories().iter().flatten() {
        store.save_batch_state(row).await.unwrap();
    }
}

/// All rows of the histories are committed, but for the windows that failed.
pub const COMMIT_THE_HISTORIES: &str = "\
    UPDATE batches SET state = 'failed' WHERE batch_id LIKE 'gen-failed-%'; \
    UPDATE batches SET state = 'verified' WHERE batch_id LIKE 'gen-kept-%'; \
    UPDATE batches SET state = 'source_committed' WHERE batch_id LIKE 'gen-kept-%';";

/// One question for `committed_over`.
#[derive(Debug)]
pub struct CommittedQuestion {
    pub source_type: SourceType,
    pub path: String,
    pub inode: u64,
    pub range: std::ops::Range<u64>,
    pub after: (String, String),
}

/// For each row of the histories: what is committed over its range since it was
/// written, of its file and of another inode at its path, and what is over a
/// wider range at all.
pub fn questions_of_the_histories() -> Vec<CommittedQuestion> {
    let mut questions = Vec::new();
    for row in histories().iter().flatten() {
        let (ProgressMarker::File {
            path,
            inode: Some(inode),
            start_byte,
            end_byte,
            ..
        }
        | ProgressMarker::SyslogSpool {
            path,
            inode: Some(inode),
            start_byte,
            end_byte,
            ..
        }) = &row.progress_end
        else {
            unreachable!("a row of a file or a spool");
        };
        let (from, to) = (*start_byte, *end_byte);
        let written = (row.created_at.clone(), row.batch_id.clone());
        for (inode, range, after) in [
            (*inode, from..to, written.clone()),
            (7 + (*inode - 6) % 4, from..to, written),
            (*inode, from / 2..to + 20, Default::default()),
        ] {
            questions.push(CommittedQuestion {
                source_type: row.source_type.clone(),
                path: path.clone(),
                inode,
                range,
                after,
            });
        }
    }
    questions
}

/// How many of the answers show something, so that a comparison of empty
/// answers does not count for one.
#[derive(Debug, Default)]
pub struct AnswersSeen {
    none: u32,
    two_newest: u32,
    over: u32,
    before: u32,
    from: u32,
}

/// The newest rows of a file and the ones over a range of it, found by reading
/// every row of its path.
pub type OfTheWholePath = (Vec<BatchRecord>, Vec<BatchRecord>);

impl AnswersSeen {
    /// The answers of `store` are those of the whole path, less the rows that do
    /// not come after the one named. `is_from`: a row of the file begins at the
    /// first byte of the range, or below it.
    pub async fn compare(
        &mut self,
        store: &dyn StateStore,
        ask: &CommittedQuestion,
        (whole_newest, whole_over): OfTheWholePath,
        is_from: bool,
    ) {
        let after = (ask.after.0.as_str(), ask.after.1.as_str());
        let of = (ask.source_type.clone(), ask.range.clone());
        let answer = store.committed_over(of.0, &ask.path, ask.inode, of.1, after);
        let answer = answer.await.unwrap();
        let CommittedOver::All(found) = answer else {
            panic!("a short history, {ask:?}");
        };
        let newest = store.newest_of_file(ask.source_type.clone(), &ask.path, ask.inode, None, 100);
        let newest = match newest.await.unwrap() {
            Newest::Is(rows) => rows,
            Newest::Absent => Vec::new(),
            Newest::NotKnown => panic!("a short history, {ask:?}"),
        };
        let from = ask.range.start;
        let from = store.is_committed_from(ask.source_type.clone(), &ask.path, ask.inode, from);
        assert_eq!(from.await.unwrap(), is_from, "from, {ask:?}");
        let (over, before): (Vec<_>, Vec<_>) = whole_over
            .into_iter()
            .partition(|row| (row.created_at.as_str(), row.batch_id.as_str()) > after);
        self.none += u32::from(whole_newest.is_empty());
        self.two_newest += u32::from(whole_newest.len() == 2);
        self.from += u32::from(is_from);
        self.over += u32::from(!over.is_empty());
        self.before += u32::from(!before.is_empty());
        let all = |rows: &[BatchRecord]| format!("{rows:#?}");
        assert_eq!(all(&newest), all(&whole_newest), "newest, {ask:?}");
        assert_eq!(all(&found), all(&over), "over, {ask:?}");
    }

    /// The histories had cases of each kind. `by_writing`: the store knows the
    /// order in which its rows were written, as SQLite does.
    pub fn check(&self, by_writing: bool) {
        let kinds = [self.none, self.over, self.before, self.from];
        assert!(kinds.iter().all(|seen| *seen >= 100), "{self:?}");
        assert_eq!(self.two_newest >= 100, by_writing, "{self:?}");
    }
}

/// The answers with low limits, as a path with a long history has them, held
/// against the ones of the whole path.
#[derive(Debug, Default)]
pub struct PartsSeen {
    whole: u32,
    part: u32,
    archived: u32,
    not_known: u32,
    /// The newest row of the file lay behind others.
    buried: u32,
    absent: u32,
    left_out: u32,
    /// One for each path, as at a start, with a place for one file.
    walks: std::collections::HashMap<(String, String), PathWalk>,
}

impl PartsSeen {
    /// The newest row of the file is found behind the others, by a walk for this
    /// question alone and by one that goes on through all of them. The second can
    /// answer that it is not known. Neither answers with another row, or with none.
    pub async fn compare_newest(
        &mut self,
        store: &dyn StateStore,
        ask: &CommittedQuestion,
        whole: &OfTheWholePath,
    ) {
        let page = LOW_LIMITS.since as u32;
        let (of, path, inode) = (&ask.source_type, ask.path.as_str(), ask.inode);
        let near = store.newest_of_file(of.clone(), path, inode, None, page);
        self.buried += u32::from(matches!(near.await.unwrap(), Newest::NotKnown));
        let place = (of.to_string(), path.to_owned());
        let shared = self.walks.entry(place);
        let shared = shared.or_insert_with(|| PathWalk::with(page, 1, None));
        let mut alone = PathWalk::with(page, 0, Some(inode));
        for (walk, is_shared) in [(&mut alone, false), (shared, true)] {
            let answer = walk.newest_of_file(store, of, path, inode, None);
            let rows = match answer.await.unwrap() {
                Newest::Is(rows) => rows,
                Newest::Absent => {
                    self.absent += u32::from(is_shared);
                    Vec::new()
                }
                Newest::NotKnown => {
                    assert!(is_shared, "it went to the end, {ask:?}");
                    self.left_out += 1;
                    continue;
                }
            };
            let all = |rows: &[BatchRecord]| format!("{rows:#?}");
            assert_eq!(all(&rows), all(&whole.0), "shared: {is_shared}, {ask:?}");
        }
    }

    /// `answer` has no row that the whole path does not have, and has all of them
    /// unless it says that it is a part. So a range that it shows archived is.
    pub fn compare(
        &mut self,
        ask: &CommittedQuestion,
        answer: &CommittedOver,
        (_, whole): &OfTheWholePath,
    ) {
        let after = (ask.after.0.as_str(), ask.after.1.as_str());
        let of = |rows: &[BatchRecord]| -> Vec<(String, u64, u64)> {
            let rows = rows
                .iter()
                .filter(|row| (row.created_at.as_str(), row.batch_id.as_str()) > after);
            rows.map(|row| {
                let (ProgressMarker::File {
                    start_byte,
                    end_byte,
                    ..
                }
                | ProgressMarker::SyslogSpool {
                    start_byte,
                    end_byte,
                    ..
                }) = &row.progress_end
                else {
                    unreachable!("a row of a file or a spool");
                };
                (row.batch_id.clone(), *start_byte, *end_byte)
            })
            .collect()
        };
        let is_part = matches!(answer, CommittedOver::Part(_));
        let (found, all) = (of(answer.found()), of(whole));
        assert_eq!(found.len(), answer.found().len(), "not after it, {ask:?}");
        let extra = found.iter().find(|row| !all.contains(row));
        assert_eq!(extra, None, "not on the whole path, {ask:?}");
        if !is_part {
            assert_eq!(found.len(), all.len(), "missing, {ask:?}");
        }
        // Rows that end where the range does can show that it was written again.
        let at_end = |rows: &[(String, u64, u64)]| {
            rows.iter()
                .filter(|(_, _, to)| *to == ask.range.end)
                .count()
        };
        assert!(
            found.is_empty() || at_end(&found) == at_end(&all),
            "a row that ends with the range is missing, {ask:?}"
        );
        let holds = |rows: &[(String, u64, u64)]| {
            let mut range = ask.range.clone();
            range.all(|at| rows.iter().any(|(_, from, to)| (*from..*to).contains(&at)))
        };
        self.whole += u32::from(!is_part);
        self.part += u32::from(is_part);
        if holds(&all) {
            self.archived += 1;
            self.not_known += u32::from(!holds(&found));
        }
    }

    /// There were answers of each kind. Prints how many ranges that are
    /// archived the parts do not show.
    pub fn check(&mut self) {
        self.walks.clear();
        println!("committed_over with low limits: {self:?}");
        let kinds = [self.whole, self.part, self.archived, self.buried];
        assert!(kinds.iter().all(|seen| *seen >= 100), "{self:?}");
        let kinds = [self.absent, self.left_out];
        assert!(kinds.iter().all(|seen| *seen > 0), "{self:?}");
        assert!((1..self.archived).contains(&self.not_known), "{self:?}");
    }
}

/// So low that most questions of the histories are answered from parts.
pub const LOW_LIMITS: CommittedLimits = CommittedLimits {
    since: 4,
    nearest: 2,
};

/// A path on which each part that is read has a row over the range 100..200 of
/// the file 3 that no other part has, one row is in none, and two rows of the
/// file 4 end at the same byte: `(id, inode, from, to)`, in the order they are
/// written.
const ROWS_OF_EACH_PART: [(&str, u64, u64, u64); 9] = [
    ("part-first", 3, 90, 250),
    ("part-in", 3, 100, 150),
    ("part-above", 3, 150, 205),
    ("part-none", 3, 90, 400),
    ("part-other", 4, 400, 500),
    ("part-twice", 4, 450, 500),
    ("part-five", 5, 600, 700),
    ("part-next", 3, 700, 710),
    ("part-last", 3, 90, 300),
];

pub const PARTS_PATH: &str = "/parts.log";

/// One row of each part, and one row fewer than the path has.
pub const ONE_OF_EACH_PART: CommittedLimits = CommittedLimits {
    since: 8,
    nearest: 1,
};

/// The file, the range, and the rows over the range, by id.
pub type OfAPart = (u64, std::ops::Range<u64>, &'static [&'static str]);

/// What is asked of that path: the file and the range, and the rows over it.
pub const OF_EACH_PART: [OfAPart; 3] = [
    (
        3,
        100..200,
        &["part-first", "part-in", "part-above", "part-last"],
    ),
    // One of the rows that end where the range ends would not be read: it can
    // show that the file was written again, so none is given.
    (4, 400..500, &[]),
    (5, 600..700, &["part-five"]),
];

pub async fn write_the_rows_of_each_part(store: &dyn StateStore) {
    for (id, inode, from, to) in ROWS_OF_EACH_PART {
        walk_to_committed(store, &range_row(id, false, PARTS_PATH, inode, from, to)).await;
    }
}

/// The answer to one question of [`OF_EACH_PART`].
pub fn has_the_row_of_each_part((inode, range, over): &OfAPart, answer: &CommittedOver) {
    let ids = |rows: &[BatchRecord]| -> Vec<String> {
        rows.iter().map(|row| row.batch_id.clone()).collect()
    };
    let is_part = matches!(answer, CommittedOver::Part(_));
    assert!(is_part, "inode {inode}, {range:?}");
    assert_eq!(ids(answer.found()), *over, "over {range:?} of {inode}");
}

/// The path of a file with a long history.
pub const LONG_PATH: &str = "/history.log";

/// 20,000 committed rows of ten bytes each for the file 1 at [`LONG_PATH`],
/// from its first byte on, and then one of the file 2, which was there too:
/// 100,005..100,015. One each second.
pub const A_LONG_HISTORY_SQLITE: &str = "\
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20001), \
         r AS (SELECT i, CASE WHEN i > 20000 THEN 2 ELSE 1 END AS inode, \
                      CASE WHEN i > 20000 THEN 100005 ELSE (i - 1) * 10 END AS began, \
                      strftime('%Y-%m-%dT%H:%M:%S', '2020-01-01', i || ' seconds') \
                        || '.000000000+00:00' AS written FROM n) \
    INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
                         progress_start_json, progress_end_json, created_at, updated_at) \
    SELECT 'history-' || i, 'default', 'file', '/history.log', 'raw', 'batching', \
           json_object('source_type', 'file', 'path', '/history.log', 'inode', inode, \
                       'start_byte', began, 'end_byte', began + 10, \
                       'file_size', began + 10, 'mtime', ''), \
           json_object('source_type', 'file', 'path', '/history.log', 'inode', inode, \
                       'start_byte', began, 'end_byte', began + 10, \
                       'file_size', began + 10, 'mtime', ''), \
           written, written FROM r; \
    UPDATE batches SET state = 'verified' WHERE source_name = '/history.log'; \
    UPDATE batches SET state = 'source_committed' WHERE source_name = '/history.log';";

/// The same for PostgreSQL, with so many rows of the file 1 at `/NAME.log`.
pub fn a_long_history_postgres(name: &str, rows: u64) -> String {
    format!(
        "\
    WITH r AS (SELECT i, CASE WHEN i > {rows} THEN 2 ELSE 1 END AS inode, \
                      CASE WHEN i > {rows} THEN 100005 ELSE (i - 1) * 10 END AS began, \
                      to_char(timestamp '2020-01-01' + i * interval '1 second', \
                              'YYYY-MM-DD\"T\"HH24:MI:SS') \
                        || '.000000000+00:00' AS written \
                 FROM generate_series(1, {rows} + 1) AS i) \
    INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
                         progress_start_json, progress_end_json, created_at, updated_at) \
    SELECT '{name}-' || i, 'default', 'file', '/{name}.log', 'raw', 'batching', \
           json_build_object('source_type', 'file', 'path', '/{name}.log', \
                             'inode', inode, \
                             'start_byte', began, 'end_byte', began + 10, \
                             'file_size', began + 10, 'mtime', '')::text, \
           json_build_object('source_type', 'file', 'path', '/{name}.log', \
                             'inode', inode, \
                             'start_byte', began, 'end_byte', began + 10, \
                             'file_size', began + 10, 'mtime', '')::text, \
           written, written FROM r; \
    UPDATE batches SET state = 'verified' WHERE source_name = '/{name}.log'; \
    UPDATE batches SET state = 'source_committed' WHERE source_name = '/{name}.log';"
    )
}

/// When the row before the ones that are asked for was written, a hundred
/// seconds before the last one of the file 1.
pub const LATE_IN_A_LONG_HISTORY: &str = "2020-01-01T05:31:40.000000000+00:00";

/// What is asked of the long history after that time: the file and the range,
/// the newest row, and the ones over the range.
pub const OVER_A_LONG_HISTORY: [(u64, std::ops::Range<u64>, &str, &[&str]); 3] = [
    (1, 199_000..199_010, "history-20000", &["history-19901"]),
    (1, 100_000..100_010, "history-20000", &[]),
    (2, 100_000..100_010, "history-20001", &["history-20001"]),
];

/// `committed_over` on a file with a long history, and on one that was at its
/// path later.
pub async fn what_is_committed_over_a_range_of_a_long_history(store: &dyn StateStore) {
    let after = (LATE_IN_A_LONG_HISTORY, "history-19900");
    for (inode, range, newest, over) in OVER_A_LONG_HISTORY {
        let asked = range.clone();
        let answer = store.committed_over(SourceType::File, LONG_PATH, inode, asked, after);
        let answer = answer.await.unwrap();
        let ids = |rows: &[BatchRecord]| -> Vec<String> {
            rows.iter().map(|row| row.batch_id.clone()).collect()
        };
        assert_eq!(ids(answer.found()), over, "inode {inode}, {range:?}");
        let mut walk = PathWalk::of_all_files();
        let answer = walk.newest_of_file(store, &SourceType::File, LONG_PATH, inode, None);
        let Newest::Is(rows) = answer.await.unwrap() else {
            panic!("inode {inode} has rows");
        };
        assert_eq!(ids(&rows), [newest], "inode {inode}, {range:?}");
    }
    let mut walk = PathWalk::of_all_files();
    let answer = walk.newest_of_file(store, &SourceType::File, LONG_PATH, 3, None);
    let answer = answer.await.unwrap();
    assert!(matches!(answer, Newest::Absent), "{answer:?}");
}

/// The walk through a path goes on where it was, a page for each question that
/// has no time, while rows are added above it and others are pruned. What it
/// kept of a file is not its answer once a newer row of that file is there.
pub async fn a_walk_through_a_path_holds_while_the_ledger_changes(store: &dyn StateStore) {
    let (path, of) = ("/walk.log", SourceType::File);
    let mut hour = 0;
    let now = || Some(std::time::Instant::now());
    let mut walk = PathWalk::with(4, 10, None);
    let answer = walk.newest_of_file(store, &of, path, 3, now()).await;
    assert_eq!(is(answer.unwrap()), "absent", "an empty path");
    add_to_a_walk(store, path, &mut hour, 3, 2).await;
    add_to_a_walk(store, path, &mut hour, 4, 12).await;
    let mut alone = PathWalk::with(4, 0, Some(3));
    for walk in [&mut walk, &mut alone] {
        for want in ["not known", "not known", "not known", "/walk.log-002"] {
            let answer = walk.newest_of_file(store, &of, path, 3, now()).await;
            assert_eq!(is(answer.unwrap()), want);
        }
    }
    // Rows are added above, more than a page, among them of a file that the walk
    // has found and of one that is new.
    add_to_a_walk(store, path, &mut hour, 3, 1).await;
    add_to_a_walk(store, path, &mut hour, 5, 1).await;
    add_to_a_walk(store, path, &mut hour, 4, 9).await;
    for (inode, want) in [
        (3, "/walk.log-015"),
        (5, "/walk.log-016"),
        (4, "/walk.log-025"),
        (6, "absent"),
    ] {
        let answer = walk.newest_of_file(store, &of, path, inode, None).await;
        assert_eq!(is(answer.unwrap()), want, "inode {inode}");
    }
    let answer = alone.newest_of_file(store, &of, path, 3, None).await;
    assert_eq!(is(answer.unwrap()), "/walk.log-015");
    // And of one that the whole path did not have.
    add_to_a_walk(store, path, &mut hour, 6, 1).await;
    add_to_a_walk(store, path, &mut hour, 4, 9).await;
    let answer = walk.newest_of_file(store, &of, path, 6, None).await;
    assert_eq!(is(answer.unwrap()), "/walk.log-026");
    // No place for more than one file: of one that was passed it is not said that
    // it has no rows. Asked about alone, it is found.
    let mut one = PathWalk::with(4, 1, None);
    for (inode, want) in [(3, "/walk.log-015"), (5, "not known"), (3, "/walk.log-015")] {
        let answer = one.newest_of_file(store, &of, path, inode, None).await;
        assert_eq!(is(answer.unwrap()), want, "one place, inode {inode}");
    }
    let mut alone = PathWalk::with(4, 0, Some(5));
    let answer = alone.newest_of_file(store, &of, path, 5, None).await;
    assert_eq!(is(answer.unwrap()), "/walk.log-016");
}

/// Pruning leaves the newest row of the path. Rows go between two pages, among
/// them the one that a walk stopped at, and others that a walk has kept.
async fn a_walk_begins_again_when_a_row_that_it_kept_is_pruned(store: &dyn StateStore) {
    let (path, of) = ("/walk-pruned.log", SourceType::File);
    let mut hour = 0;
    let now = || Some(std::time::Instant::now());
    for (inode, rows) in [(3, 2), (4, 12), (3, 1), (4, 9)] {
        add_to_a_walk(store, path, &mut hour, inode, rows).await;
    }
    let mut kept = PathWalk::with(4, 10, None);
    let answer = kept.newest_of_file(store, &of, path, 3, None).await;
    assert_eq!(is(answer.unwrap()), "/walk-pruned.log-015");
    let mut begun = PathWalk::with(4, 10, None);
    for _ in 0..2 {
        let answer = begun.newest_of_file(store, &of, path, 3, now()).await;
        assert_eq!(is(answer.unwrap()), "not known");
    }
    let ids: Vec<String> = (1..=24).map(|n| format!("{path}-{n:03}")).collect();
    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    let pruned = store.prune_listed(&future, &ids).await;
    assert_eq!(pruned.unwrap(), 23);
    add_to_a_walk(store, path, &mut hour, 4, 9).await;
    for walk in [&mut begun, &mut kept] {
        let answer = walk.newest_of_file(store, &of, path, 3, None).await;
        assert_eq!(is(answer.unwrap()), "absent", "pruned");
    }
}

/// `rows` more committed rows of the file `inode` at `path`, an hour apart.
async fn add_to_a_walk(
    store: &dyn StateStore,
    path: &str,
    hour: &mut u64,
    inode: u64,
    rows: usize,
) {
    for _ in 0..rows {
        *hour += 1;
        let id = format!("{path}-{hour:03}");
        let mut row = range_row(&id, false, path, inode, *hour * 10, *hour * 10 + 10);
        row.created_at = format!("2026-01-{:02}T{:02}:00:00Z", 1 + *hour / 24, *hour % 24);
        row.created_at = crate::store::canonical_created_at(&row.created_at);
        walk_to_committed(store, &row).await;
    }
}

/// An answer about the newest row of a file, in a word.
fn is(answer: Newest) -> String {
    match answer {
        Newest::Is(rows) => rows[0].batch_id.clone(),
        Newest::Absent => "absent".to_owned(),
        Newest::NotKnown => "not known".to_owned(),
    }
}

/// A range of the long history was archived twice: as it was, and once more after
/// the file had been written again. Only that row says so. Where its end or its
/// inode cannot be read, the answer is an error that names it, never the other
/// row alone, which would pass the range for archived. `damaged` is what is
/// there instead of the end.
pub async fn a_row_without_an_end_is_not_passed_over(
    store: &dyn ByHand,
    damaged: &[Option<serde_json::Value>],
) {
    let range = 99_990..100_000;
    // More rows than are read were written after it.
    let since = ("2020-01-01T00:00:10.000000000+00:00", "history-10");
    let ask = || store.committed_over(SourceType::File, LONG_PATH, 1, range.clone(), since);
    let ids = |answer: CommittedOver| -> Vec<String> {
        let CommittedOver::Part(found) = answer else {
            panic!("the path has more rows");
        };
        found.into_iter().map(|row| row.batch_id).collect()
    };
    assert_eq!(ids(ask().await.unwrap()), ["history-10000"]);

    // The file has a newer row, which is read for every range of it.
    let again = range_row("again", false, LONG_PATH, 1, range.start, range.end);
    walk_to_committed(store, &again).await;
    let newest = range_row("newest", false, LONG_PATH, 1, 200_000, 200_010);
    walk_to_committed(store, &newest).await;
    assert_eq!(ids(ask().await.unwrap()), ["history-10000", "again"]);

    // Amid the history, so that it is not one of the first or the last rows.
    store
        .by_hand(
            "UPDATE batches SET created_at = '2020-01-01T03:00:00.000000000+00:00' \
             WHERE batch_id = 'again'"
                .into(),
        )
        .await;
    assert_eq!(ids(ask().await.unwrap()), ["history-10000", "again"]);

    let whole = serde_json::to_value(&again.progress_end).unwrap();
    let set = |end: serde_json::Value| {
        store.by_hand(format!(
            "UPDATE batches SET progress_end_json = '{end}' WHERE batch_id = 'again'"
        ))
    };
    // Nor is one that does not say of which file it is.
    let of_no_file = [
        None,
        Some(serde_json::Value::Null),
        Some("the value".into()),
        Some((-1).into()),
        Some(1.5.into()),
    ];
    let damaged = damaged.iter().map(|value| ("end_byte", value));
    for (field, value) in damaged.chain(of_no_file.iter().map(|value| ("inode", value))) {
        let mut end = whole.clone();
        let fields = end.as_object_mut().unwrap();
        match value {
            Some(value) => fields.insert(field.into(), value.clone()),
            None => fields.remove(field),
        };
        set(end).await;
        let error = match ask().await {
            Err(error) => error.to_string(),
            Ok(answer) => panic!("{field} = {value:?}: {:?}", ids(answer)),
        };
        let named = "ledger row again cannot be read: table batches, column progress_end_json";
        assert!(error.contains(named), "{field} = {value:?}: {error}");
        assert!(!error.contains("the value"), "{field}: {error}");
        // It says nothing about a range that ends below it, or above it.
        for (inode, range) in [(1, 99_970..99_980), (2, 100_000..100_010)] {
            let other = store.committed_over(SourceType::File, LONG_PATH, inode, range, since);
            assert_eq!(other.await.unwrap().found().len(), 1, "inode {inode}");
        }
    }
    // One that no part reads, as it ends far above the range, can be over it and
    // of any file. That is not said, but nor is it that all rows were looked at.
    let mut far = whole.clone();
    far["inode"] = serde_json::Value::Null;
    far["end_byte"] = 150_000.into();
    set(far).await;
    let of_none = store.committed_over(SourceType::File, LONG_PATH, 3, range.clone(), since);
    assert_eq!(ids(of_none.await.unwrap()), [""; 0]);

    set(whole).await;
    assert_eq!(ids(ask().await.unwrap()), ["history-10000", "again"]);
}

/// The start or the end of a row is text that is not JSON, which no database reads
/// without an error of its own that names no row. The error of the question about
/// the range names the row, and it is counted. A start that belongs to another file
/// of the path does not matter. With the end the path of the row is not known, nor
/// is its file: then every question is that error. The indexes on the end must be
/// gone for that, since they refuse such a text. Each `column` once in a process.
pub async fn a_position_that_is_not_json_is_named(store: &dyn ByHand, column: &str) {
    let metrics = vtop_core::telemetry::init().unwrap();
    for (of, spool) in [(SourceType::File, false), (SourceType::SyslogSpool, true)] {
        let path = format!("/not-json-{}.log", of.as_str());
        let id = |kind: &str| format!("{kind}-{}-{column}", of.as_str());
        let rows = [("own", 5, 0..10), ("other", 6, 0..20), ("next", 5, 20..30)];
        for (kind, inode, range) in &rows {
            let row = range_row(&id(kind), spool, &path, *inode, range.start, range.end);
            walk_to_committed(store, &row).await;
        }
        for damaged in ["own", "other"] {
            let whole = store.get_batch(&id(damaged)).await.unwrap().unwrap();
            let whole = match column {
                "progress_start_json" => serde_json::to_string(&whole.progress_start),
                _ => serde_json::to_string(&whole.progress_end),
            };
            let write = |json: String| {
                store.by_hand(format!(
                    "UPDATE batches SET {column} = '{json}' WHERE batch_id = '{}'",
                    id(damaged)
                ))
            };
            write("{the value".to_owned()).await;
            let counted = metrics.ledger_unreadable_rows_total.get();
            for (kind, inode, range) in &rows {
                let case = format!("{damaged} is damaged, {kind} of {of:?} is asked for");
                let answer =
                    store.committed_over(of.clone(), &path, *inode, range.clone(), ("", ""));
                let answer = answer.await;
                if column == "progress_start_json" && *kind != damaged {
                    let found = answer.expect(&case);
                    let found: Vec<_> = found.found().iter().map(|row| &row.batch_id).collect();
                    assert_eq!(found, [&id(kind)], "{case}");
                    continue;
                }
                let error = answer.expect_err(&case).to_string();
                let named = format!(
                    "ledger row {} cannot be read: table batches, column {column}",
                    id(damaged)
                );
                assert!(error.contains(&named), "{case}: {error}");
                assert!(!error.contains("the value"), "{case}: {error}");
            }
            let counted = metrics.ledger_unreadable_rows_total.get() - counted;
            assert!(counted >= 1, "{damaged} of {of:?} is not counted");
            write(whole.unwrap()).await;
        }
    }
}

/// `is_committed_from`: whether a committed row of the file asked about begins
/// at the byte or below it. No row of another file, inode, source or state
/// counts.
pub async fn a_file_is_committed_from_where_its_first_row_begins(store: &dyn StateStore) {
    let path = "/from.log";
    for rec in [
        range_row("fr-first", false, path, 3, 40, 60),
        range_row("fr-next", false, path, 3, 60, 80),
        range_row("fr-inode", false, path, 4, 30, 90),
        range_row("fr-path", false, "/from.log.1", 3, 0, 40),
        range_row("fr-spool", true, path, 3, 10, 40),
        range_row("fr-long", false, path, 5, 0, 100),
        range_row("fr-empty", false, path, 6, 0, 0),
    ] {
        walk_to_committed(store, &rec).await;
    }
    let open = range_row("fr-open", false, path, 3, 0, 40);
    store.save_batch_state(&open).await.unwrap();
    store.mark_failed("fr-open", "refused").await.unwrap();
    for (inode, at, want) in [
        (3, 0, false),
        (3, 39, false),
        (3, 40, true),
        (3, 60, true),
        (3, 1_000, true),
        (3, u64::MAX, true),
        (4, 29, false),
        (4, 30, true),
        (5, 0, true),
        (6, 0, false),
        (7, 1_000, false),
    ] {
        let answer = store.is_committed_from(SourceType::File, path, inode, at);
        assert_eq!(answer.await.unwrap(), want, "inode {inode}, byte {at}");
    }
}

/// What is asked of the long history: the file, the byte, and the answer. The
/// row of the last but one lies further away than the store looks.
pub const OF_A_LONG_HISTORY: [(u64, u64, bool); 7] = [
    (1, 200_000, true),
    (1, 0, true),
    (1, 100_000, true),
    (2, 100_005, true),
    (2, 100_004, false),
    (2, 199_000, false),
    (3, 100_000, false),
];

/// `is_committed_from` on a file with a long history, and on others that were
/// at its path.
pub async fn a_long_history_is_not_read_to_its_end(store: &dyn StateStore) {
    for (inode, at, want) in OF_A_LONG_HISTORY {
        let answer = store.is_committed_from(SourceType::File, LONG_PATH, inode, at);
        assert_eq!(answer.await.unwrap(), want, "inode {inode}, byte {at}");
    }
}

/// Prune keeps the committed rows that show a failed range archived since: a
/// start that cannot see them archives the range again. Only those, and only
/// until the failed row is closed; and the newest row, which carries where the
/// file resumes, as ever.
async fn prune_keeps_what_shows_a_failed_range_archived_until_its_row_is_closed(
    store: &dyn StateStore,
) {
    for spool in [false, true] {
        let path = format!("/kept-{spool}.log");
        let id = |name: &str| format!("kp-{spool}-{name}");
        let row =
            |name: &str, inode, start, end| range_row(&id(name), spool, &path, inode, start, end);
        walk_to_committed(store, &row("before", 5, 0, 40)).await;
        let failed = row("failed", 5, 10, 20);
        store.save_batch_state(&failed).await.unwrap();
        store
            .mark_failed(&failed.batch_id, "refused")
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        for rec in [
            row("over", 5, 5, 15),
            row("inode", 6, 10, 20),
            row("touching", 5, 20, 30),
            row("above", 5, 30, 90),
        ] {
            walk_to_committed(store, &rec).await;
        }
        let mut low = row("low", 5, 15, 18);
        low.resume = Some(row("above", 5, 30, 90).progress_end);
        walk_to_committed(store, &low).await;
        let prune = || async {
            let old = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
            while store.prune_committed_history(&old, 100).await.unwrap() > 0 {}
            let mut left: Vec<String> = store
                .list_batches()
                .await
                .unwrap()
                .into_iter()
                .filter_map(|row| Some(row.batch_id.strip_prefix(&id(""))?.to_owned()))
                .collect();
            left.sort();
            left
        };
        let left = prune().await;
        for kept in ["failed", "over", "low"] {
            assert!(left.iter().any(|id| id == kept), "{kept} went: {left:?}");
        }
        for gone in ["before", "touching", "above"] {
            assert!(!left.iter().any(|id| id == gone), "{gone} stayed: {left:?}");
        }
        // Handed back, it is still to be read again; retired, it is closed.
        let (state, stays) = match spool {
            true => (BatchState::ReplayRequired, true),
            false => (BatchState::Superseded, false),
        };
        store
            .update_batch_state(&failed.batch_id, state, &BatchPatch::default())
            .await
            .unwrap();
        let left = prune().await;
        assert_eq!(
            left.contains(&"over".to_owned()),
            stays,
            "{state}: {left:?}"
        );
        assert!(left.contains(&"low".to_owned()), "the newest row: {left:?}");
    }
}

/// The cursor of a file says when a window of it that failed ends where the
/// newest committed row's last read began or ended: that read stopped at a
/// recorded end, or went on after one, and not at the end of the file.
async fn committed_cursors_tell_a_read_beside_a_failed_window(store: &dyn StateStore) {
    let file = |path: &str, inode: u64, start: u64, end: u64| ProgressMarker::File {
        path: path.into(),
        inode: Some(inode),
        start_byte: start,
        end_byte: end,
        file_size: 100,
        mtime: String::new(),
        ctime: None,
        content_fingerprint: None,
        tail_fingerprint: None,
        prefix_digest: None,
        born: None,
    };
    let p = BatchPatch::default();
    // The path of a committed [20, 30), the window that failed (its path, inode
    // and range), the state its row went on to, and whether the cursor says so.
    let cases = [
        ("/bf-end.log", Some(("/bf-end.log", 1, 20, 30)), None, true),
        (
            "/bf-start.log",
            Some(("/bf-start.log", 1, 10, 20)),
            None,
            true,
        ),
        (
            "/bf-retired.log",
            Some(("/bf-retired.log", 1, 20, 30)),
            Some(BatchState::Superseded),
            true,
        ),
        (
            "/bf-replay.log",
            Some(("/bf-replay.log", 1, 20, 30)),
            Some(BatchState::ReplayRequired),
            true,
        ),
        ("/bf-none.log", None, None, false),
        (
            "/bf-below.log",
            Some(("/bf-below.log", 1, 0, 10)),
            None,
            false,
        ),
        (
            "/bf-inode.log",
            Some(("/bf-inode.log", 2, 20, 30)),
            None,
            false,
        ),
        (
            "/bf-path.log",
            Some(("/bf-other.log", 1, 20, 30)),
            None,
            false,
        ),
    ];
    for (path, failed, then, _) in cases {
        if let Some((of, inode, start, end)) = failed {
            let mut r = sample_record(&format!("failed-{path}"));
            r.source_type = SourceType::File;
            r.progress_start = file(of, inode, start, start);
            r.progress_end = file(of, inode, start, end);
            store.save_batch_state(&r).await.unwrap();
            store.mark_failed(&r.batch_id, "refused").await.unwrap();
            if let Some(then) = then {
                store
                    .update_batch_state(&r.batch_id, then, &p)
                    .await
                    .unwrap();
            }
        }
        let mut r = sample_record(&format!("committed-{path}"));
        r.source_type = SourceType::File;
        r.progress_start = file(path, 1, 20, 20);
        r.progress_end = file(path, 1, 20, 30);
        store.save_batch_state(&r).await.unwrap();
        for st in LEGAL_WALK {
            store.update_batch_state(&r.batch_id, st, &p).await.unwrap();
        }
    }
    for (query, rows) in [
        ("by path", store.committed_cursors(SourceType::File).await),
        (
            "by file",
            store.committed_cursors_by_file(SourceType::File).await,
        ),
    ] {
        let rows = rows.unwrap();
        for (path, .., beside) in cases {
            let cursor = rows.iter().find(|c| c.path == path).unwrap();
            assert_eq!(cursor.beside_failed, beside, "{query}: {path}");
        }
    }
}

/// #578: the restart cursor carries the content fingerprint (and, for a
/// spool, the length) the NEWEST committed row recorded - read out of the
/// stored JSON by both backends - and a newest row from before the field
/// answers "unknown", never an older row's fingerprint. #620: the same for
/// the fingerprint of the bytes below the end.
async fn committed_cursors_carry_the_newest_rows_content_fingerprint(store: &dyn StateStore) {
    use vtop_core::types::ContentFingerprint;
    let old = ContentFingerprint::of(b"old first line\n");
    let new = ContentFingerprint::of(&[b'x'; 5000]);
    let tail = |end: u64| ContentFingerprint::of_tail(format!("bytes below {end}\n").as_bytes());
    let file = |end: u64, content: Option<ContentFingerprint>| ProgressMarker::File {
        path: "/fp.log".into(),
        inode: Some(9),
        start_byte: end - 1,
        end_byte: end,
        file_size: end,
        // Carried to the seed for the deferred delete (#619): the newest's.
        mtime: format!("2026-01-01T00:00:00.{end:09}+00:00"),
        // A row that records a first page records the bytes below its end
        // too, as the adapter writes them.
        tail_fingerprint: content.as_ref().and(tail(end)),
        // And the ctime its read saw (#619), as the adapter writes it.
        ctime: content
            .as_ref()
            .map(|_| format!("2026-01-01T00:00:01.{end:09}+00:00")),
        prefix_digest: None,
        content_fingerprint: content,
        born: None,
    };
    let spool = |end: u64, content: Option<ContentFingerprint>| ProgressMarker::SyslogSpool {
        spool_id: "fp".into(),
        path: "/fp-spool.log".into(),
        inode: Some(10),
        start_byte: 0,
        end_byte: end,
        received_time_start: None,
        received_time_end: None,
        file_size: Some(end + 1),
        content_fingerprint: content,
        born: None,
    };
    let p = BatchPatch::default();
    for (id, source_type, marker) in [
        // A legacy row, then two fingerprinted ones: the newest's wins.
        ("fp-1", SourceType::File, file(10, None)),
        ("fp-2", SourceType::File, file(20, old.clone())),
        ("fp-3", SourceType::File, file(5000, new.clone())),
        ("fp-s1", SourceType::SyslogSpool, spool(30, new.clone())),
        // The newest spool row is from before the field: unknown, not the
        // older row's fingerprint.
        ("fp-s2", SourceType::SyslogSpool, {
            let mut legacy = spool(40, None);
            if let ProgressMarker::SyslogSpool { file_size, .. } = &mut legacy {
                *file_size = None;
            }
            legacy
        }),
    ] {
        let mut r = sample_record(id);
        r.source_type = source_type;
        // The newest row's own, not an older one's.
        r.record_count = (id == "fp-3").then_some(7);
        r.progress_start = marker.clone();
        r.progress_end = marker;
        store.save_batch_state(&r).await.unwrap();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let files = store.committed_cursors(SourceType::File).await.unwrap();
    assert_eq!(
        files.iter().find(|c| c.path == "/fp.log"),
        Some(&CommittedCursor {
            path: "/fp.log".into(),
            inode: Some(9),
            end_byte: 5000,
            observed_size: Some(5000),
            content_fingerprint: new.clone(),
            observed_mtime: Some("2026-01-01T00:00:00.000005000+00:00".into()),
            tail_fingerprint: tail(5000),
            observed_ctime: Some("2026-01-01T00:00:01.000005000+00:00".into()),
            observed_born: None,
            prefix_digest: None,
            batch_records: Some(7),
            read_from: Some(4999),
            beside_failed: false,
            passed_over: None,
        })
    );
    let spools = store
        .committed_cursors(SourceType::SyslogSpool)
        .await
        .unwrap();
    assert_eq!(
        spools.iter().find(|c| c.path == "/fp-spool.log"),
        Some(&CommittedCursor {
            path: "/fp-spool.log".into(),
            inode: Some(10),
            end_byte: 40,
            observed_size: None,
            content_fingerprint: None,
            observed_mtime: None,
            tail_fingerprint: None,
            observed_ctime: None,
            observed_born: None,
            prefix_digest: None,
            batch_records: None,
            read_from: Some(0),
            beside_failed: false,
            passed_over: None,
        }),
        "the newest row predates the fields: unknown, not an older row's values"
    );

    // And a spool row that records them hands both to the seed.
    let mut r = sample_record("fp-s3");
    r.source_type = SourceType::SyslogSpool;
    r.progress_start = spool(50, old.clone());
    r.progress_end = spool(50, old.clone());
    store.save_batch_state(&r).await.unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state("fp-s3", st, &p).await.unwrap();
    }
    let spools = store
        .committed_cursors(SourceType::SyslogSpool)
        .await
        .unwrap();
    let got = spools.iter().find(|c| c.path == "/fp-spool.log").unwrap();
    assert_eq!(
        (got.observed_size, got.content_fingerprint.clone()),
        (Some(51), old)
    );

    // #620: a newest file row from before the tail field answers "unknown"
    // for it, never the older row's tail. #619: the same for the ctime.
    let mut r = sample_record("fp-4");
    r.source_type = SourceType::File;
    r.progress_start = file(6000, new.clone());
    r.progress_end = {
        let mut legacy = file(6000, new.clone());
        if let ProgressMarker::File {
            tail_fingerprint,
            ctime,
            ..
        } = &mut legacy
        {
            *tail_fingerprint = None;
            *ctime = None;
        }
        legacy
    };
    store.save_batch_state(&r).await.unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state("fp-4", st, &p).await.unwrap();
    }
    let files = store.committed_cursors(SourceType::File).await.unwrap();
    let got = files.iter().find(|c| c.path == "/fp.log").unwrap();
    assert_eq!(
        (
            got.end_byte,
            got.content_fingerprint.clone(),
            got.tail_fingerprint.clone(),
            got.observed_ctime.clone()
        ),
        (6000, new.clone(), None, None)
    );

    // #619: a stored ctime no writer produces answers "unknown", never a
    // value to compare a file against - from either query.
    for (id, bad) in [("fp-5", "yesterday"), ("fp-6", "2026-01-01 00:00:01")] {
        let mut marker = file(7000, new.clone());
        if let ProgressMarker::File { ctime, .. } = &mut marker {
            *ctime = Some(bad.into());
        }
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.progress_start = marker.clone();
        r.progress_end = marker;
        store.save_batch_state(&r).await.unwrap();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        let files = store.committed_cursors(SourceType::File).await.unwrap();
        let got = files.iter().find(|c| c.path == "/fp.log").unwrap();
        assert_eq!(
            (got.end_byte, got.observed_ctime.clone()),
            (7000, None),
            "{bad}"
        );
        let by_file = store
            .committed_cursors_by_file(SourceType::File)
            .await
            .unwrap();
        let got = by_file.iter().find(|c| c.path == "/fp.log").unwrap();
        assert_eq!(
            (got.end_byte, got.observed_ctime.clone()),
            (7000, None),
            "{bad}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// #621: the restart seed must find the row of the file now at a path, and a
/// range re-read from a rotated file must start above what a later batch
/// already archived of THAT file; the per-path cursor can say neither once
/// another file has taken the path. `committed_cursors_by_file` answers with
/// the newest committed batch of each (path, inode) - the newest, not the
/// furthest, exactly as the per-path cursor (a `copytruncate` keeps the inode)
/// - each path's rows together and newest first, nothing uncommitted.
pub async fn committed_cursors_by_file_answer_each_file_that_lived_at_a_path(
    store: &dyn StateStore,
) {
    let marker = |path: &str, inode: Option<u64>, end: u64| ProgressMarker::File {
        path: path.into(),
        inode,
        start_byte: 0,
        end_byte: end,
        file_size: end * 10,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let p = BatchPatch::default();
    for (id, path, inode, end, commit) in [
        ("at-1", "/at.log", Some(11), 400, true),
        ("at-2", "/at.log", Some(11), 900, true),
        ("at-3", "/at.log", Some(22), 20, true),
        ("at-4", "/at.log", Some(22), 60, true),
        ("at-5", "/at.log", Some(22), 5_000, false),
        ("at-6", "/at.log", Some(33), 70, true),
        ("at-7", "/at.log", Some(33), 30, true),
        ("at-8", "/at.log", None, 15, true),
        ("at-8b", "/at.log", None, 25, true),
        ("at-9", "/elsewhere.log", Some(11), 7, true),
    ] {
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.source_name = path.to_string();
        r.progress_start = marker(path, inode, 0);
        r.progress_end = marker(path, inode, end);
        store.save_batch_state(&r).await.unwrap();
        if commit {
            for st in LEGAL_WALK {
                store.update_batch_state(id, st, &p).await.unwrap();
            }
        }
        // Created strictly in this order: "newest" is by creation.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // Spool rows at the SAME path: answered for SyslogSpool alone, per inode,
    // and never mixed into the File answer.
    let spool_marker = |inode: u64, end: u64| ProgressMarker::SyslogSpool {
        spool_id: "s".into(),
        path: "/at.log".into(),
        inode: Some(inode),
        start_byte: 0,
        end_byte: end,
        received_time_start: None,
        received_time_end: None,
        file_size: Some(end * 10),
        content_fingerprint: None,
        born: None,
    };
    for (id, inode, end, commit) in [
        ("at-s1", 41, 100, true),
        ("at-s2", 41, 50, true),
        ("at-s3", 42, 70, true),
        ("at-s4", 42, 9_000, false),
    ] {
        let mut r = sample_record(id);
        r.source_type = SourceType::SyslogSpool;
        r.source_name = "/at.log".to_string();
        r.progress_start = spool_marker(inode, 0);
        r.progress_end = spool_marker(inode, end);
        store.save_batch_state(&r).await.unwrap();
        if commit {
            for st in LEGAL_WALK {
                store.update_batch_state(id, st, &p).await.unwrap();
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // A SUPERSEDED row (#567) is terminal but never a committed cursor: its
    // range was handed back, not archived by it. Newest of all, at a new
    // inode and the furthest end, it must not appear.
    let mut superseded = sample_record("at-10");
    superseded.source_type = SourceType::File;
    superseded.source_name = "/at.log".into();
    superseded.progress_start = marker("/at.log", Some(44), 0);
    superseded.progress_end = marker("/at.log", Some(44), 99_999);
    store.save_batch_state(&superseded).await.unwrap();
    store.mark_failed("at-10", "handed back").await.unwrap();
    store
        .update_batch_state("at-10", BatchState::Superseded, &p)
        .await
        .unwrap();
    let all = store
        .committed_cursors_by_file(SourceType::File)
        .await
        .unwrap();
    // The same, a path at a time (#736).
    let mut by_path: Vec<Vec<CommittedCursor>> = Vec::new();
    store
        .for_each_committed_path(SourceType::File, &mut |files| {
            by_path.push(files);
            Ok(())
        })
        .await
        .unwrap();
    assert!(by_path
        .iter()
        .all(|files| files.iter().all(|file| file.path == files[0].path)));
    let paths: std::collections::HashSet<&String> =
        by_path.iter().map(|files| &files[0].path).collect();
    assert_eq!(paths.len(), by_path.len(), "a path was given in two parts");
    assert_eq!(by_path.concat(), all);
    // The visitor's error ends it, and the connection is free again.
    for _ in 0..8 {
        let mut seen = 0;
        let stopped = store
            .for_each_committed_path(SourceType::File, &mut |_| {
                seen += 1;
                Err(vtop_core::errors::VtopError::Other("test: enough".into()))
            })
            .await
            .unwrap_err()
            .to_string();
        assert_eq!((seen, stopped.contains("test: enough")), (1, true));
    }
    // Each path's rows form ONE run, so a caller can take a path's files
    // together (the store is shared with other checks, whose rows are here
    // too).
    let mut runs: Vec<&str> = Vec::new();
    for c in &all {
        if runs.last() != Some(&c.path.as_str()) {
            assert!(
                !runs.contains(&c.path.as_str()),
                "{} appears in two runs: {all:?}",
                c.path
            );
            runs.push(&c.path);
        }
    }
    let got: Vec<_> = all
        .into_iter()
        .filter(|c| c.path == "/at.log" || c.path == "/elsewhere.log")
        .collect();
    let want = |path: &str, inode: Option<u64>, end_byte: u64| CommittedCursor {
        path: path.into(),
        inode,
        end_byte,
        observed_size: Some(end_byte * 10),
        content_fingerprint: None,
        // These markers record no mtime: the empty string reads as unknown.
        observed_mtime: None,
        tail_fingerprint: None,
        observed_ctime: None,
        observed_born: None,
        prefix_digest: None,
        batch_records: None,
        read_from: Some(0),
        beside_failed: false,
        passed_over: None,
    };
    assert_eq!(
        got,
        vec![
            // Newest first within the path, so the first is the one
            // `committed_cursors` answers for it. Rows without an inode cannot
            // be told apart by file: they are answered together, as the newest
            // of them (see the trait doc).
            want("/at.log", None, 25),
            // The newest row, not the furthest: a copytruncate keeps the inode.
            want("/at.log", Some(33), 30),
            // The uncommitted 5000 does not count.
            want("/at.log", Some(22), 60),
            want("/at.log", Some(11), 900),
            // Another path's file with the same inode is its own file.
            want("/elsewhere.log", Some(11), 7),
        ]
    );
    let spool: Vec<_> = store
        .committed_cursors_by_file(SourceType::SyslogSpool)
        .await
        .unwrap()
        .into_iter()
        .filter(|c| c.path == "/at.log")
        .collect();
    assert_eq!(
        spool,
        vec![
            // Newest, not furthest; and the uncommitted 9000 does not count.
            want("/at.log", Some(42), 70),
            want("/at.log", Some(41), 50),
        ]
    );
}

/// The end marker of a read of `path` that carries all that proves a copy.
pub(crate) fn provable_file_marker(path: &str, inode: u64, start: u64, end: u64) -> ProgressMarker {
    let mut bytes = vtop_core::checksum::PrefixChain::new();
    bytes.update(b"one\n");
    let page = vtop_core::types::ContentFingerprint::of(b"one\n");
    ProgressMarker::File {
        path: path.into(),
        inode: Some(inode),
        start_byte: start,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: page.clone(),
        tail_fingerprint: page,
        ctime: None,
        prefix_digest: Some(bytes.digest()),
        born: None,
    }
}

/// `copytruncate` keeps the inode, so what a file held before is behind its
/// newest row. `for_each_replaced_content` answers with the last committed row
/// of each such content and when the next one was read, and with no row that
/// is the file's newest, was not committed, or proves nothing.
async fn each_content_a_file_held_before_is_answered_by_its_last_committed_row(
    store: &dyn StateStore,
) {
    let without = |marker: ProgressMarker, field: &str| {
        let mut json = serde_json::to_value(marker).unwrap();
        json.as_object_mut().unwrap().remove(field);
        serde_json::from_value::<ProgressMarker>(json).unwrap()
    };
    let p = BatchPatch::default();
    // The path, inode and range of each row, in the order they were read, and
    // whether it was committed.
    let rows = [
        ("/rc.log", 7, 0, 10, true),
        ("/rc.log", 7, 10, 30, true),
        ("/rc.log", 7, 0, 8, true),
        ("/rc.log", 7, 0, 50, true),
        ("/rc.log", 7, 50, 60, true),
        // Read, and never committed: it replaced nothing that is known.
        ("/rc.log", 7, 0, 20, false),
        // Another file at the path, and that inode at another path.
        ("/rc.log", 8, 0, 40, true),
        ("/rc-other.log", 7, 0, 5, true),
        // [10, 20) failed and was read again: 30 is not the end of a content.
        ("/rc-again.log", 7, 0, 10, true),
        ("/rc-again.log", 7, 20, 30, true),
        ("/rc-again.log", 7, 10, 20, true),
        ("/rc-again.log", 7, 20, 30, true),
        // [10, 20) failed and was lost. 40 is the end of a content all the same.
        ("/rc-gap.log", 7, 0, 10, true),
        ("/rc-gap.log", 7, 10, 20, false),
        ("/rc-gap.log", 7, 20, 40, true),
        ("/rc-gap.log", 7, 0, 5, true),
        // Rows that prove no copy.
        ("/rc-inode.log", 7, 0, 10, true),
        ("/rc-inode.log", 7, 0, 5, true),
        ("/rc-content_fingerprint.log", 7, 0, 10, true),
        ("/rc-content_fingerprint.log", 7, 0, 5, true),
        ("/rc-tail_fingerprint.log", 7, 0, 10, true),
        ("/rc-tail_fingerprint.log", 7, 0, 5, true),
        ("/rc-prefix_digest.log", 7, 0, 10, true),
        ("/rc-prefix_digest.log", 7, 0, 5, true),
        // [10, 20) was archived below the position: no content ends there.
        ("/rc-low.log", 7, 0, 10, true),
        ("/rc-low.log", 7, 20, 30, true),
        ("/rc-low.log", 7, 10, 20, true),
        ("/rc-low.log", 7, 30, 40, true),
        ("/rc-low.log", 7, 0, 5, true),
    ];
    let created = |n: usize| format!("2020-01-01T00:00:{n:02}Z");
    for (n, (path, inode, start, end, commit)) in rows.into_iter().enumerate() {
        let marker = |end| {
            let marker = provable_file_marker(path, inode, start, end);
            let field = path.trim_start_matches("/rc-").trim_end_matches(".log");
            match field {
                "inode" | "content_fingerprint" | "tail_fingerprint" | "prefix_digest" => {
                    without(marker, field)
                }
                _ => marker,
            }
        };
        // The end marker is of the batch's last read, which began later.
        let mut last_read = marker(end);
        if let ProgressMarker::File { start_byte, .. } = &mut last_read {
            *start_byte = end - 1;
        }
        let mut r = sample_record(&format!("rc-{n}"));
        r.source_type = SourceType::File;
        r.source_name = path.into();
        r.progress_start = marker(start);
        r.progress_end = last_read;
        r.resume = ((path, start) == ("/rc-low.log", 10)).then(|| marker(30));
        r.created_at = created(n);
        store.save_batch_state(&r).await.unwrap();
        if commit {
            for st in LEGAL_WALK {
                store.update_batch_state(&r.batch_id, st, &p).await.unwrap();
            }
        } else {
            store.mark_failed(&r.batch_id, "refused").await.unwrap();
        }
    }
    let mut got = Vec::new();
    let keep = &mut |row: crate::ReplacedContent| {
        if row.cursor.path.starts_with("/rc") {
            got.push(row);
        }
        Ok(())
    };
    let read = store.for_each_replaced_content(SourceType::File, keep);
    read.await.unwrap();
    got.sort_by_key(|row| row.replaced_at);
    let want = |path: &str, end: u64, next: usize| {
        let ProgressMarker::File {
            inode,
            content_fingerprint,
            tail_fingerprint,
            prefix_digest,
            ..
        } = provable_file_marker(path, 7, 0, end)
        else {
            unreachable!()
        };
        crate::ReplacedContent {
            batch_id: format!("rc-{}", next - 1),
            cursor: CommittedCursor {
                path: path.into(),
                inode,
                end_byte: end,
                observed_size: Some(end),
                content_fingerprint,
                observed_mtime: None,
                tail_fingerprint,
                observed_ctime: None,
                observed_born: None,
                prefix_digest,
                batch_records: None,
                read_from: None,
                beside_failed: false,
                passed_over: None,
            },
            replaced_at: created(next).parse().unwrap(),
        }
    };
    assert_eq!(
        got,
        [
            want("/rc.log", 30, 2),
            want("/rc.log", 8, 3),
            want("/rc-again.log", 30, 10),
            want("/rc-gap.log", 40, 15),
            want("/rc-low.log", 40, 28),
        ]
    );
    // The visitor's error ends it.
    let mut seen = 0;
    let stop = &mut |_| {
        seen += 1;
        Err(vtop_core::errors::VtopError::Other("test: enough".into()))
    };
    let stopped = store.for_each_replaced_content(SourceType::File, stop);
    let stopped = stopped.await.unwrap_err().to_string();
    assert_eq!((seen, stopped.contains("test: enough")), (1, true));
    // A spool's rows carry no digest.
    let none = &mut |row| panic!("a spool row proves no copy: {row:?}");
    let spools = store.for_each_replaced_content(SourceType::SyslogSpool, none);
    spools.await.unwrap();
}

/// What is archived of a file is told by all its rows, whatever their state
/// (#748): the start of the first read, the end of the last one, and what
/// tells which bytes they were.
async fn every_row_of_a_file_gives_its_range_newest_first(store: &dyn StateStore) {
    let page = vtop_core::types::ContentFingerprint::of(b"one\n");
    let mut chain = vtop_core::checksum::PrefixChain::new();
    chain.update(b"one\n");
    let digest = chain.digest();
    let marker = |path: &str, inode, start, end, known: bool| ProgressMarker::File {
        path: path.into(),
        inode,
        start_byte: start,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: page.clone().filter(|_| known),
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: known.then(|| digest.clone()),
        born: None,
    };
    // Above i64::MAX, which a JSON number of a database can lose.
    let large = u64::MAX - 1;
    let rows = [
        (
            "fr-1",
            "/fr.log",
            Some(7),
            0,
            10,
            BatchState::SourceCommitted,
        ),
        ("fr-2", "/fr.log", Some(7), 10, 20, BatchState::Superseded),
        ("fr-3", "/fr.log", None, 20, 30, BatchState::Failed),
        ("fr-4", "/fr.log", Some(large), 0, 5, BatchState::Batching),
        (
            "fr-5",
            "/fr-b'\"]}.log",
            Some(7),
            0,
            8,
            BatchState::SourceCommitted,
        ),
        (
            "fr-6",
            "/fr-not.log",
            Some(7),
            0,
            9,
            BatchState::SourceCommitted,
        ),
    ];
    let p = BatchPatch::default();
    for (n, (id, path, inode, start, end, state)) in rows.into_iter().enumerate() {
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.source_name = path.into();
        r.progress_start = marker(path, inode, start, end - 1, false);
        // The end marker is of the batch's last read, which began later.
        r.progress_end = marker(path, inode, end - 1, end, id != "fr-4");
        r.created_at = format!("2020-01-01T00:00:{n:02}Z");
        store.save_batch_state(&r).await.unwrap();
        match state {
            BatchState::SourceCommitted => {
                for st in LEGAL_WALK {
                    store.update_batch_state(id, st, &p).await.unwrap();
                }
            }
            BatchState::Failed | BatchState::Superseded => {
                store.mark_failed(id, "refused").await.unwrap();
                if state == BatchState::Superseded {
                    store.update_batch_state(id, state, &p).await.unwrap();
                }
            }
            _ => {}
        }
    }
    // Archived below the position of its file: it says nothing of what was read
    // below its end, and has no digest.
    let mut low = sample_record("fr-low");
    low.source_type = SourceType::File;
    low.source_name = "/fr.log".into();
    low.progress_start = marker("/fr.log", Some(7), 10, 20, false);
    low.progress_end = marker("/fr.log", Some(7), 10, 20, false);
    low.resume = Some(marker("/fr.log", Some(7), 20, 30, true));
    low.created_at = "2020-01-01T00:00:30Z".into();
    walk_to_committed(store, &low).await;
    let paths = ["/fr.log", "/fr-b'\"]}.log", "/fr-none.log"].map(String::from);
    let mut got = Vec::new();
    let keep = &mut |row: crate::FileRange| {
        got.push(row);
        Ok(())
    };
    let read = store.for_each_file_range(SourceType::File, &paths, keep);
    read.await.unwrap();
    let want = rows.into_iter().rev().skip(1);
    let want: Vec<_> = want
        .map(
            |(id, path, inode, start_byte, end_byte, state)| crate::FileRange {
                batch_id: id.into(),
                path: path.into(),
                inode,
                start_byte,
                end_byte,
                committed: state == BatchState::SourceCommitted,
                content_fingerprint: page.clone().filter(|_| id != "fr-4"),
                prefix_digest: (id != "fr-4").then(|| digest.clone()),
            },
        )
        .collect();
    assert_eq!(got, want);
    for (source_type, paths) in [
        (SourceType::File, &[][..]),
        (SourceType::SyslogSpool, &paths[..]),
    ] {
        let none = &mut |row| panic!("nothing was asked for: {row:?}");
        let read = store.for_each_file_range(source_type, paths, none);
        read.await.unwrap();
    }
    // The visitor's error ends it.
    let mut seen = 0;
    let stop = &mut |_| {
        seen += 1;
        Err(vtop_core::errors::VtopError::Other("test: enough".into()))
    };
    let stopped = store.for_each_file_range(SourceType::File, &paths, stop);
    let stopped = stopped.await.unwrap_err().to_string();
    assert_eq!((seen, stopped.contains("test: enough")), (1, true));
}

/// #558: a restart seeds each file's cursor from the ledger. The ledger's
/// per-path MAX(end_byte) mixes every file that has ever lived at the path, so
/// after a rotation it handed the NEW file the OLD file's high-water mark.
/// `committed_cursors` answers with the newest committed batch's inode, end
/// byte and observed length - the newest by the instant it was created.
async fn committed_cursors_never_mix_the_offsets_of_two_files(store: &dyn StateStore) {
    // `file_size` is deliberately NOT the end byte: a bounded read leaves the
    // cursor behind the file's end, and the size the batch observed is what a
    // restart compares a shrunken file against.
    let marker = |path: &str, inode: Option<u64>, end: u64| ProgressMarker::File {
        path: path.into(),
        inode,
        start_byte: 0,
        end_byte: end,
        file_size: end * 10,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let mk = |id: &str, path: &str, inode: Option<u64>, end: u64| {
        let mut r = sample_record(id);
        r.source_type = SourceType::File;
        r.source_name = path.to_string();
        r.progress_start = marker(path, inode, 0);
        r.progress_end = marker(path, inode, end);
        r
    };
    // /rot.log: inode 11 reached byte 900, then the file was rotated and the
    // new one (inode 22) reached byte 60. /same.log was copytruncated: the
    // same inode reached 70, then the new content 30. /legacy.log predates
    // inode tracking. The newest row wins outright.
    for (id, path, inode, end) in [
        ("cur-1", "/rot.log", Some(11), 400),
        ("cur-2", "/rot.log", Some(11), 900),
        ("cur-3", "/rot.log", Some(22), 20),
        ("cur-4", "/rot.log", Some(22), 60),
        ("cur-5", "/same.log", Some(5), 70),
        ("cur-6", "/same.log", Some(5), 30),
        ("cur-7", "/legacy.log", None, 15),
    ] {
        store
            .save_batch_state(&mk(id, path, inode, end))
            .await
            .unwrap();
        let p = BatchPatch::default();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        // `updated_at` orders "most recent": make each commit strictly later.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // The restart cursor is the window READ last, not the one COMMITTED last:
    // recovery can commit an older VERIFIED window after a newer one (review of
    // #564). L1 (inode 41) was read first, L2 (inode 42) second; L2 commits
    // first and L1 last, so `updated_at` would name the older file.
    for (id, inode, end) in [("cur-l1", 41, 100), ("cur-l2", 42, 20)] {
        store
            .save_batch_state(&mk(id, "/late.log", Some(inode), end))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let p = BatchPatch::default();
    for id in ["cur-l2", "cur-l1"] {
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // "Newest" compares instants, not text: `.1Z` sorts after `.15Z` as a
    // string though it is 50 ms earlier (review of #564). Created in that
    // order, as the engine would.
    for (id, created_at, inode, end) in [
        ("cur-z1", "2026-01-01T00:00:00.1Z", 61, 10),
        ("cur-z2", "2026-01-01T00:00:00.15Z", 62, 20),
    ] {
        let mut r = mk(id, "/frac.log", Some(inode), end);
        r.created_at = created_at.into();
        store.save_batch_state(&r).await.unwrap();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
    }
    // An inode above i64::MAX must survive the round trip exactly: a lossy
    // conversion would read as a different (or unknown) identity.
    let huge = u64::MAX - 1;
    store
        .save_batch_state(&mk("cur-huge", "/huge.log", Some(huge), 7))
        .await
        .unwrap();
    for st in LEGAL_WALK {
        store.update_batch_state("cur-huge", st, &p).await.unwrap();
    }
    // An UNCOMMITTED row on the new inode with a bigger end must not count.
    store
        .save_batch_state(&mk("cur-8", "/rot.log", Some(22), 5_000))
        .await
        .unwrap();

    let mut got = store.committed_cursors(SourceType::File).await.unwrap();
    got.retain(|c| {
        [
            "/rot.log",
            "/same.log",
            "/legacy.log",
            "/late.log",
            "/huge.log",
            "/frac.log",
        ]
        .contains(&c.path.as_str())
    });
    got.sort_by(|a, b| a.path.cmp(&b.path));
    let want = |path: &str, inode: Option<u64>, end_byte: u64| CommittedCursor {
        path: path.into(),
        inode,
        end_byte,
        // The NEWEST committed row's observed size, not a maximum: /same.log's
        // newest row ended at 30 (file_size 300) though an earlier one ended at
        // 70, and /rot.log's old inode (9000) must not leak into the new one.
        observed_size: Some(end_byte * 10),
        content_fingerprint: None,
        observed_mtime: None,
        tail_fingerprint: None,
        observed_ctime: None,
        observed_born: None,
        prefix_digest: None,
        batch_records: None,
        read_from: Some(0),
        beside_failed: false,
        passed_over: None,
    };
    assert_eq!(
        got,
        vec![
            want("/frac.log", Some(62), 20),
            want("/huge.log", Some(huge), 7),
            // Read last, committed first: still the restart cursor.
            want("/late.log", Some(42), 20),
            want("/legacy.log", None, 15),
            // The rotated path resumes at the NEW file's 60, not the old 900.
            want("/rot.log", Some(22), 60),
            // copytruncate keeps the inode: the newest row's 30, not the old
            // content's 70 - with a maximum, a restart after the new content
            // regrew past 70 would skip its bytes 30..70 (review of #564).
            want("/same.log", Some(5), 30),
        ]
    );
    // Rows of another source type never appear in a File answer, and a
    // SyslogSpool row is answered for SyslogSpool alone — with its own inode.
    let spool_marker = |path: &str, inode: Option<u64>, end: u64| ProgressMarker::SyslogSpool {
        spool_id: "s".into(),
        path: path.into(),
        inode,
        start_byte: 0,
        end_byte: end,
        received_time_start: None,
        received_time_end: None,
        file_size: None,
        content_fingerprint: None,
        born: None,
    };
    for (id, inode, end) in [("cur-s1", Some(31), 500), ("cur-s2", Some(32), 20)] {
        let mut r = sample_record(id);
        r.source_type = SourceType::SyslogSpool;
        r.source_name = "/rot-spool.log".to_string();
        r.progress_start = spool_marker("/rot-spool.log", inode, 0);
        r.progress_end = spool_marker("/rot-spool.log", inode, end);
        store.save_batch_state(&r).await.unwrap();
        let p = BatchPatch::default();
        for st in LEGAL_WALK {
            store.update_batch_state(id, st, &p).await.unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let spool = store
        .committed_cursors(SourceType::SyslogSpool)
        .await
        .unwrap();
    assert_eq!(
        spool
            .iter()
            .filter(|c| c.path == "/rot-spool.log")
            .collect::<Vec<_>>(),
        vec![&CommittedCursor {
            path: "/rot-spool.log".into(),
            inode: Some(32),
            end_byte: 20,
            // These spool markers record no file length (as before #578).
            observed_size: None,
            content_fingerprint: None,
            observed_mtime: None,
            tail_fingerprint: None,
            observed_ctime: None,
            observed_born: None,
            prefix_digest: None,
            batch_records: None,
            read_from: Some(0),
            beside_failed: false,
            passed_over: None,
        }],
        "the spool answers with the newest inode and that inode's maximum"
    );
    assert!(spool
        .iter()
        .all(|c| !["/rot.log", "/same.log", "/legacy.log"].contains(&c.path.as_str())));
    assert!(store
        .committed_cursors(SourceType::File)
        .await
        .unwrap()
        .iter()
        .all(|c| c.path != "/rot-spool.log"));
}

/// #93: the claim primitive is what makes N engines safe over one store. A
/// live engine's in-flight batches must NEVER transfer; a dead engine's must
/// transfer wholesale once its lease expires; committed rows are never
/// claimable.
pub async fn claims_respect_live_leases_and_take_over_expired_ones(store: &dyn StateStore) {
    let past = "2000-01-01T00:00:00+00:00".to_string();
    let future = "2100-01-01T00:00:00+00:00".to_string();
    let now = "2050-01-01T00:00:00+00:00";

    // engine-a owns one live-leased batch and one expired-leased batch.
    let mut live = sample_record("claim-live");
    live.owner = Some("engine-a".into());
    live.lease_expires_at = Some(future.clone());
    store.save_batch_state(&live).await.unwrap();
    let mut dead = sample_record("claim-dead");
    dead.owner = Some("engine-a".into());
    dead.lease_expires_at = Some(past.clone());
    store.save_batch_state(&dead).await.unwrap();
    // An ownerless pre-#93 row is claimable by anyone.
    store
        .save_batch_state(&sample_record("claim-orphan"))
        .await
        .unwrap();
    // A committed row must never be claimed, whatever its lease says.
    let mut done = sample_record("claim-done");
    done.owner = Some("engine-a".into());
    done.lease_expires_at = Some(past.clone());
    store.save_batch_state(&done).await.unwrap();
    let p = BatchPatch::default();
    for st in LEGAL_WALK {
        store
            .update_batch_state("claim-done", st, &p)
            .await
            .unwrap();
    }

    // A lease expiring EXACTLY at `now` is expired (inclusive boundary): a
    // batch must never sit unclaimable at the instant of expiry.
    let mut edge = sample_record("claim-edge");
    edge.owner = Some("engine-a".into());
    edge.lease_expires_at = Some(now.to_string());
    store.save_batch_state(&edge).await.unwrap();

    // What engine-b will not get is counted for it: the live row, and not the
    // one whose lease ends at `now`, nor a committed one.
    let held = |owner: &'static str| async move {
        let held = store.batches_held_by_others(owner, now).await.unwrap();
        held.into_iter().find(|held| held.owner == "engine-a")
    };
    let of_a = held("engine-b").await.expect("engine-a holds a row");
    assert_eq!((of_a.batches, of_a.lease_until), (1, future.clone()));
    assert_eq!(held("engine-a").await, None, "its own rows are not others'");
    // One entry for each source type: a run reads the sources of one.
    let mut file = sample_record("claim-live-file");
    file.source_type = SourceType::File;
    file.progress_start = provable_file_marker("/claimed.log", 7, 0, 0);
    file.progress_end = provable_file_marker("/claimed.log", 7, 0, 100);
    file.owner = Some("engine-a".into());
    file.lease_expires_at = Some(future.clone());
    store.save_batch_state(&file).await.unwrap();
    let of_a = store.batches_held_by_others("engine-b", now).await.unwrap();
    let of_a = of_a.into_iter().filter(|held| held.owner == "engine-a");
    let of_a: Vec<_> = of_a.map(|held| (held.source_type, held.batches)).collect();
    assert_eq!(of_a, [("file".to_owned(), 1), ("kafka".to_owned(), 1)]);

    // engine-b recovers: gets the expired batch and the orphan - NOT the live
    // one, NOT the committed one.
    let claimed = store
        .claim_incomplete_batches("engine-b", now, &future)
        .await
        .unwrap();
    let ids: Vec<_> = claimed.iter().map(|b| b.batch_id.as_str()).collect();
    assert!(
        ids.contains(&"claim-dead"),
        "expired lease must transfer: {ids:?}"
    );
    assert!(
        ids.contains(&"claim-orphan"),
        "ownerless row must be claimable: {ids:?}"
    );
    assert!(
        ids.contains(&"claim-edge"),
        "expiry is inclusive - a lease ending AT now transfers: {ids:?}"
    );
    assert!(
        !ids.contains(&"claim-live"),
        "a LIVE engine's batch must never transfer: {ids:?}"
    );
    assert!(
        !ids.contains(&"claim-done"),
        "committed rows are never claimable: {ids:?}"
    );
    for b in claimed.iter().filter(|b| b.batch_id.starts_with("claim-")) {
        assert_eq!(b.owner.as_deref(), Some("engine-b"));
        assert_eq!(b.lease_expires_at.as_deref(), Some(future.as_str()));
    }

    // engine-a recovers afterwards: its live batch is still its own; the
    // transferred one now belongs to engine-b under a live lease and must not
    // come back.
    let reclaimed = store
        .claim_incomplete_batches("engine-a", now, &future)
        .await
        .unwrap();
    let ids: Vec<_> = reclaimed.iter().map(|b| b.batch_id.as_str()).collect();
    assert!(
        ids.contains(&"claim-live"),
        "own live batch stays claimable by its owner: {ids:?}"
    );
    assert!(
        !ids.contains(&"claim-dead"),
        "a batch transferred under a live lease must not bounce back: {ids:?}"
    );
}

/// #128: pruning committed history must never move a recovery cursor, never
/// touch non-committed rows, never delete past the age cutoff, and always
/// honor the batch limit.
async fn prune_preserves_cursor_seeds_and_bounds_deletion(store: &dyn StateStore) {
    let file_marker = |path: &str, end: u64| ProgressMarker::File {
        path: path.into(),
        inode: None,
        start_byte: 0,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    let kafka_marker = |partition: i32, group: &str| ProgressMarker::Kafka {
        topic: "app_events".into(),
        partition,
        start_offset: 0,
        end_offset: 10,
        consumer_group: group.into(),
        topic_id: None,
    };
    let record = |id: &str, source_type: SourceType, name: &str, marker: ProgressMarker| {
        let mut r = sample_record(id);
        r.source_type = source_type;
        r.source_name = name.into();
        r.progress_start = marker.clone();
        r.progress_end = marker;
        r
    };
    let committed = [
        record(
            "pr-a10",
            SourceType::File,
            "dir-src",
            file_marker("/logs/a", 10),
        ),
        record(
            "pr-a20",
            SourceType::File,
            "dir-src",
            file_marker("/logs/a", 20),
        ),
        record(
            "pr-a30",
            SourceType::File,
            "dir-src",
            file_marker("/logs/a", 30),
        ),
        record(
            "pr-b05",
            SourceType::File,
            "dir-src",
            file_marker("/logs/b", 5),
        ),
        // #614: the same topic's other partition and another consumer group,
        // each older than pr-k02. Each is its own resume point and survives.
        record(
            "pr-k1p",
            SourceType::Kafka,
            "app_events",
            kafka_marker(1, "vtop-engine"),
        ),
        record(
            "pr-kog",
            SourceType::Kafka,
            "app_events",
            kafka_marker(0, "vtop-engine-old"),
        ),
        record(
            "pr-k01",
            SourceType::Kafka,
            "app_events",
            sample_record("x").progress_end,
        ),
        record(
            "pr-k02",
            SourceType::Kafka,
            "app_events",
            sample_record("x").progress_end,
        ),
    ];
    for rec in &committed {
        store.save_batch_state(rec).await.unwrap();
        for st in LEGAL_WALK {
            store
                .update_batch_state(&rec.batch_id, st, &BatchPatch::default())
                .await
                .unwrap();
        }
    }
    let kafka_offsets = || async {
        let mut offsets: Vec<CommittedKafkaOffset> = store
            .committed_kafka_offsets()
            .await
            .unwrap()
            .into_iter()
            .map(resume_only)
            .collect();
        offsets.sort_by(|a, b| {
            (&a.topic, a.partition, &a.consumer_group, &a.topic_id).cmp(&(
                &b.topic,
                b.partition,
                &b.consumer_group,
                &b.topic_id,
            ))
        });
        offsets
    };
    let kafka_before = kafka_offsets().await;
    // A VERIFIED row on the same path with a HIGHER end_byte: it must be
    // ignored by both the seed aggregate and the prune (state protection).
    let verified = record(
        "pr-v40",
        SourceType::File,
        "dir-src",
        file_marker("/logs/a", 40),
    );
    store.save_batch_state(&verified).await.unwrap();
    for st in &LEGAL_WALK[..6] {
        store
            .update_batch_state("pr-v40", *st, &BatchPatch::default())
            .await
            .unwrap();
    }

    // /logs/c was copytruncated: the newer row ends LOWER than the older one.
    // The newer one is the restart cursor and is what pruning must keep; the
    // highest offset, which pruning used to keep, is the old content's.
    for (id, end) in [("pr-c90", 90), ("pr-c15", 15)] {
        let rec = record(id, SourceType::File, "dir-src", file_marker("/logs/c", end));
        store.save_batch_state(&rec).await.unwrap();
        for st in LEGAL_WALK {
            store
                .update_batch_state(id, st, &BatchPatch::default())
                .await
                .unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }

    // The battery shares one store across checks, so earlier residue may
    // contribute additional paths; assert on this check's paths and on
    // before/after invariance rather than absolute contents.
    let seeds = || async {
        let mut seeds = store.committed_cursors(SourceType::File).await.unwrap();
        seeds.sort_by(|a, b| a.path.cmp(&b.path));
        // Not where a read starts, but whether a report is a warning: it
        // goes with the superseded row it was told by.
        seeds.iter_mut().for_each(|c| c.beside_failed = false);
        seeds
    };
    let seeds_before = seeds().await;
    let end_of = |seeds: &[crate::models::CommittedCursor], path: &str| {
        seeds.iter().find(|c| c.path == path).map(|c| c.end_byte)
    };
    assert_eq!(end_of(&seeds_before, "/logs/a"), Some(30));
    assert_eq!(end_of(&seeds_before, "/logs/b"), Some(5));
    assert_eq!(end_of(&seeds_before, "/logs/c"), Some(15));

    // Nothing is older than the epoch: age protection deletes zero rows.
    assert_eq!(
        store
            .prune_committed_history("1970-01-01T00:00:00+00:00", 100)
            .await
            .unwrap(),
        0
    );

    // Deletable set under a future cutoff: pr-a10, pr-a20 (path /logs/a has a
    // newer committed row), pr-c90 (older than pr-c15 though its offset is
    // higher), pr-k01 (a newer row of its partition and group exists).
    // Protected: pr-a30, pr-b05 and pr-c15 (newest per path), pr-k02, pr-k1p
    // and pr-kog (newest of their partition and consumer group, #614), pr-v40
    // (not SOURCE_COMMITTED).
    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    assert_eq!(
        store.prune_committed_history(&future, 1).await.unwrap(),
        1,
        "the batch limit bounds every pass"
    );
    // Drain in bounded passes until quiescent: incremental pruning must
    // converge and a converged store must report zero. The bound is over what
    // all the checks before this one left, two rows to a pass.
    let mut passes = 0;
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {
        passes += 1;
        assert!(passes < 512, "pruning must converge");
    }
    assert_eq!(
        store.prune_committed_history(&future, 100).await.unwrap(),
        0
    );

    assert_eq!(
        seeds_before,
        seeds().await,
        "cursor seeds are prune-invariant"
    );
    assert_eq!(
        kafka_before,
        kafka_offsets().await,
        "kafka resume points are prune-invariant"
    );
    for survivor in [
        "pr-a30", "pr-b05", "pr-c15", "pr-k02", "pr-k1p", "pr-kog", "pr-v40",
    ] {
        assert!(
            store.get_batch(survivor).await.unwrap().is_some(),
            "{survivor} must survive"
        );
    }
    for deleted in ["pr-a10", "pr-a20", "pr-c90", "pr-k01"] {
        assert!(
            store.get_batch(deleted).await.unwrap().is_none(),
            "{deleted} must be pruned"
        );
    }
}

/// The answer that holds the newest-created committed row is what the adapter
/// falls back to when it cannot learn the topic's id, so pruning must not move
/// it: with rows of a known id and of none interleaved, a lower-ending row of
/// the newest incarnation is not the highest of its id and not the newest of
/// the rows with no id, and was deleted, which made another answer the newest.
/// (Its id is also unresolved here, which keeps it, so this holds twice.)
async fn pruning_does_not_move_the_answer_that_holds_the_newest_kafka_row(store: &dyn StateStore) {
    let topic = "kafka_prune_newest";
    for (id, topic_id, range, at) in [
        ("a", Some("inc-1"), (10, 19), "00:00:01"),
        ("b", None, (0, 5), "00:00:02"),
        ("c", Some("inc-1"), (0, 9), "00:00:03"),
    ] {
        commit_kafka_row(
            store,
            &kafka_row(
                topic,
                0,
                topic_id,
                &format!("{topic}-{id}"),
                range,
                &format!("2030-05-01T{at}Z"),
            ),
        )
        .await;
    }
    let before = vec![
        kafka_answer(topic, 0, None, 5, None),
        kafka_answer(topic, 0, Some("inc-1"), 19, Some(9)),
    ];
    assert_eq!(kafka_answers(store, topic, 0).await, before);
    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {}
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        before,
        "the newest-created row (c) holds the fallback answer and must be kept"
    );
    assert!(store
        .get_batch(&format!("{topic}-c"))
        .await
        .unwrap()
        .is_some());
}

/// Pruning keeps the row the Kafka restart resumes from, for every incarnation
/// of the topic: per topic id the row with the HIGHEST end offset, not the
/// newest-created; for rows with no id the newest, as before the id existed.
///
/// After the A, B, C sequence the newest-created committed row (C, end 9) ends
/// below B (end 19); pruning by creation order kept C and deleted B, and the
/// next restart resumed below what was archived. The same topic recreated
/// under a new id keeps its own highest row beside it (the old log's end is
/// not the new log's), and the rows of no id keep their newest, never ranked
/// against either.
async fn prune_keeps_the_max_end_row_of_each_topic_incarnation(store: &dyn StateStore) {
    let topic = "kafka_prune_a_b_c";
    // Incarnation 1: the A, B, C sequence (B, end 19, is the row to keep).
    commit_the_a_b_c_sequence(store, topic, 0, Some("inc-1"), "2030-02-01").await;
    // Incarnation 2, the topic created again: offsets from zero, later rows.
    for (id, range, at) in [("n1", (0, 4), "00:00:01"), ("n2", (5, 9), "00:00:02")] {
        commit_kafka_row(
            store,
            &kafka_row(
                topic,
                0,
                Some("inc-2"),
                &format!("{topic}-{id}"),
                range,
                &format!("2030-03-01T{at}Z"),
            ),
        )
        .await;
    }
    // Rows from before the id was recorded: the older one ends higher, and
    // the newer one is the one the ledger resumed from.
    for (id, range, at) in [
        ("l-high", (0, 99), "00:00:01"),
        ("l-low", (100, 105), "00:00:02"),
    ] {
        commit_kafka_row(
            store,
            &kafka_row(
                topic,
                0,
                None,
                &format!("{topic}-{id}"),
                range,
                &format!("2029-12-01T{at}Z"),
            ),
        )
        .await;
    }
    let before = vec![
        kafka_answer(topic, 0, None, 105, None),
        kafka_answer(topic, 0, Some("inc-1"), 19, None),
        kafka_answer(topic, 0, Some("inc-2"), 9, Some(9)),
    ];
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        before,
        "the resume answers before the prune"
    );

    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    let ours = |rows: Vec<BatchRecord>| -> Vec<String> {
        let mut ids: Vec<String> = rows
            .into_iter()
            .map(|r| r.batch_id)
            .filter(|id| id.starts_with(topic))
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(
        ours(store.prune_candidates(&future, 10_000).await.unwrap()),
        [
            "kafka_prune_a_b_c-a",
            "kafka_prune_a_b_c-l-high",
            "kafka_prune_a_b_c-n1",
        ],
        "A (superseded), the new incarnation's first row and the older of the rows with no id \
         are candidates; inc-1 is UNRESOLVED (its newest row, C, ends below its highest, B), so \
         C stays with B until a later row catches up, and n2 (of inc-2) and \
         l-low (the newest with no id) are never candidates"
    );
    let mut passes = 0;
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {
        passes += 1;
        assert!(passes < 64, "pruning must converge");
    }
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        before,
        "every incarnation's resume point is prune-invariant"
    );
    for kept in ["b", "c", "n2", "l-low"] {
        assert!(
            store
                .get_batch(&format!("{topic}-{kept}"))
                .await
                .unwrap()
                .is_some(),
            "{kept} must survive"
        );
    }
    for gone in ["a", "n1", "l-high"] {
        assert!(
            store
                .get_batch(&format!("{topic}-{gone}"))
                .await
                .unwrap()
                .is_none(),
            "{gone} must be pruned"
        );
    }

    // A later row catches inc-1 up (end 29 is above B's 19): it is resolved,
    // and B, C and the old row are history below it.
    commit_kafka_row(
        store,
        &kafka_row(
            topic,
            0,
            Some("inc-1"),
            &format!("{topic}-d"),
            (20, 29),
            "2030-02-02T00:00:01Z",
        ),
    )
    .await;
    let resolved = vec![
        kafka_answer(topic, 0, None, 105, None),
        kafka_answer(topic, 0, Some("inc-1"), 29, None),
        kafka_answer(topic, 0, Some("inc-2"), 9, Some(9)),
    ];
    assert_eq!(kafka_answers(store, topic, 0).await, resolved);
    assert_eq!(
        ours(store.prune_candidates(&future, 10_000).await.unwrap()),
        ["kafka_prune_a_b_c-b", "kafka_prune_a_b_c-c"],
        "with inc-1 resolved, B (below D) and C are candidates"
    );
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {}
    assert_eq!(kafka_answers(store, topic, 0).await, resolved);
    assert!(store
        .get_batch(&format!("{topic}-d"))
        .await
        .unwrap()
        .is_some());
}

/// An unclean leader election truncates a partition and keeps its topic id, so
/// the replacement records reuse offsets already archived: the log's committed
/// rows climb to 500, then a row ending at 19 overlaps the range of an earlier
/// one. The highest end (500) would skip the replacement records 20 to 500
/// once the log regrows past it, so the id answers with its NEWEST row's end
/// (19), as rows with no id do - a re-read, never a skip. The A, B, C sequence
/// has no overlap (C fills the hole below B) and keeps the maximum.
async fn a_truncated_log_under_one_topic_id_falls_back_to_the_newest_row(store: &dyn StateStore) {
    let topic = "kafka_resume_truncated";
    for rec in [
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "tr-1",
            (0, 99),
            "2030-07-01T00:00:01Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "tr-2",
            (100, 500),
            "2030-07-01T00:00:02Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "tr-3",
            (10, 19),
            "2030-07-01T00:00:03Z",
        ),
    ] {
        commit_kafka_row(store, &rec).await;
    }
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        vec![kafka_answer(topic, 0, Some("inc-1"), 19, Some(19))],
        "tr-3 (10 to 19) overlaps the earlier tr-1 (0 to 99): offsets were reused, so the \
         answer is the newest row's end, not the highest (500)"
    );
}

/// Pruning keeps what the truncation test needs while the log's id is
/// unresolved (its newest row ends below its highest), so the answer does not
/// change under a prune; once the log passes its old end, the rows below are
/// history.
async fn pruning_keeps_the_rows_that_show_a_truncation_until_the_log_has_passed_them(
    store: &dyn StateStore,
) {
    let topic = "kafka_prune_truncated";
    for rec in [
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "pt-1",
            (0, 99),
            "2030-08-01T00:00:01Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "pt-2",
            (100, 500),
            "2030-08-01T00:00:02Z",
        ),
        kafka_row(
            topic,
            0,
            Some("inc-1"),
            "pt-3",
            (10, 19),
            "2030-08-01T00:00:03Z",
        ),
    ] {
        commit_kafka_row(store, &rec).await;
    }
    let truncated = vec![kafka_answer(topic, 0, Some("inc-1"), 19, Some(19))];
    assert_eq!(kafka_answers(store, topic, 0).await, truncated);
    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {}
    assert_eq!(
        kafka_answers(store, topic, 0).await,
        truncated,
        "pruning must not take the overlap away: the answer would jump back to 500"
    );
    for id in ["pt-1", "pt-2", "pt-3"] {
        assert!(
            store.get_batch(id).await.unwrap().is_some(),
            "{id} is kept while the id is unresolved"
        );
    }
    // The log regrows past its old end: resolved, the rows below are history.
    commit_kafka_row(
        store,
        &kafka_row(
            topic,
            0,
            Some("inc-1"),
            "pt-4",
            (20, 600),
            "2030-08-01T00:00:04Z",
        ),
    )
    .await;
    let resolved = vec![kafka_answer(topic, 0, Some("inc-1"), 600, Some(600))];
    assert_eq!(kafka_answers(store, topic, 0).await, resolved);
    while store.prune_committed_history(&future, 2).await.unwrap() > 0 {}
    assert_eq!(kafka_answers(store, topic, 0).await, resolved);
    for gone in ["pt-1", "pt-2", "pt-3"] {
        assert!(
            store.get_batch(gone).await.unwrap().is_none(),
            "{gone} is below the highest and the id is resolved: pruned"
        );
    }
    assert!(store.get_batch("pt-4").await.unwrap().is_some());
}

/// #560: a prune that must keep an anchor lists its rows first and deletes
/// only those - never a row it did not list, never a row that has since
/// gained a reason to stay, and never more than the listing's limit.
async fn listed_prune_deletes_only_what_was_listed(store: &dyn StateStore) {
    let marker = |end: u64| ProgressMarker::File {
        path: "/logs/listed".into(),
        inode: None,
        start_byte: 0,
        end_byte: end,
        file_size: end,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    };
    for (id, end) in [("lp-10", 10), ("lp-20", 20), ("lp-30", 30), ("lp-40", 40)] {
        let mut rec = sample_record(id);
        rec.source_type = SourceType::File;
        rec.source_name = "listed-src".into();
        rec.progress_start = marker(end - 10);
        rec.progress_end = marker(end);
        store.save_batch_state(&rec).await.unwrap();
        for st in LEGAL_WALK {
            store
                .update_batch_state(id, st, &BatchPatch::default())
                .await
                .unwrap();
        }
    }
    let future = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    let ours = |rows: Vec<BatchRecord>| -> Vec<String> {
        rows.into_iter()
            .map(|r| r.batch_id)
            .filter(|id| id.starts_with("lp-"))
            .collect()
    };

    // Listing deletes nothing, and never names the row a seed needs.
    let listed = ours(store.prune_candidates(&future, 1_000).await.unwrap());
    assert_eq!(
        listed,
        ["lp-10", "lp-20", "lp-30"],
        "the newest row is never a candidate"
    );
    assert!(
        store.get_batch("lp-10").await.unwrap().is_some(),
        "listing deleted a row"
    );
    let limited = store.prune_candidates(&future, 1).await.unwrap();
    assert_eq!(limited.len(), 1, "the limit bounds the listing");

    // Delete a listed SUBSET plus a row that was never a candidate: only the
    // listed candidates go.
    let deleted = store
        .prune_listed(
            &future,
            &["lp-10".into(), "lp-40".into(), "no-such-row".into()],
        )
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    assert!(store.get_batch("lp-10").await.unwrap().is_none());
    assert!(
        store.get_batch("lp-40").await.unwrap().is_some(),
        "the newest row of its path was deleted because it was named"
    );
    assert!(
        store.get_batch("lp-20").await.unwrap().is_some(),
        "a row that was listed but not named in the delete was deleted"
    );
    // An age cutoff the rows do not meet protects them even when named.
    let past = "1970-01-01T00:00:00+00:00";
    assert_eq!(
        store
            .prune_listed(past, &["lp-20".into(), "lp-30".into()])
            .await
            .unwrap(),
        0
    );
    assert_eq!(store.prune_listed(&future, &[]).await.unwrap(), 0);
    assert_eq!(
        store
            .prune_listed(&future, &["lp-20".into(), "lp-30".into()])
            .await
            .unwrap(),
        2
    );
}

/// Someone who can write the ledger, past the rules that the stores keep.
#[async_trait::async_trait]
pub trait ByHand: StateStore {
    async fn by_hand(&self, sql: String);
}

#[async_trait::async_trait]
impl ByHand for crate::SqliteStateStore {
    async fn by_hand(&self, sql: String) {
        // `execute_raw` takes literals; a test process is short.
        self.execute_raw(Box::leak(sql.into_boxed_str()))
            .await
            .unwrap();
    }
}

#[cfg(feature = "postgres")]
#[async_trait::async_trait]
impl ByHand for crate::PgStateStore {
    async fn by_hand(&self, sql: String) {
        let sql = format!(
            "ALTER TABLE batches DISABLE TRIGGER USER; {sql}; \
             ALTER TABLE batches ENABLE TRIGGER USER"
        );
        self.execute_raw(Box::leak(sql.into_boxed_str()))
            .await
            .unwrap();
    }
}

const POSITIONED: [SourceType; 3] = [SourceType::Kafka, SourceType::File, SourceType::SyslogSpool];

/// Every read that a start takes the positions of a source from, with the end of
/// each position it gave.
async fn position_reads(
    store: &dyn StateStore,
    of: &SourceType,
) -> Vec<(&'static str, Result<Vec<u64>, VtopError>)> {
    if *of == SourceType::Kafka {
        let ends = |ends: Vec<CommittedKafkaOffset>| {
            let mut ends: Vec<u64> = ends.iter().map(|at| at.end_offset as u64).collect();
            ends.sort_unstable();
            ends
        };
        let offsets = store.committed_kafka_offsets().await;
        return vec![("committed_kafka_offsets", offsets.map(ends))];
    }
    let ends = |cursors: Vec<CommittedCursor>| {
        let mut ends: Vec<u64> = cursors.iter().map(|at| at.end_byte).collect();
        ends.sort_unstable();
        ends
    };
    let highest = |paths: Vec<(String, u64)>| {
        let mut ends: Vec<u64> = paths.iter().map(|(_, end)| *end).collect();
        ends.sort_unstable();
        ends
    };
    let by_path = store.committed_cursors(of.clone()).await;
    let by_file = store.committed_cursors_by_file(of.clone()).await;
    let max = store.max_committed_end_bytes(of.clone()).await;
    vec![
        ("committed_cursors", by_path.map(ends)),
        ("committed_cursors_by_file", by_file.map(ends)),
        ("max_committed_end_bytes", max.map(highest)),
    ]
}

/// Add a committed row whose position is `json`, written as it is.
async fn commit_by_hand(store: &dyn ByHand, id: &str, json: &str) {
    let of = serde_json::from_str::<serde_json::Value>(json).unwrap()["source_type"].clone();
    let of = of.as_str().unwrap();
    store
        .by_hand(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             VALUES ('{id}', 'default', '{of}', 'by-hand', 'raw', 'batching', '{json}', '{json}', \
              '2026-07-01T10:00:00.000000+00:00', '2026-07-01T10:00:00.000000+00:00'); \
             UPDATE batches SET state = 'source_committed' WHERE batch_id = '{id}'"
        ))
        .await;
}

/// A ledger that v0.1.0 made (`tests/fixtures/ledger-v0.1.0`), opened by this
/// release: no row of it is refused, and each source goes on where it was.
pub async fn a_ledger_of_v0_1_0_is_read(store: &dyn StateStore) {
    let mut rows = store.list_batches().await.unwrap();
    rows.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
    let ids: Vec<&str> = rows.iter().map(|row| row.batch_id.as_str()).collect();
    assert_eq!(ids, ["v010-file", "v010-kafka", "v010-spool"]);
    for row in &rows {
        assert_eq!(row.state, BatchState::SourceCommitted);
        // Of a later release, so not known.
        assert_eq!((row.verification_class, &row.sealed_at), (None, &None));
        assert_eq!((&row.owner, row.object_size_bytes), (&None, None));
    }
    for (of, end) in [
        (SourceType::Kafka, 9),
        (SourceType::File, 120),
        (SourceType::SyslogSpool, 80),
    ] {
        for (read, ends) in position_reads(store, &of).await {
            assert_eq!(ends.unwrap(), [end], "{read} of {of:?}");
        }
    }
    assert!(store.list_incomplete_batches().await.unwrap().is_empty());
}

/// The fields that are required of a position are in the rows of every release.
/// One row of each shape there was: a release adds a field, and none was taken
/// away. For an empty ledger of its own.
pub async fn every_shape_of_position_since_v0_1_0_is_read(store: &dyn ByHand) {
    const PAGE: &str =
        r#"{"len":10,"sha256":"01ba4719c80b6fe911b091a7c05124b64eeece964e09c058ef8f9805daca546b"}"#;
    let file = |path: &str, inode: &str, later: &str| {
        format!(
            r#"{{"source_type":"file","path":"{path}","inode":{inode},"start_byte":0,"end_byte":10,"file_size":10,"mtime":"2026-07-01T09:59:59+00:00"{later}}}"#
        )
    };
    let spool = |path: &str, later: &str| {
        format!(
            r#"{{"source_type":"syslog_spool","spool_id":"{path}","path":"{path}","inode":8,"start_byte":0,"end_byte":10,"received_time_start":null,"received_time_end":null{later}}}"#
        )
    };
    let kafka = |topic: &str, later: &str| {
        format!(
            r#"{{"source_type":"kafka","topic":"{topic}","partition":0,"start_offset":0,"end_offset":10,"consumer_group":"g"{later}}}"#
        )
    };
    let first_page = format!(r#","content_fingerprint":{PAGE}"#);
    let both_pages = format!(r#"{first_page},"tail_fingerprint":{PAGE}"#);
    let with_ctime = format!(r#"{both_pages},"ctime":"2026-07-01T09:59:59.000000001+00:00""#);
    let now = serde_json::to_string(&provable_file_marker("/now.log", 9, 0, 10)).unwrap();
    // The inode is above what SQL can hold as a whole number.
    let large = file("/large.log", "18446744073709551615", "");
    let shapes = [
        file("/v0.1.0.log", "7", ""),
        file("/v0.1.0-no-inode.log", "null", ""),
        file("/v0.7.0.log", "7", &first_page),
        file("/v0.8.0.log", "7", &both_pages),
        file("/v0.10.0.log", "7", &with_ctime),
        now,
        large,
        spool("/v0.1.0.spool", ""),
        spool("/v0.7.0.spool", &format!(r#","file_size":10{first_page}"#)),
        kafka("v0.1.0", ""),
        kafka("v0.10.3", r#","topic_id":"Zk3pXK7bTfyqY0v9mQw1ZA""#),
    ];
    for (n, json) in shapes.iter().enumerate() {
        commit_by_hand(store, &format!("shape-{n}"), json).await;
    }
    assert_eq!(store.list_batches().await.unwrap().len(), shapes.len());
    for of in POSITIONED {
        let tag = format!(r#""source_type":"{}""#, of.as_str());
        let of_it = shapes.iter().filter(|json| json.contains(&tag)).count();
        for (read, ends) in position_reads(store, &of).await {
            assert_eq!(ends.unwrap(), vec![10; of_it], "{read} of {of:?}");
        }
    }
    store.by_hand("DELETE FROM batches".into()).await;
}

/// A position with a field that is missing or of another type, in a committed
/// row and in one that failed, ends each read of the positions of its source.
/// The error names table, column, field and row, and never the value. What the
/// row stands for is never left out of an answer, nor taken for 0. For an empty
/// ledger of its own.
pub async fn a_damaged_position_ends_every_read_of_its_source(store: &dyn ByHand) {
    use crate::columns::{position_fields, Holds};
    const VALUE: &str = "the value";
    let marker = |of: &SourceType, name: &str| match of {
        SourceType::Kafka => format!(
            r#"{{"source_type":"kafka","topic":"{name}","partition":0,"start_offset":0,"end_offset":10,"consumer_group":"g","topic_id":"Zk3pXK7bTfyqY0v9mQw1ZA"}}"#
        ),
        SourceType::File => {
            serde_json::to_string(&provable_file_marker(&format!("/{name}.log"), 9, 0, 10)).unwrap()
        }
        SourceType::SyslogSpool => format!(
            r#"{{"source_type":"syslog_spool","spool_id":"{name}","path":"/{name}.spool","inode":8,"start_byte":0,"end_byte":10,"received_time_start":null,"received_time_end":null,"file_size":10}}"#
        ),
    };
    for of in POSITIONED {
        for name in ["whole", "damaged"] {
            let id = format!("{name}-{}", of.as_str());
            commit_by_hand(store, &id, &marker(&of, name)).await;
        }
    }
    for of in POSITIONED {
        let id = format!("damaged-{}", of.as_str());
        let whole = marker(&of, "damaged");
        let write = |column: &str, json: &str, state: &str| {
            store.by_hand(format!(
                "UPDATE batches SET {column} = '{json}', state = '{state}' WHERE batch_id = '{id}'"
            ))
        };
        let mut damage: Vec<(&str, String, Option<&str>)> = vec![
            // Text that is no JSON at all: an index reads the other column.
            ("progress_start_json", VALUE.to_owned(), None),
            ("progress_start_json", "null".to_owned(), Some("")),
            ("progress_end_json", "null".to_owned(), Some("")),
            ("progress_end_json", "[]".to_owned(), Some("")),
        ];
        for (column, field, holds) in position_fields(&of) {
            let mut with = |value: Option<serde_json::Value>| {
                let mut json: serde_json::Value = serde_json::from_str(&whole).unwrap();
                let fields = json.as_object_mut().unwrap();
                match value {
                    Some(value) => fields.insert((*field).to_owned(), value),
                    None => fields.remove(*field),
                };
                damage.push((*column, json.to_string(), Some(*field)));
            };
            let number = serde_json::json!(987_654_321);
            match holds {
                Holds::Text => {
                    with(None);
                    with(Some(number));
                    with(Some(serde_json::Value::Null));
                }
                Holds::Number => {
                    with(None);
                    with(Some(VALUE.into()));
                    with(Some(serde_json::Value::Null));
                    with(Some(serde_json::json!(98.765)));
                }
                Holds::MaybeText => with(Some(number)),
                Holds::MaybeNumber => with(Some(VALUE.into())),
            }
            if matches!(holds, Holds::Number | Holds::MaybeNumber) {
                with(Some(serde_json::json!(-987_654_321)));
            }
        }
        for (column, json, field) in &damage {
            for state in ["source_committed", "failed"] {
                write(column, json, state).await;
                for (read, ends) in position_reads(store, &of).await {
                    let case = format!("{read}, {state}, {column} = {json}");
                    let error = match ends {
                        Err(VtopError::StateRefused(error)) => error,
                        other => panic!("{case}: {other:?}"),
                    };
                    let named = format!("ledger row {id} cannot be read: table batches, ");
                    assert!(error.contains(&named), "{case}: {error}");
                    assert!(
                        error.contains(&format!("column {column}")),
                        "{case}: {error}"
                    );
                    if let Some(field) = field.filter(|field| !field.is_empty()) {
                        assert!(error.contains(&format!("`{field}`")), "{case}: {error}");
                    }
                    for value in [VALUE, "987654321", "98.765"] {
                        assert!(!error.contains(value), "{case}: {error}");
                    }
                }
                // The other sources are read as before.
                for other in POSITIONED.iter().filter(|other| **other != of) {
                    for (read, ends) in position_reads(store, other).await {
                        assert_eq!(ends.unwrap(), [10, 10], "{read} of {other:?}");
                    }
                }
            }
            write(column, &whole, "source_committed").await;
        }
        for (read, ends) in position_reads(store, &of).await {
            assert_eq!(ends.unwrap(), [10, 10], "{read} of {of:?}, put right");
        }
    }

    // A row whose source is none, or another spelling of one, is in no answer
    // about a source: which one it is missing from is not known, so each read is
    // an error. The time decides which row is the newest, so it is checked too,
    // for the rows of the source.
    for (column, value) in [
        ("source_type", VALUE),
        ("source_type", "File"),
        ("created_at", VALUE),
        ("created_at", ""),
    ] {
        for state in ["source_committed", "failed"] {
            store
                .by_hand(format!(
                    "UPDATE batches SET {column} = '{value}', state = '{state}' \
                     WHERE batch_id = 'damaged-file'"
                ))
                .await;
            for of in POSITIONED {
                for (read, ends) in position_reads(store, &of).await {
                    let case = format!("{read} of {of:?}, {state}, {column} = {value:?}");
                    if column == "created_at" && of != SourceType::File {
                        assert_eq!(ends.unwrap(), [10, 10], "{case}");
                        continue;
                    }
                    let error = ends.expect_err(&case).to_string();
                    let named = format!(
                        "ledger row damaged-file cannot be read: table batches, column {column}"
                    );
                    assert!(error.contains(&named), "{case}: {error}");
                    assert!(!error.contains(VALUE), "{case}: {error}");
                }
            }
            store
                .by_hand(
                    "UPDATE batches SET source_type = 'file', state = 'source_committed', \
                     created_at = '2026-07-01T10:00:00.000000+00:00' \
                     WHERE batch_id = 'damaged-file'"
                        .into(),
                )
                .await;
        }
    }

    // Whether a range was archived is asked of one file, while the engine runs.
    // A row that does not say what it holds is an error there too.
    let failed = ("2026-07-01T09:59:59.000000+00:00", "failed");
    let asked = || store.committed_over(SourceType::File, "/damaged.log", 9, 0..10, failed);
    assert_eq!(asked().await.unwrap().found().len(), 1);
    let whole = marker(&SourceType::File, "damaged");
    for (column, field) in [
        ("progress_start_json", "start_byte"),
        ("progress_end_json", "end_byte"),
    ] {
        for value in [r#""the value""#, "null"] {
            let json = whole.replace(
                &format!(r#""{field}":{}"#, if field == "end_byte" { 10 } else { 0 }),
                &format!(r#""{field}":{value}"#),
            );
            assert_ne!(json, whole);
            let set = |json: &str| {
                store.by_hand(format!(
                    "UPDATE batches SET {column} = '{json}' WHERE batch_id = 'damaged-file'"
                ))
            };
            set(&json).await;
            let error = asked().await.unwrap_err().to_string();
            assert!(
                error.contains("ledger row damaged-file") && error.contains(column),
                "{column}, {value}: {error}"
            );
            assert!(!error.contains(VALUE), "{error}");
            set(&whole).await;
        }
    }
    // Nor one that does not say when: what was archived since is told by it.
    for value in [VALUE, ""] {
        let set = format!("UPDATE batches SET created_at = '{value}'");
        store.by_hand(set).await;
        let error = asked().await.unwrap_err().to_string();
        let named = "ledger row damaged-file cannot be read: table batches, column created_at";
        assert!(error.contains(named), "{value:?}: {error}");
        assert!(!error.contains(VALUE), "{error}");
    }
    store.by_hand("DELETE FROM batches".into()).await;
}
