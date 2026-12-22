use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::{tempdir, TempDir};
use uuid::Uuid;
use vtop_log::{
    ActiveSegment, CatalogSegmentState, Durability, LogRecord, QuarantineReason, RangeLineage,
    SegmentConfig, SegmentDescriptor, SegmentSet, StartupCatalog, UnfinishedCreation,
};

fn descriptor(segment_id: u128, base_offset: u64) -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(segment_id),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset,
    }
}

fn config() -> SegmentConfig {
    SegmentConfig {
        max_record_bytes: 1024,
        max_group_bytes: 4096,
        max_segment_bytes: 16 * 1024,
        max_segment_records: 100,
        index_stride: 2,
    }
}

fn record(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(200),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 1_700_000_000_000 + sequence as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: format!("record-{sequence}").into_bytes(),
    }
}

fn snapshot(directory: &Path) -> BTreeMap<OsString, Vec<u8>> {
    fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let path = entry.path();
            (entry.file_name(), fs::read(path).unwrap())
        })
        .collect()
}

fn discover_read_only(directory: &Path) -> StartupCatalog {
    let before = snapshot(directory);
    let first = StartupCatalog::discover(directory).unwrap();
    assert_eq!(
        snapshot(directory),
        before,
        "discovery changed stored bytes"
    );
    let second = StartupCatalog::discover(directory).unwrap();
    assert_eq!(second, first, "startup decision changed between scans");
    assert_eq!(
        snapshot(directory),
        before,
        "repeat discovery changed bytes"
    );
    first
}

#[derive(Clone, Copy)]
enum Expected {
    Active,
    Sealed,
    Invalid,
    ConflictingPrimaries,
}

struct Scenario {
    name: &'static str,
    directory: TempDir,
    expected: Expected,
}

fn create_active(name: &str, segment_id: u128) -> (TempDir, PathBuf) {
    let directory = tempdir().unwrap();
    let path = directory.path().join(format!("{name}.active"));
    drop(ActiveSegment::create(&path, descriptor(segment_id, 0), config()).unwrap());
    (directory, path)
}

fn create_sealed(name: &str, segment_id: u128) -> (TempDir, PathBuf) {
    let (directory, active) = create_active(name, segment_id);
    let sealed = active.with_extension("segment");
    let segment = ActiveSegment::recover(&active).unwrap();
    drop(segment.seal().unwrap());
    (directory, sealed)
}

#[test]
fn startup_matrix_covers_create_commit_and_seal_publication_states() {
    let (created, _) = create_active("created", 1);

    let (missing_commit, missing_commit_active) = create_active("missing-commit", 2);
    fs::remove_file(missing_commit_active.with_extension("commit")).unwrap();

    let (index_published, index_active) = create_sealed("index-published", 3);
    let index_active_path = index_active.with_extension("active");
    fs::rename(&index_active, &index_active_path).unwrap();
    fs::remove_file(index_active.with_extension("manifest.json")).unwrap();

    let (manifest_published, manifest_segment) = create_sealed("manifest-published", 4);
    fs::rename(&manifest_segment, manifest_segment.with_extension("active")).unwrap();

    let (sealed_complete, _) = create_sealed("sealed-complete", 5);

    let (sealed_without_index, sealed_without_index_path) =
        create_sealed("sealed-without-index", 6);
    fs::remove_file(sealed_without_index_path.with_extension("index")).unwrap();

    let (sealed_without_manifest, sealed_without_manifest_path) =
        create_sealed("sealed-without-manifest", 7);
    fs::remove_file(sealed_without_manifest_path.with_extension("manifest.json")).unwrap();

    let (conflicting_primaries, conflicting_segment) = create_sealed("both", 8);
    fs::copy(
        &conflicting_segment,
        conflicting_segment.with_extension("active"),
    )
    .unwrap();

    let scenarios = [
        Scenario {
            name: "active after initial commit publication",
            directory: created,
            expected: Expected::Active,
        },
        Scenario {
            name: "active before initial commit publication",
            directory: missing_commit,
            expected: Expected::Invalid,
        },
        Scenario {
            name: "active after index publication",
            directory: index_published,
            expected: Expected::Active,
        },
        Scenario {
            name: "active after manifest publication but before rename",
            directory: manifest_published,
            expected: Expected::Active,
        },
        Scenario {
            name: "sealed after primary rename",
            directory: sealed_complete,
            expected: Expected::Sealed,
        },
        Scenario {
            name: "sealed with rebuildable index absent",
            directory: sealed_without_index,
            expected: Expected::Sealed,
        },
        Scenario {
            name: "sealed before required manifest publication",
            directory: sealed_without_manifest,
            expected: Expected::Invalid,
        },
        Scenario {
            name: "ambiguous active and sealed primaries",
            directory: conflicting_primaries,
            expected: Expected::ConflictingPrimaries,
        },
    ];

    for scenario in scenarios {
        let catalog = discover_read_only(scenario.directory.path());
        match scenario.expected {
            Expected::Active | Expected::Sealed => {
                assert!(
                    catalog.quarantined.is_empty(),
                    "{} unexpectedly quarantined: {:?}",
                    scenario.name,
                    catalog.quarantined
                );
                assert_eq!(catalog.entries.len(), 1, "{}", scenario.name);
                let expected_state = match scenario.expected {
                    Expected::Active => CatalogSegmentState::Active,
                    Expected::Sealed => CatalogSegmentState::Sealed,
                    _ => unreachable!(),
                };
                assert_eq!(
                    catalog.entries[0].state, expected_state,
                    "{}",
                    scenario.name
                );
            }
            Expected::Invalid => {
                assert!(catalog.entries.is_empty(), "{}", scenario.name);
                assert_eq!(catalog.quarantined.len(), 1, "{}", scenario.name);
                assert!(
                    catalog.quarantined[0]
                        .reasons
                        .iter()
                        .any(|reason| matches!(reason, QuarantineReason::InvalidArtifact(_))),
                    "{}: {:?}",
                    scenario.name,
                    catalog.quarantined[0].reasons
                );
            }
            Expected::ConflictingPrimaries => {
                assert!(catalog.entries.is_empty(), "{}", scenario.name);
                assert_eq!(catalog.quarantined.len(), 1, "{}", scenario.name);
                assert_eq!(
                    catalog.quarantined[0].reasons,
                    vec![QuarantineReason::ConflictingPrimaryFiles],
                    "{}",
                    scenario.name
                );
            }
        }
    }
}

fn descriptor_v2(segment_id: u128) -> vtop_log::SegmentDescriptorV2 {
    vtop_log::SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(segment_id),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset: 0,
        segment_generation: 3,
        creation_node_id: Uuid::from_u128(500),
        creation_fencing_epoch: 1,
    }
}

fn config_v2() -> vtop_log::SegmentConfigV2 {
    vtop_log::SegmentConfigV2 {
        max_record_bytes: 1024,
        max_group_bytes: 4096,
        max_segment_bytes: 16 * 1024,
        max_segment_records: 100,
        index_stride: 2,
        chunk_size: 64 * 1024,
    }
}

fn create_active_v2(name: &str, segment_id: u128) -> (TempDir, PathBuf) {
    let directory = tempdir().unwrap();
    let path = directory.path().join(format!("{name}.active"));
    let mut segment =
        ActiveSegment::create_v2(&path, descriptor_v2(segment_id), config_v2()).unwrap();
    let mut record = record(0);
    record.producer_epoch = 2;
    segment.append(record, Durability::Fsync).unwrap();
    drop(segment);
    (directory, path)
}

fn create_sealed_v2(name: &str, segment_id: u128) -> (TempDir, PathBuf) {
    let (directory, active) = create_active_v2(name, segment_id);
    let sealed = active.with_extension("segment");
    let segment = ActiveSegment::recover(&active).unwrap();
    drop(segment.seal_v2(None).unwrap());
    (directory, sealed)
}

/// The v2 seal publishes `.chunks`, then `.index`, then `.manifest.json`,
/// then renames the primary. A crash before or after each step must leave a
/// state that classifies without repair: the manifest is the only sidecar
/// that is required rather than rebuildable.
#[test]
fn startup_matrix_covers_v2_chunk_sidecar_publication_states() {
    // Crash after the initial commit publication, before any seal sidecar.
    let (created, _) = create_active_v2("v2-created", 40);

    // Crash after `.chunks` publication, before `.index`.
    let (chunks_published, chunks_segment) = create_sealed_v2("v2-chunks", 41);
    fs::rename(&chunks_segment, chunks_segment.with_extension("active")).unwrap();
    fs::remove_file(chunks_segment.with_extension("index")).unwrap();
    fs::remove_file(chunks_segment.with_extension("manifest.json")).unwrap();

    // Crash after `.index` publication, before `.manifest.json`.
    let (index_published, index_segment) = create_sealed_v2("v2-index", 42);
    fs::rename(&index_segment, index_segment.with_extension("active")).unwrap();
    fs::remove_file(index_segment.with_extension("manifest.json")).unwrap();

    // Crash after `.manifest.json` publication, before the rename.
    let (manifest_published, manifest_segment) = create_sealed_v2("v2-manifest", 43);
    fs::rename(&manifest_segment, manifest_segment.with_extension("active")).unwrap();

    // Crash after the rename: the sealed bundle is complete.
    let (sealed_complete, _) = create_sealed_v2("v2-sealed", 44);

    // A sealed v2 segment with its rebuildable `.chunks` sidecar lost.
    let (sealed_without_chunks, sealed_without_chunks_path) = create_sealed_v2("v2-no-chunks", 45);
    fs::remove_file(sealed_without_chunks_path.with_extension("chunks")).unwrap();

    // A sealed v2 segment with its rebuildable `.index` lost.
    let (sealed_without_index, sealed_without_index_path) = create_sealed_v2("v2-no-index", 46);
    fs::remove_file(sealed_without_index_path.with_extension("index")).unwrap();

    // A sealed v2 segment without its required manifest.
    let (sealed_without_manifest, sealed_without_manifest_path) =
        create_sealed_v2("v2-no-manifest", 47);
    fs::remove_file(sealed_without_manifest_path.with_extension("manifest.json")).unwrap();

    let expectations = [
        (
            "v2 active after initial commit publication",
            &created,
            Some(CatalogSegmentState::Active),
        ),
        (
            "v2 active after chunks publication",
            &chunks_published,
            Some(CatalogSegmentState::Active),
        ),
        (
            "v2 active after index publication",
            &index_published,
            Some(CatalogSegmentState::Active),
        ),
        (
            "v2 active after manifest publication before rename",
            &manifest_published,
            Some(CatalogSegmentState::Active),
        ),
        (
            "v2 sealed after primary rename",
            &sealed_complete,
            Some(CatalogSegmentState::Sealed),
        ),
        (
            "v2 sealed with rebuildable chunks absent",
            &sealed_without_chunks,
            Some(CatalogSegmentState::Sealed),
        ),
        (
            "v2 sealed with rebuildable index absent",
            &sealed_without_index,
            Some(CatalogSegmentState::Sealed),
        ),
        (
            "v2 sealed before required manifest publication",
            &sealed_without_manifest,
            None,
        ),
    ];
    for (name, directory, expected_state) in expectations {
        let catalog = discover_read_only(directory.path());
        match expected_state {
            Some(state) => {
                assert!(
                    catalog.quarantined.is_empty(),
                    "{name} unexpectedly quarantined: {:?}",
                    catalog.quarantined
                );
                assert_eq!(catalog.entries.len(), 1, "{name}");
                assert_eq!(catalog.entries[0].state, state, "{name}");
                assert_eq!(catalog.entries[0].format_version, 2, "{name}");
            }
            None => {
                assert!(catalog.entries.is_empty(), "{name}");
                assert_eq!(catalog.quarantined.len(), 1, "{name}");
                assert!(
                    catalog.quarantined[0]
                        .reasons
                        .iter()
                        .any(|reason| matches!(reason, QuarantineReason::InvalidArtifact(_))),
                    "{name}: {:?}",
                    catalog.quarantined[0].reasons
                );
            }
        }
    }
}

#[test]
fn prior_commit_marker_exposes_only_the_prior_prefix_and_keeps_newer_bytes() {
    let directory = tempdir().unwrap();
    let active_path = directory.path().join("commit-race.active");
    let commit_path = active_path.with_extension("commit");
    let mut segment = ActiveSegment::create(&active_path, descriptor(9, 40), config()).unwrap();
    segment.append(record(0), Durability::Fsync).unwrap();
    let prior_marker = fs::read(&commit_path).unwrap();
    segment.append(record(1), Durability::Fsync).unwrap();
    drop(segment);
    fs::write(&commit_path, prior_marker).unwrap();
    let file_length = fs::metadata(&active_path).unwrap().len();

    let catalog = discover_read_only(directory.path());

    assert!(catalog.quarantined.is_empty());
    assert_eq!(catalog.entries.len(), 1);
    assert_eq!(catalog.entries[0].record_count, 1);
    assert_eq!(catalog.entries[0].next_offset, 41);
    assert_eq!(fs::metadata(&active_path).unwrap().len(), file_length);
}

#[test]
fn incomplete_atomic_sidecar_is_reported_without_hiding_safe_committed_state() {
    let directory = tempdir().unwrap();
    let active_path = directory.path().join("atomic.active");
    let mut segment = ActiveSegment::create(&active_path, descriptor(10, 0), config()).unwrap();
    segment.append(record(0), Durability::Fsync).unwrap();
    drop(segment);
    fs::write(
        directory
            .path()
            .join(".atomic.commit.00000000-0000-0000-0000-000000000001.tmp"),
        b"incomplete replacement marker",
    )
    .unwrap();

    let catalog = discover_read_only(directory.path());

    assert_eq!(catalog.entries.len(), 1);
    assert_eq!(catalog.entries[0].state, CatalogSegmentState::Active);
    assert_eq!(catalog.entries[0].next_offset, 1);
    // REPORTED, not quarantined. The committed state is intact either way —
    // that is what the assertions above establish — and quarantining the
    // interrupted write on top of it is what made a range refuse to open
    // after a crash landed inside `write_atomic` (#310).
    assert_eq!(catalog.temporary.len(), 1);
    assert!(
        catalog.quarantined.is_empty(),
        "an interrupted write alongside safe committed state must not condemn the range: {:?}",
        catalog.quarantined
    );
}

const FIRST_SEGMENT: &str = "range-00000000000000000000.active";

fn finish_v1(directory: &Path) -> UnfinishedCreation {
    let env = vtop_log::env::Env::real();
    SegmentSet::finish_creation_in(&env, directory, &descriptor(60, 0), config()).unwrap()
}

fn finish_v2(directory: &Path) -> UnfinishedCreation {
    let env = vtop_log::env::Env::real();
    SegmentSet::finish_creation_v2_in(&env, directory, &descriptor_v2(61), config_v2()).unwrap()
}

fn first_header_v1() -> Vec<u8> {
    let directory = tempdir().unwrap();
    let path = directory.path().join(FIRST_SEGMENT);
    drop(ActiveSegment::create(&path, descriptor(60, 0), config()).unwrap());
    fs::read(path).unwrap()
}

fn first_header_v2() -> Vec<u8> {
    let directory = tempdir().unwrap();
    let path = directory.path().join(FIRST_SEGMENT);
    drop(ActiveSegment::create_v2(&path, descriptor_v2(61), config_v2()).unwrap());
    fs::read(path).unwrap()
}

/// The state the matrix above calls invalid, in the hands of the one caller
/// that knows what the first segment was going to be.
#[test]
fn a_first_segment_cut_at_any_byte_is_finished_by_its_creator() {
    for (header, finish) in [
        (first_header_v1(), finish_v1 as fn(&Path) -> _),
        (first_header_v2(), finish_v2 as fn(&Path) -> _),
    ] {
        for cut in 0..=header.len() {
            let directory = tempdir().unwrap();
            let active = directory.path().join(FIRST_SEGMENT);
            fs::write(&active, &header[..cut]).unwrap();
            let before = discover_read_only(directory.path());
            assert_eq!(before.quarantined.len(), 1, "cut at byte {cut}");

            let outcome = finish(directory.path());

            let after = discover_read_only(directory.path());
            assert!(after.quarantined.is_empty(), "cut at byte {cut}");
            if cut < header.len() {
                assert_eq!(
                    outcome,
                    UnfinishedCreation::Discarded {
                        header_bytes: cut as u64
                    }
                );
                assert!(!active.exists(), "cut at byte {cut}");
            } else {
                assert_eq!(outcome, UnfinishedCreation::Completed);
                assert_eq!(after.entries.len(), 1);
                assert_eq!(after.entries[0].state, CatalogSegmentState::Active);
                assert_eq!(after.entries[0].next_offset, 0);
                // And there is nothing left for a second start to do.
                assert_eq!(finish(directory.path()), UnfinishedCreation::NotFound);
            }
        }
    }
}

/// What `write_atomic` calls its scratch file for a file of the first segment.
fn scratch_name(suffix: &str) -> String {
    format!(".range-00000000000000000000.{suffix}.00000000-0000-0000-0000-000000000001.tmp")
}

/// Files a test puts in an otherwise empty data directory.
type Layout = Vec<(String, Vec<u8>)>;

/// One format's first segment: its header as created, the same segment holding
/// a record with its commit boundary, and the header of another topic's.
struct FirstSegmentBytes {
    finish: fn(&Path) -> UnfinishedCreation,
    header: Vec<u8>,
    with_record: Vec<u8>,
    boundary: Vec<u8>,
    foreign: Vec<u8>,
}

fn first_segment_bytes(
    finish: fn(&Path) -> UnfinishedCreation,
    create: impl Fn(&Path, &str) -> ActiveSegment,
) -> FirstSegmentBytes {
    let directory = tempdir().unwrap();
    let path = directory.path().join(FIRST_SEGMENT);
    let mut segment = create(&path, "events.v1");
    let header = fs::read(&path).unwrap();
    segment.append(record(0), Durability::Fsync).unwrap();
    drop(segment);
    let other = tempdir().unwrap();
    let other_path = other.path().join(FIRST_SEGMENT);
    drop(create(&other_path, "events.v2"));
    FirstSegmentBytes {
        finish,
        header,
        with_record: fs::read(&path).unwrap(),
        boundary: fs::read(path.with_extension("commit")).unwrap(),
        foreign: fs::read(other_path).unwrap(),
    }
}

/// Anything not provably an empty segment of this very creation is refused
/// and left byte for byte as found.
#[test]
fn a_first_segment_that_may_hold_records_or_is_not_ours_is_left_as_found() {
    let v1 = first_segment_bytes(finish_v1, |path, topic| {
        let mut descriptor = descriptor(60, 0);
        descriptor.topic = topic.to_owned();
        ActiveSegment::create(path, descriptor, config()).unwrap()
    });
    let v2 = first_segment_bytes(finish_v2, |path, topic| {
        let mut descriptor = descriptor_v2(61);
        descriptor.topic = topic.to_owned();
        ActiveSegment::create_v2(path, descriptor, config_v2()).unwrap()
    });
    for (format, bytes) in [("v1", v1), ("v2", v2)] {
        left_as_found(format, &bytes);
    }
}

fn left_as_found(format: &str, first: &FirstSegmentBytes) {
    let FirstSegmentBytes {
        header,
        with_record,
        boundary,
        foreign,
        ..
    } = first;
    let half = header.len() / 2;
    let zero_tail = [&header[..half], &vec![0_u8; header.len() - half]].concat();
    let mut torn_and_damaged = header[..half].to_vec();
    torn_and_damaged[half - 1] ^= 1;

    let active = |bytes: &[u8]| -> Layout { vec![(FIRST_SEGMENT.to_owned(), bytes.to_vec())] };
    let beside = |bytes: &[u8], name: &str, other: &[u8]| -> Layout {
        vec![
            (FIRST_SEGMENT.to_owned(), bytes.to_vec()),
            (name.to_owned(), other.to_vec()),
        ]
    };
    let commit = "range-00000000000000000000.commit";
    // The segment is alone, and its bytes are what rules the creation out.
    let mut unexplained = vec![
        ("records and no boundary", active(with_record)),
        (
            "one byte past the header",
            active(&with_record[..header.len() + 1]),
        ),
        ("another topic's header", active(foreign)),
        (
            "another topic's header, cut short",
            active(&foreign[..foreign.len() - 1]),
        ),
        ("a header with a zero-filled tail", active(&zero_tail)),
        ("a damaged header, cut short", active(&torn_and_damaged)),
        // The boundary's scratch file is created once the header is synced.
        (
            "a short header beside its boundary's scratch file",
            beside(&header[..half], &scratch_name("commit"), b"half"),
        ),
    ];
    for at in 0..header.len() {
        let mut damaged = header.clone();
        damaged[at] ^= 0xff;
        unexplained.push(("a whole header with a damaged byte", active(&damaged)));
    }
    // Something else in the directory rules it out.
    let not_found = vec![
        (
            "a header cut short under a boundary",
            beside(&header[..half], commit, boundary),
        ),
        (
            "an empty file under a boundary",
            beside(b"", commit, boundary),
        ),
        (
            "an inherited producer frontier",
            beside(header, "range-00000000000000000000.producers", b""),
        ),
        (
            "an artifact of another segment",
            beside(b"", "range-00000000000000000007.index", b""),
        ),
        (
            "another unfinished segment",
            beside(b"", "range-00000000000000000007.active", b""),
        ),
        (
            "a truncation marker",
            beside(b"", "range.truncate-intent", b""),
        ),
        (
            "a name creation does not write",
            vec![("range.active".to_owned(), header[..half].to_vec())],
        ),
    ];

    for (cases, expected) in [
        (unexplained, UnfinishedCreation::Unexplained),
        (not_found, UnfinishedCreation::NotFound),
    ] {
        for (name, files) in cases {
            let directory = tempdir().unwrap();
            for (file, bytes) in &files {
                fs::write(directory.path().join(file), bytes).unwrap();
            }
            let before = snapshot(directory.path());
            assert_eq!(
                (first.finish)(directory.path()),
                expected,
                "{format}: {name}"
            );
            assert_eq!(
                snapshot(directory.path()),
                before,
                "{format}: {name} was changed"
            );
            assert!(
                SegmentSet::open_in(&vtop_log::env::Env::real(), directory.path()).is_err(),
                "{format}: {name} was opened"
            );
            for (file, bytes) in &files {
                // Opening clears scratch files, and nothing else.
                if !file.ends_with(".tmp") {
                    assert_eq!(
                        &fs::read(directory.path().join(file)).unwrap(),
                        bytes,
                        "{format}: {name} was changed by the refusal"
                    );
                }
            }
        }
    }
}

/// Scratch files of the boundary that was never renamed are part of the same
/// interruption, and so are those of a header a repair was writing again. A
/// scratch file of anything else is not.
#[test]
fn a_scratch_file_is_part_of_the_creation_only_when_the_creation_writes_it() {
    let header = first_header_v1();
    let short = &header[..header.len() / 2];
    for (scratch, bytes, expected) in [
        ("commit", &header[..], UnfinishedCreation::Completed),
        ("active", &header[..], UnfinishedCreation::Completed),
        (
            "active",
            short,
            UnfinishedCreation::Discarded {
                header_bytes: short.len() as u64,
            },
        ),
        ("index", &header[..], UnfinishedCreation::NotFound),
    ] {
        let directory = tempdir().unwrap();
        fs::write(directory.path().join(FIRST_SEGMENT), bytes).unwrap();
        fs::write(directory.path().join(scratch_name(scratch)), b"half").unwrap();
        assert_eq!(finish_v1(directory.path()), expected, "{scratch}");
        if expected != UnfinishedCreation::NotFound {
            let env = vtop_log::env::Env::real();
            let set = SegmentSet::open_in(&env, directory.path()).unwrap();
            let completed = expected == UnfinishedCreation::Completed;
            assert_eq!(set.is_some(), completed, "{scratch}");
            assert!(
                !directory.path().join(scratch_name(scratch)).exists(),
                "opening clears {scratch}"
            );
        }
    }
}
