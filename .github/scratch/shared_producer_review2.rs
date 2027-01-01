
thread_local! {
    static RECORDS_IN_A_SEGMENT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

thread_local! {
    static FIRST_FILE: std::cell::Cell<&'static str> = const { std::cell::Cell::new("range.active") };
}

/// The name a node gives to the first segment of a range today.
const TODAY: &str = "range-00000000000000000000.active";

fn review2_first_file() -> &'static str {
    FIRST_FILE.with(std::cell::Cell::get)
}

fn review2_v1_config() -> SegmentConfig {
    let mut config = SegmentConfig::default();
    if let Some(records) = RECORDS_IN_A_SEGMENT.with(std::cell::Cell::get) {
        config.max_segment_records = records;
    }
    config
}

fn review2_v2_config() -> SegmentConfigV2 {
    let mut config = SegmentConfigV2::default();
    if let Some(records) = RECORDS_IN_A_SEGMENT.with(std::cell::Cell::get) {
        config.max_segment_records = records;
    }
    config
}

/// Review: as `a_late_copy_after_a_restart_holds_nothing_back`, with the copies
/// of two sets instead of one: a connection that was given up can have five
/// requests in it. The first copy fails, the second is held behind it, and
/// neither comes again. The producer's next set has to be taken.
#[test]
fn review2_two_late_copies_after_a_restart_hold_nothing_back() {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        for (at, value) in ["0", "1", "2"].into_iter().enumerate() {
            assert_eq!(c.produce_as(&[value], producer_7(at as u64)), Ok(at as i64));
        }
        let c = c.killed_and_started(None);
        c.next_rounds([Round::Lost]);
        let wait = Err(ErrorCode::RequestTimedOut);
        assert_eq!(c.produce_as(&["0"], producer_7(0)), wait);
        assert_eq!(c.produce_as(&["1"], producer_7(1)), wait);
        // Every round from here on is reached.
        let told: Vec<_> = (0..50).map(|_| c.produce_as(&["3"], producer_7(3))).collect();
        println!("{format:?}: {} tries, last {:?}", told.len(), told.last());
        assert!(told.contains(&Ok(3)), "{format:?}: told to retry for ever: {told:?}");
    }
}

/// Review: a v1 leader whose producer journal is new (a node rebuilt by a
/// repair has none), with an old mark. The last record of its log is of a
/// client that has gone, and a v1 log does not name it. A retry below the
/// window has to end all the same.
#[test]
fn review2_a_retry_below_the_window_ends_without_the_last_producers_name() {
    let (c, next) = a_producer_past_its_window(cluster(Format::V1, 4096));
    assert_eq!(c.produce(&["another"]), Ok(next as i64));
    std::fs::remove_file(c._dirs[0].path().join("epochs")).unwrap();
    let c = c.killed_and_started(None);
    let tries: Vec<_> = (0..20).map(|_| c.produce_as(&["first"], producer_7(0))).collect();
    println!("{:?} .. {:?}", tries.first(), tries.last());
    assert!(
        tries.contains(&Err(ErrorCode::DuplicateSequenceNumber)),
        "told to retry for ever: {tries:?}"
    );
}

/// Review, for comparison: on that same leader a retry inside the window ends.
#[test]
fn review2_a_retry_inside_the_window_ends_without_the_last_producers_name() {
    let (c, next) = a_producer_past_its_window(cluster(Format::V1, 4096));
    assert_eq!(c.produce(&["another"]), Ok(next as i64));
    std::fs::remove_file(c._dirs[0].path().join("epochs")).unwrap();
    let c = c.killed_and_started(None);
    let set = vec!["x"; 4096];
    let first = next - 4096;
    assert_eq!(c.produce_as(&set, producer_7(first)), Ok(first as i64));
    let below = c.produce_as(&["first"], producer_7(0));
    assert_eq!(below, Err(ErrorCode::DuplicateSequenceNumber));
}

/// Review: eight retries below the window at once, and another client that
/// writes, on a restarted leader whose log is in many segments, each of them
/// full to its last record. The first rounds are lost.
#[test]
fn review2_many_retries_below_the_window_at_once_over_many_segments() {
    RECORDS_IN_A_SEGMENT.with(|records| records.set(Some(4096)));
    FIRST_FILE.with(|name| name.set(TODAY));
    for (format, groups) in [
        (Format::V1, None),
        (Format::V1, Some(groups())),
        (Format::V2, None),
        (Format::V2, Some(groups())),
    ] {
        let what = format!("{format:?}, groups {}", groups.is_some());
        let c = cluster_with(format, 4096, groups.clone());
        let (c, next) = a_producer_past_its_window(c);
        let c = c.killed_and_started(groups);
        let before = *c.rounds.count.lock().unwrap();
        c.next_rounds([Round::Lost, Round::Lost, Round::Lost]);
        println!("{what}: log 0..{next}, bounds {:?}", c.broker.retained_bounds());
        assert_eq!(c.broker.retained_bounds(), (0, 0), "{what}");
        let sealed = std::fs::read_dir(c._dirs[0].path()).unwrap();
        let sealed = sealed.filter(|file| {
            file.as_ref().unwrap().path().extension().is_some_and(|name| name == "segment")
        });
        assert!(sealed.count() > 10, "{what}");
        let finished = Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let tries = (0..200)
                        .position(|_| {
                            let told = c.produce_as(&["first"], producer_7(0));
                            if told == Err(ErrorCode::DuplicateSequenceNumber) {
                                return true;
                            }
                            assert_eq!(told, Err(ErrorCode::RequestTimedOut));
                            std::thread::sleep(Duration::from_millis(5));
                            false
                        });
                    finished.lock().unwrap().push(tries);
                });
            }
            scope.spawn(|| {
                // Only after the retries had the range to themselves.
                std::thread::sleep(Duration::from_millis(50));
                for _ in 0..20 {
                    let _ = c.produce(&["another"]);
                }
            });
        });
        let finished = finished.into_inner().unwrap();
        println!(
            "{what}: tries before the answer {finished:?}, rounds {}, bounds {:?}",
            *c.rounds.count.lock().unwrap() - before,
            c.broker.retained_bounds()
        );
        assert!(finished.iter().all(Option::is_some), "{what}: {finished:?}");
        assert_eq!(c.produce_as(&["next"], producer_7(next)).is_ok(), true, "{what}");
    }
}

/// Review, outside the commits: a range whose first segment has the name of
/// old releases opens again after retention removed that segment.
#[test]
fn review2_a_range_with_an_old_first_name_opens_after_a_retention() {
    RECORDS_IN_A_SEGMENT.with(|records| records.set(Some(4096)));
    for name in [TODAY, "range.active"] {
        FIRST_FILE.with(|first| first.set(name));
        let c = cluster(Format::V2, 4096);
        c.broker
            .set_retention(Some(vtop_log::RetentionPolicy { max_total_bytes: 3_000_000 }));
        let (c, _) = a_producer_past_its_window(c);
        let earliest = c.broker.earliest_offset();
        let mut files: Vec<_> = std::fs::read_dir(c._dirs[0].path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|file| file.starts_with("range.") || file.contains("-00000000000000000000."))
            .collect();
        files.sort();
        let Cluster { _dirs: dirs, broker, bridge, .. } = c;
        drop((bridge, broker));
        let opened = SegmentSet::open_in(&Env::real(), dirs[0].path()).map(|set| set.is_some());
        println!("{name}: earliest {earliest}, left of the first segment {files:?}, opens: {opened:?}");
        assert!(earliest > 0);
        assert!(opened.is_ok(), "{name}: {opened:?}");
    }
}

/// Review: a client with 5, 16 or 17 sets under way, after one late copy. It
/// sends them in order, and all of them again each time.
fn review2_sets_under_way(sets: u64) {
    for format in [Format::V1, Format::V2] {
        let c = cluster(format, 4096);
        for (at, value) in ["0", "1", "2"].into_iter().enumerate() {
            assert_eq!(c.produce_as(&[value], producer_7(at as u64)), Ok(at as i64));
        }
        let c = c.killed_and_started(None);
        c.next_rounds([Round::Lost]);
        assert_eq!(c.produce_as(&["0"], producer_7(0)), Err(ErrorCode::RequestTimedOut));
        let mut left: Vec<u64> = (3..3 + sets).collect();
        let mut turns = 0;
        while !left.is_empty() && turns < 50 {
            turns += 1;
            left.retain(|set| {
                let told = c.produce_as(&["x"], producer_7(*set));
                assert!(
                    told == Ok(*set as i64) || told == Err(ErrorCode::RequestTimedOut),
                    "{told:?}"
                );
                told.is_err()
            });
        }
        println!("{format:?}: {sets} sets under way: {} left after {turns} turns", left.len());
        assert!(left.is_empty(), "{format:?}: told to retry for ever: {left:?}");
    }
}

#[test]
fn review2_five_sets_under_way_go_on() {
    review2_sets_under_way(5);
}

#[test]
fn review2_sixteen_sets_under_way_go_on() {
    review2_sets_under_way(16);
}

#[test]
fn review2_seventeen_sets_under_way_go_on() {
    review2_sets_under_way(17);
}
