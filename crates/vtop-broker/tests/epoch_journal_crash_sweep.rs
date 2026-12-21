//! Deterministic crash sweep over the producer epoch journal: crash before
//! every storage operation and during every write at every byte cut. After
//! reopening, each producer's durable epoch must be exactly a prefix of the
//! accepted history (old or new value, never an invented one), acknowledged
//! epochs must survive, and the journal must reopen and take new epochs:
//! every crash point brings the node back (#727).
//!
//! A torn write used to be refused as corruption at the next open. A crash or
//! a full disk in the middle of an `accept` then kept the node down until an
//! operator intervened: in the 7-day soak data-1 stayed down for 6.5 days.
//! The torn part was never acknowledged, so the open now cuts it off; real
//! corruption (a bad checksum in a whole entry) is still refused, and the
//! unit tests beside the journal check that.

use std::path::Path;
use uuid::Uuid;
use vtop_broker::{BrokerError, ProducerEpochJournal};
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage, TraceKind};

const SEED: u64 = 0x5eed_0140;
const JOURNAL_PATH: &str = "/log/sweep.epochs";
const EPOCH_ENTRY_BYTES: u64 = 16 + 8 + 32;

fn accepts() -> Vec<(Uuid, u64)> {
    vec![
        (Uuid::from_u128(21), 1),
        (Uuid::from_u128(21), 2),
        (Uuid::from_u128(22), 5),
    ]
}

/// Run open + accepts, stopping at the first error. Returns the accepted
/// (acknowledged) prefix.
fn run_workload(env: &Env) -> Vec<(Uuid, u64)> {
    let mut acked = Vec::new();
    let Ok(mut journal) = ProducerEpochJournal::open_in(env, JOURNAL_PATH) else {
        return acked;
    };
    for (producer, epoch) in accepts() {
        if journal.accept(producer, epoch).is_err() {
            return acked;
        }
        acked.push((producer, epoch));
    }
    acked
}

/// Every durable state reachable by our crash model is a prefix of the
/// accepted history (the in-flight entry may be fully applied).
fn allowed_states() -> Vec<Vec<(Uuid, u64)>> {
    let accepts = accepts();
    (0..=accepts.len())
        .map(|length| accepts[..length].to_vec())
        .collect()
}

fn state_matches(journal: &ProducerEpochJournal, state: &[(Uuid, u64)]) -> bool {
    let mut expected = std::collections::HashMap::new();
    for (producer, epoch) in state {
        expected.insert(*producer, *epoch);
    }
    accepts()
        .iter()
        .all(|(producer, _)| journal.current(*producer) == expected.get(producer).copied())
}

/// The node comes back: the reopened journal admits a producer it has never
/// seen, still fences a stale epoch, and the next open reads both back.
fn takes_new_epochs(env: &Env, mut journal: ProducerEpochJournal, context: &str) {
    let newcomer = Uuid::from_u128(23);
    journal.accept(newcomer, 1).unwrap_or_else(|error| {
        panic!("the reopened journal refused a new epoch ({context}): {error}")
    });
    let held: Vec<(Uuid, u64)> = accepts()
        .iter()
        .filter_map(|(producer, _)| journal.current(*producer).map(|epoch| (*producer, epoch)))
        .collect();
    drop(journal);
    let mut again = ProducerEpochJournal::open_in(env, JOURNAL_PATH)
        .unwrap_or_else(|error| panic!("the second reopen failed ({context}): {error}"));
    assert_eq!(again.dropped_torn_bytes(), 0, "{context}");
    assert_eq!(again.current(newcomer), Some(1), "{context}");
    for (producer, epoch) in held {
        assert_eq!(again.current(producer), Some(epoch), "{context}");
        if epoch > 0 {
            assert!(
                matches!(
                    again.accept(producer, epoch - 1),
                    Err(BrokerError::ProducerFenced { .. })
                ),
                "a stale epoch was not fenced after the second reopen ({context})"
            );
        }
    }
}

fn verify_reopened(journal: &ProducerEpochJournal, acked: &[(Uuid, u64)], context: &str) {
    let matched = allowed_states()
        .iter()
        .position(|state| state_matches(journal, state));
    let Some(prefix) = matched else {
        panic!("durable epochs are not a prefix of accepted history ({context})");
    };
    assert!(
        prefix >= acked.len(),
        "acknowledged epoch lost: durable prefix {prefix} < acked {} ({context})",
        acked.len()
    );
}

#[test]
fn epoch_journal_crash_before_every_operation_preserves_exactly_the_acked_epochs() {
    let clean = SimStorage::new();
    clean.create_dir_all(Path::new("/log"));
    let clean_acked = run_workload(&clean.env(SEED));
    assert_eq!(clean_acked.len(), accepts().len());
    let total = clean.op_count();

    for op in 0..total {
        let context = format!("crash-before op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(SEED);
        sim.set_fault(FaultPlan::CrashBefore(op));
        let acked = run_workload(&env);
        assert!(sim.has_crashed(), "{context}");
        sim.reboot();

        // Nothing volatile survives, so the durable journal holds exactly the
        // acknowledged prefix and reopening always succeeds.
        let mut journal = ProducerEpochJournal::open_in(&env, JOURNAL_PATH)
            .unwrap_or_else(|error| panic!("reopen failed ({context}): {error}"));
        verify_reopened(&journal, &acked, &context);
        assert!(
            state_matches(&journal, &acked),
            "durable epochs differ from the acknowledged prefix ({context})"
        );
        if let Some((producer, epoch)) = acked.last() {
            assert!(
                matches!(
                    journal.accept(*producer, epoch - 1),
                    Err(BrokerError::ProducerFenced { .. })
                ),
                "stale epoch was not fenced after reopen ({context})"
            );
        }
        takes_new_epochs(&env, journal, &context);
    }
}

/// Before #727 a torn entry was "detected corruption" and the open refused;
/// against that code this sweep fails at the first torn byte of an entry.
#[test]
fn epoch_journal_torn_writes_reopen_with_the_acked_epochs_and_take_new_ones() {
    let clean = SimStorage::new();
    clean.create_dir_all(Path::new("/log"));
    run_workload(&clean.env(SEED));
    let trace = clean.trace();

    let mut torn_entries = 0;
    for entry in trace
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
    {
        for cut in 0..=entry.len as usize {
            let context = format!(
                "torn-write op={} cut={cut} len={} seed={SEED:#x}",
                entry.index, entry.len
            );
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/log"));
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: cut,
            });
            let acked = run_workload(&env);
            assert!(sim.has_crashed(), "{context}");
            sim.reboot();

            let journal =
                ProducerEpochJournal::open_in(&env, JOURNAL_PATH).unwrap_or_else(|error| {
                    panic!("a torn write left a journal that refuses to open ({context}): {error}")
                });
            verify_reopened(&journal, &acked, &context);
            let partial = cut > 0 && cut < entry.len as usize;
            if partial {
                // The fragment is what the open cut off, and the write it
                // belonged to was never acknowledged: the durable epochs are
                // exactly the acknowledged ones.
                assert_eq!(journal.dropped_torn_bytes(), cut as u64, "{context}");
                assert!(
                    state_matches(&journal, &acked),
                    "a torn write's epoch was read back ({context})"
                );
                if entry.len == EPOCH_ENTRY_BYTES {
                    torn_entries += 1;
                }
            } else {
                assert_eq!(journal.dropped_torn_bytes(), 0, "{context}");
            }
            takes_new_epochs(&env, journal, &context);
        }
    }
    assert!(
        torn_entries > 0,
        "the sweep never tore an epoch entry; the workload no longer writes one"
    );
}
