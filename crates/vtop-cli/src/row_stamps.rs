//! The `created_at` of ledger rows: never below an older row's (#714).
//!
//! A restart resumes a source from the ledger row created last, and history
//! pruning keeps that row; both rank rows by `created_at`. The host's clock can
//! be set back (an NTP step, a reset hardware clock, a restored VM). A row
//! stamped with it alone then sorts below rows written before it, an older row
//! looks newest, and the restart takes that one's position: after a
//! `copytruncate`, one in content that is gone, past lines never archived.
//!
//! So a row is stamped with the clock while the clock is ahead of every row in
//! the ledger, and otherwise with the newest row's time plus one nanosecond,
//! the smallest step the stored form shows. Only `created_at` is held up:
//! `updated_at`, `sealed_at`, leases, manifests and object keys follow the
//! clock.

use chrono::{DateTime, Utc};
use tokio::sync::Mutex;
use vtop_core::errors::VtopError;
use vtop_state::StateStore;

use crate::engine::KeyNotices;

/// How far the clock must be behind the ledger to be worth a word. A slewed
/// clock and two rows of one instant are behind by less.
const WORTH_SAYING: chrono::Duration = chrono::Duration::seconds(1);

/// The stamps of one ledger, shared by everything in the process that writes
/// rows. What is read once at the start stays the newest but for this
/// process's own rows, because one engine at a time writes a ledger: the
/// instance lock refuses a second one on this host, and two hosts or
/// containers on one ledger are not supported (no lock tells them).
#[derive(Debug, Default)]
pub struct RowStamps {
    /// The ledger keeps one order of its rows only (PostgreSQL), so a start
    /// cannot tell the rows an earlier release wrote in the wrong one.
    one_order: bool,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// Whether the ledger's newest row was read.
    read: bool,
    newest: Option<DateTime<Utc>>,
    /// The clock is behind the ledger, and that was found.
    behind: bool,
}

impl RowStamps {
    /// The stamps of a ledger on PostgreSQL, or on SQLite.
    pub fn new(postgres: bool) -> Self {
        Self {
            one_order: postgres,
            state: Mutex::default(),
        }
    }

    /// The stamp of the next row, for a clock that says `now`. Each is above
    /// the one before it, in the order they are asked for, whether or not the
    /// row it was for is then written.
    ///
    /// The first call reads the ledger's newest row. If that fails no row is
    /// stamped: whether the clock is behind is then not known.
    pub async fn next(
        &self,
        store: &dyn StateStore,
        now: DateTime<Utc>,
        notices: &KeyNotices,
    ) -> Result<DateTime<Utc>, VtopError> {
        let mut state = self.state.lock().await;
        state.look(store, now, notices, self.one_order).await?;
        let stamp = match state.newest {
            Some(newest) if newest >= now => newest
                .checked_add_signed(chrono::Duration::nanoseconds(1))
                .ok_or_else(|| {
                    VtopError::State(format!(
                        "no ledger row can be created after the newest one, created at {newest}"
                    ))
                })?,
            _ => now,
        };
        state.newest = Some(stamp);
        Ok(stamp)
    }

    /// Compare the clock with the ledger without writing a row, so an engine
    /// says at its start that its clock is behind.
    pub async fn check(
        &self,
        store: &dyn StateStore,
        now: DateTime<Utc>,
        notices: &KeyNotices,
    ) -> Result<(), VtopError> {
        let mut state = self.state.lock().await;
        state.look(store, now, notices, self.one_order).await
    }
}

impl State {
    async fn look(
        &mut self,
        store: &dyn StateStore,
        now: DateTime<Utc>,
        notices: &KeyNotices,
        one_order: bool,
    ) -> Result<(), VtopError> {
        if !self.read {
            self.newest = store.newest_created_at().await?;
            self.read = true;
        }
        let Some(newest) = self.newest else {
            return Ok(());
        };
        if newest - now >= WORTH_SAYING {
            if !self.behind {
                self.behind = true;
                // Once, until the clock has passed the ledger: a further step
                // back meanwhile is not said. A clock that jumps to and fro
                // is said once a minute.
                if let Some(suppressed) = notices.admit("clock_behind_ledger", "") {
                    let behind = (newest - now).num_seconds();
                    // The start that says this reads its positions next. It
                    // knows the clock is behind, not who wrote the rows.
                    let earlier = if one_order {
                        ". If a release before v0.12.7 wrote to this ledger, a start can resume \
                         too high and skip lines, and nothing else says so: unless it was done \
                         before this start, stop the engine and run the query on the \
                         troubleshooting page, under 'The host's clock was set back'"
                    } else {
                        ""
                    };
                    tracing::warn!(
                        event = "clock_behind_ledger",
                        behind_secs = behind,
                        clock = %now.to_rfc3339(),
                        newest_row = %newest.to_rfc3339(),
                        suppressed,
                        "this host's clock is {behind} s behind the newest row in the ledger: it \
                         was set back, or it was ahead when that row was written. Archiving goes \
                         on, and a restart resumes where it should from rows that v0.12.7 or \
                         later wrote: until the clock has passed {newest}, new rows are created \
                         at that time instead of the clock's. Object keys, manifests and leases \
                         follow the clock as it is. Check the host's time synchronisation \
                         (`timedatectl`, `chronyc tracking`). Leave the ledger's rows as they \
                         are{earlier}"
                    );
                }
            }
        } else if self.behind && now > newest {
            self.behind = false;
            tracing::info!(
                event = "clock_past_ledger",
                "this host's clock has passed the newest row in the ledger again; new rows are \
                 created at the clock's time"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use vtop_state::{test_battery, SqliteStateStore};

    fn at(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    async fn ledger_with(created_at: &str) -> SqliteStateStore {
        let store = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let mut rec = test_battery::sample_record("before");
        rec.created_at = created_at.to_owned();
        store.save_batch_state(&rec).await.unwrap();
        store
    }

    /// The clock's time while it is ahead of the ledger, the newest row's plus
    /// a nanosecond while it is not, and the clock's again once it has passed.
    #[tokio::test]
    async fn a_stamp_is_the_clocks_or_just_above_the_newest_row() {
        let store = ledger_with("2026-12-22T10:00:00Z").await;
        let (stamps, notices) = (RowStamps::default(), KeyNotices::default());
        for (now, want) in [
            ("2026-12-22T09:00:00Z", "2026-12-22T10:00:00.000000001Z"),
            ("2026-12-22T09:30:00Z", "2026-12-22T10:00:00.000000002Z"),
            ("2026-12-22T10:00:00Z", "2026-12-22T10:00:00.000000003Z"),
            ("2026-12-22T10:00:01Z", "2026-12-22T10:00:01Z"),
            ("2026-12-22T10:00:01Z", "2026-12-22T10:00:01.000000001Z"),
            ("2026-12-22T08:00:00Z", "2026-12-22T10:00:01.000000002Z"),
        ] {
            let got = stamps.next(&store, at(now), &notices).await.unwrap();
            assert_eq!(got, at(want), "clock at {now}");
        }
    }

    /// A row an older release stored with fewer digits, and the empty ledger.
    #[tokio::test]
    async fn the_newest_row_is_read_in_any_stored_form() {
        let store = ledger_with("2026-12-22T11:00:00.5+01:00").await;
        let (stamps, notices) = (RowStamps::default(), KeyNotices::default());
        let got = stamps
            .next(&store, at("2026-12-22T09:00:00Z"), &notices)
            .await
            .unwrap();
        assert_eq!(got, at("2026-12-22T10:00:00.500000001Z"));

        let empty = SqliteStateStore::connect("sqlite::memory:").await.unwrap();
        let now = at("1970-01-01T00:00:00Z");
        let got = RowStamps::default()
            .next(&empty, now, &notices)
            .await
            .unwrap();
        assert_eq!(got, now);
    }

    /// Whatever writes rows at the same time, on a clock that stands still or
    /// runs backwards, no two stamps are equal, and what is stored keeps the
    /// order they were given out in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stamps_asked_for_at_once_are_all_different_and_in_order() {
        let store = Arc::new(ledger_with("2026-12-22T10:00:00Z").await);
        let stamps = Arc::new(RowStamps::default());
        let notices = Arc::new(KeyNotices::default());
        let mut tasks = Vec::new();
        for task in 0..8 {
            let (store, stamps, notices) = (store.clone(), stamps.clone(), notices.clone());
            tasks.push(tokio::spawn(async move {
                let mut mine = Vec::new();
                for i in 0..200 {
                    let now = at("2026-12-22T10:00:01Z") - chrono::Duration::seconds(i * task);
                    mine.push(stamps.next(store.as_ref(), now, &notices).await.unwrap());
                }
                mine
            }));
        }
        let mut all = Vec::new();
        for task in tasks {
            let mine = task.await.unwrap();
            assert!(mine.windows(2).all(|w| w[0] < w[1]));
            all.extend(mine);
        }
        all.sort();
        assert!(all.windows(2).all(|w| w[0] < w[1]), "two stamps are equal");
        assert!(all[0] > at("2026-12-22T10:00:00Z"));
    }

    /// A ledger that cannot say what its newest row is gets no row: not
    /// "empty". The next call asks again.
    #[tokio::test]
    async fn no_stamp_when_the_newest_row_cannot_be_read() {
        let store = ledger_with("yesterday").await;
        let (stamps, notices) = (RowStamps::default(), KeyNotices::default());
        for _ in 0..2 {
            let err = stamps
                .next(&store, Utc::now(), &notices)
                .await
                .unwrap_err()
                .to_string();
            let named = "ledger row before cannot be read: table batches, column created_at";
            assert!(err.contains(named) && !err.contains("yesterday"), "{err}");
        }
    }
}
