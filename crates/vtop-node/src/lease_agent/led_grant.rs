//! Which grant the last process that led on this data directory led under (#727).
//!
//! A leader that is killed and started again may take a new epoch at once, but only if
//! the process that led before it is gone. The lock of the directory shows that for a
//! process that held it on this machine. One that could not lock, one of an earlier
//! release, or one on another machine that shares the disk may be paused and still be
//! there. So a leader that holds the lock writes down its grant and the boot id of its
//! machine, and the next process compares both with what it finds.
//!
//! It is written once metadata has the promotion under that grant, and names that
//! promotion too. Metadata takes one for a grant, so no other process of this node leads
//! under it later. If metadata was restored from an older copy and took another one, the
//! file does not name that.
//!
//! One file is enough: a data directory holds one range, and a node refuses to open the
//! segments of another one. The range is in the file all the same.
//!
//! The file only ever saves a wait. It is compared as a whole, so if it is gone, torn or
//! about another grant, the node waits for the end of the old lease.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use uuid::Uuid;
use vtop_log::env::{Env, OpenMode};
use vtop_meta::{AdminTransitionView, PromotionOutcome, TransitionOutcome};

const LED_GRANT_VERSION: u32 = 1;

/// Linux makes a new one at every start of the machine. Containers on one machine
/// share it, and the lock holds between them.
const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

/// The boot id of this machine. `None` where the system has none that can be read.
pub fn boot_id() -> Option<Uuid> {
    boot_id_in(Path::new(BOOT_ID))
}

fn boot_id_in(path: &Path) -> Option<Uuid> {
    let text = std::fs::read_to_string(path).ok()?;
    let id = Uuid::parse_str(text.trim()).ok()?;
    (!id.is_nil()).then_some(id)
}

/// What is known about the process that led under a grant before this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Before {
    /// It held the lock on this machine, and this process has it now.
    IsGone,
    /// This process could not lock the directory.
    NotLocked,
    /// No process that held the lock wrote down that it led under the grant.
    NotWritten,
    /// It ran on another machine, or on this one before that was started again.
    OtherBoot,
    /// This machine has no boot id that can be read.
    NoBootId,
}

/// The file `led-grant` of a data directory that this process has locked.
pub struct LedGrant {
    env: Env,
    path: PathBuf,
    boot: Option<Uuid>,
    /// The epoch of the grant that this process wrote last.
    written: AtomicU64,
}

impl LedGrant {
    /// Only for a process that holds the lock of `data_dir` until it ends. `boot` is
    /// what [`boot_id`] says.
    pub fn in_locked(env: &Env, data_dir: &Path, boot: Option<Uuid>) -> Self {
        Self {
            env: env.clone(),
            path: data_dir.join("led-grant"),
            boot,
            written: AtomicU64::new(0),
        }
    }

    /// Whether the grant at `fencing_epoch` is written down, or cannot be of use.
    pub(super) fn is_done(&self, fencing_epoch: u64) -> bool {
        self.boot.is_none() || self.written.load(Ordering::SeqCst) == fencing_epoch
    }

    /// Who led under `grant` before this process.
    pub(super) fn before(&self, range: Uuid, grant: &AdminTransitionView) -> Before {
        let Some(boot) = self.boot else {
            return Before::NoBootId;
        };
        let text = self.env.storage.read(&self.path).unwrap_or_default();
        let promotion = promotion_line(range, grant);
        let Some(of) = promotion.and_then(|line| text.strip_prefix(line.as_bytes())) else {
            return Before::NotWritten;
        };
        if of == format!("{boot}\n").as_bytes() {
            Before::IsGone
        } else {
            Before::OtherBoot
        }
    }

    /// Write down the grant that this process leads under. Written in place: a file
    /// that is cut short names no grant.
    pub(super) fn write(&self, range: Uuid, grant: &AdminTransitionView) -> Result<(), String> {
        let boot = self.boot.ok_or("this machine has no boot id")?;
        let promotion =
            promotion_line(range, grant).ok_or("metadata does not show the promotion yet")?;
        let text = format!("{promotion}{boot}\n");
        let storage = &self.env.storage;
        let written = storage
            .open(&self.path, OpenMode::CreateAppend)
            .and_then(|mut file| {
                file.set_len(0)?;
                file.write_all(text.as_bytes())?;
                file.sync_data()
            });
        let data_dir = self.path.parent().unwrap_or(Path::new("."));
        written
            .and_then(|()| storage.sync_dir(data_dir))
            .map_err(|error| format!("{}: {error}", self.path.display()))?;
        self.written.store(grant.epoch_to, Ordering::SeqCst);
        Ok(())
    }
}

/// All of the file but the boot id: the recorded promotion under `grant`, or `None` if
/// metadata has none. An epoch alone is not enough: metadata that was restored from an
/// older copy grants it a second time, or takes a second promotion under the same grant.
fn promotion_line(range: Uuid, grant: &AdminTransitionView) -> Option<String> {
    let TransitionOutcome::Reported {
        outcome: PromotionOutcome::Established { .. },
        reported_at_ms,
        reported_apply_index,
    } = &grant.outcome
    else {
        return None;
    };
    Some(format!(
        "vtop led-grant {LED_GRANT_VERSION} range={range} node={} epoch={} granted_at_ms={} \
         granted_apply_index={} reported_at_ms={reported_at_ms} \
         reported_apply_index={reported_apply_index} boot=",
        grant.holder_to, grant.epoch_to, grant.granted_at_ms, grant.granted_apply_index
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_log::sim::{FaultPlan, SimStorage};
    use vtop_meta::GrantKind;

    const RANGE: Uuid = Uuid::from_u128(0x71);
    const BOOT: Option<Uuid> = Some(Uuid::from_u128(0xB0));

    fn led_under(epoch: u64) -> AdminTransitionView {
        reported(epoch, 1_700_000_000_100, 41)
    }

    fn reported(epoch: u64, reported_at_ms: i64, reported_apply_index: u64) -> AdminTransitionView {
        AdminTransitionView {
            epoch_from: epoch - 1,
            epoch_to: epoch,
            holder_from: None,
            holder_to: Uuid::from_u128(0xA0),
            grant: GrantKind::Election,
            granted_at_ms: 1_700_000_000_000,
            granted_apply_index: 40,
            outcome: TransitionOutcome::Reported {
                outcome: PromotionOutcome::Established {
                    boundary_offset: Some(0),
                    sealed_prefix_end: None,
                    quorum: Vec::new(),
                    votes: 2,
                    required: 2,
                    attestation: None,
                },
                reported_at_ms,
                reported_apply_index,
            },
            mac: None,
        }
    }

    fn on(disk: &SimStorage) -> LedGrant {
        booted(disk, BOOT)
    }

    fn booted(disk: &SimStorage, boot: Option<Uuid>) -> LedGrant {
        disk.create_dir_all(Path::new("/node"));
        LedGrant::in_locked(&disk.env(7), Path::new("/node"), boot)
    }

    impl LedGrant {
        fn is_of(&self, range: Uuid, grant: &AdminTransitionView) -> bool {
            self.before(range, grant) == Before::IsGone
        }
    }

    /// The same epoch granted at another time, or by metadata with another past, is
    /// another grant. So is the same grant with another promotion.
    #[test]
    fn only_the_grant_that_was_written_down_is_the_one() {
        let file = on(&SimStorage::new());
        let grant = led_under(5);
        assert!(!file.is_of(RANGE, &grant), "nothing is written");
        file.write(RANGE, &grant).unwrap();
        assert!(file.is_of(RANGE, &grant) && file.is_done(5));

        let at = |granted_at_ms, granted_apply_index, epoch| AdminTransitionView {
            granted_at_ms,
            granted_apply_index,
            ..led_under(epoch)
        };
        for other in [
            at(1_699_999_999_999, 40, 5),
            at(1_700_000_000_001, 40, 5),
            at(1_700_000_000_000, 39, 5),
            at(1_700_000_000_000, 40, 6),
            reported(5, 1_700_000_000_101, 41),
            reported(5, 1_700_000_000_100, 42),
        ] {
            assert_eq!(file.before(RANGE, &other), Before::NotWritten, "{other:?}");
        }
        assert!(!file.is_of(Uuid::from_u128(0x72), &grant), "another range");

        // A shorter text over a longer one leaves nothing of that behind.
        file.write(RANGE, &at(1, 4, 6)).unwrap();
        assert!(file.is_of(RANGE, &at(1, 4, 6)) && !file.is_of(RANGE, &grant));
    }

    /// The lock says nothing about a process on another machine. Nor does a file without
    /// a boot id, and a machine that has none writes nothing and does not try again.
    #[test]
    fn only_a_process_of_this_boot_is_known_to_be_gone() {
        let disk = SimStorage::new();
        let grant = led_under(5);
        on(&disk).write(RANGE, &grant).unwrap();
        let before = |boot| booted(&disk, boot).before(RANGE, &grant);
        assert_eq!(before(BOOT), Before::IsGone);
        assert_eq!(before(Some(Uuid::from_u128(0xB1))), Before::OtherBoot);
        assert_eq!(before(None), Before::NoBootId);

        let path = Path::new("/node/led-grant");
        let text = String::from_utf8(disk.env(7).storage.read(path).unwrap()).unwrap();
        let (without, _) = text.split_once(" boot=").unwrap();
        let mut file = disk.env(7).storage.open(path, OpenMode::ReadWrite).unwrap();
        file.set_len(without.len() as u64).unwrap();
        file.sync_data().unwrap();
        assert_eq!(before(BOOT), Before::NotWritten);

        let disk = SimStorage::new();
        let none = booted(&disk, None);
        none.write(RANGE, &grant).unwrap_err();
        assert!(none.is_done(5));
        assert_eq!(on(&disk).before(RANGE, &grant), Before::NotWritten);
    }

    /// Only what Linux writes there counts: a UUID that is not all zeros.
    #[test]
    fn a_boot_id_that_cannot_be_read_is_not_known() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boot_id");
        assert_eq!(boot_id_in(&path), None, "there is none");
        for text in [
            "",
            "\n",
            "not an id\n",
            "00000000-0000-0000-0000-000000000000\n",
        ] {
            std::fs::write(&path, text).unwrap();
            assert_eq!(boot_id_in(&path), None, "{text:?}");
        }
        let id = Uuid::from_u128(0xB0);
        std::fs::write(&path, format!("{id}\n")).unwrap();
        assert_eq!(boot_id_in(&path), Some(id));
        assert_eq!(boot_id().is_some(), cfg!(target_os = "linux"));
        assert_eq!(boot_id(), boot_id());
    }

    /// Before metadata has the promotion, another process of this node could still lead
    /// under that grant.
    #[test]
    fn a_grant_without_a_recorded_promotion_is_not_written_down() {
        let file = on(&SimStorage::new());
        let mut grant = led_under(5);
        grant.outcome = TransitionOutcome::Pending;
        file.write(RANGE, &grant).unwrap_err();
        assert!(!file.is_of(RANGE, &grant) && !file.is_done(5));
    }

    /// Whatever step fails or is the last before a crash, what is left names the new
    /// grant, or none that is known.
    #[test]
    fn a_write_that_fails_or_is_cut_short_names_no_other_grant() {
        for step in 0..12 {
            for crashes in [true, false] {
                let disk = SimStorage::new();
                let file = on(&disk);
                file.write(RANGE, &led_under(5)).unwrap();
                let op = disk.op_count() + step;
                let kind = std::io::ErrorKind::StorageFull;
                disk.set_fault(if crashes {
                    FaultPlan::CrashDuringWrite { op, byte_cut: 60 }
                } else {
                    FaultPlan::FailOpsFrom { op, kind }
                });
                let written = file.write(RANGE, &led_under(6));
                assert_eq!(written.is_ok(), file.is_done(6));
                disk.set_fault(FaultPlan::None);
                disk.crash();
                disk.reboot();
                let next = on(&disk);
                let of_the_new = next.is_of(RANGE, &led_under(6));
                assert!(of_the_new || written.is_err(), "step {step}: it is gone");
                assert!(!next.is_of(RANGE, &led_under(7)));
            }
        }
    }
}
