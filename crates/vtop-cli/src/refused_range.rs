//! A failed range of a file or a spool that a start could not hand back,
//! because the file is gone or another one is at its path.
//!
//! It is lost only as far as no later attempt archived it. The rows of the
//! ledger tell that, and a path and an inode are not enough: a file can be
//! written again in place, and an inode number is used again. So a row counts
//! only for bytes that its marker proves to be the ones that failed. A loss that
//! goes unnamed is worse than an archived range that is named, so everything
//! else stays named: rows of old releases that carry no fingerprint, and the
//! bytes of a spool above its first page, which no spool marker describes.

use vtop_core::types::ProgressMarker;
use vtop_state::BatchRecord;

use crate::engine::{end_position, start_position, unit_key};
use crate::failed_ranges::{without, Span};
use crate::rebuild::recorded_digest;

/// See the module documentation.
#[derive(Debug)]
pub(crate) struct RefusedRange {
    /// The row of the attempt that failed.
    pub(crate) failed: BatchRecord,
    left: Vec<Span>,
}

impl RefusedRange {
    pub(crate) fn new(failed: BatchRecord) -> Self {
        let left = vec![range_of(&failed)];
        Self { failed, left }
    }

    /// `row` is archived: it is SOURCE_COMMITTED, or VERIFIED and this start
    /// has checked its object.
    pub(crate) fn archived(&mut self, row: &BatchRecord) {
        let unit = unit_key(&self.failed.progress_end);
        let markers = [
            &self.failed.progress_start,
            &row.progress_start,
            &row.progress_end,
        ];
        if row.tenant != self.failed.tenant || markers.iter().any(|m| unit_key(m) != unit) {
            return;
        }
        let (start, end) = range_of(row);
        for (from, to) in same_bytes(&self.failed, row) {
            let proven = (from.max(start), to.min(end));
            if proven.0 < proven.1 {
                self.left = without(&self.left, proven);
            }
        }
    }

    /// What is not archived, each part by its start and its end.
    pub(crate) fn lost(&self) -> Vec<(ProgressMarker, ProgressMarker)> {
        let failed = &self.failed;
        let part = |range: &Span| {
            (
                at(&failed.progress_start, *range),
                at(&failed.progress_end, *range),
            )
        };
        self.left.iter().map(part).collect()
    }
}

fn range_of(row: &BatchRecord) -> Span {
    (
        start_position(&row.progress_start),
        end_position(&row.progress_end),
    )
}

/// The marker with this range in place of its own.
fn at(marker: &ProgressMarker, (from, to): Span) -> ProgressMarker {
    let mut marker = marker.clone();
    if let ProgressMarker::File {
        start_byte,
        end_byte,
        ..
    }
    | ProgressMarker::SyslogSpool {
        start_byte,
        end_byte,
        ..
    } = &mut marker
    {
        *start_byte = u64::try_from(from).unwrap_or(*start_byte);
        *end_byte = u64::try_from(to).unwrap_or(*end_byte);
    }
    marker
}

/// The bytes that were the same in the file when the two rows of one path and
/// inode were read, as far as the rows prove it.
fn same_bytes(a: &BatchRecord, b: &BatchRecord) -> Vec<Span> {
    let object = |row: &BatchRecord| recorded_digest(row.object_sha256.as_deref());
    if range_of(a) == range_of(b) && object(a).is_some() && object(a) == object(b) {
        return vec![range_of(a)];
    }
    let (a, b) = (&a.progress_end, &b.progress_end);
    let end = end_position(a);
    let same_end = end == end_position(b);
    // A digest of every byte below the end: it decides alone.
    if let Some((a, b)) = a.prefix_digest().zip(b.prefix_digest()) {
        if same_end {
            return if a == b { vec![(0, end)] } else { Vec::new() };
        }
    }
    let mut same = Vec::new();
    if let Some((a, b)) = a.content_fingerprint().zip(b.content_fingerprint()) {
        match a.same_content(b) {
            Some(true) => same.push((0, i128::from(a.len))),
            Some(false) => return Vec::new(),
            // A file under one page, which has grown.
            None => {}
        }
    }
    if let Some((a, b)) = a.tail_fingerprint().zip(b.tail_fingerprint()) {
        if same_end && a == b {
            same.push((end - i128::from(a.len), end));
        }
    }
    same
}

#[cfg(test)]
mod tests {
    use super::*;
    use vtop_core::checksum::PrefixChain;
    use vtop_core::state_machine::BatchState;
    use vtop_core::types::{ContentFingerprint, SourceType, TelemetryFormat};

    const PAGE: usize = ContentFingerprint::MAX_LEN;

    /// A read of `/a.log` while it held `text`, from `start` to `end`.
    fn read(source_type: SourceType, text: &str, (start, end): (usize, usize)) -> BatchRecord {
        let bytes = text.as_bytes();
        let mut chain = PrefixChain::new();
        chain.update(&bytes[..end]);
        let (path, inode) = ("/a.log".to_owned(), Some(1));
        let (start_byte, end_byte) = (start as u64, end as u64);
        let content_fingerprint = ContentFingerprint::of(bytes);
        let marker = match source_type {
            SourceType::SyslogSpool => ProgressMarker::SyslogSpool {
                spool_id: path.clone(),
                path,
                inode,
                start_byte,
                end_byte,
                received_time_start: None,
                received_time_end: None,
                file_size: Some(bytes.len() as u64),
                content_fingerprint,
            },
            _ => ProgressMarker::File {
                path,
                inode,
                start_byte,
                end_byte,
                file_size: bytes.len() as u64,
                mtime: String::new(),
                content_fingerprint,
                tail_fingerprint: ContentFingerprint::of_tail(&bytes[..end]),
                ctime: None,
                prefix_digest: Some(chain.digest()),
            },
        };
        BatchRecord {
            batch_id: "b".into(),
            tenant: "t".into(),
            source_type,
            source_name: "/a.log".into(),
            format: TelemetryFormat::Raw,
            state: BatchState::SourceCommitted,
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
            created_at: String::new(),
            updated_at: String::new(),
        }
    }

    /// The row without the marker field `field`, as an older release wrote it.
    fn without_field(mut row: BatchRecord, field: &str) -> BatchRecord {
        for marker in [&mut row.progress_start, &mut row.progress_end] {
            let mut json = serde_json::to_value(&*marker).unwrap();
            json.as_object_mut().unwrap().remove(field);
            *marker = serde_json::from_value(json).unwrap();
        }
        row
    }

    fn lost(failed: &BatchRecord, archived: &[BatchRecord]) -> Vec<(usize, usize)> {
        let mut range = RefusedRange::new(failed.clone());
        for row in archived {
            range.archived(row);
        }
        let ends = |(start, end): (ProgressMarker, ProgressMarker)| {
            assert_eq!(start.range_token(), end.range_token());
            (start_position(&start) as usize, end_position(&end) as usize)
        };
        range.lost().into_iter().map(ends).collect()
    }

    /// What of a range is archived is not lost, for a file and for a spool.
    #[test]
    fn a_range_is_lost_less_what_is_archived_of_it() {
        let text = "one two three four";
        for source in [SourceType::File, SourceType::SyslogSpool] {
            let read = |start, end| read(source.clone(), text, (start, end));
            let failed = read(4, 14);
            type Case<'a> = (&'a [(usize, usize)], &'a [(usize, usize)]);
            let cases: [Case; 8] = [
                (&[], &[(4, 14)]),
                (&[(4, 14)], &[]),
                (&[(0, 18)], &[]),
                (&[(4, 8)], &[(8, 14)]),
                (&[(8, 14)], &[(4, 8)]),
                (&[(6, 9)], &[(4, 6), (9, 14)]),
                (&[(0, 8), (8, 18)], &[]),
                (&[(0, 4), (14, 18)], &[(4, 14)]),
            ];
            for (archived, left) in cases {
                let rows: Vec<_> = archived.iter().map(|&(from, to)| read(from, to)).collect();
                assert_eq!(lost(&failed, &rows), left, "{source}: {archived:?}");
            }
        }
    }

    /// The bytes have to be proven the same, or the range stays lost.
    #[test]
    fn a_range_stays_lost_unless_the_archived_bytes_are_proven_the_same() {
        let old = format!("{}the end", "0123456789abcdef".repeat(PAGE));
        let end = old.len();
        let page = &old[..PAGE];
        // Written again: the same length and the same first page, and longer.
        let refilled = format!("{page}{}the end", "x".repeat(end - PAGE - 7));
        let longer = format!("{refilled} and more");
        let whole = (0, end);
        let file = |text: &str, range| read(SourceType::File, text, range);
        let spool = |text: &str, range| read(SourceType::SyslogSpool, text, range);
        let of = |row: BatchRecord, unit: &str| {
            let mut row = row;
            for marker in [&mut row.progress_start, &mut row.progress_end] {
                if let ProgressMarker::File { path, inode, .. } = marker {
                    match unit {
                        "another path" => *path = "/b.log".into(),
                        "another inode" => *inode = Some(2),
                        _ => *inode = None,
                    }
                }
            }
            row
        };
        let failed = file(&old, whole);
        assert!(lost(&failed, &[file(&old, whole)]).is_empty(), "the same");
        for (case, row) in [
            ("written again to the same length", file(&refilled, whole)),
            ("written again to a greater length", file(&longer, whole)),
            (
                "another file at the inode",
                file(&old.replace('0', "o"), whole),
            ),
            ("another path", of(file(&old, whole), "another path")),
            ("another inode", of(file(&old, whole), "another inode")),
            ("no inode", of(file(&old, whole), "no inode")),
            ("another tenant", {
                let mut row = file(&old, whole);
                row.tenant = "u".into();
                row
            }),
        ] {
            assert_eq!(lost(&failed, &[row]), [whole], "{case}");
        }

        // Without the digest only the first and the last page are proven.
        let no_digest = |row| without_field(row, "prefix_digest");
        let middle = (PAGE, end - PAGE);
        assert_eq!(lost(&failed, &[no_digest(file(&old, whole))]), [middle]);
        let row = no_digest(file(&refilled, whole));
        assert_eq!(lost(&failed, &[row]), [(PAGE, end)], "not the last page");
        let no_tail = |row| without_field(no_digest(row), "tail_fingerprint");
        assert_eq!(lost(&failed, &[no_tail(file(&old, whole))]), [(PAGE, end)]);
        let bare = without_field(no_tail(file(&old, whole)), "content_fingerprint");
        assert_eq!(lost(&failed, &[bare]), [whole], "a row of an old release");

        // A spool row describes its first page only.
        assert_eq!(
            lost(&spool(&old, whole), &[spool(&old, whole)]),
            [(PAGE, end)]
        );
    }

    /// A small file has another first page after it grew.
    #[test]
    fn a_small_file_that_grew_is_told_by_its_last_page() {
        let (short, grown) = ("one\n", "one\ntwo\n");
        for (source, left) in [
            (SourceType::File, vec![]),
            (SourceType::SyslogSpool, vec![(0, 4)]),
        ] {
            let failed = read(source.clone(), short, (0, 4));
            let row = without_field(read(source, grown, (0, 4)), "prefix_digest");
            assert_eq!(lost(&failed, &[row]), left);
        }
    }

    /// Two objects with one digest hold the same records, whatever the markers
    /// carry. An empty digest is none.
    #[test]
    fn the_digest_of_the_object_proves_the_whole_range() {
        let text = "x".repeat(3 * PAGE);
        let range = (0, text.len());
        for (digests, left) in [
            ((Some("d"), Some("d")), vec![]),
            ((Some("d"), Some("e")), vec![(PAGE, text.len())]),
            ((Some(""), Some("")), vec![(PAGE, text.len())]),
            ((None, Some("d")), vec![(PAGE, text.len())]),
        ] {
            let row = |digest: Option<&str>| BatchRecord {
                object_sha256: digest.map(str::to_owned),
                ..read(SourceType::SyslogSpool, &text, range)
            };
            assert_eq!(
                lost(&row(digests.0), &[row(digests.1)]),
                left,
                "{digests:?}"
            );
        }
    }
}
