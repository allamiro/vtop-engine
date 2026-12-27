//! Whether a start leaves the position of a file where it is ([`stays_at`]),
//! for ledgers that the every-source table does not make.

use super::*;

const PATH: &str = "/var/log/app.log";

fn marker(inode: u64, start_byte: u64, end_byte: u64) -> ProgressMarker {
    ProgressMarker::File {
        path: PATH.into(),
        inode: Some(inode),
        start_byte,
        end_byte,
        file_size: end_byte,
        mtime: String::new(),
        content_fingerprint: None,
        tail_fingerprint: None,
        ctime: None,
        prefix_digest: None,
        born: None,
    }
}

/// A row of a batch of the file `inode` from `range`, made in the `at`th second.
async fn row(
    store: &dyn StateStore,
    state: BatchState,
    inode: u64,
    range: std::ops::Range<u64>,
    at: usize,
) -> BatchRecord {
    use BatchState::*;
    let made = format!(
        "2026-01-01T00:{:02}:{:02}.000000000+00:00",
        at / 60,
        at % 60
    );
    let row = BatchRecord {
        batch_id: format!("batch-{at}"),
        source_type: SourceType::File,
        source_name: PATH.into(),
        progress_start: marker(inode, range.start, range.start),
        progress_end: marker(inode, range.start, range.end),
        created_at: made.clone(),
        updated_at: made,
        ..vtop_state::test_battery::sample_record("any")
    };
    store.save_batch_state(&row).await.unwrap();
    for to in [
        Sealed,
        Compressed,
        Checksummed,
        ObjectUploaded,
        ManifestUploaded,
        Verified,
        SourceCommitted,
    ] {
        store
            .update_batch_state(&row.batch_id, to, &BatchPatch::default())
            .await
            .unwrap();
        if to == state {
            break;
        }
    }
    row
}

/// The newest row of the file decides, however many newer ones of other files
/// its path has, and only if the position is the end of that row.
#[tokio::test]
async fn the_position_stays_only_at_the_end_of_the_newest_row_of_that_file() {
    use BatchState::{SourceCommitted, Verified};
    let store = vtop_state::connect_state_store("sqlite::memory:")
        .await
        .unwrap();
    let store = &*store;
    // Of what the file held before.
    row(store, SourceCommitted, 1, 0..120, 1).await;
    let waits = row(store, Verified, 1, 40..80, 2).await;
    assert!(
        !stays_at(store, &waits, Some(120)).await.unwrap(),
        "no newer row of it is committed"
    );
    row(store, SourceCommitted, 1, 80..120, 3).await;
    assert!(stays_at(store, &waits, Some(120)).await.unwrap());
    // More than one page of rows of another file that was at the path since.
    for at in 4..154 {
        let from = at as u64 * 10;
        row(store, SourceCommitted, 2, from..from + 10, at).await;
    }
    assert!(
        stays_at(store, &waits, Some(120)).await.unwrap(),
        "rows of another file hide those of this one"
    );
    assert!(
        !stays_at(store, &waits, Some(200)).await.unwrap(),
        "the position is not from that row"
    );
    assert!(!stays_at(store, &waits, None).await.unwrap());
}
