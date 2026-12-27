//! Two measurements, to be run by hand: on Linux, and each alone in its process.

use std::os::unix::fs::MetadataExt;

use super::*;

/// The peak memory, `VmHWM`, or what is in use, `VmRSS`, in KiB.
fn memory(what: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|line| line.starts_with(what)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse().unwrap()
}

/// Ask for `questions`, and say what that took of time and memory.
async fn measured(
    what: &str,
    store: SqliteStateStore,
    bucket: Bucket,
    questions: Vec<ArchiveQuestion>,
    is_expected: fn(&ArchiveAnswer) -> bool,
) {
    let files = questions.len();
    // Sets the peak back to what is in use.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let (before, started) = (memory("VmRSS:"), Instant::now());
    let (sender, mut answers) = unbounded_channel();
    ask(Arc::new(store), Arc::new(bucket), questions, sender).await;
    let (took, peak) = (started.elapsed(), memory("VmHWM:") - before);
    let answers: Vec<Answered> = std::iter::from_fn(|| answers.try_recv().ok()).collect();
    println!("measured: {what}: {took:?}, {peak} KiB more at the peak");
    assert_eq!(answers.len(), files);
    for answer in answers {
        let Answered { answer, why, .. } = answer;
        assert!(is_expected(&answer), "{answer:?}, {why:?}");
    }
}

/// One renamed file with a long history. `VTOP_TEST_ROWS` says how many batches
/// it had. With `VTOP_TEST_OWN` it was not renamed. With `VTOP_TEST_APART` a range of it
/// was read again through its descriptor, so it is compared with what each batch read.
#[ignore = "a measurement"]
#[tokio::test]
async fn measure_a_long_history() {
    let rows: u64 = std::env::var("VTOP_TEST_ROWS").unwrap().parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file").display().to_string();
    let text = vec![b'a'; rows as usize * 10 + 10_000];
    std::fs::write(&path, &text).unwrap();
    let inode = std::fs::metadata(&path).unwrap().ino();
    let url = format!("sqlite://{}/ledger.db?mode=rwc", dir.path().display());
    let store = SqliteStateStore::connect(&url).await.unwrap();
    let bucket = Bucket::default();
    let is_renamed = std::env::var_os("VTOP_TEST_OWN").is_none();
    let is_apart = std::env::var_os("VTOP_TEST_APART").is_some();
    let at = if is_renamed { "/log" } else { &path };
    let first = format!("{}-00000", at.trim_start_matches('/'));
    // One row as the engine writes it, and copies of it further up in the file.
    commit_of(
        &store,
        &bucket,
        at,
        Some(inode),
        0,
        (0, 10_000),
        Some(&text[..10_000]),
    )
    .await;
    let columns = "tenant, source_type, source_name, format, object_uri, manifest_uri, \
                   object_size_bytes, updated_at";
    let mut chain = PrefixChain::new();
    chain.update(&text[..10_000]);
    let digests = (1..=rows).map(|n| {
        chain.update(&[b'a'; 10]);
        format!("({n}, '{}')", chain.digest().sha256)
    });
    let digests = digests.collect::<Vec<_>>().join(", ");
    let sql = format!(
        "WITH n(i, digest) AS (VALUES {digests}) \
         INSERT INTO batches (batch_id, state, created_at, progress_start_json, \
                              progress_end_json, {columns}) \
         SELECT printf('log-%09d', i), 'batching', printf('2026-01-02T00:00:00.%09d+00:00', i), \
                json_set(progress_start_json, '$.start_byte', 9990 + i * 10, \
                         '$.end_byte', 9990 + i * 10), \
                json_set(progress_end_json, '$.start_byte', 9999 + i * 10, \
                         '$.end_byte', 10000 + i * 10, \
                         '$.prefix_digest.sha256', digest, \
                         '$.born', '2026-01-01T00:00:00+00:00'), {columns} \
           FROM n, (SELECT * FROM batches WHERE batch_id = '{first}'); \
         UPDATE batches SET state = 'verified' WHERE state = 'batching'; \
         UPDATE batches SET state = 'source_committed' WHERE state = 'verified';"
    );
    store.execute_raw(sql.leak()).await.unwrap();
    let question = ArchiveQuestion {
        path,
        inode,
        end_byte: text.len() as u64,
        read_apart: u32::from(is_apart),
    };
    drop(text);
    let what = format!("{rows} batches of one file, renamed: {is_renamed}, read again: {is_apart}");
    let is_there = |answer: &ArchiveAnswer| *answer == ArchiveAnswer::There;
    measured(&what, store, bucket, vec![question], is_there).await;
}

/// A round of files that all have as much as is held for one: other names, rows
/// that a copy can have been read on from, and retired batches. The last two are
/// of other bytes, so that all of them are looked at. `VTOP_TEST_FILES` says how
/// many files.
#[ignore = "a measurement"]
#[tokio::test]
async fn measure_many_files_at_the_limits() {
    let files: u64 = std::env::var("VTOP_TEST_FILES").unwrap().parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut questions = Vec::new();
    let mut known = Vec::new();
    for n in 0..files {
        let path = dir.path().join(format!("{n}.log")).display().to_string();
        // Each ends at another byte, so that the rows of one are not of another.
        let end_byte = 20_000 + n * 20;
        std::fs::write(&path, vec![b'a'; end_byte as usize]).unwrap();
        let inode = std::fs::metadata(&path).unwrap().ino();
        known.push(format!("('{path}', {inode}, {end_byte}, {n})"));
        questions.push(ArchiveQuestion {
            path,
            inode,
            end_byte,
            read_apart: 0,
        });
    }
    let url = format!("sqlite://{}/ledger.db?mode=rwc", dir.path().display());
    let store = SqliteStateStore::connect(&url).await.unwrap();
    let bucket = Bucket::default();
    let text = [b'a'; 10_000];
    commit_of(&store, &bucket, "/x", Some(1), 0, (0, 9), Some(&text)).await;
    // Of each file its last 10 bytes under its own name, 10 bytes under each of 63
    // other names, 16 rows of a file with another digest under the 64th, and 64
    // retired ones with another last page.
    let columns = "tenant, source_type, format, object_uri, manifest_uri, object_size_bytes, \
                   updated_at";
    let known = known.join(", ");
    let sql = format!(
        "WITH RECURSIVE i(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM i WHERE i < 143), \
              file(path, inode, size, n) AS (VALUES {known}), \
              made AS (SELECT n * 144 + i AS n, i, \
                              CASE WHEN i = 0 THEN path ELSE path || '.' || min(i, 64) END AS path, \
                              CASE WHEN i BETWEEN 64 AND 79 THEN -n - 2 ELSE inode END AS inode, \
                              CASE WHEN i = 0 THEN size - 10 WHEN i < 64 THEN 5000 + i * 10 \
                                   ELSE 0 END AS first, \
                              CASE WHEN i = 0 THEN size WHEN i < 64 THEN 5010 + i * 10 \
                                   ELSE size - 10 END AS past \
                         FROM file, i) \
         INSERT INTO batches (batch_id, state, created_at, source_name, progress_start_json, \
                              progress_end_json, {columns}) \
         SELECT printf('b-%09d', n), 'batching', printf('2026-01-02T00:00:00.%09d+00:00', n), \
                path, \
                json_set(progress_start_json, '$.path', path, '$.inode', abs(inode), \
                         '$.start_byte', first, '$.end_byte', first), \
                json_set(progress_end_json, '$.path', path, '$.inode', abs(inode), \
                         '$.start_byte', past - 1, '$.end_byte', past, \
                         '$.born', '2026-01-01T00:00:00+00:00', \
                         '$.prefix_digest.sha256', printf('%064x', i), \
                         '$.tail_fingerprint.sha256', \
                         CASE WHEN i > 79 THEN printf('%064x', i) \
                              ELSE json_extract(progress_end_json, '$.content_fingerprint.sha256') \
                         END, \
                         '$.tail_fingerprint.len', \
                         json_extract(progress_end_json, '$.content_fingerprint.len')), \
                {columns} \
           FROM made, (SELECT progress_start_json, progress_end_json, {columns} FROM batches); \
         UPDATE batches SET state = 'verified' WHERE state = 'batching'; \
         UPDATE batches SET state = 'failed' \
          WHERE state = 'verified' AND CAST(substr(batch_id, 3) AS INTEGER) % 144 > 79; \
         UPDATE batches SET state = 'superseded' WHERE state = 'failed'; \
         UPDATE batches SET state = 'source_committed' WHERE state = 'verified';"
    );
    store.execute_raw(sql.leak()).await.unwrap();
    let what = format!("{files} files at the limits");
    let has_no_row = |answer: &ArchiveAnswer| matches!(answer, ArchiveAnswer::NoRow { .. });
    measured(&what, store, bucket, questions, has_no_row).await;
}
