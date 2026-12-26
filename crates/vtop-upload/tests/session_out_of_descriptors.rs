//! #743: a process with no file descriptor left reads no session file, and that
//! says nothing about the file. The multipart upload then neither overwrites
//! the session nor sets it aside, and leaves nothing behind that it cannot name.
//! One test in a file of its own, because the limit is the whole process's.
#![cfg(unix)]

use std::path::Path;

use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};
use vtop_core::config::UploadConfig;
use vtop_upload::multipart::session_file_name;
use vtop_upload::{
    upload_resumable_with_report, MockBackend, MultipartFence, MultipartReport,
    MultipartUploadConfig, ObjectChecksum, PartFault,
};

/// No new descriptor until this is dropped.
struct NoDescriptors(Rlimit);

impl NoDescriptors {
    fn begin() -> Self {
        let before = getrlimit(Resource::Nofile);
        let none = Rlimit {
            current: Some(0),
            maximum: before.maximum,
        };
        setrlimit(Resource::Nofile, none).unwrap();
        Self(before)
    }
}

impl Drop for NoDescriptors {
    fn drop(&mut self) {
        let _ = setrlimit(Resource::Nofile, self.0);
    }
}

const URI: &str = "s3://b/out-of-descriptors.raw";

async fn call(
    backend: &MockBackend,
    cfg: &MultipartUploadConfig,
    path: &Path,
    fence: &MultipartFence,
) -> (Result<(), String>, MultipartReport) {
    let mut report = MultipartReport::default();
    let checksum = Some(ObjectChecksum::new("sha256", &fence.content_digest_hex));
    let result = upload_resumable_with_report(
        backend,
        cfg,
        path,
        URI,
        checksum,
        fence.clone(),
        &mut report,
    )
    .await;
    (result.map(|_| ()).map_err(|e| e.to_string()), report)
}

#[tokio::test]
async fn a_process_out_of_descriptors_keeps_the_session_and_orphans_no_upload() {
    let dir = tempfile::tempdir().unwrap();
    let data = vec![7_u8; 3_000];
    let path = dir.path().join("batch.raw");
    std::fs::write(&path, &data).unwrap();
    let fence = MultipartFence {
        expected_segment_generation: 0,
        fencing_epoch: 0,
        content_digest_hex: vtop_core::checksum::sha256_bytes(&data),
        content_digest_algorithm: "sha256".into(),
        byte_length: 3_000,
    };
    let upload: UploadConfig = serde_json::from_str(
        r#"{"bucket":"b","backend":"mock","multipart_part_size_bytes":1000,
            "multipart_threshold_bytes":1000,"multipart_max_parallelism":1,
            "multipart_part_attempts":1}"#,
    )
    .unwrap();
    let cfg = MultipartUploadConfig::from_upload(&upload, dir.path().to_path_buf());
    let file = dir.path().join(session_file_name(URI, &fence));
    let backend = MockBackend::new();
    // No session file: none is claimed to be kept, and the upload that is
    // begun ends when its id cannot be saved.
    let none_left = NoDescriptors::begin();
    let (result, report) = call(&backend, &cfg, &path, &fence).await;
    drop(none_left);
    let error = result.expect_err("nothing can be saved without a descriptor");
    assert!(error.contains("writing multipart session"), "{error}");
    assert!(!report.session_in_the_way, "{report:?}");
    assert_eq!(
        backend.pending_multipart_count(),
        0,
        "an upload is orphaned"
    );

    // A session file: it stays as it is, and so does the upload it names.
    backend.set_part_fault(2, PartFault::Reset, 1);
    call(&backend, &cfg, &path, &fence)
        .await
        .0
        .expect_err("part 2 fails");
    let session = std::fs::read(&file).unwrap();
    let none_left = NoDescriptors::begin();
    let (result, report) = call(&backend, &cfg, &path, &fence).await;
    drop(none_left);
    let error = result.expect_err("a session that cannot be read is not taken for none");
    for part in ["reading multipart session", "the file is kept"] {
        assert!(error.contains(part), "{error}");
    }
    assert!(report.session_in_the_way, "{report:?}");
    assert_eq!(std::fs::read(&file).unwrap(), session);
    assert_eq!(backend.pending_multipart_count(), 1);

    // And the next attempt resumes it.
    let (result, report) = call(&backend, &cfg, &path, &fence).await;
    result.unwrap();
    assert!(report.resumed && report.completed, "{report:?}");
    assert_eq!(backend.part_sends(1), 1, "part 1 was not sent again");
    assert_eq!(backend.pending_multipart_count(), 0);
}
