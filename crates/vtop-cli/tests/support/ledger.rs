//! A SQLite ledger of any size, and `vtopctl` on it (#736). Shared by the
//! tests of the commands that read a whole ledger.
#![allow(dead_code)] // Each test binary uses a part.

#[path = "../../../../tests/tested_binary.rs"]
mod tested_binary;
pub use tested_binary::tested_binary;

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use vtop_core::state_machine::BatchState;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType, TelemetryFormat};
use vtop_state::{BatchRecord, SqliteStateStore, StateStore};

pub struct Ledger {
    pub dir: tempfile::TempDir,
    pub store: Arc<SqliteStateStore>,
}

/// The columns a copied row takes from the template as they are.
const COPIED: &str = "tenant, source_type, format, object_sha256, manifest_sha256, \
     manifest_version_id, object_size_bytes, verification_class, record_count, error_message, \
     owner, lease_expires_at, updated_at, claim_gen, sealed_at";

/// Where a copied text gets the row's number.
const NUMBER: &str = "@NUMBER@";

impl Ledger {
    pub async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", dir.path().join("state.db").display());
        let store = Arc::new(SqliteStateStore::connect(&url).await.unwrap());
        Self { dir, store }
    }

    pub async fn sql(&self, sql: String) {
        // `execute_raw` takes a literal; a test may leak a few.
        self.store
            .execute_raw(Box::leak(sql.into_boxed_str()))
            .await
            .unwrap();
    }

    /// Add committed rows `from..to` of the shape an archive of small files
    /// leaves: one file, one batch, both markers, digests and long names.
    /// Written in one statement, so that a large ledger takes no time.
    pub async fn committed(&self, from: u32, to: u32) {
        let sha = "a1b2c3d4".repeat(8);
        let fingerprint = Some(ContentFingerprint {
            len: 4_000,
            sha256: sha.clone(),
        });
        let path = format!("/var/log/vtop/{}/{NUMBER}/application.log", "d".repeat(60));
        let marker = |end_byte: u64| ProgressMarker::File {
            path: path.clone(),
            inode: Some(7),
            start_byte: 0,
            end_byte,
            file_size: 4_000,
            mtime: "2026-01-01T00:00:00.000000000Z".into(),
            content_fingerprint: fingerprint.clone(),
            tail_fingerprint: fingerprint.clone(),
            ctime: Some("2026-01-01T00:00:00.000000000Z".into()),
            prefix_digest: None,
            born: None,
        };
        let uri = format!("s3://archive/{}/{NUMBER}", "p".repeat(150));
        let now = "2026-01-01T00:00:00.000000000+00:00";
        let template = BatchRecord {
            batch_id: "template".into(),
            tenant: "default".into(),
            source_type: SourceType::File,
            source_name: path.clone(),
            format: TelemetryFormat::Raw,
            state: BatchState::Batching,
            progress_start: marker(0),
            progress_end: marker(4_000),
            object_uri: Some(format!("{uri}.raw.gz")),
            manifest_uri: Some(format!("{uri}.manifest.json")),
            object_sha256: Some(sha.clone()),
            manifest_sha256: Some(sha),
            manifest_version_id: None,
            object_size_bytes: Some(900),
            verification_class: None,
            sealed_at: Some(now.into()),
            record_count: Some(40),
            error_message: None,
            owner: None,
            lease_expires_at: None,
            created_at: now.into(),
            updated_at: now.into(),
            resume: None,
        };
        self.store.save_batch_state(&template).await.unwrap();
        let numbered = |column: &str| format!("replace({column}, '{NUMBER}', printf('%08d', i))");
        self.sql(format!(
            "INSERT INTO batches (batch_id, created_at, source_name, progress_start_json, \
             progress_end_json, object_uri, manifest_uri, state, {COPIED}) \
             WITH RECURSIVE n(i) AS (SELECT {from} UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {to}) \
             SELECT printf('row-%08d', i), \
                    printf('2026-01-01T%02d:%02d:%02d.000000000+00:00', \
                           i / 3600, (i / 60) % 60, i % 60), \
                    {}, {}, {}, {}, {}, state, {COPIED} \
             FROM n, (SELECT * FROM batches WHERE batch_id = 'template'); \
             DELETE FROM batches WHERE batch_id = 'template'; \
             UPDATE batches SET state = 'source_committed' WHERE state = 'batching'",
            numbered("source_name"),
            numbered("progress_start_json"),
            numbered("progress_end_json"),
            numbered("object_uri"),
            numbered("manifest_uri"),
        ))
        .await;
    }

    /// Put the objects and manifests of rows `from..to` in a store on disk,
    /// which [`Self::config`] then names.
    pub fn objects(&self, from: u32, to: u32) {
        let at = self.dir.path().join("store/archive").join("p".repeat(150));
        std::fs::create_dir_all(&at).unwrap();
        for i in from..to {
            let object = std::fs::File::create(at.join(format!("{i:08}.raw.gz"))).unwrap();
            object.set_len(900).unwrap();
            std::fs::File::create(at.join(format!("{i:08}.manifest.json"))).unwrap();
        }
    }

    pub fn config(&self) -> PathBuf {
        let dir = self.dir.path();
        let config = dir.join("config.yaml");
        let store = dir.join("store");
        let backend = if store.exists() {
            format!("localfs\n  local_path: \"{}\"", store.display())
        } else {
            "mock".into()
        };
        std::fs::write(
            &config,
            format!(
                r#"
engine:
  name: ledger-read-commands
  tenant: default
  state_store: "sqlite://{state}"
  work_dir: "{work}"
batching: {{}}
compression: {{}}
sources:
  file:
    enabled: true
    paths:
      - "{input}"
upload:
  backend: {backend}
  bucket: archive
"#,
                state = dir.join("state.db").display(),
                work = dir.join("work").display(),
                input = dir.join("app.log").display(),
            ),
        )
        .unwrap();
        config
    }

    /// Have the config file give up on a ledger that stays away after seconds:
    /// a scrub waits four times this limit for it.
    pub fn impatient(&self) {
        let config = self.dir.path().join("config.yaml");
        let text = std::fs::read_to_string(&config).unwrap();
        assert_eq!(text.matches("\nbatching:").count(), 1);
        let text = text.replace(
            "\nbatching:",
            "\n  state_store_timeout_seconds: 1\nbatching:",
        );
        std::fs::write(&config, text).unwrap();
    }

    pub fn command(&self, args: &[&str]) -> Command {
        self.config();
        self.command_with_config_as_it_is(args)
    }

    /// [`Self::command`] with the config file a test has changed.
    pub fn command_with_config_as_it_is(&self, args: &[&str]) -> Command {
        let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
        command
            .args(args)
            .arg("--config")
            .arg(self.dir.path().join("config.yaml"))
            .env_remove("VTOP_LOG_FORMAT")
            .env_remove("RUST_LOG")
            .env_remove("RUST_BACKTRACE")
            .stdin(Stdio::null());
        command
    }

    pub fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("spawn vtopctl")
    }
}
