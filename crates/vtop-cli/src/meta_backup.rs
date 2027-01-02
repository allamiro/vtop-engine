//! `vtopctl meta backup`: have the metadata leader write a copy of its state,
//! and check such a file without a cluster.

use crate::meta_tools::{is_refusal, note_redirects, open_client};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_meta::storage::backup::{
    description_of, read_backup, BackupContents, BACKUP_DESCRIPTION_KIND,
    BACKUP_DESCRIPTION_VERSION,
};
use vtop_meta::transport::{predates_backup_request, AdminBackupResponse};
use vtop_meta::MetaStoreError;

#[derive(clap::Args, Debug)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
pub struct MetaBackupArgs {
    /// Path to a meta admin client YAML (endpoint + PEM paths).
    #[arg(long, required = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<MetaBackupCommand>,
}

#[derive(clap::Subcommand, Debug)]
pub enum MetaBackupCommand {
    /// Check a backup, or a copy of one, and show what it holds. Needs no
    /// cluster and changes nothing.
    ///
    /// Ends with an error when the file is damaged or cut, or when the
    /// description beside it is of another file. It shows that the file is whole,
    /// not that it is recent: compare the index with `vtopctl meta status`.
    Verify {
        /// The `.vmsnap` file.
        file: PathBuf,
    },
}

pub(crate) async fn run(args: MetaBackupArgs, json: bool) -> Result<(), String> {
    match (args.command, args.config) {
        (Some(MetaBackupCommand::Verify { file }), _) => verify(&file, json),
        (None, Some(config)) => request(&config, json).await,
        (None, None) => Err("--config is required".to_owned()),
    }
}

/// Ask for a backup, and write the client's audit record of it, under the
/// request id that the node records it by.
async fn request(config: &Path, json: bool) -> Result<(), String> {
    use vtop_observe::audit::{Action, Outcome};
    let request_id = Uuid::new_v4();
    let result = async {
        let client = open_client(config).map_err(|not_sent| (false, not_sent))?;
        let answer = client.backup(request_id).await;
        note_redirects(&client);
        answer.map_err(|error| {
            let why = if predates_backup_request(&error) {
                format!(
                    "no backup was written: a metadata node is of a release that has no \
                     `vtopctl meta backup`. Upgrade every metadata node first ({error})"
                )
            } else {
                error.to_string()
            };
            (is_refusal(&error), why)
        })
    }
    .await;
    let (outcome, params) = match &result {
        Ok(done) => (
            Outcome::Success,
            vec![
                ("node_id", done.node_id.0.to_string()),
                ("file", done.path.clone()),
                ("state_index", done.last_index.to_string()),
                ("state_term", done.last_term.to_string()),
                ("bytes", done.bytes.to_string()),
            ],
        ),
        Err((true, _)) => (Outcome::Refused, Vec::new()),
        Err((false, _)) => (Outcome::Failure, Vec::new()),
    };
    let mut event = crate::audit::membership_record(Action::ClusterBackup, &params, outcome)
        .request_id(request_id);
    if let Err((_, reason)) = &result {
        event = event.reason(reason);
    }
    crate::audit::record_best_effort(&event);
    print_written(&result.map_err(|(_, reason)| reason)?, json)
}

fn print_written(done: &AdminBackupResponse, json: bool) -> Result<(), String> {
    if json {
        return print_json(&serde_json::json!({
            "node_id": done.node_id.0,
            "file": done.path,
            "bytes": done.bytes,
            "blake3": hex(&done.blake3),
            "taken_at_ms": done.taken_at_ms,
            "last_index": done.last_index,
            "last_term": done.last_term,
            "feature_level": done.feature_level,
            "ranges": done.ranges,
            "backups_held": done.held,
            "backups_unfinished": done.unfinished,
            "backup_max_files": done.max_files,
        }));
    }
    println!("backup written by metadata node {}", done.node_id.0);
    println!("file:      {}", done.path);
    println!(
        "size:      {} bytes, BLAKE3 {}",
        done.bytes,
        hex(&done.blake3)
    );
    println!(
        "state:     index {}, term {}, feature level {}, {} range(s)",
        done.last_index, done.last_term, done.feature_level, done.ranges
    );
    println!(
        "directory: {} of at most {} backups",
        done.held.saturating_add(done.unfinished),
        done.max_files
    );
    if done.unfinished > 0 {
        println!(
            "           {} of them unfinished: a node was stopped while it wrote them. Delete \
             the `.meta-backup-*.tmp` files there",
            done.unfinished
        );
    }
    println!(
        "Copy both files (.vmsnap and .json) off that host, and check the copy with `vtopctl meta \
         backup verify`. There is no tested way to restore one yet."
    );
    Ok(())
}

/// What the JSON file beside a backup says of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Description {
    Agrees,
    Missing,
    /// In the format of a later release, so not compared.
    Newer,
}

fn verify(file: &Path, json: bool) -> Result<(), String> {
    match is_regular(file) {
        Ok(true) => {}
        Ok(false) => return Err(format!("{} is not a regular file", file.display())),
        Err(error) => return Err(format!("{}: {error}", file.display())),
    }
    let held = read_backup(&Env::real(), file).map_err(|error| match error {
        MetaStoreError::NewerFormat { .. } | MetaStoreError::UnsupportedVersion { .. } => format!(
            "{error}. The file is not checked. Use the vtopctl of the release that wrote it"
        ),
        error => format!("this file is not a whole backup: {error}"),
    })?;
    let description = compare_description(&description_of(file), &held)?;
    if json {
        return print_json(&contents_json(file, &held, description));
    }
    print_contents(file, &held, description);
    Ok(())
}

/// Not a pipe or a device: reading one can have no end.
fn is_regular(path: &Path) -> std::io::Result<bool> {
    Ok(std::fs::metadata(path)?.is_file())
}

/// Far more than a description has: it lists the metadata nodes and nothing
/// else that grows.
const MAX_DESCRIPTION_BYTES: u64 = 1 << 20;

fn read_description(path: &Path) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    if !is_regular(path)? {
        return Err(std::io::Error::other("it is not a regular file"));
    }
    let mut text = Vec::new();
    std::fs::File::open(path)?
        .take(MAX_DESCRIPTION_BYTES + 1)
        .read_to_end(&mut text)?;
    if text.len() as u64 > MAX_DESCRIPTION_BYTES {
        return Err(std::io::Error::other(format!(
            "it has more than {MAX_DESCRIPTION_BYTES} bytes, and no description has"
        )));
    }
    Ok(text)
}

/// Whether the description at `path` is the one of `held`: all in it that the
/// snapshot says too. The name of the file is not compared, since a copy can
/// have another one.
fn compare_description(path: &Path, held: &BackupContents) -> Result<Description, String> {
    let text = match read_description(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Description::Missing);
        }
        Err(error) => {
            return Err(format!(
                "the snapshot is whole, but the description beside it cannot be read: {}: {error}",
                path.display()
            ));
        }
    };
    let wrong = |why: String| {
        format!(
            "the snapshot is whole, but the description beside it does not belong to it: {}: {why}",
            path.display()
        )
    };
    let said: serde_json::Value =
        serde_json::from_slice(&text).map_err(|error| wrong(error.to_string()))?;
    if said["kind"] != BACKUP_DESCRIPTION_KIND {
        return Err(wrong(format!("`kind` is {}", said["kind"])));
    }
    let format = said["format"]
        .as_u64()
        .ok_or_else(|| wrong("it has no `format`".to_owned()))?;
    if format > u64::from(BACKUP_DESCRIPTION_VERSION) {
        return Ok(Description::Newer);
    }
    for (name, is) in [
        ("bytes", serde_json::json!(held.bytes)),
        ("blake3", serde_json::json!(hex(&held.blake3))),
        ("cluster_id", serde_json::json!(held.cluster_id)),
        ("last_index", serde_json::json!(held.last_index)),
        ("last_term", serde_json::json!(held.last_term)),
        (
            "feature_level",
            serde_json::json!(held.summary.feature_level),
        ),
        ("records", serde_json::json!(held.summary.records)),
        ("ranges", serde_json::json!(held.summary.ranges)),
        ("voters", serde_json::json!(voters(held))),
        ("outgoing_voters", serde_json::json!(outgoing_voters(held))),
        ("learners", serde_json::json!(learners(held))),
    ] {
        if said[name] != is {
            return Err(wrong(format!(
                "`{name}` is {}, and the snapshot has {is}",
                said[name]
            )));
        }
    }
    Ok(Description::Agrees)
}

fn contents_json(
    file: &Path,
    held: &BackupContents,
    description: Description,
) -> serde_json::Value {
    serde_json::json!({
        "file": file,
        "bytes": held.bytes,
        "blake3": hex(&held.blake3),
        "description": match description {
            Description::Agrees => "agrees",
            Description::Missing => "missing",
            Description::Newer => "newer_format",
        },
        "cluster_id": held.cluster_id,
        "last_index": held.last_index,
        "last_term": held.last_term,
        "feature_level": held.summary.feature_level,
        "records": held.summary.records,
        "ranges": held.summary.ranges,
        "voters": voters(held),
        "outgoing_voters": outgoing_voters(held),
        "learners": learners(held),
    })
}

fn print_contents(file: &Path, held: &BackupContents, description: Description) {
    println!("{}: whole", file.display());
    println!(
        "size:    {} bytes, BLAKE3 {}",
        held.bytes,
        hex(&held.blake3)
    );
    println!("cluster: {}", held.cluster_id);
    println!(
        "state:   index {}, term {}, feature level {}, {} record(s), {} range(s)",
        held.last_index,
        held.last_term,
        held.summary.feature_level,
        held.summary.records,
        held.summary.ranges
    );
    println!("voters:  {}", join(voters(held)));
    if held.membership.joint_outgoing.is_some() {
        println!(
            "         {} too, until the membership change that runs is done",
            join(outgoing_voters(held))
        );
    }
    if !held.membership.learners.is_empty() {
        println!("learners: {}", join(learners(held)));
    }
    match description {
        Description::Agrees => {}
        Description::Missing => println!(
            "note: there is no description ({}) beside it",
            description_of(file).display()
        ),
        Description::Newer => {
            println!("note: the description beside it is of a later release and was not compared")
        }
    }
}

fn print_json(report: &serde_json::Value) -> Result<(), String> {
    let text = crate::report::pretty(report).map_err(|error| error.to_string())?;
    println!("{text}");
    Ok(())
}

fn voters(held: &BackupContents) -> Vec<u64> {
    held.membership.voters.iter().map(|id| id.0).collect()
}

fn outgoing_voters(held: &BackupContents) -> Vec<u64> {
    let outgoing = held.membership.joint_outgoing.iter().flatten();
    outgoing.map(|id| id.0).collect()
}

fn learners(held: &BackupContents) -> Vec<u64> {
    let learners = held.membership.learners.iter();
    learners.map(|(id, _)| id.0).collect()
}

fn join(ids: Vec<u64>) -> String {
    let ids: Vec<_> = ids.iter().map(u64::to_string).collect();
    ids.join(", ")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}
