//! The directory a metadata node writes its backups to (`backup_dir`), judged
//! when the node starts.
//!
//! What the paths alone show is refused before anything runs. The rest asks the
//! file system, and a mount can give no answer for hours. A voter does not wait
//! for that: it starts, and refuses backups until there is an answer.

use crate::config::MetaNodeConfig;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use vtop_meta::storage::backup::BackupDir;
use vtop_meta::OpenraftConsensus;

/// How long the start of a voter waits for the file system of the backups.
const PATIENCE: Duration = Duration::from_secs(5);

/// A warning for the operator, or why the directory must not be used.
type Found = Result<Option<String>, String>;

/// A directory for backups, as far as the start could judge it.
pub(crate) enum Judged {
    Usable(BackupDir),
    /// Nothing was heard of it yet.
    Silent(BackupDir, oneshot::Receiver<Found>),
}

impl MetaNodeConfig {
    /// Where this node writes the backups it is asked for, judged by the paths
    /// alone. [`judge`] asks the file system.
    pub fn backup_dir(&self) -> Result<Option<BackupDir>, String> {
        if self.backup_max_files == 0 {
            return Err(
                "`backup_max_files: 0` would refuse every backup; set it to at least 1, or \
                 remove it for the default"
                    .to_owned(),
            );
        }
        let Some(path) = &self.backup_dir else {
            return Ok(None);
        };
        // An answer names the file by this path, and it has to mean the same to
        // whoever reads that.
        if !path.is_absolute() {
            return Err(format!(
                "`backup_dir: {}` must be an absolute path",
                path.display()
            ));
        }
        refuse_within_each_other(path, &self.data_dirs(), without_dots)?;
        Ok(Some(BackupDir {
            path: path.clone(),
            max_files: self.backup_max_files,
        }))
    }

    /// Every `data_dir` of this process.
    fn data_dirs(&self) -> Vec<PathBuf> {
        let data_role = self.data_role_dir.iter();
        [&self.data_dir]
            .into_iter()
            .chain(data_role)
            .cloned()
            .collect()
    }
}

/// Ask the file system about the directory, for as long as a start can wait. An
/// error is a reason not to start.
pub(crate) async fn judge(config: &MetaNodeConfig) -> Result<Option<Judged>, String> {
    let Some(dir) = config.backup_dir()? else {
        return Ok(None);
    };
    let (path, data_dirs) = (dir.path.clone(), config.data_dirs());
    judge_within(PATIENCE, dir, move || look(&path, &data_dirs))
        .await
        .map(Some)
}

async fn judge_within(
    patience: Duration,
    dir: BackupDir,
    look: impl FnOnce() -> Found + Send + 'static,
) -> Result<Judged, String> {
    let (answer, mut answered) = oneshot::channel();
    // A thread of its own. The ones of the runtime are there for what the voter
    // has to do, and this one may never come back.
    std::thread::Builder::new()
        .name("backup-dir".to_owned())
        .spawn(move || {
            let _ = answer.send(look());
        })
        .map_err(|error| format!("start a thread that looks at backup_dir: {error}"))?;
    match tokio::time::timeout(patience, &mut answered).await {
        Ok(Ok(found)) => {
            warn(found?);
            Ok(Judged::Usable(dir))
        }
        Ok(Err(_)) => Err(format!(
            "could not look at backup_dir {}",
            dir.path.display()
        )),
        Err(_) => {
            warn(Some(format!(
                "backup_dir {} gave no answer within {patience:?}, as a mount does whose server \
                 is gone. The node starts without it, and `vtopctl meta backup` is refused here \
                 until it answers",
                dir.path.display()
            )));
            Ok(Judged::Silent(dir, answered))
        }
    }
}

impl Judged {
    /// Let the node that runs write its backups there, now or when the directory
    /// answers.
    pub(crate) fn hand_to(self, consensus: &Arc<OpenraftConsensus>) {
        let (dir, answered) = match self {
            Self::Usable(dir) => return consensus.set_backup_dir(dir),
            Self::Silent(dir, answered) => (dir, answered),
        };
        consensus.refuse_backups(format!(
            "its backup_dir {} does not answer since the node started. Look at that mount",
            dir.path.display()
        ));
        let node = Arc::downgrade(consensus);
        tokio::spawn(async move {
            let (Ok(found), Some(node)) = (answered.await, node.upgrade()) else {
                return;
            };
            match found {
                Ok(warning) => {
                    tracing::info!(
                        "backup_dir {} answers now, and takes backups",
                        dir.path.display()
                    );
                    warn(warning);
                    node.set_backup_dir(dir);
                }
                Err(why) => {
                    warn(Some(why.clone()));
                    node.refuse_backups(format!("{why}. Correct it and restart the node"));
                }
            }
        });
    }
}

fn warn(warning: Option<String>) {
    if let Some(warning) = warning {
        vtop_meta::stderr_line!("warning: {warning}");
    }
}

/// What only the file system knows of the directory.
fn look(backups: &Path, data_dirs: &[PathBuf]) -> Found {
    refuse_within_each_other(backups, data_dirs, resolved)?;
    Ok(warning(backups, data_dirs))
}

/// A backup that goes when the directory of a role goes is none. And whoever
/// copies the backups off the host must not take the files of a running node with
/// them: a copy of those cannot be used.
fn refuse_within_each_other(
    backups: &Path,
    data_dirs: &[PathBuf],
    real: fn(&Path) -> PathBuf,
) -> Result<(), String> {
    let there = real(backups);
    for data_dir in data_dirs {
        let data = real(data_dir);
        if there.starts_with(&data) || data.starts_with(&there) {
            return Err(format!(
                "`backup_dir` ({}) and `data_dir` ({}) must not lie within each other",
                backups.display(),
                data_dir.display()
            ));
        }
    }
    Ok(())
}

/// `path` from the root on, without `.` and `..`, and without asking the file
/// system about it.
fn without_dots(path: &Path) -> PathBuf {
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut plain = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                plain.pop();
            }
            Component::CurDir => {}
            other => plain.push(other),
        }
    }
    plain
}

/// `path` without symlinks, as far as it exists. What is not there yet can have
/// a `..`, which would hide where the path leads once it is there.
fn resolved(path: &Path) -> PathBuf {
    for existing in path.ancestors() {
        if let Ok(real) = std::fs::canonicalize(existing) {
            let rest = path.strip_prefix(existing).unwrap_or(Path::new(""));
            return without_dots(&real.join(rest));
        }
    }
    path.to_path_buf()
}

/// What an operator should know about the directory before the day a backup is
/// asked for. No reason to stop a voter.
fn warning(backups: &Path, data_dirs: &[PathBuf]) -> Option<String> {
    let found = match std::fs::metadata(backups) {
        Ok(found) if found.is_dir() => found,
        Ok(_) => {
            return Some(format!(
                "backup_dir {} is not a directory, so `vtopctl meta backup` will fail here",
                backups.display()
            ));
        }
        Err(error) => {
            return Some(format!(
                "backup_dir {} cannot be used ({error}), so `vtopctl meta backup` will fail here. \
                 The node does not create it: a directory made under the mount point of a disk \
                 that is not mounted would take the backups",
                backups.display()
            ));
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let same_disk =
            |dir: &&PathBuf| std::fs::metadata(dir).is_ok_and(|data| data.dev() == found.dev());
        if let Some(data_dir) = data_dirs.iter().find(same_disk) {
            return Some(format!(
                "backup_dir {} is on the filesystem of data_dir {}: a backup takes space that \
                 this node needs, and is lost with it. Copy each one off the host",
                backups.display(),
                data_dir.display()
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = (found, data_dirs);
    None
}

#[cfg(test)]
mod tests;
