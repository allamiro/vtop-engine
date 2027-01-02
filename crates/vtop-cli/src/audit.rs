//! The engine's audit records (#694), and `vtopctl audit`.
//!
//! The record and its sinks live in `vtop_observe::audit`; the table in
//! `vtop_state::audit`. What is here is the engine's use of them:
//!
//! * the ledger commands (`prune-ledger`, `replay`, `migrate`) write an
//!   `attempt` record to every sink before they act and refuse to act when
//!   it cannot be written ([`LedgerAudit`]), then a terminal record naming
//!   the attempt;
//! * the cluster and node clients (`vtopctl meta`, `vtopctl node`) write the
//!   client's record of what they asked ([`client_record`]);
//! * `vtopctl audit list` and `vtopctl audit verify` read the records back.

use std::io::BufRead as _;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use vtop_core::errors::VtopError;
use vtop_core::manifest::ManifestKeyring;
use vtop_core::secret_file::{self, Override, SecretFile, SecretFileKind, SecretPolicy};
use vtop_observe::audit::{
    self as audit, Action, Actor, AuditEvent, Outcome, ReadRecord, Sink, Stage, Target, LOG_ENV,
};
use vtop_observe::one_line::OneLine;
use vtop_state::{AuditInsert, StateStore};

/// Open the audit file `VTOP_AUDIT_LOG` names, if any. A set but unwritable
/// path is a startup error naming it, and so is an existing file other users
/// can write, or read beyond its group (#733; group read is the log
/// shipper's way in and is accepted). `policy` is the engine's
/// ([`vtop_core::config::VtopConfig::secret_policy`]), or the strict default
/// for a command with no engine config.
pub fn init_sink(policy: &SecretPolicy) -> Result<(), VtopError> {
    let accepted = match audit_file_from_env() {
        Some(file) => secret_file::inspect(&file, policy)
            .map_err(|refused| VtopError::Config(refused.to_string()))?,
        None => None,
    };
    audit::init_file_sink_from_env().map_err(|e| VtopError::Config(e.to_string()))?;
    // Announced once the file is open, so the record of accepting the audit
    // file is in the audit file.
    if let Some(accepted) = accepted {
        secret_file::announce(&accepted);
    }
    Ok(())
}

/// The file `VTOP_AUDIT_LOG` names, as a file to check, when it names one.
pub fn audit_file_from_env() -> Option<SecretFile> {
    std::env::var_os(LOG_ENV)
        .filter(|value| !value.is_empty())
        .map(|path| {
            SecretFile::new(
                SecretFileKind::AuditLog,
                format!("the audit file ({LOG_ENV})"),
                PathBuf::from(path),
            )
        })
}

/// The audit record of a file accepted under
/// `security.allow_loose_secret_permissions` (#733), installed as
/// [`secret_file::set_override_hook`] before any file is read. Its target is
/// the file; its parameters what the file holds, its mode and who can read
/// it, never its contents.
pub fn record_secret_override(accepted: &Override) {
    let mut event = AuditEvent::new(
        Action::SecurityOverride,
        Stage::Local,
        Actor::local(),
        Target::new("file", Some(accepted.file.path.display().to_string())),
        Outcome::Success,
    )
    .param("file_kind", accepted.file.kind.as_str())
    .param("mode", accepted.mode_text())
    .param("exposed_to", accepted.exposure.as_str())
    .param("setting", secret_file::OVERRIDE_SETTING)
    .request_id(uuid::Uuid::new_v4());
    if let Some(engine) = &accepted.engine {
        event = event.engine(engine);
    }
    record_best_effort(&event);
}

/// Count audit records in the engine's registry.
pub fn bind_counters(metrics: &vtop_core::telemetry::Metrics) {
    audit::set_counters(
        metrics.audit_events_total.clone(),
        metrics.audit_write_failures_total.clone(),
    );
}

/// The records of one ledger command: the log stream and the audit file
/// through `vtop_observe::audit`, and the state store's `audit_events` table
/// when a store is given. The chain is keyed with the keyring's signing key
/// (#685) when one is configured.
pub struct LedgerAudit {
    /// The command as the operator typed it, for messages.
    pub command: &'static str,
    pub keyring: ManifestKeyring,
}

impl LedgerAudit {
    /// Write `attempt` to every sink before the command acts. Any sink that
    /// cannot take it refuses the command: `Err` says so, nothing was run,
    /// and a `refused` record goes to whichever sinks still work.
    pub async fn attempt(
        &self,
        store: Option<&dyn StateStore>,
        attempt: &AuditEvent,
    ) -> Result<(), VtopError> {
        let failure = match self.write(store, attempt).await {
            Ok(()) => return Ok(()),
            Err(failure) => failure,
        };
        let refused = attempt.terminal(Outcome::Refused).reason(format!(
            "the attempt record could not be written: {failure}"
        ));
        // Best effort: the sink that failed may fail again.
        let _ = self.write(store, &refused).await;
        Err(VtopError::Other(format!(
            "could not record the audit attempt ({failure}); {} was not run and the ledger was \
             not changed. Fix the audit sink that failed (the state store's audit_events \
             table: run `vtopctl migrate` on PostgreSQL and check the runtime role's grants; \
             or the file {LOG_ENV} names) and run it again",
            self.command
        )))
    }

    /// Write the command's terminal record. `Err` means the command ran and
    /// its outcome could not be recorded in every sink.
    pub async fn finish(
        &self,
        store: Option<&dyn StateStore>,
        terminal: &AuditEvent,
    ) -> Result<(), VtopError> {
        self.write(store, terminal).await.map_err(|failure| {
            VtopError::Other(format!(
                "{} ran, but its outcome record {} could not be written ({failure}); the \
                 attempt record holds what was asked, and unless it says otherwise above, the \
                 log stream (target {}) holds the outcome. Fix the audit sink that failed",
                self.command,
                terminal.audit_id,
                audit::TARGET
            ))
        })
    }

    /// Append a record already written to the log and the file to the
    /// ledger's table as well: `migrate`'s attempt, once the table exists.
    pub async fn append_to_ledger(
        &self,
        store: &dyn StateStore,
        event: &AuditEvent,
    ) -> Result<(), VtopError> {
        // With the trace's ids, as the log and the file have it.
        let record = event.clone().in_current_span().to_json();
        let row = AuditInsert::from_record(&record).map_err(VtopError::Other)?;
        store
            .append_audit(&row, &self.keyring)
            .await
            .map(|_| ())
            .map_err(|e| {
                audit::count_failure(Sink::Ledger);
                VtopError::Other(format!(
                    "{} ran, but its record {} could not be written to the state store's \
                     audit_events table ({e}); look for it in the log stream (target {})",
                    self.command,
                    event.audit_id,
                    audit::TARGET
                ))
            })
    }

    async fn write(
        &self,
        store: Option<&dyn StateStore>,
        event: &AuditEvent,
    ) -> Result<(), String> {
        let recorded = audit::record(event);
        let json = match &recorded {
            Ok(recorded) => recorded.json.clone(),
            Err(_) => event.to_json(),
        };
        let ledger = match store {
            None => Ok(()),
            Some(store) => {
                let row = AuditInsert::from_record(&json).map_err(|e| e.to_string())?;
                store
                    .append_audit(&row, &self.keyring)
                    .await
                    .map(|_| ())
                    .map_err(|e| {
                        audit::count_failure(Sink::Ledger);
                        tracing::error!(
                            target: "vtop::audit",
                            audit_sink_error = true,
                            audit_id = %event.audit_id,
                            action = event.action.as_str(),
                            error = %e,
                            "the audit record could not be written to the state store's \
                             audit_events table; look for it in the log stream"
                        );
                        format!("state store audit_events: {e}")
                    })
            }
        };
        match (recorded, ledger) {
            (Ok(_), Ok(())) => Ok(()),
            // There is no audit file, and the table has it: it is not lost.
            (Err(audit::AuditError::Lost { .. }), Ok(())) if store.is_some() => Ok(()),
            (Err(file), Ok(())) => Err(file.to_string()),
            (Ok(_), Err(ledger)) => Err(ledger),
            (Err(file), Err(ledger)) => Err(format!("{file}; {ledger}")),
        }
    }
}

/// A local ledger command's attempt record.
pub fn ledger_attempt(action: Action, target: Target, engine: &str) -> AuditEvent {
    AuditEvent::new(
        action,
        Stage::Local,
        Actor::local(),
        target,
        Outcome::Attempt,
    )
    .engine(engine)
    .request_id(uuid::Uuid::new_v4())
}

/// Write a record to the log stream and the audit file. A file that cannot
/// take it is reported on stderr (and counted by the sink); the caller's
/// command is not one that is refused for it.
pub fn record_best_effort(event: &AuditEvent) {
    if let Err(error) = audit::record(event) {
        // Also in a running engine, so never a line that can panic.
        vtop_meta::stderr_line!("warning: {error}");
    }
}

fn action_of(action: vtop_meta::audit::AuditAction) -> Action {
    use vtop_meta::audit::AuditAction;
    match action {
        AuditAction::ClusterInit => Action::ClusterInit,
        AuditAction::ClusterMembership => Action::ClusterMembership,
        AuditAction::ClusterEnableFeatures => Action::ClusterEnableFeatures,
        AuditAction::ClusterCreateTopic => Action::ClusterCreateTopic,
        AuditAction::ClusterPropose => Action::ClusterPropose,
        AuditAction::PromotionAttest => Action::PromotionAttest,
        AuditAction::ClusterBackup => Action::ClusterBackup,
        AuditAction::AuditGap => Action::AuditGap,
    }
}

/// The client's record of a metadata command it sent (`vtopctl meta`,
/// `vtopctl node promote-unproven`, `vtopctl tier`): the local actor, what
/// was asked, and what came back. `None` for a command that is not audited.
pub fn client_record(command: &vtop_meta::MetadataCommand, outcome: Outcome) -> Option<AuditEvent> {
    let described = vtop_meta::audit::command_audit(command)?;
    let action = action_of(described.action);
    let mut event = AuditEvent::new(
        action,
        Stage::Client,
        Actor::local(),
        Target::new(described.target_kind, described.target_id),
        outcome,
    )
    .request_id(command.envelope().request_id)
    .param("command", described.command);
    for (name, value) in described.params {
        if action.params().contains(&name) {
            event = event.param(name, value);
        }
    }
    Some(event)
}

/// The record `vtopctl meta audit-tail` exports for one entry of the tail of
/// attributed commands (#706): `audit_version` 1, `stage: applied`, the node
/// that served the read as the actor (`source: raft`), and who asked as the
/// applied records name it (`requested_by`, `requested_from`,
/// `vouched_by`), so `vtopctl audit list --file` reads it and `--actor`
/// finds it beside the applied records of the same command.
///
/// The tail keeps no parameters, only the command's kind: the target is the
/// cluster, and the applied records with the same `request_id` and
/// `log_index` carry the rest. The time is the entry's own `issued_at_ms`
/// when the proposer stamped one, else the leader's clock when it wrapped
/// the command; never the time of the export.
///
/// A membership intent (feature level 10) is exported as
/// `cluster.membership`, command `MembershipIntent`, with its `operation`,
/// as a success: who asked was recorded. Whether the change committed is
/// the membership entry's applied record to say, and the endpoint's record
/// names both log indexes.
///
/// `None` for a command kind (or a membership operation) this build does
/// not know: a newer release's, whose action it cannot name, so it is left
/// out rather than guessed at (review of #996).
pub fn tail_event(
    apply_index: u64,
    entry: &vtop_meta::AuditEntryRecord,
    served_by: u64,
) -> Option<AuditEvent> {
    let (action, command, operation) = match entry.subject {
        vtop_meta::AuditSubject::Command { kind } => {
            let (action, command) = vtop_meta::audit::tail_subject(kind)?;
            (action, command, None)
        }
        vtop_meta::AuditSubject::MembershipIntent { operation } => {
            let (action, command, operation) = vtop_meta::audit::tail_intent(operation)?;
            (action, command, Some(operation))
        }
    };
    let action = action_of(action);
    let outcome = match entry.outcome {
        vtop_meta::AttributedOutcome::Applied | vtop_meta::AttributedOutcome::Recorded => {
            Outcome::Success
        }
        vtop_meta::AttributedOutcome::Rejected { .. } => Outcome::Failure,
    };
    let node = format!("meta-{served_by}");
    let mut event = AuditEvent::new(
        action,
        Stage::Applied,
        Actor::replica(&node),
        Target::new("cluster", None),
        outcome,
    )
    .engine(&node)
    .request_id(entry.request_id)
    .log_index(apply_index)
    .param("command", command);
    if let Some(operation) = operation {
        event = event.param("operation", operation);
    }
    for (name, value) in vtop_meta::audit::attribution_params(&entry.attribution) {
        event = event.param(name, value);
    }
    if let vtop_meta::AttributedOutcome::Rejected { error_kind } = entry.outcome {
        event = event.reason(format!(
            "the state machine rejected it at log index {apply_index} ({})",
            vtop_meta::command::error_kind_name(error_kind)
                .map(str::to_owned)
                .unwrap_or_else(|| format!("error kind {error_kind}"))
        ));
    }
    let at = if entry.issued_at_ms > 0 {
        entry.issued_at_ms
    } else {
        entry.attribution.recorded_at_ms
    };
    if at > 0 {
        event = event.time_ms(at);
    }
    Some(event)
}

/// The client's record of a bootstrap or membership request.
pub fn membership_record(
    action: Action,
    params: &[(&str, String)],
    outcome: Outcome,
) -> AuditEvent {
    let mut event = AuditEvent::new(
        action,
        Stage::Client,
        Actor::local(),
        Target::new("cluster", None),
        outcome,
    );
    for (name, value) in params {
        event = event.param(name, value);
    }
    event
}

// ---- vtopctl audit ----------------------------------------------------------

#[derive(Subcommand, Debug)]
pub enum AuditCommand {
    /// List audit records, oldest first: from the state store's
    /// audit_events table (--config), or from an audit file an engine or a
    /// node wrote (--file, the JSONL file VTOP_AUDIT_LOG names). A record
    /// from a newer release is printed raw with a warning, never dropped.
    List(ListArgs),
    /// Recompute the audit table's hash chain (--config). An edited,
    /// deleted or reordered row breaks it; rows keyed with the manifest MAC
    /// key need that key configured. Prints the row count and the last
    /// link: keep them elsewhere to detect rows removed from the end, which
    /// no chain can show. Exits non-zero on any break.
    Verify {
        #[arg(long)]
        config: PathBuf,
    },
}

#[derive(Args, Debug)]
#[command(group(clap::ArgGroup::new("source").required(true).args(["config", "file"])))]
pub struct ListArgs {
    /// Read the state store's audit_events table.
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Read a JSONL audit file.
    #[arg(long)]
    pub file: Option<PathBuf>,
    /// Records at or after this time (RFC 3339).
    #[arg(long, value_parser = rfc3339)]
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    /// Records at or before this time (RFC 3339).
    #[arg(long, value_parser = rfc3339)]
    pub until: Option<chrono::DateTime<chrono::Utc>>,
    /// Records whose actor has this name, uid, or sudo user.
    #[arg(long)]
    pub actor: Option<String>,
    /// Records of this action (for example ledger.prune).
    #[arg(long)]
    pub action: Option<String>,
    /// Records whose target has this id or kind.
    #[arg(long)]
    pub target: Option<String>,
    /// Records with this outcome (attempt, success, failure, refused).
    #[arg(long)]
    pub outcome: Option<String>,
    /// Print at most this many records: the newest that match.
    #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u64).range(1..))]
    pub limit: u64,
}

fn rfc3339(value: &str) -> Result<chrono::DateTime<chrono::Utc>, String> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|t| t.with_timezone(&chrono::Utc))
        .map_err(|e| format!("not an RFC 3339 time ({e}); for example 2026-11-14T09:00:00Z"))
}

impl ListArgs {
    fn matches(&self, raw: &serde_json::Value) -> bool {
        let text = |path: &[&str]| -> Option<String> {
            let mut at = raw;
            for key in path {
                at = at.get(*key)?;
            }
            match at {
                serde_json::Value::String(s) => Some(s.clone()),
                serde_json::Value::Number(n) => Some(n.to_string()),
                _ => None,
            }
        };
        if let Some(action) = &self.action {
            if text(&["action"]).as_deref() != Some(action) {
                return false;
            }
        }
        if let Some(outcome) = &self.outcome {
            if text(&["outcome"]).as_deref() != Some(outcome) {
                return false;
            }
        }
        if let Some(actor) = &self.actor {
            // Who asked, as an applied record or an exported tail entry names
            // it (#706): `certificate:ops-alice` matches as written and as
            // `ops-alice`, so one filter finds the edge record and the
            // replicas' records of the same command.
            let requested_by = text(&["params", "requested_by"]);
            let requested_name = requested_by
                .as_deref()
                .and_then(|value| value.split_once(':'))
                .map(|(_, name)| name.to_owned());
            let names = [
                text(&["actor", "name"]),
                text(&["actor", "uid"]),
                text(&["actor", "sudo_user"]),
                requested_by,
                requested_name,
            ];
            if !names.iter().any(|n| n.as_deref() == Some(actor)) {
                return false;
            }
        }
        if let Some(target) = &self.target {
            let ids = [text(&["target", "id"]), text(&["target", "kind"])];
            if !ids.iter().any(|n| n.as_deref() == Some(target)) {
                return false;
            }
        }
        if self.since.is_some() || self.until.is_some() {
            let Some(time) = text(&["time"])
                .and_then(|t| chrono::DateTime::parse_from_rfc3339(&t).ok())
                .map(|t| t.with_timezone(&chrono::Utc))
            else {
                return false;
            };
            if self.since.is_some_and(|since| time < since)
                || self.until.is_some_and(|until| time > until)
            {
                return false;
            }
        }
        true
    }
}

/// `vtopctl audit`. Returns the exit code.
pub async fn run(command: AuditCommand, json: bool) -> i32 {
    match run_inner(command, json).await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

async fn run_inner(command: AuditCommand, json: bool) -> Result<i32, VtopError> {
    match command {
        AuditCommand::List(args) => {
            let lines = match (&args.config, &args.file) {
                (Some(config), _) => {
                    let (store, _) = open_store(config, false).await?;
                    all_rows(store.as_ref())
                        .await?
                        .into_iter()
                        .map(|row| row.record)
                        .collect()
                }
                (None, Some(file)) => read_file(file)?,
                (None, None) => unreachable!("clap requires --config or --file"),
            };
            print_records(&args, &lines, json, &mut std::io::stdout().lock());
            Ok(0)
        }
        AuditCommand::Verify { config } => {
            let (store, key) = open_store(&config, true).await?;
            let rows = all_rows(store.as_ref()).await?;
            let report = vtop_state::verify_chain(&rows, &key);
            if json {
                println!(
                    "{}",
                    crate::report::report_json!({
                        "passed": report.passed(),
                        "rows": report.rows,
                        "keyed_rows": report.keyed_rows,
                        "last_seq": report.last_seq,
                        "last_hash": report.last_hash,
                        "problems": report.problems,
                        "unverifiable_rows": report.unverifiable_rows,
                        "unverifiable": report.unverifiable,
                    })
                );
            } else {
                println!(
                    "audit chain: {} row(s), {} keyed; last row {} link {}",
                    report.rows,
                    report.keyed_rows,
                    report
                        .last_seq
                        .map_or_else(|| "-".to_owned(), |s| s.to_string()),
                    report.last_hash.as_deref().unwrap_or("-")
                );
                for problem in &report.problems {
                    println!("BROKEN: {problem}");
                }
                if report.unverifiable_rows > 0 {
                    println!(
                        "NOT CHECKED: the MACs of {} keyed row(s) cannot be checked here (their \
                         links to the rows around them were): {}",
                        report.unverifiable_rows,
                        report.unverifiable.join("; ")
                    );
                }
                println!(
                    "{}",
                    if report.passed() {
                        "verdict: PASSED (keep the row count and last link elsewhere: a chain \
                         cannot show rows removed from its end)"
                    } else {
                        "verdict: FAILED"
                    }
                );
            }
            Ok(i32::from(!report.passed()))
        }
    }
}

/// The state store a config names, and, for `audit verify`, its keyring.
/// `audit list` reads without the key (review of #705): reading the trail
/// must not need the secret that keys it. `audit verify` needs a ledger that
/// is there: the chain of a new one has no row, and passes.
async fn open_store(
    config: &Path,
    to_verify: bool,
) -> Result<(Box<dyn StateStore>, ManifestKeyring), VtopError> {
    let cfg = vtop_core::config::VtopConfig::from_path(config)?;
    cfg.validate()?;
    // Before any file is read: a key, secret or ledger file accepted under
    // the override is recorded in the audit file as well as the log (#733).
    init_sink(&cfg.secret_policy())?;
    let keyring = if to_verify {
        cfg.resolve_manifest_keyring()?
    } else {
        ManifestKeyring::default()
    };
    let state_store = cfg.resolve_state_store()?;
    if to_verify {
        crate::engine::require_ledger_file(&state_store)?;
    }
    let store = crate::engine::connect_configured_store(&cfg, &state_store).await?;
    Ok((store, keyring))
}

/// The keyring a ledger command keys its audit rows with, its error saying
/// why the command needs it.
pub fn ledger_keyring(
    cfg: &vtop_core::config::VtopConfig,
    command: &str,
) -> Result<ManifestKeyring, VtopError> {
    cfg.resolve_manifest_keyring().map_err(|e| {
        VtopError::Config(format!(
            "{command} keys its audit records with the configured manifest MAC key (#694), \
             and it cannot be resolved: {e}. Nothing was run. Give this command the same key \
             environment as the engine"
        ))
    })
}

async fn all_rows(store: &dyn StateStore) -> Result<Vec<vtop_state::AuditRow>, VtopError> {
    let mut rows = Vec::new();
    let mut after = 0;
    loop {
        let page = store.list_audit(after, 1000).await?;
        let Some(last) = page.last() else { break };
        after = last.seq;
        rows.extend(page);
    }
    Ok(rows)
}

/// The non-empty lines of an audit file.
///
/// A line that is not UTF-8 is reported and skipped, as a line that is not
/// JSON is: an append cut by a crash inside a multibyte character leaves
/// such a fragment, and the sink keeps it and starts the next record on a
/// line of its own rather than cutting a shared file at open. Failing the
/// whole read on it hid every record after it (review of #767).
fn read_file(path: &Path) -> Result<Vec<String>, VtopError> {
    let file = std::fs::File::open(path)
        .map_err(|e| VtopError::Other(format!("read {}: {e}", path.display())))?;
    let mut lines = Vec::new();
    for (number, line) in std::io::BufReader::new(file).split(b'\n').enumerate() {
        let line = line.map_err(|e| VtopError::Other(format!("read {}: {e}", path.display())))?;
        match String::from_utf8(line) {
            Ok(line) if line.trim().is_empty() => {}
            Ok(line) => lines.push(line),
            Err(error) => eprintln!(
                "warning: line {} of {} is not UTF-8 ({}), as a write cut part-way by a \
                 crash leaves it; skipped. The records after it are listed",
                number + 1,
                path.display(),
                error.utf8_error()
            ),
        }
    }
    Ok(lines)
}

/// Print the newest `args.limit` records that match, oldest first. A
/// record this build cannot fully read is printed raw, with a warning on
/// stderr naming why; a line that is not JSON at all is reported and
/// skipped, never silently.
///
/// A line the reader keeps as text although it is JSON (one holding
/// [`audit::RESERVED_JSON_KEY`], #1003) is printed as stored, like a record
/// from a newer release: it is readable, and printing the stored line never
/// writes it back through serde_json. Skipping it as "not JSON" hid it from
/// both outputs (review of #1004).
pub fn print_records(args: &ListArgs, lines: &[String], json: bool, out: &mut dyn std::io::Write) {
    let mut matched = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        match audit::read_record(line) {
            ReadRecord::Malformed { line: kept, error } => {
                match serde_json::from_str::<serde_json::Value>(&kept) {
                    Ok(raw) => {
                        if args.matches(&raw) {
                            matched.push((line, None, Some(error)));
                        }
                    }
                    Err(_) => eprintln!(
                        "warning: record {} is not JSON ({error}); skipped",
                        index + 1
                    ),
                }
            }
            ReadRecord::V1(event) => {
                let raw = serde_json::to_value(&*event).unwrap_or_default();
                if args.matches(&raw) {
                    matched.push((line, Some(event), None));
                }
            }
            ReadRecord::Unknown { raw, why } => {
                if args.matches(&raw) {
                    matched.push((line, None, Some(why)));
                }
            }
        }
    }
    let skip = matched
        .len()
        .saturating_sub(usize::try_from(args.limit).unwrap_or(usize::MAX));
    if !json {
        let _ = writeln!(
            out,
            "{:<24} {:<24} {:<9} {:<8} {:<32} {:<24} AUDIT_ID",
            "TIME", "ACTION", "OUTCOME", "STAGE", "ACTOR", "TARGET"
        );
    }
    for (line, event, why) in matched.into_iter().skip(skip) {
        if let Some(why) = why {
            eprintln!("warning: {}; printed as stored", OneLine(why));
            let _ = if json {
                writeln!(out, "{line}")
            } else {
                writeln!(out, "{}", OneLine(line))
            };
            continue;
        }
        let Some(event) = event else { continue };
        if json {
            // The record exactly as stored: the stable audit_version 1 form.
            let _ = writeln!(out, "{line}");
        } else {
            let target = match &event.target.id {
                Some(id) => format!("{}:{id}", event.target.kind),
                None => event.target.kind.clone(),
            };
            let row = format!(
                "{:<24} {:<24} {:<9} {:<8} {:<32} {:<24} {}{}",
                event.time,
                event.action.as_str(),
                event.outcome.as_str(),
                serde_json::to_value(event.stage)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_owned))
                    .unwrap_or_default(),
                actor_column(&event),
                target,
                event.audit_id,
                event
                    .reason
                    .as_deref()
                    .map(|r| format!("  ({r})"))
                    .unwrap_or_default()
            );
            // Names and reasons come from outside: one row a record.
            let _ = writeln!(out, "{}", OneLine(row));
        }
    }
}

/// Who the table names: the record's actor, and for an applied record of an
/// attributed command who asked for it (#706), first.
fn actor_column(event: &AuditEvent) -> String {
    match event.params.get("requested_by") {
        Some(requested_by) => format!("{requested_by} via {}", event.actor.describe()),
        None => event.actor.describe(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser, Debug)]
    struct Wrapper {
        #[command(flatten)]
        args: ListArgs,
    }

    fn args(extra: &[&str]) -> ListArgs {
        let mut argv = vec!["audit", "--file", "x.jsonl"];
        argv.extend_from_slice(extra);
        Wrapper::try_parse_from(argv).unwrap().args
    }

    fn fixture() -> Vec<String> {
        include_str!("../tests/fixtures/audit/audit-v1.jsonl")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn listed(args: &ListArgs, json: bool) -> String {
        let mut out = Vec::new();
        print_records(args, &fixture(), json, &mut out);
        String::from_utf8(out).unwrap()
    }

    /// A record keeps a name or a reason as it was. In the table, a line
    /// break in one does not make a second row.
    #[test]
    fn a_line_break_in_a_record_is_no_row_of_the_table() {
        let mut event = AuditEvent::new(
            Action::ClusterPropose,
            Stage::Client,
            Actor::local(),
            Target::new("file", Some("a\nTARGET".to_owned())),
            Outcome::Failure,
        )
        .reason("read \u{1b}[2Ka\nREASON");
        event.actor.name = Some("eve\nNAME".to_owned());
        event.actor.sudo_user = Some("eve\nSUDO".to_owned());
        let line = event.to_json();
        let printed = |json: bool| {
            let mut out = Vec::new();
            print_records(&args(&[]), std::slice::from_ref(&line), json, &mut out);
            String::from_utf8(out).unwrap()
        };
        let table = printed(false);
        assert_eq!(table.lines().count(), 2, "{table}");
        for escaped in [
            "a\\nTARGET",
            "eve\\nNAME",
            "eve\\nSUDO",
            "\\u{1b}[2Ka\\nREASON",
        ] {
            assert!(table.contains(escaped), "{escaped}: {table}");
        }
        assert_eq!(printed(true), format!("{line}\n"), "as stored");
    }

    /// The same for a record of a version this build cannot read, which is
    /// printed as it is stored.
    #[test]
    fn an_unreadable_record_is_one_row_of_the_table() {
        let line = "{\"audit_version\": 2,\n\"reason\": \"a\u{2028}b\"}".to_owned();
        let printed = |json: bool| {
            let mut out = Vec::new();
            print_records(&args(&[]), std::slice::from_ref(&line), json, &mut out);
            String::from_utf8(out).unwrap()
        };
        let table = printed(false);
        let row = r#"{"audit_version": 2,\n"reason": "a\u{2028}b"}"#;
        assert_eq!(table.lines().nth(1), Some(row), "{table}");
        assert_eq!(table.lines().count(), 2, "{table}");
        assert_eq!(printed(true), format!("{line}\n"), "as stored");
    }

    /// Review of #767: a crash inside a multibyte character leaves a
    /// fragment that is not UTF-8. The next run's sink puts its record on a
    /// line of its own after it, but the reader failed on the fragment and
    /// listed nothing, not even the records after it. It is reported and
    /// skipped, like a fragment that is not JSON.
    #[test]
    fn a_file_cut_inside_a_character_still_lists_every_whole_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let event = || {
            AuditEvent::new(
                Action::ClusterPropose,
                Stage::Applied,
                Actor::replica("meta-é"),
                Target::new("cluster", None),
                Outcome::Success,
            )
        };
        let sink = audit::AuditSink::default();
        sink.open_file(&path).unwrap();
        let first = sink.record(&event()).unwrap();
        drop(sink);
        // A crash part-way through the next append: cut inside the two
        // bytes of the "é" in the actor's name.
        let whole = event().to_json();
        let cut = whole.find('é').unwrap() + 1;
        {
            use std::io::Write as _;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            file.write_all(&whole.as_bytes()[..cut]).unwrap();
        }
        assert!(std::str::from_utf8(&std::fs::read(&path).unwrap()).is_err());
        // The next run reopens the file and appends.
        let sink = audit::AuditSink::default();
        sink.open_file(&path).unwrap();
        let second = sink.record(&event()).unwrap();

        let lines = read_file(&path).unwrap();
        assert_eq!(lines, vec![first.json, second.json]);
        let mut out = Vec::new();
        print_records(&args(&[]), &lines, true, &mut out);
        assert_eq!(String::from_utf8(out).unwrap().lines().count(), 2);
    }

    /// The fixture is records as v0.10.0 writes them; a later release must
    /// keep reading `audit_version` 1 (ddia-encoding-evolution rule 4).
    #[test]
    fn the_committed_version_1_records_still_read() {
        let lines = fixture();
        let v1 = lines
            .iter()
            .filter(|l| matches!(audit::read_record(l), ReadRecord::V1(_)))
            .count();
        assert_eq!(
            v1,
            lines.len() - 1,
            "every record but the newer one reads as v1"
        );
    }

    #[test]
    fn list_filters_by_action_actor_target_outcome_and_time() {
        let out = listed(&args(&["--action", "ledger.prune"]), false);
        assert_eq!(out.lines().count(), 1 + 2, "{out}");
        let out = listed(&args(&["--actor", "ops-alice"]), true);
        assert!(out.lines().all(|l| l.contains("ops-alice")), "{out}");
        assert_eq!(out.lines().count(), 2, "{out}");
        let out = listed(&args(&["--outcome", "refused"]), true);
        assert_eq!(out.lines().count(), 1, "{out}");
        let out = listed(&args(&["--target", "ledger", "--outcome", "success"]), true);
        assert_eq!(out.lines().count(), 1, "{out}");
        let out = listed(
            &args(&[
                "--since",
                "2026-11-14T10:00:00Z",
                "--until",
                "2026-11-14T10:00:01Z",
            ]),
            true,
        );
        assert_eq!(out.lines().count(), 2, "{out}");
        let out = listed(&args(&["--limit", "1"]), true);
        assert_eq!(out.lines().count(), 1);
        assert!(out.contains("audit_version\":2"), "the newest: {out}");
    }

    /// #706: the records of one attributed command - the edge record, an
    /// applied record and the tail entries `vtopctl meta audit-tail --json`
    /// exports - as this release writes them.
    fn attributed() -> Vec<String> {
        include_str!("../tests/fixtures/audit/audit-v1-attributed.jsonl")
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn tail_entry(
        request_id: &str,
        name: &str,
        peer: Option<&str>,
        issued_at_ms: i64,
        recorded_at_ms: i64,
        subject: vtop_meta::AuditSubject,
        outcome: vtop_meta::AttributedOutcome,
    ) -> vtop_meta::AuditEntryRecord {
        vtop_meta::AuditEntryRecord {
            request_id: request_id.parse().unwrap(),
            issued_at_ms,
            attribution: vtop_meta::Attribution {
                actor: vtop_meta::CommandActor::Named(name.to_owned()),
                peer: peer.map(|p| p.parse().unwrap()),
                vouched_by: 1,
                recorded_at_ms,
            },
            subject,
            subject_digest: [0x5a; 32],
            outcome,
        }
    }

    /// #706: an exported tail entry is the committed record: `audit_version`
    /// 1, `stage: applied`, the serving node as actor, who asked in the same
    /// parameters the applied records carry, and the entry's own time - the
    /// proposer's clock, else the leader's when the proposer stamped none. A
    /// rejected entry is a failure that says why. Read it back as v1.
    #[test]
    fn an_exported_tail_entry_is_the_committed_record() {
        let lines = attributed();
        let applied = tail_entry(
            "9a1f3c11-7e0b-4a51-b8ad-2b1f6c3d4e51",
            "ops-alice",
            Some("192.0.2.44"),
            1_794_657_600_000,
            1_794_657_600_250,
            vtop_meta::AuditSubject::Command { kind: 3 },
            vtop_meta::AttributedOutcome::Applied,
        );
        let rejected = tail_entry(
            "9a1f3c11-7e0b-4a51-b8ad-2b1f6c3d4e52",
            "ops-bob",
            None,
            0,
            1_794_657_900_125,
            vtop_meta::AuditSubject::Command { kind: 2 },
            vtop_meta::AttributedOutcome::Rejected { error_kind: 1 },
        );
        for (entry, apply_index, line) in [(&applied, 812, &lines[2]), (&rejected, 815, &lines[3])]
        {
            let mut event = tail_event(apply_index, entry, 1).unwrap();
            let committed: serde_json::Value = serde_json::from_str(line).unwrap();
            event.audit_id = committed["audit_id"].as_str().unwrap().to_owned();
            let exported: serde_json::Value = serde_json::from_str(&event.to_json()).unwrap();
            assert_eq!(exported, committed, "log index {apply_index}");
            assert!(matches!(
                audit::read_record(&event.to_json()),
                ReadRecord::V1(_)
            ));
        }
    }

    /// Review of #996: an entry whose command kind this build does not know
    /// is a newer release's; its action cannot be named, so it is not
    /// exported under a guessed one.
    #[test]
    fn a_tail_entry_of_an_unknown_command_kind_is_not_exported() {
        let entry = tail_entry(
            "9a1f3c11-7e0b-4a51-b8ad-2b1f6c3d4e53",
            "ops-alice",
            None,
            0,
            1_794_657_600_250,
            vtop_meta::AuditSubject::Command { kind: u16::MAX },
            vtop_meta::AttributedOutcome::Applied,
        );
        assert!(tail_event(816, &entry, 1).is_none());
    }

    /// #706, level 10: an exported tail entry of a membership intent is the
    /// intent's committed record: `cluster.membership`, command
    /// `MembershipIntent` with its operation, who asked, and a success,
    /// since what the entry records is that the leader was asked. It reads
    /// back as v1, and `--action cluster.membership` finds it beside the
    /// endpoint's record of the same request.
    #[test]
    fn an_exported_tail_entry_of_a_membership_intent_names_who_asked() {
        let entry = tail_entry(
            "9a1f3c11-7e0b-4a51-b8ad-2b1f6c3d4e54",
            "ops-alice",
            Some("192.0.2.44"),
            1_794_657_600_000,
            1_794_657_600_250,
            vtop_meta::AuditSubject::MembershipIntent { operation: 2 },
            vtop_meta::AttributedOutcome::Recorded,
        );
        let event = tail_event(817, &entry, 1).expect("a known operation is exported");
        let exported: serde_json::Value = serde_json::from_str(&event.to_json()).unwrap();
        assert_eq!(exported["action"], "cluster.membership", "{exported}");
        assert_eq!(exported["outcome"], "success", "{exported}");
        assert_eq!(exported["params"]["command"], "MembershipIntent");
        assert_eq!(exported["params"]["operation"], "change_membership");
        assert_eq!(exported["params"]["requested_by"], "certificate:ops-alice");
        assert_eq!(exported["params"]["requested_from"], "192.0.2.44");
        assert!(matches!(
            audit::read_record(&event.to_json()),
            ReadRecord::V1(_)
        ));

        // An operation this build does not know is a later level's.
        let newer = tail_entry(
            "9a1f3c11-7e0b-4a51-b8ad-2b1f6c3d4e55",
            "ops-alice",
            None,
            0,
            1_794_657_600_250,
            vtop_meta::AuditSubject::MembershipIntent { operation: 250 },
            vtop_meta::AttributedOutcome::Recorded,
        );
        assert!(tail_event(818, &newer, 1).is_none());
    }

    #[test]
    fn every_attributed_record_reads_as_version_1() {
        for line in attributed() {
            assert!(
                matches!(audit::read_record(&line), ReadRecord::V1(_)),
                "{line}"
            );
        }
    }

    /// #706: `--actor` finds who asked on every stage: the edge record names
    /// the certificate as its actor, the applied records and the exported
    /// tail as `requested_by`. The name alone matches all of them, the
    /// `requested_by` value as written the applied ones; another operator
    /// matches none of them.
    #[test]
    fn actor_finds_who_asked_on_the_edge_and_applied_records_alike() {
        let lines = attributed();
        let list = |extra: &[&str]| {
            let mut out = Vec::new();
            print_records(&args(extra), &lines, true, &mut out);
            String::from_utf8(out).unwrap()
        };
        let out = list(&["--actor", "ops-alice"]);
        assert_eq!(out.lines().count(), 3, "{out}");
        let out = list(&["--actor", "certificate:ops-alice"]);
        assert_eq!(out.lines().count(), 2, "{out}");
        assert!(out.lines().all(|l| l.contains(r#""stage":"applied""#)));
        let out = list(&["--actor", "ops-bob"]);
        assert_eq!(out.lines().count(), 1, "{out}");
        assert!(out.contains("generation mismatch"), "{out}");
        let out = list(&["--actor", "ops-carol"]);
        assert_eq!(out.lines().count(), 0, "{out}");
        // The replica that wrote an applied record still matches by name.
        let out = list(&["--actor", "meta-2"]);
        assert_eq!(out.lines().count(), 1, "{out}");
    }

    /// #706: the table names who asked before the replica that applied it,
    /// so an applied record does not read as the replica's own act.
    #[test]
    fn the_table_names_who_asked_before_the_replica() {
        let mut out = Vec::new();
        print_records(&args(&[]), &attributed(), false, &mut out);
        let out = String::from_utf8(out).unwrap();
        let applied = out
            .lines()
            .find(|l| l.contains("6f1c0a52-2a43-4d87-9b8e-1b2f5d0c7a12"))
            .unwrap();
        assert!(applied.contains("certificate:ops-alice via"), "{applied}");
        assert!(applied.contains("meta-2"), "{applied}");
        let edge = out
            .lines()
            .find(|l| l.contains("6f1c0a52-2a43-4d87-9b8e-1b2f5d0c7a11"))
            .unwrap();
        assert!(!edge.contains(" via "), "{edge}");
    }

    /// `--json` prints each record exactly as stored, so a script reads the
    /// stable schema; a newer record is printed raw, never dropped.
    #[test]
    fn json_output_is_the_stored_record_and_a_newer_one_is_kept() {
        let out = listed(&args(&[]), true);
        let lines = fixture();
        assert_eq!(
            out.lines().collect::<Vec<_>>(),
            lines.iter().map(String::as_str).collect::<Vec<_>>()
        );
        let text = listed(&args(&[]), false);
        assert!(
            text.contains(r#""audit_version":2"#),
            "a newer record is printed raw: {text}"
        );
        assert!(text.contains("ledger.prune"));
    }

    /// Review of #1004: the reader keeps a line holding serde_json's
    /// reserved raw-value key as text (`Malformed`), and the list command
    /// skipped every `Malformed` line as "not JSON", so a readable record
    /// vanished from both outputs. It is printed exactly as stored.
    #[test]
    fn a_line_holding_the_reserved_key_is_printed_as_stored() {
        let mut lines = fixture();
        // Written out by hand: serde_json would not write this key back.
        let reserved = r#"{"audit_version":1,"audit_id":"6f1c0a52-2a43-4d87-9b8e-1b2f5d0c7aff","time":"2026-11-14T12:00:00.000Z","actor":{"kind":"os","source":"os"},"action":"ledger.prune","stage":"local","target":{"kind":"ledger"},"params":{"d":"","$serde_json::private::RawValue":"c"},"outcome":"attempt"}"#.to_owned();
        assert!(serde_json::from_str::<serde_json::Value>(&reserved).is_ok());
        assert!(matches!(
            audit::read_record(&reserved),
            ReadRecord::Malformed { .. }
        ));
        lines.push(reserved.clone());
        lines.push("{not json".to_owned());
        for json in [true, false] {
            let mut out = Vec::new();
            print_records(&args(&["--limit", "1000"]), &lines, json, &mut out);
            let out = String::from_utf8(out).unwrap();
            assert!(
                out.lines().any(|l| l == reserved),
                "json={json}: the reserved-key line is printed as stored: {out}"
            );
            assert!(
                !out.contains("{not json"),
                "json={json}: a line that is not JSON is still skipped: {out}"
            );
        }
    }
}
