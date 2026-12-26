"""Take one fix out at a time and require that its tests fail for it."""
import re, subprocess, sys

LIMIT = "crates/vtop-meta/src/transport/limit.rs"
ADMIN = "crates/vtop-meta/src/transport/admin.rs"
PEER = "crates/vtop-meta/src/transport/peer.rs"
URLS = "crates/vtop-surface/src/urls.rs"
AUDIT = "crates/vtop-observe/src/audit.rs"
SERVER = "crates/vtop-observe/src/server.rs"
LOGGING = "crates/vtop-observe/src/logging.rs"
CLI_AUDIT = "crates/vtop-cli/src/audit.rs"
WRITTEN = "tokio::time::timeout(limit.idle_limit(), written).await else"
ENDPOINT = ["--test", "integration_metrics_endpoint"]
TRAIL = ["--test", "audit_trail"]

# name, crate, target, tests, file, text, text without the fix
CASES = [
    ("idle", "vtop-meta", [], "an_idle_", LIMIT, "self.idle_limit = limit;", "let _ = limit;"),
    ("answer not taken, peer", "vtop-meta", [], "takes_no_answer", PEER, WRITTEN,
     "Ok::<_, ()>(written.await) else"),
    ("answer not taken, admin", "vtop-meta", [], "takes_no_answer", ADMIN, WRITTEN,
     "Ok::<_, ()>(written.await) else"),
    ("panic of a connection", "vtop-meta", [], "panic", LIMIT,
     "if !std::thread::panicking() {", "if true {"),
    ("unread certificate", "vtop-meta", [], "a_certificate_without", ADMIN,
     "\n                .inspect_err(|error| warn_unread(address, error))", ""),
    ("unread frame", "vtop-meta", [], "what_the_admin_endpoint", ADMIN,
     "                warn_unread(address, &error);\n", ""),
    ("unread request", "vtop-meta", [], "what_the_admin_endpoint", ADMIN,
     "if let Some(peer) = caller.peer {\n            warn_unread(peer, &error);",
     "if let Some(_) = caller.peer {"),
    ("stop waits", "vtop-meta", [], "a_stop_", ADMIN,
     "let Some(_answered) = requests.begin() else", "let Some(_) = requests.begin() else"),
    ("url end", "vtop-observe", [], "otel::redact", URLS, "if !goes_on(behind) {", "if true {"),
    ("url end, upload", "vtop-upload", [], "nothing_behind", URLS,
     "if !goes_on(behind) {", "if true {"),
    ("user info", "vtop-observe", [], "otel::redact", URLS, "is_host(url) {", "true {"),
    ("key ids first", "vtop-observe", [], "a_key_id_is_removed",
     "crates/vtop-observe/src/otel/redact.rs",
     "redact_hex(&redact_key_ids(&redact_urls(message)))",
     "redact_key_ids(&redact_hex(&redact_urls(message)))"),
    ("quoted value", "vtop-observe", [], "the_value_of_a_secret_name", AUDIT,
     ".filter(|c| matches!(c, '\\'' | '\"'))", ".filter(|_| false)"),
    ("escaped space", "vtop-observe", [], "the_value_of_a_secret_name", AUDIT,
     "        if c == '\\\\' {\n            chars.next();\n        } else if c.is_whitespace()",
     "        if c.is_whitespace()"),
    ("lost line counted", "vtop-observe", [], "a_record_the_log_does_not_take", AUDIT,
     "            self.count_failure(Sink::Log);\n", ""),
    ("line of another", "vtop-observe", [], "an_ordinary_line", LOGGING,
     "    LINE_LOST.take();\n    log();", "    log();"),
    ("slots of an address", "vtop-observe", [], "address", SERVER,
     "if *count >= MAX_CONNECTIONS_PER_PEER {", "if false {"),
    ("slots of the listener", "vtop-observe", [], "a_full_listener", SERVER,
     "Semaphore::new(MAX_CONNECTIONS)", "Semaphore::new(1000)"),
    ("panic of a scrape", "vtop-observe", [], "a_scrape_that_panics", SERVER,
     "    failed_connections().inc();", ""),
    ("one line, log", "vtop-observe", [], "a_value_from_outside_stays", LOGGING,
     ".fmt_fields(crate::one_line::OneLineFields)", ""),
    ("panic of a kafka session", "vtop-kafka", [], "a_session_that_panics",
     "crates/vtop-kafka/src/refusals.rs", "self.sessions_failed.fetch_add(1,",
     "self.sessions_failed.fetch_add(0,"),
    ("one line, record", "vtop-cli", [], "a_line_break_in_a_record", CLI_AUDIT,
     "OneLine(row)", "row"),
    ("one line, unreadable record", "vtop-cli", [], "an_unreadable_record", CLI_AUDIT,
     "OneLine(line)", "line"),
    ("slots of the listener, end to end", "vtop-cli", ENDPOINT, "connection_cap_rejects", SERVER,
     "Semaphore::new(MAX_CONNECTIONS)", "Semaphore::new(1000)"),
    ("audit file refuses", "vtop-cli", TRAIL, "an_audit_file_that_takes_nothing", CLI_AUDIT,
     "(Err(audit::AuditError::Lost { .. }), Ok(())) if", "(Err(_), Ok(())) if"),
    ("table has the attempt", "vtop-cli", TRAIL, "a_dead_log_stream", CLI_AUDIT,
     "Ok(())) if store.is_some()", "Ok(())) if false"),
    ("outcome of migrate", "vtop-cli", TRAIL, "migrate_records_its_outcome",
     "crates/vtop-cli/src/commands.rs", "let recorded = audit.finish(None, &done).await;",
     "let recorded: Result<(), VtopError> = Ok(());"),
]
if sys.argv[1:] == ["--texts"]:
    counts = {c[0]: open(c[4]).read().count(c[5]) for c in CASES}
    print(counts)
    sys.exit(any(n != 1 for n in counts.values()))
bad = []
for name, crate, target, test, path, old, new in CASES:
    before = open(path).read()
    if old not in before:
        bad.append(f"{name}: the text to take out is not in {path}")
        continue
    open(path, "w").write(before.replace(old, new))
    run = subprocess.run(["cargo", "test", "--locked", "-p", crate, *(target or ["--lib"]), "--", test],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    open(path, "w").write(before)
    result = re.findall(r"^test result: .*|^test .* FAILED$", run.stdout, re.M)
    print(f"== {name}: exit {run.returncode}")
    print("\n".join(result) or run.stdout[-3000:], flush=True)
    if not any(line.startswith("test result: FAILED") for line in result):
        bad.append(f"{name}: its tests did not fail without it")
print("\n".join(bad))
sys.exit(bool(bad))
