"""A stand-in `vtopctl` for the scale harness's tests (#736): the commands and output lines the harness reads.

It is not the engine and its numbers mean nothing; it lets the harness's process handling, completion poll,
output parsing, failure paths and CSVs be tested without a Rust build. `SCALE_STUB_MODE` picks a behaviour:

    ok            every command succeeds and accounts for every file
    exit-early    `run` commits half the files and exits 3
    stall         `run` commits half the files and waits for SIGTERM
    scrub-short   `scrub` reports one batch fewer checked than committed
    audit-short   `audit-coverage` reports one source unit fewer than there are files
    no-storage    `audit-coverage --check-storage` omits the storage line
    idle-work     `process-once` reports a batch, as if the archive had left work behind
    unread        `run` and `process-once` do all of `ok`, and report on stderr a file they could not open
    version-fails `--version` exits 1
    no-postgres   `migrate` fails, as a release archive's vtopctl does

A PostgreSQL ledger is a SQLite file `<database>.db` in `SCALE_STUB_PG`, which the tests' `psql` stand-in reads
too (`fake_psql`); an S3 bucket is a directory in `SCALE_STUB_S3`.
"""

import glob
import os
import re
import signal
import sqlite3
import sys
import time

MODE = os.environ.get("SCALE_STUB_MODE", "ok")
# The engine's own line (crates/vtop-cli/src/engine.rs), as it is logged past the limit on open files.
UNREAD = (
    "2026-12-22T15:25:16Z  WARN vtop_cli::engine: source read failed; skipping this cycle source=/src/f1.log "
    "error=io error: Too many open files (os error 24)"
)


def config(path):
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    secret = re.search(r'state_store: \{file: "([^"]+)"\}', text)
    if secret:
        with open(secret.group(1), encoding="utf-8") as handle:
            db = os.path.join(os.environ["SCALE_STUB_PG"], handle.read().strip().rsplit("/", 1)[1] + ".db")
    else:
        db = re.search(r'state_store: "sqlite://([^"]+)"', text).group(1)
    if "backend: s3_native" in text:
        store = os.path.join(os.environ["SCALE_STUB_S3"], re.search(r'bucket: "([^"]+)"', text).group(1))
    else:
        store = re.search(r'local_path: "([^"]+)"', text).group(1)
    return {"db": db, "glob": re.search(r'paths: \["([^"]+)"\]', text).group(1), "store": store}


def ledger(db):
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS batches (batch_id TEXT PRIMARY KEY, source_type TEXT NOT NULL, "
        "source_name TEXT NOT NULL, state TEXT NOT NULL, progress_end_json TEXT NOT NULL)"
    )
    return conn


def run(cfg):
    # Before the first commit: the harness sends SIGTERM as soon as its poll sees every file committed, and a
    # handler installed after the commit would leave a window in which SIGTERM kills the stub (exit -15).
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(True))
    files = sorted(glob.glob(cfg["glob"]))
    if MODE in ("exit-early", "stall"):
        files = files[: len(files) // 2]
    conn = ledger(cfg["db"])
    os.makedirs(cfg["store"], exist_ok=True)
    for i, path in enumerate(files):
        size = os.path.getsize(path)
        conn.execute(
            "INSERT INTO batches VALUES (?, 'file', ?, 'source_committed', ?)",
            (f"b{i}", path, f'{{"source_type": "file", "end_byte": {size}}}'),
        )
        for suffix in (".gz", ".gz.vtopck", ".manifest.json", ".manifest.json.vtopck"):
            with open(os.path.join(cfg["store"], f"b{i}{suffix}"), "wb") as handle:
                handle.write(b"x" * 100)
    conn.commit()
    conn.close()
    if MODE == "exit-early":
        print("engine: stopped", file=sys.stderr)
        return 3
    if MODE == "unread":
        print(UNREAD, file=sys.stderr)
    while not stop:
        time.sleep(0.05)
    return 0


def rows(db):
    conn = sqlite3.connect(db)
    try:
        return conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
    finally:
        conn.close()


def main(argv):
    if argv == ["--version"]:
        if MODE == "version-fails":
            print("broken", file=sys.stderr)
            return 1
        print("vtopctl 0.0.0-stub")
        return 0
    args = list(argv)
    if args[:1] == ["--log-level"]:
        args = args[2:]
    command = args[0]
    cfg = config(args[args.index("--config") + 1])
    if command == "discover":
        print("TYPE           FORMAT   SOURCE")
        for path in sorted(glob.glob(cfg["glob"])):
            print(f"file jsonl {path}")
        return 0
    if command == "migrate":
        if MODE == "no-postgres":
            print("Error: this build has no PostgreSQL support", file=sys.stderr)
            return 1
        ledger(cfg["db"]).close()
        return 0
    if command == "run":
        return run(cfg)
    if command == "process-once":
        if MODE == "unread":
            print(UNREAD, file=sys.stderr)
        if MODE == "idle-work":
            print("b-late  state=source_committed  committed=true  records=1")
        else:
            print("no records available for source type File")
        return 0
    if command == "audit-coverage":
        units = len(glob.glob(cfg["glob"])) - (MODE == "audit-short")
        print(
            f"audited {rows(cfg['db'])} ledger row(s) and 0 digested row(s) from 0 digest file(s); "
            f"{units} source unit(s)"
        )
        for i in range(units):
            print(f"ok   file:unit-{i}: 1 committed range(s) over [0, end of file), 0 duplicated")
        if "--check-storage" in args and MODE != "no-storage":
            print("storage: every committed object and manifest is present")
        return 0
    if command == "scrub":
        n = rows(cfg["db"])
        print(
            f"scrubbed {n - (MODE == 'scrub-short')} of {n} committed batch(es) (0 ledger row(s), 0 digested "
            f"row(s) from 0 digest file(s)); mode all"
        )
        print(f"results: ok={n}")
        return 0
    print(f"unknown command {command}", file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
