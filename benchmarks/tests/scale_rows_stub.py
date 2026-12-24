"""A stand-in `vtopctl` for the tests of the sizing rows (#736): what rows.py starts and the lines it reads.

It is not the engine and its numbers mean nothing. `run` archives what the config's one source holds, a batch for
every `max_records` lines (a whole file is one record), looks again until SIGTERM, and keeps its place in the ledger.
A Kafka topic is the file `<topic>` of `ROWS_STUB_KAFKA`, `key|record` lines as the producer wrote them, with its
partition count in `<topic>.partitions`. `ROWS_STUB_MODE` picks a behaviour:

    ok            every command does its whole job
    killed        `run` kills itself with signal 9 before it commits anything, as the kernel does for memory
    stall         `run` commits nothing and waits
    loses         `run` records one record fewer than each batch holds
    keeps         `prune-ledger` deletes nothing, however old the rows are
    silent-prune  `prune-ledger` exits 0 and does not say what it deleted
    audit-short   `audit-coverage` reports one source unit fewer
    list-short    `list-batches` leaves one row out
"""

import glob
import json
import os
import re
import signal
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from archive_compare.producer import murmur2  # noqa: E402

MODE = os.environ.get("ROWS_STUB_MODE", "ok")
# The engine's own table (crates/vtop-state/src/sqlite_store.rs), without its indexes.
TABLE = """CREATE TABLE IF NOT EXISTS batches (batch_id TEXT PRIMARY KEY, tenant TEXT NOT NULL,
source_type TEXT NOT NULL, source_name TEXT NOT NULL, format TEXT NOT NULL, state TEXT NOT NULL,
progress_start_json TEXT NOT NULL, progress_end_json TEXT NOT NULL, object_uri TEXT, manifest_uri TEXT,
object_sha256 TEXT, manifest_sha256 TEXT, manifest_version_id TEXT, object_size_bytes INTEGER, record_count INTEGER,
error_message TEXT, owner TEXT, lease_expires_at TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
claim_gen INTEGER NOT NULL DEFAULT 0, verification_class TEXT, sealed_at TEXT)"""
GUARD = """CREATE TRIGGER IF NOT EXISTS trg_batches_insert_as_batching BEFORE INSERT ON batches
WHEN NEW.state <> 'batching' BEGIN SELECT RAISE(ABORT, 'a batch must be inserted as batching'); END"""


def settings(path):
    with open(path, encoding="utf-8") as handle:
        text = handle.read()

    def value(pattern, default=None):
        found = re.search(pattern, text)
        return found.group(1) if found else default

    kind = "kafka" if "\n  kafka:" in text else "syslog_spool" if "\n  syslog_spool:" in text else "file"
    return {
        "db": value(r'state_store: "sqlite://([^"]+)"'),
        "digests": value(r'ledger_digest_dir: "([^"]+)"'),
        "store": value(r'local_path: "([^"]+)"'),
        "max_records": int(value(r"max_records: (\d+)", 10000)),
        "kind": kind,
        "whole": "whole_file: true" in text,
        "glob": value(r'paths: \["([^"]+)"\]'),
        "topic": value(r'topic_include_regex: "\^([^$]+)\$"'),
    }


def held(cfg):
    """{source name: (lines, a function that gives the progress after n lines)} of what the source holds now."""
    out = {}
    if cfg["kind"] == "kafka":
        root = os.environ["ROWS_STUB_KAFKA"]
        with open(os.path.join(root, f"{cfg['topic']}.partitions"), encoding="ascii") as handle:
            partitions = int(handle.read())
        counts = [0] * partitions
        with open(os.path.join(root, cfg["topic"]), "rb") as handle:
            for text in handle:
                if text.endswith(b"\n"):
                    counts[(murmur2(text.split(b"|", 1)[0]) & 0x7FFFFFFF) % partitions] += 1
        for partition, count in enumerate(counts):
            name = f"{cfg['topic']}/{partition}"
            out[name] = (count, lambda n, p=partition: {"partition": p, "end_offset": n - 1})
        return out
    for path in glob.glob(cfg["glob"]):
        with open(path, "rb") as handle:
            data = handle.read()
        whole = {"path": path, "inode": os.stat(path).st_ino, "start_byte": 0}
        if cfg["whole"]:
            out[path] = (1, lambda n, w=whole, d=data: {**w, "end_byte": len(d) * n})
        else:
            size = data.index(b"\n") + 1
            out[path] = (len(data) // size, lambda n, w=whole, s=size: {**w, "end_byte": s * n})
    return out


def run(cfg):
    stop = []
    signal.signal(signal.SIGTERM, lambda *_: stop.append(True))
    if MODE == "killed":
        os.kill(os.getpid(), signal.SIGKILL)
    conn = sqlite3.connect(cfg["db"], timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(TABLE)
    conn.execute(GUARD)
    conn.execute("CREATE TABLE IF NOT EXISTS place (name TEXT PRIMARY KEY, lines INTEGER)")
    os.makedirs(cfg["store"], exist_ok=True)
    place = dict(conn.execute("SELECT name, lines FROM place"))
    while not stop:
        for name, (lines, progress) in held(cfg).items() if MODE != "stall" else ():
            at = place.get(name, 0)
            while at < lines:
                took = min(cfg["max_records"], lines - at)
                batch = f"b-{abs(hash(name)) % 10**9}-{at}-{time.time_ns()}"
                end = json.dumps(progress(at + took), separators=(",", ":"))
                row = {
                    "batch_id": batch, "tenant": "t", "source_type": cfg["kind"], "source_name": name,
                    "format": "jsonl", "state": "batching", "progress_start_json": end,
                    "progress_end_json": end, "object_uri": f"file:///{batch}.gz",
                    "record_count": took - (MODE == "loses"), "created_at": str(time.time_ns()), "updated_at": "now",
                }  # fmt: skip
                marks = ", ".join("?" * len(row))
                conn.execute(f"INSERT INTO batches ({', '.join(row)}) VALUES ({marks})", list(row.values()))
                conn.execute("UPDATE batches SET state = 'source_committed' WHERE batch_id = ?", (batch,))
                with open(os.path.join(cfg["store"], f"{batch}.gz"), "wb") as handle:
                    handle.write(b"x" * 100)
                at += took
            place[name] = at
            conn.execute("INSERT OR REPLACE INTO place VALUES (?, ?)", (name, at))
        conn.commit()
        time.sleep(0.02)
    conn.close()
    return 0


def prune(cfg, args):
    if MODE == "silent-prune":
        return 0
    conn = sqlite3.connect(cfg["db"], timeout=30)
    gone = 0
    if args[args.index("--older-than-days") + 1] == "0" and MODE != "keeps":
        newest = "SELECT rowid FROM (SELECT rowid, MAX(rowid) FROM batches GROUP BY source_name)"
        gone = conn.execute(f"DELETE FROM batches WHERE rowid NOT IN ({newest})").rowcount
        conn.commit()
    conn.close()
    os.makedirs(cfg["digests"], exist_ok=True)
    if gone:
        with open(os.path.join(cfg["digests"], f"{time.time_ns()}.json"), "w", encoding="ascii") as handle:
            handle.write("d" * gone)
    print(f"pruned {gone} committed ledger row(s); 0 kept by a rule")
    return 0


def main(argv):
    if argv == ["--version"]:
        print("vtopctl 0.0.0-stub")
        return 0
    args = argv[2:] if argv[:1] == ["--log-level"] else argv
    cfg = settings(args[args.index("--config") + 1])
    if args[0] == "run":
        return run(cfg)
    if args[0] == "prune-ledger":
        return prune(cfg, args)
    conn = sqlite3.connect(cfg["db"], timeout=30)
    rows, units = conn.execute("SELECT COUNT(*), COUNT(DISTINCT source_name) FROM batches").fetchone()
    if args[0] == "status":
        print(f"state store: ok\ntotal batches: {rows}")
    elif args[0] == "list-batches":
        for (batch,) in conn.execute("SELECT batch_id FROM batches LIMIT ?", (rows - (MODE == "list-short"),)):
            print(f"source_committed   {batch}")
    elif args[0] == "audit-coverage":
        units -= MODE == "audit-short"
        print(f"audited {rows} ledger row(s) and 0 digested row(s) from 0 digest file(s); {units} source unit(s)")
    else:
        print(f"unknown command {args[0]}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
