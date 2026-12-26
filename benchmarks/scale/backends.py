"""The ledger and the store of a scale point: SQLite or PostgreSQL, localfs or an S3-compatible server (#736).

`run.py` measures the same steps whatever is behind them. This module holds what differs: the lines of the
engine's config, how a point's own ledger and store are made and removed, how the completion poll reads the
ledger, and how both are sized afterwards. Standard library only; PostgreSQL is read through `psql`, and an S3
store is listed with a signed ListObjectsV2 request.

The servers are the caller's to start. The harness is told where they are through the environment, never on
the command line, so no password reaches a process list or the run directory:

    SCALE_POSTGRES_URL                       postgres://user:password@host:port/database; the role needs CREATEDB
    AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY the store's keys, which the engine reads as well (and
                                             AWS_SESSION_TOKEN, when they are temporary)

A PostgreSQL point gets a database of its own (created, migrated with `vtopctl migrate`, dropped afterwards);
an S3 point gets a bucket of its own, which the engine creates and the harness leaves behind.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import ipaddress
import json
import os
import secrets
import shutil
import sqlite3
import subprocess
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from typing import Any

POSTGRES_URL_ENV = "SCALE_POSTGRES_URL"
LEDGERS = ("sqlite", "postgres")
STORES = ("localfs", "s3")
S3_REGION = "us-east-1"


class BackendError(Exception):
    """A ledger or store server refused what the harness needs of it. The message names what and why."""


def is_loopback(host: str | None) -> bool:
    if not host:
        return False
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


# ------------------------------------------------------------------ SQLite


def covered_files(db: str, file_bytes: int) -> int:
    """Files the ledger shows committed to their end. 0 while the ledger does not exist or is busy."""
    if not os.path.exists(db):
        return 0
    try:
        conn = sqlite3.connect(db, timeout=10)
        try:
            row = conn.execute(
                "SELECT COUNT(*) FROM (SELECT source_name FROM batches "
                "WHERE source_type = 'file' AND state = 'source_committed' GROUP BY source_name "
                "HAVING MAX(CAST(json_extract(progress_end_json, '$.end_byte') AS INTEGER)) >= ?)",
                (file_bytes,),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error:
        return 0
    return int(row[0])


def _file_size(path: str) -> int:
    return os.path.getsize(path) if os.path.exists(path) else 0


class SqliteLedger:
    kind = "sqlite"
    # The shortest completion-poll interval: opening the file costs next to nothing.
    min_poll_seconds = 0.1

    def __init__(self, db: str):
        self.db = db

    def config(self) -> str:
        return json.dumps("sqlite://" + self.db)

    def prepare(self) -> None:
        """The engine creates the file."""

    def covered(self, file_bytes: int) -> int:
        return covered_files(self.db, file_bytes)

    def counts(self) -> tuple[int, int]:
        conn = sqlite3.connect(self.db, timeout=30)
        try:
            rows = conn.execute("SELECT COUNT(*) FROM batches").fetchone()[0]
            committed = conn.execute("SELECT COUNT(*) FROM batches WHERE state = 'source_committed'").fetchone()[0]
        finally:
            conn.close()
        return int(rows), int(committed)

    def sizes(self) -> tuple[int, int | None]:
        """(database bytes, WAL bytes)."""
        return _file_size(self.db), _file_size(self.db + "-wal")

    def remove(self) -> None:
        """It goes with the work directory."""


# ------------------------------------------------------------------ PostgreSQL

# The settings that decide what a commit costs, recorded with the run.
POSTGRES_SETTINGS = ("fsync", "synchronous_commit", "full_page_writes", "shared_buffers", "max_wal_size", "wal_level")

_PG_COVERED = (
    "SELECT COUNT(*) FROM (SELECT source_name FROM batches "
    "WHERE source_type = 'file' AND state = 'source_committed' GROUP BY source_name "
    "HAVING MAX((progress_end_json::json->>'end_byte')::bigint) >= {file_bytes}) covered"
)
_PG_COUNTS = "SELECT COUNT(*), COUNT(*) FILTER (WHERE state = 'source_committed') FROM batches"
# Every table of the ledger with its indexes and TOAST, and not pg_database_size: an empty database is already
# about 7 MB of catalogue, which would swamp the bytes a row of a small point.
_PG_SIZE = (
    "SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0) FROM pg_class c "
    "JOIN pg_namespace n ON n.oid = c.relnamespace "
    "WHERE c.relkind = 'r' AND n.nspname NOT LIKE 'pg\\_%' AND n.nspname <> 'information_schema'"
)


def psql_env(url: str, environ: dict[str, str] | None = None) -> dict[str, str]:
    """libpq's variables for `url`, so the password is in the environment and never in psql's arguments."""
    parts = urllib.parse.urlsplit(url)
    env = {k: v for k, v in (os.environ if environ is None else environ).items() if not k.startswith("PG")}
    env.update(PGHOST=parts.hostname or "", PGPORT=str(parts.port or 5432), PGCONNECT_TIMEOUT="10")
    env.update(
        PGUSER=urllib.parse.unquote(parts.username or ""),
        PGPASSWORD=urllib.parse.unquote(parts.password or ""),
        PGDATABASE=urllib.parse.unquote(parts.path.lstrip("/")),
    )
    for key, value in urllib.parse.parse_qsl(parts.query):
        if key in ("sslmode", "sslrootcert"):
            env["PG" + key.upper()] = value
    return env


def psql(url: str, sql: str, timeout: float = 600) -> list[list[str]]:
    """The rows `sql` returns, as text. BackendError with psql's own message when it fails."""
    argv = ["psql", "--no-psqlrc", "--quiet", "--tuples-only", "--no-align", "--field-separator=\t"]
    try:
        proc = subprocess.run(
            [*argv, "--set=ON_ERROR_STOP=1", "--command", sql],
            env=psql_env(url),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise BackendError(f"psql did not run ({exc})") from exc
    if proc.returncode != 0:
        raise BackendError(f"psql exited {proc.returncode}: {proc.stderr.strip()[-400:] or '(no output)'}")
    return [text.split("\t") for text in proc.stdout.splitlines() if text]


class PostgresLedger:
    kind = "postgres"
    # Each poll starts a psql process, so a small point is not polled ten times a second.
    min_poll_seconds = 0.5

    def __init__(self, server_url: str, database: str, secret_file: str):
        self.server_url = server_url
        self.database = database
        self.secret_file = secret_file
        self.url = urllib.parse.urlunsplit(urllib.parse.urlsplit(server_url)._replace(path="/" + database))

    def config(self) -> str:
        # The engine refuses a PostgreSQL URL written into its config (it holds a password): a file reference.
        return "{file: " + json.dumps(self.secret_file) + "}"

    def prepare(self) -> None:
        fd = os.open(self.secret_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(self.url + "\n")
        psql(self.server_url, f'CREATE DATABASE "{self.database}"')

    def covered(self, file_bytes: int) -> int:
        try:
            return int(psql(self.url, _PG_COVERED.format(file_bytes=int(file_bytes)))[0][0])
        except (BackendError, IndexError, ValueError):
            return 0

    def counts(self) -> tuple[int, int]:
        rows, committed = psql(self.url, _PG_COUNTS)[0]
        return int(rows), int(committed)

    def sizes(self) -> tuple[int, int | None]:
        """(tables with their indexes, None): the WAL is the server's, shared and recycled, not the ledger's."""
        return int(psql(self.url, _PG_SIZE)[0][0]), None

    def remove(self) -> None:
        psql(self.server_url, f'DROP DATABASE IF EXISTS "{self.database}" WITH (FORCE)')


def describe_postgres(url: str) -> dict[str, Any]:
    names = ", ".join(f"current_setting('{name}')" for name in ("server_version", *POSTGRES_SETTINGS))
    version, *values = psql(url, f"SELECT {names}", timeout=30)[0]
    return {
        "kind": "postgres",
        "version": version,
        "settings": dict(zip(POSTGRES_SETTINGS, values)),
        "loopback": is_loopback(urllib.parse.urlsplit(url).hostname),
    }


# ------------------------------------------------------------------ stores


def tree_size(root: str) -> tuple[int, int]:
    # Not os.walk, which lists a directory before it goes on: to 300,000 files that grew the harness by 100 MB. Nor a
    # list of the directories still to read, six for each source file: 65 MB. Only the directories from the root
    # down to this one are open.
    count = size = 0
    with os.scandir(root) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                files, stored = tree_size(entry.path)
                count, size = count + files, size + stored
            elif entry.is_file(follow_symlinks=False):
                count += 1
                size += entry.stat(follow_symlinks=False).st_size
    return count, size


class LocalStore:
    kind = "localfs"

    def __init__(self, root: str):
        self.root = root

    def config(self) -> str:
        return f"  backend: localfs\n  bucket: scale\n  local_path: {json.dumps(self.root)}\n"

    def size(self) -> tuple[int, int]:
        """(files, bytes)."""
        return tree_size(self.root)


def _quote(text: str) -> str:
    return urllib.parse.quote(text, safe="-_.~")


def sign_get(
    url: str, access_key: str, secret_key: str, region: str, now: dt.datetime, extra: dict[str, str] | None = None
) -> dict[str, str]:
    """The headers of a GET with an empty body, signed with AWS Signature Version 4 for `s3`."""
    parts = urllib.parse.urlsplit(url)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    scope = f"{stamp[:8]}/{region}/s3/aws4_request"
    empty = hashlib.sha256(b"").hexdigest()
    headers = {"host": parts.netloc, "x-amz-content-sha256": empty, "x-amz-date": stamp, **(extra or {})}
    signed = ";".join(sorted(headers))
    query = "&".join(
        sorted(f"{_quote(k)}={_quote(v)}" for k, v in urllib.parse.parse_qsl(parts.query, keep_blank_values=True))
    )
    lines = "".join(f"{name}:{headers[name]}\n" for name in sorted(headers))
    canonical = "\n".join(("GET", parts.path or "/", query, lines, signed, empty))
    to_sign = "\n".join(("AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()))
    key = ("AWS4" + secret_key).encode()
    for part in scope.split("/"):
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed}, Signature={signature}"
    )
    return headers


def _child(element: ET.Element, name: str) -> str | None:
    """The text of a direct child, whatever XML namespace the server uses."""
    for child in element:
        if child.tag.rsplit("}", 1)[-1] == name:
            return child.text or ""
    return None


class S3Store:
    kind = "s3"

    def __init__(self, endpoint: str, bucket: str, region: str = S3_REGION):
        self.endpoint = endpoint.rstrip("/")
        self.bucket = bucket
        self.region = region

    def config(self) -> str:
        # verify_tls: false is what the engine asks for before it speaks to a plain http:// endpoint.
        tls = "" if self.endpoint.startswith("https://") else "  verify_tls: false\n"
        return (
            "  backend: s3_native\n"
            f"  bucket: {json.dumps(self.bucket)}\n"
            f"  endpoint_url: {json.dumps(self.endpoint)}\n"
            f"  region: {json.dumps(self.region)}\n"
            f"  force_path_style: true\n{tls}"
            "  create_bucket: true\n"
        )

    def size(self) -> tuple[int, int]:
        """(objects, bytes) as the server lists them: not what they take on the server's disk."""
        count = size = 0
        token = None
        while True:
            query = {"list-type": "2", **({"continuation-token": token} if token else {})}
            url = f"{self.endpoint}/{self.bucket}?{urllib.parse.urlencode(query, quote_via=urllib.parse.quote)}"
            keys = (os.environ.get("AWS_ACCESS_KEY_ID", ""), os.environ.get("AWS_SECRET_ACCESS_KEY", ""))
            # Temporary credentials are three values, and the engine's SDK reads the third from the same variable.
            session = os.environ.get("AWS_SESSION_TOKEN")
            extra = {"x-amz-security-token": session} if session else None
            headers = sign_get(url, *keys, self.region, dt.datetime.now(dt.timezone.utc), extra)
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=120) as answer:
                    page = ET.fromstring(answer.read())
            except (OSError, urllib.error.URLError, ET.ParseError) as exc:
                raise BackendError(f"listing bucket {self.bucket} failed: {exc}") from exc
            for entry in page:
                if entry.tag.rsplit("}", 1)[-1] == "Contents":
                    count += 1
                    size += int(_child(entry, "Size") or 0)
            token = _child(page, "NextContinuationToken")
            if _child(page, "IsTruncated") != "true":
                return count, size
            if not token:
                raise BackendError(f"listing bucket {self.bucket}: a truncated page with no continuation token")


# ------------------------------------------------------------------ the pair a run uses


class Backends:
    """Which ledger and store every point of a run gets, and what the run's environment says about them."""

    def __init__(
        self,
        ledger: str = "sqlite",
        store: str = "localfs",
        s3_endpoint: str | None = None,
        notes: dict[str, str] | None = None,
        environ: dict[str, str] | None = None,
    ):
        environ = dict(os.environ) if environ is None else environ
        self.ledger_kind = ledger
        self.store_kind = store
        self.notes = notes or {}
        self.s3_endpoint = s3_endpoint
        self.postgres_url = environ.get(POSTGRES_URL_ENV, "")
        # Names a run's databases and buckets apart from an earlier run's on the same server.
        self.token = secrets.token_hex(4)
        if ledger not in LEDGERS or store not in STORES:
            raise BackendError(f"ledger {ledger!r} and store {store!r}: ledgers are {LEDGERS}, stores {STORES}")
        if ledger == "postgres":
            parts = urllib.parse.urlsplit(self.postgres_url)
            if parts.scheme not in ("postgres", "postgresql") or not parts.hostname or not parts.path.strip("/"):
                raise BackendError(
                    f"--ledger postgres needs {POSTGRES_URL_ENV}=postgres://user:password@host:port/database "
                    "in the environment, for a role that may create databases"
                )
            if shutil.which("psql") is None:
                raise BackendError("--ledger postgres needs psql on PATH: the completion poll reads the ledger with it")
        if store == "s3":
            parts = urllib.parse.urlsplit(s3_endpoint or "")
            if parts.scheme not in ("http", "https") or not parts.hostname or parts.path.strip("/"):
                raise BackendError("--store s3 needs --s3-endpoint http(s)://host:port, with no path")
            if not (environ.get("AWS_ACCESS_KEY_ID") and environ.get("AWS_SECRET_ACCESS_KEY")):
                raise BackendError("--store s3 needs AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in the environment")
        elif s3_endpoint:
            raise BackendError("--s3-endpoint is for --store s3")

    def ledger(self, work: str, index: int | str) -> SqliteLedger | PostgresLedger:
        if self.ledger_kind == "sqlite":
            return SqliteLedger(os.path.join(work, "state.db"))
        name = f"vtop_scale_{self.token}_p{index}"
        return PostgresLedger(self.postgres_url, name, os.path.join(work, "state-store-url"))

    def store(self, work: str, index: int | str) -> LocalStore | S3Store:
        if self.store_kind == "localfs":
            return LocalStore(os.path.join(work, "store"))
        return S3Store(self.s3_endpoint or "", f"vtop-scale-{self.token}-p{index}")

    def describe(self) -> tuple[dict[str, Any], dict[str, Any]]:
        """`environment.json`'s `ledger` and `store`. Asks the PostgreSQL server, so it also proves it answers."""
        ledger: dict[str, Any] = {"kind": "sqlite"}
        if self.ledger_kind == "postgres":
            ledger = describe_postgres(self.postgres_url)
        store: dict[str, Any] = {"kind": self.store_kind}
        if self.store_kind == "s3":
            store["loopback"] = is_loopback(urllib.parse.urlsplit(self.s3_endpoint or "").hostname)
        for name, record in (("ledger", ledger), ("store", store)):
            if self.notes.get(name):
                record["note"] = self.notes[name]
        return ledger, store

    def conditions(self) -> dict[str, str]:
        out = {
            "ledger": "SQLite, one file per point, the engine's own settings (WAL)",
            "store": "localfs on the work filesystem (no network, no S3)",
        }
        if self.ledger_kind == "postgres":
            out["ledger"] = (
                "PostgreSQL, one new database per point, migrated by `vtopctl migrate` before the first step; the "
                "server's memory and CPU are not in any figure; ledger size is its tables with their indexes, dead "
                "rows included"
            )
        if self.store_kind == "s3":
            out["store"] = (
                "S3 through the engine's own client (s3_native), one new bucket per point; the server's memory, CPU "
                "and disk are not in any figure; store size is what the bucket lists"
            )
        return out
