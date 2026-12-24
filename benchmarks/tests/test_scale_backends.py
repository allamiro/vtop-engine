"""The scale harness on a PostgreSQL ledger and an S3 store (#736), with no server of either kind.

`psql` is a stand-in that answers the harness's own queries from the SQLite file the stub engine wrote, and the S3
server is a few lines of `http.server` that list a directory, page by page. What they prove is the harness: the
engine config it writes, that no password reaches a command line or the run directory, what it records and what the
page says about it. The real servers are in `.github/workflows/scale-hosted.yml`.
"""

import datetime as dt
import http.server
import json
import os
import re
import stat
import sys
import threading
import urllib.parse

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scale import backends, report, schema  # noqa: E402
from scale import run as harness  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
STUB = os.path.join(HERE, "scale_vtopctl_stub.py")
SERVER = "postgres://vtop:s3cr%40t@127.0.0.1:5432/vtop"

FAKE_PSQL = """
import os, re, sqlite3, sys
assert "s3cr@t" not in " ".join(sys.argv) and os.environ["PGPASSWORD"] == "s3cr@t"
sql, root = sys.argv[-1], os.environ["SCALE_STUB_PG"]
with open(os.path.join(root, "queries.log"), "a") as log:
    log.write(os.environ["PGDATABASE"] + ": " + sql + chr(10))
db = os.path.join(root, os.environ["PGDATABASE"] + ".db")
named = re.search('DATABASE (?:IF EXISTS )?"([^"]+)"', sql)
if "server_version" in sql:
    if os.environ.get("SCALE_STUB_PG_DOWN"):
        sys.exit("psql: error: connection refused")
    print("18.1", *["on"] * 6, sep=chr(9))
elif sql.startswith("CREATE"):
    open(os.path.join(root, named.group(1) + ".created"), "x").close()
elif sql.startswith("DROP"):
    if os.path.exists(os.path.join(root, named.group(1) + ".db")):
        os.remove(os.path.join(root, named.group(1) + ".db"))
elif "pg_total_relation_size" in sql:
    print(os.path.getsize(db))
else:
    if "end_byte" in sql:
        sql = re.sub("::(json|bigint)", "", sql)
    print(*sqlite3.connect(db).execute(sql).fetchone(), sep=chr(9))
"""


def executable(path, text):
    path.parent.mkdir(exist_ok=True)
    path.write_text(text)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return str(path)


@pytest.fixture
def vtopctl(tmp_path):
    return executable(tmp_path / "bin" / "vtopctl", f'#!/bin/sh\nexec "{sys.executable}" "{STUB}" "$@"\n')


@pytest.fixture
def postgres(tmp_path, monkeypatch):
    (tmp_path / "pg.py").write_text(FAKE_PSQL)
    executable(tmp_path / "bin" / "psql", f'#!/bin/sh\nexec "{sys.executable}" "{tmp_path / "pg.py"}" "$@"\n')
    (tmp_path / "pg").mkdir()
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("SCALE_STUB_PG", str(tmp_path / "pg"))
    monkeypatch.setenv(backends.POSTGRES_URL_ENV, SERVER)
    return tmp_path / "pg"


@pytest.fixture
def s3(tmp_path, monkeypatch):
    """An endpoint that lists `<root>/<bucket>` seven keys a page, and refuses an unsigned request."""
    root = tmp_path / "s3"
    root.mkdir()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            query = dict(urllib.parse.parse_qsl(url.query))
            authorization = self.headers.get("Authorization", "")
            signed = authorization.startswith("AWS4-HMAC-SHA256 Credential=lab/")
            # A temporary key is refused without its session token, sent and signed.
            token = os.environ.get("AWS_SESSION_TOKEN")
            if token and (
                self.headers.get("x-amz-security-token") != token or "x-amz-security-token" not in authorization
            ):
                signed = False
            folder = root / url.path.strip("/")
            if not signed or not folder.is_dir():
                self.send_error(404 if signed else 403)
                return
            names = sorted(os.listdir(folder))
            start = int(query.get("continuation-token", "0/+=").split("/")[0])
            page, more = names[start : start + 7], start + 7 < len(names)
            entries = "".join(
                f"<Contents><Key>{n}</Key><Size>{(folder / n).stat().st_size}</Size></Contents>" for n in page
            )
            token = f"<NextContinuationToken>{start + 7}/+=</NextContinuationToken>" if more else ""
            body = (
                '<?xml version="1.0"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<IsTruncated>{str(more).lower()}</IsTruncated>{entries}{token}</ListBucketResult>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("SCALE_STUB_S3", str(root))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "lab")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "lab-secret")
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def run_it(tmp_path, vtopctl, *args, run_id="scale-test"):
    work = tmp_path / "work"
    work.mkdir(exist_ok=True)
    code = harness.main(
        ["--files", "5", "--file-bytes", "256", "--files-per-dir", "2", "--vtopctl", vtopctl, "--run-id", run_id]
        + ["--results", str(tmp_path / "results"), "--work-root", str(work), *args]
    )
    return code, str(tmp_path / "results" / run_id)


def everything_in(run_dir):
    text = ""
    for folder, _dirs, names in os.walk(run_dir):
        for name in names:
            with open(os.path.join(folder, name), encoding="utf-8") as handle:
                text += handle.read()
    return text


def test_a_postgres_and_s3_run_is_complete_and_says_what_it_ran_on(tmp_path, vtopctl, postgres, s3):
    code, run_dir = run_it(
        tmp_path, vtopctl, "--ledger", "postgres", "--store", "s3", "--s3-endpoint", s3,
        "--release", "release image x@sha256:1", "--store-note", "MinIO R1", "--shared-host", "a hosted runner",
    )  # fmt: skip
    assert code == 0
    loaded = schema.load_run(run_dir)
    env, (point,) = loaded["environment"], loaded["points"]
    assert env["ledger"]["version"] == "18.1" and env["ledger"]["settings"]["synchronous_commit"] == "on"
    assert env["ledger"]["loopback"] and env["store"] == {"kind": "s3", "loopback": True, "note": "MinIO R1"}
    assert (point["ledger_rows"], point["committed_rows"]) == (5, 5)
    assert point["state_db_bytes"] > 0 and point["state_wal_bytes"] is None
    # Four files a batch in the stub's store: three pages of the listing.
    assert (point["store_files"], point["store_bytes"]) == (20, 2000)
    # The point's database is dropped; the password is nowhere in what the run leaves.
    assert not [name for name in os.listdir(postgres) if name.endswith(".db")]
    kept = everything_in(run_dir)
    assert "s3cr" not in kept and "lab-secret" not in kept

    rows = {row.what: row for row in report.rows_for(loaded)}
    archive = rows["Archive every file (`vtopctl run`)"]
    assert "PostgreSQL 18.1 ledger on the same host; S3 store on the same host (MinIO R1)" in archive.conditions
    assert "shared host (a hosted runner)" in archive.conditions
    assert "files/s" not in archive.measured, "a shared host's rate is not a measurement of the engine"
    assert "a SQLite ledger; a PostgreSQL server on another host; a localfs store; " in archive.not_tested
    assert any(what.startswith("Ledger size (PostgreSQL") for what in rows)
    assert any(what.startswith("Store footprint (S3") and "20 objects" in rows[what].measured for what in rows)


def test_the_postgres_url_is_a_private_file_the_config_names(tmp_path, postgres):
    pair = backends.Backends("postgres")
    ledger = pair.ledger(str(tmp_path), 3)
    ledger.prepare()
    secret = tmp_path / "state-store-url"
    assert stat.S_IMODE(secret.stat().st_mode) == 0o600
    assert secret.read_text().strip().endswith(f"@127.0.0.1:5432/{ledger.database}")
    config = harness.engine_config(str(tmp_path), ledger)
    assert f'state_store: {{file: "{secret}"}}' in config and "s3cr" not in config


def test_the_configs_are_yaml_the_engine_accepts():
    yaml = pytest.importorskip("yaml")
    environ = {backends.POSTGRES_URL_ENV: SERVER, "AWS_ACCESS_KEY_ID": "a", "AWS_SECRET_ACCESS_KEY": "b"}
    store = backends.S3Store("http://127.0.0.1:9000/", "b-1")
    ledger = backends.PostgresLedger(environ[backends.POSTGRES_URL_ENV], "db", "/w/a b/url")
    cfg = yaml.safe_load(harness.engine_config("/w/a b", ledger, store))
    assert cfg["engine"]["state_store"] == {"file": "/w/a b/url"}
    assert cfg["upload"] == {
        "backend": "s3_native",
        "bucket": "b-1",
        "endpoint_url": "http://127.0.0.1:9000",
        "region": "us-east-1",
        "force_path_style": True,
        "verify_tls": False,
        "create_bucket": True,
    }
    # Over https the engine keeps its default, which verifies.
    assert "verify_tls" not in backends.S3Store("https://s3.example", "b").config()


def test_the_signature_is_the_one_amazon_documents_for_listing_a_bucket():
    # "Example: GET Bucket (List Objects)" of the S3 API reference's Signature Version 4 page, with its sample keys.
    headers = backends.sign_get(
        "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        "us-east-1",
        dt.datetime(2013, 5, 24, tzinfo=dt.timezone.utc),
    )
    assert headers["Authorization"].endswith(
        "Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
    )


@pytest.mark.parametrize(
    "argv, environ, why",
    [
        (["--ledger", "postgres"], {}, "needs SCALE_POSTGRES_URL"),
        (["--ledger", "postgres"], {backends.POSTGRES_URL_ENV: "mysql://h/d"}, "needs SCALE_POSTGRES_URL"),
        (["--store", "s3"], {}, "needs --s3-endpoint"),
        (["--store", "s3", "--s3-endpoint", "http://h:1/bucket"], {}, "with no path"),
        (["--store", "s3", "--s3-endpoint", "http://h:1"], {}, "needs AWS_ACCESS_KEY_ID"),
        (["--s3-endpoint", "http://h:1"], {}, "is for --store s3"),
    ],
)
def test_refuses_a_server_it_cannot_use(tmp_path, vtopctl, monkeypatch, capsys, argv, environ, why):
    for name in (backends.POSTGRES_URL_ENV, "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    code, run_dir = run_it(tmp_path, vtopctl, *argv)
    err = capsys.readouterr().err
    assert code == 2 and err.startswith("scale refused: ") and why in err
    assert not os.path.exists(run_dir)


def test_refuses_a_postgres_server_that_does_not_answer(tmp_path, vtopctl, postgres, monkeypatch, capsys):
    monkeypatch.setenv("SCALE_STUB_PG_DOWN", "1")
    code, run_dir = run_it(tmp_path, vtopctl, "--ledger", "postgres")
    err = capsys.readouterr().err
    assert code == 2 and "scale refused: psql exited 1" in err and "connection refused" in err
    assert not os.path.exists(run_dir) and not os.listdir(tmp_path / "work")


def test_a_binary_without_postgres_stops_the_run_and_says_why(tmp_path, vtopctl, postgres, monkeypatch, capsys):
    monkeypatch.setenv("SCALE_STUB_MODE", "no-postgres")
    code, run_dir = run_it(tmp_path, vtopctl, "--ledger", "postgres")
    err = capsys.readouterr().err
    assert code == 2 and "scale stopped: vtopctl migrate exited 1" in err and "container image has it" in err
    assert harness.check(run_dir) == 2, "a run that stopped is not a complete one"


def test_a_missing_bucket_is_an_error_not_an_empty_store(s3):
    with pytest.raises(backends.BackendError, match="listing bucket none failed"):
        backends.S3Store(s3, "none").size()


def test_a_temporary_key_lists_with_its_session_token(tmp_path, s3, monkeypatch):
    (tmp_path / "s3" / "b").mkdir()
    (tmp_path / "s3" / "b" / "k").write_text("four")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "temporary")
    assert backends.S3Store(s3, "b").size() == (1, 4)


def test_a_point_that_raises_still_drops_its_database(tmp_path, vtopctl, postgres, s3, monkeypatch, capsys):
    def refused(_self):
        raise backends.BackendError("listing refused")

    monkeypatch.setattr(backends.S3Store, "size", refused)
    code, _run_dir = run_it(tmp_path, vtopctl, "--ledger", "postgres", "--store", "s3", "--s3-endpoint", s3)
    assert code == 2 and "scale stopped: listing refused" in capsys.readouterr().err
    assert not [name for name in os.listdir(postgres) if name.endswith(".db")]


def test_the_memory_limit_is_the_smallest_above_the_process(tmp_path):
    cgroup = tmp_path / "cgroup"
    cgroup.write_text("0::/system.slice/run-1.scope\n")
    scope = tmp_path / "fs" / "system.slice" / "run-1.scope"
    scope.mkdir(parents=True)
    (scope.parent / "memory.max").write_text("max\n")
    (scope / "memory.max").write_text("12884901888\n")
    assert harness.memory_limit(str(cgroup), str(tmp_path / "fs")) == 12 * 1024**3
    (scope / "memory.max").write_text("max\n")
    assert harness.memory_limit(str(cgroup), str(tmp_path / "fs")) is None
    assert harness.memory_limit(str(tmp_path / "none"), str(tmp_path / "fs")) is None


def test_an_unknown_ledger_or_store_is_refused_by_the_loader(tmp_path, vtopctl):
    _code, run_dir = run_it(tmp_path, vtopctl)
    path = os.path.join(run_dir, schema.ENVIRONMENT)
    with open(path) as handle:
        env = json.load(handle)
    env["ledger"] = {"kind": "oracle"}
    harness.write_json(path, env)
    with pytest.raises(schema.RunRefused, match="oracle"):
        schema.load_run(run_dir)


def test_the_hosted_workflow_is_dispatch_only_and_offers_the_harness_choices():
    yaml = pytest.importorskip("yaml")
    path = os.path.join(harness.REPO, ".github", "workflows", "scale-hosted.yml")
    with open(path, encoding="utf-8") as handle:
        text = handle.read()
    workflow = yaml.safe_load(text)
    triggers = workflow[True]  # YAML 1.1 reads the key `on` as true
    assert list(triggers) == ["workflow_dispatch"]
    inputs = triggers["workflow_dispatch"]["inputs"]
    assert tuple(inputs["ledger"]["options"]) == backends.LEDGERS
    assert tuple(inputs["store"]["options"]) == backends.STORES
    # The `rows-*` ones are rows.py's (test_scale_rows.py).
    own = {name for name in inputs["profile"]["options"] if not name.startswith("rows-")}
    assert own <= set(harness.load_profiles())
    # Without this systemd stops the harness too when the kernel kills the engine at the limit, and the point that
    # ran out of memory leaves no row.
    assert "--property=MemoryMax=" in text and "--property=OOMPolicy=continue" in text
    # The runner's own soft limit on open files is 1,024: far below the profiles' file counts.
    assert f"prlimit --nofile={harness.OPEN_FILES}:{harness.OPEN_FILES} " in text
    # An input reaches a script through its environment, never by substitution into it.
    for job in workflow["jobs"].values():
        for step in job["steps"]:
            assert not re.search(r"\$\{\{", step.get("run", "")), step.get("name")
