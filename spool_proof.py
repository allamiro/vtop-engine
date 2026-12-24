#!/usr/bin/env python3
"""The syslog spool source over a backlog, two builds side by side.

    spool_proof.py MODE --image NAME=REF [--image NAME=REF] --out DIR

  drain   64 rotated files of 64 MiB and the active one, max_bytes 32 MiB, 8 batches, 2 GiB and no swap (the
          comparison's own shape): started up to 3 times, then every line looked for in the stored objects
  once    the same with `process-once`, repeated until a run archives nothing
  kill    a 1 GiB backlog, SIGKILL at 6 seeded moments of the drain, once per room (8 x 32 MiB, 2 x 4 MiB)
  speed   backlogs that v0.12.9 holds within 2 GiB, 5 pairs each, the order swapped each time: 8 files of 64 MiB
          (the room), 40 of 32 MiB (five times the room), 3,000 of 128 KiB
  numbered  9 rotations that renumber every old file (app.log.1 to .7, logrotate's default) or give it a name that
          stays (dateext), nothing written meanwhile, for the spool and the file source, with one `process-once`
          after each rotation or one `run` all along: how often each line was archived
  hole    an archived spool is deleted while the engine is stopped, and its name goes to a new one with the same inode
          number and the same first 4 KiB, not archived yet: how many of the new one's lines the next start archives.
          `seed`: the old one was archived whole. `failed`: its second half had failed to upload
  rule    `rotate`, only with a backlog that does not fit
  rotate  an active file written at 2,000 lines/s and renamed every 3 s while a backlog drains: a backlog that
          fits the room and one that does not, a pattern that matches the rotated names and one that does not
Every line is 201 bytes with its own number; lost and duplicate lines are counted from all stored objects."""
import argparse
import csv
import gzip
import json
import os
import random
import shutil
import sqlite3
import subprocess
import threading
import time
import urllib.error
import urllib.request

import numpy as np

LINE, MIB = 201, 2**20
HEX = np.frombuffer(b"0123456789abcdef", dtype=np.uint8)
RNG = np.random.default_rng(736)
AT = 44  # where the number starts


def lines(tag, first, count):
    head = f"<13>1 2026-12-23T10:00:00Z host app - - - {tag}=".encode()
    assert len(head) == AT, len(head)
    out = np.empty((count, LINE), dtype=np.uint8)
    out[:, :AT] = np.frombuffer(head, dtype=np.uint8)
    n = np.arange(first, first + count, dtype=np.int64)
    for i in range(10):
        out[:, AT + 9 - i] = 48 + n % 10
        n //= 10
    out[:, AT + 10] = 32
    out[:, AT + 11:LINE - 1] = HEX[RNG.integers(0, 16, (count, LINE - AT - 12), dtype=np.uint8)]
    out[:, LINE - 1] = 10
    return out.tobytes()


def sh(*command, check=True):
    done = subprocess.run(command, capture_output=True, text=True)
    if check and done.returncode:
        raise SystemExit(f"{command}: {done.returncode}\n{done.stderr[-2000:]}")
    return done.stdout.strip()


class Trial:
    def __init__(self, args, name, image, *, max_bytes, width, pattern="*.log*", cpus="2", age=60,
                 source="syslog_spool"):
        self.args, self.name, self.image, self.cpus = args, name, image, cpus
        self.box = f"spool-{name}"
        self.dir = os.path.join(args.work, name)
        shutil.rmtree(self.dir, ignore_errors=True)
        self.src = os.path.join(self.dir, "src")
        os.makedirs(self.src)
        self.old = 0
        self.live = 0
        self.bucket = f"spool-{name}"
        q = json.dumps
        with open(os.path.join(self.dir, "config.yaml"), "w") as handle:
            handle.write(
                f"engine:\n  name: spool\n  state_store: {q('sqlite:///' + self.dir + '/state.db')}\n"
                f"  work_dir: {q(self.dir + '/work')}\n"
                f"batching:\n  max_records: 100000000\n  max_bytes: {max_bytes}\n  max_batch_age_seconds: {age}\n"
                f"  max_concurrent_batches: {width}\n"
                "compression: {type: gzip, level: 6}\nchecksum: {algorithm: sha256}\n"
                f"sources:\n  {source}:\n    enabled: true\n    paths: [{q(self.src + '/' + pattern)}]\n"
                f"upload:\n  backend: s3_native\n  bucket: {q(self.bucket)}\n  endpoint_url: http://127.0.0.1:9000\n"
                "  region: us-east-1\n  force_path_style: true\n  verify_tls: false\n  create_bucket: true\n"
                "partitioning: {}\n")
        self.starts, self.anon, self.oom, self.code = 0, 0, 0, None

    def backlog(self, files, size):
        """`files` spools of `size` bytes in names that are never rotated, and how much they hold."""
        per = size // LINE
        for n in range(files):
            with open(os.path.join(self.src, f"old-{n:03d}.log"), "wb") as handle:
                left = per
                while left:
                    count = min(left, 100_000)
                    handle.write(lines("o", self.old, count))
                    self.old += count
                    left -= count
        self.sizes = {os.path.join(self.src, f): os.path.getsize(os.path.join(self.src, f))
                      for f in os.listdir(self.src)}

    def start(self, *command, init=False):
        sh("docker", "rm", "-f", self.box, check=False)
        self.starts += 1
        self.id = sh("docker", "run", "-d", *(["--init"] if init else []), "--name", self.box, "--network", "host", "--memory", "2g",
                     "--memory-swap", "2g", "--cpus", self.cpus, "--user", f"{os.getuid()}:{os.getgid()}",
                     "-e", "AWS_ACCESS_KEY_ID=minioadmin", "-e", "AWS_SECRET_ACCESS_KEY=minioadmin",
                     "-e", "VTOP_METRICS_ADDR=127.0.0.1:9464",
                     "-v", f"{self.dir}:{self.dir}", "--entrypoint", "vtopctl", self.image,
                     *(command or ("run",)), "--config", f"{self.dir}/config.yaml")
        self.began = time.time()

    def running(self):
        """Whether it runs, with the anonymous memory sampled on the way."""
        try:
            with open(f"/sys/fs/cgroup/system.slice/docker-{self.id}.scope/memory.stat") as handle:
                self.anon = max(self.anon, int(handle.readline().split()[1]))
        except (OSError, IndexError):
            pass
        return sh("docker", "inspect", "-f", "{{.State.Running}}", self.box) == "true"

    def ended(self):
        self.code, oom = sh("docker", "inspect", "-f", "{{.State.ExitCode}} {{.State.OOMKilled}}", self.box).split()
        self.oom += oom == "true"
        out = subprocess.run(["docker", "logs", self.box], capture_output=True, text=True)
        with open(os.path.join(self.args.out, f"{self.name}-{self.starts:02d}.log"), "w") as handle:
            handle.write(out.stdout + out.stderr)
        return out.stdout + out.stderr

    def ledger_ready(self):
        """Whether the engine has made its ledger and put it in WAL mode (byte 18 of the file). Opening it
        before that creates it, or holds the lock the engine needs for the switch."""
        try:
            with open(self.dir + "/state.db", "rb") as handle:
                return handle.read(19)[18:] == b"\x02"
        except OSError:
            return False

    def committed(self, *, at_once=False):
        reached = {}
        if not at_once and not self.ledger_ready():
            return reached
        try:
            db = sqlite3.connect(self.dir + "/state.db", timeout=30)
            rows = db.execute("SELECT progress_end_json FROM batches WHERE upper(state)='SOURCE_COMMITTED'").fetchall()
            db.close()
        except sqlite3.OperationalError:
            return reached
        for (end,) in rows:
            marker = json.loads(end)
            marker = marker if "path" in marker else next(iter(marker.values()))
            reached[marker["path"]] = max(reached.get(marker["path"], 0), marker["end_byte"])
        return reached

    def until_drained(self, limit):
        """Seconds until the backlog is committed; None when the engine ended or the time is up."""
        while time.time() < self.began + limit:
            if not self.running():
                return None
            reached = self.committed()
            if all(reached.get(path, 0) >= size for path, size in self.sizes.items()):
                return time.time() - self.began
            time.sleep(0.1)
        return None

    def stop(self):
        sh("docker", "stop", "-t", "120", self.box)
        self.ended()

    def check(self):
        local = self.dir + "/store"
        subprocess.run(["aws", "--endpoint-url", "http://127.0.0.1:9000", "s3", "sync", "--only-show-errors",
                        f"s3://{self.bucket}", local], check=False)
        seen = {"o": np.zeros(self.old, np.int32), "l": np.zeros(self.live, np.int32)}
        objects = torn = 0
        for parent, _, names in os.walk(local):
            for name in names:
                if not name.endswith(".gz"):
                    continue
                objects += 1
                with gzip.open(os.path.join(parent, name), "rb") as handle:
                    data = handle.read()
                if len(data) % LINE:
                    torn += 1
                    continue
                table = np.frombuffer(data, dtype=np.uint8).reshape(-1, LINE)
                torn += int((table[:, LINE - 1] != 10).any())
                number = np.zeros(len(table), np.int64)
                for i in range(10):
                    number = number * 10 + (table[:, AT + i] - 48)
                for tag, count in seen.items():
                    np.add.at(count, number[table[:, AT - 2] == ord(tag)], 1)
        shutil.rmtree(local, ignore_errors=True)
        sh("aws", "--endpoint-url", "http://127.0.0.1:9000", "s3", "rb", "--force", f"s3://{self.bucket}", check=False)
        self.seen = seen
        row = {"objects": objects, "torn": torn}
        for tag, name in (("o", "backlog"), ("l", "live")):
            row |= {f"{name}_written": len(seen[tag]), f"{name}_lost": int((seen[tag] == 0).sum()),
                    f"{name}_twice": int((seen[tag] > 1).sum())}
        shutil.rmtree(self.src, ignore_errors=True)
        return row

    def row(self, **more):
        return {"trial": self.name, "starts": self.starts, "oom_kills": self.oom, "exit": self.code,
                "anon_peak_mb": round(self.anon / 1e6), **more}


ROWS = []


def say(args, row):
    ROWS.append(row)
    print(json.dumps(row), flush=True)
    names = list(dict.fromkeys(k for r in ROWS for k in r))
    with open(os.path.join(args.out, f"{args.mode}.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, names)
        writer.writeheader()
        writer.writerows(ROWS)


def drain(args):
    for name, image in args.images:
        t = Trial(args, f"drain-{name}", image, max_bytes=32 * MIB, width=8)
        t.backlog(65, 64 * MIB)
        took = None
        while took is None and t.starts < 3:
            t.start()
            took = t.until_drained(1500)
            if took is None and t.running():
                break
            if took is None:
                t.ended()
        if t.running():
            t.stop()
        say(args, t.row(drained_s=took and round(took, 1), **t.check()))


def once(args):
    for name, image in args.images:
        t = Trial(args, f"once-{name}", image, max_bytes=32 * MIB, width=8)
        t.backlog(65, 64 * MIB)
        codes, passes = [], 0
        while len(codes) < 6:
            t.start("process-once", "--source", "syslog")
            while t.running():
                time.sleep(0.2)
            said = t.ended()
            codes.append(t.code)
            passes += said.count("going on with the next pass")
            if "no records available" in said or codes.count("0") == 0 and len(codes) == 3:
                break
        say(args, t.row(exit_codes=" ".join(codes), passes_after_the_first=passes, **t.check()))


def kill(args):
    for name, image in args.images:
        for room, (max_bytes, width) in {"8x32M": (32 * MIB, 8), "2x4M": (4 * MIB, 2)}.items():
            for rep in range(2):
                t = Trial(args, f"kill-{name}-{room}-{rep}".lower(), image, max_bytes=max_bytes, width=width)
                t.backlog(64, 16 * MIB)
                pick = random.Random(f"{room}-{rep}")
                late = 0
                for _ in range(6):
                    t.start()
                    if t.until_drained(pick.uniform(1.5, 6)) is not None:
                        late += 1
                    sh("docker", "kill", "-s", "KILL", t.box)
                    t.ended()
                t.start()
                took = t.until_drained(900)
                t.stop()
                say(args, t.row(killed_after_the_end=late, drained_s=took and round(took, 1), **t.check()))


def speed(args):
    for shape, (files, size) in {"room": (8, 64 * MIB), "over": (40, 32 * MIB), "small": (3000, MIB // 8)}.items():
        for rep in range(5):
            for name, image in args.images[:: 1 if rep % 2 else -1]:
                t = Trial(args, f"speed-{shape}-{name}-{rep}", image, max_bytes=32 * MIB, width=8, age=1)
                t.backlog(files, size)
                t.start()
                took = t.until_drained(600)
                t.stop()
                say(args, t.row(shape=shape, drained_s=took and round(took, 2), **t.check()))


class Writer(threading.Thread):
    """2,000 lines a second to app.log, renamed to app.log.<n> every 3 s."""

    def __init__(self, trial):
        super().__init__(daemon=True)
        self.t, self.done, self.marks, self.rotations = trial, threading.Event(), [], 0
        self.path = os.path.join(trial.src, "app.log")

    def run(self):
        handle, began, turned = open(self.path, "ab", buffering=0), time.time(), time.time()
        while not self.done.is_set():
            due = int((time.time() - began) * 2000) - self.t.live
            if due > 0:
                handle.write(lines("l", self.t.live, due))
                self.t.live += due
            if time.time() - turned >= 3:
                handle.close()
                self.rotations += 1
                os.rename(self.path, f"{self.path}.{self.rotations}")
                handle, turned = open(self.path, "ab", buffering=0), time.time()
            self.done.wait(0.05)
        handle.close()


def numbered(args):
    for name, image in args.images:
        for source in ("syslog_spool", "file"):
            for names in ("numbered", "dateext"):
                for how in ("once", "run"):
                    t = Trial(args, f"numbered-{name}-{source}-{names}-{how}".replace("_", "-"), image,
                              max_bytes=4 * MIB, width=8, age=1, source=source)
                    app = os.path.join(t.src, "app.log")
                    if how == "run":
                        open(app, "wb").close()
                        t.start()
                    for n in range(10):
                        if n:
                            if names == "numbered":
                                if os.path.exists(f"{app}.7"):
                                    os.remove(f"{app}.7")
                                for k in range(6, 0, -1):
                                    if os.path.exists(f"{app}.{k}"):
                                        os.rename(f"{app}.{k}", f"{app}.{k + 1}")
                                os.rename(app, f"{app}.1")
                            else:
                                os.rename(app, f"{app}-202612{n:02d}")
                        with open(app, "ab") as handle:
                            handle.write(lines("l", t.live, 1000))
                        t.live += 1000
                        if how == "run":
                            time.sleep(8)  # two idle passes and the batch age
                        else:
                            t.start("process-once", "--source", "syslog" if source != "file" else "file")
                            while t.running():
                                time.sleep(0.2)
                            t.ended()
                    if how == "run":
                        t.stop()
                    row = t.check()
                    copies = t.seen["l"].reshape(10, 1000)
                    say(args, t.row(source=source, names=names, how=how, uniform=bool((copies == copies[:, :1]).all()),
                                    copies_by_round=" ".join(map(str, copies[:, 0])), **row))


def reborn(path, body):
    """Delete `path` and put a new file with `body` in its place that has the same inode number."""
    inode, aside = os.stat(path).st_ino, os.path.join(os.path.dirname(os.path.dirname(path)), "aside")
    os.makedirs(aside)
    os.remove(path)
    for n in range(50_000):
        new = os.path.join(aside, str(n))
        open(new, "wb").close()
        if os.stat(new).st_ino == inode:
            break
    else:
        raise SystemExit(f"inode {inode} was not used again")
    with open(new, "ab") as handle:
        handle.write(body)
    os.rename(new, path)
    shutil.rmtree(aside)
    assert os.stat(path).st_ino == inode
    return n + 1


def in_place(path, body):
    """Cut `path` short and write `body` into it, as copytruncate and the next lines do."""
    inode = os.stat(path).st_ino
    with open(path, "r+b", buffering=0) as handle:
        handle.truncate(0)
        handle.write(body)
    assert os.stat(path).st_ino == inode
    return 0


# case -> (what happens to the spool, whether the engine runs meanwhile)
HOLES = {
    "seed": (reborn, False), "failed": (reborn, False),
    "truncated": (in_place, False), "truncated-live": (in_place, True),
}


def hole(args):
    header = lines("h", 0, 21)
    assert len(header) >= 4096
    print("filesystem", sh("stat", "-f", "-c", "%T", args.work), flush=True)
    for name, image in args.images:
        for source in ("syslog_spool", "file"):
            for how, case in [("once", "seed"), ("once", "failed"), ("once", "truncated"),
                              ("run", "seed"), ("run", "failed"), ("run", "truncated"), ("run", "truncated-live")]:
                t = Trial(args, f"hole-{name}-{source}-{how}-{case}".replace("_", "-"), image, max_bytes=4 * MIB,
                          width=8, age=1, source=source)
                spool = os.path.join(t.src, "app.log.2")
                config = os.path.join(t.dir, "config.yaml")
                change, live = HOLES[case]

                def once():
                    t.start("process-once", "--source", "syslog" if source != "file" else "file")
                    while t.running():
                        time.sleep(0.2)
                    t.ended()
                    return t.code

                def until(size):
                    for _ in range(300):
                        if t.committed().get(spool, 0) >= size:
                            return
                        if not t.running():
                            raise SystemExit(f"{t.name}: the engine ended\n{t.ended()[-3000:]}\nexit {t.code}")
                        time.sleep(0.1)
                    raise SystemExit(f"{t.name}: {size} bytes were not committed in 30 s")

                def archive():
                    if how == "once":
                        return once()
                    t.start()
                    until(os.path.getsize(spool))
                    time.sleep(3)  # an idle pass more
                    if live and t.starts == 1:
                        return "-"
                    t.stop()
                    return t.code

                def write(count, body=b""):
                    body += lines("l", t.live, count)
                    t.live += count
                    return body

                with open(spool, "wb") as handle:
                    handle.write(write(1000, header))
                codes = [archive()]
                if case == "failed":
                    with open(spool, "ab") as handle:
                        handle.write(write(1000))
                    good = open(config).read()
                    open(config, "w").write(good.replace("127.0.0.1:9000", "127.0.0.1:1"))
                    codes.append(once())
                    open(config, "w").write(good)
                old = t.live
                tries = change(spool, write(3000, header))
                if live:
                    until(os.path.getsize(spool))
                    time.sleep(3)
                    t.stop()
                    codes.append(t.code)
                codes += [archive(), archive()]
                if case == "failed" and name == "fixed" and source == "syslog_spool":
                    # The release before, on the row the check left, and this one again.
                    for image_then in (dict(args.images)["before"], image):
                        with open(spool, "ab") as handle:
                            handle.write(write(100))
                        t.image = image_then
                        codes.append(once())
                db = sqlite3.connect(t.dir + "/state.db")
                rows = db.execute("SELECT state, progress_end_json FROM batches ORDER BY rowid").fetchall()
                db.close()
                ranges = [(state, *(json.loads(end)[k] for k in ("start_byte", "end_byte"))) for state, end in rows]
                row = t.check()
                new = t.seen["l"][old:]
                say(args, t.row(source=source, how=how, case=case, exit_codes=" ".join(codes), inode_tries=tries,
                                ledger="; ".join("%s %d..%d" % r for r in ranges),
                                new_lines=len(new), new_lost=int((new == 0).sum()), new_twice=int((new > 1).sum()),
                                **row))


# shape -> spools, bytes each, max_bytes
CHANGED = {"one": (1, 99 * MIB, 100 * MIB), "sixty": (64, 31 * MIB, 32 * MIB), "many": (3000, MIB // 8, 32 * MIB)}


def changed(args):
    """What a start costs over spools that changed since they were archived."""
    files, size, max_bytes = CHANGED[args.shape]
    for rep in range(3):
        for case in ("append", "chmod", "level", "restored"):
            if case == "restored" and rep:
                continue
            for name, image in args.images if rep % 2 == 0 else args.images[::-1]:
                t = Trial(args, f"changed-{args.shape}-{case}-{name}-{rep}", image, max_bytes=max_bytes, width=8)
                t.backlog(files, size)

                def once():
                    t.anon = 0
                    t.start("process-once", "--source", "syslog")
                    while t.running():
                        time.sleep(0.05)
                    t.ended()
                    began, ended = (sh("docker", "inspect", "-f", "{{.State.%s}}" % at, t.box)
                                    for at in ("StartedAt", "FinishedAt"))
                    ns = [int(np.datetime64(at.rstrip("Z"), "ns").astype(np.int64)) for at in (began, ended)]
                    return round((ns[1] - ns[0]) / 1e9, 2), round(t.anon / 1e6), t.code

                first = once()
                if case == "restored":
                    shutil.copytree(t.src, t.src + ".copy")
                    shutil.rmtree(t.src)
                    os.rename(t.src + ".copy", t.src)
                if case == "level":
                    config = os.path.join(t.dir, "config.yaml")
                    text = open(config).read()
                    assert "level: 6" in text
                    open(config, "w").write(text.replace("level: 6", "level: 5"))
                for path in sorted(t.sizes):
                    if case == "chmod":
                        os.chmod(path, 0o640)
                        continue
                    with open(path, "ab") as handle:
                        handle.write(lines("l", t.live, 1))
                        t.live += 1
                sh("sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches")
                second, third = once(), once()
                say(args, t.row(shape=args.shape, case=case, build=name, rep=rep, first_s=first[0],
                                first_mb=first[1], changed_s=second[0], changed_mb=second[1], next_s=third[0],
                                exit_codes=f"{first[2]} {second[2]} {third[2]}", **t.check()))


def starts(args):
    """How often a first start of `run` ends by itself, with the ledger opened at once and with it left alone."""
    for name, image in args.images:
        for at_once in (True, False):
            for n in range(60):
                t = Trial(args, f"starts-{name}-{'at-once' if at_once else 'later'}-{n}", image, max_bytes=4 * MIB,
                          width=8, age=1)
                t.backlog(1, 100 * LINE)
                t.start()
                took, said = None, ""
                while time.time() < t.began + 20:
                    if t.committed(at_once=at_once) == t.sizes:
                        took = round(time.time() - t.began, 2)
                        break
                    if not t.running():
                        said = t.ended()[-600:]
                        break
                    time.sleep(0.02)
                if took is not None:
                    t.stop()
                sh("aws", "--endpoint-url", "http://127.0.0.1:9000", "s3", "rb", "--force", f"s3://{t.bucket}",
                   check=False)
                say(args, t.row(build=name, ledger="opened at once" if at_once else "left alone", committed_s=took,
                                ended_by_itself=took is None, said=said))
        for at_once in ("opened at once", "left alone"):
            rows = [r for r in ROWS if r["build"] == name and r["ledger"] == at_once]
            print("STARTS", name, at_once, len(rows), "ended by themselves", sum(r["ended_by_itself"] for r in rows),
                  flush=True)


class Tail(threading.Thread):
    """1,000 lines a second to one file that the file source of the same engine reads; and a probe of the
    engine's endpoints every 50 ms while `probing` is set."""

    def __init__(self, trial, path):
        super().__init__(daemon=True)
        self.t, self.path, self.done, self.probing = trial, path, threading.Event(), threading.Event()
        self.numbers = threading.Lock()  # two writers must not take the same line numbers
        self.probes = {"/healthz": [], "/readyz": []}

    def ask(self, path):
        began = time.time()
        try:
            with urllib.request.urlopen("http://127.0.0.1:9464" + path, timeout=5) as answer:
                code = answer.status
        except urllib.error.HTTPError as error:
            code = error.code
        except OSError:
            code = 0
        self.probes[path].append((began - self.t.began, time.time() - began, code))

    def run(self):
        began, first = time.time(), self.t.live
        with open(self.path, "ab", buffering=0) as handle:
            while not self.done.is_set():
                with self.numbers:
                    due = int((time.time() - began) * 1000) - (self.t.live - first)
                    if due > 0:
                        handle.write(lines("l", self.t.live, due))
                        self.t.live += due
                if self.probing.is_set():
                    self.ask("/healthz")
                    self.ask("/readyz")
                self.done.wait(0.05)

    def said(self):
        """Of each endpoint: when it first answered, the slowest answer after that, and the answers that were not 200."""
        row = {}
        for path, probes in self.probes.items():
            good = [i for i, p in enumerate(probes) if p[2] == 200]
            after = probes[good[0]:] if good else []
            row |= {f"{path[1:]}_first_s": good and round(probes[good[0]][0], 2),
                    f"{path[1:]}_slowest_ms": after and round(1000 * max(p[1] for p in after)),
                    f"{path[1:]}_not_200": sum(p[2] != 200 for p in after), f"{path[1:]}_asked": len(after)}
        self.probes = {path: [] for path in self.probes}
        return row


# shape -> spools, bytes each, max_bytes
STARTUP = {"sixty": (64, 31 * MIB, 32 * MIB), "default": (24, 99 * MIB, 100 * MIB)}


def startup(args):
    """What an operator, a probe and the file source see while a start checks spools that all changed."""
    files, size, max_bytes = STARTUP[args.shape]
    name, image = args.images[-1]

    def new(case, ref=image, fresh=False, age=1):
        t = Trial(args, f"startup-{args.shape}-{case}", ref, max_bytes=max_bytes, width=8, age=age)
        t.config = os.path.join(t.dir, "config.yaml")
        t.tail_path = os.path.join(t.dir, "live", "app.txt")
        os.makedirs(os.path.dirname(t.tail_path))
        open(t.tail_path, "wb").close()
        text = open(t.config).read()
        open(t.config, "w").write(text.replace(
            "upload:\n", f"  file:\n    enabled: true\n    paths: [{json.dumps(t.tail_path)}]\nupload:\n", 1))
        t.backlog(files, size)
        t.spools = sorted(t.sizes)
        if not fresh:
            once(t)
            touch(t)
        return t

    def touch(t):
        for path in t.spools:
            with open(path, "ab") as handle:
                handle.write(lines("l", t.live, 1))
                t.live += 1
        t.sizes = {path: os.path.getsize(path) for path in t.spools}
        sh("sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches")

    def once(t):
        t.start("process-once", "--source", "syslog")
        while t.running():
            time.sleep(0.05)
        said = t.ended()
        return round(took(t), 2), t.code, said

    def took(t):
        ns = [int(np.datetime64(sh("docker", "inspect", "-f", "{{.State.%s}}" % at, t.box).rstrip("Z"), "ns")
                  .astype(np.int64)) for at in ("StartedAt", "FinishedAt")]
        return (ns[1] - ns[0]) / 1e9

    def left(t):
        reached = t.committed()
        return sum(reached.get(path, 0) < size for path, size in t.sizes.items())

    def term(t, tail, after):
        """Start `run`, SIGTERM after `after` seconds, and wait for the end."""
        tail.probing.set()
        t.start()
        time.sleep(after)
        sh("docker", "kill", "-s", "TERM", t.box)
        sent = time.time()
        while t.running():
            time.sleep(0.05)
        tail.probing.clear()
        ended = time.time() - sent
        said = t.ended()
        return {"term_after_s": after, "ended_after_s": round(ended, 1), "exit_code": t.code, "spools_left": left(t),
                "said_info": sum("INFO" in line and "check" in line and "spools" in line for line in said.splitlines()),
                **tail.said()}

    def finish(t, tail, **row):
        t.start()
        drained = t.until_drained(600)
        time.sleep(4)
        tail.done.set()
        tail.join()
        time.sleep(6)
        t.stop()
        said = open(os.path.join(args.out, f"{t.name}-{t.starts:02d}.log")).read()
        for line in said.splitlines():
            if "check" in line and "spool" in line:
                print("LOG", t.name, line, flush=True)
        say(args, t.row(shape=args.shape, last_drained_s=drained and round(drained, 1), last_exit=t.code, **row,
                        **t.check()))

    # 1. Nothing disturbs the start: the endpoints, and how long the file source waits.
    t = new("alone")
    tail = Tail(t, t.tail_path)
    tail.probing.set()
    t.start()
    tail.start()
    gap, last, reached, drained = 0.0, None, 0, None
    while drained is None and time.time() < t.began + 600:
        if not t.running():
            break
        now, marks = time.time(), t.committed()
        if marks.get(t.tail_path, 0) > reached:
            reached = marks[t.tail_path]
            gap, last = max(gap, now - (last or t.began)), now
        if all(marks.get(path, 0) >= size for path, size in t.sizes.items()):
            drained = now - t.began
        time.sleep(0.1)
    gap = max(gap, time.time() - (last or t.began))
    tail.probing.clear()
    row = tail.said()
    t.stop()
    finish(t, tail, case="alone", drained_s=drained and round(drained, 1), file_waited_s=round(gap, 1), **row)

    # 2. SIGTERM in a pass that checks.
    for after in (1, 5):
        t = new(f"term-{after}")
        tail = Tail(t, t.tail_path)
        tail.start()
        finish(t, tail, case="term in a pass", **term(t, tail, after))

    # 3. SIGTERM while recovery checks: every spool has a batch that failed to upload.
    def ledger(t):
        db = sqlite3.connect(t.dir + "/state.db")
        rows = db.execute("SELECT batch_id, state, error_message FROM batches ORDER BY batch_id").fetchall()
        db.close()
        return rows

    t = new("recovery")
    good = open(t.config).read()
    open(t.config, "w").write(good.replace("127.0.0.1:9000", "127.0.0.1:1"))
    failed = once(t)
    open(t.config, "w").write(good)
    touch(t)
    tail = Tail(t, t.tail_path)
    tail.start()
    before, stops = ledger(t), []
    for after in (2, 20):
        stops.append(term(t, tail, after) | {"ledger_as_before": ledger(t) == before})
        print("STOP", t.name, json.dumps(stops[-1]), flush=True)
    states = {state: sum(row[1] == state for row in before) for state in {row[1] for row in before}}
    finish(t, tail, case="term in recovery", ledger=str(states), failing_run_s=failed[0], failing_exit=failed[1],
           **stops[0], second_ended_after_s=stops[1]["ended_after_s"])

    # 4. Started again and again, each time with 5 s and then a grace of 10 s: each build, over spools that were
    # archived and grew by a line, and over spools that were never archived.
    for build, ref in args.images:
        for fresh in (False, True):
            t = new(f"grace-{build}-{'fresh' if fresh else 'grown'}", ref, fresh)
            tail = Tail(t, t.tail_path)
            tail.start()
            lefts, codes = [], []
            while len(lefts) < 12:
                t.start()
                time.sleep(5)
                sh("docker", "stop", "-t", "10", t.box)
                t.ended()
                codes.append(t.code)
                lefts.append(left(t))
                if not lefts[-1]:
                    break
            finish(t, tail, case="5 s and a grace of 10 s", build=build, spools="never archived" if fresh else "grown",
                   lefts=" ".join(map(str, lefts)), codes=" ".join(codes))

    # 5. A second process-once while the first one checks.
    t = new("second")
    t.start("process-once", "--source", "syslog")
    time.sleep(2)
    second = subprocess.run(
        ["docker", "run", "--rm", "--network", "host", "--user", f"{os.getuid()}:{os.getgid()}",
         "-e", "AWS_ACCESS_KEY_ID=minioadmin", "-e", "AWS_SECRET_ACCESS_KEY=minioadmin", "-v", f"{t.dir}:{t.dir}",
         "--entrypoint", "vtopctl", image, "process-once", "--source", "syslog", "--config", t.config],
        capture_output=True, text=True)
    still = t.running()
    while t.running():
        time.sleep(0.05)
    t.ended()
    say(args, t.row(shape=args.shape, case="second process-once", first_still_ran=still, second_exit=second.returncode,
                    second_said=(second.stdout + second.stderr)[-500:], first_exit=t.code, first_s=round(took(t), 1),
                    spools_left=left(t), **t.check()))

    # 6. SIGTERM to a process-once that checks: as the container's first process, as our image starts it, and
    # under an init, which passes the signal on.
    for init in (False, True):
        t = new(f"once-term-{'init' if init else 'first'}")
        tail = Tail(t, t.tail_path)
        tail.start()
        t.start("process-once", "--source", "syslog", init=init)
        time.sleep(3)
        sh("docker", "kill", "-s", "TERM", t.box)
        time.sleep(3)
        still = t.running()
        if still:
            sh("docker", "kill", "-s", "KILL", t.box)
        while t.running():
            time.sleep(0.05)
        t.ended()
        code, ran, there = t.code, round(took(t), 1), left(t)
        finish(t, tail, case="SIGTERM to process-once", init=init, ran_3s_after_term=still, once_exit=code,
               once_ran_s=ran, spools_left=there)

    # 7. A spool read many times into each batch, a stop, one more line, and starts again.
    for build, ref in args.images:
        t = new(f"reads-{build}", ref, True, 60)
        tail = Tail(t, t.tail_path)
        tail.start()
        t.start()
        for _ in range(200):
            with tail.numbers, open(t.spools[0], "ab") as handle:
                handle.write(lines("l", t.live, 5))
                t.live += 5
            time.sleep(0.05)
        t.stop()
        db = sqlite3.connect(t.dir + "/state.db")
        rows = [(json.loads(a), json.loads(b)) for a, b in db.execute(
            "SELECT progress_start_json, progress_end_json FROM batches WHERE source_type LIKE '%syslog%'")]
        db.close()
        several = sum(a["start_byte"] < b["start_byte"] for a, b in rows)
        warned = 0
        for _ in range(3):
            touch(t)
            t.start()
            time.sleep(8)
            t.stop()
            warned += open(os.path.join(args.out, f"{t.name}-{t.starts:02d}.log")).read().count("since it was last archived")
        t.sizes = {path: os.path.getsize(path) for path in t.spools}
        finish(t, tail, case="several reads in a batch", build=build, batches=len(rows), of_several_reads=several,
               refused=warned)


def rule(args):
    rotate(args, {"over": (160, 8 * MIB)})


def rotate(args, shapes={"fits": (6, 4 * MIB), "over": (160, 8 * MIB)}):
    for rep in range(3):
        for backlog, (files, size) in shapes.items():
            for pattern, glob in {"matched": "*.log*", "unmatched": "*.log"}.items():
                for name, image in args.images[:: 1 if rep % 2 else -1]:
                    t = Trial(args, f"rotate-{name}-{backlog}-{pattern}-{rep}", image, max_bytes=4 * MIB, width=8,
                              pattern=glob, cpus="1", age=5)
                    t.backlog(files, size)
                    writer = Writer(t)
                    writer.start()
                    t.start()
                    took = t.until_drained(600)
                    during = t.live
                    while time.time() < t.began + max(took or 0, 20) + 10:
                        t.running()
                        time.sleep(0.2)
                    writer.done.set()
                    writer.join()
                    time.sleep(12)  # the batch age and two idle passes
                    t.stop()
                    row = t.check()
                    lost = t.seen["l"] == 0
                    say(args, t.row(backlog=backlog, pattern=pattern, rep=rep, drained_s=took and round(took, 1),
                                    rotations=writer.rotations, live_written_in_drain=during,
                                    live_lost_in_drain=int(lost[:during].sum()), **row))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=["drain", "once", "kill", "speed", "rotate", "rule", "numbered", "hole", "changed", "starts", "startup"])
    parser.add_argument("--shape", choices=[*CHANGED, *STARTUP])
    parser.add_argument("--image", action="append", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--work", required=True)
    ARGS = parser.parse_args()
    ARGS.images = [tuple(i.split("=", 1)) for i in ARGS.image]
    os.makedirs(ARGS.out, exist_ok=True)
    os.makedirs(ARGS.work, exist_ok=True)
    globals()[ARGS.mode](ARGS)
