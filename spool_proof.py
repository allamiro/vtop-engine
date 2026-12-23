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

    def start(self, *command):
        sh("docker", "rm", "-f", self.box, check=False)
        self.starts += 1
        self.id = sh("docker", "run", "-d", "--name", self.box, "--network", "host", "--memory", "2g",
                     "--memory-swap", "2g", "--cpus", self.cpus, "--user", f"{os.getuid()}:{os.getgid()}",
                     "-e", "AWS_ACCESS_KEY_ID=minioadmin", "-e", "AWS_SECRET_ACCESS_KEY=minioadmin",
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

    def committed(self):
        reached = {}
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
    parser.add_argument("mode", choices=["drain", "once", "kill", "speed", "rotate", "rule", "numbered"])
    parser.add_argument("--image", action="append", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--work", required=True)
    ARGS = parser.parse_args()
    ARGS.images = [tuple(i.split("=", 1)) for i in ARGS.image]
    os.makedirs(ARGS.out, exist_ok=True)
    os.makedirs(ARGS.work, exist_ok=True)
    globals()[ARGS.mode](ARGS)
