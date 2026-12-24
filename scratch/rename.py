"""rename.py <vtopctl> <label>: a file or spool renamed with unread lines in it, tried with the real binary.
Fails when one of the statements in the docs is not what is seen."""
import os, pathlib, re, shutil, signal, socket, subprocess, sys, tempfile, time, urllib.request
BIN, WHICH = sys.argv[1:]
KINDS = {"file": ("file", ""), "whole-file": ("file", "    whole_file: true\n"), "spool": ("syslog_spool", "")}
def say(*a): print("RESULT", WHICH, *a, flush=True)
class E:
    def __init__(s, kind, patterns, idle=100, age=1):
        s.d = pathlib.Path(tempfile.mkdtemp()); s.src = s.d / "src"; s.src.mkdir(); s.store = s.d / "store"; (s.store / "b").mkdir(parents=True)
        s.type, extra = KINDS[kind]; s.p = None; s.n = 0
        paths = "".join(f"      - '{s.src}/{p}'\n" for p in patterns); s.cfg = s.d / "c.yaml"
        s.cfg.write_text(f"""engine:
  name: notes
  state_store: 'sqlite://{s.d}/state.db'
  work_dir: '{s.d}/work'
batching: {{max_batch_age_seconds: {age}, idle_poll_interval_ms: {idle}}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  {s.type}:
    enabled: true
{extra}    paths:
{paths}upload:
  backend: localfs
  bucket: b
  local_path: '{s.store}'
partitioning: {{}}
""")
    def start(s):
        k = socket.socket(); k.bind(("127.0.0.1", 0)); s.port = k.getsockname()[1]; k.close(); s.n += 1; s.log = s.d / f"log{s.n}"
        s.p = subprocess.Popen([BIN, "run", "--config", s.cfg], stdout=s.log.open("w"), stderr=subprocess.STDOUT, env={**os.environ, "VTOP_METRICS_ADDR": f"127.0.0.1:{s.port}"}, cwd="/")
    def stop(s): s.p.terminate(); s.p.wait(60)
    def count(s, text):
        r = subprocess.run(["grep", "-r", "-h", "-c", "--exclude=*manifest*", "--", text, s.store], capture_output=True, text=True).stdout.split(); return sum(map(int, r))
    def wait(s, f, t=90):
        end = time.time() + t
        while time.time() < end:
            if f(): return True
            time.sleep(0.2)
        return False
    def metrics(s, name):
        t = urllib.request.urlopen(f"http://127.0.0.1:{s.port}/metrics").read().decode(); return [l for l in t.splitlines() if l.startswith(name)]
    def lines(s, *words): return [re.sub(r"\x1b\[[0-9;]*m", "", l) for l in s.log.read_text().splitlines() if any(w in l for w in words)]
    def sub(s, *a):
        r = subprocess.run([BIN, *a, "--config", s.cfg], capture_output=True, text=True, cwd="/"); return r.returncode, re.sub(r"\x1b\[[0-9;]*m", "", r.stdout), re.sub(r"\x1b\[[0-9;]*m", "", r.stderr)
    def outage(s, on):
        for d, _, _ in os.walk(s.store): os.chmod(d, 0o555 if on else 0o755)
    def hold(s, how):
        if how == "running": s.p.send_signal(signal.SIGSTOP)
        else: s.stop()
    def go_on(s, how):
        if how == "running": s.p.send_signal(signal.SIGCONT)
        else: s.start()
BAD = []
def check(kind, what, got, want):
    good = want(got) if callable(want) else got == want
    say(kind, "ok  " if good else "WRONG", what, "|", got)
    if not good: BAD.append((kind, what, got))
def put(f, tag, n, mode="a"):
    with f.open(mode) as h: h.write("".join(f"<14>{tag}-{i:05}\n" for i in range(n)))
def counters(e): return [l for l in e.metrics("vtop_") if re.match(r"vtop_(source_read_errors|source_replay_refused|failed|verification_failures|retention_lost)\w*total", l) and float(l.rsplit(" ", 1)[1])]
for kind in KINDS:
    once = {"syslog_spool": "syslog"}.get(KINDS[kind][0], KINDS[kind][0])
    for how in ("running", "stopped"):
        # The new name matches no pattern. "running": the process is frozen meanwhile, so the lines are certainly unread.
        t = f"{how}, new name not matched:"
        e = E(kind, ["app.log", "again/*.log"]); (e.src / "again").mkdir(); f = e.src / "app.log"; put(f, "before", 100); e.start()
        assert e.wait(lambda: e.count("before-") >= 100), e.log.read_text()[-3000:]
        time.sleep(3); e.hold(how); put(f, "unread", 1000); old = f.stat().st_ino; f.rename(e.src / "app.log.1"); put(f, "after", 100); new = f.stat().st_ino; e.go_on(how)
        assert e.wait(lambda: e.count("after-") >= 100), e.log.read_text()[-3000:]
        put(e.src / "app.log.1", "late", 100); time.sleep(6)
        check(kind, t + " unread lines archived, of 1000", e.count("unread-"), 0)
        check(kind, t + " lines written to the old file after the rename, archived of 100", e.count("late-"), 0)
        said = e.lines("file replaced (inode")
        check(kind, t + " WARN names the old and the new inode", [l.replace(str(e.src), "SRC")[28:230] for l in said], lambda x: len(x) == 1 and f"(inode {old} -> {new}); the new file is read from byte 0" in x[0] and "WARN" in x[0])
        check(kind, t + " other WARN or ERROR lines", [l.replace(str(e.src), "SRC")[28:260] for l in e.lines(" WARN ", " ERROR ") if l not in said], lambda x: not any(re.search("lost|not archived|missing|not read", l) for l in x))
        check(kind, t + " error counters above zero", counters(e), [])
        code, out, err = e.sub("audit-coverage"); check(kind, t + " audit-coverage exit", code, 0); say(kind, "     ", (out + err).strip().replace("\n", " || ")[-400:])
        e.stop(); e.start(); time.sleep(5); check(kind, t + " unread lines archived after a restart", e.count("unread-"), 0)
        # What to do about it: a copy under a matched name, or a pattern for the old file.
        if how == "running":
            shutil.copy2(e.src / "app.log.1", e.src / "again" / "copy.log"); e.wait(lambda: e.count("late-") >= 100, 40); time.sleep(3)
            check(kind, t + " after a copy to a matched name: before, unread, late", [e.count(x) for x in ("before-", "unread-", "late-")], [200, 1000, 100])
        else:
            e.stop(); e.cfg.write_text(e.cfg.read_text().replace("again/*.log", "app.log.*")); e.start(); e.wait(lambda: e.count("late-") >= 100, 40); time.sleep(3)
            check(kind, t + " after a pattern for the old file is added: before, unread, late", [e.count(x) for x in ("before-", "unread-", "late-")], [200 if kind == "spool" else 100, 1000, 100])
        e.stop()
        # The same with a pattern that matches the new name, which stays.
        t = f"{how}, new name matched:"
        e = E(kind, ["app.log*"]); f = e.src / "app.log"; put(f, "before", 100); e.start(); assert e.wait(lambda: e.count("before-") >= 100); time.sleep(3)
        e.hold(how); put(f, "unread", 1000); f.rename(e.src / "app.log-20261224"); put(f, "after", 100); e.go_on(how)
        e.wait(lambda: e.count("after-") >= 100 and e.count("unread-") >= 1000, 40); time.sleep(3)
        check(kind, t + " before, unread, after", [e.count(x) for x in ("before-", "unread-", "after-")], [200 if kind == "spool" else 100, 1000, 100]); e.stop()
    # A caught-up engine at the default interval, 200 lines/s, eight renames, the writer in the new file at once.
    e = E(kind, ["app.log"], 2000); f = e.src / "app.log"; e.start(); h = f.open("a", buffering=1); n = 0; marks = []; t0 = time.time()
    while len(marks) < 8 or time.time() < t0 + 8 * 5.3 + 4:
        if len(marks) < 8 and time.time() > t0 + 5.3 * (len(marks) + 1): h.close(); f.rename(e.src / f"app.log.{len(marks)}"); h = f.open("a", buffering=1); marks.append(n)
        h.write(f"<14>live-{n:06}\n"); n += 1; time.sleep(0.005)
    h.close(); e.wait(lambda: e.count(f"live-{n-1:06}"), 30); time.sleep(5)
    rate = n / (time.time() - t0 - 5); got = subprocess.run(["grep", "-r", "-h", "-o", "--exclude=*manifest*", "live-[0-9]*", e.store], capture_output=True, text=True).stdout.split()
    lost = sorted(set(range(n)) - {int(x[5:]) for x in got}); gaps = [sum(1 for x in lost if a <= x < b) for a, b in zip([0] + marks, marks + [n])]
    check(kind, f"caught up, 2 s interval, {n} lines at about {rate:.0f}/s, 8 renames: lines lost before each rename, and after the last", gaps, lambda g: sum(g) > 0 and g[-1] == 0 and max(g) / rate < 3)
    check(kind, "caught up: every lost line stands right before a rename", all(any(m - g <= x < m for m, g in zip(marks, gaps)) for x in lost), True)
    check(kind, "caught up: WARN lines", len(e.lines("file replaced (inode")), lambda x: x >= 7); check(kind, "caught up: error counters", counters(e), []); e.stop()
    # Killed with lines read and not yet in a batch, renamed while it is down. An orderly stop archives them first.
    for sig, name, want in ((signal.SIGKILL, "killed", 0), (signal.SIGTERM, "stopped in order", 100)):
        e = E(kind, ["app.log"], 100, 45); f = e.src / "app.log"; e.start(); time.sleep(3); put(f, "read", 100); time.sleep(3); first = e.count("read-")
        e.p.send_signal(sig); e.p.wait(60); f.rename(e.src / "app.log.1"); put(f, "after", 100); e.start(); ok = e.wait(lambda: e.count("after-") >= 100, 70); time.sleep(3)
        check(kind, f"{name} with 100 lines read and no batch due, renamed while down: archived before, archived later, new file read", [first, e.count("read-"), ok], [0, want, True]); e.stop()
    # process-once: what was written since the run before.
    e = E(kind, ["app.log"]); f = e.src / "app.log"; put(f, "before", 100); c1 = e.sub("process-once", "--source", once)[0]
    put(f, "unread", 1000); f.rename(e.src / "app.log.1"); put(f, "after", 100); c2, out, err = e.sub("process-once", "--source", once)
    check(kind, "process-once: exit codes, before, unread, after", [c1, c2] + [e.count(x) for x in ("before-", "unread-", "after-")], [0, 0, 100, 0, 100])
    check(kind, "process-once: WARN lines on stderr", [l[28:200].replace(str(e.src), "SRC") for l in err.splitlines() if " WARN " in l and "manifest.write_version is not set" not in l], lambda x: len(x) == 1 and "file replaced (inode" in x[0]); say(kind, "      stdout:", out.strip().replace("\n", " || ")[:300])
say("wrong:", len(BAD)); sys.exit(bool(BAD))
