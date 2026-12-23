"""process-once repeated over one source file larger than max_bytes: exit code, output and what is archived after each run."""
import glob, gzip, json, os, shutil, subprocess, sys
W = "/mnt/big"; LINE = b"<13>1 2026-12-23T10:00:00Z host app - - - n=%010d " 
def body(n): return b"".join((LINE % i).ljust(200, b"x") + b"\n" for i in range(n))
CASES = {  # name: (config key, extra config, --source, lines, max_records)
    "file": ("file", "", "file", 500_000, 10**8), "syslog": ("syslog_spool", "", "syslog", 500_000, 10**8),
    "file-max_records": ("file", "", "file", 500_000, 200_000), "syslog-max_records": ("syslog_spool", "", "syslog", 500_000, 200_000),
    "file-whole_file": ("file", "    whole_file: true\n", "file", 500_000, 10**8),
}
for build in ("before", "after"):
    for case, (key, extra, source, lines, records) in CASES.items():
        for js in ([], ["--json"]):
            shutil.rmtree(W, ignore_errors=True); os.makedirs(W + "/src")
            open(W + "/src/big.log", "wb").write(body(lines))
            open(W + "/c.yaml", "w").write(
                f"engine:\n  name: big\n  state_store: 'sqlite://{W}/state.db'\n  work_dir: '{W}/work'\n"
                f"batching:\n  max_records: {records}\n  max_bytes: 33554432\ncompression: {{type: gzip, level: 1}}\n"
                f"checksum: {{algorithm: sha256}}\nsources:\n  {key}:\n    enabled: true\n    paths: ['{W}/src/*.log']\n{extra}"
                f"upload:\n  backend: localfs\n  bucket: b\n  local_path: '{W}/store'\npartitioning: {{}}\n")
            for run in range(1, 7):
                p = subprocess.run(["docker", "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{W}:{W}", "--entrypoint",
                    "vtopctl", f"spool:{build}", *js, "process-once", "--source", source, "--config", W + "/c.yaml"], capture_output=True, text=True)
                stored = sum(gzip.open(f).read().count(b"\n") for f in glob.glob(W + "/store/**/*.gz", recursive=True))
                if js:
                    try: out = f"array of {len(json.loads(p.stdout))}"
                    except ValueError: out = "stdout: " + p.stdout[:300]
                else: out = " | ".join(l[:160] for l in p.stdout.splitlines() if not l.startswith("    metrics"))
                notes = [l for l in p.stderr.splitlines() if "WARN" in l or "ERROR" in l or " source(s)" in l or "left" in l]
                print(f"RESULT {build} {case} {'json' if js else 'text'} run={run} exit={p.returncode} archived={stored}/{lines} out=[{out}] notes={[n[:220] for n in notes]}", flush=True)
                if "no records available" in p.stdout or p.stdout.strip() == "[]" or p.returncode: break
