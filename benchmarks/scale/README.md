# File count and data volume: what they cost the engine (#736)

The measurements behind [docs/operate/sizing.md](../../docs/operate/sizing.md). Each point is a fresh work
directory: `files` source files of `file_bytes` each (128-byte lines), `files_per_dir` to a directory, a new
SQLite ledger and a new `localfs` store. The harness drives a released or built `vtopctl` and never imports
or builds engine code.

| step | command | what is measured |
|---|---|---|
| `discover` | `vtopctl discover` | engine start and one glob of every source file |
| `archive` | `vtopctl run`, then SIGTERM | time until the ledger shows every file committed to its end (polled), and the process's peak memory and CPU |
| `idle_pass` | `vtopctl process-once --source file` | recovery and one pass that finds nothing new |
| `audit_coverage` | `vtopctl audit-coverage` | the coverage audit over the ledger alone |
| `audit_coverage_storage` | `vtopctl audit-coverage --check-storage` | the same, plus one HEAD per object and manifest |
| `scrub` | `vtopctl scrub` | every committed object and manifest read back and verified |

After the archive the ledger's row count and file sizes (`state.db` and its WAL) and the store's files and
bytes are recorded. Peak memory is `wait4`'s `ru_maxrss` for the process: the kernel's own peak, not a sample.
A step is `ok` only if it exits 0 and its output accounts for every file; otherwise it is a `failed` row with
the reason and the point's later steps are `skipped`. A failed point is kept: it is where the tested range ends.

## Run it

```bash
python3 benchmarks/scale/run.py --profile files --dry-run                 # the points, the space each needs
python3 benchmarks/scale/run.py --profile smoke --vtopctl target/debug/vtopctl
python3 benchmarks/scale/run.py --profile files --vtopctl /path/to/vtopctl --work-root /data/scratch
python3 benchmarks/scale/run.py --profile volume --vtopctl /path/to/vtopctl --work-root /data/scratch
python3 benchmarks/scale/run.py --files 50000 --file-bytes 8192 --vtopctl /path/to/vtopctl
python3 benchmarks/scale/run.py --check benchmarks/scale/results/<run-id>  # exit 0 when complete, else 2
```

Profiles are in [`profiles.json`](profiles.json): `smoke` (seconds, any host; CI runs it on every change to the
engine's file, ledger, upload or CLI code), `files` (1,000 to 1,000,000 files of 4 KiB) and `volume` (16 files of
1 MiB to 256 MiB). `--work-root` should be on the filesystem you want measured; it is recorded.

Refused, exit 2, before anything is written: no executable `vtopctl` or one whose `--version` fails; an unknown
profile; more than 1,000,000 files or 4 GiB a file, or a size that is not a whole number of lines; an existing
run directory; less free space or fewer free inodes than the largest point may need; a Python whose SQLite
has no JSON functions.

## Output

`results/<run-id>/` holds `environment.json` (host, CPU, memory, kernel, filesystem, the binary's version and
sha256, the engine config with `<work>` for the paths, the conditions and deviations, `complete`), `points.csv`
and `steps.csv` (columns in [`schema.py`](schema.py)), and `logs/` with the tail of a failed step's output.

## The page

```bash
python3 benchmarks/scale/report.py                 # docs/operate/sizing.md from the committed runs
python3 benchmarks/scale/report.py --check-run DIR # what rows an uncommitted run would draw; writes nothing
```

The page is drawn from committed runs only. A committed run missing a file, edited on disk, or incomplete is
refused; an uncommitted run is ignored; with no run the page says nothing is measured. CI regenerates the page
and fails when it differs from the committed one. Big runs (the `files` and `volume` profiles) need a dedicated
host and are committed by hand in a data PR.
