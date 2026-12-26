# File count and data volume: what they cost the engine (#736)

The measurements behind [docs/operate/sizing.md](../../docs/operate/sizing.md). Each point is a fresh work
directory: `files` source files of `file_bytes` each (128-byte lines), `files_per_dir` to a directory, a new
SQLite ledger and a new `localfs` store; `--ledger postgres` and `--store s3` replace either (see
[PostgreSQL and S3](#postgresql-and-s3)). The harness drives a released or built `vtopctl` and never imports or
builds engine code.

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
Linux counts it from no less than the peak of the process that forked the command, so each command is started by a
small process of its own (`spawn.py`), whose peak of a few MB is recorded beside it (`floor_rss_bytes`). The page
gives a figure that is not clearly above that as "at most".
A step is `ok` only if it exits 0 and its output shows it did its whole job (every source discovered, every
file committed to its end, an idle pass that reports `no records available`, every file's source unit audited,
every committed batch scrubbed), and its stderr reports no read that failed; otherwise it is a `failed` row with
the reason. An archive that did not commit every file leaves the point's later steps nothing to read, so they are
`skipped`; any other failed step does not stop the rest. A
failed point is kept, and the harness still attempts the plan's later points: "tested up to" on the page is
the largest point at which a step passed, and a larger failed point is named beside it.

An engine before v0.12.6 may hold a descriptor for every file of a pass. Past the limit on open files it logs a
line for each file it could not open, goes on, exits 0 and can still print `no records available`, so a run under
a low limit measures passes that read a part of the files, and takes less memory for it. The harness therefore
sets its soft limit, which the engine inherits, to 1,048,576, or to the hard limit when that is lower; it refuses
to start when that is not above the largest point's file count, and says how to raise it. `--open-files N`
measures another limit on purpose: a low one is marked in `environment.json` (`low_open_files`), and the page
refuses the run. The limit is in each row's conditions on the page.

The archive's end is found by polling the ledger, so its wall time is late by up to one poll interval and the
poll's own query time; the interval is 0.1 s at 10,000 files or fewer (0.5 s with a PostgreSQL ledger), growing with the ledger (files / 100,000 s)
to 10 s at a million. Each archive row's detail names its interval.

The measured processes run without `RUST_LOG` or any `VTOP_*` or `OTEL_*` variable from the caller's
environment: a metrics listener, an OTLP export or a failpoint would add load that the run does not record.
`environment.json` says so.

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
engine's file, ledger, upload or CLI code), `files` (1,000 to 1,000,000 files of 4 KiB), `volume` (16 files of
1 MiB to 256 MiB), and the `hosted-*` ones, whose limits fit a GitHub-hosted job. `--work-root` should be on the filesystem you want measured; it is recorded.

Refused, exit 2, before anything is written: no executable `vtopctl` or one whose `--version` fails; an unknown
profile; more than 1,000,000 files or 4 GiB a file, or a size that is not a whole number of lines; an existing
run directory; less free space or fewer free inodes than the largest point may need, or with `--keep-work`
all of them (counting each source's six partition directories in the store); a PostgreSQL or S3 server that is
not named, or a PostgreSQL server that does not answer; a Python whose SQLite has no JSON functions.

Say what the binary is, or the page refuses the run: `--release TEXT` for a published release's file or image,
`--unreleased COMMIT` for a build. A run of an unreleased build is for checking a change, never for the page.
`--shared-host TEXT` marks a host shared with others: the page then states no rate for the run.

## PostgreSQL and S3

```bash
export SCALE_POSTGRES_URL=postgres://vtop:PASSWORD@127.0.0.1:5432/vtop
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
python3 benchmarks/scale/run.py --profile files --vtopctl /path/to/vtopctl --release "release image ..." \
  --ledger postgres --ledger-note "which server, which settings" \
  --store s3 --s3-endpoint http://127.0.0.1:9000 --store-note "which server"
```

The servers are yours to start; the steps and what makes one `ok` are the same. Each point gets a PostgreSQL
database of its own (created, migrated with `vtopctl migrate`, dropped afterwards; the role needs `CREATEDB`, and
`psql` must be on `PATH`) and a bucket of its own, which the engine creates and the harness leaves behind. The
published archives are built without PostgreSQL: take `vtopctl` from the release's container image. The figures
are the engine's alone: a server's memory, CPU and disk are in none of them. The ledger's size is its tables with
their indexes, dead rows included; the store's is what the bucket lists. The space check covers `--work-root` as if
the store were there, not the servers' own disks.

## On a GitHub-hosted runner

`.github/workflows/scale-hosted.yml` (dispatch only) downloads a published release, verifies it, runs a profile on
either ledger and either store, and uploads the run directory. It is good for peak memory, row counts, sizes and
whether a point finishes. It is not good for throughput: the runner is shared with unknown neighbours, and the
servers run on it too. The workflow's header has the time, memory and disk each profile may take. It can also build
a commit, to check a change before a release; the run and the artifact are then marked unreleased. `open_files`
sets a low limit on purpose, and the run's name says which.

## Two releases compared

```bash
python3 benchmarks/scale/pair.py --bin v0.12.5=/path/to/vtopctl --bin v0.12.7=/path/to/vtopctl --work DIR --out DIR
```

Runs on two machines do not say which release is faster. [`pair.py`](pair.py) runs both in one job, in the order old,
new, new, old, old, new at `--files` (100,000) and once each at `--large` (300,000), and measures the archive and the
idle pass. Every archive starts with a new ledger, source and store, and with only its source files in the page cache;
emptying the cache needs `sudo` on Linux. `runs.csv` has a row for each run, `machine.json` the CPU, the order and the
binaries' sha256, and `passes-N.csv` the new release's own log of its bounded passes, from a run at INFO that is not
compared. Commit those files, without `logs/`, to `pairs/<old>-<new>-<ledger>-<store>-<job>/`: the page draws the
archives, and refuses a pair with a failed run.

The pair of v0.12.5 and v0.12.7 ran on a GitHub-hosted runner before the script recorded checksums. Its v0.12.5
binary has the sha256 `1fadc611c3cee9fc2a225240ec44396e4da9523d8a2455611376fd5a7709e9ff`, its v0.12.7 binary
`8bff5f548ce664fb91523819aea46c738d58234703ab039fb8eb7a4c07e4841e`, both from the published x86_64 archives.

## Output

`results/<run-id>/` holds `environment.json` (host, CPU, memory, kernel, filesystem, the ledger and store, the binary's
version, sha256 and origin, the engine config with `<work>` for the paths, the conditions and deviations, `complete`), `points.csv`
and `steps.csv` (columns in [`schema.py`](schema.py)), and `logs/`:

- `point-N-STEP.stderr`, what a step wrote to stderr (the first and last 256 KiB of a longer one). It is for
  diagnosis: it stays in the hosted run's artifact and is not committed (git ignores it).
- `point-N-STEP.txt`, the tail of a failed step's output, which is committed with its run. Read it, and the failed
  step's row in `steps.csv`, for bucket, host and account names before you commit them.

## The page

```bash
python3 benchmarks/scale/report.py                 # docs/operate/sizing.md from the committed runs
python3 benchmarks/scale/report.py --check-run DIR # what rows an uncommitted run would draw; writes nothing
```

The page is drawn from committed runs and pairs only. A committed run missing a file, edited on disk, or incomplete is
refused, and so is a run of an unreleased build, or one whose limit on open files was low; an uncommitted run is ignored; with no run the page says nothing is
measured. A failed step is kept on
the page, under a warning and in its own "Failures" list: a SIGKILL the harness did not send (no deadline, no kill
after SIGTERM), at a peak RSS of 90% or more of the host's memory, is named out of memory, with the exit code, the
peak RSS and the host's memory beside it, since the harness does not read the kernel log. CI regenerates the page
and fails when it differs from the committed one. Big runs (the `files` and `volume` profiles) need a dedicated
host and are committed by hand in a data PR.
