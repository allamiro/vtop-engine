# Files and a syslog spool to object storage: VTOP, Vector and Fluent Bit (#748)

Use cases (b) and (d) of [#744](https://github.com/allamiro/vtop-engine/issues/744): append-only files
and a syslog spool, delivered into object storage, with the crash safety of each tool measured by an
independent checker. #595's rules 1 to 10 and #744's rules 11 to 21 apply. The shared code (registry,
schema, plan, resumable runner, checker, S3 tap, kill schedule, cgroup sampler, report) is
[`benchmarks/compare_common/`](../compare_common/).

| system | profile | what "committed" means, from its docs |
|---|---|---|
| Fluent Bit 5.2.0 `tail` -> `s3` | `durable`: `storage.type filesystem`, `db.sync full`, `storage.sync full` (its docs give `db.sync full` "a high I/O performance cost"; both default to `normal`) | offsets in the `db` SQLite file; after an unexpected stop "at-least-once", the offset may trail the processed position; the S3 output re-sends what is left in `store_dir` and states no formal guarantee. It has no "retry without limit" (`no_limits` is capped to 5), so `retry_limit` is a number no run reaches: a chunk that used its retries up is set aside, never uploaded |
| VTOP (commit under test) File and Syslog-spool sources, `s3_native` | `strong` (default) | the cursor moves only after the object and its manifest are verified; a partial trailing line is never committed |
| Vector 0.61.0 `file` (fingerprint: its default, `checksum`) -> `aws_s3` | `acks` (sink acknowledgements, memory buffer, `when_full: block`) and `disk-buffer` | with acknowledgements and a memory buffer the checkpoint advances after delivery; with a disk buffer, once the event is in the buffer (synced every 500 ms) |
| OpenTelemetry Collector 0.165.0 (optional, off in the shipped plans) | `file-storage` | per the receiver's stored offset and the exporter's persistent queue; the exporter is alpha |

Configurations: [`tools/`](tools/), one file per system and profile, and one for the cells a profile runs with a file of
its own (`CELL_CONFIGS` in [`run.py`](run.py): Fluent Bit's `durable-live.conf`, below), with a comment per setting naming
the documentation page and the telemetry setting stated. `run.py` refuses to start when one differs from
`HEAD`, and the CSV carries each file's sha256.

## What a run does

Each system run is its own Compose project ([`compose.yml`](compose.yml)) on fresh volumes:

1. The lab MinIO (`docker/minio`, built from source; upstream archived) and the **generator**
   ([`generator.py`](generator.py)) start. The generator is the only writer of the spool and owns every
   rotation: seeded RFC 5424 lines of 200 bytes, each with a unique `id=vtb-<run tag>-<seq>`, into
   `/spool/<source>/app.log`, rotated by size. `rename` moves `app.log` to `app.log.<k>` and creates a
   new one; `copytruncate` copies it to `app.log.<k>` and truncates it in place. Rotated files are never
   deleted: they are the source of truth.
2. The tool starts in its limit class (2 CPUs and 2 GiB, no swap; 1 CPU on a hosted runner), reading the
   spool volume read-only, its state on its own volume. Every tool is given the same pattern, the active
   file and its rotated names (`app.log*`), because the backlog is in rotated files before the tool starts.
   The one exception is Fluent Bit in `live` and `live-check`: its documentation says that `path` must not match
   rotated files, or "the rotated file would be read again and lead to duplicate records", and those cells start on an
   empty spool, so it is given `app.log` alone there. In the other cells it reads a copytruncate copy a second time,
   and that is the cell's price for it, not a fault of its rotation handling. A tool that exits at start is a `refused` row with its own
   error; a configuration that cannot be written is a `refused` row, never a weaker one.
3. The cell runs (below), then the run waits for **quiescence**: at least one object and no new object
   for 75 s (one 60 s batch age and margin).
4. The **checker** mirrors the tool's prefix and counts gaps, duplicates, torn and orphan objects
   against the generator's sequence numbers. It never reads a tool's state.

| cell | class | what |
|---|---|---|
| `smoke` | correctness | 10,000 lines across rotated files; every line present exactly once, or the tool is `failed` and nothing is timed |
| `drain` | performance | a 4 GiB backlog across rotated files; lines/s and MiB/s of source bytes, CPU-seconds per GiB and sampled peak RSS (the tool's cgroup), store requests per GiB (MinIO's own counters) |
| `live` | performance | the generator at 50% of the slowest tool's median drain rate for the variant; 2 min warm-up, 10 min measured; write-to-visible p50 and p99 per line, and the lines archived twice as a share of the lines written (shown for a tool that did not keep up too) |
| `live-check` | correctness | the `live` cell's path at a rate its plan fixes, on any host: the counts, `offered_rate`, `achieved_rate` and `sustained`, and no latency. The `hosted-live` plan runs it at a rate the generator can write and at one it cannot. Its window there is two minutes, so `sustained` says little about a tool that uploads once a minute, and `assert_live` does not judge it. Read `duplicates` in this cell and in `live`: the rotated names match VTOP's and Vector's patterns, so a file renamed under load can be read twice. VTOP's file source resumes a renamed file at its last committed byte, so what it had read and not yet committed is archived again under the new name ([ARCHITECTURE](../../docs/ARCHITECTURE.md), "While the engine runs, by rename"). Its syslog spool source does not follow a rename and archives the whole spool again ([known limitations](../../docs/reference/limitations.md#known-limitations)), so its duplicates are higher. Times to store-visible use a line's first copy |
| `crash-K1`, `crash-K2` | correctness | through the S3 tap: `kill -9` at the start of the Nth object PUT (K1) or right after the store answered it (K2; a PUT answered with an error does not fire it); a bucket-level PUT such as VTOP's CreateBucket at every start is not counted (#748); restart; three kills planned per run. A run whose tool went idle before every trigger fired keeps its observed counts and `kills_planned` in the CSV, is left out of the crash totals, and the report names it |
| `crash-K3` | correctness | `kill -9` at a seeded time after each (re)start |
| `crash-K4-rotation` | correctness | the harness rotates the active file at a seeded moment and the kill follows inside a seeded window (0 to 500 ms); then lines are written to the new file and the tool restarts |
| `down-while-rotating` | correctness | the tool drains a third, is stopped, the file is rotated twice with lines written after each, the tool starts; a run where the tool was running at a rotation is `refused` |

Variants: `source` (`file`: VTOP's File source; `syslog-spool`: VTOP's Syslog-spool source; the other
tools read both with the same input) and `rotation` (`rename`, `copytruncate`). The drain and live cells of
`full` run on both sources for every tool. The crash and rotation cells of `hosted-crash`, `hosted-rotation` and
`full` run on `file`; `hosted-spool` and `full-spool` run them on `syslog-spool`, for VTOP alone.

**Where the kills of a spool run fall.** A kill before the first archived line says nothing about lines that the engine
holds for done. The hosted run of v0.11.1 had only such kills: K1 and K2 came at the 1st to 3rd PUT, and K3 and K4 before
the first batch was old enough. VTOP has 8 batches on the wire, and each sends its object, then its manifest, and keeps
its place until both are verified. So the first 8 PUTs can all be objects, and by the 17th at least one batch is
archived. `full-spool` and `jan-spool-correct` draw N from 6 to 20, `hosted-spool`, with fewer files, from 3 to 12.

K3 goes by time after each start. By default that is 5 to 40 seconds, and a VTOP that has all lines archived by then is
killed with nothing to do. A hosted run had its 1,600,000 lines of the spool archived 1.3 to 6.6 s after the start, and
its first K3 kills came at 22.6 to 31.4 s. `hosted-spool` now draws from 2 to 3.5 s. `full-spool` and
`jan-spool-correct` have 6,000,000 lines and draw from 4 to 7 s: their batches are twice as large, 8 of them are
compressed at once on two CPUs, and on the dedicated host the first of such batches was committed 3.3 to 3.4 s after the
start (v0.12.7, on files).

No such time is known for the spool on that host. In the December round all three of VTOP's spool drains (v0.12.7, 21
million lines, 2 GiB of memory) were killed for memory before the first commit. Since v0.12.10 one read pass of the
spool source is bounded ([#1169](https://github.com/allamiro/vtop-engine/pull/1169)): on a hosted runner 65 spools of 64
MiB were archived under 2 GiB with a peak of 550 MB. That has not been run on the dedicated host, so its first K3 run
shows whether these seconds fit.

Work that is archived is not done again, so the three kills of a run add up. At the speeds measured they still leave
lines to archive after the third.

`python3 -m spool_compare.assert_kill_points <run>` (from `benchmarks/`) judges all this. It exits 1 when a VTOP row
lost or spoilt a line. It exits 3 when such a row has no result or fewer kills than planned, when
`kills.csv` lists other kills than the row counts, or when one of K1, K2 and K3 has no kill with some of
the lines archived and some not. In the last case the rows stay valid.

These keep their kill points:

- **The plans that compare tools** (`hosted-crash`, `full`, `jan-files-correct-*`), since every tool gets the same
  schedule. Fluent Bit and Vector write no manifests, and three kills at the 20th PUT would not be reached. K3 has its
  default of 5 to 40 s there, which falls into the drain of the slower tools and, for VTOP, after its last line at these
  sizes. So the check says `NOT SHOWN` for K3 of `jan-files-correct-vtop`.
- **K4**, everywhere. In the hosted run VTOP had archived every line written so far at each K4 kill. So the cell tested
  the rotation and the lines written while the tool was down, not a rotation with unread lines. The check prints K4 and
  does not judge it.

**A live cell is refused when its generator cannot write the rate.** Before the tool starts, the runner runs the
generator flat out for five seconds (the same writer, line size, rotation and volume, in a directory no tool reads)
and measures the last four. A rate above 0.8 of that is a `refused` row that names both figures; an accepted row
carries the capacity and the rate really written in its `note`. A run whose generator still wrote more than 5% under
the rate in the measured window is refused too, right after the load. A `live` row refused either way ends the run with
an exit code of its own ([Exit codes](#exit-codes)). The rules are in [`compare_common/capacity.py`](../compare_common/capacity.py).

## The January round, by source

The `jan-*` plans are the dedicated host's rounds of January 2027. Each states its `expected_rows` and
`projected_hours`, and the runner refuses one whose cells no longer add up to them. The hours hold the 60 seconds each
plan sleeps between runs (its `cooldown_seconds`; `--cooldown-seconds` overrides it).

| plan | what | rows | projected |
|---|---|---|---|
| `jan-drain-spool` | the 4 GiB drain on both sources, the three tools, Vector in both profiles | 32 | 4.5 hours |
| `jan-drain-spool-vtop` | the same drain on the syslog spool alone, VTOP | 4 | 0.6 hours |
| `jan-live` | the live cell on both sources, the three tools (Vector `acks`), at half the slowest tool's December drain rate for the source | 24 | 5.8 hours |
| `jan-spool-correct` | the full-size kill and rotation cells on the syslog spool, VTOP | 22 | 3.2 hours |
| `jan-files-correct-vtop` | the same on files, VTOP | 22 | 3.2 hours |
| `jan-files-correct-others` | the same on files, Fluent Bit and Vector in both profiles | 66 | 9.7 hours |

**No drain of a syslog spool by VTOP has passed on the dedicated host yet.** All three of the December round (v0.12.7)
were killed for memory. `jan-drain-spool-vtop` repeats them on a later release at the same size and limits: 21,474,836
lines in files of 64 MiB, 2 CPUs, 2 GiB and no swap. It is a stage of `january-a1`; `jan-drain-spool` keeps the
comparison of the tools. `python3 -m spool_compare.assert_drained <run>` (from `benchmarks/`) judges it. It exits 1 when
VTOP lost or spoilt a line, was killed for memory, ended by itself, or had stored nothing after the plan's 12 minutes. It
exits 3 when a row is missing, not `ok` for another reason or does not say, when
VTOP was not running at the end of a drain, and when a drain had other lines than the plan or a tool more than those
limits. It prints the limits and each drain's sampled peak memory. A drain that fails has no peak: its row says how the
tool ended. Lines are counted by id, not compared byte for byte.

| VTOP source | covered by | not covered in this round |
|---|---|---|
| `file` | `jan-drain-spool`, `jan-live`, `jan-files-correct-vtop` | live with `copytruncate` |
| `file` in whole-file mode | no plan here or in `archive_compare` | everything: [`link_compare`](../link_compare/) is its harness |
| `syslog_spool` | `jan-drain-spool-vtop`, `jan-drain-spool`, `jan-live`, `jan-spool-correct` | live with `copytruncate`; Vector and Fluent Bit under kills (they read both directories with one input, so `jan-files-correct-others` is their result) |
| `kafka` | `jan-kafka-correct` in [`archive_compare`](../archive_compare/README.md) | drain and live (December's `dec-drain` and `dec-live`, on v0.12.7, are the latest) |

`dec-drain` is the December 2026 run `spool-v0127-drain` as it was run; a test compares it with the plan that run
recorded.

## Run it

Needs Docker with Compose v2 and Python 3.9+. Plans are in [`plans.json`](plans.json); every flag is
checked before any Docker work.

```bash
# What a plan owes and how long it is projected to take.
python3 benchmarks/spool_compare/run.py --plan full --dry-run

# A round of January, by name; and December's drain as it was run.
python3 benchmarks/spool_compare/run.py --plan jan-live
python3 benchmarks/spool_compare/run.py --plan dec-drain

# Whether a hosted-live run accepted the possible rate and refused the impossible one.
(cd benchmarks && python3 -m compare_common.assert_live spool_compare/results/spool-<stamp>)

# The smoke plan: every tool, tiny data, minutes (laptop or CI). Builds vtop-compare:<engine tree> from
# docker/Dockerfile if it is not there yet.
python3 benchmarks/spool_compare/run.py --plan smoke --host-class laptop

# The full plan on the dedicated Linux host, in resumable pieces.
python3 benchmarks/spool_compare/run.py --plan full --budget-minutes 180 --cooldown-seconds 60
python3 benchmarks/spool_compare/run.py --plan full --resume spool-<stamp> --budget-minutes 180
# (a resume reads the plan, the --tools selection and the host class the run recorded; repeating one that
# disagrees is refused, and so is a --plans file whose plan of that name is another one)

# What a run directory still lacks: exit 0 when complete, 2 with the missing keys listed.
python3 benchmarks/spool_compare/run.py --check benchmarks/spool_compare/results/spool-<stamp>

# Charts and docs/benchmarks/spool-comparison.md, with the pinned plotting stack.
python3 -m pip install --require-hashes -r benchmarks/kafka_compare/requirements-report.txt
python3 benchmarks/spool_compare/report.py benchmarks/spool_compare/results/spool-<stamp>
python3 benchmarks/compare_common/regenerate.py      # every committed run, as CI's drift check does
```

On a host whose Docker address pools are used up by other projects' networks ("all predefined address
pools have been fully subnetted"), set `VTOP_LAB_SUBNET` (for example `10.207.48.0/24`, one not in use)
and each run's lab network takes that subnet.

The store's Compose service is not named `minio`: tools dial the alias `minio`, and in crash cells the S3 tap
takes that alias while the store keeps `minio-real`. A service name is a DNS name too, so a service called
`minio` would answer beside the tap and let a request skip it.

The harness's own listings (it polls the bucket to know when a tool is quiet) are requests to the store whose
counters give each tool's request cost. They are measured once at an idle moment and taken out of the counts, at
the price of one listing per poll; that price is an upper bound for the early polls, so a tool's LIST count can be
understated but does not grow with the length of the run.

The correctness plans also run on a GitHub-hosted runner:
[`spool-compare.yml`](../../.github/workflows/spool-compare.yml) (`workflow_dispatch` with
`plan` = `smoke`, `hosted-crash`, `hosted-rotation`, `hosted-spool` or `hosted-live`; `smoke` nightly). The run directory
is uploaded as an artifact; a data PR commits it under `results/` by hand.

## Exit codes

| code | what it means | what to do |
|---|---|---|
| 0 | every row the plan owes is there, and every `live` row was offered its rate | read the rows: a `failed` or `refused` row for any other reason is a result, and still 0 |
| 2 | nothing was run (the reason is on stderr), or rows are missing or break the schema (`--check` lists them) | a run its `--budget-minutes` stopped ends like this: `--resume` it |
| 3 | complete, but in at least one `live` row the generator fell short of the rate beside the tool | `--resume` it: those rows, and only those, are taken out (`events` in `environment.json` keeps each with its reason) and run again |
| 4 | complete, but at least one `live` row asks for more than 0.8 of what this host's generator writes flat out | a resume does not help, since it runs the same plan on the same host: start a new run with a lower `rate` in a plans file of your own (`--plans`), or on a faster host |

`--check` gives the same codes. `live-check` rows, which are refused on purpose, never cause 3 or 4. A queue that goes
on to its next stage only after a 0 stops at a live round that measured nothing.

## Output

`results/<run-id>/spool.csv` (one row per system, profile, cell, variant and repetition; the columns are
`compare_common.schema`'s plus [`kind.py`](kind.py)'s), `kills.csv` (one row per kill: kind, trigger, the
Nth PUT or the seeded time, kill and restart times, the seconds from that restart to the first object the
tool wrote before the next kill, or that there was none, the tool's last log line, the row's `source` and
`rotation`, and `records_archived_before`: how many lines were archived when the kill came, 0 included; the CSV's
`seconds_to_first_object_after_restart` is the median over the run's restarts, one with no object counted as
the longest), `environment.json` (host,
Docker VM, limits, image digests, every configuration verbatim with its sha256, the telemetry statement
and the durability settings of each tool (`durability`, e.g. Fluent Bit's `storage.type` and `db.sync`),
the plan, the command that started the run and one more per resume (`commands`; a path outside the repository keeps
only its last part), the deviations), and `logs/<key>/` (the tool's log, the tap trace in K1 and K2, the
generator's state, the bucket snapshot the checker read,
[what is kept of it](../archive_compare/README.md#what-is-kept-of-the-bucket) and the list of missing and repeated
lines; the hosted workflow uploads the snapshots on their own, and
only when the job failed).

Every row's `note` ends with how the tool's container was at the end, and says whether the kernel killed it for memory;
`memory_kills` holds how often. A tool killed for memory did not get a fair run at that limit, and the row says so.
`unnamed_only` counts VTOP's lines whose only copies lie in objects that no manifest names. VTOP does not hold those for
archived, so more than 0 is a loss even where `gaps` is 0. `gaps` and `duplicates` take every object, as for the other
tools and as in every table before. `altered_lines` counts VTOP's stored lines that are not byte for byte what the
generator wrote for the id in them; it is blank for the other tools, which wrap a line, and in timed cells.

## Deviations (rule 15), recorded in every run's `environment.json`

- VTOP stores each line as read; Vector and Fluent Bit wrap each line in JSON (their documented JSON
  output). The checker reads the id token in either form; MiB/s is of source bytes.
- Fluent Bit's closest settings to "about 32 MiB or 60 s" are `total_file_size 32M` and
  `upload_timeout 60s`.
- Rotated names are `app.log.<k>` with k never reused (no shifting of `.1` to `.2`), so no file is
  renamed twice.
- Time to store-visible uses the generator's write time and MinIO's LastModified (ms), both on the Docker
  VM's clock.

## Where it runs

- **Laptop**: tests, `--plan smoke`, charts. No `drain`, no `live`.
- **Hosted runner**: `smoke`, `hosted-crash`, `hosted-rotation`, `hosted-spool`, `hosted-live` (correctness only).
- **Dedicated Linux host**: `--plan full` (projected 20.6 hours by `plan.py`'s per-run estimates),
  `--plan full-spool` (2.9 hours) and the `jan-*` plans above. `--plans FILE` reads another plans file.

## Known limits

- **The nightly smoke's job result.** `run.py` exits 0 when the run directory is schema-valid and complete,
  and a `failed` or `refused` row is complete. A tool that loses lines or whose configuration is rejected in
  the smoke is therefore a recorded row (every later cell of that tool is `refused` behind it), not a red
  job: whoever reads the nightly artifact (`spool.csv`, or `--check`'s "problem" lines) sees it, the job
  itself does not turn red. The diagnostic rows are kept on purpose; a nonzero exit for an unsuccessful smoke
  is not made yet.
