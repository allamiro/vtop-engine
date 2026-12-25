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
   The rename cells use `app.log` alone for every tool. Fluent Bit also uses it in `live` and `live-check`: its documentation says that `path` must not match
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
| `rename-while-running`, `rename-while-stopped` | correctness | `app.log` becomes `app.log.1`, with lines in it that the tool has not read, while the tool watches `app.log` alone: [below](#a-rename-that-no-pattern-matches) |

Variants: `source` (`file`: VTOP's File source; `syslog-spool`: VTOP's Syslog-spool source; the other
tools read both with the same input) and `rotation` (`rename`, `copytruncate`; `rename-unmatched` in the rename
cells and the smoke before them). The drain and live cells of
`full` run on both sources for every tool. The crash and rotation cells of `hosted-crash`, `hosted-rotation` and
`full` run on `file`; `hosted-spool` and `full-spool` run them on `syslog-spool`, for VTOP alone.

**A live cell is refused when its generator cannot write the rate.** Before the tool starts, the runner runs the
generator flat out for five seconds (the same writer, line size, rotation and volume, in a directory no tool reads)
and measures the last four. A rate above 0.8 of that is a `refused` row that names both figures; an accepted row
carries the capacity and the rate really written in its `note`. A run whose generator still wrote more than 5% under
the rate in the measured window is refused too, right after the load. A `live` row refused either way ends the run with
an exit code of its own ([Exit codes](#exit-codes)). The rules are in [`compare_common/capacity.py`](../compare_common/capacity.py).

## A rename that no pattern matches

Every other cell gives each tool `app.log*`. That matches the rotated names too, so a line that was unread when its
file was renamed is found under the new name, and a tool that would lose it does not show it. In these two cells each
tool watches `app.log` alone (the `-active` profiles, which otherwise are the profiles they are named after):

1. The tool archives a third of the lines, to quiescence.
2. The harness **holds** the tool: frozen with `docker compose pause` in `rename-while-running`, stopped in
   `rename-while-stopped`. It appends the second third to `app.log`, renames that file to `app.log.1`, creates a new
   `app.log` and writes the last third there.
3. The tool goes on, or is started again. The run waits for its first new object, then for quiescence.

The freeze stands for a tool that has not come to those lines yet. It makes them certainly unread without looking into
any tool, and the tool keeps its process, its memory and the files it held open.

What each tool is set to do, and what follows from its documentation:

| tool | setting | while running | while stopped |
|---|---|---|---|
| Fluent Bit | `rotate_wait 30` (default 5): seconds a renamed file is still read. Its documentation says `path` must not match the rotated names, so `app.log` alone is what it recommends | follows | cannot, by design: files are found by `path` at the start |
| Vector | `rotate_wait_secs`, default no limit: the open file is read to its end | follows | cannot, by design: files are found by `include` at the start; its documentation recommends to include the first rotated name |
| VTOP | none. Its documentation says to have a pattern match the rotated names, and lists what it does not follow as a [known limitation](../../docs/reference/limitations.md) | `file`, whole-file mode too: follows, through the descriptor it kept ([ARCHITECTURE](../../docs/ARCHITECTURE.md#a-file-renamed-to-a-name-no-pattern-matches)), in an engine built after v0.12.13. `syslog_spool`: a missing line is a loss | a missing line is a loss |

- **By design.** Where a tool's documentation rules the case out, the row's note starts with `BY DESIGN`, and a chart
  says that with the number of lines instead of counting them as lost. This covers the unread lines of the renamed
  file and nothing else: one line missing from anywhere else makes the row an ordinary loss. VTOP never gets the
  label. For it the gap is a limitation to remove, although a stopped VTOP finds its files by pattern as the others do.
- **NO RESULT.** The generator reports the inode, the size and the lines of the file it renamed. When no unread line was
  in it, when the tool was not held, or when a pattern matches the new name, the row is `refused`, its note starts with
  `NO RESULT`, and `run.py` exits non-zero.
- **The gate.** `python3 -m spool_compare.assert_unmatched <run>` (from `benchmarks/`) prints each row's verdict. It
  fails when a row gave no result, and when VTOP lost a line in a row that is not marked. **A green gate does not mean
  that VTOP lost nothing:** the rows in `KNOWN_LOSSES`
  ([`assert_unmatched.py`](assert_unmatched.py)) are marked by profile, cell and source, each with the documentation
  that states the loss, and are printed as `KNOWN LOSS`. A marked row must lose every unread line of the renamed file
  and no other line. When it keeps some or all of them the gate fails, so a mark is removed with the change that ends
  its loss. The marks are those of the engine in the same checkout: `syslog_spool` in both cells, `file` and whole-file
  mode while stopped. **VTOP up to v0.12.13 loses the lines of a file in `rename-while-running` as well**, so the gate
  is red for it ([#1201](https://github.com/allamiro/vtop-engine/pull/1201) came later). The other tools' rows are
  results, not judged.
- **The proof.** [`unmatched_proof.py`](unmatched_proof.py) runs both cells on two small readers with a known answer
  ([`control_reader.py`](control_reader.py)): one stops at the rename and must be a loss, one follows the file and must
  keep every line. Three broken setups must give `NO RESULT`.

| VTOP source | rename cells |
|---|---|
| `file` | `hosted-unmatched`, `jan-unmatched` |
| `file` in whole-file mode | `hosted-unmatched-whole-file`: `strong-active` with `whole_file: true`. The other tools have no such mode. It has no large plan: a file above `batching.max_bytes` is refused |
| `syslog_spool` | `hosted-unmatched`, `jan-unmatched` |
| `kafka` | cannot have the case: a topic has no file names |

Not covered: a kill right after the rename, and lines that were read but not yet archived at the rename. In these cells
nothing is in flight when the tool is held.

## The January round, by source

The `jan-*` plans are the dedicated host's rounds of January 2027. Each states its `expected_rows` and
`projected_hours`, and the runner refuses one whose cells no longer add up to them. The hours hold the 60 seconds each
plan sleeps between runs (its `cooldown_seconds`; `--cooldown-seconds` overrides it).

| plan | what | rows | projected |
|---|---|---|---|
| `jan-drain-spool` | the 4 GiB drain on both sources, the three tools, Vector in both profiles | 32 | 4.5 hours |
| `jan-live` | the live cell on both sources, the three tools (Vector `acks`), at half the slowest tool's December drain rate for the source | 24 | 5.8 hours |
| `jan-spool-correct` | the full-size kill and rotation cells on the syslog spool, VTOP | 22 | 3.2 hours |
| `jan-files-correct-vtop` | the same on files, VTOP | 22 | 3.2 hours |
| `jan-files-correct-others` | the same on files, Fluent Bit and Vector in both profiles | 66 | 9.7 hours |
| `jan-unmatched` | the rename cells on both sources, the three tools, 100 MB unread at the rename | 42 | 4.6 hours |

| VTOP source | covered by | not covered in this round |
|---|---|---|
| `file` | `jan-drain-spool`, `jan-live`, `jan-files-correct-vtop` | live with `copytruncate` |
| `file` in whole-file mode | no plan here or in `archive_compare` | everything: [`link_compare`](../link_compare/) is its harness |
| `syslog_spool` | `jan-drain-spool`, `jan-live`, `jan-spool-correct` | live with `copytruncate`; Vector and Fluent Bit under kills (they read both directories with one input, so `jan-files-correct-others` is their result) |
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

# The rename cells: the proof that they tell a loss from no loss, a run, and the gate on its rows.
python3 benchmarks/spool_compare/unmatched_proof.py
python3 benchmarks/spool_compare/run.py --plan hosted-unmatched --host-class laptop
(cd benchmarks && python3 -m spool_compare.assert_unmatched spool_compare/results/spool-<stamp>)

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
`plan` = `smoke`, `hosted-crash`, `hosted-rotation`, `hosted-spool`, `hosted-live`, `hosted-unmatched`,
`hosted-unmatched-whole-file` or `unmatched-proof`; `smoke` nightly). The run directory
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

## Deviations (rule 15), recorded in every run's `environment.json`

- VTOP stores each line as read; Vector and Fluent Bit wrap each line in JSON (their documented JSON
  output). The checker reads the id token in either form; MiB/s is of source bytes.
- Fluent Bit's closest settings to "about 32 MiB or 60 s" are `total_file_size 32M` and
  `upload_timeout 60s`.
- Rotated names are `app.log.<k>` with k never reused (no shifting of `.1` to `.2`), so no file is
  renamed twice.
- In the rename cells every tool watches `app.log` alone, and the harness renames it once; no file is rotated by size.
- Time to store-visible uses the generator's write time and MinIO's LastModified (ms), both on the Docker
  VM's clock.

## Where it runs

- **Laptop**: tests, `--plan smoke`, charts. No `drain`, no `live`.
- **Hosted runner**: `smoke` and the `hosted-*` plans (correctness only), and the proof of the rename cells.
- **Dedicated Linux host**: `--plan full` (projected 20.6 hours by `plan.py`'s per-run estimates),
  `--plan full-spool` (2.9 hours) and the `jan-*` plans above. `--plans FILE` reads another plans file.

## Known limits

- **The nightly smoke's job result.** `run.py` exits 0 when the run directory is schema-valid and complete,
  and a `failed` or `refused` row is complete (a rename cell without a result is the exception). A tool that loses lines or whose configuration is rejected in
  the smoke is therefore a recorded row (every later cell of that tool is `refused` behind it), not a red
  job: whoever reads the nightly artifact (`spool.csv`, or `--check`'s "problem" lines) sees it, the job
  itself does not turn red. The diagnostic rows are kept on purpose; a nonzero exit for an unsuccessful smoke
  is not made yet.
