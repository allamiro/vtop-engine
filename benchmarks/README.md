# VTOP Benchmark Framework

A self-contained harness for measuring the VTOP engine under many realistic
conditions — different input volumes, file sizes, formats, batch settings,
compression, checksums, upload backends, fault injection, and long-running
workloads. It **drives the compiled `vtopctl` binary** and never imports engine
code, so benchmark logic stays fully separate from the engine.

Output is plain **CSV + JSON** under `results/<run_id>/` for later analysis, and
runs **never overwrite** prior results.

## Requirements

- The built engine binary (`target/release/vtopctl`). The runner builds it
  automatically if missing, or set `VTOPCTL_BIN=/path/to/vtopctl`.
- Python 3.9+. Optional but recommended:
  ```bash
  pip install -r benchmarks/requirements.txt   # PyYAML + psutil
  ```
  Without them the framework still runs (a minimal YAML parser handles the flat
  scenario files, and system metrics fall back to `ps`).

## 1. Start the benchmark stack (only for the MinIO backend)

In-memory scenarios (`backend: mock` / `mock_fail`) need **no** services. For
the real-upload scenario (`backend: minio`):

```bash
docker compose -f benchmarks/docker-compose.benchmark.yml up -d
# MinIO console: http://localhost:9001  (minioadmin / minioadmin)
```

Buckets are provisioned by the one-shot `minio-init` service; on the very
first boot of a fresh volume, let it exit before starting a run
(`docker compose -f benchmarks/docker-compose.benchmark.yml ps -a` shows it
`Exited (0)`) or the first upload can fail with `NoSuchBucket`. The buckets
live in the named volume from then on, so this is a first-boot wait only.

MinIO is built from source (`docker/minio/Dockerfile`) the first time and runs
as an unprivileged user. A `bench-minio-data` volume left by the older
root-run image is root-owned, and MinIO fails its health check on it: recreate
it once with `docker compose -f benchmarks/docker-compose.benchmark.yml down
-v`, which **deletes the volume and its objects**.

## 2. Generate seed data

Seed data is generated automatically per scenario, but you can also produce it
standalone:

```bash
python3 -c "import sys; sys.path.insert(0,'benchmarks'); \
from lib import seed; print(seed.generate_dataset('/tmp/seed','jsonl',1000,'small'))"
```

Size classes: `small` (1 KB–64 KB), `medium` (1 MB–10 MB), `large`
(100 MB–1 GB), `mixed`. Formats: `jsonl`, `csv`, `txt`/`log`, `cef`, `leef`,
`syslog`, `mixed`, `binary`.

## 3. Run one scenario

```bash
python3 benchmarks/run_benchmark.py benchmarks/scenarios/01-small-jsonl-gzip.yaml
```

Results land in `benchmarks/results/<run_id>/` (unique per run).

### Where the sender runs: `runner_mode` (#476)

Every scenario carries a `runner_mode` — `host` (the default, and the
behaviour of every bundled scenario: `target/release/vtopctl` as a host
process) or `container`, which execs the **same host-built binary**,
mounted read-only, inside the compose stack's `vtop-engine` service:

```bash
cargo build --release --bin vtopctl   # the binary is bind-mounted read-only
docker compose -f benchmarks/docker-compose.benchmark.yml --profile containerized up -d
python3 benchmarks/run_benchmark.py my-containerized-scenario.yaml   # runner_mode: container
```

The service publishes the long-lived engine's metrics port (#510) on
`127.0.0.1:9464` whatever mode a scenario runs, so `up` fails if something on
the host already holds that port. Set `VTOP_BENCH_METRICS_PORT` (in the shell
or `benchmarks/.env`) to a free one; the runner reads the same variable.

Build the binary **before** `compose up`: the `vtop-engine` service
bind-mounts `target/release/vtopctl` read-only, and the mount is declared
with `create_host_path: false` so Compose refuses to start (rather than
silently mounting an empty directory in its place) if the binary is not
there yet. A prior host-mode run also leaves it built.

Container mode exists so something can later sit in the sender's L3 path
(#477's middlebox): `tc` shapes only the interfaces of the namespace it
runs in, and a host process reaching a published loopback port has no such
interface. The mode is recorded as a `runner_mode` column in
`metrics.csv`, `matrix.csv` and `summary.json` on **every** run, host mode
included — a container's veth and bridge hop are part of the measurement,
and a number must never be read without knowing which namespace produced
it.

Two constraints, stated rather than discovered:

- **Shaped containerized runs are Linux-only.** On macOS (and any Docker
  Desktop platform) the sender's traffic crosses a host-to-VM hop that sits
  outside `tc`, so the profile the engine experiences is not the profile a
  middlebox installs. Unshaped container runs work anywhere; numbers from
  them still carry the virtualization tax of that platform.
- **Container-mode credentials are environment credentials.** The keys,
  session token and SDK endpoint overrides cross the boundary by name;
  the PROFILE chain (`AWS_PROFILE`, `~/.aws/*`) does not — the hardened
  container mounts no home directory, deliberately. Export keys (or use
  the lab fallbacks) for container runs; profile-based identity is
  host-mode-only until someone decides mounting credentials into the lab
  container is worth it.
- **Resource metrics are INTERVAL-sampled** (`sys_sample_interval`,
  default 1 s): a host-mode engine subprocess that starts and exits
  between two samples — a fast one-shot mock scenario — can be missed
  entirely, reading near-zero cpu/memory. The numbers are meaningful for
  the sustained scenarios metrics exist for (the soaks run the engine
  continuously); for a one-shot drain, lower the interval or read the
  batch-stage timings instead.
- **Container-mode cpu/memory come from the container's own accounting**
  (`docker stats`), because the engine there is no descendant of the
  runner; thread and open-file counts are unavailable through that
  surface and read 0. Host-wide disk/network counters are unchanged.
- **Run directories must live under the mounted run root** (default
  `/tmp`, overridable with `VTOP_BENCH_RUN_ROOT` — export `TMPDIR` to
  match): the generated config names absolute paths, and the container
  mounts the run root at the same path so the config means the same thing
  in both namespaces.

**The committed host↔container pair** (scenario 12's knobs at
`duration_seconds: 60` — shortened from 300 under disk pressure; same
seeder, same store, both modes on the same machine back-to-back):
run ids `bp12-60s-host-20260908T093607Z-a6x5gf` and
`bp12-60s-container-20260908T093747Z-twlcfm` (local artifacts —
`results/` is never committed, so the numbers and conditions HERE are the
canonical record), Linux 5.14 (RHEL 9),
local MinIO via loopback (host) / compose bridge (container), 2026-09-08.
Host: 156.4 files/s, upload p95 29ms, 0 errors. Container: 121.0 files/s,
upload p95 17ms, 18 of ~40 cycle invocations returned nonzero with no
outcomes (their stderr is not yet surfaced — #499 tracks that gap).

That is a 23% throughput gap, which is LARGER than the 10% bar — so per
that bar, treat container-mode numbers as measurements of the mode until
this is explained and closed. What the pair already shows: the gap is not
the data path — the container's upload p95 is LOWER — but the per-cycle
launch, where host mode spawns a process and container mode runs
`docker compose exec` (~100–200ms each) against cycles that are
themselves short. A longer-duration soak amortizes it; so would a
resident in-container cycle runner, which is #477-adjacent work. Compare
container runs to container runs until then.

### Which engine runs the window: `engine_mode` (#510)

Every scenario runs the engine one of two ways:

| `engine_mode` | what runs | what it can see |
|---|---|---|
| `process-once` (the default) | a fresh `vtopctl --json process-once` per cycle, today's behaviour | per-batch outcomes: stage timings, latency percentiles, per-object upload rows |
| `run` | ONE `vtopctl run` for `duration_seconds`, started with `VTOP_METRICS_ADDR`, its `/metrics` scraped every `engine_scrape_interval_seconds` (default 1, at most 1) | anything that lives in the engine process: a rate cap's token bucket, the width controller, the engine's own process-lifetime counters |

`process-once` stays the default for the reason `host` and `toxiproxy` do:
every recorded scenario keeps the engine it was measured on, or its historical
numbers stop being comparable to its future ones. A scenario that names no
mode writes the files it always has, with byte-identical CSV headers and no
`engine_*` summary key. The one difference is the echoed scenario: like every
other scenario key, `engine_mode` and `engine_scrape_interval_seconds` are in
the loader's defaults, so `summary.json`'s `scenario` block now lists them at
`process-once` and `1.0`.

**When to prefer `run`.** Whenever the question is about state that a fresh
process resets: a rate cap (#481, which is verified against the engine's own
egress counter, never against host-wide `psutil` bytes), the adaptive width
controller backing off (#102), throttles, or a steady-state engine rather
than a cold start per cycle. Stay on `process-once` for comparisons with
recorded numbers and for per-batch latency percentiles.

**What it costs, and what it gives up.**

- A scrape per interval over loopback, and about **200 CSV rows per
  sample** — every series the engine exposes, histogram buckets included:
  about 40–50 KB of `engine_metrics.csv` per second (measured, mock backend,
  10 s windows: 402–516 KB), so an hour-long soak writes a file in the
  hundreds of megabytes.
- **No per-batch outcomes.** `vtopctl run` prints none, so
  `batch_metrics.csv`, `upload_metrics.csv`, `state_transition_metrics.csv`
  and `backlog_metrics.csv` carry headers only, and the columns only outcomes
  can fill (`avg_latency_ms`, `p50/p95/p99_latency_ms`, `upload_p50_ms`,
  `upload_p95_ms`, `compression_ratio_avg`, `avg_batch_duration_ms`) are
  **blank** — unknown, not the 0.0 an empty list would produce. The stage
  histograms are in the series instead.
- **Batches seal on thresholds, not at the end of a cycle.** A long-lived
  engine accumulates across cycles and seals on `batch_max_records`,
  `batch_max_bytes` or `batch_max_age_seconds`, so a small input under the
  default 60 s age can commit nothing inside a short window — and a run that
  committed nothing is refused like any other run that measured nothing.
  Set the thresholds for the window you give it.
- **No per-cycle re-seeding.** There are no cycles: the input is seeded once,
  plus the concurrent seeder if `seed_concurrently: true` — which stops when
  the window closes, before the engine's stop begins, so nothing it writes
  during the stop grace is counted as seeded while none of the engine's
  commits then count as archived.
- **`duration_seconds` in the summary is still the run's wall clock**
  (seeding, the window, the stop and the recovery pass), exactly as in the
  per-cycle mode; the window itself is `engine_window_seconds`. The
  `throughput_*` columns divide by the **window**, because their counts are
  the counters' increase inside it — over the wall clock, a 10 s stop grace
  alone would cut a one-minute window's rate by a seventh. (The per-cycle
  mode keeps dividing by its wall clock; a matrix never mixes the two.)
- **The window runs from the engine's launch.** The input is seeded before
  launch, and a small run can commit all of it before the endpoint first
  answers, so the counters are read against zero at launch — true of the fresh
  process the runner starts — not against the first answer.
  `engine_window_seconds` covers the same span: the start, then the configured
  duration rounded up to whole intervals from the first answer.

**What it writes.** `engine_metrics.csv`, one row per series per sample:
`timestamp` (the sample's, ISO 8601 UTC), `elapsed_seconds` since launch,
`interval_seconds` since the previous sample, `scrape_latency_seconds` (how
long that sample's scrape took), `metric`, `labels`,
`type`, `value`, and for counters the interval's `delta` and
`delta_per_second` — so "was the rate ever exceeded in any one second" is
answered from the artifact, not from an average.

A sample is stamped when its scrape's answer **arrives**: the engine renders
its counters as the last step before it writes the response, and what load
delays is the handler getting to run at all. Stamped at the request's start,
one answer delayed 0.08 s in 0.1 s buckets turned a steady 100 commits/s into
180/s then 20/s. Where in the request the counters were read cannot be
observed, though, so each bucket edge is uncertain by up to its scrape's
latency — which is why it is on every row, and why a scrape slower than a
tenth of the interval refuses the window (below): within that bound a
one-interval bucket's rate is within about −9 %/+11 % of the true one, and the
two latencies on its rows bound it exactly. The opening row's interval is
the launch-to-first-answer span and its delta the increase since launch; that
span is not a scheduled bucket, so it has no `delta_per_second` and does not
enter `engine_<name>_max_per_second`. A counter series that first
appears mid-window counts from zero in the interval it appeared, because the
engine creates its labelled counters on their first increment. The engine's
own output goes to `engine-run.log`.

The engine's series, by kind (`vtop_core::telemetry`):

| kind | series | read as |
|---|---|---|
| counter | `vtop_batches_total`, `vtop_verified_total`, `vtop_commits_total`, `vtop_verification_failures_total`, `vtop_verification_backend_limited_total`, `vtop_replay_required_total`, `vtop_failed_total`, `vtop_records_total`, `vtop_bytes_in_total`, `vtop_bytes_out_total`, `vtop_source_read_errors_total`, `vtop_retention_lost_records_total`, `vtop_upload_throttled_total` | only ever increase within one process: `delta` / `delta_per_second` per interval |
| histogram | `vtop_stage_duration_seconds`, `vtop_batch_duration_seconds`, `vtop_compression_ratio` | their `_bucket`, `_sum` and `_count` are monotonic, so they carry deltas like counters |
| gauge | `vtop_inflight_batches`, `vtop_upload_width` | instantaneous: `value` only, no delta |

The flat columns appended to `metrics.csv` and `summary.json` on a `run`
scenario only: `engine_mode`, `engine_metrics_address`,
`engine_window_seconds`, `engine_scrape_interval_seconds`,
`engine_scrape_latency_max_seconds` (the slowest scrape), `engine_samples`,
`engine_stopped_by`, and per surfaced series — summed across label sets —
`engine_<name>_window` and `engine_<name>_max_per_second` for a counter,
`engine_<name>_min` and `engine_<name>_max` for a gauge. Surfaced today:
`commits_total`, `failed_total`, `records_total`, `bytes_in_total`,
`bytes_out_total`, `upload_throttled_total`, `upload_egress_bytes_total`
(counters; the last exists only when an egress cap is set, #481) and
`inflight_batches`, `upload_width` (gauges). A counter column the endpoint
never exposed is **blank**: "never incremented" and "this binary does not
have the series" cannot be told apart from the endpoint. The run-level
`successful_batches`, `failed_batches`, `total_input_bytes` and
`total_output_bytes` come from the same counters' increase inside the window.

**Adding a column for a new series is one line**: an entry in
`SUMMARY_SERIES` in `lib/engine_run.py`, as
`("vtop_upload_egress_bytes_total", "counter")` was for #481. The
declared kind is checked against the endpoint's `# TYPE` line, and a mismatch
refuses the run.

**Refused, never reported partially** (exit 5, the reason on stderr; the
samples taken so far stay in `engine_metrics.partial.csv` for diagnosis and
no `summary.json` is written):

- the endpoint never answers within 30 s of launch — the message names the
  address it tried;
- another long-lived run on this host holds the address — containerized runs
  all share one published port, and two overlapping windows would both scrape
  whichever engine bound it (the claim is an `flock` on
  `vtop-bench-metrics-<host>-<port>.lock` in the temp directory, held from
  before the check below until the engine is stopped, and released by the
  kernel if the runner dies);
- something already answers at that address before the engine starts — a
  leaked engine from an earlier run would otherwise be scraped in this one's
  place;
- a scrape fails inside the window, or two samples land more than two
  intervals apart;
- a scrape inside the window takes longer than a tenth of the interval
  (`MAX_SCRAPE_LATENCY_FRACTION`: 100 ms at the default 1 s), or every answer
  before the window opens does. A slow first answer alone does not refuse —
  it is not used, and the first answer within the bound opens the window with nothing lost,
  since the counters are read against zero at launch;
- a counter goes backwards or a series disappears (a different process is
  answering, or the engine restarted);
- the engine exits before the window closes.

**Stopping the engine, on every way out** — a closed window, any refusal
above, any failure in between, Ctrl-C, and a SIGTERM or SIGHUP to the runner.
SIGINT (the engine's graceful stop, which flushes its buffers) is re-sent for
up to 10 s, then SIGKILL, and `engine_stopped_by` records which one it took.
Which to expect depends on the binary. Since #532 (#526) `vtopctl run` keeps
a stop signal that arrives mid-cycle and honours it between cycles, so a
build of main stops on `sigint`. The v0.6.0 release binary did not: it only
noticed a ctrl-c that arrived while its loop was idle in `select!`, and under
a concurrent seeder three of three trials had not exited 15 s after one
SIGINT, nor after 75 SIGINTs 0.2 s apart — expect `sigkill` there under
sustained load, which is why SIGINT is re-sent through the grace. A SIGKILLed
engine can leave batches mid-pipeline in the ledger for the recovery pass
afterwards to recover, so read `recovery_ms` beside `engine_stopped_by`.

**Per runner mode:**

- `host` — the engine is a host process in its own session, listening on a
  fresh loopback port per run (`engine_metrics_address` records which).
- `container` — the engine is exec'd in `vtop-engine` listening on
  `0.0.0.0:9464`, which the compose file publishes on the host's loopback
  (`VTOP_BENCH_METRICS_PORT` picks the host port, `VTOP_BIND_ADDR` the
  address, as for every other port there). A `vtop-engine` container created
  before that port existed does not have it; recreate the `containerized`
  profile, or the run is refused as never answering. The scrape does not
  cross the netem middlebox, which shapes the engine-to-store path. Teardown
  happens **inside** the container: killing a `docker exec` client does not
  stop the process it started (verified against the lab's hardened image
  with both SIGTERM and SIGKILL), so the runner finds the `vtopctl` whose
  argv names this run's config and signals it there.

## 4. Run the full matrix

```bash
python3 benchmarks/run_matrix.py --all
# or a subset:
python3 benchmarks/run_matrix.py benchmarks/scenarios/01-small-jsonl-gzip.yaml \
                                 benchmarks/scenarios/02-medium-cef-zstd.yaml
```

This runs each scenario and writes `results/matrix-<stamp>/matrix.csv` +
`matrix.md` comparing them side by side.

## 5. Read the metrics files

Each `results/<run_id>/` contains:

| File | Granularity | Key columns |
|------|-------------|-------------|
| `metrics.csv` | one row per run | throughput, latency p50/p95/p99, compression, cpu/mem |
| `batch_metrics.csv` | one row per batch | per-stage durations, compression ratio, status |
| `state_transition_metrics.csv` | one row per state transition | `from_state→to_state`, duration |
| `upload_metrics.csv` | one row per object | object size, upload duration + speed, retries |
| `replay_metrics.csv` | one row per replay | failed state, replay duration, success |
| `backlog_metrics.csv` | one row per sustained-load cycle | bytes seeded vs archived, and the deficit between them |
| `system_metrics.csv` | one row per sample | cpu%, memory, disk, network |
| `engine_metrics.csv` | one row per engine series per scrape — `engine_mode: run` only (§3) | timestamp, metric, labels, type, value, per-interval delta and per-second rate for counters |
| `engine-run.log` | the long-lived engine's own output — `engine_mode: run` only | |
| `summary.json` / `summary.md` | run rollup | everything above, aggregated + bottleneck notes |

All timestamps are ISO 8601 (UTC).

## 6. Compare results

- Across runs: open `matrix.csv` (from `run_matrix.py`) in any spreadsheet / pandas.
- Within a run: `summary.md` for a human view; CSVs for analysis.
- Example (pandas):
  ```python
  import pandas as pd, glob
  df = pd.concat(pd.read_csv(f) for f in glob.glob("benchmarks/results/*/metrics.csv"))
  df.groupby("scenario_name")[["throughput_mb_per_sec","p95_latency_ms"]].mean()
  ```

## 7. Long-duration tests

Set `duration_seconds` in a scenario (e.g. `06-longrun-5min.yaml` = 300 s,
also 1800 / 3600 for 30 min / 1 h). The runner re-seeds fresh files each cycle
to sustain load and samples system metrics throughout. Each run gets its own
`run_id` directory — long runs never clobber earlier ones.

### Sustained backpressure (#98)

Sustained load is not the same as a **backlog**. `process-once` drains
everything it can see before returning, so work added between cycles is work
the engine was never behind on: serially the deficit is zero at the end of
every cycle, at any volume. That is the property the original "1M records/sec
for 5 minutes" framing was really after — Kafka's producers do not wait — and
it comes from the *source*, not from the record rate.

`seed_concurrently: true` runs the seeder beside the engine, adding
`volume x backlog_multiplier` files every `seed_interval_seconds`. Above what
a cycle can drain, a real deficit accumulates — at whatever scale the disk can
afford, which is why `11-backpressure-soak.yaml` reaches the condition on an
ordinary machine instead of needing 45 GB and a producer rig.

Three outputs answer the questions the issue asks:

| output | reads on |
|--------|----------|
| `backlog_metrics.csv` | the deficit per cycle, in bytes seeded vs bytes archived. Whether it **plateaus or climbs** is the whole hypothesis; a shape needs samples, not an end-of-run total |
| `ledger_bytes` / `ledger_rows` / `ledger_bytes_per_batch` | ledger growth. Rows scale with BATCH count, so a low `batch_max_records` grows the ledger far faster per byte archived than a flood does — this is tested *better* small than large |
| `recovery_ms` | what it costs to open that ledger afterwards, with no work left to do (#77 loads the whole thing into memory at startup) |

### Bandwidth-shaped soak (#403)

Every soak above runs over a loopback with unbounded bandwidth, so nothing
measures how the engine degrades when the upload link — not the store — is
the bottleneck. That is the normal condition at an edge site archiving over a
WAN. `13-backpressure-soak-shaped.yaml` is scenario 12 with the upload path
routed through [toxiproxy](https://github.com/Shopify/toxiproxy): no root, no
`CAP_NET_ADMIN`, and a shape per scenario.

```bash
docker compose -f benchmarks/docker-compose.benchmark.yml --profile shaped up -d
python3 benchmarks/run_benchmark.py benchmarks/scenarios/13-backpressure-soak-shaped.yaml
docker compose -f benchmarks/docker-compose.benchmark.yml --profile shaped down
```

The scenario names the shape with flat keys — `shaping_api_url` (empty means
unshaped), `shaping_proxy`, `shaping_bandwidth_kbps` (KB/s, each direction,
**per connection**: toxiproxy limits each connection it proxies, so the
aggregate is the shape times the uploads in flight — scenario 13 keeps
`max_concurrent_batches: 1`, which makes one connection the pipe),
`shaping_latency_ms` (round trip, split across the directions) and
`shaping_jitter_ms` — and points `endpoint_url` at the proxy on `:9100`. The
runner installs the toxics for exactly the measured block and removes them on
every way out of it, so a following unshaped run never inherits the pipe; the
shape is recorded in `summary.json` under `shaping`, as flat `shaping_*`
columns in `metrics.csv` and the matrix comparison, and as a row in
`summary.md`, so a p95 is never read without the link it was measured through.
Toxics are named per run (`vtop_<token>_…`) behind a `vtop_lock` claim toxic
that toxiproxy refuses to create twice, so of two runs racing to one proxy
exactly one shapes it; a proxy already carrying any other toxic — an
interrupted run's or a hand-made one — refuses the run rather than stack.

What the run answers, and where to read it:

| question | reads on |
|----------|----------|
| does a thin pipe grow the **deficit** rather than the process? | `backlog_metrics.csv` should climb while `memory_max_mb` in `metrics.csv` stays bounded — the #98 hypothesis-1 shape, now reachable on purpose. (The engine's own `vtop_inflight_batches` gauge and `vtop_upload_throttled_total` counter are scraped only by an `engine_mode: run` scenario (§3), which has no per-cycle `backlog_metrics.csv` rows.) |
| is the wait attributed honestly? | `upload_p95_ms` in `summary.json` / `metrics.csv` — the p95 of the per-batch `object_upload_ms`, which `upload_metrics.csv` carries per object as `upload_duration_ms` — grows by the pipe; `p95_latency_ms` (the whole batch) grows by the same, not more |
| what does the controller see? | per cycle, the raw signal #102's width controller consumes — the per-batch `object_upload_ms`, summarized as `upload_p50_ms` / `upload_p95_ms`, against the pipe. The controller itself lives in the engine process and resets with every `process-once`, so the back-off is observed with `engine_mode: run` (§3): one long-lived `vtopctl run` against the same shaped stack, whose `engine_metrics.csv` carries `vtop_upload_width` per second beside the `vtop_upload_throttled_total` it reacts to, summarized as `engine_upload_width_min` / `_max` and `engine_upload_throttled_total_window` / `_max_per_second`. That is where the #102 measurement belongs |
| what is the control? | the runner unshapes the pipe on every way out, so a following unshaped run of scenario 12 is the comparison — same seeder, same store, no pipe |

### The netem middlebox: loss, policing and a real queue (#477)

toxiproxy makes the pipe thin and long, and that is the whole of what it can
make it. It terminates TCP — bytes are read out of one connection and written
into another — so there is no packet to drop, no token bucket to overrun, and
no queue for two flows to share. Those are exactly the conditions under which
one transport beats another, so the egress work (#475) needs a second shaper
rather than a wider toxic. `shaping_driver` chooses which one a scenario gets:

| `shaping_driver` | what it is | what it can produce |
|---|---|---|
| `toxiproxy` (the default) | a TCP-terminating proxy, shaping each **connection** it proxies | rate, round-trip delay, jitter |
| `netem` | an L3 forwarding **middlebox** shaped with `tc`, on the **aggregate** path | the same three, plus packet **loss** (independent or bursty), a token-bucket **policer**, and a real bottleneck **queue** of a chosen depth |

toxiproxy stays the default for a reason that outlives the choice: rewriting
the bundled scenarios onto a new driver would make their recorded numbers
incomparable to their future ones. Naming the driver **is** the opt-in — a
netem scenario has no `shaping_api_url` to switch on — and a netem-only key
left on a toxiproxy scenario (`shaping_loss_pct`, `shaping_loss_model`,
`shaping_bottleneck_kbps`, `shaping_buffer_bdp`, `shaping_policer_kbps`) is
refused by name rather than ignored: a knob that is recorded and applied by
nothing is the failure this harness spends most of its refusals preventing.

**The two drivers are not comparable, and the matrix refuses rather than
labels.** A per-connection bandwidth toxic inside a proxy and an aggregate L3
token bucket with a queue in front of it are different links, and two rows
side by side in one table get compared whatever the `shaping_driver` column
says. `run_matrix.py` raises `IncomparableRuns` — before a single row is
written — when a comparison spans two shaped drivers. A shaped row beside an
*unshaped* one is fine: that is the comparison shaping exists for, and the
columns say which is which. The refusal is decided by the rows the runs
actually produce, never by a prediction from the scenario files — a scenario
that fails to run contributes no row and so no driver, whatever it declares.
To make a real conflict cheap, the runs are ordered so that one scenario of
each declared shaped driver goes first, and the matrix is refused the moment
two drivers have produced rows, before the rest of the list starts. `--all`
spans toxiproxy and netem, so with both labs up it stops after two runs.

#### The middlebox, and why the shaping is not on the sender

The `netem` compose profile adds one container, `vtop-bench-netem`, which
forwards at L3 between the engine and the store. It is the only service in the
lab file that holds `CAP_NET_ADMIN`; the engine and the store keep
`cap_drop: [ALL]`. `netem` and `tbf` run **there** and never on the sender,
because a qdisc on the sender queues on the transmit side and reshapes the
very traffic being measured — the sender's own backpressure becomes part of
the number, and the result is a property of the harness rather than of the
link.

The box has two interfaces, which is what makes the directions separable
without inspecting a single packet:

- **Upload** — packets *arriving* on the engine-facing interface. A
  `tc police` action on that ingress hook drops everything above the policer's
  rate and holds nothing; what survives is redirected with `act_mirred` onto
  an `ifb` device, where the impairment (`netem`: half the delay, all of the
  loss) and, beneath it, the bottleneck (`tbf`: the rate and the queue depth)
  live.
- **Download** — packets *leaving* on that same interface: the other half of
  the round trip, carrying no loss and no rate limit.

Loss therefore lands on the **upload direction only**, so `shaping_loss_pct`
means exactly "loss on the data path" instead of a number whose end-to-end
effect depends on which way a packet happened to be going;
`summary.json` records `loss_direction: upload` beside it.

The engine reaches the store by dialling the middlebox at `http://netem:9200`,
which DNATs to MinIO on its own store-side network, so every byte crosses the
qdiscs. That port is deliberately **not** published on the host: Docker's
userland proxy for a published port terminates TCP, which would put a second
TCP-terminating hop in a path whose entire purpose is to be L3 — the defect
that makes toxiproxy unable to answer this question in the first place. So a
netem scenario is container-mode only, and `lib/netem.py` refuses
`runner_mode: host`, a backend that never dials `endpoint_url`, and an
`endpoint_url` (or a `VTOP_S3_ENDPOINT_URL` override) that does not name the
middlebox.

#### Running one

```bash
docker compose -f benchmarks/docker-compose.benchmark.yml --profile netem up -d
```

That is the middlebox and its calibration probe. Every netem scenario is also
a **container-mode** scenario, so the engine needs the `containerized` profile
beside it — with its binary built first, and the run root mounted, exactly as
in §3:

```bash
cargo build --release --bin vtopctl
docker compose -f benchmarks/docker-compose.benchmark.yml \
  --profile netem --profile containerized up -d
python3 benchmarks/run_benchmark.py benchmarks/scenarios/14-lossy-wan.yaml
docker compose -f benchmarks/docker-compose.benchmark.yml \
  --profile netem --profile containerized down
```

The bundled stack needs no keys of your own: the lab credential fallback
follows the middlebox exactly as it follows the toxiproxy proxy —
`lib/engine.py` reads a netem scenario aimed at `netem:9200` as the lab's own
store, because that is the only store the box forwards to, and supplies the
same `MINIO_ROOT_*` values the stack itself honors (#81). Real environment
credentials still outrank them, and the rest of §3's container-mode rule
stands: keys and SDK endpoint overrides cross the boundary by name, the AWS
profile chain does not.

#### The keys, and their units

| key | unit | what it does |
|---|---|---|
| `shaping_driver` | — | `toxiproxy` (default) or `netem` |
| `shaping_latency_ms` | milliseconds | the **round trip**, split across the two directions |
| `shaping_jitter_ms` | milliseconds | spread on that round trip, normally distributed; needs a latency to spread |
| `shaping_loss_pct` | percent | loss on the upload direction; 100 or more is refused, since a run through it measures nothing |
| `shaping_loss_model` | — | `random` (independent per packet) or `gemodel` (Gilbert-Elliott: bursty, mean burst two packets); a non-random model with no loss is refused |
| `shaping_bottleneck_kbps` | **kilobits/s** | the `tbf` rate; requires a `shaping_buffer_bdp`, because tbf's queue *is* the bottleneck buffer and nobody should inherit a default one |
| `shaping_buffer_bdp` | multiples of the BDP | bottleneck queue depth; requires both a rate and a latency, since the bandwidth-delay product is their product |
| `shaping_policer_kbps` | **kilobits/s** | token-bucket policer on the ingress hook: drops above its rate, queues nothing |
| `shaping_competitor` | `<mode>:<seconds>` | a plain-TCP bulk flow in the same bottleneck queue, measured alone / with VTOP / alone again — see below. Absent means no competitor, and the competitor columns are written blank; needs `shaping_driver: netem` **and** a `shaping_bottleneck_kbps` |

`shaping_buffer_bdp` is the **congestion** queue, and only that — enforced as
`tbf`'s own byte `limit`, on a queue nothing else shares. The upload's `netem`
sits at the root and `tbf` is its child: a packet waits out its delay in
netem's delay line and only then joins tbf's queue, so the delay line and the
congestion queue are two qdiscs with two limits. (The other way round, a netem
child replaces tbf's byte-limited queue with its own packet limit, which then
has to hold the delay line too; whatever the line was not using at a given
instant — every jitter draw short of its worst case — became congestion buffer
no column records.) The delay line's packet limit is set far out of reach of
what the line can hold, because a delay line is a length of wire, not a queue
the emulated link has. Packet timing, where loss applies and jitter's
reordering are the same in both layouts.

> **The two rate keys disagree, and the disagreement is inherited.**
> `shaping_bandwidth_kbps` — the toxiproxy driver's — is **KILOBYTES** per
> second, because that is what toxiproxy's bandwidth toxic takes. Every netem
> rate key (`shaping_bottleneck_kbps`, `shaping_policer_kbps`) is **KILOBITS**
> per second, because that is what `tc` takes. The same 10 Mbit/s WAN is
> `shaping_bandwidth_kbps: 1250` on toxiproxy and
> `shaping_bottleneck_kbps: 10000` on netem — an eightfold difference in the
> spelling of one link. Each recorded shape carries its own `rate_unit` so the
> unit travels with the number; a reader comparing the raw columns has to
> convert deliberately.

The bundled netem scenarios all shape the same 10 Mbit/s, 100 ms link.
Scenarios 14-16 differ in what the middlebox does with a burst and in nothing
else; their workload is scenario 13's (400 small JSONL files, 50-record
batches, a 1.5x concurrent seeder, 300 s), so the numbers can be read beside
it — the toxiproxy row's caveats included. Scenario 18 has a workload of its
own (see its row and [The flow beside the upload](#the-flow-beside-the-upload-478)):

| scenario | the link | what it measures |
|---|---|---|
| `14-lossy-wan` | 0.5% bursty (`gemodel`) loss, one BDP of buffer | non-congestive loss, where a loss-based control law settles near the inverse square root of the loss rate. Acceptance criterion: `object_upload` p95 at least **3x** the same file at zero loss — and the zero-loss control is that file with `shaping_loss_pct: 0` **and the `shaping_loss_model` line removed**, which the driver requires |
| `15-policed-uplink` | a 10 Mbit/s policer, no queue at all | the edge-uplink case with **no queueing-delay signal**: the round trip stays flat while the link shreds bursts, so a delay-based control law degrades silently. The drops are the policer's, so the loss columns read 0 |
| `16-contended-bottleneck` | four BDP of buffer, no loss | queue depth: what a batch waits behind when the buffer is deep (4 BDP = 400 ms of standing queue at this rate). **Not** fairness or contention — nothing here starts a second flow; `18-competing-flow` is that half |
| `18-competing-flow` | one BDP of buffer, no loss, **a second flow** | what the upload costs its neighbour (#478): the engine runs at the shipped default of eight concurrent batches while a plain-TCP bulk flow shares the queue. One BDP and no loss, the link of `14-lossy-wan`'s zero-loss control — but **not** its workload: 150 small JSONL files in batches of up to 5000 records, no concurrent seeder, 150 s, because with a sustained backlog and small batches the engine's cycles ran too long for one to fit wholly inside the 60 s window, and a window with no whole cycle is refused. Read it against its own solo windows, not against scenarios 13-16 |
| `24-policed-uplink-default-width` | `15-policed-uplink`'s policer, no queue at all | the regression for #663, with a workload of its own: sixteen 20 MiB objects (JSONL, `compression: none`, one object per batch) at the **shipped** width and multipart settings, the #483 baseline's shape. Those defaults once committed none of them here, because every part upload's fixed deadline expired at its share of the policed link. `require_all_committed: true` fails the run unless every object commits; read its goodput against the 10 Mbit/s token rate. About fifteen minutes per run |

#### The calibration gate

An emulator that is not producing the link it was configured for files numbers
against a link that does not exist. So before a seed byte is written, a netem
run installs its shape, measures it with **iperf3 alone** — from a separate
probe container, across the same ingress hook the upload crosses, with no VTOP
traffic beside it — and tears the shape down again so the measured block
installs its own. The result is recorded as `emulator_validation_mbps` in
`metrics.csv` and `summary.json`, and it is a **gate**: outside ±10% of the
configured `shaping_bottleneck_kbps` the run is refused with a
`CalibrationError` rather than recorded. The probe runs on the shape's
impairment-free twin — the same rate, buffer and mean delay, without loss, the
policer or jitter — because each of those lowers a TCP flow's goodput by
design: jitter reorders packets, and on an honestly one-BDP queue a flow
reading that reordering as loss measured below the 9.0 floor of a 10 Mbit/s
link whose bucket was delivering its rate. A scenario with no bottleneck — the
policer in scenario 15 — still records the probe but is not gated on it, since
a TCP flow through a policer lands well below the token rate by design and a
band around that rate would refuse every policed run.

#### The flow beside the upload (#478)

Raising upload concurrency wins throughput on a long link for a mechanical
reason: loss-based TCP's share is **per connection**, so N connections take
roughly N times a single flow's share of a shared bottleneck. VTOP already
makes that decision — `batching.max_concurrent_batches` defaults to 8, and its
AIMD width controller grows the width back on every cycle the store did not
refuse. A shaped WAN link never refuses: a thin pipe is a *rate*, not a 429, so
under exactly the conditions this lab measures the controller sees nothing to
back off from.

> **The number that authorises a concurrency or rate knob is the COMPETITOR's
> goodput, not VTOP's.** VTOP's own throughput going up is what a wider egress
> is *for*; it says nothing about whether the width is safe to ship. What
> decides that is what the flow beside it was left with. A scenario that adds
> `shaping_competitor` records that number, and it is the one to read.

`shaping_competitor: bulk:60` runs a plain-TCP bulk flow (`iperf3`, from the
calibration probe's container to the iperf3 server the middlebox already runs)
across the same ingress hook and the same `tbf` queue as the upload. No
policer: a competitor beside one is refused, because the policer drops ahead
of the shared queue. Three windows, in this order and inside **one**
installation of the shape:

1. **competitor alone**, before the engine's clock starts;
2. **competitor with VTOP**, opened once the seed exists so the window covers
   the engine at work;
3. **competitor alone again**, as the run's shaped block closes.

The bracket is the point: a single solo measurement cannot tell a bottleneck
that drifted mid-run from an engine that took bandwidth, so the drift would be
absorbed into the fairness claim and reported as VTOP's doing. **If the two
solo windows disagree by more than 10% the run is refused, naming both
numbers** — an unstable bottleneck cannot support a fairness claim.

The run's resource columns cover the engine's window only, with the disk
counters read at its two boundaries. `network_tx_mb` and `network_rx_mb` are
**left empty** on a contended run, with the reason in
`network_counters_withheld`: psutil's counters are host-wide, and the engine's
window contains the competing flow by design, so no boundary can separate the
engine's bytes from the neighbour's.

Five flat columns reach `metrics.csv`, `matrix.csv`, `summary.json` and the
`Competing flow` row of `summary.md` (blank for every run that started no
competitor):

| column | what it is |
|---|---|
| `competitor_goodput_mbps_with` | the competing flow's received rate over its **whole** window while VTOP was uploading — the answer to "what did the neighbour get" |
| `competitor_goodput_mbps_without` | the mean of the two solo windows — the same flow on the same link with VTOP idle |
| `competitor_goodput_mbps_over_vtop_window` | the same flow over the **span the index is taken on** (`vtop_window_seconds`), derived from the report's own per-second interval stream. One of the index's two inputs |
| `vtop_goodput_mbps_with` | VTOP's own share beside that flow: the bytes committed by the engine cycles the window **wholly contained**, over the span those cycles cover (see the refusal below). Committed object bytes, so framing, manifests and retries are **excluded** and the engine is understated. The index's other input |
| `competitor_jain_index` | Jain's fairness index over those two flows: 1.0 for an even split, 0.5 when one flow takes everything |

**Both of the index's rates cover one span, and it is not the competitor's
window.** VTOP's share can only be charged whole engine cycles, so it is a rate
over the cycles the window contained — nested inside the window. Pairing that
with the competitor's whole-window average would compare a slice against an
average, and a flow whose rate moves during the minute (a queue that fills, a
retransmission burst, the engine's own concurrency ramping) would then be
misreported by whatever the two spans differ by. So the competitor is
re-measured over that same span from its own `intervals` stream, and
`summary.json` states which span it was: `jain_span_seconds`,
`competitor_bytes_over_vtop_window` and `competitor_intervals_over_vtop_window`
beside `vtop_window_seconds`. iperf3's interval entries are the **sender's**,
so they supply only the shape — how the flow's bytes were spread across the
window — while the receiver's total supplies the magnitude, for the same reason
`sum_sent` is refused everywhere else here.

**The index never appears without the per-flow numbers beside it,** and a test
asserts that over the headers themselves. An index is symmetric: 0.61 is
equally true of an engine that starved its neighbour and a neighbour that
starved the engine, so it cannot say which flow won and must never be quoted
alone. Note also that `vtop_goodput_mbps_with` understates VTOP — it counts committed
object bytes, not wire bytes — and that this does NOT bias the index in one
direction. Jain's index peaks at equality, so understating the engine moves the
number **towards** equality when the engine's true share is the larger, and
**away** from it when the competitor's is: the error flatters the engine in
exactly the case worth catching, and penalises it in the harmless one. Read a
marginal index as a reason to look at the two per-flow numbers, which is why
they are never allowed to appear without it.

Every other way this measurement can go wrong is a refusal rather than a
number, because each of them produces a plausible result:

- `shaping_competitor` with `shaping_driver: toxiproxy` (or on an unshaped
  run) is **refused by name**: a per-connection bandwidth toxic meters each
  connection inside the proxy, so the two flows never queue behind one another
  and the index would come out near 1.0 on a link where VTOP could be taking
  everything. A second refusal, with the same reasoning, covers a netem shape
  that sets no `shaping_bottleneck_kbps`: no `tbf`, no shared queue. A policer
  does not qualify either — it drops above its rate and holds nothing.
- `shaping_competitor` with `engine_mode: run` (#510) is **refused** (exit 2,
  before anything is seeded): VTOP's share is a rate over the engine cycles
  the contended window wholly contains, noted as each `process-once`
  returns, and a long-lived engine has no cycles to note. Contended runs use
  the per-cycle engine.
- A competitor that cannot be started fails the run, carrying iperf3's own
  words.
- A window that outlives the engine's loop fails the run: the tail of it would
  be a solo measurement under a contended name. The arithmetic is checked
  against `duration_seconds` before a seed byte is written, and against what
  actually happened when the block closes.
- The **received** rate is recorded, never the sent one, and the sender's view
  is not used as a fallback. At the far end of a token bucket `sum_sent`
  counts bytes still sitting in the queue, so a competitor read that way looks
  less harmed than it was.
- A contended window that contained no **whole** engine cycle is refused
  rather than recorded. The engine's committed-byte total moves in one step
  when a `process_once` returns, so a cycle that began before the window
  opened, or returned after it closed, carries bytes from outside the window
  that cannot be separated from the bytes inside — it is charged to neither
  side, because splitting it would mean inventing the moment each byte left.
  If every cycle straddled an edge, VTOP's share is **unknown, not zero**, and
  a recorded zero would credit the competitor with a fair-share result it
  never had to fight for. Lengthen the window so it spans at least one whole
  cycle, or shorten the cycle. `summary.json` records what was attributed:
  `vtop_attributed_cycles`, `vtop_window_seconds` (the span those cycles
  cover, nested inside the competitor's window rather than equal to it) and
  `vtop_bytes_across_competitor_window` — the engine's total movement between
  the window's two edges, which is never divided by anything and whose gap
  from the attributed bytes is how much of it could not be placed.
- A contended window whose attributed cycles contain an **uncommitted batch or
  a failed engine call** is refused. The engine reports a size only for a
  batch that reached VERIFIED, so a batch that uploaded its object and then
  failed verification, or a `process_once` that errored mid-cycle, put bytes in
  the shared queue that never reach VTOP's committed total — VTOP's share is
  unknown, and the partial count of the batches that did commit would
  understate it by exactly the traffic the competitor was contending with. A
  failure in a cycle that straddled an edge does not refuse the run: that
  cycle is outside the span both rates are taken over. The wire is not counted
  instead because none of the lab's counters is VTOP's goodput either: the
  middlebox's ingress counts bytes before the queue (the `sum_sent` error
  again), and any count at the store side includes retransmissions and
  framing. Cycle ends are stamped the instant `process_once` returns, not
  after the runner's own outcome parsing and CSV writes, so harness
  bookkeeping never stretches a cycle across an edge.
- **Where the competitor's window sat on the run's clock is read from its own
  stream, not from a timer and not from the command's two ends.** The
  competitor runs with `iperf3 --json-stream` (iperf 3.17 or later; the lab's
  `nicolaka/netshoot:v0.16` is 3.21), which writes each interval's line as that
  interval ends. A small stamper runs **beside iperf3 inside the probe
  container** and prefixes every line with `time.monotonic()` as it is
  written; Docker gives a container no clock of its own, so that is the run's
  own clock. Each interval's writing, less where it ends on the window's own
  clock, is an estimate of when the window opened that can only be late (by
  iperf3's own write), so the earliest estimate places the window. Stamped at
  the source rather than on arrival, because a delay in the `docker exec`
  relay common to every line would shift every arrival equally, where no
  comparison between lines can see it; the host's arrival stamps now only
  prove the clock is shared, and a line "written" after it was read (a
  VM-backed Docker, another kernel's clock) is refused. An earlier round only **bounded** it — a
  window of the report's length somewhere between the command's launch plus the
  ramp and the moment its report came back — and laid the interval stream down
  from the latest such opening, which silently assumed every second of
  `docker exec` overhead fell before measuring began; overhead that fell after
  it shifted the stream, and the engine's span was read against the wrong
  seconds of the flow. Those two ends are kept as a consistency check: stamps
  that place the window outside them are refused, and so is a stream whose
  per-line estimates disagree by more than 0.25 s — lines stamped in a burst
  were buffered before the stamper and date nothing. The report's **final**
  interval line is left out of both the placement and that check (#481):
  iperf3 prints it only after its end-of-test exchange with the server, which
  crosses the shaped link, so it is late by about two round trips plus the
  queue (0.21–0.75 s measured with iperf 3.21 on 100 ms links, against at most
  2.5 ms for every other line; `measurements/481-egress-ceiling/stream_placement/`).
  Its lateness is recorded as `competitor_window_final_line_delay_seconds`.
  A competitor whose iperf3
  lacks `--json-stream` is refused by name, and a whole-document `-J` report
  is refused rather than read without a placement. Cycles are then attributed
  to the placed window: one that ran while `docker exec` was still starting or
  connecting is charged to neither side, and so is one that returned after
  the stream's last measured second. `summary.json` records
  `competitor_window_unaccounted_seconds` (the plumbing's overhead around the
  window), `competitor_window_setup_seconds` (how much of it fell before
  measuring began), `competitor_window_sync_spread_seconds` (how far the
  per-line estimates disagreed, final line excluded) and
  `competitor_window_final_line_delay_seconds`.
- An iperf3 report with **no `intervals` stream** is refused, at the first solo
  window rather than after all three have run. Without it the competing flow
  has only a whole-window average, and the index would be back to comparing
  rates over two different spans. So is a report whose stream is entirely the
  omitted ramp, one with an entry this module cannot read (refused rather than
  skipped, because a skipped entry leaves a hole and the receiver's bytes would
  then be spread across a window the stream no longer describes), and one whose
  stream leaves the engine's own span uncovered — the competitor's rate over
  that span would have to be invented. **Uncovered, not untouched:** a stream
  with a hole under the span still overlaps it at both ends, and accepting that
  would treat the missing seconds as seconds in which the competitor received
  nothing while the rate's denominator still covered them — an understated
  flow, and an index that flatters VTOP by exactly the missing stretch. Two
  intervals that meet at a boundary are contiguous, to within the rounding
  iperf3 prints its interval bounds at.
- **The stream is laid out on the sender's window, and the goodput is the
  receiver's (#610).** The interval stream is the sender's. On iperf 3.21 it
  covers exactly `end.sum_sent.seconds`, the last measured interval ending
  there. `end.sum_received.seconds` is the server's own clock, which runs on
  until the flow's tail has drained the bottleneck queue and crossed the
  one-way delay. That made it 0.14–0.19 s longer on the 10 Mbit/s, 100 ms,
  one-BDP link, measured on a GitHub-hosted runner. The stream used to be laid
  out on the receiver's window, which left the window's opening uncovered, so
  the coverage check refused the run. The check passed only when iperf3's first
  measured interval happened to reach back across the omit restart.
  So the stream's origin, the window it must cover, and the contended window
  `close()` places all come from the sender's length, recorded as
  `sender_seconds` beside `measured_seconds` for each phase. The competitor
  sends nothing while its tail drains, so the drain is not contended time.
  Goodput stays received bytes over the receiver's seconds. A report without a
  sender summary is refused by name.

A contended run adds roughly `2 x (window + 3 s)` of wall clock beyond the
engine's `duration_seconds` — the two solo windows, each with its omitted
ramp; the contended window runs inside the engine's duration. Those solo
seconds are the harness's rather than the engine's — VTOP is deliberately
idle for both of them — so `duration_seconds` excludes them and the engine's
throughput columns stay comparable with an uncontended run's. Each phase's own
window is recorded in `summary.json` under `competitor`.

This issue builds the instrument and sets **no fairness target**. What VTOP may
do to a neighbour becomes a shipping gate in the egress-ceiling work, where a
knob is actually added.

#### What netem itself cannot tell you

Absolute measurement is a **non-goal** here, and the emulator is the reason:

- it is bounded by **kernel timer granularity** — delay and rate are enforced
  at the resolution the timer offers, and the finer the interval a link
  implies, the more the emulator quantizes it;
- rate throttling **compresses packets artificially**: throttled traffic is
  released in bursts that a real link of the same average rate would have
  spaced out, so the arrival pattern is emulator-shaped even when the average
  is right;
- published testbeds run netem from roughly **100 Mbit/s upward**, and the
  upper end of that range is not clearly sound — the faster the configured
  link, the more of the result belongs to the emulator;
- and this is **one host**: the middlebox, the engine and the store share a
  CPU, a scheduler and a clock with each other and with whatever else runs.

So a netem number is a **comparison and never an absolute**: this scenario
against that one, on the same driver, on the same machine, close together in
time. It does not say what the engine would do over a real WAN of the same
nominal rate, and the ±10% calibration band bounds the emulator's error, not
the claim.

### The operator egress ceiling (#481)

`upload_max_egress_bytes_per_second` writes the engine's
`upload.max_egress_bytes_per_second` through, as given; unset writes nothing.
It is recorded as a flat column of the same name in `metrics.csv`,
`summary.json` and the matrix, and the engine's own counter
`vtop_upload_egress_bytes_total` is a surfaced series (§3). Only `s3_native`
can honour a cap; every other backend refuses one at startup.

| scenario | engine | what it measures |
|---|---|---|
| `19`/`20`/`21-egress-cap-rate-{1,4,16}mib` | `run` | the rate criterion: every one-second bucket of the shaper's counter at or below R, and the window's total within 10% of R × 60 s (the bucket's design predicts 31/32 of R) |
| `22-competing-flow-bulk-uncapped` / `23-…-capped` | `process-once` | scenario 18's link and competitor with a load that actually contends (≈8 MB of uncompressed JSONL per cycle, eight 1 MiB batches in flight); the pair differs in the cap alone |

Judge a rate run with:

```bash
python3 benchmarks/egress_cap_check.py benchmarks/results/<run_id>
```

It writes `egress_buckets.csv` (one row per scheduled bucket, with the scrape
latencies that bound it) and `egress_verdict.json`, and exits 1 on a failed
criterion. Seconds before the counter first appears count as zero bytes, not
as missing: the engine creates it on the shaper's first admission.

Two things about the rate workload were found on the lab rather than reasoned
about. A long-lived engine commits a cycle's sources only after **every** batch
of that cycle has verified, so a large pre-seeded input becomes one cycle that
commits nothing inside a minute and the run is refused. The scenarios
therefore start small and seed concurrently at about 1.3 × R. That needs a line
format, because the runner refuses a concurrent seeder over whole-file input.
The seeder alone could not hold 16 MiB/s through a Docker Desktop bind mount,
so scenario 21 also pre-seeds a backlog (its comment has the numbers).
The dataset generated before launch is pinned by the scenario key
`initial_seed` (0, the default, keeps OS entropy for every other scenario):
with two up-front files, an unlucky draw alone limits scenario 19 to 0.864 of
R × 60 before the cap does anything. The key postdates the runs recorded
below, which drew that volume from OS entropy.

The netem lab needs a kernel with the `ifb` driver. Docker Desktop's linuxkit
kernel has none, and `lib/netem.py` now says so instead of reporting the
middlebox as claimed. On macOS, run the pair in a Linux VM with a stock
kernel. The runner must then run on that VM's kernel too, for example in a
container with the docker socket mounted, or the competitor's stamps are read
against another kernel's clock.

A GitHub-hosted runner also has `ifb` (#610). `.github/workflows/competitor-pair.yml`
runs scenarios 22 and 23 there, a few repetitions with the order alternated. It
runs on `workflow_dispatch` only and takes about an hour, so it is never part of
the default CI path. It loads `ifb` and the qdiscs the middlebox installs from the
runner's stock modules (and tries `linux-modules-extra` once if they are missing),
and fails in seconds, naming the module, if the kernel lacks one. Its last step
writes a bundle (`competitor_pair_report.py --bundle`) of the tables and each
accepted half's `summary.json` and `metrics.csv`, so a result is committed from
the run's own files and no figure is typed.

The runner is a shared, noisy host, so a pair it produces is a comparison between
the two halves of one job, not an absolute. The runs are recorded in
[`measurements/610-competitor-pair-hosted-runner/`](measurements/610-competitor-pair-hosted-runner/).

Two earlier runs (kernel 7.0.0-1019-azure) produced no pair. Every capped half and
all but one uncapped half were refused, because the competitor's stream was
missing the window's first 0.100–0.169 s. The refused runs' raw reports show the
cause (`record.json`, `refusal.cause`). The stream is the sender's and covers
exactly `end.sum_sent.seconds`. The harness laid it into a window of
`end.sum_received.seconds`, the receiver's clock, which is longer by the time the
flow's tail takes to drain the queue (0.143–0.191 s measured). A window passed
only when iperf3's first interval happened to straddle the omit restart and cover
the gap. The stream is now placed on the sender's own window and the goodput stays
the receiver's bytes over the receiver's seconds. A hole inside the sender's own
window is still refused.

After that fix, run 44796334506 (kernel 7.0.0-1016-aws, Intel Xeon 6975P-C, ifb
from the stock modules, calibration 9.572–9.573 Mbit/s) accepted all 6 halves, 3
complete pairs, none refused. The medians over the three pairs, from
`pair-run-44796334506/pair_record.json`, against each run's own solo windows
(9.562–9.564 Mbit/s, solo windows within 0.02% of each other):

| | competitor beside VTOP | share of its solo goodput | VTOP's committed-body rate | Jain's index |
|---|---|---|---|---|
| uncapped (scenario 22) | 6.631 Mbit/s | 69.33% | 2.282 Mbit/s | 0.807 |
| capped at 256 KiB/s (scenario 23) | 7.513 Mbit/s | 78.55% | 1.641 Mbit/s | 0.708 |

The cap gave the competitor 0.678–1.253 Mbit/s more in every pair. Jain's index is
lower with the cap because VTOP's rate is lower: the index measures how equal the
two rates are, not how well the link is used. The uncapped share here (65–71%) is
higher than on the two azure runs' one accepted half (53%) and on #481's Lima VM
(49%), on a different host and CPU, so compare the halves of one pair with each
other and not with those.

**Recorded** in [`measurements/481-egress-ceiling/`](measurements/481-egress-ceiling/)
(local `results/` are never committed, so that directory is the record:
`environment.json` names the machine, the binary and the noise).

| run | R | worst 1 s bucket / R | 60 s total / R | verdict |
|---|---|---|---|---|
| `egress-cap-rate-1mib-20261110T012508Z-ukqkoq` | 1 MiB/s | 0.9785 | 0.9336 | pass |
| `egress-cap-rate-4mib-20261110T012635Z-nr8xv2` | 4 MiB/s | 0.9812 | 0.9271 | pass |
| `egress-cap-rate-16mib-20261110T012737Z-nvmv45` | 16 MiB/s | 0.9918 | 0.8700 | **fail** (total): the seeder delivered 888 MB, under R × 60 s, so the window measured the seeder |
| `egress-cap-rate-16mib-20261110T012926Z-681a6q` | 16 MiB/s | 0.9725 | 0.9362 | pass, with the pre-seeded backlog |

The ratios are `egress_cap_check.py`'s, re-run over the committed
`engine_metrics_selected.csv` after the checker learned to recover each
bucket's interval at the runner's precision (`delta / delta_per_second`)
rather than from the millisecond-rounded `interval_seconds`; that moved
them in the fourth decimal and no verdict. No bucket in any run exceeded R.
The median bucket of each passing run is 0.968–0.969 of R, the predicted
0.969; single buckets scatter to ±0.01 of
that, which is the scrape-edge uncertainty (§3). Every total sits below that prediction because of the
engine's own gaps (startup, and the seconds between a cycle's last verify and
the next cycle's first upload, visible as dips in `egress_buckets.csv`), not
because of the shaper.

The competitor pair is recorded in `competitor_pair.json`, from a second lab
session at `bulk:120` / `duration_seconds: 300` (scenarios 22 and 23 as they
are now). Beside an uncapped VTOP the competing flow got **4.723 Mbit/s**
against 9.55 alone (49%); beside VTOP capped at 256 KiB/s it got **7.759
Mbit/s** against 9.547 alone (81%). Over the engine cycles each window wholly
contained, VTOP's committed-body rate was 3.184 Mbit/s uncapped (4 cycles,
82.9 s) and 1.741 Mbit/s capped (1 cycle, 37.3 s). The two solo windows of
each run agreed within 0.08% and 0.21%. One session on one host, one link
shape and one cap; the capped run's share rests on a single contained cycle.

History, kept in the same file and not current results: the first session's
uncapped control at `bulk:60` (5.06 Mbit/s beside VTOP against 9.558 alone),
two capped `bulk:60` attempts refused by the stream-placement check (spreads
0.349 s and 0.285 s, from iperf3's final interval line, which is now left out
of the placement — see above), and two more capped `bulk:60` attempts refused
because no ~40 s capped cycle fitted wholly inside a 60 s window, which is why
the pair moved to 120 s windows.

### The HTTP/3 counterparty, and the topology it adds (#484)

Neither the lab's MinIO nor AWS S3's own endpoint serves HTTP/3, so the
datagram half of the egress epic (#475) has nothing to measure against until
the lab provides a counterparty itself. The `h3` profile is that counterparty:
an nginx reverse proxy terminating TLS on `127.0.0.1:9443` — TCP **and** UDP —
and forwarding to the same MinIO every other scenario uses. It is a lab
fixture. Whether a production deployment would want a terminating proxy in
front of its store is a different question and is not answered here.

```bash
benchmarks/gen-h3-certs.sh                      # 30-day self-signed CA + leaf, git-ignored
docker compose -f benchmarks/docker-compose.benchmark.yml --profile h3 up -d
benchmarks/verify-h3.sh                         # proves HTTP/3 is negotiated
python3 benchmarks/run_benchmark.py benchmarks/scenarios/17-proxy-hop-tcp-baseline.yaml
docker compose -f benchmarks/docker-compose.benchmark.yml --profile h3 down
```

Four things about it are easy to get wrong quietly, so each is mechanical:

- **TLS is not optional.** HTTP/3 has no plaintext form, so unlike toxiproxy
  this hop cannot be an `http://` listener. `gen-h3-certs.sh` mints the
  material into `benchmarks/tls/` (git-ignored; the compose mounts refuse to
  invent a missing file, so a forgotten run fails at `up` rather than deep
  inside nginx). The proxy is handed the leaf certificate and its key as two
  single-file mounts and never the directory: `ca-key.pem` sits beside them,
  the proxy runs as the owner of both keys, and a proxy that could read the CA
  signing key could mint certificates the benchmark client trusts. Because
  those mounts are bound to the file and not the name, **restart the proxy
  after a run that says `action=minted`** —
  `docker compose -f benchmarks/docker-compose.benchmark.yml --profile h3 restart h3-proxy` —
  or it keeps serving the old leaf against the new CA. The engine's `verify_tls: false` permits plaintext endpoints
  and does **not** relax certificate verification, so the runner exports
  `SSL_CERT_FILE` pointing at that CA for scenarios that declare the hop — and
  leaves an operator's own `SSL_CERT_FILE` alone if one is already exported.
- **A scenario must declare the hop, and is then held to it.** `h3_proxy: true`
  is what lets the harness treat loopback 9443 as the lab store; loopback 9443
  is otherwise an entirely ordinary address for somebody else's TLS service,
  and handing it the lab's credentials would outrank the identity its operator
  brought. Declaring the hop and then dialling the store directly — through
  `VTOP_S3_ENDPOINT_URL`, or by editing the endpoint and forgetting the
  declaration — is refused before a seed byte exists.
- **The proxy must actually be serving HTTP/3.** A silent downgrade to TCP
  would leave every scenario passing and every later transport comparison
  measuring TCP against itself. `verify-h3.sh` establishes an HTTP/3 connection
  with a QUIC client, checks the negotiated ALPN, and cross-checks the protocol
  nginx **logged** for that same request; it then runs two controls — a
  plain-TCP fetch whose log line must not read `HTTP/3.0`, and the same probe
  against a port with no QUIC listener, which must fail. It exits non-zero and
  says what it saw if any of that does not hold.
- **The published port can move, and the authority has to move with it.** 9443
  is an unremarkable choice for somebody else's TLS service, so `VTOP_H3_PORT`
  republishes the proxy elsewhere — set it once and the publish, the harness
  endpoints and `verify-h3.sh` all follow it. Either way of setting it counts:
  exported in the shell, or filed in `benchmarks/.env`, which compose
  auto-loads and which is the form that survives a new terminal. Both are
  resolved the way compose resolves them — the shell first, then the file, then
  the default — by `lib/dotenv.sh` for the scripts and `engine._compose_value`
  for the harness, so a filed override cannot move the proxy while everything
  that has to find it goes on looking at 9443. Only the HOST side moves:
  nginx keeps listening on 9443, because `Alt-Svc` names a single port for
  HTTP/3 and the container's TCP and UDP listeners have to agree. What does
  follow the override is the *authority*, and it matters more than it looks.
  An S3 client signs the host **and port** into its SigV4 signature, and nginx
  leaves `$http_host` empty on HTTP/3 — so the proxy rebuilds that header, and
  a rebuild carrying the listener's port instead of the dialled one makes MinIO
  reject every signature with `SignatureDoesNotMatch`, which reads as a
  credential bug. nginx cannot discover its own publish, so compose hands it in
  as `VTOP_H3_ADVERTISED_PORT` and the image renders `nginx-h3.conf.template`
  at start-up. `verify-h3.sh` checks the forwarded `Host` and the advertised
  port on every run, on both wires.

```bash
# once, in benchmarks/.env — compose auto-loads it and everything follows
echo VTOP_H3_PORT=9543 >> benchmarks/.env

# or per command, which outranks the file exactly as it does for compose
VTOP_H3_PORT=9543 docker compose -f benchmarks/docker-compose.benchmark.yml --profile h3 up -d
VTOP_H3_PORT=9543 benchmarks/verify-h3.sh
VTOP_H3_PORT=9543 python3 benchmarks/run_benchmark.py benchmarks/scenarios/17-proxy-hop-tcp-baseline.yaml
```

`gen-h3-certs.sh` also writes `VTOP_BENCH_UID`/`VTOP_BENCH_GID` into
`benchmarks/.env`: the private key is mode 0600 and the proxy container runs as
whatever that pair says, so it has to be the key's owner or nginx dies reading
its own certificate. The ids are added once and never rewritten — if the
identity compose would resolve disagrees with the key's owner, the script
refuses and names both, rather than leaving a stale id to surface later as a
proxy that will not start. It judges what compose will actually use, so an
exported `VTOP_BENCH_UID` is checked too and the refusal says which of the two
places the value came from: an exported value cannot be corrected by editing
the file. Two identities are refused outright rather than filed. A pair that
cannot read the key is one. Root is the other: mint the material as an
unprivileged user, because a root nginx under `cap_drop: [ALL]` dies chowning
its temp paths long before it reads a certificate — so `VTOP_BENCH_UID=0`
would only move the failure somewhere that cannot explain it. A root run that
would mint is refused before it creates anything, so re-running as the right
user just works; material that already belongs to root is refused on reuse,
with the whole directory to hand over (`chown -R`) or remove.

`17-proxy-hop-tcp-baseline.yaml` is scenario 12 through the proxy on the
existing TCP path, and the two scenario files differ only where the topology
does. That pair — 17 against 12 — is what the proxy hop costs, and 17 is the
number any later transport comparison has to use as its baseline; comparing a
datagram run against scenario 12 instead would credit the wire with an extra
process, an extra TLS termination and an extra copy of every byte.

Read the 17-vs-12 difference for what it is, though: it is not the hop alone.
Scenario 12 reaches the lab store over plaintext HTTP/1.1, and a proxy that can
serve HTTP/3 cannot be plaintext, so scenario 17 also pays TLS termination and
whatever ALPN the shipped SDK negotiates against it — on this lab stack the AWS
SDK settles on HTTP/2, which the proxy's access log records per request. No
proxied baseline can avoid that (HTTP/3 has no plaintext form), which is one
more reason the datagram comparison belongs against scenario 17 rather than
scenario 12: both of its sides cross the same proxy on the same TLS.

Runner mode is host-only for this profile: the lab CA lives on the host and the
hardened engine container mounts only the binary and the run root, so
`runner_mode: container` with `h3_proxy: true` is refused rather than left to
fail at the handshake as something that reads like a proxy fault.

## 8. Clean benchmark data

```bash
rm -rf benchmarks/results/*        # results/ is git-ignored
```

MinIO objects live in the named volume `bench-minio-data`, which survives
`docker compose ... down`. Drop them wholesale by removing the volume:

```bash
docker compose -f benchmarks/docker-compose.benchmark.yml down -v
```

or delete a single run — every run namespaces its objects under its `run_id`.
The compose stack's `mc` alias lives only inside the ephemeral init
container, so point one at the published port first, with the same
`MINIO_ROOT_*` overrides the stack itself honors (#81). `${VAR:-default}`
below reads only the shell — if your overrides live in `benchmarks/.env`,
read the two values out and plug them in (`grep -E
'^MINIO_ROOT_(USER|PASSWORD)=' benchmarks/.env`); `.env` is compose DATA,
not shell code, so it is parsed, never sourced — the same rule the smoke
scripts follow, and sourcing would also let a filed value clobber an
exported one, inverting compose's shell-wins precedence. The bucket is
whatever the scenario filed (`vtop-bench-soak` for the soak):

```bash
mc alias set local http://localhost:9000 \
  "${MINIO_ROOT_USER:-minioadmin}" "${MINIO_ROOT_PASSWORD:-minioadmin}"   # once per host
mc rm -r --force "local/<bucket>/<run_id>/"
```

The prefix makes runs separable; only the volume or prefix deletion above
bounds growth — nothing expires benchmark objects automatically.

## 9. Add a new scenario

Copy any file in `scenarios/`, change the knobs, drop it in `scenarios/`.
Every parameter is configurable (see `lib/scenario.py` `DEFAULTS`):
volume, file_size, format, batch_max_records/bytes/age, compression(+level),
checksum, backend, duration_seconds, fault, sys_sample_interval, bucket,
endpoint_url, `runner_mode` and `engine_mode` / `engine_scrape_interval_seconds`
(§3), and the `shaping_*` keys (§7). `run_matrix.py --all`
automatically picks it up.

`file_size` also takes a whole number of bytes, for a workload of identical
objects (a line format stops at the first line that reaches it). A scenario
that sets `require_all_committed: true` asserts its outcome instead of only
recording it: the run still writes its summary, then exits 6 if any batch
failed, nothing committed, or — for whole-file input — fewer objects
committed than files were seeded (#663).

## Benchmark matrix coverage

| Dimension | Supported now | Notes |
|-----------|---------------|-------|
| File volume | ✅ 1k–1M (configurable) | very large volumes need disk + time |
| File sizes | ✅ small / medium / large / mixed | |
| Batch size | ✅ by count, by bytes, by time window | `batch_max_records/bytes/age` |
| Formats | ✅ jsonl, csv, txt, cef, leef, syslog, mixed, binary | binary/compressed sources via whole-file (`whole_file`) mode — scenario `10-binary-localfs` |
| Compression | ✅ none / gzip / zstd | |
| Checksum | ✅ sha256 / blake3 / disabled | all three engine modes (protocol §10) — scenarios `08-blake3-jsonl`, `09-checksum-disabled` |
| Upload backend | ✅ MinIO, in-memory mock, localfs; AWS S3 via endpoint+creds | `localfs` (VTOP-LocalFS profile) driven by scenario `10-binary-localfs` |
| Failure conditions | ✅ verification failure, replay/recovery | `backend: mock_fail`, `fault: replay` |
| Runtime duration | ✅ any (`duration_seconds`) | 5 min / 30 min / 1 h presets easy to add |
| Sustained backpressure | ✅ `seed_concurrently` + `backlog_multiplier` | a real deficit, not just sustained load — scenario `11-backpressure-soak` (#98) |
| Bandwidth-shaped upload | ✅ toxiproxy on the `shaped` profile, `shaping_*` keys | the upload link as the bottleneck — scenario `13-backpressure-soak-shaped` (#403) |
| Engine's own metrics | ✅ `engine_mode: run` | one long-lived `vtopctl run` per window, `/metrics` scraped per second into `engine_metrics.csv` (#510) — scenarios `19`-`21` (#481's rate criterion). `run_matrix.py --all` refuses a matrix that mixes engine modes, so run those three as their own matrix |
| Operator egress ceiling | ✅ `upload_max_egress_bytes_per_second` | the cap's rate from the engine's own counter (`19`-`21`, judged by `egress_cap_check.py`) and the competitor's goodput with and without it (`22`/`23`) — see [The operator egress ceiling](#the-operator-egress-ceiling-481) |
| Proxy hop in front of the store | ✅ nginx on the `h3` profile, `h3_proxy: true` | the topology control a transport comparison needs, and the lab's only HTTP/3 counterparty — scenario `17-proxy-hop-tcp-baseline` (#484) |
| Lossy / policed / queued link | ✅ the netem middlebox on the `netem` profile | loss, a policer and a real bottleneck queue, which a TCP-terminating proxy cannot produce — scenarios `14-lossy-wan`, `15-policed-uplink`, `16-contended-bottleneck` (#477) |
| What the upload costs a neighbour | ✅ `shaping_competitor`, netem only | one plain-TCP bulk flow in the same queue, measured alone / with VTOP / alone again — scenario `18-competing-flow` (#478). The competitor's goodput, not VTOP's, is what authorises a concurrency or rate knob |

## Running a round on AWS

[`aws/`](aws/README.md) holds everything a round on AWS needs: round files, a launch with a money guard and two
failsafes, the host's queue, and the scripts that watch, stop, collect and tear down. A round runs a published release.

## Ingesting a results directory (the v0.11.0 AWS round)

The round's results arrive as one tarball per benchmark (`SHA256SUMS` beside them). Everything below runs on a
laptop, never on the benchmark host, and nothing is typed into a chart or a table: the generators read the CSVs.
The round's results page is [`docs/benchmarks/aws-v0.11.1.md`](../docs/benchmarks/aws-v0.11.1.md), and the plan it
followed is [`docs/benchmarks/aws-v0.11.0.md`](../docs/benchmarks/aws-v0.11.0.md); the test that rehearses these
steps in a scratch repository is `tests/test_aws_ingest.py`.

```bash
# Once: the plotting stack the committed output is drawn with (Python 3.11 or newer; CI uses 3.12.16).
python3 -m venv .venv-report && . .venv-report/bin/activate
python3 -m pip install --require-hashes -r benchmarks/kafka_compare/requirements-report.txt

# Per tarball: verify it, unpack it OUTSIDE the repository, check the run is complete (the first harness shown).
( cd ~/.tmp/v011-aws && sha256sum -c SHA256SUMS )
mkdir -p /tmp/aws-in && tar -xzf ~/.tmp/v011-aws/596-v0110-c6i4x.tar.gz -C /tmp/aws-in
python3 benchmarks/kafka_compare/run.py --check /tmp/aws-in/v0110-596-c6i4x      # 0 = complete
# The same `--check RUN_DIR` is on crash.py and on the archive, link and spool run.py. failover.py has none:
# its report refuses a partial run by name.
```

Place each run under its kind's committed results location with `cp -r` (the directory name is the run id; a
run is never renamed or edited), add the `report.json` where the table says one is needed, and commit. The
regenerate scripts read `HEAD`, so a run that is not committed is not regenerated.

| issue | `cp -r` (from `/tmp/aws-in`) | `report.json` (`doc` / `img_dir` under `docs/benchmarks/`) | writes |
|---|---|---|---|
| #596 throughput and latency | `v0110-596-c6i4x` to `benchmarks/kafka_compare/results/` (it holds `results.csv`, `e2e_hist.csv` and `environment.json`) | `kafka-comparison-aws-v0.11.0.md` / `img/aws-v0.11.0` | the same, plus `img/aws-v0.11.0/kafka-compare-*`: throughput, latency, consume, `e2e-cdf`, `resources` and `profile-latency` |
| #597 failover | `failover-v0110-c6i4x` to `benchmarks/kafka_compare/results/` | `kafka-failover-aws-v0.11.0.md` / `img/aws-v0.11.0` | the same, plus `img/aws-v0.11.0/kafka-failover-*` |
| #599 whole-replica-set crash | `crash-v0110-c6i4x` to `benchmarks/kafka_compare/results/` | `kafka-crash.md` / `img/aws-v0.11.0`, plus `"latency_run": "v0110-596-c6i4x"` (the #596 run on the same host: its end-to-end latency of the three configurations is drawn beside the crash loss; without the key the page is the loss alone and `img_dir` is not needed) | `kafka-crash.md`, `img/aws-v0.11.0/kafka-crash-loss.*`, `kafka-crash-drop-gap.*` and `kafka-crash-vs-latency.*` |
| #746 archive, store kills | `archive-store-kills-v0110` to `benchmarks/archive_compare/results/` | `archive-comparison-store-kills.md` / `archive/img/store-kills` | the same, plus `archive/img/store-kills/*` |
| #746 archive, time kills and fault | `archive-time-kills-fault-v0110` to `benchmarks/archive_compare/results/` | `archive-comparison-time-kills-fault.md` / `archive/img/time-kills-fault` | the same, plus `archive/img/time-kills-fault/*` |
| #747 link | `link-hosted-v0110` to `benchmarks/link_compare/results/` | none: `link-comparison.md`, `link/img/` | `link-comparison.md`, `link/img/*` |
| #748 spool, crash | `spool-hosted-crash-v0110` to `benchmarks/spool_compare/results/` | `spool-comparison-crash.md` / `spool/img/crash` | the same, plus `spool/img/crash/*` |
| #748 spool, rotation | `spool-hosted-rotation-v0110` to `benchmarks/spool_compare/results/` | `spool-comparison-rotation.md` / `spool/img/rotation` | the same, plus `spool/img/rotation/*` |

(The run ids are the command sheet's; use the ids the runs were given.) The cross-product summary (`compare_common/summary.py`) draws every committed run of a kind: each of its charts takes its rows from the runs that measured one of its cells and names each as a source, and two current runs of a kind that measured the same cell are refused, since their repetitions are not one sample (a newer run can replace an older one, below). A run whose plan puts another profile first (VTOP `verify-readback`) is named there with a link to its own page, and not drawn. The reason for the `report.json` column:
the generators write fixed paths, so two committed runs of one kind write the same page and `regenerate.py` refuses
them ("two runs write the same file"). The laptop's two committed Kafka runs keep the default paths and stay what the
README quotes; the AWS runs sit beside them. A `report.json` is
`{"doc": "docs/benchmarks/<page>.md", "img_dir": "docs/benchmarks/<kind's image directory>/<dir>"}` and is the one
file added to a run by hand.

The December 2026 round on v0.12.7 ([results](../docs/benchmarks/aws-v0.12.7.md)) added these. A plan cut from `full`
so that each part is a complete run (`dec-drain` and `dec-live`: its `smoke` cell with `drain` or `live`) is a run like any other: its
`environment.json` holds the plan.

| issue | run | `report.json` (`doc` / `img_dir` under `docs/benchmarks/`) | `supersedes` |
|---|---|---|---|
| #748 spool, rotation | `spool-v0127-rotation` | `spool-comparison-rotation.md` / `spool/img/rotation` | `spool-hosted-rotation-v0111` |
| #748 spool, crash | `spool-v0127-crash` | `spool-comparison-crash.md` / `spool/img/crash` | `spool-hosted-crash-v0111` |
| #748 spool, drain | `spool-v0127-drain` | `spool-comparison-drain.md` / `spool/img/drain` | none: no earlier run measured `drain` |
| #746 archive, read-back fault | `archive-v0127-readback` | `archive-comparison-readback.md` / `archive/img/readback` | none: another VTOP profile, not drawn on the summary |
| #746 archive, drain | `archive-v0127-drain` | `archive-comparison-drain.md` / `archive/img/drain` | none: no earlier run measured `drain` |
| #746 archive, live | `archive-v0127-live` | `archive-comparison-live.md` / `archive/img/live` | none: no earlier run measured `live` |

To REPLACE a committed Kafka comparison run (throughput, failover or crash) with a newer one of the same kind, the
newer run's `report.json` says so instead: `{"supersedes": "<the earlier run's id>"}`, with no `doc` or `img_dir`, so
it writes the kind's default page and images (it may still name its own, both or neither). The earlier run stays
committed, its raw data checked against `HEAD` as before, but `regenerate.py` no longer draws it. The named run must
be committed in the same results directory, be of the same kind, and have started earlier (by `environment.json`'s
`started_at`, since run ids are free text); a cycle is refused, and two current runs writing one file are still
refused. The README's evidence charts and prose (`readme_charts.py`, `tests/test_readme_charts.py`) read the one
current run of each kind they chart (throughput, failover) through the same rule, `regenerate.current_run`, and
refuse when there is not exactly one, so a superseding run moves the README's figures with it. Several current runs of
a kind are allowed when no two of them measured the same matrix and profile on the same class of host: then the README
draws the one on the kind's default page, and the others need a `doc` and `img_dir` of their own. After a change, run
`readme_charts.py` and commit what it writes, and the README test names any sentence whose figure moved.

**Two classes of host (#737)** are never merged. A run on one recorded instance type cannot supersede a run on
another: give it its own `doc` and `img_dir`. The cross-product summary then shows both classes side by side, one chart
and one column each, and averages nothing over them; two runs of one cell on one class are refused as before. Its
section "Where VTOP is slower, and by how much" has a line per class too.

A newer archive, link or spool run replaces an earlier one the same way, on its page and in the cross-product
summary. It must have measured everything the earlier run did (each system, profile, cell and variant), or
`compare_common/regenerate.py` refuses it and names what would be lost. Unless it takes the kind's default page, give
it the earlier run's `doc` and `img_dir` beside `supersedes`, so that the page keeps its address.

```bash
# What goes in git: the CSVs and environment.json are what the reports read; logs/ is provenance. Keep a run
# under about 20 MB. If logs/ is larger, leave it out of the commit and attach the tarball to the release.
du -sh benchmarks/*_compare/results/<run-id>; find benchmarks/*_compare/results/<run-id> -size +5M

git add benchmarks/<kind>_compare/results/<run-id> && git commit -m "benchmarks: the v0.11.0 AWS results, <run-id>"

# Regenerate every committed run, as the CI drift check does. Exit 2 names what is wrong and writes nothing wrong.
python3 benchmarks/kafka_compare/regenerate.py       # the Kafka throughput, failover and crash runs
python3 benchmarks/compare_common/regenerate.py      # the archive, link and spool runs
git status --porcelain -- docs/benchmarks/           # the new pages and images, and nothing modified
git add docs/benchmarks && git commit -m "benchmarks: the generated pages for the v0.11.0 AWS results"
python3 benchmarks/kafka_compare/regenerate.py && python3 benchmarks/compare_common/regenerate.py
git status --porcelain -- docs/benchmarks/           # must print nothing: that is the drift check
```

Then add each new page under Benchmarks in `mkdocs.yml` (a page missing from the nav fails `mkdocs build
--strict`), write the round's results page with links to the new pages (as `docs/benchmarks/aws-v0.12.7.md` does
for the December round; `docs/benchmarks/aws-v0.11.0.md` is the plan and stays one), and run `mkdocs build --strict`.

What a refusal means on the day:

- `report refused: ... is partial` / `run_state`: the run did not finish; `--check` lists the rows it still owes.
  Resume it on the host (`--resume`); never edit the CSV.
- A crash run with a configuration under ten ok crashes is refused by name
  (`crash_report.MIN_OK_CRASHES`): the harness's `refused` and `failed` rows are kept, and ten of the planned twelve
  must be ok. `report.py <dir> --min-ok N` previews a shorter run without committing it.
- A Kafka throughput run that varies partitions, producers, compression or profile is refused by name until the
  grouped charts draw that dimension (#600); the default one-partition, one-producer run is drawn, with its
  end-to-end rows (and Kafka's `fsync-parity` ones) and resources when it recorded them. A run whose matrix has the
  end-to-end mode but whose `e2e_hist.csv` is missing or disagrees with the CSV, or whose matrix asks for resources
  and has an ok row without them, is refused by name. A crash run whose `report.json` names a `latency_run` is
  refused when that run is on another host, kernel, node limits or Kafka image, or lacks a configuration the crash
  run measured.
- A comparison run whose plan did not run a chart's cells (the hosted plans run correctness cells only) draws the
  charts it has and names the others on the page ("Not run in this plan, so not drawn").

### Repeating a published chart

```bash
python3 benchmarks/reproduce.py                       # every chart, its command, or why it has none
python3 benchmarks/reproduce.py link-committed --run  # measure again on this host, and draw the chart from the new run
python3 benchmarks/reproduce.py --check               # redraw every committed chart; what CI runs
python3 benchmarks/reproduce.py --write               # after a new run or plan: docs/benchmarks/reproduce.md
```

A run records the command that started it (`commands` in `environment.json`, one more line per `--resume`). The script
uses that command, or, for a run from before it was recorded, one rebuilt from the recorded plan or matrix. It accepts
either only when the runner's own code turns it into exactly what the run recorded, and otherwise lists the chart as
not repeatable today. So a plan that a published run names must stay in its `plans.json`, unchanged.

### What a run records about its host and its commits (after the v0.11.1 round)

- **`vtop_commit` is the engine, `harness_commit` the checkout.** Every harness records as `vtop_commit` the last
  commit that changed what the VTOP image is built from (`crates`, `Cargo.toml`, `Cargo.lock`, `.cargo`,
  `docker`), not HEAD, so a release tag with a newer `benchmarks/` laid over it and committed (an overlay) is
  recorded as the release's engine. `VTOP_ENGINE_REF=<tag or sha>` names it explicitly; it is refused, before any
  Docker work, unless those five paths are the same trees at the ref as at HEAD, since the image is built from the
  checkout. The checkout's HEAD is the top-level `harness_commit` of `environment.json` (the failover and crash
  kinds keep theirs in `comparable`, as before); it is outside the fingerprint, so a resume after a harness-only
  commit is not refused for it, and a resume keeps the one that started the run (a throughput resume from another
  checkout is recorded as an event). The throughput and cross-product footers name it only when it differs from
  `vtop_commit`; the failover and crash footers do not show it.
- **`label`** says what `docker version` called the server (`Docker Desktop` or a Linux `Docker Engine`), never
  an assumed one. **`worktree_dirty`** ignores untracked files under `benchmarks/*/results/` (another run's
  output); a modified tracked file, results included, still counts.
- **Host class.** A `laptop`-class plan (the smokes) is refused on a host whose EC2 instance type IMDSv2 names,
  unless `--host-class dedicated` or `--host-class hosted` says which it is (archive, link and spool);
  `--host-class laptop` there is refused too, and so is a resume of a run recorded as `laptop`. The link
  comparison probes the host's disk unless `--no-disk-probe` is given, as the archive and spool ones do; the
  GitHub-hosted workflow passes it, and a resume of a run that recorded no probe adds none.
- **The S3 tap counts object PUTs.** K1 and K2 count a PUT only when it names a key below the bucket (an object,
  a part, a manifest); a bucket-level PUT such as CreateBucket is forwarded and traced with an empty `put_n`, so
  a tool that creates its bucket at every start does not spend PUT 1 on it (#748). The `verify-fault` cell
  refuses, with its HEAD and PUT counts, a tool the tap saw issue no object GET: there was nothing to corrupt
  (#746).

## Native segment write amp / proof overhead (#189)

The Python scenarios above drive the **archive** `vtopctl` path. Native
segment write amplification and proof-carrying overhead are measured in-process
by the Rust harness (see
[`docs/WRITE_AMP_PROOF_OVERHEAD.md`](../docs/WRITE_AMP_PROOF_OVERHEAD.md)):

```bash
mkdir -p benchmarks/results/native-write-amp
VTOP_WRITE_AMP_JSON=benchmarks/results/native-write-amp/summary.json \
  cargo test -p vtop-log --test write_amp_proof_harness --locked -- --nocapture
```

That report complements matrix issues #92 / #98 / #130; it does not claim
Kafka superiority.

## Native fetch I/O research (#190)

Native fetch I/O strategy research (buffered page cache vs Linux
`sendfile`/`splice` vs experimental `O_DIRECT`, with an explicit gate before
`io_uring`) is measured in-process by the Rust harness (see
[`docs/FETCH_IO_RESEARCH.md`](../docs/FETCH_IO_RESEARCH.md)):

```bash
mkdir -p benchmarks/results/native-fetch-io
VTOP_FETCH_IO_JSON=benchmarks/results/native-fetch-io/summary.json \
  cargo test -p vtop-log --test fetch_io_research_harness --locked -- --nocapture
```

This is a research harness — it does not ship three production fetch engines.
It complements matrix issues #92 / #98 / #130 and does not claim Kafka
superiority.

## Native metadata saturation research (#192)

Single three-node metadata Raft saturation and sharding-trigger criteria are
measured in-process by the Rust harness (see
[`docs/METADATA_SATURATION_RESEARCH.md`](../docs/METADATA_SATURATION_RESEARCH.md)):

```bash
mkdir -p benchmarks/results/native-meta-saturation
VTOP_META_SATURATION_JSON=benchmarks/results/native-meta-saturation/summary.json \
  cargo test -p vtop-meta --test metadata_saturation_harness --locked -- --nocapture
```

This is a research harness — it does **not** implement multi-group metadata
sharding (epic #93). Multi-hour dedicated soaks remain deferred.

## VTOP vs Apache Kafka, same client (#595)

`kafka_compare/` runs a three-node VTOP cluster (Kafka gateway on the range
leader) and a three-broker Apache Kafka cluster in containers with identical
limits, one at a time, and drives both with the same JVM Kafka perf tools:
saturation throughput, latency at fixed fractions of Kafka's saturation, and
consume throughput, each cell proven by a byte-exact read-back first.
`kafka_compare/crash.py` kills the whole replica set of each system at once,
with and without the loss of the host's page cache, and counts the
acknowledged records that did not survive (#599; needs a Linux host with
`dm-flakey` and root for the power-loss mode).
`kafka_compare/report.py` turns a run's CSV into the charts and
`docs/benchmarks/kafka-comparison.md`, and refuses partial or mixed data. See
[`kafka_compare/README.md`](kafka_compare/README.md).

## Design principles

- Benchmark logic is **separate** from engine logic (drives the binary only).
- **No hardcoded paths** — output dirs, seed dirs, and the binary are configurable.
- **Every parameter** is scenario-configurable.
- Results are **reproducible** (seedable generators) and **never overwritten**.
- Simple **CSV/JSON** output for later analysis.
- Local **Docker Compose** first; structure is extensible toward Kubernetes.

## Known limitations

- **System metrics** are best with `psutil`; the `ps` fallback reports CPU%/RSS
  of the process tree only (disk/network show 0).
- **Mid-flight restart** is approximated via the fault/replay path
  (`mock_fail` → failed batches → recovery), not a hard kill at a random instant.
- Very large volumes (100k–1M files) are supported but bounded by local disk and
  time; start small and scale up.
