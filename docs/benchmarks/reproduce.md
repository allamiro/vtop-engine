# Reproducing the measured charts

CI runs the commands that draw the charts again. The commands under *Measure
again* were written from the harness and have never been run as written here.

Two different things can be reproduced: a chart from the data committed with it,
which gives the same chart, and the measurement itself, which gives new numbers
from your host.

Run every command from the repository root.

## Draw the charts again from the committed data

Use Python 3.12, the version CI draws them with. The charts are compared byte for
byte, and another version may draw them differently.

```bash
python3 -m pip install --require-hashes -r benchmarks/kafka_compare/requirements-report.txt
python3 benchmarks/kafka_compare/regenerate.py    # Kafka comparison, failover and crash pages
python3 benchmarks/compare_common/regenerate.py   # archive, spool and link pages, comparison summary
python3 benchmarks/readme_charts.py               # the README's evidence charts
git status --porcelain -- docs/                   # nothing: the committed charts match their data
```

CI runs these on each change and fails when a committed chart differs
(`benchmark-charts` in `.github/workflows/ci.yml`).

## Measure again

One command per run below, written for the harness as it is now. A result is
comparable with a committed one only on the same class of host and the same
VTOP commit; the committed run's `environment.json` records both, with its
limits, images and matrix. The harnesses have since gained options and cells, so
to repeat a run as it was, check out its commit first and read the harness's
README there. Each harness needs Docker; its README lists the rest.

Four of the plans are labelled `hosted`, while their committed runs were recorded
as `dedicated`, so their commands say `--host-class dedicated`. That is true only
on a machine that nothing else uses; on your own computer say
`--host-class laptop`, and leave the option out only on a hosted runner.

| Pages | Committed run | Command |
|---|---|---|
| [Kafka comparison](kafka-comparison.md) | `20261109T232328Z` | `python3 benchmarks/kafka_compare/run.py --no-e2e --no-fsync-parity` |
| [Kafka failover](kafka-failover.md) | `failover-20261111T032549Z`, `failover-v0111-c6i4x` | `python3 benchmarks/kafka_compare/failover.py --profile defaults` |
| [Whole-replica-set crash](kafka-crash.md) | `crash-v0111-c6i4x-30-r200` | `python3 benchmarks/kafka_compare/crash.py --setup-flakey 10240 --teardown-flakey --crashes 30 --rate 200 --max-hours 4` |
| [Group commit crash](kafka-crash-group-commit-v0.12.0-rc.3.md) | `crash-ab-v0120rc3-30-r200` | the command above with `--configs vtop-group-commit-off,vtop-group-commit-on` |
| [Archive, drain](archive-comparison-drain.md) | `archive-v0127-drain` | `python3 benchmarks/archive_compare/run.py --plan dec-drain` |
| [Archive, live](archive-comparison-live.md) | `archive-v0127-live` | `python3 benchmarks/archive_compare/run.py --plan dec-live` |
| [Archive, store kills](archive-comparison-store-kills.md) | `archive-store-kills-v0111` | `python3 benchmarks/archive_compare/run.py --plan hosted-store-kills --host-class dedicated` |
| [Archive, time kills](archive-comparison-time-kills-fault.md) | `archive-time-kills-fault-v0111` | `python3 benchmarks/archive_compare/run.py --plan hosted-time-kills-fault --host-class dedicated` |
| [Archive, read-back fault](archive-comparison-readback.md) | `archive-v0127-readback` | `python3 benchmarks/archive_compare/run.py --plan verify-readback` |
| [Spool, drain](spool-comparison-drain.md) | `spool-v0127-drain` | `python3 benchmarks/spool_compare/run.py --plan dec-drain` |
| [Spool, crash](spool-comparison-crash.md) | `spool-v0127-crash` | `python3 benchmarks/spool_compare/run.py --plan hosted-crash --host-class dedicated` |
| [Spool, rotation](spool-comparison-rotation.md) | `spool-v0127-rotation` | `python3 benchmarks/spool_compare/run.py --plan hosted-rotation --host-class dedicated` |
| [Link comparison](link-comparison.md) | `link-hosted-v0111` | `python3 benchmarks/link_compare/run.py --plan hosted` |

The crash runs need one Linux host with `dm-flakey` and passwordless `sudo`, and
the link comparison needs Linux with `ifb`. The harness READMEs
([Kafka](../../benchmarks/kafka_compare/README.md),
[archive](../../benchmarks/archive_compare/README.md),
[spool](../../benchmarks/spool_compare/README.md),
[link](../../benchmarks/link_compare/README.md)) say what each needs and how to
resume an interrupted run.

Where VTOP is slower than Apache Kafka, and by how much, is a table on the
[Kafka comparison](kafka-comparison.md#where-vtop-is-slower-and-by-how-much)
page, drawn from the committed run like the rest of that page.

Two charts in the README, on upload paths, are drawn from
[`483-tcp-baseline`](../../benchmarks/measurements/483-tcp-baseline) and
[`663-policed-uplink`](../../benchmarks/measurements/663-policed-uplink), whose
`environment.json` files record how they were measured. No single command in the
repository repeats either of those two measurements.
