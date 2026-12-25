# Measured results

<!-- The text and charts below are the README's "Evidence" section, inlined at
     build time by scripts/docs_hooks.py so there is one source. Edit
     README.md; benchmarks/readme_charts.py draws the charts. -->

<!-- vtop:include README.md section="Evidence" -->

## The full reports

- [Comparison summary](comparison-summary.md): VTOP against other telemetry and archive
  products, per use case, with the fairness rules and the limits. Cells are
  "not measured yet" until a run is committed. It says
  [where VTOP is slower, and by how much](comparison-summary.md#where-vtop-is-slower-and-by-how-much),
  in one table per source.
- [Reproduce a chart](reproduce.md): the one command that repeats each published
  chart, the two classes of host, and the charts that cannot be repeated today.
- [Kafka comparison](kafka-comparison.md) and [Kafka failover](kafka-failover.md):
  method, raw data and every condition.
- [AWS plan, v0.11.0](aws-v0.11.0.md): the plan for the AWS round, the method and the
  limits of each benchmark, and what each result was to close. The round ran on
  v0.11.1, and its results are in [AWS results, v0.11.1](aws-v0.11.1.md).
- [AWS results, v0.12.7](aws-v0.12.7.md): files, a syslog spool and a Kafka topic to
  object storage, against Vector, Fluent Bit and Kafka Connect: drain rates, latency,
  crashes, rotation and a corrupted read-back.
- [Egress transport research](../EGRESS_TRANSPORT_RESEARCH.md): the upload
  path on long, lossy and policed links.
- [Throughput research](../THROUGHPUT_RESEARCH.md): what the per-stage
  numbers do and do not claim.
