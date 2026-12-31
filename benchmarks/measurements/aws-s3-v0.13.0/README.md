# v0.13.0 against Amazon S3, 2026-12-31

38 short runs of the archive engine against Amazon S3. All 38 passed. These are laboratory tests on rented hosts with a
public log file, not production use.

`runs.csv` has one row for each run.

## What ran

- **Engine:** the published v0.13.0 archive for `aarch64-unknown-linux-gnu`, commit d4d8e6a2e, SHA-256
  `f5e2ee05a32d5d36c024fdfed32c8f86e7540989e4c8d7e9988bd9fa367acfbf`. One engine for each run, a SQLite ledger, the file
  source, batches of 16 MiB, up to eight at a time. The file makes five of them.
- **Input:** `SSH.log` of the public Loghub collection with a final newline, 73,417,507 bytes. The `policed` run took
  its first 32 MiB, to the end of a line.
- **Modes:** `size-only` (no checksum), `sha256-store` (S3's own SHA-256) and `blake3-readback` (read back) compress with
  zstd and upload in one request. `sha256-multipart` and `sha256-raw-mp` do not compress and use multipart upload; an object
  uploaded in parts is read back. The `policed` run used `sha256-raw-mp`.
- **Credentials:** the role of the EC2 instance, from the instance metadata service.
- **Hosts:** one t4g.small in `us-east-1`, where the bucket was (4 runs), and one t4g.medium in `eu-west-1` (34 runs).
- **Check:** a program that shares no code with the engine read every object back from S3, unpacked it and compared it with
  the input at the range that the ledger names. A run passes if every byte is covered, no committed row names a bad object,
  and the way each object was verified is the expected one.

## Results

| Condition | `condition` | Runs | Median time until all is committed |
|---|---|---|---|
| Nothing added, `us-east-1` | `native` | 4, one for each mode | 0.97 to 1.48 s, one run each |
| Nothing added, `eu-west-1` | `native` | 9 | 2.42 s without checksums and with SHA-256, 3.24 s with BLAKE3 |
| Engine killed with SIGKILL during the upload, started again | `sigkill` | 10 | 3.26 s with SHA-256, 4.18 s with BLAKE3 |
| Connection cut for 60 s during the upload | `partition` | 4 | 62.62 s with SHA-256, 63.75 s with BLAKE3 |
| 1 % and 5 % of outgoing packets lost | `loss1`, `loss5` | 2 and 2 | 4.37 s and 13.98 s |
| Outgoing packets delayed by 20 ms, standard deviation 10 ms | `jitter` | 2 | 3.63 s |
| 10 Mbit/s in both directions, set in the kernel | `tc10` | 2 | 5.56 s with SHA-256, 10.03 s with BLAKE3, one run each |
| 10 Mbit/s, set with `max_egress_bytes_per_second` | `cap10` | 2 | 5.43 s with SHA-256, 6.05 s with BLAKE3, one run each |
| 1 Mbit/s outgoing, packets above it dropped | `policed` | 1 | 322.32 s |

In all 38 runs: no unsafe commit, no bad object, every range committed once, no object without a ledger row.

**In two runs, four of the five ranges were stored twice.** These are the two BLAKE3 runs with the cut connection. The engine
committed one copy of each and left the other in the bucket with its manifest, on a ledger row marked `superseded`:
3,983,449 bytes in each run. The columns `data_objects`, `extra_copies` and `extra_copy_bytes` show it. `duplicate_bytes`
counts committed rows only, so it is 0 there. The other 36 runs have one object for each range.

## What this does not show

- Few repeats, and one short file. Ten kills without a loss still allow a rate of up to 26 % (95 % bound).
- All ten kills came about one second after the start, while the first four objects were being sent and before any commit.
  None came during verification or at a commit.
- Not tested: the replicated cluster, the Kafka and syslog sources, whole-file mode, Object Lock, an outage of the store of
  more than a minute, and more than one engine.
- The times are not comparable with those of other rounds, which had other hosts, inputs or repeats.
- It is not the S3 compatibility suite, which last ran against Amazon S3 on v0.11.1.

The engine logs, ledgers and the check's own output are kept, but not here: they name the account and its bucket.
