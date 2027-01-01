# v0.13.1 on AWS, 2027-01-01: the cells of November 2026, and the corrupted read-back

43 rows of VTOP alone (#746, #747, #748): files and a Kafka topic to object storage under kills, rotation, a corrupted
read-back, and an upload over a policed link. **The store was MinIO on the same host, not Amazon S3.** These are
laboratory tests with generated records, not production use.

## What ran

- **Engine:** v0.13.1, commit 65e875681, image `sha256:12d18ec87a83e782a3f96f6dbe1128b6f6ae7d74553328a70aa7b126085f92e9`,
  with 2 CPUs, 2 GiB and no swap.
- **Harness:** `main` at 789b74d70, the round
  [`november-cells-vtop`](https://github.com/allamiro/vtop-engine/blob/main/benchmarks/aws/rounds/november-cells-vtop.json).
- **Host:** one c6i.4xlarge in `us-east-1`, gp3 disk with ext4, kernel 7.0.0-1021-aws. Kafka 4.3.2 and MinIO ran on it too.
  The round took 168 minutes, and every stage ended at the first try.
- **Before it:** a gate of 6 short rows with 3 kills, one row of them with a syslog spool. All were `ok`. They are not in these
  tables.

| File | Run | What |
|---|---|---|
| `files-crash.csv` | `spool-v0131-files-crash` | files, kills K1 to K3 |
| `files-rotation.csv` | `spool-v0131-files-rotation` | files, a kill after a rotation (K4), and rotation while the engine is stopped |
| `kafka-store-kills.csv` | `archive-v0131-store-kills` | Kafka, kills K1 and K2 |
| `kafka-time-kills.csv` | `archive-v0131-time-kills` | Kafka, kills K3, and three refused rows |
| `kafka-readback.csv` | `archive-v0131-readback` | Kafka, one object in five changed when it is read back |
| `link.csv` | `link-v0131-link` | 48 files over a link of 10 Mbit/s with 100 ms delay that drops what is above |

`files-crash-kills.csv`, `files-rotation-kills.csv`, `kafka-store-kills-kills.csv` and `kafka-time-kills-kills.csv` have one row
for each kill. In `link.csv` the host class says `hosted`, after the plan; the run was on this host.

## Results

Of the 43 rows, 40 are `ok` and 3 are refused as planned: the profile of `verify-fault` in `kafka-time-kills.csv` reads no
object back, so the fault cannot reach it. Six of the 40 are smoke rows.

**Kills.** 24 runs with 72 kills (`kill -9`): no record lost, none stored twice, no torn or orphan object. Half of the kills
did not come at an upload, and 9 show nothing:

| Cell | Kills | When they came |
|---|---|---|
| files K1, as an upload begins | 9 | 3 before anything was archived, 6 with part of the 1,600,000 lines archived |
| files K2, right after the store answered | 9 | 2 before anything else was archived, 7 with part archived |
| files K3, at a seeded time | 9 | **all 18 s or more after the last line was committed. They show nothing** |
| files K4, just after a rotation by `rename` or `copytruncate` | 18 | 100,000 to 120,000 of 130,000 lines archived, no batch under way |
| Kafka K1 | 9 | nothing archived or committed |
| Kafka K2 | 9 | 3 with nothing archived, 6 with 22,000 to 44,000 of 100,000 records archived. No offset committed in any |
| Kafka K3 | 9 | about 86,500 of 100,000 records committed, the rest waiting for the batch age of 60 s |

**Rotation while the engine is stopped.** Six runs of 99,999 lines: none lost, none stored twice. v0.11.1 stored 2,031 lines
twice in each run of this cell, and v0.12.7 none. Since v0.12.0 the file source recognises a rotated file (#977, #980, #984).

**A corrupted read-back.** This cell uses the profile `verify-readback`. The default profile reads nothing back from this store,
so it cannot notice such a fault. In three runs 20 data objects and 13 manifests were changed on their way back to the engine.
All 33 batches failed, and none was committed on that evidence. **The S3 client caught all 33, by the checksum that the store
sends along. VTOP's own BLAKE3 comparison comes after that, so this run did not test it.** 23 ranges were written a second time,
so 40,902, 10,513 and 25,226 of 100,000 records are stored twice.

**The policed link.** 48 of 48 objects, 960 MiB in 1,629.3 s, with 1.22 bytes on the wire for each byte of the files.
v0.11.1 took 1,638.7 s. One run each, so this shows no difference.

## What this does not show

- Any speed, and anything about other tools, which did not run.
- The replicated cluster and its Kafka gateway, a syslog spool (one short row of the gate aside), a power loss, or Amazon S3 itself.
- A rate: 36 kills at an upload without a loss still allow one of up to 8 % (95 % bound), if each kill counts as an independent
  trial. They came in 12 runs, and 0 of 12 allows up to 22 %. Of the 36, 22 came at a data object and 14 at its manifest. The
  Kafka kills K1 and K2 always came at the first upload request after a start.
- Anything beside November's rows of files K1 and K2 or of `verify-fault`. In November the fault proxy counted one more request, so
  those kills came earlier or not at all, and `verify-fault` ran with a profile that reads nothing back.
- `seconds_to_first_object_after_restart` cannot be read beside the rows of November, which measured it in another way.

The engine logs and the objects are kept, but not here: they name the account and the host.
