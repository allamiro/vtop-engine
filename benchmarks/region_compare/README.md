# The cross-region cell (#747)

One VTOP engine uploads whole files over HTTPS to S3 buckets in four regions on three continents, over the full link
and over three limited ones, and is killed during an upload. The harness then reads every object back with its own
client and compares SHA-256.

No run against real regions has been committed yet. What a hosted runner proves is the harness, not the numbers.

```bash
python3 benchmarks/region_compare/run.py --plan jan-regions --dry-run       # rows and projected hours
python3 benchmarks/region_compare/cost.py smoke jan-regions jan-limited jan-loss1   # requests, bytes, money
python3 benchmarks/region_compare/run.py --plan lab --release v0.12.13      # Linux with Docker, no AWS
python3 benchmarks/region_compare/run.py --plan smoke --bucket-prefix NAME --release v0.12.13   # real regions
python3 benchmarks/region_compare/run.py --check benchmarks/region_compare/results/RUN_ID
```

The exit code is 0 only when every planned row is there and `ok`: 3 when rows remain, 4 when a row failed, 5 when a
row was refused, 2 when nothing started, 1 when the harness itself could not go on. The rows are kept then, and
`--resume` goes on from there.

## The rig

```
engine, packet capture, calibration client  ->  gateway (tc)  ->  S3 in a region, or the lab's MinIO over TLS
one network namespace                           outward interface  ->  calibration server on the same host
```

Only the engine's traffic crosses the gateway. The harness's own reads, the upload of results and the host's remote
control do not, so they are never shaped. The shape is on the gateway and not on the engine's own interface because a
packet dropped there is not a lost packet to the sender: its kernel is told at once and sends again, so a policer or 1%
of loss would cost nothing. The gateway forwards TCP to the TLS port, DNS and the calibration, and drops the rest.

| Link | Shape (upload only; the delay is the region's own) |
|---|---|
| `full` | none |
| `limited` | 10 Mbit/s token bucket of 5,000 bytes, queue of one bandwidth-delay product, at least ten packets |
| `limited-loss1` | the same behind 1% of loss, in bursts (`lib/netem.py`) |
| `limited-policed` | 10 Mbit/s token bucket of 5,000 bytes, no queue |

A UDP flood goes through the installed shape before and after each run. Two figures more than 10% apart, a mean more
than 10% off the rate, or a shape that reads differently afterwards make the run `NO RESULT`. This calibrates the
shaper on the host. It says nothing about the path to the region, which nobody here controls.

## The cells

| Cell | What must hold |
|---|---|
| `untrusted` | the engine, given a trust store without the endpoint's issuer, stores nothing and names the certificate. First in every plan; without it every other run against that region is refused |
| `tamper` | an altered object, an altered manifest and a wrong manifest key are each found by `scrub`, with the result class that names it and at the altered place, and by the harness. `scrub` ending non-zero for another reason is NO RESULT |
| `smoke` | a transfer, judged by what is in the bucket |
| `transfer` | the same with its times; never on a hosted runner |
| `kill` | `kill -9` while the store confirms an unfinished upload in parts, a restart, nothing missing and nothing twice |

Every transfer is judged by: each object read back and compared with the source file and its manifest,
`audit-coverage --check-storage`, `scrub`, the ledger's verification class, and the log (no commit before its
verification). `scrub: false` in a plan leaves out `scrub` alone, to save the bytes it reads.

A row is `failed` when the archive or the engine is wrong. It is `refused` with `NO RESULT` when the run did not reach
its condition (the kill came after the upload, or the link was not one link) or when the harness could not look: the
capture lost packets or read no handshake, `scrub` or the audit could not read the store, a probe had no answer. Three
such harness faults in a row end the stage. Wrong data fails whatever else happened.

Each run starts from an empty prefix. If that cannot be had the stage stops, because a run that was cut off and is run
again would otherwise be judged with the objects of its first attempt.

## What the January round leaves out

Every page that shows its results has to say this. `run.py --check` prints it, and each run records it as `scope`.

- **Sources:** whole files only. The `file`, `syslog_spool` and `kafka` sources are NOT CHECKED over a long path.
- **Small files:** 10,000 of 4 KiB once per region, since their requests cost the most. One run has no spread. The 48
  large files ran in three rounds on the full link.
- **Limited links:** 24 files of 20 MiB, and 12 on `limited-policed`, not 48: at 10 Mbit/s 48 take about 14 minutes, and
  more than twice that where the link polices. The three far regions have three rounds, the engine's own region one.
- **Kills:** seven. One per region on the full link and one on each limited link, not one for each of the 16 pairs. The
  gate has one more.
- **`scrub`:** not run in rounds 2 and 3 of the large files, on any link. Every object of every run is still read back
  and compared, and `audit-coverage` still runs.

## Measured, and by what

| Figure | How |
|---|---|
| TLS version, key exchange, cipher | the ServerHello of each engine connection, captured at its interface (`capture.py`). TLS 1.2 keeps the group in a later message, so it is `not measured` there |
| New connections and handshakes per batch | the same capture; `handshakes_unread` counts connections without a readable ServerHello and `capture_dropped` what the capture lost |
| Round trip | `rtt_connect_ms`: TCP connects from the host, unshaped. `rtt_engine_ms`: the engine's own SYN to SYN-ACK, through the shape |
| Key exchange, S3's side | CloudTrail `tlsDetails` (`cloudtrail.py`), by hand, only against AWS |
| Certificate checks | the `untrusted` cell. `run.py` also refuses a configuration with `verify_tls` off or an endpoint that is not `https://` |

| Bytes of the engine | `engine_sent_bytes` and `engine_received_bytes`: its interface's counters, headers and repeats included |

A connection whose ServerHello could not be read stands in the TLS columns as `unread=N`. In TLS 1.2 a resumed handshake
cannot be told from a new one, so `handshakes_resumed` is 0 for those.

`archived_mbps` is the size of the archived files in bits over `seconds_to_complete`, which runs from the start of the
engine's container to its last commit. That includes start-up, hashing, the read-back that verifies each object, and the
commits. `archived_share_of_link` is that rate over `link_reference_mbps`, the UDP payload rate that the shape
delivered. It says how fast files are archived for good over such a link, not how full the upload kept it. Both are
empty after a kill, where the time also holds the harness's look at the stopped engine.

`uploads_left_after_recovery` counts unfinished uploads in the store once the restarted engine has committed every file.
Recovery goes on with a cut upload from its saved session, so 0 is expected, and both kills in the lab gave 0. What is
left otherwise stays until the engine gives it up after a day (`multipart_abandon_after_secs`). The harness aborts it.

`seconds_to_recover` runs from the kill to the last commit. It includes the few seconds in which the harness reads the
stopped engine's ledger and asks the store about its uploads.

Not measured: which certificate chain S3 sent, the handshake's CPU time, loss on the path to the region (only
retransmitted segments), and the time of a single handshake apart from `tls_first_reply_ms`.

Every row keeps what it counted in `logs/<key>/stored.jsonl.gz`: every object's key, size and SHA-256, and what a manifest
names ([how it is used](../archive_compare/README.md#what-is-kept-of-the-bucket)).

## Sources

| Source | Here | What it would add, and cost |
|---|---|---|
| whole file | yes | |
| `file` | NOT CHECKED | the upload path is the same from the batch on. It would add the byte-range ledger after a kill over a long path. A second configuration and a check by record: about 1 more hour per round |
| `syslog_spool` | NOT CHECKED | as `file`, with rotation during a slow upload. `spool_compare` has that against a near store. About 1 to 2 hours |
| `kafka` | NOT CHECKED | consumer-group sessions held across slow uploads, the one case where distance could change the source's behaviour. A broker beside the engine and a larger host: about 2 to 3 hours |

The hours are estimates. The bytes sent, and so the transfer price, stay about the same for the same data.

## Running it against AWS

1. The host needs Docker, `python3-boto3`, `openssl`, and the kernel modules `sch_netem`, `sch_tbf`, `sch_ingress`,
   `cls_u32` and `act_police`.
2. On a launch-kit host the buckets are the ones the kit made, from `bucket_regions` in the round file, and arrive in
   `VTOP_REGION_BUCKETS`; the kit's teardown deletes them. Elsewhere `--bucket-prefix NAME` makes `NAME-REGION`, tagged,
   private and with a three-day expiry, and `--bucket-prefix NAME --remove-buckets` deletes them. A bucket of that name
   without the tag is refused: nothing in it is used, changed or deleted.
3. The host's role needs the permissions below, in all four regions.
4. **Before the round,** the operator starts the trail with the four buckets' names (the launch script's answer has them
   as `region_buckets`). The kit does not do this step or the next two.

   ```bash
   python3 benchmarks/region_compare/cloudtrail.py start --trail vtop-region --log-bucket LOGS --buckets A,B,C,D
   ```

   Not from the host, whose role must not hold these rights. `--print-script` prints a script that makes the same calls
   in a script runner. `start` refuses a log bucket that exists. When it fails half way, run `stop`.
5. The round runs `smoke` as its gate, then `jan-regions`, `jan-limited` and `jan-loss1`.
6. **At least 20 minutes after the round,** `cloudtrail.py tally` with the same names, and `--expected` with the numbers
   that the last line of `cost.py` prints. It shows the first and last event and the count beside the expected one. It
   ends non-zero on a classical key exchange, and on NO RESULT: under nine tenths of the expected requests, the log is
   not complete.
7. **Then** `cloudtrail.py stop --trail vtop-region --log-bucket LOGS`. It deletes the trail and the log bucket, and
   names what it could not delete. It deletes no bucket that `start` did not tag, and nothing when a key lies outside
   `AWSLogs/`. A log file that arrives late can keep the bucket from going: run it again.

The round is [`regions.json`](../aws/rounds/regions.json): one host, with the calibration's peer on the same host. Its
`extras_usd` holds the transfer between regions, the requests and the trail: not what `cost.py` expects but the most it
says the round can cost.

### What bounds the money

`run.py` counts the bytes on the engine's interface and stops an engine that passes what its run should move, plus what
is left of the plan's spare for that region (a twentieth and 0.2 GB). It also stops one with more than 20 failed
batches.
The row is then `failed`. `cost.py` takes every region to those limits, and adds one run that is cut off hard and
repeated. Outside the bound: a request that the SDK repeats inside a batch which then succeeds. Its bytes are counted,
its price as a request is not.

`cost.py` prints `price not confirmed` beside Ireland (transfer to N. Virginia, requests) and Sydney (requests). Read
those at <https://aws.amazon.com/s3/pricing/> before the launch, correct `PRICES`, and take them out of `UNCONFIRMED`.

### What the host's role needs

On the four buckets themselves (`arn:aws:s3:::NAME`) and on their objects (`arn:aws:s3:::NAME/*`):

| Permission | On | For |
|---|---|---|
| `s3:ListBucket` | bucket | the harness's listing, and a HEAD that answers "not there" and not "forbidden" |
| `s3:ListBucketMultipartUploads` | bucket | the proof that the kill came during an upload, and what is left afterwards |
| `s3:GetObject` | objects | HEAD and GET by the engine, `scrub`, the audit and the harness |
| `s3:PutObject` | objects | objects, manifests, and uploads in parts from start to end |
| `s3:AbortMultipartUpload` | objects | an engine that gives an upload up, and the harness clearing up after a kill |
| `s3:DeleteObject` | objects | clearing each run away. Without it a finished run's objects stay, with a warning, and a run that has to be repeated stops the stage |

The buckets have no versioning, no Object Lock and no KMS key, so nothing more is asked for. With `--bucket-prefix` the
caller also needs `s3:CreateBucket`, `s3:PutBucketTagging`, `s3:GetBucketTagging`, `s3:PutBucketPublicAccessBlock` and
`s3:PutLifecycleConfiguration`, and `s3:DeleteBucket` for `--remove-buckets`. This list comes from the calls in the
code. No role has been tried with it yet.

The operator's sign-in needs, for the trail: `cloudtrail:CreateTrail`, `PutEventSelectors`, `StartLogging`,
`GetTrail`, `GetTrailStatus` and `DeleteTrail`; and on the log bucket `s3:CreateBucket`, `PutBucketTagging`,
`GetBucketTagging`, `PutBucketPublicAccessBlock`,
`PutLifecycleConfiguration`, `PutBucketPolicy`, `ListBucket`, `GetObject`, `DeleteObject` and `DeleteBucket`.

### If `stop` is never run

Two things stay: the trail, which counts against the account's limit of trails in every region, and the log bucket. The
kit's teardown finds neither. The files in the bucket name the account and the test buckets, are private, and expire
after 30 days.

The trail records object requests to the four test buckets and nothing else, and it is billed by the request, $0.10 for
100,000. The round makes about 590,000 of them, $0.59, which is in `extras_usd`. After the teardown those buckets are
gone, so a forgotten trail records and costs nothing more, and the logs cost less than a cent a month. While the buckets
still exist, every request to them goes on being billed.

The engine gets the host role's credentials through a file that is renewed every 20 seconds, so a run may outlast one
set of them. It cannot reach the host's metadata service.
