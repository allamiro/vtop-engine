# The cross-region cell (#747)

One VTOP engine uploads whole files over HTTPS to S3 buckets in four regions on three continents, over the full link
and over three limited ones, and is killed during an upload. The harness then reads every object back with its own
client and compares SHA-256.

No run against real regions has been committed yet. What a hosted runner proves is the harness, not the numbers.

```bash
python3 benchmarks/region_compare/run.py --plan jan-regions --dry-run       # rows and projected hours
python3 benchmarks/region_compare/cost.py jan-regions jan-limited jan-loss1 # requests, bytes and money per region
python3 benchmarks/region_compare/run.py --plan lab --release v0.12.11      # Linux with Docker, no AWS
python3 benchmarks/region_compare/run.py --plan smoke --bucket-prefix NAME --release v0.12.11   # real regions
python3 benchmarks/region_compare/run.py --check benchmarks/region_compare/results/RUN_ID
```

The exit code is 0 only when every planned row is there and `ok`: 3 when rows remain, 4 when a row failed, 5 when a
row was refused, 2 when nothing started.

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
| `tamper` | an altered object, an altered manifest and a wrong manifest key are each found |
| `smoke` | a transfer, judged by what is in the bucket |
| `transfer` | the same with its times; never on a hosted runner |
| `kill` | `kill -9` while the store confirms an unfinished upload in parts, a restart, nothing missing and nothing twice |

Every transfer is judged by: each object read back and compared with the source file and its manifest,
`audit-coverage --check-storage`, `scrub`, the ledger's verification class, and the log (no commit before its
verification). `scrub: false` in a plan leaves out `scrub` alone, to save the bytes it reads.

A row is `failed` when the archive or the engine is wrong, and `refused` with `NO RESULT` when the run did not reach
its condition: the kill came after the upload, or the link was not one link. Wrong data fails whatever else happened.

## Measured, and by what

| Figure | How |
|---|---|
| TLS version, key exchange, cipher | the ServerHello of each engine connection, captured at its interface (`capture.py`). TLS 1.2 keeps the group in a later message, so it is `not measured` there |
| New connections and handshakes per batch | the same capture; `handshakes_unread` counts connections without a readable ServerHello and `capture_dropped` what the capture lost |
| Round trip | `rtt_connect_ms`: TCP connects from the host, unshaped. `rtt_engine_ms`: the engine's own SYN to SYN-ACK, through the shape |
| Key exchange, S3's side | CloudTrail `tlsDetails` (`cloudtrail.py`), by hand, only against AWS |
| Certificate checks | the `untrusted` cell. `run.py` also refuses a configuration with `verify_tls` off or an endpoint that is not `https://` |

`seconds_to_recover` runs from the kill to the last commit. It includes the few seconds in which the harness reads the
stopped engine's ledger and asks the store about its uploads.

Not measured: which certificate chain S3 sent, the handshake's CPU time, loss on the path to the region (only
retransmitted segments), and the time of a single handshake apart from `tls_first_reply_ms`.

## Sources

| Source | Here | What it would add, and cost |
|---|---|---|
| whole file | yes | |
| `file` | no | the upload path is the same from the batch on. It would add the byte-range ledger after a kill over a long path. A second configuration and a check by record: about 1 more hour per round |
| `syslog_spool` | no | as `file`, with rotation during a slow upload. `spool_compare` has that against a near store. About 1 to 2 hours |
| `kafka` | no | consumer-group sessions held across slow uploads, the one case where distance could change the source's behaviour. A broker beside the engine and a larger host: about 2 to 3 hours |

The hours are estimates. The bytes sent, and so the transfer price, stay about the same for the same data.

## Running it against AWS

1. The host needs Docker, `python3-boto3`, `openssl`, and the kernel modules `sch_netem`, `sch_tbf`, `sch_ingress`,
   `cls_u32` and `act_police`.
2. On a launch-kit host the buckets are the ones the kit made, from `bucket_regions` in the round file, and arrive in
   `VTOP_REGION_BUCKETS`; the kit's teardown deletes them. Elsewhere `--bucket-prefix NAME` makes `NAME-REGION`, private
   and with a three-day expiry, and `--bucket-prefix NAME --remove-buckets` deletes them.
3. The host's role needs `s3:ListBucket`, `s3:ListBucketMultipartUploads`, and to get, put and delete objects and to
   abort an upload in parts, on those buckets in all four regions.
4. Start the trail from the operator's machine, never from the host: `cloudtrail.py start` with the four buckets' names,
   and after the round `tally` and `stop`. `--print-script` prints a script that makes the same calls elsewhere.
5. Run `smoke` first. Then `jan-regions`, `jan-limited`, and `jan-loss1` if the money allows.

The round is [`regions.json`](../aws/rounds/regions.json): one host, with the calibration's peer on the same host. Its
`extras_usd` holds the transfer between regions, the requests and the trail, from `cost.py`.

The engine gets the host role's credentials through a file that is renewed every 20 seconds, so a run may outlast one
set of them. It cannot reach the host's metadata service.

The prices in `cost.py` have to be read again before a round. Reading back from Sydney is the largest transfer item.
