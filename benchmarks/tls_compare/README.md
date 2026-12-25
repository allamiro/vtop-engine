# What TLS costs an archive upload (#747)

One VTOP engine uploads the same files to one store three times: over TLS with the hybrid post-quantum key exchange
X25519MLKEM768, over TLS with X25519, and over plain HTTP. Compared are the time, the engine's CPU time and the bytes
on the wire. Every object is read back and its SHA-256 compared with the source.

No run has been committed yet.

```bash
python3 benchmarks/tls_compare/run.py --plan hosted --dry-run                 # rows and projected hours
python3 benchmarks/tls_compare/run.py --plan smoke --release v0.12.13         # Linux with Docker, minutes
python3 benchmarks/tls_compare/run.py --check benchmarks/tls_compare/results/RUN_ID
python3 benchmarks/tls_compare/figures.py benchmarks/tls_compare/results/RUN_ID
```

On a hosted runner: `gh workflow run tls-compare.yml -f plan=smoke -f release=v0.12.13`, then `-f plan=hosted`.
Exit codes are those of the [cross-region cell](../region_compare/README.md), whose rig this one builds on.

## The arms

| Arm | The endpoint accepts | The engine |
|---|---|---|
| `tls-hybrid` | TLS 1.3, X25519MLKEM768 | as shipped |
| `tls-x25519` | TLS 1.3, X25519 | as shipped |
| `plain` | HTTP | `endpoint_url: http://` and `verify_tls: false` |

**The engine's S3 client cannot be limited to X25519**: it takes the groups of its TLS library, and no setting changes
them. So the endpoint is limited. The engine's first message carries a key share for the hybrid group and one for X25519,
so this endpoint answers at once and no round trip is lost. The engine still makes an ML-KEM key pair in vain, and its
first message is about 1.1 kB longer. After the first answers it remembers, and sends X25519 alone. `client_key_shares`
and `handshakes_retried` (0 when no round trip was lost) say how many connections were of each kind. That is what an
endpoint without the hybrid group costs an engine today, and not what a client that offers X25519 only would cost.

One nginx stands in front of the lab's MinIO in all three arms, and only its TLS lines differ. Both TLS arms use
TLS_AES_128_GCM_SHA256 and the same P-256 certificate. No session is resumed, so every handshake is a full one. The
endpoint never closes a connection first. A store that does so makes the engine connect more often, and then the
handshake weighs more than here.

## What is run

| Source | Run | Files |
|---|---|---|
| whole file | yes | `large`: 48 of 20 MiB, uploaded in parts. `small`: 1,000 of 4 KiB, one request each |
| `file` | yes | `lines`: 8 of 32 MiB in lines of 200 bytes, batches of up to 32 MiB |
| `syslog_spool` | yes | the same lines |
| Kafka | NOT CHECKED | from the staged batch on, its upload is the same code. A broker on the same host would disturb the CPU figure |

Each with no delay and with 80 ms added to the endpoint's answers. `hosted` has six rounds. The arms of a round run
next to each other, and the rounds take the six possible orders.

## What is measured

| Figure | How |
|---|---|
| `archived_mbps` | the archived bytes over the engine's start to its last commit. Start-up, hashing, the read-back that verifies each object, and the commits are in it |
| `cpu_seconds` | the CPU counter of the engine's container over the same time. The total is exact. Its division into user and kernel is the kernel's estimate |
| `wire_sent_bytes`, `wire_received_bytes` | frames counted at the gateway that only the engine's traffic crosses, with the headers of every segment |
| `interface_sent_bytes`, `interface_received_bytes` | the interface's counters. They leave out the headers of segments that the kernel merged, about 4% of a full stream, so they are **not** the bytes on the wire |

## What makes a run no result

The capture at the engine and the endpoint's log of every request must both say that the arm got its protocol. A row
is `refused`, with `NO RESULT`, when

- a connection was not of the arm's TLS version, group and cipher, was resumed, or, in `plain`, did not begin with an
  HTTP request;
- a connection went elsewhere or could not be explained, or the capture lost packets or did not say;
- the round trip was not the delay asked for, a batch failed or a request was answered with an error;
- there was no CPU reading after the last commit, or the wire counter did not count single frames.

It is `failed` when an object does not hold the source's bytes, or a file is not covered exactly once.

The report uses only rounds in which all three arms are `ok` and signed their requests the same way: the S3 client can
sign more over HTTP than over HTTPS, and then the arms would not have done the same work. Under three rounds there is
no figure. A difference on whose sign the rounds do not agree is printed as `not resolved`.

The plans `plant-wrong-group`, `plant-tls-in-plain` and `plant-altered-object` hold a fault that must be caught.

## What a hosted runner can show

It can show that each arm did what it says, the bytes on the wire, the number of handshakes, and the sign and rough
size of the CPU difference on that runner's CPU.

It cannot show a rate that holds elsewhere: engine, endpoint and store share four CPUs. It has no long path, only a
delay that loses and reorders nothing. The endpoint is not Amazon's. A CPU without the same AES instructions gives
another difference. For these reasons the rows are correctness rows, and `dedicated` runs the same plan as performance
rows on a host of its own.
