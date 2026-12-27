# Release binaries

Every [release](https://github.com/allamiro/vtop-engine/releases) ships
`vtop-node` (the node process) and `vtopctl` (the operator CLI) for Linux
(x86_64 and aarch64, each as a glibc and a static musl build) and macOS
(arm64, x86_64), a multi-arch container image
(`ghcr.io/allamiro/vtop-engine`), an SPDX SBOM, and a keyless Sigstore
signature for each artifact. Windows is not built. To build the binaries
yourself, see [from-source.md](from-source.md).

## Supported platforms

Each release has six archives, named
`vtop-engine-VERSION-TARGET.tar.gz`:

| Archive target | Runs on |
|---|---|
| `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | Linux with **glibc 2.17 or newer** |
| `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl` | Any Linux, Alpine and other musl distributions included: fully static |
| `aarch64-apple-darwin` (Apple silicon), `x86_64-apple-darwin` (Intel) | Built for **macOS 11 or newer**; [run on macOS 15 only](#macos-floor) |

### Which Linux archive to pick

- **glibc distributions** (Amazon Linux, RHEL and its rebuilds, Debian,
  Ubuntu, SUSE, Fedora): take the `-linux-gnu` archive. `ldd --version`
  prints `GNU libc` or `GLIBC` and the version on these systems.
- **musl distributions** such as Alpine, a glibc older than 2.17, or a host
  where you want a binary that loads no shared library at all: take the
  `-linux-musl` archive. On Alpine, `ldd --version` prints `musl libc`.

Where both run, prefer the `-linux-gnu` archive: CI's test suite runs on
glibc builds, while the musl archives are checked by the release smoke run
described below. The [archive suite](#the-tests-on-the-archives-binaries) runs
tests on them too, but no release has been through it yet. They use musl's own
memory allocator, whose performance under load has not been measured here.

On the musl builds, name a Kafka broker by an address it listens on, or by a
name that resolves to one. musl resolves `localhost` to `::1` only (the glibc
builds try `127.0.0.1` as well), so `bootstrap_servers: ["localhost:9092"]`
does not reach a broker that listens on IPv4 alone; `127.0.0.1:9092` does.

### glibc floor

The `-linux-gnu` binaries of v0.10.2 and later need glibc 2.17. They are built
inside manylinux2014 (CentOS 7, glibc 2.17), and the release workflow fails
if either binary asks for a symbol version newer than glibc 2.17, or than the
`libgcc_s` and `libstdc++` of gcc 4.8 that the glibc 2.17 distributions ship,
or if it links a library a base install lacks. That covers RHEL and CentOS 7
and later (AlmaLinux and Rocky Linux 8 and later), Amazon Linux 2 and 2023,
Debian 8 and later and Ubuntu 14.04 and later. Rust's own floors apply too:
Linux kernel 3.2 on x86_64 and 4.1 on aarch64.

The `-linux-musl` binaries have no glibc floor: they are static executables
with no program interpreter and no shared-library dependency, which the
release workflow also checks.

### macOS floor

The macOS binaries are built with a deployment target of macOS 11.0, which
they record as the oldest release they start on, and they load only libraries
that are part of macOS. Nothing older than macOS 15 is **tested**: GitHub hosts
no runner with macOS 11, and every macOS run named on this page is on macOS 15.
If a binary does not start or misbehaves on an older release that it was built
for, that is a bug:
[report it](https://github.com/allamiro/vtop-engine/issues).

### What the release runs before publishing

Both binaries from every Linux archive (x86_64 and aarch64, glibc and musl)
run in a container of each of these distributions, with nothing installed:
the version check, then a file-to-local-directory round trip, the coverage
audit and a scrub that reads every object back.

| Distribution | glibc | `-linux-gnu` | `-linux-musl` |
|---|---|---|---|
| Amazon Linux 2 | 2.26 | run | run |
| Amazon Linux 2023 | 2.34 | run | run |
| Debian 12 | 2.36 | run | run |
| Debian 13 | 2.41 | run | run |
| Ubuntu 22.04 | 2.35 | run | run |
| Ubuntu 24.04 | 2.39 | run | run |
| AlmaLinux 8 | 2.28 | run | run |
| AlmaLinux 9 | 2.34 | run | run |
| AlmaLinux 10 | 2.39 | run | run |
| Alpine 3.24 | none (musl) | cannot run | run |

The macOS archives run the same round trip on the macOS runners (macOS 15,
arm64 and x86_64). The other distributions and macOS releases named above are
expected to work by the same symbol versions and deployment target, but are
not run.

Each Linux archive also runs against a live broker on its own runner (Ubuntu
24.04, x86_64 or aarch64): its `vtopctl` reads 200 records from a
single-node Kafka 4.3.1, archives them, and the consumer group's committed
offset must then be the end of the topic. The engine commits an offset only
after the batch is verified, so this is the archive running the Kafka path
end to end, the path `scripts/e2e-smoke.sh` checks in the container image;
the coverage audit and a scrub follow. The macOS runners have no Docker, so
the macOS archives run the file round trip only. The
[archive suite](#the-tests-on-the-archives-binaries) is to run them against
Kafka; it has not run on a release yet.

All of this runs in the release workflow: on the tag, before anything is
published (a failure stops the release), and in a dry run, a manual dispatch
that builds and checks the archives and publishes nothing. A dry run takes a
tag, or a branch or commit, so the commit about to be tagged can be checked
before the tag exists. A dry run only reads the build caches (cargo's and
Docker's layers) and never writes them, so a build of a commit nobody has
tagged cannot leave anything for a later tag build to restore.

### The test suite on each platform

Besides the archives, the workspace's test suite (`cargo test --workspace`,
the tests that need no broker or store) runs nightly on each CPU and operating
system the archives target: macOS 15 on Apple silicon and on Intel, and Linux
on aarch64 (Ubuntu 24.04), in the
[platform tests](https://github.com/allamiro/vtop-engine/blob/main/.github/workflows/platform-tests.yml)
workflow. Every other test job runs on x86_64 Linux. The live tests, against
Kafka, MinIO and PostgreSQL, run on x86_64 Linux only. All of this is a source
build, not a release archive.

### The tests on the archives' binaries

**No published release has been through this workflow yet.** This section says
what it does, not what a release has passed.

The
[archive suite](https://github.com/allamiro/vtop-engine/blob/main/.github/workflows/archive-suite.yml)
workflow downloads the archives of a published release, checks them as
[Verify the download](#verify-the-download) says, and runs on the binaries
inside them:

- the tests of the workspace that start `vtopctl` or `vtop-node`;
- `scripts/e2e-smoke.sh`: a file, a syslog spool and Kafka topics archived to
  MinIO by one engine, with every object, manifest and consumer offset checked.

Both run in each distribution of the table above, on x86_64 and on aarch64: the
`-linux-gnu` archive on the nine with glibc, the `-linux-musl` one on Alpine.
Both run on macOS 15, on Apple silicon and on Intel. There Kafka and MinIO are
plain processes, because the runners have no Docker.

Nothing starts it by itself. A maintainer runs it once for each minor release
and each 1.0 candidate. A patch release does not get a run of its own: several
can go out in a day, and each run holds macOS runners that other workflows wait
for. It can also test the archives of a dry run of the release workflow. Those
have no signature, so which commit they were built from is taken from the
person who starts it; only their version and `docs/` are compared with that
commit. A release's signature names the commit, and that is checked. A release
whose source has no `tests/tested_binary.rs` cannot be tested this way: its
tests can start only the binary cargo built.

The tests are compiled from the release's commit. `VTOP_TEST_BIN_DIR` names the
unpacked archive to them. The workflow fails if one of them starts the source
build all the same, if a test program never asks for the archive's binary, or if
a test is ignored.

To run the tests by hand on a Mac or a glibc Linux, you need Python 3.11 or
newer and a checkout of the release's tag. `DIR` is the absolute path of the
unpacked archive:

```bash
set -- $(python3 scripts/archive-suite.py targets)
[ $# -gt 0 ] && VTOP_TEST_BIN_DIR="$DIR" \
  cargo test --locked -p vtop-cli -p vtop-node "$@"
```

By hand, nothing watches for a test that starts the source build: those checks
are in the workflow only. Do not run it as root, for whom the three tests about
unreadable directories (file, whole file, syslog spool) pass without testing.

These tests cannot run on an archive's binaries, and run on a source build only:

- **Tests of the library**, which are most of them: the unit tests, and the
  integration tests that call the engine's code directly, the live Kafka, S3 and
  PostgreSQL suites among them. That code is compiled into the test program, so
  there is no binary to exchange.
- **`failpoints`**, the engine crash sweep and the crash cases of
  `renamed_unlisted`: they need a build that can kill itself on request, and no
  release has that code.
- **`postgres_migrate_restore`**, and the cases of `renamed_unlisted` on a
  PostgreSQL ledger: the archives are built without the `postgres` feature. The
  container image has it.
- **`ledger_read_memory`** and **`segment_compare_memory`** on macOS: they are
  written for Linux. So is the case of `output_not_written` that writes to a
  full disk.

### Earlier releases

- v0.10.1's Linux archives were built inside AlmaLinux 8 and need glibc 2.28,
  so they do not start on Amazon Linux 2 or RHEL 7. v0.10.1 has no musl
  archives.
- The Linux archives of v0.8.0 to v0.10.0 were built on glibc 2.39 hosts.
  Their `vtopctl` needs glibc 2.39 and stops with
  ``version `GLIBC_2.38' not found`` on Debian 12, Ubuntu 22.04 and RHEL 8 or
  9; their `vtop-node` needs glibc 2.34 (#808).

On those systems, use v0.10.2 or later, or the container image.

## Verify the download

Check both the checksum and the signature. `SHA256SUMS` detects a corrupted
or swapped download; the Sigstore bundle establishes that the archive came
from this project's release workflow.

```bash
archive=vtop-engine-VERSION-TARGET.tar.gz
sha256sum --check --ignore-missing SHA256SUMS
cosign verify-blob "$archive" \
  --bundle "${archive}.sigstore.json" \
  --certificate-identity "https://github.com/allamiro/vtop-engine/.github/workflows/release.yml@refs/tags/vVERSION" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"
```

The container image, its SBOM and provenance attestations, and the stricter
identity pin for a deployment are covered in
[RELEASE_VERIFICATION.md](../RELEASE_VERIFICATION.md), which is the full
procedure.

## Run-time libraries

From v0.9.0, the Linux and macOS binaries need no library beyond the base
system's (for the glibc version, see [Supported platforms](#supported-platforms)).
The v0.8.0 binaries and earlier still link OpenSSL 3 and Cyrus SASL
dynamically:

=== "Debian / Ubuntu"

    ```bash
    sudo apt-get install -y libssl3 libsasl2-2
    ```

=== "RHEL family"

    ```bash
    sudo dnf install -y openssl-libs cyrus-sasl-lib
    ```

=== "Fedora"

    ```bash
    sudo dnf install -y openssl-libs cyrus-sasl-lib
    ```

=== "macOS"

    ```bash
    brew install openssl@3 cyrus-sasl
    ```

The container image always carries what it needs.

A binary that fails to start with `Library not loaded` (macOS) or
`error while loading shared libraries` (Linux) is one of those older
binaries; the [troubleshooting table](from-source.md#troubleshooting) has the
fix for each message.
