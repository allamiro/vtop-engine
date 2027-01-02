# Compatibility and upgrade policy

This page says what each persisted and wire format of VTOP promises, how a
format may change, which upgrades and downgrades are supported, and how a
surface is deprecated. It is the policy VTOP 1.0 is held to, and it says
where 0.x still falls short of it. The plan behind it, with the reasoning
for each rule, is issue
[#743](https://github.com/allamiro/vtop-engine/issues/743).

> [!IMPORTANT]
> This is the policy 1.0 is held to. VTOP is at 0.x, and where 0.x differs
> today, the rule says so. **Downgrade is not supported in 0.x**, except
> for the formats and pairs of releases the compatibility matrix records a
> result for (see [downgrade](#downgrade)): the downgrade rules below are
> targets, and take effect for a pair of releases only once the matrix
> records a downgrade result for it. The compatibility matrix is added
> under #743; it records the ledger, its digests and the audit trail so far.

## Status words

Every format in the [inventory](#inventory) carries one of three statuses.

| Status | Meaning |
|---|---|
| **stable** | Documented. A change needs a version bump, a reader-first release (below) and a deprecation entry. |
| **evolving** | Expected to change before 1.0, through its version mechanism. Each one is classified when 1.0 is frozen: stable, or left outside the 1.0 guarantees (the cluster-plane formats follow the scope decision in [#740](https://github.com/allamiro/vtop-engine/issues/740)). |
| **experimental** | May change in any minor release with a release-note entry. Outside every guarantee on this page. |

## Four classes of format

| Class | Formats | A reader must accept | The writer writes | Mixed versions | Downgrade |
|---|---|---|---|---|---|
| **A. Archive artifacts** (outlive every release) | manifests, verification receipts, object keys, ledger digests | Every version any release has written, forever. | One version, the default. A new version is opt-in until the default changes (see [reader first](#reader-first)). | Every release reads every archive version up to its own. A reader older than a version's first reader reports a failure, and the matrix records which. | The archive is never rewritten. Going back means setting the write version back; what was written stays. |
| **B. Node-local state** | the state ledger (SQLite and PostgreSQL), progress markers, audit records, segment logs and their sidecars, broker journals, multipart sessions, the scrub cursor, the metadata log, snapshots and their files | What minors N and N-1 wrote (and N-2's, at rest: stop, upgrade, start), and what the bridge release wrote (see [upgrade](#upgrade)). | One version. | One node, or a fleet sharing a ledger: minor N and N-1. | Target: supported until the first one-way step (see [downgrade](#downgrade)). After it, the older binary refuses cleanly and changes nothing. |
| **C. Wire** | the native protocol, replica protocol negotiation, the metadata peer and admin transport, the Kafka gateway's advertised surface | N-1 and N during a rolling upgrade. | The highest version the peer advertised (replica negotiation does this today; the native protocol from 1.0, see [before 1.0](#config-json-output-and-the-wire-before-10)). | N-1 and N. N-2 is not a mixed-version guarantee. | A peer that predates a feature is never sent it (from 1.0 for native message kinds). |
| **D. Operator interface** | `config.yaml`, `validate --print-effective`, `vtopctl` JSON output and exit codes, metric names and labels, the Helm values | From 1.0: every config key, flag and JSON field of N-1. | Not applicable. | Per node: an older node ignores or refuses a new key ([change rules](#change-rules-within-1x)). | Not applicable. |

## What frozen means

A format is frozen at 1.0 when all six of these hold. The format registry
(see [inventory](#inventory)) records which formats are frozen, in its
`state` column: every entry is `unfrozen` until the maintainers freeze it,
and freezing is a release decision, not something a change makes by itself
(see [freezing a format](#freezing-a-format)).

1. **The marker is read first.** Every reader checks the version before it
   decodes anything else, and its error says one of three different things:
   *newer than this build*, *malformed*, or *unauthenticated*.
2. **Fixtures from released binaries.** One for each version written since
   the baseline, produced by that release's published binary, with a
   `PROVENANCE` file naming the tag, the asset, the asset's SHA-256 from the
   release's `SHA256SUMS`, the command and the input. A fixture built by the
   code under test only proves that the format agrees with itself.
   *The baseline* of a format is the oldest release whose data 1.0 must read,
   by the [class table](#four-classes-of-format): for class A the first release
   that wrote the format, for class B the oldest release that may be upgraded
   to 1.0 (the bridge release, and N-2 at rest), for class C the N-1 of 1.0.
   Class D is held as committed snapshots, from 1.0.
3. **A cell in the compatibility matrix** for upgrade (the old release
   writes, the current build reads) and for forward (the current build
   writes, the old release reads), each with a recorded expected result:
   `pass`, or `refuse` with the message the older binary gives.
4. **A fuzz target** for each decoder of untrusted bytes, seeded from the
   fixtures.
5. **A closed-enum review.** Every persisted or wire enum either reads an
   unknown value as unknown, or sits behind a version gate whose error is
   classified as *newer*.
6. **A byte lock.** The golden files are hashed in
   [`scripts/compat/golden.lock`](../../scripts/compat/golden.lock), which
   the registry names, and a change to one without the matching edit of the
   lock fails CI, naming the file and the format that holds it.

### Freezing a format

`scripts/check-format-registry.py` keeps the byte lock and the freeze:

- **The lock.** Every file an entry names under `fixtures` or `golden`, and
  every committed file under `crates/*/tests/fixtures`,
  `crates/*/tests/snapshots`, `docs/surface` and `fuzz/corpus/**/golden-*`,
  has its SHA-256 in the lock, and belongs to a format. CI fails when one
  changes, is added, is removed or belongs to none. Accepting the change is
  deliberate: run `python3 scripts/check-format-registry.py --write-lock` and
  commit the lock, and the diff of the lock is what review reads.
- **The state.** `state` is `unfrozen` (the default) or `frozen`; anything
  else is refused. A frozen entry records the release it froze at and a
  digest of its constants, magics, tag sets, closed enums and golden-file
  hashes (`check-format-registry.py --digest ID` prints it).
- **The conditions.** A frozen entry names a test that its reader checks the
  version first (`marker_tests`), a fixture in a `vX.Y.Z` directory whose
  `PROVENANCE` names that tag, upgrade and forward cells, a fuzz target and its
  closed-enum review (`enums`: what each enum stores for each value and how an
  older reader takes an unknown one, or an empty list with the reason in
  `no_enums`), or records a waiver with its reason for the one it lacks. Golden
  files cannot be waived. A named test must be a test and not an ignored one.
- **What a person reads.** The check sees that a name is there, not that it is
  the right one. `check-format-registry.py --readiness` prints under each
  format what it still lacks, and what to read before a freeze: that the test
  asserts what its name says; that the cells, the fuzz targets and the fixtures
  are this format's, and the fuzz seeds come from the fixtures; that every
  version written since the baseline has its fixture; and that no closed enum
  is missing from `enums`.
- **Closed enums,** frozen or not: a value added to an enum an entry lists,
  removed, or stored under another spelling fails until the registry is edited
  in the same change. The spelling is the one serde writes and the one the
  enum's `as_str` gives.
- **After the freeze,** a version bump, a new tag or enum value, or a changed or
  added golden file fails the check until the change is recorded under the entry's
  `frozen.exceptions`: the new digest, the issue or pull request that approved
  it, and why. On a pull request the check also compares the registry with
  the base's, so a frozen format cannot be un-frozen, re-dated or re-digested,
  and its recorded exceptions only grow.

## Change rules within 1.x

| Change | In a minor release? | Condition |
|---|---|---|
| A new optional field in an unhashed JSON document (an audit record, a multipart session file, the effective-settings JSON) | Yes | Readers ignore unknown fields, and a new value of a closed set reads as unknown. |
| A new field in a **hashed** JSON document (a manifest) | Only under the `0.4` canonical scheme | Manifests `0.1` to `0.3` hash the decoded document, so a reader drops an unknown field and reports the document as tampered. Such a field stays ledger-only until every supported reader uses the `0.4` scheme. |
| A new nullable ledger column | Yes | Named in the column list, never written by N-1, never dropped, no schema-version or marker bump. |
| A new ledger state or source type, or any change N-1 would misread | No; it needs a version bump | A one-way step: announced, operator-gated, with its refusal test. For PostgreSQL the gate is the schema marker `vtopctl migrate` writes. For SQLite it is a step in the ledger's list of one-way steps, which only `vtopctl migrate` takes on an existing ledger: an ordinary open refuses a ledger below it, names the command and changes nothing (a new ledger is created at the newest version). |
| A new metadata command kind, snapshot category or value tag, or a changed apply behaviour | Yes, behind a feature level | The level gates it, voters are upgraded first, and an older reader classifies the new tag as *newer*. |
| A new native protocol message kind | From 1.0, only with a `PROTOCOL_MINOR` bump and a sender that checks the peer's minor | Before 1.0, kinds are added under minor 0 and an N-1 peer rejects one as unknown, so a new kind is used only once every node runs N. |
| A new config key | Yes | A safe default, so an older engine that ignores the key is harmless; otherwise the release notes say so. A key inside a section that refuses unknown keys (for example the cluster role configs, `manifest.mac`, `upload.object_lock`) makes an older node refuse the file: the notes say that too. |
| Renaming, removing or repurposing anything stable, or a default that changes the bytes written | No | A version bump, a reader-first release and the [deprecation](#deprecation) notice. A removal waits for 2.0. |
| A new metric label value | Yes | From a bounded set, pinned by a test. |
| A metric name or label name | No | Deprecation first. |
| **A patch release** | **No format change of any kind** | No new marker, default, feature level or one-way step. In 0.x a patch that cannot avoid one says so in its notes as a one-way change. |

## Reader first

A new version of a format reaches users in three steps, each in a minor
release, never a patch:

1. Release R ships the **reader** for version V, with its fixtures and
   matrix cells.
2. Release R+1 or later ships an **opt-in writer**.
3. The **default changes** no earlier than two minors after R and one minor
   after the opt-in writer. The notes of the release before announce it, and
   a startup warning names the setting that keeps the old version.

The oldest reader of V is R. The engine cannot see who reads its archive, so
turning the writer on is the operator's acknowledgement that every reader is
on R or later, and the notes say so.

For manifests: v0.8.0 is the `0.4` reader, v0.10.0 adds the opt-in writer
(`manifest.write_version: "0.4"`), and `0.4` is the default writer from
**v0.12.0**, announced in the v0.10.0 and v0.11.0 notes. While the default
applies, the engine's startup line about it is a warning naming
`write_version: "0.3"`, the setting that keeps the old writer; setting the
key either way is the acknowledgement. `write_version: "0.3"` stays accepted
through 1.x with a deprecation warning (below). Every release from v0.8.0
reads `0.4`, v0.10.x and v0.11.x included (this says what they read, not
that a downgrade to them is supported; see [downgrade](#downgrade)); only a
reader on v0.7.0 or earlier does not, and an operator who still has one sets
`"0.3"` before upgrading the engine. `"0.3"` cannot be combined with a
`manifest.mac` keyring, which config load refuses: such an operator keeps
the single `manifest_mac_key_env` key (or no MAC) until that reader is gone.
Verification receipts stay opt-in for 1.0.

## Upgrade

- **From any release of minor N-1 to any release of minor N** is supported.
  What is tested today is below; cells for the other node-local formats are
  being added under #743.
- **From 0.x to 1.0** goes through a **bridge release**: the last 0.x minor.
  It reads every 0.x ledger it is upgraded from, and 1.0 reads the bridge
  release's state. 1.0 does not have to read a v0.7.0 or v0.8.0 ledger
  directly, so upgrade to the bridge release first.
- **N-2 to N** is the target for state at rest (stop, upgrade, start). The
  nightly compatibility matrix runs every cell against the two previous
  minors, N-1 and N-2, and against every older release since the cell
  applies; a pull request runs the newest release and the boundary of each
  documented exception. A rolling fleet mixing N-2 and N is not supported.

What is tested today:

- **A data node's directory, in the compatibility matrix** (the `segments`
  cell of [`scripts/compat/expected.yaml`](../../scripts/compat/expected.yaml),
  which runs [`scripts/upgrade-compat.sh`](../../scripts/upgrade-compat.sh)).
  For the newest patch of each minor since v0.2 (the newest minor on a pull
  request, all of them nightly) the release's **published** `vtop-node`,
  checked against its `SHA256SUMS` and Sigstore bundle, writes a directory:
  the single `range.active` before v0.3.0, sealed segments with their indexes,
  commit markers, manifests, producer snapshots and the broker's epoch
  journals from v0.3.0, and segment format v2 with its chunk sidecar from
  v0.5.0 (`segment_format: v2`, which the default writer does not produce).
  The current build must open it, quarantine nothing, serve every record byte
  for byte, and serve them again after a restart. The directories written by
  v0.2.1, v0.3.1, v0.5.0, v0.8.0, v0.10.1 and v0.11.2 are also committed as fixtures
  (`crates/vtop-log/tests/fixtures/segments/<tag>/<profile>/`, each tag with
  a `PROVENANCE`), which `released_segment_dirs` (every record reads, every
  sealed segment verifies) and `released_journals` (the producer-epoch and
  fencing-epoch journals read as what the release recorded) open on every
  build. The retention, truncate and roll intents are not among them: a
  clean run never leaves one, so no released binary's intent is captured yet.
- **The native protocol, in the compatibility matrix** (the `wire` cell). For
  the newest patch of each minor since v0.2 the release's published
  `vtop-node` serves a leader and a follower on quorum durability while this
  build's `produce` and `verify` are the client (a client upgraded before its
  brokers), and the reverse: this build's nodes and the release's client (a
  broker upgraded before its clients, the order a rolling upgrade serves
  clients in). 2000 records are produced and read back. The frames themselves
  are locked: the 30 kinds each have a committed frame
  (`fuzz/corpus/protocol_frame/`, also the fuzzer's seeds), and `vtop-protocol`
  fails if the encoder stops writing those bytes, if they stop decoding to
  their messages, or if the decoder accepts a kind that has no frame. The
  Kafka gateway's advertised APIs and version ranges are pinned the same way:
  a range may widen, and narrowing one, or withdrawing an API, fails a test.
- The metadata tier rolls from the newest release to the current build, one
  voter at a time, is raised to the current build's highest feature level
  once every voter and counted data node can run it, and is rolled back: a
  newest release that implements that level rejoins and leads, and the
  current build reads its attributed (kind 40) entries; one that does not
  refuses the directory and changes nothing. A newest release that
  implements the attributed level (9) but not the current build's highest
  (12, from v0.14.0; 10 is the membership intent) is first rolled back at its
  own level, which works, and refuses the directory only after the raise past
  it (live-chaos scenario 22).
- **A rolling upgrade of the whole cluster under load** (live-chaos scenario
  34, the `rolling-upgrade` job of the
  [Compat workflow](../../.github/workflows/compat.yml), nightly). Three
  metadata voters and three data nodes for one range start on the published
  `vtop-node` of a release and are restarted one at a time, voters first, on
  the next release and then on the current build, while a producer writes
  without stopping; the tier is raised to each release's highest feature
  level as it goes. One leg starts at N-1; the other starts at N-2 and goes
  through N-1, one minor per hop, since a fleet mixing N-2 and N is not
  supported. After every restart the producer must be acknowledged again, a
  metadata write must commit and the restarted node must catch up; at the
  end every acknowledged record must read back byte for byte, the data-plane
  and control-plane history checkers must find nothing, and every replica's
  segments must verify. In the
  [run of 2026-12-10](https://github.com/allamiro/vtop-engine/actions/runs/48445826661)
  v0.11.2 rolled to the current build (6 restarts, 3,040 records
  acknowledged), and v0.10.4 rolled through v0.11.2 to it (12 restarts,
  feature level 8 to 9, 5,280 records acknowledged); every record read
  back, both histories were clean, and no stop needed a `SIGKILL`.
- **The archive engine's binary swapped under load**
  ([`scripts/live-chaos/engine/run-upgrade.sh`](../../scripts/live-chaos/engine/run-upgrade.sh),
  the `engine-upgrade` job, nightly). The published `vtopctl` of a release
  archives a Kafka topic that is still being written to S3 (MinIO), and the
  current build takes over the same ledger, consumer group and bucket. On
  SQLite, N-1 is killed with `SIGKILL` while a batch is in flight; N-2 is
  stopped with `SIGTERM`, the at-rest upgrade supported for it. The commit
  rule must hold at the swap and at the end, the current build's
  `audit-coverage --check-storage` and `scrub` must pass over what both
  binaries wrote, every produced record must be in the store, and a
  duplicate is allowed only after a `SIGKILL`, at most one batch. In the same
  run both legs archived all 3,000 records with no duplicate copy, over
  manifests at 0.3 and 0.4. On PostgreSQL only N-1 runs, since only N-1
  shares a PostgreSQL ledger with the current build: N-1, built from its tag
  with the `postgres` feature, is killed with `SIGKILL` while a batch is in
  flight; the operator step `vtopctl migrate` of the current build runs
  before it starts; and after it has drained, N-1's `status` and
  `list-batches` read the ledger back and must list the batches and states
  the current build lists. In a [dispatched run of 2026-12-11](https://github.com/allamiro/vtop-engine/actions/runs/48900134745) v0.11.2 committed 650 records
  and was killed with a batch at COMPRESSED, the current build's `migrate`
  exited 0 and it archived all 3,000 records with no duplicate copy, and
  v0.11.2 listed the same 61 batches in the same states. N-2's PostgreSQL ledger is covered only
  at rest, by the `ledger-postgres` cell.
- A metadata voter's directory (the Raft log, the snapshot, the applied,
  purged and hard-state files), written by the published `vtop-node` of
  v0.8.0, v0.9.0, v0.10.1 and v0.11.2 at the highest feature level each
  accepts (7, 7, 8 and 9), must
  open under the current build: the same applied index, voter set, feature
  level and record generations the release reported, a read-only open that
  rewrites nothing, and a new write that survives a reopen
  (`released_meta_dirs` in `vtop-meta`; the fixtures carry a `PROVENANCE`).
  [`scripts/compat/cells/meta.sh`](../../scripts/compat/cells/meta.sh) runs
  the same live, in both directions, against the published `vtop-node`: the
  `meta` cell of the compatibility matrix, for the newest patch of each minor
  since v0.8.0 (the newest minor on a pull request, all of them nightly).
- The released `vtopctl` of v0.7.0 and later is run over a manifest archive
  the current build wrote: v0.8.0 and later must verify it, and v0.7.0 must
  report the documented self-hash failure
  ([`scripts/manifest-compat.sh`](../../scripts/manifest-compat.sh), run by the
  [Compat workflow](../../.github/workflows/compat.yml) on the published,
  signature-checked release binaries). The same `manifest` cell runs the
  other direction live: the release archives a file at each manifest version
  it writes, signed and unsigned, and the current build verifies and scrubs
  the archive, with the receipts required where the release writes them. From
  v0.9.0 the cell also has each side archive a file the other side has
  archived, which must land on the same object key. It is committed too:
  the manifests the published `vtopctl` of v0.7.0 and v0.8.0 wrote
  (`crates/vtop-core/tests/fixtures/manifests/`), and those of v0.11.2 at
  `0.3` and at `0.4` with verification receipts, unsigned and signed
  (`manifests/<tag>/`, with a `PROVENANCE`), which `released_manifests`
  verifies from their stored bytes on every build.
- **The state ledger and its digests, in the compatibility matrix** (the
  `ledger-sqlite`, `digests-audit` and `ledger-postgres` cells of
  [`scripts/compat/expected.yaml`](../../scripts/compat/expected.yaml)). For
  every release since v0.7.0 the published `vtopctl` writes a SQLite ledger
  (batches committed, handed back for replay and retired, one committed row
  pruned into a digest, and from v0.10.0 the audit trail), and the current
  build must open it, read every row, audit coverage over the ledger and the
  digest, scrub, recover, archive new input behind it, and leave every
  batch the release committed committed, with the schema version at the one
  it writes: opening it is not a one-way step. (A ledger an older release
  created is at mode 0644, which the current build refuses to read until the
  operator runs `chmod 0600` on it
  ([#775](https://github.com/allamiro/vtop-engine/pull/775)); the cell
  checks that refusal changes nothing, then takes the step.) The same for PostgreSQL, from
  v0.9.0, with the release built from its tag because the published
  archives have no PostgreSQL support; the current build runs `vtopctl
  migrate` on what the release migrated, and a second `migrate` changes
  nothing. The released ledgers are also committed as fixtures from each
  release's binary (v0.7.0, v0.8.0, v0.9.0, v0.10.1 and v0.11.2;
  `crates/vtop-cli/tests/fixtures/ledger-sqlite/<tag>/`, each with a
  `PROVENANCE`), which `ledger_sqlite_compat` opens on every build.

The released-binary fixtures of a tag are written by the
[Compat fixtures workflow](../../.github/workflows/compat-fixtures.yml). It
runs on manual dispatch for a published final release (the newest by
default), and on pull requests that change it or what it runs, for the newest
published final release. It runs the four `scripts/compat/regenerate-*.sh`
scripts on that release's verified binaries, checks each `PROVENANCE` against
the release's `SHA256SUMS`, and uploads the files as an artifact; it commits
nothing. A maintainer downloads the artifact (`gh run download`), reads it and
commits the files in a pull request.

## Downgrade

In 0.x, downgrade is not supported, except where the matrix records a
result for a pair of releases. The rules below are the target; each applies
to a pair once the matrix records a downgrade result for it.

- **Between patches of one minor:** supported in both directions.
- **From minor N to N-1:** supported **until the first one-way step**. The
  release notes of N list its one-way steps. What the matrix checks is one
  sentence: *the older binary either works correctly on the newer state, or
  exits non-zero with a message that says the state is newer, and changes
  nothing.* It never misreads, never panics and never rewrites.
- **A one-way step is always gated by an operator action:** raising a
  feature level, running `vtopctl migrate` for a PostgreSQL marker bump
  or a SQLite schema-version step,
  setting a write version. No binary takes one on its own on first open.
  The one exception comes by growth: a metadata snapshot over 256 MiB, in the table below. A
  future exception needs a written sign-off in that release's notes. Each
  one-way step is justified in its pull request and has a refusal test.
- **After a feature level is raised,** a release that implements the raised
  level still opens the metadata tier's directories and takes writes, and
  the matrix and live-chaos scenario 22 test that for the previous release.
  There is no tested way back to a release below the raised level, and
  there is no export tool. The ledger's restore is documented and drilled
  ([#734](https://github.com/allamiro/vtop-engine/issues/734),
  [Backup and recovery](../operate/backup-and-recovery.md)); the metadata
  tier's is not, and a copy taken before the raise can lose acknowledged
  records once data nodes ran after it
  ([The metadata tier](../operate/backup-and-recovery.md#the-metadata-tier)).

Today the matrix records downgrade results for these formats, against the
**previous release** (the older releases down to v0.7.0 are run too, and
what they do is recorded, not promised):

| Format | The previous release, on what the current build wrote | Recorded in |
|---|---|---|
| State ledger, SQLite | Runs `status`, `list-batches` and `process-once`, then (`scripts/ledger-compat.sh`) archives, audits coverage over the digests and writes the nullable columns it knows, and the current build carries on over what it wrote. | `ledger-sqlite` forward |
| Prune digest and audit trail | Reads the digest (`audit-coverage`, `scrub`) with the `sealed_at` key it does not know, and verifies and lists the audit chain. | `digests-audit` forward |
| State ledger, PostgreSQL | After the current build ran `vtopctl migrate` and wrote, runs `status`, `list-batches` and `process-once`. After the current build took over its ledger under load and drained the topic, runs `status` and `list-batches` and lists the same batches in the same states. Nightly. | `ledger-postgres` forward; the PostgreSQL leg of the `engine-upgrade` job |
| Metadata voter directory | Opens what the current build wrote at its baseline feature level and raised to its highest, reports the applied index, takes a write and comes back after a SIGKILL. A release below the raised level reports a lower level instead of refusing (see the table below): there is no supported way back to a release below a raised level. From level 9 the raised directory holds a command kind no release before v0.11.0 decodes, and from level 10 a raise above v0.11.x's and v0.12.x's level 9, and from level 12 one above v0.13.x's level 11: every release before v0.14.0 refuses it (below). | `meta` forward; a tier of mixed voters in live-chaos scenario 22 |

Each is `pass` in `expected.yaml` for the previous release, with two recorded
refusals: **a release before v0.8.0 stops on a ledger that holds a
`SUPERSEDED` row** (a handed-back range the current build retired), saying
`unknown batch state`, on its first read, and changes nothing; and **a
release before v0.14.0 refuses a metadata directory raised to the current
build's highest level, 12**: a release before v0.11.0 because the log commits
each operator command with its actor (command kind 40,
[#706](https://github.com/allamiro/vtop-engine/issues/706)), which it reads
as a newer format, and v0.11.x and v0.12.x (level 9) and v0.13.x (level 11)
because the log holds a raise above their level, a newer feature level. Each
says `downgrade is not supported` and changes nothing. The same release still
opens the directory left at its baseline level. A result that is not `pass` is
an edit to that reviewed file: the older binary exits non-zero with a message,
and the ledger or directory is exactly as the current build left it. Two minors
apart is not a supported downgrade.

What an older binary does with newer data, by case:

| Newer data | The N-1 binary | Policy (target) | Tested today |
|---|---|---|---|
| A nullable ledger column | Names its own columns, ignores the new one and writes `NULL` in the rows it inserts. A later release reads `NULL` as unknown. | Supported. No marker bump, and the column is never dropped. Only N-1 shares a PostgreSQL ledger with N. | Yes: `sealed_at` (#626) against the previous release, SQLite on every pull request and PostgreSQL nightly (`ledger-sqlite`, `ledger-postgres`, forward) |
| A SQLite ledger created in `auto_vacuum = INCREMENTAL` mode (v0.12.0, [#726](https://github.com/allamiro/vtop-engine/issues/726)) | Opens, reads and writes it as any other: the mode is a SQLite file-header setting every SQLite release since 3.4 (2007, which added incremental vacuum) honours, not part of the ledger's schema, and `PRAGMA user_version` is unchanged. It never runs `incremental_vacuum`, so its prunes leave the freed pages on the file's free list, as on a ledger it created. | Supported. Not a one-way step: no version is raised, and an existing ledger is never converted (an operator can, once, with `VACUUM`; see [Backup and recovery](../operate/backup-and-recovery.md#the-files-size-after-a-prune)). | Yes: every SQLite ledger the current build creates is in this mode, so the `ledger-sqlite` forward cell runs the previous release on one |
| A Kafka progress marker with a `topic_id` | Ignores the key. It resumes a partition from the newest committed row, as it always did, and its pruning keeps that row. | Supported: an optional field in an unhashed document, read as unknown when absent. | No |
| A ledger row of a file or spool with `resume` | Ignores the key. If the row is the newest of its file, it resumes from the row's own end and archives again what was committed above it. | Supported: duplicates after a downgrade, no loss. | No |
| A ledger row in a state, or of a source type, N-1 does not know | Fails closed. | One-way: needs a marker or version bump, so the refusal comes at startup and not mid-run. | No |
| A `0.4` manifest (the default writer from v0.12.0) | v0.8.0 and later verify it; v0.7.0 and earlier report it as tampered. | The documented cutoff. Archives are never rewritten; set `write_version: "0.3"` to stop writing more. | Yes: v0.7.0, and v0.8.0 and later (the `manifest` cell of the Compat workflow) |
| A metadata log entry or snapshot record from a raised feature level | The voter refuses to start, saying *newer format*, and changes nothing. That holds for a new command kind, log entry kind, value tag or key category, and for the enum values inside records ([#763](https://github.com/allamiro/vtop-engine/pull/763)). A raise whose level a release does not support is not such a record: the command is one it decodes. Releases before v0.11.0 apply it as a rejection; v0.11.0 and later refuse it (next row). | One-way at the raise, which is operator-gated and permanent. The notes say which level first puts a new kind in the log. | Partly. Level 8 adds no kind: v0.10.1 reads it, and v0.8.0 and v0.9.0 (level 7) open the directory and take writes: they report level 3 while the raise is still in the log (they apply it as a rejection) and level 8 once it is inside a snapshot (they install the snapshot as it is), so the downgrade is silent, not refused. Level 9 is the first raise that adds one: from it, a cluster command is committed with its actor (command kind 40, [#706](https://github.com/allamiro/vtop-engine/issues/706)), which no release before v0.11.0 decodes. Level 10 adds a membership intent (a new subject of kind 40, [#706](https://github.com/allamiro/vtop-engine/issues/706)), which a level-9 release reads as a newer format; such a release already refuses the raise to 10 at open (next row). Level 11 ([#727](https://github.com/allamiro/vtop-engine/issues/727)) adds no kind, tag or category. It changes what applying a grant does: a range's old transition records, except those of established promotions, are folded into one record a run. A folded record names its first and last epoch, as a transition record always has, and every release since v0.11.0 reads one that covers several epochs. The level is there so that every voter folds at the same command, and a level-9 or level-10 release refuses the raise to it at open (next row). Level 12 (from v0.14.0) adds two command kinds, 42 and 43, two value tags, 27 and 28, and key category 24, for [what each replica of a range confirmed](#level-12-replica-positions). Before the raise nothing writes one. After it, leaders write command 42 with their renewals, and a level-11 release refuses the raise itself at open. The `meta` forward cell runs the published releases on a directory raised to the current build's highest level and expects them to refuse it and change nothing (`expected.yaml`) |
| A metadata directory whose recorded feature level is above the binary's | v0.11.0 and later refuse it, naming the directory's level, their own and what to do (run a newer binary), and change nothing: at open (a snapshot, a raise in the log, or the applied state), when a follower is sent a snapshot above its level, and when a raise above its level is applied. A refused raise stops that voter's Raft engine instead of continuing. So did a refused snapshot before v0.12.17; from v0.12.17 on the voter goes on without the snapshot, warns, and does not catch up until it is upgraded. **Releases before v0.11.0 do not have the check.** v0.8.0 and v0.9.0 (level 7) open a level-8 directory and take writes, reporting level 3 when the raise is still in the log (applied as a rejection) and level 8 once it is inside a snapshot (installed as it is). Published releases cannot change. | Refuse. A raise never reaches the log from a leader below its level, so the case is a downgraded voter, a directory restored over a newer one, or a voter that was not upgraded before the raise ([#758](https://github.com/allamiro/vtop-engine/pull/758) holds a raise back from level 8 while a voter is below it). | Yes: the unit and Raft tests of the vtop-meta crate; the released-binary fixtures ([#846](https://github.com/allamiro/vtop-engine/pull/846)) show what v0.8.0 and v0.9.0 do; the `meta` forward cell and live-chaos scenario 22 showed v0.11.x refusing a directory raised to 11 |
| A metadata snapshot over 256 MiB (from v0.12.17 on a snapshot may hold 512 MiB) | A release before v0.12.17 refuses the file, saying `snapshot payload exceeds its bound`, and does not start. | One-way, and not gated by an operator: the state grows to it. Named in the notes of v0.12.17. `vtop_meta_snapshot_bytes` shows how near it is. | Partly: a unit test of the vtop-meta crate reads lengths above 256 MiB |
| A segment v2 directory | Every release since v0.5.0 reads v2. | Supported. A later segment version follows [reader first](#reader-first). | No |
| A data directory with a `range.roll-intent` file (v0.13.0, [#727](https://github.com/allamiro/vtop-engine/issues/727)): a roll writes it before it seals a segment and removes it when the next segment exists, so it stays only after a crash in between | Starts beside the file, ignores it and never removes it. If the crash left the range without a tail, it refuses to start, as it always did. | Start v0.13.0 once more before going back: it finishes the roll and removes the file. If that is not possible, **delete `range.roll-intent` before the older release starts.** Left there while an older release writes, it is wrong afterwards: if the newest segment's files are lost later, v0.13.0 would take that for an interrupted roll. Never delete a `.active` file that is longer than its header: it holds records. | Partly: the older release starts and serves beside a file of that name, and the current build removes it (the `segments upgrade` cells). The loss of files after that is not run. |

### Level 12: replica positions

Feature level 12, from v0.14.0, gives metadata a place to keep, for each range,
up to which offset and epoch each replica once confirmed records, and the mark:
every record below it was confirmed by a majority of the replicas. An election
cannot learn this from the replicas themselves. A replica whose disk was put
back to an older copy answers in good faith with less than it once confirmed.

From v0.14.0 a leader with followers reports the positions with its lease
renewals, from five minutes after the raise at the latest, and every candidate
compares its own log and the answers of the others with them before it leads
([what that covers, and what not](../operate/lost-replica-disk.md#what-the-leaders-reported-from-v0140)).
A range whose confirmed records are on no replica any more stays without a
leader at level 12 until an operator gives them up with `vtopctl node
accept-lost-records`. The raise cannot be taken back.

The raise waits for the data nodes too, and not for every one:

- It is refused while a data node that holds a lease, is in a recorded replica
  set, or ever said what it runs is of an older release or has not said what it
  runs. The refusal names these nodes.
- **It does not wait for a node that is marked dead, nor for one that is
  registered and none of the three.** Nor does metadata stop an older data node
  that is started after the raise. Upgrade those before they serve a range with
  more than one replica. What one does at level 12 is at the end of this section.

What a leader does at level 12:

- It reports only under a grant whose promotion is recorded, and only what its
  followers confirmed under that grant. A range with one replica reports
  nothing, nor does one whose lease an operator granted without a deadline,
  because nothing renews that one.
- If metadata does not take a report, the leader renews with command 29 in the
  same round and reports again later. A report that gets no answer is followed
  by a renewal without one. The first report of a grant goes one poll interval
  after the promotion. No lease is lost for a report, with one exception:
- When metadata answers that the leader lacks confirmed records, the leader
  stops, hands the lease back, and lets the other replicas go first for twice
  the length of the lease.
- When a follower comes back with fewer records than it confirmed under the
  same grant, the leader first has its position recorded, with a renewal that
  comes early for it, and sends the records after that. Until then the follower
  is out. Below level 12 it gets the records at once, and so it does once
  metadata refused a report, or three in a row failed, while the lease was
  renewed without them. The leader says so once and tries again after five
  minutes. See
  `vtop_broker_follower_behind_confirmed` in
  [the metrics](../NODE_OBSERVABILITY.md).

What the level allows:

| Kind | What it does |
|---|---|
| Command 42, `RenewRangeLeaseWithPositions` | Renews a range lease as command 29 does, and carries where the holder's own log ends, the mark, and what each follower confirmed. Only the holder's data node may send it under an enforcing `admin_authorization`. It is refused before the holder's promotion is established, and when the holder's own log ends below the recorded mark, because then the holder has lost records that were confirmed. A refused renewal changes nothing |
| Command 43, `AcceptLostRecords` | An attestation as command 39 records it, by which an operator also accepts that acknowledged records are lost. It names up to where the range's records are known to be acknowledged: the offset and the epoch of the recorded mark, or of a newer promotion's boundary that is above it. It is refused if that is another one by now, and while the range is led: a lease that has not run out at the time in the command, and whose promotion is recorded. The next established promotion of the named replica removes the range's positions, whether its report names the attestation or not. `vtopctl node accept-lost-records` sends it. Cluster-scoped, and audited as `promotion.attest` |
| Value tag 27, key category 24 | The range's positions in the state and in a snapshot. They appear with the first renewal that reports a mark above 0 |
| Value tag 28 | The attestation of command 43 |
| Promotion outcome 5, in a transition record | An established promotion for which a loss was accepted, with the attestation and the accepted mark. Metadata writes it itself when the report does not name the attestation. It stays in the range's history, and `vtopctl meta transitions` shows it |
| Admin read 38 and 39 | `vtopctl meta replica-positions`, a linearizable read at any level |

Once a range's positions are recorded, a promotion is refused when its report
says that the holder ends below the mark, or names a quorum without the
holder's own answer. A live attestation of command 43 for that holder and that
mark sets this aside. A promotion without a quorum, of a range with one
replica, is not judged by the mark, because its report does not say where the
holder's log ends. Such a holder compares its log itself before it serves.

What a candidate does at level 12, once its grant is in metadata:

- Before it fences anybody, it reads the positions, and the transition chain from its end
  back to the last published boundary: one page of 256 epochs, and up to 16 of them if the
  newest ones published none. It does both once for each epoch, with
  linearizable reads. Without an answer it does not lead in that round.
- If its log ends below that boundary or below the mark, or has another epoch at a recorded
  position than the recorded one, it fences the others without its epoch history. Nobody
  discards a record then. So it does too if the 16 pages show no boundary and there are
  older epochs. Otherwise the fence carries the history.
- After the fence, the mark is a lower bound of its own log, like the last published
  boundary, which it reads once more then.
- It compares the epoch at the mark, and at every position whose reporter had
  written the record itself (the epoch is the one it was reported under), with
  its own history. Metadata compares offsets only.
- A replica that holds less than its position is not counted.
- If the fence carried no history and the answers let it lead all the same, also under an
  attestation, it fences those that answered a second time, now with the history. It leads
  if their answers still let it.
- Under an attestation of command 43 it does not do that, and does not lead, while another
  replica answers that may have the records which were given up: its log on the disk
  reaches the mark and the last published boundary, and its history does not show another
  record there. The attestation stays unused.

A candidate of v0.14.0 reads both below level 12 as well. There are no positions there, so
what is left is the comparison with the last published boundary: a node that ends below it
fences without its history at every level.

These are rules of the candidate. One of an older release knows none of them.
Metadata refuses its promotion if it ends below the mark, and nothing finds
another record there.

What changes a recorded position:

- A renewal raises the mark and a position, and never lowers one. At the same
  offset it changes only the epoch, and only if the leader that stated it had not
  written the record itself (the epoch is below the one it was reported under).
  Then the epoch that the newest leader knows counts.
- A new grant, and an attestation alone, change nothing.
- A promotion under an attestation of command 39 sets the recorded epochs to 0,
  which is "not known", if the promoted replica had no epoch history. Every
  record of its log is then filed under the epoch of that promotion, so an epoch
  from before is another name for the same record. The offsets stay. The next
  leader to report them fills the epochs in. A promoted replica that has a
  history keeps it, and the recorded epochs stay.
- A promotion for which a loss was accepted removes the range's record.
- A change of the recorded replica set removes the positions of the members
  that left. The mark stays. A member that comes back starts without one.
- After a seal or a split the parent keeps its record, and the children start
  without one.

A renewal is refused with error 8, `RecordsMissing`, when the holder lacks
confirmed records. A late answer can carry it too, so a data node goes by the
answer to its newest renewal only.

The size, for a range of three replicas, where a renewal goes into the metadata
log every 5 seconds by default: a renewal is 180 bytes instead of 90,
and 32 more for each further follower, up to 31 followers and 1,108 bytes. The
record in the state is 163 bytes, and at most 1,323.

With older software:

- A metadata node before v0.14.0 refuses a directory raised to 12, as it does
  for every level above its own. It is never sent a command 42 or 43 before
  that, because the leader refuses them below level 12.
- A `vtopctl` before v0.14.0 has no `replica-positions` and no
  `accept-lost-records` command. Its other commands work as before.
- `vtopctl meta replica-positions` against metadata nodes that are all older
  says so and fails. It does not report a range without positions.
- **A data node before v0.14.0 that leads** renews with command 29. That stays
  valid at level 12. It reports nothing: what is recorded stays true, as a
  lower bound, and falls behind.
- **One that stands for election** knows none of the rules above. Its first
  fence carries its history, so the others can discard acknowledged records if
  its disk went back. Metadata refuses its promotion if its log ends below the
  mark. It cannot decode that reason: it takes the report for one that was not
  answered, tries again and does not serve. Nothing finds another record at the
  mark. Metadata gives this refusal only once a mark is recorded. It cannot
  read an attestation of command 43 either, nor a page of transitions that holds
  promotion outcome 5, and then it does not lead.
- **One that follows** answers the fences, takes the records and discards by a
  history as before. What it confirms is reported by a leader of v0.14.0.
- A `vtopctl` before v0.14.0 cannot read a page of transitions that holds
  promotion outcome 5.

## Deprecation

- A stable surface (a config key or value, a CLI command or flag, a JSON
  field, a metric name or label name, a manifest version written) is
  removed only in a major release. Before 1.0, a removal needs one minor of
  notice.
- In 1.x the notice runs for **at least two minor releases** before the
  removal. The support and backport window is
  [not decided](../SUPPORT.md#the-1x-support-window-to-be-decided-by-the-maintainer).
- A notice has four parts, all in the release that announces it: a row in
  the table below, the release notes, a warning where the surface is used
  (at startup for a config key, on stderr for a flag, and in
  `vtopctl validate` for both), and this page.
- Commands, flags, accepted values, metric names and label names have their
  own table, in [Deprecations](../deprecations.md), because CI checks it:
  the surface is committed under `docs/surface/`, and a pull request that
  removes or renames one of those without a row there fails (#719).

| Surface | Deprecated in | Earliest removal | Replacement |
|---|---|---|---|
| `manifest.write_version: "0.3"` | v0.12.0, when `0.4` became the default ([#743](https://github.com/allamiro/vtop-engine/issues/743)). Still accepted and honoured; a WARN at every start and a `vtopctl validate` warning say so. | 2.0 | `"0.4"`, the default: remove the key, or set `"0.4"`, once every engine, `vtopctl scrub` and auditor of the archive runs v0.8.0 or later |
| The manifest field `verification_status` | v0.10.0 (#671 release B) | Not set. It is still written, also in `0.4` manifests, because v0.8.0 readers require it; its value is always `not_verified`. | `verification_plan` in a `0.4` manifest, and the ledger or a verification receipt for what verification found ([protocol §11.2](../VTOP_PROTOCOL_DRAFT.md#112-field-reference)) |
| The `CancelRetention` metadata command, and `vtopctl meta cancel-retention` that proposes it | v0.1.0 (#184). The subcommand's help says "Deprecated", and the state machine rejects every proposal ("retention cannot be cancelled after deletion is authorized"). | Not scheduled. The command stays on the wire so a peer of any release decodes it. | None. A `RetentionPlanned` segment is terminal: recovery completes the retention, or a repair establishes fresh verified placement. |

## Config, JSON output and the wire, before 1.0

- **Config.** Loading stays lenient through 0.x: the engine's top-level
  `config.yaml` sections ignore a key they do not know, while the cluster
  role configs and some nested sections refuse one: `manifest.mac` and its
  `keys`, `upload.object_lock`, `upload.transports.<name>`, the state-store
  `env`/`file` references, and a stream's `checksum` in `streams.yaml`. The
  file may carry `config_version` (absent reads as 1), and a newer one is
  refused before any other key is parsed. `vtopctl validate --strict` fails
  on every key loading ignores. Each release's notes list the new keys an
  older engine silently ignores.
- **JSON output.** Every `vtopctl --json` report that is a JSON object
  carries `report_version`, currently `1`: an additive field, added in
  v0.11.0, so a script can tell which shape of a report it reads. A report
  that changes incompatibly bumps the number. Output that is not an object
  has nowhere to put the field without changing shape, and is versioned by
  what it is: `validate --print-effective` carries `effective_version: 1`,
  audit records `audit_version: 1`, receipts `receipt_version: 1`, ledger
  digests `vtop_ledger_digest: 1` and a chunk proof its `scheme`; `discover`,
  `process-once`, `list-batches` and `segment verify` print arrays of rows
  (a row may gain a field), and `status` prints a map from batch state to
  count. The list is in `crates/vtop-cli/src/report.rs`, and a test fails for
  a command that prints JSON and is neither stamped nor listed there.
- **Native protocol.** The rule that a new message kind needs a minor bump,
  and a sender that checks the peer's minor, starts at 1.0. Until then, a
  new kind is added under minor 0, an N-1 peer rejects it as unknown, and it
  is used only once every node runs N.
- **Cluster plane.** The metadata, native and replica formats (inventory
  rows 15 to 21) are classified here but not frozen. Whether they are frozen
  at 1.0 follows the 1.0 scope decision
  ([#740](https://github.com/allamiro/vtop-engine/issues/740)).

## Inventory

Every persisted and wire format, its version marker, its class and its
status now and at 1.0. The progress-marker JSON key names `path` and
`end_byte`, and for a Kafka marker `topic`, `partition`, `consumer_group`,
`end_offset` and `topic_id`, are frozen as they are: PostgreSQL indexes read
them.

The Kafka marker's `topic_id` (the broker's UUID for the topic, base64url
without padding) is optional and **ledger only**: a manifest never carries it
(`for_manifest` clears it, as for a file marker's fingerprints), so manifests
are byte for byte what every released reader verifies. A row written before
the field existed has none and reads as unknown, and so does a row written
against a broker that gives topics no id (before Kafka 2.8) or did not answer.
The ledger resumes a Kafka partition from the highest committed end among the
rows of one topic id; rows with no id keep the older rule (the newest row), and
the two kinds are never ranked against each other. An older release ignores the
key, resumes by the older rule and prunes by it; going back to it restores
that rule and the duplicate it allows after a failed source commit.

The key `resume` in the `progress_end_json` of a ledger row is a marker too, and
**ledger only**: it is not part of the row's own marker, and no manifest, receipt
or digest carries it. A row has it when its range is below what was committed of
its file or spool before (a failed range that was archived late): it is where the
file resumes from. An older release ignores the key and resumes from the end of
the row's own range, so after a downgrade it can archive again what lies above,
once. Nothing is lost.

The file marker's `prefix_digest` (`block`, `chain`, `sha256`: the digest of
every byte below `end_byte`, chained over 64 KiB blocks) is optional and
**ledger only** in the same way: `for_manifest` clears it, and it is omitted
when absent. It proves that a `copytruncate` copy made while the engine was
stopped holds exactly the bytes that were read below the row's end (#748). A row
written before the field has none, and neither does a stored value with another
block size or a malformed digest; such a copy is read from byte 0, as before.
An older release ignores the key and reads every such copy from byte 0.

The key `born` of a file's or a spool's marker (from v0.13.0) says when the file
was made, where the filesystem tells. It is optional and **ledger only** too. It
is in the marker of a row's end, for a spool also in the one of its start, and a
prune digest keeps it with the row. It tells a file from a later one that got its
inode number and begins with the same bytes.
No value, on a row of an older release or of a filesystem that does not say, is
never taken for a difference. For a file neither is another value alone: the
other evidence decides then. A spool with another value is read from its start.
An older release ignores the key, reads such rows and digests, and goes on writing
rows without it.

The table is generated from the format registry,
[`scripts/compat/formats.yaml`](../../scripts/compat/formats.yaml), which also
names the source constants behind each format.
[`scripts/check-format-registry.py`](../../scripts/check-format-registry.py)
runs on every pull request and fails when the sources hold a magic, or a
version, schema, protocol or feature-level constant, that no entry names;
when a listed value changes (a version bump, a new feature level, a new
metadata command kind) without the registry changing with it; or when this
table differs from what the registry generates. Edit the registry and run
`scripts/check-format-registry.py --write`; never edit the table by hand.

<!-- inventory:begin -->
<!-- Generated by scripts/check-format-registry.py --write from scripts/compat/formats.yaml. Edit the registry, not this table. -->
| # | Format | Version marker | Class | Status now | At 1.0 | State |
|---|---|---|---|---|---|---|
| 1 | Manifest | `version` `0.1` to `0.4`; writes `0.4` (the default from v0.12.0), `0.3` when set (deprecated) | A | stable reader, evolving writer | reads `0.1` to `0.4` forever, writes `0.4` | unfrozen |
| 2 | Verification receipt | `receipt_version` `1` | A | evolving | stable | unfrozen |
| 3 | Object key layout | none: the key's shape | A | partition path stable, file-name scheme evolving | stable | unfrozen |
| 4 | Ledger digest (`ledger-digest-*.jsonl`) | `vtop_ledger_digest` `1` | A | evolving | stable, read forever | unfrozen |
| 5 | State ledger, SQLite | `PRAGMA user_version` `1` | B | evolving | stable | unfrozen |
| 6 | State ledger, PostgreSQL | schema marker `3` | B | evolving | stable | unfrozen |
| 7 | Progress markers (ledger, digests, manifests) | none: optional fields (Kafka `topic_id`, `resume` of a late range, `born`: ledger only, never in a manifest) | B | evolving; key names frozen | stable | unfrozen |
| 8 | `audit_events` table and hash chain | `audit_version` column | B | evolving | stable | unfrozen |
| 9 | Audit record (JSONL) | `audit_version` `1` | B | evolving | stable | unfrozen |
| 10 | Segment log v1 and v2, index, chunk sidecar, commit marker | `VTOPSEG1`, `VTOPREC1`, `VTOPIDX1`; `VTOPSEG2`, `VTOPREC2`; `VTOPCHK1`; `VTOPCMT1` | B | v1 stable, v2 evolving | v1 stable; v2's status and the release that makes it the default writer are decided in their own issue | unfrozen |
| 11 | Retention, truncate and roll intents, producer snapshot | `VTOPRIN1`, `VTOPTIN1`, `VTOPLIN1`, `VTOPPRD1` | B | evolving | classified at the freeze | unfrozen |
| 12 | Broker journals: fencing epochs, lineage, epoch, kept dispute, committed floor | `VTOPFNC1`, `VTOPFLN1`, `VTOPEPC1`, `VTOPKDS1`, `VTOPFLR1` | B | evolving | classified at the freeze | unfrozen |
| 13 | Multipart session (`*.multipart.json`) | `schema_version` `1` | B | evolving | stable | unfrozen |
| 14 | Scrub cursor | `vtop_scrub_cursor` `1` | B | evolving | classified at the freeze | unfrozen |
| 15 | Metadata log chunk and entry frames | `VTOPMLG1`, `VTOPMLE1` | B | evolving | follows #740 | unfrozen |
| 16 | Metadata command set | command kinds, feature levels 3 to 12 | B | evolving, level-gated | follows #740 | unfrozen |
| 17 | Metadata snapshot and state encoding | `VTOPMSN1` v1 and v2, payload version `1` | B | evolving, level-gated | follows #740 | unfrozen |
| 18 | Metadata hard state, applied, purged, membership log id, audit frontier | `VTOPMHS1`, `VTOPMAP1`, `VTOPMPG1`, `VTOPMML1`, `VTOPMAU1` | B | evolving | follows #740 | unfrozen |
| 19 | Native protocol | `VTPW`, major `1`, minor `0` | C | evolving | follows #740 | unfrozen |
| 20 | Replica protocol negotiation | replica protocol `1` and `2` | C | evolving | follows #740 | unfrozen |
| 21 | Metadata peer and admin transport | `VTPM`, version `1` | C | evolving | follows #740 | unfrozen |
| 22 | Kafka gateway: advertised APIs and version ranges | none | C | experimental | experimental | unfrozen |
| 23 | `config.yaml` | optional `config_version`, `1` today (absent reads as `1`) | D | evolving | classified at the freeze | unfrozen |
| 24 | `vtopctl validate --print-effective` | `effective_version` `1` | D | JSON stable, text for people | JSON stable | unfrozen |
| 25 | `vtopctl` JSON output and exit codes | `report_version` `1` on every object report | D | evolving | classified at the freeze | unfrozen |
| 26 | Metric names and labels | none | D | evolving | a stable subset | unfrozen |
| 27 | Helm values | the chart `version` | D | evolving | classified at the freeze | unfrozen |
| 28 | Which grant a data node led under (`led-grant`) | `vtop led-grant` `1` | B | evolving | classified at the freeze | unfrozen |
| 29 | Description of a metadata backup (the JSON file beside it) | `format` `1`; the backup itself is a metadata snapshot (row 17 of this table) | B | evolving | classified at the freeze | unfrozen |
<!-- inventory:end -->
