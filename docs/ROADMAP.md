# Roadmap

What shipped, what is next, and — where it is useful — what a release taught us
that the plan did not anticipate.

Milestones are the source of truth for scope; this file is the narrative. It is
written for someone deciding whether to depend on a version, so it says plainly
what each release does **not** yet do.

---

## v0.1.0 — a range that fails over

Metadata leases, a lease agent on the data node, verified promotion, and the
first live-chaos scenarios on real processes.

The release pipeline ships `vtop-node` alongside `vtopctl`, publishes a
multi-arch GHCR image, and attaches an SBOM, cosign signatures and
`SHA256SUMS`. The 0.x series makes no compatibility promise across minor
versions.

**Not in it:** replicated-range failover without harness-style follower
restarts, and any form of replica replacement.

## v0.2.0 — failover hardening

Admin transport authorization (#238), the follower-side lease watcher that
removed the restart-per-epoch requirement (#239), and the safety half of the
recovery-protocol arc: per-replica epoch history, bounded divergence
truncation, fence-and-read in one round trip, reconcile-while-fenced, and
undroppable high-water marks.

One item was built and **withdrawn**: the new-epoch marker (#265) did not close
the hazard it was written for. The open question is stated precisely on #240
rather than papered over — a marker that looks like a fix and is not is worse
than an acknowledged gap.

**Not in it:** a lost replica had no road back. The transfer plane did not
exist.

## v0.3.0 — verified sealed-segment transfer and evidence-gated retirement

The theme is **a sealed segment can move between replicas verbatim, and the
copy is proven before the original is retired.**

It stops short of a replacement that resumes serving. See the limitations
below — that boundary is the most important thing on this page.

- **#270** — segment rolling at runtime, verbatim sealed-segment transfer, and
  follower adoption. A sealed segment moves byte-for-byte; the receiver
  rebuilds `.index`/`.chunks` so it validates the artifact rather than trusting
  it.
- **#301 / #303** — `vtopctl node repair`: pull a leader's sealed prefix into a
  stranded replica's directory and adopt it into a servable range, reporting
  the gap that remains rather than declaring success.
- **#304 / #305 / #308** — the operator surface for placement, replacement and
  retirement, and a linearizable read of the values every one of those commands
  compares against.
- **#242** — the whole flow driven on real processes, asserting the **ordering**
  rather than the end state: retirement is refused before the replacement proof
  commits and accepted after.
- **#289** — CI stopped rebuilding every dependency to rebuild one line of Rust.

### What this release actually taught us

Worth recording, because it changed how the milestone was finished.

Writing #242 — the first thing to drive the replacement flow end to end on real
processes — found **ten gaps**, each invisible until something tried to use the
feature rather than test its parts. The four that mattered most:

- `vtopctl node repair` **could not work at all**. No node installed
  `LeaderSegmentTransferHandler`; only the tests constructed it, so every layer
  had coverage and the composition had none (#312).
- `register-sealed-segment` and `mark-segment-verified` had no CLI, and a
  placement refuses an unverified segment — so the chain register → verify →
  place was broken at both of its first two links.
- `segment verify` reported neither the offsets nor the content root, so
  nothing emitted the evidence the proof commands require.
- `max_segment_bytes`, `max_group_bytes` and `max_record_bytes` were constants.
  A range could not roll, and **only sealed segments transfer** — so the
  shipped default gave repair nothing to move.

The lesson is narrow and repeatable: **exercise the composition, not only the
layers.** Every one of those had passing tests around it. The scenario that
drove the real binaries is what found them, and it is now in CI so they cannot
reopen quietly.

### Known limitations in v0.3.0

- **A repaired replica does not survive a leader transition (#315).** The
  transfer carries `.segment`, `.manifest.json` and `.producers` but not the
  epoch history, so a repaired replica holds records whose lineage it cannot
  prove. The first reconciliation with a promoted leader truncates its range to
  the base. Repair therefore populates a directory and hands an operator the
  bytes; it does not yet bring a replica back into service. This is the
  boundary of what "replacement" means in this release.
- Only sealed segments transfer, so a gap remains in the leader's active
  segment that the retransmission buffer may be unable to replay (#306).
- Replacement is **operator-driven**. A follower learns only that it was
  refused; the leader is what knows its retransmission buffer no longer covers
  the gap. Where that signal belongs is a separate design question, deliberately
  not smuggled into a CLI command.
- The leader's replica set is **static configuration**. Retiring a replica in
  metadata does not stop the leader replicating to it, and adding one does not
  start it — the leader must be restarted with the new set.
- Sealed-segment transfer is authorized against the leader's followers plus an
  explicit `transfer_peers` list. A replacement must be named there for the
  duration of its repair, and removed after.
- Roll thresholds apply to ranges **as they are created**. A directory that
  already exists keeps the thresholds written into its segment headers, so
  changing them in a node's config has no effect on it. Reconfiguring an
  existing range is #314.

## v0.3.1 — the papercuts this release exposed

- **#310** — a `kill -9` during a commit write leaves a quarantined `.tmp` and
  the node refuses to restart. The losing side of a rename is garbage by
  definition and should be swept, not judged.
- **#315** — the repair carries the epoch history with the records. Sealed
  segments moved but their lineage did not, so the first leader transition
  truncated a repaired replica back to zero. `vtopctl node repair` now
  installs the source's `fencing-epochs` (truncated to the sealed prefix)
  alongside the transfer — the same trust replication already extends, since
  a follower's journal is leader-derived too — and a replica holding records
  with no history now answers "unknown" at a fence instead of fabricating a
  lone entry that compared as divergence-at-zero. Scenario 12 asserts the
  repair outlives the failover instead of pinning the loss.
- **#290** — a range no longer grows until the disk does not. A size-bounded
  retention policy (`retention.max_total_bytes` in node config) reclaims whole
  sealed segments oldest-first under a durable intent marker — the #276
  pattern, so an interrupted reclamation finishes instead of quarantining the
  range — and never past the acknowledged floor. A consumer at a reclaimed
  offset gets a nameable `OffsetRetained` refusal instead of a silent skip
  forward, and a transfer chunk for a reclaimed segment fails closed as
  `WrongLineage` (#278's re-resolution, now asserted for retention). Age
  bounds need a durable per-segment seal time no manifest records yet — a
  format change deferred to its own slice.
- **#280** — every orderly stop is no longer a crash stop. vtop-node handles
  SIGTERM/SIGINT: the listeners drain, a departing leader RELEASES its range
  lease (the `ReleaseRangeLease` verb existed; nothing in production called
  it) so failover starts immediately instead of waiting out the lease
  deadline, and the final commit boundary is written so the next open has no
  torn tail to truncate. The helm chart's terminationGracePeriodSeconds now
  means what its name says. Scenario 13 proves the drain on real processes
  and fails if SIGTERM is ever ignored again. Durability still never depends
  on the clean path — the k8s smoke test keeps force-deleting pods to prove
  it.
- **#291** — an upgrade is no longer an untested assumption. CI derives the
  newest patch release of every minor series since the native data plane
  (v0.2+; the v0.1.x CLI predates the surface the script drives) and proves
  each one's data directory opens under the current build — today that is
  v0.2.1's single `range.active` (the exact compatibility claim `open_range`
  makes) and v0.3.0's rolled sealed segments; each opens, serves every
  record byte-exactly, and still serves after an orderly stop and reopen
  (`scripts/upgrade-compat.sh`). New tags join the matrix the moment they
  exist. The old nodes are stopped with SIGKILL —
  deliberately, because that is the stop every pre-#280 release performs.
  Downgrade is NOT supported: stated here as a decision, not left as an
  untested assumption. A directory written by release N+1 may hold artifacts
  release N cannot interpret (retention markers, epoch journals with
  adoption semantics N predates), and no test defends the reverse path.
- **#554** — the metadata Raft tier had no mixed-version story while the chart
  rolled it. A command kind a voter does not know fails to decode, and with it
  the whole AppendEntries batch: an upgraded leader that proposed one left the
  old voters unable to append anything more, and an old node restarted on the
  newer log called it corrupt. Now each command kind carries a **feature
  level** (the release that introduced it), and the cluster's level lives in
  replicated state (absent means v0.6.0's level). Every node refuses, before
  replication, any command above the level it has applied - a leader with a
  reason saying how to proceed, a follower by sending the caller to the
  leader - except the level-setting command itself, which is how the level
  rises;
  `vtopctl meta enable-features --level N` raises it - monotonically, never
  down - once every voter runs a release that knows N. A checksum-valid entry
  or record of an unknown kind is reported as written by a newer release, not
  as corruption, and a voter receiving one says so on stderr instead of
  dropping the connection silently. Scenario 22 rolls three voters from the
  previous release to this one, one at a time, requiring a commit through the
  mixed tier and every voter to converge at each step, then raises the level
  and restarts a voter on it; CI runs it against the newest release tag.
- **#553** - a range's quorum was sized from each data node's own
  configuration (`followers` + 1), and metadata held no member set, so
  growing a set by rolling configs could leave two nodes counting majorities
  of different sets with no node in common: from {A,B,C} to {A..E}, a node
  on the new config could promote on {A,D,E} over records acknowledged on
  {B,C}. Metadata now records a range's replica set (`vtopctl meta
  set-replica-set`, feature level 5), and a candidate whose configured set
  differs refuses to promote and stands aside. A change adds or removes ONE
  member - consecutive sets' majorities then always intersect - clears the
  lease so the range is re-won under the new set, and is refused until a
  promotion under the set it replaces shows, from its recorded quorum, the
  leader's whole log on a majority of that set: the election restriction
  makes the new leader hold everything acknowledged under the set before,
  but promotion truncates nothing and the part above the boundary may still
  sit on that older majority alone. A range with no record behaves as
  before. An older metadata node refuses the read outright; the CLIENT reads
  that refusal as "none recorded" only after the same node's status says it
  is the leader (an older leader cannot hold a set), and otherwise asks the
  leader it names - so data nodes may be upgraded ahead of the metadata
  tier without one stale endpoint switching the check off.
- **#577** - a promotion's quorum answers were bare offsets. The fence
  reconciles each replica against the candidate's epoch vector before it
  answers, but where lineage cannot be proven (a replica with records and no
  epoch history, a broken journal, a candidate with no history of its own)
  it reconciles nothing, and that replica's offset was still counted - toward
  the majority, the boundary, the §5.4.1 vote and the replica-set gate -
  whatever leadership wrote its records. The candidate now judges each
  answer from the history the fence returned: Agreed, Reconciled (it
  discarded n records first) or Unknown, and only the first two count,
  even when nothing else is available - falling back to offsets then would
  be a fence that fails open exactly when needed. A replica that cannot
  prove lineage is repaired from one that can (`vtopctl node repair`, #315),
  not promoted on a guess. A candidate with no history stands aside for a
  replica that has records: a candidate holding records it cannot vouch
  for always did, and one holding none now does too (#612). The costs
  (#612): a range that holds records but where NO replica has epoch
  history (records that predate the journal on every replica, or journals
  lost on every replica) cannot promote, and repair cannot fix it, since a
  history-less source has nothing to install; and a
  replica whose only dispute is below its retained base (#408) is not
  counted. In both cases the promotion is refused when the answers whose
  lineage was proven fall short of a majority of the replica set, however
  many Unknown answers there are. #636 gives that refusal its own reason,
  `lineage_unproven` (a data-node log field and metric at once; in the
  transition record `Refused{LineageUnproven}` from feature level 8, and
  `Refused{QuorumUnavailable}` as before below it), and adds the one way out
  after restore from backup, at feature level 8: `vtopctl node
  promote-unproven` records an operator's attestation naming the replica
  whose log becomes canonical. Only that replica, at its next promotion,
  counts Unknown answers; metadata records the promotion only while the
  attestation is live and names its holder, and only from a report for the
  range's current epoch (the attestation carries no epoch: it stays usable
  by that replica until it is used, replaced or retired), and uses it up in
  the same apply. The promoted replica's whole log
  then becomes its epoch history, so repair can install it on the others.
  It is never automatic, and every record the named replica does not hold
  may be lost (PRODUCTION_HA.md). The verdicts are recorded with the quorum and the replica-set gate
  and `vtopctl meta transitions` count only the proven answers. Recording
  them is a new outcome tag inside the promotion report, so it is gated at
  feature level 6: below it (or against a metadata tier that predates
  levels) a data node records the report without verdicts AND without the
  Unknown answers, which that form's readers would count by offset. Records
  written before verdicts carry none and are judged exactly as before.
- **#611** - the fence discarded acknowledged records before the vote was
  read. A candidate adopts the new epoch at its own tail before it sends its
  history, so a replica holding records the candidate never received compared
  the two as diverged at the candidate's tail and truncated down to it,
  provided its own high-water mark was at or below that. In a three-replica
  range a record the dead leader and that replica had acknowledged was lost,
  and the replica then voted for the candidate that lacked it. A fence now discards a suffix only
  when the candidate holds a record at the divergence point written under an
  epoch newer than every record discarded, which is proof that none of them
  was acknowledged. Otherwise the replica keeps the records, answers with its
  full offset, the candidate counts that answer, and the election restriction
  refuses the candidate and names the replica as the one to lead. A replica
  that kept such a suffix and was outvoted discards it on the established
  leader's first append or committed high-water mark past its start,
  instead of acking a record it does not hold (#261) or exposing the kept
  records as committed. Until it is settled, that dispute caps the replica's
  acks and reconnect status at its start. A replica absent from the fence,
  such as a deposed leader that missed the election, is no longer left
  unreconciled (#641). Once a leader is attached to its replica set, every
  session it opens with a follower starts with the probe's own fence frame,
  at the leader's epoch and with its history, before the status read and
  before any record or mark. A session opened before the attachment is
  dropped before it carries a record or a mark. The fence reconciles the
  returning replica exactly as it reconciles a voter. Histories that agree
  leave the log as it is. A suffix the leader provably supersedes is
  truncated at once. A suffix the leader cannot yet prove superseded is kept
  in dispute, from the divergence (or, below the replica's high-water mark,
  from past both the mark and the leader's tail), and settled as above; the
  replica then catches up and never reports a disputed suffix as held, takes
  it under the new mark, or acks the leader's records over it. Nothing at or
  below a replica's own mark is touched. A replica that holds records but
  whose own history cannot be compared (no journal, or a broken one) gets no
  session at all (#649 review): the leader cannot tell which of its records
  match, so it sends it nothing and takes no ack from it, leaves its log as
  it is, and reports that it needs `vtopctl node repair`. Its answers never
  count toward a promotion either. An empty replica with no history is not
  in that position: it holds nothing to dispute, the candidate judges its
  answer Agreed, and it counts. A leader with no history of its own cannot
  reconcile anyone; its fences leave every log as it is. Plaintext planes
  skip the session fence, since they refuse fences and do not fail over.
  **The protection is the fenced replica's, so it holds only on upgraded
  replicas.** There is no wire or feature-level change and the fence frames
  are identical, so nothing tells a candidate which replicas run this
  release. A replica still on an older release truncates exactly as before,
  during its own fence and before any candidate judges its answer. Until
  every data node of a range runs this release, a failover can still lose an
  acknowledged write that way. PRODUCTION_HA's upgrade procedure says how to
  keep the rolling upgrade itself from triggering it. An older candidate
  facing an upgraded replica judges the kept answer refused (its offset is
  higher) or Unknown, never a grant.
- **#635** - the #611 dispute lived in memory only. A replica restarted
  between the fence reply that kept the suffix and its settlement came back
  holding the old records with nothing marking them, reported its full log,
  and acked the new leader's record at the disputed offset as a duplicate of
  a different one (#261). The dispute (fence epoch, first disputed offset,
  and, when this replica's history can say, the epoch that owned that
  offset) is now written beside the fencing-epoch journal, as
  `fencing-epochs.kept-dispute`, and fsynced before the fence replies. Every
  retirement, whether by settlement, truncation, a newer fence or the node's
  own fence as a candidate, clears it durably before anything is acked past
  it. A restart restores it, so it caps acks and status and is settled
  exactly as before. A record the log has provably moved past, or one that
  starts below the replica's committed mark or below the caller's tail its
  fence bounded it by, is discarded at open, never settled over the new
  leader's records. A lease adoption of a newer epoch is not such evidence:
  adoption alone retires nothing. A dispute is retired only by its
  settlement, a truncation past its start, a newer fence, or the node's own
  fence as a candidate, and each of these clears the record.
  The record holds two checksummed frames, so a crash while it changes
  reads back the old state or the new one, never neither. **Older releases refuse the
  directory while a dispute may be pending:** the journal's header is
  version 2 from before the record is written until after it is cleared,
  and every earlier release opens only version 1, so a downgrade cannot
  silently serve the suffix. A crash between clearing the record and
  lowering the header leaves the header at 2 until this release next opens
  the directory, which lowers it. A crash sweep
  (`kept_dispute_crash_sweep.rs`) cuts the fence and the settlement at every
  storage operation and every byte of every write.
- **#640** - a follower filed the records a new leader caught it up on under
  the wrong epoch. It recorded an epoch it adopted at its own tail, so when
  it was behind, the records the new leader then sent it were filed under the
  new epoch, while the leader filed the same bytes under the epoch that wrote
  them. The two histories diverged below both tails, every later fence answer
  between them was Unknown (#577), and after a second failover no candidate
  could be established, though no acknowledged record was lost. The fence
  that installs a leader already carries that leader's history; a fenced
  follower whose own history agrees with it below its tail now keeps it (in a
  `fencing-epochs.leader` sidecar, so a restart keeps it too) and files every
  record that leader sends under the leader's entries. After a catch-up its
  vector equals the leader's for the caught-up range (after a partial
  catch-up, only that far). A crash between an append and that filing is
  repaired when the replica next opens, before it answers anything, provided
  the `fencing-epochs.leader` sidecar survived intact; a missing or torn
  sidecar reads as "no lineage" and repairs nothing, leaving those records
  filed as before #640 (an Unknown answer later, never a counted one). A
  follower that kept a dispute (#611) holds the fence's history in the same
  sidecar, as #635 holds the dispute, and takes it only once the dispute
  settles, at the tail the settlement leaves; a newer fence or the node's
  own candidate fence drops it, as they retire the dispute. A follower the
  fence did not reach adopts at its tail as before.
  **Compatibility:** the lineage changes nothing in the journal's own format
  (its header gate is #635's), so an older binary that may open it reads it
  as its own and simply resumes adopting at its tail. The sidecar is
  a name older binaries never open, and this release reads a missing, torn or
  newer-version sidecar as "no lineage", the old behaviour. **Journals
  mislabelled by an earlier release are not rewritten**: nothing on a replica
  tells a record it was caught up on under an epoch from one that epoch's
  leader wrote, so such a replica's answer stays Unknown against a correctly
  labelled history (and is never counted) until it is repaired with `vtopctl
  node repair` from a replica whose history is right (#315). No wire or
  feature-level change: an older follower keeps mislabelling until upgraded,
  which costs elections availability, never an acknowledged record.
- **#634** - a data node's release was invisible to the cluster, so a
  feature level was raised on the metadata tier's word alone, and the
  replica plane had no version on the wire. Data nodes now report
  `(release, max replica protocol, supported feature level)` to metadata (a
  new command kind, feature level 7) from startup until it is recorded, and
  `vtopctl meta node-versions` lists the reports. A raise above level 7 is
  refused while any counted node has not reported that level or higher: a
  lease holder, a member of a recorded replica set, or any node that has
  reported, unless marked dead. The refusal names the nodes. The CLI and the state machine
  both judge the raise, so the check and the raise cannot race. The replica session now
  opens with a version exchange carried in the hello frames every older
  peer already decodes. A peer before the handshake answers it with a typed
  refusal and is spoken to in the old protocol, and both sides use the lower
  version. A peer below the finalized level is refused on both ends, and
  one before the handshake is refused once the level is above 7. Limits: no
  release supports a level above 7 yet, so the gate and the replica-plane
  refusal have nothing to refuse until one does. They are exercised in tests
  as that release will run them. A node is reported once per process, not on
  every renewal, because the renewals share one Raft queue and an unchanged
  report carries nothing. A data node with no metadata configured
  holds no peer to a level. A data-node follower that metadata cannot name, because it
  never reported and no recorded replica set lists it, does not hold a raise
  back; after the raise the handshake refuses it if it is behind.

One observation rode along without becoming a fix: scenario 09 once left a
promotion unacquired within its deadline (#318). The flake has not recurred —
twenty clean runs on the fix branch, plus every CI run since — so the release
ships the diagnosis kit instead of a guess: `await_lease_holder` now reports
what it observed (reads attempted, epochs answered, holders seen) whenever it
gives up, so the next occurrence names its cause. The issue stays open in
v0.4.0 as a watch item.

## v0.4.0 — the failures a healthy lab never shows

The theme is **failover you do not have to babysit**. Every headline item in
this release was found by running the thing — a pod that came back on a new
address, a quorum that blinked at the wrong moment, a winner that could not
serve what it won — rather than by reading the design.

- **#367 / #374** — a candidate that won the lease but could not build its
  leader re-won it forever, starving healthy survivors. Root cause: a peer's
  address was resolved once at boot and believed forever, so a recreated pod
  at a new address was unreachable one-way. Addresses are now re-resolved, a
  name not yet published is a retry rather than a fatal startup error, and
  two pieces of hardening ride alongside: a candidate that cannot build its
  leader stands down (#368), and a fail-stop hands the range back before
  exit (#371).
- **#375 / #380** — a quorum miss raised the fencing epoch, which is what
  stopped the followers catching up: each retry was refused at an epoch one
  higher than the one it had nearly reached. A refusal for **eligibility**
  still lapses the lease on purpose; a refusal because the **quorum did not
  answer** now renews it and holds the epoch still — bounded to one lease
  lifetime per epoch, latched once spent so a backwards clock step cannot
  reopen the window.
- **#240, first half (#342)** — the election restriction. Promotion now
  requires a majority of the answering fenced replicas to sit at or below
  the candidate's own committed offset — Raft dissertation §5.4.1 in its
  per-voter form, with the majority size derived from the replication
  factor, never from how many happened to answer. Three tests pin it,
  including the case the floor check alone would wave through. The second
  half — the signed leadership-transition record, proving who led rather
  than restricting who may — remains open by design: #265 was built and
  withdrawn for not closing its hazard, and that lesson is why this half is
  not being hurried.
- **#284 (#343 / #344)** — candidate mode. The data node's role follows the
  metadata lease inside the binary — every pod a candidate, an election
  deciding who leads, failover in place with no restart and no re-render.
  Scenario 14 proves the composition on real processes, and the chart's
  `replicated` topology renders three identical leased candidates
  (`data.leaderOrdinal` is retired; setting it now explains the migration
  instead of steering roles).
- **#306 (#341)** — a leader seals its tail on demand (`vtopctl node repair
  --seal-tail`), so repair reaches the leader's whole position instead of
  stopping at the last segment roll. This was v0.3.0's sharpest known
  limitation; with #315 (v0.3.1) it closes the road back for a lost
  replica end to end.
- **#314 (#339)** — roll thresholds change on a range that already exists,
  by rolling once (`vtopctl node reconfigure-range`). The thread catalogued
  six interacting cases proving the feature wanted a design, not a patch.
- **#318** — closed on a 60-run soak: the promotion-never-acquired flake
  was fixed incidentally by #315/#280, zero recurrences of the signature in
  59 clean runs (the one failure under load was a different failure, filed
  as #340). #324's `await_lease_holder` diagnostics stand by to
  self-diagnose any recurrence.
- **#326 (#327)** — the suite's deadline-poll doctrine applied to the one
  read that violated it: scenario 12's one-shot `get-placement` now polls
  to a deadline and absorbs a momentary ReadIndex quorum lapse.
- **#81 (#338)** — the lab compose runs under a hardening baseline:
  loopback-bound published ports, dropped capabilities, read-only roots,
  segmented networks per plane.
- **#87 (#362)** — the batch pipeline's read/flush overlap, which had
  quietly shipped inside earlier work, is now pinned by tests and
  documented — so it cannot un-ship silently.
- **#289 (#309) / #295 (#297)** — CI builds the engine image once instead
  of three times, and the image carries `curl`, because nothing else in it
  could read `/readyz`.
- **#376 (#377)** — two globs matching one file archived it twice; the file
  source deduplicates across overlapping patterns. Whether two directory
  entries for one **inode** are one source or two is deliberately not
  answered here — #378 records the question.
- **#361, detection half (#382)** — a Kafka cursor overtaken by the
  partition's low watermark resumed at the new earliest offset and the gap
  was never mentioned. The source now names the records retention took —
  count, partition, resume point — measured against the broker's low
  watermark and nothing else, because offset jumps are not evidence.
  Whether the adapter should *refuse* rather than resume is a deployment
  decision the issue keeps open.
- **#92 (#383)** — `docs/THROUGHPUT_RESEARCH.md`: what 1M records/sec would
  take, what the compression measurements actually show, and what nobody
  has shown — no end-to-end rate demonstration exists, and the document
  says so instead of implying otherwise. The sweep grid (#130) and
  sustained-backpressure soak (#98) that would produce those numbers moved
  to v0.5.0: they inform tuning, not shipped behavior.

A documentation truth pass (#379) rode with the release: three status
markers the code disproved are fixed, and the docs now state which
conformance gap the engine has never claimed to close.

### Known limitations in v0.4.0

- **Scenario 09's post-failover produce can miss quorum under heavy I/O
  load (#340).** Open as a watch item — it needs the 30-run adversarial
  soak that produced it, and the late-vs-never fork is answered *never*
  from code: uneven follower offsets at the kill make in-place repair
  impossible. (It was briefly closed by GitHub's keyword parser matching
  "fix #340" inside a sentence that said the opposite; reopened.)
- Retention loss on the Kafka plane is **detected, not refused** (#361) —
  and the count is a log line, not yet a field in the read report.
- The Kafka wire-compatibility gateway is **not in this release**: its
  protocol foundation (PR #350) lands at the start of v0.5.0 (#225).
- The chart still deploys co-located nodes only (#287), and TLS remains a
  hard dependency of some planes rather than a configured capability
  (#294).

## v0.5.0 — compatibility, and the numbers behind the claims

The theme is **speaking a protocol the ecosystem already speaks, without
giving up what the native plane proves**. Every item shipped as bounded
slices behind bot review; the ones that were measurements rather than
behavior were run, posted with their caveats, and closed on what the numbers
said.

- **The Kafka wire-compatibility gateway, phase 1 (#225).** `vtop-kafka`
  speaks ApiVersions, Metadata, Produce, Fetch and ListOffsets (LATEST and
  EARLIEST) over a `Bridge` seam whose native backend appends onto
  `LocalBroker` under a minted producer epoch and one sequence space (#350
  laid the wire codec; #447 the listener, the bridge and the native
  backend). A leader or standalone serves it beside its native plane from a
  `kafka:` block (#452): the producer identity is derived from the
  principal and never equal to it, the gateway drains and is joined before
  the lease is released, a listener failure ends the node, and a stock
  client's default 10,000-record batch is appended in as many native
  appends as the replica plane can frame. The acceptance is live-chaos
  scenario 17 (#455): librdkafka produces 20,000 keyed records with
  `acks=all` through the gateway on a leader with two followers as one
  stream, a follower is SIGKILLed while that stream is provably mid-flight,
  the same process finishes clean, the same client reads everything back
  byte-exact, and the sealed segments verify. It runs in CI on every push.
- **TLS as a configured capability (#294).** Every plane's transport is a
  knob — `tls`, `plaintext`, `plaintext_on_any_interface` — with TLS the
  default and plaintext a choice the config makes you name (#436, #432); a
  plaintext plane off loopback, a plaintext admin plane promoted into a
  leased cluster, and an admin policy the transport cannot enforce are
  refused by name; a peer speaking the other transport is refused as
  cross-mode rather than as a bare handshake failure; the observability
  endpoint serves TLS, mutual when a client CA is given (#443); scenario 15
  boots a whole cluster on loopback without a certificate (#445); and the
  chart carries the knobs with `acknowledgePlaintext` as the named choice
  (#450).
- **A chart with two tiers (#287).** `deployment.mode: separated` renders a
  metadata tier and a data tier that scale apart (#390, #431), and the kind
  smoke runs its replicated pass twice, co-located and then separated
  (#434).
- **The failover recovery protocol, completed (#240).** The acknowledged
  floor survives restarts (#402); verify names records by position (#415);
  the boundary marker exists, publishes on proof and hides from consumers
  (#417, #428); every grant leaves a signed transition record the holder
  fills in (#430, #437 for the chart's key); and `vtopctl meta transitions`
  audits a range's leadership chain against the identity asked for, each
  replica's epoch vector held to it (#438 and its follow-up). The one item
  that is a design decision rather than a slice is #449.
- **The adaptive upload side (#102).** A throttle is told apart from every
  other upload failure (#433) and the upload width follows the store's
  throttles by AIMD (#441, `batching.adaptive_width`, off by default). The
  latency term stayed out on purpose: the throttle signal is unambiguous
  and the latency one is not.
- **Two directory entries for one inode are two sources (#378).** Ruled, not
  knobbed: no cursor identity survives one alias being removed safely, so
  there is no merge; a grown alias group warns again, naming what changed
  (#398).
- **Bandwidth-shaped runs (#403).** A thin pipe is a fault the harness can
  inject — the broker's appends released by a token bucket (#440) — and the
  benchmark lab shapes the upload plane through toxiproxy (#446): the proxy
  is claimed atomically, the toxics are named per run, and the shape rides
  every result view so a p95 is never read without the pipe it was
  measured through.

### What the measurements said

Both measurement issues ran on a busy laptop under Docker Desktop, not the
quiet machine they asked for; the **shapes** below are stable across cells
and the **absolute numbers** are not quotable.

- **The sweep grid (#130)**: 112 cells, zero failures. zstd:1 and zstd:3
  dominate on throughput per CPU at the same ratio band as gzip:6, which
  costs 2–4× the CPU; gzip:9 and zstd:9 buy almost no ratio; and throughput
  is flat across codecs, which points the next lever at the pipeline's
  serialisation rather than the codec. The topic-count dimension runs 1, 8,
  28 and 100 topics: the read phase is the poll window at every count (253
  to 255 ms), so topic count costs about one percent at 100 — the
  pre-#96 "N topics cost N poll waits" hypothesis is falsified. Getting
  that row took three harness fixes (#456).
- **The sustained-backpressure soak (#98)**: five minutes at 200k rec/s
  against an engine reading ≈6k. Buffers stayed bounded (the gauge counts
  open per-partition buffers, not a queue), RSS plateaued near 125 MB, the
  ledger's committed history is pruned (114 KB after 147 batches; the WAL
  is checkpointed), `commits_total ≤ verified_total` held at every sample,
  and retention loss is **counted and warned**, not silent:
  `vtop_retention_lost_records_total` recorded 27,582,996 records when the
  broker's retention outran the engine. What is missing is the alert on
  that counter (#454). 1M rec/s remains undemonstrated on this hardware for
  a lab-host reason: Docker Desktop's embedded DNS fails under that load.

### Known limitations in v0.5.0

- The gateway is **phase 1**: no consumer groups, no idempotent producers
  (InitProducerId is refused by name, so a retry after a timeout can
  duplicate), no transactions; one partition per range; a set larger than
  one native append is appended in order and a failure between appends
  leaves the prefix durable. Phase 2 is #457, phase 3 is #458.
- **The replica plane refuses an oversized frame silently** (#453): a
  follower drops an append above `DEFAULT_MAX_RECORDS` at decode and the
  leader reports a quorum that never arrives. The gateway splits around it;
  the plane should refuse by name.
- **A published high-water mark may still regress across a leader change**
  (#449): two majority-sized answer sets need share only one member, and
  nothing yet holds a promotion's published watermark to the previous one.
- **Retention loss is counted but not on a dashboard** (#454).
- **The kind smoke flakes on cluster DNS under a loaded runner** (#416):
  one-shot deadlines meeting a slow runner, passing on rerun.
- **The benchmark numbers carry the busy-laptop caveat** stated above; a
  quiet-machine run would tighten them, not change their shape.

## v0.6.0 — the gateway's second phase, and the evidence gaps the first one exposed

The theme is **a stock Kafka client can join a group, produce idempotently,
and migrate a topic with a receipt that survives restart**, without giving
up what the native plane already proved. The evidence-gap items that
landed on `main` after v0.5.0 ride this tag too.

- **Consumer groups and idempotent producers (#457).** InitProducerId mints
  an id; a retried batch appends once. A topology-elected coordinator
  (Java `String.hashCode` then Kafka's abs, by partition index, not peer
  order) covers every partition and stores commits on ranges it does not
  lead, fenced by the lease it does hold. Each gateway serves exactly the
  partition it leads and advertises the rest, so a produce or fetch for
  another is refused by name. Live-chaos scenario 21: two kcat members,
  one partition each, byte-exact reads.
- **Per-topic virtualization with verifiable receipts (#458).** `kafka.topics`
  binds each Kafka name to native storage, an external cluster, or a
  dual-write / shadow-read pair. A dual-write lands on the primary first;
  a shadow failure is `KAFKA_STORAGE_ERROR`, never an ack for a one-sided
  write. Shadow-reads compare key, timestamp, headers and value.
  Cutover translates committed offsets through a JSONL receipt that
  survives restart; `vtopctl receipt` prints it. Kafka-only catalog names
  refuse OffsetCommit rather than a process-local cursor.
- **An append the replica plane cannot frame is refused at the leader
  (#453)**, before the append, instead of a quorum that never arrives.
- **A published high-water mark never regresses across a leader change
  (#449):** a promotion's boundary is held to a watermark the range
  already published.
- **Retention loss is on the dashboard and alerts (#454).**
- **The kind suite waits on conditions rather than one-shot deadlines
  (#416)**, and a lease-read error is named rather than swallowed (#469).
- **A node that voted for the loser still records the elected leader's
  committed vote (#465)**, so hard-state cannot wedge the metadata plane.

### Known limitations in v0.6.0

- **One gateway still serves one range.** Duplicate `node_id` is refused
  even when endpoints agree. Multi-partition-per-broker is range-split —
  #473 / v0.7.0.
- **Transactions are out of scope.** InitProducerId with a transactional
  id is refused by name.
- **RemoteBridge virtualizes one log per Kafka name** and always speaks
  remote partition 0. Another partition is refused at this gateway.
- **A sequenced remote produce the client never saw acked can still
  duplicate across a gateway restart**: remote producer identity is
  process-local. In-process retries are rebased and reminted.
- **The benchmark numbers still carry the busy-laptop caveat** from
  v0.5.0; a quiet-machine run would tighten them, not change their shape.

## v0.7.0 — an engine that keeps its word across restarts, deadlines and stops

The roadmap above promised range splits for this tag; the first slice of
that landed, but most of what `main` gathered after v0.6.0 is the archive
engine's own failure modes, found by asking what happens at each edge and
fixing the answer. The theme is **the engine never claims more than it
did**: a stop, a rotation, a lost claim, a throttle or a hung call each end
in a state replay can explain.

- **A range splits at a barrier its leaseholder names (#473, slice 1).**
  `SplitRange` on the metadata plane, fenced like a sealed-segment
  registration, into children the formats already expected. One broker
  serving several Kafka partitions is not in this tag.
- **The archive engine's object-store and state-store calls have deadlines
  (#556)**, including the upload body, so a stalled endpoint cannot hold a
  batch forever. `vtopctl migrate` is not covered: its Postgres connection
  and schema statements are still unbounded.
- **A stop signal that arrives mid-cycle is honoured (#526)**, and SIGTERM
  flushes like Ctrl-C.
- **A failed batch hands its range back to the source (#552)**; recovery
  resumes from the lowest incomplete range.
- **A rotated or truncated file is read from byte zero (#558)**, and a
  restart knows which file its offset belongs to.
- **A claim generation fences an engine that lost its claim (#557).**
- **The time partition is the seal time, or event time on request (#559).**
- **An archive coverage audit, and a prune that keeps its anchor (#560).**
- **On the native S3 backend, a large object uploads as resumable
  multipart (#482)**, and the verification gap that path walked into is
  closed. The command backends (AWS CLI, s3cmd, `mc`) and LocalFS still
  hand the object over in one call, with no resume.
- **A store throttle during a command backend's read-back or verify is a
  throttle (#529)**, not a failure, on every backend.
- **Upload transports are a trait and a registry (#479, #480)**, one tuning
  shape for both paths, with the scheme policy proved at every door (#488).
- **Metadata plane:** a lease request from a skewed proposer is refused
  rather than trusted (#555); a feature level gates new command kinds so a
  rolling upgrade cannot stall the tier (#554); each range records its
  replica set and counts quorums only over it (#553).
- **Observability:** blocked retention is visible and replication health
  alerts (#561); per-group cursors sit beside the log start, with alerts
  before a group is evicted (#571).
- **Helm refuses an even replicated data tier (#562)** — chart 0.5.0.
- **Benchmarks:** a long-lived engine with its own metrics scraped, so a
  rate reads per second (#510); what an upload costs the flow beside it,
  measured (#478); a netem link that bites, with queues somebody sized
  (#477, #516).
- **Supply chain:** the November 2026 advisory wave fixed by lockfile
  bumps where a fix existed, documented ignores where none did.

### Known limitations in v0.7.0

- **One gateway still serves one range.** Range split's plane slice is in;
  serving the children as separate Kafka partitions is not.
- **The operator egress ceiling (#481) is not in this tag**; it waits on
  its competitor-goodput measurement.
- **The Kafka gateway is far slower than Apache Kafka on the same machine.**
  The first same-client comparison (#596) measured produce throughput
  about 12–14x below a 3-broker Kafka at `acks=all`, and the gateway lacks
  CreateTopics, DescribeConfigs, OffsetCommit without a metadata plane and
  zstd. Failover and crash-durability comparisons (#597, #599) are not run.
- **Transactions remain out of scope**, and the v0.6.0 RemoteBridge
  limitations still hold.

## v0.8.0 — the engine proves what it archived, and the cluster survives its own failovers

Most of what `main` gathered after v0.7.0 is the same work at two layers:
find the edge where a claim could outrun its evidence, and close it with a
test that failed first.

- **Archive engine.**
  - A range whose source has already committed past it is retired as
    SUPERSEDED, but only on positive proof of the file's identity (#567).
  - A VERIFIED row left uncommitted is settled by a later pass, not only at
    the next restart (#624).
  - A failed range from a rotated-away file is re-read from that file (#621).
  - A range whose replay decision can't be recorded holds back the VERIFIED
    ranges above it (#639).
  - `delete_after_commit` waits until a file stops being written (#619).
  - The Kafka source resumes from the ledger (#614), and a stalled partition
    is re-assigned instead of going silent (#623).
  - Committed objects can be re-read and checked with `vtopctl scrub` (#628).
  - Size-only verification is announced at startup, in `validate` and in
    recovery (#629).
- **Upload.**
  - A request body's deadline grows with its size, so a policed uplink
    commits instead of timing out (#663).
  - An operator egress ceiling (#481).
  - Each stream may choose its checksum algorithm, with
    `require_strong_verification` as a floor (#669). Automatic selection
    still needs a measured cost model
    ([plan](https://github.com/allamiro/vtop-engine/issues/669#issuecomment-6806355703)).
  - `vtopctl validate --print-effective` shows what each stream runs with
    (#670).
  - The #483 gate kept TCP as the only egress path (#475 is closed).
- **Manifests (#671, release A).** Readers check the version first and
  verify `0.4` over the stored document. Writers still write `0.3`.
- **Cluster plane.**
  - A follower files caught-up records under the epoch that wrote them (#640).
  - A returning deposed leader is reconciled at session start (#641).
  - A fence holds the meta lock through its outcome (#660).
  - A snapshot never holds a record it can't read back (#657).
  - Data nodes report their release, and a feature level is finalized only
    when every node can run it (#634).
  - The promotion crash sweep runs with no known issue open.
- **Measured.**
  - Failover under load against Apache Kafka (#597, partly).
  - The Kafka comparison's charts are regenerated on CI with no drift (#600).

**Upgrading from v0.7.0.** Downgrade is not supported.

- **Upgrade every engine and data node first, then raise the feature level**
  with `vtopctl node-versions` and `vtopctl enable-features`. Level 7
  turns node version reports on and is judged by the metadata tier alone;
  every level above it is finalized only when every node reports it can run
  it (#634).
- **One-way changes:**
  - Once a SUPERSEDED row is written, the state store carries schema marker
    3 and v0.7.0 refuses it (#567).
  - An older binary refuses to start while a kept dispute is pending (#635).
  - Fencing journal and sidecar rewrites stage through `<file>.rewrite` and
    a rename (#640).
- **Older engines silently ignore new keys:**
  - `upload.request_min_bytes_per_second` (#663);
  - `upload.max_egress_bytes_per_second` (#481);
  - a stream's `checksum` block (#669).

  Upgrade every engine before relying on them, and keep the global checksum
  algorithm strong during a rolling upgrade.
- **Known open:**
  - #675: a Kafka stall-recovery test failed once in CI.
  - #626: replay object keys.
  - #664: the verification class of recovered commits.
  - #668: resuming a failed multipart upload.
  - #671 release B.

## v0.9.0 — bug fixes: deletes that wait for proof, Kafka partitions that are never left unread, portable builds

A bug-fix release: only issues labelled `bug`, and the PRs that fix them. Features wait for v0.10.0.

- **File source: `delete_after_commit` deletes only on proof (#619, #689).**
  - On Linux the engine takes a write lease before moving a file aside, so a file that any process still holds open is kept. The lease is trusted only on local filesystems.
  - Identity goes through `continuity::proves`.
  - A change of mtime or ctime keeps the file.
  - Symlinks are never deleted, and a failed rename keeps the file.
  - A file a crash left under its hidden name is archived, then deleted.
  - Every decision is logged and counted in `vtop_file_delete_decisions_total{outcome}`.
- **Kafka source: every partition-metadata condition handled (#675, #687).**
  - A topic listed with no partitions is asked again next pass, not cached.
  - A failed lookup serves the last known list.
  - A topic that grows is noticed every cycle.
  - A deleted topic no longer stalls the others.
  - A recreated or truncated topic is reported.
  - All of these are counted in `vtop_kafka_partition_events_total{event}`.
- **Recovery counts by the stored verification class (#664, #691).** A VERIFIED row records whether it was verified strongly or by size only. Recovery and the settle pass count from that record, in `vtop_recovery_rechecks_total`. Engines and `vtopctl migrate` refuse a state-store schema newer than they support.
- **Replays reuse the object already archived (#626, partly, #688).** Object keys are content-addressed within a source unit's range. A replay of the same bytes reuses the stored object, and the engine never overwrites one that does not verify. Decisions are counted in `vtop_object_key_decisions_total{decision}`.
- **Portable builds and binaries (#677, #679).**
  - OpenSSL is compiled in.
  - Cyrus SASL is only needed for the opt-in `kafka-gssapi` feature.
  - macOS binaries target macOS 11 and load only system libraries; the release checks this.
- **Docs.**
  - A documentation site at https://allamiro.github.io/vtop-engine/ (#692).
  - A README with charts drawn from committed measurements (#690).
  - Native prerequisites for Debian/Ubuntu, RHEL/AlmaLinux/Rocky 8–10, Fedora and macOS (#678).
  - CITATION.cff (#686).
  - Issue forms and a PR template (#682).

**Upgrading from v0.8.0.** Downgrade is not supported.

- **`delete_after_commit` keeps files it can't prove are closed.** That covers macOS, NFS or FUSE, another user's file, and any container without `CAP_LEASE`. **The shipped Helm chart runs as uid 10001 with all capabilities dropped, so with `delete_after_commit` it now keeps files**: watch disk use, and the `vtop_file_delete_decisions_total{outcome}` counter. `delete_without_open_check: true` restores deletion where no lease is possible. It brings back the two windows a writer can lose lines in, and the engine warns about it at startup and in `vtopctl validate`.
- **PostgreSQL: run `vtopctl migrate` before starting v0.9.0 engines.** It adds the nullable `verification_class` column. The schema marker stays 3, so v0.8.0 engines keep working against the migrated database. **Restart any v0.8.0 engine that was running during the migration**: until its connections are replaced, its whole-row reads (startup recovery and the settle pass) fail. SQLite migrates on connect and now records `PRAGMA user_version = 1`.
- **Kafka with `auto.offset.reset: latest`:** a partition or topic that appears while the engine runs is now read from the group's commit, or else its beginning. Before, it could start at the end and skip what was written before the engine noticed it.
- **Kerberos (SASL GSSAPI) for the Kafka source is no longer in the default build.** The release binaries and image don't carry it. If you use `sasl_mechanism: GSSAPI`, build with `--features kafka-gssapi` (it needs Cyrus SASL). PLAIN, SCRAM and OAUTHBEARER are unchanged.
- **Release binaries need no extra libraries.** v0.8.0's macOS binaries needed Homebrew `openssl@3` and `cyrus-sasl`; these don't.
- **New key older engines silently ignore:** `sources.file.delete_without_open_check`. An older engine ignores it and deletes as v0.8.0 did, so upgrade every engine before relying on the new delete rules.
- **Object keys:** new objects get content-addressed keys, and objects archived under the older random keys still recover, scrub and audit as before. The command backends (`awscli`, `s3cmd`, `minio`) and `checksum.algorithm: none` keep per-attempt keys.

**Known open, moved to v0.10.0:**
- #626: a replay over a source that grew still writes a second object.
- #619: narrow residuals, listed on the issue.
- #671 release B: the manifest 0.4 writer and receipts.
- #683: OpenTelemetry export.
- #636: the unproven-range override.
- #684: the Object Lock profile.
- #685: MAC key rotation.
- #694: the audit trail.
- #668: multipart resume.

## v0.10.0 — an archive that can be audited: receipts, Object Lock, key rotation, an audit trail, and replays that land on the object already archived

v0.9.0 was bug-only; this release carries the features it held back and the remainders of its two largest bugs, #626 and #619. VTOP is still a prototype: the bar for calling it more is #714.

- **Evidence in the archive.**
  - A manifest `0.4` writer, opt-in through `manifest.write_version`, carrying a `verification_plan` (#671, #698). Readers of v0.8.0 and later verify it.
  - Verification receipts: a signed `<batch_id>.receipt.json` beside each manifest, recording how the store checked the object, checked by `vtopctl scrub` (#671, #711). `scrub --check-retention` reads each receipt's Object Lock retention too (#710, #749).
  - MAC key rotation through a key id and a keyring, `manifest.mac` (#685, #703).
  - An S3 Object Lock profile: every object and manifest written under retention, and the retention read back before a batch may be VERIFIED (#684, #708).
- **Upload.**
  - A failed multipart part no longer discards the parts that completed; the replay resumes the session and sends only the missing parts (#668, #702).
  - BLAKE3 and no-checksum writes send a whole-object SHA-256 header, not the SDK's CRC32 trailer, which Garage and Zenko CloudServer refuse (#778, #788).
  - A store that does not implement Object Lock or object versions is refused at startup when the configuration needs one (#722, #770).
- **Archive engine.**
  - A replay resolves to the object already archived: in a later hour (#626, #755), over a file or spool that grew (#793), and over a Kafka partition that grew (#796).
  - A range that recovery holds is no longer passed by the running pipeline, so it is archived before anything above it commits (#782, #785).
  - File source, `delete_after_commit`: the ledger records the read's ctime, so a rewrite that sets the mtime back is seen (#619, #713); an unchecked delete is counted as its own outcome, a changed link count has its own, and late opens are tested (#619, #753); a macOS CI job runs the delete tests (#619, #712).
- **Operating it.**
  - An attributable audit record for every command that changes engine or cluster state (#694, #705).
  - OpenTelemetry traces, OTLP metrics and log correlation, built in and idle until configured (#683, #693).
  - The Kafka gateway answers an OffsetCommit it cannot keep with `INVALID_REQUEST` and counts what it refuses (#596, #754).
  - Time spent in each phase of the produce path, and whether group commit is on, are exported; no behaviour change (#752, #779).
- **Cluster plane.**
  - A range with no provable lineage says why it refuses, and `vtopctl node promote-unproven` is an explicit, audited, single-use last resort, at feature level 8 (#636, #656).
  - A candidate serves once a write quorum of replica streams is up, not every stream, so a failover with one peer down no longer waits ten seconds (#750, #756).
  - A replica that catches up shows its leader's last mark over the records that arrived after it (#787, #790).
- **Documentation and measurement.**
  - SECURITY.md, with a disclosure policy and response times (#716, #760).
  - A data-safety register and a check that keeps it complete (#715, #759).
  - A compatibility and upgrade policy for 1.0, and the inventory of every format (#743, #768).
  - Benchmark results record their disk, and every Kafka chart shares one footer and colour registry (#784); the chart job runs every chart test (#745).
  - Chaos scenario: two replicated Kafka partitions led from different hosts, one idempotent producer across both (#765).
  - CI: a MinIO job runs the live S3 tests (#707); k8s-smoke waits for each port-forward (#786, #789).
  - Intermittent test failures fixed at their cause (#791, #794; #792, #797); the third, #787, was a replication bug and is listed under the cluster plane (#790).

**Upgrading from v0.9.0.** Downgrade is not supported.

- **Order.**
  1. **PostgreSQL: run `vtopctl migrate` from this release, with the migration identity, before starting v0.10.0 engines.** It adds the nullable `sealed_at` column (#626) and the append-only `audit_events` table (#694). Engines of this release refuse a schema without them, naming the missing piece. The runtime and maintenance roles need `SELECT, INSERT` on `audit_events` and `USAGE` on `audit_events_seq_seq` (POSTGRES_DEPLOYMENT.md). The schema marker stays 3, and v0.9.0 engines keep running on the migrated schema with no restart: they never name the new column or table. SQLite adds both on open, and `PRAGMA user_version` stays 1.
  2. **Upgrade every engine, metadata voter and data node.**
  3. **Then raise the cluster feature level to 8**, only if you want `vtopctl node promote-unproven` (#636): `vtopctl meta node-versions --level 8`, then `vtopctl meta enable-features --level 8`. The raise is refused, naming each node, until every node reports it can run level 8 (#634).
  4. **Then turn on the new settings below**, once every engine, `vtopctl` and auditor that reads the archive runs a release that understands them.
- **One-way changes.** Installing the binary takes none of them. Only an operator action does:
  - **Raising the feature level to 8 (#656)** is permanent; there is no lowering. A v0.9.0 metadata voter supports levels up to 7 and refuses a raise above it ("newer than this release supports"). Level 8 adds a metadata command kind (39, the promotion attestation), a key category (22), a record value tag (25), a promotion outcome tag (4) and a refusal tag (5), none of which is written below level 8. A v0.9.0 voter that met them would stop rather than guess: it reads the first four as a newer format and the refusal tag as corrupt.
  - **`manifest.write_version: "0.4"` (#698).** A reader before v0.8.0 re-encodes a `0.4` manifest without the fields it does not know, so the self-hash and MAC fail: it reports the manifest as tampered, and recovery replays the batch (duplicates, not loss). Set `"0.3"` again to go back; `0.4` manifests already written stay readable by v0.8.0 and later.
  - **`manifest.mac` (#703).** v0.8.0 and v0.9.0 hold one key and ignore the id: they pass a manifest their key signed and report the rest as unauthenticated, so an engine on them replays those batches. Every reader must run this release before the active key changes.
  - **`upload.object_lock` (#708)** with `mode: compliance`: nobody, the account root included, can remove an object before its date. Objects from failed attempts are locked too.
  - **No schema marker bump and no refusal to start in an older binary** comes from this release's ledger changes: PostgreSQL stays at marker 3 and SQLite at `user_version` 1. A v0.9.0 engine writes NULL `sealed_at` and reads prune digests that carry it. Only N-1 may share a ledger with this release (#743).
- **Older engines silently ignore these config keys.** Upgrade every engine before relying on them:
  - `manifest.write_version`: harmless. An older engine keeps writing `0.3`, the safe direction (#698).
  - `manifest.verification_receipts`: harmless. An older engine writes no receipts, and the scrub reports the rest `missing`, a finding only under `--require-receipts` (#711).
  - `manifest.mac`: **not harmless in a mixed fleet.** An older engine keeps signing with `manifest_mac_key_env` and no id, and cannot verify manifests signed with a new key. Rotation is complete only when none remains. It also needs `write_version: "0.4"`, or this release refuses the file (#703).
  - `upload.object_lock`: **not harmless.** An older engine writes unlocked objects and nothing at the object says so. Keep a bucket default retention as the floor, drain older engines first, and run `vtopctl scrub --check-retention` afterwards to find any unlocked object (#708).
  - `upload.multipart_part_attempts`: harmless. An older engine keeps the SDK's retries only (#702). An older engine that finds a session this release kept refuses it, fails that attempt and aborts the session; its replay uploads afresh: one wasted attempt, no data at risk.
  - The audit trail and OpenTelemetry are driven by `VTOP_AUDIT_LOG` and `OTEL_*` environment variables, not by `config.yaml` keys. An older engine ignores them: harmless, but it writes no audit records and exports no spans, so a mixed fleet's trail is only as complete as its least-upgraded node.
  - Unknown keys **inside** `manifest.mac` and `upload.object_lock` are refused by this release, unlike the rest of the engine config.
- **Behaviour changes to check before upgrading.**
  - `vtopctl prune-ledger`, `replay` and `migrate` now fail when their audit record cannot be written (a full disk, a missing grant, an unwritable `VTOP_AUDIT_LOG`). With a manifest MAC key configured they also need it in their environment (#705).
  - `upload.require_object_versioning: true` against a literal bucket without versioning, or on a backend that cannot address object versions, now refuses to start instead of failing every batch (#770).
  - A delete under `delete_without_open_check` with no lease is counted `deleted_unchecked`, no longer `deleted`; a dashboard that sums `deleted` must add it. A hard-link keep that was `metadata_changed` is now `links_changed` (#753).
  - Rows written before this release carry no ctime, so a file archived before the upgrade is re-armed on its mtime alone until its quiet period ends (#713). Rows without a seal instant keep the old behaviour: a replay of one in a later hour may still write a second object, once (#755).
  - Every command's stderr gains one INFO line saying OpenTelemetry is on or off, and `vtopctl validate --print-effective` gains an `opentelemetry:` block (#693).
  - On a node with no metadata plane, a Kafka client's OffsetCommit now gets code 42 where it got 43. Both are non-retriable; a consumer with auto-commit logs the failure and keeps reading (#754).
  - `vtopctl scrub --check-retention` on an archive with receipts can now exit non-zero for a receipt written without a lock (#749).
  - BLAKE3 and no-checksum uploads read the local file once more to compute the SHA-256 header. A store that still refuses it can be told `AWS_REQUEST_CHECKSUM_CALCULATION=when_required` (#788).
- **Planned.** `0.4` becomes the default manifest writer at v0.12.0, announced here and in the v0.11.0 notes; `write_version: "0.3"` stays accepted through 1.x with a deprecation warning ([compatibility policy](reference/compatibility.md), #743).
- **Known open:**
  - #798, #799: two intermittent test failures (an OpenTelemetry message test, a produce-phase timing test on a slow runner). Both moved to v0.11.0.
  - #709: a reused object whose Object Lock ended, or that was stored unlocked, fails every replay of the same bytes until the operator extends its retention or deletes that version.
  - #773, #774: #626 follow-ups (adopting an earlier attempt's object on backends that cannot report absence; reporting failed attempts' objects no committed row names).
  - #706: the actor of a cluster command is in the admin endpoint's record only, not in the replicated log.
  - #752, #751: group commit is measured, not yet wired into the data node, and a Kafka client cannot yet follow a failover through a candidate node.
  - #743: the compatibility policy is written; the format registry and the tested downgrade matrix are not complete.
  - #733: key and state-store files readable by other local users are not yet refused.
  - #714: the bar for calling VTOP production-ready. VTOP remains a prototype.

### v0.10.0 in detail

The long form of what the list above names: how each piece works, its limits, and what an operator does about them.

- **[#668](https://github.com/allamiro/vtop-engine/issues/668)** — a failed
  multipart part no longer discards the parts that completed. The failed part
  alone is retried, up to the new `upload.multipart_part_attempts` (default 3),
  with backoff; a batch that still fails keeps its multipart session, and the
  replay of the same bytes resumes it and sends only the missing parts. A
  running engine sweeps abandoned sessions periodically, not only at startup.
  New metrics: `vtop_multipart_parts_total{result}`,
  `vtop_multipart_sessions_total{outcome}`, `vtop_multipart_bytes_reused_total`.
  `vtopctl tier copy` shares the code, so it gets the per-part retries too.
- **Upgrade note (#668):** an older engine ignores
  `upload.multipart_part_attempts` and keeps its behaviour (the SDK's retries
  only). Session files keep schema 1. An older engine that finds a session
  the new one kept refuses it (it still compares the local file's name), fails
  that attempt and aborts the session, and its replay uploads the object
  afresh: one wasted attempt, no data at risk. Incomplete uploads
  kept for a replay are billed storage until resumed or swept: add the
  `AbortIncompleteMultipartUpload` lifecycle rule in PRODUCTION_HA §7.6.
  Downgrade remains unsupported.
- **[#782](https://github.com/allamiro/vtop-engine/issues/782)** — a range
  recovery holds because its replay decision could not be recorded, or
  because a newer release wrote it, is no longer passed by the running
  pipeline: recovery applies every rewind above it in its source unit at the
  held start, so the held range is read again with the ranges above it and
  archived before anything above it commits. The ranges above it are
  archived twice. New metrics: `vtop_recovery_held_total{reason}`,
  `vtop_recovery_rewinds_lowered_total`. No format or ledger change.

**The audit trail (#694).** Every operator command that changes engine or cluster
state writes one versioned, attributable record (`audit_version: 1`): who
(the local uid and host, or the admin endpoint's certificate identity), what,
on what, with which parameters (an allowlist, redacted), and how it ended,
failures and refusals included. Records go to the `vtop::audit` log target,
which `RUST_LOG` cannot silence, to the JSONL file `VTOP_AUDIT_LOG` names,
and, for `replay`, `prune-ledger` and `migrate`, to a new append-only,
hash-chained `audit_events` table, keyed with the manifest MAC key when one
is configured. Those three commands write an `attempt` record first and are
refused when it cannot be written. The admin endpoint records every refusal
and each operator command with the caller's identity, and every metadata
replica records the entry it applied with its log index. `vtopctl audit
list` reads the table or a file; `vtopctl audit verify` checks the chain.
New metrics: `vtop_audit_events_total{action,outcome}` and
`vtop_audit_write_failures_total{sink}`. See
[operate/auditing.md](operate/auditing.md). Upgrade notes and limitations:

- **PostgreSQL: run `vtopctl migrate` and grant the new table before
  starting engines of this release.** They refuse a schema without
  `audit_events`, naming it. The runtime and maintenance roles need `SELECT,
  INSERT` on it and `USAGE` on `audit_events_seq_seq`
  ([POSTGRES_DEPLOYMENT.md](POSTGRES_DEPLOYMENT.md)). An older release on a
  migrated database ignores the table. SQLite creates it on open.
- **With a manifest MAC key configured, `prune-ledger`, `replay` and
  `migrate` need it** (they key their audit rows with it), so a migration
  job or a prune cron needs the engine's key environment; they stop naming
  the variable when it is missing. `vtopctl audit list` does not.
- **A destructive ledger command now fails when its audit record cannot be
  written** (a full disk, a missing grant, an unwritable `VTOP_AUDIT_LOG`).
  That is the intended cost of "fail rather than run unrecorded"; there is
  no break-glass switch.
- **The actor is in the edge record only.** Each replica's applied record
  carries the request id and log index; the requester's identity is in the
  admin endpoint's record of the same request id. Making the actor durable
  in the replicated log is a separate format change.
- **A mixed fleet's trail is only as complete as its least-upgraded node**:
  older engines and nodes write no audit records.
- **`vtopctl meta`, `node` and `tier` now log** to stderr at WARN (audit
  records always), where they logged nothing before.

**A replay resolves to the object already archived (#626, remainder).**
v0.9.0 made a replay of the same bytes reuse the stored object. A replay in a
later hour still named another key, because the time partition came from the
instant the replay was sealed. Each ledger row now records the instant its
window was sealed (`sealed_at`), and a window that covers exactly a range an
earlier attempt sealed and handed back is sealed at that instant again, from
memory while the engine runs and from the row after a restart. It is filed
under the same hour and names the same key, so the object, or a multipart
session the failed upload kept (#668), is reused. What each such replay came
to is counted in `vtop_replay_rebuilds_total{result}` (`exact`,
`bytes_differ`, `fallback`, `refused`, `too_large`, `dropped_at_stop`) and
logged (`replay_rebuilt`, `replay_bytes_differ`, `replay_key_fallback`,
`replay_bound_refused`, `replay_bound_too_large`, `replay_window_dropped`). Upgrade
notes:

- **PostgreSQL: run `vtopctl migrate` before starting engines of this
  release.** It adds the nullable `sealed_at` column; engines of this
  release refuse a schema without it, naming it. The schema marker stays 3.
- **SQLite adds the column when an engine of this release opens the file;**
  the schema version stays 1, so this is no one-way step.
- **A v0.9.0 engine ignores `sealed_at` and writes NULL**, on either backend,
  and reads prune digests whose rows carry it. Only N-1 may share a ledger
  with this release.
- **Rows written before this release** carry no seal instant. A replay of one
  of them is filed under the hour it is replayed in, as before, so it may
  still write a second object once.
- **A replay over a file, spool or Kafka partition that grew is rebuilt as
  first cut.** Its
  re-read stops at the failed window's recorded end, the window is sealed
  there (not by a threshold, its age or a forced flush), and the bytes after
  it are the next window. A range over 4x the current batching limits is not
  bounded (`too_large`); one whose re-read cannot stop at its end is read as
  before (`refused`); a stop inside a rebuild drops the partial window, which
  the next start reads again (`dropped_at_stop`). The new trait method
  `SourceAdapter::bound_replays` defaults to bounding nothing.
- **Not changed:** a range whose row a power loss rolled back has nothing to
  rebuild from, and a Kafka range whose records retention or compaction
  removed is read on from where the log starts (`refused`).

**Kafka gateway: an OffsetCommit it cannot keep says so (#596).** A node
without a metadata plane (a static leader or a standalone node) has no
durable offset store and still refuses OffsetCommit, but now answers
`INVALID_REQUEST` (42) instead of `UNSUPPORTED_FOR_MESSAGE_FORMAT` (43).
OffsetCommit carries no error message, so a client shows only the code's
own text: 43's sent the first Kafka comparison looking at record versions,
and 42's ends "See the broker logs for more details", where the gateway's
WARN now says what happened, that produce and fetch are unaffected, and to
run a leased leader on a metadata plane or set `enable.auto.commit=false`.
A request for an api the gateway does not serve (CreateTopics,
DescribeConfigs and four other admin keys) is logged by name with the
operator path (`vtopctl meta create-topic`), at most at each power of two
per key. Both are counted in a new node metric,
`vtop_kafka_requests_refused_total{api,reason}`, on every node that runs
a gateway. A consumer with auto-commit on logs the failed commit and keeps
reading; an explicit commit fails, as it did with 43. Live-chaos scenario
19 asserts the refusal for a librdkafka group consumer that reads every
record and exits cleanly, and scenario 21 runs two such consumers under it.
Other refusals (a metadata plane that predates head cursors, a version
outside a served range) are not counted yet.

**Kafka gateway: gzip and zstd produce batches are served (#596).** A
producer with `compression.type=gzip` or `zstd` was refused with
`UNSUPPORTED_COMPRESSION_TYPE`; the gateway now decompresses the batch and
stores its records as ordinary native records, so Fetch serves them as an
uncompressed batch (codec bits 0, CRC recomputed, the producer's create
times kept). The CRC is checked over the compressed bytes before the
decoder sees any of them, and the record count stays binding over the
decompressed records. The compressed batches of one produce request, across all
its partition entries, may expand to 16 MiB in total, the most an
uncompressed field can carry: past that the partition is refused whole with
`MESSAGE_TOO_LARGE`, a stream that does not
decompress is `CORRUPT_MESSAGE`, and snappy, lz4 and codec ids Kafka does not
define stay `UNSUPPORTED_COMPRESSION_TYPE` with the codecs to use instead. Every
compressed field is decompressed off the async workers, and a zstd frame
that asks for a window wider than 16 MiB is refused before it is allocated
(`CORRUPT_MESSAGE`; producers at zstd levels 20 to 22 can ask for one). The cost is
stated, not hidden: the native log stores and Fetch serves the uncompressed
bytes where Kafka keeps the producer's compressed ones. No stored format
and no advertised API version changes.
librdkafka clients (kcat, and the libraries built on it) compress zstd
against the gateway but send gzip, snappy and lz4 uncompressed: librdkafka
2.8.0 logs "Broker does not support compression type gzip: not compressing
batch", because its feature check wants protocol versions below the
gateway's Produce v3 floor. Those batches are stored as sent (live-chaos
scenario 26). The gateway's unit tests decode gzip and zstd batches the
pinned Java producer wrote (`scripts/gen-kafka-fixtures.sh`).

**Manifest format evolution (#671).** v0.8.0's readers check a
manifest's `version` first, read `0.1`-`0.4`, verify `0.4` over the stored
document so fields they do not know stay authenticated, and report anything
newer as newer rather than as tampered: recovery leaves such a batch VERIFIED
and pending, and `vtopctl scrub` reports `unsupported_version`. Both act on
that only for the row's pinned manifest version carrying the ledger's
self-hash; anything else is unauthenticated, as before.

Release B (v0.10.0) adds the `0.4` writer behind an opt-in setting:
`manifest.write_version: "0.4"` in a new top-level `manifest:` section
(default `"0.3"`). A `0.4` manifest carries `verification_plan` (the
configured verification method and `require_strong`), is hashed and MAC'd
over the canonical form v0.8.0 verifies, and still says
`verification_status: not_verified`, which v0.8.0 requires. With the setting
off, manifests are byte for byte what v0.8.0 writes. Startup logs the version
written and why, `vtopctl validate --print-effective` shows
`manifest.write_version`, and `vtop_manifests_written_total{tenant,version}`
counts manifests by version. Verification receipts (below) complete release
B. Known limitations:

- **Every reader must run v0.8.0 or later before `0.4` is enabled.** That
  means every engine sharing the ledger, every `vtopctl scrub` and
  `verify-manifest`, and every downstream consumer or auditor of the archive.
  The engine cannot check this: archive engines do not report their release
  the way data nodes do (#634), so the setting is the operator's
  acknowledgement.
- **v0.7.0 and earlier report a `0.4` manifest as tampered.** They re-encode
  it without the fields they do not know, so the self-hash (and MAC) fail:
  `verify-manifest` reports a failed self-hash and authentication, the scrub
  reports it, and recovery replays the batch (duplicates, not loss). This was
  checked with the released v0.7.0 and v0.8.0 `vtopctl verify-manifest`
  against a `0.4` archive written by release B: v0.8.0 passes it, v0.7.0
  fails it.
- **Older engines ignore the `manifest:` section.** An engine before release
  B keeps writing `0.3` whatever the key says, which is the safe direction:
  setting it on a fleet that is not yet upgraded changes nothing there. A typo
  inside the section is ignored too, and leaves `0.3`.
- **Going back.** Set `"0.3"` again. `0.4` manifests already written stay
  readable by v0.8.0 and later. Downgrading the binary stays unsupported.
- **A pending newer-release range is still re-read.** An engine older than a
  batch's writer leaves its VERIFIED row alone, but its next read of that
  source starts at the committed point, below that range, and archives those
  bytes again: a duplicate, not a gap.
- **Without object versions, a genuine newer manifest is replayed.** A
  row with no pinned manifest version cannot prove its manifest is the
  writer's, so an older engine treats it as unauthenticated and replays it
  (duplicates), as before #671.
- **`scripts/upgrade-compat.sh` does not cover manifests; `manifest-compat`
  does.** Old writers are covered by the committed fixtures in
  `crates/vtop-core/tests/fixtures/manifests/` (v0.7.0 and v0.8.0 output, and
  the first `0.4` manifests and receipts release B wrote). Old readers are
  covered by the `manifest` cells of the compatibility matrix
  (`.github/workflows/compat.yml`, running `scripts/manifest-compat.sh`, #743):
  HEAD writes a signed `0.4` archive with receipts, the published v0.8.0 and
  later `vtopctl` (checked against each release's `SHA256SUMS` and Sigstore
  bundle) must pass `verify-manifest` on it and accept the config in
  `validate`, and v0.7.0 must report the self-hash failure. Pull requests run
  the newest release and the two sides of the cutoff (v0.7.0 and v0.8.0);
  the nightly run covers every release. The `ledger-sqlite` cell runs
  `scripts/ledger-compat.sh` on the newest release.

**Verification receipts (#671 release B).** With
`manifest.verification_receipts: true` the engine writes
`<batch_id>.receipt.json` beside each manifest once the batch is VERIFIED:
the class the ledger recorded (#664) and the method the store actually ran
(`store_checksum`, or `read_back` for a multipart object on native S3, or
`size_only`), bound to the manifest's self-hash and signed like a `0.4`
manifest, naming its key (#685). It is evidence, not part of the commit: a
receipt that cannot be written is a rate-limited WARN and
`vtop_verification_receipts_total{result="failed"}`, and the batch commits.
Recovery writes the receipt of a VERIFIED batch that has none (`origin:
recovery`), never over an existing one. `vtopctl scrub` checks receipts when
the config writes them or with `--require-receipts`, and reports `missing`,
`invalid`, `unauthenticated` and `mismatched` (another batch, digest,
version, object or class than the ledger's) in
`vtop_scrub_receipts_total{result}`. The procedure is
[Verification receipts](operate/verification-receipts.md). Upgrade notes and
known limitations:

- **Off by default; no reader upgrade needed.** A reader that does not know
  about receipts never fetches one. A consumer that **lists** the archive's
  prefix sees one extra `.receipt.json` object per batch: check such
  consumers before turning it on.
- **Older engines ignore the key** and write no receipts, so in a mixed fleet
  only upgraded engines write them; the scrub reports the rest `missing`,
  which is a finding only with `--require-receipts`. Turn that flag on once
  every engine writes receipts and the scrubbed archive was written with them.
- **No backfill.** A batch committed before receipts were enabled, or whose
  receipt could not be written, keeps none: a later re-read would be a
  different statement. Recovery writes one only for a batch still VERIFIED.
- **Object Lock.** A receipt is written and its retention read back like a
  manifest's, and recovery never adds a second version beside one.
  When receipts are checked, `vtopctl scrub --check-retention` reads each
  existing receipt's retention again, at its current key (#710), counted
  apart from the batch's in `vtop_scrub_receipt_retention_total{result}`: no
  retention and another mode are findings, an ended retention is not, and a
  missing receipt is not a retention finding.
- **A scheduled `scrub --check-retention` can now fail on receipts.** On an
  archive that has receipts, a receipt written before `upload.object_lock`
  was set, one the engine's read-back found unlocked (it logged
  `verification_receipt_failed`), or one whose lock was removed carries no
  lock and is a finding: the run exits non-zero and
  `vtop_scrub_last_finding_timestamp_seconds` moves, as for an unlocked
  object. Each read is one more request per receipt.
- **Going back.** Set `verification_receipts: false`. Receipts already written
  stay readable; drop `--require-receipts` from scheduled scrubs.

**Manifest MAC key rotation (#685).** A keyring, `manifest.mac`, holds
several keys by id: `active` signs, every key in `keys` verifies the manifests
that name it, the one marked `legacy` verifies manifests with no id, and
`retired` tombstones a withdrawn key. A `0.4` manifest records its signing key
in `manifest.mac_key_id`, covered by its hash and MAC, and a reader verifies
it with that key, never by trying the others. A manifest naming a key the
reader does not hold, or a retired one, is unauthenticated (not corrupt) and
the message names the key; recovery replays it and the scrub reports it.
`manifest_mac_key_env` stays as one key that writes no id. Startup logs the
keyring by id, `validate --print-effective` shows ids and source kinds, and
`vtop_manifest_authentications_total{key_id,result}` and the scrub's
`vtop_scrub_manifest_keys_total{key_id}` count by configured id. The
procedure is [docs/operate/manifest-key-rotation.md](operate/manifest-key-rotation.md).
Known limitations:

- **Every reader must run the keyring release before the active key
  changes.** v0.8.0 and earlier hold one key and ignore the id: they pass a
  manifest their key signed and report the rest as unauthenticated (checked
  with the released v0.8.0 `vtopctl verify-manifest`: it passed a manifest
  signed by its key under id `q3` and failed one signed by `q4`). An engine
  on such a release replays those batches. The engine cannot check this.
- **A keyring needs `manifest.write_version: "0.4"`,** refused at config load
  otherwise, so the `0.4` reader rule (every reader on v0.8.0 or later)
  applies first.
- **Older engines ignore `manifest.mac`.** One that still has
  `manifest_mac_key_env` keeps signing with that key and no id (verified on
  keyring engines through the `legacy` key) and cannot verify new-key
  manifests. Rotation is complete only when none remains.
- **Unknown keys inside `manifest.mac` are refused,** unlike the rest of the
  engine config, so a misspelt `retired` cannot leave a withdrawn key
  working. A later release's new key there will be refused by this one.
- **Manifests are never re-signed.** A retired (tombstoned) key's manifests
  fail on purpose; re-archiving that data is a separate decision.
- **Key files are permission-checked** since v0.10.2 (#733), as are
  `engine.state_store` files: see
  [Secret files and their permissions](operate/secrets.md).

**The S3 Object Lock profile (#684).** `upload.object_lock` (`mode`,
`retain_days`, `legal_hold`) makes the `s3_native` backend write every object,
manifest and multipart upload under an S3 Object Lock retention. The engine
refuses a bucket without Object Lock (at startup for a literal bucket, at the
first batch for each bucket a template names), and before a batch may be
VERIFIED it reads the retention of the exact versions it wrote and compares it
with what it asked for: a missing, shorter, other-mode or hold-less lock fails
the batch, which is replayed. `vtop_object_lock_checks_total{tenant,result}`
counts the checks, `vtop_object_lock_mode{tenant,mode}` shows the mode, and
`vtopctl scrub --check-retention` reports locked, elapsed, missing and
mode_mismatch. The deployment profile is
[OBJECT_LOCK_DEPLOYMENT.md](OBJECT_LOCK_DEPLOYMENT.md). Known limitations:

- **Older engines ignore `upload.object_lock` and write unlocked objects.**
  Nothing at the object says so. Keep a bucket default retention as the
  floor, drain engines before v0.10.0 before relying on the setting, and run
  `scrub --check-retention` afterwards to find any unlocked object.
- **Unknown keys inside `upload.object_lock` are refused,** like
  `manifest.mac`, so a later release's new key there is refused by this one.
- **Upgrade note (#709, v0.10.2): a replay no longer reuses an object that is
  not locked as configured.** Under the profile, a replay that resolves to an
  object already archived under its derived key (#626) whose lock has ended,
  that was stored unlocked (for example before the profile was enabled), that
  is in the other mode, or that lacks the configured legal hold, writes the
  batch as a fresh locked object under its per-attempt key and commits it,
  where #684 failed that range on every replay until an operator extended the
  old object's retention or deleted it. The old object is left untouched, so
  each such range costs one extra object; the four cases are counted as
  `fallback_lock_elapsed`, `fallback_unlocked`, `fallback_lock_mode` and
  `fallback_hold_missing` in `vtop_object_key_decisions_total`, and logged
  as a WARN. A mode mismatch falls back in both directions, a stronger
  compliance lock included, because the committed object must be under the
  configured mode. A retention the store cannot report still fails the
  batch, so an outage does not multiply objects. The engine remembers the
  fresh key per range for the process and reuses it on the next replay, and
  when the store does not keep the lock it writes nothing for five minutes
  (`lock_withheld`), so the extra objects are one per range per window, not
  one per replay; a restart forgets it. An engine without #709 in a
  mixed fleet still stalls on such a range until it is upgraded.
- **Objects from failed attempts are locked too,** and under `compliance`
  nobody can remove them before the date: storage cost, said at startup.
- **`vtopctl tier copy` locks cold-tier copies** under the block and reads
  both retentions back before it proposes the evidence; it used to refuse
  the block.
- **Proven against MinIO only** (RELEASE.2025-09-07, the lab's build). AWS S3
  behaviour is taken from its documentation (the integrity header a locked
  write needs, the permissions a HEAD needs to return the lock headers), not
  measured.

**File source: the read's ctime is recorded in the ledger (#619).** A file
marker now carries `ctime`, the file's ctime from the same fstat as its
`mtime`, after the read. `delete_after_commit` deletes a file only while it
still has that ctime: at the covering commit, and when a restart re-arms the
delete (`CommittedCursor::observed_ctime`). Before, a same-length rewrite
between a file's first page and the page below the archived end that also
set the mtime back agreed with everything the ledger recorded, so after a
restart, or between a batch's read and its commit, it was deleted unread. Now
it is kept, with a `metadata_changed` warning. The field is ledger only: no
DDL on either backend, so `vtopctl migrate` has nothing to apply, and the
manifest never carries it, so manifests stay byte for byte what released
readers verify (ARCHITECTURE.md, "Ledger format note: ctime").

- **Upgrading: rows written before v0.10.0 have no ctime, and arm the delete
  as before.** After the upgrade, a file archived before it is re-armed on the
  mtime alone, with the file's ctime at the restart, so for those rows the
  limit stands - a rewrite while the engine was down that set the mtime back
  is not seen - until their quiet period ends and they are deleted or kept.
  Refusing them instead would keep every file archived within the last
  `delete_quiet_seconds` before the upgrade until someone removed it by hand.
- **Older engines ignore the field** (serde skips unknown keys) and judge as
  they always did. Downgrade is still not supported.
- **Known, and on the side of keeping:** a restart after one of the engine's
  own delete attempts moved a file aside and put it back (a process opened
  it during the delete, or the unlink failed) finds the file's ctime moved
  by the put-back, so the file is kept with a warning that lists that
  attempt among the causes, and is removed by hand. A stored ctime that is
  not a timestamp reads as absent, and arms as a pre-v0.10.0 row does.

## v0.10.1 — the Linux archives run on glibc 2.28

v0.10.0's Linux archives did not start on Debian 12, Ubuntu 22.04 or RHEL 8 and 9. This release fixes that and carries what else merged since: test fixes, the release pipeline's `latest` rule, the alert rules, and CI. VTOP is still a prototype: the bar for calling it more is #714.

- **The Linux archives.**
  - The archives of v0.8.0 to v0.10.0 were built on Ubuntu 24.04 (glibc 2.39). v0.10.0's `vtopctl` needs `GLIBC_2.39` and its `vtop-node` `GLIBC_2.34`, so on a host with an older glibc `vtopctl` stopped with ``version `GLIBC_2.38' not found`` (#808).
  - Both Linux archives (x86_64 and aarch64) are now built inside AlmaLinux 8, so the floor is glibc 2.28: Debian 10 and later, Ubuntu 20.04 and later, RHEL, AlmaLinux and Rocky Linux 8 and later (#809).
  - Before anything is uploaded, the release workflow fails if either binary asks for a newer symbol version than that floor or links a library a base install lacks, then runs both binaries from each archive on Debian 12, Ubuntu 22.04 and AlmaLinux 8, with nothing installed, through a file-to-local-directory round trip and a scrub (#809). The other distributions in the list are expected to work by the same symbol versions and are not run. musl distributions such as Alpine are not supported; use the container image.
  - The container image is unchanged: it is built from `docker/Dockerfile` in its own Debian 12 base (`rust:1-bookworm`, run on `debian:bookworm-slim`), never on the runner's glibc.
- **Release pipeline.**
  - `latest` (the image tag and GitHub's "Latest release") follows the newest final release, so a fix for an older line no longer moves it back; the image-manifest job checks the registry after the push (#804).
  - The container page pulls the current release and shows `latest` beside the pinned tag (#803); a check fails the docs workflow when the version copied into the container page, the README's citation, `CITATION.cff` or the chart's `appVersion` is not the workspace version (#804).
- **Operating it.** The engine's Prometheus alert rules ship as `observability/prometheus/vtop-rules.yaml`, tested with `promtool`, with a runbook section per alert and the SLOs they protect; the Helm chart can render them as a `PrometheusRule` (#720, #772).
- **Tests and CI.**
  - A produce-phase timing test no longer depends on the runner's speed (#799, #805); the OpenTelemetry export test says which stage lost a batch span, diagnostics only (#798, #806); `ledger compat` expects `sealed_at` from a previous release that writes it (#807).
  - A PostgreSQL 14 to 18 matrix runs `vtopctl migrate`, a ledger restore and recovery on each major: 14 and 18 on pull requests, all five nightly (#723, #761).
  - Decoders are fuzzed nightly from a persisted corpus, and a mutation gate covers the commit path (`state_machine.rs`, `replay.rs`) (#729, #766).
  - Two small parsing helpers (`parse_digest`, `parse_cursor`) were split out of their readers so the fuzz targets reach the same code; behaviour and error text are unchanged (#766).

**Upgrading from v0.10.0.** Downgrade is not supported.

- **A drop-in replacement.** Replace the binaries; start order does not matter, and v0.10.0 and v0.10.1 engines, voters and data nodes can run side by side. This release changes no schema (PostgreSQL stays at marker 3, SQLite at `user_version` 1), no on-disk or wire format, no `config.yaml` key and no cluster feature level (it stays 8). No one-way step is added; the one-way steps of v0.10.0 (feature level 8, `manifest.write_version: "0.4"`, `manifest.mac`, `upload.object_lock`) are unchanged. No config key is newly ignored by an older engine, and there is no new behaviour to check first.
- **Hosts that could not run v0.10.0's `vtopctl`.** Install the v0.10.1 archive; `vtopctl` and `vtop-node` need nothing beyond the base system libraries. Verify the download as before ([release verification](RELEASE_VERIFICATION.md)).
- **Helm chart 0.6.0** (from 0.5.3; `appVersion` 0.10.1). The new values `metrics.prometheusRule.enabled` (default `false`), `labels` and `runbookBaseUrl` are optional, and an existing values file renders as before. Turning it on needs the Prometheus Operator CRDs: the chart refuses to render without them, naming the alternative (load `observability/prometheus/vtop-rules.yaml` with `rule_files`). The chart runs the cluster plane, not the engine: the rules fire for engines the same Prometheus scrapes.
- **Known open.**
  - #798: an OpenTelemetry message test (`otel_messages`) fails intermittently in CI. #806 only makes the next failure say which stage lost the span; the cause is not found. Moved to v0.11.0.
  - #729: the nightly fuzzing and the commit-path mutation gate are in; the gate on the verify, recovery and file-continuity code is not.
  - #724: build, test and smoke the release archives on every supported platform. This release checks the floor and runs three distributions; the full matrix is not done.
  - Everything under v0.10.0's "Known open" still stands, except #799, which is fixed: #709, #773, #774, #706, #752, #751, #743, #733, and #714, the bar for calling VTOP production-ready. VTOP remains a prototype.

## v0.10.2 — batches stay within max_bytes, and a Linux archive for every Linux

A patch release: no schema, on-disk or wire format, feature level or one-way step changes. It fixes how large a batch `vtopctl run` seals, makes the engine refuse key, ledger and audit files that other local users can reach (a behaviour change at startup, described below), lets a replay recover from an Object Lock that ended, and widens the Linux archives to every glibc since 2.17 plus a static musl build. VTOP is still a prototype: the bar for calling it more is #714.

- **Batches in `run` hold at most `max_bytes` (bug).** `vtopctl run` sealed batches at about twice `batching.max_bytes`: with 16 MiB, a 73 MB log was cut into 33,554,257-byte batches, at v0.7.0 and v0.10.1 alike. A read that would take the buffered window past `max_records` or `max_bytes` now seals the window first. `process-once` never did this. A window rebuilt for a replay (#626) is never split. Expect more, smaller batches at the same throughput: roughly twice as many objects for a source that filled every window (#824).
- **Linux archives for every Linux.** The `-linux-gnu` archives are built inside manylinux2014 (CentOS 7), so the floor is glibc 2.17: RHEL and CentOS 7 and later, Amazon Linux 2 and 2023, Debian 8 and later, Ubuntu 14.04 and later. v0.10.1's glibc 2.28 floor did not cover Amazon Linux 2 or RHEL 7. New `-linux-musl` archives (x86_64 and aarch64) are fully static and run on any Linux, Alpine included. Each release now has six archives. The release workflow checks the symbol floor and the static link, and runs every Linux archive on Amazon Linux 2 and 2023, Debian 12 and 13, Ubuntu 22.04 and 24.04 and AlmaLinux 8, 9 and 10 (musl ones on Alpine too), and the macOS archives on both macOS runners. The musl archives use musl's own allocator, whose performance under load has not been measured (#724, #842).
- **Build provenance.** The archives and the image carry a GitHub build provenance attestation, verified with `gh attestation verify` before the release publishes; [release verification](RELEASE_VERIFICATION.md) has the commands. Earlier releases have none. This release is the first to run those steps, so a failure there stops the publish before anything is released (#731, #825).
- **Files other local users can reach are refused.** The manifest MAC key files, the `engine.state_store` secret file, the SQLite ledger (with its `-wal` and `-shm` files) and the `VTOP_AUDIT_LOG` file were read without looking at their mode. The engine now refuses them when they are writable by group or other, or readable by other users (or by group, outside a read-only Kubernetes secret mount, which is how `defaultMode: 0400` appears once the pod sets `fsGroup`), unless the directory holding them is closed (owned by the engine's user, mode 0700), so an existing 0644 ledger in a directory others can enter is refused until it is `chmod 0600`. The audit file may be group-readable. New SQLite and audit files are created 0600. TLS private keys and the files `vtop-node` reads are not checked yet. `vtopctl validate` reports every refused file at once. See "Upgrading from v0.10.1" for what to do (#733, #775).
- **A replay over an unlocked or ended Object Lock recovers.** Under `upload.object_lock`, a replay that resolved to an object already archived for its range, but not locked as configured (the lock had ended, it was stored unlocked, it is in the other mode, or it lacks the legal hold), failed that range on every replay. It now writes a fresh locked object under its per-attempt key and commits it, leaves the old object untouched, logs a WARN and counts a `fallback_*` decision in `vtop_object_key_decisions_total`. A new alert, `VtopObjectLockFallback`, ships in the rules (a ticket, not a page). A retention the store cannot report still fails the batch (#709, #757).
- **`libz-sys` 1.1.33** replaces 1.1.32 for RUSTSEC-2026-0544 (a heap buffer overflow). chrono's unmaintained notice (RUSTSEC-2026-0543, no fixed release) is ignored with its justification and tracked (#822). Dependency bumps: openraft 0.9.26, and five minor and patch updates (#815, #814).
- **A raise to feature level 8 or above waits for every metadata member.** Before proposing it, the leader asks every voter and learner which release it runs and the highest level it implements (new peer-plane message kinds 7 and 8). A member that does not answer, cannot be reached or answers as another node holds the raise back, and the refusal names it. Kinds 7 and 8 are new in this release, so a v0.10.2 leader treats a voter on v0.10.1 or earlier as unable to answer: a raise to level 8 on a cluster still at level 7 is refused until every voter runs v0.10.2. A level already in force asks nobody, so a cluster that has taken v0.10.0's raise to 8 is not affected; the check matters for the first raise to a level above 8 in a later release (#706, #758).
- **Seven enums an older voter would call corrupt are reported as a newer format.** No byte written or read changes; an unknown tag is reported as "newer format" instead of "corrupt" (#743, #763).
- **The group-commit coordinator answers its leader first, and one member's refusal fails only that member.** No node calls it yet, so no behaviour changes in a deployment (#752, #780).
- **Advisory reviews.** Every ignored advisory carries a review date, and a check fails after 90 days (#819).
- **Tests, CI and docs.**
  - The live-broker Kafka suite runs on every Apache Kafka release from 3.7 to 4.4, through TLS and SASL listeners, and on Redpanda; the refusal tests check that wrong passwords, unknown users, a missing CA and a plaintext client against a TLS port are each refused within a bounded time (#721, #820, #834).
  - The archive engine is killed with `kill -9` at every state transition and at the commit boundary, against real Kafka, MinIO and SQLite, through a `failpoints` feature that is off in release builds (#725, #818).
  - A format registry and a check that the sources match it; a check that the versions copied into the docs match the workspace; a versioning, deprecation and support policy (#743, #783, #776, #777).
  - The managed PostgreSQL smoke no longer queues on unrelated pull requests, and the manifest compat job no longer fails on a release bump commit (#821, #817).

**Upgrading from v0.10.1.** Downgrade is not supported.

- **Run `vtopctl validate` with the v0.10.2 binary first.** The engine now refuses to start when a key, state-store, ledger or audit file can be reached by other local users (#775). A ledger written 0644 by an earlier release is refused unless the directory holding it is closed to others (owned by the engine's user, mode 0700); a file that is group- or world-writable is always refused. `validate` lists every refused file at once and changes nothing. Fix each by `chmod 0600` (`chmod 0700` on the directory), or accept a readable file by setting `security.allow_loose_secret_permissions: true`: each file accepted that way is announced with a WARN, counted on `vtop_secret_file_permission_overrides_total` and recorded as a `security.override` audit action. The override never accepts a writable file. No file's mode is changed by the engine. In a pod, mount a Secret as a whole volume with `defaultMode: 0400` and the chart's `fsGroup`; see [Secret files and their permissions](operate/secrets.md). This is not a one-way step: a v0.10.1 engine starts on the same files. The Helm chart runs the cluster plane, which does not apply this check. An earlier engine ignores the `security` section, so the override can be set ahead of the upgrade.
- **Otherwise a drop-in replacement.** Replace the binaries; start order does not matter, and v0.10.1 and v0.10.2 engines, voters and data nodes can run side by side. No schema (PostgreSQL stays at marker 3, SQLite at `user_version` 1), on-disk or wire format, and no cluster feature level (it stays 8) changes. No one-way step is added; v0.10.0's (feature level 8, `manifest.write_version: "0.4"`, `manifest.mac`, `upload.object_lock`) are unchanged. The two new peer-plane message kinds are used only to judge a raise to level 8 or above.
- **One new key.** `security.allow_loose_secret_permissions` (a new `security` section, default `false`, unknown keys inside it refused). The top level does not refuse unknown sections, so a v0.10.1 engine ignores it without a word. That is harmless: it never refuses the files this release refuses, so the override changes nothing there.
- **Batch size.** A `run` engine now seals at `max_bytes` where it sealed at about twice that. The number of objects per byte archived rises to what the setting says, up to about twice the count for a source that filled every window.
- **Object Lock.** Under `upload.object_lock`, a replay over an object that is not locked as configured now writes one extra locked object per range instead of failing it. An engine on v0.10.1 in a mixed fleet still stalls on such a range until it is upgraded. Watch for the `VtopObjectLockFallback` alert; Helm chart 0.6.1 renders it when `metrics.prometheusRule.enabled` is on.
- **Linux hosts.** Take the `-linux-gnu` archive on any glibc 2.17 or later host, or the `-linux-musl` archive on Alpine, an older glibc, or where no shared library may load; [binaries](install/binaries.md#which-linux-archive-to-pick) says how to tell. Verify the download as before, and with `gh attestation verify` ([release verification](RELEASE_VERIFICATION.md)).
- **Helm chart 0.6.1** (from 0.6.0; `appVersion` 0.10.2). No template or values key changes. The shipped alert rules gain `VtopObjectLockFallback`, `values.yaml` gains comments on `extraVolumes` and `extraVolumeMounts` for secret files from an external manager, and `ci/external-secret-values.yaml` is a rendered example.
- **Known open.**
  - Fixed in open pull requests, for v0.10.3, not in this release: run-mode stage timings in the `batch_metrics` log line (#843), the local-directory upload backend fsyncing the file and its directory before a write is reported done (#827), the stall when a source sits under a long directory name, whose derived names the filesystem refuses (#851), and the OpenTelemetry final flush waiting for spans another thread still holds, the cause of the intermittent `otel_messages` test failure (#830, #798).
  - Stage timings in v0.10.2: `vtopctl run` does not log them, but the Prometheus histogram `vtop_stage_duration_seconds` carries them when `VTOP_METRICS_ADDR` is set.
  - #725: the kill-and-restart suite covers the transitions; the second pull request for the issue is not in.
  - #724: the archives are built and smoked on the platforms above; the full matrix of supported platforms is not done. #731: the attestations first run on a real tag, so the issue stays open until a tag verifies them. #729: nightly fuzzing and the commit-path mutation gate are in; the gate on the verify, recovery and file-continuity code is not.
  - #752, #751: group commit is measured and its coordinator fixed, but not wired into the data node, and a Kafka client cannot yet follow a failover through a candidate node.
  - #706: the actor of a cluster command is in the admin endpoint's record only, not in the replicated log; only the voter check from #758 is in.
  - #743: the format registry and the compatibility policy are in; the tested downgrade matrix is not complete.
  - #773, #774: #626 follow-ups (adopting an earlier attempt's object on backends that cannot report absence; reporting failed attempts' objects no committed row names).
  - #726: the 72 hour soak has not run. #714: the bar for calling VTOP production-ready. VTOP remains a prototype.

## v0.10.3 — a Kafka resume that survives a recreated topic, durable local writes, and client certificates bound to their principal

A patch release: no schema, wire format, feature level or one-way step changes. It fixes where a Kafka partition resumes after a failed source commit or a recreated topic, makes the local-directory backend fsync before it reports a write done, unsticks a source under a long directory, and binds a native client certificate to the principal it acts as (a behaviour change for clients whose certificate names something else, described below). It also adds encryption at rest through S3 server-side encryption, two #626 follow-ups (adopting an earlier attempt's object on the command backends, and reporting the objects failed attempts left) and an end-to-end tamper suite. VTOP is still a prototype: the bar for calling it more is #714.

- **A Kafka partition resumes from the highest committed end of its topic's current id (bug).** The ledger resumed a partition from the newest-created committed row. A replay after a failed source commit can commit a lower range after a higher one, so a restart re-read a range already archived (a duplicate, never a loss), and pruning could delete the higher row. Taking the highest end alone is unsafe, because a topic deleted and created again numbers its offsets from zero. The Kafka progress marker in the ledger now records the topic's broker id (`topic_id`, from DescribeTopics, Kafka 2.8 and later), and a partition resumes from the highest committed end among the rows of the topic's current id. A recreated topic is a new id: the partition follows the group's committed offset, else `auto.offset.reset`, and never the old incarnation's offsets. Rows with no id (written before this release, or against a broker that gives none) keep the old rule, the newest row's end, and are never ranked against rows of a known id. If two committed rows of one id overlap, which a partition truncated by an unclean leader election can cause, that id falls back to its newest row's end: a re-read, never a skip. Pruning keeps the rows each answer depends on. The id is ledger only; manifests are byte for byte what released readers verify (#855).
- **A Kafka partition is resumed before it is assigned (bug).** When the adapter renewed its assignment it resumed partitions after `assign()`, and librdkafka could drop that resume as outdated, leaving a partition paused: it read as an empty topic until the stall check re-assigned it about 10 s later. Nothing was skipped, since the position was kept. The adapter now resumes before it assigns, in the full re-assign and in the stall check's incremental one (#877).
- **The local-directory backend fsyncs before a write is reported done (bug).** `localfs` copied each object, manifest and receipt to a staging file and renamed it onto the key without an fsync, and its verification read the bytes back from the page cache, so a power loss after `SOURCE_COMMITTED` could lose an object the ledger counted as archived, or a new directory with everything under it. The staging file is now fsynced before the rename and, after it, the key's directory, every directory the write created and the parent of each; the `.vtopck` sidecar is fsynced too. A failed sync fails the write. Durability still depends on the filesystem and device honouring `fsync`. S3 is not affected (#827).
- **A source under a long directory no longer stalls (bug).** Object names, batch ids, and the manifest, receipt and work-file names built from them embedded the whole source path, so a source under a directory of about 140 characters could produce a name over the 255-byte file-name limit: the write failed with `File name too long`, the range was handed back, and every later pass built the same name. Names are now bounded to a 200-byte stem. A name that fits is byte for byte what it was; a longer one keeps the last 48 bytes of the source token plus 16 hex digits of the SHA-256 of the full path, so a replay of the same range still computes the same key (#626). A `source=` partition component over 255 bytes is shortened the same way. Nothing reads the source path back out of a name (#851).
- **A native client certificate is bound to the principal it acts as (bug, security).** The data node's native produce/fetch plane admitted any client certificate the CA had signed, as long as the hello named the node's `principal_id`, which is not a secret. A TLS session is now admitted only when the chain-verified leaf certificate's Common Name is that `principal_id`, the field the metadata, replica and admin planes already read as an identity and the Helm chart already documented (`data.principalId`, the client certificate's CN). A refusal returns `Unauthorized` and is recorded as a `native.session` audit record ([Auditing](operate/auditing.md)), counted as `vtop_audit_events_total{action="native.session",outcome="refused"}`. A plaintext native plane has no certificate and admits as before; its refusals are now audited too. There is no key to turn this off (#854).
- **`vtopctl run` logs the per-stage timings of each committed batch (bug).** The `batch_metrics` line carried only `total_ms` and `state_write_ms`, though the docs said it carried every stage. It now also carries `compress_ms`, `checksum_ms`, `object_upload_ms`, `manifest_upload_ms`, `verify_ms`, `commit_ms` and `object_reused`, the values `process-once` prints, in whole milliseconds. No new timer runs on the batch path (#843).
- **The OpenTelemetry final flush waits for spans another thread still holds (bug).** The SQLite connection worker can hold a clone of the last batch's span for a moment after the engine finishes, so that span closed after the shutdown flush and was never exported: the cause of the intermittent `otel_messages` test failure. The final flush now waits up to 1 s for exported spans still open, then logs a WARN with the count. With nothing open it does not wait, and a second stop signal still cuts it short (#830, #798).
- **A command backend adopts an earlier attempt's object when its bytes verify.** On `awscli`, `minio` and `s3cmd`, which cannot tell a missing key from a refused request, a replay that rebuilds exactly the window of a failed attempt wrote another object under a fresh attempt key. It now reads back the object the failed attempt recorded and, when the stored bytes pass a strong verification against the rebuilt batch's digest, commits the replay under that key with no second put. Anything else (damaged, missing, size-only, outside the configured bucket and prefix) falls back to a fresh attempt key, and the recorded key is never written to. Each adoption costs one read-back. Counted as `adopted` or `adopt_rejected` in `vtop_object_key_decisions_total`, with `object_key_adopted` (INFO) and `object_key_adopt_rejected` (WARN) events. It needs a checksum and never applies under the Object Lock profile, which these backends cannot run (#773, #848).
- **`vtopctl audit-coverage` reports the objects failed attempts left.** An object a FAILED, REPLAY_REQUIRED or SUPERSEDED row recorded as uploaded, and that no row in a live or committed state names, is reported per source: count, recorded bytes, count by kind, and the keys, paged with `--orphans-limit` (default 200) and `--orphans-after`. It reads the ledger and the prune digests only: no LIST permission, no store request, nothing deleted. It is informational and does not change the exit status. Two gauges are written to the `--metrics-file`: `vtop_coverage_audit_unreferenced_objects` and `vtop_coverage_audit_unreferenced_object_bytes`, by `source_type` (#774, #845).
- **Encryption at rest through S3 server-side encryption.** VTOP asked the store for no encryption, so an object was encrypted at rest only if the bucket's default said so, and nothing in the engine could tell. `upload.server_side_encryption` (`mode: none` by default, `sse-s3` or `sse-kms`, with optional `kms_key_id` and `bucket_key` for `sse-kms`) asks the store to encrypt every object, manifest and verification receipt write, single-part and multipart. Verification then reads the encryption the store reports and fails the batch, as a checksum mismatch does, when it reports none, another algorithm or (with `kms_key_id` set) another key; the batch is not committed and is replayed. An object reused from an earlier attempt goes through the same check. Recovery's re-check, `vtopctl scrub` (the manifest and each receipt), `vtopctl tier copy` and `vtopctl verify` judge it too. `s3_native` only: any other backend refuses a mode other than `none` at load, and unknown keys inside the block are refused. With `sse-kms` and no `kms_key_id` the store's default key is used and only the algorithm is checked; a KMS alias is checked by algorithm only, and the engine says so at startup. Startup logs the mode and sets `vtop_server_side_encryption_mode{tenant,mode}`. SSE-C is out of scope ([configuration reference](configure/reference.md#uploadserver_side_encryption)) (#856).
- **Tests, CI and docs.**
  - An end-to-end tamper suite changes a stored archive the way someone with bucket write access (and, where stated, ledger write access) could, against a real S3 store and through the audit trail, and asserts what each defence reports, including the cases it does not catch. [Tamper evidence](reference/tamper-evidence.md) lists every case, its defence, its result and its test, and what is not protected; a test fails when the page and the tests drift apart (#859).
  - A threat map in the [security model](SECURITY_MODEL.md#17-threat-map): 67 threats across the archive engine, the audit trail, the cluster planes, the Kafka gateway, transport and the host, each with its control, its test and its residual risk, and the gaps listed. A CI check fails when a referenced file or test disappears (#732, #828).
  - The rolling-upgrade chaos scenario reads what the previous release supports, so `upgrade compat` is green again after v0.10.2 (#861).

**Upgrading from v0.10.2.** Downgrade is not supported.

- **Native client certificates: reissue any whose CN is not the node's `principal_id`, before upgrading a data node.** A v0.10.3 data node refuses a native TLS session whose client certificate's Common Name is not the node's `principal_id` (#854). Check each native client's certificate (`openssl x509 -noout -subject -in <cert>`) against the node's `principal_id` and reissue the ones that differ with `CN=<principal_id>`. A v0.10.2 node does not read the CN, so a reissued certificate works on both: reissue first, then upgrade. A refused client gets `Unauthorized`; the node logs the CN it saw and writes a `native.session` audit record. A plaintext native plane is unaffected. This is a behaviour change at session time, not a one-way step: nothing is written that a v0.10.2 node cannot read.
- **Kafka sources: nothing to do, and the first restart behaves as before.** Rows written by v0.10.2 carry no `topic_id`, so a partition resumes by the old rule (the newest row's end) until the engine has committed ranges under the topic's id (#855). Nothing changes when the broker gives no topic id (before Kafka 2.8) or the engine cannot ask it. The `topic_id` field is an optional key in the ledger's progress marker, not a one-way step: a v0.10.2 engine pointed at the same ledger ignores it, and resumes and prunes by its own rule, which allows the duplicate this release fixes ([compatibility policy](reference/compatibility.md)). Downgrade remains unsupported.
- **PostgreSQL: run `vtopctl migrate` from v0.10.3 before its engines start.** It adds two partial indexes on Kafka rows of `batches` (`idx_batches_kafka_max_end`, `idx_batches_kafka_id_newest`) that pruning uses. The schema marker stays 3, and the migration is idempotent. Until it runs, pruning is correct and slower. `CREATE INDEX` blocks writes to `batches` while it builds, so on a large ledger run it in a quiet window. SQLite creates the indexes itself on connect.
- **Sources under long paths.** Names of 200 bytes or less, which covers every source under a path of about 100 characters, are unchanged. A name that was 201 to about 241 bytes long is now shortened, so a replay of a range archived under the old name writes a new object instead of reusing the old one: a duplicate, never a loss, and the old object and its manifest stay verifiable (#851). An engine stuck on `File name too long` drains after the upgrade.
- **`localfs` writes cost an fsync of the file and its directories (#827).** Expect slower writes on that backend; the cost has not been measured. No setting changes.
- **New log fields, metric values and gauges.** The `batch_metrics` line gains seven fields, and the old ones are unchanged (#843). `vtop_server_side_encryption_mode` is new (#856). `vtop_object_key_decisions_total{decision}` gains `adopted` and `adopt_rejected` (#848); add them where a dashboard or alert lists the values. `audit-coverage` prints a new section of unreferenced objects and writes two new gauges to its `--metrics-file` (#845). With OpenTelemetry export on, a stop can take up to 1 s longer while spans close (#830).
- **Server-side encryption: upgrade every engine before setting `upload.server_side_encryption`, and keep a bucket default encryption.** `upload` has no `deny_unknown_fields` in v0.10.2, so a v0.10.2 engine ignores the key without a word and keeps writing objects unencrypted, unless the bucket's default encryption covers them. Keep a bucket default encryption as the floor while any engine is older, and after. Objects written before the mode was set stay as they were, and `vtopctl scrub` reports each as a mismatch (the store reports no encryption). A multipart upload begun before the mode was set completes unencrypted, fails verification and is replayed. With `sse-kms`, the engine's identity needs `kms:GenerateDataKey` to write and `kms:Decrypt` to read back (BLAKE3, or a multipart SHA-256); the [security model](SECURITY_MODEL.md#7-data-at-rest-and-object-immutability) lists the permissions. Leaving the key unset changes nothing (#856).
- **Otherwise a drop-in replacement.** Replace the binaries in any order; v0.10.2 and v0.10.3 engines, voters and data nodes can run side by side, apart from the native client certificates above. No schema marker (PostgreSQL stays at 3, SQLite at `user_version` 1), on-disk format other than the optional ledger field, wire format or cluster feature level (it stays 8) changes, and no one-way step is added; v0.10.0's (feature level 8, `manifest.write_version: "0.4"`, `manifest.mac`, `upload.object_lock`) are unchanged.
- **Helm chart 0.6.2** (from 0.6.1; `appVersion` 0.10.3). No template or values change.
- **Known open.**
  - #725: the kill-and-restart suite covers the transitions; the second pull request for the issue is not in.
  - #724: the full matrix of supported platforms is not done. #731: the attestations stay open until a tag verifies them. #729: the mutation gate on the verify, recovery and file-continuity code is not in.
  - #752, #751: group commit is not wired into the data node, and a Kafka client cannot yet follow a failover through a candidate node.
  - #706: the actor of a cluster command is in the admin endpoint's record only, not in the replicated log.
  - #743: the tested downgrade matrix is not complete.
  - The threat map's open gaps, listed in [its gaps table](SECURITY_MODEL.md#179-gaps): among them, the Kafka gateway has no TLS, SASL or ACLs, and the metadata, replica and admin servers have no connection cap.
  - #726: the 72 hour soak has not run. #714: the bar for calling VTOP production-ready. VTOP remains a prototype.

## v0.10.4 — two failed windows of one source no longer lose the lower one, and a bucket that stops versioning pauses writes

A patch release: no schema, wire format, feature level, config key or one-way step changes. It fixes a lost range in the archive engine that every release from v0.7.0 through v0.10.3 carries, pauses writes to a bucket whose versioning is suspended under a running engine, and fixes four cluster-plane faults the cluster soak (#881) found. The cycle pipelining work (#892, #895, #896) is **not** in v0.10.4. VTOP is still a prototype: the bar for calling it more is #714.

- **Two failed windows of one unit no longer lose the lower range (bug, data safety).** In v0.7.0 through v0.10.3 (introduced with #563), when two or more windows of one unit (a file at one inode, a syslog spool file, a Kafka partition) failed in the same cycle, the engine handed every failed start back to the source and the source applied them in turn, so the highest start won. The next pass read on from above the lower window, a later window committed past it, and a restart's rewind was clamped to that commit: the lower range was never archived. The engine now rewinds each unit once per content generation (a same-inode replacement keeps its own rewind), to its lowest failed start, and each source's replay resumes a unit at the lowest start it is given whatever their order, so neither layer alone can bring the loss back. Recovery after a restart already rewound to the lowest start (#552) and is unchanged. Reproduced through the engine for the file and spool sources and at the adapter for all three; every test fails without the fix. The [data-safety register](reference/data-safety-register.md#found-and-fixed-in-a-pull-request) gains a table for bugs found and fixed in a pull request, with this one as its first row (#891).
- **A bucket that stops keeping versions under a running engine is not written to until it does (bug).** With `upload.require_object_versioning` set, a bucket whose versioning was suspended under a running engine was written to on every retry: one manifest per retry, each failing "no object version to pin". A manifest PUT that comes back with no version, an object PUT with none when GetBucketVersioning then says versioning is not enabled, or a first-upload check that finds it not enabled, now pauses writes to that bucket: each batch for it fails before its first PUT and is replayed, the bucket is checked again after 5 s and then on a backoff doubling to 60 s, and writes resume once versioning is Enabled. Nothing commits meanwhile. A rate-limited ERROR `bucket_versioning_paused` names the bucket and says to re-enable versioning; the `vtop_bucket_versioning_paused` gauge and the `vtop_bucket_versioning_paused_batches_total` counter count it, and the new `VtopBucketVersioningPaused` alert pages after 5 minutes ([runbook](operate/runbooks.md#vtopbucketversioningpaused)). Without the key nothing changes (#883).
- **Cluster plane.**
  - **A full disk during a segment roll no longer poisons a node (bug).** A data node whose disk filled while a range's tail rolled panicked on every later request, `/metrics` included, until it was restarted. A failed roll now leaves the tail as it was, every reader keeps answering, and a write returns a storage error; once space is freed the next write rebuilds the tail from disk and takes the refused record at the refused offset (#886).
  - **A new leader catches a lagging follower up from its own log (bug).** A new leader could only resend what its own replication session had buffered, so a follower missing records that leader had taken while it was itself a follower was refused for good, and the range ran a replica short. The leader now reads its own log from the follower's offset and sends it as replica appends at its epoch (v2 ranges, fenced sessions). A follower below the leader's log start, which no append can reach and which needs a rebuild, is flagged by the `vtop_broker_follower_below_catch_up_horizon{follower}` gauge (leader only), a rate-limited warning and the Grafana alert "Follower below the catch-up horizon". A replica append batch refused part-way no longer leaves its earlier members uncommitted (#887).
  - **A candidate that cannot promote sits out three polls (bug).** A replica that could not reach a quorum could win the lease race again 30 to 50 ms after its lapse, every time, while caught-up replicas waited: the soak saw one win 21 epochs running. Once its quorum-miss budget is spent it now sits out three poll rounds, so a rival campaigns first; a range with a single candidate waits three poll intervals before it campaigns again, about 6 s at the default `poll_interval_ms` of 2000. Refused lease acquisitions and replicas a promotion probe could not fence are now logged, rate-limited (#888).
  - **A broken epoch history is logged, exported and alerted (bug).** A replica whose epoch-journal write failed (a full disk at an epoch adoption) was shut out silently. The refusal is unchanged, but the first break logs one ERROR naming the replica, the range and the failed write, and saying what to do (free space, then `vtopctl node repair`, not a restart); `vtop_broker_epoch_history_broken{topic,range}` exports it and the new `VtopEpochHistoryBroken` alert pages ([runbook](operate/runbooks.md#vtopepochhistorybroken)). [Epoch history after a failed write](EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md) is a design note on self-healing; none of it is implemented (#894).
- **A state-store write-latency SLO.** The new `VtopStateStoreWritesSlow` alert (ticket) fires when more than 5% of committed batches spend over 1 s in ledger writes over 15 minutes ([runbook](operate/runbooks.md#vtopstatestorewritesslow)) (#872).
- **Tests, CI and docs:** a drilled backup and restore of the ledger with measured RPO and RTO, [Backup and recovery](operate/backup-and-recovery.md) (#734, #829); metadata directories written by v0.8.0, v0.9.0 and v0.10.1 open under this build, and the compatibility matrix runs published, signature-checked binaries (#743, #846, #771); a 72-hour engine soak harness with a ci-smoke profile (#838); the engine crash sweep on PostgreSQL, a file source, a store outage, ENOSPC and a syslog spool (#725, #836, #871); live-chaos operation histories and their checker, with `vtop-node produce --history` and `--fenced-probe` and `verify --dump` (#728, #878); a Kafka live suite on a three-broker cluster (#721, #874); a power-loss model test of `localfs` (#869); a metadata decoder fuzz target (#857); the workspace's tests nightly on macOS arm64, macOS x86_64 and aarch64 Linux (#724, #876); a report-only release job that rebuilds each archive and compares the binaries (#731, #823); a generated list of the config keys an older engine ignores (#858); a component status page and a check that the docs claim no more (#740, #826); benchmark results schema 2 and the competitor pair on a hosted runner (#769, #610, #650); and the README's license section (#884).

**Upgrading from v0.10.3.** Downgrade is not supported.

- **Nothing to do for the #891 fix.** Replace the binaries. A ledger written by v0.7.0 through v0.10.3 can be checked for a range the bug lost: run `vtopctl audit-coverage --config <config>` (add `--check-storage` to also probe the objects) and look for a unit with a hole below a later commit, an unarchived lower range. A range the bug lost still has its FAILED or SUPERSEDED row (or a prune digest of one), so it is reported as a failed hole and the command fails, for Kafka partitions as for files; a Kafka gap that no failed row explains is reported without failing the command, so read the report as well as the exit status. What a hole means and what to do is in [Scrub and coverage audit](operate/scrub-and-audit.md#coverage-audit).
- **`upload.require_object_versioning`: writes to a bucket whose versioning is suspended now pause instead of retrying (#883).** Load the new rules (`observability/prometheus/vtop-rules.yaml`, or the chart's PrometheusRule) so `VtopBucketVersioningPaused` pages. Without the key nothing changes.
- **New metrics, alerts and log lines.** `vtop_bucket_versioning_paused`, `vtop_bucket_versioning_paused_batches_total` (#883), `vtop_broker_follower_below_catch_up_horizon` (#887) and `vtop_broker_epoch_history_broken` (#894) are new. The Prometheus rules gain `VtopBucketVersioningPaused`, `VtopStateStoreWritesSlow` and `VtopEpochHistoryBroken` (#883, #872, #894), and the Grafana alerts gain "Follower below the catch-up horizon" (#887). New ERRORs: `bucket_versioning_paused` and a broken epoch history; new rate-limited lines for refused lease acquisitions and unfenced replicas (#888).
- **Otherwise a drop-in replacement.** Replace the binaries in any order; v0.10.3 and v0.10.4 engines, voters and data nodes can run side by side. No config key or default changes (`scripts/config-keys-since.py v0.10.3` lists none), and no schema marker (PostgreSQL stays at 3, SQLite at `user_version` 1), on-disk format, wire format or cluster feature level (it stays 8) changes; no one-way step is added. A v0.10.4 leader's catch-up goes through the replica append path a v0.10.3 follower already runs, and the wire format is unchanged, so mixed versions work. The follower did change in one place (#887): a batch refused part-way now commits its earlier members instead of leaving them uncommitted.
- **Helm chart 0.6.3** (from 0.6.2; `appVersion` 0.10.4). No template or values change; the chart's copy of the alert rules gains the three alerts above.
- **Not in this release.** The cycle pipelining work (#892, #895, #896) is not in v0.10.4.
- **Known open.**
  - #724: the full matrix of supported platforms is not done. #731: the attestations stay open until a tag verifies them. #729: the mutation gate on the verify, recovery and file-continuity code is not in.
  - #752, #751: group commit is not wired into the data node, and a Kafka client cannot yet follow a failover through a candidate node.
  - #706: the actor of a cluster command is in the admin endpoint's record only, not in the replicated log.
  - #743: the tested downgrade matrix is not complete. #728: the history checker covers two live-chaos scenarios.
  - The threat map's open gaps, listed in [its gaps table](SECURITY_MODEL.md#179-gaps): among them, the Kafka gateway has no TLS, SASL or ACLs, and the metadata, replica and admin servers have no connection cap.
  - #726: the 72 hour soak has not run; its harness is in. #881: the cluster-plane soak is not in. #714: the bar for calling VTOP production-ready. VTOP remains a prototype.

## v0.11.0 — batches in flight across cycles, a cluster plane that is secure by default, and group commit wired into the data node

v0.10.4 was a patch; this release carries the features held back since v0.10.0 and the cluster-plane and supply-chain work of the production-readiness bar. VTOP is still a prototype: the bar for calling it more is #714.

- **Archive engine.**
  - Sealed batches stay in flight across cycles: each window is carried to `VERIFIED` by a task of its own while the engine reads on, and commits still come from the front of the seal order only. On a 200 ms link to the object store a Kafka backlog drained about 4 times faster end to end (8.4 to 33.5 MiB/s, one partition, 16 MiB batches) at 0.4 cores instead of 0.08 (#892, #895).
  - An object's check is sent as soon as `OBJECT_UPLOADED` is recorded and runs beside the manifest upload, one round trip fewer per batch (#892).
  - A full read pass is no longer followed by an idle sleep or a re-assign of every Kafka partition (#896).
  - A syslog spool batch's marker records the earliest and latest time its lines start with (#865).
  - `vtopctl tier copy` writes cold-tier copies under `upload.object_lock` and checks their retention before it records the copy (#868).
- **Kafka.**
  - Mutual TLS from the Kafka source to the broker: `ssl_certificate_location`, `ssl_key_location`, `ssl_key_password_env` (#873).
  - A Kafka source on a link that is not loopback and not TLS is warned about on every start and by `vtopctl validate` (#863).
  - The gateway outlives its leadership: a bridge slot that is empty while a node follows, holder-aware Metadata with a real leader epoch, a FindCoordinator that names the holder, and a quiesce before a demotion drops the broker (#831).
  - A candidate node serves the gateway, and a client that bootstrapped from any member follows a failover with no restart and no config change (#860).
  - The gateway decompresses gzip and zstd produce batches and stores their records as ordinary native records (#762).
- **Cluster plane.**
  - Group commit is wired into the data node, **off by default**: a `group_commit:` section makes concurrent produce requests on a range share one fsync and one replication round (#832).
  - The Helm chart turns admin authorization on by default and refuses to render without an operator named (#864).
  - A binary refuses a metadata directory raised above the feature level it supports (#852).
  - At feature level 9 the actor of an audited cluster command is committed in the replicated log (#850), and a data node releases its own range lease under its own identity (#870).
  - Applied audit records survive a crash, a refusing sink and a snapshot install (#767).
  - A broken epoch history stays broken across a restart (#903).
  - A restarted leader catches up followers behind its own log, on a plaintext plane and on a v1 range (#923).
  - Each metadata peer, metadata admin and replica listener holds at most a configured number of connections (#862).
  - A node refuses a TLS private key other users can read (#863).
- **Operating it.**
  - Every `--json` report that is an object carries `report_version` (#847).
  - A SQLite one-way step is taken only by `vtopctl migrate` (#866).
  - The container image's `vtopctl` opens a PostgreSQL state store (#867).
  - `url` 2.5.9 for RUSTSEC-2026-0592 (#915).
  - New metrics: `vtop_sealed_batches_in_flight`, `vtop_listener_connections_refused_total{plane,reason}`, `vtop_broker_group_commit_overloaded_total`, `vtop_broker_group_commit_split_groups_total`, `vtop_kafka_gateway_serving`, `vtop_audit_replayed_total{reason}`, `vtop_audit_gaps_total{reason}` and `vtop_audit_delivery_lag_entries`.
- **Bugs fixed on the way.**
  - A range written in segment format v2 with `retention` configured panicked on every produce once it had a sealed segment: the range's worker threads panicked and nothing was acknowledged. Retention now sizes a segment the same way for both formats (#881).
  - A restarted leader whose followers were behind its own log kept `vtop_broker_follower_connected` at 0 and refused every produce with "quorum not reached", in about half of the crashes of a whole replica set that the harness made. No acknowledged record was lost on disk (#923).
  - A data node's lease release at shutdown was refused under an enforcing admin authorization, so every planned handover waited out the lease (#870).
  - The soak's disk-full criterion (`enospc_recovered`) could pass with no engine sample in the fault window; it now needs at least two. The chaos campaign treated only some runner labels as GitHub-hosted; any `ubuntu-*`, `windows-*` or `macos-*` label is now (#926). Both are test and CI tooling; the engine is unchanged.
  - With upload width 1, a window queued later could take the only upload slot and reach `VERIFIED` before an earlier window had a ledger row, because a batch task wrote its first ledger row only after it got a slot. A crash then could let recovery commit the later window and advance the source past the earlier one's data, since recovery's hold-back sees only recorded rows. The run loop now writes each window's row in seal order before its task is spawned, and a refused insert hands the range back. The defect came with the cycle pipelining of #892 and no release carried it: v0.10.4 does not have it, and neither does an upgrade from it (#924, #892). In the bounded model of the archive path, an engine that leaves each window's row to its task has a violation of source-progress safety at 2 windows in flight and one plain kill, with no power loss (121 states); with the rows written in seal order there are 0 violations in 20 configurations, the largest of 10.3 million states.
  - A store that returned other bytes than it held during the read-back that verifies an upload was caught by the AWS SDK's own response checksum, but the engine saw a failed read, not a failed verification: the batch was not marked failed and its rows stayed in flight until a restart, `vtop_verification_failures_total` did not count it and the `VtopVerificationFailures` alert did not fire. It is now a failed verification, for the BLAKE3 read-back and the multipart SHA-256 read-back; a read that fails for another reason (a connection that ends mid-body, a timeout) is still an error. The batch was never committed either way (#927, refs #735).
  - An object-lock check that SeaweedFS answers with two codes other than `NoSuchObjectLockConfiguration` could not confirm an absent lock, so the replay fallback would have refused (#837).
- **Release pipeline, tests, CI and docs.**
  - The 1.0 release gate, a dated status table for every criterion of #714 (#905); the README's generated cards and one data source for the landing page (#795).
  - Each Linux release archive runs the Kafka path against a live broker before anything is published, and a dry run can build the commit to be tagged (#901, #917). The build time a release records is pinned to the tagged commit's, so `vtopctl` rebuilds bit for bit (#902).
  - The live S3 tests run against RustFS, Garage, SeaweedFS, Versity and CloudServer beside MinIO, each judged against a capability file, with a generated compatibility table (#764, #837, #841).
  - Compatibility: the state ledger, its digests and the audit trail against released binaries, both ways (#833); the data-node directory against published `vtop-node` binaries in both segment formats (#835); native frames are byte-locked, a released client meets this build's node, and the Kafka gateway's ranges only widen (#840); a snapshot gate on the `vtopctl` and `vtop-node` command trees and on metric names and labels (#839).
  - A 7-day cluster-plane soak harness with a fault every hour and its evaluator (#881), with a disk-full fault (#921); lease and leadership histories recorded for scenarios 14 and 23 (#904); live-chaos scenarios 25 (group commit under a leader kill), 26 (gzip and zstd produce batches, #762), 27 and 28 (a Kafka client follows a failover, with `kcat` and with the JVM client; #832, #920) and 29 (a leader ahead of its followers after a full restart, #923); the engine crash sweep loses the engine's host and a standby recovers (#875).
  - The recovery path's mutation score is gated per file, nightly (#900); the verify path and the file-continuity code join it (#922, #919).
  - Benchmark harnesses for the cross-product comparisons: Vector and Kafka Connect S3 (#906, #925), aws-cli, rclone and s5cmd on a lossy link (#907), and Vector and Fluent Bit on a spool (#908). The measured runs are not in.

**Upgrading from v0.10.4.** Downgrade is not supported.

- **Order.**
  1. **Helm: name your operators before `helm upgrade` (#864).** See "Helm admin authorization is on by default" under the behaviour changes below; nothing is changed in the cluster if the render is refused.
  2. **Every `vtop-node` TLS private key must be owner-only before its node restarts onto this release (#863).** There is no override.
  3. **Upgrade every archive engine, metadata voter and data node.** Replace the binaries or the image in any order; below feature level 9 no wire frame, schema marker or on-disk format differs from v0.10.4's.
  4. **Then raise the cluster feature level to 9**, only if you want the actor of a cluster command in the replicated log and a data node's immediate lease release under the admin policy (#850, #870): `vtopctl meta node-versions --level 9`, then `vtopctl meta enable-features --level 9`. The raise is refused, naming each node, until every metadata member and every counted data node reports it can run level 9.
  5. **Then turn on the new settings below**, once every engine and data node runs this release.
- **One-way changes.** Installing the binary takes none of them. Only an operator action does:
  - **Raising the feature level to 9 (#850, #870)** is permanent; there is no lowering. Level 9 adds two metadata command kinds (40, `Attributed`, and 41, `ReleaseRangeLeaseAsHolder`), a key category (23) and a record value tag (26), none of which is written below it. A v0.10.4 metadata voter supports levels up to 8: it reads kind 40 or 41 as a newer format ("written by a newer release ... downgrade is not supported"), not as corruption, and cannot append past one, so raising the level while one remains stalls that voter exactly as every earlier level does. Raise only once every voter and data node runs this release.
  - **`vtopctl tier copy` under `upload.object_lock` (#868).** Before, it refused an upload config that set `upload.object_lock`. It now writes the copy under the lock, so an object written with `mode: compliance` cannot be removed by anyone, the account root included, before its date. It refuses, with "nothing was copied", a bucket that does not have Object Lock enabled, a store that cannot write under the lock and a bucket whose configuration cannot be read; a copy whose stored retention is less than asked is refused and the objects already written stay.
  - **No schema marker bump and no refusal to start in an older binary** comes from this release's ledger changes: PostgreSQL stays at marker 3 and SQLite at `user_version` 1. `vtopctl migrate` for SQLite now takes any one-way step the build lists, and this release lists none (#866); the next change that needs one will be taken by `vtopctl migrate` only, and an ordinary open will refuse the file naming that command.
  - **No config key or default takes a one-way step.** `scripts/config-keys-since.py v0.10.4` lists the engine keys below.
- **Older engines silently ignore these config keys; older nodes refuse them.**
  - `sources.kafka.ssl_certificate_location`, `ssl_key_location`, `ssl_key_password_env` (#873): an older engine ignores them and connects without a client certificate, so a broker that requires one refuses the connection, and one that does not sees an unauthenticated client. Upgrade every engine before relying on them. The pair must be set together, only with `security_protocol` `SSL` or `SASL_SSL`.
  - `max_peer_connections`, `max_admin_connections` (metadata node) and `max_replica_connections` (data node) (#862), the `group_commit:` section (#832), and `kafka.brokers` on a candidate (#860): the node configs reject unknown keys, so a v0.10.4 node **refuses to start** with any of them. Add them only after the node runs this release.
  - New in the chart: `meta.adminAuthorization.allowNoOperators` (#864) and the `data.kafka` values (#920).
  - The audit trail and OpenTelemetry settings are unchanged.
- **Behaviour changes to check before upgrading.**
  - **Helm admin authorization is on by default (#864).** `meta.adminAuthorization.enabled` now defaults to `true`. An existing install that never set it renders only when `meta.adminAuthorization.operatorCommonNames` names the Common Names of your operator certificates; otherwise `helm upgrade` stops at render with a message naming the three ways out, and nothing is changed in the cluster. Find the CN of each certificate your `vtopctl` uses against the admin plane (`openssl x509 -noout -subject -in operator.pem`) and set `--set 'meta.adminAuthorization.operatorCommonNames={vtop-admin}'`. Once the policy is on, other certificates the CA signed, data nodes' included, can no longer run `meta init`, change membership or grant leases; a data node keeps its own lease, version report and group cursors. A cluster administered out of band can set `allowNoOperators: true` (nobody may run cluster-scoped commands); a lab can opt out with `enabled: false`, and the install notes then print a WARNING. A plaintext admin plane (`transport.admin: plaintext`) needs the opt-out. Turning the policy on changes no on-disk or wire format and is not a one-way step: `enabled: false` removes it on the next rollout.
  - **A data node's lease release under the policy (#850, #870).** `ReleaseRangeLease` names no holder, so an enforcing policy refuses it as an operator's command and the lease lapses on its deadline (15 s by default): a planned handover waits that long. From feature level 9 the release names its holder and the policy admits it from that node's own certificate, so releases are immediate. Raise to level 9 after upgrading every voter and data node.
  - **A node refuses a TLS private key other users can read (#863).** `tls.key`, `replica_tls.key`, `native_tls.key`, `lease.tls.key`, `observability.tls.key` and a scenario client's `tls.key` are checked before they are read. A key group or other can write is refused outright; one they can read is refused unless its directory is closed (`0700`, owned by the node's user) or it is a read-only Kubernetes Secret mount (the chart mounts keys at `0440` with `fsGroup`, which is accepted). The message names the file, its mode and the `chmod` to run. A key made with `openssl` under the usual umask is `0644`. The engine already applies the same rule to its own secret files (#733; [Secrets](operate/secrets.md#upgrading-to-the-release-with-this-check)).
  - **Connection caps (#862).** The metadata peer listener holds at most 256 connections, the admin listener 1024 and the replica listener 256, and a connection over the cap is closed at accept. A connection that sends no first request within 10 s of accept is closed. Both are counted in `vtop_listener_connections_refused_total{plane,reason}` and warned about at most once per 10 s per listener and reason. Raise a cap with its key if a healthy deployment reaches it.
  - **Plaintext Kafka source link warning (#863).** A source with `security_protocol` unset, `plaintext` or `sasl_plaintext` and a bootstrap server that is not a loopback address is warned about on every start and by `vtopctl validate`. The engine connects anyway.
  - **`report_version` on `--json` reports (#847).** Every `vtopctl --json` report that is an object gains `"report_version": 1`. The field is additive and a reader that ignores unknown fields needs no change. Output that is not an object (`discover`, `process-once`, `list-batches` and `segment verify` print arrays, `status` a map, `receipt` its stored records, `segment prove-chunk` a proof file) is not stamped.
  - **A metadata directory above a binary's feature level is refused (#852).** From this release a binary refuses to open, to install a snapshot into, or to apply a raise in a directory recorded at a level above the one it supports, naming both levels, and changes nothing. v0.8.0 and v0.9.0 open a level-8 directory and take writes, so this protects only the direction from this release on ([Upgrades](operate/upgrades.md)).
  - **Batches in flight across cycles (#892, #895).** Operators see these effects:
    - The engine reads while batches upload, so it holds more bytes of sealed batches at once, up to `batching.max_concurrent_batches` times `batching.max_bytes` uncompressed (or `2 ×` the width in batches, for batches of empty records), and reads stop at that bound. CPU rises with throughput (the same work in less time).
    - `vtop_sealed_batches_in_flight` is new and reports the queue.
    - After a crash the ledger can hold several uncommitted rows of one unit, some `VERIFIED` and waiting; recovery already handled that (#552, #624, #639) and rewinds to the lowest start.
    - `verify_ms` in the `batch_metrics` line counts the object check's whole duration once, though it now overlaps `manifest_upload_ms`.
    - `process-once` and the shutdown flush still wait for every batch; dropping the engine aborts its batch tasks, and a restart recovers them as after a crash.
    - On a long link, set `net.ipv4.tcp_slow_start_after_idle=0` on the engine's host; pipelined it is worth about 5 to 7%, not the 21 to 51% it was before ([A long link to the object store](deploy/single-node.md#a-long-link-to-the-object-store)).
  - **A full read pass is read again at once (#896).** The run loop sleeps `idle_poll_interval_ms` only after two empty cycles in a row, and a Kafka record left over the budget no longer re-assigns every partition. An oversized record still does.
  - **The Kafka gateway on a leased leader (#831).** Metadata carries the fencing epoch the node holds the range at instead of `0` (`-1` where the node has none), a leader whose lease is gone answers fetch and list-offsets `NOT_LEADER_OR_FOLLOWER` (it already refused Metadata and the group protocol), a request naming a leader epoch is held to it (`FENCED_LEADER_EPOCH`, `UNKNOWN_LEADER_EPOCH`), and `vtop_kafka_requests_refused_total` gains three series at zero.
  - **A candidate serves the gateway (#860).** `kafka` is accepted on `role: candidate` and still refused on a static follower. A candidate must list every member in `kafka.brokers`, this node included, the same list on every member; a bad list is refused at startup, before a port is bound, with what to fix. A candidate takes neither `kafka.partitions` nor `kafka.topics`. While following, produce, fetch and list-offsets answer `NOT_LEADER_OR_FOLLOWER` and Metadata names the holder; consumer-group membership is in memory per gateway, so members rejoin after a failover, and committed offsets (on the metadata plane) survive. `vtop_kafka_gateway_serving` reports it.
  - **gzip and zstd produce batches are accepted (#762).** They were refused with `UNSUPPORTED_COMPRESSION_TYPE`. The records are stored uncompressed, and Fetch serves uncompressed bytes where Kafka keeps the producer's compressed ones. The compressed batches of one Produce request may expand to 16 MiB in total; past that the partition is refused whole with `MESSAGE_TOO_LARGE`. A stream that does not decompress is `CORRUPT_MESSAGE`; snappy and lz4 stay `UNSUPPORTED_COMPRESSION_TYPE`. An old gateway still refuses what a new one accepts.
  - **Group commit (#832) is off.** A config without the `group_commit:` section behaves as before. Turning it on is an operator's choice per node: leader, candidate or standalone only (a follower refuses an enabled section and accepts a disabled one). A node logs its settings at INFO when it is on, and refuses at startup a window of 1000 ms or more, a zero bound, a group the replica plane could not frame in one append, and the section enabled on a follower. The default turns on only after the single- and two-producer A/B shows no regression, so the gain for the Kafka comparison is unmeasured.
  - **A broken epoch history survives a restart (#903).** When a write to a data node replica's fencing-epoch journal fails (a full disk, above all), the replica's history is marked broken: it answers every fence with no history and gets no replication session. The mark is now also written to disk as `fencing-epochs.broken` beside the journal, so a restart keeps refusing; before, a restart cleared it and offered the surviving history as if it were whole. `vtopctl node repair` clears it. **Before restarting each data node onto this release, check `vtop_broker_epoch_history_broken`:** a replica that broke under v0.10.4 has no mark on disk, so a restart onto any release forgets its break. Repair such a replica rather than restarting it. An older binary ignores the file, so downgrading drops the protection, not the data.
  - **A restarted leader catches up its followers (#923).** The leader reads its own log from the follower's offset and sends it as replica appends, on a plaintext plane and on a v1 range. The wire is unchanged, so mixed versions work; a record no known producer accounts for is left where it was and the log names the offset. A follower whose log is longer than its leader's is not handled.
  - **Applied audit records are delivered at least once (#767).** Each metadata replica keeps an audit frontier, `meta.audited` (a new file older releases ignore), saved only after its sinks accepted the records, so a crash or a refusing audit file re-delivers them, marked `replayed`, at the next apply, every 10 seconds and at restart. Entries a replica never applied one by one (a snapshot install, a log purged past a frontier that fell behind) get one `audit.gap` record naming the range. A data directory from before this release starts its trail at its applied index. An older `vtopctl audit list` prints an `audit.gap` record as stored, with a warning. The audit file is safe to share between processes now: each append takes an exclusive lock, and a writer from v0.10.1 or earlier takes none.
  - **The actor of a cluster command in the log (#850), from level 9.** The serving leader wraps an audited command in a new command kind carrying the certificate identity it verified, the address the connection came from, its own node id and clock, so the actor and the command are one log entry. The last 1024 such entries are kept in the cluster state and travel in snapshots. A client cannot send an actor of its own: the admin endpoint refuses an already attributed command before authorization and audits the refusal. A data node's own lease release is machine traffic and is not wrapped. A certificate name over 128 bytes is refused before anything is proposed. Below level 9 nothing changes: the leader proposes the bare command, byte for byte as before, and says once per term that the actor is recorded at the admin endpoint only.
  - **A SQLite one-way step is taken only by `vtopctl migrate` (#866).** `vtopctl migrate` now calls the same transaction an open runs, plus any pending one-way step, and logs a WARN per step taken. A new ledger is created at the newest version on open without a migrate. Nothing changes for an existing ledger today.
  - **The container image's `vtopctl` opens a PostgreSQL state store (#867).** Images before this release give `postgres:// state store requires a build with --features postgres`. The release archives are still built with the default features.
  - **Syslog spool markers carry times (#865).** `received_time_start` and `received_time_end` in the ledger and in a spool batch's manifest `source_progress` hold the earliest and latest time its lines start with, read from an RFC 3339 timestamp at the start of the line (after an optional `<PRI>`) or from an RFC 5424 header, in UTC. An RFC 3164 timestamp has no year or zone and is not read; a read whose lines name no instant gives `null`, as before.
  - **A cluster-plane soak harness and chaos scenarios** are test and CI changes; no operator action.
- **Not in this release.** Group commit on by default (#752, v0.12.0).
- **Planned.** `0.4` becomes the default manifest writer at v0.12.0, announced in the v0.10.0 notes; `write_version: "0.3"` stays accepted through 1.x with a deprecation warning ([compatibility policy](reference/compatibility.md), #743). No deprecation notice starts in this release.
- **Helm chart 0.7.0** (from 0.6.3; `appVersion` 0.11.0). A values-contract change, hence the minor bump: `meta.adminAuthorization.enabled` defaults to `true`, `operatorCommonNames` must name an operator unless `allowNoOperators` or the opt-out is set, `allowNoOperators` is new, and the `data.kafka` values are new (#864, #920). The CI values files name the smoke test's operator CN.
- **Known open.**
  - #751: a Kafka client follows a failover through a candidate (#860), and live-chaos scenarios 27 and 28 measure it (#920) on one host with debug binaries and a 6 s lease; #751 stays open (v0.12.0) for the measurement with the chart's 15 s lease, the co-located `vtop-node node` shape and a consumer group's coordinator across a failover. The gateway's own Kafka-side authentication, TLS and ACLs (K2 of the threat map) are not built.
  - #752: group commit is wired and off; its A/B gates have not run.
  - #706: the applied records do not yet carry `requested_by`, bootstrap and membership requests have no request ids, and the tail cannot be read back with a command.
  - #722: the S3 matrix runs in CI, and the AWS S3 leg is opt-in; no AWS S3 result is recorded yet, so #722 stays open for it. #721 is closed. #724 and #731 are closed with this release's pipeline changes: the attestations are verified from outside by `gh attestation verify`, and the archives built before the build-time pin (v0.10.4 and earlier) do not reproduce `vtopctl` bit for bit.
  - #726: the 72 hour engine soak has not run; its harness and its disk-full fault are in. #727: the 7 day cluster-plane soak has not run; its harness is in. #728: the history checker covers four live-chaos scenarios (04, 09, 14, 23). #739 is closed: the engine host-loss leg is in the engine crash sweep and a single-replica deployment is documented; no pilot has run.
  - #729 is closed: every decoder is fuzzed nightly with a persisted corpus, the commit path is mutation-gated in CI, and the recovery path (#900), the verify path (#922) and the file-continuity code (#919) are gated nightly at their measured scores.
  - #743: the tested downgrade matrix is not complete; the ledger and the data-node directory now have released-binary cells.
  - #746, #747, #748: the comparison harnesses are in; the measured runs and reports are not.
  - The threat map's open gaps, listed in [its gaps table](SECURITY_MODEL.md#179-gaps): among them, the Kafka gateway has no TLS, SASL or ACLs.
  - #714: the bar for calling VTOP production-ready. VTOP remains a prototype.
- **Downgrade** is supported only for what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests and the audit trail. A metadata directory raised to level 9 cannot be opened by v0.10.4, and a replica whose epoch history this release marked broken is not protected by an older binary. Nothing else is promised.

## v0.11.1 — an uncompressed object is written in 1 MiB writes

A patch release: no schema, wire format, feature level, config key, default or one-way step changes. It fixes a CPU regression v0.11.0 brought to uncompressed objects.

- **An uncompressed object is written and copied in 1 MiB writes, not 8 KiB (bug, performance) (#932).** With `compression: none` and more than one window in flight, v0.11.0 spent four to five times the CPU per byte on macOS/APFS, and at width 8 it was slower than at width 1 (BGL, SHA-256, no compression: 277.6 MiB/s at 14.3 CPU-s/GiB at width 8, against 346.1 MiB/s at 3.5 at width 1; v0.10.4 gave 222.8 MiB/s at 3.4). The extra time was system time. An uncompressed batch went to its work file through an 8 KiB buffer, and the local backend copied it with `io::copy`, which outside Linux loops over 8 KiB. Since #892 several windows did both at once. The work file is now written through 1 MiB for every backend, and the local backend's copy reads through 1 MiB outside Linux; on Linux it still uses `copy_file_range`. Compressed objects were not affected: the encoders buffer on their own. A build with the change gave 505.6 MiB/s at 2.83 CPU-s/GiB against 265.4 MiB/s at 14.99 for v0.11.0 on the same host. Linux is not measured yet.

**Upgrading from v0.11.0.** A drop-in replacement: replace the binaries in any order; v0.11.0 and v0.11.1 engines, voters and data nodes can run side by side. No config key or default changes (`scripts/config-keys-since.py v0.11.0` lists none), and no schema marker or feature level. Downgrade to v0.11.0 is as safe as running it: nothing this release writes differs.

- **Helm chart 0.7.1** (from 0.7.0; `appVersion` 0.11.1). No template or values change.
- **Known open.** Memory grows with the number of windows in flight (297 to 420 MiB at width 8 against about 170 MiB for v0.10.4 in the same run), which fits width times `max_bytes` in flight with a residual not yet explained. Everything listed as known open for v0.11.0 still is.

## v0.11.2 — a replay reuses a verified object, and hardening

A patch release built on v0.11.1 from the `release/v0.11.x` branch: two fixes and nothing else. No schema marker, wire format, feature level, config key, default or one-way step changes. Changes merged to `main` after v0.11.1 that are not fixes (an optional `config_version` and `vtopctl validate --strict` (#942), new drills and tests) are not in this release; they ship with v0.12.0.

- **A verified window above a replayed one is rebuilt to its recorded cut, not cut again (bug, duplicates) (#936).** With several windows in flight (#892), a window could reach VERIFIED while a lower window of the same source had to be read again, after a kill or a failed upload. The held VERIFIED window had no recorded cut, so its re-read was cut again by the batch thresholds, under new keys, and the same records were archived a second time. Seen on v0.11.1 after a SIGKILL of a Kafka-source engine with eight windows in flight: 118,318 records written into two new objects beside the verified one. Nothing was lost and the commit rule held. The held window is now recorded like a window handed back: its re-read stops at its recorded end and is sealed at its recorded instant, so it derives the same key and reuses the object. Nothing commits earlier than before.
- **Hardening (security) (#938, refs #730).**
  - A lease-election command asking for a lease above 120 s (`MAX_LEASE_DURATION_MS`; the default is 15 s) is refused before it is replicated, and the lease agent refuses that value at start.
  - The Kafka gateway clamps one Fetch response to 50 MiB (Kafka's own `fetch.max.bytes` default), serves record timestamps clamped to -1 .. 2^52 ms so a batch with widely spread stored timestamps no longer panics the encoder (stored data is unchanged), and closes a session whose client does not take its reply within the idle limit.
  - The metadata, replica and native listeners log and retry a failed `accept()` after 500 ms instead of stopping the process.
  - The file and syslog-spool sources open with `O_NONBLOCK` and refuse anything that is not a regular file, so a FIFO at a source path no longer blocks archiving.
  - On a TLS replica plane, a candidate node accepts an append, fence or high-water-mark update only from a peer in its `peers` list. Before, any certificate chained to the plane's CA with a UUID common name passed, which includes client certificates when one CA signs both (the chart's default).
  - The release workflow restores no cargo or BuildKit cache, and passes versions and digests to scripts through `env:`.

**Upgrading from v0.11.1.** Replace the binaries; v0.11.1 and v0.11.2 nodes can run side by side. No config key or default changes (`scripts/config-keys-since.py v0.11.1` lists none), and no schema marker or feature level. Check two settings before upgrading:

- A lease agent configured with a lease duration above 120 s now refuses to start. Set it at or below 120 s first.
- On a TLS replica plane, every node that replicates to a candidate must be in that candidate's `peers` list, as the documented configuration already requires. A writer that is not is now refused.

Downgrade to v0.11.1 is as safe as running v0.11.1: nothing this release writes differs.

- **Helm chart 0.7.2** (from 0.7.1; `appVersion` 0.11.2). No template or values change.
- **Known open.** Everything listed as known open for v0.11.1 still is. The follower fix for a restarted leader behind its followers (#937) is on `main` for v0.12.0, not in this release. A replica-plane write is bound to the replica set, not yet to the node holding the range's lease. The 50 MiB Fetch ceiling is not configurable. The duplicate fix (#936) does not cover a window recorded while still uploading through a command backend (`awscli`, `minio`, `s3cmd`), which may still write a second object.

## v0.12.0-rc.1 — manifest 0.4 by default, a post-quantum key exchange on the cluster planes, and rotated files that are not archived twice

The first release candidate of v0.12.0, published as a GitHub pre-release: the container image's `latest` tag stays on v0.11.2. It carries what was merged to `main` after v0.11.1 and is not in v0.11.2. v0.11.2 shipped #936 and #938 from the `release/v0.11.x` branch. VTOP is still a prototype: the bar for calling it more is #714. The [release gate](reference/release-gate.md), evaluated for this candidate, says where each criterion stands.

- **Archive engine.**
  - Manifest version `0.4` is the default writer (#985). `manifest.write_version: "0.3"` is deprecated. See the upgrade notes below.
  - A file whose bytes the engine already committed is no longer archived again from byte 0 in these cases (#748):
    - it was renamed away while the engine was stopped (#977);
    - it was renamed while the engine runs (#980);
    - it was copied and truncated (logrotate `copytruncate`) while the engine was stopped (#984). The ledger marker records `prefix_digest`, a digest of the archived prefix, so a copy is resumed only when every byte below the committed end is proven the same.

    Anything the engine cannot prove is still read from byte 0: a duplicate, never a loss.
  - A range that waited behind a failed one is no longer committed a second time beside its rebuild (#986). The verification-failed drill found the bug: a store fault made a batch write its range under its attempt key, the rebuild reused the derived-key object, and both rows committed, so the range's records were committed twice in two objects. Nothing was lost.

    Before it commits a `VERIFIED` row that waited, the engine now asks the ledger whether a committed row of the same unit holds the same range, with the same digest, in another object that still verifies. If one does, the row is retired as `SUPERSEDED` instead. The engine logs a WARN with `event=verified_range_already_committed` and counts the row in `vtop_batches_total{state="superseded"}`.
  - A pruned SQLite ledger gives its space back (#972, refs #726). A new ledger file is created in `auto_vacuum = INCREMENTAL` mode. Each prune moves up to 2,048 freed pages (8 MiB) out of the file and runs a passive checkpoint, including one that deletes nothing while the free list still holds pages, and every connection caps the `-wal` file at 8 MiB after a checkpoint (`journal_size_limit`). A ledger created by an earlier release keeps `NONE`. The one-off conversion is in [Backup and recovery](operate/backup-and-recovery.md#the-files-size-after-a-prune).
  - `config.yaml` may declare `config_version`, and `vtopctl validate --strict` fails on every key that loading ignores, in `config.yaml` and the `streams.yaml` beside it (#942). Loading stays lenient: an engine still starts with an unknown key.
- **Cluster plane and Kafka gateway.**
  - TLS on the cluster, metadata, native and observability planes now uses the aws-lc-rs provider and offers the hybrid post-quantum key exchange X25519MLKEM768 first; peers on older versions still connect with X25519. The key-exchange order is pinned as X25519MLKEM768, X25519, P-256, P-384, and the cipher suites are unchanged (#975).
  - Two replication fixes for a restarted leader. Neither changes the wire, and both are in the [data-safety register](reference/data-safety-register.md):
    - A follower discards the tail that a restarted leader's append conflicts with, unless that tail was acknowledged (#937). Before, the follower could acknowledge an append at an offset where it held other bytes.
    - A committed mark never reaches a follower ahead of the append it covers, and every round is queued on every follower before the quorum is awaited (#957).
  - The next commit group's local append and fsync overlap the previous group's replication. Rounds still go one at a time, in offset order, with at most two groups in flight (#948). Group commit stays off by default (#752).
  - From metadata feature level 9, each replica's applied audit record of an attributed cluster command carries `requested_by`, `requested_from` and `vouched_by`, read from the committed entry (#940).
  - Metadata-leader elections no longer stall (#991). Two survivors of a lost leader could split the vote in lock-step for tens of seconds, because each node's election timeout was drawn once per process. Each campaign is now followed by a freshly drawn hold before the node may campaign again. A heartbeat that misses its 60 ms deadline is now a timeout retried on the next heartbeat, not an unreachable peer backed off for 500 ms, so a follower no longer goes quiet long enough to campaign and depose a healthy leader. Vote granting is unchanged. In a before/after campaign of scenarios 06 and 07 (about 3,000 runs of each on each build: [before](https://github.com/allamiro/vtop-engine/actions/runs/48176919610), [after](https://github.com/allamiro/vtop-engine/actions/runs/48178583880)), the slowest elections, 8 to 22 s on the old build, did not occur.
  - A Kafka client follows a failover in every shape the chart deploys (#945, #947). A Fetch to a promoted node whose boundary is not yet proven is answered `OFFSET_NOT_AVAILABLE`, which consumers retry. It used to be `REQUEST_TIMED_OUT`, on which the JVM consumer ended.
- **Drills, tests and measurements.**
  - Disaster-recovery drills, each following its runbook against a lab of real parts, run nightly (#943): a lost ledger with no backup, a lost bucket, a lost region, a full disk, a verification failure and a key rotation. Runbook corrections came from a desk run (#944).
  - The history checker flags each of #611, #641, #261 and #640 when the bug is re-introduced (#954). The first 24-hour campaign recorded 0 history violations in 8,945 runs. Three runs failed their own liveness assertion on metadata-leader elections that stalled ([Live chaos](LIVE_CHAOS_VALIDATION.md#the-long-campaign)).
  - Compatibility: a byte lock on golden files, a freeze state for each format in the registry, and N-2 in the nightly matrix (#941).
  - The soak evaluator judges memory and open files across processes, and the soak loops its prune until it drains (#973, #979).
  - A scale harness for file count and data volume, with a sizing page drawn from committed runs only. No run is committed yet (#982).
  - The failover comparison's cells, with a matched-timeouts profile (#983).
  - The v0.11.1 AWS round's report and harness fixes (#946, #949, #955, #959, #976).
  - The S3 matrix probes a locked PUT with no integrity header (#939).
  - Nightly test fixes (#981).
  - A pilot readiness checklist, a pilot report template and a security review brief (#987, #988).

**Upgrading from v0.11.2.** Downgrade is not supported beyond what the compatibility matrix records (below).

- **Order.** Replace the binaries or the image of every archive engine, metadata voter and data node, in any order. No feature level, schema marker or wire frame changes from v0.11.2, so v0.11.2 and v0.12.0-rc.1 nodes can run side by side. There is no feature level to raise.
- **Default and one-way changes.** Installing the binary takes no one-way step. These change what the release writes or offers:
  - **Manifest `0.4` is the default writer (#985).** An engine whose config does not set `manifest.write_version` now writes `0.4` manifests. They carry `verification_plan` and are hashed over the stored document. Every release from v0.8.0 reads them, which is every release a supported upgrade or downgrade reaches. v0.7.0 and earlier report them as tampered, and such an engine recovering one of their batches replays it (duplicates, not loss).
    - **If any engine, `vtopctl scrub`, auditor or other consumer of the archive is still on v0.7.0 or earlier, set `manifest.write_version: "0.3"` in every engine's config before upgrading it.** v0.10.0 and later honour the key. Earlier engines ignore it and write `0.3` or older anyway, so it can go in ahead of the upgrade.
    - The key only stops new `0.4` manifests. `0.4` manifests already in the archive from an earlier opt-in stay unreadable to those readers: upgrade them to v0.8.0 or later, then remove the key.
    - `"0.3"` cannot be combined with a `manifest.mac` keyring, which config load refuses. Keep `manifest_mac_key_env`, or no MAC, until those readers are upgraded.
    - `write_version: "0.3"` is deprecated. It still writes `0.3` through 1.x, with a WARN at every start and a `vtopctl validate` warning, and is removed no earlier than 2.0. `manifest.mac` no longer needs `write_version` set.
    - Going back to `0.3` is a config change at the next start, not a one-way step. The `0.4` manifests already written stay readable by every release from v0.8.0.
    - While the default applies, the startup line naming the manifest version is a WARN that names the opt-out. Setting `"0.4"` acknowledges it.
  - **`prefix_digest` is a new ledger field (#984).** It is an optional field in a file source's progress marker, the unhashed JSON beside `ctime` and `topic_id`, and is omitted when unset and cleared from manifests. An older release ignores it. It needs no schema marker bump and no migration, and is not one-way.
  - **TLS on the cluster, metadata, native and observability planes now uses the aws-lc-rs provider and offers the hybrid post-quantum key exchange X25519MLKEM768 first; peers on older versions still connect with X25519.** It is not one-way: a v0.11.2 peer completes the handshake on X25519 with no HelloRetryRequest. This TLS is not a FIPS-validated module. ring remains in the graph through the opt-in `postgres` feature.
  - **A new SQLite ledger is created in `auto_vacuum = INCREMENTAL` mode (#972).** It is not one-way. An older release opens, reads and writes such a ledger, and leaves its freed pages for reuse. PostgreSQL stays at marker 3 and SQLite at `user_version` 1.
- **Config keys an engine older than v0.12.0-rc.1 ignores** (`scripts/config-keys-since.py v0.11.2`):
  - `config_version`: ignored by an older engine. Only `1` exists, so setting it changes nothing today. A file that declares a version newer than the binary reads is refused, naming both versions.
  - No node config key changes. The cluster-plane role configs are as in v0.11.2.
- **Behaviour changes to check before upgrading.**
  - `vtopctl validate --strict` is new. Plain `validate` and engine start are unchanged.
  - A held `VERIFIED` row whose range another committed row already holds is retired as `SUPERSEDED` (#986). Each one logs `event=verified_range_already_committed` at WARN. Its own object stays in the store, and `vtopctl audit-coverage` reports it as unreferenced: storage cost, not loss.
  - A file renamed or copied by rotation resumes at its committed point (#977, #980, #984). Duplicates from rotation drop, and the cases the engine cannot prove still read from byte 0.
  - A Fetch to a promoted node whose boundary is not yet proven is answered `OFFSET_NOT_AVAILABLE` (#947).
- **Deprecations.** `manifest.write_version: "0.3"`, deprecated in v0.12.0. It is accepted and honoured through 1.x with a WARN at every start and a `vtopctl validate` warning, and is removed no earlier than 2.0 ([deprecations](deprecations.md)).
- **Not in this release.** Group commit on by default (#752).
- **Helm chart 0.7.3** (from 0.7.2; `appVersion` 0.12.0-rc.1). No template or values change.
- **Known open.**
  - The [release gate](reference/release-gate.md) evaluated for this candidate: 17 met, 9 partial, 4 not met.
    - A4: a fix for the 24-hour campaign's metadata-leader election stalls is in this candidate (#991); A4 stays partial until a full campaign with the fix is green.
    - A5: the `vtop-state` mutation gate fell below its threshold after #972.
    - B4: a gateway test on the macOS x86_64 nightly leg times out.
  - #726: a new 72-hour engine soak against this candidate is to run. #727: the 7-day cluster-plane soak has not run.
  - #730: no independent security review yet. #735: no runbook has been completed by someone who did not write it. #736: no scale run is committed. #737: no run on dedicated hardware. #738: no pilot.
  - #743: no format is frozen yet.
  - #752: group commit is off; its A/B on a release has not run.
  - #706: the tail of the audit trail cannot be read back with a command, and bootstrap and membership requests carry no request ids.
  - #596, #744, #746 and #747: the head-to-head and cross-product comparisons are not complete.
  - #714: VTOP remains a prototype.
- **Downgrade** is supported only for what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests and the audit trail. A v0.11.2 engine verifies the `0.4` manifests this release wrote. Nothing else is promised.

## v0.12.0-rc.2 — a licence change: the core is AGPL-3.0-only from this release, and the cluster's audit tail can be read back

The second release candidate of v0.12.0, published as a GitHub pre-release: the container image's `latest` tag stays on v0.11.2. It carries what was merged to `main` after v0.12.0-rc.1. VTOP is still a prototype: the bar for calling it more is #714. The [release gate](reference/release-gate.md), re-evaluated for this candidate, says where each criterion stands.

- **Licence change (#958).**
  - **From this release, the core is licensed under the GNU Affero General Public License v3.0 only (AGPL-3.0-only) instead of MIT.** It is also offered under a commercial license by agreement ([COMMERCIAL.md](https://github.com/allamiro/vtop-engine/blob/main/COMMERCIAL.md)).
  - **Releases v0.1.0 through v0.11.2, and the pre-release v0.12.0-rc.1, stay under MIT.** A licence is not withdrawn from published copies, and no tag, release or asset was changed.
  - Running VTOP is unaffected. The AGPL's conditions apply when you distribute VTOP, or let users interact with a modified version of it over a network: you must then offer them the corresponding source under the same licence. "Only" means a later version of the AGPL is adopted only by a deliberate change here, never automatically.
  - Every workspace crate inherits `license = "AGPL-3.0-only"`. `cargo deny` allows AGPL-3.0-only for the workspace's own crates only, so a third-party AGPL dependency is still refused. The Enterprise Edition terms (`LICENSE-EE`) change only to point at the new `LICENSE`.
  - An outside code contribution now needs a signed contributor license agreement ([CONTRIBUTING.md](https://github.com/allamiro/vtop-engine/blob/main/CONTRIBUTING.md)). Reports and discussion need none.
- **Cluster plane: who asked for a command, read back (#706).**
  - `vtopctl meta audit-tail` reads the cluster's tail of the last 1,024 attributed commands back through the leader, with an operator certificate (#996). With `--json` it exports them as `audit_version` 1 records that `vtopctl audit list --file` reads, and `--after-index` continues an earlier export. It uses two new admin frames, 34 and 35. Below feature level 9 the tail is empty, and the command names the level and the `enable-features` step.
  - `vtopctl audit list --actor` also matches an applied record's `requested_by`, so one filter finds a command's edge record and every replica's applied record of it (#996).
  - `vtopctl meta init`, `add-learner` and `change-membership` send the client's request id to the endpoint in a new admin frame, 33, so the client's audit record and the endpoint's carry the same id (#998). The endpoint's record names the log index and term of the membership entry the change committed, which every replica's applied record names too.
- **Audit file reader (#1004).** A line holding serde_json's reserved raw-value key (`$serde_json::private::RawValue`), at any depth, is now kept as a malformed line with its text, instead of being read as a record that cannot be written back as JSON. VTOP never writes that key; the `audit_record` fuzz target found the case (#1003).
- **Tests and measurements.**
  - Tests that kill the `vtop-state` mutation survivors that #972 and #986 added: the `deleted > 0` guards before the page reclaim, and the trait's default `committed_batches_with_digest` and `list_audit` (#994). No production code changed. It is the fix for release-gate row A5.
  - The gateway's request-budget test no longer races its 1.5-second produce timeout on the slowest macOS runner, with its assertions unchanged (#995). It is the fix for release-gate row B4.
  - Live-chaos scenario 22 raises a mixed metadata tier to this build's highest feature level (9), reads the actor back from every voter's audit file, and rolls back as the [compatibility policy](reference/compatibility.md#downgrade) describes (#999).
  - The scale harness's review follow-ups: the space estimate counts each source's partition directories, a run in which nothing passed still shows every point, an idle pass must find nothing, and its CI smoke runs on a change to any crate linked into `vtopctl` (#997). No scale run is committed yet.
  - The pilot's 1 TB is defined: 10^12 source bytes the engine committed, counted before compression (`vtop_bytes_in_total`) (#993).

**Upgrading from v0.12.0-rc.1.** From v0.11.2, read the [v0.12.0-rc.1](#v0120-rc1--manifest-04-by-default-a-post-quantum-key-exchange-on-the-cluster-planes-and-rotated-files-that-are-not-archived-twice) notes first: everything in them applies. Downgrade is not supported beyond what the compatibility matrix records (below).

- **Licence.** Nothing changes for running VTOP, and there is nothing to configure. If you distribute VTOP's binaries, image or source, or offer a modified VTOP to users over a network, the AGPL-3.0-only applies to this release and later ones: offer the corresponding source under it, or obtain a commercial license instead. Copies of v0.12.0-rc.1 and earlier keep their MIT licence. A code contribution from outside the project needs a signed contributor license agreement.
- **Order.** Replace the binaries or the image of every archive engine, metadata voter and data node, and the `vtopctl` operators run against the cluster, in any order. No feature level, schema marker, Raft entry, snapshot key, default or frame between nodes changes, and this release adds no feature level. The audit tail `meta audit-tail` reads is kept only from feature level 9 (v0.11.0): a cluster still below it reads an empty tail until every node is upgraded and `vtopctl meta enable-features --level 9` has run, as the v0.11.0 notes describe.
- **On the wire.** Three admin frames are new, all between `vtopctl` and the metadata tier: 33 (a bootstrap or membership request carrying the client's request id), and 34 and 35 (the audit-tail read and its reply). A metadata node on v0.12.0-rc.1 or earlier answers each with the refusal it already gives an unknown frame, before it runs anything, and `vtopctl` falls back:
  - for 33, it sends the request once more in the older form (frames 15 to 17) and notes on stderr that the client's and the endpoint's records cannot be joined by request id. The membership change itself is unaffected.
  - for 34, it asks every other member. Only if every member refuses it as an unknown frame does it say the metadata tier predates it and point to the voters' audit files (`VTOP_AUDIT_LOG`), read with `vtopctl audit list --file`; if a member cannot be asked, it says instead that whether the tier predates the read is not known. Nothing is read from an older tier.

  Upgrade the metadata voters before relying on either command.
- **One-way changes.** None. Installing the binary takes no one-way step: no schema marker, snapshot, Raft entry or ledger format changes.
- **Config keys an engine older than v0.12.0-rc.2 ignores** (`scripts/config-keys-since.py v0.12.0-rc.1`): none. No `config.yaml` or `streams.yaml` key was added, and the cluster-plane role configs are as in v0.12.0-rc.1.
- **Behaviour changes to check before upgrading.**
  - `vtopctl audit list --actor NAME` now also matches applied records whose `requested_by` is that certificate name (as `certificate:NAME` or `NAME`), so it can return more records than before.
  - `vtopctl meta init`, `add-learner` and `change-membership` record a request id on the client's audit record.
- **Not in this release.** Group commit on by default (#752).
- **Helm chart 0.7.4** (from 0.7.3; `appVersion` 0.12.0-rc.2). No template or values change.
- **Known open.**
  - The [release gate](reference/release-gate.md) re-evaluated for this candidate: 18 met, 8 partial, 4 not met.
    - A4: the fix for the metadata-leader election stalls (#991) is in since v0.12.0-rc.1. The row stays partial until a full 24-hour campaign with the fix is green.
    - B4 is met: the first nightly after #995 ran all three platform legs green.
    - A5: the first nightly after #994 passed every mutation leg, but its `audit_record` fuzz target found a crash (#1003): a line holding serde_json's reserved raw-value key read as a record but did not write back as JSON. VTOP never writes that key, and #1004 fixes the reader (above). The row stays partial until a nightly runs every target clean with the fix.
  - #706: who asked for a membership change is in the endpoint's audit record, not in a replicated entry. A membership-intent entry (subject 2) committed at level 9 would stop every v0.11.x voter in a cluster already at level 9, so it is deferred to a future feature level.
  - #726: the 72-hour engine soak against a v0.12.0 candidate has not run. #727: the 7-day cluster-plane soak has not run.
  - #730: no independent security review yet. #735: no runbook has been completed by someone who did not write it. #736: no scale run is committed. #737: no run on dedicated hardware. #738: no pilot.
  - #743: no format is frozen yet.
  - #752: group commit is off; its A/B on a release has not run.
  - #596, #744, #746 and #747: the head-to-head and cross-product comparisons are not complete.
  - #714: VTOP remains a prototype.
- **Downgrade** is supported only for what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests and the audit trail. Nothing else is promised.

## v0.12.0-rc.3 — a Kafka source that reads again as soon as a broker outage ends, and soaks that run the published release

The third release candidate of v0.12.0, published as a GitHub pre-release: the container image's `latest` tag stays on v0.11.2. It carries what was merged to `main` after v0.12.0-rc.2. VTOP is still a prototype: the bar for calling it more is #714. The [release gate](reference/release-gate.md), re-evaluated for this candidate, says where each criterion stands.

**Upgrade note: PostgreSQL 14 is no longer supported.** Move a ledger on PostgreSQL 14 to PostgreSQL 15 or later before upgrading to this release (details below).

- **PostgreSQL 14 is no longer supported (#1009).** It left upstream support on 2026-11-12. v0.11.0 kept it and, as [Supported PostgreSQL versions](POSTGRES_DEPLOYMENT.md#supported-postgresql-versions) promised, v0.12.0 drops it: the state-store matrix runs PostgreSQL 15 to 18, nightly, and 15 and 18 on pull requests. The engine does not check the server's major when it connects, so it still starts against PostgreSQL 14, untested there. Moving a ledger between majors (`pg_upgrade`, or a dump from one major restored into another) is PostgreSQL's own procedure and is not covered by the matrix. A SQLite ledger is not affected.
- **Kafka source: reading resumes as soon as a broker outage ends (#1021).**
  - While the engine is cut off from its brokers, librdkafka queues a transport error event (broker transport failure, all brokers down, a failed resolve) for each connection attempt that fails. A read pass ended at the first such event, so it consumed one per read cycle, and after the outage the source worked through the backlog one cycle at a time before it read a record. In a soak smoke run, a 20-second partition between the engine and the broker left the engine reading nothing for about four minutes.
  - A pass now drains those events, which librdkafka treats as non-fatal (it reconnects on its own), and reads the records behind them in the same pass, within the pass's existing deadline. It logs one info line with the count. A pass that drains transport errors and gets no record still fails, as before, because the broker is still unreachable; a fatal or any other error still ends the pass at once.
  - The soak smoke that found the stall passed on the fix's final head.
  - The stall delayed reading and lost nothing: Kafka offsets are still committed only after the batch is `VERIFIED`, and the source's cursors and offset commits are unchanged.
- **Security tests: seven test gaps in the threat map closed (refs #730).** Section 17.9 of the [security model](SECURITY_MODEL.md) now lists five gaps (A14, K2, K8, S2 and the new R8). None of this is an independent review, which has not been commissioned (#730).
  - CI fails a workflow action that is not pinned to a full commit SHA with its version beside it (A23), and a rendered Helm chart whose pod or container can run as root, write its root filesystem, escalate privilege or add a capability; the image's configured user is checked not to be root (A24) (#1006). No chart template or value changes.
  - The Kafka gateway closes a silent session at its idle timeout and frees the slot (K5), and answers a Metadata request that repeats a topic name with one entry per name (K9) (#1008).
  - On the cluster planes: a TLS peer outside a range's followers and `transfer_peers` is refused a sealed-segment transfer (R2); a native session over `max_sessions` is refused and counted (N5); the metadata and replica planes refuse a client with no certificate or one from another CA (T1) (#1011). A new row, R8, records a known gap: a replica-plane write is bound to the replica set and the granted epoch, not yet to the node that holds the range's lease.
  - Tests and CI only: no product code changed.
- **The local directory upload backend (`localfs`) is a preview, not experimental (#1017).** The two conditions its label waited on are met: a write is fsynced, renamed into place and its directory fsynced before it is reported done (#827, in v0.10.3; on Unix, which every release target is), and a power-loss test checks that against a model of what the disk keeps (#869). Preview means what it means for every preview component on [Component status](reference/component-status.md): built, tested and meant to ship, used with the source data retained and a scheduled scrub, and it may still change in a minor release. It does not promise more durability than the filesystem and device give an `fsync`, support on a network or FUSE filesystem, retention or immutability (`upload.object_lock` stays refused for it), or a resumable large write. Not yet shown: a power cut on real hardware (the power-loss test is a model), an engine crash-sweep leg that archives to it, or what the syncs cost a write. It stays preview at 1.0. No code, config key or default changes.
- **Docs that match the code (#1010).** Claims the code had moved past are corrected in the README, `docs/COMPARISON.md`, the known limitations, the data-safety register and the component status page (the Kafka-client failover figures with release binaries, the scale harness that exists but has no committed run, the soak's disk-full fault, the local directory backend's fsyncs). The docs build now asks GitHub about every reference on a component's *Open criteria* line and fails when it names a closed issue or an unmerged pull request.
- **Soaks, smoke and nightly runs.**
  - Both release-gating soaks can run the published release instead of a build of the checkout: the 72-hour engine soak pulls the release's image, pins it by digest and verifies its signature, and the cluster soak fetches the release's archive and checks it as the compatibility matrix does. Each records what it ran in its evidence (#1007; refs #726, #727).
  - The cluster soak's 12-minute smoke runs nightly and on dispatch, on binaries built in release mode (#1019). One green night says nothing about how often it passes; it is not the 7-day evidence.
  - The ignored data-plane fault matrix and the delete race stress test run nightly, the stress test on tmpfs, ext4 and overlay (#1012).
  - A live-chaos lane runs the data-plane and Kafka-gateway scenarios with group commit on, nightly (#1018). It is evidence for #752; group commit stays off by default.
  - The S3 multipart resume cases, which inject faults through a local forwarder, can run against a TLS store: the forwarder is the test process's HTTP proxy, so the backend signs the store's own host, and it relays each request over TLS verified against the system trust store. The AWS leg runs them at its next run; until then resume is shown on the lab's servers only (#1029).
  - Every hosted Linux job runs on `ubuntu-24.04` instead of `ubuntu-latest`, whose 26.04 image on one of GitHub's fleets had no Ubuntu package source and failed the build-dependency step at random (#1026).
  - A failing nightly (fuzz crash, compatibility matrix, extended tests) comments on an open tracking issue instead of opening a new one (#1027).
- **Upgrade and compatibility tests (refs #743).**
  - A rolling upgrade under load, nightly and on dispatch in the Compat workflow, never on a pull request (#1022). Live-chaos scenario 34 rolls three metadata voters and three data nodes, one at a time, from the previous release to this build, and from the one before through the previous one, while a producer writes, and requires every acknowledged record to read back byte for byte with both history checkers clean. An engine swap hands a released `vtopctl run`'s SQLite ledger, consumer group and bucket to this build while Kafka is written (the previous release stopped by `SIGKILL` with a batch in flight, the one before by `SIGTERM`), and requires the commit rule, a clean `audit-coverage --check-storage` and `scrub`, and every record in the store. A third engine-swap leg runs the previous release on a PostgreSQL ledger, killed with a batch in flight, with this build's `vtopctl migrate` as the operator step before it takes over and the previous release reading the ledger back after it drains; the release before that is covered on PostgreSQL at rest only, by the `ledger-postgres` cell. The four SQLite and rolling legs passed in a dispatched run and in the nightly run on main, and the PostgreSQL leg in a dispatched run on its branch.
  - Fixtures written by the v0.11.2 release binaries: a SQLite ledger, segment directories, a metadata directory at feature level 9 and 0.3 and 0.4 manifests with receipts, each with its provenance, read by this build's tests; and a workflow that writes a release's fixtures from its published, signature-checked binaries (#1024). No format is frozen by it.
- **Guides.** For the file source's `whole_file` mode, a [verified migration](operate/verified-migration.md) of a finished file estate and a [science archive](operate/science-archive.md) for instrument data, each with an example profile, and a test that with `whole_file`, no compression and SHA-256 the archived object's digest is the source file's `sha256sum` (#1035). For edge sites, [industrial edge sites](deploy/industrial-edge.md) with an example profile and systemd limits, [OT network placement](deploy/ot-network-placement.md), and [store credentials, private CAs and proxies](deploy/store-identity.md), with tests that a `credential_process` profile signs the requests and that an `https://` store is reached through `HTTPS_PROXY` and trusted only by the CA `SSL_CERT_FILE` names (#1036). What each guide does not show is listed on its page and in the [known limitations](reference/limitations.md); the work they name is planned for v0.13 (below). No engine code, config key or default changes.
- **Fixes from review findings left open on merged pull requests (#1028, #1030, #1031, #1032, #1033, #1034).** Each finding was checked against `main` and fixed, answered as already fixed, or declined with a reason. The ones that change what a binary does:
  - Replica plane: a follower holding an acknowledged prefix ahead of a record it disputes truncates from the first differing record, not from the request's base, so it drops the record no quorum acknowledged and keeps the prefix; a round whose acknowledgement was lost is resent rather than pruned on reconnect, and a republished, unchanged mark is sent again (#1033).
  - SQLite ledger: a prune pass with nothing to delete still returns free pages of a ledger created in `auto_vacuum = INCREMENTAL` (#1033).
  - Metadata admin plane: a bootstrap or membership change sent in the request-id form `vtopctl meta` uses since #706 counts as a write, so a plaintext caller gets the anonymous-write warning the older forms get (#1033).
  - File source, rotated files: a committed row is taken as this file renamed only when its directory is on the file's filesystem (a directory that is gone answers no). Inode numbers are per filesystem, and before, with patterns over more than one filesystem, a row from another one with the same inode number, whose first page and end page the file matched, could resume an unrelated file past bytes that were never archived. A file matched under two or more new names is resumed under none of them and read from byte 0, which can archive bytes twice but never skips any (#1030). This is a data-safety bug (a lost range, derived from the code, not observed), carried by v0.12.0-rc.1 and v0.12.0-rc.2; it is in the [data-safety register](reference/data-safety-register.md), and the quiet period restarts from 2026-12-08.
  - `vtopctl meta audit-tail`: a read stopped at the page limit says nothing was written and gives the `--after-index` the read started from; it used to give the last index fetched, so a retry would have skipped the entries never exported (#1030). `vtopctl audit list` prints a line holding serde_json's reserved key exactly as stored (#1033).
  - Kafka gateway: decompressing a gzip batch reads into one 64 KiB buffer and copies out only what each read returned, so a stream of many tiny gzip members no longer costs work quadratic in its output (#1028).
  - The soak driver verifies a release image's signature before it runs the image's binary (#1034). The rest change tests, benchmark tooling, generated pages, CI and docs.
- **Tests.** The data node's stream-wait tests hold their dead peers' ports for the whole test, so another test cannot bind the port and answer for a peer that should be down (#1016). That race failed the v0.12.0-rc.2 release run's test step; it is a test bug, and no product code changed.
- **Benchmarks.** Every generated comparison page states that the maintainers of the other tools it names have not reviewed its configurations or results, where to send corrections, and where each tool's configuration is committed (#1013). No measured number changes.

**Upgrading from v0.12.0-rc.2.** From v0.12.0-rc.1 or v0.11.2, read the [v0.12.0-rc.2](#v0120-rc2--a-licence-change-the-core-is-agpl-30-only-from-this-release-and-the-clusters-audit-tail-can-be-read-back) and [v0.12.0-rc.1](#v0120-rc1--manifest-04-by-default-a-post-quantum-key-exchange-on-the-cluster-planes-and-rotated-files-that-are-not-archived-twice) notes first: everything in them applies. Downgrade is not supported beyond what the compatibility matrix records (below).

- **Before upgrading: PostgreSQL 15 or later.** An engine whose ledger is on PostgreSQL 14 moves it to PostgreSQL 15 or later first (`pg_upgrade`, or a dump restored into the new major), then upgrades. The engine does not refuse a PostgreSQL 14 server; it is untested there. Nothing else in the ledger changes.
- **Order.** Replace the binaries or the image of every archive engine, metadata voter and data node, in any order. No feature level, schema marker, Raft entry, snapshot key, default or frame between nodes changes, and there is no feature level to raise.
- **On the wire.** Nothing changes: no frame is added or changed on the native, replica, metadata or admin planes, and the Kafka gateway's protocol is as in v0.12.0-rc.2.
- **One-way changes.** None. Installing the binary takes no one-way step: no schema marker, snapshot, Raft entry or ledger format changes.
- **Config keys an engine older than v0.12.0-rc.3 ignores** (`scripts/config-keys-since.py v0.12.0-rc.2`): none. No `config.yaml` or `streams.yaml` key was added, and the cluster-plane role configs are as in v0.12.0-rc.2.
- **Behaviour changes to check before upgrading.**
  - Kafka source, during an outage that has not ended: a read pass now waits out its poll window while it drains transport error events, instead of failing on the first. It still fails, and the read-error metric and the `adapter read pass failed` warning still fire once per pass. When it drained more than one event and the error that ended the pass is itself a transport error, the error says how many (`kafka poll error: ... (N transport error events this pass; librdkafka reconnects on its own)`); a fatal or other error that ends a pass after transport errors is reported as itself, without the count or the reconnect note (#1030). After the outage, an info line, `kafka source passed over transport error events queued during a broker outage and read on`, counts what the recovering pass drained.
  - The local directory backend's status label is `preview`; nothing it does changes.
  - File source: a file found under two or more new names after a rotation is read from byte 0 under each, where an earlier build could resume one of them at a committed row's end (#1030). Expect duplicate objects for such a file, never a gap.
  - `vtopctl meta audit-tail` stopped at its page limit: retry with the `--after-index` the error now gives (#1030).
- **Not in this release.** Group commit on by default (#752). Who asked for a membership change, committed in the replicated log at a new feature level (#706).
- **Helm chart 0.7.5** (from 0.7.4; `appVersion` 0.12.0-rc.3). No template or values change.
- **Known open.**
  - The [release gate](reference/release-gate.md) re-evaluated for this candidate: 18 met, 8 partial, 4 not met.
    - A4: no full 24-hour chaos campaign has run with the fix for the metadata-leader election stalls (#991, in v0.12.0-rc.1). The row stays partial until one is green.
    - A5: no fuzz nightly has run every target clean since the `audit_record` reader fix (#1004, in v0.12.0-rc.2). The row stays partial until one does.
  - #706: who asked for a membership change is in the endpoint's audit record, not in a replicated entry; that needs a new feature level and waits for it.
  - #726: the 72-hour engine soak against a v0.12.0 candidate has not run. #727: the 7-day cluster-plane soak has not run. Both soaks can now run this release as published (#1007).
  - #730: no independent security review yet. #735: no runbook has been completed by someone who did not write it. #736: no scale run is committed. #737: no run on dedicated hardware. #738: no pilot.
  - #743: no format is frozen yet.
  - #752: group commit is off; its A/B on a release has not run.
  - #596, #744, #746 and #747: the head-to-head and cross-product comparisons are not complete.
  - #714: VTOP remains a prototype.
- **Downgrade** is supported only for what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests and the audit trail. Nothing else is promised.

## v0.12.0-rc.4 — group commit on by default for the data node

The fourth release candidate of v0.12.0, published as a GitHub pre-release: the container image's `latest` tag stays on v0.11.2. It carries what was merged to `main` after v0.12.0-rc.3: one behaviour change, group commit on by default for the data node, with the measurements that decided it, and a test fix. It is the candidate the 7-day cluster-plane soak (#727) runs on, so that the soak runs the data node as it will ship. VTOP is still a prototype: the bar for calling it more is #714. Nothing merged since v0.12.0-rc.3 moves a criterion of the [release gate](reference/release-gate.md), which stands as evaluated on 2026-12-11.

**Upgrade note: group commit is on by default for the data node.** A follower config with a `group_commit:` section that does not say `enabled: false` (an empty `group_commit: {}`, or tuning keys alone) now stops the node at startup. Check every data node's config before upgrading, and set `group_commit: { enabled: false }` on a leader, candidate or standalone node that should keep one fsync and one replication round per request (details below).

- **Group commit is on by default for the data node (#752, #1020).**
  - A leader, candidate or standalone data node whose config has no `group_commit:` section, or a section that does not set `enabled`, now lets concurrent produce requests on its range share one fsync and one replication round, with natural batching (`max_delay_ms` 0, so a lone request waits for nothing) and the coordinator's bounds (1,024 records or 1 MiB per group, 256 requests queued). Each request is still acknowledged only after its group's fsync and a quorum covering its offsets. `group_commit: { enabled: false }` is the previous path.
  - A follower never takes a produce request. It still ignores a section that says `enabled: false` and refuses one that enables group commit, and a section that leaves `enabled` out now follows the default, so it is refused too.
  - It turned on after the evidence gates in #752 held, measured with it on and off on the same host (below).
- **Benchmarks: the group commit A/B and its crash stage (#1039).** One Amazon EC2 c6i.4xlarge with every replica's data on one EBS gp3 volume (180 GiB, 3,000 IOPS, 125 MiB/s), node containers at 2 CPUs and 2 GiB; each stage verified the release archive and the published image digest before it ran.
  - Throughput and latency on v0.12.0-rc.2, one partition, 3 repetitions, 100 B and 1 KiB records: with it on, 0.98x to 1.00x of off at 1 and 2 producers, with p50 and p99 no worse within run-to-run noise; 1.19x to 1.21x at 4 producers; at 16 producers off failed every saturation repetition on client delivery timeouts (nothing acknowledged was lost), while on completed all six. Every rate is bound by the one gp3 volume all three replicas fsync to, so the absolute figures are not comparable with the committed laptop run; what the run compares is off against on.
  - Crash stage on v0.12.0-rc.3: 30 power-loss crashes (dm-flakey `drop_writes`) per configuration at 200 records/s of 1 KiB, group commit off and on: 30 of 30 ok in each, 0 acknowledged records lost, 0 duplicates, no manual repair, and the unsynced canary lost in every crash, so the fault did drop unflushed writes. Zero of 30 bounds the chance of a lossy crash to 9.5 % at 95 % confidence per configuration. The page is [Group commit crash, v0.12.0-rc.3](benchmarks/kafka-crash-group-commit-v0.12.0-rc.3.md).
  - Live chaos on v0.12.0-rc.2 with it on: scenario 25 (the leader killed under four producers, 16,000 records read back byte-exact) and scenario 23 (1,660 acknowledged records read back byte-exact after two failovers) passed.
  - The runs are committed under `benchmarks/measurements/752-group-commit-ab/`. No throughput page is generated from them: the README's Kafka chart is drawn from the laptop run, which they do not replace.
  - The crash page generator wrote "VTOP vs Apache Kafka", Kafka's image and client and Kafka-only limits on every crash page, also for a run without Kafka. It now takes the title, the chart headers, the footer and the limits from the configurations the run had; the v0.11.1 crash page regenerates byte-identical.
- **Tests.** The file source's tests make FIFOs with `mkfifoat(2)` instead of running `mkfifo`, so no test in that binary starts a child process on Linux, and a guard test fails if one does (#1038). A spawned child held a copy of a descriptor another test had just closed, the kernel refused the write lease the delete needs, and the delete test kept the file. That race failed the v0.12.0-rc.3 release run's test step once; it is a test bug, keeping the file was the safe outcome, and no product code changed.

**Upgrading from v0.12.0-rc.3.** From v0.12.0-rc.2, v0.12.0-rc.1 or v0.11.2, read the [v0.12.0-rc.3](#v0120-rc3--a-kafka-source-that-reads-again-as-soon-as-a-broker-outage-ends-and-soaks-that-run-the-published-release), [v0.12.0-rc.2](#v0120-rc2--a-licence-change-the-core-is-agpl-30-only-from-this-release-and-the-clusters-audit-tail-can-be-read-back) and [v0.12.0-rc.1](#v0120-rc1--manifest-04-by-default-a-post-quantum-key-exchange-on-the-cluster-planes-and-rotated-files-that-are-not-archived-twice) notes first: everything in them applies. Downgrade is not supported beyond what the compatibility matrix records (below).

- **Before upgrading: check every data node's `group_commit:` section.**
  - A follower config with a `group_commit:` section that does not say `enabled: false` stops the node at startup: set `enabled: false` in it or remove it. A follower config without the section is unaffected.
  - A leader, candidate or standalone config without the section, or with one that does not set `enabled`, runs group commit from this release. To keep the previous path, one fsync and one replication round per request, set `group_commit: { enabled: false }`.
  - The Helm chart writes no `group_commit:` section and has no value for one, so its data pods (candidates or standalone ranges) run with group commit on after the upgrade.
- **Order.** Replace the binaries or the image of every archive engine, metadata voter and data node, in any order. No feature level, schema marker, Raft entry, snapshot key or frame between nodes changes, and there is no feature level to raise. The one default that changes is the data node's group commit.
- **On the wire.** Nothing changes: no frame is added or changed on the native, replica, metadata or admin planes, and the Kafka gateway's protocol is as in v0.12.0-rc.3.
- **One-way changes.** None. Group commit changes no on-disk format: it is a config setting, and `enabled: false` turns it off again. Installing the binary takes no one-way step.
- **Config keys an engine older than v0.12.0-rc.4 ignores** (`scripts/config-keys-since.py v0.12.0-rc.3`): none. No `config.yaml` or `streams.yaml` key was added, and the cluster-plane role configs have the same keys as in v0.12.0-rc.3; only the data node's `group_commit.enabled` default changes.
- **Behaviour changes to check before upgrading.**
  - A data node with group commit on logs `group commit on for range ...` at INFO at startup, exports `vtop_broker_group_commit_enabled` 1 and the `vtop_broker_group_commit_*` series, and answers a produce request `Overloaded` (retryable, nothing appended) when 256 are already queued for a group. Dashboards and alerts on those series start to see data.
  - A follower config whose `group_commit:` section leaves `enabled` out is refused at startup (above).
- **Not in this release.** Who asked for a membership change, committed in the replicated log at a new feature level (#706).
- **Helm chart 0.7.6** (from 0.7.5; `appVersion` 0.12.0-rc.4). No template or values change.
- **Known open.**
  - The [release gate](reference/release-gate.md), as evaluated for v0.12.0-rc.3 on 2026-12-11: 18 met, 8 partial, 4 not met.
    - A4: no full 24-hour chaos campaign has run with the fix for the metadata-leader election stalls (#991, in v0.12.0-rc.1). The row stays partial until one is green.
    - A5: no fuzz nightly has run every target clean since the `audit_record` reader fix (#1004, in v0.12.0-rc.2). The row stays partial until one does.
  - #706: who asked for a membership change is in the endpoint's audit record, not in a replicated entry; that needs a new feature level and waits for it.
  - #726: the 72-hour engine soak against a v0.12.0 candidate has not run. #727: the 7-day cluster-plane soak has not run; it runs on this candidate.
  - #730: no independent security review yet. #735: no runbook has been completed by someone who did not write it. #736: no scale run is committed. #737: no run on dedicated hardware. #738: no pilot.
  - #743: no format is frozen yet.
  - #596, #744, #746 and #747: the head-to-head and cross-product comparisons are not complete.
  - #714: VTOP remains a prototype.
- **Downgrade** is supported only for what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests and the audit trail. Nothing else is promised.

## v0.12.0 — the v0.12.0 release candidates, released

The final release of v0.12.0. Its engine code is that of v0.12.0-rc.4: it is cut from the `release/v0.12.x` branch, and nothing in `crates/`, `Cargo.toml`, `Cargo.lock`, `docker/` or `deploy/` changed after v0.12.0-rc.4 apart from the version. Everything in the [v0.12.0-rc.4](#v0120-rc4--group-commit-on-by-default-for-the-data-node), [v0.12.0-rc.3](#v0120-rc3--a-kafka-source-that-reads-again-as-soon-as-a-broker-outage-ends-and-soaks-that-run-the-published-release), [v0.12.0-rc.2](#v0120-rc2--a-licence-change-the-core-is-agpl-30-only-from-this-release-and-the-clusters-audit-tail-can-be-read-back) and [v0.12.0-rc.1](#v0120-rc1--manifest-04-by-default-a-post-quantum-key-exchange-on-the-cluster-planes-and-rotated-files-that-are-not-archived-twice) notes is in it, and the container image's `latest` tag moves to 0.12.0. VTOP is still a prototype: the bar for calling it more is #714.

- **Not in this release.** The bounded file read pass (#1046), which takes in a bounded number of files and bytes per pass after the sizing run on v0.12.0-rc.4 ran out of memory at 1,000,000 files, was only on `main` then; it ships in v0.12.6. The [sizing page](operate/sizing.md) is the tested range: files of 4 KiB archived to their end up to 100,000.
- **Soaks.** The 72-hour engine soak (#726) on v0.12.0-rc.3 and the 7-day cluster soak (#727) on v0.12.0-rc.4 were still running when this release was cut; their verdicts are posted on their issues, and a finding ships in a v0.12.x patch release.

**Upgrading from v0.12.0-rc.4.** Replace the binaries or the image. No config key, format, frame or feature level changes, and there is no one-way step. From v0.11.2 or an earlier candidate, read the candidates' upgrade notes first: everything in them applies, including group commit on by default for the data node from v0.12.0-rc.4.

## v0.12.1 — a data node restarts after a crash or a full disk cut its epoch journal short

A patch release on `release/v0.12.x`, cut from v0.12.0 with one fix (#727, PR #1061; on `main` as PR #1057). VTOP is still a prototype: the bar for calling it more is #714.

- **A data node restarts after a torn producer epoch journal (#727).** The 7-day cluster soak on v0.12.0-rc.4 found it: a full disk cut the last entry of data-1's producer epoch journal short, and every restart after that stopped with "producer epoch journal is corrupt: journal has a torn epoch entry", so the node stayed down for the rest of the run. No acknowledged record was lost, and every safety check of that run passed. An entry is written and synced before any record of its epoch is acknowledged, so a partial last entry was never acknowledged; it is now cut off at startup, the cut synced to the file and its directory, with a WARN naming the file and the bytes removed. Real damage is still refused and left as found. The fencing-epoch journal gets the same recovery of a partial header, and its existing torn-tail cut now logs a WARN. The crash sweeps that counted "refuses to open" as a pass now require a reopen.
- **Tests.** The compatibility matrix's SQLite upgrade cell now keeps the vacuum mode the release created its ledger in (#1060): v0.12.0 is the first release that creates it in INCREMENTAL, and the cell had assumed NONE.
- **Known issue, not fixed here (#727).** The same soak shows the resident memory of the metadata nodes growing slowly: by 83% to 107% over the last 80% of the seven days, to a peak of 226.9 MiB. It is about 2 MiB an hour while all ranges were healthy, and no acknowledged record is involved. Two causes were found afterwards and are fixed in v0.12.2: a log read allocated the whole log chunk, up to 8 MiB, for every entry it read (PR #1072; about 0.55 MiB an hour by calculation, not measured on a node), and, after a data node went down at about hour 11, a refused candidate minted about 565 epochs an hour, each leaving a record that metadata keeps (PR #1071; that is the growth after hour 11, not the early growth). Less than half of the early growth is explained by either. With both fixes, three metadata nodes that only renew leases level off at about 36 MiB over 100,000 commands (peak 42 MiB; a measurement on a release build with four ranges and no failovers, PR #1082). No 7-day run has confirmed it yet.

**Upgrading from v0.12.0.** Replace the binaries or the image. No config key, format, frame or feature level changes, and there is no one-way step. A follower whose epoch history a failed write marked broken still needs `vtopctl node repair`.

## v0.12.2 — a node refuses a data directory that lost its segments, a range nobody can lead stops minting epochs, and a lost replica disk is written down

A patch release on `release/v0.12.x`, cut from v0.12.1 with nine fixes from `main`, taken in two sets (PR #1085 and PR #1092). They come from the 7-day cluster soak (#727) and from the review that followed it. VTOP is still a prototype: the bar for calling it more is #714. This release does not close #727.

**What an operator must know first.**

- **A replica's lost disk is not covered by the guarantee, and v0.12.2 does not fix that.** Every release up to and including v0.12.2 can lose acknowledged records when a replica comes back on a disk that was lost, replaced or restored from an older copy. The conditions are on [A replica's disk was lost](operate/lost-replica-disk.md). It was found by reading the code and reproduced in a test that runs the real promotion and replication code over simulated disks. It has not been seen in operation. v0.12.2 closes one way into it (the next bullet) and adds the steps to follow (PR #1079, #1084, #1090).
- **A data node now refuses to start on a directory that lost its segment files (#727, PR #1078).** A node whose `epochs`, `committed-floor` or `fencing-epochs` file is still there, with no segment file beside it, or whose log ends below its `committed-floor`, used to open an empty range and vote in elections. An empty replica agrees with every candidate, so it could help a shorter replica win and hide records that were acknowledged. The node now stops and says so. The error names the directory and the file, and says to rebuild the replica from the range's leader with `vtopctl node repair --seal-tail`. A node that is running today on such a directory can be refused at its next start. Do not delete segment files to make room on a full disk, and do not copy files in from another replica to get past the error.
- **A node also refuses a directory that an unfinished `vtopctl node repair` began to fill and copied nothing into (PR #1078).** Run the same repair again, with the same `--into` and `--seal-tail`; it goes on where it stopped. This also applies to a directory where an earlier release's repair copied nothing.
- **The refusal is not a complete answer to a lost disk.** A replica started on a new, empty directory has none of these files and is not refused. For that case, follow the steps on the page above.
- **A range can now wait for a long time without a leader, and does not wear out its history while it waits (#727, PR #1071).** A replica whose promotion was refused used to take the lease again every few seconds. In the soak this made about 565 epochs an hour, 87,021 in all. Every epoch is an entry in the epoch history of each live replica, which holds 4,096 and is marked broken by the next one. So the loop destroyed the last intact history. Now the replica asks the other replicas again on every poll, which mints nothing, and takes the lease as soon as their answers let it lead. With nothing new to go on, it takes the lease after 5 minutes, then 10, 20 and 40, then once an hour. The log line "this replica is not campaigning" gives the reason and the time to the next attempt. The new gauge `vtop_broker_campaign_withheld{topic,range}` is 1 while it waits. The epochs it stops minting are the part of the metadata nodes' memory growth that the soak showed after hour 11; they do not explain the growth in the first hours, which the fix for PR #1072 below explains in part.
- **A remote PostgreSQL server reached through a loopback host is refused without `sslmode=verify-full` (PR #1077).** If the connection string has a `hostaddr`, or the environment has `PGHOSTADDR`, that address is the one dialed. A URL that names `localhost` with a `hostaddr` on another machine is a remote connection. The engine and `vtopctl` refuse it at start without `sslmode=verify-full`. Releases up to v0.12.1 looked only at the host and allowed it. Check for a stray `PGHOSTADDR` if a local URL is refused after the upgrade.

**Fixes.**

- **A data node refuses a directory that lost its segments (#727, PR #1078).** Described above. A repair that copied a finished set of records but ended a few records behind the leader is now audited as `success` (`node.repair`), with `after.next_offset` and `after.remaining_gap`; it was `failure` before. Exit codes and the JSON output are the same. `vtopctl node repair` without `--seal-tail` now warns that the copy can end before records the replica once acknowledged, and no longer says to start the node unless the copy reached the leader's last record. The docs name the range's leader as the only source of a repair; a replica other than the leader refuses it. Looking for these files fails closed: an I/O error stops the start.
- **A producer's retry window is bounded, and a follower takes a producer's older epochs again (#727, PR #1075).** The 7-day soak passed its 96 MiB data-directory ceiling while retention held the records at 64 MiB. The rest was `.producers` sidecars: windows were kept for every epoch of a producer, and the soak's producer takes a new epoch for each session. One data node reached 159 MiB. Now a producer keeps its newest 65,536 records across its epochs, newest epoch first, and an older epoch keeps its 52-byte summary. This is for v2 ranges. It does not bound v1 ranges, the default, which store each epoch as a separate producer, and it does not bound the number of distinct producers, which includes every restart of an idempotent Kafka client. Sidecars are not counted toward the retention bound. For the soak's settings a range should settle near 112 MiB; that is a calculation, not a measurement. A sidecar written by an earlier release is read as it is and goes when its segment does ([what a range takes on disk](NATIVE_BROKER_ARCHITECTURE.md#what-a-range-takes-on-disk)).
- **A follower that crashed while it was refilling across a producer's new session no longer stays behind (#727, PR #1075).** In v0.12.1 a follower that is behind gets up to 1,024 records in one batch, which can cover several epochs of a producer. It syncs each epoch to its journal as it goes and commits the records once, at the end. A crash in between left the journal ahead of the log. The leader then resent the older epoch's records, and the follower refused them as `Fenced` in every session after that. The range had lost redundancy, not acknowledged records. It was found by reading the code and reproduced in a test; the first logs of the 7-day run do not show it. Before a follower acknowledges a request that its tail already covers, it now compares the records, instead of skipping the check for a record older than the window. When the place to cut the log is inside a sealed segment, the follower refuses the request and stays behind until it is rebuilt with `vtopctl node repair` into a new, empty directory. That takes at least 65,536 newer records of the same producer that no quorum acknowledged.
- **A range whose first segment was never finished opens again (#727, PR #1073).** A crash or a full disk while the first segment was created could leave a short header, or a whole header with no commit boundary. The node refused the range and stayed down. It now finishes the creation when the file is exactly a prefix of the header it would write, nothing else is in the directory, and no file that only an opened range writes exists. It prints a `first_segment_unfinished` line with the range, the file and what it did. Anything else is refused as before and left as found. Both repairs of an unfinished segment now write the header again before the boundary.
- **A metadata node reads only the log entries it was asked for (#727, PR #1072).** It read the whole chunk file, up to 8 MiB, for each entry. The cost of one renewal grew with the log. It is one cause of the metadata nodes' memory growth in the 7-day soak of v0.12.0-rc.4, with the epoch loop above (#1071): see the known issue in the v0.12.1 notes. By calculation it is about 0.55 MiB an hour of the roughly 2 MiB an hour of the early growth, which has not been measured on a node, and less than half of that growth is explained by the two fixes together. With both, three metadata nodes that only renew leases level off at about 36 MiB over 100,000 commands (peak 42 MiB; four ranges and no failovers, PR #1082). No 7-day run has confirmed it yet. There is no change to the log format, the wire or the replicated state.
- **Docs (PR #1079, #1084, #1090).** The new page [A replica's disk was lost](operate/lost-replica-disk.md) says what the cluster promises and what that assumes, the steps for a lost or replaced disk, and the same steps on Kubernetes with the Helm chart, with the two manifests as files of their own. The operator runbook now names the leader as the source of a repair.

**Known open in v0.12.2.** These are not fixed in this release. Each has the workaround that is given here.

- **An empty replica can still help elect a leader that lacks acknowledged records.** A replica started on a new, empty disk counts in an election at its own low offset. Keep such a replica stopped until the range has a leader that holds the records, and rebuild it from the leader. The fix is in #1091, not in this release. What to do and what not to do is on [A replica's disk was lost](operate/lost-replica-disk.md).
- **A full disk on a data node can leave a replica marked broken** until `vtopctl node repair` rebuilds it. The fix is in #1080, not in this release. An epoch history marked broken by a failed write still needs `vtopctl node repair` before the replica counts toward a promotion ([Epoch history after a failed write](EPOCH_HISTORY_AFTER_A_FAILED_WRITE.md)).
- **A metadata node whose disk is full stays up without working.** Its Raft core stops and it goes on answering every request with an error. Stop the node at once, and start it when there is room. The fix is in #1083, not in this release.
- **A refused `vtopctl node reconfigure-range` on a directory without a range leaves `.vtop-repair-lock` in it.** Since v0.12.2 a data node refuses to start on a directory with that file and no segment (PR #1078), with advice about a repair that never ran. If no repair was ever run on that directory, delete the file. The fix is in #1093, not in this release.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix is in #1081, not in this release.
- **In a v1 range, a leader that was rebuilt by `vtopctl node repair` can hold a record of a producer session that had already been replaced.** See the first item of the upgrade steps below.

**Upgrading from v0.12.1.** Replace the binaries or the image, one node at a time. No config key, format, frame or feature level changes, and there is no one-way step. The image's `latest` tag moves to 0.12.2. From an earlier release, read the notes of every release in between first. Each rule below applies on a node as soon as that node is upgraded.

1. **A v1 range may already hold a stale producer's record.** In v0.12.1, a leader rebuilt by `vtopctl node repair` had no record of producer epochs. In a v1 range it could accept a record from a producer session that had already been replaced. If a quorum took that record, the range's log holds an older epoch after a newer one, and it stays that way. From v0.12.2, a follower that has to refill across that point refuses the record and stays behind. The log of the follower itself says nothing. The range's leader prints, at most once every 10 seconds: `warning: replica <node id> at <address>: it refused a catch-up append from this leader's log (Fenced: producer <id> epoch <n> is fenced: this replica's log already holds records of its epoch <m>, so the leader took a stale session's record); the session is retried (#881)`. The line can be missing while the leader still has the record in its memory buffer. The sign that is always there is on the leader's metrics: `vtop_broker_follower_durable_offset` for that follower stands still while the range takes writes, and `vtop_broker_follower_lag_records` grows. It does not recover by itself. Stop that follower and rebuild it into a new, empty directory with `vtopctl node repair --seal-tail` from the range's leader; the repair copies the sealed segments as they are and does not repeat the check. Records in the log are not changed or lost by this. It was found by reading the code and has not been seen in operation. v2 ranges are not affected.
2. **Check that every data node starts.** A node that lost its segment files, or holds an unfinished repair, now stops with an error that says what to do. Follow the error. Do not delete files or copy them in from another replica.
3. **Check the PostgreSQL connection strings** of the engine and `vtopctl` for a `hostaddr` or a `PGHOSTADDR` that points off the machine. Use `sslmode=verify-full` for it.
4. **Expect a range that cannot be led to wait.** It no longer takes a new epoch every few seconds. It asks again on every `lease.poll_interval_ms`, and leads as soon as the answers allow it. Alert on `vtop_broker_campaign_withheld` and on `vtop_broker_promotion_refusals_total`. To end the wait, bring back a replica that holds the records, and use `vtopctl node promote-unproven` only if none can return.
5. **What does not repair itself.** A replica already marked broken (an epoch history that a failed write marked) still needs `vtopctl node repair`. A v1 follower that already holds a stale producer's record stays behind until it is rebuilt. Sidecars written before v0.12.2 are not rewritten; they go when their segment does. A lost disk is not covered (see the first item above).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.1.

**Downgrade.** Only what the compatibility matrix records for the previous release (the ledger, its digests and the audit trail). There is no one-way step. One case is known: the sidecars that v0.12.2 writes can remember less than v0.12.1 expects. v0.12.1 reads them, found by reading the code and not with a released binary, with one exception. If a node crashes in the middle of a segment roll and is started next with v0.12.1, v0.12.1 may refuse the range. v0.12.2 repairs this when the new segment was already created. If v0.12.2 refuses too, with "its tail was sealed without a successor", follow that entry in the [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures).

## v0.12.3 — a replica rejoins by itself after a full disk, a metadata node with a full disk ends its process, an empty replica no longer helps elect a leader that lacks acknowledged records, and a leader says why a follower refuses a stale producer's record

A patch release on `release/v0.12.x`, cut from v0.12.2 with six changes from `main` for #727: five fixes (PR #1080, #1083, #1088, #1091 and #1093), four of which (#1080, #1083, #1091 and #1093) v0.12.2 listed as known open, and alerts that reach the operator before a range's second failure (PR #1074). VTOP is still a prototype: the bar for calling it more is #714. This release does not close #727, and it does not make a replica's lost disk safe: it covers one case of it.

**What an operator must know first.**

- **A metadata node now ends its process when its Raft core stops (#727, PR #1083). Run every node under a supervisor that restarts it.** Any failed write in a metadata node's data directory, a full disk above all, ends the Raft core for good. Before, the process stayed up: `/healthz` stayed green and every read got an error that names no other node. A client that kept asking that node got nothing. A data node reads its lease before it renews it, so its lease ran out, and a full disk on the metadata leader could stop ranges whose own nodes were healthy. Now the process ends, with an error that names the cause and the action, and the clients move on to the other voters. Without a supervisor the node stays down after a full disk until somebody starts it. On a co-located node (`vtop-node node`), a full metadata volume therefore also stops the data replica, even when the replica's own volume has room. A range with a `lease` moves to another replica; one without is down until the node stays up. The data role drains as on SIGTERM, and hands its lease back when a metadata peer can commit that. `/readyz` is red from the stop on.
- **A range can now wait without a leader where v0.12.2 elected one and could lose records (#727, PR #1091).** After a lost disk, an empty replica no longer helps elect a leader once the range is known to have acknowledged records. The case is this. A leads, and A and B hold records up to 100. C is behind at 50. B's disk is replaced and B restarts empty. A goes down. An empty log agrees with every candidate, so B and C used to be a majority, C led, and records 50 to 99 were written over. Now C is refused. Bring back a replica that holds records, the last leader if you can. Use `vtopctl node promote-unproven` only if none can return. It loses every acknowledged record that the replica it names does not hold. It loses none if that replica was the last leader or the range was always this pair. The cases this does not cover are in "Known open" below and on [A replica's disk was lost](operate/lost-replica-disk.md).
- **What you see when a range waits (PR #1091).** The data node that is refused logs `refusing promotion: the range has acknowledged records, and the replicas in without_records hold none`, and while it waits, `the range has no leader and this replica is not campaigning for it`, both with `without_records`, the UUIDs of the empty replicas. `vtop_broker_promotion_refusals_total{reason="lineage_unproven"}` keeps rising and `vtop_broker_campaign_withheld` is 1.
- **Record the replica set of a range of two or four replicas with `vtopctl meta set-replica-set`, and grow a set with care (PR #1091).** A recorded set that has been led since still elects a leader beside one empty replica. An unrecorded one waits. When you grow a range from two replicas to three and no new leader appears, restart the old leader with the new set. The new replica is empty and does not count, and the old leader holds records its follower has not received. The same holds from three to four if a replica did not answer the last promotion before the change. To replace a member that is down or lost its disk, remove it first and add the new one after that.
- **The empty-replica rule applies on each data node as soon as that node is upgraded (PR #1091).** The candidate applies it. In a mixed cluster, an election whose candidate runs v0.12.2 or older still counts an empty replica.
- **Run `vtopctl node repair` only with the current epoch and the leader from metadata.** Right after a set change or an administrative grant, look the leader up again first: a leader that was just deposed can still serve a copy at its old epoch. This is true of every version.
- **A replica waits for a full disk and rejoins by itself (#727, PR #1080).** One refused write to the fencing-epoch journal used to mark the replica's epoch history broken, on disk, for good. Only `vtopctl node repair` cleared it, however soon there was room again. Now the replica takes no record while the journal owes a write: it refuses appends and fences with a retryable error, gives no vote, does not become leader and answers that its history is unknown. It writes again with the next request, fence or lease poll, and on a leader also by a timer (at once, then at most once a second). When the disk has room it rejoins, with no hole in its history, and nothing is moved aside. A replica that v0.12.2 or an earlier release marked broken stays refused: this release cannot tell whether its history has a hole. Two replicas that wait at once leave the range without a leader until one has space.
- **A leader says why a follower refuses a stale producer's record (#727, PR #1088).** When a follower's answer names a producer, the leader prints, at most once every 10 seconds for each range and follower: `warning: replica <node id>: it refused an append of range <topic>/<range id>, so the write is not acknowledged there (producer <id> epoch <n> is fenced: ...) (#727)`. Before, nothing said why the write got no majority. The existing line for a refused catch-up append has the same limit for each range and follower; before, one limit covered the whole process. Nothing about the protocol, the retry or what is acknowledged changes. The follower does not need the change; the leader does.
- **Three alerts are new for the fixes above, and one has new text.** `VtopEpochHistoryWritePending` (page, 5 minutes) fires while a replica waits for its disk, and clears by itself. `VtopMetaRaftStopped` (page) fires when a metadata node's Raft core has stopped in the last 10 minutes. On a node of v0.12.2 or older it fires until the node is stopped. `VtopMetaVoterMissing` (page, 10 minutes) fires when fewer voters run than the group has. It needs all voters of a group to be scraped under one `job`. `VtopEpochHistoryBroken` now means only "needs a repair". Each has a runbook section. The rule files `observability/prometheus/vtop-rules.yaml` and `helm/vtop/files/vtop-rules.yaml` carry them. The new gauge is `vtop_broker_epoch_history_write_pending`.

**Fixes.**

- **A replica rejoins by itself after a full disk refused its epoch journal (#727, PR #1080).** Described above. The rule is that no record is appended while the journal owes a write. The failed write is not the hole; the records taken after it, under a history that does not describe them, would be. The retry writes the whole journal to a new file and renames it into place, so a partly written entry is never built on. A repair from a leader that waits is refused before anything is copied. Start costs one more journal write for each range, one fsync, a rename and a directory fsync. Nothing is added to the append path while nothing is owed. A history marked broken for any other reason is still refused and cleared only by a repair: an entry the journal itself refuses (4,096 entries, or one that contradicts an earlier one), a log that is not where it stood when the write was refused, and any mark an earlier release left. In the cluster smoke, with the fix, the replica that the `disk_full` fault hits rejoined in 5 seconds at most in 7 of 7 faults; without it the same smoke failed. Not covered: a real full filesystem outside the smoke, a write that fails on a dying disk, and a run longer than the smoke.
- **A metadata node ends its process when its Raft core stops (#727, PR #1083).** Described above. An orderly stop, a voter that waits for `init` and a voter removed from the group do not count as a stopped core. The metadata log's tail is also fsynced when the log opens: after a failed fsync, a node that restarts could read back entries that are not on the disk and count them as stored. This costs two fsyncs per start and per snapshot install, and nothing on the append path. If an fsync fails and the entries are not cut out either, a restart without a reboot still counts them, and a power loss after that removes them. That was so before. A disk that is simply full is not affected, since it refuses the write itself. Live-chaos scenario 37 fills a metadata leader's disk (a real tmpfs, real processes): the process ends and says why, the other two elect a leader, and the same node catches up on the same directory when it has room. Not proven: a disk that returns I/O errors instead of ENOSPC on real hardware, the co-located shape with a really full disk (a unit test covers the order of the shutdown), and a long run. The cluster soak has no metadata disk-full fault yet.
- **A leader logs the refusal of a stale producer's record (#727, PR #1088).** Described above.
- **An empty replica is not counted in an election once the range is known to have acknowledged records (#727, PR #1091).** Described above. The answer of a replica that holds nothing (durable offset 0) is recorded with an unknown lineage, like any other answer that proves nothing, so the refusal is `lineage_unproven`, and it is counted, paced and logged like the others. What says that records exist: the highest boundary an earlier promotion recorded in metadata, or the highest committed offset the candidate itself has seen. If neither is above 0, empty answers count as before, so a new range elects at once. In a recorded set of an even size, an empty replica still counts, as before, if it is the only empty replica that answered and one of two things is true: the range has been led under the set with the leader's whole log on a majority of it, or the set has just grown and enough members that are known to be old, that hold records and that answered the last promotion before the change are up. In both cases every acknowledged record is on a member that is still counted. There is no wire, disk or metadata format change. A waiting candidate no longer takes an empty replica for a reason to campaign, so the wait does not spend epochs, and it looks past the empty replica at the others. The loss is a test over simulated disks, in the promotion crash sweep. A search over every set of 2 to 5 replicas holding 0, 1 or 2 records, every subset that answers and every candidate finds no election that loses a record with the rule, and finds lost records without it. It also runs with the real lease agents and metadata state machine, for 300 lease lifetimes without a leader and as a growth from one replica to two and three. No live scenario replaces a disk while the leader is down.

**What the empty-replica rule costs (PR #1091).**

- A replica that is empty because it never received a record is refused in the same way. With three replicas, one down and one empty, the third does not lead, even if it was the last leader.
- An even set that is not recorded in metadata has no exception: a pair with one empty replica waits.
- A range that has just grown can wait too, because the new replica is empty: from two replicas to three, if the old leader holds a record its follower had not received, or is down; from three to four, if fewer than two of the replicas that answered the last promotion before the change are up and hold no more than the candidate. Restart the old leader with the new set.
- A set counts as led only once a promotion found the leader's whole log on a majority of it. One promotion under load may not show that. A pair recorded that way waits after a lost disk until the follower has caught up and the leader has been restarted.

**Also in this release: #1093 and #1074.** Each bullet below is the whole of one change.

- **A refused `vtopctl node reconfigure-range` leaves no repair lock (#727, PR #1093).** It looks for a range before it creates `.vtop-repair-lock`, so it no longer leaves the file in a directory without a range, or beside a first segment that was cut short. Since v0.12.2 that file stops the first start of a data node, with advice about a repair that never ran. This does not remove a lock that an earlier release left. If `.vtop-repair-lock` is there, no repair was ever run into that directory, and it is the only file in it, delete it.
- **Six more alerts tell you while a range has lost one replica, instead of after the second failure, and the series behind them (#727, PR #1074).** In the 7-day soak one replica could no longer vote from about hour 5, and takeovers were refused from about hour 11, and no rule said so. `VtopFollowerDisconnected` (ticket): a follower has no lasting replication stream and is not gaining on the leader, for 2 minutes. `VtopRangeShortOfReplicas` (page): followers are missing and the leader could not lose another replica and still commit, for 10 minutes. `VtopRangeWithoutLeader` (page): no replica of a range reports that it leads, for 2 minutes. `VtopFencingEpochChurn` (page): more than 30 fencing epochs in an hour, for 5 minutes. `VtopPromotionsRefused` (page): takeovers of a range keep being refused, for 10 minutes. `VtopMetaStateGrowing` (ticket): the metadata state gained over 1,000 records in 6 hours and over 100 in the last hour, or its snapshot is over 64 MiB, for 2 hours. Each has a runbook section, and the lab's Grafana rule "Follower disconnected" now uses the expression of the first. `VtopFollowerDisconnected` fires during a planned restart that takes longer than 2 minutes, and `VtopRangeShortOfReplicas` during a rolling restart that takes about 3 minutes or more for each replica. Neither fires while a follower gains on the leader, however long that takes, although the range is one copy short until it is done. `VtopRangeWithoutLeader` is silent when every replica of the range is down, because none is left to report; that is for `up`. The thresholds for epochs and state growth come from that one soak. No alert has fired on a live cluster. The first two rules needed a series that was missing: `vtop_broker_follower_connected` and its siblings were exported only by a static leader, so on a lease-driven range neither they nor the Grafana alert could see anything. A candidate now exports them while it leads, with the same names, labels and meaning, and removes them when it stops, so no stale 0 or 1 is left. Two gauges are new on the metadata node: `vtop_meta_state_records` and `vtop_meta_snapshot_bytes`. `vtop_broker_lease_active` was written only when a scrape got the lock that each append holds through its fsync, so a replica promoted under load could keep its 0 while it took writes; it is now also kept beside that lock and written with every change. `VtopEpochHistoryBroken` and its runbook said to repair from any replica whose history is intact. Only the leader serves a repair, so both now name the leader, a stopped node and `--seal-tail`, and every place in the runbook that says to start a data node now excepts one whose disk was lost, replaced or restored from a copy. In a mixed-version cluster an older candidate exports no follower series, so the first two rules stay quiet for the ranges it leads until it is upgraded. No format, wire or config change.

**Known open in v0.12.3.** These are not fixed in this release. Each has the workaround that is given here.

- **A replica's lost disk is still covered only in part.** The cases the empty-replica rule does not cover: a replica that holds some of its records again (one that is being refilled, a repaired copy that stopped short of the leader's last record, or a restored backup or snapshot) counts with the records it has; a range that nothing says has records (it has had only its first leader and the candidate has seen no committed offset, or the candidate's `committed-floor` file is missing, or it is a range led without followers so far); and a range whose recorded set was reduced to the empty replica itself. Every release up to and including v0.12.2 can lose acknowledged records when an empty replica is counted, and every release up to and including v0.12.3 when a replica that holds some of its records is. It was found by reading the code and reproduced in a test over simulated disks, not in operation. The steps that avoid it are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`.** This holds for a mark set by a release before v0.12.3 and for the other causes listed above.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix is in #1081, not in this release.
- **A v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** See "Upgrading from v0.12.2", the last item.

**Upgrading from v0.12.2.** Replace the binaries or the image, one node at a time. No config key, format, frame or feature level changes, and there is no one-way step. The image's `latest` tag moves to 0.12.3. From v0.12.1 or earlier, read the notes of every release in between first. The Helm chart is 0.7.10: its templates and values are the same, and its alert rules are new.

1. **Run every metadata node under a supervisor that restarts it.** The kubelet does it for the chart's pods. On plain hosts, use a systemd unit with `Restart=always` and `StartLimitIntervalSec=0`; an example is on the cluster-plane page. A supervisor also hides a node that restarts in a loop, so alert on restarts. Free space first: a node that ends again for the same reason is the sign. Before the upgrade, a node of v0.12.2 or older with a full disk stays up without working: stop it at once, and start it when there is room.
2. **Expect a range to wait without a leader where v0.12.2 elected one and could lose records.** After a lost disk, an empty replica no longer helps elect a leader. Bring back a replica that holds records, the last leader if you can. Use `vtopctl node promote-unproven` only if none can return. Do not start a replica on a new, empty or restored disk to end the wait: it is the replica the rule refuses to count. Rebuild it from the leader, as [A replica's disk was lost](operate/lost-replica-disk.md) says. That page also lists what the rule does not cover.
3. **Record the replica set of every range of two or four replicas** with `vtopctl meta set-replica-set`, and, once the follower has caught up, restart the leader once so that the range has been led under the set. A recorded set that has been led since still elects a leader beside one empty replica. An unrecorded one waits. Upgrade every data node: the rule applies on each node as soon as that node is upgraded.
4. **When you grow a range from two replicas to three and no new leader appears, restart the old leader with the new set.** To replace a member that is down or lost its disk, remove it first and add the new one after that.
5. **Reload the alert rules** (`observability/prometheus/vtop-rules.yaml`, or the chart's `PrometheusRule` with chart 0.7.10). Scrape all voters of a metadata group under one `job`, or `VtopMetaVoterMissing` reads wrong.
6. **A replica with a full disk now waits.** `VtopEpochHistoryWritePending` says so. Free space on its disk, and it rejoins. Do not run `vtopctl node repair` on it for this. If two replicas of a range wait at once, the range has no leader until one has space.
7. **A v1 range may already hold a stale producer's record.** In v0.12.1, a leader rebuilt by `vtopctl node repair` had no record of producer epochs. In a v1 range it could accept a record from a producer session that had already been replaced. If a quorum took that record, the range's log holds an older epoch after a newer one, and it stays that way. From v0.12.2, a follower that has to refill across that point refuses the record and stays behind. The log of the follower itself says nothing. From v0.12.3 the range's leader prints, at most once every 10 seconds for each range and follower: `warning: replica <node id>: it refused an append of range <topic>/<range id>, so the write is not acknowledged there (producer <id> epoch <n> is fenced: ...) (#727)`. A leader of v0.12.2 prints only the line for a refused catch-up append, and not always. The sign that is always there is on the leader's metrics: `vtop_broker_follower_durable_offset` for that follower stands still while the range takes writes, and `vtop_broker_follower_lag_records` grows. It does not recover by itself. Stop that follower and rebuild it into a new, empty directory with `vtopctl node repair --seal-tail` from the range's leader; the repair copies the sealed segments as they are and does not repeat the check. Records in the log are not changed or lost by this. It was found by reading the code and has not been seen in operation. v2 ranges are not affected.
8. **Run `vtopctl node repair` only with the current epoch and the leader from metadata.** Right after a set change or an administrative grant, look the leader up again first: a leader that was just deposed can still serve a copy at its old epoch.
9. **If `.vtop-repair-lock` stops the first start of a data node,** and no repair was ever run on that directory, and the file is the only one in it, delete it. (#1093 stops a refused `reconfigure-range` from leaving it; it does not remove one that is already there.)

**Also in the upgrade: the alerts of #1074.** Six alerts fire while a range has lost one replica, and the follower series behind two of them: `VtopFollowerDisconnected`, `VtopRangeShortOfReplicas`, `VtopRangeWithoutLeader`, `VtopFencingEpochChurn`, `VtopPromotionsRefused` and `VtopMetaStateGrowing`. They arrive with the same rule files. In a mixed-version cluster an older candidate exports no follower series, so `VtopFollowerDisconnected` and `VtopRangeShortOfReplicas` stay quiet for the ranges it leads until it is upgraded. The new gauges are `vtop_meta_state_records` and `vtop_meta_snapshot_bytes`. Each alert has a runbook section.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.2.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.2 reads everything this release leaves behind. A node that goes back to v0.12.2 while its epoch journal owes a write finds what it finds after a crash in the middle of that write.

## v0.12.4 — a full disk no longer stops a replica from taking new producers until a restart

A patch release on `release/v0.12.x`, cut from v0.12.3 with one fix from `main` for #727 (PR #1089). VTOP is still a prototype: the bar for calling it more is #714. This release does not close #727.

**What an operator must know first.**

- **A full disk no longer stops a replica from taking producers until a restart (#727, PR #1089).** Each data node keeps the producer epoch journal, the file `epochs` in its data directory. It says which epoch each producer holds, so that a replaced producer session cannot write. In v0.12.3 and every earlier release, one write to it that the disk refused switched it off until the node opened it again, at a restart or a role change. Until then the replica refused every new producer, every new epoch and every record of the producers it already knew, although there was room again. Now the producers whose epoch the file holds go on. A new producer, or a new epoch of a known one, gets a retryable error (`Storage`, and `KAFKA_STORAGE_ERROR` for a Kafka client) until its epoch is on disk. The replica tries again as producers ask, at once and then at most once a second. No acknowledged record was lost by the old behaviour: the replica refused, it did not forget.
- **What you see.** The log says `producer epoch journal <path> could not be written`, with the cause, and says it again about every five minutes while producers ask and the disk refuses. It says `producer epoch journal <path> is written again` when it is over. No metric or alert is new for this journal. Free space, then wait: no restart is needed.
- **Each start writes the producer epoch journal once more.** Once per process start and range, a data node writes the whole file to `epochs.rewrite`, fsyncs it, renames it into place and fsyncs the directory. The file has 56 bytes for each producer and epoch it has admitted, and cannot grow past 64 MiB. At that size the write takes 0.1 to 0.6 s on a disk that writes 100 to 500 MB/s. That is calculated, not measured. It needs free space for a second copy of the file while it runs. If the disk refuses it, the node starts all the same: new producers wait, and so does the producer of the file's last entry. A role change does not repeat the write when the file is known to be whole.

**Fixes.**

- **The producer epoch journal survives a write that the disk refused (#727, PR #1089).** The refused entry is cut out again and the retry appends in its place, so it needs the space of one entry. After a failed fsync, or if the cut fails too, the whole journal is written to a new file, from the epochs that were acknowledged, and renamed into place: the kernel may have dropped what it did not write, and a later fsync would not say so. For the same reason the first open of a process writes the file anew, and the epoch of the last entry is not admitted before that has succeeded. A journal that was opened again since, after a role change, no longer writes. In a commit group that is run again one by one, a member whose epoch the disk refused no longer costs the other members their admission. The append path makes the same writes and fsyncs as before.
- **The record of a kept dispute is written again before it counts (#727, PR #1089).** The file `fencing-epochs.kept-dispute` says which records a fence kept because it could not show that they were unacknowledged. If its fsync failed and the node then restarted, the record read back, and the same fence sent again was answered without a write. A power loss after that lost it. Now the first change after a start writes the record again, in place, and only then goes on. That is one write of 83 bytes and two fsyncs per start, only where the file exists. Opening the fencing-epoch journal at a role change also stops the previous handle before it reads the files. The previous one could record a dispute in between, and the new one could clear it without having seen it. The next fence finds such a dispute again, so no acknowledged record was at risk.
- **Tests.** Over simulated disks, every storage operation of a retry is crashed and refused, followed by another producer's epoch or a restart, and then by a power loss. Without the fixes the tests fail. Not covered: a real full filesystem, a disk that returns I/O errors on real hardware, and a long run. The cluster smoke's disk-full fault has not been seen to hit this journal. The faults were found by reading the code, not in operation.

**Known open in v0.12.4.** These are not fixed in this release. Each has the workaround that is given here.

- **A replica's lost disk is still covered only in part.** Since v0.12.3 a replica that holds nothing is not counted in an election once the range is known to have acknowledged records. A replica that holds some of its records again (one that is being refilled, a repaired copy that stopped short of the leader's last record, or a restored backup or snapshot) still counts with the records it has. So does an empty one in a range that nothing says has records, or whose recorded set was reduced to it. Every release up to and including v0.12.4 can lose acknowledged records in these cases. It was found by reading the code and reproduced in a test over simulated disks, not in operation. The steps that avoid it are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.3.** Replace the binaries or the image, one node at a time. No config key, format, frame or feature level changes, and there is no one-way step. The image's `latest` tag moves to 0.12.4. From v0.12.2 or earlier, read the notes of every release in between first. The Helm chart is 0.7.11: nothing in it changed but the versions.

1. **Leave room for a second copy of `epochs` on each data node's disk before the restart.** Without it the node starts, but takes no new producer until there is room.
2. **If a replica of v0.12.3 or older refuses its producers after a full disk, upgrade it or restart it once there is room.** From v0.12.4 that is no longer needed.
3. **A full disk still needs an operator.** The log is the only sign of a refused producer epoch. `VtopEpochHistoryWritePending` watches the fencing-epoch journal on the same disk, not this one.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.3.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.3 reads everything this release leaves behind. An `epochs.rewrite` left by a crash is harmless: no release reads it.

## v0.12.5 — the archive engine's retry back-off grows while a store keeps failing

A patch release on `release/v0.12.x`, cut from v0.12.4 with one fix from `main`: the engine part of PR #1107. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **The archive engine retried a failing store at about its idle interval for as long as the outage lasted (PR #1107; the bug came with #892).** v0.11.0 to v0.12.4 have it. When a batch fails, because the store refused its upload or its read-back failed verification, the engine waits before it reads again: the idle interval (`batching.idle_poll_interval_ms`, 2 s by default), doubled for each failure in a row, up to a minute. Since v0.11.0 a batch is sent in one cycle and its failure is seen in a later one, and the cycle in between ended the row. So the wait never grew, and a store that was down for a minute was retried about every idle interval to the end of it.
- **What it did.** It put more load on a store that was already failing. For a fault that shows at verification, each attempt also left an object in the store that no ledger row names. No acknowledged data is involved: the failed range was read again and archived by the batch that succeeded, as before; only the number of attempts differed. In the disaster-recovery drill, a 20 s verification fault with an idle interval of 300 ms (the drill's setting; the default is 2 s) cost 148 failed attempts and left 142 such objects. With the fix it costs 14 failed attempts and 12 such objects, and the engine had caught up 10.4 s after the fault ended (the drill allows 90 s).
- **What changes for you.** During a long outage the engine tries less and less often, so after the store is back the next try can be up to 60 s away. The wait is the idle interval, doubled for each failure in a row, up to a minute, less up to a quarter as jitter. The wait holds up the whole loop, not one stream: while another stream keeps failing, a stream with nothing to commit for several failing rounds can find its next records read up to a minute late. With the default settings that can happen for each batch such a quiet stream seals on age; the delay stays at about a minute and does not add up. A commit of any stream ends the row. A failure and a commit in the same cycle count as a first failure, so a stream that commits beside a failing one is not slowed down to the cap.
- **No format, default or marker changes.** The `idle_poll_interval_ms` row of the configuration reference now says that it is also the first wait after a failure.

**Fixes.**

- **The failure streak is no longer ended by the cycle that only sent a batch again (PR #1107).** The streak follows a rule of five cases: a failure and a commit in one cycle make it 1, a commit makes it 0, a failure adds one, a cycle with neither leaves it as it is while a range is handed back, buffered or in flight, and ends it when nothing is. One limit remains besides the late reads above: a range handed back to a source that then disappears keeps the streak until the next commit.
- **Tests.** Four tests in the engine fail on v0.12.4's rule and pass on the new one: the back-off grows while a store keeps failing and starts over after a commit; it grows when the re-read takes more than one pass or begins with an empty pass; a failing stream does not slow a healthy one down to the cap; and a streak ends when nothing is left to retry. A table test covers the rule's cases. Not covered: a real store outage on a release build, and a Kafka source over many partitions.

**Known open in v0.12.5.** These are not fixed in this release. Each has the workaround that is given here.

- **A replica's lost disk is still covered only in part.** Since v0.12.3 a replica that holds nothing is not counted in an election once the range is known to have acknowledged records. A replica that holds some of its records again (one that is being refilled, a repaired copy that stopped short of the leader's last record, or a restored backup or snapshot) still counts with the records it has. So does an empty one in a range that nothing says has records, or whose recorded set was reduced to it. Every release up to and including v0.12.5 can lose acknowledged records in these cases. It was found by reading the code and reproduced in a test over simulated disks, not in operation. The steps that avoid it are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.4.** Replace the binaries or the image. No config key, format, frame, default or feature level changes, no marker, and there is no order for the upgrade: engines, data nodes and metadata nodes can go in any order, and only the archive engine behaves differently. The image's `latest` tag moves to 0.12.5. From v0.12.3 or earlier, read the notes of every release in between first. The Helm chart is 0.7.12: nothing in it changed but the versions.

1. **After a long outage the next try can be up to 60 s away, and a quiet stream can be read up to a minute late.** If you set `batching.idle_poll_interval_ms` low to retry fast, it is now only the first wait after a failure; the engine waits longer, up to a minute, while the store keeps failing, and takes up to a minute to try again once it is back. While another stream keeps failing, a stream with nothing to commit can find its next records read up to a minute late, with the default settings for each batch it seals on age.
2. **Failed-batch counters rise more slowly during an outage.** A rule or a dashboard that counts failed batches per minute sees fewer. No alert rule of this release changed.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.4.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.4 reads everything this release leaves behind.

## v0.12.6 — a tree with more files than the open-files limit is archived, and one `process-once` takes in the whole backlog

A patch release on `release/v0.12.x`, cut from v0.12.5 with fixes from `main` for the archive engine: PRs #1046, #1116, #1121 and #1126. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **With more files under a source than the process may have open, most of the tree was not read (#736; the fault came with v0.8.0, #621).** A read pass kept every file open until all of them were read. The rest failed with `Too many open files`, one WARN line each, and `process-once` still exited 0. It happened on a new backlog, and on the first pass after any restart, because that pass opens every archived file again. With v0.12.5 and a limit of 1,024, one `process-once` over 3,000 new files archived 1,150. With 100,000 archived files and a limit of 65,536, an idle run did not read 32,867 of them. No data was lost or deleted, but files stayed unarchived.
- **`process-once` could print `no records available` with files not archived.** That line tells an operator to stop repeating the command. With v0.12.5 and a limit of 1,024 over 3,000 new files it came at run 79, with 42 files not archived. If you drained a directory with an earlier release, look in the log for `source read failed; skipping this cycle`, and compare the files with the ledger ([Cutover and sign-off](operate/verified-migration.md#cutover-and-sign-off)) before you delete anything.
- **Such a tree is now archived, at any limit of about 300 or more.** A pass takes in at most 4,096 files with new data, and no more bytes than `max_concurrent_batches` times `max_bytes`, but always at least one file. It keeps at most 128 files open besides those it is reading, and up to 128 more while held files are being replaced. There is no key for this.
- **`process-once` goes on until every file that was there when it started has been read once, and says what it could not archive.** A script that waits for `no records available` now goes on for as long as a file cannot be read, or a range that failed is gone from its source: give such a loop a limit on the number of runs.

**Fixes.**

- **A read pass is bounded in files and bytes (PR #1046).** Up to v0.12.5 one pass read every file with new data at once and held it in memory. In the sizing run on v0.12.0-rc.4 the archive of 1,000,000 files of 4 KiB ran out of memory with nothing committed. That run has not been repeated with this release.
- **A pass keeps only the descriptors it may hold (PR #1121).** An idle restart over 100,000 archived files has a peak of 31 open descriptors, at a limit of 256 too. One narrow case is worse than in v0.12.5: 128 files are held, one of them is emptied, another file is read in the same pass, and that file is deleted before its batch fails. v0.12.5 could still read it again; now the range is refused with an ERROR and counted.
- **One `process-once` takes in the whole backlog and says what is left (PR #1126).** It repeats bounded passes. Every file is tried once in each run, and a failed batch or a file that cannot be read stops nothing. After the batches it prints how many sources could not be read, how many ranges that failed earlier could not be read again or only in part, how many files are left for the next run, and how many batches were not committed. With `--json` these lines go to stderr, and stdout stays an array of batches. The log has one WARN event with the same counts. The exit codes are the same.
- **A range that failed is archived by `process-once` also when it takes several reads (PR #1126; the fault came with v0.10.0, #793).** A range whose batch failed is archived again exactly as it was cut. When one read did not reach its end, because `max_records` or `max_bytes` had been lowered since or because `run` had filled it from several reads, `process-once` dropped what it had read and printed `no records available`, on every run. `run` was not affected.
- **A commit that lands on a later pass ends the failure streak (PR #1116).** A follow-up to v0.12.5. A stream that commits only that way, beside one that keeps failing, did not end the streak, so the wait before the next read grew to a minute although every round committed.
- **Tests.** The live Kafka tests pass on 3.7.2 and 4.4.0. PR #1067 adds tests for the bounded pass and changes no code.

**Known open in v0.12.6.** These are not fixed in this release. Each has the workaround that is given here. The full text of the first two and of the fourth is in the [known limitations on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/reference/limitations.md).

- **An acknowledged record of a replicated range can be lost after repeated leader changes, with no disk lost.** It takes a rare order of failures, and every release that elects a range leader has it. The archive engine and a range with one or two replicas are not affected. v0.12.8 fixes it.
- **The archive engine can skip lines after the host's clock is set back.** It takes a file that was cut short and written again in place, and a restart. With `delete_after_commit` the file is then deleted with those lines in no object. Let the time service slew the clock instead of stepping it, rotate files by renaming, and leave `delete_after_commit` off where the clock can step. After a step back, the last records of a source that has gone quiet also wait in memory for as long as the clock was set back, or until the engine is stopped. v0.12.7 fixes both (#1128, #1134); a PostgreSQL ledger needs a query before that release's first start.
- **A replica's lost disk is still covered only in part**, as in v0.12.5: every release up to and including v0.12.6 can lose acknowledged records when a replica comes back with only some of its records. The steps that avoid it are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **Do not put back an older copy of the metadata nodes' directories.** It can lose acknowledged records, and there is no tested procedure for it. One lost voter of three needs no backup.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.5.** Replace the binaries or the image. No config key, format, frame, default or feature level changes, no marker, and there is no order for the upgrade: only the archive engine and `vtopctl process-once` behave differently. The image's `latest` tag moves to 0.12.6. From v0.12.4 or earlier, read the notes of every release in between first. The Helm chart is 0.7.13: nothing in it changed but the versions.

1. **Files can wait longer for their turn, so rotated names must match a pattern.** v0.12.5 opened every file within seconds. Now a file of a later pass is read minutes later in a large run. If it was renamed by then to a name that no pattern matches, it is not archived. The engine looks for it by its inode among everything the patterns match; if it is not found, or was cut short, a WARN names the path and the inode (`changed before its turn to be read`). Do not run a large `process-once` over files that are being rotated. The same holds for `run` while it works off a backlog. [The archive path](reference/archive-path.md) says what is detected and what is not.
2. **Give a drain loop a limit on the number of runs.** `no records available` is not printed while a file cannot be read or a failed range is gone from its source. New lines can follow the batches, and a run that ends in an error now prints the batches it settled.
3. **A Kafka range that failed can stay unfinished under `process-once`.** If the broker delivers nothing within `batching.source_poll_wait_ms` (250 ms by default), `process-once` stops reading it, prints `range(s) that failed earlier were read again only in part` and commits no part of it. If that repeats and the log has no WARN for the source, raise `batching.source_poll_wait_ms`. With two topics on a local broker it did not happen in 160 tries, 100 of them with a wait of 5 to 100 ms; a slow broker was not tested. v0.12.5 did not complete such a range with `process-once` either, and printed `no records available`.
4. **The time for a file.** About the same as v0.12.5. With 20,000 files of 4 KiB on one machine, two runs each, `process-once` took 2.9 ms for each new file against 3.0 ms with v0.12.5, and 3.6 ms against 3.8 ms after a store outage. During an outage a run ends sooner: 1.5 ms against 2.6 ms for each file. With 100,000 files after an outage a single run each took 6.6 ms against 5.4 ms, but v0.12.5 read only 67,223 of the files there, so the two did not do the same work.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.5.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.5 reads everything this release leaves behind.

## v0.12.7 — a host clock that is set back no longer makes the archive engine skip lines

A patch release on `release/v0.12.x`, cut from v0.12.6 with two fixes from `main` for the archive engine: PRs #1128 and #1134. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **On a PostgreSQL ledger, run a query, with the engine stopped, before the first start of this release** if the host's clock may ever have been set back. It is in [Troubleshooting](operate/troubleshooting.md#the-hosts-clock-was-set-back). A row that an earlier release wrote in the wrong order still makes a restart skip lines there. Do not wait for a message: a start warns only while the clock is still behind the ledger, not when it has caught up. On SQLite this release reads such rows safely; run the query there too, to learn what an earlier restart skipped.
- **After the host's clock was set back, a restart could skip lines (PR #1134).** v0.7.0 to v0.12.6 have the fault for files and spools, v0.8.0 to v0.12.6 for Kafka. The engine resumes a source from the ledger row created last, and the creation time was the host's clock alone. After an NTP step, a restored VM or a reset hardware clock a new row could sort below an older one, and a restart took the older position. For a file cut short and written again in place (`copytruncate`), a path or inode number used again, or a Kafka log whose offsets started again lower down, lines were then in no object. With `delete_after_commit` the file was deleted with those lines in it. `vtopctl prune-ledger` and `engine.ledger_retention_days` could delete the row that was right.
- **What was seen.** On a runner whose clock was set back an hour under `vtopctl run`, v0.12.5 skipped 704 lines at its next restart, and v0.12.6 has the same code there. It was found by reading the code. No deployment has reported it.
- **Lines that an earlier release skipped are not archived by the upgrade.** The query finds the stretches, unless a prune deleted the rows that show them, and the page says how to archive them while the file still exists, or while a Kafka topic still retains the offsets. `vtopctl audit-coverage` does not find them.

**Fixes.**

- **A ledger's creation times never go backwards (PR #1134).** A row is created at the later of the clock and one nanosecond past the newest row in the ledger. `updated_at`, manifests, object keys and leases follow the clock as before.
- **A SQLite ledger that an earlier release wrote across a step is read safely (PR #1134).** The order the rows were written in is a second witness. Where it disagrees with the creation times, the engine resumes where it can only archive lines twice, and pruning keeps both rows. PostgreSQL keeps no order the engine can rely on, so the query is the only way to find such rows there.
- **An open batch no longer waits for the clock (PR #1128).** Every release since v0.1.0 has this fault. A batch is sealed once it is `batching.max_batch_age_seconds` old, and its age was a difference of two readings of the host's clock. After a step back the last records of a source that had gone quiet waited in memory for as long as the clock was set back, or until the engine was stopped. After a step forward every open batch was sealed early. The age is now measured on the monotonic clock. In the run above, with a limit of 6 s, v0.12.5 had not archived the open batch after 40 s; with the fix it took 4.8 s.
- **Tests.** The tests step the clock under the real engine, with file and spool sources, on SQLite and PostgreSQL. For Kafka they check the offset that the ledger answers. The live Kafka tests, which do not step a clock, pass on 3.7.2 and 4.4.0. The page's steps for a gap in a Kafka topic were run on both, with a gap made by changing the ledger. Not tested: a Kafka source with a broker across a clock step, the query after a dump and restore, and a deployment.

**Known open in v0.12.7.** These are not fixed in this release. Each has the workaround that is given here.

- **An acknowledged record of a replicated range can be lost after repeated leader changes, with no disk lost.** It takes a rare order of failures, and every release that elects a range leader has it. The archive engine and a range with one or two replicas are not affected. The full text is in the [known limitations on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/reference/limitations.md). v0.12.8 fixes it.
- **A replica's lost disk is still covered only in part**, as in v0.12.6. The steps that avoid the loss are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **Do not put back an older copy of the metadata nodes' directories.** It can lose acknowledged records, and there is no tested procedure for it. One lost voter of three needs no backup.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.6.** Stop the engine, run the query if it applies, then replace the binaries or the image. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the archive engine behaves differently. The image's `latest` tag moves to 0.12.7. From v0.12.5 or earlier, read the notes of every release in between first. The Helm chart is 0.7.14: nothing in it changed but the versions.

1. **New messages.** A WARN `this host's clock is ... s behind the newest row in the ledger` comes when the clock falls behind, and at each start while it is. Archiving goes on; fix the time synchronisation. On PostgreSQL it also says to stop the engine and run the query, if an earlier release wrote to the ledger and it was not run before this start. A WARN `the ledger holds two newest rows for ...` names a source that an earlier release archived across a step (SQLite). It ends with the source's next batch.
2. **`created_at` can run ahead of the clock.** After a step back, new rows get the newest row's time until the clock has passed it. Anything that reads the ledger by `created_at` sees that, and pruning keeps those rows for that much longer. A clock that was years ahead leaves the ledger ahead for years, without harm.
3. **A start reads a little more.** With 1,000,000 rows, reading the newest creation time takes 0.1 s on SQLite and 0.23 s on PostgreSQL. On SQLite the restart positions of files take about 7 s instead of 6 s, and those of Kafka 6 s instead of 3 s.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.6.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.6 reads everything this release leaves behind. **Do not go back while the engine says that its clock is behind the ledger**: v0.12.6 stamps rows with the clock alone, so every source is open to the fault again until the clock has passed the newest row.

## v0.12.8 — an acknowledged record is no longer lost after repeated leader changes

A patch release on `release/v0.12.x`, cut from v0.12.7 with one fix for replicated ranges: PR #1142. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **An acknowledged record could be lost after two leader changes in a row, with no disk lost (PR #1142).** v0.1.0 to v0.12.7 have the fault, on every replicated range whose leader is elected, in both segment formats. The archive engine, ranges with one or two replicas and ranges with a fixed leader are not affected.
- **It needed this order.** A leader writes a record that no other replica stores. A second leader writes another record at the same offset, on its own disk only. The first leads again, and the producer's resend is acknowledged. Then the first is lost or cut off before any new record is on a majority, and the second leads again. The replicas then discarded the acknowledged record (Raft's figure 8). On a v1 range a consumer could also read such a record without any resend.
- **What was seen.** It was found in review and reproduced in tests and on real processes. No deployment has reported it. A record that was already discarded is not brought back.
- **Upgrade every data node that can lead a range.** The fix is the leader's, so a range is exposed while a node on an earlier release leads it.
- **On v1 ranges (the default) clients may have to wait after two leader changes in a row.** The upgrade notes below say what ends the wait.

**Fix.**

- **A leader vouches only for what no other leader can replace (PR #1142).** It acknowledges and shows a record of an earlier epoch only when no other leader can hold another record at its offset, or when a record of its own epoch is on a majority too. Until then a resend, and reads above the known mark, are refused with an error that clients retry. Through the Kafka gateway a position above the mark gets a retryable error in that time, not "offset out of range".
- **A new leader of a v1 range tells its followers the committed mark at once**, also when nobody writes. An added replica, or a former leader that was killed, could keep an old mark on a quiet range. A leader also stores the mark when it stops in order, and a candidate ends its promotion round when metadata has granted a newer epoch meanwhile.
- **Tests.** A new live scenario (38) places the leader changes with SIGKILL, and the promotion crash sweep has a second shape with a crash at every step. With the bug put back, both lose the record and the history checker says so.

**Known open in v0.12.8.** These are not fixed in this release. Each has the workaround that is given here.

- **A replica's lost disk is still covered only in part**, as in v0.12.7. The new fix does not cover it either: after a disk was replaced, or restored from an older copy, an acknowledged record can still be lost. The steps that avoid the loss are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **After the order of failures above a range can stay without a leader until the first leader returns.** The other two refuse each other. No record is lost by it. In all 15 runs of scenario 38 with the second record, neither of the other two served in the 30 s before the first leader was started again. By reading the code, earlier releases do the same; it was not run on one.
- **Not tested on real processes:** sets of five replicas. They are covered by the rule's own tests and a model.
- **Do not put back an older copy of the metadata nodes' directories.** It can lose acknowledged records, and there is no tested procedure for it. One lost voter of three needs no backup.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.
- **With a SQLite ledger, a check that finds no ledger file reports PASSED.** `vtopctl scrub`, `audit-coverage` and `audit verify` create an empty ledger when the file is not there (a wrong path, or a volume that is not mounted and whose folder can be written), find nothing in it and exit 0. `prune-ledger` creates one too and exits 0. Only a folder that is missing or cannot be written gives an error. The metrics files do not show it: the scrub's says that a run succeeded and, without `--sample`, that a pass is complete, and the coverage audit's says `vtop_coverage_audit_passed 1`. Neither has the number of ledger rows. A scrub with `--cursor-file` also starts its next pass from the first batch. An engine that is started on such an empty ledger reads its file and spool sources again from the beginning, and can archive them a second time; a Kafka source goes on at its consumer group's offset. On v0.12.8, test that the ledger file exists before a scheduled check, and look at the number of ledger rows in its report: `sources.ledger_rows` in the scrub's JSON, `ledger_rows` in the coverage audit's, `rows` (audit records) in that of `audit verify`. With 0 ledger rows, nothing in the ledger was checked. Look at the number each time, because the file that such a run leaves behind passes the first test. PostgreSQL ledgers are not affected: a database without the schema is refused. This comes from reading the code, not from a run. Fixed in v0.12.9 (PR #1155).

**Upgrading from v0.12.7.** Replace the binaries or the image, one data node at a time, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. The image's `latest` tag moves to 0.12.8. From v0.12.6 or earlier, read the notes of every release in between first: v0.12.7 has a step that a PostgreSQL ledger needs before the first start. The Helm chart is 0.7.15: nothing in it changed but the versions.

1. **What ends a wait on a v1 range.** One new record on the range always does. In a set of up to three replicas whose members have not changed since, the return of the node that led in between does too, if that node wrote nothing then. An ordinary failover waits for nothing, unless the new leader's own epoch history does not name the writer of its last record. On a topic nobody writes to, a wait can last until somebody does. A v2 range writes that record itself.
2. **You can see it.** `vtop_broker_boundary_pending` is 1 while reads wait, the Grafana rule "Promotion boundary stuck" fires after two minutes, and the leader logs a WARN every two minutes that says what ends the wait. The node stays ready, so that the record can reach it.
3. **A Kafka producer with one request in flight** cannot send the new record that would end the wait. Its send fails at the delivery timeout (2 minutes by default in the Java client) with an unknown outcome. This is from reading, not from a run.
4. **A quiet v1 range during the roll.** Stop each node in order (SIGTERM) and restart the one that leads last. A plain `helm upgrade` cannot follow that order: a StatefulSet replaces its pods by number, the highest first.
5. **A former leader whose log is shorter than the mark it stored refuses to start** and says so, as a follower already did.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.7.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.7 reads everything this release leaves behind. The fault is then back.

## v0.12.9 — a check of a SQLite ledger that is missing fails, and small quorum batches no longer wait 40 ms

A patch release on `release/v0.12.x`, cut from v0.12.8 with fixes only. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **A scheduled check that passed by mistake now fails (PR #1155).** With a SQLite ledger, `vtopctl scrub`, `audit-coverage`, `audit verify` and `prune-ledger` exit 1 when there is no file at the path that `engine.state_store` names, and create none. Before, they created an empty ledger there, and the three checks said PASSED of it. If one of them now says `there is no ledger at ...` on an engine that has been running, its earlier passes said nothing about the archive: correct the path or mount the volume, and run the scrub and the audit again.
- **An old metrics file can still show a success.** A refused run leaves the file as it was. It can go on showing `vtop_coverage_audit_passed 1` and an old success of the scrub, also one that an empty ledger gave. Watch the exit status of the job, or alert on the age of `vtop_scrub_last_run_timestamp_seconds` and `vtop_coverage_audit_last_run_timestamp_seconds`.
- **A data node must be on v0.12.8 or later before it leads a range.** Only such a leader has the fix for the loss of an acknowledged record after repeated leader changes (PR #1142). Coming from v0.12.7 or earlier, read the v0.12.8 notes.

**Fixes.**

- **SQLite ledgers: the four commands refuse a ledger that is missing (PR #1155; #1156 is the same change for `main`).** The error names the path, and the target if it is a symbolic link. No ledger is created, the metrics file and the scrub's cursor stay as they were, and `prune-ledger` starts no audit chain. PostgreSQL ledgers were not affected.
- **SQLite ledgers: a ledger that is moved away under a running process is not replaced by an empty one (PR #1155).** The process renews its connections to the ledger as they age, after 10 minutes idle or 30 minutes at most, and each new one created the file if it was missing. Every request on it then failed with `no such table: batches`. A new connection now fails with `unable to open database file`, creates nothing, and works again once the file is back.
- **A follower that could not read the lease reads it again within 250 ms (PR #1148, the backport of #1144).** It waited a whole `poll_interval_ms`, 2 s by default, and refused its leader's writes for all of that time. The next waits are at most 500 ms and 1 s, then the poll interval as before. Who may lead, and when, does not change. It helps least when a metadata voter hangs: the client of v0.12.x waits on that voter without asking another one.
- **Every stream of the cluster's planes sets `TCP_NODELAY` (PR #1151, the backport of #1149).** The kernel held a small batch back until the follower's delayed acknowledgement of the frame before it, 40 ms on Linux. **It was measured on one machine only**, with a leader and two followers on it: the median of a quorum produce with one small batch at a time went from 42 ms to about 2 ms. For large batches (four Kafka producers, 200 records of 1 KiB) no clear change was found, and a loss is not excluded: the measurement allows for up to 7 % fewer records per second without group commit and up to 16 % fewer with it, which is the data node's default. No network between machines was measured. There can be more small packets than before. A range gets the lower latency once its leader runs this release.
- **The release build for macOS takes a pinned cmake (PR #1154, the backport of #1153).** Homebrew compiled cmake on Intel Macs, which cut off the first build of v0.12.8 at its time limit. Both macOS builds now take Kitware's archive, checked against a SHA-256 in the workflow. The binaries need the same macOS version as before.

**Known open in v0.12.9.** These are not fixed in this release. Each has the workaround that is given here.

- **An empty SQLite ledger that is already at the path still passes the checks.** An earlier release may have left one, and `vtopctl status`, `verify-manifest`, `audit list` and other commands still create one where there is none. On an engine that has archived something, `0 ledger row(s)` in the first line of the scrub or the coverage audit, or `total batches: 0` from `vtopctl status`, means that the command reads another ledger than the engine. Do not start an engine on it. A ledger that is moved in the moment between a command's look at the path and its first connection is also still created again, empty.
- **A replica's lost disk is still covered only in part**, as in v0.12.8. After a disk was replaced, or restored from an older copy, an acknowledged record can still be lost. The steps that avoid the loss are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **After repeated leader changes a range can stay without a leader until the first leader returns**, as in v0.12.8. No record is lost by it.
- **Not tested on real processes:** sets of five replicas, as in v0.12.8.
- **Do not put back an older copy of the metadata nodes' directories.** It can lose acknowledged records, and there is no tested procedure for it. One lost voter of three needs no backup.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.8.** Replace the binaries or the image, one data node at a time, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. The image's `latest` tag moves to 0.12.9. From v0.12.7 or earlier, read the notes of every release in between first: v0.12.7 has a step that a PostgreSQL ledger needs before the first start. The Helm chart is 0.7.16: nothing in it changed but the versions.

1. **Look once at what your scheduled checks print, before the upgrade or after it.** 0 ledger rows on an engine that has archived something mean that they read another ledger than the engine.
2. **Start the schedule of the checks after the engine's first start**, which creates the SQLite ledger. A check that runs before it exits 1 now.
3. **`scrub` and `audit-coverage` with `--digest-dir` need the ledger too.** With the SQLite ledger lost they used to check the batches in the prune digests alone. They are refused now. Restore the ledger from its backup first. If only the digests are left, copy the config, set `engine.state_store` in the copy to a new file that no engine uses, and run `vtopctl migrate --config <copy>`, which creates an empty ledger there. Then run both commands with `--config <copy> --digest-dir <dir>`. They check the pruned batches alone and report 0 ledger rows. A batch that was still in the lost ledger is in no digest, so it is not checked.
4. **A few more reads when metadata does not answer.** Each node that does not hold the lease reads it three times more in a whole outage, however long it lasts. With three voters that is about 12 requests in its busiest second instead of about 3.
5. **A quiet v1 range during the roll.** As for v0.12.8: stop each node in order (SIGTERM) and restart the one that leads last.

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.8.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.8 reads everything this release leaves behind. Its checks again pass on a SQLite ledger that is missing.

## v0.12.10 — a syslog spool backlog larger than the memory limit is archived

A patch release on `release/v0.12.x`, cut from v0.12.9 with one fix for the archive engine: PR #1169 (#1170 is the same change for `main`). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **Memory for a syslog spool source.** About 2.5 times `batching.max_concurrent_batches` times `batching.max_bytes`, plus about 50 MB, has to fit in the engine's memory limit. The defaults multiply to 800 MiB, so they need about 2 GiB, and a host with 1 GiB can still be killed: lower either value there. With the file and the spool source both enabled the product counts twice, and lines shorter than the 201 bytes of the test cost more.
- **Spools that are renamed: use names that stay.** If a pattern matches the names your spools are rotated to, a renamed spool is read again from its start. That is not new, but more lines are now archived twice while a backlog drains. If the rotation also renumbers old files (logrotate's default), every matched one is read again at every rotation, in earlier releases too: with `rotate 7`, up to eight times. logrotate's `dateext` avoids that. If no pattern matches the rotated names, nothing is archived twice, but what was not read by the rename is lost to the archive. The file source loses it in the same way. (Corrected after the release.)
- **`process-once` can log a WARN on an ordinary run.** For files and spools it now says when one holds more than a run reads of it (`max_records` lines, `max_bytes`). An alert on WARN fires for it, and with `engine.log_level: WARN` cron can send mail for a run that was silent before. It is not a fault: run it again until it prints `no records available`. Exit codes and what a run archives are the same.

**Fix.**

- **One read pass of the syslog spool source is bounded, as the file source's is since v0.12.6 (PR #1169).** A pass read up to `max_bytes` from every spool with new data and held it all until its end. With a 2 GiB limit and 65 spools of 64 MiB the kernel killed v0.12.9 at each of three starts, before one object was written. No data was lost, but the backlog never drained. A pass now takes in at most 4,096 spools, and only while their bytes fit in `max_concurrent_batches` times `max_bytes`, but always at least one. The same backlog took 130 s, with a peak of 550 MB, and every line was archived once.
- **The active spool is read more often during a backlog (PR #1169).** Spools that were read before go ahead of those that were not, and the backlog keeps a turn at least every second pass. With a backlog 40 times the room and a rename every 3 s, 17 to 34 % of the live lines were lost to the archive when no pattern matched the rotated names, against 78 to 84 % with v0.12.9. When one did, none was lost and 64 to 83 % were archived twice, against 14 to 19 %.
- **Speed is about the same.** 40 spools of 32 MiB took 24.7 s against 24.9 s, with a peak of 517 MB against 1,802 MB. The end of a drain can take 1 to 3 s longer.
- **Not run:** this change on AWS. The measurements are from hosted runners, on earlier states of the change that read in the same way or nearly so; PR #1169 names them.

**Known open in v0.12.10.** These are not fixed in this release. Each has the workaround that is given here.

- **A syslog spool that is renamed while it is being archived costs duplicates or a gap**, as above. [Known limitations](reference/limitations.md#known-limitations) has the measured shares. The file source, whole-file mode included, follows a renamed file only to a name that a pattern matches. Under any other name, what it had not read by the rename is lost to the archive, as for spools. (Corrected after the release.)
- **A Kafka topic that is deleted and created again while the engine runs can lose its first records to the archive**, as in earlier releases. If the new log is already as long as the old position when the engine next reads it, the engine goes on at the old position and skips what is below it. `vtopctl audit-coverage` passes, and a restart does not bring the records, although some log lines advise one. It was seen in runs of `main`, whose Kafka source is the same. Stop the engine while you recreate a topic, with `auto_offset_reset: earliest`. If it has happened, read the topic again with a second engine: the steps are in the [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- **An engine that is killed again and again before its batches reach `batching.max_batch_age_seconds`** (60 s by default) archives nothing from a source that does not fill a batch, for as long as that goes on, as in earlier releases. The data is late, not lost, while the source still has it. An orderly stop archives what was read. A lower value shortens the wait. For files and spools, but not with `whole_file`, the fix (#1162) is on `main` and comes with v0.13.0.
- **An empty SQLite ledger that is already at the path still passes the checks**, as in v0.12.9. On an engine that has archived something, `0 ledger row(s)` in the first line of the scrub or the coverage audit means that the command reads another ledger than the engine.
- **A replica's lost disk is still covered only in part**, as in v0.12.9. The steps that avoid the loss are on [A replica's disk was lost](operate/lost-replica-disk.md).
- **After repeated leader changes a range can stay without a leader until the first leader returns**, as in v0.12.9. No record is lost by it.
- **Not tested on real processes:** sets of five replicas, as in v0.12.9.
- **Do not put back an older copy of the metadata nodes' directories.** It can lose acknowledged records, and there is no tested procedure for it. One lost voter of three needs no backup.
- **A crash in the middle of a segment roll can leave a data node that refuses to start**, with "its tail was sealed without a successor", as in earlier releases. The [operator runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) has the steps. The fix (#1081) is on `main` and comes with v0.13.0.
- **A replica whose epoch history is marked broken still needs `vtopctl node repair`,** and **a v1 follower that already holds a stale producer's record stays behind until it is rebuilt.** Both are as in v0.12.3.

**Upgrading from v0.12.9.** Replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the archive engine behaves differently. The image's `latest` tag moves to 0.12.10. From v0.12.8 or earlier, read the notes of every release in between first: v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and a data node must be on v0.12.8 or later before it leads a range. The Helm chart is 0.7.17: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0129-to-v01210).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.9.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.9 reads everything this release leaves behind. A large syslog spool backlog then has to fit in memory again.

## v0.12.11 — a failed Kafka range is read again whatever the order of the failures

A patch release on `release/v0.12.x`, cut from v0.12.10 with one fix for the archive engine: PR #1174 (#1175 is the same change for `main`). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must do first.** With a Kafka source, run `vtopctl audit-coverage` **before** the upgrade, keep its output, and run it again after the first start. It exits 1 and names a range that was lost: `hole [40842, 49408): failed and never re-archived`. The consumer group's lag does not show it: it goes back to 0. The upgrade does not bring such a range back: the start marks its row `SUPERSEDED`, as a restart of an earlier release does. In our tests the audit still named the hole after a restart, in 13 of 13 runs; those restarts were of the old release, and by the code the new one behaves the same. The records are then only in Kafka, until the topic's own retention removes them. While Kafka still has them, a second engine can bring them back: the steps are in [Troubleshooting](operate/troubleshooting.md#kafka-records-that-are-missing-from-the-archive). They were tested after the pages inside v0.12.11 were finished, so those still say that there are none.

**Fix.**

- **A Kafka range that failed is read again, whatever the order of the failures (PR #1174).** Two batches of one partition were in flight and both failed. If the one with the higher offsets failed first, in an earlier pass, the source went back to its start and took that position for a committed offset. It then did not go back for the lower one, and the next commit went past it, without an error. An outage of the object store is the usual trigger. v0.11.0 to v0.12.10 are affected: only since batches stay in flight across cycles (#892) can a batch fail in an earlier pass than one below it. Now a rewind stops only at what the ledger or this process has committed or, where they give no resume point for the partition, at the consumer group's offset at the first rewind. It never moves forward over a range that is still to be read again.
- **What was seen on the old code.** With the higher batch failing first the lower range was lost in 6 of 6 cases, the other way round in 0 of 6 ([run](https://github.com/allamiro/vtop-engine/actions/runs/51409066479)). With small batches and the store stopped five times for 20 s, the archive had a hole in 12 of 12 runs: 987 to 9,194 of 375,000 records a run that no committed batch covers ([run](https://github.com/allamiro/vtop-engine/actions/runs/51457518672)). In one of the 12 all of these records, and in two a part, were still in the bucket, in objects that no committed batch names; in the other nine they were not in the bucket at all. With default batching and one stop of 60 s, 8,566 ([run](https://github.com/allamiro/vtop-engine/actions/runs/51425039488)) and 9,574 of 675,000 records were missing in two of five runs. In two runs with the store frozen for 60 s, none were ([run](https://github.com/allamiro/vtop-engine/actions/runs/51425039488)). These are counts from a few runs, not a rate.
- **With the fix.** On a live Kafka broker with failures staged in 30 cases (every order of three batches, with and without an earlier commit or a restart), v0.12.9's Kafka source lost a range in 14 ([run](https://github.com/allamiro/vtop-engine/actions/runs/51435106943), red because that side is meant to fail) and the fixed one in none ([run](https://github.com/allamiro/vtop-engine/actions/runs/51438370400)). In the test with five stops of the store the fixed engine lost nothing in 12 of 12 runs, six with a SQLite ledger and six with PostgreSQL ([run](https://github.com/allamiro/vtop-engine/actions/runs/51457518672)). With one stop of 60 s and default batching, neither run of the fixed engine reached the fault, so those two show nothing.
- **The log no longer says that such a range is archived (PR #1174).** A rewind that stops at a committed offset used to end with `the range is already archived`, which a commit further up does not show. A new WARN says when the engine has no resume point from the ledger and only the consumer group's offset is the reason to stop, and another when the broker did not give that offset. An alert on WARN can fire for them.
- **Which sources.** Kafka had the fault. File sources, whole files and syslog spools do not have it: they stop a rewind only at the committed byte.
- **Not run:** this change on AWS.

**Known open in v0.12.11.** These are not fixed in this release.

- **A Kafka topic that is deleted and created again while the engine runs can lose its first records to the archive**, as in earlier releases. If the new log is already as long as the old position when the engine next reads it, the engine goes on at the old position and skips what is below it. `vtopctl audit-coverage` passes, and a restart does not bring the records, although some log lines advise one. Stop the engine while you recreate a topic, with `auto_offset_reset: earliest`. If it has happened, the steps are in the [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- **A syslog spool that is replaced or written again can lose its start to the archive**, as in earlier releases. If the new spool has the same inode number and the same first 4,096 bytes, and is long enough, the engine goes on at the old position and skips what is below it, without an error.
- **The rest of the list for [v0.12.10](#v01210--a-syslog-spool-backlog-larger-than-the-memory-limit-is-archived) is unchanged**, with the workarounds given there: a file or syslog spool that is renamed while it is being archived, an engine that is killed again and again before its batches are due, an empty SQLite ledger, a replica's lost disk, a range that stays without a leader, sets of five replicas, an older copy of the metadata nodes' directories, a crash in the middle of a segment roll, a broken epoch history, and a v1 follower with a stale producer's record. (Corrected after the release: the first point named spools only.)

**Upgrading from v0.12.10.** Run the audit first, then replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the engine's Kafka source behaves differently. The image's `latest` tag moves to 0.12.11. From v0.12.9 or earlier, read the notes of every release in between first: v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and a data node must be on v0.12.8 or later before it leads a range. The Helm chart is 0.7.18: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01210-to-v01211).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.10.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.10 reads everything this release leaves behind. The fault is then back.

## v0.12.12 — a directory that cannot be listed is named

A patch release on `release/v0.12.x`, cut from v0.12.11 with one fix for the archive engine: PR #1182 (#1179 is the same change for `main`). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.**

- **The log can name directories that were left out without a word before.** With a file, whole-file or syslog spool source, a directory that the engine's user may not read was skipped. Now it counts in `vtop_source_read_errors_total` on every pass, so an alert of your own on that metric can page. [Upgrades](operate/upgrades.md#upgrading-from-v01211-to-v01212) has a command that finds such directories before the upgrade.

**Fixes.**

- **Files, directories and Kafka clusters that cannot be listed are counted and named (PR #1182).** Every release up to v0.12.11 left out, with file, whole-file and syslog spool sources, a directory that the engine's user may not list, and a file whose directory this user may not search, also when the path is written without a wildcard. There was no count, no log line, and `process-once` could say `no records available`. Now each one counts, a WARN line names it, and it is tried again on every pass. The files are late, not lost, while they are still on disk: once the directory is open they are archived from their first line, as in v0.12.11. A Kafka cluster that cannot be reached had an ERROR line but no count; each failed try now counts. Five cases for each of the three kinds of file source and one for Kafka were tried with the real binary: v0.12.11 fails the test of each source, this release passes ([run](https://github.com/allamiro/vtop-engine/actions/runs/51472988451)).
- **The WARN `source read failed` comes once a minute for each path (PR #1182),** no longer on every pass, with the number of lines held back in `suppressed`. The metric counts every failure.
- **Files below a directory that is closed during a backlog are no longer reported as `gone from its path` (PR #1182).** They wait until the directory is open.
- **Which sources.** The listing: file, whole files, syslog spools and Kafka.
- **Not run:** this change on AWS.

**Known open in v0.12.12.** These are not fixed in this release.

- **A Kafka topic that is deleted and created again while the engine runs can lose its first records to the archive**, as in earlier releases. If the new log is already as long as the old position when the engine next reads it, the engine goes on at the old position and skips the records before it. `vtopctl audit-coverage` passes, and a restart does not bring the records, although some log lines advise one. Before you recreate a topic, stop the engine and make sure that `auto_offset_reset` is `earliest`; start it again afterwards. If it has happened, the steps are in the [runbook on `main`](https://github.com/allamiro/vtop-engine/blob/main/docs/operate/runbooks.md#vtopkafkatopicrecreated).
- **With `auto_offset_reset: latest`, a Kafka source can go on at the end of a partition and skip records that are still in the topic**, as in earlier releases. Use `earliest`, the default. It happens when retention has removed the position that the engine wants to read from, while it was stopped or before it read a failed batch again. In a test on the code of v0.12.11, 15 of 15 records that were still there were skipped, and none with `earliest`. It also happens when a start finds no offset of the consumer group for the partition: the group was deleted, or its offset has expired, by Kafka's default 7 days after the last commit for that partition, also while the engine runs. With `earliest` the engine then reads the partition from its first record, so what is still there is archived twice.
- **A syslog spool that is replaced, or cut short and written again in place, can lose its beginning to the archive**, as in earlier releases. If the new content has the same inode number and the same first 4,096 bytes, and is long enough, the engine goes on at the old position. The beginning of the new content, up to that position, is skipped without an error. The sure way to avoid it is to put no constant header of 4 KiB or more at the start of spools.
- **A syslog spool that is rotated while the object store refuses batches can lose the lines of a failed batch to the archive.** The engine reads such a batch again from its spool. If the spool was renamed before that, and no pattern matches the new name, the lines are missing: ordinary log rotation during an outage is enough. The same happens if the engine may not open the spool or its directory at the moment the batch fails. The alert `VtopSourceReplayRefused` and an ERROR line show it. In five tries ([run](https://github.com/allamiro/vtop-engine/actions/runs/51489802565)) the ERROR line came only at the next start of the engine. Until then a WARN, `cannot be rebuilt as first cut`, said `nothing is lost`, which is wrong. If a pattern matches the new name, the lines are archived from there, but the alert still comes. Do not rotate spools while `vtop_failed_total` rises. To get the lines archived afterwards, copy the rotated spool to a new name that a pattern matches (tested in the same run). The engine archives the whole copy, so its other lines are archived twice. File and whole-file sources read a failed batch again from the renamed file and do not have this, unless more than 128 files have a failed batch at once; lines that such a source had not read at all by the rename are missing in the same way (corrected after the release). Kafka has no files. With `copytruncate`, files, whole files and spools all lose the lines of a failed batch, because only the copy still has them. In three tries each ([run](https://github.com/allamiro/vtop-engine/actions/runs/51486041729)), the ERROR line came at once for whole files, but only at the next start for files and spools. Here too, a second copy under a name that a pattern matches got the lines archived. Found in v0.12.11; earlier releases were not checked one by one.
- **Some paths are still left out without a log line**: a name that is not valid UTF-8, and two cases behind a `**` in a pattern. [Known limitations](reference/limitations.md#known-limitations) names them.
- **The rest of the list for [v0.12.10](#v01210--a-syslog-spool-backlog-larger-than-the-memory-limit-is-archived) is unchanged**, with the workarounds given there: a file or syslog spool that is renamed while it is being archived, an engine that is killed again and again before its batches are due, an empty SQLite ledger, a replica's lost disk, a range that stays without a leader, sets of five replicas, an older copy of the metadata nodes' directories, a crash in the middle of a segment roll, a broken epoch history, and a v1 follower with a stale producer's record. (Corrected after the release: the first point named spools only.)

**Upgrading from v0.12.11.** Replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the archive engine behaves differently. The image's `latest` tag moves to 0.12.12. From v0.12.10 or earlier, read the notes of every release in between first: with a Kafka source, v0.12.11 asks for `vtopctl audit-coverage` before the upgrade, v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and every data node (`vtop-node`) must be upgraded, because until a range's leader runs v0.12.8 or later, repeated leader changes can lose an acknowledged record. The Helm chart is 0.7.19: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01211-to-v01212).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.11.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.11 reads everything this release leaves behind. The fault is then back.

## v0.12.13 — a Kafka topic that is deleted and created again is read from its beginning

A patch release on `release/v0.12.x`, cut from v0.12.12 with one fix for the archive engine's Kafka source: PR #1189 (#1187 and #1197 are the same changes for `main`). PR #1194 changes no behaviour (#1193 on `main`). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01212-to-v01213).

- **With a Kafka source, run `vtopctl audit-coverage` before the upgrade and after it, and keep both outputs.** It can exit 1 on a ledger that passed before, and it stays so. The upgrade loses nothing: the audit now names records that an earlier release skipped, and failed ranges that went with a deleted topic.
- **The same ledger with another Kafka cluster is read from the beginning.** A topic has another id there, so it looks deleted and created again. The group's offsets on the new cluster do not count, also when they were set by hand.
- **`vtop_source_replay_refused_total` can rise by more than one for one event, for every source.** The alert `VtopSourceReplayRefused` can page at a start after the upgrade although nothing new was lost, when the ledger still has a failed batch of a recreated topic. Run the audit: only a `hole` for that range under the old topic's id means that records are missing.
- **A script that runs `process-once` until it prints `no records available` needs a limit on its runs.** While a Kafka partition waits, the line is `Kafka partition(s) or recreated topic(s) are not read yet`, and the exit code is 0.
- **A Kafka partition with a failed range can wait without an end**, if the broker does not confirm that its topic is still the same one. Other partitions are read. A WARN line names it, `vtop_kafka_partition_events_total{event="start_deferred"}` rises, and no shipped alert fires on it.

**Fixes.**

- **A recreated Kafka topic is read from its beginning (PR #1189).** A topic was deleted and created again under the same name. The engine kept its position in the old topic, and as soon as the new log was longer, Kafka answered that position without an error. The records below it were never read, a restart did not bring them, and the audit passed. The engine now acts on the changed topic id: it drops its positions and reads the new topic from its beginning, after a restart too, whatever `auto_offset_reset` says. What it had read of the new topic before that is archived twice. A gap that an earlier release left is named at every start, and not read again by itself: the [runbook](operate/runbooks.md#vtopkafkatopicrecreated) has the steps.
- **With `auto_offset_reset: latest`, a start without an offset of the consumer group skips nothing (PR #1189),** while the log still reaches back to the ledger's position. The group was deleted, or its offset expired. The engine began at the end of the log; it now reads on from its ledger. To start at the end, use a `consumer_group` that was never used.
- **A failed range is read again only from the topic it was read from (PR #1189).** If the topic was deleted and created again first, the engine read those offsets from the new topic, and the ledger, the manifest and the audit took the lost range for archived. A ledger does not show where this happened. The engine now asks for the topic's id before the read and after it. A range recorded without an id is read again unchecked, as before.
- **Each failed range that its source will not give again is named and counted, not only the lowest one (PR #1189),** for Kafka, files, whole files and syslog spools. There is one ERROR line and one count for each. The next start names and counts a lost Kafka range once more. It can also name one that a later batch had archived: `vtopctl audit-coverage` lists only what is missing. A file that is removed after its range was handed back can be named only at the next start.
- **`vtopctl audit-coverage` judges each topic id apart (PR #1189).** The old topic's ranges no longer cover a gap in the new one, and a failed range of a topic that is gone is a `hole`, not pending.
- **Which sources.** The three faults: Kafka only. Files, whole files and syslog spools do not have them. The names and counts of lost ranges: all four.
- **Evidence.** The live Kafka suite on this line, on Kafka 4.3.1, with the first two fixes on one broker and on three ([run](https://github.com/allamiro/vtop-engine/actions/runs/51489402364)), and with all of them on one broker ([run](https://github.com/allamiro/vtop-engine/actions/runs/51720569802)). In the second run the tests of the failed range fail without its fix. The same run lets the v0.12.12 binary skip the first 200 records of a recreated topic: this release names them at its start, and its audit fails.
- **Not run:** this change on AWS. **Only read in the code:** the move to another cluster, and a broker before Kafka 2.8.

**Known open in v0.12.13.** These are not fixed in this release.

- **A recreated Kafka topic can still lose its first records without an error where the engine cannot see the change**: a broker that gives no topic ids (before Kafka 2.8, or when the engine's principal may not describe the topic), and a topic recreated while the engine was stopped when every range the ledger holds of it was recorded without an id. There, stop the engine before you recreate the topic, then read the new topic with a consumer group that was never used and a ledger of its own. A broker that still serves the old log more than 5 seconds after the engine found the new topic can give records of the old topic that are archived as the new one's.
- **A failed range can still be read from the new topic** if brokers go on naming the old topic while the partition's leader already serves the new log, if the engine restarts in between (also from one `process-once` to the next), or if the range was recorded without a topic id. Its records are then archived as the old topic's range.
- **`vtopctl audit-coverage` can pass although a failed range is lost.** For Kafka, that is when a broker names the old topic again after the running engine gave the range up. The log then has the ERROR line `its topic was deleted and recreated first`, and after it the WARN `the brokers do not agree on the id of the kafka topic`: go by the ERROR line. For files, whole files and spools, it is when the file is gone and no later range of it was archived: go by the ERROR line `it will not be re-read` and the alert `VtopSourceReplayRefused`. [Known limitations](reference/limitations.md#known-limitations) has the details of these three points.
- **An archived Kafka range can be named as lost.** This is rare: the engine was killed after a batch was verified and before its commit, an earlier try of the same range had failed, and the topic was recreated soon after the start. The audit lists only what is missing.
- **With `auto_offset_reset: latest`, a Kafka source can still skip records that are in the topic**, when retention has removed the position that the engine wants to read from, while it was stopped or before it read a failed batch again. It then goes on at the end of the log. In a test on the code of v0.12.11, 15 of 15 records that were still there were skipped, and none with `earliest`. Use `earliest`, the default.
- **A consumer group whose offset is above the end of the log**, for example after an unclean leader election, is not compared with the log. With `latest` the engine goes on at the end of the log, and a range whose upload fails is then not read again. **A range without a topic id that was verified, but whose Kafka commit failed before the topic was recreated**, is committed at the next start. That can put the old position back, so that records of the new topic are skipped.
- **A file or syslog spool that is renamed to a name no pattern matches is not followed**, as in earlier releases. What the engine had not read by the rename is missing from the archive, and so is what a writer still adds to the old file afterwards. This holds for file, whole-file and syslog spool sources. While the engine runs and has caught up, the gap is what was written since its last read, about one `batching.idle_poll_interval_ms` (2 s by default). With a backlog, after a stop, or between two `process-once` runs, it is everything that was not read yet. In a test on the code of v0.12.12 ([run](https://github.com/allamiro/vtop-engine/actions/runs/51508053382)), none of 1,000 unread lines was archived, with each of the three sources, whether the engine was running or stopped at the rename. No metric counts it. Have a pattern match the names your logs are rotated to, with names that do not change after the rename, and do not compress or delete a rotated file before it was read. A renamed spool is then archived twice. The notes for v0.12.10 and v0.12.12 say that the file source follows a renamed file: that is so only if a pattern matches the new name, or for a failed batch that is read again.
- **A syslog spool that is replaced, or cut short and written again in place, can lose its beginning to the archive**, as in earlier releases. If the new content has the same inode number and the same first 4,096 bytes, and is long enough, the engine goes on at the old position and skips the beginning up to there, without an error. The sure way to avoid it is to put no constant header of 4 KiB or more at the start of spools.
- **A syslog spool that is rotated while the object store refuses batches can lose the lines of a failed batch to the archive**, as in [v0.12.12](#v01212--a-directory-that-cannot-be-listed-is-named), whose notes have the details: how it shows, how to get the lines archived afterwards, and what `copytruncate` does to files, whole files and spools. Do not rotate spools while `vtop_failed_total` rises.
- **Some paths are still left out without a log line**: a name that is not valid UTF-8, and two cases behind a `**` in a pattern. [Known limitations](reference/limitations.md#known-limitations) names them.
- **The rest of the list for [v0.12.10](#v01210--a-syslog-spool-backlog-larger-than-the-memory-limit-is-archived) is unchanged**, with the workarounds given there: a syslog spool that is renamed while it is being archived, an engine that is killed again and again before its batches are due, an empty SQLite ledger, a replica's lost disk, a range that stays without a leader, sets of five replicas, an older copy of the metadata nodes' directories, a crash in the middle of a segment roll, a broken epoch history, and a v1 follower with a stale producer's record.

**Upgrading from v0.12.12.** With a Kafka source, run the audit first. Then replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the archive engine and `vtopctl audit-coverage` behave differently. The image's `latest` tag moves to 0.12.13. From v0.12.11 or earlier, read the notes of every release in between first: v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and every data node (`vtop-node`) must be upgraded, because until a range's leader runs v0.12.8 or later, repeated leader changes can lose an acknowledged record. The Helm chart is 0.7.20: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01212-to-v01213).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.12.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.12 reads everything this release leaves behind. The faults are then back, and its audit again counts the old topic's ranges for the new one's.

## v0.12.14 — a copytruncate copy keeps what the original lost, and zstd topics are read

A patch release on `release/v0.12.x`, cut from v0.12.13 with three fixes for the archive engine: PRs #1205, #1208 and #1213 (#1203 and #1211 are the same changes for `main`; there the copy fix comes in a wider form, in a pull request of its own). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01213-to-v01214).

- **File sources whose logs are rotated with `copytruncate`: search the log for `it will not be re-read`.** If a line names such a file, a range of it can be missing from the archive although a copy of the file still holds it. The upgrade does not bring back a range that an earlier release already skipped.
- **A Kafka topic compressed with zstd is read from the start of this release on.** Until then a pass that met one ended with an error, and other topics waited with it. If you excluded such topics, take the exclusion out.

**Fixes.**

- **A copy left by `copytruncate` is resumed where the archived ranges of the original stop (PR #1208).** In v0.12.0 to v0.12.13 a copy was resumed at the end of the newest archived batch of the original. If a batch below that one had failed, and the file had been copied and truncated before it was read again, only the copy still held that range, and it was skipped there. The engine now goes on at the first byte that is not proven to be archived. What was archived above it is archived twice. File source only, with `whole_file` or without.
- **One bad file stops no more than itself (PR #1205).** A file with a modification time that no calendar has (microseconds given for seconds, on btrfs, tmpfs, ZFS or NFSv4) ended the engine at every pass and at every start. It is now read like a file without a time. A disk sector that cannot be read kept back the good lines before it; they are now archived, and the next read reports the error. File and syslog spool sources; with `whole_file` only the first of the two.
- **The released binaries read Kafka topics that are compressed with zstd (PR #1213).** gzip, snappy and lz4 worked before.
- **Evidence.** The tests of each fix on this line: the [copy](https://github.com/allamiro/vtop-engine/actions/runs/51788647840), and the [bad file and zstd](https://github.com/allamiro/vtop-engine/actions/runs/51787903494), the second with the live Kafka suite of this line. They fail without the change; for the last two that was shown on `main` (PRs #1203 and #1211).
- **Not run:** this release on AWS.

**Known open in v0.12.14.** These are not fixed in this release.

- **With the `localfs` backend, an archive disk that is not mounted is not noticed.** The engine creates its directory in the empty mount point and archives there. With `delete_after_commit` the sources are then deleted. Have the service depend on the mount (`RequiresMountsFor=` in systemd). A fix is planned for the next patch release (PR #1212).
- **A follower whose cut of its log fails, for example on an I/O error, can acknowledge records that it does not hold.** Cluster plane only. Restart a data node after an error of its log's disk. A fix is planned for the next patch release.
- **A copy of a file that began again with the same bytes can still be resumed too high**, when nothing but those bytes had been archived of it and a batch of them failed without a row in the ledger. [Known limitations](reference/limitations.md#known-limitations) has the details.
- **One Kafka partition whose records cannot be decoded ends the pass for every topic**, and the error does not name it.
- **The rest of the list for [v0.12.13](#v01213--a-kafka-topic-that-is-deleted-and-created-again-is-read-from-its-beginning) is unchanged**, with the workarounds given there: the cases in which a recreated Kafka topic is not seen, `auto_offset_reset: latest`, files and spools that are renamed to a name no pattern matches, spools that are replaced in place or rotated while uploads fail, and paths that are left out without a line.

**Upgrading from v0.12.13.** Replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes, and no marker. Only the archive engine behaves differently. The image's `latest` tag moves to 0.12.14. From v0.12.12 or earlier, read the notes of every release in between first: with a Kafka source, v0.12.13 asks for `vtopctl audit-coverage` before the upgrade, v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and every data node (`vtop-node`) must be upgraded, because until a range's leader runs v0.12.8 or later, repeated leader changes can lose an acknowledged record. The Helm chart is 0.7.21: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01213-to-v01214).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.13.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.13 reads everything this release leaves behind. The faults are then back.

## v0.12.15 — an archive disk that is not mounted, and what a follower acknowledges

A patch release on `release/v0.12.x`, cut from v0.12.14 with two fixes: PR #1227 for the archive engine with the `localfs` backend, and PR #1222 for data nodes (#1212 and #1220 are the same changes for `main`). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01214-to-v01215).

- **With `backend: localfs`: mount the archive's disk before the first start of this release.** The engine puts a file, `.vtop-archive`, into the bucket's directory and archives only where it finds that file. If an earlier release archived into the bare mount point, move those objects away from it first.
- **With `backend: localfs`, an engine can refuse to start**, if none of the newest objects of its ledger is in its archive. That is right when the disk is not mounted. If the archive was moved or emptied on purpose, create the file by hand; the error says how.
- **On a cluster, upgrade every data node.** A follower on an earlier release can still acknowledge a record that is not on its disk.

**Fixes.**

- **`localfs` does not archive into the empty mount point of a disk that is not mounted (PR #1227).** The engine created its directories there, verified the objects on the wrong disk and committed. With `delete_after_commit` it then deleted the source file, and the only copy was hidden or gone once the disk was back. While the file `.vtop-archive` is missing, each batch now fails, its source data stays, and it is archived when the disk is back. All sources. [A local archive on its own disk](configure/reference.md#a-local-archive-on-its-own-disk) has the rules and the cases that are not covered.
- **A follower acknowledges only records it holds (PR #1222).** After a cut of its log that failed half-way, for a retry that it held at another offset, and for a new record below the start of its log, a follower could acknowledge a record that was not on its disk. The leader could then hold an acknowledged record alone. The follower now refuses such an append, and finishes a failed cut at its next request. A cut that failed while it deleted whole segments also left the node unable to answer for that range until a restart; that is fixed too.
- **Evidence.** The tests of each fix on this line: the [archive disk](https://github.com/allamiro/vtop-engine/actions/runs/51818813876), with a real mount that is taken away under a running engine and put back, and the [follower](https://github.com/allamiro/vtop-engine/actions/runs/51803940848). They fail without the change.
- **Not run:** this release on AWS, and a follower on a disk that really fails: its tests use a storage simulator.

**Known open in v0.12.15.** These are not fixed in this release.

- **A disk that is not mounted at the very first start of an engine** is not noticed, while its ledger has no committed object. Nor is a bare mount point that already holds objects of the ledger.
- **The rest of the list for [v0.12.14](#v01214--a-copytruncate-copy-keeps-what-the-original-lost-and-zstd-topics-are-read) is unchanged**: a copy of a file that began again with the same bytes, a Kafka partition whose records cannot be decoded, and what that list takes over from v0.12.13.

**Upgrading from v0.12.14.** Replace the binaries or the image, in any order. No config key, format, ledger schema, frame, default or feature level changes. New on disk is one small file in each `localfs` bucket directory, which earlier releases ignore. The image's `latest` tag moves to 0.12.15. From v0.12.13 or earlier, read the notes of every release in between first: v0.12.14 asks for a look at the log with `copytruncate` file sources, v0.12.13 for `vtopctl audit-coverage` before the upgrade with a Kafka source, v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and until a range's leader runs v0.12.8 or later, repeated leader changes can lose an acknowledged record. The Helm chart is 0.7.22: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01214-to-v01215).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.14.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.14 reads everything this release leaves behind. The faults are then back.

## v0.12.16 — a security fix, a file a data node cannot read, and an epoch raised in the configuration

A patch release on `release/v0.12.x`, cut from v0.12.15 with a security fix (PR #1249) and three fixes for data nodes (PRs #1240, #1244 and #1262), all in `vtop-node` (#1248, #1239, #1245 and #1258 are the same changes for `main`). An archive engine without a cluster gains little from this release. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01215-to-v01216).

- **Upgrade every node, not only some of them.** It matters most for metadata nodes, and for data nodes with a native listener over TLS. A node that runs an older release is still open to the fault. The security advisory [GHSA-fmw7-pj9j-rmj7](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-fmw7-pj9j-rmj7) has the details. If metadata nodes do not start, do not replace them: [the upgrade page](operate/upgrades.md#metadata-nodes-that-do-not-start) says what to do.
- **A data node can refuse to start, if its disk fails to read one of the small files in `data_dir`.** Until now it started without what the file says. Start it again. If the same file fails again, look at the disk, and do not delete the file.
- **If the `fencing_epoch` of a replicated range was ever raised in the configuration, upgrading is not enough.** Read [the steps](operate/upgrades.md#a-range-whose-epoch-was-raised-in-the-configuration) before you rebuild anything: if another node led before the present leader, the leader can be the one that lacks acknowledged records. Otherwise rebuild each follower with `vtopctl node repair`, after the leader has started with v0.12.16 and before the range gets a lease. Keep the old directories.

**Fixes.**

- **A security fix (PR #1249).** The function that takes secrets out of audit records and some log lines panicked on some text with characters of more than one byte. It now answers for every text, and a node writes a short audit record in place of one that cannot be built. The engine uses the same function for the error of a failed batch, whose reason could get lost. The details are in [GHSA-fmw7-pj9j-rmj7](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-fmw7-pj9j-rmj7).
- **A file that cannot be read is not taken for one that is absent (PR #1240).** A cut of a log that spans segments writes a marker, deletes and removes the marker. If the node stopped in between and the marker could not be read at the next start, the range opened with the cut unfinished and took records. The start after that finished the cut and deleted them, acknowledged ones included, on that replica. The node now does not start. The same goes for the marker of a retention, for `committed-floor` and for the leader's history beside the epoch journal. A mark of a broken epoch history that cannot be read was taken for set; that is an error now as well. A running candidate reads these files at each change of role too, and can end with the same error.
- **A replica files the epoch it starts at (PR #1244).** Each replica keeps a history of which epoch wrote which records. An epoch raised in the configuration was not added to it, so the records written from then on were filed under the older one, and an old leader's records could pass for the acknowledged ones at the same offsets. The leader now adds the epoch before it takes a record, and a follower adds it when the leader's history names it. [Known limitations](reference/limitations.md#known-limitations) has the conditions and what is still not covered.
- **A failed session is counted and reported (PR #1262).** A native session of a data node that fails is counted on the new `vtop_broker_sessions_failed_total` and reported with the address of its peer; its place goes to the next client. The counter is expected to stay 0. The Kafka listener tries a failed accept again after half a second, as the other listeners do. When the audit record of a refused native session or of a segment transfer cannot be written in full, a short one takes its place, counted on `vtop_audit_write_failures_total{sink="log"}`.
- **Evidence.** The tests of the first two data node fixes on this line: [the file that cannot be read](https://github.com/allamiro/vtop-engine/actions/runs/51849236412) and [the epoch](https://github.com/allamiro/vtop-engine/actions/runs/51855088195). They fail without the change, but for one guard test of the second. PRs #1249 and #1262 were tested by their own checks.
- **Not run:** this release on AWS, a disk that really fails, and an upgrade of a range with a raised epoch from a real older binary. The tests of the data node fixes use a storage simulator, and the election tests have no Raft and no sockets. The security fix was tested on running metadata nodes after the release, with the code of v0.12.16: nodes that still had to write such audit records started, wrote each once and served. A node that an older release left in that state was not tried.

**Known open in v0.12.16.** These are not fixed in this release.

- **What an earlier release filed under the wrong epoch is not put right**, and nothing on the disk shows it. Hence the rebuild above.
- **Without a lease, an acknowledged record can be lost after the leader lost its last records.** This is about a replicated range that has, or once had, its `fencing_epoch` from the configuration (no `lease` block). The leader starts again at the same epoch, but its storage lost the last records it wrote, and a follower that was away still has them. The leader writes others at the same offsets, another follower stores them, and they are acknowledged. When the leader has restarted once more and the first follower is back, that follower counts for the majority with its old records in place of the acknowledged ones. A range that had a lease from its first record on is not affected; a lease added later does not repair it. Every release up to v0.12.17 has the fault. Reproduced against the broker and its followers, not seen in a deployment.
    - **Do not start the leader again if its disk failed, was replaced or was put back from a copy, or if its log names a failed sync.** A follower can hold acknowledged records that this leader lacks. Raising `fencing_epoch` and starting the same leader does not protect them: the follower can cut them, or count for the majority with them. Stop the producers, and keep the data directory of every replica as it is. With the old leader stopped, `vtopctl node status` shows which follower holds the most. That one has to lead, with a higher `fencing_epoch` on every node, and the old leader is rebuilt from it. The steps are in [the runbook](operate/runbooks.md#vtoprangeshortofreplicas), under "When the leader is the one missing records". They need v0.12.16 on every node. They come from the code and were not run on a cluster. A repair needs TLS on the replica plane.
    - **If such a leader has already started again at the old epoch,** v0.12.16 does not notice, and each side can hold acknowledged records that the other lacks. Do not start a follower that was away. Stop the producers and every node of the range, and copy the data directory of every replica. v0.12.16 has no command that shows which records one side has and the other lacks, so [report it](https://github.com/allamiro/vtop-engine/issues/new?template=data_safety.yml) before you rebuild anything. Do not attach records or keys: the report is public.
    - **After a power loss alone, with a disk that kept what was synced, there is nothing to do.** A leader syncs a record before it sends it to a follower, so no follower has one that the leader lacks.
    - Fixed on `main` by PR #1234, for v0.13.0. [Known limitations](reference/limitations.md#known-limitations) has the details.
- **A commit whose last step the disk refuses can come back.** A data node syncs the records, puts the new end of the committed records in place and syncs the directory. If that last sync fails, the node restarts, and then loses its power, the older end can come back, and the next start cuts records that this replica had acknowledged. The range loses them only if this replica was needed for its majority. The same goes for a metadata node that restarts after a failed sync of its log. By reading and on simulated disks, not seen in a deployment. If a node's log names a failed sync, look at its disk. Fixed in v0.12.17 (PR #1288).
- **Where group commit is on, a follower whose commit failed once acknowledges nothing more until it is restarted.** The range goes on with the other replicas, without the margin of this one. Fixed in v0.12.17 (PR #1275).
- **The list for [v0.12.15](#v01215--an-archive-disk-that-is-not-mounted-and-what-a-follower-acknowledges) is unchanged.**

**Upgrading from v0.12.15.** Replace the binaries or the image, in any order; a rolling upgrade is safe. The fix for a raised epoch does nothing for a range before its leader runs v0.12.16. No config key, format, ledger schema, frame, default or feature level changes. The image's `latest` tag moves to 0.12.16. From v0.12.14 or earlier, read the notes of every release in between first: v0.12.15 asks for the archive's disk to be mounted before the first start with `backend: localfs`, v0.12.14 for a look at the log with `copytruncate` file sources, v0.12.13 for `vtopctl audit-coverage` before the upgrade with a Kafka source, v0.12.7 has a step that a PostgreSQL ledger needs before the first start, and until a range's leader runs v0.12.8 or later, repeated leader changes can lose an acknowledged record. The Helm chart is 0.7.23: nothing in it changed but the versions. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01215-to-v01216).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.15.

**Downgrade.** Only what the compatibility matrix records for the previous release. There is no one-way step; v0.12.15 reads everything this release leaves behind. The faults are then back.

## v0.12.17 — files and spools written over, a sync that failed, and fixes for the cluster and Kafka

A patch release on `release/v0.12.x`, cut from v0.12.16. It fixes faults that lose data in the file and syslog spool sources (PRs #1357, #1361, #1384, #1386, #1388 and #1392) and in data and metadata nodes (PR #1288), and faults of the cluster and of Kafka clients and the Kafka source. Metadata nodes check what they take over from each other, and a large metadata state takes no new consumer group. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01216-to-v01217).

- **Upgrade every metadata node, not only some of them.** Two of the fixes are security fixes: a client of the Kafka gateway could fill the metadata until no metadata node started ([advisory](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-9r67-p3m6-672c), PR #1400), and whoever held the key of a metadata node, also of a removed one, could stop the metadata nodes ([advisory](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-rh6v-737g-gv8v), PRs #1276, #1401 and #1403).
- **A range that an earlier release skipped is not read again.** Run `vtopctl audit-coverage`, with `delete_after_commit` before the first start, because the file can be deleted after it. It lists a range skipped after a rotation and a crash as a hole. Lines lost from a file or spool that was written over do not show there, and mostly no log line names them.
- **A syslog spool source with a PostgreSQL ledger that a release before v0.12.7 wrote while the clock was set back** needs a step before the first start.
- **Do not restart a leader whose range has, or once had, its `fencing_epoch` from the configuration**, if its disk failed, was replaced or was put back from a copy, or its log names a failed sync. An upgrade is a restart. See [Known limitations](reference/limitations.md#known-limitations).
- **Retention can now remove records from a data range that nobody writes to**, once its producer epoch journal is 70% full.
- **Leave up to 64 MiB more disk for each range of a data node.**
- **Look at the size of the metadata snapshot** (`vtop_meta_snapshot_bytes`). Over 192 MiB a consumer group that the cluster does not know yet is refused, and over 256 MiB there is no way back to v0.12.16. v0.12.16 never shows more than 256 MiB: if its metadata nodes have stopped and the log says `snapshot payload exceeds its bound`, the state is over it. A metadata node needs a memory limit of about 16 times the snapshot, which is an estimate ([A large metadata state](operate/upgrades.md#a-large-metadata-state)).

**Fixes: data that was lost.**

- **A range handed back at a start is read again (PR #1357).** After a file or spool was rotated or truncated and the engine was killed, the next start could skip the first range of the new content. v0.7.0 to v0.12.16. With `delete_after_commit` the file was deleted with those lines.
- **A file or spool that was written over in place (PRs #1361, #1384, #1386, #1388, #1392).** A start now goes by the rows that the ledger has of a spool since its last commit. A spool that is shorter than such a row says is read from its start. Where a batch of the old content and one of the new failed, the new one is now read again, for files too. An archived batch of old content no longer moves the position past lines of the new one. [Known limitations](reference/limitations.md#known-limitations) has what is still not seen.
- **What a node reads back after a failed sync is put on the disk before it counts (PR #1288).** v0.1.0 to v0.12.16 could lose acknowledged records after a failed sync, a restart and a power loss. A metadata node also locks its directory now.

**Fixes: cluster.**

- **A snapshot install that did not finish no longer leaves a wrong `meta.purged` (PR #1276).** A node that has one is corrected at the start. On an earlier release, delete nothing, above all not `meta.purged`.
- **The leader waits 10 seconds for a piece of a snapshot and 60 for the installation (PR #1278)**, in place of 200 ms.
- **A snapshot goes out and comes in with its own membership (PR #1290).**
- **`add-learner` refuses a new member at 512 voters and learners (PR #1277).**
- **A follower whose group commit failed goes on without a restart (PR #1275).**
- **The producer epoch journal shortens itself (PR #1304).**
- **A data node with no address for the metadata leader says so (PR #1285).**
- **A large metadata state takes no new consumer group, and a snapshot may hold 512 MiB (PR #1400).** Every consumer group stays in the metadata state for good. At 256 MiB every metadata node stopped, and stopped again at its next snapshot after a start. The leader now refuses a new group when its newest snapshot is over 192 MiB, and a new partition of a known one over 224 MiB. Nodes that stopped at 256 MiB start again with this release. A group member that joins no longer makes each metadata node read its whole state.
- **A metadata node checks what it takes over from another one (PRs #1401 and #1403):** the leader and the term that a message names, the end of the leader's log, and the snapshot with the state in it. What does not fit is refused with a WARN and the reason. A node that is sent a snapshot which needs a newer release goes on without it, where it stopped before. The checks hold only on the nodes that run this release, so upgrade every metadata node. If you have removed one from the group, read [After you remove a metadata node](deploy/cluster-plane.md#after-you-remove-a-metadata-node).
- **`vtopctl meta compare-voters` and `vtopctl meta raise-term` (PR #1404)** are for a group whose voters all run and that elects no leader ([the steps](operate/metadata-without-a-leader.md)).
- **A term or an index above the range of a gauge is shown as the highest value (PR #1402)**, and no longer as a negative number.
- **A line that cannot be written to stderr no longer panics in the broker and the log (PR #1325).**

**Fixes: Kafka.**

- **A lost quorum no longer refuses every other producer without idempotence (PR #1281).**
- **A consumer that joins while its offsets cannot be read waits and reads on (PR #1329).** librdkafka before 2.0 still stops.
- **A slow store or disk no longer ends or silences a Java consumer (PR #1338).**
- **A group member that waits while its node gives up the range is sent to look for its coordinator (PR #1346).**
- **A broker that hangs is not the only one asked for the leaders (PR #1363).**
- **Partitions of which nothing is read for ten minutes are named in a WARN line (PR #1327).** They still wait.

**Also:** documents (PRs #1293, #1295, #1297, #1314, #1337, #1355, #1366, #1393), tests (PRs #1299, #1343, #1398 and #1399) and CI (PRs #1291, #1309, #1322, #1336).

**Evidence.** The changes that were ready first ran together on v0.12.16: [run 51909814888](https://github.com/allamiro/vtop-engine/actions/runs/51909814888) (PRs #1275 to #1278, #1285, #1288 and #1290). The last change to files and spools: [the whole workspace](https://github.com/allamiro/vtop-engine/actions/runs/52447534275) and [the tests with the real binary](https://github.com/allamiro/vtop-engine/actions/runs/52447538120). The pull requests up to #1392 that change code name their own runs. For #1400 to #1404 it is the checks of the pull request. By hand, three metadata nodes of v0.12.16 that had stopped at 256 MiB were started with the build of #1400, and three voters were upgraded one at a time under writes with the build of #1401.

**Not run:** this release on AWS. The steps for containers and Kubernetes, the check of the epochs and the comparison of the audit records in [The metadata group has no leader](operate/metadata-without-a-leader.md). A disk that really fails. A real slow link or disk for the snapshot limits. The journal shortening on a cluster or under full load. The memory limits for a large metadata state are reckoned from the code. In one run on one machine the peak was 12 times the snapshot, below the 16 of the estimate.

**Known open in v0.12.17.** These are not fixed in this release.

- **Without a lease, an acknowledged record can be lost after the leader lost its last records** (fixed on `main` by PR #1234, for v0.13.0). What to do is in [Known limitations](reference/limitations.md#known-limitations).
- **Two data node processes on one data directory** can cut an acknowledged record (fixed on `main` in part by PR #1365).
- **`delete_after_commit` can delete bytes that are not archived** (fixed on `main` in part by PRs #1364 and #1320), and a file written out of order can have a part that is never read.
- **`auto_offset_reset: latest` can skip records that are in the topic** (fixed on `main` by PRs #1228, #1233 and #1367, in part).
- **Partitions of a busy Kafka topic can wait**, and retention can remove their records.
- **A spool that was written over is not always told from the old one** (PR #1383 on `main` fixes it in part, for a spool that was deleted and made again, not for one written over in place): no batch of the new content in the ledger and no row that says it was longer; grown past its old length while it could not be opened; rows removed by pruning; on PostgreSQL, rows written by a release before v0.12.7 after the clock was set back, where v0.12.16 kept archived lines and v0.12.17 does not. Lines that an earlier release skipped are not read once a later batch is committed.
- **Entries in an earlier file of the metadata log whose sync failed on an older release** are not written again.
- **Nothing removes a consumer group**, used or not, so the metadata state does not shrink. Leases, segments and topics add to the same state, and none of them is refused at any size. Over 512 MiB every metadata node stops.
- **The list for [v0.12.16](#v01216--a-security-fix-a-file-a-data-node-cannot-read-and-an-epoch-raised-in-the-configuration) is unchanged**, but for its two faults after a failed sync or commit, which are fixed (PRs #1288 and #1275).

**Upgrading from v0.12.16.** Replace the binaries or the image, in any order; a rolling upgrade is safe. No config key, format, ledger schema, frame, default or feature level changes. One limit is higher: a metadata snapshot may hold 512 MiB, where it was 256 MiB. New on disk is the empty file `meta.lock` in each metadata directory, which earlier releases ignore. The image's `latest` tag moves to 0.12.17. From v0.12.15 or earlier, read the notes of every release in between first. The Helm chart is 0.7.24: no template and no value changed, its alert rules have the new `VtopMetaSnapshotLarge` and `VtopMetaGroupsRefused`, and `VtopMetaStateGrowing` has a new text. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v01216-to-v01217).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.16.

**Downgrade.** Only what the compatibility matrix records for the previous release. The upgrade itself has no one-way step. **A metadata snapshot over 256 MiB is one:** v0.12.16 refuses the file and does not start. Apart from that it reads everything this release leaves behind. The faults are then back, and a file or syslog spool with a batch that is not committed needs a look first ([Upgrades](operate/upgrades.md#upgrading-from-v01216-to-v01217)). Records that retention removed do not come back.

## v0.13.0 — a cluster that checks before it leads, counts and deletes, and an engine that names what it could not archive

The first minor release after v0.12.0, cut from `main`. It has every fix of v0.12.1 to v0.12.17, the two security fixes for metadata nodes in v0.12.17 included ([GHSA-9r67-p3m6-672c](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-9r67-p3m6-672c), [GHSA-rh6v-737g-gv8v](https://github.com/allamiro/vtop-engine/security/advisories/GHSA-rh6v-737g-gv8v)). What follows is what no v0.12.x release has. Only v0.13.x receives security fixes from now on. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v012x-to-v0130), which begins with a list of what to check.

- **An engine can refuse to start:** if `upload.bucket` has a dot, a double dash, `/` or `:` on an S3 backend. `vtopctl validate` of the new release says so before.
- **Quorum writes can fail:** if a data node's replica certificate does not name that node.
- **Records can be deleted that v0.12.x kept:** the same `retention.max_total_bytes` now counts the producer sidecars too. Raise it on every node before the first one is upgraded, if you need the history.
- **Old Kafka data can be read again, or new data skipped once more:** under `auto_offset_reset: latest`, at the first start, for a partition without an offset. `earliest`, the default, is not affected.
- **Files can stay that v0.12.x deleted:** `delete_after_commit` keeps a file that it cannot prove to be archived.
- **A leader without a `lease` block that ever lost records from its disk** needs its followers rebuilt, and old directories compared first.
- **What an earlier release skipped or deleted does not come back.**

**Archive engine: data that was lost.** Each of these is fixed in part. What is left is in [Known limitations](reference/limitations.md#known-limitations).

- **A file is read once more before `delete_after_commit` deletes it (PRs #1320, #1364).** It is kept, with a WARN, if it holds other bytes than were archived, if there is no digest to compare it with, or if the ledger has no row of a part of it.
- **A file of an earlier run is deleted only after the store was asked for its objects (PR #1230)**, and not while a range of it is still to be archived (PRs #1286, #1395).
- **A syslog spool that was deleted and made again is read from its start (PRs #1383, #1420)**, also with the inode number and the first bytes of the old one, where the filesystem tells when a file was made. So is a new file with the inode number of a deleted one (PR #1296).
- **A file renamed to a name that no pattern matches is read to its end (PR #1201)** by the engine that was reading it, for up to 128 files.
- **A failed range whose file cannot be opened is read again later, not given up (PR #1269).**
- **A start that cannot read the object store gives up no `VERIFIED` batch (PRs #1376, #1377).**

**Archive engine: Kafka source.**

- **Under `auto_offset_reset: latest` a restart begins where the first start did (PRs #1228, #1368)**, and goes on at the oldest record that is left when retention has passed its position (PR #1233).
- **A backlog in one topic is read many times faster, and its partitions have their turns (PR #1418, refs #1370).** This holds if one full batch for each partition fits into `batching.max_concurrent_batches` times `max_bytes`, if `max_records` ends the passes, and if no other topic gives records in the same passes. Otherwise partitions can still wait ([which ones](operate/troubleshooting.md#kafka-partitions-that-wait-behind-a-backlog)). The batches of all partitions can be in memory at once.
- **One partition that cannot be read does not stop the others, and the checksums of batches are checked (PR #1247).**
- **The engine names** a partition that an open transaction holds up (PR #1255), a topic that the brokers no longer list (PR #1232), what it does not keep of a record (PR #1210), and the records that retention removed of a partition that nothing was read of (PR #1352).

**Archive engine: starts, memory and what it says.**

- **A restart archives what waits in files and spools at once (PR #1162).** So an engine that is restarted often no longer holds it back each time for `max_batch_age_seconds`.
- **A start holds less in memory and is not stopped by a long ledger (PRs #1166, #1209, #1379).** Read passes, the list of files, the search before a delete and `vtopctl scrub` hold less too (PRs #1177, #1161, #1163, #1308, #1152). Memory still grows with the number of files.
- **`vtopctl audit-coverage` tells files with one inode number apart (PR #1373).** A range that the rows cannot decide is `undecided` and fails the audit; `--allow-undecided` lets it pass.
- **A lost range is named as soon as the engine finds its file replaced (PR #1383)**, a damaged value in the ledger with its row (PR #1371), a batch that ended in an error before it was verified with the reason (PRs #1256, #1264).
- **`vtopctl status` and `list-batches` say why a batch failed**, with `--state`, `--source`, `--since` and `--limit` (PR #1251).
- **A pattern that matches nothing and a file that ends without a newline are named (PRs #1216, #1229).**
- **A multipart session file that cannot be used is kept, and holds nothing up (PR #1341).**
- **[Put the sources together again](operate/restore.md)** from the bucket alone: a script, its steps and a test (PR #1219).

**Cluster plane: who leads, and who counts.**

- **A leader compares what a follower holds before it counts it for a majority (PR #1234).** Without a lease, an acknowledged record could be lost after the leader had lost its last records. Both nodes need v0.13.0.
- **A data node locks its data directory (PR #1365)**, so that a second process does not write there.
- **A data node leads only under an epoch that was not used before (PRs #1289, #1354).** It asks the replicas first. A leader that was killed and is back within its lease leads again sooner (PR #1374).
- **A leader refuses by itself once its lease was not renewed in time (PR #1340).**
- **A replica that reads the lease of a range takes writes from the lease holder only (PR #1025, refs #730)**, on a replica plane with TLS.
- **A data node leaves a metadata voter that does not serve it (PRs #1111, #1141).** `lease.admin_peers` has to name the others.
- **A disk that hangs, a stream that no longer answers and a task that ended do not keep a range from another node (PRs #1215, #1259, #1265, #1270, #1274, #1287).** On a node with both roles, the metadata voter answers while the range is opened (PR #1214).

**Cluster plane: disks, retention, certificates and tools.**

- **A crash in the middle of a segment roll no longer keeps a node down (PR #1081).**
- **Retention counts the producer sidecars toward its bound (PR #1099).**
- **A range is read once when it is opened, not twice (PR #1246).** [How long it takes](LIVE_CHAOS_VALIDATION.md#the-time-grows-with-the-retained-range).
- **A renewed certificate is taken over without a restart (PRs #1273, #1283)** if the same CA signed it, on a metrics endpoint only [on a condition](deploy/cluster-plane.md#the-certificate-of-a-metrics-endpoint). Two alerts say before one ends (PR #1243).
- **`vtopctl segment compare`** says which records one replica has and another lacks ([Compare two replicas](operate/compare-replicas.md), PR #1331). `vtopctl node repair` can hold a repair to what metadata records, with `--meta-config` and `--topic` (PR #1113).
- **Feature level 10: who asked for a change of the metadata group's members is committed before the change (#706, PR #1014).**
- **Feature level 11: old leader epochs without a recorded promotion share one record (PR #1105, refs #727).** Below it, every epoch leaves one in the metadata state for good.

**Observability.**

- **33 new alerts, 14 of them page** ([New alerts](operate/upgrades.md#new-alerts)). They cover an engine that is down or only fails, a replica's log that fails, journals that fill up, a replica set that is not the recorded one, and more (PRs #1110, #1146, #1168, #1204, #1221, #1250 and those above).
- **A panic is one line in the format of the log, without its message (PRs #1345, #1349)**, and a connection that ends on one is counted (PR #1326). The released binaries keep the names of their functions (PR #1351).
- **A secret in a message is cut out as a whole (PR #1313)**, and a command that did something keeps its audit record when its output cannot be written (PR #1315).
- **One address holds at most 8 of the 16 connections of a metrics endpoint, and a metadata peer or admin connection without a request is closed after 60 seconds (PR #1317).**
- **The PostgreSQL client offers the hybrid key exchange X25519MLKEM768 (PR #1068).** The server chooses.

**Evidence.** Each pull request names its runs. CI runs the [upgrade and downgrade checks](reference/compatibility.md#upgrade) of this build against the published v0.12.17. The published figures of AWS rounds are from [v0.11.1](benchmarks/aws-v0.11.1.md), [v0.12.7](benchmarks/aws-v0.12.7.md) and [v0.12.16](benchmarks/aws-v0.12.16.md), and those of the group commit crash run from [v0.12.0-rc.3](benchmarks/kafka-crash-group-commit-v0.12.0-rc.3.md). None is from v0.13.0.

**Not run:** this release on AWS. A 7-day cluster soak on it. The upgrade steps on a cluster that was in use, the rebuild of followers and the comparison of old directories in one go included. A disk that really fails: those tests simulate the storage. A comparison of a follower with a log of 100 GB: its time is calculated.

**Upgrading from v0.12.x.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v012x-to-v0130). From v0.12.16 or earlier, read the notes of every release in between first: some have steps before the first start.

- **Order.** Check the replica certificates, the retention bounds and the bucket names first. Then replace the binaries or the image of every engine, metadata voter and data node, in any order, one node at a time, and stop each with SIGTERM. Wait until each follower is connected again before the next. An older data node takes no lock: make sure that its process has ended. Raise the feature level last, if at all. Some of the protection holds only once every data node of a range runs v0.13.0.
- **One-way changes.** Installing the binary takes none. Two raises are permanent, and only an operator takes them, with `vtopctl meta enable-features --level 10` or `--level 11` (11 includes 10). After either, a metadata node on v0.12.x or earlier refuses its directory at open and changes nothing, because the log holds a raise above the level it implements, which is 9. Level 11 also drops detail of old epochs: export it first with an up-to-date `vtopctl` ([steps](operate/upgrades.md#raise-the-feature-level-to-10-or-11)).
- **Not one-way, but it does not come back:** segments that retention deletes under the new count.
- **New on disk,** which v0.12.17 ignores: `data.lock`, `led-grant` and, after a crash in a roll, `range.roll-intent` in a data directory; the optional keys `born` and `resume` in a ledger row; and renamed `*.multipart.json` files in `engine.work_dir`.
- **Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.12.0 (`scripts/config-keys-since.py`), and the cluster-plane role configs have the same keys.
- **Deprecations.** No new one ([the list](reference/compatibility.md#deprecation)).
- **Helm chart 0.7.25** (from 0.7.24; `appVersion` 0.13.0). No values key changed, and in the templates only comments. The alert rules have the 33 new alerts. The image's `latest` tag moves to 0.13.0.

**Known open in v0.13.0.**

- **#1370:** partitions of a busy Kafka topic can still wait in the cases above, and retention can remove their records meanwhile. The wait after a failed batch is unchanged.
- **#727:** no release has passed the 7-day cluster soak. The one that ran, on v0.12.0-rc.4, failed; the fixes for what it found are in v0.12.1, v0.12.2 and, for the epochs that stay in the metadata state, feature level 11.
- **A file written out of order** can still have a part that is not archived. The file is no longer deleted, but without `delete_after_commit` nothing says so.
- **A spool that was written over in place** is not always told from the old one, nor is one that was made again on a filesystem that does not say when a file was made.
- **Under `latest`,** a topic that the group has no offset and the ledger no batch of begins at the end of its log.
- **Wrong records that an older leader's mark already covered** are not found by the comparison of a follower, except the last one.
- **Two processes on one data directory** are still possible from two machines, on a file system without locks, on SMB, and beside a process of an earlier release.
- **The latest offset can be too low right after a leader change.** The Kafka gateway answers with the mark the new leader starts from and no error. No record is lost, and a client that goes on polling gets them all, but a job that reads to the end and stops can stop early ([Known limitations](reference/limitations.md#known-limitations)).
- **A follower that missed a batch stays behind until the next new record, or until its connection is opened again,** on a quiet range, and a producer that repeats an older, acknowledged batch can be refused meanwhile. No acknowledged record is lost ([Known limitations](reference/limitations.md#known-limitations)).
- **Nothing removes a consumer group**, and over 512 MiB of metadata snapshot every metadata node stops.
- **No alert covers short pauses of a range that keep coming back** because its lease is renewed late.
- **The metrics `vtop_tls_handshakes_total` and `vtop_tls_pq_refused_total`** exist, and nothing counts on them yet.
- **Toward 1.0:** #596, #597, #730, #735, #736, #737, #738, #741, #743, #746 and #747 are open. The [release gate](reference/release-gate.md) says where each criterion stands.

**Downgrade.** Only what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release: the state ledger, its prune digests, the audit trail, and a metadata directory whose feature level was not raised. Look for `range.roll-intent` first ([before you go back](operate/upgrades.md#before-you-go-back-to-v01217)). The faults are then back.

## v0.13.1 — an acknowledged record that could be lost, a Kafka partition that stayed unread, and a follower that catches up by itself

A patch release on `main`, cut from v0.13.0. It fixes a fault of the Kafka source that came with v0.13.0, and older ones of the source, the cluster and its Kafka gateway (PRs #1424, #1425 and #1426). One of the older ones can lose an acknowledged record. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0130-to-v0131).

- **Upgrade every data node that can lead a replicated range.** In v0.8.0 to v0.13.0 an acknowledged record can be lost after the same node was granted the range anew. The fix is on the leader's side.
- **If v0.13.0 runs with `auto_offset_reset: latest` and reads from the Kafka gateway of a VTOP data node,** look for a partition that waits before you restart the engine. The restart that the upgrade needs can skip records, or archive the partition from its beginning.
- **Engines that read from the Kafka gateway of a VTOP data node are upgraded before the data nodes.** The other order can bring the fault of v0.13.0 about.
- **On v0.12.x, go to this release and not to v0.13.0.** The steps are those [for v0.13.0](operate/upgrades.md#upgrading-from-v012x-to-v0130).
- **A Kafka client can get a retryable error where it got an end of the log that was too low.** Tools that show the lag report it for as long as it lasts.

**Fixes: Kafka (PR #1424).**

- **A partition under `latest` is no longer left unread.** In v0.13.0 a partition was not read until a restart if the consumer group had never read the topic, the group coordinator or the leader did not answer or refused the first time, or the questions of the first pass took a second or longer together, and the leader does not look offsets up by time, as VTOP's own gateway does not. After the restart it began at the end of its log, unless the answers were late again, and what had come by then was skipped; or at the beginning, if the group had an offset for another partition of the topic. A WARN line repeated meanwhile. The source now starts at the lowest end the leader has told, and a WARN line names what can be missing. Kafka's own brokers look offsets up by time, except in a topic with the oldest message format (before 0.10).
- **A partition under `latest` whose group offset is gone before its first record came,** and whose leader does not look offsets up by time, is read from where the group stood, if the topic is the same one and still reaches there, and else from its beginning.
- **One partition that its leader refuses no longer switches the check for stalled partitions off** for all others that are due (v0.8.0 to v0.13.0).
- **The gateway refuses the latest offset, retryably, as long as it cannot tell the end of the log.** It refuses a fetch at that offset too, when other partitions have filled the response. Right after a leader change it answered with an end that can be too low, and a job that reads to the end and stops could miss acknowledged records. None was lost. On a v1 range that nobody writes to, the refusal can last until the next record. Until then a new consumer group with `auto.offset.reset=latest` has no position, and it can miss that record.
- **A gateway in front of another cluster** no longer tells producers that there is no leader while the other side cannot tell the end of its log.

**Fixes: an acknowledged record that could be lost (PR #1426).**

- **A follower files a record of an older term under that term.** If a node lost its lease for a moment and got it again, a follower that read the new grant late could file a record that a producer sent again under the new term. The replica that wrote the record then cut it at the next election. It was lost if the leader stopped within about a second of the acknowledgement, and the next leader stopped before it had sent the record on. No two replicas had to be down at once. If the third replica was lost instead, the range could be without a leader until it was back. Shown in tests, not seen in a deployment ([Known limitations](reference/limitations.md#known-limitations)).
- **A replica that filed a record wrongly before the upgrade** gets it right when its leader connects again, unless its committed mark was already above the record.

**Fixes: cluster (PR #1425).**

- **A follower that missed a batch gets it without a new write.** A follower that could not read its lease for a moment, or was too slow, stayed behind for as long as nobody wrote to the range, with one copy too few of acknowledged records. The leader now sends what is missing by itself.
- **A producer that sends an old, acknowledged batch again is as a rule answered at once,** unless the batch shares a commit group with one that waits, or stands behind one. It was refused with `quorum not reached` for as long as the followers lacked a later batch.
- **Batches of an older epoch no longer block a follower's queue** after a change of leader.
- **Old records sent to a follower keep their epoch** when their leader is granted a new one in the middle. The follower noted the new epoch for them before. Found by reading the code, not seen live.

**Evidence.** Live chaos scenario 38 failed in 4 of 64 runs on an overloaded host before the change to the followers, and in none of 128 with it. The pull requests name their own runs.

v0.13.0, the release before this one, ran against Amazon S3 on 2026-12-31. In each of 38 runs one engine on one machine archived one log file, 73 MB in 37 runs and 32 MiB in one: 4 runs in the bucket's own region and 34 from another continent. In ten runs the engine was killed during an upload and started again, in four the connection was cut for 60 seconds, and in others packets were lost or the link was slow. A program that shares no code with the engine read every object back and compared it with the file. Nothing was missing. The replicated cluster and the Kafka source were not part of it. The code that uploads, verifies and commits is the same in v0.13.1.

**Not run:** this release on AWS, a Java client against the changed gateway, a failover of real processes with the changed latest offset, and nodes and engines of v0.13.0 and v0.13.1 together: the order of the upgrade is from the code.

**Known open in v0.13.1.** The list for [v0.13.0](#v0130--a-cluster-that-checks-before-it-leads-counts-and-deletes-and-an-engine-that-names-what-it-could-not-archive) is unchanged, but for the follower that missed a batch and the latest offset after a leader change. Of the second one part stays: a fetch from below the mark names the mark as the high watermark, and a client that takes it for the end still stops early.

**Upgrading from v0.13.0.** Replace the binaries or the image, one node at a time: first the engines that read from a VTOP Kafka gateway, and the gateways with a topic on another VTOP cluster, then the data nodes. Otherwise the order does not matter. No config key, format, ledger schema, frame, default or feature level changes, and nothing is a one-way step. The Helm chart is 0.7.26, with no change to its templates, values or alert rules. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0130-to-v0131).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.13.0.

**Downgrade.** Only what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release, in the opposite order. The faults are then back.

## v0.13.2 — a retry that was called delivered too early, a producer that waited for ever, and ranges made by v0.1.0 or v0.2.0

A patch release on `main`, cut from v0.13.1. It fixes three faults of the cluster (PRs #1430, #1431 and #1432), all older than v0.13.1. They were found by reading while a faster way to take records was being built, which is not in this release. The first can lose a record that a producer was told is delivered. The archive engine and its sources do not change. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0131-to-v0132).

- **Upgrade every data node that can lead a replicated range.** The fixes for producers are on the leader's side.
- **Look for a file `range.segment` in the data directories before you restart a data node.** Only ranges that v0.1.0 or v0.2.0 created have it. Retention can have left such a range so that it is refused at the next start, with v0.13.1 as with this release. Then upgrade one replica at a time.

**Fixes: a record called delivered that a majority may not hold (PR #1430).**

- **A batch sent again after 65,536 or more newer records of its producer is called delivered only once a majority holds it.** In v0.6.0 to v0.13.1 the leader answered so from its own log alone, also while the followers were away. If its disk was then lost, the records were gone and the client did not send them again. A stock Kafka client has at most five batches under way and does not get that far ahead of a batch that failed. Shown in tests, not seen in a deployment ([Known limitations](reference/limitations.md#known-limitations)).
- **The leader asks its followers itself.** Until they answer, the producer is told to retry. On a range that nobody else writes to, it would otherwise retry for ever.

**Fixes: a producer that waited for ever (PR #1432).**

- **A late copy of a delivered batch no longer holds an idempotent producer back.** In v0.6.0 to v0.13.1 such a copy could arrive from a dropped connection and fail for a moment, because a lease renewal was late or no majority answered. The Kafka gateway then told the producer to retry every later batch until it gave them up. Nothing that was acknowledged was lost. Shown in tests, not seen in a deployment.
- **Several failed batches of one producer are kept apart.** Only one was remembered. After it had landed, a new batch that arrived before the retry of the next failed one was called out of order. And a batch that failed for good after it had been told to retry made later ones retry, where they should have been told that they are out of order.

**Fixes: ranges created by v0.1.0 or v0.2.0 (PR #1431).**

- **Retention, and a cut of the whole log, remove the files of a first segment with the old name.** In v0.3.1 to v0.13.1 retention left them, and after a later retention the range was refused at the next start. No record was lost. A cut did the same from v0.2.1 on. In one rare case after a cut the range opened, and served the records that the cut had discarded.
- **A range that already has the gap is still refused,** because one that lost its segments looks the same. The error now names the file, and the [runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures) says what to check, and what to do if you cannot tell.

**Evidence.** Each fix has tests that fail on the code of v0.13.1, and each part of it has a test that fails when the part is taken out. A range that the log code of v0.2.0 wrote goes through a retention and opens again. The pull requests name their runs.

**Not run:** this release on AWS, a cluster that goes through the upgrade and the runbook, nodes of v0.13.1 and v0.13.2 together, and a real Kafka client whose connection drops at the moment of the fault.

**Known open in v0.13.2.** The list for [v0.13.1](#v0131--an-acknowledged-record-that-could-be-lost-a-kafka-partition-that-stayed-unread-and-a-follower-that-catches-up-by-itself) is unchanged. Three things are left of the faults above: on a v1 range, after two changes of the leader, a retry of an old batch can have to wait for the next new record; a client with more than 16 batches of one partition under way can still be told to retry until it gives up; and a replica that already serves records that a cut had discarded is not repaired, so rebuild it ([runbook](PRODUCTION_HA.md#18-operator-runbook--rollback-procedures)). The file source uses more processor time for each byte than v0.11.1 did, mostly for the SHA-256 it has kept of a file's content since v0.12.0 (#984, #748).

**Upgrading from v0.13.1.** Replace the binaries or the image, one data node at a time. No config key, format, ledger schema, frame, default or feature level changes, and nothing is a one-way step. The Helm chart is 0.7.27, with no change to its templates, values or alert rules. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0131-to-v0132).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.13.1.

**Downgrade.** Only what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release. Look at the ranges that v0.1.0 or v0.2.0 created first ([before you go back](operate/upgrades.md#before-you-go-back-to-v0131)). The faults are then back.

## v0.13.3 — batches that were called delivered and were not stored, and large files that are read faster

A patch release on `main`, cut from v0.13.2. It fixes one fault of the Kafka gateway that can lose records (PR #1436), and a file source that had become slower since v0.11.1 (PR #1435). The fault was found in a review of a faster way to take records, which is not in this release. VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0132-to-v0133).

- **Restart an idempotent Kafka producer before it has written 2,147,483,647 records to one partition in one session,** until every data node that can lead the range runs this release. At 10,000 records a second that takes 2.5 days.

**Fixes: batches called delivered that were in no log (PR #1436).**

- **A producer that has used up its sequence numbers loses nothing unseen.** It counts on from 0, and the log does not. The gateway refused the batch that reached the end. In v0.6.0 to v0.13.2 it took the batches that were already on the wire behind it, up to four, or more if the connection dropped at that moment, for old ones and called them delivered. They are now told to come again, and the client sends them under a new epoch. Shown in tests and with the Java client and librdkafka, not seen in a deployment ([Known limitations](reference/limitations.md#known-limitations)).

**Fixes: the speed of the file source (PR #1435).**

- **Files and syslog spools are read through a buffer of up to 256 KiB, not 8 KiB.** With 10,000 lines in a batch, the default limit, archiving a large file was 48 and 62 % faster than in v0.13.1 on two machines with two CPUs for the engine, and faster than in v0.11.1. With batches of 16 MiB it was 12 to 38 % faster with a store 0 to 15 ms away. There is no gain with a store 100 ms away, or with 100 lines in a batch. Only files were measured, on GitHub's runners and not on AWS. The pull request has the tables.
- **The digest of every byte read stays.** It is how a renamed or copied file is recognised since v0.12.0, and most of the processor time that was added since v0.11.1. On two of six processor types the engine still uses more of it for each byte than v0.11.1 did. On one of these two, with batches of 16 MiB, it is also still 3 % slower than v0.11.1.

**Evidence.** Both changes have tests that fail when a part is taken out. The four tests of the gateway fail on the code of v0.13.2. Nobody wrote 2^31 records: the tests raise the numbers that the log keeps, and the clients began near the end. The pull requests name their runs.

**Not run:** this release on AWS, a cluster of several processes with a producer at the last number, nodes of v0.13.2 and v0.13.3 together, and the speed of syslog spools and of very many small files.

**Known open in v0.13.3.** The list for [v0.13.2](#v0132--a-retry-that-was-called-delivered-too-early-a-producer-that-waited-for-ever-and-ranges-made-by-v010-or-v020) is unchanged, but for the file source. Two things are left in the Java client when a producer reaches the last number. If it does not hear of the refusal, it can stand still on that partition until its `delivery.timeout.ms`. And a batch that was still in doubt at that moment can be stored after the later ones, and twice; that one is from the client's code and was not run. The gateway still does not count on as a Kafka broker does, which needs a feature level.

**Upgrading from v0.13.2.** Replace the binaries or the image, one data node at a time. No config key, format, ledger schema, frame, default or feature level changes, and nothing is a one-way step. The Helm chart is 0.7.28, with no change to its templates, values or alert rules. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0132-to-v0133).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.13.2.

**Downgrade.** Only what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release. The fault is then back: restart a producer that may be near the last number first.

## v0.13.4 — a leader that lacks records gives way, and a replica known to have lost some does not count

A patch release, cut from v0.13.3 on a branch of its own, because `main` already carries work for v0.14.0. It fixes three faults of the cluster plane. Two can lose acknowledged records after a disk was replaced or went back to an older copy, and each fix closes **only a part** of that gap (PR #1441 and PR #1443). The third concerns a metadata node that is stopped while it installs a snapshot from the leader (PR #1442). VTOP is still a prototype: the bar for calling it more is #714.

**What an operator must know first.** The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0133-to-v0134).

- **Let every replica catch up before each restart of a data node.** With three replicas, a range that needs a new leader now waits if one replica is down and another is known to have lost some of its records (from metadata feature level 6 on). In rare cases it waits with all replicas up. Up to v0.13.3 it elected a leader that may have lacked some.
- **Do not start a replica from an older copy of its disk.** That is still not safe. Keep the copy aside, and rebuild the replica from a leader that holds the records, by [the steps](operate/lost-replica-disk.md#when-a-replicas-disk-is-lost-steps).

**Fixes: replaced disks and older copies, in part (#727).**

- **A leader that lacks acknowledged records stops (PR #1441).** A follower that still has them tells the leader so when it connects. The leader used to log it and go on, and then acknowledged new records at the same offsets. Now it gives the range up, and for 5 minutes, or until it has the records, it neither asks for the range nor votes for a replica without them. This helps only while nothing was written since the loss. On a `segment_format: v2` range an election writes a marker at once, so it does not help there after one. Nor does it with fixed roles ([all exceptions](operate/lost-replica-disk.md#the-leader-itself-lost-records)).
- **A replica that is known to have lost records does not count in an election (PR #1443).** Metadata keeps what each replica answered when a leader was elected. A replica that now holds less than that proves does not count, unless every replica answers, with a history that can be compared with the candidate's, and none has more than the candidate. The other answers still elect a leader if those that prove their history are a majority of the replica set. The rule is kept by a candidate that runs v0.13.4, and it uses only elections that a leader of v0.8.0 or later recorded with metadata feature level 6 or higher.
- **Still open:** records acknowledged since the last election that the replica answered, which is the likeliest case; records that it held above the boundary of that election; a replica that is being filled and has passed that position; a range that has had only its first leader. Closing these needs a feature level ([all open cases](operate/lost-replica-disk.md#what-is-not-covered-by-it)).

**Fixes: the metadata group (PR #1442).**

- **The term of the last purged entry comes from the snapshot.** A node that was killed while it installed a snapshot could name a wrong one from its second start on. If it then led, a follower could delete an entry that the group had committed, and fetch it again with the leader's snapshot. With five voters and two more stops in that time, the entry could be lost. That is from the code; no lost entry is known ([register](reference/data-safety-register.md)).

**Evidence.** Each part of the three fixes has a test that fails when it is taken out, and the new tests fail on the code of v0.13.3. The first fix also ran on real processes (live chaos scenario 41). The pull requests name their runs.

**Not run:** this release on AWS, nodes of v0.13.3 and v0.13.4 together, and the second fix with a disk that was put back on real processes.

**Known open in v0.13.4.** The list for [v0.13.3](#v0133--batches-that-were-called-delivered-and-were-not-stored-and-large-files-that-are-read-faster) is unchanged, with what is still open above.

**Upgrading from v0.13.3.** Replace the binaries or the image, one node at a time. No config key, format, ledger schema, frame, default or feature level changes, and nothing is a one-way step. The Helm chart is 0.7.29, with no change to its templates, values or alert rules. The steps are in [Upgrades](operate/upgrades.md#upgrading-from-v0133-to-v0134).

**Silently ignored keys.** None. No `config.yaml` or `streams.yaml` key was added since v0.13.3.

**Downgrade.** Only what the [compatibility matrix](reference/compatibility.md#downgrade) records for the previous release. The faults are then back.

## After v0.13.4

The theme stays **the road to 1.0**: the criteria in #714 that must be met before
VTOP is called anything but a prototype. Still to come are a 7-day cluster-plane
soak that passes (#727), a full 24-hour history-checker campaign that is green,
the format freeze (#743), an independent security review (#730), the runbooks
completed by someone who did not write them (#735), sizing and benchmarks on
dedicated hardware (#736, #737) and a pilot (#738). The head-to-head throughput
run against Apache Kafka stays open (#596). Where each criterion stands is in the
[release gate](reference/release-gate.md).

## Planned, not in v0.13.0

Whole-file archives, from the limits the
[verified migration](operate/verified-migration.md#limits) and
[science archive](operate/science-archive.md#limits) guides list. None of
these is built, and none has a release yet. Each is read-only or only delays
or refuses a read, except the first, which changes the read path and needs a
crash-sweep test.

- **Streaming whole files.** Hash and upload a whole file from its
  descriptor in parts instead of reading it into memory, lifting the
  `batching.max_bytes` ceiling for whole-file mode. The marker still moves
  only after VERIFIED.
- **A settled-file gate and an expected-checksum check.** Read a whole file
  only once it has stopped changing (an age, or a completion marker), and
  refuse a file whose digest does not match the checksum its producer wrote
  beside it, before anything is sealed.
- **`vtopctl export --format bagit|ro-crate`, `vtopctl bag-verify` and
  `vtopctl restore --path`.** Write a BagIt manifest and an RO-Crate
  description from the ledger and the manifests, verify one, and restore
  files by their original path with their digest checked.
- **`vtopctl plan`.** Before a run: the files a config matches, their
  bytes, the ones over `max_bytes`, and the objects and requests the run
  will make.
- **`vtopctl export-report`.** One signed record of a migration: each file
  with its object, digest, verification method and time, the totals and the
  exceptions, in JSON, CSV and `sha256sum` form.
- **`vtopctl audit-coverage --inventory`.** Reconcile the ledger with an S3
  Inventory report (missing and extra objects, size, encryption, Object
  Lock) without a HEAD per object.
- **`upload.storage_class`.** Write into a storage class other than the
  default, refusing a class the configured verification or the scrub cannot
  read.

Work that the v0.12 guides for edge sites name as missing
([industrial edge sites](deploy/industrial-edge.md#what-is-not-shown-yet)):

- **Edge footprint measurements.** Memory, CPU per GiB, binary size, ledger
  and staging write volume, and bytes on the wire per archived byte (with a
  HEAD verification and with a read-back), measured on an aarch64 board with
  the [edge profile](../examples/industrial-edge/config.yaml), through a link
  outage, and published with their conditions. Until then they are "not yet
  measured" ([limitations](reference/limitations.md)).
- **Event time from file and spool sources.** Read a record's time from a
  JSON field or a CSV column of a file, and from a spool's line (RFC 3164 with
  a configured year and zone), into the batch's earliest and latest times, so
  that `partitioning.time_source: event` files late data after an outage
  under when it was measured. A replay must rebuild the same object key, as
  the Kafka path already does.
- **A byte budget for metered links, with upload windows.** A budget of
  bytes per period and the times of day uploads may run, gating uploads and
  never commits, with read-back downloads counted in the budget and in a
  metric.

## Versioning

0.x. Minor versions may break compatibility. A release is published as a full
GitHub release; a hyphenated version such as `0.12.0-rc.1` is published as a
pre-release, and the container image's `latest` tag does not move to it. What each format promises, the rules for
changing one, the deprecation notice and the path to 1.0 are in the
[compatibility policy](reference/compatibility.md) (#743). **Upgrades are
tested** (#291): CI proves a data directory written by the newest patch of
each released minor series (v0.2+) opens under the current build, serves
byte-exactly, and still serves after a restart; newly published tags join that
matrix automatically. **Downgrades are not supported**, except for what the
[compatibility matrix](reference/compatibility.md#downgrade) records for the
previous release (the state ledger, its prune digests and the audit trail): a
newer release's directory may hold artifacts an older release cannot
interpret, and nothing else tests that path; going back means a fresh
directory or a verified backup taken before the upgrade (of the state ledger;
an older copy of the metadata tier
[can lose acknowledged records](operate/backup-and-recovery.md#the-metadata-tier)).

Which releases get fixes, what a 0.x minor may break, and what 1.x will
commit to are in [Versioning and support](SUPPORT.md).
