# Running a benchmark round on AWS

Everything one round needs: launch a host, watch it, stop it, bring the results home, tear it down. A round is one EC2
host that runs a list of benchmark plans, uploads after every finished row and terminates itself. Nobody signs in to
it, and it has no inbound port.

**A round runs a published release or release candidate**, never a branch or a commit. The harness may be newer than
the release: `--harness` lays a commit of `main` over it. Every run records both.

## The script runner

The commands here do not call AWS. Each one that needs AWS **prints one self-contained Python script**, to be run in a
sandboxed runner that holds the account's sign-in. That runner has `boto3` and little else: no local files, no
`tarfile`, no shell, no package of this repository, and only `region_name` as an argument to `boto3.client`. So a script
carries everything it uses, the user-data included, and ends in the expression `result`.
`benchmarks/tests/test_aws_kit.py` holds every printed script to those rules.

A script holds only the functions its command needs, so a read-only one has no code that could change anything. The
answers name the account's instances and buckets: do not paste them into an issue or a pull request.

## The files

| file | what it is |
|---|---|
| `launch.py` | checks a round, the release and the money; prints the launch script |
| `watch.py` | prints the script that shows a launch, or that stops it after a stage or at once |
| `rehearse.py` | prints the scripts that try both failsafes on two small hosts, and judge them |
| `collect.py` | lists, downloads and verifies the results, and prints their figures |
| `ingest.sh` | puts verified runs into this checkout, for a data pull request, and scans them for identifiers |
| `teardown.py` | prints the script that deletes the bucket and lists what is left in the region |
| `rounds/*.json` | the rounds |
| `guard.py`, `remote.py`, `kit.py` | the money guard, the code the scripts are cut from, and what the commands share |
| `userdata.sh.tmpl`, `queue.sh`, `sync.py` | the host: its first boot, its queue, its uploader |

## January comparison schedule

Launch in this order. A stage that a round has no time for is skipped, so each round has its most important stage first.

| round | hours | at worst, USD | stages, in order | what VTOP reads |
|---|---|---|---|---|
| `january-a1` | 18 | 14.17 | kills and rotation; store outage; VTOP's spool drain; Kafka kills with read-back; the topic made again | syslog spool; then Kafka |
| `january-a2` | 16 | 12.73 | kills and rotation: Fluent Bit and Vector, then VTOP | file |
| `january-a3` | 16 | 13.04 | drain; live; live at a 5 s batch age | file and syslog spool; the batch age on Kafka |

**The short form of `january-a1`** runs its first three stages: `--hours 8 --stop-after 3`, 7.07 at worst. The gate (45
minutes), the stages (192, 74 and 36) and the queue's reserve (20) take 367 of the 420 minutes to the host's own
deadline. The drain comes last and starts only with 56 minutes left, so it is skipped when the first two end more than
53 minutes late.

Give `--stop-after` at the launch. Without it the queue goes on after stage 3 with whatever still fits: Kafka under kills
(438 minutes) does not, but the topic made again (138) does when the first three end about 85 minutes early, and it then
runs to the end of the 8 hours. After the download, `verify` lists the stages that did not run as `MISSING`, and
teardown wants them named: `--without archive-v01214-correct,archive-v01214-recreated-topic`, with
`spool-v01214-drain-vtop` added when the drain was skipped.

The times include the plans' cooldowns. The queue needs 20 minutes in reserve to start the last stage. A slow stage can
still cause the queue to skip a later one.

## November's cells again

The `november-cells-vtop` round (7 hours, 6.48 at worst) runs VTOP alone with the `hosted` plans of the v0.11.1 round of
November 2026 (#746, #747, #748): files and Kafka under kills, rotation, and the upload over a policed link. The harness
has changed since, so not every row can be read beside November's:

| rows | beside November's |
|---|---|
| files: kills at a seeded time, rotation, stopped while rotating; Kafka: K1 to K3; the policed link | yes, for what was lost, stored twice or left behind |
| files: K1 and K2 | no: the S3 tap counted VTOP's own bucket request then, so the kills came one request earlier, or not at all. The v0.12.7 round has the same plans with the corrected tap |
| Kafka: `verify-fault` in `time-kills` | no: a profile that reads no object back is refused there now. `readback` is the cell that tests it, and November did not run it |
| the seconds to the first object after a restart, in every row | no: measured in another way since |

The January plans are other cells: most have more records per run, and some have other kill points.

## Seven-day cluster soak

The `soak-7d` round (#727) reserves 176 hours on one host. It cannot be shortened.
Before printing a launch script, the kit checks the feature level supported by
the published release against the level required by the harness. A missing
level or an older release such as v0.12.14 (level 9) stops the launch. The
metadata fix needs level 11. The driver also checks the running cluster.

The smoke profile must pass before the seven-day profile starts. The host
uploads evidence hourly. A reboot ends the experiment because the cluster
cannot resume from those uploads. A passing smoke alone provides no
seven-day evidence.

## A round, step by step

Needs Python 3.9 or newer, `git`, and this clone at the harness commit, with `git fetch origin --tags` done.

**1. Read the spend.** Every launch asks for four figures and has no default for any of them. Read them again for each
launch: after an hour they are refused.

```bash
MONEY=(--spent-month 12.40      # this month's bill so far, the whole account
       --spent-total 23.10      # what the bill holds for the open test rounds, all months
       --unbilled 0             # spent in the last 48 hours on anything this kit did not launch
       --spent-as-of 2027-01-05T12:00Z)   # when you read them
```

**2. Rehearse the failsafes**, once per account and after any change to the first part of `userdata.sh.tmpl`. Two
`t3.micro`, about $0.01, and less than $0.10 if neither failsafe works before the two hours are over. The script asks
EC2 with a dry run whether it would start both, before it makes anything, the ledger included.
Run the second script **15 to 20 minutes** after the first: AWS may record no time for a host
that shut itself down, and a later look then proves nothing. Launch nothing until it says `"passed": true`. The very
first rehearsal in an account also makes the ledger (below), with `--new-ledger`. No round is launched without one.

```bash
python3 benchmarks/aws/rehearse.py "${MONEY[@]}"        # the very first time: --new-ledger
python3 benchmarks/aws/rehearse.py --launch <the id the first one printed>
```

**3. Dry runs.** The first makes no AWS call. The second prints a script that reads the account, makes every check, and
asks EC2 whether it would start the host.

```bash
ROUND=(--round january-a1 --tag v0.12.14 --harness <full commit id on main>)
python3 benchmarks/aws/launch.py "${ROUND[@]}" "${MONEY[@]}" --dry-run
python3 benchmarks/aws/launch.py "${ROUND[@]}" "${MONEY[@]}" --dry-run --print-script
```

**4. Launch.** A script is good for one hour and for one launch. Run again, it says so and leaves the first host alone.
It asks EC2 with a dry run first, with the exact type, image, instance profile and tags. When EC2 refuses, it stops with
`nothing was made` and the reason: no bucket, no ledger record, no schedule.

```bash
python3 benchmarks/aws/launch.py "${ROUND[@]}" "${MONEY[@]}" --print-script
```

`--stop-after 3` ends the queue after stage 3. The script writes that number before the host may start, so nothing has
to be done in time after the launch. `watch.py --stop-after` changes it later. A host that cannot read it goes by the
last number it read.

If no answer comes back, run the watch script at once. It says when a host has no EventBridge terminate. Tear down a
launch that failed, too: until then its record counts the round's `extras_usd`.

**5. Watch, and stop.** The launch id is in the first line of the launch script.

```bash
LAUNCH=(--round january-a1 --launch 20270105t1200z)
python3 benchmarks/aws/watch.py "${LAUNCH[@]}"                   # read only; look at `alerts` first
python3 benchmarks/aws/watch.py "${LAUNCH[@]}" --stop-after 3    # end the queue after stage 3
python3 benchmarks/aws/watch.py "${LAUNCH[@]}" --stop-now        # terminate; what was uploaded stays
```

Look after 15 minutes (`out/status.txt` exists), after an hour (`GATE PASS`), then every few hours.

**6. Collect.** Save the listing script's answer as JSON, get one presigned URL for each key that `need` prints, and
write them to a file as `KEY URL` lines.

```bash
python3 benchmarks/aws/collect.py list "${LAUNCH[@]}"
python3 benchmarks/aws/collect.py need listing.json
python3 benchmarks/aws/collect.py fetch urls.txt round/
python3 benchmarks/aws/collect.py verify listing.json round/     # sizes, SHA-256, complete or not, sources read
python3 benchmarks/aws/collect.py figures round/runs/<run id>    # the figures a results page quotes
```

`verify` names every stage that the round asked for and that left nothing (`MISSING`), a run that is `NOT COMPLETE`
(also one that stopped before its first row, or a soak without a verdict), one that was not packed and has raw files
only, every run whose rows read other sources than the round says, and every stage whose `assert` did not pass. It also
prints what the host cost at most. The launches of the next 48 hours count that by themselves. After that it has to be on the bill, and so in `--spent-total`. If it says `COST UNKNOWN`, find the
cost first.

**7. Tear down**, only after `verify`. When it said that runs are lacking, teardown refuses until `--without RUN,RUN`
names exactly those, a stage that you stopped the queue before included. The script refuses while a host of the launch is
not terminated, when the bucket no longer holds exactly what was verified, when it was printed for another region than the launch's (`--region`),
and when the ledger does not know the launch. It deletes the launch's buckets in other regions too, and only buckets
recorded as created by this launch, with the expected name, account and unique run tag. It checks all of them before
deleting any. If creation or tagging lost its answer, inspect the account for an empty bucket without a confirmed
record. The kit leaves it alone. The script then lists instances, volumes, addresses, snapshots and schedules in
the region, and the buckets of every other launch, in any region. A list it may not read says `NOT CHECKED`. For a
launch that failed before its host wrote anything, use `--empty` in place of `--from`.

```bash
python3 benchmarks/aws/teardown.py "${LAUNCH[@]}" --from round/
```

**8. Ingest.** `benchmarks/aws/ingest.sh round/ january-a1` places the complete runs. Then follow
[Ingesting a results directory](../README.md#ingesting-a-results-directory-the-v0110-aws-round). It can be run again: what
is in place stays, and nothing is replaced.

## The money guard

A host starts only when

    not yet billed + the most every live host can still add + the most this host can cost
        <= min(month cap - month to date, total cap - round so far)

- **The limits** are the owner's and stand in `guard.py`: 80 USD in a month and 100 in total. `--cap-month`,
  `--cap-total` and `--warn-month` can lower them for a launch. Nothing raises them, and the printed script checks that
  again.
- **Above 75 in the month** a person decides: the refusal names the amount, and `--approved-month-usd` accepts it up to
  that amount. The caps still hold.
- **The most a host can cost** is its hourly price (instance, public address, disks) up to the EventBridge terminate and
  a quarter of an hour more, plus the round's `extras_usd`.
- **The evidence of every row** is in the extras: 8 MiB a row at most, stored twice for a month and downloaded once each.
  The dry run prints `evidence_rows` and `fixed_costs_usd`. The rows are counted from the plans, so the launch refuses
  when the plans here and at the harness commit give another number of rows.
- **A bill lags.** A host's cost is taken to be in the figures only for the time before 48 hours before you read them.
  Later hours are counted here, for live hosts and for hosts that ended, and are added to your `--unbilled`. A round's
  `extras_usd` are counted here until 48 hours after its teardown, since storage costs as long as it lasts.
- **The ledger.** EC2 forgets a terminated host after about an hour, and its tags sooner. So every launch writes down what
  its host can cost, before the start, in a small bucket of the kit that outlives the launches (`...-ledger`). The next
  launch reads it. A host whose end nobody saw counts up to its terminate time, or up to the first launch, rehearsal or
  teardown that found it gone. EC2 lists one region, so only a look into the host's own region ends its record.
- **The total is held against the ledger.** The first rehearsal with `--new-ledger` records the opening
  `--spent-total` and `--unbilled`. For 48 hours the opening unbilled amount sets a minimum for unbilled spend.
  After that it joins the opening total. Add what the ledger's hosts of this budget (`BUDGET_FROM` in `guard.py`)
  cost at most before the lag. The result is the minimum for `--spent-total`. A lower figure refuses and the refusal
  names the minimum. This may count some money twice, for example when restoring a marker with host records still in
  place. Check the opening figures carefully. The kit cannot find missing costs from before its first rehearsal.
- **Do not delete or empty the ledger.** Then nobody knows any more what the hosts of the last 48 hours cost, what the
  older ones add to the total, which buckets are left in which region, or when a launch may be torn down. A ledger that
  is missing, has lost its marker (`ledger.json`), or cannot be read or written refuses every launch, and
  `watch.py` says `NO LEDGER` and shows what EC2 lists. To go on, find those hosts on the bill, put the last 48 hours
  in `--unbilled` and the rest in `--spent-total`, and rehearse with `--new-ledger`. Nothing makes a ledger without that
  flag. One record that somebody deletes by itself is not noticed.
- **Unknown is not zero.** A figure that is missing, not a number, over an hour old or from last month refuses. So does a
  Cost Explorer that does not answer, an instance type with no written price, a running host without the kit's cost
  tags, a host past its terminate time, and a host of somebody else that ended after you read the figures: read them
  again, with its cost in `--unbilled`.
- **The script checks again** with what AWS says at that moment: the higher of your figure and Cost Explorer's, and every
  instance in the region. It checks once more after its host has started, in case another launch passed the same check
  at the same time, and terminates its own host if both do not fit, or if the other one is of the same round.

`--fit` shortens a round to what the money allows, never below its `min_hours`. `--hours` sets a shorter time.

Prices are in `guard.py`. They were read from public pages in November and December 2026: check them before a round. Only
`us-east-1` has prices, so the kit launches nowhere else.

## The failsafes

Every host has two, and neither needs the other:

1. **On the host,** a service waits for a deadline that is written at first boot, uploads what is left and powers off. A
   power-off terminates the instance. It survives a reboot, and it is the first thing a host starts. The same service
   powers off when the gate has not passed 15 minutes after its time, whatever hangs, and when the queue has not been
   running for 15 minutes, such as after a reboot without the data disk. Its deadline is one hour before
2. **from outside,** a one-time EventBridge schedule terminates the instance, whatever state it is in.

A launch without either is refused. The script checks the user-data and the shutdown behaviour before it starts the
host. Right after, it creates the schedule and reads it back. Even if the schedule name was taken, it checks the
time, time zone, window, role, action and instance. If that fails, it terminates its own host at once. The host does
no work until it has read the object the launch writes last. It powers off when that is missing 15 minutes after boot.
Then it writes an object and reads it back, and powers off if it cannot: such a host has nothing in its bucket, or no
more than was there before.

The host also powers off when its first boot fails, and when the queue ends or dies. Once the gate has passed, a last
upload that fails is tried until 15 minutes before the on-host deadline. A queue that dies is uploaded first, with a line
in `out/status.txt` that says so. A tool or a node that the kernel kills for memory does not end the queue: that is a
result. One gap is left: a launch script that is cut off between the start of the host and the schedule leaves a host
with the on-host failsafes only. Watching right after a launch closes it.

## The round file

`rounds/<name>.json`. The launch refuses an unknown key, a missing one, and a round whose stages do not fit its time.

| key | meaning |
|---|---|
| `name` | the file's name: lower-case letters, digits, dashes, 24 at most |
| `issues`, `about` | which issues it serves, and one or two sentences for the reader |
| `instance_type` | one with a price in `guard.py` |
| `root_gib`, `data_gib` | the two gp3 disks; everything a run writes goes to the second |
| `hours` | until the EventBridge terminate; the on-host deadline is one hour earlier |
| `min_hours` | the shortest time that is still worth launching (`--hours`, `--fit`) |
| `extras_usd` | the most that everything but the host and the rows' evidence can cost: storage, requests, download, transfer between regions, and CloudTrail events and their storage |
| `gate` | `minutes` since boot (60 at most) and `stages` (`kind`, `plan`, optional `tools`, by default `vtop`) that must be `ok` throughout before anything else runs |
| `stages` | in order of value, since a round may end early |
| `docker` | optional, default true: install Docker |
| `swap_gib` | optional: swap on the data disk, for the harness |
| `packages` | optional: Ubuntu packages |
| `kernel_modules` | optional: loaded at boot, from `linux-modules-extra` when the kernel lacks them |
| `bucket_regions` | optional: regions in which the launch makes one bucket each for the round's test objects. The host finds them in `VTOP_REGION_BUCKETS`, as `region=name,region=name`. The teardown deletes them with all they hold, so results do not belong there |
| `release_binaries` | optional: download the release's archive and check its sum and signature before the queue |

A stage:

| key | meaning |
|---|---|
| `name` | with the kind and the release it makes the run id: `spool` + `v0.12.14` + `drain` is `spool-v01214-drain` |
| `kind` | `benchmarks/<kind>_compare/run.py`, or `soak` for `scripts/live-chaos/soak/cluster-soak.sh` |
| `plan` | a plan in that kind's `plans.json`, or a soak profile |
| `minutes` | what it takes; a stage starts only with 20 minutes more than that left. How long it may run: see "What the host does" |
| `sources` | what VTOP reads in it, from `file`, `whole-file`, `syslog-spool`, `kafka`, `cluster`: a result for one source says nothing about another |
| `host_class` | optional: `dedicated` (default) or `hosted` |
| `tools` | optional: a comma list, a subset of the plan's |
| `must_pass` | optional: end the round unless the run is complete and every row is `ok` |
| `assert` | optional: a module run as `python3 -m <module> <run directory>` from `benchmarks/`; its output is kept as `out/<run id>.assert.txt`, and a non-zero status fails a `must_pass` stage |
| `report` | optional: the run's `report.json` (`doc`, `img_dir`, `supersedes`), written by `ingest.sh` |
| `pending` | optional: the plan is not merged yet. The launch refuses the round until it is |

**A new comparison kind** needs no change here if

- its name has no dash (lower-case letters, digits, `_`), and it lives in `benchmarks/<kind>_compare/` with a `run.py` and
  a `plans.json` whose `plans` holds the plan;
- `run.py` takes `--plan`, `--host-class`, `--tools`, `--run-id`, `--resume` and `--budget-minutes`, takes them again
  beside `--resume`, and exits 0 only when every expected row is there;
- `run.py --check RUN_DIR` says in its first line whether the run is complete, and exits 0 only then. `verify` and
  `ingest.sh` call it, on a copy without store snapshots (`snap-*`);
- its rows keep what they counted, with `compare_common/row_evidence.py` and `stored_records` in `environment.json`.
  Then an `ok` row without good evidence does not count as `ok` here;
- it writes `results/<run id>/<kind>.csv` with the columns `cell`, `status`, `note`, `system` and `profile`, and `source`
  when VTOP reads more than one, and an `environment.json` beside it.

`figures`, `verify` and the queue read `<kind>.csv` only. Other tables in the run directory, such as a `timeline.csv`, are
uploaded, checked against their sums and ingested, and their figures are up to the kind.

**A soak round** sets `release_binaries`, `"docker": false` and `"packages": ["gcc", "iptables", "iproute2"]`, puts the
`smoke` profile in the gate and the long one in `stages`. Its run directory is uploaded every hour, without `work/`
except `work/logs/`. A reboot ends a soak, since its cluster is in memory.

A round is tested as it is committed: `python3 -m pytest benchmarks/tests/test_aws_kit.py`.

## What the host does

The queue checks both failsafes and the bucket, runs the gate, then the stages. A tool that fails is a result, so it goes
on. A run that ended early, or gave no row, gets one more try, with the same arguments. After that a stage without a row
that is `ok` has a line with `NO RESULT`, and the next stage runs. An `assert` that does not pass does not stop the queue
either. A gate that ends before its first row, as after a failed download, also gets one more try, within the gate's
minutes. The queue stops at a gate that is not `ok`, a stage that had to pass, the deadline, or a stop you asked for. It says
`queue complete` only when every stage ran and gave a result, and else names the ones that did not.

The last stage has all the time that is left, except 15 minutes for the upload. An earlier one, both tries together, has
the larger of its `minutes` and a fifth, and what is left beside the later stages: the `minutes` of all of them, the 20
more that a stage needs to start, and 10 to pack and upload the run. When none of the later stages could start after
that, there is nothing to save time for, and the stage has all that is left, as the last one does. Stages after the one
to stop after do not count. In the bucket:

| key | what |
|---|---|
| `out/status.txt` | one line per event; the last one says why the queue ended |
| `out/<run id>.log`, `.tgz`, `.sha256` | per run: the harness's output, the run directory, its sums |
| `out/<run id>.whole` | the sum of the `.tgz`. Empty: the run went on after that archive, or could not be packed, so `need` lists its own files |
| `<kind>/<run id>/...` | the run's files as they come: after every row up to 2 MB each and the row's evidence, all of them after the stage |
| `out/expected.json` | the runs the round should leave, for `collect.py verify` |
| `out/host.txt`, `out/bootstrap.log`, `out/sync.log` | the host; the end of a failed first boot; failed uploads |

Store snapshots are never uploaded: a round's are hundreds of gigabytes. What is kept of each is the row's
`stored.jsonl.gz`, enough to
[count its records again](../archive_compare/README.md#what-is-kept-of-the-bucket). The queue deletes a snapshot only
when that file is whole, has the SHA-256 that the row names, and is in the bucket. If the upload fails, or a row has no
such file, the snapshot stays until the host ends, and `out/status.txt` has a line with `WARNING` and the snapshot's name.
The bucket is private, belongs to one launch, and what is in it expires after 30
days.

## What the account needs

- An instance profile for the host (`--instance-profile`, default `vtop-bench-host`) that may list, read and write the
  kit's buckets.
- A role for EventBridge Scheduler (`--terminator-role`, default `vtop-bench-terminator`) that may terminate instances
  tagged `project=vtop-bench`.
- An operator that may pass both roles, run, describe, tag and terminate instances, create, read, list and delete
  schedules named `vtop-kill-*`, and read Cost Explorer.
- The operator must be able to create, list and delete buckets named `vtop-bench-*`, write and read their tags,
  set the expiry and put, get and delete objects. This includes the ledger and every region the round names in
  `bucket_regions`. Listing all buckets of the account is not needed.
  Without the right to read tags (`s3:GetBucketTagging`), teardown knows the bucket of results by the object the launch
  wrote for its host, and refuses a bucket in another region.
- Instance types. The account may refuse some of them by policy. The kit starts `t3.micro` (the rehearsal), `c6i.4xlarge` and `m6i.xlarge` (the rounds).
- A vCPU quota for the instance type. A dry run does not check it.

The image is the newest Ubuntu 24.04 from `--image-owner`, by default AWS's alias `amazon`. If the script finds none
there, pass [Canonical's account number](https://documentation.ubuntu.com/aws/en/latest/aws-how-to/instances/find-ubuntu-images/).

No account number, bucket, subnet, instance id or address belongs in this directory or in a committed result:
`python3 benchmarks/aws/kit.py scan <paths>` looks for them, and a test scans this directory.

## Not proven yet

The tests run the printed scripts against a stand-in for AWS and the queue against a stub harness. Only a real launch can
show: the account's permissions, quota and prices; the image alias; that the runner's `boto3` is new enough for S3's
`IfNoneMatch`, and that EventBridge accepts the terminate as written (the rehearsal shows both); a first boot on EC2; and
how long the stages take.
