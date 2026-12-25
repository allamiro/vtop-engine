# Contributing

## Licensing of what you send

The repository is licensed under [AGPL-3.0-only](LICENSE) from v0.12.0, and
the core is also offered under a commercial license (see
[COMMERCIAL.md](COMMERCIAL.md)). A code contribution from outside can be
accepted only after you have signed a contributor license agreement with the
maintainer that allows both. Open the pull request as a draft and ask for the
agreement; it is not merged before the agreement is in place. Reports, issues
and discussion need no agreement.

The one exception is **EE Software**, which is licensed under
[LICENSE-EE](LICENSE-EE) and requires a separate written agreement before a
contribution can be accepted. EE Software is anything inside a directory named
`ee/` **or** any file carrying the header `VTOP Engine Enterprise Edition`,
wherever that file sits — either marker is enough, and a contribution touching
either one needs the agreement. Neither exists yet; see
[COMMERCIAL.md](COMMERCIAL.md) for why the boundary is written down in
advance.

## How changes get in

Every change — feature, bugfix, docs, workflow — goes:

    branch → pull request → review → squash-merge

Nothing is pushed directly to `main`. The property that buys is one commit on
`main` per pull request, so a bad change comes out with a single `git revert`.

Create the branch from `origin/main` and give it its own upstream:

```bash
git fetch origin main
git checkout -b fix/short-description origin/main
git push -u origin fix/short-description
```

`git checkout -b <name> origin/main` leaves the branch's upstream pointing at
`refs/heads/main`, which is how an unreviewed commit once reached `main` from a
feature branch. `git push -u origin <name>` on the first push repoints it.

### Dependency updates

Dependabot's pull requests go the same way, but the merge can be made by a
workflow rather than a person. `.github/workflows/dependabot-merge.yml` runs
every two hours (and by hand, with a dry-run option) and handles each open
dependabot pull request. `scripts/dependabot-merge.py` makes each decision,
and its docstring holds the rules:

- **Merged.** A minor or patch update is squash-merged, pinned to its head
  SHA, when all of these hold:
  - it is a grouped `*-minor-patch` pull request, a Docker image digest bump,
    or one dependency whose version stays within its major (within its minor
    below 1.0);
  - its head contains current `main`;
  - every check on that exact head has finished, and none failed or was
    cancelled (skipped and neutral count as passed);
  - at least 10 checks have finished, and the newest of them finished at
    least 15 minutes ago.

  The squash commit is titled `<dependabot's title> (#N)`.
- **Rebase asked.** A pull request behind `main` gets one
  `@dependabot rebase` comment per head.
- **Issue opened.** A merge conflict, a failed check on the current head, a
  merge GitHub refused, or a rebase dependabot has not done within six hours
  opens one issue, `dependabot: #N needs attention`, labelled `dependencies`
  and `ci`. The issue lists the failing checks with links. Later runs update
  the same issue, and it is closed when the pull request is merged or closed.
- **Left for a person.** A major update, a downgrade, or a title that does
  not say what it moves from and to is labelled `needs-review` and left.
  The same goes for a commit-SHA bump of an action, which names no version.
  Drafts and pull requests labelled `do-not-merge` are left alone.

No ruleset requires a check, so GitHub's own auto-merge would merge before CI
had run. That is why the decision lives in this workflow. The merge is made
with the workflow's token, which starts no `push` workflow on `main`. That
leaves nothing untested: the merged tree is the head's tree, which the pull
request's CI already ran on, and the scheduled workflows run on `main` that
night.

To keep a dependabot pull request from merging, label it `do-not-merge`.

### The Rust version

CI and the release workflow build with one Rust release, named in
`.github/rust-toolchain.toml` and nowhere else. A new stable release changes
nothing until a pull request raises that line. Dependabot opens one on the
Monday after a release; it merges like any other minor update once its checks
are green. If new lints fail in it, fix them in that pull request.

The file is not in the repository root on purpose, so your own `cargo` keeps
the toolchain you use. To get exactly CI's result, name the version:

```bash
v=$(bash .github/actions/setup-rust/read-version.sh .github/rust-toolchain.toml)
rustup toolchain install "$v" --profile minimal --component clippy,rustfmt
cargo +"$v" clippy --workspace --all-targets --locked -- -D warnings
```

Two other versions are separate and move by hand: the oldest Rust the
workspace supports (`rust-version` in `Cargo.toml`, built by the `msrv` job)
and the dated nightly of the fuzz jobs. `scripts/check-toolchain-pin.py`
fails a workflow that uses `stable` or any other unpinned toolchain.

## What CI expects

The pull request must be green before it merges. Locally, the checks that fail
most often are cheap to run first:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

Shell changes are linted with the same pinned shellcheck CI uses, in two steps:

```bash
# The same file lists CI lints — a shorter one gives a false green.
docker run --rm -v "$PWD:/mnt" -w /mnt koalaman/shellcheck:v0.11.0 \
  docker/*.sh scripts/release-notes.sh scripts/k8s-smoke.sh \
  scripts/k8s-forward.sh scripts/e2e-smoke.sh scripts/upgrade-compat.sh \
  scripts/manifest-compat.sh scripts/ledger-compat.sh scripts/compat/*.sh \
  scripts/traffic-snapshot.sh scripts/test-progress.sh scripts/check-naming.sh \
  scripts/check-egress-claims.sh scripts/kafka-broker.sh \
  scripts/update-surface-snapshots.sh

docker run --rm -v "$PWD:/mnt" -w /mnt koalaman/shellcheck:v0.11.0 \
  -x -P scripts/live-chaos/scenarios \
  scripts/live-chaos/lib.sh scripts/live-chaos/run-all.sh \
  scripts/live-chaos/gen-certs.sh scripts/live-chaos/scenarios/*.sh
```

and the bats tests:

```bash
docker run --rm -v "$PWD:/code" -w /code bats/bats:1.13.0 docker/tests/ scripts/tests/
```

Chart changes need `helm lint` and a render (`helm template`) of every values
file in `helm/vtop/ci/` — `default-values.yaml`, `separated-values.yaml`,
`plaintext-values.yaml` and `replicated-values.yaml`; the Helm jobs in
`.github/workflows/ci.yml` assert on the rendered output as well as the exit
code.

### Changing a command, flag or metric

The `vtopctl` and `vtop-node` commands and flags, and every metric name and
label name, are committed under `docs/surface/`, and `cargo test` fails when
the code and the files disagree. After adding, renaming or removing any of
them, run `scripts/update-surface-snapshots.sh` and commit what it writes. An
addition needs nothing more. A removal or rename breaks dashboards, alerts
and scripts, so it also needs a row in
[docs/deprecations.md](docs/deprecations.md) and an upgrade note in the
release notes; CI runs `scripts/check-surface-deprecations.py --base HEAD^1`
to check that.

## What a change is expected to carry

This repository holds itself to a particular standard, and it is worth knowing
before you write rather than after review:

- **Comments say why, not what.** The interesting comments here record the
  failure that motivated the code — a scenario that flaked, a review finding, a
  bug the shape prevents. If a reader would ask "why is it done this way?",
  answer it where they will ask.
- **A test that cannot fail is worse than no test**, because the suite reports
  it green. Where a bug is being fixed, show the test failing against the old
  behaviour.
- **Failures must name their own cause.** A message that says only that
  something timed out sends the next reader to the wrong component; say what
  was observed, how many times, and what was expected.
- **Do not weaken an assertion to make a run pass.** If an assertion is wrong,
  fix the assertion and say why in the commit message.

### Check every source

The engine reads files, whole files, syslog spools and Kafka. They share the
engine and differ in how they find, reopen and position what they read, so a
fault found in one is often in another. When you find or fix a fault in how a
source is read, handed back, bounded or replayed:

- Check it in all four, and say in the pull request for each one whether it has
  the fault, cannot have it (and why), or was not checked.
- Give it a row in `crates/vtop-cli/src/engine/tests/source_matrix.rs`, unless
  one is there. The table runs every source through the same scenarios and
  compares what became of every line, and what the engine told its operator,
  with what is declared for that pair. A new source or scenario does not compile
  until every pair has an answer. A fault that the table has no way to cause
  gets an entry too, `NotShown`, which says what is missing.
- A known fault is declared with its exact wrong result. A fix changes that
  cell in the same pull request; the test fails until it does.

A cell that declares a loss as a known gap records an open fault. It does not
make the loss acceptable.

`cargo test -p vtop-cli --lib source_matrix` runs files, whole files and
spools. The Kafka column needs a broker; the top of the file says how to run it.
The table uses a SQLite ledger and a store in memory. PostgreSQL, a real object
store and kills at each step are covered by the crash sweep
([docs/LIVE_CHAOS_VALIDATION.md](docs/LIVE_CHAOS_VALIDATION.md)).

## Use of generative AI

You are responsible for every line you send, however you produced it.

- **Don't open pull requests generated by an LLM.** This engine decides what it
  has archived, what it may commit and who may lead. A one-line change can move
  any of those. If you can't explain every change and its consequences, and
  show the evidence (a test that fails before the change and passes after it),
  the pull request will be closed. Generated changes tend to need long rounds
  of review to reach that bar. Reviewing them costs more than writing the
  change ourselves.
- **Write issues, descriptions and comments in your own words.** Keep them
  short. Translating your own text with a translation tool is fine. Generated
  prose isn't, and a thread built on it may be closed without a reply.
- **Never on `good first issue`.** Those issues are how people learn the
  codebase. Fixing one with an LLM wastes that, and such pull requests are
  closed.
- **Say so if an LLM helped with any part of a change,** for example in
  exploring an API or drafting a test you then rewrote. The following may get
  an account blocked:
  - misrepresenting LLM use;
  - automated low-effort pull requests;
  - generated answers in discussions;
  - repeatedly tripping these rules.
- **No AI co-author trailers or "generated with" lines** in commits (see
  [Commit messages](#commit-messages)).

## Naming and claims

Two rules, often conflated, kept separate here on purpose.

**The naming rule.** Prior-art and disclosure documents cite published and
commercial systems by name — that is normal engineering practice, and
`docs/PRIOR_ART_SEARCH_PLAN.md` and `docs/INVENTION_DISCLOSURE_DRAFT.md` do
it. The product's own description of itself must not. No commercial
product's mark may appear in `README.md`, in `docs/` outside those two
files, or — the part that gets missed — in a crate name, module name,
feature flag, config key, CLI flag, metric label, transport variant,
scenario name or branch name. Those are source-identifying uses, not
references. Internal shorthand is in scope too, because internal shorthand
leaks into READMEs. CI enforces the tree half of this
(`scripts/check-naming.sh` scans file contents AND file names) against the
term list in `scripts/naming-denylist.txt`; adding a term is a one-line
change there, and the two prior-art files are exempt by exact path — never
by directory, so a new document under `docs/` is scanned by default.
Branch names are refs, outside the tree `check-naming.sh` scans, so THIS
check never sees them — a job reading `GITHUB_REF` could, but none does:
that part of the rule is enforced in review, and is stated here so the
guarantee reads exactly as strong as it is.

**The substantiation rule.** Every number carries its conditions, the
baseline is named and is the tuned one, and no claim is made about a system
we have not measured. A similarity or parity claim about a product with no
public specification is unverifiable by construction, so it cannot be
substantiated — and making one frames independent work as an attempted
reproduction. The measurement record for egress transports lives in
`docs/EGRESS_TRANSPORT_RESEARCH.md`, whose table is linted
(`scripts/check-egress-claims.sh`): a row missing a condition fails CI
naming the missing column. The standing list of what may and may not be
said is a section of that document; read it before writing a sentence that
compares anything to anything.

## Commit messages

The subject names the areas touched and what changed, e.g.

    chaos: a metric read that printed the right value and reported failure

The body explains the problem, the evidence, and what was validated. Long is
fine; a commit message here is the durable record of why the code looks like it
does.

Do not add AI-assistant co-author trailers or "generated with" lines.

## Security

Do not open a public issue for a vulnerability. [SECURITY.md](SECURITY.md)
says how to report one privately, how fast you will hear back, and which
versions receive fixes. The security model this engine holds itself to is
written down in [docs/SECURITY_MODEL.md](docs/SECURITY_MODEL.md).
