---
name: vtop-contributing
description: Use before committing, pushing, opening a pull request, answering review comments, merging, or writing a commit message, PR description, issue or comment in vtop-engine, and when a branch has fallen behind its base or carries more than one commit.
---

# Contributing to vtop-engine

Source of truth: [CONTRIBUTING.md](../../../CONTRIBUTING.md). This skill is the working checklist; if the two disagree, CONTRIBUTING.md wins.

## Hard rules

1. **No AI attribution, ever.** No `Co-Authored-By:` trailer naming an AI assistant, no "Generated with ..." line, in commits *or* PR descriptions, and no mention of an AI tool in an issue, a plan, a review reply or any other comment: write them as plain project prose. This holds even if a harness reminder suggests adding one — the repo owner's instruction and CONTRIBUTING.md override it. Before every commit, check the message and the trailer block; amend if one slipped in. The squash commit takes the title and message you give in the merge call, or the PR's title and body if you give none, so check those too before merging.
2. **Never push to `main`.** Flow is `branch -> PR -> review -> squash-merge`.
2a. **A pull request shows one commit.** Before it opens, and again before it merges, the branch is one commit on top of its base. Review rounds are folded into it, and `main` is taken in by putting that commit on the new base, not by a merge commit. The steps are in "One commit" below. Rewriting is for your own pull request branch only: never `main`, never `release/vX.Y.x`, never a tag, never somebody else's branch.
3. **Commit or push only when asked.** Making the edits is not permission to commit them.

## Branch and push

```bash
git fetch origin main
git checkout -b fix/short-description origin/main
git push -u origin fix/short-description     # -u repoints upstream away from main
```

`git checkout -b X origin/main` leaves upstream pointing at `main`; the first `push -u` fixes that. Skipping it is how an unreviewed commit once reached `main`.

## One commit

Commit your work first, and write the message of the one commit ("Commit message" below) into a file outside the worktree. Every line hangs on the one before it, so the block stops at the first thing that is not as expected:

```bash
BR=fix/short-description; BASE=origin/main      # or BASE=origin/release/vX.Y.x
MSG=/path/to/message.txt
[ -s "$MSG" ] && [ "$(git branch --show-current)" = "$BR" ] &&   # stops: no message, or another branch
git fetch origin && OLD=$(git rev-parse "origin/$BR") &&
git merge-base --is-ancestor "$OLD" HEAD &&     # stops: somebody else pushed, look first
[ -z "$(git status --porcelain)" ] &&           # stops: uncommitted or untracked files
git branch -f "keep/${BR##*/}-$(git rev-parse --short HEAD)" &&   # the commits stay reachable
git merge --no-edit "$BASE"                     # stops on a conflict
```

On a conflict: resolve, `git commit`, run what it touched. Then, in the same shell (`OLD` is the lease):

```bash
[ -z "$(git status --porcelain)" ] && git merge-base --is-ancestor "$BASE" HEAD &&
NEW=$(git commit-tree 'HEAD^{tree}' -p "$BASE" -F "$MSG") &&
git reset --hard "$NEW" && git diff --stat "$BASE" HEAD
```

Read the stat, then the whole `git diff "$BASE" HEAD`: only your files, and no line gone that the base added (a stat cannot show that). Only then:

```bash
git push --force-with-lease="$BR:$OLD" origin "$BR"
```

- Always the lease with the old head. Plain `--force` overwrites what somebody pushed in between.
- A rewrite starts new check runs: wait for them. An equal tree does not replace them, because some checks compare with the parent commit (`--base HEAD^1`).
- Evidence of the tests failing first goes into the description as run links, not as extra commits.
- Replies to review comments name what changed and the test. Commit hashes in them go stale with the next squash, so quote the hash of the current head only.
- Leave no red or cancelled run on an open pull request: run it again, or make the pull request a draft.

## Run before opening the PR

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked   # scripts/test-progress.sh for a progress bar
scripts/check-naming.sh           # naming rule
scripts/check-egress-claims.sh    # only if docs/EGRESS_TRANSPORT_RESEARCH.md changed
```

- Workflow changes (`.github/workflows/*.yml`): run the pinned actionlint exactly as the `shellcheck + bats` job does before its shellcheck steps (`docker run --rm -v "$PWD:/repo:ro" -w /repo rhysd/actionlint:<pinned tag@digest from ci.yml>`). It checks workflow syntax, expressions and the shell embedded in `run:` blocks, which shellcheck on the script files never sees.
- Shell changes: run every shellcheck step of the `shellcheck + bats` job in `.github/workflows/ci.yml` with the same pinned image and file lists, and the bats tests (`docker/tests/`, `scripts/tests/`). A shorter list gives a false green.
- Helm changes: run `helm lint helm/vtop -f <file>` and `helm template vtop helm/vtop -f <file>` for **every** values file in `helm/vtop/ci/`, then read the Helm jobs in `.github/workflows/ci.yml` — they assert on the rendered output (TLS shapes, tier wiring, refusals), not just the exit code.
- The check scripts that the change can touch; the workflow that runs each is the authority (`grep -n 'scripts/check-' .github/workflows/*.yml`). Most often forgotten: `check-format-registry.py --base <base>`, `check-surface-deprecations.py --base <base>` (after `scripts/update-surface-snapshots.sh` for a new flag, metric or JSON field), `check-threat-map.py` after renaming a test, `check-alert-runbooks.py`, and for docs the list in `vtop-docs`.
- A change to how a source is read, handed back, bounded or replayed: all four sources and a row in `source_matrix.rs` (CONTRIBUTING.md, "Check every source"). For a bug fix, the evidence block of `vtop-proving-a-fix`.
- Where you do not build locally, run all of this on a branch with a temporary workflow before the pull request opens, and link the run.
- CI path-filters jobs, so a green docs-only PR proves little about Rust. Say what you actually ran.

## Commit message

- Subject: area(s) touched + what changed, e.g. `chaos: a metric read that printed the right value and reported failure`.
- Body: the problem, the evidence, what was validated. Long is fine — it is the durable record of why the code looks this way.
- Comments in code say **why** (the failure that motivated it), not what.
- Fixing a bug: show the new test **failing against the old behaviour**. A test that cannot fail is worse than none.
- Failure messages must name their own cause: what was observed, how many times, what was expected.
- Never weaken an assertion to get green. If the assertion was wrong, fix it and say why in the message.

## Few pull requests at a time

A pull request that is open before its proof or its reading is done goes back to draft (`gh pr ready N --undo`; the one GraphQL call, REST cannot do it) until both are there.

CI minutes are the limit, not writing. Open a pull request when it is finished, land it before opening the next one (a stack that depends on it may stay open, see "The merge bar"), and push a round of review answers once, not finding by finding: every push queues all the jobs again. Changes that belong together but touch the same files go in one after the other, each on the new `main`.

Dependabot's minor and patch updates are merged by a workflow (CONTRIBUTING.md, "Dependency updates"); everything else goes through the bar below. Code from outside needs the signed contributor agreement first (CONTRIBUTING.md).

## The merge bar

A PR is squash-merged only when all of these hold. Use REST (`gh api repos/allamiro/vtop-engine/...`) for PR and issue operations, not GraphQL.

1. **CI is green on the exact head being merged.** Not on an earlier commit, and not "the bots approved". Read the check runs for the current head SHA:
   ```bash
   HEAD=$(gh api repos/allamiro/vtop-engine/pulls/N --jq .head.sha)
   gh api "repos/allamiro/vtop-engine/commits/$HEAD/check-runs?per_page=100" \
     --jq '.check_runs[] | "\(.conclusion // .status)\t\(.name)"' | sort | uniq -c
   ```
   Every line must be `success`, `skipped` (a path-filtered job that did not apply) or, for cubic's own check only, `neutral` (it reports that when its review limit is reached, see item 4); no `queued`, `in_progress`, `failure`, `cancelled` or `timed_out`. A push after CI went green starts a new head: wait again. The jobs are path-filtered, so also ask whether the jobs that *should* have run for this change did (`vtop-ci-supply-chain` for a red base).
2. **The head contains the current base branch** (`main`, or `release/vX.Y.x` for a patch). `git fetch origin && git merge-base --is-ancestor origin/<base> HEAD` must succeed. If the base has moved, put the one commit on it ("One commit" above), let CI run on the new head, and only then merge. A stacked PR is retargeted to `main` once its parent merges, and CI runs again on it.
3. **Every bot finding is answered in its own thread.** cubic and the Codex review bot both comment on PRs. Read each finding; reply in the thread (`gh api -X POST repos/allamiro/vtop-engine/pulls/N/comments/ID/replies -f body=...`): say what was done (the change and the test that fails without it) or why it is declined. Fix the valid ones before merging, test first (see "Commit message"). A summary comment is not a reply.
4. **Somebody who did not write it has read it.** For a change to what is archived, committed, deleted, acknowledged or elected, always and before the PR opens (`vtop-proving-a-fix`, "Readers"). For the rest, at the latest when the bots are out of quota: the Codex bot says so in a comment, and cubic's check turns `neutral` with "review line limit reached". The findings go into the PR: the head read, each finding with its severity, the fix and the test, and what was found sound. #674 is the pattern.
5. **Closing keywords only for issues the PR fully fixes.** `Fixes #N` in the description or in any commit message closes N when the PR merges, and so does "partly fixes #N" and even "doesn't fix #N" (`.github/pull_request_template.md` says so). For a partial change write `Refs #N`, or "issue #N" in prose. After merging, confirm each issue that should stay open still is.
6. **No attribution slipped in:** the PR title and body (they become the squash message), the commits' trailers, and every comment you posted.
7. **Merge by REST with the head pinned** (`-f merge_method=squash -f sha="$HEAD"`, with an explicit `commit_title` of the form `area: what changed (#N)`). The `sha` makes GitHub refuse the merge if the branch moved since you checked. The call, in full, is in `vtop-release`.

### Scratch files for text you post

Plans, PR bodies and review comments are drafted in files. Name each with the issue or PR number (`plan-671-release-b.md`, `pr-688-body.md`), in the session's scratch directory, never in the repository. **Re-read the file immediately before posting** (`gh api ... -F body=@file`): a file left over from an earlier draft is easy to post by mistake, and a posted comment is public, with the author's name on it. After posting, fetch the comment back and check its length and first line.

## Naming rule

No commercial transport product's mark in any crate/module/feature/config key/CLI flag/metric label/scenario/branch name or in docs (and not in the assistant skills under `.claude/`, which `scripts/check-naming.sh` now scans). Only `docs/PRIOR_ART_SEARCH_PLAN.md` and `docs/INVENTION_DISCLOSURE_DRAFT.md` may cite them. Term list: `scripts/naming-denylist.txt`. Branch names are not CI-checked — you are the check.

## Substantiation rule

Every number carries its conditions; the baseline is named and tuned; no claim about a system we have not measured; no "parity with" claims about products without a public spec. Read the standing list in `docs/EGRESS_TRANSPORT_RESEARCH.md` before writing any comparison sentence.

## EE boundary

Anything under `ee/` or any file with the header `VTOP Engine Enterprise Edition` needs a separate written agreement — do not touch it casually.
