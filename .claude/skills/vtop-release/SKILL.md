---
name: vtop-release
description: Use when preparing, reviewing, tagging or checking a vtop-engine release, when a fix has to reach users of an older line (a patch release from release/vX.Y.x), when writing upgrade or one-way-change notes, or when asked what is in the next release.
---

# Cutting a vtop-engine release

Ground truth: `.github/workflows/release.yml` (a push of a `v*` tag publishes), `docs/RELEASE_VERIFICATION.md` (what users check), `scripts/release-notes.sh` (the changelog it generates), and the history. Models to copy: #1437 for a release cut from `main` (v0.13.3), and #1444, #1445 and #1449 for a patch cut from a release branch (v0.13.4). Process rules (branch, PR, no AI attribution) are in `vtop-contributing`. The one-way-change reasoning is `ddia-encoding-evolution`.

## Rules that do not bend

1. **A release is a bump PR and a tag, nothing else.** No feature rides in the bump PR.
2. **Squash-merge the bump PR, then tag the merge commit.** The tag must point at the commit whose `Cargo.toml` says the version: `release.yml` fails the run if the tag and the workspace version differ (the "Derive version" step).
3. **Never re-tag a published release.** The signatures name the tag (`.../release.yml@refs/tags/vX.Y.Z`), the image and archives were built from it, and users verified against it. A bad release is fixed forward with the next patch version. Do not delete, move or re-push a `v*` tag, and do not replace or edit a release's assets.
   - The one precedent for moving a tag is v0.7.0, and nothing had been published: its first run (on the bump commit `af867f7`) was cancelled when GitHub retired the macOS runner the workflow named (#608), and the tag was cut again on `6c8f386` (#609) after two `workflow_dispatch` dry-runs. The first GitHub release for v0.7.0 came from the second run. That is a reason to dry-run first (below), not a licence to move tags.
4. **Downgrade is supported only where the compatibility matrix records it** (`docs/reference/compatibility.md`, "Downgrade"; `docs/ROADMAP.md`, "Versioning"): the forward cells for the ledgers, digests and audit trail against the previous release. Say in every upgrade note which one-way steps the release takes and that nothing else is tested; never imply a rollback path beyond the recorded cells.
5. **A patch release changes no format.** No new marker, default, feature level or one-way step (`docs/reference/compatibility.md`, "Change rules within 1.x"). A fix that needs one waits for the next minor; in 0.x, a patch that cannot avoid one says so in its notes as a one-way change.
6. **Bug-only release rule.** A milestone can be declared bug-only, as v0.9.0 was ("only issues labelled bug, and the PRs that fix them. Features and measurements go to v0.10.0"). While such a milestone is open: merge only a PR that fixes a bug in it; hold every feature PR (the ones for the next milestone say "do not merge until v0.9.0 is tagged"); an issue that is a feature in disguise moves to the next milestone instead of holding the tag. After the tag, features merge. Check `gh api "repos/allamiro/vtop-engine/issues?milestone=N&state=open"` for N empty and every PR in it merged before cutting the bump.

## Which branch a release is cut from

Cut it from `main` while `main` holds nothing that the version must not carry. Once `main` has a format change, a feature level or a feature of the next minor, patches come from `release/vX.Y.x`:

1. `git fetch origin --tags`. If the branch does not exist, create it at the last tag of the line: `git push origin 'vX.Y.Z^{commit}:refs/heads/release/vX.Y.x'`.
2. **Each fix goes to `main` and to the branch**, in two pull requests. Take the merged commit over with `git cherry-pick -x`, with its tests, and run the proof there again (`vtop-proving-a-fix`): the surrounding code differs. Say in the description which pull request on `main` it comes from, and what differs. Several small fixes may share one pull request into the branch (#1444 carried three).
3. A fix that needs a format change, a new default or a new column does not fit a patch (rule 5). Find the part that helps without it, or wait for the minor.
4. Parts that are only safe together ship together. Write that down when you split a fix, and check the list before the bump.
5. The bump pull request goes into the release branch. CI does not run on a push to `release/*`, only for the pull request, so the evidence is the checks on its head.
6. Tag the bump's merge commit **on the release branch**. It is not an ancestor of `main`.
7. Bring the release's text back to `main` in a docs pull request (#1449): the ROADMAP section, the upgrade section, the register rows with the released version, limitations, and the versions in the install pages.

Ship a finished fix in a small patch soon instead of holding it for a slower one.

## 0. Before the bump

- `git fetch origin --tags`; list what the release carries: `git log --first-parent --oneline vPREV..origin/main` (or `vPREV..origin/release/vX.Y.x`) and `./scripts/release-notes.sh <tag> <previous-tag>` once a tag exists (it groups by the squash subject's `area:` prefix and uses the API to tell PRs from issues).
- The milestone is empty of open issues and PRs, or each remaining one is moved on deliberately.
- **Data-safety register and quiet period.** Run `scripts/check-data-safety-register.py --quiet-days` (it reads the `data-safety` label with `gh`). It must pass: every labelled issue has a row in `docs/reference/data-safety-register.md` and every row's state matches its issue. Record the quiet-period line it prints (days since the most recent `data-safety` issue was opened) in the bump PR's body. It is a measurement, not a gate yet (#741); a bug labelled during the release still gets its row before the bump.
- The branch you cut from is green at the commit you will bump from (`gh api repos/allamiro/vtop-engine/commits/<sha>/check-runs`); for a release branch, look at the head of the last pull request merged into it.
- `python3 scripts/check-component-status.py --online` and `python3 scripts/check-release-gate.py --online` pass; a new register row changes the counts on both pages.
- **Did `.github/workflows/release.yml`, `docker/` or `.cargo/config.toml` change since the last tag?** Then dry-run the pipeline before tagging: Actions, Release, Run workflow, with `tag` set to the previous tag (and the branch if the fix is not on `main`). A dispatch builds and tests everything but publishes nothing (the image-manifest and release jobs are skipped for `workflow_dispatch`). This is how #608 and #609 were checked.

## 1. The bump PR

Branch `release/vX.Y.Z-bump` from the branch you cut from. Title `release: bump the workspace to X.Y.Z`. The list of files grows; take it from the last bump (`gh api repos/allamiro/vtop-engine/pulls/1445/files --paginate --jq '.[].filename'`, or 1437) and go through each one:

`<base>` is the branch the release is cut from: `main`, or `release/vX.Y.x` for a patch.

| File | Change |
|---|---|
| `Cargo.toml` | `[workspace.package] version`, and the `version =` on every `vtop-*` path dependency (13 at v0.13.4, so 14 edits; `vtop-s3-testkit`, a never-published test crate, carries one because cargo deny refuses a versionless path dependency). Nothing else. |
| `Cargo.lock` | `cargo update --workspace`. The diff must be exactly the `vtop-*` entries (`grep -c '^name = "vtop-' Cargo.lock`, 15 at v0.13.4) and no third-party package; if anything else moved, revert it. Then `cargo check --workspace --locked`. |
| `helm/vtop/Chart.yaml` | `appVersion: "X.Y.Z"` (it must track the workspace version; GHCR tags follow it). The chart's own `version` follows its contract, not the app: **patch** bump when no template or values changed since the last tag, **minor** when they did (a values-contract change). Check with `git diff vPREV..origin/<base> --stat -- helm/vtop/templates helm/vtop/values.yaml helm/vtop/ci`. Add the matching comment line above `version:` (0.5.1 for 0.8.0: "no template or values change — the bump carries appVersion 0.8.0"). `scripts/check-release-versions.py` compares `appVersion` with `Cargo.toml`. |
| `docs/ROADMAP.md` | A section for the release (below), and the forward section renamed to the next release. |
| `SECURITY.md` | **Minor releases only:** the "Supported versions" row becomes `X.Y.x` (only the latest minor receives security fixes). `scripts/check-security-policy.py` fails the docs build until it matches `Cargo.toml`. |
| `CITATION.cff` | `version` and `date-released` (the day the tag is pushed, as `YYYY-MM-DD`; v0.8.0 is `2026-11-12`). If the tag goes out on another day, fix the date in a follow-up PR; the tag does not move. |
| `README.md` | The BibTeX entry's `version = {X.Y.Z}` and year under "Citing VTOP Engine", and any sentence that carries a date. |
| `docs/install/helm.md`, `docs/install/container.md` | The chart version and `appVersion` rows and the `--branch vX.Y.Z` checkout (helm.md), and every `ghcr.io/allamiro/vtop-engine:X.Y.Z` image. `docs/operate/upgrades.md` gets a short "Upgrading from vPREV to vX.Y.Z" section, the operator steps of the ROADMAP section, not a copy of it. |
| `docs/operate/{backup-and-recovery,lost-replica-disk}.md`, `docs/reference/limitations.md`, `docs/benchmarks/cloud-evidence.md` | Sentences that name the newest version. |
| `docs/reference/{data-safety-register,component-status,release-gate}.md` | The register: the released version in the *Fixed* column and the counts. The other two: the date of the evaluation, the counts, and every row whose evidence or open criteria the release changes. For a minor release and a release candidate, every row of the release gate is judged again, with its *Checked* date and the verdict. |
| `docs/operate/runbooks.md`, `docs/PRODUCTION_HA.md`, `docs/NODE_OBSERVABILITY.md`, and whatever `grep -rn "after vPREV" docs` finds | Sentences that say "in releases after vPREV" name the new version. |

### The ROADMAP section

`## vX.Y.Z — <what the release is about>`, then groups of bullets with the issue or PR numbers (the 0.8.0 groups were Archive engine, Upload, Manifests, Cluster plane, Measured), then **Upgrading from vPREV**:

- **Order.** For v0.8.0: upgrade every engine and data node first, then raise the feature level (`vtopctl meta node-versions` shows what each node reports, `vtopctl meta enable-features` raises it; a level above 7 waits for every node's report, #634).
- **One-way changes**, each with the reason an older binary refuses: a schema marker bump (#567: marker 3, v0.7.0 refuses), a refusal to start while a state exists (#635 kept disputes), a rewrite older code cannot read (#640 staged rewrites). Find them by reading every merged PR's "Compatibility and upgrade impact" section (the PR template has one) and grepping the range for `marker`, `one-way`, `older binary`, `refuses`.
- **Each one-way step is operator-gated** (`docs/reference/compatibility.md`, "Downgrade"): say which action takes it. A step a binary takes on its own on first open is not allowed in a minor release without a written sign-off in these notes.
- **Deprecations**, each with its row in the deprecation table on `docs/reference/compatibility.md` (surface, deprecated in, earliest removal, replacement). In 1.x a notice runs at least two minors before removal.
- **New keys older engines silently ignore.** Most `config.yaml` sections have no `deny_unknown_fields`, so an older engine ignores a new key without a word (the cluster-plane role configs refuse them instead). List each, say whether ignoring it is harmless, and tell operators to upgrade every engine before relying on it. Do not write the list from the diff by hand: `python3 scripts/config-keys-since.py vPREV origin/<base>` prints it, ready to paste under the ROADMAP section. It diffs the schema of `crates/vtop-core/src/config.rs` between the two refs (`config.yaml` and `streams.yaml` keys), marks a key in a section that rejects unknown keys as refused (release-gating), quotes the sentence of `docs/configure/reference.md` that says what an older engine does, and says "harmless while unset" only where the reference gives the key a default. A key marked "decide before release" is one the reference does not speak of: read it, then either add the sentence to the reference or say in the notes what an older engine loses. A key it marks required must be called out as a config change.
- **A fixed loss**: which releases carry it, when it happens, how an operator can tell whether it happened to them, and that the upgrade does not bring the data back. If it is fixed in part, what is left.
- **Known open**: issues that did not make it, by number, so the notes do not promise them.
- **Downgrade**: only what the compatibility matrix records for the previous release (the ledger, digests and audit trail); the release's one-way steps, listed; nothing else is promised.

Also retire a stale "Next release" block at the top of the file if what it describes has shipped.

### Status sentences

`scripts/check-release-versions.py` (run by the `docs` workflow) fails when the BibTeX entry, `CITATION.cff`, the chart's `appVersion` or the install pages disagree with `Cargo.toml` (the helm page's chart version row with `Chart.yaml`), and on a dated "As of <month> <year> (repo at vX)" lead-in. It cannot read prose. Before the bump, re-read each present-tense status sentence ("not yet", "planned", "future work", "today", a "Done" or "Not started" list, a checklist box) in `docs/reference/limitations.md`, `docs/PRODUCTION_HA.md` §1, §19 and §23, `docs/ARCHITECTURE.md` §18, `docs/SECURITY_MODEL.md` §14, `docs/COMPARISON.md`, `docs/LIVE_CHAOS_VALIDATION.md` "Scope boundaries" and `docs/introduction/when-to-use.md` against the milestone and the code, and fix what the release made stale in the same PR. A sentence that says something shipped and has not is fixed toward the code.

### The PR body

Mirror the last bump: the files and what changed in each, the data-safety quiet period from section 0, the chart version and why, that CI runs the upgrade checks, and "After merge, tag `vX.Y.Z` on the merge commit; `release.yml` triggers on `v*` tags and publishes". Link no AI tool and add no trailer (`vtop-contributing`).

## 2. CI green, then the squash merge pinned to the head

CI must be green **on the exact head you are merging**, and the head must contain the current base branch, `main` or `release/vX.Y.x` (`vtop-contributing`, "The merge bar"). Then merge with REST, pinning the head, with the commit title and body written explicitly (a short summary of the files, not the PR text):

```bash
HEAD=$(gh api repos/allamiro/vtop-engine/pulls/N --jq .head.sha)
gh api -X PUT repos/allamiro/vtop-engine/pulls/N/merge \
  -f merge_method=squash -f sha="$HEAD" \
  -f commit_title="release: bump the workspace to X.Y.Z (#N)" \
  -f commit_message="<what the files carry, in prose>"
```

`sha` makes GitHub refuse the merge if the branch moved after you checked it (HTTP 409), which is the point. Squash is the only method used for this repository's history.

## 3. The annotated tag

```bash
B=main                                       # or release/vX.Y.x
git fetch origin "$B" --tags
git checkout --detach "origin/$B"            # must be the bump's squash commit, not a later one
git log -1 --format='%H %s'                  # "release: bump the workspace to X.Y.Z (#N)"
grep -m1 '^version' Cargo.toml               # version = "X.Y.Z"
git tag -a vX.Y.Z -m "vX.Y.Z"
git push origin vX.Y.Z
```

If another PR merged after the bump, tag the bump's own merge commit explicitly (`git tag -a vX.Y.Z -m "vX.Y.Z" <merge sha>`); the tag decides what ships. Tags are annotated (`git cat-file -t vX.Y.Z` prints `tag`), as v0.1.0 to v0.8.0 are.

The push starts `release.yml`: `verify` (fmt, clippy, tests, the tag-versus-`Cargo.toml` check), `binaries` for six targets (Linux gnu and musl on x86_64 and aarch64, macOS arm64 on `macos-15` and x86_64 on `macos-15-intel`; the Linux gnu archives keep a glibc 2.17 floor and the musl ones are static), the container image for two platforms and its manifest, the SBOM, then `release`, which signs the archives and publishes. A plain `X.Y.Z` publishes as a full release (`prerelease=false`, as 0.8.0 did); only a hyphenated version such as `0.9.0-rc.1` is a pre-release. The run is not cancelled by a newer run (`cancel-in-progress: false`); if a job fails, fix forward and re-run the failed jobs of that run only while nothing is published.

## 4. Verify the published assets

`gh release view vX.Y.Z --json assets,isPrerelease` then check every item against the last release. v0.13.4 had 14 assets: an archive `vtop-engine-X.Y.Z-<target>.tar.gz` for each of the six targets, a `.sigstore.json` bundle for each (signed in the format that needs cosign v3), `SHA256SUMS`, and `vtop-engine-sbom.spdx.json`.

```bash
mkdir "$(mktemp -d)" && cd "$_"              # a fresh directory
gh release download vX.Y.Z
sha256sum --check --ignore-missing SHA256SUMS
for a in vtop-engine-X.Y.Z-*.tar.gz; do
  cosign verify-blob "$a" --bundle "$a.sigstore.json" \
    --certificate-identity "https://github.com/allamiro/vtop-engine/.github/workflows/release.yml@refs/tags/vX.Y.Z" \
    --certificate-oidc-issuer "https://token.actions.githubusercontent.com"
done
cosign verify ghcr.io/allamiro/vtop-engine:X.Y.Z \
  --certificate-identity "https://github.com/allamiro/vtop-engine/.github/workflows/release.yml@refs/tags/vX.Y.Z" \
  --certificate-oidc-issuer "https://token.actions.githubusercontent.com"
```

`SHA256SUMS` catches a corrupted or swapped download; the bundle says it came from this workflow at this tag. They answer different questions, so check both. Archives and the image also carry build provenance: run the two `gh attestation verify` commands of `docs/RELEASE_VERIFICATION.md`.

**macOS binaries (from #679, in the first release after it).** The `binaries` job's step "Check macOS binaries load only system libraries" must have passed in the run log. Check the archives yourself too: extract each `*-apple-darwin` archive and run, for `vtop-node` and `vtopctl`:

```bash
otool -L vtopctl | tail -n +2 | awk '{print $1}' | grep -vE '^(/usr/lib/|/System/)'   # no output
otool -l vtopctl | grep -A3 -E 'LC_BUILD_VERSION|LC_VERSION_MIN_MACOSX' | grep -E 'minos|version'   # minos 11.0
```

A library outside `/usr/lib` and `/System` means a Homebrew dependency leaked back in; `minos` above 11.0 means `MACOSX_DEPLOYMENT_TARGET` was overridden. Either is a release defect: fix forward with a patch release.

Also: the image's `latest` tag moved (only if this is the newest final version: a patch of an older line must not move it), `helm/vtop/Chart.yaml` `appVersion` matches the image tag, and the release body's changelog lists the PRs you expect.

## 5. After the tag

- If there is a milestone, close it (`gh api -X PATCH repos/allamiro/vtop-engine/milestones/N -f state=closed`) once it is empty. Release notes are generated; the ROADMAP section is the narrative.
- If `date-released` in `CITATION.cff` is wrong, fix it by a PR.
- Features held for the next milestone may now merge.
- After a release from a branch, open the docs pull request that brings its text to `main`.
- A defect found after publishing: fix it in the next patch. Do not touch the published tag or assets.

## Checklist

- [ ] Milestone empty or deliberately moved; the bug-only rule respected.
- [ ] `scripts/check-data-safety-register.py --quiet-days` passes; the quiet-period days are in the bump PR body.
- [ ] Cut from the right branch, and the bump PR touches only the files of the table in section 1, plus status sentences the release made stale.
- [ ] `python3 scripts/check-release-versions.py` passes; the status sentences were re-read against the milestone and the code.
- [ ] Chart version bump matches whether templates or values changed.
- [ ] ROADMAP: upgrade order, one-way changes with reasons, silently ignored keys (the output of `scripts/config-keys-since.py vPREV origin/<base>`, every "decide before release" line settled), known open, no downgrade.
- [ ] Before the bump PR, the ignored delete stress test green on tmpfs, ext4 and overlay. `.github/workflows/extended-tests.yml` runs it nightly on each (dispatch it on the commit being released if the newest nightly is not on it); it must report `lost 0` on each, and its summary line for each filesystem (lines written, archived, kept on disk unarchived, deletes, `opened_at_unlink`, lost), which the run summary shows, goes in the bump PR. By hand on Linux: `TMPDIR=<dir on that filesystem> cargo test -p vtop-adapters --lib --locked -- --ignored delete_race_stress --nocapture` (in Docker, `/dev/shm` is tmpfs, the container's `/tmp` is overlay, a named volume is ext4). Not a pull request gate: a lease behaves by filesystem, and the run is a few minutes of writers racing deletes (#619).
- [ ] CI green on the exact head; head contains the current base branch (`main`, or `release/vX.Y.x`); merged by REST with `sha` pinned.
- [ ] Tag is annotated, on the merge commit (on the release branch for a patch of an older line, whose text then goes to `main`), and matches `Cargo.toml`.
- [ ] `release.yml` green; the same set of assets as the last release; `SHA256SUMS`, every Sigstore bundle, the provenance and the image signature verified; macOS `otool` clean and `minos 11.0`.
- [ ] No tag moved, no asset replaced.
