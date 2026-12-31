# Soak results

The verdicts of the soaks that were run on a published release, as the
evaluator wrote them. Each file is unedited, so its SHA-256 can be compared
with the one below.

| Run | Release | Dates (UTC) | Verdict | File | SHA-256 |
|---|---|---|---|---|---|
| Engine, 72 hours, first run | v0.11.1 | 2026-11-23 to 2026-11-26 | **failed**, 19 of 21 criteria passed | `engine-72h-v0.11.1/verdict.json` | `7c018062e9c475b58706d1e50888c3fca4161a9ddb384ca902b49c5078f6416a` |
| Engine, 72 hours ([how it is judged](../../../docs/SOAK_VALIDATION.md)) | v0.12.0-rc.3 | 2026-12-11 to 2026-12-14 | **passed**, 21 of 21 criteria | `engine-72h-v0.12.0-rc.3/verdict.json` | `0fb90e5382046632d7b6498d9e45ee9af5987d1fc99188825b358a3c702707c0` |
| Cluster plane, 7 days ([how it is judged](../../../docs/CLUSTER_SOAK_VALIDATION.md)) | v0.12.0-rc.4 | 2026-12-11 to 2026-12-18 | **failed**, 7 of 17 criteria passed | `cluster-7d-v0.12.0-rc.4/verdict.json` | `74011fa3681d2ae66273627dca5d60bcafc34ddab9af63a0f79089cacb4e4c60` |

Each ran on one AWS m6i.xlarge host (4 vCPU, 16 GiB). Each `verdict.json`
names the SHA-256 of every raw input it judged. Those of v0.12.0 also name the
release, how it was verified, and the harness commit. The raw samples and logs are not
in the repository because of their size.

The verdict of v0.11.1 is the one written at the end of the run: the memory and
the ledger grew. Its evaluator compared memory across restarts of the engine.
Judged again with the evaluator of #973 the run still failed 2 of 21, the
ledger's growth and the scheduled prune. Its raw data is in
[the workflow run](https://github.com/allamiro/vtop-engine/actions/runs/45127370404)
until 2027-02-21.

What the 7-day run found is on
[#727](https://github.com/allamiro/vtop-engine/issues/727): a data node that
could not restart after a full disk (fixed in v0.12.1), and metadata nodes
whose memory kept growing (open).
