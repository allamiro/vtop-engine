# Golden object keys

`keys.json` holds the keys of one batch per case: the partition prefix, the
object, the manifest and the verification receipt. The cases are a file
source (a range, a whole file, a file with no inode), a syslog spool, a Kafka
partition, names too long for a file system, a template of the operator's
own, and every format. The values are made up.

`scripts/compat/object_keys.py` computes the expected keys. It writes the
rules of `crates/vtop-core/src/partitioning.rs` and
`crates/vtop-core/src/batch.rs` a second time and calls nothing of the
engine, so the keys are not a copy of what the test compares them with. It
also has to give, for the released manifests in `../manifests/v*`, exactly the
keys the release recorded in them, and writes nothing when it does not. Its
rules were written from the same source files, so a misreading that no
released manifest shows could be in both.

To add a case, add the batch to `keys.json` without `keys`, then run

```bash
python3 scripts/compat/object_keys.py --write
python3 scripts/check-format-registry.py --write-lock
```

`crates/vtop-core/tests/object_key_layout.rs` builds each case's keys and
requires these strings. It does the same for the keys in the released
manifests: v0.11.2 names an object by its source, range and bytes (since
v0.9.0), v0.7.0 and v0.8.0 by the batch id, which is still the fallback.
Those are file source keys only: no manifest of a Kafka or spool source
written by a released binary is committed.

An archive is found by its keys, and a replay finds the object an earlier
attempt left by its name. A changed string here therefore means a replay
stores a second copy, and it needs a version decision (#743), not a
regenerated golden.
