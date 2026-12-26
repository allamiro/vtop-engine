# Golden object keys

`keys.json` holds the keys of one batch per case: the partition prefix, the
object, the manifest and the verification receipt. The cases are a file
source (a range, a whole file, a file with no inode), a syslog spool, a Kafka
partition, names too long for a file system, and a template of the
operator's own. The values are made up.

The expected keys were computed outside this code base, from the rules
written in `crates/vtop-core/src/partitioning.rs` and
`crates/vtop-core/src/batch.rs`, by a program that also gave, for the
released manifests in `../manifests/v0.11.2`, exactly the keys the release
recorded in them. They are therefore not a copy of what the test compares
them with.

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
