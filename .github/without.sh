set -euo pipefail
cargo test -p vtop-broker --locked --test networked_replication --no-run
for i in $(seq 40); do cargo test -q -p vtop-broker --locked --test networked_replication -- reconnect_catch_up a_stream_that_no_longer slow_non_quorum > out.txt 2>&1 || { cat out.txt; exit 1; }; done
echo "40 rounds passed"
F=crates/vtop-broker/src/replication/network.rs
python3 - <<'P'
p='crates/vtop-broker/src/replication/network.rs'; s=open(p).read()
a='            .any(|batch| Arc::ptr_eq(&batch.requests, &entry.requests))\n        {\n            continue;'
assert s.count(a)==1
open(p,'w').write(s.replace(a,a.replace('\n        {','\n            && entry.bytes == usize::MAX\n        {')))
P
git diff --stat
if cargo test -p vtop-broker --locked --test networked_replication reconnect_catch_up 2>&1 | tee out.txt; then echo "the test passes with a batch charged twice"; exit 1; fi
grep -q 'must not charge the same bytes twice' out.txt
