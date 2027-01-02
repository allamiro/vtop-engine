"""The order of the failure. A follower that lags gets the records in one go and its
first mark, 4, after them. Its write is still to come when the run is stopped."""
p = "crates/vtop-broker/src/replication/mod.rs"
s = open(p).read()
old = "        let meta = self.meta_fencing_epoch.lock();\n        self.check_write_fencing(&meta, update.fencing_epoch, sender, \"high-water mark\")?;\n"
assert s.count(old) == 1
new = """        if sender.is_some() && self.lags() && update.committed_high_watermark <= 4 {
            return Ok(());
        }
"""
s = s.replace(old, new + old)
one = """                self.follow_leader_lineage_after_append(request.fencing_epoch, tail);
                if barrier {
                    self.durable_floor.persist();
                }
"""
two = """                self.follow_leader_lineage_after_append(epoch, tail);
                self.durable_floor.persist();
"""
assert s.count(one) == 1 and s.count(two) == 1
late = """                if tail == 5 && self.lags() {
                    let wait = std::env::var("LATE_MS").unwrap().parse().unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(wait));
                    self.cluster_committed.advance_to(4);
                    self.durable_floor.arm();
                }
"""
s = s.replace(one, one + late).replace(two, two + late)
at = "    pub fn hold_fsync(&self) -> bool {\n"
assert s.count(at) == 1
s = s.replace(at, "    fn lags(&self) -> bool {\n        self.node_id == Uuid::from_u128(AWAY_ID)\n    }\n\n" + at)
t = open("crates/vtop-broker/tests/started_twice.rs").read()
import re
ids = re.search(r"const FOLLOWERS: \[Uuid; 2\] = \[(.*?)\];", t, re.S).group(1)
index = int(re.search(r"const AWAY: usize = (\d)", t).group(1))
away = re.findall(r"from_u128\((\w+)\)", ids)[index]
s = s.replace("AWAY_ID", away)
open(p, "w").write(s)
p = "crates/vtop-broker/src/committed_floor.rs"
s = open(p).read()
old = "        if let Err(problem) = self.write_frame(&encode(floor), self.write_slot) {\n"
assert s.count(old) == 1
new = "        eprintln!(\"LATE save {floor} over {} slot {} of {:?} at {:?}\", self.last_persisted, self.write_slot, self.path, std::time::SystemTime::now());\n"
open(p, "w").write(s.replace(old, new + old))
