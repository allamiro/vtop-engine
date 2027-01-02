"""The order of the failure: no mark but the last one comes, and that one late."""
p = "crates/vtop-broker/src/replication/mod.rs"
s = open(p).read()
old = "        let meta = self.meta_fencing_epoch.lock();\n        self.check_write_fencing(&meta, update.fencing_epoch, sender, \"high-water mark\")?;\n"
assert s.count(old) == 1, s.count(old)
new = """        if update.committed_high_watermark < 5 {
            return Ok(());
        }
        if update.committed_high_watermark == 5 {
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
"""
open(p, "w").write(s.replace(old, new + old))
