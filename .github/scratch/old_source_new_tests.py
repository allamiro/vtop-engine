"""Put two of the new unit tests into the source before the review."""
import subprocess
import sys

path = "crates/vtop-adapters/src/kafka_source.rs"
names = [
    "a_start_the_log_does_not_reach_is_not_used",
    "under_latest_a_leader_that_is_away_holds_up_only_its_own_partitions",
]
new = open(path).read()
old = subprocess.check_output(["git", "show", f"{sys.argv[1]}:{path}"], text=True)
found = ""
for name in names:
    at = new.index(f"    fn {name}()")
    begin = new.rindex("    #[test]\n", 0, at)
    end = new.index("\n    }\n", at) + len("\n    }\n")
    found += new[begin:end] + "\n"
mark = "    /// `earliest` finds the beginning of the log at every start: nothing is\n"
assert old.count(mark) == 1
open(path, "w").write(old.replace(mark, found + mark))
