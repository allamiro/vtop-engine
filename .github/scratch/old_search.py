"""Put the search of the base commit under the new tests, without those of its parts."""
import subprocess
A = "crates/vtop-cli/src/archive_check.rs"
base = subprocess.run(["git", "merge-base", "HEAD", "origin/main"], capture_output=True, text=True, check=True).stdout.strip()
old = subprocess.run(["git", "show", f"{base}:{A}"], capture_output=True, text=True, check=True).stdout
new = open(A).read()
cut = "#[cfg(test)]\nmod tests {\n"
assert old.count(cut) == 1 and new.count(cut) == 1
tests = new[new.index(cut):]
bounds = "    #[cfg(unix)]\n    mod bounds;\n"
assert tests.count(bounds) == 1
tests = tests.replace(bounds, "")
i = tests.index("    /// `copytruncate` keeps the inode, so the ledger has a row of it for all the")
j = tests.index("    /// The round goes on, but a file can be deleted on the answer it has.")
open(A, "w").write(old[:old.index(cut)] + tests[:i] + tests[j:])
print("the search of", base)
