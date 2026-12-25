"""Put the table of renamed and copied files into the version before."""
import subprocess
import sys

path = "crates/vtop-cli/src/archive_check.rs"
mark = "    async fn the_rows_of_what_a_file_was_before_are_asked_for() {\n"


def cut(text):
    begin = text.index(mark)
    return begin, text.index("\n    }\n", begin)


new = subprocess.check_output(["git", "show", f"HEAD:{path}"], text=True)
old = subprocess.check_output(["git", "show", f"{sys.argv[1]}:{path}"], text=True)
(a, b), (c, d) = cut(old), cut(new)
open(path, "w").write(old[:a] + new[c:d] + old[b:])
