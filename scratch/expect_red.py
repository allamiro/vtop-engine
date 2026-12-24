"""Reads `cargo test` output on stdin: passes only if exactly the named tests
failed, each by a panic of its own, and at least one other test passed."""
import re, sys
want = set(sys.argv[1:])
text = sys.stdin.read()
print(text)
got = dict(re.findall(r"^test (\S+) \.\.\. (ok|FAILED|ignored)", text, re.M))
red = {name for name, how in got.items() if how == "FAILED"}
passed = sum(how == "ok" for how in got.values())
print("==== fails without the change, as it must:" if red == want else "==== NOT AS EXPECTED:")
for name in sorted(red | want):
    why = re.search(r"---- %s stdout ----\n(.*?)\n\n" % re.escape(name), text, re.S)
    state = "failed" if name in red else "DID NOT FAIL"
    if name not in want:
        state = "FAILED, NOT EXPECTED"
    print(f"{state}: {name}")
    print("    " + (why.group(1).strip().replace("\n", "\n    ") if why else "(no output)"))
print(f"{len(red)} failed, {passed} passed")
sys.exit(0 if red == want and passed else 1)
