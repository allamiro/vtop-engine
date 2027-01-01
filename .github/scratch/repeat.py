#!/usr/bin/env python3
"""Run one test binary's filtered tests 128 times, four runs at a time.

PACKAGE, TARGET and FILTER come from the environment. Fails, with the output of
the runs that failed, if one of them does.
"""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

RUNS = 128
AT_A_TIME = 4


def main():
    package = os.environ["PACKAGE"]
    filters = os.environ["FILTER"].split()
    build = subprocess.run(
        ["cargo", "test", "-p", package, *os.environ["TARGET"].split(), "--locked", "--no-run",
         "--message-format=json"],
        stdout=subprocess.PIPE, text=True, check=True,
    )
    binaries = []
    for line in build.stdout.splitlines():
        message = json.loads(line)
        if message.get("executable") and message["profile"]["test"]:
            binaries.append(message["executable"])
    if len(binaries) != 1:
        raise SystemExit(f"wanted one test binary, found {binaries}")

    def run(*args, seed=1):
        # Each run of a storm has seeds of its own.
        return subprocess.run(
            [binaries[0], *args, *filters], cwd=f"crates/{package}",
            env={**os.environ, "VTOP_STORM_SEED": str(seed)},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=900,
        )

    listed = run("--list").stdout
    print(listed)
    if ": test\n" not in listed:
        raise SystemExit("the filter selects no test")
    with ThreadPoolExecutor(AT_A_TIME) as pool:
        results = list(pool.map(lambda i: run(seed=1 + 100 * i), range(RUNS)))
    failed = [result.stdout for result in results if result.returncode != 0]
    for output in failed[:5]:
        print("== a failed run\n" + output[-8000:])
    print(f"{RUNS - len(failed)} of {RUNS} runs passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
