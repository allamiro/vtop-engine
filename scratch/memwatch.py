"""memwatch.py RUN_DIR OUT: smaps_rollup of every node each 30 s; near 5 h, glibc's own heap figures and a trim."""
import json, os, re, subprocess, sys, time
run, out = sys.argv[1:]
start = time.time(); asked = False
NODES = [f"{k}-{n}" for k in ("meta", "data") for n in (1, 2, 3)]
def pid(name):
    try: return int(open(f"{run}/work/nodes/{name}.pid").read())
    except (OSError, ValueError): return None
def rollup(p):
    try: text = open(f"/proc/{p}/smaps_rollup").read()
    except OSError as e: return {"error": str(e)}
    return {k: int(v) for k, v in re.findall(r"^(\w+):\s+(\d+) kB", text, re.M) if k in ("Rss", "Anonymous", "Pss_File", "Private_Dirty", "Private_Clean", "LazyFree")}
def heap(p):
    """[heap] and the number and size of the glibc arenas' mappings."""
    total = n = 0
    try:
        for line in open(f"/proc/{p}/maps"):
            a = line.split(); lo, hi = (int(x, 16) for x in a[0].split("-"))
            if a[1] == "rw-p" and (len(a) == 5 or a[5] == "[heap]"): n += 1; total += hi - lo
    except OSError: pass
    try: th = len(os.listdir(f"/proc/{p}/task"))
    except OSError: th = None
    return {"anon_maps": n, "anon_mapped_kb": total // 1024, "threads": th}
def segs(p, name):
    d = f"/proc/{p}/root{run}/work/disk-{name[-1]}/data"; files = 0; size = 0
    for root, _, names in os.walk(d):
        for f in names:
            files += 1
            try: size += os.lstat(os.path.join(root, f)).st_blocks // 2
            except OSError: pass
    return {"files": files, "dir_kb": size}
def record(**more):
    row = {"t": round(time.time() - start, 1), **more, "nodes": {}}
    for name in NODES:
        p = pid(name)
        if p: row["nodes"][name] = {"pid": p, **rollup(p), **heap(p), **(segs(p, name) if name.startswith("data") else {})}
    with open(out, "a") as h: h.write(json.dumps(row) + "\n")
def gdb(p, call):
    done = subprocess.run(["timeout", "-s", "KILL", "60", "gdb", "-p", str(p), "-batch", "-ex", call], capture_output=True, text=True)
    return (done.stdout + done.stderr)[-600:]
while not os.path.exists(f"{run}/verdict.txt"):
    record()
    if not asked and time.time() - start > 18060:
        asked = True
        for name in ("data-1", "data-2", "data-3"):
            p = pid(name)
            if not p: continue
            for call in ("call (void)malloc_stats()", "call (int)malloc_trim(0)", "call (void)malloc_stats()"):
                said = gdb(p, call); time.sleep(3); record(asked=name, call=call, said=said)
    time.sleep(30)
