import json
import statistics
import sys

outcomes = json.load(open(sys.argv[1]))["outcomes"]
for kind in sorted({o["summary"] for o in outcomes}):
    times = [[p["duration"] for p in o["phase_results"]] for o in outcomes if o["summary"] == kind]
    total = [sum(t) for t in times]
    print(f"{kind}: {len(total)}, median {statistics.median(total):.0f} s, sum {sum(total) / 60:.1f} min, phases {[round(x) for x in times[0]]}")
