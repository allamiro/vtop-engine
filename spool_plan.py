"""Add the plan `hosted-spool` to spool_compare's plans.json: VTOP's spool source in every correctness cell."""
import json
P = "benchmarks/spool_compare/plans.json"
doc = json.load(open(P, encoding="utf-8"))
plans = doc["plans"]
spool = [{"source": "syslog-spool", "rotation": "rename"}]
both = spool + [{"source": "syslog-spool", "rotation": "copytruncate"}]
cells = [dict(c, variants=spool if c["cell"].startswith(("smoke", "crash-K1", "crash-K2", "crash-K3")) else both)
         for c in plans["hosted-crash"]["cells"] + plans["hosted-rotation"]["cells"][1:]]
plans["hosted-spool"] = dict(plans["hosted-crash"], systems=["vtop"], profiles={"vtop": ["strong"]}, cells=cells)
json.dump(doc, open(P, "w", encoding="utf-8"), indent=2)
