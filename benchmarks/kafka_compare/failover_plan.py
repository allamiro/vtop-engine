"""How long a failover run is projected to take, before any Docker work (#597).

Seconds per attempt are the longest of each kind in the committed run `failover-v0111-c6i4x` (c6i.4xlarge,
profile `defaults`), rounded up; the shorter timeouts of `matched-timeouts` make its attempts shorter, not
longer. The runner aims each attempt's leader at the role its cell needs (`failover_stats.steer_leader`), so the
expected figure is one attempt per ok row; the bound charges every attempt the matrix allows.
"""
from __future__ import annotations

from typing import Any

from kafka_compare import failover_schema as fschema

ATTEMPT_SECONDS = {"kafka": 175.0, "vtop": 200.0}
# The load those attempts carried after their bring-up: 5 s warm-up, 30 s before, 60 s after.
CONTROL_OVERHEAD_SECONDS = {"kafka": 115.0, "vtop": 140.0}
# The load step: a bring-up and 25 to 60 s of unthrottled load.
LOAD_STEP_SECONDS = {"kafka": 90.0, "vtop": 120.0}


def attempts(matrix: dict[str, Any], bound: bool) -> int:
    per_cell = matrix["max_attempts_per_cell"] if bound else matrix["min_ok_per_cell"]
    return len(fschema.cases(matrix)) * int(per_cell)


def projected_hours(matrix: dict[str, Any], bound: bool = False) -> float:
    seconds = 0.0
    for system in matrix["systems"]:
        seconds += attempts(matrix, bound) * ATTEMPT_SECONDS[system]
        if matrix.get("load_step"):
            seconds += LOAD_STEP_SECONDS[system]
        if matrix.get("control_seconds"):
            seconds += float(matrix["control_seconds"]) + CONTROL_OVERHEAD_SECONDS[system]
    return seconds / 3600


def summary(matrix: dict[str, Any]) -> str:
    cells = len(fschema.cases(matrix)) * len(matrix["systems"])
    return (f"{cells} cells, {cells * int(matrix['min_ok_per_cell'])} ok rows owed, projected "
            f"{projected_hours(matrix):.1f} h if every attempt is ok, {projected_hours(matrix, bound=True):.1f} h if "
            "every cell uses all its attempts")
