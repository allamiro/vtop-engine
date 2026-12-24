"""The no-fault control of the failover comparison (#597): the same clusters, load and timeouts, nothing injected.

`matched-timeouts` shortens the timeouts both systems detect a failure with. If they are too short for the host,
stalls look like failures and every cell counts failovers nobody caused. So a run first drives each system for
`--control-seconds` with no fault and counts:

- partition leadership: how many times the leader's epoch grew (Kafka: the partition's leader epoch in Metadata
  answers; VTOP: the range lease's fencing epoch). An epoch only grows, so a change and a change back count;
- controller elections: how much the metadata quorum's epoch grew (Kafka: LeaderEpoch of `kafka-metadata-quorum
  describe --status`; VTOP: the metadata Raft term).

Both must be 0. Anything else is red and the run stops before a cell is measured. A control that could not read
an epoch at either end, or whose producer did not finish, is NO RESULT, which stops the run too: not having seen a
failover is not the same as there having been none.
"""
from __future__ import annotations

from typing import Any, NamedTuple

NO_FAULT = "no_fault"
DEFAULT_SECONDS = 300
FILE = "control.csv"
COLUMNS = ("run_id", "env_fingerprint", "profile", "system", "status", "seconds", "failovers", "leader_epochs",
           "controller_elections", "leader_before", "leader_after", "controller_before", "controller_after",
           "longest_ack_gap_ms", "offered_rate", "records_target", "records_acked", "verify", "started_at", "note")
STATUSES = ("ok", "red", "failed")


class ControlStopped(Exception):
    """A control was red, or gave no result: no cell of this run is measured."""


class Roles(NamedTuple):
    """Who leads, with the epoch each leadership carries; None where it could not be read."""

    leader: int | None
    leader_epoch: int | None
    controller: int | None
    controller_epoch: int | None

    def unread(self) -> list[str]:
        return [name.replace("_", " ") for name, value in self._asdict().items() if value is None]


def verdict(before: Roles, after: Roles) -> dict[str, Any]:
    """The control row's judgement from the two ends of its window."""
    row: dict[str, Any] = {"leader_before": before.leader, "leader_after": after.leader,
                           "controller_before": before.controller, "controller_after": after.controller}
    unread = [f"{name} at the {end}" for end, roles in (("start", before), ("end", after)) for name in roles.unread()]
    if unread:
        row.update(status="failed", note=f"NO RESULT: could not read the {', the '.join(unread)}, so a failover in "
                                         "the window cannot be ruled out")
        return row
    epochs = after.leader_epoch - before.leader_epoch
    elections = after.controller_epoch - before.controller_epoch
    row.update(leader_epochs=epochs, controller_elections=elections)
    if epochs < 0 or elections < 0:
        row.update(status="failed", note=f"NO RESULT: an epoch went backwards (leader {epochs:+d}, controller "
                                         f"{elections:+d}), so the two readings are not of one cluster")
        return row
    failovers = epochs + elections
    row["failovers"] = failovers
    if failovers or before.leader != after.leader or before.controller != after.controller:
        row.update(status="red", failovers=max(1, failovers),
                   note=f"{max(1, failovers)} failovers with nothing injected: partition leader node "
                        f"{before.leader} -> {after.leader} ({epochs} new epochs), controller node "
                        f"{before.controller} -> {after.controller} ({elections} elections)")
    else:
        row.update(status="ok")
    return row


def stop_message(row: dict[str, Any]) -> str:
    if row["status"] == "red":
        return (f"failover run stopped: the no-fault control of {row['system']} under profile {row['profile']} is red: "
                f"{row['note']}. This host does not hold these timeouts, so no cell was measured. Use a quieter or "
                "larger host, or the `defaults` profile.")
    return (f"failover run stopped: the no-fault control of {row['system']} under profile {row['profile']} gave no "
            f"result: {row['note']}. No cell was measured; see logs/{row['system']}-control/.")


def problems(rows: list[dict[str, str]], matrix: dict[str, Any], run_id: str, fingerprint: str) -> str | None:
    """Why a recorded run's control does not clear its cells, or None. `matrix.control_seconds` 0 or absent (the
    runs before the control) owes no rows."""
    seconds = matrix.get("control_seconds")
    if not seconds:
        return "control.csv has rows, but the matrix records no control" if rows else None
    if sorted(row["system"] for row in rows) != sorted(matrix["systems"]):
        return (f"control.csv holds {sorted(row['system'] for row in rows)}, but the matrix runs one control for each "
                f"of {sorted(matrix['systems'])}")
    for row in rows:
        if row["run_id"] != run_id or row["env_fingerprint"] != fingerprint:
            return "control.csv comes from another run or environment"
        if row["status"] != "ok" or row["failovers"] != "0" or row["leader_epochs"] != "0" \
                or row["controller_elections"] != "0" or row["verify"] != "passed":
            return (f"the no-fault control of {row['system']} is {row['status']} ({row['failovers'] or '?'} failovers, "
                    f"read-back {row['verify'] or 'not made'}): {row['note'] or 'no reason recorded'}")
        try:
            held = float(row["seconds"])
        except ValueError:
            return f"control.csv: seconds is {row['seconds']!r}"
        if held < float(seconds):
            return f"the control of {row['system']} watched {held:g} s of the {seconds} s the matrix records"
    return None
