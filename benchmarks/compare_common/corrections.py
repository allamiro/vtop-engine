"""What was found wrong with a committed run after it was published, by run id.

A run's CSV and environment stay as they were recorded. When a setting of one
of the tools turns out to be wrong, or a figure does not mean what its page
says, the text here is printed on the run's own page (report.py), above every
figure, and beside each chart of the summary that draws it (summary.py). It
says what is wrong, what a run without the fault measured and where, and what
is not known.
"""
from __future__ import annotations

_RUNS = "https://github.com/allamiro/vtop-engine/actions/runs"

CORRECTIONS: dict[str, str] = {
    "spool-v0127-rotation": (
        "the lines Vector `acks` lost in the two copytruncate cells come from a setting of ours, not from Vector. "
        "Its file source ran with `fingerprint.strategy: device_and_inode`; Vector's default is `checksum`. Hosted "
        "runners repeated the plan with three runs per cell: with our setting Vector `acks` lost 10,000 lines per "
        f"run in crash-K4 and 2,031 in the cell rotated while stopped, as here ([run]({_RUNS}/51538017392)); with "
        f"its default it lost none and archived none twice in either cell ([run]({_RUNS}/51507078900)). The same "
        "setting was in the `disk-buffer` profile. All the lines it lost in the cell rotated while stopped come "
        "from it: with the default it lost none there. So does part of its loss in crash-K4 with copytruncate: "
        "10,000 to 14,645 lines per run here, 7,714 to 8,606 with the default. Its loss in crash-K4 with rename "
        "does not: 7,964 to 8,279 lines per run with the default, 7,704 to 8,368 with our setting. Fluent Bit was "
        "given the pattern `app.log*`, which matches the rotated copies too. Its documentation warns that lines "
        "are then read twice, and that is where its duplicates after copytruncate come from: given `app.log` alone "
        f"it archived none twice ([run]({_RUNS}/51528879213)). We gave it the pattern because these cells put a "
        "backlog in rotated files before the tool starts, and `app.log` alone does not read that. VTOP's 0 "
        "duplicates in crash-K4 with copytruncate do not show what they seem to: every kill came before that "
        "version had archived a line. In both hosted runs, of a later engine that archives a waiting backlog at "
        "once, it archived 16,094 of 130,000 lines twice in each run of that cell, and lost none. With rename it "
        "archived none twice there either. So two rows of the scoreboard do not hold. On duplicate lines after "
        "copytruncate, VTOP is behind Vector `acks` in crash-K4 (16,094 per run against 0 on the hosted runner) "
        "and level with it when rotated while stopped, not ahead."),
    "spool-v0127-crash": (
        "the lines Fluent Bit lost here very likely come from settings of ours. It ran with `storage.checksum on`, "
        "where the default is `off`, and with `retry_limit no_limits`, which its S3 output takes as 5 retries. "
        "With the default checksum setting and a retry limit that no run reaches, it lost none in nine runs of the "
        f"same three cells on a hosted runner ([run]({_RUNS}/51507082475)); it archived 273,840 to 559,813 lines "
        "per run twice in crash-K1 and crash-K2, and none in crash-K3. The two settings were changed together, but "
        "the logs point to the checksum. After a restart in each of these nine runs, Fluent Bit rejected one to "
        "three of its own buffered chunks (`invalid crc32`, `format check failed`), and none of the logs shows an "
        "upload that ran out of retries. With the default it rejected none. A small hosted run with our settings "
        f"lost 1,413 of 400,000 lines in crash-K2, with one rejected chunk ([run]({_RUNS}/51274270415))."),
    "spool-v0127-drain": (
        "Fluent Bit ran with `storage.checksum on` here too, where the default is `off`. It lost no line. What the "
        "setting costs in lines/s and CPU was not measured, so its figures may be lower than with the default."),
}


def note(run_id: str) -> str:
    """The correction as a quoted paragraph, or "" for a run that needs none."""
    text = CORRECTIONS.get(run_id)
    return f"> **Correction to run `{run_id}`:** {text}" if text else ""
