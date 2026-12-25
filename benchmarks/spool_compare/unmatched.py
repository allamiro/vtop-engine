"""The rename cells (#748): a log is renamed, with unread lines in it, to a name that no pattern matches.

Every other rotation cell gives each tool `app.log*`, which matches the rotated names too, so a line that was unread
at the rename is found under the new name. Here each tool watches `app.log` alone and `app.log` becomes `app.log.1`:

- `rename-while-running`: the tool is frozen (`docker compose pause`), lines are appended to `app.log`, it is renamed, a
  new `app.log` is written, and the tool goes on. The freeze stands for a tool that has not come to those lines yet. It
  is what makes them certainly unread without looking into any tool; every tool still has its process, its memory and
  the files it held open;
- `rename-while-stopped`: the same with the tool stopped, and started again afterwards.

A run counts only when the renamed file held lines that the tool cannot have read. Anything else is a `refused` row
whose note starts with `NO RESULT`, and `run.py` exits non-zero for it.

What each tool is set to do, and what its documentation leaves out, is in `FOLLOWS`. Lines that a tool leaves behind
because its documentation says how it finds files, and that way cannot find this one, are reported as that and not as
its loss (`BY_DESIGN`). VTOP gets no such allowance: its documentation lists what it does not follow as a known
limitation, not as how the engine is meant to work, so a line that is missing from its archive is a loss.
"""
from __future__ import annotations

import fnmatch
import re
from collections.abc import Callable
from typing import Any, NamedTuple

from compare_common import runner

NO_RESULT = "NO RESULT: "
BY_DESIGN = "BY DESIGN: "
ACTIVE = "app.log"
STYLE = "rename-unmatched"

# system -> the setting that decides whether it follows a renamed file, and, per cell, why it cannot where its
# documentation rules it out.
FOLLOWS: dict[str, dict[str, str]] = {
    "fluent-bit": {
        "setting": "`rotate_wait 30` (the default is 5): it goes on reading a renamed file for that many seconds. Its "
                   "documentation says that `path` must not match the rotated names, so `app.log` alone is the setup "
                   "it recommends (pipeline/inputs/tail, \"File rotation\")",
        "rename-while-stopped": "Fluent Bit finds files by `path` when it starts, and its documentation has no setting "
                                "that finds a file under another name",
    },
    "vector": {
        "setting": "`rotate_wait_secs` at its default, no limit: it keeps a renamed file open and reads it to its end "
                   "(sources/file, \"File rotation\")",
        "rename-while-stopped": "Vector finds files by `include` when it starts; for this case its documentation "
                                "recommends an `include` that matches the first rotated name too",
    },
    "vtop": {
        "setting": "it has no setting for this. Its documentation says to have a pattern match the rotated names "
                   "(docs/configure/reference.md). A running engine built after v0.12.13 reads a renamed file to its "
                   "end through the descriptor it kept (docs/ARCHITECTURE.md, 7.2). A renamed syslog spool is not "
                   "followed, and neither is a file renamed while no engine runs: known limitations "
                   "(docs/reference/limitations.md)",
    },
}


class Seen(NamedTuple):
    """What a finished run's note says."""

    unread: int  # lines of the renamed file that the tool cannot have read before the rename
    missing: int  # of those, the ones in no object
    elsewhere: int  # missing lines that were not in that part of the file


def refuse(why: str) -> None:
    raise runner.CellRefused(NO_RESULT + why)


def patterns(config: str, source: str) -> list[str]:
    """The paths a tool's configuration file watches in one source's directory, comments left out."""
    text = re.sub(r"(?m)^\s*#.*$", "", config)
    return [found for found in re.findall(r"/spool/[^\s,\"']+", text) if found.startswith(f"/spool/{source}/")]


def check_patterns(config: str, source: str, renamed: str) -> None:
    watched = patterns(config, source)
    if not any(fnmatch.fnmatch(f"/spool/{source}/{ACTIVE}", pattern) for pattern in watched):
        refuse(f"the configuration does not watch /spool/{source}/{ACTIVE} ({watched})")
    if any(fnmatch.fnmatch(f"/spool/{source}/{renamed}", pattern) for pattern in watched):
        refuse(f"the configuration watches {renamed} too ({watched}), so the rename hides nothing")


def rename_with_unread(hold: Callable[[], Any], held: Callable[[], bool], release: Callable[[], Any],
                       write: Callable[[int], int], rotate: Callable[[], dict[str, Any]], unread: int, after: int
                       ) -> tuple[range, dict[str, Any]]:
    """Hold the tool, append `unread` lines, rename the file, write `after` lines into the new one, let go.

    `write(n)` appends n lines and returns the next sequence number. Returns the unread lines' sequence numbers and
    the rename's event."""
    hold()
    if not held():
        refuse("the tool was not held when the lines were to be written, so it may have read them")
    first = write(0)
    end = write(unread)
    event = rotate()
    write(after)
    if not held():
        refuse("the tool ran before the rename was over, so it may have read the lines")
    release()
    return range(first, end), event


def check_rename(event: dict[str, Any], unread: range, line_bytes: int) -> None:
    """Refuse a run whose rename did not take unread lines out of the pattern."""
    if not unread:
        refuse("no unread line was in the file when it was renamed")
    if event.get("style") != STYLE:
        refuse(f"the generator rotated by {event.get('style')!r}, not by a rename to an unmatched name")
    if event["target_inode"] != event["inode"] or event["active_inode"] == event["inode"]:
        refuse(f"{event['file']} is not the file that was {ACTIVE} ({event})")
    lines = event["next_seq"] - event["first_seq"]
    at_the_end = event["first_seq"] <= unread.start < unread.stop == event["next_seq"]
    if event["bytes"] != lines * line_bytes or not at_the_end:
        refuse(f"the unread lines {unread.start} to {unread.stop - 1} are not the end of {event['file']} ({event})")


_NOTE = re.compile(r"(\d+) unread lines were in app\.log when it was renamed to app\.log\.1 .*?: "
                   r"(\d+) of them are in no object, nor are (\d+) other lines")


def note(system: str, cell: str, seen: Seen) -> str:
    held = "frozen" if cell == "rename-while-running" else "stopped"
    text = (f"{seen.unread} unread lines were in {ACTIVE} when it was renamed to {ACTIVE}.1 with the tool {held}: "
            f"{seen.missing} of them are in no object, nor are {seen.elsewhere} other lines")
    why = FOLLOWS.get(system, {}).get(cell)
    # Only what the design explains: a line missing from anywhere else is a loss like any other.
    return f"{BY_DESIGN}{why}. {text}" if why and seen.missing and not seen.elsewhere else text


def read_note(text: str) -> Seen | None:
    found = _NOTE.search(text)
    return Seen(*map(int, found.groups())) if found else None


def settings(systems: list[str]) -> list[str]:
    """What a page of these cells says about each tool's setting."""
    return [f"Following a renamed file, {system}: {FOLLOWS[system]['setting']}." for system in systems
            if system in FOLLOWS]


# ---------------------------------------------------------------- the verdict

KEPT, LOST, LEFT, NONE = "kept", "LOST", "left behind by design", "NO RESULT"


def verdict(status: str, gaps: Any, text: str) -> str:
    """What one row of a rename cell shows. Everything that is not a measured count of lines is no result."""
    seen = read_note(text)
    if status != "ok" or seen is None or not seen.unread or int(float(gaps)) != seen.missing + seen.elsewhere:
        return NONE
    if not int(float(gaps)):
        return KEPT
    return LEFT if text.startswith(BY_DESIGN) else LOST
