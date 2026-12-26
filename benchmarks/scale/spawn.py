"""Starts one measured command and reports what it used: `python3 -I -S spawn.py STDOUT STDERR COMMAND [ARG...]` (#736).

Linux counts a process's peak RSS from no less than that of the process it was forked from, and keeps it over exec.
A command started by the harness would therefore read as no less than whatever the harness has grown to. Between them
this process does nothing but fork, so a command's figure starts at a few MB, however large the harness is.

It writes two lines to its stdout: the command's pid when it has started, then its wait status, wall seconds,
ru_maxrss, user and system CPU seconds, and this process's own peak, which is the least the command can read as.
"""

import os
import resource
import sys
import time


def own_peak() -> int:
    """In ru_maxrss's unit. Not ru_maxrss where Linux says better: ours still holds the harness's peak."""
    try:
        with open("/proc/self/status", encoding="ascii") as handle:
            return next(int(text.split()[1]) for text in handle if text.startswith("VmHWM:"))
    except OSError:
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


def main(out: str, err: str, *command: str) -> None:
    start = time.monotonic()
    pid = os.fork()
    if pid == 0:
        try:
            write = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
            for fd, path, flags in ((0, os.devnull, os.O_RDONLY), (1, out, write), (2, err, write)):
                os.dup2(os.open(path, flags, 0o644), fd)
            os.execvp(command[0], command)
        except OSError as exc:
            os.write(2, f"{command[0]} did not start: {exc}\n".encode())
        finally:
            os._exit(127)
    print(pid, flush=True)
    _, status, used = os.wait4(pid, 0)
    print(status, time.monotonic() - start, used.ru_maxrss, used.ru_utime, used.ru_stime, own_peak(), flush=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
