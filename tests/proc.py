"""What Linux says of a running process (/proc), for the tests that start one."""

import os
import time
from collections.abc import Callable
from pathlib import Path

WAIT = 30  # seconds: only ever reached when a test is already failing


def until[T](found: Callable[[], T], what: str) -> T:
    """What `found` answers, once it is something."""
    deadline = time.monotonic() + WAIT
    while not (answer := found()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.01)
    return answer


def status(pid: int, field: str) -> str:
    """A field of /proc/<pid>/status, or "" if the process is gone."""
    try:
        text = Path(f"/proc/{pid}/status").read_text()
    except FileNotFoundError, ProcessLookupError:
        return ""
    return next(line.split()[1] for line in text.splitlines() if line.startswith(field + ":"))


def ran_for(pid: int) -> int:
    """How long it had a processor, in ticks (/proc/<pid>/stat, utime and stime)."""
    # After its name, which may have anything in it.
    fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    return int(fields[11]) + int(fields[12])


def threads(pid: int) -> int:
    return int(status(pid, "Threads"))


def sockets(pid: int) -> int:
    return len(_inodes(pid))


def other_sockets(pid: int) -> set[str]:
    """The inodes of its sockets that are no Unix sockets.

    Told by what they are not: /proc/<pid>/net/tcp lists no socket that is neither bound
    nor connected yet."""
    held = _inodes(pid)
    table = Path(f"/proc/{pid}/net/unix").read_text().splitlines()[1:]
    return held - {line.split()[6] for line in table}


def _inodes(pid: int) -> set[str]:
    """Of the sockets among its descriptors."""
    directory = f"/proc/{pid}/fd"
    links = []
    for fd in os.listdir(directory):
        try:
            links.append(os.readlink(f"{directory}/{fd}"))
        except FileNotFoundError:
            continue  # closed since it was listed
    return {link[len("socket:[") : -1] for link in links if link.startswith("socket:")}
