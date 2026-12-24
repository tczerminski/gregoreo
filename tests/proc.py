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


def threads(pid: int) -> int:
    return int(status(pid, "Threads"))


def sockets(pid: int) -> int:
    directory = f"/proc/{pid}/fd"
    links = []
    for fd in os.listdir(directory):
        try:
            links.append(os.readlink(f"{directory}/{fd}"))
        except FileNotFoundError:
            continue  # closed since it was listed
    return sum(link.startswith("socket:") for link in links)
