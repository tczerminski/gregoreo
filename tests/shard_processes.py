"""What the tests of `ingest`, the gateway, `query` and `deliver` together share: a shard
whose check fires for each host on its own, and what became of each notification.

A notification is told by its journal line, and delivered by a `Delivered` in the log, which
names it. Both are read back from the files, never from a process's memory.
"""

import json
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from gregoreo.facts.domain import Delivered
from gregoreo.facts.domain.delivery import NotificationName
from tests.ingest_process import ROOT, Gateway, series
from tests.proc import until
from tests.stores import disk_events
from tests.test_end_to_end import transition

CHECK = {
    "type": "threshold",
    "name": "hot",
    "matcher": {"__name__": "temp"},
    "threshold": 0.9,
    "independent_by": ["host"],
}
FIRES, RESOLVES = 0.95, 0.5


def write_config(tmp_path: Path, **shard: Any) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    (directory / "shard.json").write_text(json.dumps(shard))
    return directory


def move(gateway: Gateway, hosts: Iterable[str], value: float = FIRES) -> int:
    """One request with a sample of each host, all of now; that time."""
    now = int(time.time() * 1000)
    batch = [series({"__name__": "temp", "host": host}, now, value) for host in hosts]
    assert gateway.write(batch) == 204
    return now


def told(journal: Path) -> list[tuple[str, str]]:
    """Each whole line of the journal, as (host, the state it went to); a sealed half line
    is no notification."""
    found = []
    for line in journal.read_bytes().split(b"\n")[:-1]:
        try:
            its = transition(line)
        except json.JSONDecodeError:
            continue
        found.append((its["group"]["host"], its["to"]))
    return found


def fired(hosts: Iterable[str]) -> list[tuple[str, str]]:
    return [(host, "firing") for host in hosts]


def delivered(data: Path) -> Counter[NotificationName]:
    """How often the log says that each notification was delivered. `ingest` must be stopped."""
    return Counter(
        one.name
        for recorded in disk_events(data)
        if isinstance(recorded.event, Delivered)
        for one in recorded.event.deliveries
    )


def delivered_once(data: Path, hosts: Iterable[str]) -> None:
    """The log has one `Delivered` for the alert of each of `hosts`, and no other."""
    found = delivered(data)
    assert set(found.values()) <= {1}, found
    groups = [dict(name.group.pairs)["host"] for name in found if name.group is not None]
    assert (len(groups), sorted(groups)) == (len(found), sorted(hosts))


def owed(gateway: Gateway) -> int:
    count: int = gateway.status()[1]["owed"]["count"]
    return count


def wait_for_told(
    journal: Path, expected: list[tuple[str, str]], deliver: subprocess.Popen[str]
) -> None:
    """Until the journal holds as many notifications as `expected`; they must be those."""

    def enough() -> bool:
        assert deliver.poll() is None, f"deliver exited with {deliver.returncode}"
        return journal.exists() and len(told(journal)) >= len(expected)

    until(enough, f"{len(expected)} notifications in the journal")
    assert told(journal) == expected


def killed_at_line(
    moment: str, line: int, data: Path, journal: Path, socket: Path
) -> subprocess.CompletedProcess[str]:
    """A `deliver` that ran until it was killed at a line (tests/dying_deliver.py)."""
    where = ["--data", str(data), "--journal", str(journal), "--socket", str(socket)]
    command = [sys.executable, "-m", "tests.dying_deliver", moment, str(line), "deliver", *where]
    return subprocess.run(
        command, cwd=ROOT, capture_output=True, text=True, timeout=30, check=False
    )
