"""The life of a shard as real processes: `deliver` is away while alerts fire, the log rolls
and is deleted over its disk limit, and `ingest` is started again with a check changed, then
one removed, then that one back.

`ingest` keeps what is owed itself: live, from a snapshot and a replay, and through the
closings of a config. A reader folds it from the audit. At each step the two are held to one
another, and to a count by hand:

- `Owed` folded from the audit has the count and the oldest that `ingest` tells at `/status`;
- what the journal gets once `deliver` is back is that fold, in its order, and nothing twice.

The kills are in tests/test_processes_killed.py, where no config changes. The machine of
tests/test_deliver_beside_ingest_machine.py changes configs in one process, on a log that is
never deleted.
"""

import json
import subprocess
import time
from collections import Counter
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from tests.ingest_process import GREGOREO, ROOT, series, status, write
from tests.owed_tools import decided_in_audit, in_audit
from tests.port_client import socket_directory
from tests.proc import until
from tests.shard_processes import CHECK, ShardProcesses, delivered
from tests.test_end_to_end import HEALTHY

pytestmark = pytest.mark.process

LIMIT = 60_000  # bytes of segments
HOT = CHECK  # temp over 0.9
HOTTER = CHECK | {"threshold": 0.8}  # the same name, another version
WET = CHECK | {"name": "wet", "matcher": {"__name__": "humidity"}, "threshold": 0.5}
HOSTS = [f"h{n:02}" for n in range(20)]


class Life:
    """A shard whose config can change, and what was last sent of each host."""

    def __init__(self, shard: ShardProcesses) -> None:
        self.shard = shard
        self.temp = dict.fromkeys(HOSTS, 0.95)
        self.humidity = dict.fromkeys(HOSTS, 0.7)
        self._time = int(time.time() * 1000) - 600_000

    @property
    def url(self) -> str:
        return f"http://{self.shard.processes['gateway'].listening()}"

    def send(self) -> None:
        self._time += 1_000
        named = {"temp": self.temp, "humidity": self.humidity}
        batch = [
            series({"__name__": name, "host": host}, self._time, value)
            for name, values in named.items()
            for host, value in values.items()
        ]
        until(lambda: write(self.url, batch) == 204, "a 204")

    def config(self, *checks: Mapping[str, Any]) -> None:
        """`ingest` started, or started again, with `checks`."""
        if "ingest" in self.shard.processes:
            self.shard.stop("ingest")
        directory = self.shard.config / "checks"
        for path in directory.iterdir():
            path.unlink()
        for check in checks:
            (directory / f"{check['name']}.json").write_text(json.dumps(check))
        self.shard.start("ingest")
        self.shard.processes["ingest"].listening()

    def owed(self, count: int) -> list[NotificationName]:
        """What the audit says is owed; `ingest` must say the same, and by hand it is `count`."""
        with DiskMedium(self.shard.data, base_of, read_only=True) as medium:
            names = in_audit(medium)
        assert len(names) == count

        def told() -> bool:
            # Not at once: the gateway may not have found the new `ingest` yet.
            its = status(self.url)[1].get("owed", {})
            return (its.get("count"), its.get("oldest_lsn")) == (count, names[0].lsn)

        until(told, f"{count} owed from {names[0].lsn} at /status")
        return names

    def journaled(self) -> list[NotificationName]:
        path = self.shard.journal
        lines = map(json.loads, path.read_bytes().splitlines() if path.exists() else [])
        return [
            NotificationName(
                line["check"],
                line["version"],
                None if line["notification"] == "check_removed" else Labels.of(line["group"]),
                line["lsn"],
            )
            for line in lines
        ]

    def nothing_owed(self) -> None:
        until(lambda: status(self.url) == (200, HEALTHY), "nothing to be owed")


@pytest.fixture
def life(tmp_path: Path) -> Iterator[Life]:
    with socket_directory() as directory:
        shard = ShardProcesses(
            tmp_path, directory, ["gateway"], segment_size=8192, max_disk_bytes=LIMIT
        )
        try:
            yield Life(shard)
        finally:
            shard.close()


def _of(names: list[NotificationName], check: Mapping[str, Any]) -> Counter[str]:
    """Of the notifications of `check`: how many are alerts, and how many closings."""
    kinds = (
        "closing" if name.group is None else "alert"
        for name in names
        if name.check == check["name"]
    )
    return Counter(kinds)


def test_what_ingest_owes_is_what_a_reader_folds_and_what_goes_out(life: Life) -> None:
    shard = life.shard
    life.config(HOT, WET)

    # Every host fires twice, and then the log forgets the segments that say so.
    life.send()
    first = life.owed(40)
    for _ in range(60):
        life.send()
    assert life.owed(40) == first
    segments = sorted(int(path.name[:20]) for path in (shard.data / "wal").iterdir())
    assert segments[0] > first[-1].lsn, "the disk limit deleted too little"
    life.temp |= dict.fromkeys(HOSTS[:5], 0.5)
    life.send()
    resolved = life.owed(45)

    # The same config: from the snapshot and the replay alone.
    life.config(HOT, WET)
    assert life.owed(45) == resolved

    # `hot` has another threshold: a closing for all it had told, then its alerts anew.
    life.config(HOTTER, WET)
    changed = life.owed(20 + 1 + 15)
    assert _of(changed, HOT) == {"closing": 1, "alert": 15}
    life.temp |= dict.fromkeys(HOSTS[:3], 0.85)  # over the new threshold only
    life.send()
    life.owed(20 + 1 + 18)

    # `wet` is gone, with the 20 alerts that nobody was told of.
    life.config(HOTTER)
    removed = life.owed(1 + 1 + 18)
    assert _of(removed, WET) == {"closing": 1}
    life.send()

    # `deliver` is back, and one process after another starts again.
    shard.start("deliver")
    life.nothing_owed()
    assert life.journaled() == removed
    shard.stop("deliver")
    shard.start("deliver")
    life.config(HOTTER)
    shard.stop("gateway")
    shard.start("gateway")
    life.nothing_owed()
    assert life.journaled() == removed

    # `wet` again, in the version that was closed, with `deliver` there.
    life.config(HOTTER, WET)
    life.temp |= dict.fromkeys(HOSTS[:3], 0.5)
    life.send()
    until(lambda: len(life.journaled()) >= len(removed) + 23, "the last notifications")
    life.nothing_owed()
    for name in ("deliver", "ingest", "gateway"):
        shard.stop(name)
    last = life.journaled()
    assert last[: len(removed)] == removed
    assert (_of(last, HOT), _of(last, WET)) == (
        {"closing": 1, "alert": 18 + 3},
        {"closing": 1, "alert": 20},
    )
    # Each once, in the order decided: what was superseded was never told.
    with DiskMedium(shard.data, base_of, read_only=True) as medium:
        assert in_audit(medium) == []
        told = set(last)
        assert [name for name in decided_in_audit(medium) if name in told] == last
    # The log has forgotten some of these too, so no more than once here.
    assert set(delivered(shard.data).values()) <= {1}

    where = ("--data", str(shard.data), "--config", str(shard.config))
    verified = subprocess.run(
        [*GREGOREO, "verify", *where],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert (verified.returncode, verified.stderr) == (0, "")
