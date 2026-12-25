"""`kill -9` of `ingest`, the gateway, `deliver` and `query` in turn, while alerts fire.

One sender has a request of new hosts taken after another, each host over the threshold, so each
is one alert. Segments are 1 KiB and the TTL is 2 s: the log rolls, is compacted and
forgets what is past its TTL while the kills go on, and a series that is silent for longer is
dropped, which ends its alert: one more notification, and one that is in no segment. Who
is killed, and after how many requests more, comes from a seed, which a failure prints. The
moment within the work of the one killed is the machine's.

At the end all four run until nothing is owed. Then:

- the audit has each host's alert, and one `Delivered` for every notification it ever had;
- the journal, as a set, has all of them;
- a start of `ingest` and one of `deliver` find nothing to do.

A kill keeps the page cache, so what was written and not synced survives it; a power cut is the
sweeps' affair (tests/test_owed_after_a_restart.py).
"""

import json
import random
import threading
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain.audit import (
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.delivery import NotificationName
from tests.audit_entries import name_of
from tests.background import in_background
from tests.deliver_runs import deliver
from tests.ingest_process import GREGOREO, IngestProcess, ServerProcess, series, status, write
from tests.port_client import socket_directory
from tests.proc import until
from tests.shard_processes import FIRES, write_config
from tests.stores import audit_writes
from tests.test_end_to_end import HEALTHY
from tests.test_query_http import get

SEED = 20261225
PER_REQUEST = 3  # hosts


class Shard:
    """The four processes of one shard, each of which can be started again alone."""

    def __init__(self, tmp_path: Path, directory: Path) -> None:
        self.config = write_config(tmp_path, segment_size=1024, retention="2s")
        self.data, self.journal = tmp_path / "data", tmp_path / "journal.jsonl"
        self.data.mkdir()
        self.socket = directory / "port"
        self.processes: dict[str, ServerProcess] = {}
        for name in ("ingest", "gateway", "deliver", "query"):
            self.start(name)

    def start(self, name: str) -> None:
        """Without a wait: the next kill may come before it is up."""
        data, socket = ("--data", str(self.data)), ("--socket", str(self.socket))
        if name == "ingest":
            self.processes[name] = IngestProcess(self.config, self.data, self.socket, wait=False)
            return
        arguments = {
            "gateway": (*socket, "--port", "0"),
            "deliver": (*data, *socket, "--journal", str(self.journal)),
            "query": (*data, "--config", str(self.config), "--port", "0"),
        }[name]
        self.processes[name] = ServerProcess([*GREGOREO, name, *arguments])

    def kill(self, name: str) -> None:
        its = self.processes[name].proc
        assert its.poll() is None, f"{name} ended by itself: {self.said(name)}"
        its.kill()
        its.wait(10)

    def said(self, name: str) -> str:
        return "".join(self.processes[name].lines)

    def close(self) -> None:
        for process in self.processes.values():
            process.proc.kill()
            process.proc.wait(10)


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    with socket_directory() as directory:
        made = Shard(tmp_path, directory)
        try:
            yield made
        finally:
            made.close()


class Sender:
    """Sends requests until told to stop; `taken` hosts are in requests that got a 204."""

    def __init__(self, shard: Shard) -> None:
        self._shard = shard
        self.taken: list[str] = []
        self.again = 0  # requests that had to be sent again
        self.stopping = threading.Event()

    def run(self) -> None:
        while not self.stopping.is_set():
            first = len(self.taken)
            hosts = [f"h{n:05}" for n in range(first, first + PER_REQUEST)]
            while not self._sent(hosts):
                self.again += 1
                assert not self.stopping.wait(0.02), "stopped with a request nobody took"
            self.taken += hosts

    def _sent(self, hosts: list[str]) -> bool:
        # Of now, each time: a request may wait for longer than the TTL. A host already over
        # the threshold decides nothing more.
        now = int(time.time() * 1000)
        batch = [series({"__name__": "temp", "host": host}, now, FIRES) for host in hosts]
        address = self._shard.processes["gateway"].address
        if address is None:  # not up yet
            return False
        try:
            code = write(f"http://{address}", batch)
        except OSError:  # the gateway was killed
            return False
        assert code in (204, 503), code
        return code == 204


def _run(shard: Shard, kills: int) -> None:
    rng = random.Random(SEED)
    print(f"seed {SEED}")
    sender = Sender(shard)
    sending = in_background(sender.run)
    rolled: set[str] = set()

    def taken_more(requests: int) -> None:
        """Until so many more have been taken."""
        goal = len(sender.taken) + PER_REQUEST * requests

        def enough() -> bool:
            if sending.done():
                sending.result(0)  # raises what ended it
            rolled.update(path.name for path in (shard.data / "wal").glob("*"))
            return len(sender.taken) >= goal

        until(enough, f"{goal} hosts to be taken")

    try:
        victims: list[str] = []
        for _ in range(kills):
            if not victims:
                victims = rng.sample(["ingest", "gateway", "deliver", "query"], 4)
            taken_more(rng.randint(1, 12))
            victim = victims.pop()
            shard.kill(victim)
            shard.start(victim)
        # The last sent has been taken when it stops: all four run.
        taken_more(1)
    finally:
        sender.stopping.set()
    sending.result(30)

    url = f"http://{shard.processes['gateway'].listening()}"
    until(lambda: status(url) == (200, HEALTHY), "nothing to be owed")
    assert shard.processes["deliver"].terminate() == 0
    before = shard.journal.read_bytes()
    assert shard.processes["ingest"].terminate() == 0
    shard.start("ingest")
    until(lambda: status(url) == (200, HEALTHY), "ingest to owe nothing after a start")
    assert deliver(shard.data, shard.journal, shard.socket)[0] == 0  # one poll
    assert shard.journal.read_bytes() == before
    page = f"http://{shard.processes['query'].listening()}"
    until(lambda: b'data-sent="no"' not in get(page, "/")[2], "query to show all as sent")
    assert shard.processes["ingest"].terminate() == 0

    entries = [entry for write in audit_writes(shard.data).values() for entry in write]
    decided = [
        name_of(entry)
        for entry in entries
        if isinstance(entry, TransitionEntry | CheckRemovedEntry)
    ]
    fired = {
        dict(entry.group.pairs)["host"]
        for entry in entries
        if isinstance(entry, TransitionEntry) and entry.to_state.value == "firing"
    }
    assert set(sender.taken) <= fired
    delivered = Counter(
        one.name
        for entry in entries
        if isinstance(entry, DeliveredEntry)
        for one in entry.delivered.deliveries
    )
    assert delivered == Counter(decided)
    assert set(_journaled(shard.journal)) == {_line_of(name) for name in decided}
    # It met what it is for.
    lines = list(_journaled(shard.journal))
    print(
        f"{len(decided)} notifications, {len(lines) - len(decided)} told again,"
        f" {sender.again} requests sent again, {len(rolled)} files of segments"
    )
    assert sender.again
    assert any(isinstance(entry, TTLDropEntry) for entry in entries), "no TTL drop"
    assert any(name.endswith(".col") for name in rolled), "nothing was compacted"
    oldest = min(int(path.name[:20]) for path in (shard.data / "wal").iterdir())
    assert oldest > decided[0].lsn, "retention deleted nothing"


def _line_of(name: NotificationName) -> tuple[int, str]:
    assert name.group is not None
    return name.lsn, dict(name.group.pairs)["host"]


def _journaled(journal: Path) -> Iterator[tuple[int, str]]:
    for line in journal.read_bytes().split(b"\n"):
        try:
            its = json.loads(line)
        except json.JSONDecodeError:  # the end, or a line that a kill cut
            continue
        yield its["lsn"], its["group"]["host"]


@pytest.mark.process
def test_whoever_is_killed_every_alert_goes_out_and_is_delivered_once(shard: Shard) -> None:
    _run(shard, kills=12)


@pytest.mark.timelapse
def test_two_hundred_kills_lose_and_repeat_no_delivery(shard: Shard) -> None:
    _run(shard, kills=200)
