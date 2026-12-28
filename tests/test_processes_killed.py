"""`kill -9` of `ingest`, the gateway, `deliver` and `query` in turn, while alerts fire.

One sender has a request of new hosts taken after another, each host over the threshold, so each
is one alert. Segments are 1 KiB and the TTL is 2 s: the log rolls, is compacted and
forgets what is past its TTL while the kills go on, and a series that is silent for longer is
dropped, which ends its alert: one more notification, and one that is in no segment. Now and
then a client redefines the check, which closes the alerts of the version before in one
notification of no host. Who is killed, when a bundle comes, and after how many requests more,
comes from a seed, which a failure prints. The moment within the work of the one killed is the
machine's.

So what a run meets is partly the machine's too. When its kills are over and it has not met all
that it is for (`unmet`), it goes on with more of the same, and fails if that does not help.

At the end all four run until nothing is owed. Then:

- the audit has each host's alert and each redefinition, and one `Delivered` for every
  notification it ever had, but those that a redefinition found still owed;
- the journal has all that was delivered;
- a start of `ingest` and one of `deliver` find nothing to do.

A kill keeps the page cache, so what was written and not synced survives it; a power cut is the
sweeps' affair (tests/test_owed_after_a_restart.py).
"""

import itertools
import json
import random
import threading
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path

import pytest

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.delivery import NotificationName
from tests.audit_entries import name_of
from tests.background import in_background
from tests.deliver_runs import deliver
from tests.ingest_process import series, status, write
from tests.port_client import socket_directory
from tests.proc import until
from tests.shard_processes import CHECK, FIRES, ShardProcesses
from tests.stores import audit_writes
from tests.test_end_to_end import HEALTHY
from tests.test_query_http import get

SEED = 20261225
PER_REQUEST = 3  # hosts
# In turn: a host is over either threshold, so a redefinition hides no host's alert.
VERSIONS = [CHECK | {"threshold": 0.8}, CHECK]
MORE_KILLS = 24  # at most, for what a run has not met yet: one is enough for a compaction


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[ShardProcesses]:
    with socket_directory() as directory:
        made = ShardProcesses(tmp_path, directory, segment_size=1024, retention="2s")
        try:
            yield made
        finally:
            made.close()


class Sender:
    """Sends requests until told to stop; `taken` hosts are in requests that got a 204."""

    def __init__(self, shard: ShardProcesses) -> None:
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


def _run(shard: ShardProcesses, kills: int) -> None:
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

    def unmet() -> list[str]:
        """What the run is for and has not met yet."""
        entries = [entry for write in audit_writes(shard.data).values() for entry in write]
        first = next(entry.lsn for entry in entries if isinstance(entry, TransitionEntry))
        oldest = min(int(path.name[:20]) for path in (shard.data / "wal").iterdir())
        met = {
            "a request sent again": sender.again > 0,
            "a series past its TTL": any(isinstance(entry, TTLDropEntry) for entry in entries),
            "a segment compacted": any(name.endswith(".col") for name in rolled),
            "a segment deleted by retention": oldest > first,
        }
        return [what for what, so in met.items() if not so]

    def stop_sending() -> None:
        # A sender stopped with a request that nobody took fails. The second one taken from now
        # on was sent after the last start, so all four run.
        taken_more(2)
        sender.stopping.set()
        sending.result(30)

    def let_a_segment_be_compacted() -> None:
        """With the sender silent until it is, or until there is none to compact.

        A build is a child process, which on a slow machine starts slower than its segment
        passes the TTL, and then finds it gone. Retention runs with a batch, so without one
        the segment waits for its build. Options were more kills alone (where one build comes
        too late, the next does too), a longer TTL (the machine that is too slow for it is
        only a slower one, and every run would have to outlast it) or this, which a run that
        met a compaction by itself never needs."""
        nonlocal sending
        stop_sending()

        def compacted() -> bool:
            names = {path.name for path in (shard.data / "wal").iterdir()}
            rolled.update(names)
            whole = {name[:20] for name in names if name.endswith(".col")}
            whole -= {name[:20] for name in names if name.endswith(".seg")}
            # The active one and the newest closed one are not compacted.
            return bool(whole) or len(names) < 3

        until(compacted, "a segment to be compacted")
        sender.stopping.clear()
        sending = in_background(sender.run)

    try:
        steps: list[str] = []
        done = redefined = 0
        while done < kills or (left := unmet()):
            assert done < kills + MORE_KILLS, f"{done} kills and never met: {left}"
            if not steps:
                steps = rng.sample(["ingest", "gateway", "deliver", "query", "a bundle"], 5)
            taken_more(rng.randint(1, 12))
            if done >= kills and "a segment compacted" in left:
                let_a_segment_be_compacted()
            step = steps.pop()
            if step == "a bundle":
                shard.define(VERSIONS[redefined % 2])
                redefined += 1
                continue
            done += 1
            shard.kill(step)
            shard.start(step)
        stop_sending()
    finally:
        sender.stopping.set()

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
    decided = notified_once(shard, entries)
    fired = {
        dict(entry.group.pairs)["host"]
        for entry in entries
        if isinstance(entry, TransitionEntry) and entry.to_state.value == "firing"
    }
    assert set(sender.taken) <= fired
    assert [name.check for name in decided if name.group is None] == ["hot"] * redefined
    # It met what it is for.
    lines = list(_journaled(shard.journal))
    print(
        f"{redefined} redefinitions, {len(decided)} notifications,"
        f" {len(lines) - len(set(lines))} told again,"
        f" {sender.again} requests sent again, {len(rolled)} files of segments, {done} kills"
    )
    assert redefined
    assert sender.again
    assert any(isinstance(entry, TTLDropEntry) for entry in entries), "no TTL drop"
    assert any(name.endswith(".col") for name in rolled), "nothing was compacted"
    oldest = min(int(path.name[:20]) for path in (shard.data / "wal").iterdir())
    assert oldest > decided[0].lsn, "retention deleted nothing"


def notified_once(shard: ShardProcesses, entries: Sequence[AuditEntry]) -> list[NotificationName]:
    """Every notification that was decided, by the audit's `entries`: none was lost or
    delivered twice.

    The end of a version makes what is still owed of it void, and only that. `deliver` goes by
    the audit's order, so of what a version decided up to its end the first ones are delivered,
    each once, and none after one that is not. Of what no end follows, all are. The journal has
    all of these, and nothing that nobody decided."""
    decided = [
        name_of(entry)
        for entry in entries
        if isinstance(entry, TransitionEntry | CheckRemovedEntry)
    ]
    delivered = Counter(
        one.name
        for entry in entries
        if isinstance(entry, DeliveredEntry)
        for one in entry.delivered.deliveries
    )
    assert set(delivered.values()) == {1}
    assert set(delivered) <= set(decided)
    owing: dict[tuple[str, str], list[NotificationName]] = {}
    for name in decided:
        its = owing.setdefault((name.check, name.version), [])
        if name.group is None:
            after = itertools.dropwhile(delivered.__contains__, its)
            assert not delivered.keys() & set(after), "one was passed over"
            its.clear()
        its.append(name)
    assert {name for its in owing.values() for name in its} <= set(delivered), "one was lost"

    def _lines(names: Iterable[NotificationName]) -> set[tuple[int, str, str | None]]:
        return {
            (name.lsn, name.version, None if name.group is None else dict(name.group.pairs)["host"])
            for name in names
        }

    assert _lines(delivered) <= set(_journaled(shard.journal)) <= _lines(decided)
    return decided


def _journaled(journal: Path) -> Iterator[tuple[int, str, str | None]]:
    """LSN, version and host of each line; no host where a check was closed."""
    for line in journal.read_bytes().split(b"\n"):
        try:
            its = json.loads(line)
        except json.JSONDecodeError:  # the end, or a line that a kill cut
            continue
        yield its["lsn"], its["version"], its["group"]["host"] if "group" in its else None


@pytest.mark.process
def test_whoever_is_killed_every_alert_goes_out_and_is_delivered_once(
    shard: ShardProcesses,
) -> None:
    _run(shard, kills=12)


@pytest.mark.timelapse
def test_two_hundred_kills_lose_and_repeat_no_delivery(shard: ShardProcesses) -> None:
    _run(shard, kills=200)
