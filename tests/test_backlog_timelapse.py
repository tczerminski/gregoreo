"""`deliver` is down for longer than the log remembers, and then tells all of it.

For hours of simulated time alerts fire and resolve and nobody hands them on, while the log
rolls, is compacted and is deleted past its TTL, and a series that fell silent is dropped,
which ends its alert. Then `deliver` starts. What it must tell is worked out here from the
samples sent, never from a store. Most of it was decided in segments that are gone: only the
audit names it, and only the snapshots say that it is owed.

While the backlog goes out both processes are started again, between two portions. The store,
the `Deliverer` and each of its adapters are the real ones, on real files and a real socket;
the loop of `ingest` takes its turns while `deliver` waits, so one thread runs both.

It publishes what holds on any machine, for 1,000 notifications: the frames, the syncs of
`ingest`, and the bytes of the audit a start reads.
"""

import json
import os
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import override

import pytest

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.adapters.port.reports import PortReports
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain.audit import DeliveredEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application.config import Retention
from tests.port_client import socket_directory
from tests.port_serving import Loop
from tests.stores import audit_writes, compact_inline, log_of, open_test_store
from tests.test_retention import Clock

MINUTE = 60_000
HOUR = 60 * MINUTE
START = 1_796_990_400_000
TTL = 3 * HOUR
THRESHOLD = 0.9
PORTION = 100  # the most notifications in a frame (docs/adr/0083)
PIECE = 100  # the writes of the audit that `deliver` reads at once
GONE = "gone"  # the host that fires, and is never heard of again

type Line = tuple[str, str, str, int | None]  # host, the states from and to, the time


class Counted(FileOps):
    """The system calls of one process's medium: its syncs by file, and the bytes it read of
    the audit. Nothing is synced in fact, as no power is cut here."""

    def __init__(self) -> None:
        self.syncs: Counter[str] = Counter()
        self.audit_read = 0
        self._names: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._names[fd] = AUDIT if os.path.basename(path) == AUDIT else "the log"
        return fd

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        got = super().pread(fd, n, offset)
        if self._names[fd] == AUDIT:
            self.audit_read += len(got)
        return got

    @override
    def fsync(self, fd: int) -> None:
        self.syncs[self._names[fd]] += 1

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        pass


class Ingest:
    """`ingest` on `data`, listening at `path`: opened again, it has the files and no more."""

    def __init__(self, data: Path, path: Path) -> None:
        self.data, self.path, self.clock = data, path, Clock(START)
        self._open()

    def _open(self) -> None:
        self.ops = Counted()
        self._medium = DiskMedium(self.data, base_of, ops=self.ops)
        self.store = open_test_store(
            self._medium,
            [Check("cpu", {"__name__": "cpu"}, THRESHOLD, independent_by=["host"])],
            clock=self.clock,
            retention=Retention(TTL),
            segment_size=16 * 1024,
        )
        self.loop = Loop(self.store, self.path)

    def close(self) -> None:
        self.loop.__exit__()
        self.store.close()
        self._medium.close()

    def again(self) -> None:
        self.close()
        self._open()

    def turn(self) -> float:
        """What `deliver` takes for its clock: while it waits, the loop does all it can."""
        self.loop.settle()
        return 0.0

    def oldest(self) -> int:
        """The first LSN the log still has."""
        return log_of(self.store).segments()[0].start


class Deliver:
    """A `deliver` that has just started: what it knows is in the files."""

    def __init__(self, ingest: Ingest, journal: Path) -> None:
        self.ops = Counted()
        self._medium = DiskMedium(ingest.data, base_of, ops=self.ops, read_only=True)
        self._journal = Journal(journal)
        self._reports = PortReports(lambda: connect(ingest.path, 10.0, clock=ingest.turn))
        self._deliverer = Deliverer(
            FollowedAudit(AuditFollower(self._medium)), self._journal, self._reports, ingest.clock
        )

    def poll(self) -> int:
        told = self._deliverer.poll()
        assert self._deliverer.state is Deliverer.State.FOLLOWING, "not acknowledged"
        return told

    def close(self) -> None:
        self._deliverer.stop()
        self._reports.close()
        self._journal.close()
        self._medium.close()


@pytest.fixture
def ingest(tmp_path: Path) -> Iterator[Ingest]:
    data = tmp_path / "data"
    data.mkdir()
    with socket_directory() as directory:
        made = Ingest(data, directory / "port")
        yield made
        made.close()


@pytest.fixture
def start(ingest: Ingest, tmp_path: Path) -> Iterator[Callable[[], Deliver]]:
    """Starts a `deliver` on the one journal, once the one before has ended."""
    running: list[Deliver] = []

    def end() -> None:
        while running:
            running.pop().close()

    def started() -> Deliver:
        end()
        running.append(Deliver(ingest, tmp_path / "journal.jsonl"))
        return running[0]

    yield started
    end()


def _value(host: int, minute: int) -> float:
    """Up for 45 minutes and down for 45, each host at minutes of its own."""
    return 1.0 if (minute + 7 * host) // 45 % 2 else 0.1


def _lines(journal: Path) -> list[Line]:
    found = map(json.loads, journal.read_bytes().splitlines())
    return [(line["group"]["host"], line["from"], line["to"], line["timestamp"]) for line in found]


def _backlog(ingest: Ingest, hosts: int, hours: int) -> list[Line]:
    """Hours with nobody to hand anything on; what is to be told, by the samples sent."""
    up: dict[str, bool] = {}
    expected: list[Line] = []
    compactions = 0
    for minute in range(hours * 60):
        now = ingest.clock.now = START + minute * MINUTE
        values = {f"h{n:03}": _value(n, minute) for n in range(hosts)}
        if minute < 10:
            values[GONE] = 1.0
        ingest.store.append_batch(
            [({"__name__": "cpu", "host": host}, now, value) for host, value in values.items()]
        )
        for host, value in values.items():
            fires = value > THRESHOLD
            if fires != up.get(host, False):
                states = ("ok", "firing") if fires else ("firing", "ok")
                expected.append((host, *states, now))
            up[host] = fires
        while compact_inline(ingest.store) is not None:
            compactions += 1
        if minute % 240 == 239:
            ingest.again()  # each start owes what the one before did
    # It met what it is for.
    assert compactions > hours // 2, "too few compactions"
    assert ingest.oldest() > ingest.store.owed[len(expected) // 3].lsn, "too few deletions"
    return expected


def _lapse(
    ingest: Ingest, start: Callable[[], Deliver], journal: Path, hosts: int, hours: int
) -> None:
    expected = _backlog(ingest, hosts, hours)
    total = len(expected) + 1  # and the end of the alert of the series that was dropped
    names = [(one.lsn, one.check) for one in ingest.store.owed]
    assert len(names) == total
    forgotten = sum(lsn < ingest.oldest() for lsn, _ in names)

    # The portions, and between two of them a start of each.
    deliver = start()
    portions: list[int] = []
    while told := deliver.poll():
        portions.append(told)
        if len(portions) == 1:
            ingest.again()
            ingest.ops.syncs.clear()  # those of the start
        elif len(portions) == 2:
            deliver = start()
    # A frame is one record in the log and one write of the audit, each synced.
    assert ingest.ops.syncs == {"the log": len(portions) - 1, AUDIT: len(portions) - 1}
    full, rest = divmod(total, PORTION)
    assert portions == [PORTION] * full + [rest] * (rest > 0)
    assert len(portions) > 2, "nothing was left after the two starts"

    # All of it, in order, once. The dropped series' end has no sample, so its time is no
    # sample's, and where it stands depends on when a segment was full.
    lines = _lines(journal)
    [ended] = [line for line in lines if line[0] == GONE and line[2] == "ok"]
    lines.remove(ended)
    assert ended[:3] == (GONE, "firing", "ok")
    assert lines == expected
    assert (ingest.store.owed, ingest.store.problems()) == ((), ())

    # Nothing is left for a start of either.
    ingest.again()
    assert (ingest.store.owed, ingest.store.problems()) == ((), ())
    # A `deliver` reads the audit once, in pieces. For each piece after the first it reads two
    # records again, to see that the file is the same one: the header, and the last record of
    # the piece before. Each write here is one record.
    writes = audit_writes(ingest.data)
    size = (ingest.data / AUDIT).stat().st_size
    starts = [*writes, size]
    ends = range(PIECE, len(writes) + 1, PIECE)  # a piece that is full has one after it
    assert ends, "the audit is one piece"
    again = sum(starts[0] + starts[end] - starts[end - 1] for end in ends)
    deliver = start()
    assert deliver.poll() == 0
    at_start = deliver.ops.audit_read
    assert size <= at_start <= size + again
    assert deliver.poll() == 0
    each_poll = deliver.ops.audit_read - at_start
    assert each_poll < 1 << 17  # two records at most, however long the audit
    assert len(_lines(journal)) == total
    entries = [entry for write in writes.values() for entry in write]
    delivered = Counter(
        (one.name.lsn, one.name.check, one.name.group)
        for entry in entries
        if isinstance(entry, DeliveredEntry)
        for one in entry.delivered.deliveries
    )
    assert (len(delivered), set(delivered.values())) == (total, {1})

    print(
        f"\n{total} notifications, {forgotten} of them older than the log:"
        f" {len(portions) * 1_000 / total:.1f} frames and {2_000 * len(portions) / total:.1f}"
        f" syncs of ingest for 1,000; a start reads the audit once, {size:,} B or"
        f" {size / total:.0f} B a notification, and {at_start - size:,} B again for"
        f" {len(ends)} further pieces (at most {again:,} B); a poll with nothing new"
        f" {each_poll:,} B"
    )
    assert forgotten > total // 3


def test_a_backlog_older_than_the_log_goes_out_once(
    ingest: Ingest, start: Callable[[], Deliver], tmp_path: Path
) -> None:
    _lapse(ingest, start, tmp_path / "journal.jsonl", hosts=30, hours=9)


@pytest.mark.timelapse
def test_a_backlog_of_three_days_goes_out_once(
    ingest: Ingest, start: Callable[[], Deliver], tmp_path: Path
) -> None:
    _lapse(ingest, start, tmp_path / "journal.jsonl", hosts=60, hours=72)
