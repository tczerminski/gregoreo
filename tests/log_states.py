"""The states of a `LogWriter`, for tests: a log taken into each of them, and tables of
what it answers and refuses there. tests/test_log_lifecycle.py holds it to them, and
says them in words."""

import itertools
from collections.abc import Callable, Iterator
from functools import cache
from typing import Any, NamedTuple

import pytest

from gregoreo.facts.domain import (
    DomainEvent,
    DropReason,
    Recorded,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import Audited
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.check_facts import AT, UP
from tests.log_tools import CPU, MEM, segment_records
from tests.medium_tools import PortSpy, files, segment_start, segments
from tests.stores import copied

LOG = bytes(range(16))
CLOSED = "the log is closed"
NOT_READ = "read every recovered event first"
NO_WRITE = "before writing to the log"
# True wherever it is refused: too early, a second time, or while the first one repairs.
NOT_FINISHED = "^finish recovery once, after every recovered event was read$"
WRITTEN = [(1 if t % 2 else 2, t, float(t)) for t in range(1, 6)]  # series ID, time, value


@cache
def written() -> MemoryMedium:
    """Five samples of two series in four segments, as a store wrote them. A test
    takes a copy."""
    medium = MemoryMedium()
    log = LogWriter(medium, 64, new_log_id=lambda: LOG)
    with TimeSeriesStore(log) as store:
        for series_id, t, value in WRITTEN:
            store.append(CPU if series_id == 1 else MEM, t, value)
    assert len(segments(medium)) == 4
    return medium


def starts() -> list[int]:
    return [segment_start(name) for name in segments(written())]


@cache
def built() -> compacted.Built:
    """The first segment's `.col`, as its builder makes it."""
    return compacted.build(LOG, 0, segment_records(copied(written()), 0))


def writer(medium: MemoryMedium | PortSpy) -> LogWriter:
    # One byte of events is a full segment: a `roll` is due after any write.
    return LogWriter(medium, 1, new_log_id=lambda: LOG)


# --- the tables -------------------------------------------------------------------


type Step = Callable[[LogWriter], object]


def nothing(_log: LogWriter) -> None:
    pass


class Write(NamedTuple):
    """A call that writes. `prepare` is what it needs done first, by a log that may
    write, so that nothing but the state refuses it; `keeps`: it changes no file."""

    name: str
    call: Step
    prepare: Step = nothing
    keeps: bool = False


DROP = SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0)


def _begun(log: LogWriter) -> None:
    log.begin_compaction(0)


def _col_written(log: LogWriter) -> None:
    _begun(log)
    log.write_compaction(built().records)


def _sealed(log: LogWriter) -> None:
    _col_written(log)
    log.seal_compaction()


def _fact() -> SegmentCompacted:
    size = sum(HEADER_SIZE + len(payload) for _, payload in built().records)
    return SegmentCompacted(0, starts()[1], built().physical_hash, size)


def _committed(log: LogWriter) -> None:
    _sealed(log)
    log.append(_fact())


def _forced(log: LogWriter) -> None:
    log.append(RetentionForced(0, starts()[1], "ttl", 0))
    log.audit([])


def _dropped(log: LogWriter) -> None:
    log.append(DROP)


def _drop_aged_out(log: LogWriter) -> None:
    """The drop's segment gone: its series can leave the catalog."""
    _dropped(log)
    log.audit([])
    assert log.roll(empty_snapshot)
    for closed in log.manifest():
        log.append(RetentionForced(closed.start, closed.end, "ttl", 0))
        log.audit([])
        log.delete_segment(closed.start)


def sample(t: int) -> Any:
    return LogWriter.encode([SampleAppended(SeriesId(1), Sample(t, float(t)))])


# One row for each way a write can be asked; the fact that needs a job, and the one
# that needs its segment listed, too: their own refusals come after the state's.
WRITES = [
    Write("append_encoded", lambda log: list(log.append_encoded([sample(9)]))),
    Write("append", lambda log: log.append(DROP)),
    Write("append_bundle", lambda log: log.append_bundle([(CheckDefined.of(UP, AT), ())], AT)),
    Write("append", lambda log: log.append(RetentionForced(0, starts()[1], "ttl", 0))),
    Write("append", lambda log: log.append(_fact()), _sealed),
    Write("audit", lambda log: log.audit([Audited(starts()[-1] + 1, DROP)]), _dropped),
    Write("audit", lambda log: log.audit([]), keeps=True),
    Write("roll", lambda log: log.roll(empty_snapshot), _dropped),
    Write("begin_compaction", _begun),
    Write("write_compaction", lambda log: log.write_compaction(built().records), _begun),
    Write("seal_compaction", lambda log: log.seal_compaction(), _col_written, keeps=True),
    Write("retire_segment", lambda log: log.retire_segment(0), _committed),
    Write("abort_compaction", lambda log: log.abort_compaction(), _begun),
    Write("delete_segment", lambda log: log.delete_segment(0), _forced),
    Write("compact_catalog", lambda log: log.compact_catalog(3), _drop_aged_out),
]
# Without what they need, too, where that is an answer of its own: `abort_compaction`
# with no job does nothing, and a batch of nothing writes nothing.
IDLE_WRITES = [
    Write("append_encoded", lambda log: list(log.append_encoded([])), keeps=True),
    Write("abort_compaction", lambda log: log.abort_compaction(), keeps=True),
]


def samples_of(events: Iterator[Recorded[DomainEvent]]) -> list[tuple[int, int, float]]:
    return [
        (r.event.series_id, r.event.sample.timestamp, r.event.sample.value)
        for r in events
        if isinstance(r.event, SampleAppended)
    ]


def _ends() -> list[int]:
    active = segment_name(starts()[-1])
    return [*starts()[1:], starts()[-1] + written().size(active)]


# What each read says of `written()`: from what was written there and the files' names
# and sizes, never from the log.
READS: dict[str, tuple[Callable[[LogWriter], object], Callable[[], object]]] = {
    "audited_to": (lambda log: log.audited_to(), lambda: -1),  # no check, no drop
    "read_audit": (lambda log: list(log.read_audit()), list),
    "segments": (
        lambda log: [(s.start, s.end, s.compacted) for s in log.segments()],
        lambda: [(s, e, False) for s, e in zip(starts(), _ends(), strict=True)],
    ),
    "manifest": (
        lambda log: [(e.start, e.end) for e in log.manifest()],
        lambda: list(itertools.pairwise(starts())),
    ),
    "end": (lambda log: log.end(), lambda: _ends()[-1]),
    "hot_tail_start": (lambda log: log.hot_tail_start(), lambda: starts()[-2]),
    "compactable": (lambda log: log.compactable(), lambda: 0),
    "size": (
        lambda log: log.size(),
        lambda: sum(written().size(name) for name in written().names() if name != AUDIT),
    ),
    "log_id": (lambda log: log.log_id, lambda: LOG),
    "next_series_id": (lambda log: log.next_series_id(), lambda: 3),
    "replay": (lambda log: samples_of(log.replay(0)), lambda: WRITTEN),
    "read_series": (
        lambda log: sorted(log.read_series({1, 2}, 0, 10), key=lambda row: row[1]),
        lambda: WRITTEN,
    ),
}
# What `recover` alone makes known.
KNOWN: dict[str, tuple[Callable[[LogWriter], object], Callable[[], object]]] = {
    "first_snapshot": (lambda log: log.first_snapshot().lsn, lambda: starts()[-2]),
    "replay_starts": (lambda log: log.replay_starts(), lambda: starts()[-2:]),
}
LIFECYCLE = {"recover", "finish_recovery", "close"}
FREE = {"encode", "check_fits", "fits"}  # static: no log, so no state


# --- how a state is reached ---------------------------------------------------------


class Driven:
    """A log taken through its lifecycle, the events of its last `recover` with it."""

    def __init__(self, prepare: Step = nothing) -> None:
        self.medium = copied(written())
        self.spy = PortSpy(self.medium)
        self.log = writer(self.spy)
        self._prepare = prepare
        self._events: Iterator[Recorded[DomainEvent]] = iter(())

    def recover(self) -> None:
        self._events = self.log.recover()[1]

    def one_event(self) -> None:
        next(self._events)

    def read(self) -> None:
        for _ in self._events:
            pass

    def finish(self) -> None:
        self.log.finish_recovery()

    def prepare(self) -> None:
        """What the call under test needs, once."""
        self._prepare(self.log)

    def close(self) -> None:
        self.log.close()

    def take(self, path: str) -> None:
        for step in path.split():
            getattr(self, step)()


# Every way into each state, and the way out of WRITABLE with a write under way: the
# state after counts, not what the log still holds of the state before.
WHOLE = "recover read finish prepare"
PATHS = {
    "NEW": [""],
    "READING": [
        "recover",
        "recover one_event",
        "recover recover",
        "recover read recover",
        f"{WHOLE} recover",
    ],
    "READ": ["recover read", f"{WHOLE} recover read"],
    "WRITABLE": [WHOLE, "recover read finish recover read finish prepare"],
    "CLOSED": [
        "close",
        "recover close",
        "recover read close",
        f"{WHOLE} close",
        f"{WHOLE} close close",
        f"{WHOLE} recover read close",
    ],
}


def reached(*states: str) -> list[Any]:
    return [
        pytest.param(state, path, id=f"{state}: {path}" if path else state)
        for state in states
        for path in PATHS[state]
    ]


def state_of(log: LogWriter) -> str:
    """The state, told by what it answers; asking changes nothing."""

    def refusal(ask: Callable[[], object]) -> str | None:
        try:
            ask()
        except RuntimeError as error:
            return str(error)
        return None

    if (known := refusal(log.first_snapshot)) is not None:
        return "CLOSED" if CLOSED in known else "NEW"
    if refusal(log.manifest) is not None:
        return "READING"
    # An audit of nothing writes nothing, yet it is a write.
    return "WRITABLE" if refusal(lambda: log.audit([])) is None else "READ"


def refused(driven: Driven, call: Step, says: str) -> None:
    """The call is refused, and neither the medium, nor its files, nor the state
    is another for it."""
    before, state, left = files(driven.medium), state_of(driven.log), list(driven.spy.left_open)
    with pytest.raises(RuntimeError, match=says) as raised:
        call(driven.log)
    assert (NO_WRITE in str(raised.value)) == (says == NO_WRITE)
    assert files(driven.medium) == before
    assert driven.spy.left_open == left
    assert state_of(driven.log) == state


# (state, what is done) -> the state after; None: refused, and nothing changes.
EDGES: dict[tuple[str, str], str | None] = {
    ("NEW", "recover"): "READING",
    ("NEW", "finish"): None,
    ("NEW", "close"): "CLOSED",
    ("READING", "recover"): "READING",
    ("READING", "read"): "READ",
    ("READING", "finish"): None,
    ("READING", "close"): "CLOSED",
    ("READ", "recover"): "READING",
    ("READ", "finish"): "WRITABLE",
    ("READ", "close"): "CLOSED",
    ("WRITABLE", "recover"): "READING",
    ("WRITABLE", "finish"): None,
    ("WRITABLE", "close"): "CLOSED",
    ("CLOSED", "recover"): None,
    ("CLOSED", "finish"): None,
    ("CLOSED", "close"): "CLOSED",
}


def taken(driven: Driven, was: str, step: str) -> str:
    """Take one edge, held to the table; the state after."""
    after = EDGES[was, step]
    if after is not None:
        driven.take(step)
        return after
    calls = len(driven.spy.calls)
    refused(
        driven,
        LogWriter.recover if step == "recover" else LogWriter.finish_recovery,
        CLOSED if was == "CLOSED" else NOT_FINISHED,
    )
    assert len(driven.spy.calls) == calls  # not even a file opened
    return was
