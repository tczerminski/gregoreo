"""Small logs with everything a log may hold, and every way to read one, for the tests of
what a log refuses (tests/test_log_refusals.py, tests/test_log_agreement.py) and of
what it never refuses (tests/test_sound_logs.py)."""

from collections.abc import Callable
from typing import NamedTuple

from gregoreo import ingest
from gregoreo.facts.domain import (
    DropReason,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.catalog import catalog_name, catalog_record_entries
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import FRAMING, base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests import medium_tools
from tests.log_tools import recovered
from tests.stores import compact_inline, copied, whole_records, with_log

LOG, OTHER = bytes(range(16)), bytes([7]) * 16
SIZE = 128
TTL = 6  # batches: the clock moves by one for each
NEVER = 10**6

type Sample = tuple[int, int, float]  # LSN, timestamp, value


class Clock:
    """The wall clock, set by the test."""

    def __init__(self, now: int) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def store_on(
    medium: Medium, clock: Clock, *, log_id: bytes = LOG, ttl: int = TTL
) -> TimeSeriesStore:
    """No checks: with nothing decided, the audit names few LSNs, so its own
    refusal (an audit leading the log) hides no other."""
    log = LogWriter(medium, SIZE, new_log_id=lambda: log_id)
    store = ingest.open_store_over(
        log, (), None, clock, retention=Retention(ttl_ms=ttl), scrapers=None
    )
    return with_log(store, log, medium)


def host(name: str) -> dict[str, str]:
    return {"__name__": "cpu", "host": name}


def write(store: TimeSeriesStore, clock: Clock, hosts: str, written: list[Sample]) -> None:
    """One batch, a sample of each host a millisecond after the last batch; `written`
    gets what the store acknowledged."""
    clock.now += 1
    batch = [(host(name), clock.now, clock.now + i / 4) for i, name in enumerate(hosts)]
    lsns = store.append_batch(batch).lsns
    assert len(lsns) == len(batch)
    for lsn, (_, timestamp, value) in zip(lsns, batch, strict=True):
        assert lsn is not None
        written.append((lsn, timestamp, value))


def starts_of(m: Medium) -> list[int]:
    return sorted({int(name[4:-4]) for name in m.names() if name.startswith("wal/")})


def newest(m: Medium) -> int:
    return starts_of(m)[-1]


def until_it_rolls(
    m: Medium, store: TimeSeriesStore, clock: Clock, written: list[Sample], hosts: str = "ab"
) -> None:
    active = newest(m)
    while newest(m) == active:
        write(store, clock, hosts, written)


class Aged(NamedTuple):
    """A log that lived: `aged`."""

    medium: MemoryMedium
    written: list[Sample]
    older: list[int]  # the closed segments but the newest; the first is a `.col`
    hot: int  # the newest closed one
    active: int
    catalog: str


def aged(log_id: bytes = LOG) -> Aged:
    """A series dropped and gone with its segment, so the catalog is a later
    generation; a compacted segment; then a definition and a drop in an older closed
    segment, both in the newest closed one, and a definition in the active one: all
    five appended to the catalog after its end. The active segment's last record is a
    sample alone, of which nothing else knows."""
    m, clock, written = MemoryMedium(), Clock(0), list[Sample]()
    with store_on(m, clock, log_id=log_id) as store:
        write(store, clock, "abc", written)
        store.drop_series({"host": "c"}, "")
        while catalog_name(0) in m.names():
            write(store, clock, "ab", written)
    with store_on(m, clock, log_id=log_id, ttl=NEVER) as store:
        until_it_rolls(m, store, clock, written)
        write(store, clock, "abd", written)
        store.drop_series({"host": "d"}, "")
        until_it_rolls(m, store, clock, written)
        assert compact_inline(store) == starts_of(m)[0]
        until_it_rolls(m, store, clock, written, "abe")
        write(store, clock, "f", written)
        store.drop_series({"host": "f"}, "")
        until_it_rolls(m, store, clock, written)
        write(store, clock, "g", written)
        write(store, clock, "a", written)
    *older, hot, active = starts_of(m)
    assert len(older) >= 3
    assert compacted_name(older[0]) in m.names()
    [catalog] = medium_tools.generations(m)
    assert catalog != catalog_name(0)
    return Aged(m, written, older, hot, active, catalog)


def rolling(log_id: bytes = LOG, *, first: bool = False) -> tuple[Aged, int]:
    """`aged` (or, `first`, a log's first segment), and then one roll more; the new
    segment's start. It holds no event, so its records are all the roll wrote."""
    m, clock, written = MemoryMedium(), Clock(0), list[Sample]()
    if not first:
        m, written, *_ = aged(log_id)
        clock.now = written[-1][1]
    with store_on(m, clock, log_id=log_id, ttl=NEVER) as store:
        until_it_rolls(m, store, clock, written)
    # Of a first segment nothing is older: its own start stands for both.
    *older, hot, active, unfinished = [0, 0, *starts_of(m)] if first else starts_of(m)
    [catalog] = medium_tools.generations(m)
    return Aged(m, written, older, hot, active, catalog), unfinished


def write_on(m: MemoryMedium) -> None:
    """`ingest` starts again and writes a fact: caught before the roll that may follow."""
    log = recovered(m, SIZE)
    log.append(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0))
    log.close()


def shorten(m: MemoryMedium, name: str, by: int) -> None:
    """The file without its last `by` records."""
    m.replace(name, m.content(name)[:-by], base_of(name))


def _records(m: Medium, name: str) -> list[tuple[int, int, bytes]]:
    """A file's records, on any medium."""
    file = m.open(name, base_of(name))
    try:
        return list(file.recover(strict=True))
    finally:
        file.close()


def without_record(m: Medium, catalog: str, at: int) -> None:
    """The catalog written again without its record number `at`."""
    kept = _records(m, catalog)
    del kept[at]
    m.delete(catalog)
    for _, rtype, payload in kept:
        medium_tools.append_record(m, catalog, rtype, payload)


def without_entry(m: Medium, catalog: str, lsn: int) -> None:
    """The catalog without its appended record for the event at `lsn`."""
    [at] = [
        i
        for i, (_, rtype, payload) in enumerate(_records(m, catalog))
        if rtype in (RecordType.DEFINITIONS, RecordType.CATALOG_DROPS)
        and lsn in {of for of, _ in catalog_record_entries(rtype, payload)}
    ]
    without_record(m, catalog, at)


def end_by_hand(m: MemoryMedium, name: str) -> int:
    lsn, _, payload = whole_records(m, name)[-1]
    return lsn + HEADER_SIZE + len(payload)


def lineage_by_hand(m: MemoryMedium, start: int) -> dict[int, SeriesDefined | SeriesDropped]:
    """The definitions and drops of a segment, by LSN, decoded from its records: not
    through anything that checks a log."""
    seg = segment_name(start)
    if seg in m.names():
        records = [r for r in m.content(seg) if isinstance(r, tuple)]
    else:
        records = list(compacted.expand(whole_records(m, compacted_name(start))))
    return {
        r.lsn: r.event
        for record in records
        if record[1] not in FRAMING
        for r in decode_record(*record)
        if isinstance(r.event, SeriesDefined | SeriesDropped)
    }


def cataloged(m: MemoryMedium) -> set[int]:
    """The LSNs the current catalog generation, the newest finished one, has entries for."""
    for name in reversed(medium_tools.generations(m)):
        whole = [r for r in m.content(name) if isinstance(r, tuple)]
        if any(rtype == RecordType.CATALOG_END for _, rtype, _ in whole):
            read = MemoryMedium()
            read.replace(name, whole)
            return set(medium_tools.catalog_entries(read, name))
    raise AssertionError("no finished catalog generation")


# --- every way a log is read ----------------------------------------------------------


def _start(m: Medium) -> None:
    log = LogWriter(m, SIZE)
    try:
        for _ in log.recover()[1]:
            pass
        log.finish_recovery()
    finally:
        log.close()


def _query(m: Medium) -> None:
    log = LogReader(m)
    try:
        for _ in log.recover()[1]:
            pass
    finally:
        log.close()


# `start`: the hot tail, under the lock. `query`: the same read beside a writer.
# `verify`: every segment.
READERS: dict[str, Callable[[Medium], object]] = {
    "start": _start,
    "query": _query,
    "verify": lambda m: verify_log(m, None),
}


def samples(m: MemoryMedium) -> list[Sample]:
    """Every sample a start of (a copy of) `m` keeps, read back whole."""
    log = recovered(copied(m), SIZE, full_read=True)
    try:
        return [
            (r.lsn, r.event.sample.timestamp, r.event.sample.value)
            for r in log.replay(0)
            if isinstance(r.event, SampleAppended)
        ]
    finally:
        log.close()


def retained(m: MemoryMedium, written: list[Sample]) -> list[Sample]:
    return [s for s in written if s[0] >= starts_of(m)[0]]
