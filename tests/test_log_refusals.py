"""What a start, `query` and `verify` refuse: a log that lost acknowledged data beside
something that looks like a crash's leftovers.

Each refusal has its sound neighbour, what a crash does leave, in
tests/test_sound_logs.py; what all of them refuse alike, whatever the damage, is
tests/test_log_agreement.py's.
"""

import dataclasses
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path

import pytest

from gregoreo.facts.domain import Labels, SeriesDefined, SeriesDropped, SeriesId
from gregoreo.facts.domain.checks import MalformedState
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import catalog_name
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of, segment_name
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.catalog_writer import write_generation
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.log_tools import CPU, recovered, refused_as_found
from tests.medium_tools import PortSpy, files
from tests.small_logs import (
    NEVER,
    READERS,
    SIZE,
    Clock,
    Sample,
    aged,
    cataloged,
    end_by_hand,
    host,
    lineage_by_hand,
    newest,
    rolling,
    samples,
    shorten,
    starts_of,
    store_on,
    until_it_rolls,
    without_entry,
    write,
    write_on,
)
from tests.stores import copied, forge_snapshots, locked_reader


def _refused(reader: str, m: MemoryMedium, match: str) -> None:
    before = files(m)
    with pytest.raises(WALCorrupted, match=match):
        READERS[reader](m)
    assert files(m) == before


# --- records lost beside an unfinished segment ------------------------------------------


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("first", [False, True], ids=["aged", "first segment"])
@pytest.mark.parametrize("head", [0, 1, 2], ids=["empty", "header", "snapshot"])
def test_a_segment_that_ends_before_the_unfinished_one_after_it_is_refused(
    reader: str, head: int, *, first: bool
) -> None:
    # A roll begins where the last record ends, so what is not there was lost.
    log, unfinished = rolling(first=first)
    name, active = segment_name(unfinished), segment_name(log.active)
    begun = log.medium.content(name)[:head]
    events = len(log.medium.content(active)) - 3  # after its header, snapshot and end
    assert events > 0
    for lost in range(1, events + 1):
        for torn in ([], [TORN]):
            m = copied(log.medium)
            m.replace(name, [*begun, *torn], unfinished)
            shorten(m, active, lost)
            assert end_by_hand(m, active) < unfinished
            # A torn tail is not counted: here it is what is left of a lost record.
            m.replace(active, [*m.content(active), *torn], log.active)
            _refused(reader, m, rf"segment {log.active}\b")


@pytest.mark.parametrize("reader", READERS)
def test_a_segment_that_goes_on_past_the_unfinished_one_after_it_is_refused(reader: str) -> None:
    # No crash leaves it: a start deletes the unfinished one before it writes on. So
    # the file was put back, or the records are not this log's.
    log, unfinished = rolling()
    m = log.medium
    name = segment_name(unfinished)
    begun = m.content(name)[:1]
    m.delete(name)
    write_on(m)
    m.replace(name, begun, unfinished)
    assert end_by_hand(m, segment_name(log.active)) > unfinished
    _refused(reader, m, rf"segment {log.active}\b")


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("off", [-1, 1])
def test_an_unfinished_segment_a_byte_off_the_end_of_the_one_before_is_refused(
    reader: str, off: int
) -> None:
    # The end is held to exactly: no record is a byte long, but a name may be any.
    log, unfinished = rolling()
    m = log.medium
    m.delete(segment_name(unfinished))
    m.replace(segment_name(unfinished + off), [], unfinished + off)
    end = end_by_hand(m, segment_name(log.active))
    assert end == unfinished
    # Both ends of the hole: how much to look for in a copy.
    _refused(reader, m, rf"segment {log.active}\b.*\b{end}\b.*\b{unfinished + off}\b")


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
def test_a_segment_that_ends_too_early_is_refused_though_the_unfinished_one_goes(
    *, full_read: bool
) -> None:
    # What excuses a segment that goes on past the unfinished one, its file gone by the
    # end of the read, excuses no lost record: nobody writes a segment shorter. One read
    # is asked: `verify` would read again, and nothing is left then to tell the loss by.
    log, unfinished = rolling()
    m = log.medium
    shorten(m, segment_name(unfinished), 1)
    shorten(m, segment_name(log.active), 1)
    reader = LogReader(m, full_read=full_read)
    events = reader.recover()[1]
    m.delete(segment_name(unfinished))
    with pytest.raises(WALCorrupted, match=rf"segment {log.active}\b"):
        for _ in events:
            pass
    reader.close()


# --- the active segment's file gone under the lock --------------------------------------


def _opened(kind: str, root: Path) -> AbstractContextManager[MemoryMedium | DiskMedium]:
    return DiskMedium(root, base_of) if kind == "disk" else nullcontext(MemoryMedium())


@pytest.mark.parametrize("kind", ["memory", "disk"])
@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
@pytest.mark.parametrize("moment", ["opened", "read"])
@pytest.mark.parametrize("rolls", [0, 2])
def test_a_start_whose_active_segment_goes_while_it_reads_is_refused(
    tmp_path: Path, kind: str, moment: str, rolls: int, *, full_read: bool
) -> None:
    # It would append to a file without a name, lost with its handle.
    with _opened(kind, tmp_path) as medium:
        clock = Clock(0)
        with store_on(medium, clock) as store:
            for _ in range(rolls):
                until_it_rolls(medium, store, clock, [])
        active = newest(medium)

        def gone(read: str) -> None:
            if moment == "read" and read == segment_name(active):
                medium.delete(read)

        spy = PortSpy(medium, gone)
        log = LogWriter(spy, SIZE, new_reader=locked_reader(full_read=full_read))
        try:
            events = log.recover()[1]
            if moment == "opened":
                medium.delete(segment_name(active))
            sizes = {name: medium.size(name) for name in medium.names()}
            with pytest.raises(WALCorrupted, match=rf"segment {active}\b"):
                for _ in events:
                    pass
        finally:
            log.close()
        assert spy.changes == []
        assert segment_name(active) not in medium.names()
        assert {name: medium.size(name) for name in medium.names()}.items() <= sizes.items()


def test_a_start_whose_active_segment_goes_beside_an_unfinished_one_is_refused() -> None:
    # The unfinished one is set aside, so the one before it is what a start goes on in.
    log, unfinished = rolling()
    m = log.medium
    m.replace(segment_name(unfinished), [], unfinished)
    writer = LogWriter(m, SIZE)
    events = writer.recover()[1]
    m.delete(segment_name(log.active))
    before = files(m)
    with pytest.raises(WALCorrupted, match=rf"segment {log.active}\b"):
        for _ in events:
            pass
    writer.close()
    assert files(m) == before


def test_a_start_after_the_one_that_missed_its_active_segment_is_accepted() -> None:
    """A known limit, pinned so that closing it is a decision and not an accident.

    A refusal writes nothing, so it leaves no mark for the next start; and the segment
    before the lost one is then simply the newest, of a log that may well end there. So
    the loss is told once, and a second start goes on without the acknowledged samples.
    """
    m, clock, written = MemoryMedium(), Clock(0), list[Sample]()
    with store_on(m, clock) as store:
        write(store, clock, "ab", written)
        until_it_rolls(m, store, clock, written)
        until_it_rolls(m, store, clock, written)
        write(store, clock, "ab", written)
    active = newest(m)
    kept = [s for s in written if s[0] < active]
    assert len(kept) == len(written) - 2
    writer = LogWriter(m, SIZE)
    events = writer.recover()[1]
    m.delete(segment_name(active))
    before = files(m)
    with pytest.raises(WALCorrupted, match=rf"segment {active}\b.*gone"):
        for _ in events:
            pass
    writer.close()
    assert files(m) == before
    for reader in ("query", "verify", "start", "verify"):
        READERS[reader](m)
    assert samples(m) == kept


# --- a later catalog generation without a segment ---------------------------------------


# What is beside the later generation: the audit's header, the first generation, and the
# records of segment 0 that are there (None: no file). A segment without an audit is
# refused for that.
_BESIDE: dict[str, tuple[bool, bool, int | None]] = {
    "nothing": (False, False, None),
    "the first generation": (False, True, None),
    "an audit": (True, False, None),
    "an audit and the first generation": (True, True, None),
    "an empty segment 0": (True, True, 0),
    "the header of segment 0": (True, False, 1),
    "segment 0 without its snapshot's end": (True, True, 2),
}


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("beside", _BESIDE)
def test_a_later_generation_without_a_whole_segment_is_refused(reader: str, beside: str) -> None:
    # A creation writes generation 0. A later one is written by a log that has
    # segments, so they were lost; nothing in the catalog or the audit says so.
    audit, first, head = _BESIDE[beside]
    m = MemoryMedium()
    log = recovered(m)
    log_id = log.log_id
    log.close()
    write_generation(m, log_id, 1_000, 7, []).close()
    if not audit:
        m.delete(AUDIT)
    if not first:
        m.delete(catalog_name(0))
    if head is None:
        m.delete(segment_name(0))
    else:
        m.replace(segment_name(0), m.content(segment_name(0))[:head])
    _refused(reader, m, r"catalog generation 1000\b")


@pytest.mark.parametrize("reader", READERS)
@pytest.mark.parametrize("head", [None, 0, 1], ids=["no segment", "empty segment 0", "its header"])
@pytest.mark.parametrize("begun", [0, 1, 2], ids=["empty", "header", "cut before its end"])
def test_a_later_generation_never_finished_without_a_whole_segment_is_refused(
    reader: str, begun: int, head: int | None
) -> None:
    # The first generation is whole, so it is the current one; but a later one is only
    # begun by a log that has segments, and it is all that says they were lost.
    m = MemoryMedium()
    log = recovered(m)
    log_id = log.log_id
    log.close()
    defined = SeriesDefined(SeriesId(1), Labels.of(host("a")))
    write_generation(m, log_id, 1_000, 7, [(500, defined)]).close()
    later = m.content(catalog_name(1_000))
    assert [r[1] for r in later if isinstance(r, tuple)] == [
        RecordType.CATALOG_HEADER,
        RecordType.DEFINITIONS,
        RecordType.CATALOG_END,
    ]
    if head is None:
        m.delete(segment_name(0))
    else:
        m.replace(segment_name(0), m.content(segment_name(0))[:head])
    for torn in ([], [TORN]):
        m.replace(catalog_name(1_000), [*later[:begun], *torn])
        _refused(reader, m, r"catalog generation 1000\b")


@pytest.mark.parametrize("reader", READERS)
def test_the_least_later_generation_without_a_segment_is_refused(reader: str) -> None:
    # Any but 0: the name alone says that a creation did not write it.
    m = MemoryMedium()
    recovered(m).close()
    m.delete(segment_name(0))
    m.replace(catalog_name(1), [])
    _refused(reader, m, r"catalog generation 1\b")


# --- a closed segment's definition or drop that the catalog lacks -----------------------


@pytest.mark.parametrize("kind", [SeriesDefined, SeriesDropped], ids=["definition", "drop"])
@pytest.mark.parametrize(
    ("where", "readers"),
    [("older", ["verify"]), ("hot", list(READERS))],
    ids=["an older segment", "the newest closed one"],
)
def test_a_closed_segment_s_entry_that_the_catalog_lacks_is_refused(
    kind: type, where: str, readers: list[str]
) -> None:
    # A roll comes only after the catalog has what the segment holds, so only the
    # active one can hold more than the catalog. An older segment is read by
    # `verify`, and by the full read a start is held to.
    log = aged()
    starts = [log.hot] if where == "hot" else log.older
    lacking = [
        (start, lsn)
        for start in starts
        for lsn, event in lineage_by_hand(log.medium, start).items()
        # Before the current generation was written, its base holds it.
        if isinstance(event, kind) and lsn >= int(log.catalog.split(".")[1])
    ]
    assert lacking
    for start, lsn in lacking:
        m = copied(log.medium)
        without_entry(m, log.catalog, lsn)
        # That segment alone, and the entry: it is what to look for in a copy.
        match = rf"^segment {start}\b(?!.*segment \d).*catalog.*\b{lsn}\b"
        refused_as_found(m, match, full_read=True)
        for reader in readers:
            _refused(reader, m, match)


# --- an older segment's drop that the catalog lacks -------------------------------------


@pytest.mark.parametrize(("lost", "lowest"), [("c", 3), ("h", 8), ("ch", 3)])
def test_a_drop_of_an_older_segment_that_the_catalog_lacks_is_refused(
    lost: str, lowest: int
) -> None:
    # A start does not read that segment, so the series would be defined again, with no
    # newest time: its next sample a KeyError, at every start. But a snapshot has the
    # newest time of every series there is, one written once included.
    m, clock = MemoryMedium(), Clock(0)
    drops: dict[str, int] = {}
    with store_on(m, clock, ttl=NEVER) as store:
        write(store, clock, "abcdefgh", [])  # series 1 to 8
        # Few are left: a set of 1, 3 and 8 gives the 8 first, and the lowest is named.
        for name in "bdefgch":
            before = set(cataloged(m))
            store.drop_series({"host": name}, "")
            [drops[name]] = cataloged(m) - before
        while len(starts_of(m)) < 4 or starts_of(m)[-2] <= max(drops.values()):
            write(store, clock, "a", [])
    *_, hot, active = starts_of(m)
    for name in lost:
        without_entry(m, catalog_name(0), drops[name])
    before_start = files(m)
    match = rf"segment ({hot}|{active})\b.*\bseries {lowest}\b"
    with pytest.raises(MalformedState, match=match):
        TimeSeriesStore(LogWriter(m, SIZE), (), None, lambda: 0)
    with pytest.raises(WALCorrupted, match=match):
        store_on(m, clock)
    assert files(m) == before_start
    # It reads the segment itself, and names that one.
    holder = max(s for s in starts_of(m) if s <= min(drops[name] for name in lost))
    _refused("verify", m, rf"segment {holder}\b.*catalog")


def _forged(times: dict[SeriesId, int]) -> MemoryMedium:
    """A log of one series, 1, whose snapshots have these newest times instead."""
    m = MemoryMedium()
    log = LogWriter(m, 64)
    forge_snapshots(
        log, lambda taken: dataclasses.replace(taken, last_timestamps=times, newest_samples={})
    )
    with TimeSeriesStore(log) as store:
        for t in range(1, 9):
            store.append(CPU, t, 1.0)
    return m


@pytest.mark.parametrize(
    ("times", "says"),
    [
        # The replay saw samples of it before the snapshot, so its time is known all the
        # same: the snapshot is no less damaged.
        ({}, "last timestamps lack series 1,"),
        # Both halves at once: the time that is nobody's is told first.
        ({SeriesId(99): 1}, "last timestamps: .*undefined series 99"),
    ],
    ids=["lacks one", "lacks one and names another"],
)
def test_a_snapshot_with_other_series_than_the_log_is_refused(
    times: dict[SeriesId, int], says: str
) -> None:
    m = _forged(times)
    before = files(m)
    log = LogWriter(m, 64)
    with pytest.raises(MalformedState, match=says):
        TimeSeriesStore(log)
    assert files(m) == before
    log.close()
