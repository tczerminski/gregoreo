"""`LogReader`: a log read by a class that cannot write.

What it answers is held to what the scenario wrote, never to another class's
answer; what it touches is seen at the medium's port (`medium_tools.PortSpy`)
and in the bytes. Then the hand-over: the reader owns every file it opened
until `take_over` or `take_begun` gives them away, and whoever owns a file
closes it, whatever failed.

`LogWriter` is the writer here, composed over a reader: the last part holds
that what it opened is closed after a failure at any call of the port.
"""

import contextlib
import dataclasses
import hashlib
import itertools
import os
import shutil
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, nullcontext
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, override

import pytest

from gregoreo import ingest
from gregoreo.facts.domain import (
    DropReason,
    Labels,
    Recorded,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.events import DomainEvent
from gregoreo.facts.domain.series import Sample as SampleValue
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import (
    CatalogHeader,
    catalog_name,
    catalog_records,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import TORN, Medium, MemoryMedium, Torn
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from gregoreo.query.application.chart import LogRefused
from gregoreo.query.infrastructure.series_log import LogSeries
from gregoreo.verify import verify_log
from tests import medium_tools
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.medium_tools import PortSpy, files
from tests.stores import (
    compact_inline,
    copied,
    delete_oldest,
    forget,
    read_segment,
    with_log,
    writer_of,
)

if TYPE_CHECKING:
    from gregoreo.facts.infrastructure.log_reader import LogReader

SIZE = 256
LOG = bytes(range(16))
HOSTS = ({"__name__": "cpu", "host": "a"}, {"__name__": "cpu", "host": "b"})
MEDIA = ["memory", "disk"]

type Sample = tuple[int, int, int, float]  # LSN, series ID, timestamp, value


def _reader(medium: Medium, **options: bool) -> LogReader:
    from gregoreo.facts.infrastructure.log_reader import LogReader

    return LogReader(medium, **options)


def _open(kind: str, root: Path) -> AbstractContextManager[MemoryMedium | DiskMedium]:
    """A medium that lets itself be written: a reader is not held back by it."""
    return DiskMedium(root, base_of) if kind == "disk" else nullcontext(MemoryMedium())


def _held(medium: MemoryMedium | DiskMedium, root: Path) -> dict[str, Any]:
    """All the medium holds, byte for byte (record for record in memory)."""
    return files(medium) if isinstance(medium, MemoryMedium) else _tree(root)


def _tree(root: Path) -> dict[str, bytes | None]:
    return {
        str(path.relative_to(root)): path.read_bytes() if path.is_file() else None
        for path in root.rglob("*")
    }


def _samples(events: Iterator[Recorded[DomainEvent]] | list[Recorded[DomainEvent]]) -> list[Sample]:
    return [
        (r.lsn, r.event.series_id, r.event.sample.timestamp, r.event.sample.value)
        for r in events
        if isinstance(r.event, SampleAppended)
    ]


def _segment_starts(medium: Medium) -> list[int]:
    return sorted({int(name[4:-4]) for name in medium.names() if name.startswith("wal/")})


# --- the logs read ---------------------------------------------------------------


class Written(NamedTuple):
    """What a scenario did: the samples the store acknowledged, the segments it
    compacted, and how many bytes of a torn write follow the last record."""

    samples: list[Sample]
    compacted: set[int]
    torn: int


def _store(
    medium: Medium, clock: Callable[[], int], retention: Retention | None = None
) -> TimeSeriesStore:
    log = LogWriter(medium, SIZE, new_log_id=lambda: LOG)
    store = ingest.open_store_over(log, (), None, clock, retention=retention, scrapers=None)
    return with_log(store, log, medium)


def _batch(t: int) -> list[tuple[dict[str, str], int, float]]:
    return [(labels, t, t + i / 4) for i, labels in enumerate(HOSTS)]


def _write(medium: MemoryMedium | DiskMedium, case: str, root: Path) -> Written:
    samples: list[Sample] = []
    done: set[int] = set()

    def write(store: TimeSeriesStore, t: int) -> None:
        for i, lsn in enumerate(store.append_batch(_batch(t)).lsns):
            assert lsn is not None
            samples.append((lsn, i + 1, t, t + i / 4))

    with _store(medium, lambda: 1_000) as store:
        for t in range(1, 2 if case == "one segment" else 19):
            write(store, t)
        if case in ("compacted", "deleted"):
            for _ in range(2):
                start = compact_inline(store)
                assert start is not None
                done.add(start)
            write(store, 19)
        if case == "deleted":
            delete_oldest(writer_of(store))
            write(store, 20)
    if case != "torn":
        return Written(samples, done, 0)
    active = segment_name(_segment_starts(medium)[-1])
    if isinstance(medium, MemoryMedium):
        medium.tear(active)
    else:
        with (root / active).open("ab") as file:
            file.write(bytes(TORN.size))
    return Written(samples, done, TORN.size)


CASES = ["one segment", "rolled", "compacted", "deleted", "torn"]


def _handed_over(
    log: LogReader, *, torn: bool = False
) -> tuple[bytes, list[tuple[int, int, str, int | None, bool]]]:
    """The log's ID and its segments (start, end, name, newest sample, compacted),
    from what the reader leaves a writer; the files, the taker's to close, are closed.
    No segments if the active one is `torn`: its end waits for the cut."""
    found = log.take_over()
    try:
        segments = [] if torn else found.segments.infos()
        return found.log_id, [
            (s.start, s.end, s.name, s.newest_timestamp, s.compacted) for s in segments
        ]
    finally:
        for file in (found.segments, found.catalog, found.audit):
            file.close()


def _newest(samples: list[Sample]) -> int | None:
    return max((t for _, _, t, _ in samples), default=None)


@pytest.mark.parametrize("locked", [False, True], ids=["beside a writer", "locked"])
@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("kind", MEDIA)
def test_a_reader_answers_what_was_written_and_changes_nothing(
    tmp_path: Path, kind: str, case: str, *, full_read: bool, locked: bool
) -> None:
    with _open(kind, tmp_path) as medium:
        written = _write(medium, case, tmp_path)
        before = _held(medium, tmp_path)
        starts = _segment_starts(medium)
        assert (len(starts) > 4) == (case != "one segment")
        assert (starts[0] > 0) == (case == "deleted")
        spy = PortSpy(medium)
        log = _reader(spy, full_read=full_read, locked=locked)

        snapshot, events = log.recover()
        replayed = starts if full_read else starts[-2:]
        assert log.replay_starts() == replayed

        def before_lsn(lsn: int) -> dict[int, int]:
            """Each series' newest sample time below `lsn`."""
            return {sid: t for at, sid, t, _ in written.samples if at < lsn}

        assert (snapshot.lsn, snapshot.last_timestamps) == (starts[-1], before_lsn(starts[-1]))
        first = log.first_snapshot()
        assert (first.lsn, first.last_timestamps) == (replayed[0], before_lsn(replayed[0]))

        read = list(events)
        assert _samples(read) == [s for s in written.samples if s[0] >= replayed[0]]
        defined = [r.event for r in read if isinstance(r.event, SeriesDefined)]
        assert [(d.series_id, d.labels) for d in defined] == [
            (i, Labels.of(labels)) for i, labels in enumerate(HOSTS, 1)
        ]
        entries = [e for _, e in log.catalog_entries()]
        assert entries == defined

        def inside(start: int, end: int) -> list[Sample]:
            return [s for s in written.samples if start <= s[0] < end]

        name = {s: compacted_name(s) if s in written.compacted else segment_name(s) for s in starts}
        end = starts[-1] + medium.size(name[starts[-1]]) - written.torn
        closed = list(itertools.pairwise(starts))
        assert log.replayed_to() == end
        assert log.gone() == {}
        assert [
            (e.start, e.end, e.newest_timestamp, e.compacted, e.size) for e in log.manifest()
        ] == [
            (s, e, _newest(inside(s, e)), s in written.compacted, medium.size(name[s]))
            for s, e in closed
        ]
        for start, stop in [*closed, (starts[-1], end)]:
            head = log.snapshot_of(start)
            assert (head.lsn, head.last_timestamps) == (start, before_lsn(start))
            assert list(log.segment_series(start, [2, 1], 0, 100)) == [
                (sid, t, v) for sid in (1, 2) for _, s, t, v in inside(start, stop) if s == sid
            ]
        assert _handed_over(log, torn=bool(written.torn)) == (
            LOG,
            [
                (s, e, name[s], _newest(inside(s, e)), s in written.compacted)
                for s, e in [*closed, (starts[-1], end)]
                if not written.torn
            ],
        )
        assert spy.changes == []
        assert spy.left_open == []
        assert _held(medium, tmp_path) == before


# --- nothing changes, and every file is closed, whatever is read -----------------


MODES = [
    {"full_read": full_read, "locked": locked}
    for full_read in (False, True)
    for locked in (False, True)
]


def _outcome(medium: Medium, **options: bool) -> tuple[Exception | None, list[Sample]]:
    """One whole read: its refusal, or None and the samples. At the port no call
    that changes a file, and every file closed once the reader is."""
    spy = PortSpy(medium)
    log = _reader(spy, **options)
    refusal: Exception | None = None
    samples: list[Sample] = []
    try:
        samples = _samples(log.recover()[1])
    except (WALCorrupted, LogNotCreated) as error:
        refusal = error
    log.close()
    log.close()  # twice is harmless
    assert spy.changes == [], options
    assert spy.left_open == [], (options, refusal)
    return refusal, samples


def _create(medium: Medium) -> None:
    log = LogWriter(medium, SIZE, new_log_id=lambda: LOG)
    try:
        for _ in log.recover()[1]:
            pass
        log.finish_recovery()
    finally:
        log.close()


def test_a_log_half_created_in_memory_is_no_log_and_is_left_as_found() -> None:
    said: set[str] = set()

    def check(medium: MemoryMedium) -> None:
        before = files(medium)
        for options in MODES:
            refusal, samples = _outcome(medium, **options)
            assert samples == []
            assert refusal is None or isinstance(refusal, LogNotCreated)
            said.add(str(refusal))
        assert files(medium) == before

    assert for_each_failure(_create, check, deletes=True) > 4
    assert said == {
        "the log is not created yet: no complete catalog generation",
        "the log is not created yet: no segment",
        "the log is not created yet: segment 0 has no complete snapshot, "
        "and nothing was ever acknowledged in it",
        "None",  # created: the last write of a creation is its snapshot's end
    }


def test_a_log_half_created_on_disk_is_no_log_and_is_left_as_found() -> None:
    def create(ops: CachingOps) -> None:
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            _create(medium)

    def check(root: Path) -> None:
        for read_only in (False, True):
            with DiskMedium(root, base_of, read_only=read_only) as medium:
                before = _tree(root)
                for options in MODES:
                    refusal, samples = _outcome(medium, **options)
                    assert samples == []
                    assert refusal is None or isinstance(refusal, LogNotCreated)
                assert _tree(root) == before

    assert for_each_syscall_failure(create, check) > 15


class History:
    """A store's whole life, small enough for a crash at each of its writes: rolls,
    compactions, a series dropped, segments deleted past the TTL and a new
    catalog generation without the dropped series."""

    def __init__(self) -> None:
        self.acknowledged: list[Sample] = []

    def __call__(self, medium: MemoryMedium) -> None:
        self.acknowledged.clear()
        now = 0
        with _store(medium, lambda: now, retention=Retention(ttl_ms=12)) as store:
            for t in range(1, 41):
                now = t
                hosts = _batch(t) if t < 4 else _batch(t)[:1]  # "b" falls silent
                for i, lsn in enumerate(store.append_batch(hosts).lsns):
                    assert lsn is not None
                    self.acknowledged.append((lsn, i + 1, t, t + i / 4))
                if t % 4 == 0:
                    compact_inline(store)


def _crash_states() -> list[MemoryMedium]:
    """The history cut at each of its writes, clean and torn, then whole."""
    states: list[MemoryMedium] = []
    for_each_failure(History(), states.append, deletes=True)
    return states


def test_the_history_reaches_every_state_a_reader_may_find() -> None:
    # What the sweeps below rest on: without these, they would prove less.
    names = [m.names() for m in _crash_states()]
    both = [
        {n[:-4] for n in found if n.endswith(".seg")}
        & {n[:-4] for n in found if n.endswith(".col")}
        for found in names
    ]
    assert any(both)
    assert any(sum(n.endswith(".catalog") for n in found) > 1 for found in names)
    assert catalog_name(0) not in names[-1]
    assert segment_name(0) not in names[-1]
    assert any(n.endswith(".col") for n in names[-1])


def test_a_reader_changes_nothing_after_a_crash_at_any_write() -> None:
    history = History()

    def check(medium: MemoryMedium) -> None:
        before = files(medium)
        starts = _segment_starts(medium)
        for options in MODES:
            refusal, samples = _outcome(medium, **options)
            if isinstance(refusal, LogNotCreated):
                assert history.acknowledged == []
                continue
            assert refusal is None, (options, refusal)
            first = starts[0] if options["full_read"] else starts[-1]
            # At most the write the crash hit, durable and not acknowledged, is more.
            known = [s for s in history.acknowledged if s[0] >= first]
            assert [s for s in samples if s[0] >= first][: len(known)] == known
        assert files(medium) == before

    assert for_each_failure(history, check, deletes=True) > 100


def _damaged(medium: MemoryMedium) -> Iterator[tuple[str, MemoryMedium]]:
    """Each file of the log damaged at each of its records: the record's bytes
    wrong, the file cut there or a byte earlier in the record's content, the
    content's last byte another (both under a right CRC); and each file gone, or
    holding another's records."""
    for name in medium.names():
        records = medium.content(name)
        for i, record in enumerate(records):
            assert not isinstance(record, Torn)
            lsn, rtype, payload = record
            wrong = Torn(HEADER_SIZE + len(payload))
            other = (lsn, rtype, payload[:-1] + bytes([payload[-1] ^ 1]) if payload else b"")
            short = (lsn, rtype, payload[:-1])
            for how, left in {
                "wrong": [*records[:i], wrong, *records[i + 1 :]],
                "cut": records[:i],
                "other": [*records[:i], other, *records[i + 1 :]],
                "short": [*records[:i], short],
            }.items():
                m = copied(medium)
                m.replace(name, left, base_of(name))
                yield f"{name} {how} at {i}", m
        m = copied(medium)
        m.delete(name)
        yield f"{name} gone", m
        m = copied(medium)
        another = next(n for n in medium.names() if n != name)
        m.replace(name, medium.content(another), base_of(name))
        yield f"{name} holding {another}", m


def test_a_reader_that_refuses_a_damaged_log_leaves_it_and_closes_every_file(
    tmp_path: Path,
) -> None:
    whole = MemoryMedium()
    _write(whole, "deleted", tmp_path)
    refusals: dict[str, set[str]] = {}
    for what, medium in _damaged(whole):
        before = files(medium)
        for options in MODES:
            refusal, _ = _outcome(medium, **options)
            if refusal is not None:
                kind = "catalog" if what.startswith("series.") else what[:4]
                refusals.setdefault(kind, set()).add(type(refusal).__name__)
        assert files(medium) == before, what
    # The catalog, the audit and the segments: each has refused.
    assert refusals == {
        "catalog": {"WALCorrupted"},
        "audi": {"WALCorrupted"},
        "wal/": {"WALCorrupted"},
    }


def test_a_reader_leaves_a_damaged_log_on_disk_as_it_found_it(tmp_path: Path) -> None:
    # The same through real files, by bytes: a medium that may write, so nothing
    # but the reader keeps them as they are.
    whole = tmp_path / "whole"
    whole.mkdir()
    with DiskMedium(whole, base_of) as medium:
        _write(medium, "deleted", whole)
        names = medium.names()
    refused = 0
    for i, name in enumerate(names):
        data = (whole / name).read_bytes()
        flipped = bytearray(data)
        flipped[len(data) // 2] ^= 0xFF
        for how, left in {"flip": bytes(flipped), "cut": data[:-1], "gone": None}.items():
            root = tmp_path / f"{i}-{how}"
            shutil.copytree(whole, root)
            (root / name).unlink()
            if left is not None:
                (root / name).write_bytes(left)
            with DiskMedium(root, base_of) as medium:
                before = _tree(root)
                for options in MODES:
                    refused += isinstance(_outcome(medium, **options)[0], WALCorrupted)
                assert _tree(root) == before, (name, how)
    assert refused > len(names)


def _each_failure(
    prepare: Callable[[], MemoryMedium],
    act: Callable[[PortSpy, Callable[[], None]], Callable[[], None]],
) -> int:
    """Fail call 1, 2, 3, ... of what `act` does until it ends with none failed, on a
    fresh medium each time; after each, what it built is closed, and then no
    file is open. How many calls had their failure.

    `act(spy, arm)` calls `arm()` where the failures begin, swallows the one
    that comes, and gives the close of what it built."""

    def closed_after(n: int) -> bool:
        """Whether call `n` was reached, once everything is closed."""
        spy = PortSpy(prepare())
        close = act(spy, lambda: spy.fail_at(n))
        reached = not spy.failure_pending
        spy.fail_at(0)  # the close itself is not failed
        close()
        assert spy.left_open == [], f"call {n} failed" if reached else "nothing failed"
        return reached

    return next(n - 1 for n in itertools.count(1) if not closed_after(n))


@pytest.mark.parametrize("options", MODES, ids=str)
def test_a_reader_closes_every_file_after_a_failure_at_any_call(options: dict[str, bool]) -> None:
    states = _crash_states()

    def act(spy: PortSpy, arm: Callable[[], None]) -> Callable[[], None]:
        log = _reader(spy, **options)
        arm()
        with contextlib.suppress(OSError, LogNotCreated):
            for _ in log.recover()[1]:
                pass
        assert spy.changes == []
        return log.close

    failed = [_each_failure(partial(copied, m), act) for m in states]
    assert max(failed) >= 15


# --- the hand-over -----------------------------------------------------------------


def _rolled(tmp_path: Path, case: str = "deleted") -> MemoryMedium:
    medium = MemoryMedium()
    _write(medium, case, tmp_path)
    return medium


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
def test_take_over_is_refused_until_every_event_was_read_and_a_second_time(
    tmp_path: Path, *, full_read: bool
) -> None:
    log = _reader(_rolled(tmp_path), full_read=full_read, locked=True)
    with pytest.raises(RuntimeError):
        log.take_over()
    events = log.recover()[1]
    with pytest.raises(RuntimeError):
        log.take_over()
    next(events)
    with pytest.raises(RuntimeError):
        log.take_over()
    assert _samples(events)  # refused, and the read goes on
    found = log.take_over()
    from gregoreo.facts.infrastructure.log_reader import LogReader

    assert type(found) is LogReader.Found
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(found, dataclasses.fields(found)[0].name, None)
    with pytest.raises(RuntimeError):
        log.take_over()


def test_a_refused_log_is_not_taken_over(tmp_path: Path) -> None:
    log = _reader(_with_a_damaged_end(_rolled(tmp_path)), locked=True)
    with pytest.raises(WALCorrupted):
        for _ in log.recover()[1]:
            pass
    with pytest.raises(RuntimeError):
        log.take_over()
    with pytest.raises(RuntimeError):
        log.take_begun()
    log.close()


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
def test_the_taker_closes_what_the_reader_opened(tmp_path: Path, *, full_read: bool) -> None:
    medium = _rolled(tmp_path)
    spy = PortSpy(medium)
    log = _reader(spy, full_read=full_read, locked=True)
    for _ in log.recover()[1]:
        pass
    # One handle for each file of the log: what is taken over, and no more.
    assert sorted(spy.left_open) == medium.names()
    log.take_over()
    log.close()
    assert sorted(spy.left_open) == medium.names()


def _not_created(_medium: MemoryMedium) -> MemoryMedium:
    return _begun_states()["no snapshot"]


def _read_whole(log: LogReader) -> None:
    for _ in log.recover()[1]:
        pass


def _read_refused(log: LogReader) -> None:
    with pytest.raises((WALCorrupted, LogNotCreated)):
        _read_whole(log)


def _read_half_way(log: LogReader) -> None:
    next(log.recover()[1])


def _read_and_closed(log: LogReader) -> None:
    _read_whole(log)
    log.close()


def _read_and_taken(log: LogReader) -> None:
    _read_whole(log)
    found = log.take_over()
    found.segments.close()
    found.catalog.close()
    found.audit.close()


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
@pytest.mark.parametrize(
    ("prepare", "read"),
    [
        (copied, _read_whole),
        (lambda m: _with_a_damaged_end(m), _read_refused),
        (_not_created, _read_refused),
        (copied, _read_half_way),
        (copied, _read_and_taken),
        (copied, _read_and_closed),
    ],
    ids=["whole", "damaged", "not created", "half way", "taken over", "closed"],
)
def test_a_reader_reads_once_whatever_became_of_it(
    tmp_path: Path,
    prepare: Callable[[MemoryMedium], MemoryMedium],
    read: Callable[[LogReader], None],
    *,
    full_read: bool,
) -> None:
    # A second read would open every file again over the handles of the first,
    # which nobody could close any more, and answer from the first meanwhile.
    spy = PortSpy(prepare(_rolled(tmp_path)))
    log = _reader(spy, full_read=full_read, locked=True)
    read(log)
    held = list(spy.left_open)
    spy.listed = None
    with pytest.raises(RuntimeError, match="needs a new reader"):
        log.recover()
    assert spy.listed is None  # refused before it looked
    assert spy.left_open == held
    log.close()
    assert spy.left_open == []


def test_a_read_goes_on_after_a_second_one_was_refused(tmp_path: Path) -> None:
    medium = _rolled(tmp_path)
    _, expected = _outcome(medium, full_read=True)
    log = _reader(medium, full_read=True)
    events = log.recover()[1]
    read = [next(events)]
    with pytest.raises(RuntimeError, match="needs a new reader"):
        log.recover()
    read += events
    assert _samples(read) == expected
    assert log.replayed_to() > expected[-1][0]
    log.close()


# The files are closed: a taker's first read would find that out instead.


def test_a_closed_reader_does_not_hand_over_the_log(tmp_path: Path) -> None:
    log = _reader(_rolled(tmp_path), locked=True)
    _read_and_closed(log)
    with pytest.raises(RuntimeError):
        log.take_over()


def test_a_closed_reader_does_not_hand_over_a_log_begun() -> None:
    log = _reader(_begun_states()["no snapshot"], locked=True)
    _read_refused(log)
    log.close()
    with pytest.raises(RuntimeError):
        log.take_begun()


def _begun_states() -> dict[str, MemoryMedium]:
    """A creation cut short, by what it left."""
    whole = MemoryMedium()
    _create(whole)
    catalog = whole.content(catalog_name(0))
    head = whole.content(segment_name(0))
    partial = MemoryMedium()
    partial.replace(catalog_name(0), catalog[:1])
    no_audit = MemoryMedium()
    no_audit.replace(catalog_name(0), catalog)
    no_segment = copied(whole)
    no_segment.delete(segment_name(0))
    no_snapshot = copied(whole)
    no_snapshot.replace(segment_name(0), head[:1])
    return {
        "nothing": MemoryMedium(),
        "partial catalog": partial,
        "no audit": no_audit,
        "no segment": no_segment,
        "no snapshot": no_snapshot,
    }


# What is taken open, for the creation to go on writing: a whole first
# generation, and the audit if it is there. A partial generation is only a name
# to delete, as a segment without its snapshot is.
_TAKEN = {
    "nothing": [],
    "partial catalog": [],
    "no audit": [catalog_name(0)],
    "no segment": [AUDIT, catalog_name(0)],
    "no snapshot": [AUDIT, catalog_name(0)],
}


@pytest.mark.parametrize("state", list(_TAKEN))
@pytest.mark.parametrize("locked", [False, True], ids=["beside a writer", "locked"])
def test_what_a_creation_left_is_taken_once_after_its_refusal(state: str, *, locked: bool) -> None:
    from gregoreo.facts.infrastructure.log_reader import LogReader

    medium = _begun_states()[state]
    before = files(medium)
    spy = PortSpy(medium)
    log = _reader(spy, locked=locked)
    with pytest.raises(RuntimeError):
        log.take_begun()
    with pytest.raises(LogNotCreated):
        log.recover()
    with pytest.raises(RuntimeError):
        log.take_over()
    begun = log.take_begun()
    assert type(begun) is LogReader.Begun
    with pytest.raises(RuntimeError):
        log.take_begun()
    log.close()
    assert sorted(spy.left_open) == _TAKEN[state]
    assert spy.changes == []
    assert files(medium) == before


def test_a_log_that_is_there_was_not_begun(tmp_path: Path) -> None:
    log = _reader(_rolled(tmp_path), locked=True)
    events = log.recover()[1]
    with pytest.raises(RuntimeError):
        log.take_begun()
    for _ in events:
        pass
    with pytest.raises(RuntimeError):
        log.take_begun()
    log.close()


@pytest.mark.parametrize("state", list(_TAKEN))
def test_a_start_creates_the_log_whatever_a_creation_left(state: str) -> None:
    # The files a creation makes, in its order, and nothing left of the one before.
    medium = _begun_states()[state]
    with _store(medium, lambda: 1_000) as store:
        store.append_batch(_batch(1))
    assert medium.names() == [AUDIT, catalog_name(0), segment_name(0)]
    refusal, samples = _outcome(medium, full_read=True)
    assert refusal is None
    assert [s[1:] for s in samples] == [(1, 1, 1.0), (2, 1, 1.25)]


# --- a catalog that is not what a creation leaves ----------------------------------------


@pytest.mark.parametrize("beside", [[], [0]], ids=["alone", "beside the first"])
def test_a_later_generation_never_finished_is_no_creation_cut_short(beside: list[int]) -> None:
    # A creation writes generation 0. A later one follows a whole one, so
    # without it the catalog was lost: nothing is created over what is left.
    medium = MemoryMedium()
    for lsn in [*beside, 1_000]:
        medium.replace(catalog_name(lsn), [TORN])
    before = files(medium)
    refusal, _ = _outcome(medium, locked=True)
    assert "no complete catalog generation" in str(refusal)
    assert not isinstance(refusal, LogNotCreated)
    with pytest.raises(WALCorrupted):
        _recovered(medium)
    assert files(medium) == before


@pytest.mark.parametrize("lsn", [0, 1_000_000], ids=["older", "newer, never finished"])
def test_a_stale_generation_of_another_log_is_refused(tmp_path: Path, lsn: int) -> None:
    # Stale ones are deleted, if they are this log's.
    medium = _dropped_and_gone(tmp_path)
    log = _recovered(medium)
    log.audit([])
    _generation(log, medium)
    log.close()
    assert catalog_name(0) not in medium.names()
    other = MemoryMedium()
    LogWriter(other, SIZE, new_log_id=lambda: bytes([9]) * 16).recover()
    medium.replace(catalog_name(lsn), other.content(catalog_name(0))[:1])
    before = files(medium)
    with pytest.raises(WALCorrupted, match=f"catalog generation {lsn} belongs to another log"):
        _recovered(medium)
    assert files(medium) == before


def test_the_leftovers_of_crashes_are_read_once_and_the_segment_deleted_first(
    tmp_path: Path,
) -> None:
    # A roll, a catalog generation and a compaction, all unfinished. The tails
    # are cut first; then the segment goes before the other stale files, and the
    # `.col` last.
    medium = _rolled(tmp_path, "rolled")
    log = _recovered(medium)
    log.begin_compaction(0)
    log.close()
    active = _segment_starts(medium)[-1]
    unfinished = active + medium.size(segment_name(active))
    medium.replace(segment_name(unfinished), [TORN], unfinished)
    medium.replace(catalog_name(1_000_000), [TORN])
    reads = medium_tools.ReadSpy(copied(medium))
    _recovered(reads).close()
    assert reads.reads[catalog_name(1_000_000)] == 1
    spy = PortSpy(medium)
    _recovered(spy).close()
    assert [c for c in spy.changes if c.startswith(("cut_tail ", "delete "))] == [
        f"cut_tail {catalog_name(0)}",
        f"cut_tail {segment_name(active)}",
        f"cut_tail {AUDIT}",
        f"delete {segment_name(unfinished)}",
        f"delete {catalog_name(1_000_000)}",
        f"delete {compacted_name(0)}",
    ]


def _left_to_repair(tmp_path: Path) -> MemoryMedium:
    """A log with every repair to make: a `.col` of no fact, a drop the catalog lacks."""
    medium = _rolled(tmp_path, "rolled")
    log = _recovered(medium)
    log.append(SeriesDropped((SeriesId(2),), DropReason.TTL, "", 0))
    log.begin_compaction(0)
    log.close()
    medium.replace(catalog_name(0), medium.content(catalog_name(0))[:-1])
    return medium


def test_what_the_catalog_lacks_is_appended_after_the_leftovers_are_gone(tmp_path: Path) -> None:
    # The repair last: a start that dies in the middle of it leaves a catalog
    # behind the log, and nothing else for the next one to do.
    medium = _left_to_repair(tmp_path)
    lacking = len(medium.content(catalog_name(0)))
    active = _segment_starts(medium)[-1]
    spy = PortSpy(medium)
    log = _recovered(spy)
    assert [c for c in spy.changes if not c.startswith("recover ")] == [
        f"cut_tail {catalog_name(0)}",
        f"cut_tail {segment_name(active)}",
        f"cut_tail {AUDIT}",
        f"delete {compacted_name(0)}",
        f"append {catalog_name(0)}",
    ]
    assert len(medium.content(catalog_name(0))) == lacking + 1
    log.close()


@pytest.mark.parametrize("call", range(1, 6))
def test_a_log_whose_repairs_failed_takes_no_write(tmp_path: Path, call: int) -> None:
    # Cut short, the repairs leave a catalog that lacks a drop, or a tail not cut:
    # a write would go after it. The next start makes them again.
    medium = _left_to_repair(tmp_path)
    spy = PortSpy(medium)
    log = LogWriter(spy, 1, new_log_id=lambda: LOG)
    for _ in log.recover()[1]:
        pass
    spy.fail_at(call)
    with pytest.raises(OSError, match="injected"):
        log.finish_recovery()
    before = files(medium)
    with pytest.raises(RuntimeError, match="before writing to the log"):
        log.append(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0))
    assert files(medium) == before
    log.close()
    _recovered(medium).close()


def test_a_later_whole_generation_without_a_segment_begins_a_log_that_goes_on_from_it() -> None:
    # Odd, and what happens today. No crash of a creation leaves a later
    # generation, so this log had segments and lost them; yet with no series in
    # it and no audit entry nothing says so, and a log is created from LSN 0
    # beside a catalog named later. One never finished is refused (above).
    medium = _begun_states()["no segment"]
    header = encode_catalog_header(CatalogHeader(LOG, 7))
    end = encode_catalog_end(0, hashlib.sha256().digest())
    medium.replace(
        catalog_name(1_000),
        [
            (0, RecordType.CATALOG_HEADER, header),
            (HEADER_SIZE + len(header), RecordType.CATALOG_END, end),
        ],
    )
    reader = _reader(medium, locked=True)
    with pytest.raises(LogNotCreated, match="no segment"):
        reader.recover()
    begun = reader.take_begun()
    assert (begun.generation, begun.stale) == ((1_000, 7), (catalog_name(0),))
    for file in (begun.catalog, begun.audit):
        assert file is not None
        file.close()
    log = _recovered(medium)
    assert log.next_series_id() == 7  # no ID the lost series had is given again
    assert medium.names() == [AUDIT, catalog_name(1_000), segment_name(0)]
    log.close()


@pytest.mark.parametrize("start", [0, 1_000])
def test_an_only_segment_never_begun_is_refused_unless_it_is_a_creation_s(start: int) -> None:
    # Segment 0 with a series cataloged, or a later segment: a log that lost
    # its segments. The audit has no entry to say so.
    medium = _begun_states()["no snapshot"]
    if start:
        medium.delete(segment_name(0))
        medium.replace(segment_name(start), [TORN], start)
    else:
        defined = SeriesDefined(SeriesId(1), Labels.of({"__name__": "up"}))
        file = medium.open(catalog_name(0))
        list(file.recover())
        for rtype, payload in catalog_records([(500, defined)]):
            file.append(rtype, payload)
        file.close()
    before = files(medium)
    match = f"the only segment, {start}, has no complete snapshot"
    with pytest.raises(WALCorrupted, match=match):
        _recovered(medium)
    assert files(medium) == before


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
def test_a_definition_cataloged_where_the_first_replayed_segment_starts_is_never_given(
    tmp_path: Path, *, full_read: bool
) -> None:
    # The segment's header is at that LSN, no event. Nor is the definition of a
    # segment before it, whose definitions come first: whoever reads gets no
    # event of it before the refusal.
    medium = _rolled(tmp_path)
    starts = _segment_starts(medium)
    first = starts[0] if full_read else starts[-2]
    defined = SeriesDefined(SeriesId(9), Labels.of({"__name__": "up"}))
    [(rtype, payload)] = catalog_records([(first, defined)])
    medium_tools.append_record(medium, catalog_name(0), rtype, payload)
    log = _reader(medium, full_read=full_read)
    given: list[Recorded[DomainEvent]] = []

    def read() -> None:
        for event in log.recover()[1]:
            given.append(event)  # noqa: PERF402 (one by one: what came before the refusal)

    match = rf"^segment {first}: catalog holds definitions the log doesn't \(LSN {first}\)$"
    with pytest.raises(WALCorrupted, match=match):
        read()
    assert defined not in [r.event for r in given]
    log.close()


def test_a_log_without_its_segments_is_refused_by_its_first_definition(tmp_path: Path) -> None:
    medium = _rolled(tmp_path, "rolled")
    first = min(medium_tools.catalog_entries(medium, catalog_name(0)))
    for name in [n for n in medium.names() if n.endswith(".seg")]:
        medium.delete(name)
    refusal, _ = _outcome(medium, locked=True)
    assert str(refusal) == f"catalog holds definitions the log doesn't (LSN {first})"


def test_a_snapshot_damaged_since_the_read_is_refused_by_its_segment_s_name(tmp_path: Path) -> None:
    medium = _rolled(tmp_path, "rolled")
    log = _reader(medium, full_read=True)
    list(log.recover()[1])
    start = _segment_starts(medium)[-2]
    assert log.snapshot_of(start).lsn == start
    # Its bytes no longer decode: they say what is wrong, not where.
    whole = [
        (lsn, rtype, payload[:-1] if rtype == RecordType.SNAPSHOT else payload)
        for lsn, rtype, payload in read_segment(medium, start)
    ]
    medium.replace(segment_name(start), whole, start)
    with pytest.raises(WALCorrupted, match=f"^segment {start}: "):
        log.snapshot_of(start)
    log.close()


def test_what_a_reader_answers_is_the_caller_s_to_change(tmp_path: Path) -> None:
    log = _reader(_rolled(tmp_path), full_read=True)
    list(log.recover()[1])
    starts = log.replay_starts()
    log.replay_starts().clear()
    log.gone()[0] = ("none", False)
    assert starts
    assert (log.replay_starts(), log.gone()) == (starts, {})
    log.close()


# --- the writer's reads after it took over -------------------------------------------


@pytest.mark.parametrize("kind", MEDIA)
def test_the_writer_s_reads_see_every_change_it_made(tmp_path: Path, kind: str) -> None:
    # The log restarted, so its segments were found by a reader; then changed
    # by the writer: each read sees them as they are now, in whichever form.
    with _open(kind, tmp_path) as medium:
        written = list(_write(medium, "rolled", tmp_path).samples)
        with _store(medium, lambda: 1_000) as store:
            log = writer_of(store)

            def reads_agree() -> None:
                first = _segment_starts(medium)[0]
                kept = [s for s in written if s[0] >= first]
                assert _samples(log.replay(0)) == kept
                read = list(log.read_series([1, 2], 0, 100))
                assert sorted(read) == sorted((sid, t, v) for _, sid, t, v in kept)
                hot = log.hot_tail_start()
                assert hot == _segment_starts(medium)[-2]
                assert _samples(log.replay(hot)) == [s for s in kept if s[0] >= hot]

            def write(t: int) -> None:
                for i, lsn in enumerate(store.append_batch(_batch(t)).lsns):
                    assert lsn is not None
                    written.append((lsn, i + 1, t, t + i / 4))

            reads_agree()
            write(30)
            reads_agree()
            active, t = _segment_starts(medium)[-1], 31
            while _segment_starts(medium)[-1] == active:
                write(t)
                t += 1
            reads_agree()
            start = compact_inline(store)
            assert start == 0
            assert segment_name(0) not in medium.names()
            reads_agree()
            delete_oldest(log)
            assert compacted_name(0) not in medium.names()
            reads_agree()
            delete_oldest(log)  # one held as its `.seg`
            write(t)
            reads_agree()


# --- no answer before it is known --------------------------------------------------------


# Each answer a log gives only once every event was read, in values a test can
# write by hand. A generator's refusal may come with its first item.
ANSWERS: dict[str, Callable[[LogWriter], object]] = {
    "audited_to": lambda log: log.audited_to(),
    "read_audit": lambda log: [(type(e).__name__, e.lsn) for e in log.read_audit()],
    "hot_tail_start": lambda log: log.hot_tail_start(),
    "compactable": lambda log: log.compactable(),
    "segments": lambda log: [(s.start, s.end, s.name) for s in log.segments()],
    "manifest": lambda log: [(e.start, e.end, e.compacted) for e in log.manifest()],
    "replay": lambda log: _samples(log.replay(0)),
    "read_series": lambda log: sorted(log.read_series([1, 2], 0, 100)),
}
NOT_YET = "read every recovered event"


def _two_compacted(tmp_path: Path) -> tuple[MemoryMedium, dict[str, object]]:
    """A log whose two oldest segments are compacted, and its answers, from the
    scenario and the files' sizes."""
    medium = MemoryMedium()
    samples = list(_write(medium, "rolled", tmp_path).samples)
    starts = _segment_starts(medium)
    facts: list[int] = []
    with _store(medium, lambda: 1_000) as store:
        for start in starts[:2]:
            # A fact goes to the log's end: past the active segment's last byte.
            facts.append(starts[-1] + medium.size(segment_name(starts[-1])))
            assert compact_inline(store) == start
    assert _segment_starts(medium) == starts  # no roll moved the facts
    names = [*map(compacted_name, starts[:2]), *map(segment_name, starts[2:])]
    ends = [*starts[1:], starts[-1] + medium.size(names[-1])]
    return medium, {
        "audited_to": facts[-1],
        "read_audit": [("SegmentCompactedEntry", lsn) for lsn in facts],
        "hot_tail_start": starts[-2],
        "compactable": starts[2],
        "segments": list(zip(starts, ends, names, strict=True)),
        "manifest": [
            (start, end, i < 2)
            for i, (start, end) in enumerate(zip(starts[:-1], ends[:-1], strict=True))
        ],
        "replay": samples,
        "read_series": sorted((sid, t, v) for _, sid, t, v in samples),
        "gone": {},
    }


@pytest.mark.parametrize("name", list(ANSWERS))
def test_a_log_answers_only_once_every_event_was_read(tmp_path: Path, name: str) -> None:
    # An empty value, None or a stray IndexError would be read as an answer: "no
    # segment to compact" when there is one.
    medium, answers = _two_compacted(tmp_path)
    before = files(medium)
    log = LogWriter(medium, SIZE)
    with pytest.raises(RuntimeError, match=NOT_YET):
        ANSWERS[name](log)
    events = log.recover()[1]
    with pytest.raises(RuntimeError, match=NOT_YET):
        ANSWERS[name](log)
    read = [next(events)]
    with pytest.raises(RuntimeError, match=NOT_YET):
        ANSWERS[name](log)
    # Refused, and nothing lost by it: the read goes on, and then it answers.
    read += events
    assert _samples(read) == [s for s in _all(answers) if s[0] >= log.replay_starts()[0]]
    assert ANSWERS[name](log) == answers[name]
    log.close()
    assert files(medium) == before


def _all(answers: dict[str, object]) -> list[Sample]:
    samples = answers["replay"]
    assert isinstance(samples, list)
    return samples


@pytest.mark.parametrize("name", list(ANSWERS))
def test_a_log_recovered_again_does_not_answer_from_its_last_read(
    tmp_path: Path, name: str
) -> None:
    medium, answers = _two_compacted(tmp_path)
    log = LogWriter(medium, SIZE)
    for _ in log.recover()[1]:
        pass
    events = log.recover()[1]
    with pytest.raises(RuntimeError, match=NOT_YET):
        ANSWERS[name](log)
    for _ in events:
        pass
    assert ANSWERS[name](log) == answers[name]
    log.close()


def _with_a_damaged_end(medium: MemoryMedium) -> MemoryMedium:
    """Refused by the replay: its active segment damaged before its last record."""
    active = segment_name(_segment_starts(medium)[-1])
    *records, last = medium.content(active)
    medium.replace(active, [*records[:-1], TORN, last], base_of(active))
    return medium


def _without_a_segment(medium: MemoryMedium) -> MemoryMedium:
    """Refused after its last event, by the files' check against the manifest."""
    medium.delete(segment_name(_segment_starts(medium)[2]))
    return medium


REFUSED = pytest.mark.parametrize("refused", [_with_a_damaged_end, _without_a_segment])


@REFUSED
@pytest.mark.parametrize("name", list(ANSWERS))
def test_a_refused_log_answers_nothing(
    tmp_path: Path, name: str, refused: Callable[[MemoryMedium], MemoryMedium]
) -> None:
    log = LogWriter(refused(_two_compacted(tmp_path)[0]), SIZE)
    with pytest.raises(WALCorrupted):
        for _ in log.recover()[1]:
            pass
    with pytest.raises(RuntimeError, match=NOT_YET):
        ANSWERS[name](log)
    log.close()


# Given the reader and the hot tail's start.
READER_ANSWERS: dict[str, Callable[[LogReader, int], object]] = {
    "manifest": lambda log, _hot: [(e.start, e.end, e.compacted) for e in log.manifest()],
    "gone": lambda log, _hot: log.gone(),
    # Of the hot tail, whose samples the replay reads. One it skips is not
    # pinned: a reader may refuse it too, by the one rule.
    "segment_series": lambda log, hot: list(log.segment_series(hot, [1, 2], 0, 100)),
}


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
@pytest.mark.parametrize("name", list(READER_ANSWERS))
def test_a_reader_answers_only_once_every_event_was_read(
    tmp_path: Path, name: str, *, full_read: bool
) -> None:
    medium, answers = _two_compacted(tmp_path)
    [hot, active] = _segment_starts(medium)[-2:]
    known = answers | {
        "segment_series": sorted(
            (sid, t, v) for lsn, sid, t, v in _all(answers) if hot <= lsn < active
        ),
    }
    log = _reader(medium, full_read=full_read)
    with pytest.raises(RuntimeError, match=NOT_YET):
        READER_ANSWERS[name](log, hot)
    events = log.recover()[1]
    with pytest.raises(RuntimeError, match=NOT_YET):
        READER_ANSWERS[name](log, hot)
    next(events)
    with pytest.raises(RuntimeError, match=NOT_YET):
        READER_ANSWERS[name](log, hot)
    for _ in events:
        pass
    assert READER_ANSWERS[name](log, hot) == known[name]
    log.close()


@REFUSED
@pytest.mark.parametrize("name", list(READER_ANSWERS))
def test_a_reader_that_refused_the_log_answers_nothing(
    tmp_path: Path, name: str, refused: Callable[[MemoryMedium], MemoryMedium]
) -> None:
    medium = refused(_two_compacted(tmp_path)[0])
    hot = _segment_starts(medium)[-2]
    log = _reader(medium)
    with pytest.raises(WALCorrupted):
        for _ in log.recover()[1]:
            pass
    with pytest.raises(RuntimeError, match=NOT_YET):
        READER_ANSWERS[name](log, hot)
    log.close()


@pytest.mark.parametrize("name", ["manifest", "segment_series", "snapshot_of", "catalog_entries"])
def test_a_reader_answers_nothing_of_a_log_taken_over(tmp_path: Path, name: str) -> None:
    # The state is the writer's, which changes it: the reader's would be stale.
    # The message may be the one of a log not read yet, or say who has it.
    reads = READER_ANSWERS | {
        "snapshot_of": lambda log, hot: log.snapshot_of(hot),
        "catalog_entries": lambda log, _hot: log.catalog_entries(),
    }
    medium, _ = _two_compacted(tmp_path)
    hot = _segment_starts(medium)[-2]
    log = _reader(medium, locked=True)
    for _ in log.recover()[1]:
        pass
    assert reads[name](log, hot)
    log.take_over()
    with pytest.raises(RuntimeError, match=f"{NOT_YET}|taken over"):
        reads[name](log, hot)


@pytest.mark.parametrize("kind", ["reader", "writer"])
@pytest.mark.parametrize("name", ["read_audit", "read_series"])
def test_a_read_asked_too_soon_is_refused_as_it_is_asked(
    tmp_path: Path, name: str, kind: str
) -> None:
    # Not at its first entry: a caller that hands the answer on, or never reads
    # it, would not learn that there is none.
    reads: dict[str, Callable[[LogReader | LogWriter], object]] = {
        "read_audit": lambda log: log.read_audit(),
        "read_series": lambda log: log.read_series([1, 2], 0, 100),
    }
    medium = _rolled(tmp_path)
    log = _reader(medium) if kind == "reader" else LogWriter(medium, SIZE)
    events = log.recover()[1]
    with pytest.raises(RuntimeError, match=NOT_YET):
        reads[name](log)
    for _ in events:
        pass
    assert reads[name](log)
    log.close()


def test_a_replayed_segment_s_snapshot_waits_for_the_replay(tmp_path: Path) -> None:
    # `first_snapshot` is the hot tail's, known from `recover` on; asked by its
    # start, a segment the replay has yet to read is refused as any other answer.
    medium, _ = _two_compacted(tmp_path)
    [hot, active] = _segment_starts(medium)[-2:]
    log = _reader(medium)
    events = log.recover()[1]
    for start in (hot, active):
        with pytest.raises(RuntimeError, match=NOT_YET):
            log.snapshot_of(start)
    next(events)  # the hot tail's first: the active segment is still to come
    with pytest.raises(RuntimeError, match=NOT_YET):
        log.snapshot_of(active)
    for _ in events:
        pass
    assert [log.snapshot_of(start).lsn for start in (hot, active)] == [hot, active]
    log.close()


def test_what_recover_alone_makes_known_is_answered_during_the_replay(tmp_path: Path) -> None:
    # `query` picks its series from the catalog before it drains, and the store
    # is handed the first snapshot: not refused, and right from the first event.
    medium, _ = _two_compacted(tmp_path)
    starts = _segment_starts(medium)
    for log in (_reader(medium), LogWriter(medium, SIZE)):
        events = log.recover()[1]
        for _ in range(2):
            assert log.replay_starts() == starts[-2:]
            assert log.first_snapshot().lsn == starts[-2]
            next(events)
        log.close()
    reader = _reader(medium)
    events = reader.recover()[1]
    for _ in range(2):
        entries = [entry for _, entry in reader.catalog_entries()]
        assert [e.labels for e in entries if isinstance(e, SeriesDefined)] == [
            Labels.of(labels) for labels in HOSTS
        ]
        # One the replay skips: a replayed one's file is known once it was read.
        assert reader.snapshot_of(0).lsn == 0
        next(events)
    reader.close()


# Each change a caller asks of a log, and what one is made from: the next series'
# ID, and the log's own, which a `.col` carries. `start` is the segment to compact next.
WRITES: dict[str, Callable[[LogWriter, int], object]] = {
    "append": lambda log, _start: log.append(SeriesDropped((SeriesId(2),), DropReason.TTL, "", 0)),
    "append_encoded": lambda log, _start: list(
        log.append_encoded([LogWriter.encode([SampleAppended(SeriesId(1), SampleValue(99, 1.0))])])
    ),
    "audit": lambda log, _start: log.audit([]),
    "roll": lambda log, _start: log.roll(empty_snapshot),
    "begin_compaction": lambda log, start: log.begin_compaction(start),
    "compact_catalog": lambda log, _start: log.compact_catalog(3),
    "delete_segment": lambda log, _start: log.delete_segment(0),
    "next_series_id": lambda log, _start: log.next_series_id(),
    "log_id": lambda log, _start: log.log_id,
}


@pytest.mark.parametrize("torn", [False, True], ids=["whole", "torn"])
@pytest.mark.parametrize("lives", [1, 2], ids=["first recovery", "recovered again"])
@pytest.mark.parametrize("name", list(WRITES))
def test_a_log_takes_no_write_before_its_recovery_is_finished(
    tmp_path: Path, name: str, lives: int, *, torn: bool
) -> None:
    # Between the last recovered event and finish_recovery the store may still
    # refuse the log, which is then left as found; and the torn tails are not cut.
    medium, _ = _two_compacted(tmp_path)
    log = _recovered(medium)
    forget(log, 0)  # the fact durable, its delete still to come
    log.close()
    if lives == 1:
        log = LogWriter(medium, 1)
    starts = _segment_starts(medium)
    if torn:
        medium.tear(segment_name(starts[-1]))
    before = files(medium)
    for _ in log.recover()[1]:
        pass
    with pytest.raises(RuntimeError, match="recovered event"):
        WRITES[name](log, starts[2])
    assert files(medium) == before
    log.finish_recovery()
    WRITES[name](log, starts[2])  # and now it is taken
    log.close()


def test_a_recovery_is_not_finished_while_a_second_one_is_read(tmp_path: Path) -> None:
    # The first was read whole and never finished: its repairs are not this one's.
    medium = _rolled(tmp_path, "rolled")
    medium.tear(segment_name(_segment_starts(medium)[-1]))
    log = LogWriter(medium, 1)
    for _ in log.recover()[1]:
        pass
    before = files(medium)
    events = log.recover()[1]
    with pytest.raises(RuntimeError, match="before finishing recovery"):
        log.finish_recovery()
    next(events)
    with pytest.raises(RuntimeError, match="before finishing recovery"):
        log.finish_recovery()
    assert files(medium) == before
    for _ in events:
        pass
    log.finish_recovery()  # and now it is
    log.close()


def test_a_compaction_open_at_a_second_recovery_is_over(tmp_path: Path) -> None:
    # Its `.col`, which no fact names, is a leftover that recovery deletes; the
    # segment is to compact as if the job had never begun.
    medium, _ = _two_compacted(tmp_path)
    start = _segment_starts(medium)[2]
    log = _recovered(medium)
    log.begin_compaction(start)
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    assert compacted_name(start) not in medium.names()
    assert log.compactable() == start
    log.begin_compaction(start)
    log.close()


@pytest.mark.parametrize("name", list(ANSWERS))
def test_a_log_whose_creation_failed_answers_nothing(name: str) -> None:
    # Failed at each call of the port, the process living on: before the first
    # segment's file is there, the catalog's and the audit's or not, and after.
    left: list[list[str]] = []

    def act(spy: PortSpy, arm: Callable[[], None]) -> Callable[[], None]:
        log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
        arm()
        try:
            log.recover()
        except OSError:
            left.append(spy.names())
        with pytest.raises(RuntimeError, match=NOT_YET):
            ANSWERS[name](log)
        return log.close

    creation = ["names", *_CATALOG_MADE, *_AUDIT_MADE, *_HEAD_MADE]
    assert _each_failure(MemoryMedium, act) == len(left) == len(creation)
    # The call that makes a file fails before the file is there.
    assert [_HEAD in names for names in left] == [call in _HEAD_MADE[1:] for call in creation]
    assert left.count([AUDIT, _CATALOG]) == len(["recover", "cut_tail", "append", "open segment"])


# --- `locked`: who else may change the files ------------------------------------------


@pytest.mark.parametrize("which", ["closed", "active"])
@pytest.mark.parametrize("kind", MEDIA)
def test_a_file_gone_during_a_full_read_is_noted_beside_a_writer(
    tmp_path: Path, kind: str, which: str
) -> None:
    with _open(kind, tmp_path) as medium:
        written = _write(medium, "rolled", tmp_path)
        start = _segment_starts(medium)[1 if which == "closed" else -1]
        log = _reader(medium, full_read=True)
        events = log.recover()[1]
        medium.delete(segment_name(start))
        assert _samples(events) == written.samples  # read whole by its open handle
        assert log.gone() == {start: (segment_name(start), False)}
        log.close()


@pytest.mark.parametrize("kind", MEDIA)
def test_a_file_gone_during_a_locked_full_read_is_refused(tmp_path: Path, kind: str) -> None:
    # Nothing else deletes under the lock: a file gone is a file lost.
    with _open(kind, tmp_path) as medium:
        _write(medium, "rolled", tmp_path)
        start = _segment_starts(medium)[1]
        log = _reader(medium, full_read=True, locked=True)
        events = log.recover()[1]
        medium.delete(segment_name(start))
        with pytest.raises(WALCorrupted, match=f"segment {start}: the manifest lists"):
            for _ in events:
                pass
        log.close()


@pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
def test_a_col_committed_after_the_listing_is_read_late_beside_a_writer(
    tmp_path: Path, *, full_read: bool
) -> None:
    medium = _rolled(tmp_path, "rolled")
    with _store(medium, lambda: 1_000) as store:
        spy = PortSpy(medium)
        log = _reader(spy, full_read=full_read)
        events = log.recover()[1]
        assert compact_inline(store) == 0
        facts = [r.event for r in events if isinstance(r.event, SegmentCompacted)]
        assert [f.start for f in facts] == [0]  # the pass read the fact
        assert log.manifest()[0].compacted
        assert log.gone() == {}
        assert list(log.segment_series(0, [1], 0, 100))
        _, [(_, _, name, _, compacted), *_] = _handed_over(log)
        assert (name, compacted) == (compacted_name(0), True)
        assert spy.left_open == []
        assert spy.changes == []


def test_a_col_committed_after_the_listing_is_refused_under_the_lock(tmp_path: Path) -> None:
    # No one commits under the lock: a fact whose `.col` was not listed names a
    # file that is missing.
    medium = _rolled(tmp_path, "rolled")
    with _store(medium, lambda: 1_000) as store:
        log = _reader(medium, full_read=True, locked=True)
        events = log.recover()[1]
        assert compact_inline(store) == 0
        with pytest.raises(
            WALCorrupted, match=r"segment 0 was compacted, but its \.col is missing"
        ):
            for _ in events:
                pass
        log.close()


# --- the public names ----------------------------------------------------------------


def test_the_reader_s_public_names_are_these_and_none_writes(tmp_path: Path) -> None:
    # By hand, and closed: a method that writes has no place here, so a new
    # name is a decision. Of an instance, whose public attributes count too.
    log = _reader(_rolled(tmp_path))
    assert [name for name in dir(log) if not name.startswith("_")] == [
        "Begun",
        "Found",
        "audited_to",
        "catalog_entries",
        "close",
        "first_snapshot",
        "gone",
        "hot_tail_start",
        "manifest",
        "read_audit",
        "read_series",
        "recover",
        "replay",
        "replay_starts",
        "replayed_to",
        "segment_series",
        "snapshot_of",
        "take_begun",
        "take_over",
    ]
    log.close()


@pytest.mark.parametrize(
    "read", ["first_snapshot", "replay_starts", "catalog_entries", "replayed_to"]
)
def test_a_reader_refuses_its_answers_before_it_read(tmp_path: Path, read: str) -> None:
    log = _reader(_rolled(tmp_path))
    with pytest.raises(RuntimeError):
        getattr(log, read)()
    log.close()


# --- `keeps_segs`: the reference log's files --------------------------------------------


@pytest.mark.parametrize("locked", [False, True], ids=["beside a writer", "locked"])
def test_a_compacted_segment_held_by_its_seg_is_read_only_when_told(
    tmp_path: Path, *, locked: bool
) -> None:
    # What the equivalence tests' reference leaves: the fact durable, the
    # `.seg` kept, no `.col`. To any other reader that is a `.col` lost.
    medium = _rolled(tmp_path, "rolled")
    seg = medium.content(segment_name(0))
    with _store(medium, lambda: 1_000) as store:
        assert compact_inline(store) == 0
    medium.delete(compacted_name(0))
    medium.replace(segment_name(0), seg)
    refusal, _ = _outcome(medium, full_read=True, locked=locked)
    assert str(refusal) == "segment 0 was compacted, but its .col is missing"
    for full_read in (False, True):
        log = _reader(medium, full_read=full_read, locked=locked, keeps_segs=True)
        for _ in log.recover()[1]:
            pass
        assert log.manifest()[0].compacted  # the fact's word, as the subject's log says it
        _, [(_, _, name, _, compacted), *_] = _handed_over(log)
        assert (name, compacted) == (segment_name(0), False)


def test_a_compacted_segment_with_neither_form_is_refused_for_its_col(tmp_path: Path) -> None:
    # A log that keeps every `.seg` too: with none, its fact's `.col` is what is
    # missing. Not the oldest, whose fact would be a deleted segment's history.
    medium, _ = _two_compacted(tmp_path)
    second = _segment_starts(medium)[1]
    medium.delete(compacted_name(second))
    refusal, _ = _outcome(medium, locked=True, keeps_segs=True)
    assert str(refusal) == f"segment {second} was compacted, but its .col is missing"


def test_a_deleted_segment_kept_is_read_only_when_told(tmp_path: Path) -> None:
    # Its fact in a segment closed since: no crash leaves it there.
    medium = _rolled(tmp_path, "rolled")
    with _store(medium, lambda: 1_000) as store:
        forget(writer_of(store), 0)
    kept = medium.content(segment_name(0))
    with _store(medium, lambda: 1_000) as store:
        t, active = 30, _segment_starts(medium)[-1]
        while _segment_starts(medium)[-1] == active:
            store.append_batch(_batch(t))
            t += 1
    if segment_name(0) in medium.names():
        medium.delete(segment_name(0))
    medium.replace(segment_name(0), kept)
    refusal, _ = _outcome(medium, full_read=True, locked=True)
    assert str(refusal).startswith("segment 0 is on the medium, yet the manifest doesn't list it")
    refusal, samples = _outcome(medium, full_read=True, locked=True, keeps_segs=True)
    assert refusal is None
    assert samples[0][1:] == (1, 1, 1.0)


# --- one owner closes every file, whatever failed -----------------------------------------


def _recovered(medium: Medium, segment_size: int = 1) -> LogWriter:
    log = LogWriter(medium, segment_size, new_log_id=lambda: LOG)
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    return log


def test_a_start_closes_every_file_after_a_failure_at_any_call() -> None:
    # On what a crash left, repairs included; the first state is no log at all.
    def act(spy: PortSpy, arm: Callable[[], None]) -> Callable[[], None]:
        log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
        arm()
        with contextlib.suppress(OSError):
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
        return log.close

    states = _crash_states()
    assert states[0].names() == [catalog_name(0)]
    failed = [_each_failure(partial(copied, m), act) for m in [MemoryMedium(), *states]]
    assert min(failed) > 5


def _dropped_and_gone(tmp_path: Path) -> MemoryMedium:
    """A log whose catalog has a definition to lose: a series dropped, the drop's
    segment deleted since."""
    medium = _rolled(tmp_path, "rolled")
    log = _recovered(medium)
    log.append(SeriesDropped((SeriesId(2),), DropReason.TTL, "", 0))
    log.audit([])
    dropped_in = log.segments()[-1].start
    assert log.roll(empty_snapshot)
    log.append(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0))
    log.audit([])
    assert log.roll(empty_snapshot)
    while log.segments()[0].start <= dropped_in:
        delete_oldest(log)
        log.audit([])
    log.close()
    return medium


def _roll(log: LogWriter, _medium: Medium) -> None:
    assert log.roll(empty_snapshot)


def _generation(log: LogWriter, _medium: Medium) -> None:
    assert log.compact_catalog(log.next_series_id())


def _begin_and_write(log: LogWriter, medium: Medium) -> compacted.Built:
    built = compacted.build(LOG, 0, read_segment(medium, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records)
    return built


def _abort(log: LogWriter, medium: Medium) -> None:
    _begin_and_write(log, medium)
    log.abort_compaction()


def _compact(log: LogWriter, medium: Medium) -> None:
    built = _begin_and_write(log, medium)
    physical_hash, size = log.seal_compaction()
    assert physical_hash == built.physical_hash
    log.append(SegmentCompacted(0, log.segments()[0].end, physical_hash, size))
    log.retire_segment(0)


def _delete(log: LogWriter, _medium: Medium) -> None:
    delete_oldest(log)


@pytest.mark.parametrize(
    ("act", "prepare"),
    [
        (_roll, lambda p: _rolled(p, "rolled")),
        (_generation, _dropped_and_gone),
        (_begin_and_write, lambda p: _rolled(p, "rolled")),
        (_abort, lambda p: _rolled(p, "rolled")),
        (_compact, lambda p: _rolled(p, "rolled")),
        (_delete, lambda p: _rolled(p, "deleted")),
    ],
    ids=["roll", "catalog generation", "begun compaction", "abort", "compaction", "delete"],
)
def test_a_writer_closes_every_file_after_a_failure_at_any_call(
    tmp_path: Path,
    act: Callable[[LogWriter, Medium], object],
    prepare: Callable[[Path], MemoryMedium],
) -> None:
    before = prepare(tmp_path)

    def acted(spy: PortSpy, arm: Callable[[], None]) -> Callable[[], None]:
        log = _recovered(spy)
        log.audit([])
        arm()  # after the start, whose failures are the test's above
        with contextlib.suppress(OSError):
            act(log, before)
        return log.close

    assert _each_failure(lambda: copied(before), acted) > 2


def _roles(spy: PortSpy, before: list[str]) -> list[str]:
    """The calls the spy saw, each file by its role among those there `before`, and
    a call repeated on one file once, with a star."""
    segments = sorted(name for name in before if name.endswith(".seg"))
    roles = dict.fromkeys(segments, "other .seg")
    roles |= {segments[0]: "oldest .seg", segments[-1]: "active .seg", AUDIT: "audit"}
    roles |= {name: "catalog" for name in before if name.endswith(".catalog")}

    def role(call: str) -> str:
        verb, _, name = call.partition(" ")
        new = f"new {name.rpartition('.')[2]}"
        return f"{verb} {roles.get(name, new)}" if name else verb

    return [
        call + ("*" if len(list(same)) > 1 else "")
        for call, same in itertools.groupby(map(role, spy.calls))
    ]


_COL_WRITTEN = ["names", "open new col", "recover new col", "append new col*"]


def _commit(log: LogWriter, medium: Medium) -> None:
    _begin_and_write(log, medium)
    log.append(SegmentCompacted(0, log.segments()[0].end, *log.seal_compaction()))
    log.audit([])


def _close_with_a_job(log: LogWriter, medium: Medium) -> None:
    _begin_and_write(log, medium)
    log.close()


def _delete_a_begun_one(log: LogWriter, medium: Medium) -> None:
    _begin_and_write(log, medium)
    delete_oldest(log)


def _delete_a_committed_one(log: LogWriter, medium: Medium) -> None:
    _commit(log, medium)
    delete_oldest(log)


@pytest.mark.parametrize(
    ("act", "prepare", "expected"),
    [
        (
            _roll,
            lambda p: _rolled(p, "rolled"),
            ["open new seg", "recover new seg", "append new seg*"],
        ),
        (
            _generation,
            _dropped_and_gone,
            [
                "read catalog",
                "open new catalog",
                "recover new catalog",
                "append new catalog*",
                "close catalog",
                "delete catalog",
            ],
        ),
        (
            _abort,
            lambda p: _rolled(p, "rolled"),
            [*_COL_WRITTEN, "close new col", "delete new col"],
        ),
        (
            _compact,
            lambda p: _rolled(p, "rolled"),
            [*_COL_WRITTEN, "append active .seg", "close oldest .seg", "delete oldest .seg"],
        ),
        (
            _delete_a_begun_one,
            lambda p: _rolled(p, "rolled"),
            [
                *_COL_WRITTEN,
                "append active .seg",
                "close new col",
                "delete new col",
                "close oldest .seg",
                "delete oldest .seg",
            ],
        ),
        (
            _delete_a_committed_one,
            lambda p: _rolled(p, "rolled"),
            [
                *_COL_WRITTEN,
                "append active .seg*",
                "close oldest .seg",
                "delete oldest .seg",
                "close new col",
                "delete new col",
            ],
        ),
        (
            _close_with_a_job,
            lambda p: _rolled(p, "rolled"),
            [
                *_COL_WRITTEN,
                "close oldest .seg",
                "close other .seg*",
                "close active .seg",
                "close new col",
                "close catalog",
                "close audit",
            ],
        ),
    ],
    ids=[
        "roll",
        "catalog generation",
        "abort",
        "compaction",
        "delete begun",
        "delete committed",
        "close",
    ],
)
def test_a_writer_s_jobs_call_the_medium_in_this_order(
    tmp_path: Path,
    act: Callable[[LogWriter, Medium], object],
    prepare: Callable[[Path], MemoryMedium],
    expected: list[str],
) -> None:
    # The whole new file, then what the old one's end depends on, then the old
    # file: closed, then deleted. Every other order is a crash that loses a log,
    # or a call more on every medium.
    medium = prepare(tmp_path)
    spy = PortSpy(medium)
    log = _recovered(spy)
    log.audit([])
    before = medium.names()
    spy.calls.clear()
    act(log, medium)
    assert _roles(spy, before) == expected
    log.close()


_CATALOG, _HEAD = catalog_name(0), segment_name(0)
_CATALOG_MADE = [f"open {_CATALOG}", f"recover {_CATALOG}", *[f"append {_CATALOG}"] * 2]
_CATALOG_READ = [f"open {_CATALOG}", f"recover {_CATALOG}"]
_AUDIT_OPENED = [f"open {AUDIT}", f"recover {AUDIT}"]
_AUDIT_MADE = [*_AUDIT_OPENED, f"cut_tail {AUDIT}", f"append {AUDIT}"]
_HEAD_MADE = [f"open {_HEAD}", f"recover {_HEAD}", *[f"append {_HEAD}"] * 3]


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("nothing", [*_CATALOG_MADE, *_AUDIT_MADE]),
        (
            "partial catalog",
            [
                *_CATALOG_READ,
                f"close {_CATALOG}",
                f"delete {_CATALOG}",
                *_CATALOG_MADE,
                *_AUDIT_MADE,
            ],
        ),
        ("no audit", [*_CATALOG_READ, *_AUDIT_MADE]),
        ("no segment", [*_CATALOG_READ, *_AUDIT_OPENED, f"cut_tail {AUDIT}"]),
        (
            "no snapshot",
            [
                *_CATALOG_READ,
                *_AUDIT_OPENED,
                f"open {_HEAD}",
                f"recover {_HEAD}",
                f"close {_HEAD}",
                f"delete {_HEAD}",
                f"cut_tail {AUDIT}",
            ],
        ),
    ],
)
def test_a_creation_calls_the_medium_in_this_order(state: str, expected: list[str]) -> None:
    # The catalog, the audit, the first segment: a crash leaves a state the
    # next start goes on from, and what is there already is not made again.
    spy = PortSpy(_begun_states()[state])
    log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
    log.recover()
    assert spy.calls == ["names", *expected, *_HEAD_MADE]
    log.close()


@pytest.mark.parametrize("state", list(_TAKEN))
def test_a_creation_makes_an_id_only_for_a_log_that_has_none(state: str) -> None:
    # Whose first generation is whole has one: a segment under another would be
    # of another log, and the start after this one would refuse them both.
    own = bytes([7]) * 16
    asked: list[bytes] = []

    def new_log_id() -> bytes:
        asked.append(own)
        return own

    medium = _begun_states()[state]
    log = LogWriter(medium, SIZE, new_log_id=new_log_id)
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    made = _TAKEN[state] == []
    assert asked == [own] * made
    assert log.log_id == (own if made else LOG)
    log.close()
    _recovered(medium).close()


@pytest.mark.parametrize("read", [False, True], ids=["not read", "read"])
@pytest.mark.parametrize("recoveries", [1, 2])
def test_a_file_has_one_owner_from_its_creation_on(recoveries: int, *, read: bool) -> None:
    # Made by the log, handed to the reader, and back once it has read them:
    # who hands a file over lets go of it, or it is closed twice.
    spy = PortSpy(MemoryMedium())
    log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
    for nth in range(1, recoveries + 1):
        events = log.recover()[1]
        if read or nth < recoveries:
            for _ in events:
                pass
            log.finish_recovery()
    log.close()
    assert spy.left_open == spy.closed_again == []


def test_what_a_failed_creation_held_is_let_go_by_the_next_recovery() -> None:
    # Closed by then, and not held any more, though the next one fails as it lists
    # the files, before it has any.
    spy = PortSpy(MemoryMedium())
    log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
    spy.fail_at(len(["names", *_CATALOG_MADE, *_AUDIT_OPENED]))
    with pytest.raises(OSError, match=f"injected at recover {AUDIT}"):
        log.recover()
    # Whatever is still to close comes before the listing.
    spy.fail_at(len(spy.left_open) + len(["names"]))
    with pytest.raises(OSError, match="injected at names"):
        log.recover()
    assert spy.left_open == []
    log.close()
    assert spy.closed_again == []


@pytest.mark.parametrize(
    ("first", "nth", "second", "left"),
    [
        (f"append {_CATALOG}", 1, f"close {_CATALOG}", []),
        # In the order they are closed: what comes after the one that failed stays.
        (f"append {AUDIT}", 1, f"close {_CATALOG}", [AUDIT]),
        (f"append {AUDIT}", 2, f"close {AUDIT}", []),
        (f"append {_HEAD}", 1, f"close {_HEAD}", []),
        (f"append {_HEAD}", 2, f"close {_CATALOG}", [AUDIT]),
        (f"append {_HEAD}", 3, f"close {AUDIT}", []),
    ],
)
def test_a_creation_that_fails_and_then_a_close_says_both(
    first: str, nth: int, second: str, left: list[str]
) -> None:
    class FailsAgain(PortSpy):
        """Fails the `nth` call after the first one that failed."""

        again = nth

        @override
        def called(self, call: str, *, change: bool = False) -> None:
            try:
                super().called(call, change=change)
            except OSError:
                self.fail_at(self.again)
                self.again = 0
                raise

    creation = ["names", *_CATALOG_MADE, *_AUDIT_MADE, *_HEAD_MADE]
    spy = FailsAgain(MemoryMedium())
    log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
    spy.fail_at(1 + creation.index(first))
    with pytest.raises(OSError, match=f"injected at {second}") as raised:
        log.recover()
    assert f"injected at {first}" in str(raised.value.__context__)
    assert spy.left_open == left
    # And the log is created all the same, once it can be.
    for _ in log.recover()[1]:
        pass
    log.finish_recovery()
    log.close()
    assert spy.left_open == left


@pytest.mark.parametrize(
    "at", [f"open {AUDIT}", f"append {AUDIT}", f"open {_HEAD}", f"append {_HEAD}"]
)
def test_a_creation_that_is_interrupted_leaves_no_file_open(at: str) -> None:
    # Ctrl-C is no Exception, and whoever catches it may go on with the process.
    class Interrupted(PortSpy):
        @override
        def called(self, call: str, *, change: bool = False) -> None:
            super().called(call, change=change)
            if call == at:
                raise KeyboardInterrupt

    spy = Interrupted(MemoryMedium())
    with pytest.raises(KeyboardInterrupt):
        LogWriter(spy, SIZE, new_log_id=lambda: LOG).recover()
    assert _CATALOG in spy.names()
    assert spy.left_open == []


def test_a_job_open_at_a_second_recovery_is_let_go(tmp_path: Path) -> None:
    spy = PortSpy(_rolled(tmp_path, "rolled"))
    log = _recovered(spy)
    log.begin_compaction(0)
    log.recover()
    log.close()
    assert spy.left_open == spy.closed_again == []


@pytest.mark.parametrize("again", [False, True], ids=["closed", "recovered again"])
@pytest.mark.parametrize("state", list(_TAKEN))
def test_a_creation_that_failed_leaves_no_file_open(state: str, *, again: bool) -> None:
    # Until a reader has them, the files are the log's: the catalog's first
    # generation, made here or taken over from a creation cut short, the audit
    # and the segment. Closed by `close`, and by a second recovery, which goes
    # on from what the failed one left and holds each file once.
    def act(spy: PortSpy, arm: Callable[[], None]) -> Callable[[], None]:
        log = LogWriter(spy, SIZE, new_log_id=lambda: LOG)
        arm()
        try:
            log.recover()
        except OSError:
            if again:
                for _ in log.recover()[1]:
                    pass
                log.finish_recovery()
                assert sorted(spy.left_open) == [AUDIT, _CATALOG, _HEAD]
        return log.close

    assert _each_failure(lambda: _begun_states()[state], act) > 7


class _Descriptors(FileOps):
    """The system calls as they are, the descriptors open kept."""

    def __init__(self) -> None:
        self.open_paths: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self.open_paths[fd] = os.fspath(path)
        return fd

    @override
    def close(self, fd: int) -> None:
        super().close(fd)
        del self.open_paths[fd]


@pytest.mark.parametrize("damaged", ["catalog", "audit", "segment"])
def test_a_damaged_log_read_again_and_again_holds_no_descriptor(
    tmp_path: Path, damaged: str
) -> None:
    # `query` reads the log for as long as it runs, `verify` again after each
    # refusal: a file left open by each read ends in EMFILE.
    with DiskMedium(tmp_path, base_of) as medium:
        _write(medium, "rolled", tmp_path)
        names = medium.names()
    name = {
        "catalog": catalog_name(0),
        "audit": AUDIT,
        "segment": max(n for n in names if n.startswith("wal/")),
    }[damaged]
    data = bytearray((tmp_path / name).read_bytes())
    data[HEADER_SIZE] ^= 0xFF  # the first record's payload, more records after it
    (tmp_path / name).write_bytes(data)
    ops = _Descriptors()
    with DiskMedium(tmp_path, base_of, ops=ops, read_only=True) as medium:
        for _ in range(3):
            with pytest.raises(LogRefused):
                LogSeries(medium).layout()
            with pytest.raises(WALCorrupted):
                verify_log(medium, None)
        assert list(ops.open_paths.values()) == [str(tmp_path)]
    assert ops.open_paths == {}
