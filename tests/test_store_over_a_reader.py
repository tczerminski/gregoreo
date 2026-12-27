"""What a store asks of a log it only reads, and the store over a `LogReader`.

First the five reads of the store's port that a `LogReader` answers as the
writing log does: over the same files, whole or torn, `.seg` and `.col`, in
memory and on disk; held to what the scenario wrote too, and refused while the
reader doesn't know the answer.

Then the store given a `LogReader`. It tells from the log it is given that it
may not write: no argument says so, so none can say the opposite. It recovers
and answers as over the writing log, every public method that writes, or that
says what only a store that writes knows, is refused, and no call at the medium's port changes a file
(`medium_tools.PortSpy`), whatever a start would have written.
"""

import inspect
import itertools
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, override

import pytest

from gregoreo.facts.domain import DomainEvent, Recorded, SampleAppended, SeriesDefined
from gregoreo.facts.domain.bundle import Bundle
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import TORN, Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.check_facts import UP
from tests.delivering import delivering, report_all
from tests.medium_tools import PortSpy, files
from tests.reported_kinds import define
from tests.restart_tools import Receiver, down
from tests.stores import (
    compact_inline,
    copied,
    delete_oldest,
    forget,
    locked_reader,
    store_over,
    with_log,
    writer_of,
)

if TYPE_CHECKING:
    from gregoreo.ingest.application.ports import Log

    def _no_log_that_writes(reader: LogReader) -> Log:
        # For the type checker alone: a `LogReader` is refused where a log that
        # writes is asked for. Were it ever accepted, this ignore would be
        # unused, which the gate reports.
        return reader  # type: ignore[return-value]


SIZE = 256
LOG = bytes(range(16))
CPU = {"__name__": "cpu"}
HOSTS = ({**CPU, "host": "a"}, {**CPU, "host": "b"})
MEDIA = ["memory", "disk"]
MODES = pytest.mark.parametrize("full_read", [False, True], ids=["local", "full"])
NOT_YET = "read every recovered event first"
REFUSED = "^a read-only store takes no writes$"

type Written = tuple[int, int, int, float]  # LSN, series ID, timestamp, value


def _hot() -> Check:
    return Check("hot", CPU, 50.0)


def _open(kind: str, root: Path) -> AbstractContextManager[MemoryMedium | DiskMedium]:
    """A medium that lets itself be written: the store is not held back by it."""
    return DiskMedium(root, base_of) if kind == "disk" else nullcontext(MemoryMedium())


def _held(medium: MemoryMedium | DiskMedium, root: Path) -> dict[str, Any]:
    """All the medium holds, byte for byte (record for record in memory)."""
    if isinstance(medium, MemoryMedium):
        return files(medium)
    return {
        str(path.relative_to(root)): path.read_bytes() for path in root.rglob("*") if path.is_file()
    }


def _starts(medium: Medium) -> list[int]:
    return sorted({int(name[4:-4]) for name in medium.names() if name.startswith("wal/")})


def _store(
    medium: Medium, receiver: Receiver | None = None, checks: tuple[Check, ...] | None = None
) -> TimeSeriesStore:
    """A store over the writing log, as `ingest` has it."""
    log = LogWriter(medium, SIZE, new_log_id=lambda: LOG)
    checks = (_hot(),) if checks is None else checks
    return with_log(
        delivering(store_over(log, checks, lambda: 1_000), receiver, lambda: 1_000),
        log,
        medium,
    )


def _value(t: int, host: int) -> float:
    """Over the check's threshold every third time, so it decides again and again."""
    return t + host / 4 + (100 if t % 3 == 0 else 0)


def _append(store: TimeSeriesStore, t: int) -> list[Written]:
    rows = [(i, _value(t, i)) for i in range(len(HOSTS))]
    result = store.append_batch([(HOSTS[i], t, value) for i, value in rows])
    lsns = [lsn for lsn in result.lsns if lsn is not None]
    return [(lsn, i + 1, t, value) for (i, value), lsn in zip(rows, lsns, strict=True)]


def _write(medium: MemoryMedium | DiskMedium, case: str, root: Path) -> list[Written]:
    """The samples a store acknowledged. "mixed": its oldest segment deleted, the
    next one compacted, the others as written; "torn": the same, and a write
    torn after its last record."""
    with _store(medium) as store:
        written = [
            row for t in range(1, 2 if case == "one segment" else 19) for row in _append(store, t)
        ]
        if case != "one segment":
            for _ in range(2):
                assert compact_inline(store) is not None
            delete_oldest(writer_of(store))
            written += _append(store, 19)
    if case == "torn":
        active = segment_name(_starts(medium)[-1])
        if isinstance(medium, MemoryMedium):
            medium.tear(active)
        else:
            with (root / active).open("ab") as file:
                file.write(bytes(TORN.size))
    return written


CASES = ["one segment", "mixed", "torn"]


def _samples(events: list[Recorded[DomainEvent]]) -> list[Written]:
    return [
        (r.lsn, r.event.series_id, r.event.sample.timestamp, r.event.sample.value)
        for r in events
        if isinstance(r.event, SampleAppended)
    ]


# --- the five reads -------------------------------------------------------------------


class Answers(NamedTuple):
    hot_tail_start: object
    audited_to: object
    read_audit: object
    replay: object
    replay_hot: object
    read_series: object


def _ask(log: LogReader | LogWriter, hot: int) -> Answers:
    return Answers(
        hot_tail_start=log.hot_tail_start(),
        audited_to=log.audited_to(),
        read_audit=list(log.read_audit()),
        replay=list(log.replay(0)),
        replay_hot=list(log.replay(hot)),
        read_series=list(log.read_series([2], 3, 12)),
    )


@MODES
@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("kind", MEDIA)
def test_a_reader_answers_a_store_s_reads_as_the_writing_log_does(
    tmp_path: Path, kind: str, case: str, *, full_read: bool
) -> None:
    with _open(kind, tmp_path) as medium:
        written = _write(medium, case, tmp_path)
        starts = _starts(medium)
        if case != "one segment":
            assert starts[0] > 0  # the oldest was deleted
            assert {compacted_name(starts[0]), segment_name(starts[1])} <= set(medium.names())
            assert len(starts) > 3  # a `.seg` a local start skips, too
        before = _held(medium, tmp_path)
        hot = starts[-2:][0]
        writer = LogWriter(medium, SIZE, new_reader=locked_reader(full_read=full_read))
        for _ in writer.recover()[1]:
            pass
        expected = _ask(writer, hot)
        writer.close()

        spy = PortSpy(medium)
        reader = LogReader(spy, full_read=full_read)
        for _ in reader.recover()[1]:
            pass
        answers = _ask(reader, hot)
        assert answers == expected
        # And what the scenario says, whatever the writing log answers.
        assert answers.hot_tail_start == hot
        replayed, tail = list(reader.replay(0)), list(reader.replay(hot))
        assert _samples(replayed) == [w for w in written if w[0] >= starts[0]]
        assert _samples(tail) == [w for w in written if w[0] >= hot]
        for events in (replayed, tail):
            assert [e.event.series_id for e in events if isinstance(e.event, SeriesDefined)] == [
                1,
                2,
            ]
        assert answers.read_series == [
            (sid, t, v)
            for lsn, sid, t, v in written
            if lsn >= starts[0] and sid == 2 and 3 <= t < 12
        ]
        audited = [entry.lsn for entry in reader.read_audit()]
        assert audited == sorted(audited)
        assert answers.audited_to == audited[-1]
        reader.close()
        assert spy.changes == []
        assert spy.left_open == []
        assert _held(medium, tmp_path) == before


READS: dict[str, Callable[[LogReader], object]] = {
    "hot_tail_start": lambda log: log.hot_tail_start(),
    "audited_to": lambda log: log.audited_to(),
    # A generator's refusal may come with its first item.
    "read_audit": lambda log: list(log.read_audit()),
    "replay": lambda log: list(log.replay(0)),
    "read_series": lambda log: list(log.read_series([1, 2], 0, 100)),
}


@MODES
@pytest.mark.parametrize("name", list(READS))
def test_a_reader_answers_a_store_s_reads_only_while_it_knows_the_whole_log(
    tmp_path: Path, name: str, *, full_read: bool
) -> None:
    # Before the read is whole there is nothing to say, and an empty answer
    # reads as a true one; after a take-over the writer changes the log.
    medium = MemoryMedium()
    _write(medium, "mixed", tmp_path)
    reader = LogReader(medium, full_read=full_read)
    with pytest.raises(RuntimeError, match=NOT_YET):
        READS[name](reader)
    events = reader.recover()[1]
    with pytest.raises(RuntimeError, match=NOT_YET):
        READS[name](reader)
    next(events)
    with pytest.raises(RuntimeError, match=NOT_YET):
        READS[name](reader)
    for _ in events:
        pass
    assert READS[name](reader)
    found = reader.take_over()
    with pytest.raises(RuntimeError, match=NOT_YET):
        READS[name](reader)
    for file in (found.segments, found.catalog, found.audit):
        file.close()


@pytest.mark.parametrize("name", list(READS))
def test_a_reader_that_refused_the_log_answers_no_store_s_read(tmp_path: Path, name: str) -> None:
    medium = MemoryMedium()
    _write(medium, "mixed", tmp_path)
    medium.delete(segment_name(_starts(medium)[1]))  # refused after its last event
    reader = LogReader(medium)
    with pytest.raises(WALCorrupted):
        for _ in reader.recover()[1]:
            pass
    with pytest.raises(RuntimeError, match=NOT_YET):
        READS[name](reader)
    reader.close()


# --- the store over a reader ----------------------------------------------------------


# Every public name of the store, by hand: what it answers, what it writes, and
# the rest. A new one belongs to one of them, or the first test below fails; one
# that writes and is put among the answers fails the test of the answers.
ANSWERS: dict[str, Callable[[TimeSeriesStore], object]] = {
    "latest": lambda store: store.latest({}),
    "held": lambda store: store.held({}),
    "read_series": lambda store: store.read_series({"host": "b"}, 3, 18),
    "quarantined": lambda store: store.quarantined,
    "problems": lambda store: store.problems(),
    "audit": lambda store: list(store.audit()),
    "defined": lambda store: store.defined(),
    "series_labels": lambda store: store.series_labels(1),
    "scrapers": lambda store: store.scrapers,
}
# What the compactor asks to know its next job: a store that writes nothing has none.
FOR_THE_COMPACTOR: dict[str, Callable[[TimeSeriesStore], object]] = {
    "log_id": lambda store: store.log_id,
    "compactable": lambda store: store.compactable(),
    "compaction_backlog": lambda store: store.compaction_backlog(),
}
# What is owed is worked out by a start that may write. An empty answer would say
# that nothing is, when a notification may be.
OF_WHAT_IS_OWED: dict[str, Callable[[TimeSeriesStore], object]] = {
    "owed": lambda store: store.owed,
    "status_view": lambda store: store.status_view(),
    "snapshot": lambda store: store.snapshot(0),
}
OF_A_WRITER = FOR_THE_COMPACTOR | OF_WHAT_IS_OWED
WRITES: dict[str, Callable[[TimeSeriesStore], object]] = {
    "append": lambda store: store.append(HOSTS[0], 50, 1.0),
    "append_batch": lambda store: store.append_batch([(HOSTS[0], 50, 1.0)]),
    "roll_and_retain": lambda store: store.roll_and_retain(),
    "report_delivered": lambda store: store.report_delivered([]),
    "report_delivery_failed": lambda store: store.report_delivery_failed([]),
    "report_bundle": lambda store: store.report_bundle(Bundle(LOG, 0, (define(UP),))),
    "drop_series": lambda store: store.drop_series(HOSTS[0], "why"),
    "subscribe": lambda store: store.subscribe(_Plain()),
    "compaction_begin": lambda store: store.compaction_begin(0),
    "compaction_write": lambda store: store.compaction_write(0, []),
    "compaction_commit": lambda store: store.compaction_commit(0, bytes(32)),
    "compaction_abort": lambda store: store.compaction_abort(0),
}
# Refused with nothing to write too, and before an argument is looked at: the
# answer is the store's, whatever it was asked.
ANY_ARGUMENT: dict[str, Callable[[TimeSeriesStore], object]] = {
    "append_batch of nothing": lambda store: store.append_batch([]),
    "drop_series of an empty matcher": lambda store: store.drop_series({}, "why"),
    "report_bundle of nothing": lambda store: store.report_bundle(Bundle(LOG, 0, ())),
    "subscribe of a check": lambda store: store.subscribe(_hot()),
}


def test_every_public_name_of_the_store_is_known_to_answer_or_to_write() -> None:
    public = {name for name in dir(TimeSeriesStore) if not name.startswith("_")}
    assert public == {*ANSWERS, *OF_A_WRITER, *WRITES, "close"}


def test_no_argument_says_whether_a_store_writes() -> None:
    # Its log does. An argument beside it could say the opposite: a store told
    # to write over a log that can't, or not to over one that is written.
    assert "read_only" not in inspect.signature(TimeSeriesStore).parameters


@MODES
@pytest.mark.parametrize("case", ["one segment", "mixed"])
@pytest.mark.parametrize("kind", MEDIA)
def test_a_store_over_a_reader_answers_as_over_the_writing_log(
    tmp_path: Path, kind: str, case: str, *, full_read: bool
) -> None:
    with _open(kind, tmp_path) as medium:
        written = _write(medium, case, tmp_path)
        starts = _starts(medium)
        before = _held(medium, tmp_path)
        log = LogWriter(medium, SIZE, new_reader=locked_reader(full_read=full_read))
        with store_over(log, (_hot(),), lambda: 1_000) as store:
            expected = {name: ask(store) for name, ask in ANSWERS.items()}
        assert _held(medium, tmp_path) == before  # nothing was due: the same log for both

        spy = PortSpy(medium)
        reader = LogReader(spy, full_read=full_read)
        with store_over(reader, (_hot(),), lambda: 1_000) as store:
            assert {name: ask(store) for name, ask in ANSWERS.items()} == expected
            # And what the scenario says, whatever the writing log's store answers.
            newest = written[-2:]
            assert [(s.timestamp, s.value) for _, _, s in store.latest({})] == [
                (t, v) for _, _, t, v in newest
            ]
            assert [(sid, s.timestamp, s.value) for sid, _, s in store.read_series({}, 0, 100)] == [
                (sid, t, v)
                for start, end in itertools.pairwise([*starts, 10**9])
                for sid in (1, 2)
                for lsn, i, t, v in written
                if start <= lsn < end and i == sid
            ]
        assert spy.changes == []
        assert spy.left_open == []
        assert _held(medium, tmp_path) == before


@pytest.mark.parametrize("name", [*OF_A_WRITER, *WRITES, *ANY_ARGUMENT])
def test_a_store_over_a_reader_refuses_every_write(tmp_path: Path, name: str) -> None:
    medium = MemoryMedium()
    _write(medium, "mixed", tmp_path)
    before = files(medium)
    spy = PortSpy(medium)
    with store_over(LogReader(spy), (_hot(),), lambda: 1_000) as store:
        answers = {ask: ANSWERS[ask](store) for ask in ANSWERS}
        with pytest.raises(RuntimeError, match=REFUSED):
            (OF_A_WRITER | WRITES | ANY_ARGUMENT)[name](store)
        assert {ask: ANSWERS[ask](store) for ask in ANSWERS} == answers
    assert spy.changes == []
    assert files(medium) == before


def test_a_refused_batch_is_not_read(tmp_path: Path) -> None:
    # Refused before anything is asked for: a batch may be an iterator, which
    # its caller could still give to a store that writes; nor is the time read.
    medium = MemoryMedium()
    _write(medium, "mixed", tmp_path)
    asked: list[str] = []

    def clock() -> int:
        asked.append("the time")
        return 1_000

    def batch() -> Iterator[tuple[dict[str, str], int, float]]:
        asked.append("a sample")
        yield HOSTS[0], 50, 1.0

    with store_over(
        LogReader(medium), (_hot(),), clock, retention=Retention(ttl_ms=1_000)
    ) as store:
        asked.clear()  # the read's own
        with pytest.raises(RuntimeError, match=REFUSED):
            store.append_batch(batch())
    assert asked == []


class _Plain:
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        pass


class _Broken(Check):
    """hot's definition, so its identity; it raises on every sample."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended):
            raise ValueError("broken")
        super().apply(entry)


class Due(NamedTuple):
    """A log, and the settings of a start of it, that leave the start something to write."""

    medium: MemoryMedium
    checks: tuple[Check, ...]
    scrapers: ScrapersConfig | None = None


def _torn(medium: MemoryMedium) -> Due:
    medium.tear(segment_name(_starts(medium)[-1]))
    return Due(medium, (_hot(),))


def _audit_behind(medium: MemoryMedium) -> Due:
    medium.replace(AUDIT, medium.content(AUDIT)[:-1])
    return Due(medium, (_hot(),))


def _catalog_behind(medium: MemoryMedium) -> Due:
    with _store(medium) as store:
        store.append({**CPU, "host": "late"}, 40, 1.0)
    [catalog] = [name for name in medium.names() if name.endswith(".catalog")]
    medium.replace(catalog, medium.content(catalog)[:-1])
    return Due(medium, (_hot(),))


def _forgotten_segment(medium: MemoryMedium) -> Due:
    """The oldest segment's RetentionForced durable, its file still there."""
    with _store(medium) as store:
        forget(writer_of(store), _starts(medium)[0])
    return Due(medium, (_hot(),))


def _other_check(medium: MemoryMedium) -> Due:
    return Due(medium, (Check("other", CPU, 1.0),))


def _broken_check(medium: MemoryMedium) -> Due:
    with _store(medium) as store:
        _append(store, 22)  # past the newest snapshot, which restores the check
    return Due(medium, (_Broken("hot", CPU, 50.0),))


def _scrapers(medium: MemoryMedium) -> Due:
    return Due(medium, (_hot(),), ScrapersConfig("cluster", "replica", 30_000))


def _outage_over(medium: MemoryMedium) -> Due:
    with _store(medium, down()) as store:
        _append(store, 21)  # over the threshold: 121
        assert store.problems()
        medium.fail_after(2)
        with pytest.raises(SimulatedCrash):
            report_all(store)  # the Delivered is durable, and the DeliveryRestored is not
    return Due(medium.crash(), (_hot(),))


@MODES
@pytest.mark.parametrize(
    "due",
    [
        _torn,
        _audit_behind,
        _catalog_behind,
        _forgotten_segment,
        _other_check,
        _broken_check,
        _scrapers,
        _outage_over,
    ],
)
def test_what_a_start_would_write_a_store_over_a_reader_does_not(
    tmp_path: Path, due: Callable[[MemoryMedium], Due], *, full_read: bool
) -> None:
    medium = MemoryMedium()
    written = _write(medium, "mixed", tmp_path)
    medium, checks, scrapers = due(medium)
    before = files(medium)
    # The case is real: a start of the same log writes.
    twin = copied(medium)
    log = LogWriter(twin, SIZE)
    store_over(log, checks, lambda: 1_000, scrapers=scrapers).close()
    assert files(twin) != before

    spy = PortSpy(medium)
    checks = tuple(type(c)(c.name, CPU, c.threshold) for c in checks)  # fresh: a check is stateful
    reader = LogReader(spy, full_read=full_read)
    with store_over(reader, checks, lambda: 1_000, scrapers=scrapers) as store:
        read = {(s.timestamp, s.value) for _, _, s in store.read_series(CPU, 0, 20)}
        assert read == {(t, v) for lsn, _, t, v in written if lsn >= _starts(medium)[0]}
        with pytest.raises(RuntimeError, match=REFUSED):
            store.roll_and_retain()
    assert spy.changes == []
    assert spy.left_open == []
    assert files(medium) == before


def test_a_store_over_a_reader_of_no_log_is_refused_and_creates_none() -> None:
    medium = MemoryMedium()
    with pytest.raises(LogNotCreated):
        store_over(LogReader(medium), (_hot(),))
    assert medium.names() == []


def test_a_store_over_a_reader_answers_as_it_read_while_the_log_goes_on(tmp_path: Path) -> None:
    # Beside `ingest`: a segment read whole stays readable once its name is gone
    # (compacted, or deleted by retention), and what came after the read is not seen.
    with DiskMedium(tmp_path, base_of) as medium:
        _write(medium, "mixed", tmp_path)
        with (
            _store(medium) as live,
            DiskMedium(tmp_path, base_of, read_only=True) as beside,
            store_over(LogReader(beside, full_read=True), (_hot(),)) as store,
        ):
            answers = {name: ask(store) for name, ask in ANSWERS.items()}
            assert answers == {name: ask(live) for name, ask in ANSWERS.items()}
            oldest, second = _starts(medium)[:2]
            assert compact_inline(live) == second
            delete_oldest(writer_of(live))
            _append(live, 30)
            assert {compacted_name(oldest), segment_name(second)}.isdisjoint(medium.names())
            assert {name: ask(store) for name, ask in ANSWERS.items()} == answers
            assert live.latest({}) != answers["latest"]
