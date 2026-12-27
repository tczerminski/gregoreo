"""`LogWriter`: a shard's WAL as segments over a medium (docs/adr/0025), what it
appends, rolls, recovers and answers. The catalog and the compaction have files of
their own (test_catalog_writer.py, test_compaction.py)."""

import contextlib
import inspect
import itertools
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    DropReason,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    ScrapersConfigApplied,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import Alert, Check, Notification
from gregoreo.facts.domain.delivery import NotificationName, Receipt
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import (
    Encoded,
    RecordType,
    decode_segment_header,
    encode_segment_header,
)
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import TORN, Medium, MemoryMedium
from gregoreo.facts.infrastructure.open_log import OpenLog
from gregoreo.facts.infrastructure.segments import (
    RetainedSegments,
    SegmentInfo,
    base_of,
    compacted_name,
)
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import DEFAULT_SEGMENT_SIZE
from gregoreo.ingest.infrastructure.compaction import Compaction
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests import medium_tools
from tests.bundle_bytes import removal_body, stored_of
from tests.check_facts import AT, CPU_80, CPU_90, HOT_60, HOT_65, NEW, NEW_IDENTITY, UP, UP_BUNDLE
from tests.definitions_in_force import InForce
from tests.delivering import Receiver, delivering, report_all
from tests.disk_faults import CachingOps
from tests.faults import for_each_failure
from tests.log_tools import CATALOG, CPU, compact, rolled_log, segment_records
from tests.log_tools import cataloged as _catalog
from tests.log_tools import definition as _definition
from tests.log_tools import delete_first as _delete
from tests.log_tools import patch as _patch
from tests.log_tools import recovered as _recovered
from tests.log_tools import refused_as_found as _refused_as_found
from tests.log_tools import segment_definitions as _segment_definitions
from tests.log_tools import segment_file as _segment
from tests.log_tools import verify_refuses as _verify_refuses
from tests.stores import (
    append_reported,
    events_from,
    forget,
    open_test_store,
    whole_records,
    writer_of,
)
from tests.test_quarantine import copy_of

# --- segments -------------------------------------------------------------


def test_lsns_are_global_across_segments() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        lsns = [s.append(CPU, t, float(t)) for t in (1, 2, 3)]
    log = _recovered(m)
    segments = log.segments()
    # A segment is named by its first LSN, and each starts where the one
    # before it ended: the LSN is the byte offset in the whole log.
    assert segments[0].start == 0
    for prev, nxt in itertools.pairwise(segments):
        assert nxt.start == prev.end
    assert [i.name for i in segments] == [_segment(i.start) for i in segments]
    assert [n for n in m.names() if n.startswith("wal/")] == [i.name for i in segments]
    assert len(segments) == 3
    # Every sample's LSN is where its event really is.
    samples = [r.lsn for r in log.replay(0) if isinstance(r.event, SampleAppended)]
    assert samples == lsns
    second = lsns[1]
    assert second is not None
    assert second >= segments[1].start


def test_a_segment_may_exceed_the_limit_by_one_batch() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        s.append_batch([({"__name__": f"s{i}"}, 1, 1.0) for i in range(10)])
    log = _recovered(m)
    first, active = log.segments()
    # Rolling happens between batches, never inside one: the whole batch is
    # in the first segment, far past the limit, and the next one has no events.
    assert first.end - first.start > 64
    assert active.start == first.end
    assert list(events_from(log, active.start)) == []


def test_a_segment_rolls_only_once_it_reaches_the_limit() -> None:
    m = MemoryMedium()
    log = _recovered(m, segment_size=1 << 20)
    store = TimeSeriesStore(log)
    store.append(CPU, 1, 1.0)
    assert not log.roll(lambda _lsn: pytest.fail("no snapshot without a roll"))
    assert len(log.segments()) == 1


def test_a_segment_whose_events_are_exactly_at_the_limit_rolls() -> None:
    def written(segment_size: int) -> list[SegmentInfo]:
        """The segments before a write and after it, by a log of that limit."""
        with open_test_store(MemoryMedium(), segment_size=segment_size) as s:
            before = writer_of(s).segments()
            s.append_batch([(CPU, 1, 1.0)])
            return [*before, *writer_of(s).segments()]

    # What the write's events take, from a log with room for them.
    empty, held = written(1 << 20)
    size = held.end - empty.end
    assert size > 0
    _, closed, active = written(size)
    assert (closed.end, active.start) == (held.end, held.end)
    assert written(size + 1) == [empty, held]  # one byte below the limit


def test_a_segment_is_64_mib_unless_told() -> None:
    # As in the config, which this layer does not import.
    default = inspect.signature(LogWriter).parameters["segment_size"].default
    assert default == DEFAULT_SEGMENT_SIZE == 64 << 20


def test_segment_size_must_be_positive() -> None:
    with pytest.raises(ValueError, match="segment_size must be positive"):
        LogWriter(MemoryMedium(), segment_size=0)


def test_the_store_rolls_once_per_batch_after_its_facts_and_never_at_a_report() -> None:
    calls: list[str] = []

    class Spy(LogWriter):
        @override
        def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
            calls.append("events")
            return super().append_encoded(batch)

        @override
        def append[
            E: (
                Delivered,
                RetentionForced,
                SeriesDropped,
                ScrapersConfigApplied,
                CheckQuarantined,
                DeliveryFailed,
                DeliveryRestored,
                SegmentCompacted,
            )
        ](self, event: E) -> list[Recorded[E]]:
            calls.append("fact")
            return super().append(event)

        @override
        def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
            calls.append("roll")
            return super().roll(snapshot)

    check = Check("hot", CPU, threshold=10)
    store = TimeSeriesStore(Spy(MemoryMedium()), [check])
    calls.clear()
    store.append(CPU, 1, 1.0)
    assert calls == ["events", "roll"]  # no transition
    calls.clear()
    store.append(CPU, 2, 99.0)
    # Never inside a batch: the snapshot taken at the roll holds the state after the
    # whole batch, what it owes included (docs/adr/0027). Nothing is sent, so no fact
    # of a delivery stands between the two.
    assert calls == ["events", "roll"]
    calls.clear()
    # A report is a fact, and rolls nothing: the next batch does.
    assert len(report_all(store)) == 1
    assert calls == ["fact"]
    store.append(CPU, 3, 99.0)
    assert calls == ["fact", "events", "roll"]


def test_delivered_records_go_to_the_active_segment() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    name = NotificationName("hot", "v1", Labels(()), 17)
    delivery = Delivery(name, Alert.State.FIRING, 7, (Receipt("ops", "", ""),))
    end = log.segments()[-1].end  # after the header and the snapshot
    written = log.append(Delivered((delivery,)))
    assert written == [Recorded(end, Delivered((delivery,)))]
    log.close()
    assert [r.event for r in _recovered(m).replay(0)] == [Delivered((delivery,))]


def test_gap_between_segments_is_corruption() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    m.delete(_recovered(m).segments()[1].name)
    with pytest.raises(WALCorrupted):
        _recovered(m)


def test_damaged_tail_of_a_closed_segment_is_corruption() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    first = _recovered(m).segments()[0]
    # The closed segment's last record is gone (cut as invalid, say): its
    # end no longer meets the next segment's start, data was lost.
    m.replace(first.name, m.content(first.name)[:-1], first.start)
    with pytest.raises(WALCorrupted):
        _recovered(m)


def test_garbage_after_a_closed_segment_is_corruption_and_left_alone() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    first = _recovered(m).segments()[0]
    # Only the active segment can be torn by a crash: nobody writes to a
    # closed one. Bytes after its last record are damage, not a torn tail.
    m.tear(first.name)
    size = m.size(first.name)
    with pytest.raises(WALCorrupted):
        _recovered(m)
    assert m.size(first.name) == size


def test_torn_tail_of_the_active_segment_is_cut() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    m.tear(_recovered(m).segments()[-1].name)
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest(CPU)] == [2]
        s.append(CPU, 3, 3.0)
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest(CPU)] == [3]


def test_read_from_a_position_starts_in_the_right_segment() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        lsns = [s.append(CPU, t, float(t)) for t in (1, 2, 3)]
    log = _recovered(m)
    # `start` is a record's LSN, as for any read: here the second segment's.
    assert [r.lsn for r in events_from(log, log.segments()[1].start)] == lsns[1:]
    assert list(events_from(log, log.segments()[-1].end)) == []


# --- what may be deleted, creation, close -----------------------------------


def test_delete_segment_refuses_the_active_one_and_all_but_the_oldest() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    first, second, active = log.segments()
    with pytest.raises(ValueError, match="active"):
        log.delete_segment(active.start)
    # Deleting a middle one would leave a gap, which recovery reads as corruption.
    with pytest.raises(ValueError, match="oldest"):
        log.delete_segment(second.start)
    _delete(log, first.start)
    # The fact went into the active segment, so its end moved; the starts
    # are exact.
    assert [x.start for x in log.segments()] == [second.start, active.start]
    assert first.name not in m.names()


def test_an_empty_medium_gets_a_first_segment_at_zero() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    [first] = log.segments()
    assert (first.start, first.name) == (0, _segment(0))
    assert list(log.replay(0)) == []  # a header and an empty snapshot, no events
    assert sorted(m.names()) == sorted([AUDIT, CATALOG, _segment(0)])


def test_closing_before_recovery_is_harmless() -> None:
    LogWriter(MemoryMedium()).close()


def test_open_memory_store_passes_the_clock_and_closes_on_failure() -> None:
    m = MemoryMedium()
    check = Check("hot", CPU, threshold=10)

    class Operator(Receiver):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            return [Receipt("ops", "", "")]

    with delivering(open_memory_store(m, [check], clock=lambda: 42), Operator(), lambda: 42) as s:
        s.append(CPU, 1, 99.0)
    log = _recovered(m)
    (delivered,) = [r.event for r in log.replay(0) if isinstance(r.event, Delivered)]
    assert delivered.deliveries[0].at == 42
    with pytest.raises(ValueError, match="duplicate"):
        open_memory_store(m, [check, Check("hot", CPU, threshold=1)])


# --- a failure at every write ---------------------------------------------


def _check_recovery(returned: list[tuple[int, int]]) -> Callable[[MemoryMedium], None]:
    """The invariants after any crash: see the module docstring of faults.py."""

    def check(m: MemoryMedium) -> None:
        log = LogWriter(m, segment_size=64)
        store = TimeSeriesStore(log)  # (1) recovery succeeds
        # (2) every sample whose append returned is there.
        latest = {sid: x.timestamp for sid, _, x in store.latest({})}
        for series, timestamp in returned:
            assert latest[SeriesId(series)] >= timestamp
        store.close()
        # (3) every definition in the retained segments is in the catalog,
        # (4) and the catalog has nothing the retained log doesn't.
        catalog, segments = _catalog(m), _segment_definitions(m)
        first = min(int(n[4:-4]) for n in m.names() if n.startswith("wal/"))
        assert {k: v for k, v in catalog.items() if k >= first} == segments

    return check


def test_every_write_failure_recovers_samples_and_catalog() -> None:
    returned: list[tuple[int, int]] = []

    def scenario(m: MemoryMedium) -> None:
        returned.clear()
        log = LogWriter(m, segment_size=64)
        store = TimeSeriesStore(log)
        for t in (1, 2, 3):
            for name in ("a", "b"):
                store.append({"__name__": name}, t, float(t))
                returned.append((1 if name == "a" else 2, t))
        store.append_batch([({"__name__": f"x{i}"}, 1, 1.0) for i in range(3)])
        returned.extend((i, 1) for i in (3, 4, 5))
        _delete(log, log.segments()[0].start)
        store.append({"__name__": "a"}, 4, 4.0)
        returned.append((1, 4))
        store.close()

    assert for_each_failure(scenario, _check_recovery(returned)) > 10


def test_every_write_failure_during_reconciliation_recovers() -> None:
    # Recovery writes too (the definitions the catalog missed), so a crash
    # in the middle of it must leave a state the next recovery repairs.
    def scenario(m: MemoryMedium) -> None:
        log = _recovered(m)
        # Records written to the WAL alone, as a crash before the catalog leaves them.
        log.close()
        for i in range(1, 4):
            data = LogWriter.encode([_definition(i)]).data
            medium_tools.append_record(m, _segment(0), RecordType.EVENTS, data)
        _recovered(m)

    def check(m: MemoryMedium) -> None:
        _recovered(m)
        assert _catalog(m) == _segment_definitions(m)

    # Creating the log (catalog header and end, the audit's header, segment
    # header, snapshot, its end), three WAL records, then one catalog record
    # for all three definitions: repaired once every segment has passed its
    # checks.
    assert for_each_failure(scenario, check) == 6 + 3 + 1


# --- recovery, and what a recovered log answers ----------------------------


def _renamed(payload: bytes) -> bytes:
    """A segment's header, of another log."""
    header = decode_segment_header(RecordType.SEGMENT_HEADER, payload)
    return encode_segment_header(replace(header, log_id=bytes([7]) * 16))


def test_a_segment_of_another_log_is_the_one_named() -> None:
    # Neither the first nor the last, whose heads are read before the replay:
    # refused by its own header, not by the next segment's PREV_HASH, which
    # would name a segment nothing is wrong with.
    m = MemoryMedium()
    seg = rolled_log(m)
    _patch(m, _segment(seg.second), RecordType.SEGMENT_HEADER, _renamed)
    match = f"^segment {seg.second} belongs to another log$"
    _refused_as_found(m, match, full_read=True)
    _verify_refuses(m, match)


def test_a_newest_segment_never_finished_of_another_log_is_refused() -> None:
    # One without a whole snapshot is deleted, if it is this log's.
    m = MemoryMedium()
    seg = rolled_log(m)
    m.replace(_segment(seg.active), m.content(_segment(seg.active))[:1], seg.active)
    _patch(m, _segment(seg.active), RecordType.SEGMENT_HEADER, _renamed)
    _refused_as_found(m, f"^segment {seg.active} belongs to another log$")


def test_a_segment_whose_head_names_another_start_is_refused() -> None:
    # In its header, or in its snapshot.
    def elsewhere(payload: bytes) -> bytes:
        header = decode_segment_header(RecordType.SEGMENT_HEADER, payload)
        return encode_segment_header(replace(header, start=5))

    def of_another_lsn(payload: bytes) -> bytes:
        [encoded] = snapshot_codec.encode(replace(snapshot_codec.decode([payload]), lsn=5))
        return encoded

    m = MemoryMedium()
    _recovered(m).close()  # one segment, at 0, of an empty snapshot
    header, snapshot = copy_of(m), copy_of(m)
    _patch(header, _segment(0), RecordType.SEGMENT_HEADER, elsewhere)
    _refused_as_found(header, "^segment 0 says it starts at 5$")
    _patch(snapshot, _segment(0), RecordType.SNAPSHOT, of_another_lsn)
    _refused_as_found(snapshot, "^segment 0 holds a snapshot of LSN 5$")


@pytest.mark.parametrize("newest", [False, True])
def test_a_damaged_head_is_refused_by_its_segment_s_name(*, newest: bool) -> None:
    # The two heads read before the replay: the first replayed segment's and
    # the newest's. A snapshot's bytes that don't decode say what is wrong,
    # not where.
    m = MemoryMedium()
    seg = rolled_log(m)
    start = seg.active if newest else seg.hot
    _patch(m, _segment(start), RecordType.SNAPSHOT, lambda p: p[:-1])
    _refused_as_found(m, f"^segment {start}: ")


@pytest.mark.parametrize("newest", ["whole", "unfinished"])
def test_a_closed_segment_s_head_cut_short_is_refused_at_its_lsn(newest: str) -> None:
    # Nobody writes to a closed segment, so where its bytes stop being records
    # is damage with a place, not a head a crash left unfinished. Read before
    # the replay as the first one replayed, or, the newest without a whole
    # snapshot, as the one that must have one.
    m = MemoryMedium()
    seg = rolled_log(m)
    header, snapshot, *_ = whole_records(m, _segment(seg.hot))
    m.replace(_segment(seg.hot), [header, TORN], seg.hot)
    if newest == "unfinished":
        m.replace(_segment(seg.active), m.content(_segment(seg.active))[:1], seg.active)
    _refused_as_found(m, f"^segment {seg.hot}: WAL corrupted at LSN {snapshot[0]}$")


def test_a_restarted_log_counts_its_active_segment_s_events_alone() -> None:
    # The limit is of events: neither the segment's snapshot nor where it
    # starts counts, after a restart as before one.
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m, segment_size=seg.active)
    assert not log.roll(lambda _lsn: pytest.fail("no snapshot without a roll"))
    log.close()


def test_a_recovery_is_finished_once() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    before = medium_tools.files(m)
    with pytest.raises(RuntimeError):
        log.finish_recovery()
    assert medium_tools.files(m) == before
    log.close()


def test_a_segment_the_audit_never_heard_of_outlives_a_restart() -> None:
    # A crash after a write reached the log and before the audit: the segment is
    # the only place that says so, until the audit caught up. The log doesn't
    # take its own end for what the audit has.
    m = MemoryMedium()
    log = _recovered(m, segment_size=1)
    defined = SeriesDefined(SeriesId(1), Labels.of(CPU))
    write = LogWriter.encode([defined, SampleAppended(SeriesId(1), Sample(1, 1.0))])
    list(log.append_encoded([write]))
    log.close()
    log = _recovered(m, segment_size=1)
    assert log.roll(empty_snapshot)
    forget(log, 0)
    with pytest.raises(RuntimeError, match="past what the audit has reached"):
        log.delete_segment(0)
    assert _segment(0) in m.names()
    log.audit([])
    log.delete_segment(0)
    assert _segment(0) not in m.names()
    log.close()


def test_a_log_recovered_again_closes_what_it_held() -> None:
    m = MemoryMedium()
    rolled_log(m)
    spy = medium_tools.PortSpy(m)
    log = _recovered(spy)
    held = sorted(spy.left_open)
    assert held
    list(log.recover()[1])
    log.finish_recovery()
    assert sorted(spy.left_open) == held  # one handle each, not two
    log.close()
    assert spy.left_open == []


def test_a_read_of_series_goes_on_over_a_roll() -> None:
    # A query reads on its own while the log rolls: it gives the samples of
    # the segments there were when it began.
    m = MemoryMedium()
    rolled_log(m)  # samples at 1 to 5, series 1 and 2 in turn
    log = _recovered(m, segment_size=1)
    log.append(SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0))  # an event, to roll
    log.audit([])
    read = log.read_series({1, 2}, 0, 100)
    seen = [next(read)]
    assert log.roll(empty_snapshot)
    seen += read
    assert sorted(t for _, t, _ in seen) == [1, 2, 3, 4, 5]
    log.close()


def test_nothing_is_kept_of_a_removed_segment() -> None:
    # A log that rolls and deletes for years: what it knows of a segment goes
    # with it, in whichever form it was, read or not.
    m = MemoryMedium()
    segments = RetainedSegments(bytes(16))
    segments.add(0, m.open(compacted_name(0)), as_col=True)
    segments.leave_unread(0, 7)
    assert (segments.is_compacted(0), segments.is_unread(0)) == (True, True)
    segments.remove(0)
    assert 0 not in segments
    assert (segments.is_compacted(0), segments.is_unread(0)) == (False, False)
    with pytest.raises(KeyError):
        segments.newest_timestamp(0)


@pytest.mark.parametrize("read", ["audited_to", "read_audit"])
def test_reading_the_audit_before_recovery_is_refused(read: str) -> None:
    # The audit is the log's once every event was read: before that there is no
    # audit to read, and the call says so instead of failing on a missing file
    # object. The calls between, and the other answers: tests/test_log_reader.py.
    m = MemoryMedium()
    rolled_log(m)
    before = medium_tools.files(m)
    log = LogWriter(m)
    with pytest.raises(RuntimeError, match="read every recovered event"):
        getattr(log, read)()
    assert medium_tools.files(m) == before


# Every read documented "Once recover was called", found from the docstrings:
# a new such read without its refusal fails here, with no list to update.
AFTER_RECOVER = "Once recover was called"


def _after_recover() -> list[str]:
    return sorted(
        name
        for name, member in vars(LogWriter).items()
        if not name.startswith("_")
        and callable(member)
        and (inspect.getdoc(member) or "").startswith(AFTER_RECOVER)
    )


def test_the_reads_documented_after_recover_are_found() -> None:
    assert {"first_snapshot", "replay_starts"} <= set(_after_recover())


@pytest.mark.parametrize("read", _after_recover())
def test_every_read_documented_after_recover_refuses_before_it(read: str) -> None:
    # Called on a log never recovered, over a medium that holds segments:
    # RuntimeError, and the medium byte for byte as it was. An argument is
    # a segment start, 0 (the first segment's), for each the read takes.
    m = MemoryMedium()
    rolled_log(m)
    before = medium_tools.files(m)
    log = LogWriter(m)
    parameters = list(inspect.signature(getattr(log, read)).parameters.values())
    assert all(p.annotation in {int, "int"} for p in parameters), parameters
    with pytest.raises(RuntimeError, match="recover first"):
        getattr(log, read)(*[0 for _ in parameters])
    assert medium_tools.files(m) == before


def test_hot_tail_start_is_the_newest_closed_segment() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    assert log.hot_tail_start() == 0  # none closed: the active one
    log.close()
    seg = rolled_log(m)
    log = _recovered(m)
    assert log.hot_tail_start() == seg.hot


def test_log_id_is_the_segments() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    assert log.log_id == decode_segment_header(*segment_records(m, 0)[0][1:]).log_id
    assert len(log.log_id) == 16


# --- its two seams (docs/adr/0070) -------------------------------------------


def test_a_writer_is_told_nothing_of_how_its_log_is_read() -> None:
    # Its reader is: a writer of a log nobody may write, or one read in a mode
    # its reader is not in, can't be asked for.
    assert list(inspect.signature(LogWriter).parameters) == [
        "medium",
        "segment_size",
        "new_log_id",
        "new_reader",
        "new_compaction",
    ]


def test_every_recovery_reads_through_a_reader_of_its_own() -> None:
    # A reader reads once. A new log is read by a second one, over the files
    # its creation just made.
    m = MemoryMedium()
    made: list[tuple[LogReader, Medium, OpenLog | None]] = []

    def new_reader(medium: Medium, created: OpenLog | None) -> LogReader:
        reader = LogReader(medium, created, locked=True)
        made.append((reader, medium, created))
        return reader

    log = LogWriter(m, segment_size=64, new_reader=new_reader)
    made.clear()  # what a log not recovered yet holds is its own business
    list(log.recover()[1])
    [(_, _, none), (reader, medium, created)] = made
    assert none is None
    assert isinstance(created, OpenLog)
    assert medium is m
    assert reader.replay_starts() == [0]
    made.clear()
    for _ in range(2):  # the log is there now: one each
        list(log.recover()[1])
    assert [created for _, _, created in made] == [None, None]
    assert made[0][0] is not made[1][0]
    log.close()


def test_a_writer_s_reader_holds_the_directory_s_lock_unless_told() -> None:
    # Nobody else commits under the lock, so a fact whose `.col` the listing
    # lacks names a file that is missing. Beside a writer it would be read.
    m = MemoryMedium()
    rolled = rolled_log(m)
    other, log = _recovered(m), LogWriter(m, segment_size=64)
    events = log.recover()[1]
    compact(other, m, rolled.first)
    with pytest.raises(WALCorrupted, match=r"segment 0 was compacted, but its \.col is missing"):
        list(events)
    log.close()
    other.close()


def test_every_job_is_made_by_the_seam_for_its_segment_on_the_log_s_medium() -> None:
    m = MemoryMedium()
    rolled = rolled_log(m)
    asked: list[tuple[Medium, int]] = []

    def new_compaction(medium: Medium, start: int) -> Compaction:
        asked.append((medium, start))
        return Compaction(medium, start)

    log = LogWriter(m, segment_size=64, new_compaction=new_compaction)
    list(log.recover()[1])
    log.finish_recovery()
    with pytest.raises(ValueError, match="is not the compactable one"):
        log.begin_compaction(rolled.second)
    assert asked == []  # refused before a job is made
    log.begin_compaction(rolled.first)
    log.abort_compaction()
    compact(log, m, rolled.first)
    compact(log, m, rolled.second)
    assert [start for _, start in asked] == [rolled.first, rolled.first, rolled.second]
    assert all(medium is m for medium, _ in asked)
    log.close()


def test_a_bundle_is_one_write_and_one_sync(tmp_path: Path) -> None:
    from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved

    ops = CachingOps(tmp_path / "log")
    name, version = NEW_IDENTITY.split("@")
    with (
        DiskMedium(ops.root, base_of, ops=ops) as medium,
        contextlib.closing(_recovered(medium, DEFAULT_SEGMENT_SIZE)) as log,
    ):
        hot = append_reported(log, CheckDefined.of(HOT_60, AT))
        new = append_reported(log, CheckDefined.of(NEW, AT))
        active = log.segments()[-1].name
        before, calls = medium.size(active), len(ops.calls)
        facts: list[CheckDefined | CheckRemoved] = [
            CheckDefined.of(UP, AT + 1),
            CheckDefined.of(HOT_65, AT + 1),
            CheckRemoved(name, version, AT + 1),
        ]
        written = log.append_bundle(
            list(zip(facts, [(), (hot.lsn,), (new.lsn,)], strict=True)), AT + 1
        )
        # The bundle is whole or not there because it is one record, written at once; and
        # what it answers with was synced.
        made = [call for call in ops.calls[calls:] if call != "fstat_size"]
        assert made == ["write", "fsync"]
        assert medium.size(active) == before + 372
    assert written == [
        Recorded(before + 29, facts[0]),
        Recorded(before + 178, facts[1], context=(hot.lsn,)),
        Recorded(before + 339, facts[2], context=(new.lsn,)),
    ]
    # What a power cut right after leaves on the disk.
    with DiskMedium(ops.crash(), base_of, read_only=True) as medium:
        reader = LogReader(medium, locked=False)
        assert list(reader.recover()[1]) == [hot, new, *written]
        reader.close()


@pytest.mark.parametrize(
    ("rtype", "payload"),
    [
        # What each held, whole and as it was written: a definition and a removal of its own.
        (29, stored_of(UP)),
        (30, b"\0" + (300).to_bytes(8, "little") + removal_body()),
        (29, UP_BUNDLE),
        (30, UP_BUNDLE),
    ],
)
def test_a_record_of_type_29_or_30_refuses_the_log(rtype: int, payload: bytes) -> None:
    # Retired: no log is kept that holds one (docs/adr/0042), and a number is not used again.
    m = MemoryMedium()
    log = _recovered(m, DEFAULT_SEGMENT_SIZE)
    active = log.segments()[-1].name
    log.close()
    medium_tools.append_record(m, active, rtype, payload)
    for full_read in (False, True):
        _refused_as_found(m, rf"unknown record type {rtype}\b", full_read=full_read)
    _verify_refuses(m, rf"unknown record type {rtype}\b")


def test_definitions_are_read_back_across_a_roll() -> None:
    # One in a segment closed since, and one in the active one that another version follows.
    from gregoreo.facts.domain.checks.definition import CheckDefined

    m = MemoryMedium()
    log = _recovered(m, 64)
    facts = [
        CheckDefined.of(UP, AT),
        CheckDefined.of(CPU_90, AT + 1),
        CheckDefined.of(CPU_80, AT + 2),
    ]
    written = [append_reported(log, facts[0])]
    in_force = InForce()
    in_force.met(written[0])
    assert log.roll(in_force.snapshot)
    written.append(append_reported(log, facts[1]))
    written.append(append_reported(log, facts[2], written[1].lsn))
    assert len(log.segments()) == 2
    log.close()
    again = LogWriter(m)
    assert list(again.recover()[1]) == written
    again.finish_recovery()
    again.close()
    assert [recorded.event for recorded in written] == facts
