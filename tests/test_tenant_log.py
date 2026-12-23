"""A shard's log: WAL segments and the series catalog over a medium (docs/adr/0025)."""

import hashlib
import inspect
import itertools
import struct
import tracemalloc
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from typing import NamedTuple, NoReturn, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailing,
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
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.events import CompactionFailed
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import (
    CatalogHeader,
    catalog_name,
    decode_catalog,
    decode_catalog_end,
    decode_catalog_header,
    encode_catalog,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.event_log import (
    Encoded,
    RecordType,
    decode_record,
    decode_segment_header,
    encode_segment_compacted,
    encode_segment_header,
    hash_record,
)
from gregoreo.facts.infrastructure.medium import TORN, Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import (
    FRAMING,
    RetainedSegments,
    base_of,
    compacted_name,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.delivery import Notifier
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from gregoreo.verify import verify_log
from tests import medium_tools
from tests.faults import for_each_failure
from tests.stores import events_from, forget, open_test_store, whole_records
from tests.test_compacted import stream_records, with_offsets
from tests.test_quarantine import copy_of

CPU = {"__name__": "cpu"}
# The first catalog generation (docs/adr/0030); nothing here compacts it.
CATALOG = catalog_name(0)


def _segment(start: int) -> str:
    return f"wal/{start:020d}.seg"


def _recovered(m: Medium, segment_size: int = 64, *, full_read: bool = False) -> LogWriter:
    """A recovered log: a local start by default (the hot tail read); with
    `full_read`, every retained segment read, as `verify` does."""
    log = LogWriter(m, segment_size=segment_size, full_read=full_read)
    list(log.recover()[1])
    log.finish_recovery()
    return log


def _catalog(m: MemoryMedium) -> dict[int, SeriesDefined]:
    """What the catalog file holds: WAL LSN -> definition."""
    out: dict[int, SeriesDefined] = {}
    header, end, *records = m.open(CATALOG).recover()
    assert (header[1], end[1]) == (RecordType.CATALOG_HEADER, RecordType.CATALOG_END)
    for _, rtype, payload in records:
        out.update(decode_catalog(rtype, payload))
    return out


def _segment_definitions(m: MemoryMedium) -> dict[int, SeriesDefined]:
    """Every definition in the retained segments: WAL LSN -> definition."""
    out = {}
    for name in m.names():
        if name.startswith("wal/"):
            file = m.open(name, int(name[4:-4]))
            for lsn, rtype, payload in file.recover():
                if rtype in FRAMING:
                    continue
                for r in decode_record(lsn, rtype, payload):
                    if isinstance(r.event, SeriesDefined):
                        out[r.lsn] = r.event
    return out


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


def test_segment_size_must_be_positive() -> None:
    with pytest.raises(ValueError, match="segment_size must be positive"):
        LogWriter(MemoryMedium(), segment_size=0)


def test_the_store_rolls_once_per_batch_after_its_delivery_round() -> None:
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
                ConfigApplied,
                RetentionForced,
                SeriesDropped,
                ScrapersConfigApplied,
                CheckQuarantined,
                DeliveryFailing,
                DeliveryRestored,
                SegmentCompacted,
            )
        ](self, event: E) -> list[Recorded[E]]:
            calls.append("delivered")
            return super().append(event)

        @override
        def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
            calls.append("roll")
            return super().roll(snapshot)

    class Nobody(Notifier):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            return []

    check = Check("hot", CPU, threshold=10)
    store = TimeSeriesStore(Spy(MemoryMedium()), [check], Nobody())
    calls.clear()
    store.append(CPU, 1, 1.0)
    assert calls == ["events", "roll"]  # no transition, no delivery round
    calls.clear()
    store.append(CPU, 2, 99.0)
    # Never inside a batch or a round, and after the round: the snapshot
    # taken at the roll holds the state after the whole batch and its
    # delivery (docs/adr/0027).
    assert calls == ["events", "delivered", "roll"]


def test_delivered_records_go_to_the_active_segment() -> None:
    m = MemoryMedium()
    log = _recovered(m)
    delivery = Delivery("hot", "v1", Labels(()), 17, Alert.State.FIRING, "ops", "", "", "", 7)
    end = log.segments()[-1].end  # after the header and the snapshot
    written = log.append(Delivered(17, (delivery,)))
    assert written == [Recorded(end, Delivered(17, (delivery,)))]
    log.close()
    assert [r.event for r in _recovered(m).replay(0)] == [Delivered(17, (delivery,))]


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


# --- the catalog ----------------------------------------------------------


def test_definitions_survive_deleting_their_segment() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    _delete(log, log.segments()[0].start)
    log.close()
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest(CPU)] == [3]
        s.append(CPU, 4, 4.0)  # same series, no new definition
    assert len(_catalog(m)) == 1


def test_read_yields_catalog_definitions_of_deleted_segments() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    fact = RetentionForced(0, log.segments()[0].end, "ttl", 0)
    _delete(log, 0)
    # A projection subscribing now still learns the series, from the catalog;
    # then the retained sample, then the deletion's fact, in the active
    # segment after it.
    events = [r.event for r in log.replay(0)]
    assert events[0] == SeriesDefined(SeriesId(1), Labels.of(CPU))
    assert [type(e) for e in events[1:-1]] == [SampleAppended]
    assert events[-1] == fact
    assert [r.event for r in events_from(log, log.segments()[0].start)] == events[1:]


def test_new_series_ids_continue_after_catalog_only_definitions() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        s.append({"__name__": "a"}, 1, 1.0)
        s.append({"__name__": "b"}, 1, 1.0)
    log = _recovered(m)
    while len(log.segments()) > 1:
        _delete(log, log.segments()[0].start)
    log.close()
    with open_memory_store(m, segment_size=64) as s:
        s.append({"__name__": "c"}, 1, 1.0)
        assert [sid for sid, _, _ in s.latest({"__name__": "c"})] == [SeriesId(3)]


def test_crash_between_wal_and_catalog_is_reconciled() -> None:
    for torn in (False, True):
        m = MemoryMedium()
        with open_memory_store(m) as s:
            m.fail_after(2, torn=torn)  # write 1: the WAL record, write 2: the catalog
            with pytest.raises(SimulatedCrash):
                s.append(CPU, 1, 1.0)
        m = m.crash()
        assert _catalog(m) == {}
        _recovered(m)
        assert list(_catalog(m).values()) == [SeriesDefined(SeriesId(1), Labels.of(CPU))]
        assert _catalog(m) == _segment_definitions(m)


def test_catalog_ahead_of_the_log_is_corruption() -> None:
    m = MemoryMedium()
    _recovered(m).close()
    catalog = m.open(CATALOG)
    list(catalog.recover())
    bogus = SeriesDefined(SeriesId(1), Labels.of(CPU))
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(HEADER_SIZE, bogus)]))
    with pytest.raises(WALCorrupted):
        _recovered(m)


def test_catalog_disagreeing_with_the_log_is_corruption() -> None:
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    (lsn,) = _catalog(m)
    other = SeriesDefined(SeriesId(9), Labels.of({"__name__": "mem"}))
    header, end = whole_records(m, CATALOG)[:2]
    m.delete(CATALOG)
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(header[1], header[2])
    catalog.append(end[1], end[2])
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(lsn, other)]))
    with pytest.raises(WALCorrupted):
        _recovered(m)


def test_a_definition_twice_in_the_catalog_is_corruption() -> None:
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    ((lsn, definition),) = _catalog(m).items()
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(lsn, definition)]))
    with pytest.raises(WALCorrupted):
        _recovered(m)


def test_catalog_records_of_another_type_are_corruption() -> None:
    with pytest.raises(WALCorrupted):
        decode_catalog(RecordType.EVENTS, encode_catalog([(0, _definition(1))]))
    with pytest.raises(WALCorrupted):
        decode_catalog(RecordType.DEFINITIONS, b"")
    with pytest.raises(WALCorrupted):
        decode_catalog(RecordType.DEFINITIONS, b"\x00" * 7)


def _definition(i: int, size: int = 1) -> SeriesDefined:
    return SeriesDefined(SeriesId(i), Labels.of({"n" * size: f"{i:0{size}d}"}))


def test_definitions_that_fill_a_record_are_cataloged_in_several() -> None:
    # A catalog entry is 7 bytes longer than the same definition in the WAL
    # (an LSN instead of an entry type), so a WAL record of definitions alone
    # can need more than one catalog record.
    m = MemoryMedium()
    log = _recovered(m, segment_size=1 << 20)
    defs = [_definition(i, 255) for i in range(1, 126)]
    batch = [log.encode([d]) for d in defs]
    assert sum(len(e.data) for e in batch) <= MAX_PAYLOAD_SIZE
    lsns = [lsn for _, (lsn,) in log.append_encoded(batch)]
    log.close()
    assert len(list(m.open(CATALOG).recover())) == 2 + 2  # the header and end, then two
    assert _catalog(m) == dict(zip(lsns, defs, strict=True))


def test_a_definition_the_catalog_cant_hold_is_refused_before_writing() -> None:
    # Fits a WAL record (1 + 65,530 bytes) but not a catalog record (8 + 65,530).
    pairs = {f"{i:03d}" + "n" * 252: "v" * 255 for i in range(127)}
    pairs["127" + "n" * 237] = "v" * 255
    definition = SeriesDefined(SeriesId(1), Labels.of(pairs))
    m = MemoryMedium()
    log = _recovered(m)
    size = m.size(log.segments()[0].name)
    assert len(log.encode([SeriesDefined(SeriesId(1), Labels.of(CPU))]).data) > 0
    with pytest.raises(ValueError, match="catalog"):
        log.encode([definition])
    assert m.size(log.segments()[0].name) == size


@pytest.mark.parametrize("form", ["seg", "col"])
def test_delete_segment_refuses_a_segment_with_uncataloged_definitions(form: str) -> None:
    # The catalog lost the definition the oldest segment holds: damage a
    # local start doesn't see (it holds the catalog to the hot tail alone).
    # Once that segment was read, by a query here, its delete holds it to the
    # catalog: deleted, its series would be defined nowhere. The `.seg` is
    # read record by record for it, the `.col` skimmed.
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t, labels in enumerate((MEM, CPU, CPU, CPU), 1):  # mem in segment 0 alone
            s.append(labels, t, float(t))
    log = _recovered(m)
    if form == "col":
        compact(log, m, 0)
    first = log.segments()[0]
    assert first.compacted == (form == "col")
    log.close()
    [lsn, _] = _catalog(m)
    assert first.start < lsn < first.end
    header, end, _, *later = whole_records(m, CATALOG)
    m.replace(CATALOG, with_offsets((t, p) for _, t, p in (header, end, *later)))
    assert lsn not in _catalog(m)
    log = _recovered(m)
    assert list(log.read_series({1}, 0, 100)) == [(1, 1, 1.0)]
    _forget(log, first.start)
    before = medium_tools.files(m)
    with pytest.raises(RuntimeError, match=rf"catalog lacks: \[{lsn}\]"):
        log.delete_segment(first.start)
    assert medium_tools.files(m) == before
    log.close()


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

    class Operator(Notifier):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            return [Receipt("ops", "", "")]

    with open_memory_store(m, [check], Operator(), clock=lambda: 42) as s:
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


# --- catalog generations (docs/adr/0030) ----------------------------------------


def test_a_new_log_begins_catalog_generation_zero_with_an_empty_base() -> None:
    m = MemoryMedium()
    log = LogWriter(m, new_log_id=lambda: bytes(range(16)))
    list(log.recover()[1])
    log.finish_recovery()
    assert CATALOG == "series.00000000000000000000.catalog"
    assert sorted(m.names()) == sorted([AUDIT, CATALOG, _segment(0)])
    header, end = m.open(CATALOG).recover()
    assert decode_catalog_header(header[1], header[2]) == CatalogHeader(bytes(range(16)), 0)
    assert decode_catalog_end(end[1], end[2]) == (0, hashlib.sha256().digest())
    assert log.next_series_id() == 0


def test_catalog_header_and_end_round_trip_and_refuse_the_wrong_type_or_size() -> None:
    # Also fuzzed (tests/test_fuzz_decoders.py); here so coverage never
    # depends on what the fuzzer happens to draw.
    header = CatalogHeader(bytes(range(16)), 2**64 - 1)
    payload = encode_catalog_header(header)
    assert decode_catalog_header(RecordType.CATALOG_HEADER, payload) == header
    with pytest.raises(WALCorrupted, match="does not begin"):
        decode_catalog_header(RecordType.EVENTS, payload)
    with pytest.raises(WALCorrupted, match="bad catalog header"):
        decode_catalog_header(RecordType.CATALOG_HEADER, bytes(16))  # the old layout
    end = encode_catalog_end(3, bytes(range(32)))
    assert decode_catalog_end(RecordType.CATALOG_END, end) == (3, bytes(range(32)))
    with pytest.raises(WALCorrupted, match="not a catalog end"):
        decode_catalog_end(RecordType.DEFINITIONS, end)
    with pytest.raises(WALCorrupted, match="bad catalog end"):
        decode_catalog_end(RecordType.CATALOG_END, end[:-1])
    with pytest.raises(ValueError, match="log id of the wrong size"):
        encode_catalog_header(CatalogHeader(b"short", 0))
    with pytest.raises(ValueError, match="hash of the wrong size"):
        encode_catalog_end(0, b"short")


def test_compaction_writes_nothing_when_no_definition_can_leave() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    _delete(log, log.segments()[0].start)  # no drop: every series lives
    before = medium_tools.files(m)
    assert log.compact_catalog(2) is False
    assert medium_tools.files(m) == before


# --- compacted segments (.col) ----------------------------------------------
#
# docs/adr/0040, "Who builds, who writes, who commits" and "Recovery: the fact
# decides". The log's half: it writes a `.col` beside the `.seg` (begin, write,
# seal), the store appends the SegmentCompacted fact (here the tests do,
# through `append`, as the store appends RetentionForced), and the log retires
# the `.seg`. Recovery accepts either form, and settles a segment with both by
# the fact.

MEM = {"__name__": "mem"}


class Rolled(NamedTuple):
    """The segment starts `rolled_log` made: three closed, then the active one."""

    first: int  # always 0; compactable
    second: int  # compactable
    hot: int  # the newest closed segment: the hot tail's start
    active: int


def rolled_log(m: MemoryMedium) -> Rolled:
    """Three closed segments (the first two compactable) and the active one.

    Returns their starts as written, read back from the medium's names,
    instead of tests pinning byte offsets: a start is the bytes before it,
    snapshots included, so every change to a snapshot's layout would move
    a literal (and a stale one could aim a test at the wrong segment).
    """
    with open_memory_store(m, segment_size=64) as s:
        for t in range(1, 6):
            s.append(CPU if t % 2 else MEM, t, float(t) / 3)
    starts = sorted(
        int(n.removeprefix("wal/").removesuffix(".seg"))
        for n in m.names()
        if n.startswith("wal/") and n.endswith(".seg")
    )
    return Rolled(*starts)


def segment_records(m: Medium, start: int) -> list[tuple[int, int, bytes]]:
    """A closed `.seg`'s records, as the child reads them: by name, not through the log."""
    return list(m.open(_segment(start), start).recover(strict=True))


def seal(log: LogWriter, m: MemoryMedium, start: int) -> tuple[bytes, int]:
    """begin, write in two slices, seal: the `.col` complete beside the `.seg`;
    its physical hash and size, as the seal returns them."""
    built = compacted.build(log.log_id, start, segment_records(m, start))
    log.begin_compaction(start)
    log.write_compaction(built.records[:2])
    log.write_compaction(built.records[2:])
    sealed = log.seal_compaction()
    assert sealed == (built.physical_hash, m.size(compacted_name(start)))
    return sealed


def _end(log: LogWriter, start: int) -> int:
    return next(s.end for s in log.segments() if s.start == start)


def compacted_fact(log: LogWriter, start: int, sealed: tuple[bytes, int]) -> SegmentCompacted:
    fact = SegmentCompacted(start, _end(log, start), *sealed)
    log.append(fact)
    return fact


_forget = forget


def _delete(log: LogWriter, start: int) -> None:
    """Retention's deletion of the oldest closed segment `start`: its fact, then the delete."""
    forget(log, start)
    log.delete_segment(start)


def compact(log: LogWriter, m: MemoryMedium, start: int) -> None:
    compacted_fact(log, start, seal(log, m, start))
    log.retire_segment(start)


def _events(m: MemoryMedium) -> list[Recorded]:
    log = _recovered(m)
    try:
        return list(log.replay(0))
    finally:
        log.close()


def _refused_as_found(m: MemoryMedium, match: str, *, full_read: bool = False) -> None:
    """`full_read` for damage inside a segment older than the hot tail: a local
    start checks such a segment by name, form and size alone, so what is in
    it is the full read's (and `verify`'s) to refuse."""
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        _recovered(m, full_read=full_read)
    assert medium_tools.files(m) == before


def _served_unread(m: MemoryMedium, start: int) -> None:
    """A local start passes segment `start`, older than the hot tail, unread,
    and serves its records when read: what `verify` alone would refuse."""
    spy = medium_tools.ReadSpy(m)
    log = _recovered(spy)
    forms = {_segment(start), compacted_name(start)}
    try:
        assert not forms & spy.reads.keys()
        assert list(log.read_series({1, 2}, -(2**62), 2**62))  # a query's read
        assert forms & spy.reads.keys()
        assert [r for r in log.replay(0) if r.lsn >= start]
    finally:
        log.close()


def _refused_at_first_read(m: MemoryMedium, start: int, match: str) -> None:
    """A local start passes segment `start` unread; its first read refuses it,
    the medium as found."""
    spy = medium_tools.ReadSpy(m)
    log = _recovered(spy)
    try:
        assert not {_segment(start), compacted_name(start)} & spy.reads.keys()
        before = medium_tools.files(m)
        # A query's read, as production's first reader: by the `.col`'s index.
        with pytest.raises(WALCorrupted, match=match):
            list(log.read_series({1, 2}, -(2**62), 2**62))
        assert medium_tools.files(m) == before
    finally:
        log.close()


def _verify_refuses(m: MemoryMedium, match: str) -> None:
    """`verify` reads what a local start passed unread, and refuses it, changing nothing."""
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        verify_log(m, None)
    assert medium_tools.files(m) == before


def _patch(m: MemoryMedium, name: str, rtype: int, change: Callable[[bytes], bytes]) -> None:
    """Rewrite the first record of `rtype` in a file: damage the model has no CRC to catch."""
    entries = m.content(name)
    whole = whole_records(m, name)  # the same records, none torn
    i = next(i for i, e in enumerate(whole) if e[1] == rtype)
    lsn, _, payload = whole[i]
    entries[i] = (lsn, rtype, change(payload))
    m.replace(name, entries, base_of(name))


def _other_log(payload: bytes) -> bytes:
    return payload[:1] + bytes(16) + payload[17:]  # COL_HEADER: VERSION|LOG_ID|...


def test_compact_then_read_is_unchanged() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    before = list(log.replay(0))
    assert log.compactable() == 0
    compact(log, m, 0)
    assert log.compactable() == seg.second
    compact(log, m, seg.second)
    # Never the newest closed segment (the hot tail) nor the active one.
    assert log.compactable() is None
    facts = [r for r in log.replay(0) if isinstance(r.event, SegmentCompacted)]
    assert [r for r in log.replay(0) if r not in facts] == before
    # From a position, as from 0: a record's LSN in a compacted segment.
    assert [r for r in events_from(log, seg.second) if r not in facts] == [
        r for r in before if r.lsn >= seg.second
    ]
    segments = log.segments()
    assert [s.name for s in segments][:2] == [compacted_name(0), compacted_name(seg.second)]
    assert [s.compacted for s in segments] == [True, True, False, False]
    assert [n for n in m.names() if n.startswith("wal/")] == [s.name for s in segments]
    log.close()
    # Recovery reads both `.col` and checks the chain through them: segment
    # The hot segment's PREV_HASH is the second `.col`'s chain hash.
    assert _events(m) == [*before, *facts]


def test_recovery_reads_a_col_segment() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    before = _events(m)
    log = _recovered(m)
    compact(log, m, 0)
    segments = log.segments()
    log.close()
    m = m.crash()
    log = _recovered(m, full_read=True)  # segment 0 is older than the hot tail
    assert [r for r in log.replay(0) if not isinstance(r.event, SegmentCompacted)] == before
    assert log.segments() == segments
    # Retention's time is the index's, as a `.seg`'s is its newest sample's.
    index = compacted.read_index(m.open(compacted_name(0)).recover(strict=True))
    assert segments[0].newest_timestamp == index.max_ts == 1
    assert log.first_snapshot().lsn == 0  # the oldest snapshot, read from the `.col`
    assert log.compactable() == seg.second  # a fact names 0: never compacted again
    log.close()
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest(CPU)] == [5]


def test_recovery_with_both_forms_by_fact_keeps_the_col() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    before, oldest = list(log.replay(0)), log.segments()[0]
    fact = compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()  # after the fact, before the `.seg` was deleted
    log = LogWriter(m, segment_size=64, full_read=True)  # segment 0 is older than the hot tail
    found = medium_tools.files(m)
    assert [r.event for r in log.recover()[1]] == [*(r.event for r in before), fact]
    # Read from the `.seg` (docs/adr/0040, "Recovery"); the `.seg` goes only in
    # finish_recovery.
    assert medium_tools.files(m) == found
    log.finish_recovery()
    assert _segment(0) not in m.names()
    assert log.segments()[0] == replace(oldest, name=compacted_name(0), compacted=True)
    assert [r for r in log.replay(0) if r.event != fact] == before
    assert log.compactable() == seg.second
    log.close()


def test_recovery_with_both_forms_without_a_fact_keeps_the_seg() -> None:
    m = MemoryMedium()
    rolled_log(m)
    before = _events(m)
    log = _recovered(m)
    seal(log, m, 0)
    m = m.crash()  # sealed, but the fact never became durable
    log = LogWriter(m, segment_size=64, full_read=True)  # segment 0 is older than the hot tail
    found = medium_tools.files(m)
    assert list(log.recover()[1]) == before
    assert medium_tools.files(m) == found
    log.finish_recovery()
    assert compacted_name(0) not in m.names()
    assert _segment(0) in m.names()
    assert log.compactable() == 0  # to be compacted again
    log.close()
    assert _events(m) == before


@pytest.mark.parametrize("written", [0, 1, 4])
def test_an_unfinished_col_without_a_fact_is_deleted(written: int) -> None:
    # A crash while it was written: none of it durable, or only a part, and
    # the next record torn on its way. Ours to delete once its header (if
    # any) says so, as a catalog generation's would.
    m = MemoryMedium()
    rolled_log(m)
    before = _events(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records[:written])
    m.tear(compacted_name(0))
    m = m.crash()
    log = _recovered(m)
    assert compacted_name(0) not in m.names()
    assert list(log.replay(0)) == before


def test_a_fact_without_its_col_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()
    m.delete(compacted_name(0))
    _refused_as_found(m, "missing")


def test_a_fact_with_an_unfinished_col_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()
    m.replace(compacted_name(0), m.content(compacted_name(0))[:-1])  # COL_END
    _refused_as_found(m, "unfinished")


def test_a_fact_with_a_torn_col_is_refused() -> None:
    # Nothing is ever written after COL_END: a torn record there is damage.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()
    m.tear(compacted_name(0))
    _refused_as_found(m, "corrupted")


def test_a_fact_with_a_col_that_does_not_verify_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()
    _patch(m, compacted_name(0), RecordType.COL_BLOCK, lambda p: p[:-1] + bytes([p[-1] ^ 1]))
    _refused_as_found(m, "physical hash")


def test_a_fact_with_another_hash_is_refused() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    seal(log, m, 0)
    m = m.crash()
    # Not the `.col`'s: `append` refuses that, a damaged log may still hold it.
    medium_tools.append_record(
        m,
        _segment(seg.active),
        RecordType.SEGMENT_COMPACTED,
        encode_segment_compacted(SegmentCompacted(0, seg.second, bytes(32), 1)),
    )
    _refused_as_found(m, "not the one")


def test_a_col_only_segment_whose_fact_has_another_hash_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    active = log.segments()[-1].name  # the fact is there: no chain covers it yet
    log.close()
    _patch(m, active, RecordType.SEGMENT_COMPACTED, lambda p: p[:-32] + bytes(32))
    _refused_as_found(m, "not the one", full_read=True)
    # A local start doesn't read the `.col`: the physical hash is `verify`'s
    # to check, and the segment is served as its fact names it.
    _served_unread(m, 0)
    _verify_refuses(m, "segment 0.*not the one compacted")


def test_a_fact_whose_end_is_not_its_segments_is_refused() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    active = log.segments()[-1].name
    log.close()
    _patch(
        m,
        active,
        RecordType.SEGMENT_COMPACTED,
        lambda p: p[:8] + (seg.second - 1).to_bytes(8, "little") + p[16:],
    )
    _refused_as_found(m, f"ends at {seg.second}")


def test_a_segment_compacted_twice_is_refused() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    fact = compacted_fact(log, 0, seal(log, m, 0))
    log.retire_segment(0)
    log.close()
    # `append` refuses a second fact for a segment; a damaged log may hold one.
    medium_tools.append_record(
        m, _segment(seg.active), RecordType.SEGMENT_COMPACTED, encode_segment_compacted(fact)
    )
    _refused_as_found(m, "twice")


def test_a_col_without_seg_or_fact_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    seal(log, m, 0)
    m = m.crash()
    m.delete(_segment(0))  # what no order of ours leaves: the `.seg` gone before the fact
    _refused_as_found(m, "no fact")
    _refused_as_found(m, "no fact", full_read=True)  # which read it, whole and valid


def test_a_fact_naming_a_segment_with_no_form_is_refused() -> None:
    # Not a retained segment's start, yet above the oldest: no closed segment
    # of the manifest starts there, so the fact is refused as it is read (a
    # fact naming one below the oldest is history, see below).
    m = MemoryMedium()
    seg = rolled_log(m)
    medium_tools.append_record(
        m,
        _segment(seg.active),
        RecordType.SEGMENT_COMPACTED,
        encode_segment_compacted(SegmentCompacted(5, seg.second, bytes(32), 1)),
    )
    _refused_as_found(m, "segment 5: no closed segment in the manifest")


def _put_in_place(m: MemoryMedium, seg: Rolled, built: compacted.Built) -> None:
    """Segment 0's committed `.col` replaced on disk by `built`, a whole `.col` of
    other records, and its fact, in the active segment where no chain covers
    it yet, by one naming it. The seal refuses to commit such a `.col`, so
    no log writes this: damage, which recovery must refuse."""
    m.replace(compacted_name(0), with_offsets(built.records))
    size = m.size(compacted_name(0))
    fact = encode_segment_compacted(SegmentCompacted(0, seg.second, built.physical_hash, size))
    _patch(m, _segment(seg.active), RecordType.SEGMENT_COMPACTED, lambda _: fact)


def test_a_col_that_is_not_its_segment_is_refused() -> None:
    # Whole and hashing to its fact, yet another segment than the `.seg`
    # beside it: its chain hash is not the `.seg`'s. The seal refuses such a
    # `.col`; one put in the committed one's place on disk, its fact changed
    # with it, is recovery's to refuse.
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0)[:-1])
    log.begin_compaction(0)
    log.write_compaction(built.records)
    with pytest.raises(CompactionFailed, match="another segment"):
        log.seal_compaction()
    log.abort_compaction()
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()  # both forms: committed, not yet retired
    _put_in_place(m, seg, built)
    _refused_as_found(m, "is not the segment")


def test_a_fact_of_a_deleted_segment_is_history() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.audit([])
    _delete(log, 0)
    log.close()
    log = _recovered(m)
    assert log.segments()[0].start == seg.second
    assert log.compactable() == seg.second


@pytest.mark.parametrize("complete", [True, False])
def test_another_logs_col_refused(*, complete: bool) -> None:
    # A `.col` of another log beside our `.seg` is never deleted as ours,
    # whole or partial, as a catalog generation isn't: what isn't ours is
    # refused and left alone (docs/adr/0039, 0040).
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records if complete else built.records[:3])
    m = m.crash()
    _patch(m, compacted_name(0), RecordType.COL_HEADER, _other_log)
    _refused_as_found(m, "another log")


def test_another_logs_col_with_a_fact_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()
    _patch(m, compacted_name(0), RecordType.COL_HEADER, _other_log)
    _refused_as_found(m, "another log")


def test_a_col_only_segment_of_another_log_is_refused() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    compact(log, m, seg.second)
    log.close()
    # The second one: the oldest's head is read before the replay, this one's only by it.
    _patch(m, compacted_name(seg.second), RecordType.COL_HEADER, _other_log)
    _refused_as_found(m, "another log", full_read=True)
    # A local start doesn't read it; its first reader checks the header.
    _refused_at_first_read(m, seg.second, "belongs to another log")
    _verify_refuses(m, f"the .col of segment {seg.second} belongs to another log")


def test_a_col_saying_another_start_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.close()
    _patch(
        m,
        compacted_name(0),
        RecordType.COL_HEADER,
        lambda p: p[:17] + (5).to_bytes(8, "little") + p[25:],
    )
    _refused_as_found(m, "says it starts at 5", full_read=True)
    # A local start doesn't read it; its first reader checks the header.
    _refused_at_first_read(m, 0, "says it starts at 5")
    _verify_refuses(m, "the .col of segment 0 says it starts at 5")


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


def test_an_unfinished_col_with_a_fact_is_refused_and_closed() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    m = m.crash()  # committed, not yet retired: both forms
    m.replace(compacted_name(0), m.content(compacted_name(0))[:-1])
    _refused_as_found(m, "its .col is unfinished")
    spy = medium_tools.PortSpy(m)
    log = LogWriter(spy, segment_size=64)
    with pytest.raises(WALCorrupted):
        list(log.recover()[1])
    log.close()
    assert spy.left_open == []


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


def test_an_empty_col_only_segment_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    log.begin_compaction(0)
    m = m.crash()
    m.delete(_segment(0))
    # Its form is read by the full read alone; a local start, which doesn't
    # read segment 0, finds a `.col` no fact names.
    _refused_as_found(m, "empty", full_read=True)
    _refused_as_found(m, "segment 0 is only a .col, yet no fact says it was compacted")


def test_a_compacted_newest_segment_is_refused() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    # The `.seg` renamed: its base goes with it.
    m.replace(compacted_name(seg.active), m.content(_segment(seg.active)), seg.active)
    m.delete(_segment(seg.active))
    _refused_as_found(m, "newest")


def test_a_col_beside_a_seg_not_beginning_with_its_header_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    log.begin_compaction(0)
    log.write_compaction([(RecordType.COL_BLOCK, b"not a header")])
    m = m.crash()
    _refused_as_found(m, "header")


def test_retention_deletes_a_col() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.audit([])
    _delete(log, 0)
    assert compacted_name(0) not in m.names()
    assert log.segments()[0].start == seg.second
    log.close()


def _segment_twins() -> tuple[MemoryMedium, MemoryMedium]:
    """Two copies of a log whose oldest segment holds six series, each defined
    there and then sampled many times: one to keep as `.seg`, one to compact."""
    m = MemoryMedium()
    with open_memory_store(m, segment_size=4096) as s:
        for t in range(1, 120):
            s.append_batch(
                [({"__name__": "m", "i": str(i)}, t * 10 + i, t + i / 4) for i in range(6)]
            )
    return m, copy_of(m)


def test_delete_leaves_the_same_log_from_either_form(monkeypatch: pytest.MonkeyPatch) -> None:
    # The `.seg` is decoded whole for the catalog check; the `.col` skimmed
    # (compacted.skim), no block decoded, several blocks a series
    # (MAX_BLOCK_SAMPLES of 3). Either way the segment goes, and nothing else.
    monkeypatch.setattr(compacted, "MAX_BLOCK_SAMPLES", 3)
    seg_m, col_m = _segment_twins()
    seg_log, col_log = _recovered(seg_m), _recovered(col_m)
    assert col_log.compactable() == 0
    compact(col_log, col_m, 0)
    index = compacted.read_index(col_m.open(compacted_name(0)).recover(strict=True))
    assert len(index.blocks) > 2 * len({b.series_id for b in index.blocks})
    for log in (seg_log, col_log):
        log.audit([])
    _delete(seg_log, 0)
    _delete(col_log, 0)
    # The closed ones; the active segment of the compacted twin holds its fact too.
    assert seg_log.segments()[:-1] == col_log.segments()[:-1]
    assert seg_log.segments()[0].start > 0
    assert [n for n in seg_m.names() if n.startswith("wal/")] == [
        n for n in col_m.names() if n.startswith("wal/")
    ]


def test_delete_of_a_seg_holds_none_of_its_samples() -> None:
    # The `.col`'s counterpart below decodes no block; a `.seg` has no index
    # to skim, so its records are decoded, but streamed: the catalog check
    # keeps only definitions and drops, never the samples, which would cost
    # some 264 bytes each between two requests (hundreds of MB for a 64 MiB
    # segment) for nothing. Peak memory of the delete, against what holding
    # the segment's samples would take.
    m = MemoryMedium()
    samples = 30_000
    with open_test_store(m, segment_size=1 << 22) as s:
        for t in range(samples // 10):
            s.append_batch([({"__name__": "m", "i": str(i)}, t, float(t)) for i in range(10)])
    m = m.crash()
    with open_test_store(m, segment_size=1) as s:  # the next batch's round rolls
        s.append_batch([({"__name__": "m", "i": "0"}, samples, 0.0)])
    log = _recovered(m.crash())
    log.audit([])
    forget(log, 0)
    tracemalloc.start()
    try:
        log.delete_segment(0)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert log.segments()[0].start > 0  # it went
    # Holding them: about 264 B a sample, 7.9 MB here. Streaming: a record's.
    assert peak < samples * 264 // 10, peak
    log.close()


def test_delete_of_a_col_decodes_no_block(monkeypatch: pytest.MonkeyPatch) -> None:
    # Retention runs between requests, on ingest's one thread: deleting a `.col` reads its
    # index, RECORDS and FRAME (compacted.skim), never a block.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.audit([])

    def refuse(*_: object) -> NoReturn:
        raise AssertionError("a block was decoded")

    monkeypatch.setattr(compacted, "read_block", refuse)
    monkeypatch.setattr(compacted, "decode_block", refuse)
    _delete(log, 0)
    assert compacted_name(0) not in m.names()


def test_delete_of_a_col_with_a_damaged_index_deletes_nothing() -> None:
    # The cheap checks hold: an index out of order (resealed, so the
    # physical hash agrees) raises before anything is deleted.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.audit([])
    col = list(m.open(compacted_name(0)).recover(strict=True))
    entries = list(compacted.read_index(col).blocks)
    forged = [*entries, entries[-1]]  # a block named twice
    body = [(t, p) for _, t, p in col[:-1] if t != RecordType.COL_INDEX]
    body += stream_records(RecordType.COL_INDEX, compacted.encode_index(forged))
    index_offset = sum(HEADER_SIZE + len(p) for t, p in body if t != RecordType.COL_INDEX)
    hasher = hashlib.sha256()
    for record in with_offsets(body):
        hash_record(hasher, *record)
    count = sum(1 for t, _ in body if t == RecordType.COL_INDEX)
    end = (RecordType.COL_END, struct.pack("<QI32s", index_offset, count, hasher.digest()))
    m.replace(compacted_name(0), with_offsets([*body, end]))
    _forget(log, 0)
    with pytest.raises(WALCorrupted, match="out of order"):
        log.delete_segment(0)
    assert compacted_name(0) in m.names()


def test_begin_refuses_a_col_that_is_already_there() -> None:
    # Holds by construction: recovery deletes every `.col` no fact names,
    # and one job is open at a time. A `.col` found anyway would have the
    # builder's records appended after whatever it holds, a file whose
    # physical hash could still come out right for the records this log
    # wrote. Refused, before anything is written, and the file left as found.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    stray = m.open(compacted_name(0))
    list(stray.recover())
    stray.append(RecordType.COL_HEADER, b"left over")
    before = medium_tools.files(m)
    with pytest.raises(RuntimeError, match="already holds"):
        log.begin_compaction(0)
    assert medium_tools.files(m) == before
    assert log.compactable() == 0  # no job opened


def test_size_counts_a_partial_col() -> None:
    # A disk limit counts what the disk holds, so a `.col` being written
    # counts from its first record, beside the `.seg` it will replace: for
    # the length of a job, a segment takes up to its `.seg` plus its `.col`.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    before = log.size()
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records[:3])
    assert log.size() == before + m.size(compacted_name(0)) > before
    assert log.size() == sum(m.size(n) for n in m.names() if n != AUDIT)


def test_delete_aborts_open_compaction() -> None:
    # Retention wins: the segment under compaction goes, its partial `.col` with it.
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records[:3])
    log.audit([])
    _delete(log, 0)
    assert [n for n in m.names() if n.startswith("wal/")] == [
        _segment(s) for s in (seg.second, seg.hot, seg.active)
    ]
    assert log.compactable() == seg.second
    log.close()
    assert _recovered(m).segments()[0].start == seg.second


def test_delete_leaves_a_compaction_of_another_segment_open() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    compact(log, m, 0)
    log.begin_compaction(seg.second)
    log.audit([])
    _delete(log, 0)
    assert compacted_name(seg.second) in m.names()
    assert log.compactable() is None  # still open


def test_abort_deletes_the_col_and_is_a_no_op_without_one() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    log.abort_compaction()
    found = medium_tools.files(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records)
    log.abort_compaction()
    assert medium_tools.files(m) == found
    assert log.compactable() == 0


def test_a_segment_longer_than_a_col_may_hold_stays_a_seg(monkeypatch: pytest.MonkeyPatch) -> None:
    m = MemoryMedium()
    seg = rolled_log(m)  # two compactable closed segments, then the hot tail
    first_span, second_span = seg.second - seg.first, seg.hot - seg.second
    assert first_span < second_span  # what the cases below rely on
    log = _recovered(m)
    monkeypatch.setattr(compacted, "MAX_COL_SPAN", first_span - 1)
    assert log.compactable() is None  # both too long: skipped, not refused
    monkeypatch.setattr(compacted, "MAX_COL_SPAN", first_span)  # the first just fits
    assert log.compactable() == 0
    compact(log, m, 0)
    assert log.compactable() is None  # the second's longer span stays a .seg


def test_begin_compaction_takes_only_the_compactable_segment() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    for start in (seg.second, seg.hot, seg.active, 5):
        with pytest.raises(ValueError, match="compactable"):
            log.begin_compaction(start)
    log.begin_compaction(0)
    assert log.compactable() is None  # one at a time
    with pytest.raises(ValueError, match="compactable"):
        log.begin_compaction(0)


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


def test_begin_compaction_before_recovery_is_refused() -> None:
    with pytest.raises(RuntimeError, match="recovered"):
        LogWriter(MemoryMedium()).begin_compaction(0)


def test_write_seal_and_retire_need_an_open_compaction() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    found = medium_tools.files(m)
    with pytest.raises(ValueError, match="no compaction"):
        log.write_compaction([(RecordType.COL_HEADER, b"")])
    with pytest.raises(ValueError, match="no compaction"):
        log.seal_compaction()
    with pytest.raises(ValueError, match="no sealed compaction"):
        log.retire_segment(0)
    assert medium_tools.files(m) == found


def test_nothing_is_written_after_the_end() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records[:-1])
    found = medium_tools.files(m)
    with pytest.raises(ValueError, match="after"):
        log.write_compaction([built.records[-1], built.records[-1]])
    assert medium_tools.files(m) == found
    log.write_compaction(built.records[-1:])
    with pytest.raises(ValueError, match="after"):
        log.write_compaction([(RecordType.COL_INDEX, b"")])
    assert log.seal_compaction() == (built.physical_hash, m.size(compacted_name(0)))


def test_seal_refuses_a_col_without_its_end() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    with pytest.raises(CompactionFailed, match="no end"):
        log.seal_compaction()
    log.write_compaction(built.records[:-1])
    with pytest.raises(CompactionFailed, match="no end"):
        log.seal_compaction()


@pytest.mark.parametrize(
    "end",
    [lambda p: p[:-1] + bytes([p[-1] ^ 1]), lambda p: p + b"x"],
    ids=["another hash", "malformed"],
)
def test_seal_refuses_an_end_that_is_not_the_records_written(
    end: Callable[[bytes], bytes],
) -> None:
    # The physical hash is of the file as written: a COL_END that doesn't
    # hash what this log appended is not the builder's file.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    rtype, payload = built.records[-1]
    log.write_compaction([*built.records[:-1], (rtype, end(payload))])
    with pytest.raises(CompactionFailed, match="end"):
        log.seal_compaction()


def _ended(records: list[tuple[int, bytes]], end: bytes) -> list[tuple[int, bytes]]:
    """`records` (a `.col`'s, without its COL_END) and a COL_END hashing them as
    written from offset 0, its index fields `end`'s: a file whose seal checks
    pass up to its header."""
    digest, offset = hashlib.sha256(), 0
    for rtype, payload in records:
        hash_record(digest, offset, rtype, payload)
        offset += HEADER_SIZE + len(payload)
    index_offset, count, _ = struct.unpack("<QI32s", end)
    return [
        *records,
        (RecordType.COL_END, struct.pack("<QI32s", index_offset, count, digest.digest())),
    ]


@pytest.mark.parametrize("header", ["not a header", "another chain"])
def test_seal_refuses_a_col_whose_header_is_not_the_manifest_s_segment(header: str) -> None:
    # The end hashes what was written, so only the header can tell: the
    # chain hash it carries must be the one the manifest lists for the
    # segment (the builder read another segment), and it must be a header.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    (rtype, payload), *rest, (_, end) = built.records
    if header == "not a header":
        rtype = RecordType.COL_INDEX
    else:
        payload = payload[:-32] + bytes(32)  # the chain hash, its last field
        assert compacted.read_header((0, rtype, payload)).chain_hash == bytes(32)
    log.begin_compaction(0)
    log.write_compaction(_ended([(rtype, payload), *rest], end))
    with pytest.raises(CompactionFailed, match="of segment 0"):
        log.seal_compaction()


def test_seal_refuses_a_segment_retention_removed_since_begin() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records)
    _forget(log, 0)
    with pytest.raises(CompactionFailed, match="left the manifest"):
        log.seal_compaction()


def test_retire_needs_the_durable_fact_of_this_col() -> None:
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    digest = seal(log, m, 0)
    with pytest.raises(ValueError, match="no sealed compaction"):
        log.retire_segment(seg.second)
    with pytest.raises(ValueError, match="SegmentCompacted"):
        log.retire_segment(0)  # the fact first: without it, recovery keeps the `.seg`
    assert _segment(0) in m.names()
    compacted_fact(log, 0, digest)
    log.retire_segment(0)
    assert _segment(0) not in m.names()


def test_retire_before_seal_is_refused() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    log.begin_compaction(0)
    with pytest.raises(ValueError, match="no sealed compaction"):
        log.retire_segment(0)


def test_append_refuses_a_compacted_fact_recovery_would_refuse() -> None:
    # A fact is written only for the sealed `.col` it commits: recovery
    # refuses one whose `.col` is missing, unfinished or of another hash, so
    # writing it would turn a caller's bug into a log that never starts.
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    found = medium_tools.files(m)

    def refused(fact: SegmentCompacted, match: str) -> None:
        before = medium_tools.files(m)
        with pytest.raises(ValueError, match=match):
            log.append(fact)
        assert medium_tools.files(m) == before

    refused(SegmentCompacted(0, seg.second, bytes(32), 1), "no sealed compaction")  # none open
    assert medium_tools.files(m) == found
    built = compacted.build(log.log_id, 0, segment_records(m, 0))
    log.begin_compaction(0)
    log.write_compaction(built.records[:-1])
    refused(
        SegmentCompacted(0, seg.second, built.physical_hash, 1), "no sealed compaction"
    )  # unsealed
    log.write_compaction(built.records[-1:])
    digest, size = log.seal_compaction()
    refused(
        SegmentCompacted(seg.second, seg.hot, digest, size), "no sealed compaction"
    )  # another segment
    refused(SegmentCompacted(0, seg.second - 1, digest, size), "end")  # not its end
    refused(SegmentCompacted(0, seg.second, bytes(32), size), "hash")  # not the `.col`'s
    refused(SegmentCompacted(0, seg.second, digest, size - 1), "size")  # not the `.col`'s
    refused(SegmentCompacted(seg.active, seg.active + 9, digest, size), "manifest")  # open
    log.append(SegmentCompacted(0, seg.second, digest, size))
    refused(SegmentCompacted(0, seg.second, digest, size), "already")


def test_abort_after_a_durable_fact_is_refused() -> None:
    # Committed: the `.col` holds the segment now (recovery keeps it by the
    # fact), so deleting it would leave a fact without its `.col`.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    found = medium_tools.files(m)
    with pytest.raises(ValueError, match="committed"):
        log.abort_compaction()
    assert medium_tools.files(m) == found
    log.retire_segment(0)  # still open: the commit finishes
    assert log.segments()[0].compacted


def test_a_col_only_segment_that_breaks_the_chain_is_refused() -> None:
    # A `.col` whole and consistent in itself, committed and retired, but of
    # other records than the segment the next one follows: its chain hash is
    # not the second segment's PREV_HASH.
    m = MemoryMedium()
    seg = rolled_log(m)
    log = _recovered(m)
    records = segment_records(m, 0)
    i = max(i for i, r in enumerate(records) if r[1] == RecordType.EVENTS)
    lsn, rtype, payload = records[i]
    records[i] = (lsn, rtype, payload[:-1] + bytes([payload[-1] ^ 1]))  # a sample's value
    built = compacted.build(log.log_id, 0, records)
    log.begin_compaction(0)
    log.write_compaction(built.records)
    with pytest.raises(CompactionFailed, match="another segment"):
        log.seal_compaction()
    log.abort_compaction()
    compact(log, m, 0)
    log.close()
    _put_in_place(m, seg, built)
    _refused_as_found(m, "does not follow", full_read=True)
    # The chain is the full read's to check (`verify`): a local start, and
    # its first reader, take the `.col` as its fact names it.
    _served_unread(m, 0)
    _verify_refuses(m, "does not follow")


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


def test_close_closes_an_open_compaction() -> None:
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    log.begin_compaction(0)
    log.close()
    assert compacted_name(0) in m.names()  # left for recovery to delete
    _recovered(m)
    assert compacted_name(0) not in m.names()


@pytest.mark.parametrize("crash", [None, "clean", "torn"])
def test_delete_of_a_committed_compaction_survives_a_crash_between_its_deletes(
    crash: str | None,
) -> None:
    # Its fact durable, its `.seg` not yet retired: the `.col` holds, so the
    # `.seg` must go first. The `.col` first would leave, after a crash, a
    # fact whose `.col` is missing, a log recovery refuses.
    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    compacted_fact(log, 0, seal(log, m, 0))
    log.audit([])
    _forget(log, 0)
    if crash is None:
        log.delete_segment(0)
        assert not {_segment(0), compacted_name(0)} & set(m.names())
        return
    m.fail_after(1, torn=crash == "torn", deletes=True)
    with pytest.raises(SimulatedCrash):
        log.delete_segment(0)
    log = _recovered(m.crash())
    assert log.segments()[0].start == 0
    assert log.segments()[0].compacted
