"""A tenant's log: WAL segments and the series catalog over a medium (docs/adr/0025)."""

import hashlib

import pytest

from gregoreo import open_memory_store
from gregoreo.application import TimeSeriesStore
from gregoreo.domain import (
    Delivered,
    Delivery,
    Labels,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.domain.checks import CheckState, ThresholdCheck
from gregoreo.domain.delivery import Receipt
from gregoreo.infrastructure.audit_log import AUDIT
from gregoreo.infrastructure.event_log import RecordType, decode_record
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import (
    FRAMING,
    CatalogHeader,
    TenantLog,
    catalog_name,
    decode_catalog,
    decode_catalog_end,
    decode_catalog_header,
    encode_catalog,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted
from tests.faults import for_each_failure

CPU = {"__name__": "cpu"}
# The first catalog generation (docs/adr/0030); nothing here compacts it.
CATALOG = catalog_name(0)


def _segment(start: int) -> str:
    return f"wal/{start:020d}.seg"


def _recovered(m: MemoryMedium, segment_size: int = 64) -> TenantLog:
    log = TenantLog(m, segment_size=segment_size)
    list(log.recover()[1])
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


def test_lsns_are_global_across_segments():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        lsns = [s.append(CPU, t, float(t)) for t in (1, 2, 3)]
    log = _recovered(m)
    segments = log.segments()
    # A segment is named by its first LSN, and each starts where the one
    # before it ended: the LSN is the byte offset in the whole log.
    assert segments[0].start == 0
    for prev, nxt in zip(segments, segments[1:], strict=False):
        assert nxt.start == prev.end
    assert [i.name for i in segments] == [_segment(i.start) for i in segments]
    assert [n for n in m.names() if n.startswith("wal/")] == [i.name for i in segments]
    assert len(segments) == 3
    # Every sample's LSN is where its event really is.
    samples = [r.lsn for r in log.read() if isinstance(r.event, SampleAppended)]
    assert samples == lsns
    assert lsns[1] >= segments[1].start


def test_a_segment_may_exceed_the_limit_by_one_batch():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        s.append_batch([({"__name__": f"s{i}"}, 1, 1.0) for i in range(10)])
    log = _recovered(m)
    first, active = log.segments()
    # Rolling happens between batches, never inside one: the whole batch is
    # in the first segment, far past the limit, and the next one has no events.
    assert first.end - first.start > 64
    assert active.start == first.end
    assert list(log.read(active.start)) == []


def test_a_segment_rolls_only_once_it_reaches_the_limit():
    m = MemoryMedium()
    log = _recovered(m, segment_size=1 << 20)
    store = TimeSeriesStore(log)
    store.append(CPU, 1, 1.0)
    assert not log.roll(lambda lsn: pytest.fail("no snapshot without a roll"))
    assert len(log.segments()) == 1


def test_segment_size_must_be_positive():
    with pytest.raises(ValueError):
        TenantLog(MemoryMedium(), segment_size=0)


def test_the_store_rolls_once_per_batch_after_its_delivery_round():
    calls = []

    class Spy(TenantLog):
        def append_encoded(self, batch):
            calls.append("events")
            return super().append_encoded(batch)

        def append(self, event):
            calls.append("delivered")
            return super().append(event)

        def roll(self, snapshot):
            calls.append("roll")
            return super().roll(snapshot)

    class Notifier:
        def notify(self, transition):
            return []

    check = ThresholdCheck("hot", CPU, threshold=10)
    store = TimeSeriesStore(Spy(MemoryMedium()), [check], Notifier())
    calls.clear()
    store.append(CPU, 1, 1.0)
    assert calls == ["events", "roll"]  # no transition, no delivery round
    calls.clear()
    store.append(CPU, 2, 99.0)
    # Never inside a batch or a round, and after the round: the snapshot
    # taken at the roll holds the state after the whole batch and its
    # delivery (docs/adr/0027).
    assert calls == ["events", "delivered", "roll"]


def test_delivered_records_go_to_the_active_segment():
    m = MemoryMedium()
    log = _recovered(m)
    delivery = Delivery("hot", "v1", Labels(()), 17, CheckState.FIRING, "ops", "", "", "", 7)
    end = log.segments()[-1].end  # after the header and the snapshot
    written = log.append(Delivered(17, (delivery,)))
    assert written == [Recorded(end, Delivered(17, (delivery,)))]
    log.close()
    assert [r.event for r in _recovered(m).read()] == [Delivered(17, (delivery,))]


def test_gap_between_segments_is_corruption():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    m.delete(_recovered(m).segments()[1].name)
    with pytest.raises(WalCorrupted):
        _recovered(m)


def test_damaged_tail_of_a_closed_segment_is_corruption():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    first = _recovered(m).segments()[0]
    # The closed segment's last record is gone (cut as invalid, say): its
    # end no longer meets the next segment's start, data was lost.
    m._files[first.name].entries.pop()
    with pytest.raises(WalCorrupted):
        _recovered(m)


def test_garbage_after_a_closed_segment_is_corruption_and_left_alone():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    first = _recovered(m).segments()[0]
    # Only the active segment can be torn by a crash: nobody writes to a
    # closed one. Bytes after its last record are damage, not a torn tail.
    m.tear(first.name)
    size = m.size(first.name)
    with pytest.raises(WalCorrupted):
        _recovered(m)
    assert m.size(first.name) == size


def test_torn_tail_of_the_active_segment_is_cut():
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


def test_read_from_a_position_starts_in_the_right_segment():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        lsns = [s.append(CPU, t, float(t)) for t in (1, 2, 3)]
    log = _recovered(m)
    # `start` is a record's LSN, as for WalEventLog: here the second segment's.
    assert [r.lsn for r in log.read(log.segments()[1].start)] == lsns[1:]
    assert list(log.read(log.segments()[-1].end)) == []


# --- the catalog ----------------------------------------------------------


def test_definitions_survive_deleting_their_segment():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    log.delete_segment(log.segments()[0].start)
    log.close()
    with open_memory_store(m, segment_size=64) as s:
        assert [x.timestamp for _, _, x in s.latest(CPU)] == [3]
        s.append(CPU, 4, 4.0)  # same series, no new definition
    assert len(_catalog(m)) == 1


def test_read_yields_catalog_definitions_of_deleted_segments():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    log.delete_segment(0)
    # A projection subscribing now still learns the series, from the catalog.
    events = [r.event for r in log.read()]
    assert events[0] == SeriesDefined(SeriesId(1), Labels.of(CPU))
    assert [type(e) for e in events[1:]] == [SampleAppended]
    assert [r.event for r in log.read(log.segments()[0].start)] == events[1:]


def test_new_series_ids_continue_after_catalog_only_definitions():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        s.append({"__name__": "a"}, 1, 1.0)
        s.append({"__name__": "b"}, 1, 1.0)
    log = _recovered(m)
    while len(log.segments()) > 1:
        log.delete_segment(log.segments()[0].start)
    log.close()
    with open_memory_store(m, segment_size=64) as s:
        s.append({"__name__": "c"}, 1, 1.0)
        assert [sid for sid, _, _ in s.latest({"__name__": "c"})] == [SeriesId(3)]


def test_crash_between_wal_and_catalog_is_reconciled():
    for torn in (False, True):
        m = MemoryMedium()
        with open_memory_store(m) as s:
            m.fail_after(2, torn=torn)  # write 1: the WAL record, write 2: the catalog
            with pytest.raises(Exception):  # noqa: B017 - SimulatedCrash, then a dead medium
                s.append(CPU, 1, 1.0)
        m = m.crash()
        assert _catalog(m) == {}
        _recovered(m)
        assert list(_catalog(m).values()) == [SeriesDefined(SeriesId(1), Labels.of(CPU))]
        assert _catalog(m) == _segment_definitions(m)


def test_catalog_ahead_of_the_log_is_corruption():
    m = MemoryMedium()
    _recovered(m).close()
    catalog = m.open(CATALOG)
    list(catalog.recover())
    bogus = SeriesDefined(SeriesId(1), Labels.of(CPU))
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(HEADER_SIZE, bogus)]))
    with pytest.raises(WalCorrupted):
        _recovered(m)


def test_catalog_disagreeing_with_the_log_is_corruption():
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    (lsn,) = _catalog(m)
    other = SeriesDefined(SeriesId(9), Labels.of({"__name__": "mem"}))
    header, end = m._files[CATALOG].entries[:2]
    m.delete(CATALOG)
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(header[1], header[2])
    catalog.append(end[1], end[2])
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(lsn, other)]))
    with pytest.raises(WalCorrupted):
        _recovered(m)


def test_a_definition_twice_in_the_catalog_is_corruption():
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    ((lsn, definition),) = _catalog(m).items()
    catalog = m.open(CATALOG)
    list(catalog.recover())
    catalog.append(RecordType.DEFINITIONS, encode_catalog([(lsn, definition)]))
    with pytest.raises(WalCorrupted):
        _recovered(m)


def test_catalog_records_of_another_type_are_corruption():
    with pytest.raises(WalCorrupted):
        decode_catalog(RecordType.EVENTS, encode_catalog([(0, _definition(1))]))
    with pytest.raises(WalCorrupted):
        decode_catalog(RecordType.DEFINITIONS, b"")
    with pytest.raises(WalCorrupted):
        decode_catalog(RecordType.DEFINITIONS, b"\x00" * 7)


def _definition(i: int, size: int = 1) -> SeriesDefined:
    return SeriesDefined(SeriesId(i), Labels.of({"n" * size: f"{i:0{size}d}"}))


def test_definitions_that_fill_a_record_are_cataloged_in_several():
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


def test_a_definition_the_catalog_cant_hold_is_refused_before_writing():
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


def test_delete_segment_refuses_a_segment_with_uncataloged_definitions():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    # Can't happen through the public API (recovery reconciles first); a bug
    # that made it happen must not turn into deleted series.
    log._cataloged.clear()
    first = log.segments()[0]
    with pytest.raises(RuntimeError, match="catalog lacks"):
        log.delete_segment(first.start)
    assert first.name in m.names()


def test_delete_segment_refuses_the_active_one_and_all_but_the_oldest():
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
    log.delete_segment(first.start)
    assert log.segments() == [second, active]
    assert first.name not in m.names()


def test_an_empty_medium_gets_a_first_segment_at_zero():
    m = MemoryMedium()
    log = _recovered(m)
    [first] = log.segments()
    assert (first.start, first.name) == (0, _segment(0))
    assert list(log.read()) == []  # a header and an empty snapshot, no events
    assert sorted(m.names()) == sorted([AUDIT, CATALOG, _segment(0)])


def test_closing_before_recovery_is_harmless():
    TenantLog(MemoryMedium()).close()


def test_open_memory_store_passes_the_clock_and_closes_on_failure():
    m = MemoryMedium()
    check = ThresholdCheck("hot", CPU, threshold=10)

    class Notifier:
        def notify(self, transition):
            return [Receipt("ops", "", "")]

    with open_memory_store(m, [check], Notifier(), clock=lambda: 42) as s:
        s.append(CPU, 1, 99.0)
    log = _recovered(m)
    (delivered,) = [r.event for r in log.read() if isinstance(r.event, Delivered)]
    assert delivered.deliveries[0].at == 42
    with pytest.raises(ValueError, match="duplicate"):
        open_memory_store(m, [check, ThresholdCheck("hot", CPU, threshold=1)])


# --- a failure at every write ---------------------------------------------


def _check_recovery(returned: list[tuple[int, int]]):
    """The invariants after any crash: see the module docstring of faults.py."""

    def check(m: MemoryMedium) -> None:
        log = TenantLog(m, segment_size=64)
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


def test_every_write_failure_recovers_samples_and_catalog():
    returned: list[tuple[int, int]] = []

    def scenario(m: MemoryMedium) -> None:
        returned.clear()
        log = TenantLog(m, segment_size=64)
        store = TimeSeriesStore(log)
        for t in (1, 2, 3):
            for name in ("a", "b"):
                store.append({"__name__": name}, t, float(t))
                returned.append((1 if name == "a" else 2, t))
        store.append_batch([({"__name__": f"x{i}"}, 1, 1.0) for i in range(3)])
        returned.extend((i, 1) for i in (3, 4, 5))
        log.delete_segment(log.segments()[0].start)
        store.append({"__name__": "a"}, 4, 4.0)
        returned.append((1, 4))
        store.close()

    assert for_each_failure(scenario, _check_recovery(returned)) > 10


def test_every_write_failure_during_reconciliation_recovers():
    # Recovery writes too (the definitions the catalog missed), so a crash
    # in the middle of it must leave a state the next recovery repairs.
    def scenario(m: MemoryMedium) -> None:
        log = _recovered(m)
        # Records written to the WAL alone, as a crash before the catalog leaves them.
        for i in range(1, 4):
            log._write(RecordType.EVENTS, TenantLog.encode([_definition(i)]).data)
        list(TenantLog(m, segment_size=64).recover()[1])

    def check(m: MemoryMedium) -> None:
        list(TenantLog(m, segment_size=64).recover()[1])
        assert _catalog(m) == _segment_definitions(m)

    # Creating the log (catalog header and end, the audit's header, segment
    # header, snapshot, its end), three WAL records, then one catalog record
    # for all three definitions: repaired once every segment has passed its
    # checks.
    assert for_each_failure(scenario, check) == 6 + 3 + 1


# --- catalog generations (docs/adr/0030) ----------------------------------------


def test_a_new_log_begins_catalog_generation_zero_with_an_empty_base():
    m = MemoryMedium()
    log = TenantLog(m, new_log_id=lambda: bytes(range(16)))
    list(log.recover()[1])
    assert CATALOG == "series.00000000000000000000.catalog"
    assert sorted(m.names()) == sorted([AUDIT, CATALOG, _segment(0)])
    header, end = m.open(CATALOG).recover()
    assert decode_catalog_header(header[1], header[2]) == CatalogHeader(bytes(range(16)), 0)
    assert decode_catalog_end(end[1], end[2]) == (0, hashlib.sha256().digest())
    assert log.next_series_id() == 0


def test_catalog_header_and_end_round_trip_and_refuse_the_wrong_type_or_size():
    # Also fuzzed (tests/test_fuzz_decoders.py); here so coverage never
    # depends on what the fuzzer happens to draw.
    header = CatalogHeader(bytes(range(16)), 2**64 - 1)
    payload = encode_catalog_header(header)
    assert decode_catalog_header(RecordType.CATALOG_HEADER, payload) == header
    with pytest.raises(WalCorrupted, match="does not begin"):
        decode_catalog_header(RecordType.EVENTS, payload)
    with pytest.raises(WalCorrupted, match="bad catalog header"):
        decode_catalog_header(RecordType.CATALOG_HEADER, bytes(16))  # the old layout
    end = encode_catalog_end(3, bytes(range(32)))
    assert decode_catalog_end(RecordType.CATALOG_END, end) == (3, bytes(range(32)))
    with pytest.raises(WalCorrupted, match="not a catalog end"):
        decode_catalog_end(RecordType.DEFINITIONS, end)
    with pytest.raises(WalCorrupted, match="bad catalog end"):
        decode_catalog_end(RecordType.CATALOG_END, end[:-1])
    with pytest.raises(ValueError):
        encode_catalog_header(CatalogHeader(b"short", 0))
    with pytest.raises(ValueError):
        encode_catalog_end(0, b"short")


def test_compaction_writes_nothing_when_no_definition_can_leave():
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        for t in (1, 2, 3):
            s.append(CPU, t, float(t))
    log = _recovered(m)
    log.delete_segment(log.segments()[0].start)  # no drop: every series lives
    before = {name: list(f.entries) for name, f in m._files.items()}
    assert log.compact_catalog(2) is False
    assert {name: list(f.entries) for name, f in m._files.items()} == before
