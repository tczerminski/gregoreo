"""The series catalog as `LogWriter` keeps it (docs/adr/0025, docs/adr/0030): what it
holds, its repair from the WAL, its generations, and what a deletion asks of it."""

import hashlib

import pytest

from gregoreo.facts.domain import (
    Labels,
    RetentionForced,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.catalog import (
    CatalogHeader,
    decode_catalog,
    decode_catalog_end,
    decode_catalog_header,
    encode_catalog,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools
from tests.log_tools import CATALOG, CPU, MEM, compact
from tests.log_tools import cataloged as _catalog
from tests.log_tools import definition as _definition
from tests.log_tools import delete_first as _delete
from tests.log_tools import recovered as _recovered
from tests.log_tools import segment_definitions as _segment_definitions
from tests.log_tools import segment_file as _segment
from tests.stores import events_from, log_of, open_test_store, whole_records, writer_of
from tests.stores import forget as _forget
from tests.test_compacted import with_offsets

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


def test_a_repaired_definition_lets_its_segment_go() -> None:
    # A deletion asks whether the catalog holds what the segment defines: what a
    # start's repair appended counts, though no write of this process did it.
    # In the active segment, not closed yet: only there may the catalog lack one.
    m = MemoryMedium()
    with open_memory_store(m) as s:
        s.append(CPU, 1, 1.0)
    m.replace(CATALOG, m.content(CATALOG)[:-1])  # its definition never got there
    store = open_test_store(m, segment_size=64)
    for t in (2, 3, 4):
        store.append(CPU, t, float(t))
    log = writer_of(store)
    _delete(log, log.segments()[0].start)
    assert _segment(0) not in m.names()
    assert [e.series_id for e in _catalog(m).values()] == [1]
    store.close()


def test_a_repaired_drop_takes_its_series_out_of_the_catalog() -> None:
    m = MemoryMedium()
    with open_memory_store(m, segment_size=64) as s:
        s.append(CPU, 1, 1.0)
        s.append(MEM, 1, 1.0)
        s.drop_series(CPU, "gone")
    *held, drop = whole_records(m, CATALOG)
    assert drop[1] == RecordType.CATALOG_DROPS
    m.replace(CATALOG, held)  # the drop never got there
    store = open_test_store(m, segment_size=64)
    dropped = next(r.lsn for r in log_of(store).replay(0) if isinstance(r.event, SeriesDropped))
    log = writer_of(store)
    t = 2
    while log.segments()[0].start <= dropped:
        store.append(MEM, t, 1.0)
        t += 1
        if len(log.segments()) > 1:
            _delete(log, log.segments()[0].start)
    assert log.compact_catalog(3) is True
    [generation] = medium_tools.generations(m)
    left = [r for r in whole_records(m, generation) if r[1] == RecordType.DEFINITIONS]
    assert [e.series_id for _, rtype, p in left for _, e in decode_catalog(rtype, p)] == [2]
    store.close()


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
