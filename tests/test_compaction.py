"""Segment compaction in `LogWriter` (docs/adr/0040): the `.col` it writes, seals and
commits, the forms a recovery finds and refuses, and deletion beside an open job."""

import hashlib
import struct
import tracemalloc
import weakref
from collections.abc import Callable
from dataclasses import replace
from typing import NoReturn

import pytest

from gregoreo.facts.domain import Recorded, SegmentCompacted
from gregoreo.facts.domain.events import CompactionFailed
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    encode_segment_compacted,
    hash_record,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import compacted_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools
from tests.log_tools import (
    CPU,
    Rolled,
    compact,
    compacted_fact,
    end_of,
    rolled_log,
    seal,
    segment_records,
)
from tests.log_tools import delete_first as _delete
from tests.log_tools import patch as _patch
from tests.log_tools import recovered as _recovered
from tests.log_tools import refused_as_found as _refused_as_found
from tests.log_tools import segment_file as _segment
from tests.log_tools import verify_refuses as _verify_refuses
from tests.stores import events_from, forget, locked_reader, open_test_store
from tests.stores import forget as _forget
from tests.test_compacted import stream_records, with_offsets
from tests.test_quarantine import copy_of

# --- compacted segments (.col) ----------------------------------------------
#
# docs/adr/0040, "Who builds, who writes, who commits" and "Recovery: the fact
# decides". The log's half: it writes a `.col` beside the `.seg` (begin, write,
# seal), the store appends the SegmentCompacted fact (here the tests do,
# through `append`, as the store appends RetentionForced), and the log retires
# the `.seg`. Recovery accepts either form, and settles a segment with both by
# the fact.


def _events(m: MemoryMedium) -> list[Recorded]:
    log = _recovered(m)
    try:
        return list(log.replay(0))
    finally:
        log.close()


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
    log = LogWriter(
        m, segment_size=64, new_reader=locked_reader(full_read=True)
    )  # segment 0 is older than the hot tail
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
    log = LogWriter(
        m, segment_size=64, new_reader=locked_reader(full_read=True)
    )  # segment 0 is older than the hot tail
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
    spy = medium_tools.PortSpy(m)
    log = _recovered(spy)
    stray = m.open(compacted_name(0))
    list(stray.recover())
    stray.append(RecordType.COL_HEADER, b"left over")
    before = medium_tools.files(m)
    spy.calls.clear()
    with pytest.raises(RuntimeError, match="already holds"):
        log.begin_compaction(0)
    assert spy.calls == ["names"]  # nor opened: no job would close it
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


def test_an_abort_whose_delete_fails_is_over() -> None:
    # The `.col` left is the next start's to delete. The job is not open any
    # more: closing the log finds nothing of it, and a second abort is nothing.
    m = MemoryMedium()
    rolled_log(m)
    spy = medium_tools.PortSpy(m)
    log = _recovered(spy)
    log.begin_compaction(0)
    spy.fail_at(len(["close", "delete"]))
    with pytest.raises(OSError, match=f"injected at delete {compacted_name(0)}"):
        log.abort_compaction()
    assert log.compactable() == 0
    spy.changes.clear()
    log.abort_compaction()
    assert spy.changes == []
    log.close()
    assert spy.left_open == spy.closed_again == []
    _recovered(m).close()
    assert compacted_name(0) not in m.names()


def test_a_retire_whose_delete_fails_is_over() -> None:
    # Committed: the segment is its `.col`'s, and the `.seg` left is the next
    # start's to delete. The next segment can be compacted meanwhile.
    m = MemoryMedium()
    rolled = rolled_log(m)
    spy = medium_tools.PortSpy(m)
    log = _recovered(spy)
    compacted_fact(log, 0, seal(log, m, 0))
    spy.fail_at(len(["close", "delete"]))
    with pytest.raises(OSError, match=f"injected at delete {_segment(0)}"):
        log.retire_segment(0)
    assert log.segments()[0].compacted
    assert log.compactable() == rolled.second
    log.abort_compaction()  # nothing to abort, where a committed job is refused
    log.close()
    assert spy.left_open == spy.closed_again == []
    _recovered(m).close()
    assert _segment(0) not in m.names()


def test_no_fact_is_kept_of_a_deleted_segment() -> None:
    # A log that compacts and deletes for years: a segment's fact goes with it.
    class Watched(SegmentCompacted):
        __slots__ = ("__weakref__",)

    m = MemoryMedium()
    rolled_log(m)
    log = _recovered(m)
    fact = Watched(0, end_of(log, 0), *seal(log, m, 0))
    kept = weakref.ref(fact)
    log.append(fact)
    log.audit([])
    log.retire_segment(0)
    del fact
    assert kept() is not None
    _delete(log, 0)
    assert kept() is None
    log.close()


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


def _nothing_is_committed_of(log: LogWriter, m: MemoryMedium, physical_hash: bytes) -> None:
    """After a refused seal, no fact makes its `.col` hold the segment, not even one
    that says all the `.col` does: the `.seg` is the only good copy."""
    fact = SegmentCompacted(0, end_of(log, 0), physical_hash, m.size(compacted_name(0)))
    before = medium_tools.files(m)
    with pytest.raises(ValueError, match=r"no sealed compaction|no closed segment in the manifest"):
        log.append(fact)
    with pytest.raises(ValueError, match="no sealed compaction"):
        log.retire_segment(0)
    assert medium_tools.files(m) == before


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
    _nothing_is_committed_of(log, m, built.physical_hash)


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
    _nothing_is_committed_of(log, m, end(payload)[-32:])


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
    records = _ended([(rtype, payload), *rest], end)
    log.write_compaction(records)
    with pytest.raises(CompactionFailed, match="of segment 0"):
        log.seal_compaction()
    _nothing_is_committed_of(log, m, records[-1][1][-32:])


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
    _nothing_is_committed_of(log, m, built.physical_hash)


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
