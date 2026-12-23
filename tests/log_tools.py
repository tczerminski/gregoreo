"""Logs of a few segments for the tests of `LogWriter` and of its compactions, and what
their files hold, read back from the medium."""

from collections.abc import Callable
from typing import NamedTuple

import pytest

from gregoreo.facts.domain import Labels, SegmentCompacted, SeriesDefined, SeriesId
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.catalog import catalog_name, decode_catalog
from gregoreo.facts.infrastructure.event_log import RecordType, decode_record
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium
from gregoreo.facts.infrastructure.segments import FRAMING, base_of, compacted_name
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests import medium_tools
from tests.stores import forget, locked_reader, whole_records

CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
# The first catalog generation (docs/adr/0030); nothing here compacts it.
CATALOG = catalog_name(0)


def segment_file(start: int) -> str:
    return f"wal/{start:020d}.seg"


def recovered(m: Medium, segment_size: int = 64, *, full_read: bool = False) -> LogWriter:
    """A recovered log: a local start by default (the hot tail read); with
    `full_read`, every retained segment read, as `verify` does."""
    log = LogWriter(m, segment_size=segment_size, new_reader=locked_reader(full_read=full_read))
    list(log.recover()[1])
    log.finish_recovery()
    return log


def cataloged(m: MemoryMedium) -> dict[int, SeriesDefined]:
    """What the catalog file holds: WAL LSN -> definition."""
    out: dict[int, SeriesDefined] = {}
    header, end, *records = m.open(CATALOG).recover()
    assert (header[1], end[1]) == (RecordType.CATALOG_HEADER, RecordType.CATALOG_END)
    for _, rtype, payload in records:
        out.update(decode_catalog(rtype, payload))
    return out


def segment_definitions(m: MemoryMedium) -> dict[int, SeriesDefined]:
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


def definition(i: int, size: int = 1) -> SeriesDefined:
    return SeriesDefined(SeriesId(i), Labels.of({"n" * size: f"{i:0{size}d}"}))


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
    return list(m.open(segment_file(start), start).recover(strict=True))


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


def end_of(log: LogWriter, start: int) -> int:
    return next(s.end for s in log.segments() if s.start == start)


def compacted_fact(log: LogWriter, start: int, sealed: tuple[bytes, int]) -> SegmentCompacted:
    fact = SegmentCompacted(start, end_of(log, start), *sealed)
    log.append(fact)
    return fact


def delete_first(log: LogWriter, start: int) -> None:
    """Retention's deletion of the oldest closed segment `start`: its fact, then the delete."""
    forget(log, start)
    log.delete_segment(start)


def compact(log: LogWriter, m: MemoryMedium, start: int) -> None:
    compacted_fact(log, start, seal(log, m, start))
    log.retire_segment(start)


def refused_as_found(m: MemoryMedium, match: str, *, full_read: bool = False) -> None:
    """`full_read` for damage inside a segment older than the hot tail: a local
    start checks such a segment by name, form and size alone, so what is in
    it is the full read's (and `verify`'s) to refuse."""
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        recovered(m, full_read=full_read)
    assert medium_tools.files(m) == before


def verify_refuses(m: MemoryMedium, match: str) -> None:
    """`verify` reads what a local start passed unread, and refuses it, changing nothing."""
    before = medium_tools.files(m)
    with pytest.raises(WALCorrupted, match=match):
        verify_log(m, None)
    assert medium_tools.files(m) == before


def patch(m: MemoryMedium, name: str, rtype: int, change: Callable[[bytes], bytes]) -> None:
    """Rewrite the first record of `rtype` in a file: damage the model has no CRC to catch."""
    entries = m.content(name)
    whole = whole_records(m, name)  # the same records, none torn
    i = next(i for i, e in enumerate(whole) if e[1] == rtype)
    lsn, _, payload = whole[i]
    entries[i] = (lsn, rtype, change(payload))
    m.replace(name, entries, base_of(name))
