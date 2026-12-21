"""What a `MemoryMedium` holds, read for tests: its files, segments, catalog
generations and snapshots.

Shared by the snapshot, retention, compaction and drop tests: a refusal
compares `files` before and after, a restart forks a crashed medium, an
equivalence machine compares two media through `logical`.
"""

from typing import Any

from gregoreo.facts.domain import SeriesDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import (
    CatalogDrop,
    SegmentReader,
    base_of,
    decode_catalog,
    decode_catalog_drops,
    segment_name,
)
from tests.stores import whole_records


def files(m: MemoryMedium) -> dict[str, Any]:
    """Everything the medium holds, to show a refusal changed nothing.

    Each file's entries, not its base: the base is a tenant log's file name's
    (`base_of`), as on disk, and a file's first record starts at it."""
    return {name: m.content(name) for name in m.names()}


def logical(m: MemoryMedium, open_job: int | None = None) -> dict[str, Any]:
    """`files`, with each `.col` as the `.seg` it holds: its records, expanded,
    under the `.seg`'s name. What compaction must leave unchanged:
    a store that compacted and one that kept WAL compare equal through it,
    byte for byte, every other file as it is.

    Exactly one form per segment, checked here: a `.col` left beside its
    `.seg` (a commit that never retired) would otherwise fold into the same
    name and compare equal. One exception, `open_job`: the segment whose
    compaction is open (begun, not committed or cancelled), whose partial
    `.col` beside the `.seg` is left out. Only that one: a job the store
    forgot while its log kept it open leaves an orphan `.col`, which fails
    here. Options were no exception (then the machine could only compact
    whole between steps, and no batch, roll, retention or crash would ever
    meet an open job) or this."""
    found = files(m)
    out = {}
    for name, entries in found.items():
        if name.startswith("wal/") and name.endswith(".col"):
            start = int(name[4:-4])
            if start == open_job:
                assert segment_name(start) in found, f"open job of segment {start} without its .seg"
                continue
            assert segment_name(start) not in found, f"both forms of segment {start}"
            out[segment_name(start)] = list(compacted.expand(entries))
        else:
            out[name] = entries
    return out


def fork(m: MemoryMedium) -> tuple[MemoryMedium, MemoryMedium]:
    """Two restarts of one crashed process, each going its own way."""
    a = m.crash()
    b = MemoryMedium()
    for name, entries in files(a).items():
        b.replace(name, entries, base_of(name))
    return a, b


def segments(m: MemoryMedium) -> list[str]:
    return [n for n in m.names() if n.startswith("wal/")]


def generations(m: MemoryMedium) -> list[str]:
    """The catalog generation files, oldest first (docs/adr/0030)."""
    return [n for n in m.names() if n.startswith("series.") and n.endswith(".catalog")]


def catalog_entries(m: MemoryMedium, name: str) -> dict[int, SeriesDefined | CatalogDrop]:
    """A generation's entries, its base and what was appended after its end:
    WAL LSN -> definition or drop."""
    header, *records = whole_records(m, name)
    assert header[1] == RecordType.CATALOG_HEADER
    out: dict[int, SeriesDefined | CatalogDrop] = {}
    for _, rtype, payload in records:
        if rtype == RecordType.CATALOG_END:
            continue
        if rtype == RecordType.CATALOG_DROPS:
            lsn, ids = decode_catalog_drops(rtype, payload)
            out[lsn] = CatalogDrop(ids)
        else:
            out.update(decode_catalog(rtype, payload))
    return out


def segment_start(name: str) -> int:
    """The first LSN of a segment, from its file name (`wal/<start>.seg` or `.col`)."""
    return int(name[4:-4])


def snapshot_of(m: MemoryMedium, name: str) -> Snapshot:
    reader = SegmentReader(m.open(name, segment_start(name)).recover())
    assert reader.read_head() and reader.snapshot is not None
    return snapshot_codec.decode(reader.snapshot)
