"""What a `MemoryMedium` holds, read for tests: its files, segments, catalog
generations and snapshots.

Shared by the snapshot, retention, compaction and drop tests: a refusal
compares `files` before and after, a restart forks a crashed medium, an
equivalence machine compares two media through `logical`.
"""

from collections import Counter
from collections.abc import Callable, Iterator
from typing import Any

from gregoreo.facts.domain import SeriesDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.catalog import CatalogDrop, decode_catalog, decode_catalog_drops
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, MemoryRecordFile
from gregoreo.facts.infrastructure.segments import SegmentReader, base_of, segment_name
from tests.stores import whole_records


def files(m: MemoryMedium) -> dict[str, Any]:
    """Everything the medium holds, to show a refusal changed nothing.

    Each file's entries, not its base: the base is a log's file name's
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
    assert reader.read_head()
    assert reader.snapshot is not None
    return snapshot_codec.decode(reader.snapshot)


def append_record(m: Medium, name: str, rtype: int, payload: bytes) -> int:
    """Write a record at the end of a file, past every rule of the log's own
    `append`: what a damaged log may hold. Its LSN. For a file no open log
    writes to any more: that log's handle would refuse its next append."""
    file = m.open(name, base_of(name))
    list(file.recover())
    lsn = file.append(rtype, payload)
    file.close()
    return lsn


class ReadSpy:
    """A medium over `medium` that counts, per file, the reads made of it (`read`,
    `recover` and `follow`) and the records they gave: which files a log read is
    seen where the reads happen."""

    def __init__(self, medium: MemoryMedium) -> None:
        self._medium = medium
        self.reads: Counter[str] = Counter()
        self.records: Counter[str] = Counter()

    def names(self) -> list[str]:
        return self._medium.names()

    def delete(self, name: str) -> None:
        self._medium.delete(name)

    def size(self, name: str) -> int:
        return self._medium.size(name)

    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        file = self._medium.open(name, base)
        for method in ("read", "recover", "follow"):
            real = getattr(file, method)

            def spied(
                *args: Any, real: Callable[..., Any] = real, name: str = name, **kwargs: Any
            ) -> Iterator[Any]:
                self.reads[name] += 1
                for record in real(*args, **kwargs):
                    self.records[name] += 1
                    yield record

            setattr(file, method, spied)
        return file
