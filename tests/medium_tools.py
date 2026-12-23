"""What a `MemoryMedium` holds, read for tests: its files, segments, catalog
generations and snapshots.

Shared by the snapshot, retention, compaction and drop tests: a refusal
compares `files` before and after, a restart forks a crashed medium, an
equivalence machine compares two media through `logical`.
"""

import errno
from collections import Counter
from collections.abc import Callable, Generator, Iterator
from typing import Any

from gregoreo.facts.domain import SeriesDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.catalog import CatalogDrop, decode_catalog, decode_catalog_drops
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import (
    Medium,
    MemoryMedium,
    MemoryRecordFile,
    RecordFile,
)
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


class PortSpy:
    """A medium over any `medium` that keeps every call made at the port, and can fail one.

    - `changes`: the calls that change a file, or may: a create, an append, a
      cut, a delete, a `recover` that cuts a torn tail itself. What a reader
      must never make, whether or not it changed a byte this time.
    - `calls`: every call, a `close` included, in order.
    - `left_open`: the files opened and not closed yet, one name per handle.
    - `fail_at(n)`: the n-th call from now raises EIO before it has any effect
      (a read's at its first record), once: the process lives on, as after a
      disk error, and whoever owns the files must still close them. But a
      `close` that fails has closed, as close(2) frees the descriptor.
    - `closed_again`: the files closed a second time, one name per call: harmless,
      and a sign that two own one file.
    - `listed`: the first listing asked for; `on_read_whole(name)` runs once a
      `recover` of a file gave its last record.

    At the port and not below it: a handle is what a log owns, on any medium.
    What a DiskMedium does with its descriptors is tests/test_disk_medium.py's."""

    def __init__(
        self, medium: Medium, on_read_whole: Callable[[str], object] = lambda _name: None
    ) -> None:
        self._medium = medium
        self._until_failure = 0
        self.on_read_whole = on_read_whole
        self.changes: list[str] = []
        self.calls: list[str] = []
        self.left_open: list[str] = []
        self.closed_again: list[str] = []
        self.listed: list[str] | None = None

    def fail_at(self, n: int) -> None:
        self._until_failure = n

    @property
    def failure_pending(self) -> bool:
        return self._until_failure > 0

    def called(self, call: str, *, change: bool = False) -> None:
        """Count one call, named in full; raises if it is the one to fail."""
        self.calls.append(call)
        if change:
            self.changes.append(call)
        if self._until_failure:
            self._until_failure -= 1
            if not self._until_failure:
                raise OSError(errno.EIO, f"injected at {call}")

    def names(self) -> list[str]:
        self.called("names")
        found = self._medium.names()
        if self.listed is None:
            self.listed = found
        return found

    def open(self, name: str, base: int = 0) -> PortSpy.File:
        self.called(f"open {name}", change=name not in self._medium.names())
        file = PortSpy.File(self, name, self._medium.open(name, base))
        self.left_open.append(name)
        return file

    def delete(self, name: str) -> None:
        self.called(f"delete {name}", change=True)
        self._medium.delete(name)

    def size(self, name: str) -> int:
        self.called(f"size {name}")
        return self._medium.size(name)

    class File:
        """A handle of the spied medium: each call told to it, then made."""

        def __init__(self, spy: PortSpy, name: str, file: RecordFile) -> None:
            self._spy, self._name, self._file = spy, name, file
            self._open = True

        @property
        def end(self) -> int:
            return self._file.end

        def recover(
            self, *, strict: bool = False, cut: bool = True
        ) -> Generator[tuple[int, int, bytes]]:
            self._spy.called(f"recover {self._name}", change=cut and not strict)
            yield from self._file.recover(strict=strict, cut=cut)
            self._spy.on_read_whole(self._name)

        def cut_tail(self, at: int | None = None) -> None:
            self._spy.called(f"cut_tail {self._name}", change=True)
            self._file.cut_tail(at)

        def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
            self._spy.called(f"read {self._name}")
            yield from self._file.read(start)

        def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
            self._spy.called(f"follow {self._name}")
            yield from self._file.follow(start)

        def append(self, rtype: int, payload: bytes) -> int:
            self._spy.called(f"append {self._name}", change=True)
            return self._file.append(rtype, payload)

        def close(self) -> None:
            self._file.close()
            if self._open:  # a second close is nothing, as a WriteAheadLog's
                self._open = False
                self._spy.left_open.remove(self._name)
                self._spy.called(f"close {self._name}")
            else:
                self._spy.closed_again.append(self._name)
