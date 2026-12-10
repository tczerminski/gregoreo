from collections.abc import Iterator
from typing import Protocol

from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted

# Why a port: the retention core (segments, catalog, snapshots) is built and
# tested in memory first, and a disk medium is added later (ADR 0023). The
# core talks to these two protocols and nothing else, so the same core runs
# over memory in tests and over files in production.
#
# RecordFile is exactly the surface WriteAheadLog already has, so the existing
# WAL is a RecordFile with base 0 and needs no change. Making it a Protocol
# (structural) rather than a base class keeps wal.py untouched.


class RecordFile(Protocol):
    """One append-only log of typed records; LSN = byte offset (see WriteAheadLog)."""

    @property
    def end(self) -> int: ...

    def recover(self) -> Iterator[tuple[int, int, bytes]]: ...

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]: ...

    def append(self, rtype: int, payload: bytes) -> int: ...

    def close(self) -> None: ...


class Medium(Protocol):
    """A flat namespace of record files."""

    def names(self) -> list[str]:
        """File names, sorted."""
        ...

    def open(self, name: str, base: int = 0) -> RecordFile:
        """Open a file, creating it if missing. `base` is the first record's LSN."""
        ...

    def delete(self, name: str) -> None: ...

    def size(self, name: str) -> int:
        """Bytes in the file, record headers included."""
        ...


class SimulatedCrash(Exception):
    """Raised by `fail_after`: the process "died" before the record was stored."""


class _Torn:
    """A record whose write did not complete: invalid bytes at the tail."""


_TORN = _Torn()
# A torn write has some bytes on disk but not a whole record; the exact count
# is arbitrary, it only has to be positive and less than a header.
_TORN_SIZE = HEADER_SIZE - 1


class _File:
    """The durable content of one file; shared by every handle on it."""

    def __init__(self, base: int) -> None:
        self.base = base
        self.entries: list[tuple[int, int, bytes] | _Torn] = []

    def size(self) -> int:
        return sum(
            _TORN_SIZE if isinstance(e, _Torn) else HEADER_SIZE + len(e[2]) for e in self.entries
        )


class MemoryRecordFile:
    """A RecordFile in memory with the same rules as WriteAheadLog.

    Everything appended is durable at once, like a synced WAL append, so a
    crash loses nothing that `append` returned for.
    """

    def __init__(self, medium: "MemoryMedium", file: _File) -> None:
        self._medium = medium
        self._file = file
        self._end: int | None = None

    def _check_alive(self) -> None:
        if not self._medium._alive:
            raise RuntimeError("medium crashed - reopen it through crash()")

    @property
    def end(self) -> int:
        self._check_alive()
        if self._end is None:
            raise RuntimeError("WAL not recovered yet")
        return self._end

    def close(self) -> None:
        pass

    def append(self, rtype: int, payload: bytes) -> int:
        lsn = self.end
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError("WAL - payload too large")
        self._medium._maybe_fail()
        self._file.entries.append((lsn, rtype, payload))
        self._end = lsn + HEADER_SIZE + len(payload)
        return lsn

    def recover(self) -> Iterator[tuple[int, int, bytes]]:
        self._check_alive()
        self._end = None
        entries = self._file.entries
        lsn = self._file.base
        for i, entry in enumerate(entries):
            if isinstance(entry, _Torn):
                # Same rule as on disk: a torn record can only be the last
                # thing, anything valid after it means acknowledged data was
                # damaged and cutting would lose it.
                if i != len(entries) - 1:
                    raise WalCorrupted(f"WAL corrupted at offset {lsn}")
                del entries[i:]
                break
            yield entry
            lsn = entry[0] + HEADER_SIZE + len(entry[2])
        self._end = lsn

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
        end = self.end
        boundary = False
        for entry in list(self._file.entries):
            if isinstance(entry, _Torn) or entry[0] >= end:
                break
            if entry[0] == start:
                boundary = True
            if entry[0] >= start:
                yield entry
        if not boundary and start < end:
            # A start inside a record is not a record: the disk WAL would read
            # garbage there and report corruption, so the model does too.
            raise WalCorrupted(f"WAL corrupted at offset {start}")


class MemoryMedium:
    """A Medium in memory that can model a crash, for tests.

    Why a fake that crashes instead of a plain dict of lists: the bugs the
    core can have are of the kind "acted before the record was durable" or
    "assumed a half-written record was there". A naive memory log makes both
    invisible. `crash`, `tear` and `fail_after` make them reproducible.
    """

    def __init__(self) -> None:
        self._files: dict[str, _File] = {}
        self._alive = True
        self._appends_until_failure: int | None = None

    def names(self) -> list[str]:
        return sorted(self._files)

    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        if not self._alive:
            raise RuntimeError("medium crashed - reopen it through crash()")
        # An existing file keeps the base it was created with: a record's LSN
        # is stored in it, so the base cannot change afterwards.
        file = self._files.setdefault(name, _File(base))
        return MemoryRecordFile(self, file)

    def delete(self, name: str) -> None:
        del self._files[name]

    def size(self, name: str) -> int:
        return self._files[name].size()

    def crash(self) -> "MemoryMedium":
        """What a restart sees: every file as durable, torn tails still torn.

        The old medium and its open files stop working, like the handles of a
        dead process.
        """
        after = MemoryMedium()
        for name, file in self._files.items():
            copy = _File(file.base)
            copy.entries = list(file.entries)
            after._files[name] = copy
        self._alive = False
        return after

    def tear(self, name: str) -> None:
        """Append a torn record, as a power cut in the middle of a write leaves."""
        self._files[name].entries.append(_TORN)

    def fail_after(self, n: int) -> None:
        """The n-th next `append` on any file raises SimulatedCrash and stores nothing."""
        self._appends_until_failure = n

    def _maybe_fail(self) -> None:
        if self._appends_until_failure is None:
            return
        self._appends_until_failure -= 1
        if self._appends_until_failure == 0:
            self._appends_until_failure = None
            raise SimulatedCrash
