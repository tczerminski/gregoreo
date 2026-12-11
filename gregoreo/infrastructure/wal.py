import fcntl
import mmap
import os
import struct
import zlib
from collections.abc import Iterator

# Why a cap at all: recovery reads a length from a header it can't trust
# yet. Without a cap a corrupted length could make it allocate gigabytes;
# with one, a length over the cap is simply invalid. 64 KiB is far above any
# record we write today (a definition with many labels is a few hundred
# bytes) and still leaves room for batched samples (group commit, below).
MAX_PAYLOAD_SIZE = 1 << 16
# CHECKSUM|LEN|LSN|TYPE
#
# The LSN is the record's own byte offset in the file, stored in the record
# (docs/adr/0002).
# Options were a sequence number or no LSN at all (position implied). The
# offset wins because it makes every record self-locating: recovery can tell
# a real record at position p (its LSN says p) from bytes that merely look
# like a header, which is what separates a torn tail from corruption in the
# middle (see _valid_record_after). It also lets a reader seek straight to
# an LSN without an index. Cost: 8 bytes per record.
_HEADER = struct.Struct("<IIQB")
# Where a record's payload starts, relative to its LSN: lets a caller address
# a position inside a payload (an event within a batch) as an offset in the file.
HEADER_SIZE = _HEADER.size
# LSN|TYPE
#
# The CRC covers the LSN and type as well as the payload, so a valid record
# copied to another offset (a misdirected write, a stale block) fails the
# check instead of being read as a record that belongs there.
_SEED = struct.Struct("<QB")


# Only one of the two branches below runs on a given platform, so each is
# excluded from coverage; CI runs the tests on Linux and on macOS, so each is
# exercised by every append there (and test_sync_method_matches_the_platform
# checks the choice). Measuring them would need a combined report from both
# runners, a CI step that buys nothing these tests don't already show.
if hasattr(fcntl, "F_FULLFSYNC"):
    SYNC_METHOD = "F_FULLFSYNC"  # pragma: no cover (macOS only, see above)

    def sync(fd: int) -> None:  # pragma: no cover (macOS only, see above)
        """Make a file's data durable.

        macOS needs F_FULLFSYNC: a plain fsync hands the data to the drive but
        does not make the drive flush its own write cache.
        """
        # Much slower than fsync (it is most of an append's cost, see the
        # benchmark), but fsync alone would make "durable" a lie on macOS.
        fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
else:  # pragma: no cover (Linux only, see above)
    SYNC_METHOD = "fdatasync"

    def sync(fd: int) -> None:
        """Make a file's data durable (and the metadata needed to read it back)."""
        # fdatasync rather than fsync: it still flushes the file size (needed
        # to read appended records back) but skips timestamps nobody reads.
        os.fdatasync(fd)


def sync_directory(path: str | os.PathLike) -> None:
    """Make changes to a directory's entries (e.g. a rename) durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class WalCorrupted(Exception):
    pass


class _InvalidRecord(Exception):
    def __init__(self, offset: int) -> None:
        self.offset = offset


def _checksum(payload: bytes, rtype: int, lsn: int) -> int:
    return zlib.crc32(payload, zlib.crc32(_SEED.pack(lsn, rtype)))


class WriteAheadLog:
    """Append-only log of typed byte records. Knows nothing about the domain.

    `recover` runs once at startup: it validates the whole file, cuts off a
    torn tail and establishes the write position. Until then `append` and
    `read` refuse to run, so nothing is ever written after a torn record.
    """

    def __init__(self, path: str | os.PathLike) -> None:
        try:
            self._fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_CLOEXEC, 0o644)
        except FileExistsError:
            self._fd = os.open(path, os.O_RDWR | os.O_CLOEXEC)
        else:
            # A new file's name lives in its directory: without this, a crash
            # could lose the whole log even though every record was synced.
            # Once, on creation: the log is never renamed or replaced, so no
            # later directory change needs to be durable. Keeping the store to
            # this one file (no temp files, no rename-over, no side files) is a
            # deliberate choice for operational simplicity.
            try:
                sync_directory(os.path.dirname(os.path.abspath(path)))
            except BaseException:
                os.close(self._fd)
                raise
        self._lsn: int | None = None
        self._torn_at: int | None = None

    @property
    def end(self) -> int:
        """Offset just past the last durable record."""
        if self._lsn is None:
            raise RuntimeError("WAL not recovered yet")
        return self._lsn

    def close(self) -> None:
        os.close(self._fd)

    def append(self, rtype: int, payload: bytes) -> int:
        """Write one record durably; returns its LSN once it is on disk."""
        lsn = self.end
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError("WAL - payload too large")
        header = _HEADER.pack(_checksum(payload, rtype, lsn), len(payload), lsn, rtype)
        wrote = os.pwritev(self._fd, [header, payload], lsn)
        if wrote < len(header) + len(payload):
            raise OSError("WAL - short write")
        # One sync per record, before append returns (docs/adr/0003, 0013). This is the simplest
        # rule that makes "append returned" mean "durable", and recovery
        # depends on it: at most the last record can be torn. The price is
        # that the sync is nearly the whole cost of an append (about 96% with
        # F_FULLFSYNC, see the benchmark). The way out we chose is group
        # commit as ONE record per batch (many samples under one CRC), not
        # several records per sync: separate records in one write could
        # reach the disk out of order and break the torn-tail rule. Skipping
        # the sync for "unimportant" records (Delivered, say) is out for the
        # same reason: a later synced record after an unsynced one breaks it.
        sync(self._fd)
        self._lsn = lsn + wrote
        return lsn

    def recover(
        self, *, strict: bool = False, cut: bool = True
    ) -> Iterator[tuple[int, int, bytes]]:
        """Yield (lsn, rtype, payload) of every valid record, then cut off a torn tail.

        `strict`: the file is closed for writing (a segment that rolled), so
        it can't have a torn tail; any invalid bytes are WalCorrupted and
        the file is left as it is (docs/adr/0025).

        `cut=False`: a torn tail is found but left; `cut_tail` cuts it, and
        until then the file is not recovered: append refuses, read stops at
        the tail.
        """
        self._lsn = None
        self._torn_at = None
        size = os.fstat(self._fd).st_size
        end = size
        try:
            yield from self._scan(0, size)
        except _InvalidRecord as invalid:
            if strict:
                raise WalCorrupted(f"WAL corrupted at offset {invalid.offset}") from None
            # Every append is synced before the next one starts, so a torn
            # write is always the last thing in the file. If any valid record
            # follows the invalid one, this was not a torn write: it is
            # corruption of acknowledged data, and truncating would lose it.
            if self._valid_record_after(invalid.offset, size):
                raise WalCorrupted(f"WAL corrupted at offset {invalid.offset}") from None
            if not cut:
                self._torn_at = invalid.offset
                return
            # A torn tail was never acknowledged (its append didn't return),
            # so cutting it off loses nothing anyone was promised. The other
            # option, refusing to start, would turn every power cut during a
            # write into manual work.
            self._truncate(invalid.offset)
            end = invalid.offset
        self._lsn = end

    def cut_tail(self, at: int | None = None) -> None:
        """Cut the torn tail `recover(cut=False)` left, and allow writing; else nothing.

        `at`: cut from the record at this LSN on (see RecordFile.cut_tail);
        ValueError if no record starts there and it is not the valid end.
        """
        if at is None:
            if self._torn_at is None:
                return
            at = self._torn_at
        else:
            valid = self._torn_at if self._torn_at is not None else self.end
            # A record's LSN is its offset, so scanning from `at` to the
            # valid end succeeds exactly when a record starts there.
            try:
                if not 0 <= at <= valid:
                    raise _InvalidRecord(at)
                for _ in self._scan(at, valid):
                    pass
            except _InvalidRecord:
                raise ValueError(f"no record starts at {at}") from None
        self._truncate(at)
        self._lsn, self._torn_at = at, None

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
        """Yield (lsn, rtype, payload) of durable records from `start`; never modifies the file.

        Also while a torn tail `recover(cut=False)` found waits for `cut_tail`:
        up to it. A log that defers its repairs until its reader has checked
        everything (the store's replay, see EventLog.finish_recovery) reads
        its records before the cut; append still refuses until then.
        """
        stop = self._torn_at if self._torn_at is not None else self.end
        try:
            yield from self._scan(start, stop)
        except _InvalidRecord as invalid:
            raise WalCorrupted(f"WAL corrupted at offset {invalid.offset}") from None

    def _valid_record_after(self, offset: int, size: int) -> bool:
        """Whether any valid record starts after `offset`.

        The length of the invalid record can't be trusted, so there is no way
        to jump over it. Instead, every later position is tried as the start
        of a record: since a record's LSN is its own offset, a header whose
        LSN equals its position and whose checksum matches is a real record,
        not a coincidence. Only runs when recovery hits an invalid record.
        """
        if size - offset <= _HEADER.size:
            return False
        with mmap.mmap(self._fd, size, access=mmap.ACCESS_READ) as data:
            for pos in range(offset + 1, size - _HEADER.size + 1):
                checksum, length, lsn, rtype = _HEADER.unpack_from(data, pos)
                if lsn != pos or length > MAX_PAYLOAD_SIZE:
                    continue
                start = pos + _HEADER.size
                if start + length > size:
                    continue
                if checksum == _checksum(data[start : start + length], rtype, lsn):
                    return True
        return False

    def _scan(self, start: int, stop: int) -> Iterator[tuple[int, int, bytes]]:
        offset = start
        while offset < stop:
            header = os.pread(self._fd, _HEADER.size, offset)
            if len(header) < _HEADER.size:
                raise _InvalidRecord(offset)
            checksum, length, lsn, rtype = _HEADER.unpack(header)
            payload = os.pread(self._fd, min(length, MAX_PAYLOAD_SIZE), offset + _HEADER.size)
            valid = (
                offset == lsn
                and MAX_PAYLOAD_SIZE >= length == len(payload)
                and checksum == _checksum(payload, rtype, lsn)
            )
            if not valid:
                raise _InvalidRecord(offset)
            yield lsn, rtype, payload
            offset += _HEADER.size + length

    def _truncate(self, offset: int) -> None:
        os.ftruncate(self._fd, offset)
        sync(self._fd)
