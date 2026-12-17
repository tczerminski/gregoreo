import fcntl
import os
import struct
import zlib
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover (only for annotations; see WriteAheadLog.__init__)
    from gregoreo.infrastructure.disk_medium import FileOps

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

    # A directory's entries need the drive flushed as much as a file's data:
    # a retention unlink or a stale catalog generation's delete that sits in
    # the drive's cache comes back after a power cut, beside the generation
    # that replaced it, and the store can't start. F_FULLFSYNC works on a
    # directory's fd. Options were a plain fsync (what this did: the entry
    # reaches the drive, not its platter) or this.
    _flush_directory = sync  # pragma: no cover (macOS only, see above)
else:  # pragma: no cover (Linux only, see above)
    SYNC_METHOD = "fdatasync"

    def sync(fd: int) -> None:
        """Make a file's data durable (and the metadata needed to read it back)."""
        # fdatasync rather than fsync: it still flushes the file size (needed
        # to read appended records back) but skips timestamps nobody reads.
        os.fdatasync(fd)

    # fsync, not fdatasync: a directory's entries are what must be durable,
    # and fsync on the directory's fd is the call POSIX and the kernel
    # document for it; fdatasync on a directory is left to each filesystem.
    def _flush_directory(fd: int) -> None:
        os.fsync(fd)


def sync_directory(path: str | os.PathLike) -> None:
    """Make changes to a directory's entries (a create, an unlink) durable."""
    # O_DIRECTORY: a file at the path is NotADirectoryError here, not a file
    # synced in the directory's place (a stray file named `wal`, say), which
    # would make a later create in "it" look durable. O_CLOEXEC as for every
    # fd we open: a child process must not inherit it.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        _flush_directory(fd)
    finally:
        os.close(fd)


class WalCorrupted(Exception):
    pass


class _InvalidRecord(Exception):
    def __init__(self, lsn: int) -> None:
        self.lsn = lsn


def _checksum(payload: bytes, rtype: int, lsn: int) -> int:
    return zlib.crc32(payload, zlib.crc32(_SEED.pack(lsn, rtype)))


def encode_record(lsn: int, rtype: int, payload: bytes) -> bytes:
    """One record as it lies in a file: header (CRC, length, LSN, type), then payload.

    What `WriteAheadLog.append` writes, and what `parse_records` reads back."""
    return _HEADER.pack(_checksum(payload, rtype, lsn), len(payload), lsn, rtype) + payload


def _valid_at(read: Callable[[int, int], bytes], offset: int, lsn: int) -> tuple[int, bytes] | None:
    """The (rtype, payload) of the record at `offset`, whose LSN must be `lsn`;
    None if the bytes there are not one.

    `read(size, offset)` returns at most `size` bytes from `offset`, fewer
    at the end. The one definition of a valid record, shared by recovery's
    `_scan` (reading the file), `parse_records` (reading bytes) through
    `_record_at`, and the torn-tail search (`_valid_record_after`): parsers
    of one format that must agree, pinned to each other by differential
    tests (tests/test_fuzz_decoders.py). Options were a copy of the check in
    each (what this was: three, which could drift apart unseen) or this.
    None rather than a raise: the torn-tail search asks it at every byte
    of a file, and almost every byte is no record.
    """
    header = read(_HEADER.size, offset)
    if len(header) < _HEADER.size:
        return None
    checksum, length, stored, rtype = _HEADER.unpack(header)
    # Checked before the payload is read: the length is not trusted yet, and
    # the LSN check alone rules out nearly every position the search tries.
    if stored != lsn or length > MAX_PAYLOAD_SIZE:
        return None
    payload = read(length, offset + _HEADER.size)
    if length != len(payload) or checksum != _checksum(payload, rtype, lsn):
        return None
    return rtype, payload


def _record_at(read: Callable[[int, int], bytes], offset: int, lsn: int) -> tuple[int, bytes]:
    """`_valid_at`, for a reader that expects a record there: _InvalidRecord if
    the bytes at `offset` are not one."""
    record = _valid_at(read, offset, lsn)
    if record is None:
        raise _InvalidRecord(lsn)
    return record


def parse_records(data: bytes, base: int) -> list[tuple[int, int, bytes]]:
    """The (lsn, rtype, payload) of a whole record file's bytes, the first at `base`.

    Strict: every byte must belong to a valid record, so anything else (a
    torn tail included) is WalCorrupted. For a file closed for writing, read
    by a process that must not change it: the segment compaction child
    reads a closed segment by path with this (compacted.build_from_path).
    Options were `WriteAheadLog(path).recover(strict=True)` (it opens the
    file read-write, and creates it if it is missing), a read-only mode in
    WriteAheadLog (a flag every write path would have to check), or this:
    a pure function over bytes, the same record check as `_scan`
    (`_record_at`), which also makes it a decoder like any other, fuzzed
    against `encode_record` (tests/test_fuzz_decoders.py).
    """

    def read(size: int, at: int) -> bytes:
        return data[at : at + size]

    records, offset = [], 0
    try:
        while offset < len(data):
            rtype, payload = _record_at(read, offset, base + offset)
            records.append((base + offset, rtype, payload))
            offset += _HEADER.size + len(payload)
    except _InvalidRecord as invalid:
        raise WalCorrupted(f"WAL corrupted at LSN {invalid.lsn}") from None
    return records


class WriteAheadLog:
    """Append-only log of typed byte records. Knows nothing about the domain.

    `recover` runs once at startup: it validates the whole file, cuts off a
    torn tail and establishes the write position. Until then `append` and
    `read` refuse to run, so nothing is ever written after a torn record.

    `base`: the first record's LSN; a record's LSN is `base` plus its offset
    in the file. A segment of a longer log starts where the previous one
    ended (docs/adr/0023), and its name says where (tenant_log.base_of), so
    the file holds only records, as the model does. The CRC covers the LSN,
    so a file read with another base is not read as records.

    `ops`: every system call goes through it (disk_medium.FileOps), so a
    crash sweep can fail each one; the default makes the real calls.

    `read_only`: for a reader beside the writer (`gregoreo verify`): the
    file is opened O_RDONLY and never created (a missing one is
    FileNotFoundError), `append` and `cut_tail` raise PermissionError, and
    `recover` reads without syncing what it read.
    """

    def __init__(
        self,
        path: str | os.PathLike,
        base: int = 0,
        *,
        ops: FileOps | None = None,
        read_only: bool = False,
    ) -> None:
        if ops is None:
            # Imported here, not at the top: disk_medium imports this module
            # (DiskMedium opens WriteAheadLogs), so a top-level import either
            # way is a cycle. Options were moving FileOps here (but it is the
            # medium's port to the OS, the WAL is one of its users) or this.
            from gregoreo.infrastructure.disk_medium import FileOps

            ops = FileOps()
        self._ops = ops
        self._base = base
        self._read_only = read_only
        self._lsn: int | None = None
        self._torn_at: int | None = None
        self._sync_failed = False
        self._closed = False
        if read_only:
            # A reader opens what is there and nothing else: no create, so a
            # file that went (retention, beside it) is FileNotFoundError for
            # the reader to judge, and no directory sync, which is a write.
            # Options were a flag checked at each write while the fd stays
            # O_RDWR (the kernel would still let a missed check write, and a
            # read-only mount or a file the reader may only read would refuse
            # the open itself) or O_RDONLY (this): the kernel enforces it.
            self._fd = ops.open(path, os.O_RDONLY | os.O_CLOEXEC)
            return
        # O_APPEND: every write lands at the file's end, which is where the
        # next record goes. The options were a positioned write (pwritev at
        # the LSN, what the WAL did before it had a base) or this, which
        # needs one call fewer from FileOps. It relies on the file ending at
        # the log's end, which append checks first (see there).
        flags = os.O_RDWR | os.O_APPEND | os.O_CLOEXEC
        try:
            self._fd = ops.open(path, flags | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            self._fd = ops.open(path, flags, 0o644)
        else:
            # A new file's name lives in its directory: without this, a crash
            # could lose the whole log even though every record was synced.
            # Once, on creation: a file is never renamed or replaced, so no
            # later directory change of its own needs to be durable (a
            # delete is the medium's, which syncs it).
            try:
                ops.sync_directory(os.path.dirname(os.path.abspath(path)))
            except BaseException:
                ops.close(self._fd)
                raise

    @property
    def end(self) -> int:
        """LSN just past the last durable record."""
        self._check_open()
        if self._lsn is None:
            raise RuntimeError("WAL not recovered yet")
        return self._lsn

    def close(self) -> None:
        """Release the file; a second close is nothing, and every other call raises."""
        # Marked before the close: close(2) frees the fd number even when it
        # reports an error, so the handle must not use it again either way.
        if self._closed:
            return
        self._closed = True
        self._ops.close(self._fd)

    def _check_open(self) -> None:
        # The fd number is free once closed, and the next open in the
        # process (another segment, the medium's lock) may get it: a call
        # through a closed handle would act on that file. Options were
        # setting _fd to -1 (EBADF from the system, but only on calls that
        # reach it; recover's bookkeeping and end would still answer) or a
        # flag every entry point checks (this).
        if self._closed:
            raise RuntimeError("WAL closed")

    def _check_synced(self) -> None:
        self._check_open()
        # fsyncgate: after a failed fsync, Linux may mark the dirty pages
        # clean without ever writing them. This handle's view (the page
        # cache) then holds bytes the disk may not: a recover() here would
        # read them back and treat them as durable, and append after them.
        # So a failed sync poisons the handle for good, and the process
        # fail-stops (the Writer, exit 70): nothing more is built on what
        # this handle has seen. A new process is no oracle either: it reads
        # the same page cache, so if the kernel kept the pages and marked
        # them clean, its recover() reads them, syncs (nothing to write) and
        # trusts them. Only reads that bypass the cache (O_DIRECT) or a
        # reboot would show what the disk has (docs/adr/0039, its limit).
        # What the poison buys is that this process never adds to the
        # damage. PostgreSQL panics on a failed fsync for the same reason.
        # Options were retrying the sync (it reports success on the pages
        # it dropped) or recovering in place (above); both build on data
        # the kernel may already have lost.
        if self._sync_failed:
            raise OSError("WAL - a sync failed; only a new process may reopen this file")

    def _sync(self) -> None:
        try:
            self._ops.fsync(self._fd)
        except BaseException:
            self._sync_failed = True
            raise

    def _check_writable(self) -> None:
        if self._read_only:
            raise PermissionError("WAL - opened read-only")

    def append(self, rtype: int, payload: bytes) -> int:
        """Write one record durably; returns its LSN once it is on disk."""
        self._check_writable()
        self._check_synced()
        lsn = self.end
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError("WAL - payload too large")
        # The file must end at the log's end: an O_APPEND write goes to the
        # file's end, wherever that is. After a failed append it doesn't (a
        # short write's bytes, or a whole record whose sync failed, are in
        # the file), and a record written after them would sit at an offset
        # its LSN doesn't name: recovery would take it for a torn tail and
        # cut it, an acknowledged record lost. Refused instead, until
        # recover() cuts the unacknowledged bytes (after a short write; a
        # failed sync is final for the handle, see _check_synced). One
        # fstat per append, nothing beside the sync.
        if self._ops.fstat_size(self._fd) != lsn - self._base:
            raise OSError("WAL - the file does not end at the log's end; recover it")
        # One write, so the record is one system call: a crash sweep then
        # sees a record as written or not, plus a torn part of it.
        record = encode_record(lsn, rtype, payload)
        wrote = self._ops.write(self._fd, record)
        if wrote < len(record):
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
        self._sync()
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
        self._check_synced()
        self._lsn = None
        self._torn_at = None
        end = self._base + self._ops.fstat_size(self._fd)
        try:
            yield from self._scan(self._base, end)
        except _InvalidRecord as invalid:
            if strict:
                raise WalCorrupted(f"WAL corrupted at LSN {invalid.lsn}") from None
            self._refuse_unless_torn(invalid.lsn, end)
            if not cut:
                self._torn_at = invalid.lsn
                return
            # A torn tail was never acknowledged (its append didn't return),
            # so cutting it off loses nothing anyone was promised. The other
            # option, refusing to start, would turn every power cut during a
            # write into manual work.
            self._truncate(invalid.lsn)  # and syncs
            end = invalid.lsn
        else:
            # What was just read came from the page cache, which may hold
            # records the disk doesn't: a writer killed between write and
            # fsync, or whose fsync failed. Taken as the log's, they must be
            # durable before anything is built on them, and the next thing
            # may be in another file (a roll starts the next segment at this
            # one's end) that never syncs this one: a power cut would then
            # leave a gap. Options were syncing before a roll only (every
            # later path relying on a file's end would have to remember) or
            # here, once per writable file per start. Not free: on macOS
            # F_FULLFSYNC flushes the drive's cache even when nothing of
            # this file is dirty.
            #
            # Not when `strict`: a closed segment can't hold unsynced bytes.
            # Every append was synced, and the restart that last found it
            # active synced it here before anything rolled past it; so a
            # sync per closed segment would buy nothing, at a drive flush
            # each, on every start.
            #
            # Nor when read-only: a reader builds nothing on what it read,
            # and durability is the writer's business (the next start of the
            # writer syncs it). A sync is a write too, to the drive's cache,
            # which `verify` promises not to make. Options were syncing anyway
            # (harmless to the data, but a reader beside `ingest` would flush
            # the drive once per start of its read) or this.
            if not strict and not self._read_only:
                self._sync()
        self._lsn = end

    def cut_tail(self, at: int | None = None) -> None:
        """Cut the torn tail `recover(cut=False)` left, and allow writing; else nothing.

        `at`: cut from the record at this LSN on (see RecordFile.cut_tail);
        ValueError if no record starts there and it is not the valid end.
        PermissionError if read-only, whether or not there is a tail to cut.
        """
        self._check_open()
        self._check_writable()
        if at is None:
            if self._torn_at is None:
                return
            at = self._torn_at
        else:
            valid = self._torn_at if self._torn_at is not None else self.end
            # A record's LSN names its position, so scanning from `at` to the
            # valid end succeeds exactly when a record starts there.
            try:
                if not self._base <= at <= valid:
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

        A `start` before the base is no record's, as one inside a record:
        WalCorrupted, as on the model.
        """
        self._check_synced()
        stop = self._torn_at if self._torn_at is not None else self.end
        try:
            if start < self._base:
                raise _InvalidRecord(start)
            yield from self._scan(start, stop)
        except _InvalidRecord as invalid:
            raise WalCorrupted(f"WAL corrupted at LSN {invalid.lsn}") from None

    def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        """Yield (lsn, rtype, payload) of the records from `start` to the file's end
        as it is now, for a reader beside the writer; changes nothing.

        `start` is a record's LSN or the end. The records before it are not
        read, so damage there is not seen: following costs what is new. A torn
        tail ends it quietly (the writer's write in flight, or a crash the
        writer's next start will cut); WalCorrupted for a valid record after an
        invalid one (the verdict `recover` gives) and for a `start` before the
        base or past the end, which names no record.

        Why a method of its own and not `recover(start=)`: recover sets the
        write position and unlocks append and read, and a suffix checked is not
        a file recovered; one handle would then write on the strength of a
        partial check. A reader holds no write state at all, which is also the
        shape a port with a reader type separate from the writer wants. The
        torn-tail rule is the one piece of code both call (_refuse_unless_torn).
        """
        self._check_open()
        end = self._base + self._ops.fstat_size(self._fd)
        if not self._base <= start <= end:
            raise WalCorrupted(f"WAL has no record at LSN {start}")
        try:
            yield from self._scan(start, end)
        except _InvalidRecord as invalid:
            self._refuse_unless_torn(invalid.lsn, end)

    def _refuse_unless_torn(self, lsn: int, end: int) -> None:
        """WalCorrupted unless the invalid record at `lsn` is a torn tail.

        Every append is synced before the next one starts, so a torn write is
        always the last thing in the file. If any valid record follows the
        invalid one, this was not a torn write: it is corruption of
        acknowledged data, and truncating would lose it. Read by `recover` and
        `follow` alike: one rule, so a reader and the writer agree on what
        damage is.
        """
        if self._valid_record_after(lsn, end):
            raise WalCorrupted(f"WAL corrupted at LSN {lsn}") from None

    def _valid_record_after(self, lsn: int, end: int) -> bool:
        """Whether any valid record starts after `lsn`.

        The length of the invalid record can't be trusted, so there is no way
        to jump over it. Instead, every later position is tried as the start
        of a record: since a record's LSN names its own position, a header
        whose LSN equals its position and whose checksum matches is a real
        record, not a coincidence. Only runs when recovery hits an invalid
        record.
        """
        if end - lsn <= _HEADER.size:
            return False
        # Read whole through FileOps, not mmap'd: a mapping is a system call
        # a crash sweep couldn't see. At most one segment (64 MiB by default),
        # once, and only when recovery found an invalid record.
        offset = lsn - self._base
        data = self._ops.pread(self._fd, end - lsn, offset)

        def read(size: int, at: int) -> bytes:
            return data[at : at + size]

        # The record check every reader uses (_valid_at), at every position.
        return any(
            _valid_at(read, pos, lsn + pos) is not None
            for pos in range(1, len(data) - _HEADER.size + 1)
        )

    def _scan(self, start: int, stop: int) -> Iterator[tuple[int, int, bytes]]:
        """Records with LSNs in [start, stop); the file's offset is LSN - base."""

        def read(size: int, offset: int) -> bytes:
            return self._ops.pread(self._fd, size, offset)

        lsn = start
        while lsn < stop:
            rtype, payload = _record_at(read, lsn - self._base, lsn)
            yield lsn, rtype, payload
            lsn += _HEADER.size + len(payload)

    def _truncate(self, lsn: int) -> None:
        # Every cut goes through here, recover's of a torn tail included: a
        # read-only handle refuses it rather than leave the tail where the
        # caller asked for it gone. Options were reading on as cut=False does
        # (the caller asked for a cut, and would build on a file it believes
        # repaired) or this.
        self._check_writable()
        self._ops.truncate(self._fd, lsn - self._base)
        self._sync()
