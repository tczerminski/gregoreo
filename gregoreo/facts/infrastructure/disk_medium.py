"""The disk medium: TenantLog's record files in one data directory.

The `Medium` port over real files (docs/adr/0023 said "a disk medium comes
later"; docs/adr/0039). Each name is a WriteAheadLog file at that path under
the directory: `wal/<start>.seg`, `series.<lsn>.catalog` and `audit.log`.
"""

import contextlib
import fcntl
import os
import re
from collections.abc import Callable
from types import TracebackType

from gregoreo.facts.infrastructure import wal
from gregoreo.facts.infrastructure.wal import WriteAheadLog


class FileOps:
    """Every system call the disk medium and the WAL make, one thin method each.

    Why an object rather than calling `os` directly: a crash sweep (docs/adr/
    0024) has to fail each call in turn, and to drop what a power cut drops
    (data written but not synced). That needs one place every call goes
    through. Options were monkeypatching `os` in tests (it reaches every
    caller in the process, pytest's own files included, and a call added
    later under another name escapes it) or this injected object, which the
    WAL and the medium take explicitly, so a call that bypasses it stands
    out in review.
    """

    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        return os.open(path, flags, mode)

    def write(self, fd: int, data: bytes) -> int:
        return os.write(fd, data)

    def pread(self, fd: int, n: int, offset: int) -> bytes:
        return os.pread(fd, n, offset)

    def fsync(self, fd: int) -> None:
        # The WAL's sync: fdatasync.
        wal.sync(fd)

    def truncate(self, fd: int, size: int) -> None:
        os.ftruncate(fd, size)

    def unlink(self, path: str | os.PathLike[str]) -> None:
        os.unlink(path)

    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        # fsync on an O_DIRECTORY fd.
        wal.sync_directory(path)

    def listdir(self, path: str | os.PathLike[str]) -> list[str]:
        return os.listdir(path)

    def mkdir(self, path: str | os.PathLike[str]) -> None:
        os.mkdir(path)

    def fstat_size(self, fd: int) -> int:
        return os.fstat(fd).st_size

    def lock(self, fd: int) -> None:
        """Take an exclusive lock on `fd`'s file now, or raise BlockingIOError."""
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def close(self, fd: int) -> None:
        os.close(fd)


class DirectoryLocked(Exception):
    """Another DiskMedium (another process, most likely) holds the data directory."""


_WAL_DIR = "wal"
# The names TenantLog writes (tenant_log.segment_name, compacted_name,
# catalog_name, AUDIT), exactly: 20 digits, as they are padded.
# tests/test_medium_contract.py checks that every name they make is listed.
_NAME = re.compile(r"wal/[0-9]{20}\.(?:seg|col)|series\.[0-9]{20}\.catalog|audit\.log")


class DiskMedium:
    """A Medium on a directory: one WriteAheadLog file per name.

    Exactly the model's rules (MemoryMedium), proven by the shared contract
    tests, plus what only a directory has:

    - every create and every unlink is followed by a sync of the file's
      directory, and `wal/` is created and synced along with its parent;
    - one writer: an exclusive flock on the directory, held until `close`;
    - only names TenantLog writes are listed or opened; anything else in
      the directory is left alone.

    `read_only`: for `gregoreo verify`, beside `ingest`. No lock, so it opens
    while a writer holds the directory; no directory sync; `open` opens what
    is there, read-only (a missing name is FileNotFoundError, never created),
    and `delete` raises PermissionError. Every file it opens is a read-only
    WriteAheadLog, so no byte of the directory changes through it.

    Why a read-only medium rather than verifying a copy of the directory: a
    copy of 30 days of data is the cost local recovery refuses (a start that
    reads it all is what local recovery replaced), and a copy taken while
    `ingest` writes is no more consistent than reading in place. Options were
    that copy, a snapshot of the file system (not ours to take), or this: the
    same recovery, over files it can only read, with the writer's changes under
    it judged by the log's own facts (verify_log).
    """

    def __init__(
        self,
        directory: str | os.PathLike[str],
        base_of: Callable[[str], int] = lambda n: 0,
        *,
        ops: FileOps | None = None,
        read_only: bool = False,
    ) -> None:
        self._dir = os.fspath(directory)
        self._base_of = base_of
        self._ops = ops if ops is not None else FileOps()
        self._read_only = read_only
        # Whether wal/ was made durable by this medium (see _ensure_wal_dir).
        self._wal_ready = False
        # Missing, or not a directory: refused here, never created. Making
        # the data directory is the operator's (or the CLI's) call; creating
        # one would turn a typo in --data into an empty log nobody looks at.
        fd = self._ops.open(self._dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        if read_only:
            # No lock: a reader must run beside the one writer, which holds
            # it, and two readers can't harm each other. No sync of the root
            # either: what a previous writer left unsynced is the next
            # writer's to make durable (below), and a sync is a write. The
            # fd is kept as a writer's is, for `close` to mean the same.
            self._lock: int | None = fd
            return
        # One writer per data directory. Two writers would each append at
        # what they believe is the end, and each delete what it believes
        # retention allows: the log is lost, not just inconsistent. Options:
        # a lock file (a new file, which would have to be created, synced
        # and ignored by names(), and whose stale copy after a crash is a
        # question of its own) or flock on the directory itself (this). The
        # kernel drops a flock when the process dies, kill -9 included, so
        # nothing is ever stale. It is advisory: it stops another gregoreo,
        # not `rm`. Non-blocking: a second ingest should refuse at once and
        # say why, not hang until the first one exits.
        try:
            self._ops.lock(fd)
        except BlockingIOError:
            self._ops.close(fd)
            raise DirectoryLocked(f"{self._dir} is in use by another gregoreo") from None
        except BaseException:
            self._ops.close(fd)
            raise
        # The root's entries, once, now that this medium owns them: a
        # previous process may have created audit.log or a series.*.catalog
        # and died before its sync of the root returned, so the entry may
        # still be only in the page cache. Without this, only TenantLog's
        # open order (which happens to create another root file, and sync,
        # before relying on one) would cover it; options were that implicit
        # cover or one sync per process start (this), which holds whatever
        # order a later caller opens files in. wal/ gets the same once its
        # first segment is opened (_ensure_wal_dir).
        try:
            self._ops.sync_directory(self._dir)
        except BaseException:
            self._ops.close(fd)
            raise
        self._lock = fd

    def __enter__(self) -> DiskMedium:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        _trace: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Release the directory; open files stay usable, they are their owner's to close."""
        if self._lock is not None:
            fd, self._lock = self._lock, None
            self._ops.close(fd)

    def _path(self, name: str) -> str:
        if self._lock is None:
            raise RuntimeError("disk medium closed")
        # Only TenantLog's names, for two reasons: names() lists only those
        # (see below), so a file opened under another name would exist on
        # disk and not in the log's namespace, which the model never does;
        # and a name is a path, so "../x" would reach outside the directory.
        if not _NAME.fullmatch(name):
            raise ValueError(f"{name!r} is not a name the log writes")
        return os.path.join(self._dir, name)

    def names(self) -> list[str]:
        """The record files TenantLog could have written, sorted; nothing else.

        Anything else is ignored, and never deleted: an editor's swap file,
        a .DS_Store, a leftover from another tool. The other option was
        refusing to start over them, which would turn a Finder window opened
        on the data directory into an outage, for a file that can't hold any
        of the log's records. Listed, TenantLog
        would refuse it as a file of its own it can't read. Not a wildcard
        (`*.seg`) either: TenantLog parses the names it is given, so
        "wal/5.seg" would be read as a segment starting at 5.
        """
        if self._lock is None:
            raise RuntimeError("disk medium closed")
        found = self._ops.listdir(self._dir)
        # No wal/ yet (no segment ever): no segments. A file in its place is
        # NotADirectoryError, here: recovery lists the names before it
        # creates anything, so a data directory gregoreo can't use is
        # refused as found. Options were ignoring it here (what this did:
        # recovery then wrote a first catalog generation and failed at the
        # first segment's open, a refusal that changed the directory) or
        # this.
        with contextlib.suppress(FileNotFoundError):
            found += [f"{_WAL_DIR}/{n}" for n in self._ops.listdir(self._wal_dir())]
        return sorted(n for n in found if _NAME.fullmatch(n))

    def open(self, name: str, base: int = 0) -> WriteAheadLog:
        """Open or create the file. `base` must be the one its name gives (`base_of`).

        The model refuses a base that disagrees with an existing file's;
        here the name is where the base lives, so the rule holds for a new
        file too, before anything is created.
        """
        path = self._path(name)
        expected = self._base_of(name)
        if base != expected:
            raise ValueError(f"{name} starts at {expected}, not {base}")
        if self._read_only:
            # Opened as it is, or FileNotFoundError: wal/ isn't made either.
            return WriteAheadLog(path, base, ops=self._ops, read_only=True)

        def _ensure_wal_dir() -> None:
            # Once per medium, not "if it is missing": a previous process may
            # have created wal/ and died before syncing, so its entry may still
            # be only in the page cache. Two syncs per process start buy
            # certainty.
            if self._wal_ready:
                return
            path = self._wal_dir()
            with contextlib.suppress(FileExistsError):
                self._ops.mkdir(path)
            # wal/ itself (its own entries, none yet if new, so this is cheap)
            # and its entry in the root: a segment synced into a directory whose
            # own entry is lost is lost with it.
            self._ops.sync_directory(path)
            self._ops.sync_directory(self._dir)
            self._wal_ready = True

        if name.startswith(f"{_WAL_DIR}/"):
            _ensure_wal_dir()
        # WriteAheadLog syncs the directory itself when it creates the file.
        return WriteAheadLog(path, base, ops=self._ops)

    def delete(self, name: str) -> None:
        path = self._path(name)
        if self._read_only:
            raise PermissionError(f"disk medium opened read-only: {name} is not deleted")
        self._ops.unlink(path)
        # Without this a power cut can bring the file back: retention would
        # have deleted a segment the next start finds again, and a deleted
        # catalog generation would come back beside its successor.
        self._ops.sync_directory(os.path.dirname(path))

    def size(self, name: str) -> int:
        """The file's bytes: its records', headers included (no file header, see base_of)."""
        fd = self._ops.open(self._path(name), os.O_RDONLY | os.O_CLOEXEC)
        try:
            return self._ops.fstat_size(fd)
        finally:
            self._ops.close(fd)

    def _wal_dir(self) -> str:
        return os.path.join(self._dir, _WAL_DIR)
