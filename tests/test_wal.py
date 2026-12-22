import errno
import os
import struct
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType
from typing import Any, override

import pytest

from gregoreo.facts.infrastructure.disk_medium import FileOps
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted, WriteAheadLog


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "wal.bin"


@pytest.fixture
def wal(path: Path) -> Iterator[WriteAheadLog]:
    log = WriteAheadLog(path)
    list(log.recover())
    yield log
    log.close()


def test_append_and_read_before_recover_are_refused(path: Path) -> None:
    log = WriteAheadLog(path)
    with pytest.raises(RuntimeError):
        log.append(0, b"x")
    with pytest.raises(RuntimeError):
        list(log.read())
    log.close()


def test_records_carry_their_lsn(wal: WriteAheadLog) -> None:
    first = wal.append(1, b"abc")
    second = wal.append(0, b"")
    assert list(wal.read()) == [(first, 1, b"abc"), (second, 0, b"")]
    assert list(wal.read(start=second)) == [(second, 0, b"")]


def test_recover_truncates_torn_tail(path: Path, wal: WriteAheadLog) -> None:
    first = wal.append(0, b"first")
    good_end = wal.end
    wal.append(0, b"second")
    os.truncate(path, wal.end - 3)

    assert list(wal.recover()) == [(first, 0, b"first")]
    assert wal.end == good_end
    assert os.path.getsize(path) == good_end


def test_read_never_modifies_the_file(path: Path, wal: WriteAheadLog) -> None:
    wal.append(0, b"first")
    end = wal.end
    with open(path, "ab") as f:
        f.write(b"garbage past the durable end")

    assert len(list(wal.read())) == 1
    assert wal.end == end
    assert os.path.getsize(path) > end


def test_recover_rejects_corruption_before_tail(path: Path, wal: WriteAheadLog) -> None:
    wal.append(0, b"first")
    wal.append(0, b"y" * 60_000)
    wal.append(0, b"z" * 60_000)
    data = bytearray(path.read_bytes())
    data[25] ^= 0xFF  # flip a byte in the first record: not tail, so fatal
    path.write_bytes(bytes(data))

    with pytest.raises(WALCorrupted):
        list(wal.recover())


def test_recover_rejects_corruption_followed_by_valid_records_near_the_end(
    path: Path, wal: WriteAheadLog
) -> None:
    # Small records: the corrupted one sits well within the last 64 KiB,
    # where a byte-window heuristic would have mistaken it for a torn write.
    lsns = [wal.append(0, b"sample") for _ in range(100)]
    data = bytearray(path.read_bytes())
    data[lsns[95] + 20] ^= 0xFF  # corrupt the 96th of 100 records
    path.write_bytes(bytes(data))

    with pytest.raises(WALCorrupted):
        list(wal.recover())


def test_recover_truncates_garbage_after_last_record(path: Path, wal: WriteAheadLog) -> None:
    first = wal.append(0, b"first")
    good_end = wal.end
    with open(path, "ab") as f:
        f.write(b"\x00" * 40)  # e.g. file extended by a crash, data never written

    assert list(wal.recover()) == [(first, 0, b"first")]
    assert os.path.getsize(path) == good_end


# gregoreo supports Linux only (ADR 0052): the WAL syncs a file with
# fdatasync and a directory with fsync, whatever `fcntl` offers. The tests
# below load wal and disk_medium afresh where `fcntl` has F_FULLFSYNC (macOS
# has it, Linux has not), so a sync chosen by what the platform offers, as
# it once was, shows as a call other than fdatasync. The fresh modules stand
# in for the real ones only for the test; monkeypatch puts the real ones back.


def _loaded_where_fcntl_offers_f_fullfsync(monkeypatch: pytest.MonkeyPatch) -> list[ModuleType]:
    """`wal` and `disk_medium` as an import loads them where fcntl.F_FULLFSYNC exists."""
    import fcntl
    import importlib.util
    import sys

    import gregoreo.facts.infrastructure as infrastructure

    monkeypatch.setattr(fcntl, "F_FULLFSYNC", 51, raising=False)  # macOS' value
    loaded: list[ModuleType] = []
    for name in ("wal", "disk_medium"):  # disk_medium imports wal: wal first
        qualified = f"gregoreo.facts.infrastructure.{name}"
        spec = importlib.util.spec_from_file_location(qualified, sys.modules[qualified].__file__)
        assert spec is not None, qualified
        assert spec.loader is not None, qualified
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, qualified, module)
        monkeypatch.setattr(infrastructure, name, module)
        spec.loader.exec_module(module)
        loaded.append(module)
    return loaded


def _recording_syncs(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every open, fsync, fdatasync and fcntl from now on, by the path its fd names.

    fcntl.fcntl is recorded and not made: F_FULLFSYNC is no command on Linux.
    """
    import fcntl

    from tests.stores import fd_path

    calls: list[tuple[object, ...]] = []
    real_open, real_fsync, real_fdatasync = os.open, os.fsync, os.fdatasync

    def opening(path: str | os.PathLike[str], flags: int, *rest: int) -> int:
        calls.append(("open", str(path), flags))
        return real_open(path, flags, *rest)

    def fsyncing(fd: int) -> None:
        calls.append(("fsync", fd_path(fd)))
        real_fsync(fd)

    def fdatasyncing(fd: int) -> None:
        calls.append(("fdatasync", fd_path(fd)))
        real_fdatasync(fd)

    def controlling(_fd: int, command: int, *_rest: object) -> int:
        calls.append(("fcntl", command))
        return 0

    monkeypatch.setattr(os, "open", opening)
    monkeypatch.setattr(os, "fsync", fsyncing)
    monkeypatch.setattr(os, "fdatasync", fdatasyncing)
    monkeypatch.setattr(fcntl, "fcntl", controlling)
    return calls


def test_the_wal_syncs_with_fdatasync_even_where_fcntl_offers_f_fullfsync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wal_module, disk_medium = _loaded_where_fcntl_offers_f_fullfsync(monkeypatch)
    assert wal_module.SYNC_METHOD == "fdatasync"
    log = wal_module.WriteAheadLog(tmp_path / "wal.bin", ops=disk_medium.FileOps())
    try:
        list(log.recover())
        calls = _recording_syncs(monkeypatch)
        log.append(0, b"x")
        recorded = list(calls)
    finally:
        monkeypatch.undo()
        log.close()
    # One append, one sync: an fdatasync of the WAL's own file, nothing else.
    assert recorded == [("fdatasync", str(tmp_path / "wal.bin"))]


def test_a_directory_is_synced_with_fsync_even_where_fcntl_offers_f_fullfsync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, disk_medium = _loaded_where_fcntl_offers_f_fullfsync(monkeypatch)
    calls = _recording_syncs(monkeypatch)
    disk_medium.FileOps().sync_directory(tmp_path)
    recorded = list(calls)
    monkeypatch.undo()
    (opened, path, flags), *rest = recorded
    assert (opened, path) == ("open", str(tmp_path))
    assert flags & os.O_DIRECTORY
    assert rest == [("fsync", str(tmp_path))]


def test_sync_directory_accepts_a_directory(tmp_path: Path) -> None:
    from gregoreo.facts.infrastructure.wal import sync_directory

    sync_directory(tmp_path)  # must not raise


def test_a_directory_is_synced_with_fsync_through_a_read_only_directory_fd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Retention's unlinks and a catalog generation's delete are durable only
    # through the directory's sync, or a power cut could bring a deleted
    # segment back beside a newer catalog generation. The directory gets an
    # fsync, through an fd opened as a directory and closed on exec.
    import fcntl

    from gregoreo.facts.infrastructure.wal import sync_directory

    calls: list[tuple[str, int | None]] = []
    real_open, real_fcntl, real_fsync = os.open, fcntl.fcntl, os.fsync

    def opening(path: str | os.PathLike[str], flags: int, *rest: int) -> int:
        calls.append(("open", flags))
        return real_open(path, flags, *rest)

    def controlling(fd: int, command: int, *rest: int) -> int:
        calls.append(("fcntl", command))
        return real_fcntl(fd, command, *rest)

    def syncing(fd: int) -> None:
        calls.append(("fsync", None))
        real_fsync(fd)

    monkeypatch.setattr(os, "open", opening)
    monkeypatch.setattr(fcntl, "fcntl", controlling)
    monkeypatch.setattr(os, "fsync", syncing)
    sync_directory(tmp_path)
    monkeypatch.undo()
    assert calls[0][0] == "open"
    flags = calls[0][1]
    assert flags is not None
    assert flags & os.O_DIRECTORY
    assert flags & os.O_CLOEXEC
    assert flags & os.O_ACCMODE == os.O_RDONLY
    assert calls[1:] == [("fsync", None)]


def test_a_file_is_not_synced_as_a_directory(tmp_path: Path) -> None:
    from gregoreo.facts.infrastructure.wal import sync_directory

    (tmp_path / "f").write_bytes(b"x")
    before = _open_fds()
    with pytest.raises(NotADirectoryError):
        sync_directory(tmp_path / "f")
    assert _open_fds() == before
    assert (tmp_path / "f").read_bytes() == b"x"


class _Ops(FileOps):
    """The real calls, with directory syncs noted and chosen calls failing."""

    def __init__(
        self,
        *,
        fail_sync_directory: bool = False,
        write: Callable[[int, bytes], int] | None = None,
        fsync: Callable[[int], None] | None = None,
    ) -> None:
        self.synced: list[str] = []
        self._fail_sync_directory = fail_sync_directory
        self.on_write = write
        self.on_fsync = fsync

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        if self._fail_sync_directory:
            raise OSError("sync failed")
        self.synced.append(os.fspath(path))

    @override
    def write(self, fd: int, data: bytes) -> int:
        if self.on_write is not None:
            return self.on_write(fd, data)
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        if self.on_fsync is not None:
            self.on_fsync(fd)
        super().fsync(fd)


def test_creating_the_log_syncs_its_directory_once(tmp_path: Path) -> None:
    ops = _Ops()
    path = tmp_path / "wal.bin"
    WriteAheadLog(path, ops=ops).close()
    WriteAheadLog(path, ops=ops).close()  # opening an existing log changes no directory entry
    assert ops.synced == [str(tmp_path)]


def _open_fds() -> int:
    return len(os.listdir("/dev/fd"))


def test_a_log_whose_directory_cannot_be_synced_is_not_opened(tmp_path: Path) -> None:
    before = _open_fds()
    with pytest.raises(OSError, match="sync failed"):
        WriteAheadLog(tmp_path / "wal.bin", ops=_Ops(fail_sync_directory=True))
    assert _open_fds() == before  # and its descriptor is not leaked


def _wal_with(path: Path, ops: FileOps) -> WriteAheadLog:
    log = WriteAheadLog(path, ops=ops)
    list(log.recover())
    return log


def test_a_short_write_is_an_error_and_the_end_stays(path: Path) -> None:
    def short(fd: int, data: bytes) -> int:
        return os.write(fd, data[:3])

    log = _wal_with(path, _Ops(write=short))
    end = log.end
    with pytest.raises(OSError, match="short write"):
        log.append(0, b"payload")
    assert log.end == end
    log.close()


def _fail(_fd: int) -> None:
    raise OSError("fsync failed")


def test_after_a_short_write_the_log_refuses_until_recovered(path: Path) -> None:
    # A short write's bytes are in the file, so it no longer ends at the
    # log's end. Appending after them would put a record at an offset its
    # LSN doesn't name, read back as a torn tail and cut: an acknowledged
    # record lost. So the next append refuses, and recovery, which cuts the
    # torn bytes, makes the log writable again.
    ops = _Ops()
    log = _wal_with(path, ops)
    first = log.append(0, b"first")
    end = log.end
    ops.on_write = lambda fd, data: os.write(fd, data[:3])
    with pytest.raises(OSError, match="short write"):
        log.append(0, b"failed")
    ops.on_write = None
    assert log.end == end
    with pytest.raises(OSError, match="does not end"):
        log.append(0, b"after")
    assert [lsn for lsn, _, _ in log.recover()] == [first]
    assert log.end == end
    assert log.append(0, b"after") == end
    log.close()


@pytest.mark.parametrize("where", ["append", "truncate"])
def test_after_a_failed_sync_the_handle_refuses_everything(path: Path, where: str) -> None:
    # fsyncgate: after a failed fsync, Linux may mark the pages clean
    # without writing them, so this handle's page cache can hold what the
    # disk doesn't. Recovering in place would read it back as durable;
    # only a fresh open (a new process, after the fail-stop) may read the
    # file again. Whether the record survived is then the disk's answer.
    ops = _Ops()
    log = _wal_with(path, ops)
    first = log.append(0, b"first")
    if where == "truncate":
        with open(path, "ab") as raw:
            raw.write(b"\x07" * 5)  # a torn tail for recover() to cut, and sync
        recovering = log.recover()
        ops.on_fsync = _fail
        with pytest.raises(OSError, match="fsync failed"):
            list(recovering)
    else:
        ops.on_fsync = _fail
        with pytest.raises(OSError, match="fsync failed"):
            log.append(0, b"failed")
    ops.on_fsync = None
    for call in (
        lambda: log.append(0, b"after"),
        lambda: list(log.read()),
        lambda: list(log.recover()),
    ):
        with pytest.raises(OSError, match="a sync failed"):
            call()
    log.close()
    fresh = WriteAheadLog(path)
    kept = [lsn for lsn, _, _ in fresh.recover()]
    assert kept[0] == first
    fresh.append(0, b"after")
    fresh.close()


def test_an_append_to_a_file_that_grew_under_the_log_is_refused(
    path: Path, wal: WriteAheadLog
) -> None:
    wal.append(0, b"first")
    with open(path, "ab") as f:
        f.write(b"garbage past the durable end")
    size = os.path.getsize(path)
    with pytest.raises(OSError, match="does not end"):
        wal.append(0, b"second")
    assert os.path.getsize(path) == size


def test_records_carry_their_lsn_from_the_base(path: Path) -> None:
    log = WriteAheadLog(path, 4096)
    list(log.recover())
    first = log.append(1, b"abc")
    second = log.append(2, b"")
    assert (first, second) == (4096, 4096 + HEADER_SIZE + 3)
    log.close()
    again = WriteAheadLog(path, 4096)
    assert [lsn for lsn, _, _ in again.recover()] == [first, second]
    again.close()
    # The CRC covers the LSN: the same bytes under another base are not
    # records. (Strict, as a closed segment is recovered: a lenient recovery
    # would take them for a torn tail.)
    size = os.path.getsize(path)
    other = WriteAheadLog(path, 0)
    with pytest.raises(WALCorrupted):
        list(other.recover(strict=True))
    other.close()
    assert os.path.getsize(path) == size


@pytest.mark.parametrize("wrong", ["length past the end", "checksum"])
def test_bytes_that_only_look_like_a_record_are_a_torn_tail(
    path: Path, wal: WriteAheadLog, wrong: str
) -> None:
    # Recovery tells a torn tail from corruption by searching the rest of the
    # file for a valid record. A header that names its own position is not
    # enough to count as one: its length must fit and its checksum match.
    first = wal.append(0, b"first")
    end = wal.end
    fake_at = end + 1
    payload = b"xyz"
    length = 1_000 if wrong == "length past the end" else len(payload)
    fake = struct.pack("<IIQB", 0, length, fake_at, 0) + payload
    with open(path, "ab") as f:
        f.write(b"\x00" + fake)

    assert list(wal.recover()) == [(first, 0, b"first")]
    assert os.path.getsize(path) == end


def test_recovery_makes_what_it_read_durable(tmp_path: Path) -> None:
    # A record can be in the page cache and not on disk when a new process
    # opens the file: its writer was killed between write and fsync (kill
    # -9, no power cut), or its fsync failed and the store fail-stopped
    # (this test; both leave the same cache). Recovery reads the cache, so
    # it takes the record as one of the log's; if what is built on it next
    # is in another file (a roll: the next segment starts at this one's
    # end), nothing syncs this file again, and a power cut leaves a gap
    # between the two: the log can't open. Found by the disk crash tests
    # (test_disk_crashes, fsync-eio). So recovery syncs the file once it
    # has read it. Options were syncing only before a roll (every later
    # path that relies on a file's end would have to remember) or this,
    # one fsync per file per start. (A failed fsync whose pages the kernel
    # marked clean is beyond it: the later fsync has nothing to write.)
    from tests.disk_faults import CachingOps

    ops = CachingOps(tmp_path / "d")
    path = ops.root / "wal.bin"
    log = WriteAheadLog(path, ops=ops)
    list(log.recover())
    first = log.append(0, b"first")
    ops.fail_after(3, dies=False)  # the next append: fstat, write, then its fsync fails
    with pytest.raises(OSError, match="injected at fsync"):
        log.append(0, b"unsynced")
    log.close()
    fresh = WriteAheadLog(path, ops=ops)
    read = [lsn for lsn, _, _ in fresh.recover()]
    assert read[0] == first
    assert len(read) == 2
    fresh.close()
    survivor = WriteAheadLog(ops.crash() / "wal.bin")
    assert [lsn for lsn, _, _ in survivor.recover()] == read
    survivor.close()


def test_a_sync_that_fails_in_recovery_poisons_the_handle(path: Path) -> None:
    # recover() syncs what it read (above); if that sync fails, the handle
    # is as poisoned as after a failed append's: nothing more through it.
    ops = _Ops(fsync=_fail)
    log = WriteAheadLog(path, ops=ops)
    with pytest.raises(OSError, match="fsync failed"):
        list(log.recover())
    ops.on_fsync = None
    for call in (
        lambda: list(log.recover()),
        lambda: log.append(0, b"after"),
        lambda: list(log.read()),
    ):
        with pytest.raises(OSError, match="a sync failed"):
            call()
    log.close()


@pytest.mark.parametrize("where", ["append", "truncate"])
def test_an_eio_from_fdatasync_itself_poisons_the_handle_until_a_new_open(
    path: Path, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    # The poison tests above fail `FileOps.fsync`, the seam. This one fails
    # the system call underneath it, `os.fdatasync`, the only sync a file
    # gets on Linux (ADR 0052), with the errno a failing disk gives (EIO),
    # once. What must hold (ADR 0039, "fsyncgate": nothing in the process
    # writes through that handle): the failing call raises; this handle then
    # refuses every append, read, recover and cut, and makes no further
    # sync; the file keeps byte for byte what the failed call left;
    # and a new open, as a new process makes after the fail-stop, reads the
    # file and appends again.
    log = WriteAheadLog(path)
    list(log.recover())
    first = log.append(0, b"first")
    real = os.fdatasync
    calls: list[int] = []

    def failing_once(fd: int) -> None:
        calls.append(fd)
        if len(calls) == 1:
            raise OSError(errno.EIO, os.strerror(errno.EIO))
        real(fd)

    if where == "truncate":
        with open(path, "ab") as raw:
            raw.write(b"\x07" * 5)  # a torn tail: recover() cuts it, then syncs
        monkeypatch.setattr(os, "fdatasync", failing_once)
        with pytest.raises(OSError, match="Input/output error") as raised:
            list(log.recover())
    else:
        monkeypatch.setattr(os, "fdatasync", failing_once)
        with pytest.raises(OSError, match="Input/output error") as raised:
            log.append(0, b"failed")
    assert raised.value.errno == errno.EIO
    left = path.read_bytes()
    for call in (
        lambda: log.append(0, b"after"),
        lambda: list(log.read()),
        lambda: list(log.recover()),
        lambda: log.cut_tail(first),  # a truncate and a sync: a write too
    ):
        with pytest.raises(OSError, match="a sync failed"):
            call()
    assert len(calls) == 1, "the poisoned handle synced again"
    assert path.read_bytes() == left
    log.close()
    fresh = WriteAheadLog(path)
    kept = [lsn for lsn, _, _ in fresh.recover()]
    assert kept[0] == first
    end = fresh.end
    assert fresh.append(0, b"after") == end
    fresh.close()


# --- read-only: verify's handle, which writes nothing -------------------------------------


class _Calls(FileOps):
    """The real calls, each one's name noted, and each open's flags."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.flags: list[int] = []

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        self.flags.append(flags)
        return super().open(path, flags, mode)

    @override
    def fsync(self, fd: int) -> None:
        self.calls.append("fsync")
        super().fsync(fd)

    @override
    def truncate(self, fd: int, size: int) -> None:
        self.calls.append("truncate")
        super().truncate(fd, size)

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        self.calls.append("sync_directory")
        super().sync_directory(path)


def _written(path: Path, *payloads: bytes) -> None:
    log = WriteAheadLog(path)
    list(log.recover())
    for payload in payloads:
        log.append(1, payload)
    log.close()


def test_a_read_only_log_opens_without_writing_and_never_creates(path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        WriteAheadLog(path, read_only=True)
    assert not path.exists()
    _written(path, b"a", b"b")
    ops = _Calls()
    log = WriteAheadLog(path, ops=ops, read_only=True)
    try:
        assert [p for _, _, p in log.recover()] == [b"a", b"b"]
        assert [p for _, _, p in log.read()] == [b"a", b"b"]
        assert log.end == path.stat().st_size
    finally:
        log.close()
    # O_RDONLY, no create: and no sync, since durability is the writer's
    # business and a sync is a write to the drive's cache.
    assert all(f & (os.O_RDWR | os.O_WRONLY | os.O_CREAT) == 0 for f in ops.flags)
    assert ops.calls == []


def test_a_read_only_log_refuses_append_and_cut_tail(path: Path) -> None:
    _written(path, b"a")
    with open(path, "ab") as raw:
        raw.write(b"torn")
    before = path.read_bytes()
    log = WriteAheadLog(path, read_only=True)
    try:
        assert [p for _, _, p in log.recover(cut=False)] == [b"a"]
        with pytest.raises(PermissionError, match="read-only"):
            log.cut_tail()
        with pytest.raises(PermissionError, match="read-only"):
            log.cut_tail(0)
        with pytest.raises(PermissionError, match="read-only"):
            log.append(1, b"b")
        # A torn tail that recover would cut: refused rather than cut.
        with pytest.raises(PermissionError, match="read-only"):
            list(log.recover())
    finally:
        log.close()
    assert path.read_bytes() == before


def test_a_read_only_log_refuses_a_cut_with_no_tail(path: Path) -> None:
    # Nothing to cut: still refused, so a caller never takes a read-only
    # handle for one it may write through.
    _written(path, b"a")
    log = WriteAheadLog(path, read_only=True)
    try:
        list(log.recover())
        with pytest.raises(PermissionError, match="read-only"):
            log.cut_tail()
    finally:
        log.close()
