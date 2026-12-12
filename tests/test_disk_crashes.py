"""A power cut at every system call of a store on disk (spec 2026-12-12-disk-medium).

The memory model's sweeps (tests/faults.py) prove TenantLog's rules over
MemoryMedium; they can't see DiskMedium's own calls: a create whose
directory was never synced, an unlink a power cut undoes, bytes written but
not yet synced. Here every call DiskMedium and WriteAheadLog make goes
through CachingOps (tests/disk_faults.py), which keeps what is only in the
page cache apart from what is durable, and the sweep cuts the power at each
call in turn. It proves our calls, not a filesystem's behaviour (the LazyFS
job does that).
"""

import errno
import os

import pytest

from gregoreo.application import TimeSeriesStore
from gregoreo.config import Retention
from gregoreo.domain import Labels
from gregoreo.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.infrastructure.tenant_log import TenantLog, base_of, catalog_name
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.test_retention import Clock

CPU = {"__name__": "cpu"}
A = {**CPU, "host": "a"}
B = {**CPU, "host": "b"}
# Small enough to roll every two or three batches, so the scenario starts
# several segments (each with a snapshot), deletes some by TTL and writes a
# catalog generation, in a few hundred calls: the sweep runs it once per call.
_SEGMENT_SIZE = 64
_TTL = 3
_LAST = 7


def _batch(t: int) -> list[tuple[dict[str, str], int, float]]:
    """Batch t's samples: b at every t, and a series of its own, so that each
    acknowledged batch has a sample `latest` can show (b alone would show
    only the newest)."""
    if t == 1:
        return [(A, 1, 1.0), (B, 1, 1.0)]
    return [(B, t, float(t)), ({**CPU, "batch": str(t)}, t, -float(t))]


def _store(m: DiskMedium, clock: Clock, retention: Retention | None = None) -> TimeSeriesStore:
    # The building blocks of open_memory_store, on a DiskMedium; Task 3
    # replaces that root with one that takes any medium.
    log = TenantLog(m, _SEGMENT_SIZE)
    try:
        return TimeSeriesStore(log, [], clock=clock, retention=retention)
    except BaseException:
        log.close()
        raise


class Journal:
    """What the scenario asked for: calls that returned, and the one that raised."""

    def __init__(self) -> None:
        self.acked: list[tuple[str, int]] = []
        self.inflight: tuple[str, int] | None = None

    def reset(self) -> None:
        self.acked.clear()
        self.inflight = None

    def send(self, s: TimeSeriesStore, t: int) -> None:
        self.inflight = ("batch", t)
        result = s.append_batch(_batch(t))
        assert not result.rejected
        self.acked.append(("batch", t))
        self.inflight = None

    def drop(self, s: TimeSeriesStore) -> None:
        self.inflight = ("drop", 0)
        s.drop_series({"host": "a"}, "decommissioned")
        self.acked.append(("drop", 0))
        self.inflight = None


def _scenario(journal: Journal):
    def scenario(ops: CachingOps) -> None:
        journal.reset()
        clock = Clock(1)
        with (
            DiskMedium(ops.root, base_of, ops=ops) as m,
            _store(m, clock, Retention(ttl_ms=_TTL)) as s,
        ):
            journal.send(s, 1)
            journal.drop(s)
            for t in range(2, _LAST + 1):
                clock.now = t
                journal.send(s, t)

    return scenario


class _Unsynced(FileOps):
    """The real calls, but no sync: what the check's own restart writes needn't last."""

    def fsync(self, fd: int) -> None:
        pass

    def sync_directory(self, path) -> None:
        pass


def _recovered(root) -> dict[Labels, tuple[int, float]]:
    """What a new process reads: the newest sample of every series."""
    # On the real files the crash left, through the real calls, but without
    # their syncs: the directory is deleted once checked, so the restart's
    # own durability is not under test, and on macOS each F_FULLFSYNC costs
    # milliseconds, two thirds of the sweep's time. Options were real syncs
    # (about 3x slower, for nothing the sweep checks) or this.
    #
    # A recovery that raises is a failed check too, not an error of the
    # test: a missing file between two segments, say, is WalCorrupted.
    try:
        with DiskMedium(root, base_of, ops=_Unsynced()) as m, _store(m, Clock(_LAST)) as s:
            return {labels: (x.timestamp, x.value) for _, labels, x in s.latest(CPU)}
    except Exception as error:
        raise AssertionError(f"recovery failed: {error!r}") from error


def _check(journal: Journal):
    """The acknowledgement rule: every call that returned is there, the one that
    raised may or may not be, and nothing never written is."""

    def check(root) -> None:
        seen = _recovered(root)
        possible = [*journal.acked, *([journal.inflight] if journal.inflight else [])]
        batches = [t for kind, t in possible if kind == "batch"]
        acked = [t for kind, t in journal.acked if kind == "batch"]
        written = {(Labels.of(lbl), t, v) for b in batches for lbl, t, v in _batch(b)}
        # Nothing invented: each series shows a sample some batch wrote.
        for labels, (t, v) in seen.items():
            assert (labels, t, v) in written, f"never written: {labels} {t} {v}"
        if not acked:
            return
        # The newest acknowledged batch, or the one in flight after it.
        assert seen.get(Labels.of(B), (0,))[0] >= max(acked), f"batch {max(acked)} missing"
        # Every acknowledged batch's own series, unless the TTL may have
        # dropped it: silent since t, it goes at a roll with now - TTL > t.
        now = max((t for t in batches if t <= _LAST), default=0)  # the scenario's clock
        for t in acked:
            if t > 1 and t >= now - _TTL:
                assert Labels.of({**CPU, "batch": str(t)}) in seen, f"batch {t} missing"
        if ("drop", 0) in journal.acked:
            assert Labels.of(A) not in seen, "an acknowledged drop came back"
        elif ("batch", 1) in journal.acked and journal.inflight != ("drop", 0):
            assert Labels.of(A) in seen, "batch 1 missing"

    return check


def test_the_scenario_rolls_deletes_drops_and_starts_a_catalog_generation(tmp_path):
    # What the sweep below cuts the power in: without a failure, every part
    # of the disk medium's life (several segments, TTL deletes, a drop, a
    # catalog generation past the first) is in it.
    journal = Journal()
    ops = CachingOps(tmp_path / "data")
    _scenario(journal)(ops)
    root = ops.crash()
    with DiskMedium(root, base_of) as m:
        names = m.names()
        with _store(m, Clock(_LAST)) as s:
            segments = s._log.segments()
    assert len(segments) > 2
    assert segments[0].start > 0  # TTL deleted the oldest
    assert catalog_name(0) not in names
    assert sum(n.startswith("series.") for n in names) == 1
    assert len(journal.acked) == _LAST + 1
    _check(journal)(root)
    # A few hundred calls: the sweep runs the scenario once per call.
    assert 100 < len(ops.calls) < 400


def test_every_system_call_crash_recovers():
    journal = Journal()
    calls = for_each_syscall_failure(_scenario(journal), _check(journal))
    # Every kind of call was in it: a failure at each was survived.
    assert calls > 100


class ForgetsCreateSync(CachingOps):
    """A mutant DiskMedium: a new file's directory is never synced.

    Through the file ops, where WriteAheadLog makes the call (DiskMedium
    hands it the ops): the sync right after an O_EXCL create returns
    without doing anything.
    """

    _created = False

    def open(self, path, flags, mode=0o644):
        fd = super().open(path, flags, mode)
        self._created = bool(flags & os.O_EXCL)
        return fd

    def sync_directory(self, path):
        if self._created:
            self._created = False
            return
        super().sync_directory(path)


class ForgetsMkdirSync(CachingOps):
    """A mutant DiskMedium: wal/ is made but neither it nor the root is synced."""

    _skip = 0

    def mkdir(self, path):
        super().mkdir(path)
        self._skip = 2

    def sync_directory(self, path):
        if self._skip:
            self._skip -= 1
            return
        super().sync_directory(path)


class ForgetsUnlinkSync(CachingOps):
    """A mutant DiskMedium: a delete's directory sync is skipped."""

    _unlinked = False

    def unlink(self, path):
        super().unlink(path)
        self._unlinked = True

    def sync_directory(self, path):
        if self._unlinked:
            self._unlinked = False
            return
        super().sync_directory(path)


class ForgetsFsync(CachingOps):
    """A mutant WriteAheadLog: an append returns without its bytes being durable."""

    def fsync(self, fd):
        if self._call("fsync"):
            raise self._fail("fsync")


@pytest.mark.parametrize("mutant", [ForgetsCreateSync, ForgetsMkdirSync, ForgetsUnlinkSync])
def test_a_forgotten_directory_sync_is_caught(mutant):
    # The sweep is only worth its runtime if it fails on the bugs it exists
    # for. A forgotten create sync: a segment whose records were synced, in a
    # directory whose entry for it was not, is gone after a power cut, and
    # its batches with it (or the catalog, synced later, names series the
    # log lost). The same for wal/ itself, and for a deleted segment that
    # comes back beside the catalog generation that outlived it.
    journal = Journal()
    with pytest.raises(AssertionError, match="missing|recovery failed"):
        for_each_syscall_failure(_scenario(journal), _check(journal), ops=mutant)


def test_a_forgotten_fsync_is_caught():
    # An append that returns before its bytes are durable. (An unsynced
    # truncate is not caught, and needn't be: it brings back a torn tail
    # recovery cuts again, and the next append's fsync syncs the size
    # anyway; no crash can tell the two apart.)
    journal = Journal()
    with pytest.raises(AssertionError, match="missing|recovery failed"):
        for_each_syscall_failure(_scenario(journal), _check(journal), ops=ForgetsFsync)


# Where a full disk fails a call: it allocates space.
_ALLOCATING = {"write", "create", "mkdir"}


@pytest.mark.parametrize("partly", [False, True], ids=["refused", "partly-done"])
def test_enospc_fails_the_store_and_recovers(tmp_path, partly):
    # Review Focus 3: the disk fills up during an append or a roll. ENOSPC
    # is not a power cut: the process lives on, and so does the page cache.
    # The store must raise (serve's fail-stop, Task 4), and a new process
    # must recover every acknowledged batch, from the cache as it stands
    # and from what a power cut after it would leave. A full disk refuses
    # the whole call, or does part of it: a short write, or a file created
    # whose fd never came back. Both, at every call that allocates.
    journal = Journal()
    probe = CachingOps(tmp_path / "probe")
    _scenario(journal)(probe)
    allocating = [i for i, call in enumerate(probe.calls, 1) if call in _ALLOCATING]
    assert {probe.calls[i - 1] for i in allocating} == _ALLOCATING
    for n in allocating:
        ops = CachingOps(tmp_path / f"run-{n}")
        ops.fail_after(n, torn=partly, dies=False)
        with pytest.raises(OSError) as raised:
            _scenario(journal)(ops)
        assert not ops.failure_pending
        if not (partly and probe.calls[n - 1] == "write"):
            assert raised.value.errno == errno.ENOSPC
        # A restart after the fail-stop, with the cache still there: the
        # recovery runs on the same files, cutting what a short write left,
        # and the log takes writes again.
        with DiskMedium(ops.root, base_of, ops=ops) as m, _store(m, Clock(_LAST)) as s:
            s.append_batch(_batch(_LAST + 1))
        journal.acked.append(("batch", _LAST + 1))
        _check(journal)(ops.crash())


# --- the model itself: CachingOps keeps only what a power cut keeps -------------


def _tree(root) -> dict[str, bytes | None]:
    found: dict[str, bytes | None] = {}
    for parent, dirs, files in os.walk(root):
        for d in dirs:
            found[os.path.relpath(os.path.join(parent, d), root)] = None
        for f in files:
            with open(os.path.join(parent, f), "rb") as raw:
                found[os.path.relpath(os.path.join(parent, f), root)] = raw.read()
    return found


_NEW = os.O_RDWR | os.O_APPEND | os.O_CREAT | os.O_EXCL


def test_an_unsynced_create_is_lost_and_a_synced_one_kept(tmp_path):
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    kept = ops.open(f"{root}/kept", _NEW)
    ops.write(kept, b"abc")
    ops.fsync(kept)
    ops.sync_directory(root)
    lost = ops.open(f"{root}/lost", _NEW)
    ops.write(lost, b"xyz")
    ops.fsync(lost)  # its data, not its name
    assert _tree(ops.crash()) == {"kept": b"abc"}


def test_unsynced_bytes_are_lost_unless_written_back(tmp_path):
    for writeback, expected in ((False, b"ab"), (True, b"abcd")):
        ops = CachingOps(tmp_path / f"wb-{writeback}")
        root = str(ops.root)
        fd = ops.open(f"{root}/f", _NEW)
        ops.sync_directory(root)
        ops.write(fd, b"ab")
        ops.fsync(fd)
        ops.write(fd, b"cd")
        assert ops.fstat_size(fd) == 4 and ops.pread(fd, 3, 1) == b"bcd"
        assert _tree(ops.crash(writeback=writeback)) == {"f": expected}


def test_an_unsynced_unlink_or_truncate_is_undone(tmp_path):
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    ops.sync_directory(root)
    fd = ops.open(f"{root}/sub/f", _NEW)
    ops.write(fd, b"abcd")
    ops.fsync(fd)
    ops.sync_directory(f"{root}/sub")
    ops.truncate(fd, 1)
    ops.close(fd)
    ops.unlink(f"{root}/sub/f")
    assert ops.listdir(f"{root}/sub") == []
    assert _tree(ops.crash()) == {"sub": None, "sub/f": b"abcd"}


def test_an_unsynced_mkdir_takes_its_files_with_it(tmp_path):
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    ops.mkdir(f"{root}/sub")
    fd = ops.open(f"{root}/sub/f", _NEW)
    ops.fsync(fd)
    ops.sync_directory(f"{root}/sub")
    assert _tree(ops.crash()) == {}


def test_the_model_refuses_what_the_system_would(tmp_path):
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    fd = ops.open(f"{root}/f", _NEW)
    with pytest.raises(FileExistsError):
        ops.open(f"{root}/f", _NEW)
    with pytest.raises(FileExistsError):
        ops.mkdir(f"{root}/f")
    with pytest.raises(FileNotFoundError):
        ops.open(f"{root}/g", os.O_RDONLY)
    with pytest.raises(FileNotFoundError):
        ops.unlink(f"{root}/g")
    with pytest.raises(NotADirectoryError):
        ops.open(f"{root}/f/x", _NEW)
    with pytest.raises(NotADirectoryError):
        ops.open(f"{root}/f", os.O_RDONLY | os.O_DIRECTORY)
    with pytest.raises(NotADirectoryError):
        ops.listdir(f"{root}/f")
    with pytest.raises(IsADirectoryError):
        ops.open(root, os.O_RDWR)
    with pytest.raises(OSError, match="outside"):
        ops.open(str(tmp_path), os.O_RDONLY)
    # One flock per file: a second holder is refused until the first closes.
    first = ops.open(root, os.O_RDONLY | os.O_DIRECTORY)
    second = ops.open(root, os.O_RDONLY | os.O_DIRECTORY)
    ops.lock(first)
    with pytest.raises(BlockingIOError):
        ops.lock(second)
    ops.close(first)
    ops.lock(second)
    ops.close(fd)
    with pytest.raises(OSError) as closed:
        ops.close(fd)
    assert closed.value.errno == errno.EBADF


def test_a_crashed_model_refuses_every_call(tmp_path):
    # Like MemoryMedium after crash(): the old process's handles are dead,
    # and a test that used them would see a state no restart could.
    ops = CachingOps(tmp_path / "d")
    fd = ops.open(str(ops.root), os.O_RDONLY | os.O_DIRECTORY)
    ops.crash()
    with pytest.raises(RuntimeError):
        ops.listdir(str(ops.root))
    with pytest.raises(RuntimeError):
        ops.crash()
    ops.close(fd)  # closing a dead process's handle changes nothing


def test_fail_after_counts_every_call_and_fires_once(tmp_path):
    ops = CachingOps(tmp_path / "d")
    with pytest.raises(ValueError):
        ops.fail_after(0)
    ops.fail_after(2, dies=False)
    root = str(ops.root)
    assert ops.failure_pending
    ops.listdir(root)
    with pytest.raises(OSError) as failed:
        ops.listdir(root)
    assert failed.value.errno == errno.EIO
    assert not ops.failure_pending
    assert ops.listdir(root) == []  # the process lives on
    assert ops.calls == ["listdir"] * 3


def test_a_power_cut_kills_the_process_mid_call(tmp_path):
    # Torn: the call reached the disk (for a write, half its bytes reached
    # the cache), then the power went before it returned. Every later call
    # fails: the process is gone.
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    fd = ops.open(f"{root}/f", _NEW)
    ops.sync_directory(root)
    ops.fail_after(1, torn=True)
    with pytest.raises(OSError) as failed:
        ops.write(fd, b"abcd")
    assert failed.value.errno == errno.ENOSPC
    with pytest.raises(RuntimeError):
        ops.fsync(fd)
    ops.close(fd)
    assert _tree(ops.crash(writeback=True)) == {"f": b"ab"}


def test_a_torn_call_that_fails_by_itself_still_cuts_the_power(tmp_path):
    # The WAL's O_EXCL create of a file that exists fails by itself; as the
    # torn call of a power cut it must still cut, or the process would live
    # on past its own death and the sweep would think the scenario caught it.
    ops = CachingOps(tmp_path / "d")
    root = str(ops.root)
    ops.close(ops.open(f"{root}/f", _NEW))
    ops.fail_after(1, torn=True)
    with pytest.raises(OSError) as failed:
        ops.open(f"{root}/f", _NEW)
    assert failed.value.errno == errno.ENOSPC
    with pytest.raises(RuntimeError):
        ops.listdir(root)
