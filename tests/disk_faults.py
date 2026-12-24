"""A power cut at every system call, as SQLite's test harness does it (docs/adr/0024).

tests/faults.py fails the 1st, 2nd, 3rd, ... append of a MemoryMedium. This
is the same loop one level down: CachingOps is a FileOps that keeps a model
of the page cache apart from the disk, and `for_each_syscall_failure` runs a
scenario on a fresh one failing at system call 1, then 2, and so on, and
after each failure `check` looks at the directory a restart would find.
"""

import contextlib
import errno
import os
import shutil
import tempfile
from collections.abc import Callable, Collection, Iterator
from pathlib import Path
from typing import override

from gregoreo.facts.infrastructure.disk_medium import FileOps


class Unsynced(FileOps):
    """The real calls, but no sync: for a directory no power cut is tried on."""

    @override
    def fsync(self, fd: int) -> None:
        pass

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        pass


class _File:
    """One inode: what the cache holds, and what the last fsync made durable."""

    def __init__(self) -> None:
        self.data = bytearray()
        self.durable = b""


class _Dir:
    """A directory: its entries as the cache has them, and as last synced."""

    def __init__(self) -> None:
        self.entries: dict[str, _File | _Dir] = {}
        self.durable: dict[str, _File | _Dir] = {}


# The failure each call raises. ENOSPC where a full disk is what fails it
# (the disk filling up mid-append): a write, a create, a mkdir. EIO for
# the rest, the error a dying device gives; what the code under test does
# with an OSError is the same either way, only the message differs.
ALLOCATING = frozenset({"write", "create", "mkdir"})


class CachingOps(FileOps):
    """FileOps over a model of a POSIX filesystem at `root`, with a page cache.

    Nothing reaches the real disk until `crash()`, which writes, at `root`,
    the durable state alone: what a restart after a power cut finds.

    - `write` (O_APPEND only, which is all the WAL uses) goes to the cache;
      `fsync(fd)` makes that file's bytes durable, not its name.
    - Creates, unlinks and mkdirs change a directory's cached entries;
      `sync_directory` makes them durable. A file whose entry was never
      synced is gone after a crash, however much of it was fsynced; an
      unlink never synced leaves the file there, with its durable bytes.
    - `lock` is one flock per inode, released when its fd closes.

    Why a model in memory rather than real files plus a record of what is
    synced: a real filesystem may write back any unsynced page at any time,
    so what is "only in the cache" can't be read back from it; the model
    holds both copies exactly. Its limits: it is POSIX as the WAL relies on
    it, not every filesystem's extra guarantees (ext4 syncing a new file's
    entry with its data, say), which is the point: we must not rely on them.

    It relies on every create and unlink being immediately followed by its
    sync_directory, and checks it (`strict`; an AssertionError otherwise).
    Why: a directory entry's own writeback (the kernel making an unsynced
    create or unlink durable early, which it may) is not modelled. With
    nothing between the change and its sync, the only states such a
    writeback could leave are the ones the sweep already crashes in: the
    change torn (done, then the cut), or its sync done. A call in between
    would open states the model can't produce, so it is refused rather
    than silently under-tested. Off for mutants that skip the sync on
    purpose, and for tests of the model itself.
    """

    # Whether a create or unlink must be followed by its directory's sync.
    strict = True

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        strict: bool | None = None,
        seed: str | os.PathLike[str] | None = None,
    ) -> None:
        # The data directory exists (the operator made it, and its own entry
        # is not ours to sync); nothing else does yet, unless `seed` names a
        # directory whose tree the model starts from, all of it durable:
        # what a restart finds after a power cut, for a sweep of the restart
        # itself (test_disk_crashes, the two-phase sweep). Options were a
        # real directory under the restart (its unsynced changes could not
        # be dropped again) or loading it into the model (this).
        self.root = Path(root)
        self._tree = _Dir() if seed is None else _load(Path(seed))
        self._fds: dict[int, tuple[_File | _Dir, int]] = {}
        self._next_fd = 1000
        self._locks: dict[int, int] = {}
        self._alive = True
        self._crashed = False
        self._until_failure: int | None = None
        self._torn = False
        self._dies = True
        self.calls: list[str] = []
        if strict is not None:
            self.strict = strict
        # The directory (its path parts) a create or unlink just changed,
        # and what changed it: its sync must be the next call.
        self._owed: tuple[tuple[str, ...], str] | None = None

    # --- failures -------------------------------------------------------------

    def fail_after(self, n: int, *, torn: bool = False, dies: bool = True) -> None:
        """The n-th next system call raises OSError (ENOSPC for a write).

        Clean (`torn=False`): it fails before having any effect. Torn: it
        had its effect (a write, half its bytes, in the cache) and then
        failed. With `dies`, it is a power cut: every later call fails too,
        the process is gone, and only `crash()` goes on (torn and clean then
        bracket the moment of the cut). Without, the process lives on, as
        after ENOSPC: a torn write is then a short write, which returns
        what it wrote instead of raising, as write(2) does.
        """
        if n < 1:
            raise ValueError("fail_after counts calls from 1")
        self._until_failure = n
        self._torn = torn
        self._dies = dies

    @property
    def failure_pending(self) -> bool:
        """Whether a `fail_after` failure is armed and has not fired yet."""
        return self._until_failure is not None

    def _call(self, name: str) -> bool:
        """Count one call; raise if the process is dead. True if this one fails.

        The caller fails it: before its effect if clean, after if torn.
        """
        if not self._alive:
            raise RuntimeError("the power is off - restart on crash()")
        if self._owed is not None and name != "sync_directory":
            raise AssertionError(
                f"{name} after {self._owed[1]} before its directory's sync, which the"
                " model relies on (see CachingOps)"
            )
        self.calls.append(name)
        if self._until_failure is None:
            return False
        self._until_failure -= 1
        if self._until_failure:
            return False
        self._until_failure = None
        return True

    def _fail(self, name: str) -> OSError:
        if self._dies:
            # Dead: whatever the process still tries on its way out (a
            # finally, an __exit__) must not reach the files, or the crash
            # would hold a state no power cut leaves. The same rule as
            # MemoryMedium._die.
            self._alive = False
        code = errno.ENOSPC if name in ALLOCATING else errno.EIO
        return OSError(code, f"{os.strerror(code)} (injected at {name})")

    @contextlib.contextmanager
    def _effect(self, name: str) -> Iterator[bool]:
        """Count the call and wrap its effect; yields whether it is the failing one.

        Clean: it fails before having any effect. Torn: it has its effect,
        then fails before returning; and if the effect itself raises (an
        O_EXCL create of a file that exists), the failure is still this
        call's, so a power cut still cuts.
        """
        failing = self._call(name)
        if failing and not self._torn:
            raise self._fail(name)
        try:
            yield failing
        except OSError:
            if failing:
                raise self._fail(name) from None
            raise
        if failing:
            raise self._fail(name)

    # --- paths ----------------------------------------------------------------

    def _parts(self, path: str | os.PathLike[str]) -> list[str]:
        rel = os.path.relpath(os.fspath(path), self.root)
        if rel == os.curdir:
            return []
        parts = rel.split(os.sep)
        if os.pardir in parts:
            raise OSError(errno.EACCES, f"{path} is outside the model's root {self.root}")
        return parts

    def _parent(self, path: str | os.PathLike[str]) -> tuple[_Dir, str]:
        *dirs, name = self._parts(path)
        node: _File | _Dir = self._tree
        for part in dirs:
            if not isinstance(node, _Dir):
                raise NotADirectoryError(errno.ENOTDIR, "Not a directory", os.fspath(path))
            if part not in node.entries:
                raise FileNotFoundError(errno.ENOENT, "No such file", os.fspath(path))
            node = node.entries[part]
        if not isinstance(node, _Dir):
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", os.fspath(path))
        return node, name

    def _node(self, path: str | os.PathLike[str]) -> _File | _Dir:
        if not self._parts(path):
            return self._tree
        parent, name = self._parent(path)
        if name not in parent.entries:
            raise FileNotFoundError(errno.ENOENT, "No such file", os.fspath(path))
        return parent.entries[name]

    def _owe(self, path: str | os.PathLike[str], change: str) -> None:
        if self.strict:
            self._owed = (tuple(self._parts(path)[:-1]), f"{change} of {os.fspath(path)}")

    def _dir(self, path: str | os.PathLike[str]) -> _Dir:
        node = self._node(path)
        if not isinstance(node, _Dir):
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", os.fspath(path))
        return node

    def _file(self, fd: int) -> _File:
        node, _ = self._fds[fd]
        assert isinstance(node, _File), "a directory's fd used as a file's"
        return node

    # --- FileOps --------------------------------------------------------------

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        creates = bool(flags & os.O_CREAT)
        name = "create" if creates else "open"
        with self._effect(name) as failing:
            return self._open(path, flags, creates=creates, failing=failing)

    def _open(
        self, path: str | os.PathLike[str], flags: int, *, creates: bool, failing: bool
    ) -> int:
        try:
            node = self._node(path)
        except FileNotFoundError:
            if not creates:
                raise
            parent, entry = self._parent(path)
            node = parent.entries[entry] = _File()
            if not failing:
                self._owe(path, "a create")
        else:
            if creates and flags & os.O_EXCL:
                raise FileExistsError(errno.EEXIST, "File exists", os.fspath(path))
        if flags & os.O_DIRECTORY and not isinstance(node, _Dir):
            raise NotADirectoryError(errno.ENOTDIR, "Not a directory", os.fspath(path))
        if isinstance(node, _Dir) and flags & os.O_ACCMODE != os.O_RDONLY:
            raise IsADirectoryError(errno.EISDIR, "Is a directory", os.fspath(path))
        fd, self._next_fd = self._next_fd, self._next_fd + 1
        # Torn: the file exists now, but the caller never gets its fd.
        if not failing:
            self._fds[fd] = (node, flags)
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        # Not through _effect: a short write (torn, the process alive) returns.
        failing = self._call("write")
        if failing and not self._torn:
            raise self._fail("write")
        _, flags = self._fds[fd]
        # Writes at a position aren't modelled: nothing makes them.
        assert flags & os.O_APPEND, "only O_APPEND writes are modelled"
        file = self._file(fd)
        # Torn or short: half, as many bytes as some, and fewer than a
        # record's header for the smallest records. The other options were
        # every length from 1 up (a sweep inside the sweep, for a WAL whose
        # recovery treats any partial tail alike) or none, which would never
        # put a partial record where recovery has to cut it. What half can't
        # show, a tail of zeros (a size extended before its data) or a tear
        # exactly on a header's boundary, is the LazyFS job's (tests/lazyfs),
        # on a real filesystem's own idea of a partial write.
        wrote = len(data) // 2 if failing else len(data)
        file.data += data[:wrote]
        if failing and self._dies:
            raise self._fail("write")
        # A short write is not an error to write(2): it returns the count.
        return wrote

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        with self._effect("pread"):
            return bytes(self._file(fd).data[offset : offset + n])

    @override
    def fsync(self, fd: int) -> None:
        with self._effect("fsync"):
            file = self._file(fd)
            file.durable = bytes(file.data)

    @override
    def truncate(self, fd: int, size: int) -> None:
        with self._effect("truncate"):
            file = self._file(fd)
            del file.data[size:]
            file.data += bytes(size - len(file.data))

    @override
    def unlink(self, path: str | os.PathLike[str]) -> None:
        with self._effect("unlink") as failing:
            parent, name = self._parent(path)
            node = parent.entries.get(name)
            if node is None:
                raise FileNotFoundError(errno.ENOENT, "No such file", os.fspath(path))
            if isinstance(node, _Dir):
                raise IsADirectoryError(errno.EISDIR, "Is a directory", os.fspath(path))
            del parent.entries[name]
            if not failing:  # torn: the process never learns, and owes nothing
                self._owe(path, "an unlink")

    @override
    def sync_directory(self, path: str | os.PathLike[str]) -> None:
        if self._owed is not None:
            owed, self._owed = self._owed, None
            if tuple(self._parts(path)) != owed[0]:
                raise AssertionError(f"{path} synced after {owed[1]} elsewhere")
        with self._effect("sync_directory"):
            directory = self._dir(path)
            directory.durable = dict(directory.entries)

    @override
    def listdir(self, path: str | os.PathLike[str]) -> list[str]:
        with self._effect("listdir"):
            return list(self._dir(path).entries)

    @override
    def mkdir(self, path: str | os.PathLike[str]) -> None:
        with self._effect("mkdir"):
            parent, name = self._parent(path)
            if name in parent.entries:
                raise FileExistsError(errno.EEXIST, "File exists", os.fspath(path))
            parent.entries[name] = _Dir()

    @override
    def fstat_size(self, fd: int) -> int:
        with self._effect("fstat_size"):
            node, _ = self._fds[fd]
            return len(node.data) if isinstance(node, _File) else 0

    @override
    def lock(self, fd: int) -> None:
        with self._effect("lock"):
            node, _ = self._fds[fd]
            holder = self._locks.get(id(node))
            if holder is not None and holder != fd:
                raise BlockingIOError(errno.EWOULDBLOCK, "Resource temporarily unavailable")
            self._locks[id(node)] = fd

    @override
    def close(self, fd: int) -> None:
        if not self._alive:
            # A dead process's handles: closing one changes nothing durable,
            # and letting it through keeps a traceback about the failure,
            # not about the closes of the way out.
            self._fds.pop(fd, None)
            return
        with self._effect("close"):
            if fd not in self._fds:
                raise OSError(errno.EBADF, "Bad file descriptor")
            node, _ = self._fds.pop(fd)
            if self._locks.get(id(node)) == fd:
                del self._locks[id(node)]

    # --- the power cut --------------------------------------------------------

    def crash(self, *, writeback: bool = False) -> Path:
        """Cut the power: write the durable state at `root`, and return it.

        `writeback`: the kernel had written every file's cached bytes back
        before the cut (it may, any time), so they survive although never
        synced; directory entries never synced are still lost. Without it,
        only synced bytes survive. The two bracket what a cut can leave: a
        torn write (half a record in the cache) is a torn tail only with it.

        This model stops working afterwards, as a dead process's calls do.
        """
        if self._crashed:
            raise RuntimeError("crashed already - the directory is at root")
        self._crashed = True
        self._alive = False
        self.root.mkdir()
        _materialize(self._tree, self.root, writeback=writeback)
        return self.root


def _load(path: Path) -> _Dir:
    """A real directory's tree as the model's, every entry and byte durable."""
    directory = _Dir()
    for entry in sorted(path.iterdir()):
        if entry.is_dir():
            node: _File | _Dir = _load(entry)
        else:
            node = _File()
            node.data = bytearray(entry.read_bytes())
            node.durable = bytes(node.data)
        directory.entries[entry.name] = node
    directory.durable = dict(directory.entries)
    return directory


def _materialize(directory: _Dir, path: Path, *, writeback: bool) -> None:
    # Only the synced entries, at every level: a subdirectory whose own entry
    # was never synced is gone with everything in it.
    for name, node in directory.durable.items():
        if isinstance(node, _Dir):
            (path / name).mkdir()
            _materialize(node, path / name, writeback=writeback)
        else:
            (path / name).write_bytes(bytes(node.data) if writeback else node.durable)


def for_each_syscall_failure(
    scenario: Callable[[CachingOps], object],
    check: Callable[[Path], None],
    *,
    torn: bool = True,
    ops: Callable[[Path], CachingOps] = CachingOps,
    calls: Collection[str] | None = None,
) -> int:
    """Run `scenario` on fresh CachingOps cutting the power at call 1, 2, 3, ... (clean,
    and torn if `torn`), each time calling `check` on the directory the crash left,
    until the scenario completes without reaching the failure; then `check` once
    more. Returns the number of calls.

    `ops`: what makes each run's CachingOps (a mutant, to prove the sweep
    catches its bug). `calls`: the kinds of call the scenario must make,
    checked on the run that completes, so a scenario that stops making one
    (and so stops having it failed) is noticed."""
    # Why a fresh model per run rather than one and a rewind: a scenario may
    # keep state between calls (an open handle, a cache), and only a fresh
    # start guarantees run n sees exactly n - 1 calls. The cost is running
    # the scenario O(calls) times, fine for scenarios of a few hundred
    # calls; a scenario of thousands should be cut down instead.
    #
    # Why counting stops at the first run that completes: the scenario is
    # deterministic, so it made exactly n - 1 calls, and every one of them
    # has had its failure.
    #
    # Why torn crashes with writeback and clean ones without: clean is the
    # power going just before call n, with nothing unsynced surviving; torn
    # is it going just after call n had its effect (half a write's bytes),
    # with every unsynced byte surviving. Each run's two crashes bracket
    # what a cut at call n can leave on disk. Options were both crashes for
    # both (twice the runs, and a clean call followed by writeback is the
    # torn run of the call before, mostly) or this.
    n = 1
    while True:
        for torn_call in (False, True) if torn else (False,):
            with tempfile.TemporaryDirectory(prefix="gregoreo-crash-") as scratch:
                model = ops(Path(scratch) / "data")
                model.fail_after(n, torn=torn_call)
                try:
                    scenario(model)
                except Exception:
                    # Any error once the power is off is the crash's (a
                    # dead call, a close on the way out); before it, a bug.
                    if model.failure_pending:
                        raise
                else:
                    if not model.failure_pending:
                        # The failure fired and the scenario still completed:
                        # it caught the crash. A call after it would already
                        # have raised (the power is off), but a scenario that
                        # just returns would pass as "completed" and stop the
                        # loop early, before its later calls had their failures.
                        raise AssertionError(f"scenario swallowed the failure at call {n}")
                    if calls is not None:
                        assert set(model.calls) == set(calls), sorted(set(model.calls))
                    _check(check, model.crash(), f"after all {n - 1} calls")
                    return n - 1
                kind = "a torn" if torn_call else "a clean"
                _check(check, model.crash(writeback=torn_call), f"after {kind} cut at call {n}")
        n += 1


def _check(check: Callable[[Path], None], root: Path, when: str) -> None:
    # Which call broke the invariant is the one thing a failing check can't
    # tell by itself; say it in the message, keeping the original as the cause.
    try:
        check(root)
    except AssertionError as error:
        raise AssertionError(f"{when}: {error}") from error
    finally:
        shutil.rmtree(root)
