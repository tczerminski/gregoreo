import contextlib
from collections.abc import Callable, Generator, Iterable, Iterator
from typing import Protocol, runtime_checkable

from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted

# Why a port: the retention core (segments, catalog, snapshots) is built and
# tested in memory first, and a disk medium is added later (ADR 0023). The
# core talks to these two protocols and nothing else, so the same core runs
# over memory in tests and over files in production.
#
# RecordFile is exactly the surface WriteAheadLog already has, so the existing
# WAL is a RecordFile with base 0 and needs no change. Making it a Protocol
# (structural) rather than a base class keeps wal.py untouched. It is
# runtime_checkable so a contract test can assert that WriteAheadLog still
# has the whole surface; the check only looks at names, not signatures,
# which is why the behaviour is pinned by the shared contract tests.


@runtime_checkable
class RecordFile(Protocol):
    """One append-only log of typed records; LSN = byte offset (see WriteAheadLog)."""

    @property
    def end(self) -> int: ...

    def recover(
        self, *, strict: bool = False, cut: bool = True
    ) -> Generator[tuple[int, int, bytes]]:
        """Every valid record, then cut a torn tail; `strict` refuses one instead.

        Strict is for a file nobody writes to any more (a closed segment):
        only the file being written can be torn by a crash, so invalid bytes
        in any other are damage, and cutting them would hide it.

        `cut=False` leaves a torn tail for `cut_tail`, and the file is not
        recovered until then: append refuses, read stops at the tail. For a
        log of several files, refused as a whole and then left exactly as
        found: every file is checked before any is cut (docs/adr/0027). The options were this,
        recovering a second time to cut (a second read of a 64 MiB active
        segment at every start), or cutting at the first append (a branch
        on every write, for a rule only recovery needs).
        """
        ...

    def cut_tail(self, at: int | None = None) -> None:
        """Cut the torn tail `recover(cut=False)` left, and allow writing; else nothing.

        `at`: cut from the record at this LSN on, valid records included,
        the torn tail with them; ValueError if no record starts there and it
        is not the end of the valid records. For a log whose writes may span
        records (the audit, docs/adr/0031): a write whose last record never
        came is torn as a whole, though each record of it is valid. Options
        were a separate truncate (a second way to change a file's end, for
        the same repair) or this argument to the one cut recovery makes.
        """
        ...

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
        """The valid records from `start`; also while a torn tail waits for
        `cut_tail`, up to it (append refuses until the cut)."""
        ...

    def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        """The valid records from `start` (a record's LSN, or the end) to the end
        of the file as it is now; for a reader beside the writer.

        Changes nothing and needs no recovery. A torn tail ends it quietly;
        WALCorrupted for a valid record after an invalid one, and for a
        `start` before the first record or past the end. What is before
        `start` is not read, so damage there is not seen (docs/adr/0031).
        """
        ...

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


@contextlib.contextmanager
def closed_on_failure(file: RecordFile) -> Iterator[None]:
    """Close `file` if the block raises: a file just opened, until it has an owner.

    A log closes the files it keeps. One it opened and is still reading, or
    writing the first records of, it doesn't keep yet, so a failure there (a
    refusal, a failed sync) would leave the descriptor open: one per read of
    a damaged log, in `query` for as long as it runs. Options were a list of
    every file ever opened, closed at the end (a second owner of each) or
    this, around the few calls between an open and the owner."""
    try:
        yield
    except BaseException:
        file.close()
        raise


class Closable(Protocol):
    """What holds one file, or several, until it is closed."""

    def close(self) -> None: ...


def close_all(held: Iterable[Closable | None]) -> None:
    """Close each of `held`, in order, also when closing one fails; then raise the first
    failure, the later ones in its notes. None: a file that is not there.

    A close that fails is no reason to keep the other descriptors open for as
    long as the process lives. Options were `contextlib.ExitStack` (it closes
    all of them too, but raises the last failure, and called while another
    error is handled, as after a creation that failed, it drops that error
    from the first one's context), an ExceptionGroup (every caller that
    catches OSError would need to know of it) or this. BaseException, as in
    `closed_on_failure`: whoever catches a Ctrl-C may go on with the process.

    Accepted: called while another error is handled, the first failure is raised
    with that error as its context, in place of one of its own (what a file
    was handling as its close failed). And a Ctrl-C that cuts a later close
    becomes a note of the first failure: the interrupt itself is lost.
    """
    first: BaseException | None = None
    for one in held:
        if one is None:
            continue
        try:
            one.close()
        except BaseException as failure:  # noqa: BLE001 (raised once the others are closed)
            if first is None:
                first = failure
            else:
                first.add_note(f"then another close failed: {failure!r}")
    if first is not None:
        raise first


class SimulatedCrash(Exception):
    """Raised by `fail_after`: the process "died" before the record was stored."""


class Torn:
    """Bytes that are not a valid record: a write that did not complete at the
    tail, or a record damaged where it stands.

    Public for the damage seams (`MemoryMedium.content`, `replace`): a test
    reads `TORN` in a file's records and writes it, or a `Torn` of its own
    size, where damage should be.

    `size` is how many bytes it holds, counted in the file's size. A torn
    write (`TORN`) has some bytes on disk but not a whole record; that count
    is arbitrary, it only has to be positive and less than a header. A
    record damaged in place (a flipped byte) keeps its whole size, and the
    model must say so: a start checks a closed segment's size against its
    manifest, so a model that could only shrink damage to a torn write's size
    would refuse a start that the disk lets through (to refuse at the full
    read).
    """

    def __init__(self, size: int = HEADER_SIZE - 1) -> None:
        self.size = size


TORN = Torn()


class _File:
    """The durable content of one file; shared by every handle on it."""

    def __init__(self, base: int) -> None:
        self.base = base
        self.entries: list[tuple[int, int, bytes] | Torn] = []

    def size(self) -> int:
        return sum(e.size if isinstance(e, Torn) else HEADER_SIZE + len(e[2]) for e in self.entries)

    def end(self) -> int | None:
        """Where the last record ends, as an LSN (the base with no record); None if it
        is torn: no record can follow it. From the last entry alone, never a read: a
        record cut from the middle is not noticed, where a file's length would show it."""
        if not self.entries:
            return self.base
        last = self.entries[-1]
        return None if isinstance(last, Torn) else last[0] + HEADER_SIZE + len(last[2])


def _tear(file: _File) -> None:
    # One rule for tear() and torn failures: a torn tail torn again is still
    # one torn tail. By type, as every reader: Torn is public, so `replace`
    # may have put back another instance than TORN.
    if not file.entries or not isinstance(file.entries[-1], Torn):
        file.entries.append(TORN)


class MemoryRecordFile:
    """A RecordFile in memory with the same rules as WriteAheadLog.

    Everything appended is durable at once, like a synced WAL append, so a
    crash loses nothing that `append` returned for.
    """

    def __init__(
        self, file: _File, check_alive: Callable[[], None], count_append: Callable[[], None]
    ) -> None:
        # The medium's state (alive, an armed failure) stays the medium's:
        # the file gets two callables, "refuse if dead" and "count this
        # append against an armed failure", rather than the medium itself,
        # so it reaches nothing else of it.
        self._file = file
        self._check_alive = check_alive
        self._count_append = count_append
        self._end: int | None = None
        self._torn_at: int | None = None
        self._closed = False

    def _check_open(self) -> None:
        # As WriteAheadLog: a closed handle refuses every call, so a test
        # on the model fails where a use after close on disk would act on
        # whatever file reused the fd.
        self._check_alive()
        if self._closed:
            raise RuntimeError("WAL closed")

    @property
    def end(self) -> int:
        self._check_open()
        if self._end is None:
            raise RuntimeError("WAL not recovered yet")
        return self._end

    def close(self) -> None:
        self._closed = True

    def append(self, rtype: int, payload: bytes) -> int:
        lsn = self.end
        if len(payload) > MAX_PAYLOAD_SIZE:
            raise ValueError("WAL - payload too large")
        # Like WriteAheadLog, refuses an append whose LSN (the handle's end) is not
        # where the file ends, but compares differently: the disk compares the
        # file's length, this model the end of the file's last record. A file
        # `replace` left with a record cut from its middle keeps that end, so
        # the model takes the append where the disk refuses it. Accepted:
        # `replace` takes such a gap on purpose (damage a recovery test needs),
        # and a length would misjudge a torn record of unchanged size. Before
        # the append is counted: nothing is written, so an armed failure waits
        # for a write.
        if self._file.end() != lsn:
            raise OSError("WAL - the file does not end at the log's end; recover it")
        self._count_append()
        self._file.entries.append((lsn, rtype, payload))
        self._end = lsn + HEADER_SIZE + len(payload)
        return lsn

    def recover(
        self, *, strict: bool = False, cut: bool = True
    ) -> Generator[tuple[int, int, bytes]]:
        self._check_open()
        self._end = self._torn_at = None
        entries = self._file.entries
        lsn = self._file.base
        for i, entry in enumerate(entries):
            if isinstance(entry, Torn):
                # Same rule as on disk: a torn record can only be the last
                # thing, anything valid after it means acknowledged data was
                # damaged and cutting would lose it.
                if strict or i != len(entries) - 1:
                    raise WALCorrupted(f"WAL corrupted at LSN {lsn}")
                if not cut:
                    self._torn_at = lsn
                    return
                del entries[i:]
                break
            yield entry
            lsn = entry[0] + HEADER_SIZE + len(entry[2])
        self._end = lsn

    def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        self._check_open()
        lsn = self._file.base
        entries = list(self._file.entries)
        for i, entry in enumerate(entries):
            if isinstance(entry, Torn):
                # As on disk: a torn record ends the read quietly if it is the
                # last thing, and anything valid after it is damage. An entry
                # before `start` is not looked at, so damage there is not seen.
                if i == len(entries) - 1:
                    break
                if lsn >= start:
                    raise WALCorrupted(f"WAL corrupted at LSN {lsn}")
                continue
            if entry[0] >= start:
                yield entry
            lsn = entry[0] + HEADER_SIZE + len(entry[2])
        if not self._file.base <= start <= lsn:
            raise WALCorrupted(f"WAL has no record at LSN {start}")

    def cut_tail(self, at: int | None = None) -> None:
        self._check_open()
        entries = self._file.entries
        if at is None:
            if self._torn_at is None:
                return
            at = self._torn_at
        else:
            valid = self._torn_at if self._torn_at is not None else self.end
            starts = {e[0] for e in entries if not isinstance(e, Torn)}
            if at != valid and at not in starts:
                raise ValueError(f"no record starts at {at}")
        kept = sum(1 for e in entries if not isinstance(e, Torn) and e[0] < at)
        del entries[kept:]  # the records from `at` on, and the torn tail after them
        self._end, self._torn_at = at, None

    def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
        # Up to a torn tail waiting for cut_tail too, as WriteAheadLog.read.
        self._check_open()
        end = self._torn_at if self._torn_at is not None else self.end
        boundary = False
        for entry in list(self._file.entries):
            if isinstance(entry, Torn) or entry[0] >= end:
                break
            if entry[0] == start:
                boundary = True
            if entry[0] >= start:
                yield entry
        if not boundary and start < end:
            # A start inside a record is not a record: the disk WAL would read
            # garbage there and report corruption, so the model does too.
            raise WALCorrupted(f"WAL corrupted at LSN {start}")


class MemoryMedium:
    """A Medium in memory that can model a crash, for tests.

    Why a fake that crashes instead of a plain dict of lists: the bugs the
    core can have are of the kind "acted before the record was durable" or
    "assumed a half-written record was there". A naive memory log makes both
    invisible. `crash`, `tear` and `fail_after` make them reproducible.

    Those three, `failure_pending`, and the damage seams `content` and
    `replace` are the crash model's test seams (ADR 0023, ADR 0024): nothing
    in gregoreo calls them, the crash sweeps, fault and damage tests do
    (tests/faults.py, tests/disk_faults.py). The dead-code gate keeps them
    by name (vulture_whitelist.py) where another use of the name does not.
    """

    def __init__(self) -> None:
        self._files: dict[str, _File] = {}
        self._alive = True
        self._appends_until_failure: int | None = None
        self._torn_failure = False
        self._failing_deletes = False

    def _check_alive(self) -> None:
        # Every entry point checks, not just open: a dead process can't
        # delete or measure files either, and a test that does so by mistake
        # would otherwise see a state no restart could.
        if not self._alive:
            raise RuntimeError("medium crashed - reopen it through crash()")

    def names(self) -> list[str]:
        self._check_alive()
        return sorted(self._files)

    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        self._check_alive()
        # An existing file keeps the base it was created with: a record's LSN
        # is stored in it, so the base cannot change afterwards. Asking for
        # another one is a caller's bug (it believes the file starts
        # elsewhere), so it is refused rather than silently ignored.
        file = self._files.setdefault(name, _File(base))
        if file.base != base:
            raise ValueError(f"{name} starts at {file.base}, not {base}")

        def count_append() -> None:
            # An append counted against an armed failure: the failing one
            # leaves a torn record if the failure is torn, and kills the medium.
            if self._fails_now():
                if self._torn_failure:
                    _tear(file)
                self._die()

        return MemoryRecordFile(file, self._check_alive, count_append)

    def delete(self, name: str) -> None:
        self._check_alive()
        if self._failing_deletes and self._fails_now():
            # A delete has no torn half (an unlink is atomic): "torn" means
            # it reached the disk and the process died right after, before
            # it could act on it; clean means it died just before.
            if self._torn_failure:
                del self._files[name]
            self._die()
        del self._files[name]

    def size(self, name: str) -> int:
        self._check_alive()
        return self._files[name].size()

    def crash(self) -> MemoryMedium:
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
        """Append a torn record, as a power cut in the middle of a write leaves.

        Tearing a tail that is already torn changes nothing: on disk a run of
        garbage at the end is one torn tail, however many writes left it, and
        recovery cuts it whole. Two torn entries in a row would instead read
        as a damaged record followed by more data.
        """
        self._check_alive()
        _tear(self._files[name])

    # `content` and `replace` are the crash model's damage seams. On disk a
    # test damages a file through the file system (a flipped byte, a cut, a
    # file copied over another); the model has no file system, so a test
    # reads a file's records with `content` and puts damaged ones back with
    # `replace`. The options were these two, or a test reaching into the
    # medium's private files, which ties every damage test to this class's
    # layout.

    def content(self, name: str) -> list[tuple[int, int, bytes] | Torn]:
        """A copy of the file's records as stored, a torn or damaged one as a `Torn`.

        KeyError for a missing file, as `size`.
        """
        self._check_alive()
        return list(self._files[name].entries)

    def replace(
        self, name: str, entries: Iterable[tuple[int, int, bytes] | Torn], base: int = 0
    ) -> None:
        """The file now holds exactly `entries`; created with `base` if missing.

        In place: a handle opened before is on the changed file, as a process
        holding a file on disk is on the damage done to it. It keeps the end
        it knew: until it recovers again, `read` stops at that old end, and
        `append` refuses if the file no longer ends there, as a
        WriteAheadLog's does. `follow` goes by the file as it is now: with no
        `recover` it gives the new records, and raises WALCorrupted on a torn
        one in the middle. Swapping in a new file (a rename(2) over it) would
        leave such a handle on the old records, and the damage tests that
        change a file under a live log would then test nothing. To give a
        handle the old records, `delete` first: `replace` then creates a new
        file.

        Refuses another `base` than an existing file's (ValueError, as
        `open`): a record's LSN is stored in it. Not counted against
        `fail_after`: damage is the test's doing, not a write of the process,
        so an armed failure still falls on the process's own n-th append.
        """
        self._check_alive()
        file = self._files.get(name, _File(base))
        if file.base != base:
            raise ValueError(f"{name} starts at {file.base}, not {base}")
        file.entries = list(entries)
        self._files[name] = file

    def fail_after(self, n: int, *, torn: bool = False, deletes: bool = False) -> None:
        """The n-th next `append` on any file raises SimulatedCrash, and the medium dies.

        Clean (`torn=False`): nothing of the record is stored, the power went
        before the write. Torn: part of it is, the power went during the write.
        Both happen on disk and recovery must handle both, which is why the
        failure loop (tests/faults.py) runs each.

        With `deletes`, a file deleted counts as a write too (retention,
        docs/adr/0029): clean, the file stays; torn, it is gone. Opt-in, so
        the counts of every scenario written before deletes mattered stay
        what they were, and two media deleting differently (one with
        retention, one without) still fail at the same append.
        """
        if n < 1:
            raise ValueError("fail_after counts appends from 1")
        self._appends_until_failure = n
        self._torn_failure = torn
        self._failing_deletes = deletes

    def _fails_now(self) -> bool:
        """Count one write against an armed failure; True if it is the failing one."""
        if self._appends_until_failure is None:
            return False
        self._appends_until_failure -= 1
        if self._appends_until_failure:
            return False
        self._appends_until_failure = None
        return True

    def _die(self) -> None:
        # The process died here: whatever it still tries on the way out
        # (a finally, a context manager's __exit__, a handler that logs
        # and re-raises) must not reach the files, or a restart would see
        # a state no real crash leaves. Dead, every call raises
        # RuntimeError, so such a write surfaces as a failing test
        # instead of a silently durable record. crash() still works: it
        # is the restart, not the dead process.
        self._alive = False
        raise SimulatedCrash

    @property
    def failure_pending(self) -> bool:
        """Whether a `fail_after` failure is armed and has not fired yet."""
        return self._appends_until_failure is not None
