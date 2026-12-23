"""A crash at every step of compacting a segment (docs/adr/0040, the protocol),
and where compaction meets retention and an abort.

LogWriter's own tests (tests/test_compaction.py) put the log in each state
a crash can leave by hand: a `.col` begun, sealed without its fact, both
forms with the fact. Here the sweeps find those states themselves, by
failing every write (MemoryMedium), every system call (CachingOps), and
every system call of the restart after a cut (the two-phase sweep).

Each scenario is three rolls, then steps over segment 0: the protocol
(begin, write in three slices, seal, append SegmentCompacted, retire), or
a part of it followed by retention's delete or an abort. An unfaulted run
first notes what the log reads after the rolls and after every step: its
checkpoints. After each crash the rule is:

- recovery succeeds;
- the log reads a checkpoint, record for record: the one before the step
  the crash cut, or the one after it (either side of the cut); during the
  rolls, a prefix of the first;
- after finish_recovery no form of segment 0 remains if that checkpoint
  is past its delete, and exactly one otherwise: the `.col` if the log
  holds its fact, the `.seg` if not;
- a second recovery is clean: it reads the same and leaves every byte as
  the first left it.
"""

import functools
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from os import PathLike
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import Recorded, SegmentCompacted
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, RecordFile
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import medium_tools
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.log_tools import compacted_fact, segment_records
from tests.stores import forget
from tests.test_disk_crashes import (
    ForgetsUnlinkSync,
    Traced,
    Unsynced,
    copy_tree,
    is_segment,
    second_write_after_create,
    sync_after_unlink,
    tree_bytes,
)

# One batch of three series per segment: segment 0, the one compacted,
# holds three series, so its COL_BLOCK record packs three blocks, and its
# `.col` has nine records (header, the segment's header, snapshot and its
# end, one COL_BLOCK, the three streams, COL_END), three per slice. Small
# on purpose: the syscall sweep runs a scenario twice per call, a few
# hundred calls. A bigger segment (several COL_BLOCK records) would add
# calls of the same kind, a write and an fsync each, nothing new to cut.
_SEGMENT_SIZE = 64
_SERIES = ("a", "b", "c")
_COMPACTED = 0  # the oldest segment: the compactable one after three rolls
_SLICES = 3
_COL_RECORDS = 9
_SEG_RECORDS = 4  # segment 0's `.seg`: header, snapshot, its end, one batch
# One log id for every run: the `.col`'s header, and so the fact's physical
# hash, carry it, and the checkpoints are compared record for record with
# what each faulted run recovers. Options were comparing without the fact
# (blind to a fact with another hash) or this.
_LOG_ID = bytes(range(16))


def _batch(t: int) -> list[tuple[dict[str, str], int, float]]:
    return [({"__name__": "cpu", "host": h}, t, t / 3 + i) for i, h in enumerate(_SERIES)]


def _log(m: Medium) -> LogWriter:
    return LogWriter(m, segment_size=_SEGMENT_SIZE, new_log_id=lambda: _LOG_ID)


# --- the steps ----------------------------------------------------------------------


class Run:
    """One run's own state between steps: the records the builder made, the seal's
    hash and size."""

    records: list[tuple[int, bytes]]
    sealed: tuple[bytes, int]


def _begin(log: LogWriter, m: Medium, run: Run) -> None:
    # The records are read from the `.seg` by name, as the builder's child
    # process does, and built in this process: the protocol, not the
    # builder, is under test.
    run.records = compacted.build(log.log_id, _COMPACTED, segment_records(m, _COMPACTED)).records
    assert len(run.records) == _COL_RECORDS
    log.begin_compaction(_COMPACTED)


def _slice(i: int) -> Callable[[LogWriter, Medium, Run], None]:
    def write(log: LogWriter, _m: Medium, run: Run) -> None:
        n = len(run.records)
        log.write_compaction(run.records[n * i // _SLICES : n * (i + 1) // _SLICES])

    write.__name__ = f"slice{i}"
    return write


def _seal(log: LogWriter, _m: Medium, run: Run) -> None:
    run.sealed = log.seal_compaction()


def _commit(log: LogWriter, _m: Medium, run: Run) -> None:
    compacted_fact(log, _COMPACTED, run.sealed)


def _retire(log: LogWriter, _m: Medium, _run: Run) -> None:
    log.retire_segment(_COMPACTED)


def _retention_fact(log: LogWriter, _m: Medium, _run: Run) -> None:
    # Retention's fact, before its delete (local recovery): a step of its
    # own, so a crash between the two reads as a checkpoint.
    forget(log, _COMPACTED)


def _delete(log: LogWriter, _m: Medium, _run: Run) -> None:
    log.delete_segment(_COMPACTED)


def _abort(log: LogWriter, _m: Medium, _run: Run) -> None:
    log.abort_compaction()


Step = Callable[[LogWriter, Medium, Run], None]
_WRITE = (_begin, _slice(0), _slice(1), _slice(2))
_COMPACT = (*_WRITE, _seal, _commit, _retire)
SCENARIOS: dict[str, tuple[Step, ...]] = {
    # The protocol, whole.
    "compact": _COMPACT,
    # Retention meets an open compaction: its fact, then the delete aborts
    # it, `.col` first, then the `.seg` (a).
    "delete-open": (_begin, _slice(0), _retention_fact, _delete),
    # Retention meets a committed compaction not yet retired: its fact, then
    # the delete retires it, `.seg` first, then deletes the `.col` (b).
    "delete-committed": (*_WRITE, _seal, _commit, _retention_fact, _delete),
    # Retention deletes a retired `.col` whose fact lives in a later
    # segment, where it stays as history (c).
    "delete-retired": (*_COMPACT, _retention_fact, _delete),
    # A compaction aborted before any fact (d).
    "abort": (*_WRITE, _abort),
}


# --- the scenario, its checkpoints, and the rule ----------------------------------


@dataclass
class Checkpoint:
    events: list[Recorded]
    gone: bool  # no form of segment 0 is left


@dataclass
class Plan:
    """A scenario's steps and checkpoints: [0] after the rolls, [i] after step i."""

    steps: tuple[Step, ...]
    checkpoints: list[Checkpoint] = field(default_factory=list)


@dataclass
class State:
    """How far a run got: None during the rolls; then the steps done, and the one
    in flight (equal once it returned). `since`: the run may leave any
    checkpoint from this one on, whatever it got to (the two-phase sweep's
    restart, which may redo steps, but never undo what phase 1 made durable)."""

    plan: Plan
    done: int | None = None
    at: int | None = None
    since: int | None = None

    def reset(self) -> None:
        self.done = self.at = None

    def allowed(self) -> tuple[int, int] | None:
        """The checkpoints the log may read, as [first, last]; None: a prefix of [0]."""
        if self.since is not None:
            return self.since, len(self.plan.checkpoints) - 1
        if self.done is None:
            return None
        assert self.at is not None
        return self.done, self.at


def _run(
    m: Medium, state: State, observe: Callable[[LogWriter, Medium], None] | None = None
) -> None:
    """Three rolls, then the scenario's steps, on either medium."""
    state.reset()
    log = _log(m)
    store = TimeSeriesStore(log)
    t = 0
    while len(log.segments()) < 4:  # 0, two closed after it, the active one
        t += 1
        store.append_batch(_batch(t))
    assert log.compactable() == _COMPACTED
    # No audit call is needed before the deletes: the store audited every
    # batch, and the fact (the only write outside it) is in a later segment.
    state.done = state.at = 0
    if observe:
        observe(log, m)
    run = Run()
    for i, step in enumerate(state.plan.steps, 1):
        state.at = i
        step(log, m, run)
        state.done = i
        if observe:
            observe(log, m)
    store.close()


@functools.cache
def _plan(name: str) -> Plan:
    """The scenario's checkpoints, from an unfaulted run on MemoryMedium.

    Read in the probe only: a faulted run that read its log between steps
    would add calls (and so cuts) the scenario doesn't make."""
    plan = Plan(SCENARIOS[name])

    def observe(log: LogWriter, m: Medium) -> None:
        forms = {segment_name(_COMPACTED), compacted_name(_COMPACTED)} & set(m.names())
        plan.checkpoints.append(Checkpoint(list(log.replay(0)), not forms))

    _run(MemoryMedium(), State(plan), observe)
    assert len(plan.checkpoints) == len(plan.steps) + 1
    return plan


def _recover(m: Medium) -> LogWriter:
    log = _log(m)
    try:
        list(log.recover()[1])
        log.finish_recovery()
    except BaseException:
        log.close()  # a refused log keeps its files open until then
        raise
    return log


def _verify(
    open_medium: Callable[[], Medium], files: Callable[[], object], state: State
) -> int | None:
    """The rule (module docstring) on the medium `open_medium` gives, opened twice;
    `files()` is every byte the medium holds. The lowest checkpoint the log reads
    (None: a prefix of the first, cut during the rolls)."""
    # A recovery that raises is a failed check too, not an error of the
    # test: a fact without its `.col`, say, is WALCorrupted.
    try:
        with opened_medium(open_medium()) as m:
            log = _recover(m)
            events = list(log.replay(0))
            names = m.names()
            log.close()
        found = files()
        with opened_medium(open_medium()) as m:
            again = _recover(m)
            assert list(again.replay(0)) == events, "a second recovery reads otherwise"
            again.close()
        assert files() == found, "a second recovery changed the files"
    except AssertionError:
        raise
    except Exception as error:
        raise AssertionError(f"recovery failed: {error!r}") from error
    allowed = state.allowed()
    if allowed is None:
        # Cut during the rolls: what was written so far, the batch in flight
        # in it whole or not at all. The rolls' own sweeps are elsewhere
        # (test_log_writer, test_disk_crashes); this is the scenario's.
        written = state.plan.checkpoints[0].events
        assert events == written[: len(events)], "the log is no prefix of what was written"
        gone, reached = False, None
    else:
        first, last = allowed
        checkpoints = state.plan.checkpoints
        matched = [i for i in range(first, last + 1) if checkpoints[i].events == events]
        assert matched, f"the log reads no checkpoint around the cut: {events}"
        # Never both: a delete changes what the log reads (its samples go).
        # An assert, not an unpacking whose ValueError would be no check's.
        kinds = {checkpoints[i].gone for i in matched}
        assert len(kinds) == 1, f"checkpoints {matched} read alike, gone and not"
        (gone,), reached = kinds, matched[0]
    seg, col = segment_name(_COMPACTED), compacted_name(_COMPACTED)
    forms = {seg, col} & set(names)
    if gone:
        assert not forms, f"segment {_COMPACTED} deleted, yet {forms} remain"
        return reached
    # Exactly one form, and the one the fact says: the `.col` once it is
    # committed, the `.seg` otherwise. Recovery would refuse the others,
    # so this checks the repairs finish_recovery made, as much as the log.
    committed = any(
        isinstance(r.event, SegmentCompacted) and r.event.start == _COMPACTED for r in events
    )
    assert forms == {col if committed else seg}, f"{forms}, the fact {committed}"
    return reached


class opened_medium:
    """A medium as a context: DiskMedium releases its directory; MemoryMedium has nothing to."""

    def __init__(self, m: Medium) -> None:
        self.m = m

    def __enter__(self) -> Medium:
        return self.m

    def __exit__(self, *exc: object) -> None:
        if isinstance(self.m, DiskMedium):
            self.m.close()


# --- exact sizes: the steps' writes and calls, part by part ------------------------
#
# What each step adds to the rolls' own, named, so a change that adds or
# drops a durability step changes a count and says which. The rolls'
# writes are named too; their system calls are measured (a scenario of no
# steps), a hundred calls of opening, rolling and closing whose parts are
# test_disk_crashes' business, not compaction's.

# MemoryMedium: a write is a record appended or (deletes=True) a file deleted.
_ROLLS_WRITES = (
    6  # a new log: catalog header and end, audit header, segment header, snapshot, end
    + 3  # three batches, one EVENTS record each
    + 1  # the first batch's three definitions, one catalog record
    + 3 * 3  # three rolls: a segment header, snapshot and end each
)
_STEP_WRITES = {
    "_begin": 0,  # the `.col` created, nothing appended
    "slice0": 3,  # three records each
    "slice1": 3,
    "slice2": 3,
    "_seal": 0,  # a check (records are synced as appended)
    "_commit": 1,  # the fact
    "_retention_fact": 1,  # retention's fact
    "_retire": 1,  # the `.seg`'s delete
    "_abort": 1,  # the `.col`'s delete
}
_DELETE_WRITES = {
    "delete-open": 2,  # the abort's `.col`, then the `.seg`
    "delete-committed": 2,  # the retire's `.seg`, then the `.col`
    "delete-retired": 1,  # the `.col`
}

# CachingOps: every system call. A file's close is counted where the file
# was opened: the store closes every file it still holds when it closes,
# so a step that closes one itself moves that close, it doesn't add one.
_APPEND = 3  # fstat_size, write, fsync
_FORGET = 2  # a delete: unlink, its directory's sync (the close counted at the open)
_STEP_CALLS = {
    # Read the `.seg` by name (the O_EXCL create refused, open, fstat_size,
    # two preads a record); list the data directory and wal/ (no `.col` of
    # the segment may be there yet); create the `.col` and sync its
    # directory; recover the new file (fstat_size, fsync); its close.
    "_begin": 3 + 2 * _SEG_RECORDS + 2 + 2 + 2 + 1,
    "slice0": 3 * _APPEND,
    "slice1": 3 * _APPEND,
    "slice2": 3 * _APPEND,
    "_seal": 0,
    "_commit": _APPEND,
    "_retention_fact": _APPEND,
    "_retire": _FORGET,
    "_abort": _FORGET,
}
# delete_segment reads the form it holds the segment by (its uncataloged
# check, two preads a record; the `.seg` while both exist), then forgets
# each form.
_DELETE_CALLS = {
    "delete-open": 2 * _SEG_RECORDS + _FORGET + _FORGET,  # the abort's `.col`, the `.seg`
    "delete-committed": 2 * _SEG_RECORDS + _FORGET + _FORGET,  # the retire's `.seg`, the `.col`
    "delete-retired": 2 * _COL_RECORDS + _FORGET,  # the `.col`
}


def _expected(name: str, step_counts: dict[str, int], delete_counts: dict[str, int]) -> int:
    return sum(
        delete_counts[name] if s is _delete else step_counts[s.__name__] for s in SCENARIOS[name]
    )


def _rolls_calls(tmp_path: Path) -> int:
    """The rolls' calls, the store's close included: a scenario of no steps."""
    probe = CachingOps(tmp_path / "rolls")
    with DiskMedium(probe.root, base_of, ops=probe) as m:
        _run(m, State(Plan(())))
    return len(probe.calls)


# --- MemoryMedium: a failure at every write and delete ---------------------------


def _memory_check(state: State) -> Callable[[MemoryMedium], None]:
    def check(m: MemoryMedium) -> None:
        _verify(lambda: m, lambda: medium_tools.files(m), state)

    return check


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_compaction_sweep_memory(name: str) -> None:
    state = State(_plan(name))
    writes = for_each_failure(lambda m: _run(m, state), _memory_check(state), deletes=True)
    assert writes == _ROLLS_WRITES + _expected(name, _STEP_WRITES, _DELETE_WRITES)


# --- CachingOps: a power cut at every system call ---------------------------------


def _on_disk(state: State) -> Callable[[CachingOps], None]:
    def scenario(ops: CachingOps) -> None:
        # Before the medium's own calls: a cut at its first one must not
        # find the previous run's progress.
        state.reset()
        with DiskMedium(ops.root, base_of, ops=ops) as m:
            _run(m, state)

    return scenario


def _disk_check(state: State) -> Callable[[Path], None]:
    def check(root: Path) -> None:
        # On the real files the crash left, without their syncs: the
        # restart's own durability is the two-phase sweep's (below), and
        # its syncs would only slow the sweep (see _recovered in
        # test_disk_crashes).
        _disk_verify(root, state)

    return check


def _disk_verify(root: Path, state: State) -> int | None:
    return _verify(
        lambda: DiskMedium(root, base_of, ops=Unsynced()), lambda: tree_bytes(root), state
    )


# The kinds of call every scenario makes, so a change that stops making one
# kind (and so stops having it cut) is noticed. Which call does what in the
# protocol is pinned by the probe test below.
_CALLS = {"open", "create", "write", "pread", "fsync", "sync_directory"} | {
    "unlink",
    "listdir",
    "mkdir",
    "fstat_size",
    "lock",
    "close",
}


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_compaction_sweep_syscalls(tmp_path: Path, name: str) -> None:
    state = State(_plan(name))
    calls = for_each_syscall_failure(_on_disk(state), _disk_check(state), calls=_CALLS)
    assert calls == _rolls_calls(tmp_path) + _expected(name, _STEP_CALLS, _DELETE_CALLS)


def _is_col(path: str) -> bool:
    return path.endswith(".col")


def test_the_protocol_makes_its_durability_calls_in_order(tmp_path: Path) -> None:
    # What the sweep cuts between, call by call: the `.col` created and its
    # entry synced at once; each of its records written and synced before
    # the next; the fact's write and sync after the last; then the `.seg`'s
    # unlink and its sync. A change that drops or reorders one of these
    # still passes the count above if it adds another call; not this.
    probe = Traced(tmp_path / "probe")
    _on_disk(State(_plan("compact")))(probe)
    calls, on = probe.calls, probe.on
    (created,) = [n for n, c in enumerate(calls, 1) if c == "create" and _is_col(on.get(n, ""))]
    assert calls[created] == "sync_directory"
    assert on[created + 1] == "wal"
    col_writes = [n for n, c in enumerate(calls, 1) if c == "write" and _is_col(on.get(n, ""))]
    assert len(col_writes) == _COL_RECORDS
    assert all(calls[n] == "fsync" for n in col_writes)
    fact = next(n for n in range(col_writes[-1] + 1, len(calls)) if calls[n - 1] == "write")
    assert is_segment(on[fact])
    assert calls[fact] == "fsync"
    (unlinked,) = [n for n, c in enumerate(calls, 1) if c == "unlink"]
    assert unlinked > fact
    assert on[unlinked] == segment_name(_COMPACTED)
    assert calls[unlinked] == "sync_directory"


# --- the mutants: the sweep must fail on the bugs it exists for --------------------
#
# The obvious mutant is a seal that skips its sync. There is none to skip:
# every `.col` record is synced as it is appended (LogWriter.write_compaction),
# so seal_compaction only checks. What a skipped sync at the seal would have
# broken is the order "the `.col` durable, then the fact"; these two mutants
# break that order where it is actually kept, below LogWriter, scoped to the
# `.col` alone so that only the compaction protocol loses a step. Options were
# a LogWriter subclass reordering the fact before the last slice (append
# refuses a fact before the seal, so it would test that refusal, not a
# crash) or a retire whose unlink is never synced (not a bug: the `.seg`
# comes back beside its committed `.col`, which recovery settles by the
# fact), or these.


class ForgetsColFsync(CachingOps):
    """A `.col` record's append returns before its bytes are durable: at the
    fact's fsync, the `.col` may be still only in the page cache."""

    def __init__(self, root: str | PathLike[str], **kwargs: Any) -> None:
        super().__init__(root, **kwargs)
        self._col_fds: set[int] = set()

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if _is_col(os.fspath(path)):
            self._col_fds.add(fd)
        return fd

    @override
    def fsync(self, fd: int) -> None:
        if fd not in self._col_fds:
            return super().fsync(fd)
        if self._call("fsync"):  # counted and cut as a real one, durable nothing
            raise self._fail("fsync")
        return None


class ForgetsColCreateSync(CachingOps):
    """The `.col`'s directory entry is never synced: its bytes are durable, its
    name is not, and a cut after the fact loses the file the fact names."""

    strict = False  # it breaks the model's rule on purpose
    _created = False

    @override
    def open(self, path: str | PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self._created = bool(flags & os.O_CREAT) and _is_col(os.fspath(path))
        return fd

    @override
    def sync_directory(self, path: str | PathLike[str]) -> None:
        if self._created:
            self._created = False
            return
        super().sync_directory(path)


@pytest.mark.parametrize("mutant", [ForgetsColFsync, ForgetsColCreateSync])
def test_the_compaction_sweep_catches_a_col_not_durable_before_its_fact(
    mutant: type[CachingOps],
) -> None:
    # A fact durable before its `.col` is: a cut between them leaves a fact
    # whose `.col` is empty, torn or gone, a log recovery refuses.
    state = State(_plan("compact"))
    with pytest.raises(AssertionError, match="recovery failed"):
        for_each_syscall_failure(_on_disk(state), _disk_check(state), ops=mutant)


@pytest.mark.parametrize("mutant", [ForgetsUnlinkSync])
@pytest.mark.parametrize("name", ["delete-open", "delete-committed", "delete-retired"])
def test_the_delete_sweep_catches_a_forgotten_unlink_sync(
    name: str, mutant: type[CachingOps]
) -> None:
    # A delete that returned is durable: without its directory sync a cut
    # brings the segment back, and the log alone (before any store's
    # _delete_up_to repairs it by the fact) reads samples a durable
    # RetentionForced removed: a state behind a checkpoint the run passed.
    # A store's start deletes it again (test_disk_crashes,
    # test_a_forgotten_unlink_sync_is_repaired_by_its_deletion_fact); the
    # sync is for every reader of the log before that start (`verify`, a
    # tool).
    state = State(_plan(name))
    with pytest.raises(AssertionError, match="the log reads no checkpoint around the cut"):
        for_each_syscall_failure(_on_disk(state), _disk_check(state), ops=mutant)


class DeletesColFirst:
    """A medium under a log that deletes in the wrong order: a `.seg` with its `.col`
    beside it takes the `.col` with it, first, and the log's own delete of the
    `.col`, after, finds it gone."""

    def __init__(self, medium: Medium) -> None:
        self._medium = medium
        self._gone: set[str] = set()

    def names(self) -> list[str]:
        return self._medium.names()

    def open(self, name: str, base: int = 0) -> RecordFile:
        return self._medium.open(name, base)

    def size(self, name: str) -> int:
        return self._medium.size(name)

    def delete(self, name: str) -> None:
        if name in self._gone:
            return
        col = compacted_name(base_of(name))
        if is_segment(name) and col in self.names():
            self._medium.delete(col)
            self._gone.add(col)
        self._medium.delete(name)


def test_the_delete_sweep_catches_a_committed_col_deleted_first() -> None:
    # The two-delete order has teeth too: with the fact durable and the
    # `.seg` not yet retired, deleting the `.col` first leaves, after a cut
    # between the two deletes, a fact whose `.col` is gone.
    state = State(_plan("delete-committed"))
    with pytest.raises(AssertionError, match=r"recovery failed.*its \.col is missing"):
        for_each_failure(
            lambda m: _run(DeletesColFirst(m), state), _memory_check(state), deletes=True
        )


# --- a power cut inside the restart: the two-phase sweep ---------------------------
#
# As in test_disk_crashes: phase 1 cuts the protocol once at a chosen point,
# phase 2 sweeps the restart on what that cut left, call by call. The points
# are the three states compaction can leave a recovery to repair, and the
# restart repairs it, then compacts again if the `.seg` stayed, so phase 2
# also cuts a second compaction on top of a repaired log.


def _first_write_after_col(probe: Traced) -> int:
    """The fact's write: the first write after the `.col`'s last one."""
    writes = [n for n, c in enumerate(probe.calls, 1) if c == "write"]
    last = max(n for n in writes if _is_col(probe.on.get(n, "")))
    return next(n for n in writes if n > last)


_POINTS: dict[str, tuple[Callable[[Traced], int], set[str]]] = {
    # A `.col` begun, its header written: unfinished, no fact; deleted.
    "mid-col": (lambda p: second_write_after_create(p, _is_col, ""), {"unlink"}),
    # The `.col` complete and sealed, the fact not (clean) or torn (torn):
    # both forms, no fact; the `.col` is deleted, the torn tail cut.
    "sealed": (_first_write_after_col, {"unlink"}),
    # The retire's delete undone (clean; torn, its sync made it durable):
    # both forms with the fact; the `.seg` is deleted.
    "retire": (lambda p: sync_after_unlink(p, is_segment), {"unlink"}),
}


def _first_cut(tmp_path: Path, n: int, *, torn: bool) -> tuple[State, Path]:
    """Phase 1: the protocol cut at call n; the restart's state, and the directory.

    The restart redoes the protocol, so it may leave any checkpoint from
    the one phase 1's cut left on, never one before: what the cut left
    durable (the fact, at the retire point) stays. Options were any
    checkpoint (a restart that lost a durable fact would pass, reading the
    log as before compaction) or this."""
    plan = _plan("compact")
    state = State(plan)
    ops = CachingOps(tmp_path / "first")
    ops.fail_after(n, torn=torn)
    with pytest.raises(OSError, match="injected at"):  # the cut, whichever call met it
        _on_disk(state)(ops)
    assert not ops.failure_pending
    assert state.done is not None, "every point is in the compaction"
    root = ops.crash(writeback=torn)
    reached = _disk_verify(copy_tree(root, tmp_path / "checked"), state)
    assert reached is not None
    return State(plan, since=reached), root


def _restart(ops: CachingOps) -> None:
    """Phase 2: a new process recovers, and compacts the segment if it is still a `.seg`."""
    with DiskMedium(ops.root, base_of, ops=ops) as m:
        log = _log(m)
        store = TimeSeriesStore(log)
        if log.compactable() == _COMPACTED:
            run = Run()
            for step in _COMPACT:
                step(log, m, run)
        store.close()


def _protocol_probe(tmp_path: Path) -> Traced:
    probe = Traced(tmp_path / "probe")
    _on_disk(State(_plan("compact")))(probe)
    return probe


@pytest.mark.parametrize("point", list(_POINTS))
@pytest.mark.parametrize("torn", [False, True], ids=["clean", "torn"])
def test_compaction_sweep_two_phase(tmp_path: Path, point: str, *, torn: bool) -> None:
    where, repairs = _POINTS[point]
    state, root = _first_cut(tmp_path, where(_protocol_probe(tmp_path)), torn=torn)
    # The restart, unfaulted, makes the repair this point needs; and where
    # the `.seg` stayed, a second compaction (a `.col` created).
    sample = Traced(tmp_path / "sample", seed=root)
    _restart(sample)
    made = set(sample.calls)
    expected = set(repairs)
    if torn and point == "retire":
        expected -= repairs  # the torn sync made the delete durable: nothing back
    if point != "retire":
        expected |= {"create"}
    if torn and point == "sealed":
        expected |= {"truncate"}  # half the fact, cut
    assert expected <= made, sorted(expected - made)
    calls = for_each_syscall_failure(
        _restart, _disk_check(state), ops=lambda r: CachingOps(r, seed=root)
    )
    assert calls == len(sample.calls)


def _forgets_the_fact(ops: CachingOps) -> None:
    """A restart that loses a durable fact: it cuts the active segment's last
    record (the fact, at the retire point), then deletes the `.col` as a
    recovery without the fact would. Each step durable, the log consistent."""
    with DiskMedium(ops.root, base_of, ops=ops) as m:
        name = max(n for n in m.names() if is_segment(n))
        active = m.open(name, base_of(name))
        records = list(active.recover(cut=False))
        assert records[-1][1] == RecordType.SEGMENT_COMPACTED
        active.cut_tail(records[-1][0])
        active.close()
        m.delete(compacted_name(_COMPACTED))
    _restart(ops)


def test_the_two_phase_sweep_catches_a_restart_that_loses_a_durable_fact(tmp_path: Path) -> None:
    # Phase 2 may not go back before what phase 1 made durable: after a cut
    # at the retire, the fact is in the log, and a restart that drops it
    # leaves the log as before compaction, a checkpoint phase 1 is past.
    point = _POINTS["retire"][0](_protocol_probe(tmp_path))
    state, root = _first_cut(tmp_path, point, torn=False)
    assert state.since == SCENARIOS["compact"].index(_commit) + 1
    with pytest.raises(AssertionError, match="no checkpoint around the cut"):
        for_each_syscall_failure(
            _forgets_the_fact, _disk_check(state), ops=lambda r: CachingOps(r, seed=root)
        )


def test_the_two_phase_sweep_catches_a_restart_whose_col_is_not_durable(tmp_path: Path) -> None:
    # Phase 2's rule has teeth too: the restart's second compaction, its
    # `.col` not durable before its fact, is refused after a later cut.
    point = _POINTS["mid-col"][0](_protocol_probe(tmp_path))
    state, root = _first_cut(tmp_path, point, torn=False)
    with pytest.raises(AssertionError, match="recovery failed"):
        for_each_syscall_failure(
            _restart, _disk_check(state), ops=lambda r: ForgetsColFsync(r, seed=root)
        )
