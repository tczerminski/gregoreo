"""A crash at every step of compacting a segment (segment compaction spec, "The protocol").

TenantLog's own tests (tests/test_tenant_log.py) put the log in each state
a crash can leave by hand: a `.col` begun, sealed without its fact, both
forms with the fact. Here the sweeps find those states themselves, by
failing every write (MemoryMedium), every system call (CachingOps), and
every system call of the restart after a cut (the two-phase sweep), over
one scenario: three rolls, then begin, write in three slices, seal, append
SegmentCompacted, retire. After each crash the rule is the spec's:

- recovery succeeds;
- the log reads the events it read before compaction began, record for
  record (the SegmentCompacted fact aside, which is the only event
  compaction adds);
- after finish_recovery exactly one form of the segment remains, its
  `.seg` or its `.col`;
- a second recovery is clean: it reads the same and changes no file.
"""

import os
from collections.abc import Callable
from dataclasses import dataclass, field

import pytest

from gregoreo.application import TimeSeriesStore
from gregoreo.domain import SegmentCompacted
from gregoreo.infrastructure import compacted
from gregoreo.infrastructure.disk_medium import DiskMedium
from gregoreo.infrastructure.event_log import Recorded
from gregoreo.infrastructure.medium import MemoryMedium
from gregoreo.infrastructure.tenant_log import (
    TenantLog,
    base_of,
    compacted_name,
    segment_name,
)
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.test_disk_crashes import (
    _copy,
    _is_segment,
    _second_write_after_create,
    _sync_after_unlink,
    _Traced,
    _Unsynced,
)
from tests.test_tenant_log import _fact, _records

# One batch of three series per segment: segment 0, the one compacted,
# holds three series, so its COL_BLOCK record packs three blocks, and its
# `.col` has nine records (header, the segment's header, snapshot and its
# end, one COL_BLOCK, the three streams, COL_END), three per slice. Small
# on purpose: the syscall sweep runs the scenario twice per call, a few
# hundred calls. A bigger segment (several COL_BLOCK records) would add
# calls of the same kind, a write and an fsync each, nothing new to cut.
_SEGMENT_SIZE = 64
_SERIES = ("a", "b", "c")
_COMPACTED = 0  # the oldest segment: the compactable one after three rolls
_SLICES = 3


def _batch(t: int) -> list[tuple[dict[str, str], int, float]]:
    return [({"__name__": "cpu", "host": h}, t, t / 3 + i) for i, h in enumerate(_SERIES)]


@dataclass
class State:
    """What a run of the scenario got to: the events before compaction, once it began."""

    before: list[Recorded] | None = None
    # The events of an unfaulted run, to which a crash during the rolls
    # (before compaction began) must recover a prefix.
    full: list[Recorded] = field(default_factory=list)

    def reset(self) -> None:
        self.before = None


def _compact(log: TenantLog, m, start: int) -> None:
    """begin, write in three slices, seal, the fact, retire: the spec's protocol.

    The records are read from the `.seg` by name, as the builder's child
    process does, and built in this process: the protocol, not the
    builder, is under test."""
    built = compacted.build(log.log_id, start, _records(m, start))
    records = built.records
    assert len(records) >= _SLICES, "a slice per record at least"
    cut = [len(records) * i // _SLICES for i in range(_SLICES + 1)]
    log.begin_compaction(start)
    for i in range(_SLICES):
        log.write_compaction(records[cut[i] : cut[i + 1]])
    _fact(log, start, log.seal_compaction())
    log.retire_segment(start)


def _run(m, state: State) -> None:
    """Three rolls, then compact segment 0: the scenario, on either medium."""
    state.reset()
    log = TenantLog(m, segment_size=_SEGMENT_SIZE)
    store = TimeSeriesStore(log)
    t = 0
    while len(log.segments()) < 4:  # 0, two closed after it, the active one
        t += 1
        store.append_batch(_batch(t))
    assert log.compactable() == _COMPACTED
    # Captured before compaction touches anything: what every crash from
    # here on must read back.
    state.before = list(log.read())
    _compact(log, m, _COMPACTED)
    store.close()


def _recover(m) -> TenantLog:
    log = TenantLog(m, segment_size=_SEGMENT_SIZE)
    list(log.recover()[1])
    log.finish_recovery()
    return log


def _verify(open_medium: Callable[[], object], state: State) -> None:
    """The rule (module docstring) on the medium `open_medium` gives, opened twice."""
    # A recovery that raises is a failed check too, not an error of the
    # test: a fact without its `.col`, say, is WalCorrupted.
    try:
        with _opened(open_medium()) as m:
            log = _recover(m)
            events = list(log.read())
            names = m.names()
            sizes = {n: m.size(n) for n in names}
            log.close()
        with _opened(open_medium()) as m:
            again = _recover(m)
            assert list(again.read()) == events, "a second recovery reads otherwise"
            assert m.names() == names, "a second recovery changed the files"
            assert {n: m.size(n) for n in names} == sizes, "a second recovery changed a file"
            again.close()
    except AssertionError:
        raise
    except Exception as error:
        raise AssertionError(f"recovery failed: {error!r}") from error
    logged = [r for r in events if not isinstance(r.event, SegmentCompacted)]
    if state.before is not None:
        assert logged == state.before, "the log reads otherwise than before compaction"
    else:
        # Cut during the rolls: what was written so far, the batch in flight
        # in it whole or not at all. The rolls' own sweeps are elsewhere
        # (test_tenant_log, test_disk_crashes); this is the scenario's.
        assert logged == state.full[: len(logged)], "the log is no prefix of what was written"
    facts = [r.event for r in events if isinstance(r.event, SegmentCompacted)]
    assert [f.start for f in facts] in ([], [_COMPACTED]), facts
    seg, col = segment_name(_COMPACTED), compacted_name(_COMPACTED)
    # Exactly one form, and the one the fact says: the `.col` once it is
    # committed, the `.seg` otherwise. Recovery would refuse the others,
    # so this checks the repairs finish_recovery made, as much as the log.
    assert (seg in names) != (col in names), f"forms of segment {_COMPACTED}: {names}"
    assert (col in names) == bool(facts), f"{names} with facts {facts}"


class _opened:
    """A medium as a context: DiskMedium releases its directory; MemoryMedium has nothing to."""

    def __init__(self, m) -> None:
        self.m = m

    def __enter__(self):
        return self.m

    def __exit__(self, *exc) -> None:
        if isinstance(self.m, DiskMedium):
            self.m.close()


def _full() -> list[Recorded]:
    """The scenario's events, unfaulted (they hold no log id, so every run has them)."""
    state = State()
    m = MemoryMedium()
    _run(m, state)
    assert state.before is not None
    return state.before


# --- MemoryMedium: a failure at every write and delete ---------------------------


def test_compaction_sweep_memory():
    state = State(full=_full())

    def check(m: MemoryMedium) -> None:
        _verify(lambda: m, state)

    writes = for_each_failure(lambda m: _run(m, state), check, deletes=True)
    # The rolls (log, catalog, audit, three segments), then the `.col`'s
    # nine records, the fact and the retire's delete.
    assert writes > 9 + 2


# --- CachingOps: a power cut at every system call ---------------------------------


def _on_disk(state: State):
    def scenario(ops: CachingOps) -> None:
        # Before the medium's own calls: a cut at its first one must not
        # find the previous run's `before`.
        state.reset()
        with DiskMedium(ops.root, base_of, ops=ops) as m:
            _run(m, state)

    return scenario


def _disk_check(state: State):
    def check(root) -> None:
        # On the real files the crash left, without their syncs: the
        # restart's own durability is the two-phase sweep's (below), and
        # each F_FULLFSYNC costs milliseconds on macOS (see _recovered in
        # test_disk_crashes).
        _verify(lambda: DiskMedium(root, base_of, ops=_Unsynced()), state)

    return check


# What the scenario's calls must include, so a change that stops making one
# (and so stops having it cut) is noticed: the `.col`'s create and its
# directory sync, every record's fsync, the retire's unlink and its sync.
_CALLS = {"open", "create", "write", "pread", "fsync", "sync_directory"} | {
    "unlink",
    "listdir",
    "mkdir",
    "fstat_size",
    "lock",
    "close",
}


def test_compaction_sweep_syscalls():
    state = State(full=_full())
    calls = for_each_syscall_failure(_on_disk(state), _disk_check(state), calls=_CALLS)
    assert calls > 100


# --- the mutants: the sweep must fail on the bugs it exists for --------------------
#
# The brief's mutant was a seal that skips its sync. There is none to skip:
# every `.col` record is synced as it is appended (TenantLog.write_compaction),
# so seal_compaction only checks. What a skipped sync at the seal would have
# broken is the order "the `.col` durable, then the fact"; these two mutants
# break that order where it is actually kept, below TenantLog, scoped to the
# `.col` alone so that only the compaction protocol loses a step. Options were
# a TenantLog subclass reordering the fact before the last slice (append
# refuses a fact before the seal, so it would test that refusal, not a
# crash) or a retire whose unlink is never synced (not a bug: the `.seg`
# comes back beside its committed `.col`, which recovery settles by the
# fact), or these.


def _is_col(path: str) -> bool:
    return path.endswith(".col")


class ForgetsColFsync(CachingOps):
    """A `.col` record's append returns before its bytes are durable: at the
    fact's fsync, the `.col` may be still only in the page cache."""

    def __init__(self, root, **kwargs) -> None:
        super().__init__(root, **kwargs)
        self._col_fds: set[int] = set()

    def open(self, path, flags, mode=0o644):
        fd = super().open(path, flags, mode)
        if _is_col(os.fspath(path)):
            self._col_fds.add(fd)
        return fd

    def fsync(self, fd):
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

    def open(self, path, flags, mode=0o644):
        fd = super().open(path, flags, mode)
        self._created = bool(flags & os.O_CREAT) and _is_col(os.fspath(path))
        return fd

    def sync_directory(self, path):
        if self._created:
            self._created = False
            return
        super().sync_directory(path)


@pytest.mark.parametrize("mutant", [ForgetsColFsync, ForgetsColCreateSync])
def test_the_compaction_sweep_catches_a_col_not_durable_before_its_fact(mutant):
    # A fact durable before its `.col` is: a cut between them leaves a fact
    # whose `.col` is empty, torn or gone, a log recovery refuses.
    state = State(full=_full())
    with pytest.raises(AssertionError, match="recovery failed"):
        for_each_syscall_failure(_on_disk(state), _disk_check(state), ops=mutant)


# --- a power cut inside the restart: the two-phase sweep ---------------------------
#
# As in test_disk_crashes: phase 1 cuts the scenario once at a chosen point,
# phase 2 sweeps the restart on what that cut left, call by call. The points
# are the three states compaction can leave a recovery to repair, and the
# restart repairs it, then compacts again if the `.seg` stayed, so phase 2
# also cuts a second compaction on top of a repaired log.


def _first_write_after_col(probe: _Traced) -> int:
    """The fact's write: the first write after the `.col`'s last one."""
    writes = [n for n, c in enumerate(probe.calls, 1) if c == "write"]
    last = max(n for n in writes if _is_col(probe.on.get(n, "")))
    return next(n for n in writes if n > last)


_POINTS = {
    # A `.col` begun, its header written: unfinished, no fact; deleted.
    "mid-col": (lambda p: _second_write_after_create(p, _is_col, ""), {"unlink"}),
    # The `.col` complete and sealed, the fact not (clean) or torn (torn):
    # both forms, no fact; the `.col` is deleted, the torn tail cut.
    "sealed": (_first_write_after_col, {"unlink"}),
    # The retire's delete undone (clean; torn, its sync made it durable):
    # both forms with the fact; the `.seg` is deleted.
    "retire": (lambda p: _sync_after_unlink(p, _is_segment), {"unlink"}),
}


def _first_cut(tmp_path, n: int, torn: bool) -> tuple[State, object]:
    """Phase 1: the scenario cut at call n; what it got to, and the directory."""
    state = State(full=_full())
    ops = CachingOps(tmp_path / "first")
    ops.fail_after(n, torn=torn)
    with pytest.raises(Exception):  # noqa: B017 (the cut, whichever call met it)
        _on_disk(state)(ops)
    assert not ops.failure_pending
    assert state.before is not None, "every point is in the compaction"
    root = ops.crash(writeback=torn)
    _disk_check(state)(_copy(root, tmp_path / "checked"))
    return state, root


def _restart(ops: CachingOps) -> None:
    """Phase 2: a new process recovers, and compacts the segment if it is still a `.seg`."""
    with DiskMedium(ops.root, base_of, ops=ops) as m:
        log = TenantLog(m, segment_size=_SEGMENT_SIZE)
        store = TimeSeriesStore(log)
        if log.compactable() == _COMPACTED:
            _compact(log, m, _COMPACTED)
        store.close()


@pytest.mark.parametrize("point", list(_POINTS))
@pytest.mark.parametrize("torn", [False, True], ids=["clean", "torn"])
def test_compaction_sweep_two_phase(tmp_path, point, torn):
    probe = _Traced(tmp_path / "probe")
    _on_disk(State(full=_full()))(probe)
    where, repairs = _POINTS[point]
    state, root = _first_cut(tmp_path, where(probe), torn)
    # The restart, unfaulted, makes the repair this point needs; and where
    # the `.seg` stayed, a second compaction (a `.col` created).
    sample = _Traced(tmp_path / "sample", seed=root)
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


def test_the_two_phase_sweep_catches_a_restart_whose_col_is_not_durable(tmp_path):
    # Phase 2's rule has teeth too: the restart's second compaction, its
    # `.col` not durable before its fact, is refused after a later cut.
    probe = _Traced(tmp_path / "probe")
    _on_disk(State(full=_full()))(probe)
    state, root = _first_cut(tmp_path, _POINTS["mid-col"][0](probe), torn=False)
    with pytest.raises(AssertionError, match="recovery failed"):
        for_each_syscall_failure(
            _restart, _disk_check(state), ops=lambda r: ForgetsColFsync(r, seed=root)
        )
