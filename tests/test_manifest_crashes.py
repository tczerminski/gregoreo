"""A crash at every write where a segment is rolled, deleted or compacted, and the
manifest still matches the files (docs/adr/0042, "Every deletion is a fact before its file goes").

The scenarios run a store through steps: writes (some of which roll, and
at a roll retention deletes, a TTL's or a disk limit's), clock moves and a
compaction. An unfaulted run on a medium that never fails gives the models:
the store's answers after each step. After each crash the rule is:

- the restart succeeds: no state a scenario can leave is refused;
- the restarted log's manifest is its head's advanced by its facts, and
  matches the files and the segments' chain hashes (tests/test_manifest.py);
- `latest`, `read_series` and `pending` equal the model before the step
  the crash cut, or the model after it, never anything else (docs/gotchas.md,
  "A crash sweep must pin which states are allowed"); and so does the
  answer to each resend a scenario names (new, a duplicate, or why it is
  refused), decided without writing it.

The restart's log is a parameter (RESTARTS): the full read, and the local
start (docs/adr/0042, "The local start, step by step"), which reads the hot tail alone and is
held to the same sweeps, and, at every crash point, to the full read's
answers on a copy of the crashed medium or directory.
"""

import functools
import shutil
import tempfile
from collections.abc import Callable, Generator, Iterable, Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import Labels, RetentionForced, SegmentCompacted, SeriesId
from gregoreo.facts.domain.checks import Check, Duration
from gregoreo.facts.domain.series import (
    Sample,
)
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType, decode_retention_forced
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, RecordFile
from gregoreo.facts.infrastructure.segments import base_of, compacted_name, segment_name
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.disk_faults import CachingOps, for_each_syscall_failure
from tests.faults import for_each_failure
from tests.stores import (
    compact_inline,
    copied,
    definitions,
    forge_snapshots,
    locked_reader,
    log_of,
    with_log,
)
from tests.test_compaction_crashes import opened_medium
from tests.test_disk_crashes import Unsynced
from tests.test_manifest import manifest_agrees
from tests.test_quarantine import copy_of

_SEGMENT_SIZE = 64
_LOG_ID = bytes(range(16))
_TTL = 100
_HOSTS = ("a", "b")
CPU = {"__name__": "cpu"}


def _checks() -> list[Any]:
    # A check, and a notifier that is always down: `pending` then holds
    # what the store owes, which a restart must owe alike.
    return [Check("hot", CPU, threshold=0.5, resolve_debounce=Duration(1))]


def _bad_snapshot(log: LogWriter, *args: Any, **kwargs: Any) -> TimeSeriesStore:
    """A store whose snapshot the codec refuses (a newest sample of no series):
    every roll raises ValueError before anything of it is written."""
    bad = {SeriesId(999): (Sample(0, 0.0), 0)}
    forge_snapshots(log, lambda taken: replace(taken, newest_samples=bad))
    return with_log(TimeSeriesStore(log, *args, **kwargs), log)


# --- the steps ------------------------------------------------------------------------


class Clock:
    def __init__(self, now: int = 1000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


Step = Callable[[TimeSeriesStore, Clock], None]


def _value(t: int) -> float:
    return (t % 3) / 2


def _write(t: int, hosts: tuple[str, ...] = _HOSTS) -> Step:
    """One batch at the clock's time `t` (the clock is moved by its own step)."""

    def write(store: TimeSeriesStore, clock: Clock) -> None:
        assert clock.now == t
        store.append_batch([({**CPU, "host": h}, t, _value(t)) for h in hosts])

    return write


def _clock(now: int) -> Step:
    """The wall clock moves; no write, so no crash can cut it."""

    def move(_store: TimeSeriesStore, clock: Clock) -> None:
        clock.now = now

    return move


def _compact(store: TimeSeriesStore, _clock: Clock) -> None:
    assert compact_inline(store) is not None


def _refused_roll(t: int) -> Step:
    """A batch whose roll refuses its snapshot: ValueError, the batch durable."""

    def write(store: TimeSeriesStore, clock: Clock) -> None:
        with pytest.raises(ValueError, match="newest sample of series 999, not in last_timestamps"):
            _write(t)(store, clock)

    return write


def _writes(first: int, last: int) -> tuple[Step, ...]:
    """A batch per ms, each after its clock move."""
    return tuple(step for t in range(first, last + 1) for step in (_clock(t), _write(t)))


Resend = tuple[dict[str, str], int, float]


@dataclass(frozen=True)
class Scenario:
    steps: tuple[Step, ...]
    retention: Retention | None = None
    store: Callable[..., TimeSeriesStore] = TimeSeriesStore
    # Samples resent at each boundary, their answers compared like `latest`.
    resends: tuple[Resend, ...] = ()


def _every_sample_of(host: str, times: Iterable[int]) -> tuple[Resend, ...]:
    """Resends of a host's samples at `times`, as they were written: where the
    deletion facts' trim and the resend decision meet, at every crash point."""
    return tuple(({**CPU, "host": host}, t, _value(t)) for t in times)


def _eviction() -> Scenario:
    """Rolls over several series, one written once: the hot tail moves past
    host c's only sample and past host a's oldest. Resends of every sample a
    and c were sent then fall on both sides of the hot tail's start."""
    steps = (_clock(1000), _write(1000, ("a", "b", "c")), *_writes(1001, 1005))
    resends = tuple(({**CPU, "host": "a"}, t, _value(t)) for t in range(1000, 1006))
    return Scenario(steps, resends=(*resends, ({**CPU, "host": "c"}, 1000, _value(1000))))


SCENARIOS: dict[str, Scenario] = {
    # Write until a few rolls: each roll's snapshot names the closed segments.
    "roll": Scenario(_writes(1000, 1004)),
    # Past the TTL, then a roll: the oldest go, each a fact first.
    "ttl_delete": Scenario(
        (*_writes(1000, 1003), _clock(1200), _write(1200)),
        Retention(ttl_ms=_TTL),
        resends=_every_sample_of("a", (*range(1000, 1004), 1200)),
    ),
    # A disk limit below the log's size: every roll deletes the oldest
    # closed segments within their TTL, each a fact first.
    "forced_delete": Scenario(
        _writes(1000, 1005),
        Retention(ttl_ms=10 * _TTL, max_disk_bytes=1100),
        resends=_every_sample_of("a", range(1000, 1006)),
    ),
    # Compaction, through its commit and the `.seg`'s retire.
    "compaction_commit": Scenario((*_writes(1000, 1004), _compact)),
    # Eviction by position: the hot tail moves at every roll, and resends
    # at its boundary are late or duplicates, alike after a restart.
    "eviction": _eviction(),
    # A roll whose snapshot encode raises: nothing of the segment is written.
    # Every batch fills a segment here, so each roll is refused, and the next
    # batch goes into the same segment, its roll refused again.
    "roll_refused": Scenario(
        (_clock(1000), _refused_roll(1000), _clock(1001), _refused_roll(1001)),
        store=_bad_snapshot,
    ),
}


# --- the models, the run and the rule ------------------------------------------------


def _full_read(m: Medium) -> LogWriter:
    return LogWriter(
        m, _SEGMENT_SIZE, new_log_id=lambda: _LOG_ID, new_reader=locked_reader(full_read=True)
    )


def _local(m: Medium) -> LogWriter:
    return LogWriter(m, _SEGMENT_SIZE, new_log_id=lambda: _LOG_ID)


# The restart's log: the full read, and the local start (the default).
RESTARTS: dict[str, Callable[[Medium], LogWriter]] = {"full_read": _full_read, "local": _local}

Answers = tuple[Any, ...]


def _answers(store: TimeSeriesStore, state: State) -> Answers:
    retention = state.scenario.retention
    oldest = None if retention is None else state.clock.now - retention.ttl_ms
    return (
        store.latest({}),
        store.read_series({}, 0, 2**62),
        store.pending,
        _decisions(store, state.scenario.resends, oldest),
        restart_tools.held(store, oldest),
    )


def _decisions(
    store: TimeSeriesStore, resends: tuple[Resend, ...], oldest: int | None
) -> tuple[str, ...]:
    """What the store is to answer the resends, sent as one batch: the rule of
    docs/adr/0042 ("Memory is the hot tail") written here plainly, over the
    samples the store holds and each series' newest time. Not asked of the
    store: a model is taken at every boundary of a run, and a batch would
    change the run. `_restarted` asks a restart, and holds it to this."""
    labels = {d.series_id: d.labels for d in definitions(store)}
    times = restart_tools.snapshot_now(store).last_timestamps
    newest = {labels[series_id]: t for series_id, t in times.items()}
    values = {(k, x.timestamp): x.value for _, k, x in store.held({})}

    def decide(series: Labels, t: int, value: float) -> str:
        if oldest is not None and t < oldest:
            return "TooOld"
        if series not in newest or t > newest[series]:
            newest[series] = t
            return "new"
        if (series, t) not in values:
            return "OutOfOrderSample"
        return "duplicate" if values[series, t] == value else "SampleConflict"

    return tuple(decide(Labels.of(k), t, value) for k, t, value in resends)


def _resent(store: TimeSeriesStore, resends: tuple[Resend, ...]) -> tuple[str, ...]:
    """What the store answers the resends, sent as one batch."""
    result = store.append_batch(resends)
    answers = ["new"] * len(resends)
    for i, error in result.rejected:
        answers[i] = type(error).__name__
    for i in result.duplicates:
        answers[i] = "duplicate"
    return tuple(answers)


@dataclass
class Models:
    """A scenario's models: the answers at each boundary of an unfaulted run, and
    for each step the index of the boundary that ends it.

    A boundary is the start, the end of each step, and each retention
    deletion inside a step, seen at the medium (`_Boundaries`) before its
    fact. A deletion is a durable step of its
    own, between the batch it follows (durable, rolled) and the rest of the
    roll's retention, so a crash can leave the store between two deletions
    of one roll. A compaction's retired `.seg` is a deleted file too, and
    changes no answer. Options were boundaries at steps only (a
    forced deletion within the TTL changes what `read_series` answers, so
    the state "the batch rolled, its segment not yet deleted" matched no
    model, though it is what the record-first order means to leave) or
    this: each state the log's order allows is a model, and nothing else.

    And before each roll: a start never rolls (docs/adr/0029, "live equals
    restart"), so a crash after a batch is durable and before its roll
    leaves a log a restart serves unrolled, as the live store stood just
    before that roll; it rolls at the restart's next batch.

    So the sweep can't tell a restart that left the segment unrolled from
    one that rolled it at its start: both lie in the window. "A start never
    rolls" is held by LocalEqualsFullRead and by
    test_a_restart_after_facts_filled_the_segment_answers_as_live
    (tests/test_local_recovery.py), not here."""

    answers: list[Answers] = field(default_factory=list)
    ends: list[int] = field(default_factory=lambda: [0])


@dataclass
class State:
    """How far a run got: `passed`, the last boundary reached; `at`, the step in
    flight (0 before the first). And the clock it runs at."""

    scenario: Scenario
    passed: int = 0
    at: int = 0
    clock: Clock = field(default_factory=Clock)

    def reset(self) -> None:
        self.passed = self.at = 0
        self.clock = Clock()


def _open(
    scenario: Scenario,
    m: Medium,
    clock: Clock,
    log: Callable[[Medium], LogWriter] | None = None,
    store: Callable[..., TimeSeriesStore] | None = None,
) -> TimeSeriesStore:
    shard_log = (log or _local)(m)
    try:
        opened = (store or scenario.store)(
            shard_log, _checks(), restart_tools.down(), clock=clock, retention=scenario.retention
        )
    except BaseException:
        shard_log.close()
        raise
    return with_log(opened, shard_log, m)


class _Boundaries:
    """A Medium that calls `boundary()` where a crash leaves a state of its own:
    before a segment is created (a batch durable, its roll not begun), and
    before each retention fact (the roll done, or the deletion before it).
    Not after a file deleted: a fact whose file is still there is deleted
    by the next start, so that state is the one before the next fact or the
    step's end, both boundaries already (a boundary there changes no sweep,
    measured by removing it). The test's
    own seam on the store's rolls and deletions, through the medium it is
    given, never a private method of the store; the mutants below subclass
    it to put a bug in at the same place.

    `boundary()` runs inside the log's own write (before a RetentionForced
    is appended, or a segment created), so its observer reads the store
    re-entrantly and must never write to it."""

    def __init__(self, medium: Medium, boundary: Callable[[], None]) -> None:
        self.medium, self._boundary = medium, boundary

    def appending(self, rtype: int, _payload: bytes) -> None:
        if rtype == RecordType.RETENTION_FORCED:
            self._boundary()

    def names(self) -> list[str]:
        return self.medium.names()

    def open(self, name: str, base: int = 0) -> RecordFile:
        if name.endswith(".seg") and name not in self.medium.names():
            self._boundary()
        return _Boundaries.File(self, self.medium.open(name, base))

    def delete(self, name: str) -> None:
        self.medium.delete(name)

    def size(self, name: str) -> int:
        return self.medium.size(name)

    class File:
        """A file of the medium, telling it each record before it is written."""

        def __init__(self, medium: _Boundaries, file: RecordFile) -> None:
            self._medium, self._file = medium, file

        @property
        def end(self) -> int:
            return self._file.end

        def recover(
            self, *, strict: bool = False, cut: bool = True
        ) -> Generator[tuple[int, int, bytes]]:
            return self._file.recover(strict=strict, cut=cut)

        def cut_tail(self, at: int | None = None) -> None:
            self._file.cut_tail(at)

        def read(self, start: int = 0) -> Iterator[tuple[int, int, bytes]]:
            return self._file.read(start)

        def follow(self, start: int) -> Iterator[tuple[int, int, bytes]]:
            return self._file.follow(start)

        def append(self, rtype: int, payload: bytes) -> int:
            self._medium.appending(rtype, payload)
            return self._file.append(rtype, payload)

        def close(self) -> None:
            self._file.close()


def _run(
    m: Medium,
    state: State,
    observe: Callable[[TimeSeriesStore], None] | None = None,
    watched: type[_Boundaries] = _Boundaries,
) -> None:
    """`watched`: the medium the store gets, `m` wrapped; a mutant's to put a
    bug in where the boundaries are seen."""
    state.reset()
    store: TimeSeriesStore | None = None

    def boundary() -> None:
        # None while the store opens: its own first segment is no boundary.
        if store is not None:
            state.passed += 1
            if observe:
                observe(store)

    store = _open(state.scenario, watched(m, boundary), state.clock)
    if observe:
        observe(store)
    for i, step in enumerate(state.scenario.steps, 1):
        state.at = i
        step(store, state.clock)
        state.at = 0
        boundary()
    store.close()


@functools.cache
def _models(name: str) -> Models:
    """The scenario's models, from an unfaulted run on MemoryMedium."""
    state = State(SCENARIOS[name])
    models = Models()
    facts: list[Any] = []

    def observe(store: TimeSeriesStore) -> None:
        models.answers.append(_answers(store, state))
        if state.at == 0 and len(models.answers) > 1:
            models.ends.append(len(models.answers) - 1)
        facts[:] = [r.event for r in log_of(store).replay(0)]

    _run(MemoryMedium(), state, observe)
    assert len(models.ends) == len(SCENARIOS[name].steps) + 1
    # Each scenario does what it is named for.
    if name in ("ttl_delete", "forced_delete"):
        reasons = {e.reason for e in facts if isinstance(e, RetentionForced)}
        assert reasons == {"ttl" if name == "ttl_delete" else "max_disk_bytes"}, reasons
    if name == "compaction_commit":
        assert any(isinstance(e, SegmentCompacted) for e in facts)
    if name in ("ttl_delete", "forced_delete"):
        # The deletions reached the resent host's samples: some are refused
        # at the end, where at some boundary before they were duplicates.
        assert set(models.answers[-1][3]) - {"duplicate"}, models.answers[-1][3]
        assert any("duplicate" in answers[3] for answers in models.answers)
    if name == "eviction":
        # Late (older than the hot tail), duplicates (in it, and c's newest).
        assert set(models.answers[-1][3]) == {"OutOfOrderSample", "duplicate"}
        assert models.answers[-1][3][-1] == "duplicate"
    return models


def _restarted(open_medium: Callable[[], Medium], state: State, restart: str) -> Answers:
    """What a restart of the medium answers, its log checked against its files."""
    with opened_medium(open_medium()) as m:
        # A plain store, whatever the scenario ran: a store whose rolls
        # refuse their snapshot wrote nothing of them, and a restart
        # rolls as any store would.
        store = _open(state.scenario, m, state.clock, RESTARTS[restart], TimeSeriesStore)
        try:
            manifest_agrees(log_of(store), m)
            answers = _answers(store, state)
            assert _resent(store, state.scenario.resends) == answers[3]
            return answers
        finally:
            store.close()


def _verify(
    open_medium: Callable[[], Medium],
    state: State,
    restart: str,
    twin: Callable[[], Callable[[], Medium]] | None = None,
) -> None:
    """`twin` copies the crashed medium, before the restart repairs it, and gives
    what opens the copy: the local start's oracle reads the same state in full."""
    models = _models_of(state)
    # From the last boundary the run passed to the end of the step in
    # flight; none in flight (the run completed, or cut at a boundary):
    # that boundary alone.
    last = models.ends[state.at] if state.at else state.passed
    oracle = twin() if restart == "local" and twin is not None else None
    try:
        found = _restarted(open_medium, state, restart)
        expected = None if oracle is None else _restarted(oracle, state, "full_read")
    except AssertionError:
        raise
    except Exception as error:
        raise AssertionError(f"the restart failed: {error!r}") from error
    allowed = range(state.passed, last + 1)
    assert any(found == models.answers[i] for i in allowed), (
        f"the restart answers as no model in {allowed}: {found}"
    )
    # The local start answers as the full read of the same crashed state,
    # not only as some model in the window.
    if oracle is not None:
        assert found == expected, f"the local start answers otherwise than a full read: {found}"


def _models_of(state: State) -> Models:
    name = next(n for n, s in SCENARIOS.items() if s is state.scenario)
    return _models(name)


def _sweep_cases() -> list[Any]:
    return [(name, restart) for name in SCENARIOS for restart in RESTARTS]


# --- MemoryMedium: a failure at every write and delete ---------------------------------


def _memory_check(state: State, restart: str) -> Callable[[MemoryMedium], None]:
    def check(m: MemoryMedium) -> None:
        def twin() -> Callable[[], MemoryMedium]:
            copy = copied(m)
            return lambda: copy

        _verify(lambda: m, state, restart, twin)

    return check


@pytest.mark.parametrize(("name", "restart"), _sweep_cases())
def test_manifest_sweep_memory(name: str, restart: str) -> None:
    state = State(SCENARIOS[name])
    _models(name)
    writes = for_each_failure(lambda m: _run(m, state), _memory_check(state, restart), deletes=True)
    assert writes > 0


# --- CachingOps: a power cut at every system call ----------------------------------


def _on_disk(state: State) -> Callable[[CachingOps], None]:
    def scenario(ops: CachingOps) -> None:
        state.reset()
        with DiskMedium(ops.root, base_of, ops=ops) as m:
            _run(m, state)

    return scenario


def _disk_check(state: State, restart: str) -> Callable[[Path], None]:
    def check(root: Path) -> None:
        # Without syncs: the restart's own durability is not what is swept here.
        with tempfile.TemporaryDirectory() as scratch:

            def twin() -> Callable[[], DiskMedium]:
                copy = shutil.copytree(root, f"{scratch}/copy")
                return lambda: DiskMedium(copy, base_of, ops=Unsynced())

            _verify(lambda: DiskMedium(root, base_of, ops=Unsynced()), state, restart, twin)

    return check


_CALLS = {"fsync", "sync_directory", "unlink"}


@pytest.mark.parametrize(("name", "restart"), _sweep_cases())
def test_manifest_sweep_syscalls(name: str, restart: str) -> None:
    state = State(SCENARIOS[name])
    _models(name)
    calls = for_each_syscall_failure(_on_disk(state), _disk_check(state, restart))
    assert calls > 0


def test_every_deleting_sweep_cuts_the_durability_calls(tmp_path: Path) -> None:
    # The kinds of call the sweeps above must cut, on every scenario that
    # deletes: a fact's fsync, a delete's unlink and its directory's sync.
    for name in ("ttl_delete", "forced_delete", "compaction_commit"):
        ops = CachingOps(tmp_path / name)
        _on_disk(State(SCENARIOS[name]))(ops)
        assert set(ops.calls) >= _CALLS, (name, sorted(set(ops.calls)))


# --- the mutant: the sweep must fail on the bug it exists for --------------------------


class _DeletesFirst(_Boundaries):
    """The bug the sweep exists for, put in at the medium: as a retention fact is
    about to be appended, the segment it names is deleted first, so a crash
    in between leaves a segment gone that no fact names. The log's own
    delete of it, later, finds nothing left to delete."""

    @override
    def appending(self, rtype: int, payload: bytes) -> None:
        super().appending(rtype, payload)
        if rtype == RecordType.RETENTION_FORCED:
            start = decode_retention_forced(payload).start
            for name in (segment_name(start), compacted_name(start)):
                if name in self.medium.names():
                    self.medium.delete(name)

    @override
    def delete(self, name: str) -> None:
        if name in self.medium.names():
            super().delete(name)


def test_the_sweep_catches_a_delete_before_its_fact() -> None:
    name = "ttl_delete"
    _models(name)
    state = State(SCENARIOS[name])
    with pytest.raises(AssertionError, match="the restart failed"):
        for_each_failure(
            lambda m: _run(m, state, watched=_DeletesFirst),
            _memory_check(state, "full_read"),
            deletes=True,
        )


class _KeepsFiles(_Boundaries):
    """A Medium whose segment deletes do nothing: every deletion's fact written,
    no file deleted, as a crash after the facts and before any unlink leaves it."""

    @override
    def delete(self, name: str) -> None:
        if not name.startswith("wal/"):
            super().delete(name)


# --- the restart's own repair: a crash inside _delete_up_to -----------------------------


def _leftovers() -> MemoryMedium:
    """The ttl_delete scenario with every deletion's fact durable and no file deleted:
    a crash after the last fact, before any unlink. Several segments left over,
    each named by a fact in the active segment, for the restart to delete."""
    state = State(SCENARIOS["ttl_delete"])
    m = MemoryMedium()
    _run(m, state, watched=_KeepsFiles)
    return m.crash()


def test_a_crash_inside_the_restart_s_own_deletions_is_repaired_by_the_next() -> None:
    # The sweeps above restart once, unfaulted. Here the restart itself is
    # cut, at each of its writes and deletes: the repair of leftovers
    # (_delete_up_to) deletes one segment at a time, each delete a crash
    # point, and every point must leave facts the next start completes.
    # Its facts are in the active segment, so every partial repair is a
    # state the files check tolerates.
    leftover = _leftovers()
    state = State(SCENARIOS["ttl_delete"], clock=Clock(1200))
    log = _full_read(copy_of(leftover))
    facts = [r.event for r in log.recover()[1] if isinstance(r.event, RetentionForced)]
    log.close()
    assert len(facts) >= 2
    assert all(segment_name(f.start) in leftover.names() for f in facts)
    with opened_medium(copy_of(leftover)) as m:
        clean = _open(state.scenario, m, state.clock)
        try:
            assert not any(segment_name(f.start) in m.names() for f in facts)
            expected = _answers(clean, state)
        finally:
            clean.close()

    def restart(m: MemoryMedium) -> None:
        for name in leftover.names():  # the leftover state, no write counted
            m.replace(name, leftover.content(name), base_of(name))
        _open(state.scenario, m, state.clock).close()

    def check(m: MemoryMedium) -> None:
        with opened_medium(m) as medium:
            again = _open(state.scenario, medium, state.clock)
            try:
                manifest_agrees(log_of(again), medium)
                assert _answers(again, state) == expected
            finally:
                again.close()

    deletes = len(facts)
    assert for_each_failure(restart, check, deletes=True) >= deletes
