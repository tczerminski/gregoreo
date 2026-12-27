"""After a crash at any write or sync, the audit owes again what the log does.

A record goes to the log first and its entries to the audit after it, so a power cut between
the two leaves the audit behind: it owes what was delivered, or lacks what was decided. The
start that follows writes what is missing, before anything is acknowledged. So once a store
is open, what it owes and what the audit says is owed are the same names.

Three writes are swept, each a step that changes what is owed: a batch that fires and
resolves, a start's config that removes a check and defines another, and a report of
deliveries. First every write on a `MemoryMedium`, then every system call on a disk with a
page cache, where the sweep also says which file each failure was in.
"""

import os
import shutil
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import CheckRemoved, Delivered, DomainEvent, Recorded
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import AlertChanged, Check
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from tests.disk_faults import CachingOps
from tests.owed_tools import decided_in_audit, entries_of, handed_on, in_audit, in_store, view_of
from tests.restart_tools import down
from tests.stores import copied, disk_events, memory_events, open_test_store
from tests.test_reported_deliveries import ALICE, cpu, host, owing, sent


def also() -> Check:
    return Check("also", {"__name__": "cpu"}, 0.5, independent_by=["host"])


def _open(medium: Medium, *checks: Check) -> TimeSeriesStore:
    return open_test_store(medium, checks, down(), lambda: 7)


def _batch(medium: Medium) -> None:
    with _open(medium, cpu()) as store:
        store.append_batch([(host("a"), 2, 0.1), (host("b"), 2, 1.0), (host("c"), 2, 1.0)])


def _config(medium: Medium) -> None:
    _open(medium, also()).close()


def _report(medium: Medium) -> None:
    with _open(medium, cpu()) as store:
        a, _, c = in_store(store)
        assert store.report_delivered([sent(c, ALICE), sent(a)]) == []


class Step:
    """A step to sweep, from a log that owes three alerts, and the checks a start after it
    gets: the config may have been written already, so it is the step's own."""

    def __init__(self, act: Callable[[Medium], None], check: Callable[[], Check], owed: int):
        self.act, self.check, self.owed = act, check, owed


STEPS = {
    # a and b fired, c too; a resolves, and b and c, which are up already, stay so.
    "a batch": Step(_batch, cpu, 4),
    # The closing of `cpu`: `also` says nothing before its first sample.
    "a config": Step(_config, also, 1),
    "a report": Step(_report, cpu, 1),
}


def _before(medium: Medium) -> list[NotificationName]:
    with _open(medium, cpu()) as store:
        return owing(store, "a", "b", "c")


def _is_behind(log: list[Recorded[DomainEvent]], audit: list[AuditEntry]) -> bool:
    """Whether the log has a fact of what is owed that the audit is still without."""
    kinds = {
        AlertChanged: TransitionEntry,
        CheckRemoved: CheckRemovedEntry,
        Delivered: DeliveredEntry,
    }
    return any(
        sum(isinstance(recorded.event, fact) for recorded in log)
        > sum(isinstance(entry, kind) for entry in audit)
        for fact, kind in kinds.items()
    )


def _agree(audit: Medium, store: TimeSeriesStore) -> None:
    owed = in_store(store)
    assert in_audit(audit) == owed
    decided = decided_in_audit(audit)
    assert len(set(decided)) == len(decided)


@pytest.mark.parametrize("step", STEPS.values(), ids=STEPS)
def test_a_crash_at_any_write_leaves_the_two_equal_after_a_start(step: Step) -> None:
    seed = MemoryMedium()
    _before(seed)
    behind = 0

    def restarted(medium: MemoryMedium, when: str) -> int:
        """What a start after the crash owes."""
        nonlocal behind
        behind += _is_behind(memory_events(copied(medium)), entries_of(copied(medium)))
        with _open(medium, step.check()) as store:
            owed = in_store(store)
            assert in_audit(copied(medium)) == owed, when
            decided = decided_in_audit(copied(medium))
            assert len(set(decided)) == len(decided), when
            assert view_of(copied(medium)).owed() == len(owed), when
            assert handed_on(copied(medium)) == owed, when
        return len(owed)

    n = 0
    crashed = True
    while crashed:
        n += 1
        for torn in (False, True):
            medium = copied(seed)
            medium.fail_after(n, torn=torn)
            try:
                step.act(medium)
            except SimulatedCrash:
                restarted(medium.crash(), f"write {n}{', torn' if torn else ''}")
            else:
                assert medium.failure_pending, f"the step went on after its crash at write {n}"
                assert restarted(medium.crash(), "no crash") == step.owed
                crashed = False
    assert n > 2
    assert behind, "no crash left the audit behind the log"


class _Named(CachingOps):
    """Also says which file each write and each sync was of."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.paths: dict[int, str] = {}
        self.done: list[tuple[str, str]] = []

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        self.paths[fd] = os.path.relpath(path, self.root)
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        self.done.append(("write", self._kind(fd)))
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        self.done.append(("fsync", self._kind(fd)))
        super().fsync(fd)

    def _kind(self, fd: int) -> str:
        name = self.paths[fd]
        return "the log" if name.startswith("wal/") else name


@pytest.mark.parametrize("step", STEPS.values(), ids=STEPS)
def test_a_power_cut_at_any_system_call_leaves_the_two_equal_after_a_start(
    step: Step, tmp_path: Path
) -> None:
    seed = tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        _before(medium)
    reached: Counter[tuple[str, str]] = Counter()
    behind = n = 0
    crashed = True
    while crashed:
        n += 1
        # Torn, and with every page written back; or clean, with only what was synced: the
        # two ends of what a cut leaves.
        for torn in (False, True):
            ops = _Named(tmp_path / f"{n}-{torn}", seed=seed)
            ops.fail_after(n, torn=torn)
            try:
                with DiskMedium(ops.root, base_of, ops=ops) as medium:
                    step.act(medium)
            except OSError:
                assert not ops.failure_pending
                if ops.calls[-1] in ("write", "fsync"):
                    reached[ops.done[-1]] += 1
            else:
                assert ops.failure_pending, f"the step went on after its cut at call {n}"
                crashed = False
            root = ops.crash(writeback=torn)
            log = disk_events(shutil.copytree(root, tmp_path / f"{n}-{torn}-log"))
            with DiskMedium(root, base_of) as medium:
                behind += _is_behind(log, entries_of(medium))
                with _open(medium, step.check()) as store:
                    _agree(medium, store)
                    if not crashed:
                        assert len(store.owed) == step.owed
    assert set(reached) >= {
        (call, file) for call in ("write", "fsync") for file in ("the log", AUDIT)
    }
    assert behind, "no cut left the audit behind the log"
