"""The AuditSource contract, run on the fake (`ScriptedAuditSource`) and on the
real adapter (`FollowedAudit` over an `AuditFollower`), so the fake cannot
drift from it.

A real store writes the audit: the check `hot` from its wire config, as
`load_config` reads it, and the samples 0.95 then 0.5, so the alert fires
and resolves; then both are reported as delivered. The reference is a plain `AuditFollower` on the same medium:
each entry's position is the LSN of its write (`last_offsets`) and its
index within that write. The fake is scripted with exactly what the
reference read, polls, doubts and problem included; the real adapter must
give the same, poll by poll.
"""

import errno
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.ports import AuditSource
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.audit import AuditEntry, TransitionEntry
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium, MemoryRecordFile
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application.config import load_config
from tests.deliver_fakes import ScriptedAuditSource
from tests.delivering import report_all
from tests.stores import whole_records

CHECK = {"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}
TEMP_A = {"__name__": "temp", "host": "a"}
POLLS = 4  # the reference reads this many polls, or until its problem


def _written(tmp_path: Path) -> tuple[MemoryMedium, list[int]]:
    """A medium a real store wrote: the check's config, then 0.95 and 0.5 for one series,
    whose two notifications are delivered after that."""
    (tmp_path / "config" / "checks").mkdir(parents=True)
    (tmp_path / "config" / "checks" / "hot.json").write_text(json.dumps(CHECK))
    config = load_config(tmp_path / "config")
    medium = MemoryMedium()
    with open_memory_store(medium, config.checks) as store:
        lsns = [store.append(TEMP_A, 1_000, 0.95), store.append(TEMP_A, 2_000, 0.5)]
        report_all(store)
    admitted = [lsn for lsn in lsns if lsn is not None]
    assert len(admitted) == len(lsns), lsns
    return medium, admitted


def _reference(
    medium: MemoryMedium,
) -> tuple[list[list[Any]], int | None, list[str | None]]:
    """What a plain follower reads, poll by poll, with positions; after how
    many polls its problem was set (None if never); and its doubt after each."""
    follower = AuditFollower(medium)
    polls, doubts = [], []
    for count in range(1, POLLS + 1):
        entries = follower.poll()
        seen: dict[int, int] = {}
        paired = []
        for offset, entry in zip(follower.last_offsets, entries, strict=True):
            paired.append(((offset, seen.get(offset, 0)), entry))
            seen[offset] = seen.get(offset, 0) + 1
        polls.append(paired)
        doubts.append(follower.doubt)
        if follower.problem is not None:
            return polls, count, doubts
    return polls, None, doubts


@pytest.fixture(params=["fake", "real"])
def source_of(request: pytest.FixtureRequest) -> Callable[[MemoryMedium], AuditSource]:
    def make(medium: MemoryMedium) -> AuditSource:
        if request.param == "real":
            return FollowedAudit(AuditFollower(medium))
        return ScriptedAuditSource(*_reference(medium))

    return make


def _damage_second_transition(medium: MemoryMedium) -> int:
    """The record of the write holding the second transition becomes one that
    fails its checksum (the memory medium's flipped byte), with valid records
    after it: damage, not a torn tail. Its LSN."""
    entries = medium.content(AUDIT)
    _, second = sorted(
        {position[0] for poll in _reference(medium)[0] for position, entry in poll
         if isinstance(entry, TransitionEntry)}
    )  # fmt: skip
    at = next(i for i, entry in enumerate(whole_records(medium, AUDIT)) if entry[0] == second)
    assert at < len(entries) - 1
    entries[at] = TORN
    medium.replace(AUDIT, entries)
    damaged: int = second
    return damaged


def test_polls_yield_the_same_entries_and_positions(
    tmp_path: Path, source_of: Callable[[MemoryMedium], AuditSource]
) -> None:
    medium, lsns = _written(tmp_path)
    expected, problem_after, _ = _reference(medium)
    assert problem_after is None
    source = source_of(medium)
    got = [list(source.poll()) for _ in expected]
    assert got == expected
    assert source.problem is None
    items = [item for poll in got for item in poll]
    positions = [position for position, _ in items]
    assert source.doubt is None
    assert positions == sorted(set(positions))  # strictly increasing
    # Every offset is where a record of audit.log starts.
    starts = {entry[0] for entry in whole_records(medium, AUDIT)}
    assert {offset for offset, _ in positions} <= starts
    transitions = [entry for _, entry in items if isinstance(entry, TransitionEntry)]
    assert [(t.lsn, t.from_state, t.to_state) for t in transitions] == [
        (lsns[0], Alert.State.OK, Alert.State.FIRING),
        (lsns[1], Alert.State.FIRING, Alert.State.OK),
    ]


def test_a_second_poll_with_nothing_new_is_empty(
    tmp_path: Path, source_of: Callable[[MemoryMedium], AuditSource]
) -> None:
    medium, _ = _written(tmp_path)
    source = source_of(medium)
    assert list(source.poll()) != []
    assert list(source.poll()) == []
    assert list(source.poll()) == []
    assert source.problem is None


def test_damage_is_a_problem_after_what_came_before_it(
    tmp_path: Path, source_of: Callable[[MemoryMedium], AuditSource]
) -> None:
    medium, lsns = _written(tmp_path)
    damaged = _damage_second_transition(medium)
    source = source_of(medium)
    items: list[tuple[AuditPosition, AuditEntry]] = []
    for _ in range(POLLS):
        items += source.poll()
        if source.problem is not None:
            break
        assert source.doubt is not None  # at the first look
    # Read twice, so the second look agrees: then it is a problem.
    assert isinstance(source.problem, str)
    assert source.problem
    assert source.doubt is None
    assert items
    assert all(offset < damaged for (offset, _), _ in items)
    transitions = [entry for _, entry in items if isinstance(entry, TransitionEntry)]
    assert [t.lsn for t in transitions] == [lsns[0]]
    # Sticky: nothing after the damage is handed out.
    assert list(source.poll()) == []
    assert source.problem is not None


class Unreadable(MemoryMedium):
    """A medium whose audit cannot be opened for the next `errors` times."""

    errors = 0

    @override
    def open(self, name: str, base: int = 0) -> MemoryRecordFile:
        if name == AUDIT and self.errors:
            self.errors -= 1
            raise OSError(errno.EIO, "Input/output error")
        return super().open(name, base)


def test_an_audit_that_cannot_be_read_is_a_doubt_until_it_can(
    tmp_path: Path, source_of: Callable[[MemoryMedium], AuditSource]
) -> None:
    written, _ = _written(tmp_path)
    medium = Unreadable()
    medium.replace(AUDIT, written.content(AUDIT))
    medium.errors = 2
    source = source_of(medium)
    medium.errors = 2  # the fake's reference met the first two
    everything = _reference(written)[0][0]
    for polled, doubted in [([], True), ([], True), (everything, False), ([], False)]:
        assert list(source.poll()) == polled
        assert (source.doubt is not None) is doubted
        assert source.problem is None  # an error of the disk says nothing about the bytes
