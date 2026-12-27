"""`query` and `deliver` follow the audit while a start that redefines many checks is killed
inside a write of it, and begun again.

A record of a bundle holds 250 redefinitions of 250 bytes, and what it decided is one write of
the audit, too long for one record there: it is cut into two, each written and synced on its own
(gregoreo/facts/infrastructure/audit_log.py). A kill, unlike a power cut, leaves on the disk what
was written, so a reader that follows meets the first of the two. The write is whole or not there
all the same: the next start cuts that record off and writes both, under the reader.
"""

import contextlib
import json
import os
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.audit_codec import decode_audit_record
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from tests.check_facts import AT
from tests.definitions_kept import Kept
from tests.deliver_fakes import MemoryReports, WallClock
from tests.readers import answer_of, caught_up, query_of
from tests.sized_checks import matcher_of, sized
from tests.stores import open_disk_store, open_test_store

COUNT = 250  # (65,536 - 12) // (250 + 12): as many as one record holds


def _checks(threshold: float) -> list[Check]:
    """Of names of one length, so of one matcher: one sample is every check's."""
    return [sized(f"c{n:03}", 250, threshold) for n in range(COUNT)]


class Killed(FileOps):
    """The system calls of a process that is killed at its second write to the audit, before the
    write or halfway through it. What was written stays, synced or not."""

    def __init__(self, *, half: bool) -> None:
        self._half, self._left, self._dead = half, 2, False
        self._audit: set[int] = set()

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if Path(path).name == AUDIT:
            self._audit.add(fd)
        return fd

    @override
    def write(self, fd: int, data: bytes) -> int:
        self._alive()
        if fd in self._audit:
            self._left -= 1
            if not self._left:
                if self._half:
                    super().write(fd, data[: len(data) // 2])
                self._dead = True
                self._alive()
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        self._alive()
        super().fsync(fd)

    @override
    def truncate(self, fd: int, size: int) -> None:
        self._alive()
        super().truncate(fd, size)

    def _alive(self) -> None:
        if self._dead:
            raise OSError("injected: the process was killed")


def _records(data: Path) -> list[bool]:
    """Of each whole record of the audit, whether its write goes on after it."""
    with DiskMedium(data, base_of, read_only=True) as medium:
        file = medium.open(AUDIT)
        try:
            return [
                decode_audit_record(payload)[0] for offset, _, payload in file.follow(0) if offset
            ]
        finally:
            file.close()


@pytest.mark.parametrize("half", [False, True], ids=["before a record", "halfway through one"])
def test_a_start_killed_inside_a_write_of_the_audit_is_told_whole_and_once(
    tmp_path: Path, *, half: bool
) -> None:
    data, journal = tmp_path / "data", tmp_path / "journal.jsonl"
    with open_disk_store(data, _checks(0.5), None, lambda: AT) as store:
        store.append(matcher_of(sized("c000", 250)), AT, 0.95)  # every check fires

    def lines() -> list[tuple[Any, ...]]:
        said = map(json.loads, journal.read_bytes().splitlines())
        return [(one["lsn"], one["notification"], one["check"], one["version"]) for one in said]

    with (
        contextlib.closing(Journal(journal)) as sink,
        query_of(data) as live,
        DiskMedium(data, base_of, read_only=True) as medium,
    ):
        deliverer = Deliverer(
            FollowedAudit(AuditFollower(medium)), sink, MemoryReports(), WallClock()
        )

        def told() -> tuple[list[tuple[Any, ...]], Any, Any]:
            """The journal, once `deliver` has no more to add, and what `query` says."""
            before = None
            while (now := lines()) != before:
                before = now
                deliverer.poll()
            caught_up(live)
            return now, answer_of(live, "/api/shard"), answer_of(live, "/api/checks/c249")

        first = told()
        assert len(first[0]) == COUNT
        whole = _records(data)

        with (
            pytest.raises(OSError, match="injected"),
            DiskMedium(data, base_of, ops=Killed(half=half)) as killed,
        ):
            open_test_store(killed, _checks(0.6), None, lambda: AT + 1)
        assert _records(data) == [*whole, True]  # a record of the write, and it goes on
        assert told() == first

        open_disk_store(data, _checks(0.6), None, lambda: AT + 2).close()
        assert _records(data) == [*whole, True, False]  # whole: the kill was between the two
        journaled, shard, last = told()
        with query_of(data) as fresh:
            caught_up(fresh)
            assert shard == answer_of(fresh, "/api/shard")
            assert last == answer_of(fresh, "/api/checks/c249")

    with DiskMedium(data, base_of) as medium:
        redefined = Kept.of(medium).facts[COUNT:]
    old, new = _checks(0.5), _checks(0.6)
    assert [fact.event.identity for fact in redefined] == [check.identity for check in new]
    assert journaled[COUNT:] == [
        (fact.lsn, notification, check.name, check.version)
        for fact, *versions in zip(redefined, old, new, strict=True)
        for notification, check in zip(("check_removed", "alert_transition"), versions, strict=True)
    ]
    assert last["live_identity"] == new[-1].identity
