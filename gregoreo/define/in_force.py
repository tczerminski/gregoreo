"""What a client of the ingest port reads of the audit before it reports a bundle:
gregoreo/facts/docs/port.md, "Where a client reads LOG_ID, READ_UP_TO and REPLACES".
"""

from collections.abc import Iterable, Mapping, Set
from dataclasses import dataclass
from pathlib import Path

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.checks import CheckDefined
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of


class NoLog(OSError):
    """There is no audit, or one without its header: `ingest` has yet to make the log."""


class Damaged(Exception):
    """The audit cannot be followed, and nothing may be decided by it; the text says why."""


@dataclass(frozen=True)
class Reading:
    """One unbroken read of the audit, from its first entry.

    `up_to` is the LSN of its last entry, 0 for none, and `in_force` the definition in force
    of each check, by name. `changes` are the definitions and the removals, in their order.
    """

    log_id: bytes
    up_to: int
    in_force: Mapping[str, Recorded[CheckDefined]]
    changes: tuple[CheckDefinedEntry | CheckRemovedEntry, ...]

    def news(self, since: int, checks: Set[str]) -> Iterable[CheckDefinedEntry | CheckRemovedEntry]:
        """What was decided about these checks above the LSN `since`."""
        return (entry for entry in self.changes if entry.lsn > since and check_in(entry) in checks)


def check_in(entry: CheckDefinedEntry | CheckRemovedEntry) -> str:
    """The name of the check the entry is about."""
    return entry.defined.check if isinstance(entry, CheckDefinedEntry) else entry.check


def read(data: Path) -> Reading:
    """Read the audit in `data`, read-only and without a lock, beside `ingest` or without one.

    NoLog, Damaged, or another OSError when the directory or the audit cannot be read.
    """
    with DiskMedium(data, base_of, read_only=True) as medium:
        follower = AuditFollower(medium)
        # Twice, as a start of `ingest` that cuts a torn tail can look like damage once
        # (audit_follower.py). Every entry is decoded, and those of alerts are most of them.
        # The option was to fold a part at a time. Cost of this: memory for the whole audit
        # while the command runs, as with `gregoreo explain`.
        entries = [*follower.poll(), *follower.poll()]
        if follower.problem is not None:
            raise Damaged(follower.problem)
        if follower.doubt is not None:
            raise OSError(follower.doubt)
        if follower.log_id is None:
            raise NoLog("there is no log")
        log_id, up_to = follower.log_id, max(follower.lsn, 0)

    in_force: dict[str, Recorded[CheckDefined]] = {}
    changes: list[CheckDefinedEntry | CheckRemovedEntry] = []
    for entry in entries:
        match entry:
            case CheckDefinedEntry(lsn, defined, context):
                in_force[defined.check] = Recorded(lsn, defined, context=context)
                changes.append(entry)
            case CheckRemovedEntry(lsn, check):
                held = in_force.get(check)
                # The end of a version that a definition replaced stands behind that
                # definition, at its LSN, and tells nothing more: only a removal ends what
                # is in force.
                if held is None or held.lsn != lsn:
                    in_force.pop(check, None)
                    changes.append(entry)
            case _:
                pass
    return Reading(log_id, up_to, in_force, tuple(changes))
