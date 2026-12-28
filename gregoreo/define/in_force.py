"""What a client of the ingest port reads of the audit before it reports a bundle:
gregoreo/facts/docs/port.md, "Where a client reads LOG_ID, READ_UP_TO and REPLACES".
"""

from collections.abc import Callable, Iterable, Iterator, Mapping, Set
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.audit import AuditEntry, CheckDefinedEntry, CheckRemovedEntry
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
    of each check, by name. `replaced` has the identity that each definition put an end to, by
    the LSN of that definition; one that replaced nothing is not in it. `changes` are
    the definitions and the removals, in their order.
    """

    log_id: bytes
    up_to: int
    in_force: Mapping[str, Recorded[CheckDefined]]
    replaced: Mapping[int, str]
    changes: tuple[CheckDefinedEntry | CheckRemovedEntry, ...]

    def news(self, since: int, checks: Set[str]) -> Iterable[CheckDefinedEntry | CheckRemovedEntry]:
        """What was decided about these checks above the LSN `since`."""
        return (entry for entry in self.changes if entry.lsn > since and check_in(entry) in checks)


def check_in(entry: CheckDefinedEntry | CheckRemovedEntry) -> str:
    """The name of the check the entry is about."""
    return entry.defined.check if isinstance(entry, CheckDefinedEntry) else entry.check


@contextmanager
def following(data: Path) -> Iterator[Callable[[], Reading]]:
    """The audit in `data`, read-only and without a lock, beside `ingest` or without one. Each
    call reads what was written since the last one, and gives the whole.

    A call raises NoLog, Damaged, or another OSError when the audit cannot be read; the
    directory's own OSError comes at once.
    """
    in_force: dict[str, Recorded[CheckDefined]] = {}
    replaced: dict[int, str] = {}
    changes: list[CheckDefinedEntry | CheckRemovedEntry] = []

    def _fold(entry: AuditEntry) -> None:
        match entry:
            case CheckDefinedEntry(lsn, defined, context):
                if (held := in_force.get(defined.check)) is not None:
                    replaced[lsn] = held.event.identity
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

    with DiskMedium(data, base_of, read_only=True) as medium:
        follower = AuditFollower(medium)

        def _read() -> Reading:
            # Twice, as a start of `ingest` that cuts a torn tail can look like damage once
            # (audit_follower.py). Every entry is decoded, and those of alerts are most of them.
            # The option was to fold a part at a time. Cost of this: memory for the whole audit
            # while it is read, as with `gregoreo explain`.
            for entry in [*follower.poll(), *follower.poll()]:
                _fold(entry)
            if follower.problem is not None:
                raise Damaged(follower.problem)
            if follower.doubt is not None:
                # The disk's error, or damage that the second look found changed. Of the same
                # kind: OSError makes a PermissionError of its number.
                error = follower.unreadable or OSError(follower.doubt)
                raise OSError(error.errno, f"audit.log: {error.strerror or error}")
            if follower.log_id is None:
                raise NoLog("there is no log")
            up_to = max(follower.lsn, 0)
            return Reading(follower.log_id, up_to, dict(in_force), dict(replaced), tuple(changes))

        yield _read


def read(data: Path) -> Reading:
    """One reading of the audit in `data`; it raises what `following` and its call do."""
    with following(data) as reading:
        return reading()
