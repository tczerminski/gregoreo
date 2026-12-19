"""What `deliver` owes: the notifications of the audit after the last one handed out.

An audit position (`AuditPosition`) is a pair: the audit LSN of the write an
entry came in (the audit's LSN is its byte offset, `AuditFollower.last_offsets`)
and the entry's index within that write. It is stable because `audit.log`
is only appended to and a write is handed out only once it is whole, so the
same entry has the same position at every read, in every process.

Why a pair and not the entry's own LSN: one write holds the entries of
several LSNs, and one LSN several entries (a sample's transitions in several
checks), so neither alone names one entry. Why not the offset alone: a
write's entries share it. Compared as pairs, a later entry of the very
write the last notification was in is still owed.
"""

from collections.abc import Sequence

from gregoreo.facts.domain.audit import AuditEntry, CheckRemovedEntry, TransitionEntry

type AuditPosition = tuple[int, int]
type AuditedNotification = TransitionEntry | CheckRemovedEntry


def owed(
    entries: Sequence[tuple[AuditPosition, AuditEntry]], after: AuditPosition | None
) -> list[tuple[AuditPosition, AuditedNotification]]:
    """The alert transitions and check removals of `entries` strictly after
    `after` (None: all of them), in order.

    A module-level function, not a method: the application calls it across
    the layer boundary, and it is tested alone.
    """
    return [
        (position, entry)
        for position, entry in entries
        if isinstance(entry, TransitionEntry | CheckRemovedEntry)
        and (after is None or position > after)
    ]
