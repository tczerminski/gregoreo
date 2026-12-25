"""`FollowedAudit`: the `AuditSource` port over facts' `AuditFollower`.

The follower reads `audit.log` read-only, beside the `ingest` that writes
it, and hands out whole writes only (gregoreo/facts/infrastructure/audit_follower.py).
This adapter adds each entry's audit position: the offset of its write
(`last_offsets`) and its index within that write.
"""

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.infrastructure.audit_follower import AuditFollower


class FollowedAudit:
    """An `AuditSource` that follows the audit through `follower`."""

    def __init__(self, follower: AuditFollower) -> None:
        self._follower = follower

    @property
    def problem(self) -> str | None:
        return self._follower.problem

    def poll(self) -> list[tuple[AuditPosition, AuditEntry]]:
        entries = self._follower.poll()
        # The index within a write is counted here as `ShardView.apply` counts
        # it (gregoreo/query/domain/shard_view.py): both read `last_offsets`,
        # and the entries of one write share its offset. Three lines in each,
        # so no shared helper: a helper would be a module both processes
        # import, for a count the facts' language does not name.
        paired, previous, index = [], None, 0
        for offset, entry in zip(self._follower.last_offsets, entries, strict=True):
            index = index + 1 if offset == previous else 0
            paired.append(((offset, index), entry))
            previous = offset
        return paired
