"""`FollowedAudit`: the `AuditSource` port over facts' `AuditFollower`.

The follower reads `audit.log` read-only, beside the `ingest` that writes
it, and hands out whole writes only (gregoreo/facts/infrastructure/audit_follower.py).
This adapter adds each entry's audit position: the offset of its write
(`last_offsets`) and its index within that write.
"""

from collections.abc import Iterator

from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.infrastructure.audit_follower import AuditFollower

# The most writes of the audit held at once.
#
# The first poll reads all of it, and it is never deleted. One write can hold the deliveries
# of a whole portion. For 200,000 of them (57 MiB) Python traced 518 MiB with the audit read
# whole, 260 MiB in pieces of `query`'s 1,000 writes and 26 MiB in pieces of 100, in the same
# time. Options were those (this: 100). Cost: for each piece the file is opened, and two records
# of it are read again.
PIECE = 100


class FollowedAudit:
    """An `AuditSource` that follows the audit through `follower`."""

    def __init__(self, follower: AuditFollower) -> None:
        self._follower = follower

    @property
    def problem(self) -> str | None:
        return self._follower.problem

    @property
    def doubt(self) -> str | None:
        return self._follower.doubt

    def poll(self) -> Iterator[tuple[AuditPosition, AuditEntry]]:
        # The index within a write is counted here as `ShardView.apply` counts
        # it (gregoreo/query/domain/shard_view.py): both read `last_offsets`,
        # and the entries of one write share its offset. Three lines in each,
        # so no shared helper: a helper would be a module both processes
        # import, for a count the facts' language does not name.
        while True:
            entries = self._follower.poll(PIECE)
            previous, index = None, 0  # a piece never ends inside a write
            for offset, entry in zip(self._follower.last_offsets, entries, strict=True):
                index = index + 1 if offset == previous else 0
                yield (offset, index), entry
                previous = offset
            if not self._follower.behind:
                return
