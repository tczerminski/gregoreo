"""What each process says is owed over one log, for the tests that hold them to each other.

`ingest` keeps it (`store.owed`). A reader folds it from the audit, which is read here as
`query` and `deliver` read it: through `AuditFollower`, from the medium's files alone.
"""

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain.audit import AuditEntry, CheckRemovedEntry, TransitionEntry
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import Owed, audited
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import name_of
from tests.deliver_fakes import MemorySink


def in_store(store: TimeSeriesStore) -> list[NotificationName]:
    return [NotificationName.of(notification) for notification in store.owed]


def entries_of(medium: Medium) -> list[AuditEntry]:
    """The audit on `medium`, whole."""
    follower = AuditFollower(medium)
    entries = follower.poll()
    assert follower.problem is None
    return entries


def in_audit(medium: Medium) -> list[NotificationName]:
    owed = Owed[None]()
    for entry in entries_of(medium):
        audited(owed, entry, lambda _: None)
    return [name for name, _ in owed]


def decided_in_audit(medium: Medium) -> list[NotificationName]:
    """Every notification the audit ever had, owed or not."""
    kinds = TransitionEntry | CheckRemovedEntry
    return [name_of(entry) for entry in entries_of(medium) if isinstance(entry, kinds)]


def view_of(medium: Medium) -> ShardView:
    """`query`'s view of the audit."""
    view, follower = ShardView(), AuditFollower(medium)
    entries = follower.poll()
    for entry, offset in zip(entries, follower.last_offsets, strict=True):
        view.apply(entry, offset)
    return view


def handed_on(medium: Medium, sink: MemorySink | None = None) -> list[NotificationName]:
    """What a `deliver` that starts now hands to `sink`, by default an empty one."""
    sink = sink or MemorySink()
    held = len(sink.lines)
    Deliverer(FollowedAudit(AuditFollower(medium)), sink).poll()
    return [name_of(told) for _, told in sink.lines[held:]]
