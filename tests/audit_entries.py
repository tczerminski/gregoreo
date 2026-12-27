"""Audit entries for tests: one builder per entry kind, with the values a test
doesn't care about fixed, and `CheckedView`, a ShardView that takes only what
a real audit can hold.

Shared by tests/test_shard_view.py (the fold) and tests/test_evidence.py (what
the fold's answers say as evidence): a shape built by hand passes the audit
scanner's ordering rule or the test that builds it fails at once.
"""

from collections.abc import Sequence
from typing import TypeGuard, override

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DropReason,
    ErrorValue,
    Labels,
    QuarantineCause,
    Receipt,
    ScrapingLeaderChanged,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveredEntry,
    DropCause,
    PhaseEntry,
    ScrapingLeaderEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_scanner import AuditScanner
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.query.domain.shard_view import Episode, ShardView
from tests.check_facts import AT, UP

WEB = Labels.of({"instance": "web-1"})
DB = Labels.of({"instance": "db-1"})
BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
DOWN = ErrorValue("RuntimeError", "receiver is down")


# Builders: one per entry kind, with the values a test doesn't care about fixed.


def rule(check: str = "cpu", threshold: float = 0.9) -> bytes:
    """The definition of `check` with this threshold."""
    return canonical(Check(check, {"__name__": check}, threshold))


def version_of(check: str = "cpu", threshold: float = 0.9) -> str:
    """The version `rule` has: a hash of its bytes, so no test can choose it."""
    return CheckDefined.of(rule(check, threshold), 0).version


# The versions of `cpu` in the order the tests define them.
V1, V2, V3 = version_of(), version_of(threshold=0.8), version_of(threshold=0.7)
CPU_V1, CPU_V2 = f"cpu@{V1}", f"cpu@{V2}"


def running(
    lsn: int, check: str = "cpu", threshold: float = 0.9, *, replaces: int | None = None
) -> CheckDefinedEntry:
    """`check` runs with this threshold from here on, in place of the definition at LSN
    `replaces` if there was one."""
    return defined(lsn, rule(check, threshold), 1_000 + lsn, replaces=replaces)


def defined(
    lsn: int, definition: bytes = UP, at: int = AT, *, replaces: int | None = None
) -> CheckDefinedEntry:
    """Only one that replaces another may have a closing at its LSN."""
    context = () if replaces is None else (replaces,)
    return CheckDefinedEntry(lsn, CheckDefined.of(definition, at), context)


def firing(
    lsn: int,
    check: str = "cpu",
    version: str | None = None,
    group: Labels = WEB,
    cause: Cause = Cause.SAMPLE,
) -> TransitionEntry:
    sample = DecidingSample(group, 0.97) if cause is Cause.SAMPLE else None
    return TransitionEntry(
        lsn,
        check,
        version or version_of(check),
        group,
        Alert.State.OK,
        Alert.State.FIRING,
        lsn * 10,
        cause,
        sample,
        None,
    )


def resolved(
    lsn: int,
    check: str = "cpu",
    version: str | None = None,
    group: Labels = WEB,
    cause: Cause = Cause.SAMPLE,
) -> TransitionEntry:
    sample = DecidingSample(group, 0.12) if cause is Cause.SAMPLE else None
    drop = DropCause(DropReason.OPERATOR, "gone", group) if cause is Cause.SERIES_DROPPED else None
    return TransitionEntry(
        lsn,
        check,
        version or version_of(check),
        group,
        Alert.State.FIRING,
        Alert.State.OK,
        lsn * 10,
        cause,
        sample,
        drop,
    )


def phase(
    lsn: int,
    check: str = "cpu",
    version: str | None = None,
    series: Labels = WEB,
    dropped: DropReason | None = None,
    note: str = "gone",
) -> PhaseEntry:
    """A series' lifecycle edge (PhaseEntry): a sample's OK -> FIRING with no wait,
    the sample's time and a window of that one sample; or, with `dropped`, the
    drop's closing of a FIRING series, with no window (`note` only for an
    operator's drop)."""
    ok, fired = SeriesPhase.OK, SeriesPhase.FIRING
    if dropped is None:
        sample = DecidingSample(series, 0.97)
        return PhaseEntry(
            lsn,
            check,
            version or version_of(check),
            series,
            ok,
            fired,
            lsn * 10,
            Window(lsn * 10, 1),
            Cause.SAMPLE,
            sample,
            None,
        )
    drop = DropCause(dropped, "" if dropped is DropReason.TTL else note, series)
    return PhaseEntry(
        lsn,
        check,
        version or version_of(check),
        series,
        fired,
        ok,
        1_000 + lsn,
        None,
        Cause.SERIES_DROPPED,
        None,
        drop,
    )


def removed(lsn: int, check: str = "cpu", version: str | None = None) -> CheckRemovedEntry:
    # At the time of a definition at its LSN (`running`, above).
    return CheckRemovedEntry(lsn, check, version or version_of(check), 1_000 + lsn)


def delivery(
    lsn: int,
    check: str = "cpu",
    version: str | None = None,
    group: Labels | None = WEB,
    to: tuple[str, ...] = ("alice",),
    state: Alert.State = Alert.State.FIRING,
    reference: str = "",
) -> Delivery:
    receipts = tuple(Receipt(one, "slack", "#ops", reference) for one in to)
    name = NotificationName(check, version or version_of(check), group, lsn)
    return Delivery(name, state, 5_000 + lsn, receipts)


def delivered(lsn: int, *deliveries: Delivery) -> DeliveredEntry:
    return DeliveredEntry(lsn, Delivered(deliveries))


def quarantined(
    lsn: int, identity: str = CPU_V1, failed_lsn: int | None = None, *, sampled: bool = True
) -> CheckQuarantinedEntry:
    """A quarantine; `sampled=False` for a check that raised on no sample (on a
    definition's announcement), whose fact carries no failing sample."""
    failed = lsn - 1 if failed_lsn is None else failed_lsn
    cause = QuarantineCause(WEB, 70, 0.5, failed) if sampled else None
    return CheckQuarantinedEntry(lsn, CheckQuarantined(identity, failed, cause, BOOM, 2_000 + lsn))


def leader(lsn: int, new: str = "b", previous: str | None = "a") -> ScrapingLeaderEntry:
    change = ScrapingLeaderChanged("eu", previous, new, lsn * 10)
    return ScrapingLeaderEntry(
        lsn, change, DecidingSample(Labels.of({"gregoreo_cluster": "eu"}), 1.0)
    )


class CheckedView(ShardView):
    """A ShardView fed only what a real audit can hold: every entry goes through
    AuditScanner's own ordering rule first (SOURCE_LSN never goes down, at one
    LSN at most one fact, then only the decisions it caused, closings before
    announcements, by identity, then group), and one SOURCE_LSN never spans two
    writes (AuditLog.append: no two writes share one). So a shape the store
    can't write fails the test that builds it, at once.

    Each entry reaches the rule through the scanner's public path, `feed`, as
    one write of its own, encoded by the audit's own codec: the rule is what
    this guards, and the round trip through the codec costs nothing a test
    here asserts on (tests/test_audit_log.py covers the codec).
    """

    def __init__(self) -> None:
        super().__init__()
        self._scanner = AuditScanner()
        self._write_of: dict[int, int] = {}
        self._last: AuditEntry | None = None

    @override
    def apply(self, entry: AuditEntry, offset: int) -> None:
        if _unphased(entry, self._last):
            # The store writes a sample's alert transition right after its
            # series' phase entry, and the scanner refuses one without it.
            # The fixtures are about alerts, so the rule is given the phase
            # entry a fixture leaves out: the series crossing FIRING with no
            # wait, which the transition says happened. The view is not given
            # it: what the view makes of phase entries has tests of its own.
            self._order(_phase_of(entry))
        self._order(entry)
        self._last = entry
        assert offset >= self.offset, "writes come in file order"
        assert self._write_of.setdefault(entry.lsn, offset) == offset, (
            f"SOURCE_LSN {entry.lsn} split over two writes"
        )
        super().apply(entry, offset)

    def _order(self, entry: AuditEntry) -> None:
        for payload in write_records([entry]):
            self._scanner.feed(entry.lsn, RecordType.AUDIT, payload)


def _unphased(entry: AuditEntry, last: AuditEntry | None) -> TypeGuard[TransitionEntry]:
    return (
        isinstance(entry, TransitionEntry)
        and entry.cause is Cause.SAMPLE
        and not (isinstance(last, PhaseEntry) and last.lsn == entry.lsn)
    )


def _phase_of(transition: TransitionEntry) -> PhaseEntry:
    assert transition.sample is not None
    edge = {
        (Alert.State.OK, Alert.State.FIRING): (SeriesPhase.OK, SeriesPhase.FIRING),
        (Alert.State.FIRING, Alert.State.OK): (SeriesPhase.FIRING, SeriesPhase.OK),
    }[(transition.from_state, transition.to_state)]
    return PhaseEntry(
        transition.lsn,
        transition.check,
        transition.version,
        transition.sample.labels,
        *edge,
        transition.timestamp,
        Window(transition.timestamp, 1),
        Cause.SAMPLE,
        transition.sample,
        None,
    )


def writes(entries: Sequence[AuditEntry], first: int = 100) -> list[tuple[int, AuditEntry]]:
    """Each entry with the offset of its write: one write per SOURCE_LSN, as the
    store writes one per store write and never splits an LSN. Offsets count up
    from `first`; their values only need to be distinct and increasing."""
    placed: list[tuple[int, AuditEntry]] = []
    offset = first - 1
    for entry in entries:
        if not placed or placed[-1][1].lsn != entry.lsn:
            offset += 1
        placed.append((offset, entry))
    return placed


def name_of(told: AuditedNotification) -> NotificationName:
    """The name of the notification an audit entry is; a removal's has no group."""
    group = told.group if isinstance(told, TransitionEntry) else None
    return NotificationName(told.check, told.version, group, told.lsn)


def decided_in(episode: Episode) -> set[NotificationName]:
    """The names of the notifications that tell of `episode`: its transitions, and the
    removals that closed it or a version of its check in it."""
    kinds = TransitionEntry | CheckRemovedEntry
    return {name_of(entry) for entry in episode.facts if isinstance(entry, kinds)}


def owed_episodes(view: ShardView, check: str) -> set[tuple[str, int]]:
    """`check`'s episodes with a decision owed: (group key, opening LSN), as two groups'
    episodes may open at one LSN."""
    return {
        (episode.group_key, episode.opening_lsn)
        for episode in view.episodes(check)
        if view.owed_decisions(episode)
    }


def fold(*entries: AuditEntry) -> ShardView:
    view = CheckedView()
    for offset, entry in writes(entries):
        view.apply(entry, offset)
    return view
