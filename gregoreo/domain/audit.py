"""The audit log's entries: every domain fact but raw data, readable on their own
(docs/adr/0031).

The WAL ages out with retention, and with it every record of what was
decided, dropped, configured and delivered. The audit keeps those, and
only those: a sample or a series' definition is raw data, which retention
is there to forget. Every entry reads without the log: series are named by
their labels, never by bare IDs, which mean nothing once the catalog has
been compacted (docs/adr/0030).

`lsn` in every entry is its SOURCE_LSN: the LSN of the WAL record, or of
the decision, it came from. Entries of one LSN come in one order: the fact
first (a config, a drop), then the decisions it caused, as the store
delivers them.
"""

import math
from dataclasses import dataclass, field

from gregoreo.domain.checks.base import AlertTransition, Cause, CheckRemoved, CheckState
from gregoreo.domain.delivery import Delivered
from gregoreo.domain.events import (
    CheckQuarantined,
    ConfigApplied,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    HaConfigApplied,
    HaLeaderChanged,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.domain.labels import Labels
from gregoreo.domain.series import SeriesId

# Raw data: what the audit leaves out. Everything else is in, by default.
#
# Why a list of what is out, not of what is in: a domain event added later
# (an escalation, an acknowledgement) is a fact an audit wants, and nobody
# should have to remember to opt it in. So the store hands the audit every
# event that is not here, and the audit's encoders (AUDITED, in
# infrastructure/audit_log.py) must know it: a type with no encoder fails a
# test (tests/test_audit_log.py) and, if it got that far, the write, rather
# than being skipped. Options were an opt-in list (a new event forgotten is
# silently missing from the one record meant to keep everything) or this.
DATA_EVENTS: frozenset[type] = frozenset({SampleAppended, SeriesDefined})


@dataclass(frozen=True, slots=True)
class DecidingSample:
    """The sample that decided a transition: its series' labels and its value.
    Its time is the transition's `timestamp`."""

    labels: Labels
    value: float


@dataclass(frozen=True, slots=True)
class Audited:
    """What the store hands the audit: a fact or a decision, at its SOURCE_LSN, with
    what the event alone doesn't say.

    `labels`: for an operator's drop, each dropped series' labels, in the
    order of its `series_ids`; the registry forgets them at the drop, so
    the store takes them just before. `drop`: for a decision caused by a
    drop, that drop, for its reason and note (the decision names neither).
    `sample`: for an HA leader change, the sample that caused it (its stored
    labels and value; the WAL event holds neither).
    """

    lsn: int
    event: DomainEvent | AlertTransition | CheckRemoved
    labels: tuple[Labels, ...] = ()
    drop: SeriesDropped | None = field(default=None)
    sample: DecidingSample | None = field(default=None)


@dataclass(frozen=True, slots=True)
class DropCause:
    """The drop that closed an alert: why, the operator's note ("" for a TTL), and
    the dropped series whose closing it was.

    `series`, its labels: a TTL drop's own entry is only a count and an ID
    range (TtlDropEntry), and the catalog forgets the series once it has
    been compacted, so without them a closing would name no series at all.
    """

    reason: DropReason
    note: str
    series: Labels

    def __post_init__(self) -> None:
        if self.reason is DropReason.TTL and self.note:
            raise ValueError("a TTL drop has no note")


@dataclass(frozen=True, slots=True)
class TransitionEntry:
    """An alert's decision (AlertTransition), and what decided it.

    `sample` for a sample's decision, `drop` for a drop's closing, neither
    for a config's announcement: exactly one cause, as the record at `lsn`
    was one thing.
    """

    lsn: int
    check: str
    version: str
    group: Labels
    from_state: CheckState
    to_state: CheckState
    timestamp: int
    cause: Cause
    sample: DecidingSample | None
    drop: DropCause | None

    def __post_init__(self) -> None:
        # As AlertTransition checks itself: a decoder reading anything else
        # is reading bytes we didn't write.
        if {self.from_state, self.to_state} != {CheckState.OK, CheckState.FIRING}:
            raise ValueError("an alert goes from OK to FIRING or back")
        if (self.sample is not None) is not (self.cause is Cause.SAMPLE):
            raise ValueError("a sample is there exactly when a sample decided")
        if (self.drop is not None) is not (self.cause is Cause.SERIES_DROPPED):
            raise ValueError("a drop is there exactly when a drop decided")
        if self.drop is not None and self.to_state is not CheckState.OK:
            raise ValueError("a dropped series closes an alert, it can't open one")
        if self.sample is not None and math.isnan(self.sample.value):
            raise ValueError("a NaN sample decides nothing")


@dataclass(frozen=True, slots=True)
class CheckRemovedEntry:
    """A removed check's closing of all its alerts (CheckRemoved), at its config's LSN."""

    lsn: int
    check: str
    version: str


@dataclass(frozen=True, slots=True)
class ConfigEntry:
    lsn: int
    config: ConfigApplied


@dataclass(frozen=True, slots=True)
class OperatorDropEntry:
    """An operator dropped these series (their labels, in ID order), saying `note`."""

    lsn: int
    at: int
    note: str
    labels: tuple[Labels, ...]

    def __post_init__(self) -> None:
        if not self.labels:
            raise ValueError("a drop names at least one series")


@dataclass(frozen=True, slots=True)
class TtlDropEntry:
    """`count` series past the TTL were dropped, IDs `lowest` to `highest`.

    Compact on purpose (the user's call): a TTL sweep after an outage can
    drop thousands of series nobody named, and their labels would make the
    audit as big as the catalog it outlives. The IDs say which sweep and how
    many; who they were is in the catalog while it keeps them.
    """

    lsn: int
    at: int
    count: int
    lowest: SeriesId
    highest: SeriesId

    def __post_init__(self) -> None:
        # The range holds exactly what a SeriesDropped can: at least one
        # series, unique IDs, so never more than the range is wide.
        if not 1 <= self.count <= self.highest - self.lowest + 1:
            raise ValueError("not a count of series in that range")
        if (self.count == 1) is not (self.lowest == self.highest):
            raise ValueError("one series is a range of one ID, and two are not")


@dataclass(frozen=True, slots=True)
class RetentionEntry:
    lsn: int
    forced: RetentionForced


@dataclass(frozen=True, slots=True)
class SegmentCompactedEntry:
    lsn: int
    compacted: SegmentCompacted


@dataclass(frozen=True, slots=True)
class DeliveredEntry:
    lsn: int
    delivered: Delivered


@dataclass(frozen=True, slots=True)
class HaLeaderEntry:
    """An HA cluster's leader changed (docs/adr/0034): which cluster, from whom
    to whom, at which sample time. Reads on its own: "replica a went silent,
    b took over at 03:12" is the answer to why an alert resolved then.

    `sample` is its cause (docs/adr/0031): the sample that brought the change
    about, with its labels as stored (the cluster label kept, the replica
    label removed, docs/adr/0035) and its value. Its time is `change.at`, its
    replica `change.leader`.

    NaN is allowed in the value, unlike a transition's sample: a transition
    is never decided by a NaN, but a staleness marker that reaches the log
    can elect a leader, and the audit must record the election it caused.
    Options were refusing NaN (an audit that can't hold a real election) or
    this.
    """

    lsn: int
    change: HaLeaderChanged
    sample: DecidingSample


@dataclass(frozen=True, slots=True)
class HaConfigEntry:
    """The HA policy changed, or HA was turned on or off (docs/adr/0034)."""

    lsn: int
    applied: HaConfigApplied


@dataclass(frozen=True, slots=True)
class CheckQuarantinedEntry:
    """A check was quarantined (docs/superpowers/specs/2026-12-11-problems-as-facts-design.md):
    its identity, the LSN it failed at, the sample it was applying, the error.

    Wraps the fact whole, as ConfigEntry does, and not a copy of its fields:
    the fact already reads on its own (labels, never IDs), and a second shape
    would be a second thing to keep in step. Built from the fact alone, at
    its LSN, so the live write and recovery's catch-up give the same bytes.
    """

    lsn: int
    fact: CheckQuarantined


@dataclass(frozen=True, slots=True)
class DeliveryFailingEntry:
    """Delivery got stuck behind a notification the notifier raised on."""

    lsn: int
    fact: DeliveryFailing


@dataclass(frozen=True, slots=True)
class DeliveryRestoredEntry:
    """Delivery works again: the problem `DeliveryFailingEntry` opened is closed."""

    lsn: int
    fact: DeliveryRestored


type AuditEntry = (
    TransitionEntry
    | CheckRemovedEntry
    | ConfigEntry
    | OperatorDropEntry
    | TtlDropEntry
    | RetentionEntry
    | SegmentCompactedEntry
    | DeliveredEntry
    | HaLeaderEntry
    | HaConfigEntry
    | CheckQuarantinedEntry
    | DeliveryFailingEntry
    | DeliveryRestoredEntry
)
