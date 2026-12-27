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
first (a definition, a drop), then the decisions it caused, as the store
delivers them: per check identity, its series' lifecycle edges
(PhaseEntry), then its alert's transitions (TransitionEntry).
"""

import math
from dataclasses import dataclass, field

from gregoreo.facts.domain.checks.base import Alert, AlertTransition, Cause, CheckClosing
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window, check_window, edge_of
from gregoreo.facts.domain.delivery import Delivered
from gregoreo.facts.domain.events import (
    CheckQuarantined,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    RetentionForced,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import SeriesId

# Raw data: what the audit leaves out. Everything else is in, by default.
#
# Why a list of what is out, not of what is in: a domain event added later
# (an escalation, an acknowledgement) is a fact an audit wants, and nobody
# should have to remember to opt it in. So the store hands the audit every
# event that is not here, and the audit's encoders (AUDITED, in
# facts/infrastructure/audit_log.py) must know it: a type with no encoder fails a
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
    `sample`: for a scraping leader change, the sample that caused it (its stored
    labels and value; the WAL event holds neither); for a recorded decision
    (SeriesPhaseChanged, AlertChanged), the sample that decided it.
    `timestamp`: for a recorded decision a sample caused, that sample's
    time, which the decision does not repeat (docs/adr/0049).
    `at`: for the closing of a version, the time of the definition that ended
    it, which the closing does not repeat. `context`: the LSNs the fact cites, a role each,
    as recorded (`Recorded.context`); only a definition's entry keeps them.

    A drop's SeriesPhaseChanged takes the dropped series' labels from
    `labels`, one element: the field an operator's drop already uses for
    labels, so the only new field is `timestamp`.
    """

    lsn: int
    event: DomainEvent | AlertTransition | CheckClosing
    labels: tuple[Labels, ...] = ()
    drop: SeriesDropped | None = field(default=None)
    sample: DecidingSample | None = field(default=None)
    timestamp: int | None = None
    at: int | None = None
    context: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class DropCause:
    """The drop that closed an alert: why, the operator's note ("" for a TTL), and
    the dropped series whose closing it was.

    `series`, its labels: a TTL drop's own entry is only a count and an ID
    range (TTLDropEntry), and the catalog forgets the series once it has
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
    for a definition's announcement: exactly one cause, as the record at `lsn`
    was one thing.
    """

    lsn: int
    check: str
    version: str
    group: Labels
    from_state: Alert.State
    to_state: Alert.State
    timestamp: int
    cause: Cause
    sample: DecidingSample | None
    drop: DropCause | None

    def __post_init__(self) -> None:
        # As AlertTransition checks itself: a decoder reading anything else
        # is reading bytes we didn't write.
        if {self.from_state, self.to_state} != {Alert.State.OK, Alert.State.FIRING}:
            raise ValueError("an alert goes from OK to FIRING or back")
        if (self.sample is not None) is not (self.cause is Cause.SAMPLE):
            raise ValueError("a sample is there exactly when a sample decided")
        if (self.drop is not None) is not (self.cause is Cause.SERIES_DROPPED):
            raise ValueError("a drop is there exactly when a drop decided")
        if self.drop is not None and self.to_state is not Alert.State.OK:
            raise ValueError("a dropped series closes an alert, it can't open one")
        if self.sample is not None and math.isnan(self.sample.value):
            raise ValueError("a NaN sample decides nothing")


@dataclass(frozen=True, slots=True)
class PhaseEntry:
    """One edge of a series' lifecycle (SeriesPhaseChanged), and what caused it:
    a sample (`sample`, its time `timestamp`) or a drop (`drop`, its `at`).

    `series` names the series by its labels, never its ID (the catalog
    forgets IDs once compacted). It is the sample's labels or the dropped
    series', so the body holds it once, in its cause, and the entry refuses
    any other `series`: a field the bytes can't carry apart would decode to
    another value than was encoded.

    Checked as SeriesPhaseChanged checks itself (the pair through the
    transition table, the window by edge), plus exactly one cause, as
    TransitionEntry: a decoder reading anything else is reading bytes we
    didn't write.
    """

    lsn: int
    check: str
    version: str
    series: Labels
    from_phase: SeriesPhase
    to_phase: SeriesPhase
    timestamp: int
    window: Window | None
    cause: Cause
    sample: DecidingSample | None
    drop: DropCause | None

    def __post_init__(self) -> None:
        # The decision's own rules (phases.py): the pair through the
        # transition table first, then the window rule.
        check_window(
            edge_of(self.from_phase, self.to_phase, self.cause), self.from_phase, self.window
        )
        # The table refuses CHECK_DEFINED, so the cause is a sample's or a drop's.
        if (self.sample is not None) is not (self.cause is Cause.SAMPLE):
            raise ValueError("a sample is there exactly when a sample decided")
        if (self.drop is not None) is not (self.cause is Cause.SERIES_DROPPED):
            raise ValueError("a drop is there exactly when a drop decided")
        # Neither gets here (the table and the checks above refuse it); were it
        # to, it would name no series and be refused all the same.
        cause = (
            self.sample.labels
            if self.sample is not None
            else self.drop.series
            if self.drop is not None
            else None
        )
        if self.series != cause:
            raise ValueError("the series is the one its cause names")
        if self.sample is not None and math.isnan(self.sample.value):
            raise ValueError("a NaN sample decides nothing")


@dataclass(frozen=True, slots=True)
class CheckRemovedEntry:
    """A version of a check ended, at `lsn`, and all its alerts closed.

    `at`, wall clock: when the fact behind it was written, the check's CheckRemoved or the
    CheckDefined that gave it another version (`CheckClosing`). Taken from that fact, never from the
    clock of whoever writes the entry, so an entry derived again after a crash is the same.
    """

    lsn: int
    check: str
    version: str
    at: int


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
class TTLDropEntry:
    """`count` series past the TTL were dropped, IDs `lowest` to `highest`.

    Compact on purpose (decided, docs/adr/0031): a TTL sweep after an outage can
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
class ScrapingLeaderEntry:
    """A scraping cluster's leader changed (docs/adr/0034): which cluster, from whom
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
    change: ScrapingLeaderChanged
    sample: DecidingSample


@dataclass(frozen=True, slots=True)
class ScrapersConfigEntry:
    """The scrapers' config changed, or was added or taken away (docs/adr/0034)."""

    lsn: int
    applied: ScrapersConfigApplied


@dataclass(frozen=True, slots=True)
class CheckQuarantinedEntry:
    """A check was quarantined (docs/adr/0038):
    its identity, the LSN it failed at, the sample it was applying, the error.

    Wraps the fact whole, as CheckDefinedEntry does, and not a copy of its fields:
    the fact already reads on its own (labels, never IDs), and a second shape
    would be a second thing to keep in step. Built from the fact alone, at
    its LSN, so the live write and recovery's catch-up give the same bytes.
    """

    lsn: int
    fact: CheckQuarantined


@dataclass(frozen=True, slots=True)
class DeliveryFailedEntry:
    """Delivery stopped working: the notification that was reported as failed."""

    lsn: int
    fact: DeliveryFailed


@dataclass(frozen=True, slots=True)
class DeliveryRestoredEntry:
    """Delivery works again: the problem `DeliveryFailedEntry` opened is closed."""

    lsn: int
    fact: DeliveryRestored


@dataclass(frozen=True, slots=True)
class CheckDefinedEntry:
    """A check was defined (docs/adr/0085): its identity and its whole definition.

    The audit is never deleted, so the rule behind each decision it holds can be
    read long after retention took the segment that defined it. `context`: the LSN of the
    definition it replaced, empty for a name's first (docs/adr/0087).
    """

    lsn: int
    defined: CheckDefined
    context: tuple[int, ...] = ()


type AuditEntry = (
    TransitionEntry
    | PhaseEntry
    | CheckRemovedEntry
    | OperatorDropEntry
    | TTLDropEntry
    | RetentionEntry
    | SegmentCompactedEntry
    | DeliveredEntry
    | ScrapingLeaderEntry
    | ScrapersConfigEntry
    | CheckQuarantinedEntry
    | DeliveryFailedEntry
    | DeliveryRestoredEntry
    | CheckDefinedEntry
)
