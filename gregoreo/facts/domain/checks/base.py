from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.kinds import Cause
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.projection import Projection
from gregoreo.facts.domain.series import SeriesId

if TYPE_CHECKING:
    # Only for DecidingProjection.scratchpad's annotation, evaluated lazily (PEP
    # 649): scratchpad.py imports series_state.py, which imports this module, so
    # a runtime import here would be a cycle.
    from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad

__all__ = [
    # Cause is defined in kinds.py and listed here too: it is the type of a
    # Notification's `cause`, and the readers of a notification take both
    # from this module.
    "CODE_STATE",
    "STATE_CODE",
    "Alert",
    "AlertTransition",
    "Cause",
    "CheckClosing",
    "DecidingProjection",
    "MalformedState",
    "Notification",
]


class MalformedState(ValueError):
    """Bytes that are not a check state or a check's snapshot as we write them.

    The domain's own error, as it can't import the infrastructure's
    WALCorrupted; whoever reads a snapshot from a medium turns it into one.
    """


@dataclass(frozen=True, slots=True)
class AlertTransition:
    """A check's alert for one group changed state, because of the record at `lsn`.

    docs/adr/0028. A check is one alert, or one per `group` with
    `independent_by`: the series' labels restricted to those names (a
    missing label is ""; no names, the empty group). The alert is FIRING
    while at least one series of the group is, so its states are OK and
    FIRING only; a PENDING series opens nothing.

    Delivery is at least once: after a crash or a failed notify the same
    decision can arrive again. (check, version, group, lsn) identifies it,
    so consumers deduplicate by that.

    `series_id`, `labels` and `value` are the sample that changed the
    alert, as context: which series fired it or resolved it. `value` is
    None when no sample decided: a definition did (a new identity announcing
    what is firing where its warm-up ended), or a drop did (the group's
    last firing series was dropped, docs/adr/0030); `series_id` and
    `labels` are then a series of the group in that state, or the one
    dropped. Why None, not NaN as before: NaN != NaN, so such a decision
    never compared equal to itself, and a value that means "none" should
    say so in its type.

    `version` says which definition of the check decided (see
    Check.version): the same name can mean different rules over time.

    `cause` says what the record at `lsn` was. Why a field, not inferred
    from `value is None`: that also covers a definition's announcements and drops,
    which a receiver and an audit must tell apart. Options were an inferred
    property (two causes share one signal, and the next cause would too) or
    this. `value` and `cause` agree, checked below: a sample's decision has a
    value, the others have none. A drop only ever closes (a dropped series
    can't fire).
    """

    check: str
    version: str
    group: Labels
    from_state: Alert.State
    to_state: Alert.State
    lsn: int
    timestamp: int
    series_id: SeriesId
    labels: Labels
    value: float | None
    cause: Cause

    def __post_init__(self) -> None:
        # Checked, not trusted: a decoder reading anything else is reading
        # bytes we didn't write (the snapshot codec turns this into WALCorrupted).
        if {self.from_state, self.to_state} != {Alert.State.OK, Alert.State.FIRING}:
            raise ValueError("an alert goes from OK to FIRING or back")
        if (self.value is None) is (self.cause is Cause.SAMPLE):
            raise ValueError("a value is there exactly when a sample decided")
        if self.cause is Cause.SERIES_DROPPED and self.to_state is not Alert.State.OK:
            raise ValueError("a dropped series closes an alert, it can't open one")


@dataclass(frozen=True, slots=True)
class Alert:
    """Where one group's alert is now, and a series of the group that shows it.

    What a new identity announces when it is applied (docs/adr/0026): warm-up
    discards its decisions, so only its state says where it is. `series_id`
    and `labels`: the lowest-numbered series of the group in `state` (FIRING),
    or of the group (OK); the same on every recovery path, as the series'
    states are.
    """

    class State(Enum):
        """Where an alert stands: ok or firing, nothing else.

        One three-valued type (ok, pending, firing) used to carry two
        concepts: this one, which is never pending (docs/adr/0028: an alert
        fires while a series of its group does, and a pending series opens
        nothing), and a series' outward state, which was only ever compared
        with firing. Split (docs/adr/0066): pending is a series' phase
        (SeriesPhase), never an alert's state, so an alert can't be stored
        or decided pending. Nested here because it is this class's state.
        """

        OK = "ok"
        FIRING = "firing"

    group: Labels
    state: Alert.State
    series_id: SeriesId
    labels: Labels


# Explicit codes, not the enum's order or values: renaming or reordering a
# state in code must not change what a stored snapshot, WAL record or audit
# entry means. The codes are those written before the split (ok 0, firing
# 2); 1 was pending and has no state now, so each decoder refuses a stored
# 1 through its unknown-code branch, as any code it does not know.
STATE_CODE: Mapping[Alert.State, int] = {Alert.State.OK: 0, Alert.State.FIRING: 2}
CODE_STATE: Mapping[int, Alert.State] = {code: state for state, code in STATE_CODE.items()}


@dataclass(frozen=True, slots=True)
class CheckClosing:
    """Close every alert of `check@version`: it runs no more (docs/adr/0026).

    Named for what it tells, not for a removal: a redefined check raises one for
    its old version too, and nothing is removed there.

    One per identity that ended, at the LSN of the fact that ended it (its check's
    CheckRemoved, or the CheckDefined of another version), naming no group, no
    series and no causing sample. A receiver closes whatever
    it holds open for the identity and ignores it if it holds nothing: a
    resolve without a trigger is to be tolerated, like a duplicate under
    at least once. (check, version, lsn) identifies it.

    Why a type of its own, not an AlertTransition with no group: options
    were (a) AlertTransition with `group=None` (and no series, no
    from-state, no timestamp, no value), which every consumer that reads an
    alert's group would have to remember can be None, and would get wrong
    silently; (b) this, which a receiver has to handle on purpose, and
    whose meaning, "all of them", can't be mistaken for one alert's resolve.
    Why per check, not per group: the check is gone with its matcher, so
    the store can't know every alert it had open (a FIRING notified just
    before a crash may have no durable Delivered). One closing for all of
    them depends only on the log's facts, never on which checks
    happen to be configured today.
    """

    check: str
    version: str
    lsn: int


# What a receiver is to be told: a check's decision about one alert,
# or a check closing.
type Notification = AlertTransition | CheckClosing


@runtime_checkable
class DecidingProjection(Projection, Protocol):
    """A projection that decides. Decisions wait in an outbox until drained.

    `apply` stays pure: it only records decisions. Whoever drains decides
    what to do with them, which is how a replay can rebuild every decision
    without notifying anyone again.
    """

    name: str  # identifies the check in its decisions, so unique within a store

    @property
    def version(self) -> str: ...

    @property
    def identity(self) -> str: ...

    def drain(self) -> list[AlertTransition]: ...

    def decided(self) -> list[Decision]:
        """The decisions as the log records them, since the last call (the store's
        to take after each record it applies: a second outbox, see Check)."""
        ...

    def scratchpad(self) -> CheckScratchpad:
        """A batch's decisions before its samples are durable, the check left as
        it was: `define`, `decide`, `undo` (see CheckScratchpad)."""
        ...

    def alerts(self) -> list[Alert]:
        """Every alert (group) the check has a series in, and its state now, by group."""
        ...
