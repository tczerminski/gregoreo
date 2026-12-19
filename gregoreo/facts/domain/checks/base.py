import hashlib
import json
import math
import struct
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from gregoreo.facts.domain.checks.batch import CheckBatch
from gregoreo.facts.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.facts.domain.checks.kinds import CAUSE_CODE, CODE_CAUSE, Cause
from gregoreo.facts.domain.events import (
    DomainEvent,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.projection import Projection
from gregoreo.facts.domain.series import Sample, SeriesId

if TYPE_CHECKING:
    # Only for the bound of SeriesCheck's type parameter, which is evaluated
    # lazily (PEP 695): check.py subclasses SeriesCheck, so a runtime
    # import here would be a cycle.
    from gregoreo.facts.domain.checks.check import SeriesState

__all__ = [
    # CAUSE_CODE, CODE_CAUSE, Cause and AlertChanged are defined in kinds.py
    # and decisions.py, re-exported here: every module that imported them
    # from base keeps working.
    "CAUSE_CODE",
    "CODE_CAUSE",
    "CODE_STATE",
    "STATE_CODE",
    "Alert",
    "AlertChanged",
    "AlertTransition",
    "Cause",
    "CheckRemoved",
    "DecidingProjection",
    "MalformedState",
    "Notification",
    "SeriesCheck",
    "finite_threshold",
]


class MalformedState(ValueError):
    """Bytes that are not a check state or a check's snapshot as we write them.

    The domain's own error, as it can't import the infrastructure's
    WALCorrupted; whoever reads a snapshot from a medium turns it into one.
    """


def finite_threshold(threshold: float) -> float:
    """`threshold` itself; ValueError for NaN or an infinity.

    Every comparison with NaN is false, so a NaN threshold never fires, and
    an infinite one never (inf) or on every sample (-inf): a check that
    can't mean what it says. Config refuses them already (json.loads reads
    NaN and Infinity); checked here too, as a check built in code is no
    less configured. Options were each check type checking on its own (two
    copies of one rule), the config loader alone (a check built in code
    goes around it), or this helper the types share.
    """
    if not math.isfinite(threshold):
        raise ValueError(f"threshold must be a finite number, not {threshold}")
    return threshold


# A series' state inside a check snapshot: SERIES_ID|LENGTH, then LENGTH
# bytes the check type encoded. Preceded by a u32 count.
_COUNT = struct.Struct("<I")
_SERIES_STATE = struct.Struct("<QI")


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
    None when no sample decided: the config did (a new identity announcing
    what is firing where its warm-up ended), or a drop did (the group's
    last firing series was dropped, docs/adr/0030); `series_id` and
    `labels` are then a series of the group in that state, or the one
    dropped. Why None, not NaN as before: NaN != NaN, so such a decision
    never compared equal to itself, and a value that means "none" should
    say so in its type.

    `version` says which definition of the check decided (see
    SeriesCheck.version): the same name can mean different rules over time.

    `cause` says what the record at `lsn` was. Why a field, not inferred
    from `value is None`: that also covers config announcements and drops,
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
class CheckRemoved:
    """A check left the config: close every alert of `check@version` (docs/adr/0026).

    One per removed identity, at the LSN of the ConfigApplied that removed
    it (or that found it open but not configured), naming no group, no
    series and no causing sample. A receiver closes whatever
    it holds open for the identity and ignores it if it holds nothing: a
    resolve without a trigger is to be tolerated, like a duplicate under
    at least once. (check, version, lsn) identifies it.

    Why a type of its own, not an AlertTransition with no group: options
    were (a) AlertTransition with `group=None` (and no series, no
    from-state, no timestamp, no value), which every consumer that reads an
    alert's group would have to remember can be None, and would get wrong
    silently; (b) this, which a notifier has to handle on purpose, and
    whose meaning, "all of them", can't be mistaken for one alert's resolve.
    Why per check, not per group: the check is gone with its matcher, so
    the store can't know every alert it had open (a FIRING notified just
    before a crash may have no durable Delivered). One closing for all of
    them depends only on the log's identity sets, never on which checks
    happen to be configured today.
    """

    check: str
    version: str
    lsn: int


# What the store hands its notifier: a check's decision about one alert,
# or the closing of a removed check.
type Notification = AlertTransition | CheckRemoved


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
        to take after each record it applies: a second outbox, see SeriesCheck)."""
        ...

    def batch(self) -> CheckBatch[Any]:
        """A batch's decisions before its samples are durable, the check left as
        it was: `define`, `decide`, `undo` (see CheckBatch)."""
        ...

    def alerts(self) -> list[Alert]:
        """Every alert (group) the check has a series in, and its state now, by group."""
        ...


class SeriesCheck[S: SeriesState](ABC):
    """A check that judges every matching series on its own, and alerts per group.

    Takes care of everything a check type has in common: which series it
    tracks, per-series state, the alerts built from them, and the outbox. A
    check type only says what a series starts as (`initial`) and how one
    sample moves it (`evaluate`).

    Two levels (gregoreo/facts/docs/checks.md, docs/adr/0028). Evaluation is per series:
    state, the for/resolve clocks and warm-up are facts about one series'
    history; a state shared by the series would add up samples of different
    series into a duration no series held. The alert is per group of
    `independent_by` values (by default one per check): FIRING when its
    first series fires, OK when its last firing series stops. Series joining
    or leaving a firing alert decide nothing.

    Why alerts here, in the write path, and not grouped at send time as
    Alertmanager does: options were (a) per-series decisions as the logged
    facts and a grouping step before the notifier, which would leave the
    alert, the thing receivers act on, a derived view with no LSN, decided
    again differently by whoever groups with other timing; (b) this: the
    check decides the alert, so every alert decision has the LSN of the
    sample that caused it, is replayed exactly, and deduplicates by key.
    The price: grouping is part of a check's definition (a new
    `independent_by` is a new identity), not a routing setting.
    """

    def __init__(
        self, name: str, matcher: Mapping[str, str], independent_by: Sequence[str] = ()
    ) -> None:
        if isinstance(independent_by, str):
            # A str is a Sequence[str] of letters: "cluster" would group by
            # labels c, l, u, ... and quietly mean something else.
            raise ValueError("independent_by must be a list of label names")
        # Checked as objects: a config is JSON, and anything may stand where a
        # label name should.
        given: tuple[object, ...] = tuple(independent_by)
        if not all(isinstance(n, str) and n for n in given):
            raise ValueError("independent_by must list non-empty label names")
        names = tuple(n for n in given if isinstance(n, str))  # all of them: checked above
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"independent_by lists a label twice: {', '.join(duplicates)}")
        self.name = name
        self._matcher = frozenset(matcher.items())
        # Sorted: the order labels are listed in doesn't change the grouping,
        # so it mustn't change the version either.
        self._independent_by = tuple(sorted(names))
        self._labels: dict[SeriesId, Labels] = {}
        self._states: dict[SeriesId, S] = {}
        self._groups: dict[SeriesId, Labels] = {}
        # Group -> how many of its series are FIRING; the alert is FIRING
        # while that is above 0. Derived from the series' states, so a
        # snapshot needs no section for it: restore() counts again. Options
        # were storing each alert's state (a second copy that must agree
        # with the series', in every snapshot) or this.
        self._firing: dict[Labels, int] = {}
        self._outbox: list[AlertTransition] = []
        # The decisions as the log records them, drained by `decided()`. A
        # second outbox, not the first one widened: `drain()` feeds the
        # notifier and its callers expect transitions only; the two are
        # taken by different consumers at different times.
        self._decided: list[Decision] = []

    @property
    def independent_by(self) -> tuple[str, ...]:
        return self._independent_by

    def _grouping(self) -> dict[str, object]:
        """`independent_by` for `definition()`: only when set, so a check without
        it keeps the version (the identity) it had before grouping existed."""
        return {"independent_by": list(self._independent_by)} if self._independent_by else {}

    def group(self, labels: Labels) -> Labels:
        """The alert a series with these labels belongs to: its `independent_by`
        labels, a missing one as "" (Prometheus treats both alike)."""
        values = dict(labels.pairs)
        return Labels(tuple((name, values.get(name, "")) for name in self._independent_by))

    @abstractmethod
    def definition(self) -> dict[str, object]:
        """Every parameter that changes what the check decides, JSON-ready.

        `{"type", "name", "matcher", ...}`. Whatever is left out here is a
        parameter that can change without the version changing, so a check
        type lists all of them.
        """

    _version: str | None = None  # SeriesCheck.version's, set at the first read

    @property
    def version(self) -> str:
        # Why a hash of the built check's parameters, options were: (a) a
        # hash of the config file text, which changes with whitespace, key
        # order or 0.9 vs 0.90 though nothing was decided differently, and
        # misses checks built in code; (b) a number someone bumps by hand,
        # which is forgotten exactly when it matters; (c) this. Sorted keys
        # and fixed separators make the JSON canonical; 16 hex chars (64
        # bits) is plenty to tell versions of one named check apart.
        #
        # Cached: the definition is fixed when the check is built (its name,
        # matcher and parameters; the evaluation-semantics number belongs to
        # the release, constant within a process), so the version is too.
        # Computed per read it cost a json.dumps and a SHA-256, about 4 µs,
        # and the write path read it about 3K + 2R times per sample (K checks
        # configured, R routed). A check that could change after it is built
        # would need this computed again, or its old version kept. At the
        # first read, not in __init__: a subclass's definition() may read
        # attributes it sets after calling the base's __init__. Not
        # functools.cached_property: checks import only pure modules, and an
        # attribute does the same.
        if self._version is None:
            canonical = json.dumps(self.definition(), sort_keys=True, separators=(",", ":"))
            self._version = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
        return self._version

    @property
    def identity(self) -> str:
        return f"{self.name}@{self.version}"

    @abstractmethod
    def initial(self) -> S: ...

    # Why explicit codecs per check type, not pickle: options were (a)
    # pickle, which ties the stored bytes to the class layout (rename a
    # field and old snapshots decode into something else or not at all),
    # runs code on load, and is useless to the Rust rewrite; (b) JSON, which
    # costs 3-4x the bytes for 100k+ series and still needs per-type code;
    # (c) this: a struct layout and explicit enum codes per state type, the
    # way the log's records are. A type's decode_state is as strict as the
    # log's decoders: anything but exactly what encode_state writes is
    # MalformedState, so a decoded state re-encodes to the same bytes.
    @staticmethod
    @abstractmethod
    def encode_state(state: S) -> bytes: ...

    @staticmethod
    @abstractmethod
    def decode_state(data: bytes) -> S:
        """The state `encode_state` wrote; MalformedState for anything else."""
        ...

    @abstractmethod
    def evaluate(self, current: S, sample: Sample) -> S: ...

    def phase_change(
        self, series_id: SeriesId, before: S, after: S | None, sample: Sample | None
    ) -> SeriesPhaseChanged | None:
        """The lifecycle edge a sample (`after` its state) or a drop (`after`
        and `sample` None) made a series take, or None.

        Not abstract: Check, the one check type, overrides it.
        Options were an abstract method every check type must write (a
        two-state type would invent phases it doesn't have) or this default.
        Cost: a type that keeps it can't record an alert change either. The
        log holds one only right after a phase change crossing FIRING, so
        the encoder refuses its sample (docs/adr/0049).
        """
        return None

    def observes(self, labels: Labels) -> bool:
        """Whether this check tracks a series with these labels (see Observer)."""
        # The one place a check's selection is defined: apply uses it to start
        # tracking a series, and the store uses it to route samples. Both
        # asking the same method is what makes routing unable to change a
        # decision. Matching is exact label equality only (no regex, no
        # negation): enough for every rule so far, and cheap to evaluate.
        return self._matcher <= set(labels.pairs)

    def apply(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels) if self.observes(labels):
                self._labels[series_id] = labels
                self._states[series_id] = self.initial()
                self._groups[series_id] = group = self.group(labels)
                self._firing.setdefault(group, 0)
            case SampleAppended(series_id, sample) if series_id in self._states:
                # Still checked, although the store routes only tracked series
                # here: a check must give the same answer when fed the whole
                # log by anyone (a test, a tool), routing is only an optimization.
                group = self._groups[series_id]
                after, firing, decisions = self._decide(
                    series_id, group, self._states[series_id], self._firing[group], sample
                )
                self._states[series_id], self._firing[group] = after, firing
                self._decided.extend(decisions)
                if decisions and isinstance(alert := decisions[-1], AlertChanged):
                    # What the notifier gets is built from the decision, so
                    # the two can't disagree on the check, group or states.
                    self._outbox.append(
                        AlertTransition(
                            alert.check,
                            alert.version,
                            alert.group,
                            alert.from_state,
                            alert.to_state,
                            entry.lsn,
                            sample.timestamp,
                            alert.series_id,
                            self._labels[series_id],
                            sample.value,
                            Cause.SAMPLE,
                        )
                    )
            case SeriesDropped(series_ids, _, _, at):
                # Ascending ID order (series_ids is sorted), so one drop's
                # closings come in a fixed order on every path: live, replay,
                # restart. Options for who closes a group were the first
                # series dropped or the last; the group's count reaching 0 is
                # the same rule a sample uses ("the last firing series out").
                #
                # The order closings are emitted in here is not the order
                # they go out in: the store sorts every decision by (LSN,
                # closings first, identity, group) before delivery (delivery_order
                # in ingest/application/delivery.py), as it must for decisions of
                # several checks at one LSN anyway. Options were emitting by
                # group here too (a second order to keep in step with the
                # store's) or leaving delivery order to the one place that
                # owns it (this); ID order here only makes the outbox, and
                # so a test that drains it, deterministic.
                touched = set()
                for series_id in series_ids:
                    if series_id not in self._states:
                        continue  # not tracked here: none of this check's business
                    labels = self._labels.pop(series_id)
                    state = self._states.pop(series_id)
                    group = self._groups.pop(series_id)
                    # Each dropped series ends its lifecycle, in ID order. No
                    # AlertChanged: the drop's alert closing below stays a
                    # derived AlertTransition (the drop is the fact).
                    if closing := self.phase_change(series_id, state, None, None):
                        self._decided.append(closing)
                    if state.firing:
                        self._firing[group] -= 1
                        if self._firing[group] == 0:
                            self._outbox.append(
                                AlertTransition(
                                    self.name,
                                    self.version,
                                    group,
                                    Alert.State.FIRING,
                                    Alert.State.OK,
                                    entry.lsn,
                                    at,
                                    series_id,
                                    labels,
                                    None,
                                    Cause.SERIES_DROPPED,
                                )
                            )
                    touched.add(group)
                # A group with no series left has no alert to keep. Looked at
                # once per drop, after the loop: checking per series would
                # scan every group each time, O(N^2) for a big drop.
                alive = set(self._groups.values())
                for group in touched - alive:
                    del self._firing[group]
            case _:
                # Anything else (series this check doesn't track, event types it
                # doesn't know) is none of its business.
                pass

    def _decide(
        self, series_id: SeriesId, group: Labels, before: S, firing: int, sample: Sample
    ) -> tuple[S, int, list[Decision]]:
        """One sample's step: (state, group's firing count, sample) -> (state,
        firing count, decisions). Pure: it reads only its arguments and the
        definition, and changes nothing.

        The one place a sample is decided. `apply` stores what it returns;
        a CheckBatch keeps it in its overlay. Options were a second copy of
        this logic in the batch (two places that could drift) or this step
        both call (chosen), so a tentative decision is the applied one.
        """
        if math.isnan(sample.value):
            # NaN says nothing about any threshold: the same as no sample.
            # Prometheus uses NaN as a staleness marker, and treating it as
            # "below" would resolve alerts on no data.
            return before, firing, []
        after = self.evaluate(before, sample)
        # The phase change first, then the alert change it caused: one
        # canonical order, so a replay decides the same list.
        change = self.phase_change(series_id, before, after, sample)
        decisions: list[Decision] = [change] if change else []
        was, now = before.firing, after.firing
        if was is now:
            return after, firing, decisions  # OK <-> PENDING, or still firing
        # Only the first series in and the last one out move the alert.
        if firing == (0 if now else 1):
            decisions.append(
                AlertChanged(
                    self.name,
                    self.version,
                    group,
                    series_id,
                    Alert.State.FIRING if was else Alert.State.OK,
                    Alert.State.FIRING if now else Alert.State.OK,
                )
            )
        return after, firing + (1 if now else -1), decisions

    def batch(self) -> CheckBatch[S]:
        """Decides a batch's samples before they are durable, without
        changing this check (see CheckBatch)."""
        return CheckBatch(self)

    def drain(self) -> list[AlertTransition]:
        decided, self._outbox = self._outbox, []
        return decided

    def decided(self) -> list[Decision]:
        """The decisions since the last call, in the order they were made."""
        decided, self._decided = self._decided, []
        return decided

    def alerts(self) -> list[Alert]:
        shown: dict[Labels, Alert] = {}
        for series_id in sorted(self._states):
            group = self._groups[series_id]
            firing = self._firing[group] > 0
            # A firing alert is shown by a firing series, not by any of its group.
            shows = not firing or self._states[series_id].firing
            if group in shown or not shows:
                continue
            state = Alert.State.FIRING if firing else Alert.State.OK
            shown[group] = Alert(group, state, series_id, self._labels[series_id])
        return [shown[group] for group in sorted(shown, key=lambda g: g.pairs)]

    def snapshot(self) -> bytes:
        """Every tracked series and its state, for `restore`. Labels are not
        included: the registry has them, and a snapshot stores them once."""
        parts = [_COUNT.pack(len(self._states))]
        for series_id, state in sorted(self._states.items()):
            encoded = self.encode_state(state)
            parts.append(_SERIES_STATE.pack(series_id, len(encoded)))
            parts.append(encoded)
        return b"".join(parts)

    def restore(self, data: bytes, labels: Mapping[SeriesId, Labels]) -> None:
        """Track exactly the series of `data`, in the states it holds.

        `labels` gives each series' labels (the registry, rebuilt first). The
        outbox is left alone: pending decisions are the store's to restore.
        All or nothing: a bad `data` leaves the check as it was.
        """
        try:
            (count,) = _COUNT.unpack_from(data)
        except struct.error:
            raise MalformedState("truncated check snapshot") from None
        pos, states, tracked = _COUNT.size, {}, {}
        previous = -1
        for _ in range(count):
            try:
                series_id, length = _SERIES_STATE.unpack_from(data, pos)
            except struct.error:
                raise MalformedState("truncated check snapshot") from None
            pos += _SERIES_STATE.size
            if series_id <= previous:
                raise MalformedState("check snapshot series not ascending")
            previous = series_id
            if pos + length > len(data):
                raise MalformedState("truncated check snapshot")
            sid = SeriesId(series_id)
            try:
                tracked[sid] = labels[sid]
            except KeyError:
                raise MalformedState(
                    f"check snapshot names series {series_id} with no labels"
                ) from None
            states[sid] = self.decode_state(data[pos : pos + length])
            pos += length
        if pos != len(data):
            raise MalformedState("trailing bytes in check snapshot")
        self._labels, self._states = tracked, states
        self._groups = {sid: self.group(series_labels) for sid, series_labels in tracked.items()}
        self._firing = dict.fromkeys(self._groups.values(), 0)
        for sid, state in states.items():
            if state.firing:
                self._firing[self._groups[sid]] += 1

    def state(self, series_id: SeriesId) -> S | None:
        return self._states.get(series_id)

    def states(self) -> dict[SeriesId, S]:
        return dict(self._states)
