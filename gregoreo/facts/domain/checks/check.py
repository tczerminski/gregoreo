import math
import struct
from collections.abc import Mapping, Sequence
from typing import Literal, NotRequired, TypedDict, final

from gregoreo.facts.domain.checks.base import (
    Alert,
    AlertTransition,
    Cause,
    MalformedState,
)
from gregoreo.facts.domain.checks.debounce import Debounce, Duration, Samples
from gregoreo.facts.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import SeriesPhase
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
from gregoreo.facts.domain.checks.series_phase_machine import SeriesPhaseMachine
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.events import (
    DomainEvent,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import Sample, SeriesId

# Why a number for what `evaluate` decides, kept in the definition: a
# check's version is a hash of its parameters, so a release that changes
# what `evaluate` decides for the same parameters would leave every version
# as it was. Each check would then meet its own recorded decisions on
# replay, differ, and be quarantined for a DecisionMismatch: with one check
# type, the whole fleet at once, with no way back but removing and re-adding
# each check. Bumping this number instead changes every check's
# identity: each is closed and begins as a new check (docs/adr/0056, 0089).
# Bump it with any change to what the series phase machine decides;
# a change that decides the same (a refactor, a comment) keeps it.
# Bump it too if `check_of` is to refuse a definition it accepted under this
# number: the log may hold one, and would read as damaged. A stricter rule for
# new definitions alone belongs at the way in, and keeps it (docs/adr/0085).
EVALUATION_SEMANTICS = 1

# The most bytes of UTF-8 in a check's name. The ingest port has no room for more
# (gregoreo/facts/docs/port.md, CHECK), so a delivery of such a check's alert could never
# be reported. Options were a wider field on the port (a name then takes a larger part of
# each fact, for names nobody writes) or a bound where a check is defined (this): whoever
# writes the name hears of it, at the start. Cost: a config with a longer one is refused.
# The port's codec reads the number from here, for CHECK_VERSION too.
MAX_NAME_BYTES = 255

# A series' state inside a check snapshot: SERIES_ID|LENGTH, then LENGTH
# bytes of SeriesState.encode. Preceded by a u32 count.
_COUNT = struct.Struct("<I")
_SERIES_STATE = struct.Struct("<QI")


class Check:
    """Fires once the value has stayed above `threshold` for `debounce`,
    and resolves once it has stayed at or below it for `resolve_debounce`.

    The aggregate over the series a check observes: their states, their
    groups, each group's count of firing series, the decisions, the
    snapshot. Each series runs the series phase machine
    (`SeriesPhaseMachine`, series_phase_machine.py), which holds the four
    guards and what a debounce, data time and `max_gap` mean; its diagram
    and its one transition table are in `phases.py`. The guards are
    read-only properties over the machine: one copy, so the definition (and
    the identity) and what is decided cannot disagree.

    One class, the one kind of check (docs/adr/0043): no base class for
    kinds. A base with abstract `initial`, `evaluate` and a state codec was
    kept while kinds were pluggable; with one kind it was a seam nothing
    used, so its code is here and the state codec is the state's own
    (`SeriesState.encode`, `SeriesState.decode`).

    A debounce is counted per series: each series has its own window. A
    gap never changes the phase by itself; noticing that data stopped
    arriving altogether is a job for a wall-clock based system alert. A NaN
    sample is no sample (`apply` drops it before `evaluate`): it neither
    counts in a window nor breaks one.

    Two levels (gregoreo/facts/docs/checks.md, docs/adr/0028). Evaluation is per series:
    state, the for/resolve clocks and warm-up are facts about one series'
    history; a state shared by the series would add up samples of different
    series into a duration no series held. The alert is per group of
    `independent_by` values (by default one per check): FIRING when its
    first series fires, OK when its last firing series stops. Series joining
    or leaving a firing alert decide nothing.

    Why alerts here, in the write path, and not grouped at send time as
    Alertmanager does: options were (a) per-series decisions as the logged
    facts and a grouping step before the sending, which would leave the
    alert, the thing receivers act on, a derived view with no LSN, decided
    again differently by whoever groups with other timing; (b) this: the
    check decides the alert, so every alert decision has the LSN of the
    sample that caused it, is replayed exactly, and deduplicates by key.
    The price: grouping is part of a check's definition (a new
    `independent_by` is a new identity), not a routing setting.
    """

    # A check's state as the pages and the HTTP answers name it. One alias
    # nested here, not a module-level alias in the read model: the state
    # is the check's, and facts is where both processes may import it from.
    type State = Literal["live", "quarantined", "removed"]

    # The definition as JSON (`definition`), one TypedDict each part: what
    # `query`'s answers and pages read, checked by the type checker rather
    # than as a dict of objects (an answer is a versioned contract, ADR 0036).
    # Final: a reader tells the two apart by their key (`"ms" in described`).
    @final
    class DurationObject(TypedDict):
        ms: int

    @final
    class SamplesObject(TypedDict):
        samples: int

    class Definition(TypedDict):
        """`independent_by` only when set (`definition`)."""

        type: Literal["threshold"]
        semantics: int
        name: str
        matcher: dict[str, str]
        threshold: float
        debounce: Check.DurationObject | Check.SamplesObject | None
        resolve_debounce: Check.DurationObject | Check.SamplesObject | None
        max_gap: int | None
        independent_by: NotRequired[list[str]]

    def __init__(
        self,
        name: str,
        matcher: Mapping[str, str],
        threshold: float,
        debounce: Debounce | None = None,
        resolve_debounce: Debounce | None = None,
        max_gap: int | None = None,
        independent_by: Sequence[str] = (),
    ) -> None:
        # A new refusal here makes stored definitions unreadable (the rule at `check_of`).
        if (size := len(name.encode())) > MAX_NAME_BYTES:
            raise ValueError(
                f"a check's name has at most {MAX_NAME_BYTES} bytes of UTF-8, this one has {size}"
            )
        if max_gap is not None and max_gap <= 0:
            raise ValueError("max_gap must be positive")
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
        self._states: dict[SeriesId, SeriesState.Variant] = {}
        self._groups: dict[SeriesId, Labels] = {}
        # Group -> how many of its series are FIRING; the alert is FIRING
        # while that is above 0. Derived from the series' states, so a
        # snapshot needs no section for it: restore() counts again. Options
        # were storing each alert's state (a second copy that must agree
        # with the series', in every snapshot) or this.
        self._firing: dict[Labels, int] = {}
        self._outbox: list[AlertTransition] = []
        # The decisions as the log records them, drained by `decided()`. A
        # second outbox, not the first one widened: `drain()` feeds what
        # is owed and its callers expect transitions only; the two are
        # taken by different consumers at different times.
        self._decided: list[Decision] = []
        # NaN or an infinity is refused: every comparison with NaN is false,
        # so a NaN threshold never fires, and an infinite one never (inf) or on
        # every sample (-inf), a check that can't mean what it says. Config
        # refuses them already (json.loads reads NaN and Infinity); checked
        # here too, as a check built in code is no less configured.
        if not math.isfinite(threshold):
            raise ValueError(f"threshold must be a finite number, not {threshold}")
        # One float, compared and hashed: as given, 2**53 + 3 hashed as 2**53 + 4 but
        # decided as itself. Options and cost: docs/adr/0026 (amendment 2026-12-20).
        self._machine = SeriesPhaseMachine(float(threshold), debounce, resolve_debounce, max_gap)

    # The guards, read through the machine: stored once, so the definition
    # (and the version hashed from it) cannot say one thing while the machine
    # decides another. Options were four attributes beside the machine (two
    # copies, and an assignment that changed the definition but not the
    # decisions) or these properties (chosen). The cost: a built check's
    # guards can no longer be assigned. Before, an assignment changed what the
    # check decided and what definition() said, while the version, cached at
    # the first read, kept naming the old definition: two definitions under
    # one identity (ADR 0026).
    @property
    def threshold(self) -> float:
        return self._machine.threshold

    @property
    def debounce(self) -> Debounce | None:
        return self._machine.debounce

    @property
    def resolve_debounce(self) -> Debounce | None:
        return self._machine.resolve_debounce

    @property
    def max_gap(self) -> int | None:
        return self._machine.max_gap

    @property
    def matcher(self) -> Mapping[str, str]:
        """The labels a series must have for this check to track it: a copy, as another matcher
        is another check."""
        return dict(sorted(self._matcher))

    @property
    def independent_by(self) -> tuple[str, ...]:
        return self._independent_by

    def group(self, labels: Labels) -> Labels:
        """The alert a series with these labels belongs to: its `independent_by`
        labels, a missing one as "" (Prometheus treats both alike)."""
        values = dict(labels.pairs)
        return Labels(tuple((name, values.get(name, "")) for name in self._independent_by))

    def definition(self) -> Check.Definition:
        """Every parameter that changes what the check decides, JSON-ready.
        Whatever is left out here could change without the version changing."""

        def _describe(
            debounce: Debounce | None,
        ) -> Check.DurationObject | Check.SamplesObject | None:
            """The debounce as JSON: null for none, otherwise an object with one
            key, `samples` (the count n) or `ms` (the duration).

            The key names the measure, so two checks differing only in the measure
            (3 samples vs 3 ms) get different definitions and so different identities.
            """
            match debounce:
                case None:
                    return None
                case Duration(ms):
                    return {"ms": ms}
                case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)
                    return {"samples": n}

        definition: Check.Definition = {
            "type": "threshold",
            # The running release's, fixed when the check is built (or first
            # asked): a version is computed once per check (`version`).
            "semantics": EVALUATION_SEMANTICS,
            "name": self.name,
            # By label name, as the canonical bytes have them: a set's order follows the
            # seed of Python's hashes, so each process would print another.
            "matcher": dict(sorted(self._matcher)),
            # A float (__init__): 1 and 1.0 are one threshold and one JSON.
            "threshold": self.threshold,
            "debounce": _describe(self.debounce),
            "resolve_debounce": _describe(self.resolve_debounce),
            "max_gap": self.max_gap,
        }
        # Only when set, so a check without it keeps the version (the
        # identity) it had before grouping existed.
        if self.independent_by:
            definition["independent_by"] = list(self.independent_by)
        return definition

    _version: str | None = None  # `version`'s, set at the first read

    @property
    def version(self) -> str:
        # Why a hash of the built check's parameters, options were: (a) a
        # hash of the config file text, which changes with whitespace, key
        # order or 0.9 vs 0.90 though nothing was decided differently, and
        # misses checks built in code; (b) a number someone bumps by hand,
        # which is forgotten exactly when it matters; (c) this. Hashed are
        # the canonical bytes, those a definition in the log holds
        # (docs/adr/0085); 16 hex chars (64 bits) is plenty to tell
        # versions of one named check apart.
        #
        # Cached: the definition is fixed when the check is built (its name,
        # matcher and parameters; the evaluation-semantics number belongs to
        # the release, constant within a process), so the version is too.
        # Computed per read it cost a json.dumps and a SHA-256, about 4 µs,
        # and the write path read it about 3K + 2R times per sample (K checks
        # configured, R routed). A check that could change after it is built
        # would need this computed again, or its old version kept; its guards
        # are read-only properties, so it cannot. At the first read, not in
        # __init__: a subclass's definition() may read attributes it sets
        # after calling Check's __init__. Not functools.cached_property:
        # checks import only pure modules, and an attribute does the same.
        if self._version is None:
            # Here, not at the top: definition.py builds checks, so it imports this module.
            from gregoreo.facts.domain.checks.definition import canonical, version_of

            self._version = version_of(canonical(self))
        return self._version

    @property
    def identity(self) -> str:
        return f"{self.name}@{self.version}"

    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        """The state one sample moves a series to: the series phase machine's
        step. A method of the check's, over the machine, so a test double can
        decide otherwise for one check."""
        return self._machine.evaluate(current, sample)

    def phase_change(
        self,
        series_id: SeriesId,
        before: SeriesState.Variant,
        after: SeriesState.Variant,
        sample: Sample,
    ) -> SeriesPhaseChanged | None:
        """The lifecycle edge `sample` made a series take (`after` its state), or None.
        A drop's edge is decided in `apply`."""
        edge = SeriesPhaseMachine.edge(before, after)
        if edge is None:
            return None
        window = self._machine.window(edge, before, after, sample.timestamp)
        return SeriesPhaseChanged(
            self.name, self.version, series_id, before.phase, after.phase, window
        )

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
                self._states[series_id] = SeriesState.OK()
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
                    # What a receiver is told is built from the decision, so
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
                # closings first, identity, group) before delivery (NotificationName.order
                # in facts/domain/delivery.py), as it must for decisions of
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
                    # Every series not in OK ends its lifecycle, with the
                    # window it had open (none out of FIRING).
                    if state.phase is not SeriesPhase.OK:
                        self._decided.append(
                            SeriesPhaseChanged(
                                self.name,
                                self.version,
                                series_id,
                                state.phase,
                                SeriesPhase.OK,
                                SeriesState.window_of(state),
                                Cause.SERIES_DROPPED,
                            )
                        )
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
        self,
        series_id: SeriesId,
        group: Labels,
        before: SeriesState.Variant,
        firing: int,
        sample: Sample,
    ) -> tuple[SeriesState.Variant, int, list[Decision]]:
        """One sample's step: (state, group's firing count, sample) -> (state,
        firing count, decisions). Pure: it reads only its arguments and the
        definition, and changes nothing.

        The one place a sample is decided. `apply` stores what it returns;
        a CheckScratchpad keeps it in its overlay. Options were a second copy of
        this logic in the scratchpad (two places that could drift) or this step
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

    def scratchpad(self) -> CheckScratchpad:
        """Decides a batch's samples before they are durable, without
        changing this check (see CheckScratchpad)."""
        return CheckScratchpad(self, self._groups, self._states, self._firing, self._decide)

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
            encoded = SeriesState.encode(state)
            parts.append(_SERIES_STATE.pack(series_id, len(encoded)))
            parts.append(encoded)
        return b"".join(parts)

    def restore(self, data: bytes, labels: Mapping[SeriesId, Labels]) -> None:
        """Track exactly the series of `data`, in the states it holds.

        `labels` gives each series' labels (the registry, rebuilt first). The
        outbox is left alone: decisions still owed are the store's to restore.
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
            states[sid] = SeriesState.decode(data[pos : pos + length])
            pos += length
        if pos != len(data):
            raise MalformedState("trailing bytes in check snapshot")
        self._labels, self._states = tracked, states
        self._groups = {sid: self.group(series_labels) for sid, series_labels in tracked.items()}
        self._firing = dict.fromkeys(self._groups.values(), 0)
        for sid, state in states.items():
            if state.firing:
                self._firing[self._groups[sid]] += 1

    def state(self, series_id: SeriesId) -> SeriesState.Variant | None:
        return self._states.get(series_id)

    def states(self) -> dict[SeriesId, SeriesState.Variant]:
        return dict(self._states)
