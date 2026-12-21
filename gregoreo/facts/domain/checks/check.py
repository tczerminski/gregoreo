import hashlib
import json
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
from gregoreo.facts.domain.checks.debounce import MAX_SAMPLES, Debounce, Duration, Samples
from gregoreo.facts.domain.checks.decisions import AlertChanged, Decision, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import PhaseEdge, SeriesPhase, Window, edge_of
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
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
# identity: each warms up and is announced as a new check (docs/adr/0056).
# Bump it with any change to what `evaluate` or the phase machine decides;
# a change that decides the same (a refactor, a comment) keeps it.
EVALUATION_SEMANTICS = 1


# The most samples a window counts, the largest u32 COUNT holds. A Samples(n)
# window never passes n (it fires at n), but a Duration window keeps counting
# for as long as the value holds, so its count saturates here instead of
# overflowing COUNT. The ceiling is debounce.MAX_SAMPLES, which Samples and
# the config loader use too; the trade-off is written there.
_COUNT_MAX = MAX_SAMPLES

# A series' state inside a check snapshot: SERIES_ID|LENGTH, then LENGTH
# bytes of SeriesState.encode. Preceded by a u32 count.
_COUNT = struct.Struct("<I")
_SERIES_STATE = struct.Struct("<QI")


class Check:
    """Fires once the value has stayed above `threshold` for `debounce`,
    and resolves once it has stayed at or below it for `resolve_debounce`.

    The phase machine, its diagram and its one transition table are in
    `phases.py`.

    One class, the one kind of check (docs/adr/0043): no base class for
    kinds. A base with abstract `initial`, `evaluate` and a state codec was
    kept while kinds were pluggable; with one kind it was a seam nothing
    used, so its code is here and the state codec is the state's own
    (`SeriesState.encode`, `SeriesState.decode`).

    With no debounce (`None`) the windowed phase is skipped (OK -> FIRING, FIRING -> OK).

    A debounce is held in samples or in data time. `Samples(n)`: the n-th
    sample in a row on the same side, the one that opened the window counted
    as the first. `Duration(ms)`: a sample at least `ms` after the window's
    first. Either is counted per series: each series has its own window.

    Time is data time: durations are measured between sample timestamps, so
    replaying the log reproduces exactly the same decisions. With `max_gap`
    set, a sample arriving more than `max_gap` after the previous one restarts
    a running window at that sample, its count at 1: nobody knows what the
    value did during the silence, so it can't count towards a debounce. A gap
    never changes the phase by itself; noticing that data stopped arriving
    altogether is a job for a wall-clock based system alert. A NaN sample is
    no sample (`apply` drops it before `evaluate`): it neither counts in a
    window nor breaks one.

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

    # A check's state as the pages and the HTTP answers name it. One alias
    # nested here, not a module-level alias in the read model: the state
    # is the check's, and facts is where both processes may import it from.
    type State = Literal["live", "quarantined", "dead"]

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
        # second outbox, not the first one widened: `drain()` feeds the
        # notifier and its callers expect transitions only; the two are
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
        self.threshold = float(threshold)
        self.debounce = debounce
        self.resolve_debounce = resolve_debounce
        self.max_gap = max_gap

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
            "matcher": dict(self._matcher),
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
        # attributes it sets after calling Check's __init__. Not
        # functools.cached_property: checks import only pure modules, and an
        # attribute does the same.
        if self._version is None:
            canonical = json.dumps(self.definition(), sort_keys=True, separators=(",", ":"))
            self._version = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]
        return self._version

    @property
    def identity(self) -> str:
        return f"{self.name}@{self.version}"

    @staticmethod
    def edge(before: SeriesState.Variant, after: SeriesState.Variant) -> PhaseEdge | None:
        """The edge of the series lifecycle one sample took, or None for no fact.

        A sample that keeps the phase is a fact only when it restarted the
        running window (a sample past `max_gap`): its start moved. A count going
        up is no fact; the next phase change carries the window. Every other
        pair is the table's to name or to refuse (phases.edge_of).
        """
        before_window, after_window = SeriesState.window_of(before), SeriesState.window_of(after)
        if before.phase is after.phase and (
            None if before_window is None else before_window.since
        ) == (None if after_window is None else after_window.since):
            return None
        return edge_of(before.phase, after.phase)

    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        after = self._step(current, sample)
        # The table, not this match, says which moves exist. Options were
        # trusting the match (two places that could drift apart) or asking
        # the table for every move (chosen): a move the table lacks raises
        # IllegalTransition, and the store quarantines the check instead of
        # recording a phase nobody drew. The cost is one dict lookup a sample.
        self.edge(current, after)
        return after

    def phase_change(
        self,
        series_id: SeriesId,
        before: SeriesState.Variant,
        after: SeriesState.Variant,
        sample: Sample,
    ) -> SeriesPhaseChanged | None:
        """The lifecycle edge `sample` made a series take (`after` its state), or None.
        A drop's edge is decided in `apply`."""
        edge = self.edge(before, after)
        if edge is None:
            return None
        now = sample.timestamp

        def _window_of() -> Window | None:
            """The window a sample-caused edge records (decisions.SeriesPhaseChanged).

            A cancelled window is the one before the sample. A FIRED or RESOLVED one is
            the window that held, the sample included: the same window `_step` measured,
            from `_continued`, so the two can't disagree on a gap; out of OK or FIRING
            (no wait) it is the sample alone. An opened or restarted window is the one
            `after` holds, (now, 1).
            """
            # A cancelled edge leaves PENDING or RESOLVING, and an entered or
            # restarted one lands in one (the edge table): the window is
            # there, and SeriesPhaseChanged refuses an edge without its own.
            match edge:
                case PhaseEdge.PENDING_CANCELLED | PhaseEdge.RESOLVING_CANCELLED:
                    return SeriesState.window_of(before)
                case PhaseEdge.FIRED | PhaseEdge.RESOLVED:
                    match before:
                        case SeriesState.Pending() | SeriesState.Resolving():
                            return Window(*self._continued(before, now))
                        case (
                            SeriesState.OK() | SeriesState.Firing()
                        ):  # pragma: no branch (the four variants are every state)
                            return Window(now, 1)
                # DROPPED is no sample's edge (`edge` asks the table for a
                # sample's); it shares this arm so the match is exhaustive with no
                # wildcard, and out of OK `after` has no window.
                case (
                    PhaseEdge.PENDING_ENTERED
                    | PhaseEdge.RESOLVING_ENTERED
                    | PhaseEdge.WINDOW_RESTARTED
                    | PhaseEdge.DROPPED
                ):  # pragma: no branch (the six edges are every edge)
                    return SeriesState.window_of(after)

        return SeriesPhaseChanged(
            self.name, self.version, series_id, before.phase, after.phase, _window_of()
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

    def _continued(
        self, current: SeriesState.Pending | SeriesState.Resolving, now: int
    ) -> tuple[int, int]:
        """The running window with the sample at `now` in it: (since, count).

        A gap restarts it here, start and count alike: the samples before the
        silence can't vouch for it, whichever measure the debounce uses.
        """
        gap = self.max_gap is not None and now - current.last_seen > self.max_gap
        if gap:
            return now, 1
        return current.window.since, min(current.window.count + 1, _COUNT_MAX)

    def _step(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        """The match of the diagram: the state one sample moves `current` to."""
        now = sample.timestamp
        above = sample.value > self.threshold
        # By variant, then by `above`: a match on the pair can't be proved
        # exhaustive by the type checker, one on the variants can, so a phase
        # added later without its moves fails the gate, not a sample.
        match current:
            case SeriesState.OK():
                if not above:
                    return SeriesState.OK(now)
                return self._wait(
                    SeriesState.Pending, now, 1, now, self.debounce, then=SeriesState.Firing
                )
            case SeriesState.Pending():
                if not above:
                    return SeriesState.OK(now)
                # This and RESOLVING's wait continue a window; the others open
                # one at (now, 1).
                since, count = self._continued(current, now)
                return self._wait(
                    SeriesState.Pending,
                    since,
                    count,
                    now,
                    self.debounce,
                    then=SeriesState.Firing,
                )
            case SeriesState.Firing():
                if above:
                    return SeriesState.Firing(now)
                return self._wait(
                    SeriesState.Resolving,
                    now,
                    1,
                    now,
                    self.resolve_debounce,
                    then=SeriesState.OK,
                )
            case SeriesState.Resolving():  # pragma: no branch (the four variants are every state)
                if above:
                    return SeriesState.Firing(now)
                since, count = self._continued(current, now)
                return self._wait(
                    SeriesState.Resolving,
                    since,
                    count,
                    now,
                    self.resolve_debounce,
                    then=SeriesState.OK,
                )

    @staticmethod
    def _wait(
        phase: type[SeriesState.Pending | SeriesState.Resolving],
        since: int,
        count: int,
        now: int,
        debounce: Debounce | None,
        then: type[SeriesState.OK | SeriesState.Firing],
    ) -> SeriesState.Variant:
        """Stay in a windowed phase until the window has waited out `debounce`, then move on."""

        def _held() -> bool:
            """Whether a window that started at `since` and holds `count` samples (the
            one at `now` included) has waited out `debounce`.

            None (no wait) holds at once, so the windowed phase is skipped without a
            special case in the machine. Samples counts the window's first sample
            as 1, so Samples(1) holds at once too: the same as no debounce.
            """
            match debounce:
                case None:
                    return True
                case Duration(ms):
                    return now - since >= ms
                case Samples(n):  # pragma: no branch (the three debounce shapes are every debounce)
                    return count >= n

        if _held():
            return then(now)
        return phase(Window(since, count), now)
