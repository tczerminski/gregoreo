import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import ClassVar, Literal, NotRequired, TypedDict, final, override

from gregoreo.facts.domain.checks.base import (
    Cause,
    MalformedState,
    SeriesCheck,
    finite_threshold,
)
from gregoreo.facts.domain.checks.debounce import MAX_SAMPLES, Debounce, Duration, Samples
from gregoreo.facts.domain.checks.decisions import SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import (
    CODE_PHASE,
    PHASE_CODE,
    PhaseEdge,
    SeriesPhase,
    Window,
    edge_of,
)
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


class SeriesState:
    """One series' place in the automaton: one variant per phase, each
    carrying only its own data.

    A namespace, not a base class: a check's state is the union `Variant`.
    Options were one class with optional fields (`since` None and `count` 0
    outside a window, a rule tying them together, and a check of it wherever
    a window was read) or a variant per phase (chosen): the window exists
    exactly where its phase has one, so a reader of a PENDING or RESOLVING
    state needs no check that it is there, and the type checker refuses
    reading one off OK or FIRING (AGENTS.md: never a lifecycle as optional
    fields). `phase` and `firing` are class constants of each variant, so
    `state.phase` and `state.firing` read the same on all four.

    The window of a PENDING or RESOLVING phase is the data time of its first
    sample and how many samples it holds, the latest included (`Window`).
    Both are kept whatever the debounce measures. Options were keeping only
    the one the check's debounce needs (`since` for Duration, `count` for
    Samples), or both. Both: a phase has one state shape whatever the
    definition says, so the state codec needs no definition to read a
    state, and a state never has to be migrated because the debounce form
    of a check changed. The price is 4 bytes per series in a snapshot.

    `last_seen` is the series' previous sample, for the gap rule. It is
    optional only in OK, the one state a series starts in before any sample;
    every other phase is entered by a sample.

    `firing` is whether the series fires, as its alert sees it: in FIRING,
    and in RESOLVING, which is still firing until its window closes. It is
    the phase's to say, not stored. A series used to have a three-valued
    outward state (ok, pending, firing), but nothing asked it anything but
    "firing?", so only that is kept; PENDING is asked of the phase itself.
    """

    @dataclass(frozen=True, slots=True)
    class OK:
        last_seen: int | None = None
        phase: ClassVar[SeriesPhase] = SeriesPhase.OK
        firing: ClassVar[bool] = False

    @dataclass(frozen=True, slots=True)
    class Pending:
        window: Window
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.PENDING
        firing: ClassVar[bool] = False

    @dataclass(frozen=True, slots=True)
    class Firing:
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.FIRING
        firing: ClassVar[bool] = True

    @dataclass(frozen=True, slots=True)
    class Resolving:
        window: Window
        last_seen: int
        phase: ClassVar[SeriesPhase] = SeriesPhase.RESOLVING
        firing: ClassVar[bool] = True

    type Variant = SeriesState.OK | SeriesState.Pending | SeriesState.Firing | SeriesState.Resolving


def _window(state: SeriesState.Variant) -> Window | None:
    """The window `state` holds: PENDING's and RESOLVING's, none in OK or FIRING."""
    match state:
        case SeriesState.Pending(window) | SeriesState.Resolving(window):
            return window
        case SeriesState.OK() | SeriesState.Firing():
            return None


# PHASE|HAS_SINCE|SINCE|COUNT|HAS_LAST_SEEN|LAST_SEEN. None is a flag byte
# with a zero value, not a sentinel number: every u64 is a real timestamp, 0
# too. COUNT sits right after SINCE because the two are one value, the
# window: the decoder checks them together (a start without samples, or
# samples without a start, is refused), and a reader of the bytes sees them
# side by side. Options were COUNT at the end (appended fields read as
# optional extras, which this one isn't) or a flag of its own (redundant:
# HAS_SINCE already says whether there is a window).
_STATE = struct.Struct("<BBQIBQ")
# The most samples a window counts, the largest u32 COUNT holds. A Samples(n)
# window never passes n (it fires at n), but a Duration window keeps counting
# for as long as the value holds, so its count saturates here instead of
# overflowing COUNT. The ceiling is debounce.MAX_SAMPLES, which Samples and
# the config loader use too; the trade-off is written there.
_COUNT_MAX = MAX_SAMPLES
# The phases that wait out a debounce, and so the only ones with a window.
_WINDOWED = frozenset({SeriesPhase.PENDING, SeriesPhase.RESOLVING})


class Check(SeriesCheck[SeriesState.Variant]):
    """Fires once the value has stayed above `threshold` for `debounce`,
    and resolves once it has stayed at or below it for `resolve_debounce`.

    The phase machine, its diagram and its one transition table are in
    `phases.py`.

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
    no sample (SeriesCheck.apply drops it before `evaluate`): it neither
    counts in a window nor breaks one.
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
        super().__init__(name, matcher, independent_by)
        self.threshold = finite_threshold(threshold)
        self.debounce = debounce
        self.resolve_debounce = resolve_debounce
        self.max_gap = max_gap

    @override
    def definition(self) -> Check.Definition:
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
                case Samples(n):
                    return {"samples": n}

        definition: Check.Definition = {
            "type": "threshold",
            # The running release's, fixed when the check is built (or first
            # asked): a version is computed once per check (SeriesCheck.version).
            "semantics": EVALUATION_SEMANTICS,
            "name": self.name,
            "matcher": dict(self._matcher),
            # float(): 1 and 1.0 are the same threshold but different JSON.
            "threshold": float(self.threshold),
            "debounce": _describe(self.debounce),
            "resolve_debounce": _describe(self.resolve_debounce),
            "max_gap": self.max_gap,
        }
        # Only when set, so a check without it keeps the version (the
        # identity) it had before grouping existed.
        if self.independent_by:
            definition["independent_by"] = list(self.independent_by)
        return definition

    @override
    def initial(self) -> SeriesState.Variant:
        return SeriesState.OK()

    @override
    @staticmethod
    def encode_state(state: SeriesState.Variant) -> bytes:
        window, last_seen = _window(state), state.last_seen
        return _STATE.pack(
            PHASE_CODE[state.phase],
            window is not None,
            0 if window is None else window.since,
            0 if window is None else window.count,
            last_seen is not None,
            last_seen or 0,
        )

    @override
    @staticmethod
    def decode_state(data: bytes) -> SeriesState.Variant:
        if len(data) != _STATE.size:
            raise MalformedState("threshold state has the wrong size")
        code, has_since, since, count, has_last, last_seen = _STATE.unpack(data)
        if code not in CODE_PHASE:
            raise MalformedState(f"unknown threshold phase {code}")
        # A flag is 0 or 1, and a missing value is 0: one encoding per state.
        if (
            has_since > 1
            or has_last > 1
            or (not has_since and since)
            or (not has_last and last_seen)
        ):
            raise MalformedState("bad optional field in threshold state")
        # A window has a start and at least one sample; no window has neither.
        # Either mix is a state evaluate never makes: a restart from it would
        # fire or resolve on a count nobody counted.
        if bool(has_since) != (count > 0):
            raise MalformedState("threshold state's count and since disagree")
        # And a window belongs to a waiting phase: PENDING and RESOLVING have
        # one, OK and FIRING never. A PENDING state without a window would
        # decode, then crash the next sample under a Duration debounce
        # (now - None); an OK state with one is a second encoding of OK.
        # Options were letting evaluate repair such a state (it would hide a
        # bad snapshot instead of refusing it, and the repair is a guess) or
        # refusing it here (chosen): one encoding per state, as for the flags.
        phase = CODE_PHASE[code]
        if bool(has_since) != (phase in _WINDOWED):
            raise MalformedState(f"threshold state's window does not fit phase {phase.name}")
        # Only OK is a state before any sample: every other phase is entered
        # by one, so it has a last sample. Without it the gap rule would
        # measure from nothing; evaluate never makes such a state, so it is
        # refused, not repaired, like the window above.
        if phase is SeriesPhase.OK:
            return SeriesState.OK(last_seen if has_last else None)
        if not has_last:
            raise MalformedState(f"threshold state in phase {phase.name} has no last sample")
        # The checks above hold the window to its phase: here PENDING and
        # RESOLVING have one, FIRING none.
        match phase:
            case SeriesPhase.PENDING:
                return SeriesState.Pending(Window(since, count), last_seen)
            case SeriesPhase.FIRING:
                return SeriesState.Firing(last_seen)
            case SeriesPhase.RESOLVING:
                return SeriesState.Resolving(Window(since, count), last_seen)

    @staticmethod
    def edge(before: SeriesState.Variant, after: SeriesState.Variant) -> PhaseEdge | None:
        """The edge of the series lifecycle one sample took, or None for no fact.

        A sample that keeps the phase is a fact only when it restarted the
        running window (a sample past `max_gap`): its start moved. A count going
        up is no fact; the next phase change carries the window. Every other
        pair is the table's to name or to refuse (phases.edge_of).
        """
        before_window, after_window = _window(before), _window(after)
        if before.phase is after.phase and (
            None if before_window is None else before_window.since
        ) == (None if after_window is None else after_window.since):
            return None
        return edge_of(before.phase, after.phase)

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        after = self._step(current, sample)
        # The table, not this match, says which moves exist. Options were
        # trusting the match (two places that could drift apart) or asking
        # the table for every move (chosen): a move the table lacks raises
        # IllegalTransition, and the store quarantines the check instead of
        # recording a phase nobody drew. The cost is one dict lookup a sample.
        self.edge(current, after)
        return after

    @override
    def phase_change(
        self,
        series_id: SeriesId,
        before: SeriesState.Variant,
        after: SeriesState.Variant | None,
        sample: Sample | None,
    ) -> SeriesPhaseChanged | None:
        if after is None:
            # Dropped: every series not in OK ends its lifecycle, with the
            # window it had open (none out of FIRING).
            if before.phase is SeriesPhase.OK:
                return None
            return SeriesPhaseChanged(
                self.name,
                self.version,
                series_id,
                before.phase,
                SeriesPhase.OK,
                _window(before),
                Cause.SERIES_DROPPED,
            )
        assert sample is not None  # a sample moved it: `after` is that sample's state
        edge = self.edge(before, after)
        if edge is None:
            return None
        now = sample.timestamp

        def _window_of() -> Window | None:
            """The window a sample-caused edge records (decisions.SeriesPhaseChanged).

            A cancelled window is the one before the sample. A FIRED or RESOLVED
            one is the window that held, the sample included: the same window
            `_step` measured, from `_continued`, so the two can't disagree on a
            gap; out of OK or FIRING (no wait) it is the sample alone. An opened
            or restarted window is the one `after` holds, (now, 1).
            """
            # A cancelled edge leaves PENDING or RESOLVING, and an entered or
            # restarted one lands in one (the edge table): the window is
            # there, and SeriesPhaseChanged refuses an edge without its own.
            match edge:
                case PhaseEdge.PENDING_CANCELLED | PhaseEdge.RESOLVING_CANCELLED:
                    return _window(before)
                case PhaseEdge.FIRED | PhaseEdge.RESOLVED:
                    match before:
                        case SeriesState.Pending() | SeriesState.Resolving():
                            return Window(*self._continued(before, now))
                        case SeriesState.OK() | SeriesState.Firing():
                            return Window(now, 1)
                # DROPPED is no sample's edge (`edge` asks the table for a
                # sample's); it shares this arm so the match is exhaustive
                # with no wildcard, and out of OK `after` has no window.
                case (
                    PhaseEdge.PENDING_ENTERED
                    | PhaseEdge.RESOLVING_ENTERED
                    | PhaseEdge.WINDOW_RESTARTED
                    | PhaseEdge.DROPPED
                ):
                    return _window(after)

        return SeriesPhaseChanged(
            self.name, self.version, series_id, before.phase, after.phase, _window_of()
        )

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
            case SeriesState.Resolving():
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
                case Samples(n):
                    return count >= n

        if _held():
            return then(now)
        return phase(Window(since, count), now)
