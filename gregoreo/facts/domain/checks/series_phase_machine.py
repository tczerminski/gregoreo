"""The series phase machine: the extended finite state machine each series
of a check runs, one sample at a time.

Its states are `SeriesPhase` with the data of each in `SeriesState`, its
moves the one table in `phases.py` (the diagram is there too), its guards
the check's threshold, debounces and `max_gap`. A check (`Check`) is the
aggregate over many series; it runs one machine over each of them.
"""

from dataclasses import dataclass

from gregoreo.facts.domain.checks.debounce import MAX_SAMPLES, Debounce, Duration, Samples
from gregoreo.facts.domain.checks.phases import PhaseEdge, SampleEdge, Window, edge_of
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.series import Sample

# The most samples a window counts, the largest u32 COUNT holds. A Samples(n)
# window never passes n (it fires at n), but a Duration window keeps counting
# for as long as the value holds, so its count saturates here instead of
# overflowing COUNT. The ceiling is debounce.MAX_SAMPLES, which Samples and
# the config loader use too; the trade-off is written there.
_COUNT_MAX = MAX_SAMPLES


@dataclass(frozen=True, slots=True)
class SeriesPhaseMachine:
    """The machine one series runs: `evaluate` moves its state by one sample,
    `edge` names the move, `window` gives the window the move records.

    Fires once the value has stayed above `threshold` for `debounce`, and
    resolves once it has stayed at or below it for `resolve_debounce`. With
    no debounce (`None`) the windowed phase is skipped (OK -> FIRING, FIRING
    -> OK). A debounce is held in samples or in data time. `Samples(n)`: the
    n-th sample in a row on the same side, the one that opened the window
    counted as the first. `Duration(ms)`: a sample at least `ms` after the
    window's first. Time is data time, so a replay decides the same. With
    `max_gap` set, a sample more than `max_gap` after the previous one
    restarts a running window at that sample, its count at 1: nobody knows
    what the value did during the silence. A gap never changes the phase by
    itself.

    Its own type, not part of `Check` and not nested in it. `Check` was two
    things, the aggregate over many series (their states, groups, firing
    counts, outboxes, snapshot) and the machine one series runs. Options were
    leaving the machine in `Check`, nesting it as `Check.Machine`, or this
    (chosen). It holds no state of the check's: four guards, fixed when it
    is built, and a pure step over a `SeriesState` it is handed. Nested, it
    would say it is the check's alone, while the check language ends every
    pipeline of operators in this one machine (docs/adr/0044), and a test
    steps it with no aggregate around it (docs/adr/0066, amended 2026-12-21).

    A value: equal guards make equal machines, and frozen, as the check's
    definition (and so its identity) must not change once built. The guards
    are taken as given: `Check`, the one builder, refuses bad ones, in the
    order its refusals have always come in.
    """

    threshold: float
    debounce: Debounce | None = None
    resolve_debounce: Debounce | None = None
    max_gap: int | None = None

    @staticmethod
    def edge(before: SeriesState.Variant, after: SeriesState.Variant) -> SampleEdge | None:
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
        # Check.phase_change asks the table again, for a check whose own
        # `evaluate` does not come here; this lookup stays as the machine's
        # invariant, for a machine stepped without a check.
        self.edge(current, after)
        return after

    def window(
        self,
        edge: SampleEdge,
        before: SeriesState.Variant,
        after: SeriesState.Variant,
        now: int,
    ) -> Window | None:
        """The window a sample-caused edge records (decisions.SeriesPhaseChanged),
        the sample at `now`. The producer side of the window rule, whose
        validator is `phases.check_window`.

        A cancelled window is the one before the sample. A FIRED or RESOLVED one is
        the window that held, the sample included: the same window `_step` measured,
        from `_continued`, so the two can't disagree on a gap; out of OK or FIRING
        (no wait) it is the sample alone. An opened or restarted window is the one
        `after` holds, never rebuilt from `now`: a state's window is the truth.
        """
        # A cancelled edge leaves PENDING or RESOLVING, and an entered or
        # restarted one lands in one (the edge table): the window is
        # there, and SeriesPhaseChanged refuses an edge without its own.
        # `edge` is a SampleEdge, so DROPPED needs no arm: the drop's edge is
        # decided in `Check.apply`, never here.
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
            case (
                PhaseEdge.PENDING_ENTERED | PhaseEdge.RESOLVING_ENTERED | PhaseEdge.WINDOW_RESTARTED
            ):  # pragma: no branch (the seven sample edges are every one)
                return SeriesState.window_of(after)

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
