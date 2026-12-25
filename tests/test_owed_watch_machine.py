"""`OwedWatch` equals a model that keeps every word it was told, at every step of a random
history.

The model is the rule in words. It holds the whole history, each time and summary, and works
out from it, each time it is asked, when the wait began: at the latest word that is the
first, or follows one of nothing owed, or names another oldest, or a lower count than the
word before it. `OwedWatch` keeps only the last word and changes step by step, so the two
share no way of getting there.

The times are whole eighths of a second, which a float holds exactly.
"""

from collections import Counter
from typing import ClassVar

import pytest
from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, run_state_machine_as_test

from gregoreo.facts.domain.owed import Owed
from gregoreo.gateway.domain.owed_watch import OwedWatch
from tests.drawn_types import rule
from tests.hypothesis_profiles import examples

NOTHING = OwedWatch.State.NOTHING_OWED
WAITING = OwedWatch.State.WAITING
OVERDUE = OwedWatch.State.OVERDUE

# Around the limit more often than elsewhere.
_LATER = st.sampled_from([0.0, 0.125, 1.0, 29.0, 30.0, 59.0, 59.875, 60.0, 60.125, 500.0])
_EARLIER = st.sampled_from([0.125, 1.0, 60.0, 1_000.0])

REACHED = {
    # Each move there is; NOTHING_OWED to OVERDUE is none, as a wait starts at 0.
    "NOTHING_OWED -> NOTHING_OWED",
    "NOTHING_OWED -> WAITING",
    "WAITING -> NOTHING_OWED",
    "WAITING -> WAITING",
    "WAITING -> OVERDUE",
    "OVERDUE -> NOTHING_OWED",
    "OVERDUE -> WAITING",
    "OVERDUE -> OVERDUE",
    "overdue at the limit itself",
    "waiting an eighth of a second below the limit",
    "started again: fewer",
    "started again: another oldest, as many",
    "started again: another oldest, more",
    "went on: as many",
    "went on: more",
    "owed from LSN 0",
    "refused: told of an earlier time",
    "refused: asked of an earlier time",
}


class OwedWatchMachine(RuleBasedStateMachine):
    # Over the examples of a run, for the test of the reach below.
    reached: ClassVar[Counter[str]] = Counter()

    def __init__(self) -> None:
        super().__init__()
        self.subject = OwedWatch()
        self.now = 0.0
        self.history: list[tuple[float, Owed.Summary]] = []  # the model

    def _reach(self, what: str) -> None:
        event(what)
        self.reached[what] += 1

    def _since(self) -> float | None:
        """When the wait began, from the whole history; None if nothing is owed."""
        if not self.history or self.history[-1][1].count == 0:
            return None
        before = [Owed.Summary(0, 0), *(summary for _, summary in self.history)]
        begins = [
            at
            for (at, summary), last in zip(self.history, before, strict=False)
            if last.count == 0 or summary.oldest != last.oldest or summary.count < last.count
        ]
        return begins[-1]

    def _expected(self) -> tuple[OwedWatch.State, float | None]:
        since = self._since()
        if since is None:
            return NOTHING, None
        waited = self.now - since
        return (OVERDUE if waited >= 60 else WAITING), waited

    def _tell(self, summary: Owed.Summary, later: float) -> None:
        last = self.history[-1][1] if self.history else Owed.Summary(0, 0)
        before, _ = self._expected()
        self.now += later
        self.subject.told(summary, self.now)
        self.history.append((self.now, summary))
        state, waited = self._expected()
        self._reach(f"{before.name} -> {state.name}")
        if waited == 60:
            self._reach("overdue at the limit itself")
        if waited == 59.875:
            self._reach("waiting an eighth of a second below the limit")
        if summary.count and summary.oldest == 0:
            self._reach("owed from LSN 0")
        if last.count and summary.count:
            much = "more" if summary.count > last.count else "as many"
            if summary.count < last.count:
                self._reach("started again: fewer")
            elif summary.oldest != last.oldest:
                self._reach(f"started again: another oldest, {much}")
            else:
                self._reach(f"went on: {much}")

    @rule(later=_LATER, more=st.sampled_from([0, 0, 0, 1, 7]))
    def nothing_is_delivered(self, later: float, more: int) -> None:
        last = self.history[-1][1] if self.history else Owed.Summary(0, 0)
        if last.count == 0 and more:
            return  # it would name no oldest: `something_is_owed` starts one
        self._tell(Owed.Summary(last.count + more, last.oldest), later)

    @rule(
        later=_LATER,
        count=st.integers(1, 4),
        oldest=st.sampled_from([0, 10, 11, 2**64 - 1]),
    )
    def something_is_owed(self, later: float, count: int, oldest: int) -> None:
        self._tell(Owed.Summary(count, oldest), later)

    @rule(later=_LATER)
    def nothing_is_owed(self, later: float) -> None:
        self._tell(Owed.Summary(0, 0), later)

    @rule(earlier=_EARLIER, count=st.integers(0, 4), oldest=st.sampled_from([10, 11]))
    def told_of_an_earlier_time(self, earlier: float, count: int, oldest: int) -> None:
        if not self.history:
            return
        summary = Owed.Summary(count, oldest if count else 0)
        with pytest.raises(ValueError, match="back"):
            self.subject.told(summary, self.now - earlier)
        self._reach("refused: told of an earlier time")

    @rule(earlier=_EARLIER)
    def asked_of_an_earlier_time(self, earlier: float) -> None:
        if not self.history:
            return
        with pytest.raises(ValueError, match="back"):
            self.subject.waited(self.now - earlier)
        self._reach("refused: asked of an earlier time")

    @invariant()
    def the_same_wait(self) -> None:
        state, waited = self._expected()
        assert (self.subject.state, self.subject.waited(self.now)) == (state, waited)
        # And at a later time, with nothing told meanwhile.
        later = None if waited is None else waited + 60.0
        assert self.subject.waited(self.now + 60.0) == later


OwedWatchMachine.TestCase.settings = settings(
    max_examples=examples(100), stateful_step_count=30, deadline=None
)
test_the_watch_equals_its_model = OwedWatchMachine.TestCase


def test_the_machine_reaches_every_move_and_every_refusal() -> None:
    # The same examples at each run, so the reach is a fact about the rules above and not
    # luck.
    OwedWatchMachine.reached.clear()
    fixed = settings(
        max_examples=200, stateful_step_count=30, deadline=None, derandomize=True, database=None
    )
    run_state_machine_as_test(OwedWatchMachine, settings=fixed)
    assert OwedWatchMachine.reached.keys() == REACHED
