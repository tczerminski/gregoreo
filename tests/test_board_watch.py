"""`BoardWatch`: since when, by the wall clock, the oldest notification owed has been overdue,
as `query` tells it on its board.

The rule is `OwedWatch`'s, the one the gateway answers `/status` by: overdue once the oldest
has been the same one for 60 seconds of the monotonic clock. `BoardWatch` adds what a page
needs: the wall time at which this process first saw that oldest, and how often a wait turned
overdue, so that a page that is open hears of each one once.

The word says which oldest it judged. The view and the watch can be out of step for a while (the
audit is behind, or cannot be read), and `still_overdue` drops a word about another oldest
than the view's: the board would else blame a notification that has waited for no time.

Two clocks that stand where the test puts them; nothing here waits.
"""

import importlib
import inspect
import time
from types import ModuleType

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.owed_watch import OwedWatch
from tests.audit_entries import (
    DB,
    config,
    delivered,
    delivery,
    firing,
    fold,
    quarantined,
    removed,
    resolved,
)
from tests.gateway_peers import Clock
from tests.hypothesis_profiles import examples

WALL = 1_765_000_000_000

ONE = Owed.Summary(1, 5)
NOTHING = Owed.Summary(0, 0)


class Wall:
    """The wall clock, in whole milliseconds, which stands where the test puts it."""

    def __init__(self, now: int) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


@pytest.fixture(scope="module")
def board_watch() -> ModuleType:
    return importlib.import_module("gregoreo.query.application.board_watch")


# The watch.


def test_a_new_watch_says_nothing(board_watch: ModuleType) -> None:
    watch = board_watch.BoardWatch(Clock(), Wall(1_000))
    assert (watch.overdue, watch.crossings) == (None, 0)


def test_sixty_seconds_of_one_oldest_are_overdue_and_not_a_moment_less(
    board_watch: ModuleType,
) -> None:
    clock, wall = Clock(), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)
    assert watch.told(ONE) is False
    assert (watch.overdue, watch.crossings) == (None, 0)
    clock.now = 59.999
    assert watch.told(ONE) is False
    assert (watch.overdue, watch.crossings) == (None, 0)
    # Since when the oldest was first seen, not when the wait became too long.
    clock.now, wall.now = 60.0, 99_000
    assert watch.told(ONE) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(oldest=5, since=1_000)
    assert watch.crossings == 1
    # It turned overdue once: a page that heard of it is not told again.
    clock.now, wall.now = 61.0, 100_000
    assert watch.told(ONE) is False
    assert watch.overdue == board_watch.BoardWatch.Overdue(oldest=5, since=1_000)
    assert watch.crossings == 1


def test_a_long_silence_with_the_same_oldest_after_it_is_overdue_at_once(
    board_watch: ModuleType,
) -> None:
    # The audit could not be read for 100 seconds, and nobody told the watch anything.
    clock, wall = Clock(), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)
    watch.told(ONE)
    clock.now, wall.now = 100.0, 101_000
    assert watch.told(ONE) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(5, 1_000)


def test_more_owed_behind_the_same_oldest_does_not_start_again(board_watch: ModuleType) -> None:
    clock, wall = Clock(), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)
    watch.told(ONE)
    clock.now, wall.now = 60.0, 61_000
    assert watch.told(Owed.Summary(3, 5)) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(5, 1_000)


def test_another_oldest_starts_the_wait_again_and_a_second_crossing_counts(
    board_watch: ModuleType,
) -> None:
    clock, wall = Clock(), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)
    watch.told(ONE)
    clock.now = 60.0
    assert watch.told(ONE) is True
    clock.now, wall.now = 70.0, 70_000
    assert watch.told(Owed.Summary(1, 6)) is False
    assert (watch.overdue, watch.crossings) == (None, 1)
    clock.now, wall.now = 129.999, 129_999
    assert watch.told(Owed.Summary(1, 6)) is False
    assert watch.overdue is None
    clock.now, wall.now = 130.0, 130_000
    assert watch.told(Owed.Summary(1, 6)) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(6, 70_000)
    assert watch.crossings == 2


def test_nothing_owed_ends_it(board_watch: ModuleType) -> None:
    clock, wall = Clock(), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)
    watch.told(ONE)
    clock.now = 60.0
    assert watch.told(ONE) is True
    clock.now = 61.0
    assert watch.told(NOTHING) is False
    assert (watch.overdue, watch.crossings) == (None, 1)
    # The same oldest again is another wait.
    clock.now, wall.now = 200.0, 200_000
    assert watch.told(ONE) is False
    clock.now = 259.999
    assert watch.told(ONE) is False
    assert watch.overdue is None
    clock.now = 260.0
    assert watch.told(ONE) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(5, 200_000)
    assert watch.crossings == 2


@pytest.mark.parametrize("refused", [ONE, Owed.Summary(1, 6), NOTHING], ids=str)
def test_a_clock_that_goes_back_is_refused_and_changes_nothing(
    board_watch: ModuleType, refused: Owed.Summary
) -> None:
    clock, wall = Clock(100.0), Wall(1_000)
    watch = board_watch.BoardWatch(clock, wall)

    def refuses(at: float) -> None:
        before = (watch.overdue, watch.crossings)
        back_to, wall_then = clock.now, wall.now
        clock.now, wall.now = at, 77_000
        with pytest.raises(ValueError, match="the clock went back"):
            watch.told(refused)
        assert (watch.overdue, watch.crossings) == before
        clock.now, wall.now = back_to, wall_then

    watch.told(ONE)
    refuses(99.0)
    # The wait that had begun goes on, from when it began.
    clock.now = 160.0
    assert watch.told(ONE) is True
    refuses(159.0)
    assert watch.told(ONE) is False
    assert watch.overdue == board_watch.BoardWatch.Overdue(5, 1_000)
    assert watch.crossings == 1


def test_one_word_has_one_time(board_watch: ModuleType) -> None:
    # A real clock moves on between two reads. Read twice, the time at which a wait began and
    # the time it is asked for differ, and the wait seems to have begun before.
    clock = iter([0.0, 60.0]).__next__
    watch = board_watch.BoardWatch(clock, Wall(1_000))
    assert watch.told(ONE) is False
    assert watch.told(ONE) is True
    assert watch.overdue == board_watch.BoardWatch.Overdue(5, 1_000)


def test_the_default_clocks_are_the_monotonic_and_the_wall(board_watch: ModuleType) -> None:
    watch = board_watch.BoardWatch()
    assert [watch.told(ONE), watch.told(ONE)] == [False, False]
    assert (watch.overdue, watch.crossings) == (None, 0)
    # The wall clock can be set back, which the watch would refuse.
    assert inspect.signature(board_watch.BoardWatch).parameters["clock"].default is time.monotonic
    # The other one, in milliseconds since the epoch.
    clock = Clock()
    watch = board_watch.BoardWatch(clock)
    earliest = time.time_ns() // 1_000_000
    watch.told(ONE)
    latest = time.time_ns() // 1_000_000
    clock.now = 60.0
    assert watch.told(ONE) is True
    assert type(watch.overdue.since) is int
    assert earliest <= watch.overdue.since <= latest


def test_it_is_the_gateway_s_watch(board_watch: ModuleType) -> None:
    assert board_watch.OwedWatch is OwedWatch


# Against `OwedWatch`, told the same words.

# (seconds later, how far the wall clock went meanwhile, the word). The wall can be set back.
type Step = tuple[float, int, Owed.Summary]

_WORDS = st.one_of(
    st.just(NOTHING),
    st.builds(Owed.Summary, st.integers(1, 3), st.sampled_from([5, 6, 0])),
    # Often the same oldest, or no wait would ever last. LSN 0 is the log's first fact.
    st.just(ONE),
    st.just(ONE),
    st.just(Owed.Summary(1, 0)),
    st.just(Owed.Summary(1, 0)),
)
_LATER = st.one_of(st.sampled_from([0.0, 0.001, 59.999, 60.0, 60.0]), st.floats(0.0, 200.0))
_STEPS = st.lists(st.tuples(_LATER, st.integers(-5_000, 200_000), _WORDS), max_size=25)

REACHED = {
    "overdue",
    "overdue, and still so at the next word",
    "overdue a second time",
    "another oldest while overdue",
    "nothing owed while overdue",
    "overdue from LSN 0",
}


def _agrees(board_watch: ModuleType, steps: list[Step]) -> set[str]:
    """Holds a `BoardWatch` to an `OwedWatch` at each step; what the steps reached."""
    clock, wall = Clock(), Wall(WALL)
    watch, reference = board_watch.BoardWatch(clock, wall), OwedWatch()
    crossings, since = 0, 0
    reached: set[str] = set()
    for later, passed, summary in steps:
        clock.now += later
        # At one moment of the one clock the other stands too: which of two words at the same
        # moment gave the time then makes no difference, and none is asserted.
        wall.now += passed if later else 0
        was = reference.state is OwedWatch.State.OVERDUE
        reference.told(summary, clock.now)
        overdue = reference.state is OwedWatch.State.OVERDUE
        if reference.waited(clock.now) == 0:
            since = wall.now
        crossings += overdue and not was

        assert watch.told(summary) is (overdue and not was)
        expected = board_watch.BoardWatch.Overdue(summary.oldest, since) if overdue else None
        assert watch.overdue == expected
        assert watch.crossings == crossings

        if overdue:
            reached.add("overdue, and still so at the next word" if was else "overdue")
            if crossings > 1:
                reached.add("overdue a second time")
            if summary.oldest == 0:
                reached.add("overdue from LSN 0")
        elif was:
            reached.add(f"{'another oldest' if summary.count else 'nothing owed'} while overdue")
    return reached


@given(steps=_STEPS)
@settings(max_examples=examples(100), deadline=None)
def test_it_agrees_with_the_watch_at_every_step(board_watch: ModuleType, steps: list[Step]) -> None:
    for what in sorted(_agrees(board_watch, steps)):
        event(what)


def test_the_steps_reach_every_way_into_overdue_and_out_of_it(board_watch: ModuleType) -> None:
    # The same examples at each run, so the reach is a fact about the strategies and not luck.
    reached: set[str] = set()

    @given(steps=_STEPS)
    @settings(max_examples=200, deadline=None, derandomize=True, database=None)
    def agrees(steps: list[Step]) -> None:
        reached.update(_agrees(board_watch, steps))

    agrees()
    assert reached == REACHED


# The word and the view.

TWO = (config(1, "cpu@v1"), firing(2), firing(3, group=DB))


def test_a_word_about_the_view_s_oldest_stands(board_watch: ModuleType) -> None:
    word = board_watch.BoardWatch.Overdue(2, WALL)
    assert board_watch.still_overdue(fold(*TWO), word) is word


def test_the_word_is_about_the_decision_and_not_the_opening_of_its_alert(
    board_watch: ModuleType,
) -> None:
    # The alert opened at LSN 2, and people were told; its closing at LSN 4 is what is owed.
    closing = fold(config(1, "cpu@v1"), firing(2), delivered(3, delivery(2)), resolved(4))
    # A removed check's closing has no opening at all.
    closed_by_removal = fold(config(1, "cpu@v1"), firing(2), config(3), removed(3))
    for view, oldest, other in ((closing, 4, 2), (closed_by_removal, 3, 2)):
        word = board_watch.BoardWatch.Overdue(oldest, WALL)
        assert board_watch.still_overdue(view, word) is word
        assert board_watch.still_overdue(view, board_watch.BoardWatch.Overdue(other, WALL)) is None


def test_a_word_about_another_oldest_is_no_word(board_watch: ModuleType) -> None:
    # Delivered since: the oldest is LSN 3, which nobody has judged.
    view = fold(*TWO, delivered(4, delivery(2)))
    assert board_watch.still_overdue(view, board_watch.BoardWatch.Overdue(2, WALL)) is None
    # Nor does a word about a later one say anything of the oldest.
    for other in (3, 7):
        word = board_watch.BoardWatch.Overdue(other, WALL)
        assert board_watch.still_overdue(fold(*TWO), word) is None


def test_no_word_with_nothing_owed(board_watch: ModuleType) -> None:
    superseded = fold(config(1, "cpu@v1"), firing(2), quarantined(4, failed_lsn=2))
    word = board_watch.BoardWatch.Overdue(2, WALL)
    assert board_watch.still_overdue(superseded, word) is None
    assert board_watch.still_overdue(superseded, None) is None


def test_no_word_stays_no_word(board_watch: ModuleType) -> None:
    assert board_watch.still_overdue(fold(*TWO), None) is None


def test_an_oldest_at_lsn_0_is_told_from_nothing_owed(board_watch: ModuleType) -> None:
    # 0 is the LSN of the log's first fact, and the number a summary has with nothing owed.
    word = board_watch.BoardWatch.Overdue(0, WALL)
    assert board_watch.still_overdue(fold(), word) is None
    assert board_watch.still_overdue(fold(firing(0)), word) is word
