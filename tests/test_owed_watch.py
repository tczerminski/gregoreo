"""`OwedWatch`: for how long the oldest notification owed has been the same one.

The gateway is told how many notifications `ingest` owes and the oldest one's fact, and
nothing of when any was decided. So it watches: the wait starts when something is owed, and
again whenever the oldest changes. A count that goes down says that something was
delivered, and not that the oldest was, so it starts nothing: one that never goes out would
else stay hidden for as long as others do. From 60 seconds on the wait is overdue. Each edge
is here; tests/test_owed_watch_machine.py compares it with a model over random histories.

Its time is what it is given: no clock is read.
"""

import pytest

from gregoreo.facts.domain.owed import Owed
from gregoreo.gateway.domain.owed_watch import LIMIT_SECONDS, OwedWatch

NOTHING = OwedWatch.State.NOTHING_OWED
WAITING = OwedWatch.State.WAITING
OVERDUE = OwedWatch.State.OVERDUE

# (told at, count, oldest) and then what is known at that moment: (state, waited).
type Step = tuple[tuple[float, int, int], tuple[OwedWatch.State, float | None]]

HISTORIES: dict[str, list[Step]] = {
    "it-waits-until-it-is-overdue-and-another-oldest-starts-it-again": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((59.0, 3, 10), (WAITING, 59.0)),
        ((60.0, 3, 10), (OVERDUE, 60.0)),
        ((61.0, 2, 10), (OVERDUE, 61.0)),
        ((62.0, 2, 12), (WAITING, 0.0)),
        ((63.0, 0, 0), (NOTHING, None)),
    ],
    "a-moment-before-the-limit": [
        ((0.0, 1, 10), (WAITING, 0.0)),
        ((59.999, 1, 10), (WAITING, 59.999)),
        ((60.0, 1, 10), (OVERDUE, 60.0)),
    ],
    "overdue-stays-so": [
        ((0.0, 1, 10), (WAITING, 0.0)),
        ((75.0, 1, 10), (OVERDUE, 75.0)),
        ((600.0, 1, 10), (OVERDUE, 600.0)),
    ],
    "a-rising-count-does-not-start-it-again": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((30.0, 4, 10), (WAITING, 30.0)),
        ((60.0, 5, 10), (OVERDUE, 60.0)),
        ((61.0, 500, 10), (OVERDUE, 61.0)),
    ],
    "a-falling-count-does-not-start-it-again": [
        ((0.0, 500, 10), (WAITING, 0.0)),
        ((30.0, 400, 10), (WAITING, 30.0)),
        ((59.0, 300, 10), (WAITING, 59.0)),
        ((60.0, 200, 10), (OVERDUE, 60.0)),
        ((61.0, 1, 10), (OVERDUE, 61.0)),
    ],
    # The oldest never goes out; every 20 seconds another is decided, and delivered.
    "one-that-is-stuck-while-others-go-out": [
        ((0.0, 1, 267), (WAITING, 0.0)),
        ((10.0, 2, 267), (WAITING, 10.0)),
        ((20.0, 1, 267), (WAITING, 20.0)),
        ((30.0, 2, 267), (WAITING, 30.0)),
        ((40.0, 1, 267), (WAITING, 40.0)),
        ((50.0, 2, 267), (WAITING, 50.0)),
        ((60.0, 1, 267), (OVERDUE, 60.0)),
        ((70.0, 2, 267), (OVERDUE, 70.0)),
        ((80.0, 1, 267), (OVERDUE, 80.0)),
    ],
    "a-new-oldest-with-the-same-count": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((59.0, 3, 11), (WAITING, 0.0)),
        ((118.0, 3, 11), (WAITING, 59.0)),
        ((119.0, 3, 11), (OVERDUE, 60.0)),
        ((120.0, 3, 12), (WAITING, 0.0)),
    ],
    "a-new-oldest-with-a-lower-count": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((60.0, 2, 11), (WAITING, 0.0)),
    ],
    # More was decided than delivered: the count alone would say that nothing moves.
    "a-new-oldest-with-a-higher-count": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((60.0, 9, 11), (WAITING, 0.0)),
    ],
    # A check failed again, earlier: `ingest` started anew and owes otherwise.
    "a-lower-oldest": [
        ((0.0, 3, 10), (WAITING, 0.0)),
        ((60.0, 3, 9), (WAITING, 0.0)),
    ],
    "nothing-owed-forgets-the-wait": [
        ((0.0, 1, 10), (WAITING, 0.0)),
        ((60.0, 1, 10), (OVERDUE, 60.0)),
        ((61.0, 0, 0), (NOTHING, None)),
        ((62.0, 0, 0), (NOTHING, None)),
        ((63.0, 1, 10), (WAITING, 0.0)),
        ((122.0, 1, 10), (WAITING, 59.0)),
    ],
    # The log's first fact has LSN 0, the number that stands for no oldest: only the count
    # says that something is owed.
    "the-first-fact-of-the-log": [
        ((0.0, 0, 0), (NOTHING, None)),
        ((10.0, 1, 0), (WAITING, 0.0)),
        ((70.0, 1, 0), (OVERDUE, 60.0)),
        ((71.0, 0, 0), (NOTHING, None)),
        ((72.0, 1, 0), (WAITING, 0.0)),
    ],
    # Where a machine's monotonic clock stands is arbitrary.
    "a-clock-that-starts-anywhere": [
        ((-100.0, 1, 10), (WAITING, 0.0)),
        ((-41.0, 1, 10), (WAITING, 59.0)),
        ((-40.0, 1, 10), (OVERDUE, 60.0)),
        ((1_000_000.0, 1, 11), (WAITING, 0.0)),
        ((1_000_060.0, 1, 11), (OVERDUE, 60.0)),
    ],
    "several-words-at-one-moment": [
        ((5.0, 3, 10), (WAITING, 0.0)),
        ((5.0, 3, 11), (WAITING, 0.0)),
        ((65.0, 3, 11), (OVERDUE, 60.0)),
        ((65.0, 2, 12), (WAITING, 0.0)),
        ((65.0, 0, 0), (NOTHING, None)),
    ],
}


def test_the_limit_is_a_minute() -> None:
    assert LIMIT_SECONDS == 60


@pytest.mark.parametrize("history", HISTORIES.values(), ids=HISTORIES)
def test_the_wait_and_the_state_after_each_word(history: list[Step]) -> None:
    watch = OwedWatch()
    for (now, count, oldest), expected in history:
        watch.told(Owed.Summary(count, oldest), now)
        assert (watch.state, watch.waited(now)) == expected, now


def test_before_any_word_nothing_is_owed() -> None:
    watch = OwedWatch()
    assert (watch.state, watch.waited(0.0), watch.waited(1_000.0)) == (NOTHING, None, None)


def test_the_wait_goes_on_between_two_words() -> None:
    watch = OwedWatch()
    watch.told(Owed.Summary(3, 10), 10.0)
    assert [watch.waited(now) for now in (10.0, 40.5, 85.0, 40.5)] == [0.0, 30.5, 75.0, 30.5]
    watch.told(Owed.Summary(3, 10), 50.0)  # asking has moved nothing
    assert (watch.state, watch.waited(50.0)) == (WAITING, 40.0)


BEFORE = {
    "nothing-owed": (Owed.Summary(0, 0), 100.0, NOTHING, [None, None]),
    "waiting": (Owed.Summary(3, 10), 59.0, WAITING, [59.0, 159.0]),
    "overdue": (Owed.Summary(3, 10), 75.0, OVERDUE, [75.0, 175.0]),
}


@pytest.mark.parametrize(("last", "at", "state", "waited"), BEFORE.values(), ids=BEFORE)
@pytest.mark.parametrize(
    "summary",
    [
        *(Owed.Summary(3, 10), Owed.Summary(4, 10), Owed.Summary(2, 10)),
        *(Owed.Summary(3, 12), Owed.Summary(0, 0)),
    ],
    ids=["the-same", "more", "fewer", "another-oldest", "nothing"],
)
def test_a_clock_that_goes_back_is_refused_and_changes_nothing(
    last: Owed.Summary,
    at: float,
    state: OwedWatch.State,
    waited: list[float | None],
    summary: Owed.Summary,
) -> None:
    watch = OwedWatch()
    watch.told(last, 0.0)
    watch.told(last, at)
    for earlier in (at - 0.001, 0.0, -1.0):
        with pytest.raises(ValueError, match="back"):
            watch.told(summary, earlier)
        with pytest.raises(ValueError, match="back"):
            watch.waited(earlier)
        assert watch.state is state
        assert [watch.waited(at), watch.waited(at + 100)] == waited
    # Both times are in the reason: by how much it went back is the first thing to know.
    with pytest.raises(ValueError, match=rf"{at}.*-1\.0"):
        watch.told(summary, -1.0)
    # Nor has it kept the refused word: the last one, told again, is no change.
    watch.told(last, at)
    assert (watch.state, watch.waited(at)) == (state, waited[0])
