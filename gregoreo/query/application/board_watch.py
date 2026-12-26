"""`BoardWatch`: since when, by the wall clock, the oldest notification owed has been overdue,
as `query` tells it on its status page.

What is overdue is `OwedWatch`'s rule, the one the gateway answers `/status` by. A page needs
two things more, and they are here: a time a person can read (the rule's own clock is
monotonic, whose numbers mean nothing outside the process), and how often a wait turned
overdue, so that an open page hears of each time once. No fact marks that moment.

The watch must be told only when the audit was read soundly to its end. Told the same summary
while the audit cannot be read, it would call the delivery overdue when `deliver` may be delivering.
A silence costs nothing: the wait goes on from its start, and is judged at the next summary.
"""

import time
from collections.abc import Callable
from typing import NamedTuple

from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.owed_watch import OwedWatch
from gregoreo.query.domain.shard_view import ShardView


class BoardWatch:
    """An `OwedWatch` with its clocks. `overdue` is as of the last summary, None unless
    the oldest is overdue; `crossings` counts the times it turned overdue.

    `clock` never goes back: ValueError from `told` if it does, and nothing is changed.
    """

    class Overdue(NamedTuple):
        """`oldest` is the LSN of the notification judged; `since` is when this process first
        saw it as the oldest, in wall milliseconds. Immutable, so a reader may keep it."""

        oldest: int
        since: int

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], int] = lambda: time.time_ns() // 1_000_000,
    ) -> None:
        self.overdue: BoardWatch.Overdue | None = None
        self.crossings = 0
        self._clock = clock
        self._wall = wall
        self._watch = OwedWatch()
        self._since = 0  # the wall time at which the wait began; says nothing before one

    def told(self, summary: Owed.Summary) -> bool:
        """`summary` is owed now. True if this summary turned the oldest overdue."""
        # Read once: between two reads the clock moves, and no wait would begin at 0.
        now = self._clock()
        self._watch.told(summary, now)
        # A wait of exactly 0 (`now - now`) began at this summary. The other option, to
        # compare the oldest with the last one here, is a second copy of the rule of when a wait
        # starts. Cost: a second summary at the same moment of the clock reads the wall again.
        if self._watch.waited(now) == 0:
            self._since = self._wall()
        was = self.overdue
        overdue = self._watch.state is OwedWatch.State.OVERDUE
        self.overdue = BoardWatch.Overdue(summary.oldest, self._since) if overdue else None
        crossed = overdue and was is None
        self.crossings += crossed
        return crossed


def still_overdue(view: ShardView, word: BoardWatch.Overdue | None) -> BoardWatch.Overdue | None:
    """`word` if it is about the oldest notification `view` owes, else None.

    The view moves on without the watch whenever entries are folded and the audit's end is
    not reached soundly: a long burst, a read that stopped short. The oldest judged may be
    delivered by then, and the view's oldest has waited for no time. Options were to clear
    the watch at each such fold (the wait would start again though the oldest never changed)
    or to compare when asked (this). Cost: every reader of the word must ask here.
    """
    oldest = view.oldest_owed()
    if word is None or oldest is None or oldest[0].lsn != word.oldest:
        return None
    return word
