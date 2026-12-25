"""`OwedWatch`: for how long the oldest notification owed has been the same one.

No fact says that nobody delivers: a `deliver` that is not there reports nothing. Options
were a fact that `ingest` writes after a while (its clock would then decide a fact, and a
replay could not decide it again), or this: a process that learns what is owed anyway sees
that the oldest does not go. The gateway is told it at each acknowledgement, `query` knows it
each time it has read the audit to its end. The rule and its limit are among the facts, so
that `/status` and the status page judge a wait alike. Cost: each process keeps a watch of its
own, in memory and gone with it, and a wait starts when its own process first sees the oldest.
So the two can differ by as much as those moments do: the gateway sees a notification decided
without a frame of its own only at its next acknowledgement, and a restart of either process
starts its wait again. docs/adr/0038 has the rule, gregoreo/gateway/README.md the diagram.

Its time is what it is given: no clock is read.
"""

import math
from enum import Enum

from gregoreo.facts.domain.owed import Owed

# From how many seconds on a wait is overdue.
#
# `deliver` looks for something to send every 200 ms, and sends the oldest first, so an
# oldest that stays for a minute is no busy moment. Shorter would call a restart of
# `deliver` a failure; longer leaves people without their alerts, and nobody told, for
# longer. What would change it: a receiver that needs a minute for the notifications of
# one LSN.
LIMIT_SECONDS = 60


class OwedWatch:
    """Told what is owed, each time with the time, it knows how long the oldest has been
    the same.

    The time never goes back: ValueError for a `now` before the last word's, and nothing
    is changed.
    """

    class State(Enum):
        """As of the last word."""

        NOTHING_OWED = "nothing owed"
        WAITING = "waiting"
        OVERDUE = "overdue"

    def __init__(self) -> None:
        self.state = OwedWatch.State.NOTHING_OWED
        self._oldest = 0  # as of the last word; says nothing while nothing is owed
        self._told_at = -math.inf  # before any time there is
        self._since = 0.0  # when the wait began; says nothing while nothing is owed

    def told(self, summary: Owed.Summary, now: float) -> None:
        """`summary` is owed at `now`. Every transition is here.

        The wait starts again only when the oldest is another one. Options were a lower count
        as well (something was delivered then, but not that the oldest was: one that never
        goes out stays hidden for as long as others do) or this. Cost: overdue while the many
        notifications of one LSN take over a minute to go out, as after a drop of thousands
        of hosts. That ends by itself.
        """
        waited = self.waited(now)
        if summary.count == 0:
            self.state = OwedWatch.State.NOTHING_OWED
        elif waited is None or summary.oldest != self._oldest:
            self.state = OwedWatch.State.WAITING
            self._since = now
        elif waited >= LIMIT_SECONDS:
            self.state = OwedWatch.State.OVERDUE
        self._oldest, self._told_at = summary.oldest, now

    def waited(self, now: float) -> float | None:
        """The seconds from the start of the wait to `now`; None if nothing is owed."""
        if now < self._told_at:
            raise ValueError(f"the clock went back, from {self._told_at} to {now}")
        return None if self.state is OwedWatch.State.NOTHING_OWED else now - self._since
