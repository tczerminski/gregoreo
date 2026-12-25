"""`OwedWatch`: for how long something has been owed with no sign of a delivery.

No fact says that nobody delivers: a `deliver` that is not there reports nothing. Options
were a fact that `ingest` writes after a while (its clock would then decide a fact, and a
replay could not decide it again), a second reader of the audit, or this: the gateway is
told what is owed at each acknowledgement anyway, and sees that it stands still. Cost: it
is the gateway's own observation, kept in memory and gone with it. docs/adr/0038 has the
rule, gregoreo/gateway/README.md the diagram.

Its time is what it is given: no clock is read.
"""

import math
from enum import Enum

from gregoreo.facts.domain.owed import Owed

# From how many seconds on a wait is overdue.
#
# `deliver` looks for something to send every 200 ms, so a minute with no progress is no
# busy moment. Shorter would call a restart of `deliver` a failure; longer leaves people
# without their alerts, and nobody told, for longer. What would change it: a receiver that
# needs a minute for one portion.
LIMIT_SECONDS = 60


class OwedWatch:
    """Told what is owed, each time with the time, it knows how long that has stood still.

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
        self._last = Owed.Summary(0, 0)
        self._told_at = -math.inf  # before any time there is
        self._since = 0.0  # when the wait began; says nothing while nothing is owed

    def told(self, summary: Owed.Summary, now: float) -> None:
        """`summary` is owed at `now`. Every transition is here.

        The wait starts again at each sign of a delivery: another oldest, or a lower count.
        Options were the oldest alone (it stands still while the many notifications of one
        LSN go out in portions), any change of the count (it also rises, with every alert
        decided while nobody delivers, and the wait would never end) or these two. Cost: as
        many decided as delivered between two words, at one oldest, look like a standstill.
        """
        waited = self.waited(now)
        if summary.count == 0:
            self.state = OwedWatch.State.NOTHING_OWED
        elif (
            waited is None
            or summary.oldest != self._last.oldest
            or summary.count < self._last.count
        ):
            self.state = OwedWatch.State.WAITING
            self._since = now
        elif waited >= LIMIT_SECONDS:
            self.state = OwedWatch.State.OVERDUE
        self._last, self._told_at = summary, now

    def waited(self, now: float) -> float | None:
        """The seconds from the start of the wait to `now`; None if nothing is owed."""
        if now < self._told_at:
            raise ValueError(f"the clock went back, from {self._told_at} to {now}")
        return None if self.state is OwedWatch.State.NOTHING_OWED else now - self._since
