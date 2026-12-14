"""The status board's store: one real audit holding every state the shard
explorer's pages must answer for, built the way `ingest` writes it.

- `hot` (0.9), `warm` (0.5) and `slow` (0.9, debounce 3 samples, resolve
  debounce 2) over `temp`, per host; `nanny` (NanBuggy), quarantined by a
  NaN on host a while its alert on a fires (FROZEN);
- host a climbs: `slow` waits (PENDING) and fires, then resolves through
  RESOLVING, and fires again later (two edges and a second episode);
- host d flaps: `FLAPS` outages, each a FIRING and an OK of `hot` and
  `warm` (a run of resolved episodes of one group to collapse);
- then the pager goes down: decisions on b, the script label and the long
  label are not sent (a delivery problem with impact), and `slow` on b
  fires behind it;
- a backfill: data times a year behind the writer's wall clock, so a page
  that mixes the two clocks shows it.

Hostile labels: `host="c<script>alert(1)</script>"`, a 200-character host,
and a NaN sample. Errors are words without articles ("pager down", "bug
in nanny"): the page's own words are audited for sentences
(tests/board_tools.py, `sentences`), and data texts are the store's, not the
page's.

Every data time is a whole second, so the marble engine's `t:` row
(seconds, tests/marble.py) holds them exactly.
"""

import math
from pathlib import Path

from gregoreo.application.delivery import NotifierUnavailable
from gregoreo.domain.checks import ThresholdCheck
from gregoreo.domain.checks.debounce import Samples
from tests.explain_store import TEMP, WALL, NanBuggy, Receipts, hot, nanny, tenant, warm
from tests.stores import open_disk_store

T0 = 1_734_000_000_000
"""The first sample's data time: a year before the writer's clock (WALL)."""
STEP = 15_000
FLAPS = 6
"""Outages of host d: each opens and closes one episode of hot and of warm."""

A = {"__name__": "temp", "host": "a"}
B = {"__name__": "temp", "host": "b"}
SCRIPT = {"__name__": "temp", "host": "c<script>alert(1)</script>"}
D = {"__name__": "temp", "host": "d"}
LONG = {"__name__": "temp", "host": "l" * 200}


def slow() -> ThresholdCheck:
    """A check with both debounces: PENDING and RESOLVING exist as phases."""
    return ThresholdCheck("slow", TEMP, 0.9, Samples(3), Samples(2), independent_by=["host"])


SLOW_SPEC = "threshold 0.9, debounce 3, resolve_debounce 2"
"""`slow` in the words of a check file (the marble `check:` row)."""


def board_config():
    """A config that defines every version the board runs."""
    return tenant(hot(), warm(), nanny(), slow())


class Pager(Receipts):
    """Receipts while up, NotifierUnavailable("pager down") while down."""

    def __init__(self) -> None:
        self.up = True

    def notify(self, notification):
        if not self.up:
            raise NotifierUnavailable("pager down")
        return super().notify(notification)


def board_store(data: Path) -> dict[str, list[tuple[int, float]]]:
    """Writes the board's audit and series; returns each host's samples, in
    order, as written (the marble engine's input)."""
    pager = Pager()
    written: dict[str, list[tuple[int, float]]] = {}
    clock = iter(range(WALL, WALL + 10_000_000, 1_000))
    with open_disk_store(
        data, [hot(), warm(), NanBuggy(), slow()], pager, lambda: next(clock)
    ) as store:

        def put(labels: dict, at: int, value: float) -> None:
            store.append(labels, at, value)
            written.setdefault(labels["host"], []).append((at, value))

        t = T0
        # a climbs: warm fires early, slow waits three samples, hot fires.
        for value in (0.3, 0.6, 0.95, 0.96, 0.97, 0.98, 0.5, 0.95, 0.2, 0.2, 0.3):
            put(A, t, value)
            put(B, t, 0.3)
            t += STEP
        for value in (0.95, 0.96, 0.97, 0.99):  # slow fires on a again
            put(A, t, value)
            t += STEP
        for _ in range(FLAPS):  # d flaps
            put(D, t, 0.99)
            put(D, t + STEP, 0.1)
            t += 2 * STEP
        put(A, t, math.nan)  # nanny raises: quarantined, a's alert frozen
        t += STEP
        pager.up = False  # every decision from here on waits
        for value in (0.97, 0.98, 0.99):  # b fires hot and warm, slow after 3
            put(B, t, value)
            put(SCRIPT, t, value)
            put(LONG, t, value)
            t += STEP
    return written
