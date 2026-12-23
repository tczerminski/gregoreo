"""The status board's store: one real audit holding every state the shard
explorer's pages must answer for, built the way `ingest` writes it.

- `hot` (0.9), `warm` (0.5) and `slow` (0.9, debounce 3 samples, resolve
  debounce 2) over `temp`, per host; `nanny` (NanBuggy), quarantined by a
  NaN on host a while its alerts fire (FROZEN);
- `patient` (0.9, debounce 10 samples, resolve debounce 4, max_gap 30 s)
  and `minute` (0.9, debounce 60000 ms of data time): host e's story, a
  wait longer than a marble diagram's cap (its middle elided, a NaN in
  it), a Duration debounce at 15 s steps, and a gap past `max_gap`;
- host a climbs: `slow` waits (PENDING) and fires, then resolves through
  RESOLVING, and fires again later (two edges and a second episode);
- host d flaps: `FLAPS` outages, each a FIRING and an OK of `hot` and
  `warm` (a run of resolved episodes of one group to collapse);
- then the pager goes down: decisions on b, the script label and the long
  label are not sent (a delivery problem with impact). `nanny` fires on
  them first, and is quarantined after (a NaN on a): alerts both FROZEN
  and not notified, which the delivery banner still counts. `slow` on b
  fires behind it;
- then host e (`E_STORY`): every check that sees it fires and resolves
  with the pager still down (resolved episodes whose decisions were not
  sent), `patient` and `minute` among them;
- a backfill: data times a year behind the writer's wall clock, so a page
  that mixes the two clocks shows it.

Hostile labels: `host="c<script>alert(1)</script>"`, a 200-character host,
and NaN samples. Errors are words without articles ("pager down", "bug
in nanny"): the page's own words are audited for sentences
(tests/board_tools.py, `sentences`), and data texts are the store's, not the
page's.

Every data time is a whole second, so the marble engine's `t:` row
(seconds, tests/marble.py) holds them exactly.
"""

import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any, override

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.checks.debounce import Duration, Samples
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.problems import StatusView
from gregoreo.ingest.application.config import Config
from gregoreo.ingest.application.delivery import NotifierUnavailable
from tests.explain_store import TEMP, WALL, NanBuggy, Receipts, hot, nanny, shard_config, warm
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
E = {"__name__": "temp", "host": "e"}


def slow() -> Check:
    """A check with both debounces: PENDING and RESOLVING exist as phases."""
    return Check("slow", TEMP, 0.9, Samples(3), Samples(2), independent_by=["host"])


SLOW_SPEC = "threshold 0.9, debounce 3, resolve_debounce 2"
"""`slow` in the words of a check file (the marble `check:` row)."""

MAX_GAP = 30_000


def patient() -> Check:
    """A wait longer than a marble diagram shows: ten samples above to fire,
    four at or below to resolve, and a gap past 30 s breaks its input."""
    return Check("patient", TEMP, 0.9, Samples(10), Samples(4), MAX_GAP, independent_by=["host"])


PATIENT_SPEC = "threshold 0.9, debounce 10, resolve_debounce 4, max_gap 30000ms"


def minute() -> Check:
    """A Duration debounce: a minute of data time above, at 15 s steps."""
    return Check("minute", TEMP, 0.9, Duration(60_000), independent_by=["host"])


MINUTE_SPEC = "threshold 0.9, debounce 60000ms"

NAN_AT = 2
"""Where host e's NaN sits in its story: the third sample, inside the stretch
a diagram of `patient`'s opening elides (it keeps the first two)."""
GAP_STEPS = 5
"""Host e's last sample comes this many steps after the one before it: 75 s,
past `patient`'s max_gap (30 s)."""
E_STORY = (0.3,) + (0.95,) * (NAN_AT - 1) + (math.nan,) + (0.95,) * (12 - (NAN_AT - 1)) + (0.2,) * 4
"""Host e: one sample at or below (where `patient`'s wait begins), twelve
above with a NaN among them (`patient` fires on the tenth), four below
(it resolves on the fourth), then, after the gap, one more below."""


def board_config() -> Config:
    """A config that defines every version the board runs."""
    return shard_config(hot(), warm(), nanny(), slow(), patient(), minute())


class Pager(Receipts):
    """Receipts while up, NotifierUnavailable("pager down") while down."""

    def __init__(self) -> None:
        self.up = True

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        if not self.up:
            raise NotifierUnavailable("pager down")
        return super().notify(notification)


def board_store(
    data: Path, status: list[StatusView] | None = None
) -> dict[str, list[tuple[int, float]]]:
    """Writes the board's audit and series; returns each host's samples, in
    order, as written (the marble engine's input). `status`, when given,
    receives ingest's own status view as the store closes (what `/status`
    shows): the reference the board's counts are held to."""
    pager = Pager()
    written: dict[str, list[tuple[int, float]]] = {}
    clock = iter(range(WALL, WALL + 10_000_000, 1_000))
    with open_disk_store(
        data,
        [hot(), warm(), NanBuggy(), slow(), patient(), minute()],
        pager,
        lambda: next(clock),
    ) as store:

        def put(labels: Mapping[str, Any], at: int, value: float) -> None:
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
        pager.up = False  # every decision from here on waits
        for row, value in enumerate((0.97, 0.98, 0.99)):  # b fires hot, warm, nanny; slow after 3
            put(B, t, value)
            put(SCRIPT, t, value)
            put(LONG, t, value)
            t += STEP
            if row == 0:
                # nanny raises: quarantined, its alerts frozen, three of them
                # not notified either.
                put(A, t, math.nan)
                t += STEP
        for value in E_STORY:  # e: every check fires and resolves, unsent
            put(E, t, value)
            t += STEP
        t += (GAP_STEPS - 1) * STEP
        put(E, t, 0.2)  # past patient's max_gap
        if status is not None:
            status.append(store.status_view())
    return written
