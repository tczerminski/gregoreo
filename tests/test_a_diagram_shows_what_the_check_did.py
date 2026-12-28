"""An alert's diagram shows what its check did: every column is a sample that the check judged, with
the count and the phase that it gave it.

The diagram is a fold of the samples that the log has, and a check does not judge all of them. It
judges none from before its definition, none after the definition that replaced it or its removal,
and none from the sample that broke it. Nor does a fold know a wait that began before its first
sample. Where what the check did cannot be known, no diagram is drawn, and the page says why.

Some histories are told by hand. In the rest a model judges the samples beside the store. It is
written here from the rules of gregoreo/facts/docs/checks.md and shares no code with the check.

Host `a` has two cores and one alert for both. Each core has a clock of its own.
"""

import json
import math
import shutil
import tempfile
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, override

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import Recorded, SampleAppended, SeriesDropped
from gregoreo.facts.domain.checks import (
    Check,
    Debounce,
    Duration,
    InvalidDefinition,
    Samples,
    canonical,
    check_of,
)
from gregoreo.facts.domain.layout import Layout
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store_over
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query import open_series_cache
from gregoreo.query.application.alert_page import fitted
from gregoreo.query.application.chart import LogRefused, Selector, SeriesPass
from gregoreo.query.application.judged_samples import JudgedSamples, judged_samples
from gregoreo.query.application.series_cache import SeriesCache
from tests.alert_diagrams import Column, drawn_in, withheld_in
from tests.board_tools import Node, tree
from tests.bundling import change
from tests.explain_store import WALL, Receipts
from tests.hypothesis_profiles import examples
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store

BREAKS = 0.666
"""The check raises at a sample with this value, and at a drop with the note `BREAKING`."""
BREAKING = "it breaks the check"
START_AFTER = "samples read start after its wait"


class _Fragile(Check):
    breaks_at: int | None = None
    """The LSN of a sample that it raises at too, whatever its value."""

    @override
    def apply(self, entry: Recorded) -> None:
        if entry.lsn == self.breaks_at and isinstance(entry.event, SampleAppended):
            raise MemoryError("a sample that it had judged")
        match entry.event:
            case SampleAppended(sample=sample) if sample.value == BREAKS:
                raise ZeroDivisionError("a sample")
            case SeriesDropped(note=note) if note == BREAKING:
                raise ZeroDivisionError("a drop")
        super().apply(entry)


def _fragile(definition: bytes, breaks_at: int | None = None) -> Check:
    of = check_of(definition)
    check = _Fragile(
        of.name,
        of.matcher,
        of.threshold,
        of.debounce,
        of.resolve_debounce,
        of.max_gap,
        of.independent_by,
    )
    check.breaks_at = breaks_at
    return check


def _up(
    threshold: float,
    debounce: Debounce | None = None,
    resolve: Debounce | None = None,
    max_gap: int | None = None,
) -> bytes:
    matcher = {"__name__": "up"}
    return canonical(Check("up", matcher, threshold, debounce, resolve, max_gap, ["host"]))


@dataclass(frozen=True)
class Drop:
    core: int
    note: str = "the core is gone"


@dataclass(frozen=True)
class Crash:
    """The store dies, and the check raises as the next start gives it the log again: at a sample
    that it judged while it ran. `back`: which one, from the last."""

    back: int


SEGMENT = 1 << 16
REMOVED, RESTART, ROLL = "removed", "restart", "roll"

type Step = tuple[int, int, float] | bytes | Drop | Crash | str
"""A sample (the core, the time by its clock in ms, the value), a definition, a drop, a crash, or
one of the three words."""


class _Shard:
    """A store that the steps are done to."""

    def __init__(self, data: Path) -> None:
        self.data = data
        self.store = self._opened()
        self.filled = 0
        self.again: list[int] = []
        """The samples that a start after a crash gives the check again: those since its
        definition, or since the last roll or orderly end, which leaves a snapshot."""

    def _opened(self, held: Sequence[bytes] = (), breaks_at: int | None = None) -> TimeSeriesStore:
        made = partial(_fragile, breaks_at=breaks_at)
        checks = [made(definition) for definition in held]
        return open_disk_store(
            self.data, checks, Receipts(), lambda: WALL, segment_size=SEGMENT, check_of=made
        )

    def do(self, step: Step) -> int | None:
        """The LSN of the sample, if it is one, or of the one that a start broke at."""
        match step:
            case bytes():
                change(self.store, {"up": step})
                self.again = []
            case Crash(back):
                return self._crashed(back)
            case Drop(core, note):
                self.store.drop_series({"core": str(core)}, note)
            case (core, at, value):
                labels = {"__name__": "up", "host": "a", "core": str(core)}
                lsn = self.store.append(labels, at, value)
                assert lsn is not None
                self.again.append(lsn)
                return lsn
            case "removed":
                change(self.store, {"up": None})
            case "roll":
                # Full of another metric, as no other step comes near to filling it.
                labels = {"__name__": "other"}
                full = range(self.filled, self.filled + SEGMENT // 16)
                self.store.append_batch([(labels, at, 0.1) for at in full])
                self.store.roll_and_retain()
                self.filled = full.stop
                self.again = []
            case _:
                held = self._held()
                self.store.close()
                self.store = self._opened(held)
                self.again = []
        return None

    def _held(self) -> list[bytes]:
        return [entry.event.definition for entry in self.store.defined()]

    def _crashed(self, back: int) -> int | None:
        held = self._held()
        breaks_at = None
        if held and self.again and not self.store.quarantined:
            breaks_at = self.again[-1 - back % len(self.again)]
        # Copied before the store closes, so with no snapshot of its end.
        left = self.data.with_name(f"{self.data.name}-crashed")
        shutil.copytree(self.data, left)
        self.store.close()
        self.data = left
        self.store = self._opened(held, breaks_at)
        assert breaks_at is None or self.store.quarantined
        return breaks_at


@dataclass
class Page:
    """What is told of one alert."""

    answer: dict[str, Any]
    section: Node
    chart: dict[str, Any]


def _pages(data: Path) -> list[Page]:
    """Each alert, the oldest first."""
    found = []
    with query_of(data) as live:
        for episode in reversed(answer_of(caught_up(live), "/api/checks/up")["episodes"]):
            key, lsn = episode["group_key"], episode["opened"]["lsn"]
            section = tree(page_of(live, f"/alerts/up/{key}/{lsn}")).by_id("marbles")
            asked = f"check=up&group_key={key}&opening_lsn={lsn}"
            found.append(
                Page(
                    answer_of(live, f"/api/alerts/up/{key}/{lsn}"),
                    section,
                    answer_of(live, f"/api/series?{asked}"),
                )
            )
    return found


def _after(data: Path, steps: Sequence[Step]) -> list[Page]:
    shard = _Shard(data)
    try:
        for step in steps:
            shard.do(step)
    finally:
        shard.store.close()
    return _pages(shard.data)


def _line(section: Node, edge: str) -> str | None:
    drawn = drawn_in(section, edge)
    return None if drawn is None else " | ".join(" ".join(column) for column in drawn[1])


# --- by hand ----------------------------------------------------------------------------


def _core_0(*samples: tuple[int, float]) -> list[Step]:
    """Its samples, each by its second."""
    return [(0, second * 1_000, value) for second, value in samples]


FIRED = "0.1 . OK . | 0.9 . FIRE ●"
CLOSED = f"{FIRED} | 0.1 . OK ○"

# What was done, and the diagrams of the first alert: the opening's and the resolving's.
STORIES: dict[str, tuple[list[Step], str, str | None]] = {
    "broken by a sample": (
        [
            _up(0.5, Samples(3)),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.9), (15, 0.9), (20, BREAKS)),
            *_core_0((25, 0.1), (30, 0.1), (35, 0.9)),
        ],
        "0.1 . OK . | 0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●",
        None,
    ),
    "broken by a drop of the other core": (
        [
            _up(0.5),
            *_core_0((0, 0.1)),
            (1, 0, 0.1),
            *_core_0((5, 0.9)),
            Drop(1, BREAKING),
            *_core_0((10, 0.9), (15, 0.9), (20, 0.9)),
        ],
        FIRED,
        None,
    ),
    "broken after it closed": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1), (15, BREAKS), (20, 0.1), (25, 0.1)),
        ],
        CLOSED,
        "0.9 . FIRE ● | 0.1 . OK ○",
    ),
    "closed, then a lower threshold": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1)),
            _up(0.2),
            *_core_0((15, 0.9), (20, 0.1)),
        ],
        CLOSED,
        "0.9 . FIRE ● | 0.1 . OK ○",
    ),
    "closed, then another threshold that decides the same": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1)),
            _up(0.6),
            *_core_0((15, 0.1), (20, 0.1)),
        ],
        CLOSED,
        "0.9 . FIRE ● | 0.1 . OK ○",
    ),
    "closed, then removed": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1)),
            REMOVED,
            *_core_0((15, 0.1), (20, 0.1)),
        ],
        CLOSED,
        "0.9 . FIRE ● | 0.1 . OK ○",
    ),
    # A sample that the check judged stays, whatever came after it.
    "closed, judged one more, then removed": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1), (15, 0.2)),
            REMOVED,
            *_core_0((20, 0.1)),
        ],
        f"{CLOSED} | 0.2 . OK .",
        "0.9 . FIRE ● | 0.1 . OK ○ | 0.2 . OK .",
    ),
    # The segment of the second definition knows nothing of the series, whose last sample is in the
    # one before it.
    "closed, judged one more, dropped, then another definition in the next segment": (
        [
            _up(0.5),
            *_core_0((0, 0.1), (5, 0.9), (10, 0.1), (15, 0.2)),
            Drop(0),
            ROLL,
            _up(0.6),
        ],
        f"{CLOSED} | 0.2 . OK .",
        "0.9 . FIRE ● | 0.1 . OK ○ | 0.2 . OK .",
    ),
    "closed by its drop, then removed in the next segment": (
        [_up(0.5), *_core_0((0, 0.1), (5, 0.9), (10, 0.9)), Drop(0), ROLL, REMOVED],
        f"{FIRED} | 0.9 . FIRE .",
        None,
    ),
    # No sample closed it. The diagram ends at the last decision, or it would show an alert that is
    # still on.
    "removed while it was on": (
        [_up(0.5), *_core_0((0, 0.1), (5, 0.9), (10, 0.9)), REMOVED, *_core_0((15, 0.9))],
        FIRED,
        None,
    ),
    # The core that comes back is another series: the last sample before the removal is of that
    # one, and by its clock it is before all that the first one had.
    "dropped, back by a clock behind, then removed": (
        [_up(0.5), *_core_0((20, 0.1), (25, 0.9), (30, 0.9)), Drop(0), *_core_0((5, 0.1)), REMOVED],
        f"{FIRED} | 0.9 . FIRE .",
        None,
    ),
}


@pytest.mark.parametrize("story", STORIES)
def test_no_sample_is_drawn_that_the_check_did_not_judge(tmp_path: Path, story: str) -> None:
    steps, opening, resolving = STORIES[story]
    section = _after(tmp_path / "data", steps)[0].section
    assert _line(section, "open") == opening
    assert _line(section, "resolve") == resolving
    assert withheld_in(section) == []


def test_the_first_sample_after_the_definition_is_of_the_wait(tmp_path: Path) -> None:
    """It comes a millisecond after the last one that the check did not judge."""
    before: list[Step] = [(0, 9_998, 0.9), (0, 9_999, 0.9)]
    wait: list[Step] = [(0, 10_000, 0.9), (0, 15_000, 0.9), (0, 20_000, 0.9)]
    [page] = _after(tmp_path / "data", [*before, _up(0.5, Samples(3)), *wait])
    assert _line(page.section, "open") == "0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●"


def test_a_nan_in_a_wait_is_not_where_it_began(tmp_path: Path) -> None:
    """It says nothing of the series: the count stays as it was."""
    wait = _core_0((0, 0.1), (5, 0.9), (10, math.nan), (15, 0.9), (20, 0.9))
    [page] = _after(tmp_path / "data", [_up(0.5, Samples(3)), *wait])
    told = "0.1 . OK . | 0.9 1 PEND . | NaN 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●"
    assert _line(page.section, "open") == told


def test_a_value_at_the_threshold_is_not_above_it(tmp_path: Path) -> None:
    """The wait before the opening begins after it, and the one before the closing with it."""
    steps = [
        _up(0.5, None, Samples(2)),
        *_core_0((0, 0.1), (5, 0.5), (10, 0.9), (15, 0.5), (20, 0.1)),
    ]
    [page] = _after(tmp_path / "data", steps)
    closing = "0.9 . FIRE ● | 0.5 1 RESOLV . | 0.1 . OK ○"
    assert _line(page.section, "open") == f"0.5 . OK . | {closing}"
    assert _line(page.section, "resolve") == closing


@pytest.mark.parametrize("back", range(6))
@pytest.mark.parametrize("ends", ["falls", "dropped"])
def test_a_closing_by_a_clock_ahead_does_not_vouch_for_what_a_start_did_not_judge(
    tmp_path: Path, ends: str, back: int
) -> None:
    """Core 1 closes the alert an hour ahead of core 0, and a start then breaks the check. Core 0
    goes on and nothing judges it, at times before the closing's. The diagram ends where core 0
    fell or was dropped, wherever the start broke."""
    hour = 3_600_000
    steps: list[Step] = [
        _up(0.5),
        *[(0, 0, 0.1), (1, hour, 0.1), (0, 5_000, 0.9), (1, hour + 5_000, 0.9), (0, 10_000, 0.9)],
        (0, 20_000, 0.1) if ends == "falls" else Drop(0),
        (1, hour + 30_000, 0.1),
        Crash(back),
        *[(0, 40_000, 0.9), (0, 45_000, 0.9)],
    ]
    [page] = _after(tmp_path / "data", steps)
    assert page.answer["closed"]["at"] == hour + 30_000
    assert _line(page.section, "open") == f"{FIRED} | 0.9 . FIRE ."
    assert _line(page.section, "resolve") is None


def test_nothing_after_the_closing_is_drawn_when_a_start_could_not_run_the_check(
    tmp_path: Path,
) -> None:
    """A release that cannot run the definition breaks the check at the definition itself, which is
    before every sample. That the check judged some of them, only its decisions prove."""
    data = tmp_path / "data"
    shard = _Shard(data)
    for step in [_up(0.5), *_core_0((0, 0.1), (5, 0.9), (10, 0.1), (15, 0.2))]:
        shard.do(step)
    left = tmp_path / "crashed"
    shutil.copytree(data, left)
    shard.store.close()

    def _refused(_: bytes) -> Check:
        raise InvalidDefinition("not a definition of this release")

    with (
        DiskMedium(left, base_of) as medium,
        open_store_over(
            LogWriter(medium, 64 << 20),
            [],
            lambda: WALL,
            retention=None,
            scrapers=None,
            check_of=_refused,
        ) as store,
    ):
        assert store.quarantined
    [page] = _pages(left)
    assert _line(page.section, "open") == CLOSED
    assert _line(page.section, "resolve") == "0.9 . FIRE ● | 0.1 . OK ○"


def _scrapes(*scrapes: tuple[int, float, float], first: int = 0) -> list[Step]:
    """One scrape gives both cores its time: the second, and the value of each. `first`: the core
    that is written first."""
    order = [first, 1 - first]
    return [(core, at * 1_000, values[core]) for at, *values in scrapes for core in order]


# What was done, and of one alert its place and its two diagrams. Each draws the series that opened
# it, and another series has a decision at the time of one of its samples.
SAME_TIME: dict[str, tuple[list[Step], int, str, str | None]] = {
    "both fall, and the other one closes it": (
        [_up(0.5), *_scrapes((0, 0.1, 0.1), (5, 0.9, 0.9), (10, 0.1, 0.1))],
        0,
        FIRED,
        None,
    ),
    "both rise, and the other one opens the next alert": (
        [
            _up(0.5),
            *_scrapes((0, 0.1, 0.1), (5, 0.9, 0.1), (10, 0.1, 0.1)),
            *_scrapes((15, 0.9, 0.9), first=1),
        ],
        0,
        CLOSED,
        "0.9 . FIRE ● | 0.1 . OK ○",
    ),
    "the other one closes the alert before, at a sample of the wait": (
        [
            _up(0.5, Samples(3)),
            *_scrapes((5, 0.1, 0.9), (10, 0.1, 0.9), (15, 0.1, 0.9), first=1),
            *_scrapes((20, 0.9, 0.1), (25, 0.9, 0.1), (30, 0.9, 0.1), first=1),
        ],
        1,
        "0.1 . OK . | 0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●",
        None,
    ),
    # Its sender starts again from an earlier time. The core has two series then, one after the
    # other, with the same labels.
    "the core is dropped, and is back at the time that closed the alert before": (
        [
            _up(0.5),
            *_core_0((5, 0.1), (10, 0.9), (15, 0.1)),
            Drop(0),
            *_core_0((15, 0.1), (20, 0.9)),
        ],
        1,
        FIRED,
        None,
    ),
    "the core is dropped, and is back to close the alert that it opened": (
        [
            _up(0.5),
            *_core_0((5, 0.1), (10, 0.9)),
            (1, 10_000, 0.9),
            *_core_0((20, 0.1)),
            Drop(0),
            *_core_0((15, 0.9)),
            (1, 25_000, 0.1),
            *_core_0((20, 0.1)),
        ],
        0,
        FIRED,
        None,
    ),
    "the same, and the check is removed after": (
        [
            _up(0.5),
            *_core_0((5, 0.1), (10, 0.9)),
            (1, 10_000, 0.9),
            *_core_0((20, 0.1)),
            Drop(0),
            *_core_0((15, 0.9)),
            (1, 25_000, 0.1),
            *_core_0((20, 0.1)),
            REMOVED,
        ],
        0,
        FIRED,
        None,
    ),
}


@pytest.mark.parametrize("story", SAME_TIME)
def test_a_mark_is_of_the_series_that_is_drawn(tmp_path: Path, story: str) -> None:
    steps, place, opening, resolving = SAME_TIME[story]
    section = _after(tmp_path / "data", steps)[place].section
    assert _line(section, "open") == opening
    assert _line(section, "resolve") == resolving


# The sample that the start broke at, from the last one back.
REPLAYED = {
    "after the closing": 0,
    "at the closing": 1,
    "between the opening and the closing": 2,
    "at the opening": 3,
    "before the opening": 4,
}


@pytest.mark.parametrize("broke", REPLAYED)
def test_a_diagram_reaches_its_decision_when_a_start_broke_the_check_before_it(
    tmp_path: Path, broke: str
) -> None:
    """A decision in the log proves that its sample was judged, and those before it. Nothing says
    so of a later one. The opening's diagram may go on to the closing, and no further."""
    lived = _core_0((0, 0.1), (5, 0.9), (10, 0.9), (15, 0.1), (20, 0.2))
    steps = [_up(0.5), *lived, Crash(REPLAYED[broke]), *_core_0((25, 0.3))]
    [page] = _after(tmp_path / "data", steps)
    opening = _line(page.section, "open")
    assert opening is not None
    assert opening.startswith(FIRED)
    assert f"{FIRED} | 0.9 . FIRE . | 0.1 . OK ○".startswith(opening)
    assert _line(page.section, "resolve") == "0.9 . FIRE . | 0.1 . OK ○"


WAITED = "0.9 1 PEND . | 0.9 2 PEND . | 0.9 3 PEND . | 0.9 . FIRE ●"
LATE = _core_0((540, 0.9), (545, 0.9), (555, 0.9), (585, 0.9))
"""It fires at the last one after a wait of 20 s. The chart begins 20 s before that, and as much
again before the chart is not enough to find where the wait began: that is 545 s."""

# What was done, and the opening's diagram.
FAR: dict[str, tuple[list[Step], str]] = {
    "its first samples": ([_up(0.5, Duration(20_000)), *LATE], WAITED),
    "after OK": (
        [_up(0.5, Duration(20_000)), *_core_0((500, 0.1)), *LATE],
        f"0.1 . OK . | {WAITED}",
    ),
    "a scrape each 11 minutes": (
        [_up(0.5), *_core_0((0, 0.1), (660, 0.1), (1_320, 0.1), (1_980, 0.9))],
        FIRED,
    ),
    "a scrape each 5 minutes, and a wait of 3": (
        [
            _up(0.5, Samples(3)),
            *_core_0((0, 0.1), (300, 0.1), (600, 0.1), (900, 0.9), (1_200, 0.9), (1_500, 0.9)),
        ],
        "0.1 . OK . | 0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●",
    ),
}


@pytest.mark.parametrize("story", FAR)
def test_a_wait_is_drawn_from_its_beginning_however_long_ago_that_was(
    tmp_path: Path, story: str
) -> None:
    steps, opening = FAR[story]
    [page] = _after(tmp_path / "data", steps)
    assert _line(page.section, "open") == opening
    assert withheld_in(page.section) == []


def _scraped(first: int, count: int, value: float) -> list[Step]:
    """One each 15 s."""
    return _core_0(*((first + 15 * i, value) for i in range(count)))


def test_a_wait_of_many_samples_is_drawn_from_its_beginning(tmp_path: Path) -> None:
    """Twelve and a half minutes. Each layout leaves out its middle."""
    steps = [_up(0.5, Samples(50)), *_scraped(0, 5, 0.1), *_scraped(75, 50, 0.9)]
    [page] = _after(tmp_path / "data", steps)
    layouts = page.section.having("data-edge", "open")
    assert len(layouts) == 2
    for svg in layouts:
        marbles = [m.attrs for m in svg.having("data-value")]
        told = [(m["data-value"], m["data-count"], m["data-phase"]) for m in marbles]
        assert told[:2] == [("0.1", ".", "OK"), ("0.9", "1", "PEND")]
        assert told[-2:] == [("0.9", "49", "PEND"), ("0.9", ".", "FIRE")]
    assert withheld_in(page.section) == []


@pytest.mark.parametrize("first", [545_000, 544_999], ids=["at that moment", "just before it"])
def test_a_wait_may_begin_where_a_window_that_is_read_does(tmp_path: Path, first: int) -> None:
    """It waits 35 s and fires at 615 s, so the chart and the samples just before it are from 545 s
    on."""
    steps: list[Step] = [_up(0.5, Duration(35_000)), (0, first, 0.9)]
    [page] = _after(tmp_path / "data", [*steps, *_core_0((550, 0.9), (615, 0.9))])
    assert _line(page.section, "open") == "0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●"


KEPT = [(0, 5, 0.9), (0, 15, 0.9), (0, 45, 0.9)]


def _kept(data: Path, steps: Sequence[tuple[int, int, float] | bytes]) -> tuple[Page, int]:
    """The only alert after samples (the core, the second, the value) and definitions. Each
    sample ends a segment, and one that is 42 s old is deleted. With it, where the log begins."""
    now = [WALL]
    with open_disk_store(
        data,
        [],
        Receipts(),
        lambda: now[0],
        segment_size=1,
        retention=Retention(42_000),
    ) as store:
        for step in steps:
            if isinstance(step, bytes):
                change(store, {"up": step})
                continue
            core, second, value = step
            now[0] = WALL + second * 1_000
            store.append({"__name__": "up", "host": "a", "core": str(core)}, now[0], value)
            store.roll_and_retain()
    with open_series_cache(data) as cache:
        (oldest, _), *_ = cache.layout().entries
    [page] = _pages(data)
    return page, oldest


def test_a_wait_whose_beginning_is_past_retention_is_not_drawn(tmp_path: Path) -> None:
    """The first sample is deleted by the time the last one is written, and the rest alone would
    be a wait long enough."""
    wait = _up(0.5, Duration(20_000))
    page, oldest = _kept(tmp_path / "data", [wait, (0, 0, 0.9), *KEPT])
    assert page.answer["definition"]["lsn"] < oldest
    assert page.answer["opened"]["at"] == WALL + 45_000
    assert _line(page.section, "open") is None
    [why] = withheld_in(page.section)
    assert START_AFTER in why


def test_what_retention_took_from_before_the_definition_is_not_missed(tmp_path: Path) -> None:
    """The check judged none of it. The log has the definition, and all that came after it."""
    wait = _up(0.5, Duration(20_000))
    page, oldest = _kept(tmp_path / "data", [(0, 0, 0.9), wait, *KEPT])
    assert 0 < oldest <= page.answer["definition"]["lsn"]
    assert page.answer["opened"]["at"] == WALL + 45_000
    assert _line(page.section, "open") == "0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●"
    assert withheld_in(page.section) == []


def test_a_series_that_began_after_what_retention_took_has_its_beginning(tmp_path: Path) -> None:
    """The definition is deleted, and a sample of the other core. Of this one nothing is."""
    wait = _up(0.5, Duration(20_000))
    page, oldest = _kept(tmp_path / "data", [wait, (1, 0, 0.1), *KEPT])
    assert page.answer["definition"]["lsn"] < oldest
    assert _line(page.section, "open") == "0.9 1 PEND . | 0.9 2 PEND . | 0.9 . FIRE ●"
    assert withheld_in(page.section) == []


ALERTED: list[tuple[int, int, float] | bytes] = [_up(0.5), (0, 0, 0.1), (0, 5, 0.9), (0, 10, 0.1)]
CHART_ENDS = 310
"""Five minutes after the closing."""


def test_samples_that_only_a_later_definition_judged_are_not_said_to_be_judged(
    tmp_path: Path,
) -> None:
    """The definition of the alert judged one after the chart too, but all that it judged is
    deleted. The sample left is of the next definition: it must not stand for a judged one."""
    after = (0, CHART_ENDS + 10, 0.1), _up(0.7), (0, CHART_ENDS + 60, 0.1)
    page, oldest = _kept(tmp_path / "data", [*ALERTED, *after])
    # The closing, the sample after the chart, the next definition.
    assert page.answer["closed"]["lsn"] + 2 < oldest
    assert page.chart["end"] == WALL + CHART_ENDS * 1_000
    [why] = withheld_in(page.section)
    assert "none of the samples that the check judged is retained" in why


def test_a_judged_sample_at_the_end_of_the_chart_is_outside_it(tmp_path: Path) -> None:
    """A chart does not hold its end. The last sample that the definition judged is there, and is
    the only one left: judged samples are retained, and none is in the chart."""
    page, oldest = _kept(tmp_path / "data", [*ALERTED, (0, CHART_ENDS, 0.1), _up(0.7)])
    assert page.answer["closed"]["lsn"] < oldest
    assert page.chart["end"] == WALL + CHART_ENDS * 1_000
    [why] = withheld_in(page.section)
    assert "none of the samples that the check judged is in this chart" in why


class _Asked:
    """A log of series that counts what it is asked for. `refuses`: a time, and a window that
    holds it is not read."""

    def __init__(self, log: SeriesCache, refuses: int | None) -> None:
        self._log = log
        self._refuses = refuses
        self.reads = 0
        self.samples = 0

    def layout(self) -> Layout:
        return self._log.layout()

    def read(self, selector: Selector, as_of_lsn: int | None, start: int, end: int) -> SeriesPass:
        self.reads += 1
        if self._refuses is not None and start <= self._refuses < end:
            raise LogRefused("a disk error")
        found = self._log.read(selector, as_of_lsn, start, end)
        self.samples += len(found.points)
        return found

    def last_sample(
        self, selector: Selector, lsn: int, since: int | None = None, *, as_of: int | None = None
    ) -> int | None:
        return self._log.last_sample(selector, lsn, since, as_of=as_of)

    def life(self, selector: Selector, as_of: int) -> range:
        return self._log.life(selector, as_of)


def _asked_for(
    data: Path, steps: Sequence[Step], refuses: int | None = None
) -> tuple[_Asked, JudgedSamples]:
    """What the diagrams of the last alert read, beside the chart, and what they found."""
    _after(data, steps)
    with query_of(data) as live, open_series_cache(data) as cache:
        episode = answer_of(caught_up(live), "/api/checks/up")["episodes"][0]
        asked = "up", episode["group_key"], episode["opened"]["lsn"]
        page, chart = live.alert_page(*asked), live.series(*asked)
        assert page is not None
        assert chart is not None
        log = _Asked(cache, refuses)
        return log, judged_samples(log, page.evidence, page.check, chart)


def test_nothing_is_read_when_the_chart_has_the_beginning_of_the_wait(tmp_path: Path) -> None:
    log, _ = _asked_for(tmp_path / "data", [_up(0.5), *_core_0((3_600, 0.1), (3_605, 0.9))])
    assert log.reads == 0


@pytest.mark.parametrize("before", [500, 3_000])
def test_what_is_read_for_a_wait_is_in_proportion_to_it(tmp_path: Path, before: int) -> None:
    """The series was above the threshold for long. It fell once, and the wait of the next alert
    began. How long the first one was on costs that alert nothing."""
    fell = 15 * before
    steps = [
        _up(0.5, Samples(50)),
        *_scraped(0, before, 0.9),
        *_scraped(fell, 1, 0.1),
        *_scraped(fell + 15, 50, 0.9),
    ]
    log, samples = _asked_for(tmp_path / "data", steps)
    assert (fell * 1_000, 0.1) in samples.points
    assert log.samples <= 2 * 50


def test_a_wait_since_the_definition_is_read_once_and_in_few_reads(tmp_path: Path) -> None:
    """Three days above the threshold, and all of them are the wait. A window is twice the one
    after it, so that there are not 900 of 5 minutes each."""
    scrapes = 400
    steps = [_up(0.5, Samples(scrapes)), *_core_0(*((660 * i, 0.9) for i in range(scrapes)))]
    log, samples = _asked_for(tmp_path / "data", steps)
    assert [time for time, _ in samples.points] == [660_000 * i for i in range(scrapes)]
    assert samples.whole
    assert log.samples <= scrapes
    assert log.reads <= 15


@pytest.mark.parametrize(
    ("before", "first"),
    [([], 3_100), ([], 2_900), (_core_0((3_050, 0.9)), 3_100)],
    ids=["just before the chart", "long before it", "just after the definition"],
)
def test_a_sample_that_could_not_be_read_is_not_taken_for_none(
    tmp_path: Path, before: list[Step], first: int
) -> None:
    """The wait began at the first sample. The chart starts at 3305 s."""
    steps = [_up(0.5, Samples(3)), *_core_0((first, 0.9), (3_400, 0.9), (3_605, 0.9))]
    _, samples = _asked_for(tmp_path / "data", [*before, *steps], refuses=first * 1_000)
    assert not samples.whole


def test_a_wait_in_time_begins_after_the_definition(tmp_path: Path) -> None:
    """The chart begins 20 s before the opening, at 40 s, and what is read before it for the wait
    alone, at 20 s. A sample of there is from before the definition, and above its threshold."""
    before = _core_0((25, 0.1), (30, 0.85))
    steps = [_up(0.9, Duration(20_000)), *before, _up(0.8, Duration(20_000))]
    [page] = _after(tmp_path / "data", [*steps, *_core_0((35, 0.86), (45, 0.86), (60, 0.86))])
    assert _line(page.section, "open") == "0.86 1 PEND . | 0.86 2 PEND . | 0.86 . FIRE ●"


@pytest.mark.parametrize("behind", [False, True], ids=["one clock", "an hour behind"])
def test_the_chart_holds_the_opening_and_the_closing(tmp_path: Path, *, behind: bool) -> None:
    """Core 0 opens the alert and core 1 closes it, whose clock may be an hour behind."""
    hour = 3_600_000
    other = 0 if behind else hour
    [page] = _after(
        tmp_path / "data",
        [
            _up(0.5),
            *[(0, hour, 0.1), (1, other + 1, 0.1)],
            *[(0, hour + 5_000, 0.9), (1, other + 5_001, 0.9)],
            *[(0, hour + 10_000, 0.1), (1, other + 10_001, 0.1)],
        ],
    )
    opened, closed = page.answer["opened"]["at"], page.answer["closed"]["at"]
    assert (opened, closed) == (hour + 5_000, other + 10_001)
    assert page.chart["start"] <= min(opened, closed)
    assert max(opened, closed) < page.chart["end"]
    assert [hour + 5_000, 0.9] in page.chart["points"]
    assert _line(page.section, "open") == FIRED


# What was done, the newest sample if the alert is open, and the seconds that the page's chart is
# from and to. An alert of 20 s has 10 s before it and after it.
FITTED: dict[str, tuple[list[Step], int | None, tuple[float, float]]] = {
    "as long again": (
        [_up(0.5), *_core_0((90, 0.1), (100, 0.1), (105, 0.9), (125, 0.1))],
        None,
        (95, 135),
    ),
    "back to where the wait began": (
        [
            _up(0.5, Samples(3)),
            *_core_0((50, 0.1), (100, 0.1), (105, 0.9), (110, 0.9), (115, 0.9), (125, 0.1)),
        ],
        None,
        (100, 130),
    ),
    "a second at least": (
        [_up(0.5), (0, 104_900, 0.1), (0, 105_000, 0.9), (0, 105_500, 0.1)],
        None,
        (104, 106.5),
    ),
    "closed by a clock behind": (
        [
            _up(0.5),
            *[(0, 3_600_000, 0.1), (1, 3_580_000, 0.1), (0, 3_605_000, 0.9), (1, 3_590_000, 0.9)],
            *[(0, 3_610_000, 0.1), (1, 3_595_000, 0.1)],
        ],
        None,
        (3_590, 3_610),
    ),
    "to the newest sample while it is on": (
        [_up(0.5), *_core_0((100, 0.1), (105, 0.9), (125, 0.9))],
        125_000,
        (95, 125.001),
    ),
    "in the window of the answer": (
        [_up(0.5), *_core_0((400, 0.1), (900, 0.1), (1_000, 0.9), (2_000, 0.1))],
        None,
        (700, 2_300),
    ),
}


@pytest.mark.parametrize("story", FITTED)
def test_the_chart_of_the_page_is_fitted_to_the_alert(tmp_path: Path, story: str) -> None:
    steps, newest, (start, end) = FITTED[story]
    data = tmp_path / "data"
    _after(data, steps)
    with query_of(data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/up")["episodes"]
        asked = "up", episode["group_key"], episode["opened"]["lsn"]
        evidence, chart = live.alert(*asked), live.series(*asked)
    assert evidence is not None
    assert chart is not None
    assert fitted(evidence, chart, newest) == (start * 1_000, end * 1_000)


# --- a model ------------------------------------------------------------------------------


@dataclass
class Judged:
    """A sample that a check judged."""

    at: int
    value: float
    count: str
    phase: str
    notify: str = "."
    turned: bool = False
    """The series began to fire at it, or ended. Only sometimes is it a decision of the alert,
    which another series may keep on."""


@dataclass
class Series:
    """One series, from its first sample to its drop, as one definition of the check sees it."""

    phase: str = "OK"
    since: int = 0
    count: int = 0
    last: int = 0
    judged: list[Judged] = field(default_factory=list)
    dropped: bool = False
    forgotten: bool = False
    """The log rolled after its drop: the segments from there on say nothing of it."""

    @property
    def firing(self) -> bool:
        return self.phase in ("FIRE", "RESOLV")


@dataclass
class Alarm:
    """An alert of the model. `closed`: its time and series, if a sample closed it."""

    lsn: int
    at: int
    series: Series
    definition: dict[str, Any]
    closed: tuple[int, Series] | None = None
    changed: bool = False
    """A definition or a removal ended it."""
    doubted: bool = False
    """A start broke its check: of a sample after its decisions, nothing proves that it was
    judged."""


class Model:
    """What the check does, sample by sample."""

    def __init__(self) -> None:
        self.definition: dict[str, Any] | None = None
        self.series: dict[int, Series] = {}
        self.alarms: list[Alarm] = []
        self.open: Alarm | None = None
        self.met: set[str] = set()
        self.alive: set[int] = set()
        """The cores that have a series. A drop of none is no fact, and the check hears nothing."""

    def do(self, step: Step, lsn: int | None) -> None:
        match step:
            case bytes() | "removed":
                if self.alarms and self.definition is not None:
                    self.met.add("a change under an alert" if self.open else "a change after one")
                    if any(alarm.series.forgotten for alarm in self._of_this_definition()):
                        self.met.add("a change after a drop and a roll")
                if self.open is not None:
                    self.open.changed = True
                self.definition = json.loads(step) if isinstance(step, bytes) else None
                self.series, self.open = {}, None
            case Drop(core, note):
                self._dropped(core, note)
            case (core, at, value):
                assert lsn is not None
                self._sample(core, at, value, lsn)
            case Crash():
                if lsn is not None:
                    self.met.add("broken by a start")
                    for alarm in self._of_this_definition():
                        alarm.doubted = True
                    self.definition = None
            case "roll":
                for alarm in self.alarms:
                    alarm.series.forgotten = alarm.series.dropped
            case _:
                pass  # a start of the store: the check goes on as it was

    def _of_this_definition(self) -> list[Alarm]:
        return [alarm for alarm in self.alarms if alarm.definition is self.definition]

    def _broken(self) -> None:
        """No sample is judged from here on, and an open alert waits for the next definition."""
        self.met.add("broken under an alert" if self.open else "broken")
        self.definition = None

    def _dropped(self, core: int, note: str) -> None:
        heard = core in self.alive
        self.alive.discard(core)
        if not heard or self.definition is None:
            return
        if note == BREAKING:
            self._broken()
            return
        gone = self.series.pop(core, None)
        if gone is not None:
            gone.dropped = True
        if gone is not None and self.open and not self._on():
            self.open = None
            self.met.add("closed by a drop")

    def _on(self) -> bool:
        return any(series.firing for series in self.series.values())

    def _sample(self, core: int, at: int, value: float, lsn: int) -> None:
        self.alive.add(core)
        if self.definition is None:
            return
        if value == BREAKS:
            self._broken()
            return
        series = self.series.setdefault(core, Series())
        fired = series.firing
        if not math.isnan(value):
            self._judge(series, self.definition, at, value)
        count = str(series.count) if series.phase in ("PEND", "RESOLV") else "."
        judged = Judged(at, value, count, series.phase, turned=series.firing != fired)
        series.judged.append(judged)
        if self.open is None and self._on():
            judged.notify = "●"
            self.open = Alarm(lsn, at, series, self.definition)
            self.alarms.append(self.open)
        elif self.open is not None and not self._on():
            judged.notify = "○"
            self.open.closed, self.open = (at, series), None

    @staticmethod
    def _judge(series: Series, definition: dict[str, Any], at: int, value: float) -> None:
        above = value > definition["threshold"]
        gap, before, series.last = definition["max_gap"], series.last, at
        if above == series.firing:
            series.phase = "FIRE" if above else "OK"
            return
        waiting = series.phase in ("PEND", "RESOLV")
        if waiting and (gap is None or at - before <= gap):
            series.count += 1
        else:
            series.since, series.count = at, 1
        wait = definition["debounce" if above else "resolve_debounce"]
        if (
            wait is None
            or ("samples" in wait and series.count >= wait["samples"])
            or ("ms" in wait and at - series.since >= wait["ms"])
        ):
            series.phase = "FIRE" if above else "OK"
        else:
            series.phase = "PEND" if above else "RESOLV"


def _last_column(page: Page, alarm: Alarm, edge: str, series: Series, at: int) -> int:
    """The place of the last sample that the diagram has: at most two after its decision. It ends
    before one that turned the series and not the alert, and at the end of the chart; and at an
    opening whose alert no sample ended, when a definition or a removal did."""
    last = next(i for i, one in enumerate(series.judged) if one.at == at)
    if edge == "open" and alarm.changed:
        return last
    for one in series.judged[last + 1 : last + 3]:
        if one.at >= page.chart["end"] or (one.turned and one.notify == "."):
            break
        last += 1
    return last


def _columns_are(page: Page, alarm: Alarm, edge: str, series: Series, at: int) -> bool:
    """Whether the diagram is drawn. If so it is a run of what the check judged of the series, the
    sample at `at` in it, and may leave some out where it says how many. It ends where it has to
    (`_last_column`), or before that if a start broke the check."""
    diagrams = page.section.having("data-edge", edge)
    ends = _last_column(page, alarm, edge, series, at)
    where = {one.at: i for i, one in enumerate(series.judged)}
    for svg in diagrams:
        marbles = svg.having("data-step")
        times = [int(m.attrs["data-t"]) for m in marbles if "data-t" in m.attrs]
        assert set(times) <= where.keys(), "a sample that the check did not judge"
        shown = [series.judged[where[time]] for time in times]
        told: list[Column] = [(repr(j.value), j.count, j.phase, j.notify) for j in shown]
        drawn: list[Column] = [
            (
                m.attrs["data-value"].replace("NaN", "nan"),
                m.attrs["data-count"],
                m.attrs["data-phase"],
                m.attrs["data-notify"],
            )
            for m in marbles
            if "data-t" in m.attrs
        ]
        assert drawn == told
        # A sample that decided leads to its fact, and no other one does.
        linked = ["data-lsn" in m.attrs for m in marbles if "data-t" in m.attrs]
        assert linked == [j.notify != "." for j in shown]
        assert at in times
        assert where[times[-1]] == ends or (alarm.doubted and where[times[-1]] < ends)
        skipped = 0
        following = where[times[0]]
        for marble in marbles:
            if "data-elided" in marble.attrs:
                skipped = int(marble.attrs["data-elided"])
                continue
            following += skipped
            assert where[int(marble.attrs["data-t"])] == following
            following, skipped = following + 1, 0
    return bool(diagrams)


def _waited_long(alarm: Alarm) -> bool:
    """Whether the sample that the opening's wait is known from, the last one at or below the
    threshold or else the first that the check judged of the series, is from long before: twice as
    far back as the wait is long, or ten minutes if that is not a time."""
    wait = alarm.definition["debounce"]
    lead = wait["ms"] if wait is not None and "ms" in wait else 300_000
    known = [
        one
        for one in alarm.series.judged
        if one.at < alarm.at
        and not math.isnan(one.value)
        and one.value <= alarm.definition["threshold"]
    ]
    begins = known[-1].at if known else alarm.series.judged[0].at
    return begins < alarm.at - 2 * lead


def _holds(page: Page, alarm: Alarm, met: set[str]) -> None:
    assert page.answer["opened"]["lsn"] == alarm.lsn
    reasons = withheld_in(page.section)
    # The log has every sample of these histories, so it has the beginning of every wait.
    assert _columns_are(page, alarm, "open", alarm.series, alarm.at)
    met.add("a long wait drawn" if _waited_long(alarm) else "an opening drawn")
    times = [alarm.at]
    if alarm.closed is None:
        assert _line(page.section, "resolve") is None
    else:
        at, series = alarm.closed
        times.append(at)
        # The page draws the series that opened the alert. Another one may have closed it.
        if series is alarm.series:
            assert _columns_are(page, alarm, "resolve", series, at)
            met.add("a resolving drawn")
        else:
            assert _line(page.section, "resolve") is None
            assert reasons
            met.add("closed by another series")
        if at < alarm.at - 300_000:
            met.add("closed by a clock behind")
    assert page.chart["start"] <= min(times)
    assert max(times) < page.chart["end"]


DEFINITIONS = [
    _up(0.5),
    _up(0.3),
    _up(0.5, Samples(3)),
    _up(0.3, Samples(2), Samples(2)),
    _up(0.5, Duration(20_000)),
    _up(0.3, Duration(15_000), Duration(15_000), 25_000),
]
VALUES = [0.1, 0.4, 0.9, 0.9, math.nan]
"""One for each side of every threshold."""


@st.composite
def _histories(draw: st.DrawFn) -> list[Step]:
    """The clocks of the cores are one, as of one scrape, or an hour apart. A series that comes back
    after a drop may have its old times again.

    Samples at random seldom end a wait, and what ends the check's judging seldom comes right
    after an alert opened. So most of a history is made of alerts: samples above the threshold,
    then what may end it, then more samples."""
    hour = 3_600_000
    clock = {0: 2 * hour, 1: (2 + draw(st.sampled_from([0, 0, -1, 1]))) * hour}
    held: bytes | None = None
    judging = False
    steps: list[Step] = []

    def _samples(core: int, value: float, least: int, most: int) -> None:
        for _ in range(draw(st.integers(least, most))):
            clock[core] += draw(st.sampled_from([5_000, 5_000, 10_000, 30_000, 400_000]))
            steps.append((core, clock[core], value))

    def _dropped(core: int, note: str) -> None:
        steps.append(Drop(core, note))
        clock[core] -= draw(st.sampled_from([0, 60_000]))

    def _ends(core: int, how: str) -> None:
        nonlocal held, judging
        match how:
            case "define":
                held = draw(st.sampled_from([one for one in DEFINITIONS if one != held]))
                steps.append(held)
                judging = True
            case "remove" if held is not None:
                held, judging = None, False
                steps.append(REMOVED)
            case "a sample breaks it":
                clock[core] += 5_000
                steps.append((core, clock[core], BREAKS))
                judging = False
            case "a drop breaks it":
                _dropped(1 - core, BREAKING)
                judging = False
            case "drop":
                _dropped(core, "gone")
                if draw(st.booleans()):
                    steps.append(ROLL)
            case "roll":
                steps.append(ROLL)
            case "restart":
                steps.append(RESTART)
            case "crash":
                steps.append(Crash(draw(st.integers(0, 5))))
                judging = False
            case _:
                _samples(core, 0.1, 1, 3)

    breaks = ["a sample breaks it", "a drop breaks it", "crash"]
    changes = ["define", "remove", *breaks, "drop", "restart", "roll"]
    for kind in draw(
        st.lists(st.sampled_from(["alert"] * 4 + ["both", "any"]), min_size=1, max_size=5)
    ):
        core = draw(st.sampled_from([0, 0, 1]))
        if not judging:
            _samples(core, draw(st.sampled_from(VALUES)), 0, 2)
            _ends(core, "define")
        if kind == "any":
            _samples(core, draw(st.sampled_from(VALUES)), 1, 3)
            _ends(core, draw(st.sampled_from(changes)))
            continue
        _samples(core, draw(st.sampled_from([0.1, 0.4])), 0, 2)
        _samples(core, 0.9, 1, 5)
        if kind == "both":  # the alert is on until the second one falls too, or is dropped
            _samples(1 - core, 0.9, 1, 5)
            _samples(core, 0.1, 1, 3)
            core = 1 - core
        _ends(core, draw(st.sampled_from([*["fall"] * 4, *changes])))
        _samples(core, draw(st.sampled_from(VALUES)), 0, 3)
        if draw(st.booleans()):
            _ends(core, draw(st.sampled_from(changes)))
            _samples(core, draw(st.sampled_from(VALUES)), 1, 3)
    return steps


def _met_in(steps: Sequence[Step]) -> set[str]:
    """What the history had, once all that is told of its alerts is as the model has it."""
    model = Model()
    with tempfile.TemporaryDirectory() as root:
        shard = _Shard(Path(root) / "data")
        try:
            for step in steps:
                model.do(step, shard.do(step))
        finally:
            shard.store.close()
        pages = _pages(shard.data)
    assert len(pages) == len(model.alarms)
    for page, alarm in zip(pages, model.alarms, strict=True):
        _holds(page, alarm, model.met)
    return model.met


@given(steps=_histories())
@settings(max_examples=examples(60), deadline=None)
def test_a_diagram_is_what_a_model_of_the_check_did(steps: list[Step]) -> None:
    for what in sorted(_met_in(steps)):
        event(what)


def test_the_histories_reach_what_they_are_for() -> None:
    # The same examples at each run: the reach is a fact about the histories, and not luck.
    met: Counter[str] = Counter()

    @given(steps=_histories())
    @settings(max_examples=150, deadline=None, derandomize=True, database=None)
    def _run(steps: list[Step]) -> None:
        met.update(_met_in(steps))

    _run()
    assert met.keys() == {
        "a change after a drop and a roll",
        "a change after one",
        "a change under an alert",
        "a long wait drawn",
        "an opening drawn",
        "a resolving drawn",
        "broken",
        "broken by a start",
        "broken under an alert",
        "closed by a clock behind",
        "closed by a drop",
        "closed by another series",
    }, dict(met)
