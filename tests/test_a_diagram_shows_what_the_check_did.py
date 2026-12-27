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
from gregoreo.facts.domain.checks import Check, Debounce, Duration, Samples, canonical, check_of
from gregoreo.ingest.application import TimeSeriesStore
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


REMOVED, RESTART = "removed", "restart"

type Step = tuple[int, int, float] | bytes | Drop | Crash | str
"""A sample (the core, the time by its clock in ms, the value), a definition, a drop, a crash, or
one of the two words."""


class _Shard:
    """A store that the steps are done to."""

    def __init__(self, data: Path) -> None:
        self.data = data
        self.store = self._opened()
        self.again: list[int] = []
        """The samples that a start after a crash gives the check again: those since its
        definition, or since the last orderly end, which leaves a snapshot."""

    def _opened(self, held: Sequence[bytes] = (), breaks_at: int | None = None) -> TimeSeriesStore:
        made = partial(_fragile, breaks_at=breaks_at)
        checks = [made(definition) for definition in held]
        return open_disk_store(self.data, checks, Receipts(), lambda: WALL, check_of=made)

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
}


@pytest.mark.parametrize("story", STORIES)
def test_no_sample_is_drawn_that_the_check_did_not_judge(tmp_path: Path, story: str) -> None:
    steps, opening, resolving = STORIES[story]
    section = _after(tmp_path / "data", steps)[0].section
    assert _line(section, "open") == opening
    assert _line(section, "resolve") == resolving
    assert withheld_in(section) == []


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


LATE = _core_0((540, 0.9), (545, 0.9), (555, 0.9), (585, 0.9))
"""It fires at the last one after a wait of 20 s. The page reads the samples from 545 s on, and the
check had counted one before that."""


@pytest.mark.parametrize("before", [[], _core_0((500, 0.1))], ids=["its first samples", "after OK"])
def test_a_wait_whose_beginning_is_not_read_is_not_drawn(
    tmp_path: Path, before: list[Step]
) -> None:
    data = tmp_path / "data"
    [page] = _after(data, [_up(0.5, Duration(20_000)), *before, *LATE])
    assert _line(page.section, "open") is None
    [why] = withheld_in(page.section)
    assert START_AFTER in why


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


# --- a model ------------------------------------------------------------------------------


@dataclass
class Judged:
    """A sample that a check judged."""

    at: int
    value: float
    count: str
    phase: str
    notify: str = "."


@dataclass
class Series:
    """One series, from its first sample to its drop, as one definition of the check sees it."""

    phase: str = "OK"
    since: int = 0
    count: int = 0
    last: int = 0
    judged: list[Judged] = field(default_factory=list)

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
                    self.definition = None
            case _:
                pass  # a start of the store: the check goes on as it was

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
        if not math.isnan(value):
            self._judge(series, self.definition, at, value)
        count = str(series.count) if series.phase in ("PEND", "RESOLV") else "."
        judged = Judged(at, value, count, series.phase)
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


def _columns_are(section: Node, edge: str, series: Series, at: int) -> bool:
    """Whether the diagram is drawn. If so it is a run of what the check judged of the series, the
    sample at `at` in it, and may leave some out where it says how many."""
    diagrams = section.having("data-edge", edge)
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


def _beginning_is_read(alarm: Alarm) -> bool:
    """Whether the page reads the sample that the opening's wait is known from: the last one at or
    below the threshold, or else the first that the check judged of the series. It reads twice as
    far back as the wait is long, and ten minutes if that is not a time."""
    wait = alarm.definition["debounce"]
    lead = wait["ms"] if wait is not None and "ms" in wait else 300_000
    before = [one for one in alarm.series.judged if one.at < alarm.at]
    known = [
        one
        for one in before
        if not math.isnan(one.value) and one.value <= alarm.definition["threshold"]
    ]
    begins = known[-1].at if known else alarm.series.judged[0].at
    return begins >= alarm.at - 2 * lead


def _holds(page: Page, alarm: Alarm, met: set[str]) -> None:
    assert page.answer["opened"]["lsn"] == alarm.lsn
    reasons = withheld_in(page.section)
    if _columns_are(page.section, "open", alarm.series, alarm.at):
        met.add("an opening drawn")
    else:
        assert reasons
        assert not _beginning_is_read(alarm)
        met.add("an opening not read whole")
    times = [alarm.at]
    if alarm.closed is None:
        assert _line(page.section, "resolve") is None
    else:
        at, series = alarm.closed
        times.append(at)
        # The page draws the series that opened the alert. Another one may have closed it.
        if series is alarm.series:
            assert _columns_are(page.section, "resolve", series, at)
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
            case "restart":
                steps.append(RESTART)
            case "crash":
                steps.append(Crash(draw(st.integers(0, 5))))
                judging = False
            case _:
                _samples(core, 0.1, 1, 3)

    breaks = ["a sample breaks it", "a drop breaks it", "crash"]
    changes = ["define", "remove", *breaks, "drop", "restart"]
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
        "a change after one",
        "a change under an alert",
        "an opening drawn",
        "an opening not read whole",
        "a resolving drawn",
        "broken",
        "broken by a start",
        "broken under an alert",
        "closed by a clock behind",
        "closed by a drop",
        "closed by another series",
    }, dict(met)
