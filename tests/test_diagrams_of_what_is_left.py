"""An alert's page when the samples it has are not those of its decisions.

The audit is kept for ever and the samples are not, so an alert outlives the samples that
decided it. And an alert is of a group: the page draws one of its series, and another one may
have closed it. The page answers all the same. A diagram whose decision has no sample among
those drawn is withheld, for a reason that is true, and no other sample is marked in its place.
"""

import math
import re
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain.checks import Check, Debounce, Samples
from gregoreo.ingest.application.config import Retention
from tests.alert_diagrams import (
    KEY,
    alerts_of,
    columns_in,
    drawn_in,
    withheld_in,
)
from tests.board_tools import Node
from tests.explain_store import TEMP, WALL, A, B, Receipts, hot, shard_config
from tests.hypothesis_profiles import examples
from tests.readers import explained
from tests.stores import open_disk_store
from tests.test_live_shard import wait_until
from tests.test_query_http import get, serving

MINUTE = Retention(60_000)
STEP = 4_000
FALSE_REASON = "samples read start after its wait"


def _kept_a_minute(data: Path, values: Sequence[float]) -> None:
    """`hot`'s samples of host a, 4 s apart, in small segments that are deleted past a minute."""
    now = [WALL]
    with open_disk_store(
        data, [hot()], Receipts(), lambda: now[0], segment_size=512, retention=MINUTE
    ) as store:
        for i, value in enumerate(values):
            now[0] = WALL + i * STEP
            store.append(A, now[0], value)


# The samples, and the resolving's diagram (None: withheld). The opening is at 4 s in each.
GONE: dict[str, tuple[list[float], str | None]] = {
    "open": ([0.1, *[0.95] * 36], None),
    "closed, its samples are there": (
        [0.1, *[0.95] * 36, 0.1, 0.2, 0.3],
        "0.95 FIRE . | 0.1 OK ○ | 0.2 OK . | 0.3 OK .",
    ),
    "closed, its samples are gone too": ([0.1, *[0.95] * 3, *[0.1] * 36], None),
    "closed, and only samples above the threshold are left": (
        [0.1, *[0.95] * 3, *[0.1] * 9, *[0.95] * 30],
        None,
    ),
}


@pytest.mark.parametrize("story", GONE)
def test_an_alert_whose_opening_is_past_retention_has_a_page(tmp_path: Path, story: str) -> None:
    values, resolving = GONE[story]
    _kept_a_minute(tmp_path / "data", values)
    section, answer = alerts_of(tmp_path / "data")[0]
    assert answer["opened"]["at"] == WALL + STEP
    assert drawn_in(section, "open") is None
    if resolving is None:
        assert drawn_in(section, "resolve") is None
    else:
        assert columns_in(section, "resolve") == resolving
    reasons = withheld_in(section)
    assert reasons
    for why in reasons:
        assert FALSE_REASON not in why
        assert re.search("retained|retention", why)


def test_with_every_sample_past_retention_the_page_says_that_the_samples_are_missing(
    tmp_path: Path,
) -> None:
    """The definition is recorded, and shown on the same page."""
    now = [WALL]
    with open_disk_store(
        tmp_path / "data", [hot()], Receipts(), lambda: now[0], segment_size=512, retention=MINUTE
    ) as store:
        for i, value in enumerate([0.1, 0.95, 0.1, *[0.1] * 40]):
            now[0] = WALL + i * STEP
            store.append(A if i < 3 else B, now[0], value)
    [(section, answer)] = alerts_of(tmp_path / "data")
    assert answer["definition"]["definition"]["threshold"] == hot().threshold
    [why] = withheld_in(section)
    assert "none of the samples that the check judged is retained" in why
    assert "definition" not in why


def test_samples_that_are_only_outside_the_chart_are_not_said_to_be_gone(tmp_path: Path) -> None:
    """The alert closed at 8 s, and its chart ends 5 minutes later. The series went on for longer:
    its last minute is retained, and the check judged that too."""
    _kept_a_minute(tmp_path / "data", [0.1, 0.95, *[0.1] * 150])
    [(section, answer)] = alerts_of(tmp_path / "data")
    assert answer["closed"]["at"] == WALL + 2 * STEP
    [why] = withheld_in(section)
    assert "chart" in why
    assert "retained" not in why


def test_the_page_and_explain_of_an_alert_past_retention_are_served(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "data"
    _kept_a_minute(data, GONE["open"][0])
    [(_, answer)] = alerts_of(data)
    lsn = answer["opened"]["lsn"]
    with serving(data, shard_config(hot())) as (url, live):
        # The server's own poller reads the audit: a tick here could come between its read and
        # its fold, find nothing new, and say that all is read when nothing is folded yet.
        wait_until(lambda: live.shard()["reader"]["caught_up"])
        status, _, body = get(url, f"/alerts/hot/{KEY}/{lsn}")
        assert (status, b"0.95 &gt; 0.9" in body) == (200, True)
    said = explained(capsys, data, "hot", "--group", "host=a", "--opened", str(lsn))
    assert f"opened at LSN {lsn}, open\n" in said


# --- a group of several series --------------------------------------------------------

CORES = ({**A, "core": "0"}, {**A, "core": "1"})


# Each sample: seconds, core, value. Core 0 opens the alert, so it is the one drawn, and core 1
# closes it.
@pytest.mark.parametrize(
    "later",
    [
        [(4, 0, 0.1), (5, 1, 0.1), (6, 0, 0.2)],
        [(4, 0, 0.1), (5, 1, 0.1)],
        [(4, 0, 0.1), (5, 0, 0.2), (5, 1, 0.1), (6, 0, 0.3)],
    ],
    ids=["between two of its samples", "after its last", "at the time of one"],
)
def test_a_sample_of_the_series_drawn_is_not_marked_as_the_closing_of_another(
    tmp_path: Path, later: list[tuple[int, int, float]]
) -> None:
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for at, core, value in [(1, 0, 0.1), (1, 1, 0.1), (2, 0, 0.95), (3, 1, 0.96), *later]:
            store.append(CORES[core], at * 1_000, value)
    [(section, answer)] = alerts_of(data)
    assert answer["opened"]["inputs"][0]["labels"]["core"] == "0"
    [closing] = answer["closed"]["inputs"]
    assert (closing["labels"]["core"], closing["timestamp"]) == ("1", 5_000)
    assert drawn_in(section, "resolve") is None
    [why] = withheld_in(section)
    assert FALSE_REASON not in why
    assert "series" in why
    assert columns_in(section, "open") == "0.1 OK . | 0.95 FIRE ●"


def test_the_series_that_closed_the_alert_it_opened_is_drawn(tmp_path: Path) -> None:
    """Another one of the group joined it, and left it before."""
    data = tmp_path / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        for at, core, value in [
            (1, 0, 0.1), (2, 0, 0.95), (3, 1, 0.96), (4, 1, 0.1), (5, 0, 0.1), (6, 0, 0.2)
        ]:  # fmt: skip
            store.append(CORES[core], at * 1_000, value)
    [(section, _)] = alerts_of(data)
    assert columns_in(section, "resolve") == "0.95 FIRE ● | 0.1 OK ○ | 0.2 OK ."
    assert withheld_in(section) == []


# --- any story ------------------------------------------------------------------------

SERIES: tuple[Mapping[str, str], ...] = (*CORES, B)


@dataclass(frozen=True)
class Start:
    """Another start of the store. `threshold` None: no check."""

    threshold: float | None
    resolve: Debounce | None = None
    debounce: Debounce | None = None
    max_gap: int | None = None

    def checks(self) -> list[Check]:
        if self.threshold is None:
            return []
        return [
            Check(
                "hot",
                TEMP,
                self.threshold,
                self.debounce,
                self.resolve,
                max_gap=self.max_gap,
                independent_by=["host"],
            )
        ]


@dataclass(frozen=True)
class Values:
    """`times` samples of each series given, 4 s apart: `times` of 20 is past the minute kept."""

    of: tuple[tuple[int, float], ...]
    times: int = 1


@dataclass(frozen=True)
class Drop:
    series: int


@dataclass(frozen=True)
class Quiet:
    """Time in which no sample comes: the series that had none in it are dropped."""

    ms: int


type Step = Start | Values | Drop | Quiet

_waits = st.sampled_from([None, None, None, Samples(2), Samples(3)])
_starts = st.builds(
    Start,
    st.sampled_from([0.8, 0.9, 0.8, 0.9, None]),
    _waits,
    _waits,
    st.sampled_from([None, None, 6_000]),
)
_values = st.builds(
    Values,
    st.lists(
        st.tuples(
            st.sampled_from([0, 0, 0, 1, 1, 2]),
            st.sampled_from([0.1, 0.1, 0.85, 0.95, 0.95, math.nan]),
        ),
        min_size=1,
        max_size=3,
        unique_by=lambda one: one[0],
    ).map(tuple),
    st.sampled_from([1, 1, 1, 1, 1, 2, 3, 20]),
)
_steps = st.one_of(
    _values,
    _values,
    _values,
    _values,
    _starts,
    st.builds(Drop, st.integers(0, 2)),
    st.builds(Quiet, st.sampled_from([5_000, 30_000, 70_000])),
)


def _played(data: Path, steps: Iterable[Step]) -> None:
    now = [WALL]

    def _open(start: Start) -> Any:
        return open_disk_store(
            data,
            start.checks(),
            Receipts(),
            lambda: now[0],
            segment_size=512,
            retention=MINUTE,
        )

    store = _open(Start(0.9))
    try:
        for step in steps:
            match step:
                case Start():
                    store.close()
                    store = _open(step)
                case Drop(series):
                    store.drop_series(dict(SERIES[series]), "a story")
                case Quiet(ms):
                    now[0] += ms
                case Values(of, times):
                    for _ in range(times):
                        now[0] += STEP
                        for series, value in of:
                            store.append(dict(SERIES[series]), now[0], value)
    finally:
        store.close()


def _marked(svg: Node) -> Node:
    """The column under the edge's label."""
    [label] = svg.having("class", "edge-label")
    [column] = [
        column
        for column in svg.having("data-value")
        if label.attrs["x"] in {circle.attrs["cx"] for circle in column.tagged("circle")}
    ]
    return column


@settings(max_examples=examples(60), deadline=None)
@given(steps=st.lists(_steps, min_size=4, max_size=14))
# An opening past retention, the check edited in the alert, and closed.
@example(
    steps=[
        Values(((0, 0.1),)),
        Values(((0, 0.95),), 20),
        Start(0.8),
        Values(((0, 0.95),), 3),
        Values(((0, 0.1),), 2),
    ]
)
# Opened by one series, closed by another one at the same time.
@example(
    steps=[
        Values(((0, 0.95), (1, 0.95))),
        Values(((0, 0.1), (1, 0.95))),
        Values(((0, 0.1), (1, 0.1))),
        Values(((0, 0.1),)),
    ]
)
# On at a change of the check, that closes it, and opened again by a sample.
@example(
    steps=[
        Values(((0, 0.1),)),
        Values(((0, 0.95),)),
        Start(0.8),
        Values(((0, 0.85),)),
        Values(((0, 0.1),), 2),
    ]
)
# Dropped by an operator, and by the minute.
@example(
    steps=[
        Values(((0, 0.95), (2, 0.95))),
        Drop(0),
        Values(((0, 0.95),)),
        Quiet(70_000),
        Values(((1, 0.95),)),
        Values(((1, 0.1),), 2),
    ]
)
def test_every_alert_has_a_page_and_every_mark_on_it_is_a_decision_of_the_audit(
    steps: list[Step],
) -> None:
    with tempfile.TemporaryDirectory(prefix="gregoreo-diagrams-") as scratch:
        _played(Path(scratch) / "data", steps)
        alerts = alerts_of(Path(scratch) / "data")  # each page answered 200

    decided: dict[tuple[str, str], tuple[str, str]] = {}
    for _, answer in alerts:
        group, opened, closed = answer["group_key"], answer["opened"], answer["closed"]
        decided[group, str(opened["lsn"])] = ("●", str(opened["at"]))
        if closed is not None and closed["clock"] == "data" and closed["at"] is not None:
            decided[group, str(closed["lsn"])] = ("○", str(closed["at"]))
    for section, answer in alerts:
        event(f"opened by a {answer['opened']['cause']}")
        event(f"closed by {'nothing yet' if (end := answer['closed']) is None else end['cause']}")
        for why in withheld_in(section):
            event(f"withheld: {why[:60]}")
        for column in section.having("data-value"):
            if column.attrs["data-notify"] != ".":
                told = (column.attrs["data-notify"], column.attrs["data-t"])
                assert decided[answer["group_key"], column.attrs["data-lsn"]] == told
        for svg in section.having("data-edge"):
            edge = svg.attrs["data-edge"]
            event(f"drawn: {edge}")
            decision = answer["opened" if edge == "open" else "closed"]
            column = _marked(svg)
            assert column.attrs["data-lsn"] == str(decision["lsn"])
            for sample in decision["inputs"]:
                assert column.attrs["data-t"] == str(sample["timestamp"])
                assert float(column.attrs["data-value"]) == sample["value"]
