"""The diagram of an alert's opening begins with the samples that its definition saw.

A check knows nothing older than its definition. A series may have samples from before it: the
check was changed, or was removed and defined again, or came to a series long written. Those are on
the chart, and no check of this definition folded them. Folded into the diagram they begin a wait
that nobody waited, and it notifies at a sample where the audit has no notification.

What was before a definition is said by the order of the log. The samples have the time of their
sender, and the definition the clock of the store. The expected columns are worked out by hand from
the rules of gregoreo/facts/docs/checks.md: a value, the count of the wait, the phase, the
notification.
"""

from collections.abc import Callable, Iterator, Mapping
from contextlib import closing
from functools import partial
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check, Samples
from gregoreo.facts.domain.checks.definition import canonical
from gregoreo.facts.infrastructure.segments import segment_name
from tests.alert_diagrams import Column, drawn_in, withheld_in
from tests.board_tools import Node, tree
from tests.bundling import change
from tests.check_lives import Shard
from tests.explain_store import Receipts
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store
from tests.told_of_a_check import History

MATCHER = {"__name__": "up"}


def _up(threshold: float, wait: int | None = None, name: str = "up") -> bytes:
    debounce = None if wait is None else Samples(wait)
    return canonical(Check(name, MATCHER, threshold, debounce, independent_by=["host"]))


type Step = Callable[[History], object]
type Life = bytes | tuple[int, float] | None
"""A definition, a sample with its time, or a drop of the series."""


def _defined(threshold: float, wait: int | None = None, name: str = "up") -> Step:
    return lambda history: history.define(_up(threshold, wait, name))


def _of(*values: float, host: str = "a") -> Step:
    def _written(history: History) -> None:
        for value in values:
            history.sample(value, host=host)

    return _written


REMOVED: Step = History.remove
RESTARTED: Step = History.restart
FORGOTTEN: Step = History.forget


@pytest.fixture
def history(tmp_path: Path) -> Iterator[History]:
    with closing(History(tmp_path / "data")) as opened:
        yield opened


def _last_alert(data: Path) -> Node:
    """The diagrams of the newest alert of `up`."""
    with query_of(data) as live:
        episode = answer_of(caught_up(live), "/api/checks/up")["episodes"][0]
        where = f"/alerts/up/{episode['group_key']}/{episode['opened']['lsn']}"
        return tree(page_of(live, where)).by_id("marbles")


def _opening(section: Node) -> str:
    """The columns of the opening's diagram, in a line."""
    drawn = drawn_in(section, "open")
    assert drawn is not None, withheld_in(section)
    return _line(drawn[1])


def _line(columns: list[Column]) -> str:
    return " | ".join(" ".join(column) for column in columns)


WAITED = "0.86 1 PEND . | 0.86 2 PEND . | 0.86 . FIRE ●"
"""Three samples over 0.8 for a debounce of 3, and none before them."""

# What was done, and the opening's diagram of the last alert.
STORIES: dict[str, tuple[list[Step], str]] = {
    "a threshold lowered, with a wait": (
        # Nothing waits at 0.85 under 0.9. Under 0.8 two of them and one 0.86 would make three.
        [_defined(0.9, 3), _of(0.1, 0.85, 0.85), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a threshold lowered, with no wait": (
        [_defined(0.9), _of(0.1, 0.85), _defined(0.8), _of(0.86)],
        "0.86 . FIRE ●",
    ),
    "a wait begun under the definition before": (
        [_defined(0.7, 3), _of(0.1, 0.85, 0.85), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a wait made shorter": (
        [_defined(0.8, 4), _of(0.1, 0.85, 0.85), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a definition that closed the alert before": (
        [_defined(0.7), _of(0.1, 0.85), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a sample below the threshold right before the definition": (
        [_defined(0.9, 3), _of(0.85, 0.1), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a sample below the threshold after the definition": (
        [_defined(0.9, 3), _of(0.1, 0.85), _defined(0.8, 3), _of(0.85, 0.5, 0.86, 0.86, 0.86)],
        f"0.5 . OK . | {WAITED}",
    ),
    "the same bytes again after a removal": (
        [_defined(0.8, 3), _of(0.1, 0.85, 0.85), REMOVED, _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "the same bytes again, and samples while there was no check": (
        [
            _defined(0.8, 3),
            _of(0.1),
            REMOVED,
            _of(0.85, 0.85),
            _defined(0.8, 3),
            _of(0.86, 0.86, 0.86),
        ],
        WAITED,
    ),
    "the same bytes again after another version": (
        [
            _defined(0.8, 3),
            _of(0.1, 0.85),
            _defined(0.9, 3),
            _of(0.85),
            _defined(0.8, 3),
            _of(0.86, 0.86, 0.86),
        ],
        WAITED,
    ),
    "the check's first definition, on a series long written": (
        [_of(0.1, 0.85, 0.85), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    "a series never seen before the definition": (
        [_defined(0.9, 3), _of(0.1, 0.85, host="b"), _defined(0.8, 3), _of(0.86, 0.86, 0.86)],
        WAITED,
    ),
    # What follows ends no wait, so the samples before it stay.
    "a definition of another check inside the wait": (
        [_defined(0.8, 3), _of(0.1, 0.86), _defined(0.9, None, "temp"), _of(0.86, 0.86)],
        f"0.1 . OK . | {WAITED}",
    ),
    "a start of the store inside the wait": (
        [_defined(0.8, 3), _of(0.1, 0.86), RESTARTED, _of(0.86, 0.86)],
        f"0.1 . OK . | {WAITED}",
    ),
    # The series has its last value again after what retention deletes.
    "a definition that the log no longer holds": (
        [_defined(0.8, 3), _of(0.1), FORGOTTEN, _of(0.86, 0.86, 0.86)],
        f"0.1 . OK . | {WAITED}",
    ),
}


@pytest.mark.parametrize("story", STORIES)
def test_the_openings_diagram_begins_after_the_definition(history: History, story: str) -> None:
    steps, columns = STORIES[story]
    for step in steps:
        step(history)
    section = _last_alert(history.data)
    assert _opening(section) == columns
    assert withheld_in(section) == []


@pytest.mark.parametrize("ahead", [False, True], ids=["one clock", "another series' clock ahead"])
def test_what_a_definition_saw_is_told_of_the_series_that_is_drawn(
    tmp_path: Path, *, ahead: bool
) -> None:
    """The host has two series, and the clock of core 1 may be hours ahead. By the group's newest
    time every sample of core 0 would be from before the definition."""
    data = tmp_path / "data"
    of_one = 3_600_000 if ahead else 4
    with open_disk_store(data, [], Receipts()) as store:

        def _written(core: int, at: int, value: float) -> None:
            store.append({**MATCHER, "host": "a", "core": str(core)}, at, value)

        change(store, {"up": _up(0.9, 3)})
        _written(0, 1, 0.1)
        _written(0, 2, 0.85)
        _written(0, 3, 0.85)
        _written(1, of_one, 0.1)
        change(store, {"up": _up(0.8, 3)})
        for at in (5, 6, 7):
            _written(0, at, 0.86)
    assert _opening(_last_alert(data)) == WAITED


# A drop ends the life of a series. Its next one has a clock of its own, and may begin earlier.
LIVES: dict[str, tuple[list[Life], str]] = {
    "back after the definition": (
        [_up(0.9, 3), (101, 0.1), (102, 0.85), None, _up(0.8, 3), (5, 0.86), (6, 0.86), (7, 0.86)],
        WAITED,
    ),
    "back after the definition, below the threshold first": (
        [
            *(_up(0.9, 3), (101, 0.1), None, _up(0.8, 3)),
            *((5, 0.1), (6, 0.86), (7, 0.86), (8, 0.86)),
        ],
        f"0.1 . OK . | {WAITED}",
    ),
    "back after the definition, and past the time it had": (
        [_up(0.9, 3), (6, 0.85), None, _up(0.8, 3), (5, 0.86), (6, 0.86), (7, 0.86)],
        WAITED,
    ),
    "back before the definition": (
        [
            *(_up(0.9, 3), (101, 0.1), None, (3, 0.85), (4, 0.85)),
            *(_up(0.8, 3), (5, 0.86), (6, 0.86), (7, 0.86)),
        ],
        WAITED,
    ),
    "dropped after the definition": (
        [
            *(_up(0.9, 3), (101, 0.85), _up(0.8, 3), (102, 0.86), None),
            *((5, 0.86), (6, 0.86), (7, 0.86)),
        ],
        WAITED,
    ),
}


# The chart begins 5 minutes before the opening. What is before that is read for the diagram alone.
TIMES: dict[str, tuple[list[Life], str]] = {
    "the sample before the definition at the time 0": (
        [_up(0.9, 3), (0, 0.85), _up(0.8, 3), (5, 0.86), (6, 0.86), (7, 0.86)],
        WAITED,
    ),
    "the samples before the definition before the chart too": (
        [
            *(_up(0.9, 3), (60_000, 0.1), (120_000, 0.85), _up(0.8, 3)),
            *((240_000, 0.86), (420_000, 0.86), (600_000, 0.86)),
        ],
        WAITED,
    ),
}


def _lived(data: Path, steps: list[Life]) -> Node:
    """What was done to one series, and the diagrams of the newest alert."""
    labels = {**MATCHER, "host": "a"}
    with open_disk_store(data, [], Receipts(), lambda: 0) as store:
        for step in steps:
            if step is None:
                store.drop_series(labels, "the host is gone")
            elif isinstance(step, bytes):
                change(store, {"up": step})
            else:
                assert store.append(labels, *step) is not None
    return _last_alert(data)


@pytest.mark.parametrize("story", LIVES)
def test_what_a_definition_saw_of_a_series_that_came_back_is_told_by_its_own_clock(
    tmp_path: Path, story: str
) -> None:
    """The times of the life before say nothing of the one that the alert is of."""
    steps, columns = LIVES[story]
    section = _lived(tmp_path / "data", steps)
    assert withheld_in(section) == []
    assert _opening(section) == columns


@pytest.mark.parametrize("story", TIMES)
def test_a_sample_from_before_the_definition_is_left_out_at_any_time(
    tmp_path: Path, story: str
) -> None:
    steps, columns = TIMES[story]
    assert _opening(_lived(tmp_path / "data", steps)) == columns


def test_a_resolvings_diagram_begins_inside_its_alert(history: History) -> None:
    """At the last sample above the threshold: the alert's own, whatever was before it."""
    for step in (_defined(0.9), _of(0.1, 0.85), _defined(0.8), _of(0.86, 0.1)):
        step(history)
    section = _last_alert(history.data)
    assert _opening(section) == "0.86 . FIRE ● | 0.1 . OK ○"
    drawn = drawn_in(section, "resolve")
    assert drawn is not None
    assert _line(drawn[1]) == "0.86 . FIRE ● | 0.1 . OK ○"


def test_the_chart_keeps_the_samples_from_before_the_definition(history: History) -> None:
    """A chart shows a series, and the diagram what a check made of it."""
    for step in (_defined(0.9), _of(0.1, 0.85), _defined(0.8), _of(0.86)):
        step(history)
    with query_of(history.data) as live:
        episode = answer_of(caught_up(live), "/api/checks/up")["episodes"][0]
        asked = f"check=up&group_key={episode['group_key']}&opening_lsn={episode['opened']['lsn']}"
        points = answer_of(live, f"/api/series?{asked}")["points"]
    assert [value for _, value in points] == [0.1, 0.85, 0.86]


def _gone(segment: Path) -> None:
    segment.unlink()


def _cut(segment: Path) -> None:
    segment.write_bytes(segment.read_bytes()[:60])  # the header record only


HARMS: Mapping[str, Callable[[Path], None]] = {"moved": _gone, "refused": _cut}


@pytest.mark.parametrize("harm", HARMS)
def test_a_diagram_whose_beginning_is_not_known_is_not_drawn_from_an_older_sample(
    tmp_path: Path, harm: str
) -> None:
    """The log cannot be read while the page is asked for. The page is answered. Its diagram may
    be withheld, with a reason, or right, and never tells of a sample that the check did not see.
    The failure is not kept."""
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.85)
    shard.define("hot", 0.8)
    shard.samples(0.86)
    segment = shard.data / segment_name(0)
    whole = segment.read_bytes()
    with query_of(shard.data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        where = f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"
        page = partial(page_of, live, where)
        HARMS[harm](segment)
        section = tree(page()).by_id("marbles")
        if drawn_in(section, "open") is None:
            [why] = withheld_in(section)
            assert "samples" in why
            assert "definition" not in why
        else:
            assert _opening(section) == "0.86 . FIRE ●"
        segment.write_bytes(whole)
        assert _opening(tree(page()).by_id("marbles")) == "0.86 . FIRE ●"
