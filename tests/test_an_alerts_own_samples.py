"""An alert that ends in wall time ends at a sample of its own.

A definition, a removal and a drop have no place in data time. Such a closing stands at the newest
sample of the alert's group that the log has before it (tests/test_where_a_closing_stands.py).
Only the samples from the opening on are the alert's: a group may have several series, each by the
clock of its sender, and one with its clock ahead may have a later time in a sample written before
the alert opened. The alert was not on then. Counted, it would keep the alert on the page for hours
after the last sample that kept it on.

Host a has several cores and one alert for all. The clock of one of them is minutes ahead.
"""

from collections.abc import Sequence
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import canonical
from gregoreo.ingest.application import TimeSeriesStore
from tests.bundling import change
from tests.check_lives import MINUTE, Shard
from tests.explain_store import WALL, Receipts
from tests.readers import answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store
from tests.test_where_a_closing_stands import FACT, SAMPLE, Drawn, page_drawn

type Write = float | tuple[int, int, float]
"""A definition with this threshold, or a sample: the core, the minute by its clock, the value."""


def _up(threshold: float) -> bytes:
    return canonical(Check("up", {"__name__": "up"}, threshold, independent_by=["host"]))


def _write(store: TimeSeriesStore, one: Write | None) -> None:
    """None: a drop of core 1."""
    if one is None:
        store.drop_series({"core": "1"}, "the core is gone")
    elif isinstance(one, float):
        change(store, {"up": _up(one)})
    else:
        core, minute, value = one
        labels = {"__name__": "up", "host": "a", "core": str(core)}
        assert store.append(labels, minute * MINUTE, value) is not None


def _end(store: TimeSeriesStore, ends: str) -> None:
    if ends == "dropped series":
        store.drop_series({"host": "a"}, "the host is gone")
    else:
        change(store, {"up": _up(0.95) if ends == "check defined" else None})


def _written(data: Path, writes: Sequence[Write | None], ends: str, *, rolled: bool) -> None:
    """The writes, and what closes the alert. `rolled`: each in a segment of its own."""
    with open_disk_store(data, [], Receipts(), lambda: WALL, segment_size=1) as store:
        for one in writes:
            _write(store, one)
            if rolled:
                store.roll_and_retain()
        _end(store, ends)
        if rolled:
            for minute in (1, 2):
                store.roll_and_retain()
                store.append({"__name__": "up", "host": "b"}, minute * MINUTE, 0.1)


def _stands(drawn: Sequence[Drawn], opened: int, place: int, ends: str, note: str) -> None:
    """In both layouts the alert is on from minute `opened` to minute `place`, and the mark of
    what closed it is there."""
    assert len(drawn) == 2
    for one in drawn:
        assert one.region == (opened, place)
        assert one.firing in ([(opened, place)], []) if place == opened else [(opened, place)]
        assert [(start, end) for _, start, end in one.thresholds] == [(opened, place)]
        [mark] = [at for what, at in one.marks.items() if ends in what and "deliv" not in what]
        assert mark == (place, note)


ENDS = ["check defined", "check removed", "dropped series"]

# What was written, and of the last alert the minutes it opened and ended at, and what the title
# of its closing says of the place.
STORIES: dict[str, tuple[list[Write], tuple[int, int, str]]] = {
    "ahead, before the definition": (
        [0.9, (0, 1, 0.1), (1, 9, 0.1), 0.8, (0, 3, 0.86), (0, 4, 0.86)],
        (3, 4, SAMPLE),
    ),
    "ahead, after the definition and before the opening": (
        [0.8, (0, 1, 0.1), (1, 9, 0.1), (0, 3, 0.86), (0, 4, 0.86)],
        (3, 4, SAMPLE),
    ),
    "ahead, in the alert before": (
        [0.7, (1, 9, 0.86), 0.8, (0, 3, 0.86), (0, 4, 0.86)],
        (3, 4, SAMPLE),
    ),
    # The opening's own sample is the last of the alert's.
    "ahead, and nothing after the opening": (
        [0.8, (0, 1, 0.1), (1, 9, 0.1), (0, 3, 0.86)],
        (3, 3, FACT),
    ),
    "ahead before the opening, and behind it after": (
        [0.8, (1, 1, 0.1), (2, 9, 0.1), (0, 3, 0.86), (1, 2, 0.1)],
        (3, 3, FACT),
    ),
    # These are the alert's own, whichever core they are of.
    "ahead, before the opening and after": (
        [0.8, (0, 1, 0.1), (1, 9, 0.1), (0, 3, 0.86), (0, 4, 0.86), (1, 10, 0.1)],
        (3, 10, SAMPLE),
    ),
    "ahead, after the opening alone": (
        [0.8, (0, 1, 0.1), (0, 3, 0.86), (1, 9, 0.1), (0, 4, 0.86)],
        (3, 9, SAMPLE),
    ),
}


def _newest_alert(data: Path) -> tuple[list[Drawn], str]:
    """The page of the newest alert of host a, and the cause of its closing."""
    with query_of(data) as live:
        episode = answer_of(caught_up(live), "/api/checks/up")["episodes"][0]
        where = f"alerts/up/{episode['group_key']}/{episode['opened']['lsn']}"
        cause = answer_of(live, f"/api/{where}")["closed"]["cause"]
        return page_drawn(page_of(live, f"/{where}")), cause


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "a segment for each"])
@pytest.mark.parametrize("ends", ENDS)
@pytest.mark.parametrize("story", STORIES)
def test_an_alert_ends_at_the_newest_sample_from_its_opening_on(
    tmp_path: Path, story: str, ends: str, *, rolled: bool
) -> None:
    writes, (opened, place, note) = STORIES[story]
    _written(tmp_path / "data", writes, ends, rolled=rolled)
    drawn, cause = _newest_alert(tmp_path / "data")
    assert (
        cause
        == {
            "check defined": "defined check",
            "check removed": "removed check",
            "dropped series": "dropped series",
        }[ends]
    )
    _stands(drawn, opened, place, ends, note)


@pytest.mark.parametrize("ends", ENDS)
def test_a_reader_that_follows_and_a_fresh_one_end_it_at_one_place(
    tmp_path: Path, ends: str
) -> None:
    """Also when the samples before the opening are compacted, and when they and the opening are
    past retention: what is left of the alert's own says the place. Then that goes too."""
    data = tmp_path / "data"
    writes, _ = STORIES["ahead, after the definition and before the opening"]
    with (
        open_disk_store(data, [], Receipts(), lambda: WALL, segment_size=1) as store,
        query_of(data) as live,
    ):
        for one in writes:
            _write(store, one)
            store.roll_and_retain()
            caught_up(live)
        _end(store, ends)
        for minute in (1, 2):
            store.roll_and_retain()
            store.append({"__name__": "up", "host": "b"}, minute * MINUTE, 0.1)
        store.close()
        [episode] = answer_of(caught_up(live), "/api/checks/up")["episodes"]
        where = f"/alerts/up/{episode['group_key']}/{episode['opened']['lsn']}"

        def _placed(place: int, note: str) -> None:
            followed = page_drawn(page_of(caught_up(live), where))
            with query_of(data) as fresh:
                assert page_drawn(page_of(caught_up(fresh), where)) == followed
            _stands(followed, 3, place, ends, note)

        kept = Shard(data, "by hand")
        _placed(4, SAMPLE)
        # A segment for each: the definition, minutes 1, 9 and 3, the delivery, minute 4.
        for _ in range(6):
            kept.compact()
            _placed(4, SAMPLE)
        for _ in range(5):
            kept.forget()
            _placed(4, SAMPLE)
        kept.forget()  # the segment of minute 4
        _placed(3, FACT)


# One record of samples, and the minutes that the alert opened and ended at.
RECORDS: dict[str, tuple[list[tuple[int, int, float]], tuple[int, int]]] = {
    "ahead, before the one that opened it": ([(1, 9, 0.1), (0, 3, 0.86), (0, 4, 0.86)], (3, 4)),
    "ahead, after the one that opened it": ([(0, 3, 0.86), (1, 9, 0.1), (0, 4, 0.86)], (3, 9)),
}


@pytest.mark.parametrize("ends", ENDS)
@pytest.mark.parametrize("record", RECORDS)
def test_the_samples_of_one_record_are_the_alerts_from_the_one_that_opened_it(
    tmp_path: Path, record: str, ends: str
) -> None:
    samples, (opened, place) = RECORDS[record]
    data = tmp_path / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        _write(store, 0.8)
        store.append_batch(
            [
                ({"__name__": "up", "host": "a", "core": str(core)}, minute * MINUTE, value)
                for core, minute, value in samples
            ]
        )
        _end(store, ends)
    drawn, _ = _newest_alert(data)
    _stands(drawn, opened, place, ends, SAMPLE)


# Core 1 is dropped and comes back with an earlier clock. Its two lives are two series.
RETURNS: dict[str, tuple[list[Write | None], tuple[int, int, str]]] = {
    "back in the alert": (
        [0.8, (1, 9, 0.1), None, (0, 3, 0.86), (0, 4, 0.86), (1, 5, 0.1)],
        (3, 5, SAMPLE),
    ),
    "back in the alert, at the time it had": (
        [0.8, (1, 9, 0.1), None, (0, 3, 0.86), (0, 4, 0.86), (1, 9, 0.1)],
        (3, 9, SAMPLE),
    ),
    "back before the alert": (
        [0.8, (1, 9, 0.1), None, (1, 7, 0.1), (0, 3, 0.86), (0, 4, 0.86)],
        (3, 4, SAMPLE),
    ),
    "dropped in the alert and back in it": (
        [0.8, (1, 9, 0.1), (0, 3, 0.86), None, (0, 4, 0.86), (1, 5, 0.1)],
        (3, 5, SAMPLE),
    ),
    "not back": (
        [0.8, (1, 9, 0.1), None, (0, 3, 0.86), (0, 4, 0.86)],
        (3, 4, SAMPLE),
    ),
}


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "a segment for each"])
@pytest.mark.parametrize("ends", ENDS)
@pytest.mark.parametrize("story", RETURNS)
def test_a_series_that_came_back_counts_by_its_own_samples(
    tmp_path: Path, story: str, ends: str, *, rolled: bool
) -> None:
    writes, (opened, place, note) = RETURNS[story]
    _written(tmp_path / "data", writes, ends, rolled=rolled)
    drawn, _ = _newest_alert(tmp_path / "data")
    _stands(drawn, opened, place, ends, note)
