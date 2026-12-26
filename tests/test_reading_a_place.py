"""What it costs to say where a closing in wall time stands, and what a page does without it.

The place is the time of the newest sample before a fact, by the order of the log
(tests/test_where_a_closing_stands.py). Nothing that `query` holds in memory has that order, so
a segment is read. The bound is counted here: one read for a fact, however often its alert is
looked at, and no lock held meanwhile. A log that can't be read costs the place, not the page.
"""

import threading
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import override

import pytest

from gregoreo import query
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of, segment_name
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.background import in_background
from tests.check_lives import Shard
from tests.readers import answer_of, caught_up, page_of
from tests.serving import WAIT
from tests.test_where_a_closing_stands import FACT, SAMPLE, page_drawn


class _Follower(LogFollower):
    """The follower of the log, that says each read of a place and may be stopped in one."""

    def __init__(self, medium: DiskMedium) -> None:
        super().__init__(medium)
        self.reads: list[tuple[int, int]] = []
        self.inside = threading.Event()
        self.go = threading.Event()
        self.go.set()

    @override
    def last_before(self, start: int, lsn: int, series_ids: Collection[int]) -> Mapping[int, int]:
        self.reads.append((start, lsn))
        self.inside.set()
        assert self.go.wait(WAIT)
        return super().last_before(start, lsn, series_ids)


@contextmanager
def _served(data: Path) -> Iterator[tuple[LiveShard, _Follower]]:
    with query.open_explorer(data) as explorer, DiskMedium(data, base_of, read_only=True) as medium:
        follower = _Follower(medium)
        yield caught_up(LiveShard(explorer, SeriesCache(follower))), follower


def _alert(live: LiveShard) -> str:
    """The address of the one alert of `hot`."""
    [episode] = answer_of(live, "/api/checks/hot")["episodes"]
    return f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"


@pytest.fixture
def shard(tmp_path: Path) -> Shard:
    """An alert from minute 2, seen until minute 3, and then closed by a definition."""
    shard = Shard(tmp_path / "data", "alone")
    shard.define("hot", 0.55)
    shard.samples(0.1, 0.6, 0.62)
    return shard


def test_the_log_is_read_once_for_each_fact_that_stopped_the_check(shard: Shard) -> None:
    shard.quarantine("hot")
    shard.samples(0.63)
    shard.define("hot", 0.85)
    with _served(shard.data) as (live, follower):
        where = _alert(live)
        assert follower.reads == []  # a check's answer places nothing
        page = page_of(live, where)
        facts = answer_of(live, f"/api{where}")["facts"]
        [quarantined] = [row["lsn"] for row in facts if row["kind"] == "check_quarantined"]
        [_, (_, defined, _)] = shard.written()
        assert sorted(follower.reads) == [(0, quarantined), (0, defined)]
        # The page again, also once the log went on: what was before a fact stays.
        assert page_of(live, where) == page
        shard.samples(0.7)
        page_of(caught_up(live), where)
        assert len(follower.reads) == 2


def test_an_alert_that_a_sample_closed_reads_nothing(shard: Shard) -> None:
    shard.samples(0.1)
    with _served(shard.data) as (live, follower):
        page_of(live, _alert(live))
        assert follower.reads == []


def test_nothing_waits_for_the_read_of_a_place(shard: Shard) -> None:
    """A segment may be large. While it is read for one page, the status page is answered, and the
    log is followed."""
    shard.define("hot", 0.85)
    with _served(shard.data) as (live, follower):
        where = _alert(live)
        follower.go.clear()
        reader = in_background(page_of, live, where)
        try:
            assert follower.inside.wait(WAIT)
            assert "hot" in page_of(live, "/")
            before = live.position
            newest = live.newest()
            shard.samples(0.9)  # minute 4: it fires again, over 0.85
            assert caught_up(live).position > before
            assert live.newest() != newest
            assert len(answer_of(live, "/api/checks/hot")["episodes"]) == 2
            assert not reader.done()
        finally:
            follower.go.set()
        for drawn in page_drawn(reader.result(WAIT)):
            assert drawn.region == (2, 3)


def _gone(segment: Path) -> None:
    segment.unlink()


def _cut(segment: Path) -> None:
    segment.write_bytes(segment.read_bytes()[:60])  # the header record only


@pytest.mark.parametrize("fails", [_gone, _cut], ids=["the log moved", "the log is refused"])
def test_a_page_is_answered_when_the_log_cannot_be_read(
    shard: Shard, fails: Callable[[Path], None]
) -> None:
    """The closing is then at the last fact in data time, and its title says so. The failure is not
    kept: the next page that can read has the place."""
    shard.define("hot", 0.85)
    segment = shard.data / segment_name(0)
    whole = segment.read_bytes()
    with _served(shard.data) as (live, _):
        where = _alert(live)
        fails(segment)
        for drawn in page_drawn(page_of(live, where)):
            assert drawn.region == (2, 2)
            assert [at for what, at in drawn.marks.items() if "check defined" in what] == [
                (2, FACT)
            ]
        segment.write_bytes(whole)
        for drawn in page_drawn(page_of(live, where)):
            assert drawn.region == (2, 3)
            assert [at for what, at in drawn.marks.items() if "check defined" in what] == [
                (3, SAMPLE)
            ]
