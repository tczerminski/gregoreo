"""What it costs to say where a closing in wall time stands, and what a page does without it.

The place is the time of the newest sample before a fact, by the order of the log
(tests/test_where_a_closing_stands.py). Nothing that `query` holds in memory has that order, so
a segment is read. The bound is counted here: one read for a fact, however often its alert is
looked at, and no lock held meanwhile. A log that can't be read costs the place, not the page.
"""

import sys
import threading
from collections.abc import Callable, Collection, Iterator, Mapping
from contextlib import closing, contextmanager
from pathlib import Path
from typing import override

import pytest

from gregoreo import query
from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of, segment_name
from gregoreo.query.application.chart import LogMoved, LogRefused, Selector
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.background import in_background
from tests.check_lives import MINUTE, Shard
from tests.page_tools import answered
from tests.readers import answer_of, caught_up, page_of
from tests.serving import WAIT
from tests.stores import disk_events
from tests.test_live_shard import wait_until
from tests.test_where_a_closing_stands import FACT, SAMPLE, page_drawn


class _Follower(LogFollower):
    """The follower of the log, that says each read of a place and may be stopped in one."""

    def __init__(self, medium: DiskMedium) -> None:
        super().__init__(medium)
        self.reads: list[tuple[int, int]] = []
        self.inside = threading.Event()
        self.go = threading.Event()
        self.go.set()
        # What the next read ends with, in place of an answer.
        self.fails: Exception | None = None

    @override
    def last_before(self, start: int, lsn: int, series_ids: Collection[int]) -> Mapping[int, int]:
        self.reads.append((start, lsn))
        self.inside.set()
        assert self.go.wait(WAIT)
        failure, self.fails = self.fails, None
        if failure is not None:
            raise failure
        return super().last_before(start, lsn, series_ids)


class _Series(SeriesCache):
    """The cache that a page asks, that says each question of a place. A test may stand in for
    the answer's way to it."""

    def __init__(self, follower: _Follower) -> None:
        super().__init__(follower)
        self.asked: list[int] = []
        self.selector: Callable[[Selector], Selector] = lambda selector: selector

    @override
    def last_sample(self, selector: Selector, lsn: int) -> int | None:
        self.asked.append(lsn)
        return super().last_sample(self.selector(selector), lsn)


@contextmanager
def _asked(data: Path) -> Iterator[tuple[LiveShard, _Series, _Follower]]:
    with query.open_explorer(data) as explorer, DiskMedium(data, base_of, read_only=True) as medium:
        follower = _Follower(medium)
        series = _Series(follower)
        yield caught_up(LiveShard(explorer, series)), series, follower


@contextmanager
def _served(data: Path) -> Iterator[tuple[LiveShard, _Follower]]:
    with _asked(data) as (live, _, follower):
        yield live, follower


def _alert(live: LiveShard) -> str:
    """The address of the one alert of `hot`."""
    [episode] = answer_of(live, "/api/checks/hot")["episodes"]
    return f"/alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"


@pytest.fixture
def shard(tmp_path: Path) -> Shard:
    """An alert from minute 2, seen until minute 3, and then closed by a definition."""
    shard = Shard(tmp_path / "data", "by hand")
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


def test_a_page_asks_once_for_the_place_of_each_fact(shard: Shard) -> None:
    """Its chart, its strip and its marks are drawn by one answer. Asked twice, the log might
    fail once between them, and the picture would end at one place and its marks say another."""
    shard.quarantine("hot")
    shard.samples(0.63)
    shard.define("hot", 0.85)
    with _asked(shard.data) as (live, series, _):
        where = _alert(live)
        assert series.asked == []
        page_of(live, where)
        assert len(series.asked) == 2
        assert len(set(series.asked)) == 2


PAGES = 8


@contextmanager
def _pages_at_once(live: LiveShard, follower: _Follower, where: str) -> Iterator[list[str]]:
    """Pages of one alert, asked for while the first one reads the log: what each answered, once
    the block has said how that read ends."""

    def _waits(thread: threading.Thread) -> bool:
        """In a wait of `threading`: for the read, its own or that of another page. By the
        name too: a thread that only starts is in the same file."""
        frame = sys._current_frames().get(thread.ident or 0)  # noqa: SLF001 (documented)
        if frame is None:
            return False
        return (frame.f_code.co_filename, frame.f_code.co_name) == (threading.__file__, "wait")

    follower.go.clear()
    pages: list[str] = []
    before = set(threading.enumerate())
    asking = [in_background(answered, live, "GET", where) for _ in range(PAGES)]
    threads = [thread for thread in threading.enumerate() if thread not in before]
    try:
        wait_until(lambda: all(_waits(thread) for thread in threads))
        yield pages
    finally:
        follower.go.set()
    pages += [page.result(WAIT).body.decode() for page in asking]


def test_pages_at_once_share_one_read(shard: Shard) -> None:
    """An alert that fires is opened by many at one time, from one notification."""
    shard.define("hot", 0.85)
    with _served(shard.data) as (live, follower):
        where = _alert(live)
        with _pages_at_once(live, follower, where) as pages:
            pass
        assert len(follower.reads) == 1
        assert len(pages) == PAGES
        for html in pages:
            assert [drawn.region for drawn in page_drawn(html)] == [(2, 3)] * 2


@pytest.mark.parametrize(
    "failure", [LogMoved("the segment went"), LogRefused("damage")], ids=["moved", "refused"]
)
def test_a_shared_read_that_fails_costs_each_page_the_place_and_is_not_kept(
    shard: Shard, failure: Exception
) -> None:
    shard.define("hot", 0.85)
    with _served(shard.data) as (live, follower):
        where = _alert(live)
        with _pages_at_once(live, follower, where) as pages:
            follower.fails = failure
        assert len(follower.reads) == 1
        assert len(pages) == PAGES
        for html in pages:
            assert [drawn.region for drawn in page_drawn(html)] == [(2, 2)] * 2
        assert [drawn.region for drawn in page_drawn(page_of(live, where))] == [(2, 3)] * 2
        assert len(follower.reads) == 2


def test_a_retention_that_comes_while_a_place_is_asked_for_costs_the_place(shard: Shard) -> None:
    """The log is followed between two steps of the answer, and the fact's segment goes. The
    follower polls when the question is first compared with those asked before."""
    shard.define("hot", 0.85)
    shard.roll()
    shard.samples(0.1, host="b")

    class Polling(Selector):
        """Lets the follower in, once."""

        @override
        def __hash__(self) -> int:
            if waiting:
                waiting.pop()()
            return hash((self.labels, self.group))

    with _asked(shard.data) as (live, series, _):
        where = _alert(live)
        shard.forget()
        waiting = [series.poll]
        series.selector = lambda asked: Polling(asked.labels, asked.group)
        for _ in range(2):
            for drawn in page_drawn(page_of(live, where)):
                assert drawn.region == (2, 2)
                assert [at for what, at in drawn.marks.items() if "check defined" in what] == [
                    (2, FACT)
                ]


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


def _record_of_the_last_sample(shard: Shard) -> int:
    """Where the record begins that holds the alert's last sample, at minute 3."""
    with (
        DiskMedium(shard.data, base_of, read_only=True) as medium,
        closing(medium.open(segment_name(0), 0)) as file,
    ):
        starts = [lsn for lsn, _, _ in file.follow(0)]
    [sampled] = [
        entry.lsn
        for entry in disk_events(shard.data)
        if isinstance(entry.event, SampleAppended) and entry.event.sample.timestamp == 3 * MINUTE
    ]
    return max(lsn for lsn in starts if lsn <= sampled)


@pytest.mark.parametrize("closed", [True, False], ids=["a closed segment", "the active one"])
@pytest.mark.parametrize("harm", ["ends at a record", "ends in a record", "is damaged"])
def test_a_segment_that_stops_before_the_fact_says_no_place(
    shard: Shard, harm: str, *, closed: bool
) -> None:
    """The samples up to there are not all that there were before the fact: the last of them would
    pass for the alert's last one. It is as a log that is refused, and nothing of it is kept."""
    shard.samples(0.63)  # minute 4: the harm takes this one and the one before
    shard.define("hot", 0.85)
    if closed:
        shard.roll()
    segment = shard.data / segment_name(0)
    whole = segment.read_bytes()
    at = _record_of_the_last_sample(shard)
    with _served(shard.data) as (live, _):
        where = _alert(live)
        if harm == "is damaged":
            segment.write_bytes(
                whole[: at + 12] + bytes([whole[at + 12] ^ 0xFF]) + whole[at + 13 :]
            )
        else:
            segment.write_bytes(whole[: at + (0 if harm == "ends at a record" else 12)])
        for drawn in page_drawn(page_of(live, where)):
            assert drawn.region == (2, 2)
            assert [at for what, at in drawn.marks.items() if "check defined" in what] == [
                (2, FACT)
            ]
        segment.write_bytes(whole)
        for drawn in page_drawn(page_of(live, where)):
            assert drawn.region == (2, 4)
            assert [at for what, at in drawn.marks.items() if "check defined" in what] == [
                (4, SAMPLE)
            ]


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
