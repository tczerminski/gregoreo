"""LiveShard and its `BoardWatch`: when the watch is told what is owed, and the `overdue` event
that says so to a client whose page is open.

No fact says that nobody delivers, so the turn to overdue comes with no entry: a tick that
folded nothing has to send something. The word is about one oldest, and the view may have gone
on to another one by a tick that told the watch nothing, or a client may be behind the view: no
client may ever hear of a wait that is not the one its page shows.

Over a real store that owes what it decided, as nobody reports for it unless the test does, and
a real `LiveShard` beside it, ticked by hand. The watch has two clocks which stand where the
test puts them. A follower runs on the test's own thread where it can (`heard`); where one has
to be parked, the test waits for `parked`, and a gate holds the coalescing window.
"""

import errno
import math
import os
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Unpack, override

import pytest

from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Config
from gregoreo.query.adapters.http.query_http import sse_frame
from gregoreo.query.application import live_shard
from gregoreo.query.application.board_watch import BoardWatch, still_overdue
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import UNKNOWN, Event, LiveShard
from gregoreo.query.application.series_cache import SeriesCache
from gregoreo.query.domain.shard_view import ShardView
from gregoreo.query.infrastructure.series_follower import LogFollower
from tests.audit_entries import DB, config, firing, fold
from tests.explain_store import WALL, A, B, hot
from tests.gateway_peers import Clock
from tests.readers import DefinedOnly, open_live_shard
from tests.stores import audit_writes, open_disk_store
from tests.test_board_watch import Wall
from tests.test_live_shard import KEEPALIVE, wait_until
from tests.test_live_stream import Gate, follow_in_thread

C = {"__name__": "temp", "host": "c"}


class Clocks:
    """The watch's two clocks. The monotonic one starts at 0 s, when the wall says 1000 ms."""

    def __init__(self) -> None:
        self._monotonic, self._wall = Clock(), Wall(1_000)
        self.watch = BoardWatch(self._monotonic, self._wall)

    def at(self, seconds: float) -> None:
        self._monotonic.now = seconds
        self._wall.now = 1_000 + round(seconds * 1_000)


def woken(_window: float) -> None:
    """The coalescing wait of a shard whose followers run on the test's thread: while one waits
    nothing can change, so one that is woken goes round for nothing, and would for ever."""
    raise AssertionError("a follower was woken with nothing to send")


@contextmanager
def owing(
    data: Path, **options: Unpack[LiveShard.Options]
) -> Iterator[tuple[TimeSeriesStore, LiveShard, Clocks]]:
    """A store that nobody delivers for, the shard beside it, and the clocks of its watch."""
    clocks = Clocks()
    settings: LiveShard.Options = {"watch": clocks.watch, "coalescing_wait": woken, **options}
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        open_live_shard(data, None, **settings) as live,
    ):
        yield store, live, clocks


def alert(store: TimeSeriesStore, host: dict[str, str]) -> int:
    """`host`'s alert fires; the LSN of the decision, which is owed from then on."""
    lsn = store.append(host, 1_000, 0.95)
    assert lsn is not None
    return lsn


def deliver(store: TimeSeriesStore, lsn: int) -> None:
    """Somebody reports the notification decided at `lsn` as delivered."""
    [name] = [NotificationName.of(owed) for owed in store.owed if owed.lsn == lsn]
    assert store.report_delivered([ReportedDelivery(name, WALL, ())]) == []


def tick_at(live: LiveShard, clocks: Clocks, seconds: float) -> None:
    clocks.at(seconds)
    live.tick()


def ticks_behind(live: LiveShard) -> Iterator[None]:
    """Ticks until one reads the audit to its end; yields after each that did not."""
    for _ in range(10_000):
        if not live.tick():
            return
        yield
    raise AssertionError("the audit's end is never reached")


def word(live: LiveShard) -> BoardWatch.Overdue | None:
    """`live.overdue`, asked by a call: a type checker takes a property to stay what it was."""
    return live.overdue


def shown(live: LiveShard) -> BoardWatch.Overdue | None:
    """The word as a page rendered at this moment has it: only about the view's own oldest."""
    overdue = live.overdue
    return live.snapshot(lambda view: still_overdue(view, overdue))[0]


def oldest_owed(live: LiveShard) -> int | None:
    oldest = live.snapshot(ShardView.oldest_owed)[0]
    return None if oldest is None else oldest[0].lsn


class Gone(Exception):
    """The client went away."""


def heard(
    live: LiveShard,
    after: tuple[int, int],
    meanwhile: Callable[[Event], object] = lambda _: None,
) -> list[Event]:
    """What a client that connects at `after` is sent until three keepalives came in a row, with
    `meanwhile` happening during each send. On the test's own thread, with no wait at all."""
    events: list[Event] = []
    quiet = 0

    def send(event: Event | None) -> None:
        nonlocal quiet
        if event is not None:
            quiet = 0
            events.append(event)
            assert len(events) < 10, "the stream never goes quiet"
            meanwhile(event)
        elif (quiet := quiet + 1) == 3:
            raise Gone

    with pytest.raises(Gone):
        live.follow(after, send, keepalive=0)
    return events


def kinds(events: Sequence[Event]) -> list[str]:
    return [event.kind for event in events]


# The word: who is told, and when.


def test_sixty_seconds_with_no_entry_turn_overdue_at_a_tick(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        assert word(live) is None
        first = alert(store, A)
        tick_at(live, clocks, 0)
        assert word(live) is None
        position = live.position
        tick_at(live, clocks, 59.999)
        assert word(live) is None
        clocks.at(60)
        assert live.tick() is False
        assert word(live) == BoardWatch.Overdue(first, 1_000)
        # Nothing was folded: no client lacks an entry.
        assert live.position == position
        assert live.changes_after(position) is None


def test_nothing_owed_is_never_overdue(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 1_000)
        assert word(live) is None
        # What was owed for a moment does not count either.
        deliver(store, alert(store, A))
        tick_at(live, clocks, 1_001)
        tick_at(live, clocks, 2_000)
        assert word(live) is None
        assert live.overdue_at(live.position, -1) == (0, None)


def test_the_word_names_the_decision_owed_and_not_the_opening_of_its_alert(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with owing(data) as (store, live, clocks):
        deliver(store, alert(store, A))
        closing = store.append(A, 2_000, 0.1)
        assert closing is not None
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        assert word(live) == BoardWatch.Overdue(closing, 1_000)
        deliver(store, closing)
        again = store.append(A, 3_000, 0.95)
        assert again is not None
        deliver(store, again)
    # A config without the check closes its alert: one notification, with no opening at all.
    clocks = Clocks()
    with (
        open_disk_store(data, [], clock=lambda: WALL) as store,
        open_live_shard(data, None, watch=clocks.watch) as live,
    ):
        [removal] = store.owed
        assert removal.lsn > again
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        assert word(live) == BoardWatch.Overdue(removal.lsn, 1_000)


def test_a_shard_given_no_watch_has_one(tmp_path: Path) -> None:
    data = tmp_path / "data"
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        open_live_shard(data, None) as live,
    ):
        alert(store, A)
        live.tick()
        live.tick()
        assert word(live) is None
        assert live.overdue_at(live.position, -1) == (0, None)


def test_no_word_while_a_long_history_is_folded_and_the_wait_counts_from_its_end(
    tmp_path: Path,
) -> None:
    with owing(tmp_path / "data", writes_per_poll=1) as (store, live, clocks):
        first = alert(store, A)
        for host in "bcdef":
            alert(store, {"__name__": "temp", "host": host})
        end = 0
        for _ in ticks_behind(live):
            assert word(live) is None
            end += 100
            clocks.at(end)
        assert word(live) is None
        assert end >= 600  # a tick per write, each 100 s after the last
        tick_at(live, clocks, end + 59.999)
        assert word(live) is None
        tick_at(live, clocks, end + 60)
        assert word(live) == BoardWatch.Overdue(first, 1_000 + end * 1_000)


class Unreadable(FileOps):
    """A reader's FileOps with an I/O error for each read from byte `readable` on."""

    def __init__(self) -> None:
        self.readable = math.inf

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if offset >= self.readable:
            raise OSError(errno.EIO, "Input/output error")
        return super().pread(fd, n, offset)


@contextmanager
def read_through(
    data: Path,
    clocks: Clocks,
    audit: FileOps,
    series: FileOps,
    config: Config | None = None,
    **options: Unpack[LiveShard.Options],
) -> Iterator[LiveShard]:
    """The shard in `data`, its audit read through `audit` and its series log through `series`,
    with the definitions of `config`'s checks and no others (tests/readers.py)."""
    settings: LiveShard.Options = {"watch": clocks.watch, "coalescing_wait": woken, **options}
    with (
        DiskMedium(data, base_of, read_only=True, ops=audit) as audit_medium,
        DiskMedium(data, base_of, read_only=True, ops=series) as series_medium,
    ):
        cache = SeriesCache(LogFollower(series_medium))
        cache.poll()
        explorer = Explorer(DefinedOnly(AuditFollower(audit_medium), config))
        yield LiveShard(explorer, cache, **settings)


def test_an_audit_that_cannot_be_read_stops_the_wait(tmp_path: Path) -> None:
    """`deliver` may be delivering all the while: nobody can see it."""
    data, clocks, audit = tmp_path / "data", Clocks(), Unreadable()
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        read_through(data, clocks, audit, FileOps()) as live,
    ):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        audit.readable = 0
        for seconds in range(30, 101, 10):
            tick_at(live, clocks, seconds)
            assert live.shard()["reader"]["audit_doubt"] == "[Errno 5] Input/output error"
            assert live.shard()["reader"]["caught_up"] is True  # which alone says too little
            assert word(live) is None
        # Read again, it shows that the same one was owed all along.
        audit.readable = math.inf
        tick_at(live, clocks, 101)
        assert live.shard()["reader"]["audit_doubt"] is None
        assert word(live) == BoardWatch.Overdue(first, 1_000)


def test_a_series_log_that_cannot_be_read_does_not_stop_the_wait(tmp_path: Path) -> None:
    """What is owed is the audit's to say: the charts' trouble is another one."""
    data, clocks, series = tmp_path / "data", Clocks(), Unreadable()
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        read_through(data, clocks, FileOps(), series) as live,
    ):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        series.readable = 0
        alert(store, B)
        tick_at(live, clocks, 60)
        assert live.shard()["reader"]["series_doubt"] is not None
        assert word(live) == BoardWatch.Overdue(first, 1_000)


@pytest.mark.parametrize("gone_at", [30, 90])
def test_an_audit_that_is_damaged_judges_nothing_more(tmp_path: Path, gone_at: int) -> None:
    """The board stays as of the last entry that could be read, its word of the wait too."""
    data = tmp_path / "data"
    with owing(data) as (store, live, clocks):
        first = alert(store, A)
        for seconds in range(0, gone_at, 30):
            tick_at(live, clocks, seconds)
        judged = BoardWatch.Overdue(first, 1_000) if gone_at > 60 else None
        assert word(live) == judged
        os.remove(data / AUDIT)
        for seconds in range(gone_at, 501, 30):
            tick_at(live, clocks, seconds)
            assert live.shard()["reader"]["audit_problem"] == "audit.log is gone"
            assert word(live) == judged


# The event.


def test_overdue_at_gives_one_event_per_crossing(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        at = live.position
        assert live.overdue_at(at, -1) == (0, None)
        tick_at(live, clocks, 60)
        data = f'{{"count":1,"oldest_lsn":{first},"since":"1970-01-01T00:00:01Z"}}'
        assert live.overdue_at(at, -1) == (1, Event("overdue", at, data))
        assert live.overdue_at(at, 0) == (1, Event("overdue", at, data))
        assert live.overdue_at(at, 1) == (1, None)
        # Still overdue is no other crossing.
        tick_at(live, clocks, 200)
        assert live.overdue_at(at, 1) == (1, None)


def test_a_client_behind_the_view_gets_its_delta_first(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        old = live.position
        alert(store, B)
        tick_at(live, clocks, 1)
        # With nothing overdue there is no event to wait for its delta.
        assert live.overdue_at(old, -1) == (0, None)
        tick_at(live, clocks, 60)
        # An event at `old` would hold a board its page's facts do not lead to.
        assert live.overdue_at(old, -1) == (-1, None)
        assert live.overdue_at(old, 0) == (0, None)
        delta = live.changes_after(old)
        assert delta is not None
        assert (delta.kind, delta.position) == ("delta", live.position)
        data = f'{{"count":2,"oldest_lsn":{first},"since":"1970-01-01T00:00:01Z"}}'
        assert live.overdue_at(delta.position, 0) == (1, Event("overdue", delta.position, data))


def test_leaving_overdue_comes_as_a_delta_and_a_second_crossing_sends_again(
    tmp_path: Path,
) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first, second = alert(store, A), alert(store, B)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        assert word(live) == BoardWatch.Overdue(first, 1_000)
        old = live.position
        deliver(store, first)
        tick_at(live, clocks, 70)
        assert word(live) is None
        delta = live.changes_after(old)
        assert delta is not None
        assert delta.kind == "delta"
        assert '"kind":"delivered"' in delta.data
        at = live.position
        assert live.overdue_at(at, 1) == (1, None)
        tick_at(live, clocks, 129.999)
        assert live.overdue_at(at, 1) == (1, None)
        tick_at(live, clocks, 130)
        assert word(live) == BoardWatch.Overdue(second, 71_000)
        data = f'{{"count":1,"oldest_lsn":{second},"since":"1970-01-01T00:01:11Z"}}'
        assert live.overdue_at(at, 1) == (2, Event("overdue", at, data))
        assert live.overdue_at(at, 2) == (2, None)


def test_the_json_stream_s_overdue_line() -> None:
    view = fold(config(1, "cpu@v1"), firing(2), firing(3, group=DB))
    line = live_shard.overdue_text(view, BoardWatch.Overdue(2, WALL))
    assert line == '{"count":2,"oldest_lsn":2,"since":"2025-12-06T05:46:40Z"}'


def test_an_overdue_event_is_rendered_by_the_option_and_framed_as_the_others(
    tmp_path: Path,
) -> None:
    def render(view: ShardView, word: BoardWatch.Overdue) -> str:
        return f"{view.owed()} owed\nfrom {word.oldest} since {word.since}"

    with owing(tmp_path / "data", render_overdue=render) as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        offset, index = live.position
        _, event = live.overdue_at((offset, index), -1)
    assert (
        sse_frame(event)
        == (
            f"event: overdue\nid: {offset}-{index}\ndata: 1 owed\ndata: from {first} since 1000\n\n"
        ).encode()
    )


# The view ahead of the watch: ticks that fold and tell it nothing.


def test_a_tick_that_folds_without_telling_leaves_no_word_about_another_oldest(
    tmp_path: Path,
) -> None:
    with owing(tmp_path / "data", writes_per_poll=1) as (store, live, clocks):
        first, second = alert(store, A), alert(store, B)
        clocks.at(0)
        for _ in ticks_behind(live):
            pass
        tick_at(live, clocks, 60)
        assert shown(live) == BoardWatch.Overdue(first, 1_000)
        deliver(store, first)
        alert(store, C)
        clocks.at(70)
        assert live.tick() is True  # the delivery folded, and more to read
        assert oldest_owed(live) == second
        # `second` has waited for no time as the oldest: no page and no event may blame it.
        assert shown(live) is None
        assert live.overdue_at(live.position, -1) == (1, None)
        # The wait of `second` counts from the end of the burst.
        clocks.at(80)
        for _ in ticks_behind(live):
            pass
        assert word(live) is None
        tick_at(live, clocks, 139.999)
        assert word(live) is None
        tick_at(live, clocks, 140)
        assert shown(live) == BoardWatch.Overdue(second, 81_000)


def test_a_read_that_breaks_off_after_a_delivery_leaves_no_word_about_another_oldest(
    tmp_path: Path,
) -> None:
    data, clocks, audit = tmp_path / "data", Clocks(), Unreadable()
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        read_through(data, clocks, audit, FileOps()) as live,
    ):
        first, second = alert(store, A), alert(store, B)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        assert shown(live) == BoardWatch.Overdue(first, 1_000)
        deliver(store, first)
        alert(store, C)
        audit.readable = max(audit_writes(data))  # the last write cannot be read
        tick_at(live, clocks, 70)
        assert live.shard()["reader"]["audit_doubt"] is not None
        assert oldest_owed(live) == second
        assert shown(live) is None
        assert live.overdue_at(live.position, -1) == (1, None)
        # The wait of `second` counts from the first whole read that shows it as the oldest.
        audit.readable = math.inf
        tick_at(live, clocks, 80)
        assert word(live) is None
        tick_at(live, clocks, 139.999)
        assert word(live) is None
        tick_at(live, clocks, 140)
        assert shown(live) == BoardWatch.Overdue(second, 81_000)


@contextmanager
def fold_raising_after_one_entry(live: LiveShard) -> Iterator[None]:
    """A bug in the fold: the view takes one entry in, then raises."""
    view, _, _ = live.snapshot(lambda view: view)

    def apply(entry: AuditEntry, offset: int) -> None:
        type(view).apply(view, entry, offset)
        raise RuntimeError("a bug in the fold")

    vars(view)["apply"] = apply
    try:
        yield
    finally:
        del vars(view)["apply"]


def test_a_fold_that_raises_turns_nothing_overdue(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        alert(store, B)
        clocks.at(60)
        with fold_raising_after_one_entry(live), pytest.raises(RuntimeError, match="a bug"):
            live.tick()
        assert word(live) is None
        assert live.overdue_at(live.position, -1) == (0, None)
        # The next whole tick does.
        tick_at(live, clocks, 61)
        assert word(live) == BoardWatch.Overdue(first, 1_000)


def test_a_fold_that_raises_leaves_no_word_about_another_oldest(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first, second = alert(store, A), alert(store, B)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        deliver(store, first)
        clocks.at(70)
        with fold_raising_after_one_entry(live), pytest.raises(RuntimeError, match="a bug"):
            live.tick()
        assert oldest_owed(live) == second
        assert word(live) == BoardWatch.Overdue(first, 1_000)  # told nothing
        assert shown(live) is None
        assert live.overdue_at(live.position, -1) == (1, None)


# Following.


@pytest.mark.parametrize(("kept_deltas", "caught_up_by"), [(1_000, "delta"), (1, "reset")])
def test_a_follower_that_connects_while_overdue_is_told_once_it_caught_up(
    tmp_path: Path, kept_deltas: int, caught_up_by: str
) -> None:
    with owing(tmp_path / "data", kept_deltas=kept_deltas) as (store, live, clocks):
        tick_at(live, clocks, 0)
        start = live.position
        for host in (A, B):
            alert(store, host)
            live.tick()
        tick_at(live, clocks, 60)
        events = heard(live, start)
        assert kinds(events) == [caught_up_by, "reader", "overdue"]
        assert {event.position for event in events} == {live.position}
        # A browser that reconnects says only where it was: it is told again.
        assert kinds(heard(live, live.position)) == ["reader", "overdue"]


def test_a_page_rendered_just_before_the_crossing_hears_of_it_on_connect(tmp_path: Path) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 59.999)
        assert shown(live) is None
        _, _, page = live.snapshot(lambda _: None)
        tick_at(live, clocks, 60.001)
        _, late = heard(live, page)
        data = f'{{"count":1,"oldest_lsn":{first},"since":"1970-01-01T00:00:01Z"}}'
        assert late == Event("overdue", page, data)


def test_a_page_rendered_overdue_that_connects_after_the_delivery_gets_the_delta_alone(
    tmp_path: Path,
) -> None:
    with owing(tmp_path / "data") as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        assert shown(live) == BoardWatch.Overdue(first, 1_000)
        _, _, page = live.snapshot(lambda _: None)
        deliver(store, first)
        tick_at(live, clocks, 61)
        assert kinds(heard(live, page)) == ["delta", "reader"]


def test_a_crossing_during_a_send_is_sent_next(tmp_path: Path) -> None:
    """Between two looks of the follower nothing wakes it: it has to look."""
    with owing(tmp_path / "data") as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)

        def meanwhile(event: Event) -> None:
            if event.kind == "reader":
                tick_at(live, clocks, 60)

        assert kinds(heard(live, live.position, meanwhile)) == ["reader", "overdue"]


def test_what_is_folded_while_overdue_is_sent_goes_out_at_once(tmp_path: Path) -> None:
    """As after any send: the client's own slowness is its coalescing (`woken` is the wait)."""
    with owing(tmp_path / "data") as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)

        def meanwhile(event: Event) -> None:
            if event.kind == "overdue":
                alert(store, B)
                tick_at(live, clocks, 61)

        events = heard(live, live.position, meanwhile)
        assert kinds(events) == ["reader", "overdue", "delta"]


@contextmanager
def parked_follower(live: LiveShard, gate: Gate) -> Iterator[list[Event]]:
    """The events of a follower which has been sent the reader state and waits for a change."""
    events, thread = follow_in_thread(live, None, coalesce=60, keepalive=KEEPALIVE)
    try:
        parked_after(live, events, 1)
        yield events
    finally:
        gate.release.set()
        live.stop()
        thread.join(10)
    assert not thread.is_alive()


def parked_after(live: LiveShard, events: list[Event], sent: int) -> None:
    """Waits until the follower has sent `sent` events and waits for a change again. One that
    goes round for something it can never send is never seen parked."""
    wait_until(lambda: len(events) > sent or (len(events) == sent and live.parked == 1))
    assert len(events) == sent, kinds(events)


def test_a_parked_follower_is_woken_by_the_crossing(tmp_path: Path) -> None:
    gate = Gate()
    gate.release.set()
    with owing(tmp_path / "data", coalescing_wait=gate) as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        at = live.position
        with parked_follower(live, gate) as events:
            tick_at(live, clocks, 60)
            parked_after(live, events, 2)
            data = f'{{"count":1,"oldest_lsn":{first},"since":"1970-01-01T00:00:01Z"}}'
            assert events[1] == Event("overdue", at, data)
            assert gate.windows == [60]
            # Ticks of a wait that goes on wake nobody: the next event is the next write's.
            tick_at(live, clocks, 61)
            tick_at(live, clocks, 200)
            alert(store, B)
            tick_at(live, clocks, 201)
            parked_after(live, events, 3)
            assert kinds(events) == ["reader", "overdue", "delta"]
            assert gate.windows == [60, 60]


def test_a_write_and_a_crossing_of_one_tick_are_a_delta_and_then_overdue(tmp_path: Path) -> None:
    gate = Gate()
    gate.release.set()
    with owing(tmp_path / "data", coalescing_wait=gate) as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        with parked_follower(live, gate) as events:
            alert(store, B)
            tick_at(live, clocks, 60)
            parked_after(live, events, 3)
            assert kinds(events) == ["reader", "delta", "overdue"]
            assert events[1].position == events[2].position == live.position
            assert gate.windows == [60]


def test_a_follower_hears_nothing_of_a_crossing_that_ended_before_it_looked(
    tmp_path: Path,
) -> None:
    gate = Gate()
    with owing(tmp_path / "data", coalescing_wait=gate) as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        with parked_follower(live, gate) as events:
            tick_at(live, clocks, 60)
            assert gate.entered.wait(10)  # the crossing opened the window
            deliver(store, first)
            tick_at(live, clocks, 61)
            gate.release.set()
            parked_after(live, events, 2)
            assert kinds(events) == ["reader", "delta"]
            assert gate.windows == [60]
            # The next crossing is another one.
            second = alert(store, B)
            tick_at(live, clocks, 62)
            parked_after(live, events, 3)
            tick_at(live, clocks, 122)
            parked_after(live, events, 4)
            assert kinds(events) == ["reader", "delta", "delta", "overdue"]
            assert f'"oldest_lsn":{second},' in events[3].data


def test_no_overdue_event_while_not_overdue(tmp_path: Path) -> None:
    gate = Gate()
    gate.release.set()
    with owing(tmp_path / "data", coalescing_wait=gate) as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        with parked_follower(live, gate) as events:
            for seconds in (20, 40, 59.999):
                tick_at(live, clocks, seconds)
            # The write that ends the test is the first thing the follower is woken for.
            alert(store, B)
            tick_at(live, clocks, 59.999)
            parked_after(live, events, 2)
            assert kinds(events) == ["reader", "delta"]
            assert gate.windows == [60]


# The lock.


def test_a_renderer_may_ask_for_the_word(tmp_path: Path) -> None:
    """The renderers run under the lock, which its holder cannot take again."""

    def asked(*_: object) -> str:
        return str(live.overdue)

    with owing(tmp_path / "data", render_delta=asked, render_reset=asked, render_overdue=asked) as (
        store,
        live,
        clocks,
    ):
        tick_at(live, clocks, 0)
        start = live.position
        first = alert(store, A)
        tick_at(live, clocks, 1)
        tick_at(live, clocks, 61)
        answers: list[str] = []

        def ask() -> None:
            events = (
                live.changes_after(start),
                live.changes_after(UNKNOWN),
                live.overdue_at(live.position, -1)[1],
            )
            answers.extend(event.data for event in events if event is not None)

        # On a thread, so that a deadlock is a failure and not a test that never ends.
        thread = threading.Thread(target=ask, daemon=True)
        thread.start()
        thread.join(10)
        assert answers == [f"Overdue(oldest={first}, since=2000)"] * 3


def test_an_overdue_event_and_its_position_are_of_one_moment(tmp_path: Path) -> None:
    """A tick that comes while the event is rendered waits for it. The bounded wait can only
    miss a fault on a slow machine, never report one that is not there."""
    ticked = threading.Event()
    overtaken: list[bool] = []

    def tick() -> None:
        live.tick()
        ticked.set()

    def render(view: ShardView, _: BoardWatch.Overdue) -> str:
        ticker.start()
        overtaken.append(ticked.wait(0.05))
        return str(view.owed())

    ticker = threading.Thread(target=tick, daemon=True)
    with owing(tmp_path / "data", render_overdue=render) as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        at = live.position
        alert(store, B)
        assert live.overdue_at(at, -1) == (1, Event("overdue", at, "1"))
        ticker.join(10)
        assert overtaken == [False]
        assert live.position > at


def test_a_client_that_looks_while_the_watch_is_told_waits_for_the_tick(tmp_path: Path) -> None:
    """The word and its count are two values: a client that saw the one without the other would
    be sent one crossing twice. The bounded wait can only miss a fault, as above."""
    answered = threading.Event()
    overtaken: list[bool] = []
    answers: list[tuple[int, Event | None]] = []

    with owing(tmp_path / "data") as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        at = live.position
        told = clocks.watch.told

        def look() -> None:
            answers.append(live.overdue_at(at, -1))
            answered.set()

        client = threading.Thread(target=look, daemon=True)

        def looked_at_while_told(summary: Owed.Summary) -> bool:
            client.start()
            overtaken.append(answered.wait(0.05))
            return told(summary)

        vars(clocks.watch)["told"] = looked_at_while_told
        tick_at(live, clocks, 60)
        client.join(10)
        assert overtaken == [False]
        [(seen, event)] = answers
        assert (seen, event and event.kind) == (1, "overdue")
        assert live.overdue_at(at, seen) == (1, None)
