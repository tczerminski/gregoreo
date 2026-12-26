"""A status page left open while time passes says what a page loaded at that moment says.

Each part has tests of its own: when a wait turns overdue (tests/test_board_watch.py), what the
board says of it (tests/test_board_owed.py), what the stream sends and when
(tests/test_live_overdue.py). Here they are put together as `query` does it: the page of
`respond`, the renderers of `page_renderers`, one `LiveShard` that gives both the overdue word.
A renderer that does not ask for the word draws a board that waits for ever, and nothing but a
page drawn by another one shows it.

Over a real store that nobody delivers for unless a step does, ticked by hand, with the two
clocks of the watch where the test puts them. Only the last tests have a server and its poller.
"""

import errno
import math
import signal
from collections.abc import Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any, NamedTuple, Unpack, override

import pytest
from hypothesis import event, example, given, settings
from hypothesis import strategies as st

from gregoreo import query
from gregoreo.__main__ import main
from gregoreo.facts.domain.audit import OperatorDropEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.infrastructure.disk_medium import FileOps
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.fragments import overdue_fragments, page_renderers, reader_event
from gregoreo.query.application.live_shard import Event, LiveShard, event_id
from gregoreo.query.application.page_parts import alert_href
from gregoreo.query.domain.episodes import group_key
from gregoreo.query.domain.shard_view import ShardView
from tests.background import in_background
from tests.board_tools import one, tree
from tests.delivering import hand_on, report_all
from tests.explain_store import (
    GROUP_A,
    GROUP_B,
    TEMP,
    WALL,
    A,
    B,
    NanBuggy,
    Switch,
    hot,
    nanny,
    shard_config,
)
from tests.hypothesis_profiles import examples
from tests.ingest_process import line_said
from tests.page_tools import answered, apply_swaps, shown
from tests.readers import open_live_shard
from tests.serving import WAIT
from tests.stores import audit_writes, open_disk_store
from tests.test_board_owed import (
    NOT_SENT,
    OWED,
    SENT,
    header,
    overdue_banner,
    quiet_line,
    says_nothing_of_owed,
    told,
)
from tests.test_fragments import sections_in
from tests.test_live_overdue import (
    Clocks,
    alert,
    deliver,
    heard,
    kinds,
    read_through,
    tick_at,
    ticks_behind,
    woken,
)
from tests.test_live_shard import wait_until
from tests.test_query_http import SseClient, get, get_json, serving
from tests.test_query_main import Signals

CONFIG = shard_config(hot(), nanny())
KEY_A, KEY_B = group_key(GROUP_A), group_key(GROUP_B)


@contextmanager
def watched(
    data: Path,
    clocks: Clocks,
    audit: FileOps | None = None,
    **options: Unpack[LiveShard.Options],
) -> Iterator[LiveShard]:
    """The shard in `data` as `query` serves it, its watch on `clocks`; its audit read
    through `audit`, if there is one."""
    renderers = page_renderers(
        lambda identity: live.definition(identity), lambda: live.newest(), lambda: live.overdue
    )
    settings: LiveShard.Options = {
        "watch": clocks.watch,
        "coalescing_wait": woken,
        **renderers,
        **options,
    }
    with (
        open_live_shard(data, CONFIG, **settings)
        if audit is None
        else read_through(data, clocks, audit, FileOps(), CONFIG, **settings)
    ) as live:
        yield live


@contextmanager
def owing_board(
    data: Path, **options: Unpack[LiveShard.Options]
) -> Iterator[tuple[TimeSeriesStore, LiveShard, Clocks]]:
    """A store that nobody delivers for, and its board beside it."""
    clocks = Clocks()
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        watched(data, clocks, **options) as live,
    ):
        yield store, live, clocks


def drop_a_series(store: TimeSeriesStore) -> None:
    """An entry of the timeline alone: the series dropped is one that no check looks at."""
    store.append({"__name__": "spare"}, 1_000, 1.0)
    assert len(store.drop_series({"__name__": "spare"}, "not needed")) == 1


def loaded(live: LiveShard) -> str:
    """The status page as a browser that loads it gets it."""
    return answered(live, "GET", "/").body.decode()


def patched(page: str, events: Iterable[Event]) -> str:
    for sent in events:
        page = apply_swaps(page, sent.data)
    return page


def case(page: str) -> str:
    """Which of its cases the page shows of what is owed."""
    marks = {
        "overdue": 'data-overdue=""',
        "waiting": 'class="none owed"',
        "failed": 'data-problem="delivery_failed"',
    }
    shows = [name for name, mark in marks.items() if mark in page]
    assert len(shows) < 2, shows
    return shows[0] if shows else "nothing"


class OpenPage:
    """A page that stays open. It takes what `LiveShard.follow` would send it, in that order,
    and keeps what `follow` keeps: where it is, and the crossings it has seen."""

    def __init__(self, live: LiveShard) -> None:
        self._live = live
        self._crossed: int | None = None  # None: its stream is to be connected
        self.html = loaded(live)
        self.position = live.position

    def reconnected(self, live: LiveShard) -> None:
        """Its stream broke off, as `query` ended, and goes on with the `query` after it."""
        self._live = live
        self._crossed = None

    def follow(self) -> list[Event]:
        """Everything it lacks; the reader state aside, which is swapped in each time."""
        if self._crossed is None:
            connected = heard(self._live, self.position)
            self.html = patched(self.html, connected)
            self.position = connected[-1].position
            self._crossed, _ = self._live.overdue_at(self.position, -1)
            return [sent for sent in connected if sent.kind != "reader"]
        events: list[Event] = []
        while (change := self._live.changes_after(self.position)) is not None:
            assert len(events) < 10, "the stream never goes quiet"
            self.position = change.position
            events.append(change)
        self._crossed, late = self._live.overdue_at(self.position, self._crossed)
        if late is not None:
            events.append(late)
        self.html = apply_swaps(
            patched(self.html, events), reader_event(self._live.shard()["reader"])
        )
        return events


class Kept(NamedTuple):
    """The overdue word that a page has: whose it is, and where the page was as it got it."""

    word: BoardWatch.Overdue
    of: LiveShard
    at: tuple[int, int]

    @classmethod
    def by(cls, page: str, live: LiveShard) -> Kept | None:
        """The word of `page`, which says what `live` says."""
        if case(page) != "overdue":
            return None
        assert live.overdue is not None
        return cls(live.overdue, live, live.position)


def expected(
    data: Path, live: LiveShard, fresh: str, kept: Kept | None, sent: Iterable[Event]
) -> str:
    """What a page with the word `kept`, given `sent`, says beside `fresh`, a page loaded from
    `live`.

    The same, but for one case: the word is of a `query` that ended, `live` waits for its own
    minute, and nothing drew the board since. Then the board says it still, as nobody took it
    back: the notification is owed since then. Not one word more may differ, and none less.

    What draws the board: a reset, and every entry but a series dropped, which is of the
    timeline alone; with a problem open, that one too."""
    if kept is None or kept.of is live or case(fresh) != "waiting":
        return fresh
    entries = [
        entry
        for offset, write in audit_writes(data).items()
        for index, entry in enumerate(write)
        if kept.at < (offset, index) <= live.position
    ]
    if (
        any(change.kind == "reset" for change in sent)
        or not all(isinstance(entry, OperatorDropEntry) for entry in entries)
        or (entries and live.shard()["problems"])
    ):
        return fresh
    board, _, _ = live.snapshot(
        lambda view: overdue_fragments(view, kept.word, live.definition, live.newest())
    )
    return apply_swaps(fresh, board)


# The machine: whatever happens, whenever the page was loaded.

# Seconds. The first two make 60 to the last bit wherever the clock stands, as 59.999 and 0.001
# do not: the machine is right about the limit itself.
WAITS = {"wait_most": 60 - 2**-10, "wait_the_rest": 2**-10, "wait_61": 61.0}
STEPS = [
    *("a_hot", "a_cold", "b_hot", "b_cold", "nan"),
    *("pager_down", "pager_up", "report_oldest", "report_all"),
    *("config_moves", "config_drops", "restart", "series_dropped"),
    *("audit_in_doubt", "audit_damaged", "audit_sound", "query_restarts"),
    *WAITS,
]
# Three writes read at once: a tick that takes one of them stops before the audit's end.
DELIVERED_UNSEEN = ["audit_in_doubt", "report_oldest", "a_cold", "b_cold", "audit_sound"]
# Half of the draws are what makes a wait, and what ends one and starts another. Of single
# steps, few runs have two that wait one after the other.
STORIES = st.lists(
    st.one_of(
        st.sampled_from(STEPS).map(lambda step: [step]),
        st.sampled_from(
            [
                ["a_hot", "wait_61"],
                ["b_hot", "a_hot"],
                ["report_oldest", "wait_61"],
                ["a_hot", "wait_61", "report_oldest"],
                ["a_hot", "wait_61", "pager_down"],
                ["a_hot", "b_hot", "wait_61", "report_oldest", "wait_61"],
                ["a_hot", "audit_in_doubt", "wait_61", "audit_sound"],
                ["b_hot", "a_hot", "wait_61", *DELIVERED_UNSEEN],
                ["query_restarts", "wait_61"],
                ["a_hot", "wait_61", "query_restarts", "series_dropped"],
                ["audit_damaged", "wait_61"],
                ["a_hot", "wait_61", "audit_damaged", "b_hot"],
                ["audit_damaged", "wait_61", "audit_sound"],
                ["audit_in_doubt", "query_restarts"],
            ]
        ),
    ),
    min_size=1,
    max_size=9,
).map(lambda parts: [step for part in parts for step in part])

REACHED = {
    "a crossing with no entry",
    "a page loaded while waiting, patched to overdue",
    "a page loaded overdue, patched back",
    "a second crossing",
    "a delivery failed while overdue",
    "a delta while overdue",
    "a reset while overdue",
    "another oldest of the same LSN, waiting",
    "another oldest of the same LSN, overdue",
    "a word about an oldest that is gone",
    "a minute that starts again with query",
    "a word kept from a query that ended",
    "a word kept past an entry of the timeline alone",
    "overdue at once after a doubt",
    "an audit damaged while overdue",
    "a damaged audit, read again by another query",
    "a query started on an audit that it cannot read",
}


class AuditReads(FileOps):
    """How a reader finds the audit: as it is, with an I/O error, or with other bytes."""

    found = "sound"

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        if self.found == "in doubt":
            raise OSError(errno.EIO, "Input/output error")
        read = super().pread(fd, n, offset)
        return bytes(255 - byte for byte in read) if self.found == "damaged" else read


def driven(data: Path, steps: Iterable[str], **options: Unpack[LiveShard.Options]) -> set[str]:
    """Drives a store by `steps`. After every tick each page ever loaded, given what its stream
    sends, is held to a page loaded at that moment (but see `expected`), and that one to what is
    owed since when, as of the last tick that could read the audit. Returns what the steps
    reached."""
    reached: set[str] = set()
    clocks, now, sampled = Clocks(), 0.0, 1_000
    reads = AuditReads()
    known = stopped = False  # this `query` read the audit, and found it damaged since
    restarted = doubted = False  # as of the last tick: `query` was overdue and restarted; a doubt
    says = "nothing"  # the case as of the last tick that could read the audit
    threshold, with_nanny = 0.9, True
    was: tuple[str, tuple[NotificationName, int | None] | None] = ("nothing", None)
    open_kept: Kept | None = None  # what the page that stays open has
    waits_for: tuple[int, float] | None = None  # the oldest's LSN, and when a tick first saw it

    def opened() -> TimeSeriesStore:
        # Fresh checks for each store: a check keeps its series' states.
        checks = [hot(threshold), *([NanBuggy()] if with_nanny else [])]
        return open_disk_store(data, checks, clock=lambda: WALL)

    def act(step: str) -> None:
        nonlocal sampled, now
        sampled += 1_000
        match step:
            case "a_hot" | "a_cold" | "b_hot" | "b_cold":
                store.append(A if step[0] == "a" else B, sampled, 0.95 if "hot" in step else 0.1)
            case "nan":
                store.append(A, sampled, math.nan)
            case "series_dropped":
                drop_a_series(store)
            case "pager_down" | "pager_up":
                hand_on(store, Switch(up=step == "pager_up"), lambda: WALL)
            case "report_oldest" if store.owed:
                oldest = NotificationName.of(store.owed[0])
                assert store.report_delivered([ReportedDelivery(oldest, WALL, ())]) == []
            case "report_all":
                report_all(store, at=WALL)
            case "wait_most" | "wait_the_rest" | "wait_61":
                now += WAITS[step]
                clocks.at(now)
            case "audit_in_doubt" | "audit_damaged":
                reads.found = step.removeprefix("audit_").replace("_", " ")
            case _:  # "report_oldest", with nothing owed
                pass

    def due() -> str:
        """The case, by the store and the clock: neither the view nor the watch is asked."""
        nonlocal waits_for
        lsn = store.owed[0].lsn if store.owed else None
        if lsn is None:
            waits_for = None
        elif waits_for is None or waits_for[0] != lsn:
            waits_for = (lsn, now)
        if any(problem.kind == "delivery_failed" for problem in store.status_view().problems):
            return "failed"
        if waits_for is None:
            return "nothing"
        return "overdue" if now - waits_for[1] >= 60 else "waiting"

    def look(*, whole: bool) -> None:
        """Every page against a fresh one, after a tick that came to the audit's end (`whole`)
        or stopped before it."""
        nonlocal was, known, stopped, says, restarted, doubted, open_kept
        position = open_page.position
        changes = open_page.follow()
        sent = kinds(changes)
        fresh = loaded(live)
        is_case, oldest = case(fresh), live.snapshot(ShardView.oldest_owed)[0]
        should = expected(data, live, fresh, open_kept, changes)
        assert shown(open_page.html) == shown(should)
        if should is fresh:
            open_kept = Kept.by(fresh, live)
        if reads.found == "damaged" and known:
            stopped = True
        if whole:
            if reads.found == "sound" and not stopped:
                known = True
                says = due()
            # Whoever cannot read the audit says what it said: nothing is judged.
            assert is_case == says
        for page, (loaded_at, kept) in pages.items():
            sent_since = heard(live, loaded_at)
            should = expected(data, live, fresh, kept, sent_since)
            assert shown(patched(page, sent_since)) == shown(should)
            if should is not fresh:
                reached.add("a word kept from a query that ended")
                if sent_since[0].kind == "delta":
                    reached.add("a word kept past an entry of the timeline alone")
                continue
            if (case(page), is_case) == ("waiting", "overdue"):
                reached.add("a page loaded while waiting, patched to overdue")
            if case(page) == "overdue" and is_case in ("waiting", "nothing"):
                reached.add("a page loaded overdue, patched back")
            if is_case == "overdue" and sent_since[0].kind != "reader":
                reached.add(f"a {sent_since[0].kind} while overdue")
        pages[fresh] = (live.position, Kept.by(fresh, live))

        if sent == ["overdue"] and live.position == position:
            reached.add("a crossing with no entry")
        if "overdue" in sent and clocks.watch.crossings > 1:
            reached.add("a second crossing")
        if stopped and is_case == "overdue":
            reached.add("an audit damaged while overdue")
        if whole and restarted and is_case == "waiting":
            reached.add("a minute that starts again with query")
        if doubted and was[0] == "waiting" and is_case == "overdue" and reads.found == "sound":
            reached.add("overdue at once after a doubt")
        if whole:
            restarted, doubted = False, reads.found == "in doubt"
        if (was[0], is_case) == ("overdue", "failed"):
            reached.add("a delivery failed while overdue")
        if is_case == "waiting" and live.overdue is not None:
            reached.add("a word about an oldest that is gone")
        if was[0] == is_case in ("waiting", "overdue") and oldest and was[1]:
            before, after = was[1][0], oldest[0]
            if before.lsn == after.lsn and before != after:
                reached.add(f"another oldest of the same LSN, {is_case}")
        was = (is_case, oldest)

    store = opened()
    try:
        # A sample later than all others: how long an alert has fired is counted up to it, on
        # a page loaded and on one patched alike, whatever is written after.
        store.append({"__name__": "other"}, 10**9, 1.0)
        with ExitStack() as query:
            live = query.enter_context(watched(data, clocks, reads, **options))
            for _ in ticks_behind(live):
                pass
            known = True
            open_page = OpenPage(live)
            pages: dict[str, tuple[tuple[int, int], Kept | None]] = {
                open_page.html: (open_page.position, None)
            }
            for drawn in steps:
                step = drawn
                if step == "audit_sound":
                    reads.found = "sound"
                if step == "audit_sound" and stopped:
                    # A damaged audit is followed no more: its remedy is another `query`.
                    reached.add("a damaged audit, read again by another query")
                    step = "query_restarts"
                if step == "query_restarts":
                    if reads.found != "sound":
                        reached.add("a query started on an audit that it cannot read")
                    query.close()
                    clocks, waits_for = Clocks(), None
                    clocks.at(now)
                    live = query.enter_context(watched(data, clocks, reads, **options))
                    open_page.reconnected(live)
                    known = stopped = False
                    restarted, says = says == "overdue", "nothing"
                elif step in ("config_moves", "config_drops", "restart"):
                    store.close()
                    if step == "config_moves":
                        threshold = 0.8 if threshold == 0.9 else 0.9
                    elif step == "config_drops":
                        with_nanny = False
                    store = opened()
                else:
                    act(step)
                for _ in ticks_behind(live):
                    look(whole=False)
                look(whole=True)
    finally:
        store.close()
    return reached


RESUMES: LiveShard.Options = {"kept_deltas": 100}
RESETS: LiveShard.Options = {"kept_deltas": 1}
# A tick then often stops before the audit's end, and tells the watch nothing.
ONE_WRITE_A_TICK: LiveShard.Options = {"kept_deltas": 100, "writes_per_poll": 1}


@pytest.mark.parametrize(
    "options",
    [RESUMES, RESETS, ONE_WRITE_A_TICK],
    ids=["resumes", "resets", "one write a tick"],
)
@settings(deadline=None, max_examples=examples(20))
@given(steps=STORIES)
@example(steps=["a_hot", "wait_most", "wait_the_rest"])
@example(steps=["a_hot", "b_hot", "wait_61", "report_oldest", "report_oldest", "wait_61"])
@example(steps=["a_hot", "wait_61", "pager_down", "pager_up"])
@example(steps=["a_hot", "wait_61", "nan"])
@example(steps=["a_hot", "wait_61", "config_drops"])
@example(steps=["a_hot", "wait_61", "a_cold", "report_all"])
@example(steps=["a_hot", "wait_61", "b_hot"])
@example(steps=["a_hot", "audit_in_doubt", "wait_61", "audit_sound"])
@example(steps=["a_hot", "wait_61", "audit_damaged", "b_hot", "wait_61"])
@example(steps=["a_hot", "pager_down", "report_oldest", "pager_down", "report_oldest"])
@example(steps=["a_hot", "wait_61", "query_restarts", "wait_61"])
@example(steps=["a_hot", "wait_61", "query_restarts", "series_dropped", "b_hot"])
@example(steps=["a_hot", "nan", "wait_61", "query_restarts", "series_dropped"])
@example(steps=["a_hot", "wait_61", "audit_damaged", "b_hot", "audit_sound"])
@example(steps=["a_hot", "audit_in_doubt", "wait_61", "query_restarts", "audit_sound"])
def test_a_page_patched_through_time_reads_as_a_fresh_render(
    tmp_path_factory: pytest.TempPathFactory, options: LiveShard.Options, steps: list[str]
) -> None:
    for what in sorted(driven(tmp_path_factory.mktemp("m") / "data", steps, **options)):
        event(what)


def test_the_steps_reach_every_way_into_overdue_and_out_of_it(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    # The same examples at each run, so the reach is a fact about the steps and not luck.
    reached: set[str] = set()

    @given(steps=STORIES, options=st.sampled_from([RESUMES, RESETS, ONE_WRITE_A_TICK]))
    @settings(max_examples=200, deadline=None, derandomize=True, database=None)
    def drive(steps: list[str], options: LiveShard.Options) -> None:
        reached.update(driven(tmp_path_factory.mktemp("m") / "data", steps, **options))

    drive()
    assert reached == REACHED


# Each of those ways once, by hand.


def test_a_page_rendered_just_before_the_crossing_is_patched_by_its_stream(tmp_path: Path) -> None:
    with owing_board(tmp_path / "data") as (store, live, clocks):
        lsn = alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 59.999)
        page, at = loaded(live), live.position
        href = alert_href("hot", KEY_A, lsn)
        assert quiet_line(tree(page)) == ("1", "1 notification owed", href)
        assert header(tree(page)) == ("no problems", {"none"})
        assert told(tree(page)) == [OWED]
        tick_at(live, clocks, 60)
        events = heard(live, at)
        assert kinds(events) == ["reader", "overdue"]
        late = patched(page, events)
        assert overdue_banner(tree(late)) == (
            "1",
            "oldest: hot · host=a",
            (href, f"LSN {lsn}"),
        )
        assert header(tree(late))[0] == "1 problem"
        assert told(tree(late)) == [NOT_SENT]
        assert shown(late) == shown(loaded(live))


@pytest.mark.parametrize(("kept_deltas", "kind"), [(100, "delta"), (1, "reset")])
def test_what_is_written_while_overdue_does_not_take_the_banner_away(
    tmp_path: Path, kept_deltas: int, kind: str
) -> None:
    with owing_board(tmp_path / "data", kept_deltas=kept_deltas) as (store, live, clocks):
        first = alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        page = OpenPage(live)
        assert kinds(page.follow()) == ["overdue"]
        for host in ("b", "c"):
            alert(store, {**A, "host": host})
            live.tick()
        assert kinds(page.follow()) == [kind]
        banner = overdue_banner(tree(page.html))
        assert banner == (
            "3",
            "oldest: hot · host=a",
            (alert_href("hot", KEY_A, first), f"LSN {first}"),
        )
        assert header(tree(page.html))[0] == "1 problem"
        assert told(tree(page.html)) == [NOT_SENT] * 3
        assert shown(page.html) == shown(loaded(live))


def test_a_page_rendered_overdue_is_quiet_once_the_oldest_is_delivered(tmp_path: Path) -> None:
    with owing_board(tmp_path / "data") as (store, live, clocks):
        first, second = alert(store, A), alert(store, B)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        page, at = loaded(live), live.position
        assert header(tree(page))[0] == "1 problem"
        deliver(store, first)
        tick_at(live, clocks, 61)
        events = heard(live, at)
        assert kinds(events) == ["delta", "reader"]
        back = tree(patched(page, events))
        href = alert_href("hot", KEY_B, second)
        assert quiet_line(back) == ("1", "1 notification owed", href)
        assert header(back) == ("no problems", {"none"})
        assert sorted(told(back)) == sorted([SENT, OWED])


def test_no_page_blames_an_oldest_that_the_watch_has_not_judged(tmp_path: Path) -> None:
    """The delivery is folded by a tick that stops before the audit's end and tells the watch
    nothing: its word is about a notification that is owed no more."""
    with owing_board(tmp_path / "data", writes_per_poll=1) as (store, live, clocks):
        first, second = alert(store, A), alert(store, B)
        clocks.at(0)
        for _ in ticks_behind(live):
            pass
        tick_at(live, clocks, 60)
        page = OpenPage(live)
        page.follow()
        assert case(page.html) == "overdue"
        deliver(store, first)
        alert(store, {**A, "host": "c"})
        clocks.at(70)
        assert live.tick() is True
        assert live.overdue is not None
        assert kinds(page.follow()) == ["delta"]
        line = ("1", "1 notification owed", alert_href("hot", KEY_B, second))
        assert quiet_line(tree(page.html)) == quiet_line(tree(loaded(live))) == line


def test_the_oldest_of_one_lsn_goes_on_to_the_next_with_the_same_wait(tmp_path: Path) -> None:
    """One sample, two checks: two notifications of one LSN. Who waits is known by the LSN, so
    the first one's delivery starts no wait, and no crossing tells a page that the name changed."""
    data, clocks = tmp_path / "data", Clocks()

    def deliver_the_oldest() -> None:
        name = NotificationName.of(store.owed[0])
        assert store.report_delivered([ReportedDelivery(name, WALL, ())]) == []

    with (
        open_disk_store(
            data,
            [hot(), nanny(), Check("too", TEMP, 0.9, independent_by=["host"])],
            clock=lambda: WALL,
        ) as store,
        watched(data, clocks) as live,
    ):
        lsn = alert(store, A)
        assert [owed.lsn for owed in store.owed] == [lsn] * 3
        tick_at(live, clocks, 0)
        page = OpenPage(live)
        assert quiet_line(tree(page.html)) == (
            "3",
            "3 notifications owed",
            alert_href("hot", KEY_A, lsn),
        )
        deliver_the_oldest()
        tick_at(live, clocks, 30)
        assert kinds(page.follow()) == ["delta"]
        assert quiet_line(tree(page.html)) == (
            "2",
            "2 notifications owed",
            alert_href("nanny", KEY_A, lsn),
        )
        tick_at(live, clocks, 60)
        assert kinds(page.follow()) == ["overdue"]
        assert overdue_banner(tree(page.html))[:2] == ("2", "oldest: nanny · host=a")
        deliver_the_oldest()
        tick_at(live, clocks, 61)
        assert kinds(page.follow()) == ["delta"]
        assert overdue_banner(tree(page.html)) == (
            "1",
            "oldest: too · host=a",
            (alert_href("too", KEY_A, lsn), f"LSN {lsn}"),
        )
        assert header(tree(page.html))[0] == "1 problem"
        assert shown(page.html) == shown(loaded(live))
        deliver_the_oldest()
        tick_at(live, clocks, 62)
        page.follow()
        assert says_nothing_of_owed(tree(page.html))
        assert told(tree(page.html)) == [SENT] * 3


@contextmanager
def left_overdue(data: Path) -> Iterator[tuple[TimeSeriesStore, LiveShard, Clocks, OpenPage]]:
    """A page that said "overdue" as its `query` ended, connected to the next one, whose minute
    began at 61 s with nothing written since."""
    with owing_board(data) as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        page = OpenPage(live)
        page.follow()
        assert case(page.html) == "overdue"
        with watched(data, others := Clocks()) as after:
            tick_at(after, others, 61)
            assert after.position == page.position
            page.reconnected(after)
            yield store, after, others, page


def test_a_page_keeps_the_word_of_a_query_that_ended_until_the_next_crossing(
    tmp_path: Path,
) -> None:
    """The minute starts again with `query`, but the notification is owed since then all the
    same: nothing is sent that would take a true word back."""
    with left_overdue(tmp_path / "data") as (_, live, clocks, page):
        before = page.html
        for seconds in (61, 120.999):
            tick_at(live, clocks, seconds)
            assert page.follow() == []
            assert shown(page.html) == shown(before)
            assert overdue_banner(tree(page.html))[:2] == ("1", "oldest: hot · host=a")
            assert case(loaded(live)) == "waiting"
        tick_at(live, clocks, 121)
        assert kinds(page.follow()) == ["overdue"]
        assert case(page.html) == "overdue"
        assert shown(page.html) == shown(loaded(live))
        # The word is the next one's: since when it saw the notification first.
        assert shown(page.html) != shown(before)


def test_a_series_dropped_does_not_end_the_word_of_a_query_that_ended(tmp_path: Path) -> None:
    """Its delta has a row for the timeline and no board, as with every page there is."""
    with left_overdue(tmp_path / "data") as (store, live, clocks, page):
        page.follow()
        banner = overdue_banner(tree(page.html))
        drop_a_series(store)
        tick_at(live, clocks, 62)
        [delta] = page.follow()
        assert delta.kind == "delta"
        assert sections_in(delta.data).isdisjoint({"problems", "problem-count", "open-alerts"})
        assert "not needed" in page.html
        assert overdue_banner(tree(page.html)) == banner
        assert header(tree(page.html))[0] == "1 problem"
        assert told(tree(page.html)) == [NOT_SENT]
        assert case(loaded(live)) == "waiting"
        alert(store, B)
        tick_at(live, clocks, 63)
        assert kinds(page.follow()) == ["delta"]
        assert case(page.html) == "waiting"
        assert shown(page.html) == shown(loaded(live))


def test_a_page_that_connects_before_the_audit_is_folded_loses_the_word_at_once(
    tmp_path: Path,
) -> None:
    """Its position is past all that this `query` has read, so it is sent the board whole: first
    of an audit not read yet, then of one that is."""
    data = tmp_path / "data"
    with owing_board(data) as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        page = OpenPage(live)
        page.follow()
        assert case(page.html) == "overdue"
        with watched(data, others := Clocks()) as after:
            page.reconnected(after)
            assert kinds(page.follow()) == ["reset"]
            assert case(page.html) == "nothing"
            assert shown(page.html) == shown(loaded(after))
            tick_at(after, others, 61)
            assert kinds(page.follow()) == ["reset"]
            assert quiet_line(tree(page.html))[:2] == ("1", "1 notification owed")
            assert header(tree(page.html)) == ("no problems", {"none"})
            assert told(tree(page.html)) == [OWED]
            assert shown(page.html) == shown(loaded(after))


def test_an_entry_ends_the_word_of_a_query_that_ended_though_its_oldest_is_still_owed(
    tmp_path: Path,
) -> None:
    """A delta draws the board by the watch there is, and that one still waits."""
    with left_overdue(tmp_path / "data") as (store, live, clocks, page):
        page.follow()
        assert case(page.html) == "overdue"
        alert(store, B)
        tick_at(live, clocks, 62)
        assert kinds(page.follow()) == ["delta"]
        assert quiet_line(tree(page.html))[:2] == ("2", "2 notifications owed")
        assert header(tree(page.html)) == ("no problems", {"none"})
        assert told(tree(page.html)) == [OWED, OWED]
        assert shown(page.html) == shown(loaded(live))


def test_a_delivery_ends_the_word_of_a_query_that_ended_at_once(tmp_path: Path) -> None:
    with left_overdue(tmp_path / "data") as (store, live, clocks, page):
        page.follow()
        assert case(page.html) == "overdue"
        deliver(store, store.owed[0].lsn)
        tick_at(live, clocks, 62)
        assert kinds(page.follow()) == ["delta"]
        assert says_nothing_of_owed(tree(page.html))
        assert header(tree(page.html)) == ("no problems", {"none"})
        assert told(tree(page.html)) == [SENT]
        assert shown(page.html) == shown(loaded(live))


# How many outages a page has seen, and how many come in one delta.


@pytest.mark.parametrize(
    ("seen", "unseen"),
    [
        pytest.param("f", "rfr", id="a run begun on the page"),
        pytest.param("fr", "fr", id="a pair on the page and one in the delta"),
        pytest.param("frfr", "fr", id="a run on the page that goes on"),
        pytest.param("", "frfr", id="a run of two in the delta"),
        pytest.param("", "frfrfr", id="a run of three in the delta"),
        pytest.param("", "frfrf", id="a run in the delta that has not ended"),
        pytest.param("", "frfrd", id="a run in the delta and a newer row"),
        pytest.param("", "dfrfr", id="a run in the delta and an older row"),
    ],
)
def test_failures_and_restorations_of_one_delta_are_grouped_as_on_a_fresh_page(
    tmp_path: Path, seen: str, unseen: str
) -> None:
    """`f`: a delivery failed; `r`: the next one went out, which restored it; `d`: a series
    dropped, a row of its own. Four of the first two in a row, in turn, are one row of the
    timeline, wherever the delta cuts them."""
    with owing_board(tmp_path / "data") as (store, live, _):

        def happens(story: str) -> None:
            for fact in story:
                if fact == "f":
                    hand_on(store, Switch(up=False), lambda: WALL)
                elif fact == "d":
                    drop_a_series(store)
                else:
                    deliver(store, store.owed[0].lsn)

        for host in "abcde":
            alert(store, {**A, "host": host})
        happens(seen)
        live.tick()
        page = OpenPage(live)
        page.follow()
        happens(unseen)
        live.tick()
        assert kinds(page.follow()) == ["delta"]
        fresh = loaded(live)
        pairs = (seen + unseen).count("f")
        assert f"delivery failed ↔ restored <b>×{pairs}</b>" in fresh
        assert shown(page.html) == shown(fresh)


# What takes the event, and what does not.


def test_a_crossing_sends_the_board_s_sections_and_no_others(tmp_path: Path) -> None:
    """A reset would do for the board, and take the older pages that a reader loaded."""
    with owing_board(tmp_path / "data") as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        tick_at(live, clocks, 60)
        _, late = heard(live, live.position)
    assert late.kind == "overdue"
    assert sections_in(late.data) == {"problems", "problem-count", "checks", "open-alerts"}


def test_the_status_page_swaps_overdue_and_an_alert_page_does_not(tmp_path: Path) -> None:
    with owing_board(tmp_path / "data") as (store, live, clocks):
        lsn = alert(store, A)
        tick_at(live, clocks, 0)
        status = tree(loaded(live))
        of_alert = tree(answered(live, "GET", alert_href("hot", KEY_A, lsn)).body.decode())
    assert status.by_id("stream").attrs["sse-swap"] == "delta,reset,overdue"
    assert status.by_id("reader-stream").attrs["sse-swap"] == "reader"
    assert len(status.having("sse-swap")) == 2
    listener = one(of_alert.having("hx-trigger"), "listeners")
    assert listener.attrs["hx-trigger"] == "sse:delta"
    assert of_alert.having("sse-swap") == []


def test_get_api_shard_is_unchanged_while_overdue(tmp_path: Path) -> None:
    """Overdue is a judgement of this process: no fact opened a problem."""
    with owing_board(tmp_path / "data") as (store, live, clocks):
        alert(store, A)
        tick_at(live, clocks, 0)
        waiting = answered(live, "GET", "/api/shard").body
        tick_at(live, clocks, 60)
        assert case(loaded(live)) == "overdue"
        assert answered(live, "GET", "/api/shard").body == waiting
        assert live.shard()["problems"] == []


def test_the_served_stream_sends_overdue_as_sse(tmp_path: Path) -> None:
    """With the poller and a client's own thread: the event comes once, where the page is."""
    data, clocks = tmp_path / "data", Clocks()
    options: LiveShard.Options = {
        "watch": clocks.watch,
        # Every sample here is of 1000 ms.
        **page_renderers(newest=lambda: 1_000, overdue=lambda: clocks.watch.overdue),
    }
    with (
        open_disk_store(data, [hot()], clock=lambda: WALL) as store,
        serving(data, coalesce=0.01, live_options=options) as (url, live),
    ):
        lsn = alert(store, A)
        wait_until(lambda: live.shard()["lsn"] == lsn and live.shard()["reader"]["caught_up"])
        page, at = get(url, "/")[2].decode(), event_id(live.position)
        assert case(page) == "waiting"
        client = SseClient(
            url, path=one(tree(page).having("sse-connect"), "s").attrs["sse-connect"]
        )
        try:
            assert client.event()["event"] == "reader"
            clocks.at(60)
            late = client.event()
            assert (late["event"], late["id"]) == ("overdue", at)
            fresh = get(url, "/")[2].decode()
            assert case(fresh) == "overdue"
            assert shown(apply_swaps(page, late["data"])) == shown(fresh)
            # The next one is of the next write: the crossing was told once.
            alert(store, B)
            assert client.event()["event"] == "delta"
        finally:
            client.close()


def event_of(client: SseClient, kind: str, after: Sequence[str]) -> dict[str, Any]:
    """The next event of `kind`, with a few of the kinds in `after` before it at most."""
    for _ in range(10):
        found = client.event()
        if found["event"] == kind:
            return found
        assert found["event"] in after, found
    raise AssertionError(f"no {kind} among ten events")


def test_the_command_gives_its_stream_the_word(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`gregoreo query` itself, with a watch on the test's clocks: what it sends of a write
    while overdue keeps the banner, as a page loaded then has it."""
    data, clocks, signals = tmp_path / "data", Clocks(), Signals()

    @contextmanager
    def on_the_test_s_clocks(
        *args: Any, **options: Unpack[LiveShard.Options]
    ) -> Iterator[LiveShard]:
        options["watch"] = clocks.watch
        with query.open_live_shard(*args, **options) as live:
            yield live

    monkeypatch.setattr("gregoreo.__main__.open_live_shard", on_the_test_s_clocks)
    with open_disk_store(data, [hot()], clock=lambda: WALL) as store:
        alert(store, A)
        serving_it = in_background(
            main, ["query", "--data", str(data), "--port", "0"], on_signal=signals
        )
        assert signals.installed.wait(WAIT)
        said = line_said(lambda: capsys.readouterr().err)
        url = "http://" + said.removeprefix("gregoreo listening on ").strip()
        client = SseClient(url)
        try:
            event_of(client, "reader", after=("delta", "reset"))
            wait_until(lambda: get_json(url, "/api/shard")[1]["reader"]["caught_up"])
            clocks.at(60)
            # A client that connected before the audit was folded is sent it now, as a reset.
            event_of(client, "overdue", after=("reader", "reset"))
            page = get(url, "/")[2].decode()
            assert case(page) == "overdue"
            alert(store, B)
            delta = client.event()
            assert delta["event"] == "delta"
            now = apply_swaps(page, delta["data"])
            assert overdue_banner(tree(now))[0] == "2"
            assert shown(now) == shown(get(url, "/")[2].decode())
        finally:
            client.close()
            signals.handlers[signal.SIGTERM](signal.SIGTERM, None)
            assert serving_it.result(WAIT) == 0
