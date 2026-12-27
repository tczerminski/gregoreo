"""What the status page says of notifications that are owed: one of three cases.

- **failed**: a delivery problem is open. Its banner says how many are owed, and nothing
  else does.
- **waiting**: something is owed, and nothing says that it waits too long. A quiet line under
  the problems counts it, and each open alert it is about says "owed".
- **overdue**: the oldest has been owed for longer than `BoardWatch` allows. A banner says so,
  since when and which one, the header counts it, and those alerts say "not sent ✗".

`board_model` decides the case, from what the view owes, its open problems and the watch's
word, which counts only while it is about the view's own oldest. The word is given by hand
here: when a wait turns overdue is tests/test_board_watch.py's.

The seams read: `data-owed` (how many) on the line and on each banner that counts them,
`data-overdue` on the overdue banner, which has no `data-problem`, as no fact opened it.
"""

import urllib.parse
from collections.abc import Sequence

import pytest
from hypothesis import example, given, settings

from gregoreo.facts.domain import DeliveryFailed, DeliveryRestored, Labels
from gregoreo.facts.domain.audit import AuditEntry, DeliveryFailedEntry, DeliveryRestoredEntry
from gregoreo.query.application import fragments
from gregoreo.query.application.board import board_model
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.fragments import (
    delta_fragments,
    page_model,
    reset_fragments,
    status_page,
)
from gregoreo.query.application.page_parts import time_html
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DB,
    DOWN,
    V1,
    WEB,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    quarantined,
    removed,
    resolved,
    running,
    version_of,
)
from tests.board_tools import Node, one, tree, use_targets
from tests.explain_store import WALL
from tests.page_tools import apply_swaps, shown, structure
from tests.test_deltas import DEFINITIONS, rows_after
from tests.test_fragments import PAYLOADS, READER, TEXTS, assert_html_whole, sections_in

Overdue = BoardWatch.Overdue
WEB_KEY, DB_KEY = "e01b6b4c13df7b6c", "1e0dc12ec68b3dd8"

QUIET = (running(1),)
TWO = (*QUIET, firing(2), firing(3, group=DB))
ONE_LEFT = (*TWO, delivered(4, delivery(2)))
CLOSING = (*QUIET, firing(2), delivered(3, delivery(2)), resolved(4))
REMOVED = (*QUIET, firing(2), removed(3))
# An OK for an alert the audit never saw open: a decision of no episode.
NO_EPISODE = (*QUIET, resolved(2))
# A quarantine takes off what is owed the decisions of the sample it failed on, and no older.
SUPERSEDED = (*QUIET, firing(2), quarantined(4, failed_lsn=2))
HELD = (*QUIET, firing(2), quarantined(4, failed_lsn=3))
FAILED = (
    *QUIET,
    firing(2),
    DeliveryFailedEntry(3, DeliveryFailed("cpu", V1, WEB, 2, DOWN, 30)),
)
RESTORED = (*FAILED, DeliveryRestoredEntry(4, DeliveryRestored(40)))
# The problem is open still, and what it blocked was told.
FAILED_NOTHING_OWED = (*FAILED, delivered(4, delivery(2)))
# One alert that nobody will be told of, beside one that waits.
SUPERSEDED_AND_ONE_OWED = (
    running(0),
    running(1, "mem"),
    firing(2),
    quarantined(4, failed_lsn=2),
    firing(5, "mem", version_of("mem")),
)
# One sample, two checks: two notifications of one LSN.
TWO_OF_ONE_LSN = (running(0), running(1, "mem"), firing(2), firing(2, "mem", version_of("mem")))

STORIES: dict[str, tuple[AuditEntry, ...]] = {
    "nothing owed": QUIET,
    "two": TWO,
    "one left": ONE_LEFT,
    "a closing": CLOSING,
    "a removed check": REMOVED,
    "no episode": NO_EPISODE,
    "superseded": SUPERSEDED,
    "held": HELD,
    "failed": FAILED,
    "restored": RESTORED,
    "failed, nothing owed": FAILED_NOTHING_OWED,
    "superseded and one owed": SUPERSEDED_AND_ONE_OWED,
    "two of one LSN": TWO_OF_ONE_LSN,
}


def html_of(view: ShardView, overdue: BoardWatch.Overdue | None = None) -> str:
    return status_page(page_model(view, overdue=overdue), READER, "1-0")


def page_of(entries: Sequence[AuditEntry], overdue: BoardWatch.Overdue | None = None) -> Node:
    return tree(html_of(fold(*entries), overdue))


def children(node: Node) -> list[Node]:
    return [child for child in node.children if isinstance(child, Node)]


def of_class(node: Node, name: str) -> Node:
    return one([n for n in node.walk() if name in n.classes()], name)


def link(node: Node) -> tuple[str, str]:
    found = one(node.tagged("a"), "links")
    return found.attrs["href"], found.text()


def header(page: Node) -> tuple[str, set[str]]:
    count = page.by_id("problem-count")
    return count.text(), count.classes()


def told(page: Node) -> list[tuple[str, str, str]]:
    """Each open alert's `data-sent`, and its told cell's class beside `told` and its text."""
    out = []
    for row in page.by_id("open-alerts").having("data-sent"):
        cell = of_class(row, "told")
        out.append((row.attrs["data-sent"], " ".join(cell.classes() - {"told"}), cell.text()))
    return out


SENT = ("yes", "yes", "sent ✓")
OWED = ("no", "sub", "owed")
NOT_SENT = ("no", "no", "not sent ✗")


def quiet_line(page: Node) -> tuple[str, str, str]:
    """The line of what is owed, last among the problems: `data-owed`, its text, its link."""
    line = children(page.by_id("problems"))[-1]
    assert (line.tag, line.classes()) == ("p", {"none", "owed"})
    href, said = link(line)
    assert said == line.text(), "the whole line is the link"
    assert page.having("data-overdue") == []
    return line.attrs["data-owed"], said, href


def overdue_banner(page: Node) -> tuple[str, str, tuple[str, str]]:
    """The overdue banner, last among the problems: `data-owed`, its oldest, its link."""
    banner = children(page.by_id("problems"))[-1]
    assert banner is one(page.having("data-overdue"), "overdue banners")
    assert [n for n in page.tagged("p") if "owed" in n.classes()] == []
    return banner.attrs["data-owed"], of_class(banner, "err").text(), link(banner)


def says_nothing_of_owed(page: Node) -> bool:
    lines = [n for n in page.tagged("p") if "owed" in n.classes()]
    return lines == [] and page.having("data-overdue") == []


def whole_oldest(page: Node) -> str | None:
    """The oldest's check and group as the overdue banner's tooltip has them, None without one."""
    banner = one(page.having("data-overdue"), "overdue banners")
    return of_class(banner, "err").attrs.get("title")


# --- the model ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("entries", "word", "case", "since"),
    [
        (QUIET, None, None, None),
        (QUIET, Overdue(2, WALL), None, None),
        (TWO, None, "waiting", None),
        (TWO, Overdue(2, WALL), "overdue", WALL),
        (TWO, Overdue(2, 0), "overdue", 0),
        (TWO, Overdue(7, WALL), "waiting", None),  # about another oldest
        (ONE_LEFT, Overdue(2, WALL), "waiting", None),  # its oldest went out since
        (HELD, None, "waiting", None),  # a problem, and none of delivery
        (HELD, Overdue(2, WALL), "overdue", WALL),
        (FAILED, None, "failed", None),
        (FAILED, Overdue(2, WALL), "failed", None),
        (RESTORED, None, "waiting", None),
        (RESTORED, Overdue(2, WALL), "overdue", WALL),
        (FAILED_NOTHING_OWED, None, None, None),
        (FAILED_NOTHING_OWED, Overdue(2, WALL), None, None),
        (SUPERSEDED, None, None, None),
        (SUPERSEDED, Overdue(2, WALL), None, None),
    ],
)
def test_the_case_is_decided_by_what_is_owed_a_failed_delivery_and_the_word(
    entries: tuple[AuditEntry, ...],
    word: BoardWatch.Overdue | None,
    case: str | None,
    since: int | None,
) -> None:
    model = board_model(fold(*entries), overdue=word)
    assert (model["owed_case"], model["overdue_since"]) == (case, since)
    assert (model["oldest"] is None) == (case is None)
    assert (model["owed"] == 0) == (case is None)


@pytest.mark.parametrize(
    ("entries", "oldest"),
    [
        (TWO, ("cpu", {"instance": "web-1"}, 2, f"/alerts/cpu/{WEB_KEY}/2")),
        (ONE_LEFT, ("cpu", {"instance": "db-1"}, 3, f"/alerts/cpu/{DB_KEY}/3")),
        # The closing's own LSN, on the page of the alert it closed.
        (CLOSING, ("cpu", {"instance": "web-1"}, 4, f"/alerts/cpu/{WEB_KEY}/2")),
        (REMOVED, ("cpu", None, 3, "/checks/cpu")),
        (NO_EPISODE, ("cpu", {"instance": "web-1"}, 2, "/checks/cpu")),
        # An alert that opened at LSN 0 has an opening, unlike the two before.
        ((firing(0),), ("cpu", {"instance": "web-1"}, 0, f"/alerts/cpu/{WEB_KEY}/0")),
        (
            (running(1, ".."), firing(2, "..")),
            (
                "..",
                {"instance": "web-1"},
                2,
                f"/alerts?check=..&group_key={WEB_KEY}&opening_lsn=2",
            ),
        ),
        (
            (running(1, ".."), resolved(2, "..")),
            ("..", {"instance": "web-1"}, 2, "/checks?name=.."),
        ),
    ],
    ids=[
        "two",
        "one left",
        "a closing",
        "removed",
        "no episode",
        "LSN 0",
        "dots",
        "dots, no episode",
    ],
)
def test_the_oldest_links_to_its_alert_or_its_check(
    entries: tuple[AuditEntry, ...], oldest: tuple[str, dict[str, str] | None, int, str]
) -> None:
    check, group, lsn, href = oldest
    assert board_model(fold(*entries))["oldest"] == {
        "check": check,
        "group": group,
        "lsn": lsn,
        "href": href,
    }


@pytest.mark.parametrize(
    ("entries", "word", "said"),
    [
        (TWO, None, ["owed", "owed"]),
        (TWO, Overdue(2, WALL), ["not sent", "not sent"]),
        (ONE_LEFT, None, ["sent", "owed"]),
        (ONE_LEFT, Overdue(3, WALL), ["sent", "not sent"]),
        (FAILED, None, ["not sent"]),
        (SUPERSEDED, None, ["not sent"]),
        (SUPERSEDED, Overdue(2, WALL), ["not sent"]),
        (HELD, None, ["owed"]),
        # What another alert waits for says nothing of the one nobody will be told of.
        (SUPERSEDED_AND_ONE_OWED, None, ["not sent", "owed"]),
    ],
)
def test_an_alert_s_word_is_sent_owed_or_not_sent(
    entries: tuple[AuditEntry, ...], word: BoardWatch.Overdue | None, said: list[str]
) -> None:
    alerts = board_model(fold(*entries), overdue=word)["alerts"]
    assert [alert["told"] for alert in alerts] == said
    assert [alert["sent"] for alert in alerts] == [one == "sent" for one in said]


# --- waiting --------------------------------------------------------------------------------


def test_while_waiting_a_quiet_line_says_how_many_are_owed() -> None:
    page = page_of(TWO)
    empty, line = children(page.by_id("problems"))
    assert (empty.tag, empty.text(), "data-empty" in empty.attrs) == ("p", "no open problems", True)
    assert quiet_line(page) == ("2", "2 notifications owed", f"/alerts/cpu/{WEB_KEY}/2")
    [drawn] = use_targets(line)
    assert drawn.endswith("#hourglass")
    assert header(page) == ("no problems", {"none"})
    assert told(page) == [OWED, OWED]


def test_one_owed_is_singular() -> None:
    page = page_of(ONE_LEFT)
    assert quiet_line(page) == ("1", "1 notification owed", f"/alerts/cpu/{DB_KEY}/3")
    assert told(page) == [SENT, OWED]
    late = page_of(ONE_LEFT, Overdue(3, WALL))
    impact = of_class(one(late.having("data-overdue"), "overdue banners"), "impact")
    assert impact.text() == "1 notification owed"


def test_with_nothing_owed_the_page_says_nothing_of_it() -> None:
    for word in (None, Overdue(2, WALL)):
        page = page_of(QUIET, word)
        assert says_nothing_of_owed(page)
        assert [n.text() for n in children(page.by_id("problems"))] == ["no open problems"]
        assert header(page) == ("no problems", {"none"})


# --- overdue --------------------------------------------------------------------------------


def test_overdue_is_a_banner_like_a_failed_delivery_s() -> None:
    page = page_of(TWO, Overdue(2, WALL))
    [banner] = children(page.by_id("problems"))  # and no "no open problems"
    assert banner.classes() == {"banner", "failed"}
    assert banner.attrs["data-overdue"] == ""
    assert banner.attrs["data-key"] == "overdue"
    assert "data-problem" not in banner.attrs
    what = of_class(banner, "what")
    assert what.text() == "delivery overdue"
    [drawn] = use_targets(what)
    assert drawn.endswith("#hourglass")
    impact = of_class(banner, "impact")
    assert impact.text() == "2 notifications owed"
    assert one(impact.tagged("b"), "counts").text() == "2"
    since = of_class(banner, "since")
    assert since.text() == "since 05:46:40 UTC wall"
    time = one(since.tagged("time"), "times")
    assert time.attrs["datetime"] == "2025-12-06T05:46:40Z"
    assert time.attrs["data-clock"] == "wall"
    assert time.attrs["title"] == (
        "2025-12-06T05:46:40Z · wall clock: when this query first saw it as the oldest owed"
    )
    assert "act" in one(banner.tagged("a"), "links").classes()
    assert overdue_banner(page) == (
        "2",
        "oldest: cpu · instance=web-1",
        (f"/alerts/cpu/{WEB_KEY}/2", "LSN 2"),
    )
    assert header(page) == ("1 problem", {"problem"})
    [mark] = use_targets(page.by_id("problem-count"))
    assert mark.endswith("#triangle-alert")
    assert told(page) == [NOT_SENT, NOT_SENT]


def test_overdue_stands_last_after_the_open_problems_and_is_counted() -> None:
    late = page_of(HELD, Overdue(2, WALL))
    first, last = children(late.by_id("problems"))
    assert first.attrs["data-problem"] == "check_quarantined"
    assert "data-overdue" in last.attrs
    assert header(late) == ("2 problems", {"problem"})
    assert told(late) == [NOT_SENT]

    waiting = page_of(HELD)
    first, _ = children(waiting.by_id("problems"))
    assert first.attrs["data-problem"] == "check_quarantined"
    assert quiet_line(waiting) == ("1", "1 notification owed", f"/alerts/cpu/{WEB_KEY}/2")
    assert header(waiting) == ("1 problem", {"problem"})
    assert told(waiting) == [OWED]


def test_a_word_about_another_oldest_draws_no_banner() -> None:
    """What was judged went out, and the next one has waited for no time."""
    view = fold(*ONE_LEFT)
    assert html_of(view, Overdue(2, WALL)) == html_of(view)
    assert quiet_line(page_of(ONE_LEFT, Overdue(2, WALL)))[0] == "1"


def test_the_oldest_can_change_its_name_and_stay_overdue() -> None:
    """The wait is an LSN's: of two notifications of one LSN, the second has waited as long."""
    assert (
        overdue_banner(page_of(TWO_OF_ONE_LSN, Overdue(2, WALL)))[1]
        == "oldest: cpu · instance=web-1"
    )
    page = page_of((*TWO_OF_ONE_LSN, delivered(3, delivery(2))), Overdue(2, WALL))
    assert overdue_banner(page) == (
        "1",
        "oldest: mem · instance=web-1",
        (f"/alerts/mem/{WEB_KEY}/2", "LSN 2"),
    )


# --- failed ---------------------------------------------------------------------------------


@pytest.mark.parametrize("word", [None, Overdue(2, WALL)])
def test_a_failed_delivery_s_banner_says_it_all(word: BoardWatch.Overdue | None) -> None:
    page = page_of(FAILED, word)
    [banner] = children(page.by_id("problems"))
    assert banner.attrs["data-problem"] == "delivery_failed"
    assert banner.attrs["data-owed"] == "1"
    assert says_nothing_of_owed(page)
    assert header(page) == ("1 problem", {"problem"})
    assert told(page) == [NOT_SENT]


def test_a_problem_closing_while_owed_leaves_the_wait_s_own_word() -> None:
    waiting = page_of(RESTORED)
    assert quiet_line(waiting) == ("1", "1 notification owed", f"/alerts/cpu/{WEB_KEY}/2")
    assert header(waiting) == ("no problems", {"none"})
    late = page_of(RESTORED, Overdue(2, WALL))
    assert overdue_banner(late)[0] == "1"
    assert header(late) == ("1 problem", {"problem"})


@pytest.mark.parametrize("word", [None, Overdue(2, WALL)])
def test_a_failed_delivery_with_nothing_owed_says_no_more(word: BoardWatch.Overdue | None) -> None:
    page = page_of(FAILED_NOTHING_OWED, word)
    [banner] = children(page.by_id("problems"))
    assert (banner.attrs["data-problem"], banner.attrs["data-owed"]) == ("delivery_failed", "0")
    assert says_nothing_of_owed(page)
    assert header(page) == ("1 problem", {"problem"})
    assert told(page) == [SENT]


# --- which one is the oldest ----------------------------------------------------------------


@pytest.mark.parametrize("word", [None, Overdue(2, WALL)])
def test_what_a_quarantine_superseded_is_not_sent_and_not_owed(
    word: BoardWatch.Overdue | None,
) -> None:
    page = page_of(SUPERSEDED, word)
    assert says_nothing_of_owed(page)
    assert header(page) == ("1 problem", {"problem"})
    assert told(page) == [NOT_SENT]


def test_a_closing_owed_of_a_closed_alert_is_counted_with_no_row() -> None:
    page = page_of(CLOSING)
    assert told(page) == []
    assert quiet_line(page) == ("1", "1 notification owed", f"/alerts/cpu/{WEB_KEY}/2")
    assert overdue_banner(page_of(CLOSING, Overdue(4, WALL))) == (
        "1",
        "oldest: cpu · instance=web-1",
        (f"/alerts/cpu/{WEB_KEY}/2", "LSN 4"),
    )


def test_a_removed_check_s_closing_names_no_group() -> None:
    assert quiet_line(page_of(REMOVED)) == ("1", "1 notification owed", "/checks/cpu")
    page = page_of(REMOVED, Overdue(3, WALL))
    assert overdue_banner(page) == ("1", "oldest: cpu", ("/checks/cpu", "LSN 3"))
    assert whole_oldest(page) is None  # nothing of it can be cut


def test_a_decision_with_no_episode_links_to_its_check_and_keeps_its_group() -> None:
    assert overdue_banner(page_of(NO_EPISODE, Overdue(2, WALL))) == (
        "1",
        "oldest: cpu · instance=web-1",
        ("/checks/cpu", "LSN 2"),
    )


def test_a_check_of_one_group_says_so() -> None:
    """A group with no labels is a group, as its row says: not the none of a removed check."""
    page = page_of((*QUIET, firing(2, group=Labels.of({}))), Overdue(2, WALL))
    _, oldest, (href, _) = overdue_banner(page)
    assert oldest == "oldest: cpu · (one group)"
    assert whole_oldest(page) == "cpu · (one group)"
    assert href.startswith("/alerts/cpu/")


def test_a_long_group_is_cut_as_on_the_rows_and_whole_in_the_title() -> None:
    group = Labels.of({"pod": "0123456789abcdef"})
    page = page_of((*QUIET, firing(2, group=group)), Overdue(2, WALL))
    assert overdue_banner(page)[1] == "oldest: cpu · pod=0123…"
    assert whole_oldest(page) == "cpu · pod=0123456789abcdef"
    [row] = page.by_id("open-alerts").having("data-sent")
    assert row.tagged("a")[0].text() == "cpu · pod=0123…"


# --- any text -------------------------------------------------------------------------------


def _checks_name(href: str) -> str:
    """The check a link to an alert or a check names, read back as a server reads it."""
    url = urllib.parse.urlsplit(href)
    if url.query:
        asked = urllib.parse.parse_qs(url.query, strict_parsing=True)
        return one(asked.get("check", []) + asked.get("name", []), "names")
    return urllib.parse.unquote(url.path.split("/")[2], errors="strict")


@settings(deadline=None)
@given(name=TEXTS, value=TEXTS)
@example(name="..", value="x")
@example(name=".", value="x")
@example(name="a/b?c#d", value="x")
@example(name=PAYLOADS[0], value=PAYLOADS[1])
@example(name=PAYLOADS[1], value=PAYLOADS[2])
@example(name=PAYLOADS[7], value=PAYLOADS[10])
def test_hostile_names_stay_text_in_the_line_and_the_banner(name: str, value: str) -> None:
    def pages(check: str, host: str) -> list[str]:
        group = Labels.of({"host": host})
        live = running(1, check)
        alert = fold(live, firing(2, check, group=group))
        closing = fold(live, firing(2, check, group=group), removed(3, check))
        return [
            html_of(view, word)
            for view, lsn in ((alert, 2), (closing, 3))
            for word in (None, Overdue(lsn, WALL))
        ]

    titles = []
    for html, plain in zip(pages(name, value), pages("plain", "x"), strict=True):
        assert_html_whole(html)
        assert structure(html).tags == structure(plain).tags
        last = children(tree(html).by_id("problems"))[-1]
        assert _checks_name(link(last)[0]) == name
        if "data-overdue" in last.attrs:
            [said] = of_class(last, "err").children
            assert said.startswith(f"oldest: {name}")
            titles.append(whole_oldest(tree(html)))
    # The alert's, then the removed check's closing, which has no group.
    assert titles == [f"{name} · host={value}", None]


# --- the stream -----------------------------------------------------------------------------


WORDS = [None, Overdue(2, WALL), Overdue(3, WALL), Overdue(4, WALL)]


@pytest.mark.parametrize("word", WORDS)
@pytest.mark.parametrize("entries", STORIES.values(), ids=STORIES)
def test_the_stream_s_sections_say_the_same_as_the_page(
    entries: tuple[AuditEntry, ...], word: BoardWatch.Overdue | None
) -> None:
    view = fold(*entries)
    patched = apply_swaps(html_of(fold(*QUIET)), reset_fragments(view, overdue=word))
    assert shown(patched) == shown(html_of(view, word))


def test_the_overdue_event_holds_the_board_and_nothing_of_the_log() -> None:
    sent = fragments.overdue_fragments(fold(*TWO), Overdue(2, WALL))
    assert sections_in(sent) == {"problems", "problem-count", "checks", "open-alerts"}
    assert tree(sent).having("data-fact-check") == []


@pytest.mark.parametrize("entries", [TWO, HELD, CLOSING, REMOVED, RESTORED])
def test_the_overdue_event_makes_of_a_waiting_page_a_fresh_one(
    entries: tuple[AuditEntry, ...],
) -> None:
    """With the thresholds and the newest sample time the page was made with."""
    view = fold(*entries)
    oldest = view.oldest_owed()
    assert oldest is not None
    word = Overdue(oldest[0].lsn, WALL)

    def fresh(overdue: BoardWatch.Overdue | None) -> str:
        return status_page(page_model(view, DEFINITIONS.get, 95, overdue), READER, "1-0")

    patched = apply_swaps(fresh(None), fragments.overdue_fragments(view, word, DEFINITIONS.get, 95))
    assert patched == fresh(word)
    assert patched != fresh(None)


@pytest.mark.parametrize(
    ("entries", "case"),
    [
        ((*TWO, delivered(4, delivery(2))), "waiting"),
        ((*TWO, delivered(4, delivery(3, group=DB))), "overdue"),
        ((*TWO, leader(4)), "overdue"),
        ((*TWO, quarantined(5, failed_lsn=4)), "overdue"),
        ((*TWO, quarantined(5, failed_lsn=2)), None),
        (FAILED, "failed"),
        (RESTORED, "overdue"),
        ((*QUIET, firing(2), delivered(3, delivery(2))), None),
    ],
    ids=[
        "the oldest told",
        "a newer one told",
        "a fact of no alert",
        "quarantined, still owed",
        "superseded by a quarantine",
        "delivery fails",
        "delivery is restored",
        "the last one told",
    ],
)
def test_a_delta_while_overdue_makes_of_the_page_a_fresh_one(
    entries: tuple[AuditEntry, ...], case: str | None
) -> None:
    word = Overdue(2, WALL)
    view = fold(*entries)
    assert board_model(view, overdue=word)["owed_case"] == case
    before = html_of(fold(*entries[:-1]), word)
    delta = delta_fragments(view, rows_after(entries, len(entries) - 1), overdue=word)
    assert shown(apply_swaps(before, delta)) == shown(html_of(view, word))


# --- a time's meaning -----------------------------------------------------------------------


def test_time_html_says_another_meaning_when_given_one() -> None:
    def titled(html: str) -> str:
        return one(tree(html).tagged("time"), "times").attrs["title"]

    assert titled(time_html(WALL, "wall", "x")) == "2025-12-06T05:46:40Z · x"
    assert titled(time_html(WALL, "wall", '"><b>')) == '2025-12-06T05:46:40Z · "><b>'
    assert titled(time_html(WALL, "wall")) == (
        "2025-12-06T05:46:40Z · wall clock: the writer's time when it wrote the fact"
    )
    assert time_html(None, "wall", "x") == time_html(None, "wall")
