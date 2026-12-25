"""The newer facts indicator: an open episode's page says when it is out of date.

An alert's page is a snapshot, rendered as of one LSN (its header says
which). An open episode goes on: a reader who keeps the page open would not
know a newer fact of its check had landed. So an open episode's page listens
to the status page's stream (`/events`) from where it was rendered, and when
a fact of its check arrives it shows a link, "newer facts · reload", to the
page itself. Nothing else on the page changes: no card is swapped live, so
everything shown stays as of the one LSN the header names.

A closed episode's page opens no stream: its facts are all in. Without
JavaScript the indicator stays hidden, and the header's "as of LSN n" is
still the truth.

Pinned here, from the server's markup and its deltas:

- the open page's stream hook (`hx-ext="sse"`, `sse-connect` at the
  position the status page renders at, and one element that listens to
  `delta` by `hx-trigger="sse:delta"`: no `sse-swap` on the page) and its
  indicator (`#newer-facts` in the header, `hidden`, a live region,
  `data-check` its check and `data-group` its group key, one link to the
  page itself);
- none of it on a closed episode's page;
- a delta names the check of each fact it carries that has one
  (`data-fact-check`), and the episode's group key when the fact is one
  episode's (`data-fact-group`), so the page's script can tell its own
  episode's facts from others' without the board's sections.

Why no `sse-swap`: the SSE extension hands an `sse-swap` element's message
to htmx's swap, and `hx-swap="none"` stops only the main swap: htmx still
runs every `hx-swap-oob` element in it. A delta is the status page's: its
trim deletes `<li id="f-<lsn>-<index>">` rows the status page's shard timeline
pushed out, and the alert page's episode timeline uses the same ids, so an
open alert page lost a fact row (a failed delivery, the who-knows card's
evidence) once 50 newer facts arrived. An `hx-trigger="sse:<event>"`
element gets the message as an event (`htmx:sseMessage`, the same detail)
and nothing is swapped (static/sse.js, `registerSSE`). There is no browser
in the gate, and the node harness runs no htmx; so the rule is pinned here,
on the markup, and tests/test_shard_js.py runs the script on the message
as each of the two paths of sse.js passes it on.

What the script does with them (a delta of this episode, or of its whole
check, shows the indicator; another episode's or another check's does not)
is tests/test_shard_js.py's, under node.
"""

import re
from collections.abc import Mapping
from typing import Any

from gregoreo.facts.domain import DeliveryFailed
from gregoreo.facts.domain.audit import DeliveryFailedEntry
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.query.application.fragments import delta_fragments
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import (
    DB,
    DOWN,
    WEB,
    config,
    delivered,
    delivery,
    firing,
    leader,
    quarantined,
    removed,
)
from tests.audit_entries import resolved as resolved_entry
from tests.board_tools import Node, one, tree
from tests.test_fragments import folded
from tests.test_status_board import ROOT, Board, board  # noqa: F401  (the module's fixture)

WORDS = "newer facts · reload"
HX_VERBS = ("get", "post", "put", "patch", "delete")
"""htmx's request attributes: an element with one asks the server on its trigger,
and swaps the answer."""


def _href(alert: Mapping[str, Any]) -> str:
    from gregoreo.query.application.page_parts import alert_href

    e = alert["evidence"]
    return alert_href(e["check"], e["group_key"], e["opened"]["lsn"])


def _body(html: str) -> Node:
    return one(tree(html).tagged("body"), "body")


def _status_stream(board: Board) -> str:  # noqa: F811
    return _body(board.status_html).attrs["sse-connect"]


def test_an_open_episodes_page_listens_to_the_stream_from_where_it_was_rendered(
    board: Board,  # noqa: F811
) -> None:
    """Its body connects to `/events` at the position the status page, rendered
    at the same moment, connects at. One element listens to the `delta`
    event by `hx-trigger="sse:delta"`, and asks for nothing (no `hx-get` or
    another verb, whose answer would be swapped). No element of the page has
    `sse-swap`: none hands a delta to htmx's swap, whose out-of-band part
    `hx-swap="none"` does not stop."""
    opened = [a for a in board.alerts if a["evidence"]["closed"] is None]
    assert opened
    for alert in opened:
        page = tree(alert["html"])
        body = _body(alert["html"])
        assert body.attrs.get("hx-ext") == "sse", body.attrs
        assert body.attrs.get("sse-connect") == _status_stream(board), body.attrs
        assert page.having("sse-swap") == [], [n.attrs for n in page.having("sse-swap")]
        assert page.having("data-sse-swap") == [], [n.attrs for n in page.having("sse-swap")]
        listeners = [n for n in page.having("hx-trigger") if "sse:delta" in _triggers(n)]
        assert len(listeners) == 1, [n.attrs for n in page.having("hx-trigger")]
        [listener] = listeners
        assert not VERBS & set(listener.attrs), listener.attrs


VERBS = {f"{prefix}hx-{verb}" for prefix in ("", "data-") for verb in HX_VERBS}


def _triggers(node: Node) -> list[str]:
    """The events an `hx-trigger` names, each without its modifiers."""
    return [part.split()[0] for part in node.attrs["hx-trigger"].split(",") if part.strip()]


def test_an_open_episodes_page_has_a_hidden_newer_facts_link_to_itself(board: Board) -> None:  # noqa: F811
    """In the header, beside "as of LSN n" (the truth it amends): hidden until
    the script shows it, naming the episode whose facts it waits for (its
    check and its group key), and one link, "newer facts · reload", to the
    page itself."""
    for alert in board.alerts:
        if alert["evidence"]["closed"] is not None:
            continue
        page = tree(alert["html"])
        indicator = page.by_id("newer-facts")
        assert indicator.inside(lambda n: n.tag == "header"), indicator.attrs
        assert "hidden" in indicator.attrs, indicator.attrs
        assert indicator.attrs.get("data-check") == alert["evidence"]["check"], indicator.attrs
        assert indicator.attrs.get("data-group") == alert["evidence"]["group_key"], indicator.attrs
        [link] = indicator.tagged("a")
        assert link.attrs["href"] == _href(alert), (link.attrs, _href(alert))
        assert link.text() == WORDS, link.text()


def test_the_newer_facts_indicator_is_a_polite_live_region(board: Board) -> None:  # noqa: F811
    """It turned visible without a word to a screen reader: a reader who
    cannot see it was never told the page went out of date. It is a status
    message (`role="status"`), announced when the reader is idle
    (`aria-live="polite"`), never interrupting."""
    opened = [a for a in board.alerts if a["evidence"]["closed"] is None]
    assert opened
    for alert in opened:
        indicator = tree(alert["html"]).by_id("newer-facts")
        assert indicator.attrs.get("role") == "status", indicator.attrs
        assert indicator.attrs.get("aria-live") == "polite", indicator.attrs


def test_a_closed_episodes_page_opens_no_stream_and_has_no_indicator(board: Board) -> None:  # noqa: F811
    closed = [a for a in board.alerts if a["evidence"]["closed"] is not None]
    assert closed
    for alert in closed:
        page = tree(alert["html"])
        body = _body(alert["html"])
        assert "sse-connect" not in body.attrs, body.attrs
        assert "hx-ext" not in body.attrs, body.attrs
        assert page.having("sse-connect") == []
        assert page.having("sse-swap") == []
        assert page.having("id", "newer-facts") == []
        assert WORDS not in page.text()


def _named(fragments: str) -> list[str]:
    """The checks a delta names as its facts' (`data-fact-check`), decoded."""
    return [n.attrs["data-fact-check"] for n in tree(fragments).having("data-fact-check")]


CPU = config(1, "cpu@v1")
FAILED = DeliveryFailedEntry(3, DeliveryFailed("cpu", "v1", WEB, 2, DOWN, 30))


def test_a_delta_names_the_check_of_each_fact_it_carries() -> None:
    """A decision (opening or closing), a removal, a quarantine and a delivery
    are facts of their check: the delta names it, once per fact. A fact of no
    check (a scraping leader's change) is named by none."""
    cases = [
        ((CPU, firing(2)), ["cpu"]),
        ((CPU, firing(2), resolved_entry(3)), ["cpu"]),
        ((CPU, firing(2), config(3), removed(3)), ["cpu"]),
        ((CPU, firing(2), quarantined(4, failed_lsn=3)), ["cpu"]),
        ((CPU, firing(2), delivered(3, delivery(2))), ["cpu"]),
        ((CPU, leader(2)), []),
    ]
    for entries, want in cases:
        view, rows = folded(*entries)
        assert _named(delta_fragments(view, rows)) == want, (entries[-1], want)


def _facts(fragments: str) -> list[tuple[str, str | None]]:
    """Each fact a delta names: its check and, for one episode's fact, the
    episode's group key (`data-fact-group`); None for a fact of the whole
    check."""
    return [
        (n.attrs["data-fact-check"], n.attrs.get("data-fact-group"))
        for n in tree(fragments).having("data-fact-check")
    ]


WEB_KEY = group_key(WEB)
DB_KEY = group_key(DB)


def test_a_delta_names_the_episode_of_each_fact_of_one_episode() -> None:
    """The indicator lit for any episode of the check: on a per-host check, a
    fact of host b put "newer facts" on host a's page, and on a check with
    many series it lit within seconds. A fact of one episode names its
    group key beside its check: a decision, a failing delivery, each
    delivery of a report (once per episode, in the report's order). A fact of
    the whole check names none, so every episode of the check sees it: a
    removal closes them all and a quarantine freezes them all, as does a
    delivery of a removed check's closing (its group is None). A fact of no
    check is named by none."""
    removed_closing = delivery(3, group=None, state=Alert.State.OK)
    cases = [
        ((CPU, firing(2)), [("cpu", WEB_KEY)]),
        ((CPU, firing(2), resolved_entry(3)), [("cpu", WEB_KEY)]),
        ((CPU, firing(2, group=DB)), [("cpu", DB_KEY)]),
        ((CPU, firing(2), config(3), removed(3)), [("cpu", None)]),
        ((CPU, firing(2), quarantined(4, failed_lsn=3)), [("cpu", None)]),
        ((CPU, firing(2), FAILED), [("cpu", WEB_KEY)]),
        ((CPU, firing(2), delivered(3, delivery(2))), [("cpu", WEB_KEY)]),
        (
            (CPU, firing(2), firing(3, group=DB), delivered(4, delivery(3, group=DB), delivery(2))),
            [("cpu", DB_KEY), ("cpu", WEB_KEY)],
        ),
        (
            (CPU, firing(2), delivered(3, delivery(2, to=("alice", "bob")))),
            [("cpu", WEB_KEY)],
        ),
        (
            # An alert fired and resolved while delivery failed: one report tells of both.
            (
                CPU,
                firing(2),
                resolved_entry(3),
                delivered(4, delivery(2), delivery(3, state=Alert.State.OK)),
            ),
            [("cpu", WEB_KEY)],
        ),
        ((CPU, firing(2), config(3), removed(3), delivered(4, removed_closing)), [("cpu", None)]),
        ((CPU, leader(2)), []),
    ]
    for entries, want in cases:
        view, rows = folded(*entries)
        assert _facts(delta_fragments(view, rows)) == want, (entries[-1], want)


def test_a_hostile_group_key_never_breaks_out_of_its_marker() -> None:
    """A group key is hex today; the marker escapes it as it escapes a name,
    so a group key reads back whole wherever it comes from."""
    view, rows = folded(CPU, firing(2))
    fragments = delta_fragments(view, rows)
    assert not re.search(r'data-fact-group="[^"]*[<>]', fragments), fragments
    assert re.fullmatch(r"[0-9a-f]{16}", WEB_KEY)


def test_a_hostile_check_name_is_named_whole_and_escaped() -> None:
    """The name is an attribute's value, escaped as the server escapes text:
    it reads back whole, and breaks nothing out of its element."""
    name = "a\"b<c>&d'e"
    view, rows = folded(config(1, f"{name}@v1"), firing(2, check=name))
    fragments = delta_fragments(view, rows)
    assert _named(fragments) == [name]
    assert not re.search(r'data-fact-check="[^"]*[<>]', fragments), fragments


def test_the_newer_facts_indicator_is_a_glossary_term() -> None:
    glossary = (ROOT / "docs" / "glossary.md").read_text()
    assert re.search(r"^\*\*Newer facts indicator\b", glossary, flags=re.MULTILINE), (
        "no glossary entry"
    )
