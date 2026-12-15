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
  position the status page renders at, a hidden `sse-swap` that takes
  `delta` and swaps nothing) and its indicator (`#newer-facts` in the
  header, `hidden`, `data-check` its check, one link to the page itself);
- none of it on a closed episode's page;
- a delta names the check of each fact it carries that has one
  (`data-fact-check`), so the page's script can tell its check's facts
  from others' without the board's sections.

What the script does with them (a matching delta shows the indicator,
another check's does not) is tests/test_shard_js.py's, under node.
"""

import re

from gregoreo.application.fragments import delta_fragments
from tests.audit_entries import config, delivered, delivery, firing, leader, quarantined, removed
from tests.audit_entries import resolved as resolved_entry
from tests.board_tools import Node, one, tree
from tests.test_fragments import folded
from tests.test_status_board import ROOT, board  # noqa: F401  (the module's fixture)

WORDS = "newer facts · reload"


def _href(alert: dict) -> str:
    from gregoreo.application.page_parts import alert_href

    e = alert["evidence"]
    return alert_href(e["check"], e["group_key"], e["opened"]["lsn"])


def _body(html: str) -> Node:
    return one(tree(html).tagged("body"), "body")


def _status_stream(board) -> str:  # noqa: F811
    return _body(board.status_html).attrs["sse-connect"]


def test_an_open_episodes_page_listens_to_the_stream_from_where_it_was_rendered(board):  # noqa: F811
    """Its body connects to `/events` at the position the status page, rendered
    at the same moment, connects at; a hidden element takes the `delta`
    event and swaps nothing into the page."""
    opened = [a for a in board.alerts if a["evidence"]["closed"] is None]
    assert opened
    for alert in opened:
        page = tree(alert["html"])
        body = _body(alert["html"])
        assert body.attrs.get("hx-ext") == "sse", body.attrs
        assert body.attrs.get("sse-connect") == _status_stream(board), body.attrs
        swappers = page.having("sse-swap")
        assert len(swappers) == 1, [s.attrs for s in swappers]
        [swapper] = swappers
        assert "delta" in [n.strip() for n in swapper.attrs["sse-swap"].split(",")], swapper.attrs
        assert swapper.attrs.get("hx-swap", "").split()[0] == "none", swapper.attrs
        assert "hidden" in swapper.attrs, swapper.attrs


def test_an_open_episodes_page_has_a_hidden_newer_facts_link_to_itself(board):  # noqa: F811
    """In the header, beside "as of LSN n" (the truth it amends): hidden until
    the script shows it, naming the check whose facts it waits for, and one
    link, "newer facts · reload", to the page itself."""
    for alert in board.alerts:
        if alert["evidence"]["closed"] is not None:
            continue
        page = tree(alert["html"])
        indicator = page.by_id("newer-facts")
        assert indicator.inside(lambda n: n.tag == "header"), indicator.attrs
        assert "hidden" in indicator.attrs, indicator.attrs
        assert indicator.attrs.get("data-check") == alert["evidence"]["check"], indicator.attrs
        [link] = indicator.tagged("a")
        assert link.attrs["href"] == _href(alert), (link.attrs, _href(alert))
        assert link.text() == WORDS, link.text()


def test_a_closed_episodes_page_opens_no_stream_and_has_no_indicator(board):  # noqa: F811
    closed = [a for a in board.alerts if a["evidence"]["closed"] is not None]
    assert closed
    for alert in closed:
        page = tree(alert["html"])
        body = _body(alert["html"])
        assert "sse-connect" not in body.attrs and "hx-ext" not in body.attrs, body.attrs
        assert page.having("sse-connect") == [] and page.having("sse-swap") == []
        assert page.having("id", "newer-facts") == []
        assert WORDS not in page.text()


def _named(fragments: str) -> list[str]:
    """The checks a delta names as its facts' (`data-fact-check`), decoded."""
    return [n.attrs["data-fact-check"] for n in tree(fragments).having("data-fact-check")]


CPU = config(1, "cpu@v1")


def test_a_delta_names_the_check_of_each_fact_it_carries():
    """A decision (opening or closing), a removal, a quarantine and a delivery
    are facts of their check: the delta names it, once per fact. A fact of no
    check (an HA leader's change) is named by none."""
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


def test_a_hostile_check_name_is_named_whole_and_escaped():
    """The name is an attribute's value, escaped as the server escapes text:
    it reads back whole, and breaks nothing out of its element."""
    name = "a\"b<c>&d'e"
    view, rows = folded(config(1, f"{name}@v1"), firing(2, check=name))
    fragments = delta_fragments(view, rows)
    assert _named(fragments) == [name]
    assert not re.search(r'data-fact-check="[^"]*[<>]', fragments), fragments


def test_the_newer_facts_indicator_is_a_glossary_term():
    glossary = (ROOT / "docs" / "glossary.md").read_text()
    assert re.search(r"^\*\*Newer facts indicator\b", glossary, flags=re.M), "no glossary entry"
