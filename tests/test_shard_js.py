"""The status page's script, `static/shard.js`, under node (tests/js/shard_harness.js).

Opt-in (`-m js`, like `containers`): it needs node, which the gate's Python
environment doesn't have; skipped where `node` is absent. Run it with

    uv run pytest -m js --no-cov

Held here, and nowhere else in the suite:

- **The stale-older rule is `arrive_older`'s.** The script and
  tests/page_tools.py's `arrive_older` are two implementations of one rule
  (an older timeline page whose `before` isn't what the page's button asks
  for now, or that finds no button, is dropped): a differential test feeds
  both the same pages and answers, known hostile ones and random ones, and
  wants the same verdict. The server's side is held to `arrive_older` by
  tests/test_page.py; this ties the browser's side to the same reference.
- **No listener outlives its request.** The script adds a one-shot
  `htmx:beforeSwap` listener on the request's target at `htmx:beforeRequest`.
  htmx fires no beforeSwap for a request that errs, is aborted or times
  out, but it always fires `htmx:afterRequest`: whatever the script adds
  for a request is gone once that has fired, on the target and on the
  document, and another request's listener is left alone.

Why a differential over a seeded generator and not Hypothesis: node starts
in about 50 ms, so one run of the harness takes every case at once; the
cases are drawn once from a fixed seed (the same on every run), hostile
ones listed by hand among them, and the test asserts what the draw
reached, so a generator that stopped making stale answers fails loudly.
"""

import html
import json
import random
import re
import shutil
import subprocess
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import DeliveryFailed, Labels
from gregoreo.facts.domain.audit import DeliveryFailedEntry
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.fragments import PAGE_ROWS, delta_fragments, overdue_fragments
from gregoreo.query.application.timeline_html import timeline_page
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import (
    DB,
    DOWN,
    V1,
    WEB,
    firing,
    fold,
    leader,
    removed,
    running,
)
from tests.board_tools import Node, as_json, tree
from tests.explain_store import WALL, B, Switch, hot, shard_config
from tests.page_tools import arrive_older
from tests.sent_store import delivered
from tests.stores import open_disk_store
from tests.test_evidence import explored
from tests.test_fragments import folded, page_of
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "gregoreo" / "query" / "adapters" / "http" / "static" / "shard.js"
HARNESS = ROOT / "tests" / "js" / "shard_harness.js"


def run(*scenarios: list[Any]) -> list[list[Any]]:
    done = subprocess.run(
        ["node", str(HARNESS)],
        input=json.dumps({"script": str(SCRIPT), "scenarios": list(scenarios)}),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    ran: list[list[Any]] = json.loads(done.stdout)
    return ran


def _href(before: int) -> str:
    return f"/fragments/timeline?before={before}"


def _page(button: int | None) -> str:
    """The timeline section as the page holds it: rows, the older rows, and the
    button asking for `button` (none: the last page was loaded)."""
    more = (
        '<div id="timeline-more"></div>'
        if button is None
        else f'<div id="timeline-more"><button hx-get="{_href(button)}"'
        ' hx-target="#timeline-more" hx-swap="outerHTML">older facts</button></div>'
    )
    return (
        '<section id="timeline"><ol id="timeline-rows" class="facts">'
        '<li id="f-90">x</li></ol><ol id="timeline-older" class="facts"></ol>'
        f"{more}</section>"
    )


def _answer(carried: int | None, rows: str, next_before: int | None) -> str:
    """An older page as the server renders it (fragments.timeline_page), its rows
    replaced by `rows` (a row's text is the hostile part)."""
    rendered = timeline_page({"lsn": 0, "facts": [], "next": next_before}, carried)
    return rendered.replace("></ol>", f">{rows}</ol>", 1)


# Rows whose text mentions what the rule reads: escaped, as the server's
# esc() writes text, so neither implementation may take it for the attribute.
HOSTILE_ROWS = [
    '<li id="f-7">plain</li>',
    '<li id="f-7">data-before=&quot;9&quot;</li>',
    '<li id="f-7">before=9 ?before=9 &amp;before=9</li>',
    '<li id="f-7">hx-get=&quot;/fragments/timeline?before=51&quot;</li>',
    '<li id="f-8">&lt;ol data-before=&quot;51&quot;&gt;</li>',
]
BIG = 2**63 - 1  # an LSN as large as the WAL's u64 lets it be, in a signed column


def _cases() -> list[tuple[int | None, int | None, str, int | None]]:
    """(the button's before, the answer's carried before, its rows, its next
    page's before): the hostile cases, then random ones from a fixed seed.

    Canonical decimals only, as the server writes them: a leading zero
    ("051") is a string the two rules compare differently (shard.js by text,
    arrive_older by number), and the server never writes one."""
    hostile = [
        (51, 51, HOSTILE_ROWS[0], 31),  # current
        (53, 51, HOSTILE_ROWS[0], 31),  # stale: the list moved
        (None, 51, HOSTILE_ROWS[0], None),  # stale: no button any more
        (51, None, HOSTILE_ROWS[0], 31),  # carries nothing: swapped
        (None, None, HOSTILE_ROWS[0], None),  # neither
        (51, 5, HOSTILE_ROWS[0], 1),  # a prefix of the other's digits
        (5, 51, HOSTILE_ROWS[0], 1),
        (0, 0, HOSTILE_ROWS[0], None),
        (BIG, BIG, HOSTILE_ROWS[0], BIG - 1),
        (BIG, BIG - 1, HOSTILE_ROWS[0], 1),
        *[(51, 51, rows, 31) for rows in HOSTILE_ROWS[1:]],
        *[(53, 51, rows, 31) for rows in HOSTILE_ROWS[1:]],
        *[(51, None, rows, 31) for rows in HOSTILE_ROWS[1:]],
    ]
    draw = random.Random(20261214)

    def lsn() -> int | None:
        return draw.choice([None, draw.randrange(100), draw.randrange(BIG), 51])

    randoms = [
        (lsn(), lsn() if draw.random() < 0.5 else None, draw.choice(HOSTILE_ROWS), lsn())
        for _ in range(300)
    ]
    # Half of the random ones current: a draw of two LSNs rarely agrees.
    randoms = [
        (b, b if i % 2 and b is not None else c, rows, n)
        for i, (b, c, rows, n) in enumerate(randoms)
    ]
    return hostile + randoms


def test_the_stale_rule_is_arrive_olders() -> None:
    cases = _cases()
    scenarios = []
    expected = []
    for button, carried, rows, next_before in cases:
        page, answer = _page(button), _answer(carried, rows, next_before)
        # arrive_older's verdict: a dropped answer leaves the page as it was
        # (a kept one always changes it: its row is appended).
        expected.append(arrive_older(page, answer) == page)
        href = None if button is None else _href(button)
        scenarios.append([["new", "t"], ["button", href], ["request", "t"], ["swap", "t", answer]])
    results = run(*scenarios)
    dropped = [not result[0]["swap"] for result in results]
    wrong = [
        (case, want, got)
        for case, want, got in zip(cases, expected, dropped, strict=True)
        if want != got
    ]
    assert not wrong, wrong[:5]
    # What the draw reached: both verdicts, each way of being stale, and the
    # hostile rows under each.
    assert sum(expected) >= 50
    assert len(expected) - sum(expected) >= 50
    assert any(e and b is None for e, (b, *_) in zip(expected, cases, strict=True))
    assert any(
        e and c is not None and b is not None for e, (b, c, *_) in zip(expected, cases, strict=True)
    )


def test_a_current_answer_for_a_button_rendered_again_goes_to_the_one_shown() -> None:
    # A reset rendered the button again while the request was in flight,
    # asking for the same page: the answer replaces the button shown, by id.
    answer = _answer(51, HOSTILE_ROWS[0], 31)
    [result] = run(
        [
            ["new", "old"],
            ["button", _href(51)],
            ["request", "old"],
            ["detach", "old"],
            ["new", "shown"],
            ["swap", "old", answer],
        ]
    )
    assert result == [{"swap": True, "target": "shown"}]


def test_a_stale_answer_for_a_button_gone_is_dropped_not_retargeted() -> None:
    answer = _answer(51, HOSTILE_ROWS[0], 31)
    [result] = run(
        [
            ["new", "old"],
            ["button", _href(51)],
            ["request", "old"],
            ["detach", "old"],
            ["new", "shown"],
            ["button", _href(53)],
            ["swap", "old", answer],
        ]
    )
    assert result == [{"swap": False, "target": "old"}]


def test_a_request_of_another_target_adds_nothing() -> None:
    [result] = run(
        [
            ["new", "t"],
            ["new", "row", "f-7"],
            ["count", "row"],
            ["request", "row"],
            ["count", "row"],
        ]
    )
    before, after = result
    assert after == before


# Listeners: none outlives its request.


@pytest.mark.parametrize("outcome", ["error", "abort", "timeout"])
def test_a_request_that_fails_leaves_no_listener_behind(outcome: str) -> None:
    """htmx fires no beforeSwap for a request that errs, is aborted or times out:
    the one-shot listener added for it must go on htmx:afterRequest."""
    [result] = run(
        [
            ["new", "t"],
            ["button", _href(51)],
            ["count", "t"],
            ["request", "t"],
            ["after", "t", outcome],
            ["count", "t"],
        ]
    )
    before, after = result
    assert after == before, (
        f"left behind by a request that ended in {outcome}: {after}, before it: {before}"
    )


def test_a_request_that_succeeds_leaves_no_listener_behind() -> None:
    answer = _answer(51, HOSTILE_ROWS[0], 31)
    [result] = run(
        [
            ["new", "t"],
            ["button", _href(51)],
            ["count", "t"],
            ["request", "t"],
            ["swap", "t", answer],
            ["after", "t", "ok"],
            ["count", "t"],
        ]
    )
    before, swapped, after = result
    assert swapped == {"swap": True, "target": "t"}
    assert after == before


def test_many_failed_clicks_leave_nothing_and_the_next_answer_is_swapped() -> None:
    answer = _answer(51, HOSTILE_ROWS[0], 31)
    steps = [["new", "t"], ["button", _href(51)], ["count", "t"]]
    for outcome in ("error", "abort", "timeout", "error"):
        steps += [["request", "t"], ["after", "t", outcome]]
    steps += [["count", "t"], ["request", "t"], ["swap", "t", answer], ["after", "t", "ok"]]
    steps += [["count", "t"]]
    [result] = run(steps)
    before, after_failures, swapped, after = result
    assert after_failures == before
    assert swapped == {"swap": True, "target": "t"}
    assert after == before


def test_one_requests_end_leaves_another_targets_listener_in_place() -> None:
    """Two requests in flight on two targets (a delta replaced the first button
    meanwhile): the first one's end removes its own listener only, and the
    second's answer is still judged (here: stale, so dropped)."""
    answer = _answer(51, HOSTILE_ROWS[0], 31)
    [result] = run(
        [
            ["new", "old"],
            ["button", _href(51)],
            ["request", "old"],
            ["detach", "old"],
            ["new", "shown"],
            ["count", "shown"],
            ["request", "shown"],
            ["after", "old", "error"],
            ["count", "old"],
            ["count", "shown"],
            ["button", _href(53)],
            ["swap", "shown", answer],
            ["after", "shown", "ok"],
            ["count", "shown"],
        ]
    )
    idle, old_after, shown_waiting, swapped, shown_after = result
    assert old_after["target"] == 0
    assert shown_waiting["target"] > idle["target"]
    assert swapped == {"swap": False, "target": "shown"}
    assert shown_after == idle


def test_the_stream_url_follows_the_last_message() -> None:
    [result] = run([["sse", "40-1"], ["sse", ""], ["sse", "41-0&x=1"]])
    assert result == ["/events?after=40-1", "/events?after=40-1", "/events?after=41-0%26x%3D1"]


def test_an_overdue_event_lights_no_newer_facts_indicator_and_moves_the_stream_nowhere() -> None:
    """The event is of no fact: it carries the id of the position the page is at. Even data that
    names the page's own episode, as a delta of it would, says nothing of a newer fact."""
    own = {"data-check": "cpu", "data-group": group_key(WEB), "hidden": ""}
    delta = _delta_of("cpu")
    [result] = run(
        [
            ["new", "facts", "newer-facts"],
            ["attrs", "facts", own],
            ["sse", "40-1", "reader", "<i></i>"],
            ["sse", "40-1", "overdue", delta],
            ["hidden", "facts"],
            ["sse", "41-0", "delta", delta],
            ["hidden", "facts"],
        ]
    )
    here = "/events?after=40-1"
    assert result == [here, here, True, "/events?after=41-0", False]


# Motion on a live page: which rows a delta changed, and rows that move.
#
# Run under tests/js/chart_harness.js, a small DOM built from the server's own
# HTML (the stale-page rule above needs none, and keeps its own harness):
# the status page as rendered, then a delta's out-of-band sections swapped in
# as htmx 2 swaps them (htmx:oobBeforeSwap on the old section, the new one in
# its place, htmx:oobAfterSwap on it).

PAGE_HARNESS = ROOT / "tests" / "js" / "chart_harness.js"
CHANGED_MS = 1_200
"""How long a changed row stays marked (shard.js); the harness' timers are fake."""
IDENT = re.compile(r"-?[_a-zA-Z][_a-zA-Z0-9-]*")
"""A CSS <custom-ident> without escapes: what a view-transition-name may be."""


def run_page(*scenarios: dict[str, Any]) -> list[list[Any]]:
    done = subprocess.run(
        ["node", str(PAGE_HARNESS)],
        input=json.dumps({"script": str(SCRIPT), "scenarios": list(scenarios)}),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    ran: list[list[Any]] = json.loads(done.stdout)
    return ran


def body_of(html: str) -> list[dict[str, Any]]:
    [body] = tree(html).tagged("body")
    return [as_json(child) for child in body.children if not isinstance(child, str)]


def oob_sections(fragments: str) -> list[dict[str, Any]]:
    """A delta's sections that replace their namesakes by id (`hx-swap-oob=
    "true"`), as htmx swaps them: without the attribute. The timeline's
    prepends and deletes carry no keyed rows, and are left out."""
    out = []
    for node in tree(fragments).children:
        if isinstance(node, Node) and node.attrs.get("hx-swap-oob") == "true":
            attrs = {k: v for k, v in node.attrs.items() if k != "hx-swap-oob"}
            out.append(as_json(Node(node.tag, attrs, node.children)))
    return out


def raw_text(node: Node) -> str:
    """An element's textContent as a browser has it: every text under it,
    tooltips included, whitespace as written."""
    return "".join(c if isinstance(c, str) else raw_text(c) for c in node.children)


FAILED = DeliveryFailedEntry(3, DeliveryFailed("cpu", V1, WEB, 2, DOWN, 30))


def a_delta(tmp: Path) -> tuple[str, list[dict[str, Any]], set[str]]:
    """The page of an alert that was sent, the delta after another alert of its check
    fired and the receiver went down, and the keys of the rows whose words that
    delta changes (or that are new). A failure alone changes only the banner: an
    alert nobody was told of is not sent before delivery fails too."""
    data = delivered(tmp)
    with explored(data, shard_config(hot())) as explorer:
        before = page_of(explorer.view, definition=explorer.definition)
        with open_disk_store(data, [hot()], Switch(), lambda: WALL) as store:
            store.append(B, 2_000, 0.95)
        rows = explorer.refresh()
        fragments = delta_fragments(explorer.view, rows, explorer.definition)
    old = {n.attrs["data-key"]: raw_text(n) for n in tree(before).having("data-key")}
    changed: set[str] = set()
    for section in oob_sections(fragments):
        for row in tree(json_html(section)).having("data-key"):
            if old.get(row.attrs["data-key"]) != raw_text(row):
                changed.add(row.attrs["data-key"])
    return before, oob_sections(fragments), changed


def json_html(node: Mapping[str, Any]) -> str:
    """A harness node back as HTML, for tests/board_tools.py's `tree`."""
    if "text" in node:
        return html.escape(node["text"], quote=False)
    attrs = "".join(f' {k}="{html.escape(v)}"' for k, v in node["attrs"].items())
    inner = "".join(json_html(child) for child in node["children"])
    return f"<{node['tag']}{attrs}>{inner}</{node['tag']}>"


def keyed(answer: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {element["attrs"]["data-key"]: element for element in answer}


def test_a_delta_marks_the_rows_it_changed_once(tmp_path: Path) -> None:
    """The banner it opened, the new alert that was not sent, its check's count: each
    marked `data-changed` after the swap, and unmarked once its moment is
    over, with no timer left."""
    before, sections, changed = a_delta(tmp_path)
    assert {key[:2] for key in changed} >= {"p-", "a-", "c-"}, changed
    shown = (tree(before), *(tree(json_html(section)) for section in sections))
    said = [n.attrs["data-sent"] for page in shown for n in page.having("data-sent")]
    assert said == ["yes", "yes", "no"]
    assert len([key for key in changed if key.startswith("a-")]) == 1
    steps = [["oob", section] for section in sections]
    steps += [["query", "[data-changed]"], ["advance"], ["query", "[data-changed]"], ["pending"]]
    [answers] = run_page({"body": body_of(before), "reduced": False, "steps": steps})
    marked, _, after, pending = answers
    assert set(keyed(marked)) == changed, (set(keyed(marked)), changed)
    assert after == []
    assert pending == 0


def test_nothing_is_marked_on_load(tmp_path: Path) -> None:
    before, _, _ = a_delta(tmp_path)
    [answers] = run_page(
        {"body": body_of(before), "steps": [["query", "[data-changed]"], ["pending"]]}
    )
    assert answers == [[], 0]


def test_under_reduced_motion_a_delta_marks_nothing(tmp_path: Path) -> None:
    before, sections, _ = a_delta(tmp_path)
    steps = [["oob", section] for section in sections]
    steps += [["query", "[data-changed]"], ["pending"]]
    [answers] = run_page({"body": body_of(before), "reduced": True, "steps": steps})
    assert answers == [[], 0]


def _a_crossing() -> tuple[str, list[dict[str, Any]]]:
    """A page of two alerts that wait, loaded before the crossing, and what `overdue` swaps."""
    entries = (running(1), firing(2), firing(3, group=DB))
    late = overdue_fragments(fold(*entries), BoardWatch.Overdue(2, WALL))
    return page_of(fold(*entries)), oob_sections(late)


def test_an_overdue_event_marks_the_banner_and_the_rows_it_changed() -> None:
    before, sections = _a_crossing()
    assert {section["attrs"]["id"] for section in sections} == {
        *("problems", "problem-count", "checks", "open-alerts")
    }
    alerts = {row.attrs["data-key"] for row in tree(before).by_id("open-alerts").having("data-key")}
    assert len(alerts) == 2
    steps: list[list[object]] = [["sse", "overdue", "", "3-0"], ["swaps"]]
    steps += [["oob", section] for section in sections]
    steps += [["query", "[data-changed]"], ["query", "#problem-count"], ["advance"]]
    steps += [["query", "[data-changed]"], ["pending"]]
    [answers] = run_page({"body": body_of(before), "reduced": False, "steps": steps})
    swaps, marked, count, _, after, pending = answers
    # The page's swapper takes the event, so that htmx swaps those sections.
    assert [(swap["type"], swap["attrs"]["id"]) for swap in swaps] == [("overdue", "stream")]
    # The checks' rows say what they said: none of them is marked.
    assert set(keyed(marked)) == {"overdue", *alerts}
    assert "delivery overdue" in keyed(marked)["overdue"]["text"]
    assert all("not sent ✗" in keyed(marked)[key]["text"] for key in alerts)
    assert [element["text"].strip() for element in count] == ["1 problem"]
    assert (after, pending) == ([], 0)


def test_under_reduced_motion_an_overdue_event_marks_nothing() -> None:
    before, sections = _a_crossing()
    steps: list[list[object]] = [["oob", section] for section in sections]
    steps += [["query", "[data-key='overdue']"], ["query", "[data-changed]"], ["pending"]]
    [[banner, marked, pending]] = run_page(
        {"body": body_of(before), "reduced": True, "steps": steps}
    )
    assert len(banner) == 1
    assert (marked, pending) == ([], 0)


def transition_names(answer: list[dict[str, Any]]) -> dict[str, str]:
    return {
        key: element["style"].get("view-transition-name", "")
        for key, element in keyed(answer).items()
    }


def test_every_keyed_row_moves_under_a_name_its_key_gives_it(tmp_path: Path) -> None:
    """`match-element` pairs an element with itself only, and a swap replaces
    the rows: a row must carry a view-transition-name from its `data-key`,
    the same before and after a swap, unique on the page, so the browser
    moves it from its old place to its new one."""
    before, sections, _ = a_delta(tmp_path)
    steps: list[list[object]] = [["query", "[data-key]"]]
    steps += [["oob", section] for section in sections]
    steps += [["query", "[data-key]"]]
    [answers] = run_page({"body": body_of(before), "steps": steps})
    loaded, swapped = (transition_names(answer) for answer in answers)
    for names in (loaded, swapped):
        assert names, "no keyed rows"
        for key, name in names.items():
            assert IDENT.fullmatch(name), (key, name)
            assert name not in ("none", "auto"), (key, name)
        assert len(set(names.values())) == len(names), names
    for key in loaded.keys() & swapped.keys():
        assert loaded[key] == swapped[key], (key, loaded[key], swapped[key])


def test_the_boards_rows_each_get_their_own_name(board: Board) -> None:  # noqa: F811
    """On the board (hostile labels in its alerts' keys, a 200-character host):
    every keyed row named, every name a CSS identifier, no two alike."""
    [[answer]] = run_page({"body": body_of(board.status_html), "steps": [["query", "[data-key]"]]})
    names = transition_names(answer)
    assert len(names) >= 10
    for key, name in names.items():
        assert IDENT.fullmatch(name), (key, name)
        assert name not in ("none", "auto"), (key, name)
    assert len(set(names.values())) == len(names)


# The newer facts indicator, on an open episode's page (tests/test_newer_facts.py
# pins the markup and the deltas' `data-fact-check` and `data-fact-group`):
# run under the page harness, on the page as the server rendered it, with the
# stream's messages as htmx's SSE extension passes them on to the elements
# that listen to them (`htmx:sseMessage`, and a swap for an `sse-swap`).


def _open_alert(board: Board) -> Board.Alert:  # noqa: F811
    [alert] = [a for a in board.alerts if a["check"] == "hot" and a["evidence"]["closed"] is None][
        :1
    ]
    return alert


def _open_page(board: Board) -> str:  # noqa: F811
    return _open_alert(board)["html"]


def _group(board: Board) -> Labels:  # noqa: F811
    """The open hot episode's group, as labels a decision carries."""
    e = _open_alert(board)["evidence"]
    labels = Labels.of(e["group"])
    assert group_key(labels) == e["group_key"], (e["group"], e["group_key"])
    return labels


OTHER = Labels.of({"host": "zz-another-host"})
"""A group of hot that is not the open page's."""


def _delta_of(check: str, group: Labels = WEB) -> str:
    """A delta carrying one decision of `check` for `group`, as the stream sends it."""
    view, rows = folded(running(1, check), firing(2, check=check, group=group))
    return delta_fragments(view, rows)


def _removal_of(check: str) -> str:
    """A delta carrying `check`'s removal: a fact of every episode of it."""
    view, rows = folded(running(1, check), firing(2, check=check), removed(3, check=check))
    return delta_fragments(view, rows)


def _indicator(answer: list[dict[str, Any]]) -> bool:
    """Whether the one #newer-facts is shown (no `hidden` attribute)."""
    [element] = answer
    return "hidden" not in element["attrs"]


def _with_check(body: list[dict[str, Any]], check: str) -> list[dict[str, Any]]:
    """The page's body with its indicator waiting for `check` instead."""

    def walk(node: dict[str, Any]) -> dict[str, Any]:
        if "text" in node:
            return node
        attrs = dict(node["attrs"])
        if attrs.get("id") == "newer-facts":
            attrs["data-check"] = check
        return {**node, "attrs": attrs, "children": [walk(c) for c in node["children"]]}

    return [walk(node) for node in body]


def test_a_delta_with_a_fact_of_the_pages_episode_shows_the_newer_facts_link(board: Board) -> None:  # noqa: F811
    """Hidden on load; another check's delta, a check whose name only starts
    with this one's, a reader message naming it, and a fact of another
    episode of this check leave it hidden; a delta with a fact of this
    episode shows it, and it stays shown."""
    body = body_of(_open_page(board))
    own = _group(board)
    query = ["query", "#newer-facts"]
    steps = [
        query,
        ["sse", "delta", _delta_of("cpu", own), "10-0"],
        query,
        ["sse", "delta", _delta_of("hotter", own), "11-0"],
        query,
        ["sse", "reader", '<span id="reader" data-fact-check="hot">hot</span>', "11-0"],
        query,
        ["sse", "delta", _delta_of("hot", OTHER), "11-1"],
        query,
        ["sse", "delta", _delta_of("hot", own), "12-0"],
        query,
        ["sse", "delta", _delta_of("cpu", own), "13-0"],
        query,
    ]
    [answers] = run_page({"body": body, "steps": steps})
    assert [_indicator(a) for a in answers] == [False, False, False, False, False, True, True]


def test_a_fact_of_the_whole_check_shows_it_on_every_episodes_page(board: Board) -> None:  # noqa: F811
    """A removal closes every episode of the check (as a quarantine freezes
    them all): it names no group, and the page of each shows the link."""
    body = body_of(_open_page(board))
    steps = [["sse", "delta", _removal_of("hot"), "12-0"], ["query", "#newer-facts"]]
    [answers] = run_page({"body": body, "steps": steps})
    assert [_indicator(a) for a in answers] == [True]


def test_a_hostile_check_name_is_matched_whole(board: Board) -> None:  # noqa: F811
    """The page's check and the delta's name compared as the names they are:
    the attribute decoded, never a substring."""
    name = "a\"b<c>&d'e"
    own = _group(board)
    body = _with_check(body_of(_open_page(board)), name)
    steps = [
        ["sse", "delta", _delta_of("a", own), "10-0"],
        ["query", "#newer-facts"],
        ["sse", "delta", _delta_of(name, own), "11-0"],
        ["query", "#newer-facts"],
    ]
    [answers] = run_page({"body": body, "steps": steps})
    assert [_indicator(a) for a in answers] == [False, True]


def _deltas() -> dict[str, str]:
    """A delta of each kind the status page's stream sends: the board's
    sections (a failed delivery), new timeline rows prepended, rows pushed
    out of the shard timeline deleted by id (with the older pages' list and
    the button), the whole list sent again (a run cut), and a reset."""
    view, rows = folded(running(1), firing(2), FAILED)
    shown = delta_fragments(view, rows)
    assert oob_sections(shown), shown
    facts = [leader(lsn) for lsn in range(1, PAGE_ROWS + 2)]
    prepend = delta_fragments(*folded(*facts[:-1]))
    trim = delta_fragments(*folded(*facts))
    assert "afterbegin:#timeline-rows" in prepend, prepend
    assert 'hx-swap-oob="delete"' in trim, trim
    return {"board": shown, "prepend": prepend, "trim": trim}


def test_no_delta_of_any_kind_is_swapped_into_an_alert_page(board: Board) -> None:  # noqa: F811
    """A delta is the status page's: its trim deletes the shard timeline's
    pushed-out rows by id (`<li hx-swap-oob="delete" id="f-<lsn>-<index>">`), and
    the alert page's episode timeline uses those ids. Handed to htmx's
    swap, `hx-swap="none"` stops the main swap but not the out-of-band
    ones: a real browser deleted a fact row of an open alert's page. So the
    page hands no message of the stream to htmx's swap, whatever the kind
    (the board's sections, a prepend, a trim, a reset, a reader's, an overdue one), and
    everything but the indicator reads as it did."""
    body = body_of(_open_page(board))
    own = _group(board)
    steps = [["query", "main *"]]
    for kind, fragments in _deltas().items():
        steps.append(["sse", "delta", fragments + _delta_of("hot", own), f"20-{len(steps)}"])
        assert kind
    steps += [
        ["sse", "reset", '<section id="checks" hx-swap-oob="true"></section>', "21-0"],
        ["sse", "reader", '<span id="reader">caught up</span>', "21-1"],
        ["sse", "overdue", '<div id="problems" hx-swap-oob="true"></div>', "21-1"],
        ["swaps"],
        ["query", "main *"],
        ["query", "#newer-facts"],
    ]
    [answers] = run_page({"body": body, "steps": steps})
    before, swaps, after, indicator = answers
    assert swaps == [], swaps
    assert _indicator(indicator)
    assert [(e["attrs"], e["text"]) for e in after] == [(e["attrs"], e["text"]) for e in before]


def test_showing_the_indicator_changes_nothing_else_on_the_page(board: Board) -> None:  # noqa: F811
    """No card, chart or section is swapped live: everything but the
    indicator reads as it did, as of the header's LSN."""
    body = body_of(_open_page(board))
    steps = [
        ["query", "main *"],
        ["sse", "delta", _delta_of("hot", _group(board)), "12-0"],
        ["query", "main *"],
        ["query", "#newer-facts"],
    ]
    [answers] = run_page({"body": body, "steps": steps})
    before, after, indicator = answers
    assert _indicator(indicator)
    assert [(e["attrs"], e["text"]) for e in after] == [(e["attrs"], e["text"]) for e in before]


def test_the_status_page_takes_a_named_delta_without_an_indicator(tmp_path: Path) -> None:
    """The status page has no #newer-facts: a delta naming a check changes
    nothing the script looks for there, and raises nothing. Its swappers
    still hand the delta to htmx: the board is patched by it."""
    before, _, _ = a_delta(tmp_path)
    steps = [["sse", "delta", _delta_of("hot"), "10-0"], ["query", "#newer-facts"], ["swaps"]]
    [answers] = run_page({"body": body_of(before), "steps": steps})
    indicator, swaps = answers
    assert indicator == []
    assert [s["attrs"].get("id") for s in swaps] == ["stream"], swaps
