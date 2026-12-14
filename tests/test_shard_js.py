"""The shard page's script, `static/shard.js`, under node (tests/js/shard_harness.js).

Opt-in (`-m js`, like `containers`): it needs node, which the gate's Python
environment doesn't have; skipped where `node` is absent. Run it with

    uv run pytest -m js --no-cov

Two things are held here, and nowhere else in the suite:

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

import json
import random
import shutil
import subprocess
from pathlib import Path

import pytest

from gregoreo.application.fragments import timeline_page
from tests.page_tools import arrive_older

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "gregoreo" / "infrastructure" / "static" / "shard.js"
HARNESS = ROOT / "tests" / "js" / "shard_harness.js"


def run(*scenarios: list) -> list[list]:
    done = subprocess.run(
        ["node", str(HARNESS)],
        input=json.dumps({"script": str(SCRIPT), "scenarios": list(scenarios)}),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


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
    rendered = timeline_page({"facts": [], "next": next_before}, carried)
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


def test_the_stale_rule_is_arrive_olders():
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
    assert sum(expected) >= 50 and len(expected) - sum(expected) >= 50
    assert any(e and b is None for e, (b, *_) in zip(expected, cases, strict=True))
    assert any(
        e and c is not None and b is not None for e, (b, c, *_) in zip(expected, cases, strict=True)
    )


def test_a_current_answer_for_a_button_rendered_again_goes_to_the_one_shown():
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


def test_a_stale_answer_for_a_button_gone_is_dropped_not_retargeted():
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


def test_a_request_of_another_target_adds_nothing():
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
def test_a_request_that_fails_leaves_no_listener_behind(outcome):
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


def test_a_request_that_succeeds_leaves_no_listener_behind():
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


def test_many_failed_clicks_leave_nothing_and_the_next_answer_is_swapped():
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


def test_one_requests_end_leaves_another_targets_listener_in_place():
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


def test_the_stream_url_follows_the_last_message():
    [result] = run([["sse", "40-1"], ["sse", ""], ["sse", "41-0&x=1"]])
    assert result == ["/events?after=40-1", "/events?after=40-1", "/events?after=41-0%26x%3D1"]
