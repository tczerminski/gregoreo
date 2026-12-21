"""The alert page's script, `static/chart.js`, under node (tests/js/chart_harness.js),
against the alert page the server renders for the board (tests/board_store.py).

Opt-in (`-m js`, like tests/test_shard_js.py): skipped where `node` is absent.

    uv run pytest -m js --no-cov

Two jobs of the script, each held to what the server wrote:

- **The hover readout** shows the value and the time of the plotted point
  nearest the pointer, or the one the keyboard moved to, in its label
  (`[data-readout-label]`), and a crosshair at its x. It reads them from
  the SVG's `data-t` and `data-v` (one per vertex of each series line, in
  the order of its `points`); it computes nothing. Where the label and its
  dot are drawn is a browser's to lay out (tests/test_page_boxes.py,
  `-m js`); here only what it says, and when.
  The differential: the values the server wrote are replaced, for one
  scenario, by tokens no y coordinate could give (`<i>7</i>`), and the
  readout must show those tokens, as text.
- **The marble replay** reveals a diagram step by step (`data-step`), the
  count, phase and notify rows in step with the values, from a click on its
  "▶ replay" button; nothing plays on load, and under reduced motion a
  click shows the whole diagram at once.
"""

import json
import math
import re
import shutil
import subprocess
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from tests.board_tools import Node, as_json, charts, plotted, series_lines, tree, view_box
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "gregoreo" / "query" / "adapters" / "http" / "static" / "chart.js"
HARNESS = ROOT / "tests" / "js" / "chart_harness.js"
LABEL = "[data-readout-label]"
"""The readout's label, beside its dot: the point's series, value and time."""
SCALE = 2
"""The chart is shown at twice its own width: a pointer's clientX is twice the
viewBox x it points at."""


def run(*scenarios: dict[str, Any]) -> list[list[Any]]:
    assert SCRIPT.is_file(), "no static/chart.js"
    done = subprocess.run(
        ["node", str(HARNESS)],
        input=json.dumps({"script": str(SCRIPT), "scenarios": list(scenarios)}),
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    results: list[list[Any]] = json.loads(done.stdout)
    return results


@pytest.fixture(scope="module")
def page(board: Board) -> Node:  # noqa: F811
    """The alert page of slow on host a, its first episode: closed, so it has
    two marble diagrams (its opening and its resolving)."""
    found = [
        a
        for a in board.alerts
        if a["check"] == "slow"
        and a["evidence"]["group"].get("host") == "a"
        and a["evidence"]["closed"] is not None
    ]
    assert found, "no closed episode of slow on a"
    return tree(found[0]["html"])


def body_of(page: Node) -> list[dict[str, Any]]:
    [body] = page.tagged("body")
    return [as_json(child) for child in body.children if not isinstance(child, str)]


def scenario(
    page: Node,
    steps: Sequence[object],
    *,
    width: float,
    reduced: bool = False,
    body: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "body": body_of(page) if body is None else body,
        "rect": {"width": width * SCALE, "height": 440},
        "reduced": reduced,
        "steps": steps,
    }


def clock_text(t: int) -> str:
    return time.strftime("%H:%M:%S", time.gmtime(t / 1000))


def points_of(svg: Node) -> list[tuple[float, float, int, str]]:
    """Every plotted point of a chart, by time."""
    return sorted((p for line in series_lines(svg) for p in plotted(line)), key=lambda p: p[2])


def readouts(answer: list[dict[str, Any]]) -> list[str]:
    return [found["text"] for found in answer]


def hidden_now(label: list[dict[str, Any]], active: list[dict[str, Any]]) -> bool:
    """The readout shows nothing: its label is empty, or the chart is not
    active (shard.css hides an inactive chart's readout)."""
    return all(t.strip() == "" for t in readouts(label)) or active == []


# The hover readout.


def test_nothing_shows_and_nothing_runs_on_load(page: Node) -> None:
    [answers] = run(
        scenario(
            page,
            [["query", LABEL], ["query", "[data-hidden]"], ["pending"]],
            width=view_box(charts(page)[0])[2],
        )
    )
    texts, hidden, pending = answers
    assert all(t.strip() == "" for t in readouts(texts)), texts
    assert hidden == []
    assert pending == 0


def test_the_pointer_shows_the_nearest_points_value_and_time_and_a_crosshair(page: Node) -> None:
    """The point nearest the pointer, on the screen: a pointer on a vertex
    shows that vertex, though decimation keeps up to four points in one
    pixel column (the nearest by x alone showed the column's earliest)."""
    for index, svg in enumerate(charts(page)):
        width = view_box(svg)[2]
        points = points_of(svg)
        assert len(points) >= 3
        for aim_x, aim_y, _, _ in (points[0], points[len(points) // 2], points[-1]):
            pointer = aim_x + 0.2
            x, _, t, v = min(
                points, key=lambda p: (math.hypot((p[0] - pointer) * SCALE, p[1] - aim_y), p[2])
            )
            [answers] = run(
                scenario(
                    page,
                    [
                        ["pointer", ["svg.chart", index], pointer * SCALE, aim_y],
                        ["query", LABEL, ["svg.chart", index]],
                        ["query", "[data-crosshair]", ["svg.chart", index]],
                    ],
                    width=width,
                )
            )
            texts, crosshairs = answers
            shown = " ".join(readouts(texts))
            assert v in shown, (shown, v, t)
            assert clock_text(t) in shown, (shown, v, t)
            assert "data" in shown, (shown, v, t)
            assert crosshairs, "no crosshair"
            for line in crosshairs:
                assert abs(float(line["attrs"]["x1"]) - x) < 0.05
                assert abs(float(line["attrs"]["x2"]) - x) < 0.05


def test_the_keyboard_moves_the_readout_point_by_point(page: Node) -> None:
    svg = charts(page)[0]
    points = points_of(svg)
    target = ["svg.chart", 0]
    query = ["query", LABEL, target]
    [answers] = run(
        scenario(
            page,
            [
                ["focus", target],
                ["key", target, "End"],
                query,
                ["key", target, "ArrowLeft"],
                query,
                ["key", target, "Home"],
                query,
                ["key", target, "ArrowLeft"],
                query,
                ["key", target, "ArrowRight"],
                query,
                ["blur", target],
                query,
                ["query", "svg.chart[data-active]"],
            ],
            width=view_box(svg)[2],
        )
    )
    *said, active = answers
    last, before_last, first, still_first, second, gone = (" ".join(readouts(a)) for a in said)
    for shown, (_, _, t, v) in (
        (last, points[-1]),
        (before_last, points[-2]),
        (first, points[0]),
        (still_first, points[0]),
        (second, points[1]),
    ):
        assert v in shown, (shown, v)
        assert clock_text(t) in shown, (shown, v)
    assert hidden_now(said[-1], active), gone


def test_the_readout_leaves_with_the_pointer(page: Node) -> None:
    svg = charts(page)[0]
    x = points_of(svg)[0][0]
    target = ["svg.chart", 0]
    [answers] = run(
        scenario(
            page,
            [
                ["pointer", target, x * SCALE],
                ["leave", target],
                ["query", LABEL, target],
                ["query", "svg.chart[data-active]"],
            ],
            width=view_box(svg)[2],
        )
    )
    assert hidden_now(*answers), answers


def test_the_readout_shows_the_servers_values_as_text_never_its_own(page: Node) -> None:
    """Each value token replaced by one no y coordinate gives, markup included:
    the readout shows the token, as text."""
    body = body_of(page)

    def swap(node: Mapping[str, Any]) -> None:
        if "attrs" not in node:
            return
        if "data-v" in node["attrs"]:
            count = len(node["attrs"]["data-v"].split())
            node["attrs"]["data-v"] = " ".join(f"<i>{i}</i>" for i in range(count))
        for child in node.get("children", ()):
            swap(child)

    for node in body:
        swap(node)
    svg = charts(page)[0]
    points = points_of(svg)
    # The token of the point at index 2 of its own line.
    line = series_lines(svg)[0]
    x, y, _, _ = plotted(line)[2]
    [answers] = run(
        scenario(
            page,
            [
                ["pointer", ["svg.chart", 0], x * SCALE, y],
                ["query", LABEL, ["svg.chart", 0]],
            ],
            width=view_box(svg)[2],
            body=body,
        )
    )
    shown = " ".join(readouts(answers[0]))
    assert "<i>2</i>" in shown, shown
    assert len(points) > 2


# The marble replay.


def diagrams(page: Node) -> list[Any]:
    """The page's wide marble diagrams: its opening's and its resolving's (a
    phone's layout of each, `data-phone`, aside)."""
    found = [
        n for n in page.tagged("svg") if "marbles" in n.classes() and "data-phone" not in n.attrs
    ]
    assert len(found) == 2, f"{len(found)} marble diagrams, not 2"
    return found


def steps_of(answer: list[dict[str, Any]]) -> tuple[set[int], set[int]]:
    shown = {int(a["attrs"]["data-step"]) for a in answer if not a["hidden"]}
    hidden = {int(a["attrs"]["data-step"]) for a in answer if a["hidden"]}
    return shown, hidden


def test_a_replay_reveals_one_step_at_a_time_and_ends_whole(page: Node) -> None:
    for diagram in diagrams(page):
        ident = diagram.attrs["id"]
        count = len({n.attrs["data-step"] for n in diagram.having("data-step")})
        button = [f'button[aria-controls="{ident}"]', 0]
        query = ["query", "[data-step]", [f"svg#{ident}", 0]]
        steps = [["click", button], query]
        for _ in range(count - 1):
            steps += [["advance"], query]
        steps += [["advance"], ["pending"], query, ["query", "[data-hidden]"]]
        [answers] = run(scenario(page, steps, width=800))
        # The queries' answers: after the click, then after each advance.
        progress = [steps_of(a) for a in answers[0 : 2 * count - 1 : 2]]
        for k, (shown, hidden) in enumerate(progress):
            assert shown == set(range(k + 1)), (k, shown)
            assert hidden == set(range(k + 1, count)), (k, hidden)
        pending, final, anywhere = answers[-3], answers[-2], answers[-1]
        assert pending == 0, "a timer runs on a settled screen"
        assert steps_of(final) == (set(range(count)), set())
        assert anywhere == []


def test_a_replay_shows_the_count_phase_and_notify_of_a_step_with_its_value(page: Node) -> None:
    diagram = diagrams(page)[0]
    ident = diagram.attrs["id"]
    [answers] = run(
        scenario(
            page,
            [
                ["click", [f'button[aria-controls="{ident}"]', 0]],
                ["advance"],
                ["query", "[data-step]", [f"svg#{ident}", 0]],
            ],
            width=800,
        )
    )
    # Every element of step 1 (the value's column and its rows' marbles) shows
    # together; none of step 2 does.
    _, found = answers
    by_step: dict[int, set[bool]] = {}
    for element in found:
        by_step.setdefault(int(element["attrs"]["data-step"]), set()).add(element["hidden"])
    assert by_step[1] == {False}
    assert all(hidden == {True} for step, hidden in by_step.items() if step > 1)


def test_under_reduced_motion_a_replay_shows_everything_at_once(page: Node) -> None:
    diagram = diagrams(page)[0]
    ident = diagram.attrs["id"]
    [answers] = run(
        scenario(
            page,
            [
                ["click", [f'button[aria-controls="{ident}"]', 0]],
                ["query", "[data-hidden]"],
                ["pending"],
            ],
            width=800,
            reduced=True,
        )
    )
    assert answers == [[], 0]


def test_a_second_click_starts_the_replay_again(page: Node) -> None:
    diagram = diagrams(page)[0]
    ident = diagram.attrs["id"]
    button = [f'button[aria-controls="{ident}"]', 0]
    query = ["query", "[data-step]", [f"svg#{ident}", 0]]
    [answers] = run(
        scenario(
            page, [["click", button], ["advance"], ["advance"], ["click", button], query], width=800
        )
    )
    shown, _ = steps_of(answers[-1])
    assert shown == {0}


def test_one_diagrams_replay_leaves_the_other_whole(page: Node) -> None:
    first, second = diagrams(page)[:2]
    [answers] = run(
        scenario(
            page,
            [
                ["click", [f'button[aria-controls="{first.attrs["id"]}"]', 0]],
                ["query", "[data-step]", [f"svg#{second.attrs['id']}", 0]],
            ],
            width=800,
        )
    )
    _, hidden = steps_of(answers[0])
    assert hidden == set()


# The readout by keyboard alone, and on a chart with nothing plotted.


def test_focus_alone_shows_a_point_and_escape_hides_it(page: Node) -> None:
    """Tab to the chart: a point is shown at once (a reader who can't point
    sees that the chart answers keys); Escape hides it, as leaving does."""
    svg = charts(page)[0]
    points = points_of(svg)
    target = ["svg.chart", 0]
    query = ["query", LABEL, target]
    [answers] = run(
        scenario(
            page,
            [
                ["focus", target],
                query,
                ["key", target, "End"],
                ["key", target, "Escape"],
                query,
                ["query", "svg.chart[data-active]"],
            ],
            width=view_box(svg)[2],
        )
    )
    *said, active = answers
    shown, gone = (" ".join(readouts(a)) for a in said)
    assert any(v in shown and clock_text(t) in shown for _, _, t, v in points), shown
    assert "data" in shown
    assert hidden_now(said[-1], active), gone


def test_focus_shows_the_newest_point(page: Node) -> None:
    """Focus alone shows the newest point: where a reader looks first, and
    where the keys move back from."""
    svg = charts(page)[0]
    points = points_of(svg)
    assert clock_text(points[0][2]) != clock_text(points[-1][2])
    target = ["svg.chart", 0]
    [[answer]] = run(
        scenario(page, [["focus", target], ["query", LABEL, target]], width=view_box(svg)[2])
    )
    shown = " ".join(readouts(answer))
    assert clock_text(points[-1][2]) in shown, (shown, points[-1])


def test_a_chart_with_no_plotted_point_takes_every_input_and_shows_nothing(page: Node) -> None:
    """A chart whose window holds no finite sample draws no series line: the
    pointer, focus and keys find no point, and the readout stays empty (the
    script read `points[0]` of an empty list)."""
    body = body_of(page)

    def strip_lines(node: dict[str, Any]) -> None:
        children = node.get("children", ())
        node["children"] = [
            child
            for child in children
            if not (
                child.get("tag") == "polyline"
                and "series" in child.get("attrs", {}).get("class", "").split()
            )
        ]
        for child in node["children"]:
            strip_lines(child)

    for node in body:
        strip_lines(node)
    width = view_box(charts(page)[0])[2]
    target = ["svg.chart", 0]
    [answers] = run(
        scenario(
            page,
            [
                ["pointer", target, 100],
                ["focus", target],
                ["key", target, "End"],
                ["key", target, "ArrowLeft"],
                ["key", target, "Home"],
                ["key", target, "ArrowRight"],
                ["query", LABEL, target],
                ["blur", target],
            ],
            width=width,
            body=body,
        )
    )
    assert " ".join(readouts(answers[0])).strip() == ""


def test_a_second_click_mid_replay_leaves_one_timer(page: Node) -> None:
    """The replay's next step is one timer; a click while it runs restarts it,
    and the old one is cancelled, not left to step the diagram twice."""
    diagram = diagrams(page)[0]
    button = [f'button[aria-controls="{diagram.attrs["id"]}"]', 0]
    [answers] = run(
        scenario(
            page,
            [["click", button], ["advance"], ["click", button], ["pending"]],
            width=800,
        )
    )
    assert answers[-1] == 1, answers


def test_a_window_ending_at_midnight_is_one_day_and_says_no_day(page: Node) -> None:
    """The window is `[start, end)`: one that ends exactly at midnight holds
    no moment of the next day, so the label says no day. Its last moment
    is `end - 1`; read as `end`, a whole day's window looked like two."""
    body = body_of(page)
    svg = charts(page)[0]
    last = points_of(svg)[-1][2]
    day = 86_400_000
    end = (last // day + 1) * day  # the midnight after the last point, UTC
    start = end - day  # the midnight before it: one whole day

    def window(node: Mapping[str, Any]) -> None:
        if node.get("tag") == "svg" and "chart" in node.get("attrs", {}).get("class", "").split():
            node["attrs"]["data-start"], node["attrs"]["data-end"] = str(start), str(end)
        for child in node.get("children", ()):
            if isinstance(child, dict):
                window(child)

    for node in body:
        window(node)
    target = ["svg.chart", 0]
    [[answer]] = run(
        scenario(
            page,
            [["focus", target], ["query", LABEL, target]],
            width=view_box(svg)[2],
            body=body,
        )
    )
    shown = " ".join(readouts(answer))
    assert clock_text(last) in shown, shown
    assert not re.search(r"\d{4}-\d\d-\d\d", shown), shown
