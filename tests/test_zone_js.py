"""The pages' time zone script, `static/zone.js`, under node
(tests/js/chart_harness.js), with node's zone fixed by `TZ`.

Opt-in (`-m js`): it needs node. Run it with

    uv run pytest -m js --no-cov

The server's side (UTC, labelled, the toggle's markup, `data-said`, the
axis' zone under the chart) is tests/test_time_zones.py's. Held here:

- **The choice.** localStorage `gregoreo.zone`: `utc` shows UTC; anything
  else (nothing kept, `local`, a value from another version or a hand's
  edit, or storage refused, where reading it throws) shows local time. The
  toggle is shown (`hidden` off), its chosen button `aria-pressed="true"`,
  the other `"false"`.
- **A moment, in the chosen zone.** Each `<time>` whose `datetime` ends in
  `Z` shows `HH:MM:SS <zone> <clock>`: its time of day in the chosen zone,
  that zone's label at that moment (`UTC`, or the local offset,
  `UTC+01:00`, `UTC+02:00` in summer, `UTC-03:30`), and its clock's word,
  its icon kept. Its tooltip says it in the other zone, whole, then what
  the server's said after its time: `2024-12-12 10:40:00 UTC · data clock:
  …`. Its `datetime` stays. An age (`PT…S`) is left as the server wrote it.
- **The toggle switches everything, and is kept.** A click on the other
  button shows every time on the page in that zone and keeps the choice
  (`utc` or `local`); the next load reads it. A click on the pressed one
  changes nothing. With storage refused the toggle still switches.
- **What the stream adds follows the choice.** Content htmx puts in (an
  out-of-band section, new timeline rows; htmx fires `htmx:load` on each)
  shows the zone chosen, before and after a switch.
- **The axis, in the chosen zone.** Each tick's label says its `data-said`
  by the axis rule in that zone (the date where that zone's day changes:
  23:30 UTC is the next day in Warsaw); its tooltip lists its times in the
  other zone; the zone under the chart says the chosen zone's label at the
  chart's start. In UTC the labels are the server's, character for
  character.
- **The readout says the chosen zone.** The chart's hover readout
  (static/chart.js) says `<value> · HH:MM:SS <zone> data`, in the zone
  chosen, whichever script runs first; chart.js alone says UTC.

The expected values come from tests/test_time_zones.py's rule and Python's
zoneinfo, never from the script: an oracle apart from the browser's own
Intl. That the two agree on the zones used is checked first, so a failure
below is the script's.
"""

import copy
import json
import os
import shutil
import subprocess
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from gregoreo.facts.domain import DeliveryFailed
from gregoreo.facts.domain.audit import AuditEntry, DeliveryFailedEntry
from gregoreo.query.application.alert_page import CHART_HEIGHT, CHART_WIDTH
from gregoreo.query.application.chart import ChartAnswer
from gregoreo.query.application.fragments import delta_fragments
from gregoreo.query.application.page_parts import time_html
from gregoreo.query.application.svg import chart_svg
from tests.audit_entries import (
    DOWN,
    V1,
    WEB,
    firing,
    leader,
    running,
)
from tests.board_tools import Node, as_json, charts, plotted, series_lines, tree, view_box
from tests.test_chart_axis import MIDNIGHT, over_midnight  # noqa: F401  (its fixture)
from tests.test_fragments import folded, page_of
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)
from tests.test_time_zones import axis_labels, toggle_of, wall, whole, zone_label

pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
]

ROOT = Path(__file__).resolve().parent.parent
STATIC = ROOT / "gregoreo" / "query" / "adapters" / "http" / "static"
ZONE = STATIC / "zone.js"
CHART = STATIC / "chart.js"
HARNESS = ROOT / "tests" / "js" / "chart_harness.js"
KEY = "gregoreo.zone"
SCALE = 2
"""A chart is shown at twice its own width in the readout's scenarios."""

ZONES = ("Europe/Warsaw", "Asia/Kolkata", "America/St_Johns")
"""East of UTC by an hour (and two in summer), by five and a half, and west
by three and a half (two and a half in summer): a whole, a half-hour and a
negative offset."""


def run(tz: str, *scenarios: dict[str, Any], scripts: Sequence[Path] = (ZONE,)) -> list[list[Any]]:
    for script in scripts:
        assert script.is_file(), f"no {script.name}"
    done = subprocess.run(
        ["node", str(HARNESS)],
        input=json.dumps({"script": [str(s) for s in scripts], "scenarios": list(scenarios)}),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
        env={**os.environ, "TZ": tz},
    )
    assert done.returncode == 0, done.stderr
    ran: list[list[Any]] = json.loads(done.stdout)
    return ran


def body_of(page: Node) -> list[dict[str, Any]]:
    [body] = page.tagged("body")
    return [as_json(child) for child in body.children if not isinstance(child, str)]


def scenario(
    body: list[dict[str, Any]],
    steps: list[Any],
    storage: dict[str, Any] | None = None,
    width: float = 800,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "body": body,
        "rect": {"width": width * SCALE, "height": 440},
        "steps": steps,
    }
    out["storage"] = {} if storage is None else storage
    return out


def offset_in(tz: str) -> Callable[[int], int]:
    """A moment's offset from UTC in `tz`, minutes (zoneinfo's)."""
    zone = ZoneInfo(tz)

    def offset(ms: int) -> int:
        delta = datetime.fromtimestamp(ms // 1000, UTC).astimezone(zone).utcoffset()
        assert delta is not None  # an aware time
        return int(delta.total_seconds() // 60)

    return offset


def words(text: str) -> str:
    return " ".join(text.split())


def chosen(tz: str, choice: str) -> tuple[Callable[[int], int | None], Callable[[int], int | None]]:
    """A moment's offset in the zone chosen (None: UTC), and in the other."""
    local = offset_in(tz)
    if choice == "utc":
        return (lambda _: None), local
    return local, (lambda _: None)


def assert_moments_in(
    answer: list[dict[str, Any]], server: list[Node], tz: str, choice: str, what: object
) -> None:
    """Each `<time>` of `answer` as the script left it, against the server's
    own (`server`, the same elements in order): a moment in the chosen zone
    with the other in its tooltip, an age untouched."""
    assert len(answer) == len(server), (what, len(answer), len(server))
    shown, other = chosen(tz, choice)
    for got, sent in zip(answer, server, strict=True):
        when = sent.attrs["datetime"]
        assert got["attrs"]["datetime"] == when, (what, got["attrs"])
        if not when.endswith("Z"):
            assert got["attrs"]["title"] == sent.attrs["title"], (what, got["attrs"])
            assert words(got["text"]) == words(sent.text()), (what, got["text"])
            continue
        ms = int(datetime.fromisoformat(when).timestamp() * 1000)
        clock = sent.attrs["data-clock"]
        at = f"{wall(ms, shown(ms)):%H:%M:%S}"
        assert words(got["text"]) == f"{at} {zone_label(shown(ms))} {clock}", (what, got["text"])
        meaning = sent.attrs["title"].split(" · ", 1)[1]
        assert got["attrs"]["title"] == f"{whole(ms, other(ms))} · {meaning}", (
            what,
            got["attrs"]["title"],
        )


def times_of(page: Node) -> list[Node]:
    return page.tagged("time")


def toggle_steps() -> list[Any]:
    return [
        ["query", 'button[value="local"]'],
        ["query", 'button[value="utc"]'],
        ["query", '[role="group"]'],
    ]


def assert_pressed(
    page: Node, answer: list[list[dict[str, Any]]], choice: str, what: object
) -> None:
    """The toggle shown (its group's `hidden` taken off) and its chosen button
    pressed, the other not."""
    local, utc, groups = answer
    toggle = toggle_of(page, what)
    index = [n for n in page.having("role") if n.attrs["role"] == "group"].index(toggle)
    assert "hidden" not in groups[index]["attrs"], (what, "the toggle stays hidden")
    assert [b["attrs"].get("aria-pressed") for b in local] == [str(choice == "local").lower()]
    assert [b["attrs"].get("aria-pressed") for b in utc] == [str(choice == "utc").lower()]


def bare_page(board: Board, inner: str) -> Node:  # noqa: F811
    """A page of `inner` HTML under the board's own zone toggle."""
    from tests.test_shard_js import json_html

    toggle = json_html(as_json(toggle_of(tree(board.status_html), "status")))
    return tree(f"<body><header>{toggle}</header><main>{inner}</main></body>")


def _sample_pages(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    name, (_, check_html) = next(iter(board.checks.items()))
    return [
        ("status", tree(board.status_html)),
        (f"check {name}", tree(check_html)),
        ("alert", tree(board.alerts[0]["html"])),
    ]


# The oracle and the platform.


def test_zoneinfo_and_nodes_intl_agree_on_the_zones_offsets() -> None:
    moments = [
        1_734_000_000_000,
        1_734_046_200_000,
        1_719_835_200_000,
        1_734_051_600_000,
    ]
    for tz in ZONES:
        code = (
            "const ms = JSON.parse(process.argv[1]);"
            "console.log(JSON.stringify(ms.map((t) => -new Date(t).getTimezoneOffset())));"
        )
        done = subprocess.run(
            ["node", "-e", code, json.dumps(moments)],
            capture_output=True,
            text=True,
            check=True,
            env={**os.environ, "TZ": tz},
        )
        assert json.loads(done.stdout) == [offset_in(tz)(t) for t in moments], tz


# The choice.


def test_with_nothing_kept_every_moment_is_local_and_labelled_its_tooltip_utc(board: Board) -> None:  # noqa: F811
    for tz in ZONES:
        pages = _sample_pages(board)
        answers = run(
            tz,
            *(scenario(body_of(p), [["query", "time"], *toggle_steps()]) for _, p in pages),
        )
        for (what, page), (times, *toggle) in zip(pages, answers, strict=True):
            assert_moments_in(times, times_of(page), tz, "local", (tz, what))
            assert_pressed(page, toggle, "local", (tz, what))


def test_a_kept_utc_shows_utc_and_the_local_time_in_each_tooltip(board: Board) -> None:  # noqa: F811
    for tz in ZONES:
        pages = _sample_pages(board)
        answers = run(
            tz,
            *(
                scenario(body_of(p), [["query", "time"], *toggle_steps()], {KEY: "utc"})
                for _, p in pages
            ),
        )
        for (what, page), (times, *toggle) in zip(pages, answers, strict=True):
            assert_moments_in(times, times_of(page), tz, "utc", (tz, what))
            assert_pressed(page, toggle, "utc", (tz, what))


UNKNOWN = ["", "UTC", "Utc", "local ", " utc", '"utc"', "utc\n", "null", "1", "local", "x" * 300]
"""Values that are not `utc`: a casing, padding or quoting of it, another
version's or a hand's, and `local` itself."""


def test_an_unknown_kept_value_falls_back_to_local(board: Board) -> None:  # noqa: F811
    page = tree(board.status_html)
    tz = ZONES[0]
    answers = run(
        tz,
        *(
            scenario(body_of(page), [["query", "time"], *toggle_steps(), ["storage"]], {KEY: v})
            for v in UNKNOWN
        ),
    )
    for value, (times, *toggle, kept) in zip(UNKNOWN, answers, strict=True):
        assert_moments_in(times, times_of(page), tz, "local", value)
        assert_pressed(page, toggle, "local", value)
        assert kept == {KEY: value}, (value, kept)


def test_with_storage_refused_times_are_local_and_the_toggle_still_switches(board: Board) -> None:  # noqa: F811
    page = tree(board.status_html)
    tz = ZONES[0]
    steps = [["query", "time"], ["click", ['button[value="utc"]', 0]], ["query", "time"]]
    [[before, after]] = run(tz, {**scenario(body_of(page), steps), "storage": None})
    assert_moments_in(before, times_of(page), tz, "local", "refused")
    assert_moments_in(after, times_of(page), tz, "utc", "refused, switched")


# The toggle.


def test_the_toggle_switches_every_time_and_keeps_the_choice(board: Board) -> None:  # noqa: F811
    for what, page in _sample_pages(board):
        tz = ZONES[1]
        steps = [
            ["click", ['button[value="utc"]', 0]],
            ["query", "time"],
            *toggle_steps(),
            ["storage"],
            ["click", ['button[value="utc"]', 0]],
            ["query", "time"],
            ["storage"],
            ["click", ['button[value="local"]', 0]],
            ["query", "time"],
            *toggle_steps(),
            ["storage"],
        ]
        [answers] = run(tz, scenario(body_of(page), steps))
        utc_times, l1, u1, g1, kept, again, kept_again, back, l2, u2, g2, kept_back = answers
        assert_moments_in(utc_times, times_of(page), tz, "utc", what)
        assert_pressed(page, [l1, u1, g1], "utc", what)
        assert kept == {KEY: "utc"}, (what, kept)
        assert again == utc_times, (what, "the pressed one switched")
        assert kept_again == kept, (what, "the pressed one switched")
        assert_moments_in(back, times_of(page), tz, "local", what)
        assert_pressed(page, [l2, u2, g2], "local", what)
        assert kept_back == {KEY: "local"}, (what, kept_back)


def test_a_choice_kept_is_read_on_the_next_load(board: Board) -> None:  # noqa: F811
    page = tree(board.status_html)
    tz = ZONES[2]
    [[kept]] = run(
        tz, scenario(body_of(page), [["click", ['button[value="utc"]', 0]], ["storage"]])
    )
    [[times]] = run(tz, scenario(body_of(page), [["query", "time"]], kept))
    assert_moments_in(times, times_of(page), tz, "utc", "reloaded")


# What the stream adds.


def _stream() -> tuple[Node, list[Node], list[Node]]:
    """A status page, then a delta's out-of-band sections (each without its
    `hx-swap-oob`, as htmx swaps it) and the new timeline rows it prepends,
    and the elements every swapped part holds."""
    before: list[AuditEntry] = [running(1), leader(2)]
    page = tree(page_of(folded(*before)[0]))
    failing = DeliveryFailedEntry(4, DeliveryFailed("cpu", V1, WEB, 3, DOWN, 30))
    view, rows = folded(*before, firing(3), failing)
    fragments = tree(delta_fragments(view, rows))
    sections: list[Node] = []
    prepended: list[Node] = []
    for node in fragments.children:
        if not isinstance(node, Node):
            continue
        swap = node.attrs.get("hx-swap-oob")
        if swap == "true":
            attrs = {k: v for k, v in node.attrs.items() if k != "hx-swap-oob"}
            sections.append(Node(node.tag, attrs, node.children))
        elif swap == "afterbegin:#timeline-rows":
            prepended += [c for c in node.children if isinstance(c, Node)]
    return page, sections, prepended


def _swapped(steps_before: list[Any], sections: list[Node], rows: list[Node]) -> list[Any]:
    steps = list(steps_before)
    steps += [["oob", as_json(s)] for s in sections]
    steps += [["prepend", ["#timeline-rows", 0], as_json(r)] for r in reversed(rows)]
    return [*steps, ["query", "time"]]


def _after(page: Node, sections: list[Node], rows: list[Node]) -> list[Node]:
    """The page's `<time>`s once the sections replaced their namesakes and the
    rows were prepended, in document order."""
    out = copy.deepcopy(page)
    for section in sections:
        old = out.by_id(section.attrs["id"])
        siblings = old.up().children
        siblings[siblings.index(old)] = section
    out.by_id("timeline-rows").children[:0] = rows
    return out.tagged("time")


def test_times_the_stream_adds_show_the_zone_chosen_before_and_after_a_switch() -> None:
    page, sections, rows = _stream()
    added = [t for n in [*sections, *rows] for t in n.tagged("time")]
    assert sum(t.attrs["datetime"].endswith("Z") for t in added) >= 2, "the delta adds no moment"
    assert rows, "the delta prepends no row"
    expected = _after(page, sections, rows)
    tz = ZONES[0]
    local = _swapped([], sections, rows)
    switched = _swapped([["click", ['button[value="utc"]', 0]]], sections, rows)
    [[*_, shown_local], [*_, shown_utc]] = run(
        tz, scenario(body_of(page), local), scenario(body_of(page), switched)
    )
    assert_moments_in(shown_local, expected, tz, "local", "streamed")
    assert_moments_in(shown_utc, expected, tz, "utc", "streamed after a switch")


# A day that is not UTC's.

ACROSS = [
    (1_734_046_200_000, "wall"),
    (1_734_051_600_000, "data"),
    (1_719_835_200_000, "data"),
    (1_734_000_000_000, "data"),
]
"""2024-12-12T23:30:00Z (the 13th in Warsaw and Kolkata), 2024-12-13T01:00:00Z
(the 12th in St John's), 2024-07-01T12:00:00Z (summer time) and
2024-12-12T10:40:00Z."""


def test_a_moment_on_another_day_in_the_zone_says_that_days_date(board: Board) -> None:  # noqa: F811
    page = bare_page(board, "".join(time_html(t, c) for t, c in ACROSS))
    for tz in ZONES:
        steps = [["query", "time"], ["click", ['button[value="utc"]', 0]], ["query", "time"]]
        [[local, utc]] = run(tz, scenario(body_of(page), steps))
        assert_moments_in(local, page.tagged("time"), tz, "local", tz)
        assert_moments_in(utc, page.tagged("time"), tz, "utc", tz)
    warsaw = offset_in("Europe/Warsaw")
    assert whole(ACROSS[0][0], warsaw(ACROSS[0][0])) == "2024-12-13 00:30:00 UTC+01:00"
    assert whole(ACROSS[2][0], warsaw(ACROSS[2][0])) == "2024-07-01 14:00:00 UTC+02:00"
    johns = offset_in("America/St_Johns")
    assert whole(ACROSS[1][0], johns(ACROSS[1][0])) == "2024-12-12 21:30:00 UTC-03:30"


# The axis.


def _ticks_steps(svgs: list[Node]) -> list[Any]:
    steps = []
    for i in range(len(svgs)):
        steps += [
            ["query", "g.x-tick", ["svg.chart", i]],
            ["query", "g.x-tick text", ["svg.chart", i]],
            ["query", "g.x-tick title", ["svg.chart", i]],
        ]
    return [*steps, ["query", "[data-zone-at]"]]


def assert_axes_in(answer: list[Any], svgs: list[Node], tz: str, choice: str, what: object) -> None:
    shown, other = chosen(tz, choice)
    *per_svg, zones = answer
    for i, svg in enumerate(svgs):
        ticks, texts, titles = per_svg[3 * i : 3 * i + 3]
        said = [int(t["attrs"]["data-said"]) for t in ticks]
        assert said == [int(t.attrs["data-said"]) for t in svg.all(_is_tick)], (what, said)
        labels = [words(t["text"]) for t in texts]
        assert labels == axis_labels(said, shown), (what, i, labels)
        if choice == "utc":
            server = [words(t.text()) for tick in svg.all(_is_tick) for t in tick.tagged("text")]
            assert labels == server, (what, i, "not the server's labels in UTC")
        for tick, title in zip(ticks, titles, strict=True):
            times = [int(t) for t in tick["attrs"]["data-times"].split()]
            want = ", ".join(whole(t, other(t)) for t in times)
            assert title["text"] == f"data time, the samples' own clock: {want}", (what, title)
    for zone in zones:
        start = int(zone["attrs"]["data-zone-at"])
        assert words(zone["text"]) == zone_label(shown(start)), (what, zone)


def _is_tick(n: Node) -> bool:
    return n.tag == "g" and "x-tick" in n.classes()


def _axis_pages(
    board: Board,  # noqa: F811
    over_midnight: Board.Alert,  # noqa: F811
) -> list[tuple[str, Node]]:
    pages = [(f"alert {i}", tree(a["html"])) for i, a in enumerate(board.alerts[:4])]
    pages.append(("midnight", tree(over_midnight["html"])))
    start = MIDNIGHT - 3_600_000 - 200_000
    window: ChartAnswer = {
        "series": None,
        "start": start,
        "end": start + 1_000_000,
        "points": [(start + i * 10_000, 0.5 + 0.5 * (i % 2)) for i in range(100)],
        "beyond_retention": False,
        "note": None,
    }
    markers = [
        (start + 100_000, 0.95, "firing", "LSN 1 · decision OK -> FIRING"),
        (start + 400_000, 0.95, "ok", "LSN 2 · decision FIRING -> OK"),
    ]
    svg = chart_svg(window, CHART_WIDTH, CHART_HEIGHT, markers=markers)
    pages.append(("Warsaw's midnight", bare_page(board, svg)))
    return pages


def test_the_axis_says_its_ticks_in_the_zone_chosen(
    board: Board,  # noqa: F811
    over_midnight: Board.Alert,  # noqa: F811
) -> None:
    pages = _axis_pages(board, over_midnight)
    for tz in ZONES:
        for choice in ("local", "utc"):
            storage = {KEY: choice}
            answers = run(
                tz,
                *(scenario(body_of(p), _ticks_steps(charts(p)), storage) for _, p in pages),
            )
            for (what, page), answer in zip(pages, answers, strict=True):
                assert_axes_in(answer, charts(page), tz, choice, (tz, choice, what))


def test_after_a_switch_the_axis_says_the_other_zone(board: Board) -> None:  # noqa: F811
    page = tree(board.alerts[0]["html"])
    tz = ZONES[0]
    steps = [["click", ['button[value="utc"]', 0]], *_ticks_steps(charts(page))]
    [answer] = run(tz, scenario(body_of(page), steps))
    assert_axes_in(answer, charts(page), tz, "utc", "switched")


# The readout.


def _readout(
    page: Node,
    steps_before: list[Any],
    scripts: Sequence[Path],
    tz: str,
    storage: dict[str, Any] | None = None,
) -> tuple[int, str]:
    svg = charts(page)[0]
    width = view_box(svg)[2]
    x, y, t, _ = min((p for line in series_lines(svg) for p in plotted(line)), key=lambda p: p[2])
    steps = [
        *steps_before,
        ["pointer", ["svg.chart", 0], (x + 0.2) * SCALE, y],
        ["query", "[data-readout-label]", ["svg.chart", 0]],
    ]
    [[*_, answer]] = run(tz, scenario(body_of(page), steps, storage, width), scripts=scripts)
    return t, " ".join(words(a["text"]) for a in answer)


def test_the_readout_says_its_time_in_the_zone_chosen(board: Board) -> None:  # noqa: F811
    page = tree(board.alerts[0]["html"])
    tz = ZONES[1]
    local = offset_in(tz)
    for scripts in ((ZONE, CHART), (CHART, ZONE)):
        t, shown = _readout(page, [], scripts, tz)
        assert f"{wall(t, local(t)):%H:%M:%S} {zone_label(local(t))} data" in shown, (
            scripts,
            shown,
        )
        t, shown = _readout(page, [["click", ['button[value="utc"]', 0]]], scripts, tz)
        assert f"{wall(t, None):%H:%M:%S} UTC data" in shown, (scripts, shown)
        t, shown = _readout(page, [], scripts, tz, {KEY: "utc"})
        assert f"{wall(t, None):%H:%M:%S} UTC data" in shown, (scripts, shown)


def test_the_readout_with_no_zone_script_says_utc(board: Board) -> None:  # noqa: F811
    page = tree(board.alerts[0]["html"])
    t, shown = _readout(page, [], (CHART,), ZONES[1])
    assert f"{wall(t, None):%H:%M:%S} UTC data" in shown, shown
