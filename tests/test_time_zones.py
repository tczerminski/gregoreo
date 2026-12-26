"""Times in the reader's zone: the server's side (the script's is
tests/test_zone_js.py, under node).

A reader in Warsaw who saw "10:40:00 data" took it for local time: every
time on the pages was UTC, and said so nowhere on screen. Decided: times
are shown in the browser's local time by default, always labelled with
their zone; a "local | UTC" toggle, kept in localStorage, switches every
time on the page; the other zone stands in each time's tooltip. The server
keeps rendering UTC (a stream's delta is the same markup whoever reads it,
and the page reads the same with no script): the script converts.

Held here:

- **A moment says UTC, labelled, with no script.** Every `<time>` of a
  moment (its `datetime` an ISO 8601 time in UTC, ending in `Z`, to the
  second) shows `HH:MM:SS UTC <clock>`, its time of day in UTC, the zone's
  label, and its clock's word (`data` or `wall`), on every page and in
  every delta the stream sends. Its tooltip (`title`) still starts with
  the whole ISO time. An age (`datetime="PT…S"`, how long) has no zone
  and says none.
- **The toggle.** Every page's header bar holds one group (`role="group"`,
  labelled by `aria-label`) of two real buttons (`type="button"`): `value=
  "local"` says "local", `value="utc"` says "UTC", each with `aria-pressed`
  (the server's: UTC pressed, the zone it renders). The group is `hidden`:
  with no script there is nothing to switch, and the script shows it. Each
  button is a target of at least 24 × 24 px, and the group fits a phone's
  343 px (the header bar wraps).
- **Every page runs `zone.js`.** The status page, a check's page (which ran
  no script before) and an alert's page each load `static/zone.js`, from
  this server, `defer`: a time is on each of them.
- **An axis tick says which time it says.** Each `g.x-tick` carries
  `data-said`, the time (ms) its label says (its earliest decision, else
  the start, else the end), for the script to say it again in the reader's
  zone. Its labels are as before: HH:MM:SS, the date where the day
  changes, the last ending in `data`.
- **The axis says its zone once, under the chart.** The chart's section
  (`#chart`) holds one element `[data-zone-at]`, its text the axis' zone
  label (`UTC` from the server), `data-zone-at` the chart's start (ms): the
  moment whose offset the script labels the axis with.
- **No label overprints another in any zone.** The script writes the
  ticks' labels again in the chosen zone, by the same rule, the date where
  the day changes in that zone. A label may gain a date where UTC had none,
  and the server places every label: so, for every UTC offset a zone has
  (−12:00 to +14:00, by quarter hours), the labels as the script would
  write them overprint nothing, at every width the chart is shown at.

Why the axis follows the toggle (and not stays in UTC): a page whose times
say 11:40 local and whose chart's axis says 10:40 for the same FIRED tells
two stories, and the reader matches them by subtracting. The ticks are text
the server already labels per tick, so the script says them again by the
same rule as every other time; the server reserves room for the widest
label any zone can give (the cost: ticks merge a little more often, every
time still in its tooltip).

Why the axis' zone is under the chart, not on its last label: a phone's
axis has no room. A decision 3 s after the start merges every tick into
one, centred on the decision 114.75 units in: at the least scale (672 /
800) a label there holds 26 characters, and `2024-12-12 10:40:03 data` is
24; ` UTC` makes 28, ` UTC+01:00` 34. One line under the chart holds any
zone at any width.

The expected labels come from the rule written out here (`axis_labels`),
over the hand-picked offsets, never from gregoreo's output.
"""

import copy
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import DeliveryFailed
from gregoreo.facts.domain.audit import DeliveryFailedEntry
from gregoreo.query.adapters.http.query_http import ASSETS
from gregoreo.query.adapters.http.static_files import DIRECTORY, FILES
from gregoreo.query.application.alert_page import (
    CHART_HEIGHT,
    CHART_WIDTH,
    PHONE_HEIGHT,
    PHONE_WIDTH,
)
from gregoreo.query.application.chart import ChartAnswer, Point
from gregoreo.query.application.fragments import delta_fragments
from gregoreo.query.application.svg import chart_svg
from tests.audit_entries import (
    DOWN,
    V1,
    WEB,
    firing,
    running,
)
from tests.board_tools import AGE, Node, charts, one, tree, view_box
from tests.hypothesis_profiles import examples
from tests.test_chart_axis import (  # noqa: F401  (the module's fixtures)
    MIDNIGHT,
    event_times,
    over_midnight,
    shown_at,
    three_seconds_in,
    tick_times,
    x_ticks,
)
from tests.test_chart_words import THRESHOLD, assert_no_text_overprints_another, episode_points
from tests.test_fragments import folded
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

MOMENT = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ")
"""A moment's `datetime`: ISO 8601, UTC, to the second."""

OFFSETS = range(-12 * 60, 14 * 60 + 1, 15)
"""Every UTC offset a zone has, minutes: −12:00 to +14:00, by quarter hours
(a superset: +05:45, +08:45 and +12:45 are real; most quarters are not)."""


# The rule, written out: the oracle for the server's labels and the script's.


def zone_label(offset: int | None) -> str:
    """A zone's label: `UTC` for UTC, the toggle's other side; a local zone's
    offset at that moment, `UTC+01:00`, `UTC-03:30`, `UTC+00:00` (a local
    zone at UTC's offset is still the reader's zone, and says it)."""
    if offset is None:
        return "UTC"
    sign = "+" if offset >= 0 else "-"
    hours, minutes = divmod(abs(offset), 60)
    return f"UTC{sign}{hours:02}:{minutes:02}"


def wall(ms: int, offset: int | None) -> datetime:
    """The moment `ms` on a clock `offset` minutes from UTC (None: UTC)."""
    return datetime.fromtimestamp(ms // 1000, UTC) + timedelta(minutes=offset or 0)


def whole(ms: int, offset: int | None) -> str:
    """A moment whole, as a tooltip says it: `2024-12-12 10:40:00 UTC`."""
    return f"{wall(ms, offset):%Y-%m-%d %H:%M:%S} {zone_label(offset)}"


def axis_labels(said: list[int], offset_of: Callable[[int], int | None]) -> list[str]:
    """The axis' labels for the times its ticks say, in order: each its
    HH:MM:SS, the date (YYYY-MM-DD) before it where its day is not the one
    before it's (the first always), and the last ending in `data`.
    `offset_of(ms)` gives a moment's offset (None: UTC)."""
    out, day = [], None
    for i, t in enumerate(said):
        at = wall(t, offset_of(t))
        label = f"{at:%H:%M:%S}" if f"{at:%Y-%m-%d}" == day else f"{at:%Y-%m-%d %H:%M:%S}"
        label += " data" if i == len(said) - 1 else ""
        day = f"{at:%Y-%m-%d}"
        out.append(label)
    return out


def raw_text(node: Node) -> str:
    """What a browser shows of `node`: its texts as written, no tooltip, and
    whitespace collapsed (no space put between two elements' texts)."""

    def walk(n: Node) -> str:
        if n.tag == "title":
            return ""
        return "".join(c if isinstance(c, str) else walk(c) for c in n.children)

    return " ".join(walk(node).split())


def moments(root: Node) -> list[Node]:
    return [t for t in root.tagged("time") if t.attrs.get("datetime", "").endswith("Z")]


def said_times(svg: Node) -> list[int]:
    return [int(tick.attrs["data-said"]) for tick in x_ticks(svg)]


def tick_labels(svg: Node) -> list[str]:
    return [raw_text(one(tick.tagged("text"), "a tick's text")) for tick in x_ticks(svg)]


def relabelled(svg: Node, labels: list[str]) -> Node:
    """`svg` with its ticks' labels written as `labels`, as the script writes
    them in another zone."""
    out = copy.deepcopy(svg)
    for tick, label in zip(x_ticks(out), labels, strict=True):
        [text] = tick.tagged("text")
        text.children[:] = [label]
    return out


def assert_every_zones_labels_stand_clear(svg: Node, said: object) -> int:
    """For every offset, the labels the script would write overprint
    nothing; the number of distinct label widths tried."""
    tried: set[tuple[int, ...]] = set()
    for offset in [None, *OFFSETS]:
        labels = axis_labels(said_times(svg), lambda _: offset)  # noqa: B023 (called at once)
        widths = tuple(len(label) for label in labels)
        if widths in tried:
            continue
        tried.add(widths)
        assert_no_text_overprints_another(relabelled(svg, labels), (said, zone_label(offset)))
    return len(tried)


# A moment with no script.


def assert_moments_say_utc(root: Node, what: object) -> int:
    """Every moment under `root` shows its UTC time of day, `UTC` and its
    clock, its tooltip starting with its ISO time; every age says no zone.
    The number of moments."""
    found = 0
    for time in root.tagged("time"):
        when, clock = time.attrs.get("datetime", ""), time.attrs.get("data-clock")
        if when.startswith("PT"):
            shown = raw_text(time)
            assert "UTC" not in shown, (what, shown)
            assert shown.endswith(f" {clock}"), (what, shown)
            assert AGE.match(shown.rsplit(" ", 1)[0]), (what, shown)
            continue
        assert MOMENT.fullmatch(when), (what, when)
        found += 1
        assert raw_text(time) == f"{when[11:19]} UTC {clock}", (what, raw_text(time), when)
        assert time.attrs["title"].startswith(f"{when} · "), (what, time.attrs["title"])
    return found


def test_every_moment_on_every_page_says_its_utc_time_and_the_zone(board: Board) -> None:  # noqa: F811
    seen = 0
    for i, html in enumerate(board.pages()):
        seen += assert_moments_say_utc(tree(html), i)
    assert seen > len(board.pages()), seen


FAILED = DeliveryFailedEntry(3, DeliveryFailed("cpu", V1, WEB, 2, DOWN, 30))


def test_every_delta_says_its_moments_as_the_page_does() -> None:
    """The stream's deltas are the page's own markup: the board's sections
    (a failed delivery, the open alert's since) and new timeline rows."""
    seen = 0
    for entries in (
        (running(1), firing(2)),
        (running(1), firing(2), FAILED),
    ):
        fragments = delta_fragments(*folded(*entries))
        seen += assert_moments_say_utc(tree(fragments), entries[-1])
    assert seen >= 2, seen


# The toggle and the script.


def _pages(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    named = [("status", tree(board.status_html))]
    named += [(f"check {name}", tree(html)) for name, (_, html) in board.checks.items()]
    named += [(f"alert {a['check']}", tree(a["html"])) for a in board.alerts]
    return named


def toggle_of(page: Node, what: object) -> Node:
    """The page's one zone toggle, in its header bar."""
    found = [n for n in page.having("role") if n.attrs["role"] == "group"]
    groups = [g for g in found if [b.attrs.get("value") for b in g.tagged("button")]]
    group = one(groups, f"zone toggles on {what}")
    [header] = page.tagged("header")
    assert group.inside(lambda n: n is header), (what, "the toggle is not in the header bar")
    return group


def test_every_page_has_a_labelled_hidden_local_or_utc_toggle_of_two_buttons(board: Board) -> None:  # noqa: F811
    for what, page in _pages(board):
        group = toggle_of(page, what)
        assert group.attrs.get("aria-label", "").strip(), (what, group.attrs)
        assert "hidden" in group.attrs, (what, "shown with no script to switch it")
        buttons = group.tagged("button")
        got = [(b.attrs.get("type"), b.attrs.get("value"), raw_text(b)) for b in buttons]
        assert got == [("button", "local", "local"), ("button", "utc", "UTC")], (what, got)
        pressed = {b.attrs["value"]: b.attrs.get("aria-pressed") for b in buttons}
        assert pressed == {"local": "false", "utc": "true"}, (what, pressed)


def test_every_page_runs_the_zone_script_from_this_server(board: Board) -> None:  # noqa: F811
    zone = getattr(ASSETS, "zone", None)
    assert zone is not None, "Assets has no `zone` (static/zone.js)"
    assert zone.startswith("/static/zone.js?v="), zone
    assert (DIRECTORY / "zone.js").is_file()
    assert "zone.js" in FILES
    tag = f'<script src="{zone}" defer></script>'
    for what, html in [("status", board.status_html)] + [
        (name, html) for name, (_, html) in board.checks.items()
    ]:
        assert html.count(tag) == 1, what
    for alert in board.alerts:
        assert alert["html"].count(tag) == 1, alert["check"]


def test_the_toggles_buttons_are_24_px_targets_and_it_fits_a_phone(board: Board) -> None:  # noqa: F811
    """Shown (the script takes `hidden` off), each button is at least 24 ×
    24 px at every width (`min-height` and `min-width`), in a box; the group
    takes no more than a phone's 343 px on a line, and the header bar wraps,
    so the toggle drops under the name rather than past the screen."""
    from tests.test_page_layout import least_width
    from tests.test_page_top import SCREENS, cascaded, css_length, font_px

    page = tree(board.status_html)
    shown = toggle_of(page, "status")
    del shown.attrs["hidden"]
    [header] = page.tagged("header")
    for screen in SCREENS:
        assert cascaded(header, "flex-wrap", screen) == "wrap", screen
        assert cascaded(shown, "display", screen) != "none", screen
        for button in shown.tagged("button"):
            em = font_px(button, screen)
            for prop in ("min-height", "min-width"):
                value = cascaded(button, prop, screen)
                assert value is not None, (screen, prop)
                assert css_length(value, em, screen) >= 24, (screen, prop, value)
        assert least_width(shown, 375, 343.0) <= 343, least_width(shown, 375, 343.0)


def test_the_toggle_hidden_by_the_server_stays_hidden_by_the_stylesheet(board: Board) -> None:  # noqa: F811
    """The `hidden` attribute hides only where no rule of the stylesheet
    gives the group a display: one that does is overruled for `[hidden]`."""
    from tests.test_page_top import SCREENS, cascaded

    group = toggle_of(tree(board.status_html), "status")
    for screen in SCREENS:
        assert cascaded(group, "display", screen) in (None, "none"), screen


# The axis.


def _alert_charts(board: Board) -> list[tuple[Node, list[int], tuple[Any, ...]]]:  # noqa: F811
    out: list[tuple[Node, list[int], tuple[Any, ...]]] = []
    for i, alert in enumerate(board.alerts):
        out.extend(
            (svg, event_times(alert["evidence"]), (i, alert["check"], view_box(svg)[2]))
            for svg in charts(tree(alert["html"]))
        )
    return out


def assert_ticks_say_their_times(svg: Node, events: list[int], said: object) -> None:
    """Each tick's `data-said` is the time its label says, and its labels are
    the rule's, in UTC."""
    start, end = int(svg.attrs["data-start"]), int(svg.attrs["data-end"])
    for tick in x_ticks(svg):
        assert "data-said" in tick.attrs, (said, tick.attrs)
        assert int(tick.attrs["data-said"]) == shown_at(tick, set(events), start, end), (
            said,
            tick.attrs,
        )
        assert int(tick.attrs["data-said"]) in tick_times(tick), (said, tick.attrs)
    labels = tick_labels(svg)
    assert labels == axis_labels(said_times(svg), lambda _: None), (said, labels)


def test_each_alert_pages_ticks_say_which_time_they_say_in_utc(board: Board) -> None:  # noqa: F811
    for svg, events, said in _alert_charts(board):
        assert_ticks_say_their_times(svg, events, said)


def test_each_alert_pages_chart_says_its_axis_zone_once_under_it(board: Board) -> None:  # noqa: F811
    for alert in board.alerts:
        page = tree(alert["html"])
        section = page.by_id("chart")
        starts = {int(svg.attrs["data-start"]) for svg in charts(section)}
        [start] = starts
        found = section.having("data-zone-at")
        zone = one(found, f"axis zones on {alert['check']}")
        assert int(zone.attrs["data-zone-at"]) == start, (zone.attrs, start)
        assert raw_text(zone) == "UTC", raw_text(zone)
        assert not zone.inside(lambda n: n.tag == "svg"), "the zone is in a picture"
        assert len(page.having("data-zone-at")) == 1


def test_no_axis_label_overprints_another_in_any_zone_on_the_board(board: Board) -> None:  # noqa: F811
    tried = 0
    for svg, _, said in _alert_charts(board):
        tried += assert_every_zones_labels_stand_clear(svg, said)
    assert tried > len(_alert_charts(board)), "every zone gave the same labels"


def test_a_3_s_start_and_a_midnight_say_their_times_and_stand_clear_in_any_zone(
    three_seconds_in: Board.Alert,  # noqa: F811
    over_midnight: Board.Alert,  # noqa: F811
) -> None:
    for name, fixture in (("3 s", three_seconds_in), ("midnight", over_midnight)):
        for svg in charts(tree(fixture["html"])):
            said = (name, view_box(svg)[2])
            assert_ticks_say_their_times(svg, event_times(fixture["evidence"]), said)
            assert_every_zones_labels_stand_clear(svg, said)


@settings(deadline=None, max_examples=examples(40))
@given(episode_points(), st.sampled_from([0, MIDNIGHT - 500, MIDNIGHT - 3_600_000 - 500]))
def test_a_generated_episodes_ticks_stand_clear_in_any_zone(
    episode: tuple[list[Any], bool, int], offset: int
) -> None:
    """The generated episodes of tests/test_chart_words.py, on a day of their
    own, across UTC's midnight, or across Warsaw's (an hour before)."""
    markers, open_end, last = episode
    markers = [(t + offset, v, s, title) for t, v, s, title in markers]
    drawn = [
        (t + offset, 0.95 if any(m[0] <= t + offset for m in markers) else 0.5)
        for t in range(0, last + 1, 7)
    ]
    drawn += [(m[0], m[1]) for m in markers]
    points: list[Point] = sorted({t: (t, v) for t, v in drawn}.values())
    window: ChartAnswer = {
        "series": None,
        "start": offset,
        "end": offset + 1000,
        "points": points,
        "beyond_retention": False,
        "note": None,
    }
    for width, height in ((CHART_WIDTH, CHART_HEIGHT), (PHONE_WIDTH, PHONE_HEIGHT)):
        html = chart_svg(
            window,
            width,
            height,
            thresholds=[(offset, offset + 1000, THRESHOLD, "threshold 0.9")],
            markers=markers,
            shade=(markers[0][0], markers[-1][0]),
            open_end=open_end,
        )
        svg = tree(html).tagged("svg")[0]
        said = (width, offset, markers)
        assert_ticks_say_their_times(svg, [t for t, *_ in markers], said)
        event(f"{assert_every_zones_labels_stand_clear(svg, said)} label widths at {width}")


@pytest.mark.parametrize(
    ("offset", "label"),
    [(None, "UTC"), (60, "UTC+01:00"), (-210, "UTC-03:30"), (0, "UTC+00:00"), (345, "UTC+05:45")],
)
def test_the_oracles_zone_label(offset: int | None, label: str) -> None:
    assert zone_label(offset) == label
