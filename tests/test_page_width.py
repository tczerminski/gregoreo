"""No page is wider than its screen, in either zone, with the widest zone
label the script writes.

At 320 and 375 px the alert page scrolled sideways by 2 px, in both zones.
Its last crumb, the h1 (`inline-flex`, in a `nowrap` crumb), is laid out
shrink-to-fit: as wide as its crumb when its content is wider, but it
starts after the separator the stylesheet draws before the crumb ("›" and
8 px, 17.6 px at 16 px), so its right edge was 321.6 at 320. Each crumb's
least width fit (tests/test_page_layout.py,
`test_every_crumb_fits_the_screen_separator_gaps_and_badges_included`):
the box a browser gives the h1 is wider than the least it needs.

- **A crumb's line, as laid out.** A crumb (a flex item of the path, never
  wider than it) holds its separator, its text and its inline boxes on one
  line (`nowrap`). An inline box sized to fit (`inline-flex`,
  `inline-block`) takes its most width (all on one line) where that fits
  the crumb, else the crumb's whole width, never less than its least (it
  wraps inside itself), and never more than its `max-width`. The
  separator, the texts and those boxes side by side fit what the screen
  leaves for the path, at 320, 375, 1440, 1920 and 2560 px.
- **Nothing kept on one line with a time outgrows a phone.** Each element
  a rule keeps `nowrap` that holds a moment (the time itself, a crumb, a
  firing span) needs no more than a phone leaves, at 320 and 375 px.
- **In every zone the script writes.** The server's `UTC` is three
  characters; zone.js writes the reader's offset, nine (`UTC+14:00`, the
  furthest a zone has; `UTC-03:30` is as wide). Every moment's and the
  axis' zone label is written each way before measuring: the page holds
  whichever zone the reader picks.

Read from the markup and the stylesheet, with the cascade of
tests/test_page_top.py and the widths of tests/test_page_layout.py; no
browser. That cascade reads descendant and adjacent sibling (`+`)
selectors and refuses a rule for an element through `>` or `~` (it raises
`UnsupportedSelector`) rather than skip it: skipped, the widths here would
miss what the browser applies. A real browser lays out every element of
every kind of page in tests/test_page_boxes.py (`-m js`); this model keeps
the phone widths in the fast gate.
"""

import copy
import re
from typing import Any

import pytest

from tests.board_tools import Node, tree
from tests.test_page_layout import ROOM, before_width, crumbs, least_width
from tests.test_status_board import Board, board  # noqa: F401  (the module's fixture)

LABELS = (None, "UTC+14:00")
"""The zone label as served (None: `UTC`), and the widest the script writes.
Every local label is nine characters (`UTC-03:30` too), and the widths here
are counted in characters: `UTC+14:00` stands for them all."""
EPS = 0.5


def zoned(page: Node, label: str | None) -> Node:
    """`page` with every zone label (a moment's, the axis') written `label`."""
    if label is None:
        return page
    out = copy.deepcopy(page)
    holders = [t for t in out.tagged("time") if t.attrs.get("datetime", "").endswith("Z")]
    holders += out.having("data-zone-at")
    changed = 0
    for holder in holders:
        for node in holder.walk():
            for i, child in enumerate(node.children):
                if isinstance(child, str) and "UTC" in child.split():
                    node.children[i] = child.replace("UTC", label)
                    changed += 1
    assert changed >= len(holders) > 0 or not holders, (changed, len(holders))
    return out


def most_width(node: Node, screen: int) -> float:
    """`node` all on one line, CSS px: its texts and icons, a flex box's gaps,
    its `::before` and its side padding."""
    from tests.test_layout_fit import hidden, icon_width, text_width
    from tests.test_page_top import box_side, cascaded, css_length, font_px

    if hidden(node):
        return 0.0
    if node.tag == "svg":
        return icon_width(node, screen) if "i" in node.classes() else 0.0
    items = [
        text_width(node, c.strip(), screen) if isinstance(c, str) else most_width(c, screen)
        for c in node.children
        if not isinstance(c, str) or c.strip()
    ]
    inner = sum(items)
    if (cascaded(node, "display", screen) or "inline") in ("flex", "inline-flex"):
        gap = css_length(cascaded(node, "column-gap", screen) or "0", font_px(node, screen), screen)
        inner += gap * max(len(items) - 1, 0)
    edges = before_width(node, screen) + box_side(node, "padding-left", screen)
    return inner + edges + box_side(node, "padding-right", screen)


SIZED_TO_FIT = ("inline-flex", "inline-block", "inline-grid")


def used_width(node: Node, screen: int, box: float) -> float:
    """The width a browser gives `node` on a line of a box `box` px wide: an
    inline box sized to fit takes its most width where it fits, else the
    box's, never less than its least nor more than its `max-width`; any
    other inline is its text, all on the line."""
    from tests.test_page_top import cascaded, css_length, font_px

    least = least_width(node, screen, box)
    most = most_width(node, screen)
    if (cascaded(node, "display", screen) or "inline") not in SIZED_TO_FIT:
        return max(least, most)
    used = min(max(least, box), most)
    cap = cascaded(node, "max-width", screen)
    if cap not in (None, "none"):
        used = min(used, css_length(cap, font_px(node, screen), screen, box))
    return max(used, least)


def crumb_line(li: Node, screen: int, room: float) -> float:
    """A crumb's line, CSS px: its separator, then its texts and boxes side by
    side. Only its `max-width` keeps the crumb no wider than the path: a flex
    item does not shrink below what it holds on one line, a long group. Stricter than
    a browser where a crumb has no `max-width`: a heading that could wrap counts as
    one line here, so the first crumb named may be one no browser shows too wide."""
    from tests.test_layout_fit import text_width
    from tests.test_page_top import cascaded, css_length, font_px

    crumb = most_width(li, screen)
    cap = cascaded(li, "max-width", screen)
    if cap not in (None, "none"):
        crumb = min(crumb, css_length(cap, font_px(li, screen), screen, room))
    line = before_width(li, screen)
    for child in li.children:
        if isinstance(child, str):
            line += text_width(li, child.strip(), screen) if child.strip() else 0.0
        else:
            line += used_width(child, screen, crumb)
    return line


def test_no_crumbs_line_runs_past_the_screen_in_any_zone(board: Board) -> None:  # noqa: F811
    seen = 0
    for html in board.pages():
        for label in LABELS:
            page = zoned(tree(html), label)
            for li in crumbs(page, "a page"):
                for screen, room in ROOM.items():
                    line = crumb_line(li, screen, room)
                    assert line <= room + EPS, (screen, label, li.text()[:60], round(line, 1))
                    seen += 1
    assert seen


PHONES = {320: ROOM[320], 375: ROOM[375]}
"""The screens a line kept whole can outgrow: from 1440 px the room is four
times a phone's, the fonts at most 22 / 16 as large."""


def test_nothing_kept_on_one_line_with_a_time_outgrows_a_phone_in_any_zone(board: Board) -> None:  # noqa: F811
    """Every element a stylesheet rule keeps on one line (`white-space:
    nowrap`: a time, a crumb, a firing span) that holds a moment needs no
    more than a phone leaves, with the widest zone label in each time. No
    rule of shard.css sets `white-space` inside a media query, so what is
    kept on one line is found once."""
    from tests.test_page_top import cascaded

    def moment(n: Node) -> bool:
        return n.tag == "time" and n.attrs.get("datetime", "").endswith("Z")

    seen = 0
    for html in board.pages():
        for label in LABELS:
            page = zoned(tree(html), label)
            holders = {}
            for time in filter(moment, page.walk()):
                for node in (time, *time.ancestors()):
                    holders[id(node)] = node
            for node in holders.values():
                if cascaded(node, "white-space", 375) != "nowrap":
                    continue
                for screen, room in PHONES.items():
                    width = least_width(node, screen, room)
                    assert width <= room + EPS, (screen, label, node.text()[:60], round(width, 1))
                    seen += 1
    assert seen


def test_the_widest_label_is_written_into_every_moment_and_the_axis(board: Board) -> None:  # noqa: F811
    """The measuring above sees the script's labels: every moment and the
    axis' zone say `UTC+14:00` once written."""
    alert = tree(board.alerts[0]["html"])
    page = zoned(alert, "UTC+14:00")
    moments = [t for t in page.tagged("time") if t.attrs.get("datetime", "").endswith("Z")]
    assert moments
    assert all("UTC+14:00" in t.text() for t in moments)
    assert all("UTC+14:00" in n.text() for n in page.having("data-zone-at"))
    assert page.having("data-zone-at")


def fed(monkeypatch: pytest.MonkeyPatch, *rules: tuple[str, str]) -> None:
    """The cascade reads `rules` (selector, declarations) instead of shard.css."""
    from tests import test_page_layout

    filed: dict[str, list[Any]] = {}
    for order, (selector, body) in enumerate(rules):
        filed.setdefault(test_page_layout.subject(selector), []).append((order, 0, selector, body))
    monkeypatch.setattr(test_page_layout, "filed_rules", lambda: filed)


PATH = '<ol class="crumbs"><li><a href="/">status</a></li><li><h1>cpu</h1></li></ol>'


@pytest.mark.parametrize("selector", [".crumbs > li h1", ".crumbs li ~ li h1", "li>h1"])
def test_a_rule_the_cascade_cannot_read_is_refused_not_skipped(
    monkeypatch: pytest.MonkeyPatch, selector: str
) -> None:
    """Skipped, a rule through `>` or `~` would leave the geometry blind to
    what the browser applies, and the tests would pass while the page runs
    past the screen."""
    from tests.test_page_top import cascaded
    from tests.test_status_board import UnsupportedSelector

    fed(monkeypatch, (selector, "max-width: 5px"))
    [h1] = tree(PATH).tagged("h1")
    with pytest.raises(UnsupportedSelector, match=re.escape(selector)):
        cascaded(h1, "max-width", 320)


def test_an_adjacent_sibling_rule_picks_only_what_follows_its_sibling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`+` is read: the h1 of a crumb after another crumb, not a lone one."""
    from tests.test_page_top import cascaded

    fed(monkeypatch, (".crumbs li + li h1", "max-width: 5px"))
    [h1] = tree(PATH).tagged("h1")
    assert cascaded(h1, "max-width", 320) == "5px"
    [lone] = tree('<ol class="crumbs"><li><h1>status</h1></li></ol>').tagged("h1")
    assert cascaded(lone, "max-width", 320) is None
    [first] = tree('<ol class="crumbs"><li><h1>x</h1></li><li>y</li></ol>').tagged("h1")
    assert cascaded(first, "max-width", 320) is None
