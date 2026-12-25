"""The pages use the screen they are on: a dashboard's width grows with the
screen, its sections flow into as many columns as fit, and no narrow column
floats in white space. Pinned because at 1920 px `main` was capped at
1200 px at the left edge: about 700 px stayed empty on the right, the alert
page's who-knows card wrapped "LSN 510" onto two lines, its two marble
diagrams stood narrow and stacked under the chart, and the board's checks,
open alerts and timeline were one narrow column.

The layout is intrinsic, not switched at a breakpoint: each group of
sections that may sit side by side is a grid whose columns are
`repeat(auto-fit | auto-fill, minmax(<min>, 1fr))`, so a phone gets one
column and a wide screen as many as fit. Read from the markup and the
parsed stylesheet, as the other layout tests are (tests/test_status_board.py):
the class hooks `.columns` (a group) and `.column` (one of its columns),
the cards' `.cards`, and the rules that pick them.
"""

import functools
import json
import re
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query.application.evidence import EvidenceAnswer
from tests.board_tools import Node, css_blocks, font_sizes, one, tree
from tests.test_status_board import (
    CSS,
    PHONE,
    PHONE_CONTENT,
    Board,
    board,  # noqa: F401  (the module's fixture)
    declared_values,
    main_of,
    selector_matches,
)

VERY_WIDE = 2400
"""From this screen width a page may cap its content's width: below it,
nothing does."""
GUTTER = 48
"""The side gutter a wide screen reaches, CSS px."""
PHONE_GUTTER = 16
"""A phone's side gutter, CSS px: what leaves PHONE_CONTENT of its 375."""
WIDE_SCREEN = 1920
WIDE_CONTENT = WIDE_SCREEN - 2 * GUTTER
"""What a 1920 px screen leaves for the content: its width less the gutters."""
FONT = 13
"""The page's font size, CSS px (shard.css, `body`): what an `em` is."""
ROOT_FONT = 16
"""A browser's root font size, CSS px: what a `rem` is."""
CH = 0.6 * FONT
"""A `ch` of the page's monospace font, CSS px (0.6 em, as marbles.py takes it)."""


@functools.cache
def _rules() -> tuple[tuple[int, str, str], ...]:
    """Every rule of shard.css, one per selector: the least screen width it
    applies from (its `@media (min-width: Npx)`, 0 outside one), its
    selector and its declarations. Keyframes are not rules of the page.
    Read once per run: every cascade lookup asks for them, and parsing the
    stylesheet again each time was most of the geometry tests' time."""
    out: list[tuple[int, str, str]] = []
    for head, body in css_blocks(CSS.read_text()):
        if any(h.startswith("@keyframes") for h in head[:-1]):
            continue
        floors = [int(n) for h in head[:-1] for n in re.findall(r"min-width\s*:\s*(\d+)px", h)]
        out.extend(
            (max(floors, default=0), selector.strip(), body) for selector in head[-1].split(",")
        )
    return tuple(out)


def subject(selector: str) -> str:
    """The one key of the element a selector picks, by which its rule is
    filed: its `#id`, else its first `.class`, else its tag, else `*`. A
    rule the cascade refuses (`>`, `~`) is filed under `*`, so it is tried
    on every element and refused at the first."""
    if re.search(r"[>~]", re.sub(r"\[[^\]]*\]", "", selector)):
        return "*"
    last = re.split(r"[\s+]+", selector.strip())[-1]
    found = re.search(r"#[\w-]+", last) or re.search(r"\.[\w-]+", last)
    found = found or re.match(r"[a-zA-Z][\w-]*", last)
    return found[0] if found else "*"


@functools.cache
def filed_rules() -> dict[str, tuple[tuple[int, int, str, str], ...]]:
    """`_rules()`, each with its place in the stylesheet, filed by `subject`."""
    filed: dict[str, list[Any]] = {}
    for order, (floor, selector, body) in enumerate(_rules()):
        filed.setdefault(subject(selector), []).append((order, floor, selector, body))
    return {key: tuple(rules) for key, rules in filed.items()}


def rules_for(node: Node) -> list[tuple[int, int, str, str]]:
    """The rules that may pick `node` (place, floor, selector, body), in the
    stylesheet's order: only those filed under its tag, a class of its, its
    id or `*`, not all of them, for speed; the selector still decides."""
    keys = ["*", node.tag, *(f".{c}" for c in node.classes())]
    keys += [f"#{node.attrs['id']}"] if "id" in node.attrs else []
    filed = filed_rules()
    return sorted(rule for key in dict.fromkeys(keys) for rule in filed.get(key, ()))


def _values(body: str, prop: str) -> list[str]:
    return [v.strip() for v in re.findall(rf"(?<![-\w]){prop}\s*:\s*([^;]+)", body)]


def _picking(node: Node) -> list[tuple[int, str, str]]:
    return [
        (floor, selector, body)
        for _, floor, selector, body in rules_for(node)
        if selector_matches(selector, node)
    ]


def tokens(value: str) -> list[str]:
    """`value` split at its top-level spaces and commas (none inside brackets)."""
    out, depth, current = [], 0, ""
    for char in value.strip():
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth == 0 and (char.isspace() or char == ","):
            if current:
                out.append(current)
            current = ""
        else:
            current += char
    return [*out, current] if current else out


def _inner(call: str) -> list[str]:
    """The arguments of `name(…)`."""
    return tokens(call[call.index("(") + 1 : call.rindex(")")])


def to_px(length: str, box: float) -> float:
    """A length in CSS px, in a box `box` px wide (`%`, `min()`, `max()`,
    `em` at the page's font, `rem`, `ch`)."""
    if length.startswith(("min(", "max(")):
        resolved = [to_px(arg, box) for arg in _inner(length)]
        return min(resolved) if length.startswith("min(") else max(resolved)
    found = re.fullmatch(r"(\d+(?:\.\d+)?)(px|%|em|rem|ch)?", length)
    assert found is not None, f"a length this test does not read: {length}"
    number, unit = float(found[1]), found[2] or "px"
    scale = {"px": 1, "%": box / 100, "em": FONT, "rem": ROOT_FONT, "ch": CH}
    return number * scale[unit]


def intrinsic_min(value: str) -> str | None:
    """`<min>` of `repeat(auto-fit | auto-fill, minmax(<min>, …))`, the whole
    template; None for any other template."""
    tracks = tokens(value)
    if len(tracks) != 1 or not tracks[0].startswith("repeat("):
        return None
    count, *track = _inner(tracks[0])
    if count not in ("auto-fit", "auto-fill") or len(track) != 1:
        return None
    if not track[0].startswith("minmax("):
        return None
    return _inner(track[0])[0]


def _fixed_tracks(value: str) -> int:
    """How many columns a template that is not intrinsic always has."""
    count = 0
    for track in tokens(value):
        if track.startswith("["):
            continue  # a line name
        if track.startswith("repeat("):
            n, *inner = _inner(track)
            count += int(n) * _fixed_tracks(" ".join(inner))
        else:
            count += 1
    return count


def _three_pages(board: Board) -> dict[str, str]:  # noqa: F811
    return {
        "board": board.status_html,
        "check": board.checks["hot"][1],
        **{f"alert {i}": a["html"] for i, a in enumerate(board.alerts)},
    }


# The width: the screen's, less a gutter that grows.


def _uncapped(value: str) -> bool:
    """A `width` or `max-width` that never holds the page under VERY_WIDE:
    none, auto, a share of its box (`%`, `vw`, a `calc()` of one), or px at
    VERY_WIDE or more."""
    if value in ("none", "auto"):
        return True
    fluid = re.sub(r"calc\([^()]*\)", lambda m: "" if re.search(r"%|vw", m[0]) else m[0], value)
    for number, unit in re.findall(r"(\d+(?:\.\d+)?)([a-z%]+)", fluid):
        if unit in ("%", "vw"):
            continue
        if unit != "px" or float(number) < VERY_WIDE:
            return False
    return True


def test_no_page_is_capped_narrower_than_a_very_wide_screen(board: Board) -> None:  # noqa: F811
    """At 1920 px `main` was 1200 px wide (`max-width: 1200px`) and the rest of
    the screen empty. No rule that applies below VERY_WIDE gives a page's
    `main` or its `body` a width or a max-width short of the screen."""
    for kind, html in _three_pages(board).items():
        page = tree(html)
        for node in (main_of(page), one(page.tagged("body"), "body")):
            for floor, selector, body in _picking(node):
                if floor >= VERY_WIDE:
                    continue
                for prop in ("max-width", "width"):
                    for value in _values(body, prop):
                        assert _uncapped(value), (kind, node.tag, selector, prop, value)


def _gutters(node: Node) -> list[tuple[int, str, list[str]]]:
    """Each side gutter a rule gives `node`: its floor, its rule and the
    horizontal parts of its padding or margin (a shorthand's second and
    fourth values, or its one)."""
    out = []
    for floor, selector, body in _picking(node):
        for prop in ("padding", "margin"):
            for value in _values(body, prop):
                parts = tokens(value)
                out.append((floor, selector, parts[1::2] if len(parts) > 1 else parts))
            for side in ("inline", "left", "right"):
                out.extend(
                    (floor, selector, tokens(value)) for value in _values(body, f"{prop}-{side}")
                )
    return out


def test_the_side_gutter_grows_to_48_px_and_a_phone_keeps_16(board: Board) -> None:  # noqa: F811
    """The gutter grows with the screen up to GUTTER (a `clamp()` or a wider
    screen's own rule), on `body` or `main`. A phone's stays PHONE_GUTTER: a
    wider one would leave less than PHONE_CONTENT, the width its chart and
    its diagrams are drawn for."""
    for kind, html in _three_pages(board).items():
        page = tree(html)
        found = [
            g for node in (one(page.tagged("body"), "body"), main_of(page)) for g in _gutters(node)
        ]
        assert any(f"{GUTTER}px" in part for _, _, parts in found for part in parts), (kind, found)
        phone = [
            float(px)
            for floor, _, parts in found
            if floor <= PHONE
            for part in parts
            for px in re.findall(r"(\d+(?:\.\d+)?)px", part)
        ]
        assert phone, (kind, found)
        assert max(phone) <= PHONE_GUTTER, (kind, found)


# The groups: which sections sit side by side.


def _groups(scope: Node) -> list[list[Node]]:
    """Each `.columns` group in `scope`: its `.column` children, in order."""
    return [
        [c for c in group.children if isinstance(c, Node) and "column" in c.classes()]
        for group in scope.all(lambda n: "columns" in n.classes())
    ]


def _sections(column: Node) -> list[str]:
    """The ids of the sections a column holds (itself included), in order."""
    return [n.attrs["id"] for n in column.walk() if n.tag == "section" and "id" in n.attrs]


def _outside_groups(node: Node) -> bool:
    return "columns" not in node.classes() and not node.inside(lambda n: "columns" in n.classes())


def test_the_board_puts_problems_then_open_alerts_then_checks_beside_the_timeline(
    board: Board,  # noqa: F811
) -> None:
    """Impact first: the problem banners, then the open alerts, each the
    whole width (an open alert's row has room for its name and since on
    one line), then one group of two columns: the checks, then the shard
    timeline."""
    main = main_of(tree(board.status_html))
    columns = one(_groups(main), ".columns groups")
    assert [_sections(c) for c in columns] == [["checks"], ["timeline"]]
    for ident in ("problems", "reader-problem", "open-alerts"):
        assert _outside_groups(main.by_id(ident)), ident
    order = [
        n.attrs.get("id")
        for n in main.walk()
        if n.attrs.get("id") in ("problems", "open-alerts", "checks", "timeline")
    ]
    assert order == ["problems", "open-alerts", "checks", "timeline"], order


def _caption(figure: Node) -> str:
    return one(figure.tagged("figcaption"), "figcaption").tagged("span")[0].text()


def test_an_alert_page_sets_its_marble_diagrams_side_by_side_under_a_full_width_chart(
    board: Board,  # noqa: F811
) -> None:
    """In `#marbles` one group, a column per diagram drawn ("opening", then
    "resolving"), each holding that diagram's wide and phone figures. The
    chart, the state strip and the cards are outside any group: the whole
    width."""
    both = 0
    for alert in board.alerts:
        main = main_of(tree(alert["html"]))
        figures = main.by_id("marbles").tagged("figure")
        if not figures:
            continue
        columns = one(_groups(main.by_id("marbles")), ".columns groups in #marbles")
        captions = [sorted({_caption(f) for f in c.tagged("figure")}) for c in columns]
        assert captions == [[name] for name in ("opening", "resolving")][: len(columns)], captions
        assert sum(len(c.tagged("figure")) for c in columns) == len(figures)
        both += len(columns) == 2
        for ident in ("chart", "strip"):
            assert _outside_groups(main.by_id(ident)), ident
        cards = one(main.all(lambda n: "cards" in n.classes()), ".cards")
        assert _outside_groups(cards)
        assert [main.by_id("marbles")] == [
            s for s in main.tagged("section") if s.attrs.get("id") == "marbles"
        ]
    assert both, "no alert page with both diagrams"


# The flow: as many columns as fit, one on a phone.


def _containers(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    """Every group and every row of cards on the three pages."""
    return [
        (kind, node)
        for kind, html in _three_pages(board).items()
        for node in tree(html).all(lambda n: {"columns", "cards"} & n.classes())
    ]


def test_groups_and_cards_flow_into_as_many_columns_as_fit(board: Board) -> None:  # noqa: F811
    """Each `.columns` group and each `.cards` row is a grid of
    `repeat(auto-fit | auto-fill, minmax(<min>, 1fr))`, at every width: no
    rule picking it fixes a count of columns (the alert page's cards were
    `repeat(4, …)` from 720 px), so the columns follow the screen, not a
    breakpoint. Its `<min>` keeps a phone at one column (more than half of
    PHONE_CONTENT there; never wider than the box, so nothing scrolls
    sideways) and gives the 1920 px screen two or more."""
    found = _containers(board)
    classes = set().union(*(node.classes() for _, node in found))
    assert {"columns", "cards"} <= classes, classes
    for kind, node in found:
        rules = _picking(node)
        what = (kind, node.attrs.get("class"), node.up().attrs.get("id"))
        assert any("grid" in _values(body, "display") for _, _, body in rules), what
        templates = [v for _, _, body in rules for v in _values(body, "grid-template-columns")]
        intrinsic = [intrinsic_min(v) for v in templates]
        assert any(m is not None for m in intrinsic), (what, templates)
        for value, least in zip(templates, intrinsic, strict=True):
            if least is None:
                assert _fixed_tracks(value) == 1, (what, value)
                continue
            phone = to_px(least, PHONE_CONTENT)
            assert PHONE_CONTENT / 2 < phone <= PHONE_CONTENT, (what, value, phone)
            assert 2 * to_px(least, WIDE_CONTENT) < WIDE_CONTENT, (what, value)
        assert not any(_values(body, "grid-auto-flow") for _, _, body in rules), what


# No cramping.


def test_an_lsn_link_and_a_time_never_wrap_inside_themselves(board: Board) -> None:  # noqa: F811
    """The who-knows card wrapped "LSN 510" onto two lines. Every link that
    reads "LSN n", and every `<time>`, is picked by a rule giving it
    `white-space: nowrap`, and by none saying otherwise."""
    links = times = 0
    cards = 0
    for html in board.pages():
        page = tree(html)
        for a in page.tagged("a"):
            if re.fullmatch(r"LSN \d+", a.text()):
                links += 1
                cards += a.inside(lambda n: n.attrs.get("data-card") == "who-knows")
                assert declared_values(a, "white-space") == {"nowrap"}, (a.attrs, a.text())
        for time in page.tagged("time"):
            times += 1
            assert declared_values(time, "white-space") == {"nowrap"}, time.attrs
    assert links, (links, times, cards)
    assert times, (links, times, cards)
    assert cards, (links, times, cards)


# The alert page's chart and strip on a wide screen: wider, not taller.

GLYPHS = ("text", "use", "circle")
"""What a picture draws at a size of its own: words, icons, dots. Stretched,
a word is wider than it is tall and a dot an ellipse; scaled with the
picture, all of them grow with the screen."""
MIN_FONT, MAX_FONT = 11, 14
"""A wide picture's text, CSS px: the page's own size, give or take."""
MAX_HEIGHT = 400
"""The tallest a wide chart or strip may be drawn, CSS px."""


def _wide_pictures(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    """Each alert page's wide chart and wide strip (inside `.wide`)."""
    return [
        (f"{alert['check']} {kind}", svg)
        for alert in board.alerts
        for kind in ("chart", "strip")
        for wide in tree(alert["html"]).by_id(kind).all(lambda n: "wide" in n.classes())
        for svg in wide.children
        if isinstance(svg, Node) and svg.tag == "svg"
    ]


def _up_to(node: Node, top: Node) -> list[Node]:
    """The SVGs from `node` up to `top`, both included."""
    out = []
    for at in (node, *node.ancestors()):
        if at.tag == "svg":
            out.append(at)
        if at is top:
            return out
    raise AssertionError(f"<{node.tag}> is not inside {top.attrs}")


def _stretched(svg: Node) -> bool:
    """An SVG drawn across its box whatever its width: a viewBox, no aspect
    kept, as wide and as high as its box."""
    return (
        "viewbox" in svg.attrs
        and svg.attrs.get("preserveaspectratio") == "none"
        and svg.attrs.get("width") == "100%"
        and svg.attrs.get("height") == "100%"
    )


def test_a_wide_chart_and_its_strip_draw_their_text_and_marks_at_the_pages_size(
    board: Board,  # noqa: F811
) -> None:
    """At 2560 px the chart's axis labels and the strip's "OK" and "FIRING"
    were 32 px: the picture (a viewBox 800 wide, at 100 % of its box)
    scaled its text with the screen. No word, icon or dot of a wide chart
    or strip is inside an SVG with a viewBox, so each is drawn in the
    page's pixels, at MIN_FONT to MAX_FONT; its x is a share of the
    picture's width (`P%`), so it stays where the stretched plot puts its
    point."""
    found = _wide_pictures(board)
    assert {what.split()[-1] for what, _ in found} == {"chart", "strip"}, found
    for what, svg in found:
        glyphs = [n for n in svg.walk() if n.tag in GLYPHS]
        assert glyphs, what
        for glyph in glyphs:
            scaled = [a.attrs["viewbox"] for a in _up_to(glyph, svg) if "viewbox" in a.attrs]
            assert scaled == [], (what, glyph.tag, glyph.attrs, scaled)
            # Placed at a share of the picture's width: its own x, or the x
            # of an SVG it is nested in (a place, not a scale: no viewBox).
            places = [glyph.attrs.get("cx" if glyph.tag == "circle" else "x", "")]
            places += [a.attrs.get("x", "") for a in _up_to(glyph, svg)[:-1] if a is not glyph]
            shares = [p for p in places if re.fullmatch(r"-?\d+(?:\.\d+)?%", p)]
            assert len(shares) == 1, (what, glyph.tag, glyph.attrs, places)
        sizes = font_sizes(svg)
        assert sizes, (what, sizes)
        assert min(sizes) >= MIN_FONT, (what, sizes)
        assert max(sizes) <= MAX_FONT, (what, sizes)


def test_a_wide_chart_and_its_strip_get_wider_not_taller(board: Board) -> None:  # noqa: F811
    """At 1920 px the chart was 500 px tall, at 2560 px 650: its height
    followed its width. A wide picture fills its box's width (`100%`), has
    no viewBox of its own and a height in px of at most MAX_HEIGHT (an
    attribute, or a rule in px or vh), so a wider screen draws it wider,
    never taller. What it plots (the series, the state segments) is in a
    stretched SVG across it, and each line there keeps its stroke width
    (`vector-effect: non-scaling-stroke`): stretched, a 1 px line grew
    to 3."""
    for what, svg in _wide_pictures(board):
        assert "viewbox" not in svg.attrs, (what, svg.attrs.get("viewbox"))
        widths = [svg.attrs.get("width")] + [
            v for _, _, body in _picking(svg) for v in _values(body, "width")
        ]
        assert "100%" in widths, (what, widths)
        heights = [svg.attrs.get("height")] + [
            v for _, _, body in _picking(svg) for v in _values(body, "height")
        ]
        stated = [h for h in heights if h is not None]
        assert stated, (what, "no height")
        for height in stated:
            assert not re.search(r"%|vw|auto|cq", height), (what, height)
            for number, unit in re.findall(r"(\d+(?:\.\d+)?)(px|vh)?", height):
                limit = MAX_HEIGHT if unit in ("", "px") else 50
                assert float(number) <= limit, (what, height)
        plotted = svg.tagged("polyline") + [
            r for g in svg.tagged("g") if "seg" in g.classes() for r in g.tagged("rect")
        ]
        assert plotted, what
        for shape in plotted:
            assert any(_stretched(a) for a in shape.ancestors() if a.tag == "svg"), (
                what,
                shape.tag,
                shape.attrs,
            )
        for inner in svg.tagged("svg")[1:]:
            if "viewbox" not in inner.attrs:
                continue  # a place for a mark, not a scale (its glyphs: above)
            assert _stretched(inner), (what, inner.attrs)
            for shape in inner.walk():
                if shape.attrs.get("stroke", "none") == "none":
                    continue
                effect = {shape.attrs.get("vector-effect")} | declared_values(
                    shape, "vector-effect"
                )
                assert "non-scaling-stroke" in effect, (what, shape.tag, shape.attrs)


# The header and the page: one left edge at every width.

EDGE = (
    "width",
    "max-width",
    "margin",
    "margin-inline",
    "margin-left",
    "margin-right",
    "padding",
    "padding-inline",
    "padding-left",
    "padding-right",
)
"""What decides where a block's content starts, left to right."""


def _edge(node: Node) -> set[tuple[int, str, str]]:
    """Every (screen width it applies from, property, value) the stylesheet
    gives `node` of EDGE."""
    return {
        (floor, prop, value)
        for floor, _, body in _picking(node)
        for prop in EDGE
        for value in _values(body, prop)
    }


def test_the_header_and_the_page_share_one_left_edge_at_every_width(board: Board) -> None:  # noqa: F811
    """At 2560 px `main` was capped at 2400 px and centred, starting at
    x = 80, while the header (the logo, "← shard", the LSN) started at
    x = 48. The header and `main` are siblings, and the stylesheet gives
    them the same width, cap, margins and padding at every width: the same
    rules, or one capped wrapper holding both and neither with its own."""
    for kind, html in _three_pages(board).items():
        page = tree(html)
        header = one(page.tagged("header"), "header")
        main = main_of(page)
        assert header.parent is main.parent, (kind, header.up().tag, main.up().tag)
        assert _edge(header) == _edge(main), (kind, sorted(_edge(header)), sorted(_edge(main)))


# The way back: a breadcrumb on a check's and an alert's page.

BODY_FONT = 13
"""The page's body text, CSS px: a crumb's link is this size or larger."""
TARGET = 24
"""WCAG 2.2's least target size, CSS px, each side."""


def crumbs(page: Node, what: str) -> list[Node]:
    """The breadcrumb's items: `<nav aria-label="breadcrumb">` with one `<ol>`."""
    nav = one(page.having("aria-label", "breadcrumb"), f"breadcrumbs on {what}")
    assert nav.tag == "nav", (what, nav.tag)
    ol = one(nav.tagged("ol"), f"lists in {what}'s breadcrumb")
    return [li for li in ol.children if isinstance(li, Node) and li.tag == "li"]


def _trail(items: list[Node]) -> list[tuple[str, str | None, bool]]:
    """Each crumb: its text, its link's href (None for none), and whether it
    is the current page (`aria-current="page"` on it or inside it)."""
    out = []
    for li in items:
        links = li.tagged("a")
        current = any(n.attrs.get("aria-current") == "page" for n in li.walk())
        # A separator (›) may be the crumb's own text or drawn by the stylesheet.
        # A linked crumb is its link's text: a badge may stand beside the link
        # (a quarantined check's marker, beside its name).
        text = (links[0] if links else li).text().replace("›", "").strip()
        out.append((text, links[0].attrs["href"] if links else None, current))
    return out


def _font_px(value: str) -> float | None:
    """A font-size in CSS px at the page's font; None for a keyword."""
    found = re.fullmatch(r"(\d+(?:\.\d+)?)(px|em|rem|%)", value.strip())
    if found is None:
        return None
    scale = {"px": 1, "em": BODY_FONT, "rem": ROOT_FONT, "%": BODY_FONT / 100}
    return float(found[1]) * scale[found[2]]


FIRST_CRUMB = "status"
"""The first crumb's visible text, exactly: lowercase, the path in one case."""


def _heading_crumb(page: Node, items: list[Node], what: str) -> Node:
    """The last crumb: the current page (`aria-current="page"` on it), no
    link, holding the page's one h1; every other crumb is not current."""
    *above, last = items
    assert last.attrs.get("aria-current") == "page", (what, last.attrs)
    assert last.tagged("a") == [], (what, last.text())
    [h1] = page.tagged("h1")
    assert h1.inside(lambda n: n is last), (what, "the h1 is not in the last crumb")
    for li in above:
        assert all(n.attrs.get("aria-current") != "page" for n in li.walk()), (what, li.text())
    return h1


def test_the_status_page_is_headed_status_alone(board: Board) -> None:  # noqa: F811
    """The path is the page's heading: on the status page, one crumb,
    "status", the h1 and the current page. Lowercase, as everything else on
    the path is (check names, a group's labels, the wordmark): one case."""
    page = tree(board.status_html)
    items = crumbs(page, "the status page")
    assert [li.text() for li in items] == [FIRST_CRUMB], [li.text() for li in items]
    h1 = _heading_crumb(page, items, "status page")
    assert h1.text() == FIRST_CRUMB, h1.text()


def test_a_check_page_is_headed_status_then_the_check(board: Board) -> None:  # noqa: F811
    """ "status › <check>": status a link to the board, the check the current
    page, its h1 (its name first, its state's badge beside it)."""
    for name, (_, html) in board.checks.items():
        page = tree(html)
        items = crumbs(page, name)
        trail = _trail(items)
        assert [(text, href) for text, href, _ in trail][:1] == [(FIRST_CRUMB, "/")], trail
        assert len(trail) == 2, trail
        assert trail[1][1] is None, trail
        assert trail[1][0].split()[0] == name, trail
        _heading_crumb(page, items, name)


def _alert_path(alert: Board.Alert) -> tuple[list[Node], list[tuple[str, str | None, bool]]]:
    """An alert page's crumbs: status and the check as links (the board, the
    check's page), and last the current page, the page's one h1, with the
    opening's time (a `<time>` of its moment) and the state's badges."""
    from gregoreo.facts.domain.status_json import iso_time
    from gregoreo.query.application.page_parts import check_href

    e = alert["evidence"]
    page = tree(alert["html"])
    items = crumbs(page, alert["check"])
    trail = _trail(items)
    assert [(t, h) for t, h, _ in trail[:2]] == [
        (FIRST_CRUMB, "/"),
        (e["check"], check_href(e["check"])),
    ], trail
    h1 = _heading_crumb(page, items, alert["check"])
    [time] = h1.tagged("time")
    assert time.attrs["datetime"] == iso_time(e["opened"]["at"]), (time.attrs, e["opened"])
    assert h1.having("data-badge"), h1.text()
    return items, trail


def test_a_grouped_checks_alert_page_is_headed_status_the_check_the_group_then_the_episode(
    board: Board,  # noqa: F811
) -> None:
    """The breadcrumb and the h1 were two lines, and the opening's time
    stood in both. One line, the full path, is the heading: "status ›
    <check> › <group> › <opened> <state>". The group names the episode's
    series, by the labels the check groups by (`host=a`)."""
    grouped = [a for a in board.alerts if a["evidence"]["group"]]
    assert grouped, "the board has an episode of a check that groups its series"
    for alert in grouped:
        items, trail = _alert_path(alert)
        assert len(items) == 4, trail
        group = items[2]
        assert group.tagged("a") == [], group.text()
        for name, value in alert["evidence"]["group"].items():
            assert name in group.text(), (group.text(), name, value)
            assert value in group.text(), (group.text(), name, value)


@pytest.fixture(scope="module")
def one_group(tmp_path_factory: pytest.TempPathFactory) -> list[Board.Alert]:
    """The alert pages of `solo`, a check that groups nothing (no
    `independent_by`), as `query` serves them: an episode it resolved and
    one still open. The board's checks all group by host."""
    from gregoreo.facts.domain.checks import Check
    from gregoreo.query import open_live_shard
    from tests.explain_store import TEMP, WALL, Receipts, shard_config
    from tests.stores import open_disk_store
    from tests.test_status_board import Board

    def solo() -> Check:
        return Check("solo", TEMP, 0.9)

    data = tmp_path_factory.mktemp("one-group") / "data"
    clock = iter(range(WALL, WALL + 1_000_000, 1_000))
    written: dict[str, list[tuple[int, float]]] = {}
    with open_disk_store(data, [solo()], Receipts(), lambda: next(clock)) as store:
        for i, value in enumerate((0.3, 0.95, 0.2, 0.96)):
            labels = {**TEMP, "host": "a"}
            store.append(labels, WALL + i * 15_000, value)
            written.setdefault("a", []).append((WALL + i * 15_000, value))
    with open_live_shard(data, shard_config(solo())) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        assert live.shard()["reader"]["caught_up"]
        alerts = Board(written, live).alerts
    assert len(alerts) == 2, [a["evidence"]["opened"] for a in alerts]
    return alerts


def test_a_one_group_checks_alert_page_is_headed_status_the_check_then_the_episode(
    one_group: list[Board.Alert],
) -> None:
    """A check that groups nothing has one group, and its crumb,
    "(one group)", took a whole phone line to say nothing. Its alert page's
    path is "status › <check> › <opened> <state>": no crumb between the
    check and the episode."""
    for alert in one_group:
        assert alert["evidence"]["group"] == {}, alert["evidence"]["group"]
        items, trail = _alert_path(alert)
        assert len(items) == 3, trail
        assert not any("group" in n.classes() for li in items for n in li.walk()), trail


def test_the_path_heads_every_page_above_its_content(board: Board) -> None:  # noqa: F811
    """The path, the page's heading, is `main`'s first child on every page,
    the status page included; there is no second heading line."""
    for html in board.pages():
        page = tree(html)
        nav = one(page.having("aria-label", "breadcrumb"), "breadcrumbs")
        main = main_of(page)
        first = next(c for c in main.children if isinstance(c, Node))
        assert first is nav, (first.tag, first.attrs)
        assert len(page.tagged("h1")) == 1


QUIET = {"var(--muted)"}
"""The tone of the crumbs above the current page: the page's muted text, AA
on the background (5.45:1, query/application/svg.py), quieter than the heading."""


def test_a_crumbs_link_is_quieter_than_the_heading_and_a_24_px_target(board: Board) -> None:  # noqa: F811
    """Each crumb above the current page is drawn in the quieter tone, its
    link still underlined (a link is never told by colour alone), at the
    body's size or larger, and a target of at least 24 × 24 px: a box
    (`inline-flex`, `inline-block`, `flex`, `block`, `inline-grid`) with a
    `min-height` and a `min-width` of 24 px or more. The colour is the one
    the cascade gives it, at every width."""
    from tests.test_page_top import SCREENS, cascaded, font_px

    pages = [html for _, html in board.checks.values()] + [a["html"] for a in board.alerts]
    links = 0
    for html in pages:
        page = tree(html)
        nav = one(page.having("aria-label", "breadcrumb"), "breadcrumbs")
        for link in nav.tagged("a"):
            links += 1
            for screen in SCREENS:
                colour = cascaded(link, "color", screen)
                assert colour in QUIET, (link.attrs, screen, colour)
                assert font_px(link, screen) >= BODY_FONT, (link.attrs, screen)
            displays = declared_values(link, "display")
            boxes = {"inline-flex", "inline-block", "flex", "block", "inline-grid", "grid"}
            assert displays, (link.attrs, displays)
            assert displays <= boxes, (link.attrs, displays)
            for prop in ("min-height", "min-width"):
                sizes = [_font_px(v) for v in declared_values(link, prop)]
                assert sizes, (link.attrs, prop, sizes)
                assert min(s or 0 for s in sizes) >= TARGET, (link.attrs, prop, sizes)
    assert links


ROOM = {320: 288.0, 375: 343.0, 1440: 1368.0, 1920: 1824.0, 2560: 2400.0}
"""What each screen leaves for the path: its width less the side gutters (16
px on a phone, `clamp(24px, 2.5vw, 48px)` from 720 px), capped at 2400 px.
320 px is the narrowest phone a page is laid out for."""


def _previous(node: Node) -> Node | None:
    siblings = [c for c in node.up().children if isinstance(c, Node)]
    at = siblings.index(node)
    return siblings[at - 1] if at else None


def _picks(selector: str, node: Node) -> bool:
    """`selector` (descendant combinators and at most one `+`) picks `node`."""
    if "+" not in selector:
        return selector_matches(selector, node)
    before, last = (part.strip() for part in selector.rsplit("+", 1))
    previous = _previous(node)
    return selector_matches(last, node) and previous is not None and _picks(before, previous)


def before_width(node: Node, screen: int) -> float:
    """The width of `node`'s `::before` (the path's separator, drawn by the
    stylesheet), CSS px: its content at `node`'s font, its padding and its
    margins; 0 for none. Each property is the last rule's that sets it (a
    later `*::before` that sets only an animation leaves them be)."""
    from tests.test_layout_fit import ADVANCE
    from tests.test_page_top import css_length, font_px, longhands

    sides = ("margin-left", "margin-right", "padding-left", "padding-right")
    said: dict[str, str] = {}
    for floor, selector, body in _rules():
        if floor > screen or not selector.endswith("::before"):
            continue
        if not _picks(selector.removesuffix("::before"), node):
            continue
        content = re.search(r'content\s*:\s*"([^"]*)"', body)
        if content:
            said["content"] = content[1]
        for name, value in re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body):
            said |= {k: v for k, v in longhands(name, value).items() if k in sides}
    if "content" not in said:
        return 0.0
    font = font_px(node, screen)
    width = len(said["content"]) * ADVANCE * font
    return width + sum(css_length(said[side], font, screen) for side in sides if side in said)


def least_width(node: Node, screen: int, room: float) -> float:
    """The least width `node` takes on a line, CSS px (its min-content
    width), in a box `room` px wide, as a browser lays it out: its text at a
    monospace advance and its icons; its `::before`, padding and side
    borders' none; a flex box's items side by side with its column gap,
    or, wrapped (`flex-wrap: wrap`), its widest item; a `white-space:
    nowrap` element whole, else its widest word; and, where it cuts what
    overflows (`overflow: hidden` or `clip`), no wider than its
    `max-width` (a `%` of `room`). A `max-width` that cuts nothing caps
    the box, not what it holds: what overflows it still widens the page."""
    from tests.test_layout_fit import hidden, icon_width, nowrap, text_width
    from tests.test_page_top import box_side, cascaded, css_length, font_px

    if hidden(node):
        return 0.0
    if node.tag == "svg":
        return icon_width(node, screen) if "i" in node.classes() else 0.0
    whole = nowrap(node, screen)

    def text(words: str) -> float:
        parts = [words.strip()] if whole else words.split()
        return max((text_width(node, part, screen) for part in parts), default=0.0)

    items = [
        text(c) if isinstance(c, str) else least_width(c, screen, room)
        for c in node.children
        if not isinstance(c, str) or c.strip()
    ]
    display = cascaded(node, "display", screen) or "inline"
    font = font_px(node, screen)
    if display in ("flex", "inline-flex"):
        if cascaded(node, "flex-wrap", screen) == "wrap":
            inner = max(items, default=0.0)
        else:
            gap = css_length(cascaded(node, "column-gap", screen) or "0", font, screen)
            inner = sum(items) + gap * max(len(items) - 1, 0)
    else:
        inner = max(items, default=0.0) if not whole else sum(items)
    edges = before_width(node, screen) + box_side(node, "padding-left", screen)
    edges += box_side(node, "padding-right", screen)
    width = inner + edges
    cap = cascaded(node, "max-width", screen)
    cuts = cascaded(node, "overflow", screen) in ("hidden", "clip")
    if cap not in (None, "none") and cuts:
        width = min(width, css_length(cap, font, screen, room))
    return width


def test_the_path_wraps_between_crumbs_never_inside_one(board: Board) -> None:  # noqa: F811
    """The path may take more than one line on a phone, but a crumb is never
    broken: the list wraps (`display: flex`, `flex-wrap: wrap`) and each
    crumb stays whole (`white-space: nowrap`, its own or inherited). Its lines
    stand nearer to each other than to what follows the path: they read as
    one heading."""
    from tests.test_layout_fit import nowrap
    from tests.test_page_top import box_side, cascaded, css_length, font_px

    for html in board.pages():
        page = tree(html)
        items = crumbs(page, "a page")
        ol = items[0].up()
        for screen in ROOM:
            assert cascaded(ol, "display", screen) == "flex", screen
            assert cascaded(ol, "flex-wrap", screen) == "wrap", screen
            between = css_length(
                cascaded(ol, "row-gap", screen) or "0", font_px(ol, screen), screen
            )
            assert between < box_side(ol.up(), "margin-bottom", screen), (screen, between)
            for li in items:
                assert nowrap(li, screen), (screen, li.text())


def test_every_crumb_fits_the_screen_separator_gaps_and_badges_included(board: Board) -> None:  # noqa: F811
    """Every alert page scrolled sideways on a phone (395 px of a 375 px
    screen, and of a 320 px one). The check counted a crumb's text and
    icons only: not the separator the stylesheet draws before it ("›" and
    its margin), the h1's gap between its time and its badge, nor the
    badge's padding; and it skipped a group too long for a line instead of
    checking its box. "02:12:48 data" and a "resolved" badge at 22 px were
    379 px in a 343 px line; a hostile 200-character group, cut at the
    line's width, still overflowed it by its separator.

    So each crumb's least width, all of its box counted
    (`least_width`), fits what the screen leaves for the path, at 320 and
    375 px and at every wider screen, on every page of the board (the
    hostile labels' included): the path then never widens the page."""
    for html in board.pages():
        page = tree(html)
        for li in crumbs(page, "a page"):
            for screen, room in ROOM.items():
                width = least_width(li, screen, room)
                assert width <= room + 0.5, (screen, li.text()[:60], round(width, 1), room)


PHONE_PATH = (16.0, 22.0)
"""The path's size on a phone, CSS px: at least the wordmark's, and below
the 22 px it has from 1440 px."""
WIDE_PATH = 22.0
"""The path's size from 1440 px, CSS px."""


def test_the_paths_size_is_fluid_smaller_on_a_phone_and_22_px_from_1440(board: Board) -> None:  # noqa: F811
    """At 22 px on a 375 px phone the path took three lines and 99 px, the
    cards starting 196 px down a 667 px screen, much of it muted crumbs.
    Its size is fluid (`clamp()`, no step at a breakpoint): at least 16 px
    and under 22 on a phone (320 and 375 px), never smaller on a wider
    screen, and 22 px from 1440 px."""
    from tests.test_page_top import cascaded, font_px

    for html in board.pages():
        page = tree(html)
        items = crumbs(page, "a page")
        ol = items[0].up()
        [h1] = page.tagged("h1")
        sizes = {screen: font_px(h1, screen) for screen in ROOM}
        for screen in ROOM:
            said = cascaded(ol, "font-size", screen) or ""
            assert said.startswith("clamp("), (screen, said)
            for li in items:
                assert font_px(li, screen) == sizes[screen], (screen, li.text())
        for screen in (320, 375):
            assert PHONE_PATH[0] <= sizes[screen] < PHONE_PATH[1], (screen, sizes)
        assert list(sizes.values()) == sorted(sizes.values()), sizes
        for screen in (1440, 1920, 2560):
            assert sizes[screen] == WIDE_PATH, (screen, sizes)


# The strip's marks and hatches on a stretched plot.

CENTRED = 1.0
"""How far an icon's centre may stand from where it belongs, CSS px."""


def test_an_event_icon_is_centred_on_its_fact_at_every_width(board: Board) -> None:  # noqa: F811
    """At 2560 px the ✓ at the FIRING → OK boundary stood about 10 px left of
    it, and the bell right of the flame: each icon was placed by its left
    edge, a share of the strip's width (`x - w/2` in its units), so its
    centre missed by w/2 × (stretch - 1) px. At every scale a wide strip is
    shown at, an icon's centre is on its fact's x (a decision and the
    quarantine), and of two at one time the later is an icon's width right
    of it, in px (the delivery): the nudge is the page's, not the plot's."""
    from gregoreo.query.application.alert_page import CHART_WIDTH
    from gregoreo.query.application.strips import episode_strip
    from gregoreo.query.application.svg import plot_x
    from tests.test_status_board import (
        SCALES,
        a_decision_its_delivery_and_a_quarantine,
        event_marks,
        fact_symbol,
        mark_box,
    )

    e, t1, t2 = a_decision_its_delivery_and_a_quarantine(board)
    start, end = t1 - 60_000, t2 + 60_000
    strip = tree(episode_strip(e, start, end, CHART_WIDTH)).tagged("svg")[0]
    x1, x2 = (plot_x(t, start, end, CHART_WIDTH) for t in (t1, t2))
    decision = fact_symbol(e["facts"][0])
    w = float(strip.attrs["font-size"])
    for scale in SCALES:
        centres = {
            symbol: left + width / 2
            for symbol, left, width, _ in (mark_box(m, scale) for m in event_marks(strip))
        }
        expected = {decision: x1 * scale, "mail": x1 * scale + w, "circle-pause": x2 * scale}
        assert centres.keys() == expected.keys(), centres
        for symbol, x in expected.items():
            assert abs(centres[symbol] - x) <= CENTRED, (scale, symbol, centres[symbol], x)


def _pattern_fills(svg: Node) -> list[Node]:
    """Every element of `svg` filled or stroked with a pattern (`url(#…)`)."""
    patterns = {p.attrs.get("id") for p in svg.tagged("pattern")}
    return [
        n
        for n in svg.walk()
        if any(
            (found := re.fullmatch(r"url\(#([\w-]+)\)", n.attrs.get(a, "")))
            and found[1] in patterns
            for a in ("fill", "stroke")
        )
    ]


def test_no_hatch_is_stretched_with_the_plot(board: Board) -> None:  # noqa: F811
    """PENDING's and RESOLVING's hatches and the no-samples band's were filled
    in the stretched plot (`preserveAspectRatio="none"`): on a wide screen
    their 45° lines leaned flat and their spacing grew. On every page no
    element filled with a pattern sits in an SVG that does not keep its
    aspect, and every pattern's tile is in user space
    (`patternUnits="userSpaceOnUse"`, never its box's): its lines keep
    their angle and spacing at every width."""
    from gregoreo.query.application.alert_page import CHART_WIDTH
    from gregoreo.query.application.strips import episode_strip
    from tests.test_strips import fixture_evidence

    hatched = fixture_evidence(
        ("ok", "pending", 100),
        ("pending", "firing", 200),
        ("firing", "resolving", 300),
        ("resolving", "firing", 400),
    )
    # The board's pages (an open chart's no-samples band, the rows' strips)
    # and a strip with PENDING and RESOLVING drawn.
    pages = [*board.pages(), episode_strip(hatched, 0, 500, CHART_WIDTH)]
    filled = 0
    for html in pages:
        root = tree(html)
        for pattern in root.tagged("pattern"):
            assert pattern.attrs.get("patternunits") == "userSpaceOnUse", pattern.attrs
        for svg in root.tagged("svg"):
            if svg.inside(lambda n: n.tag == "svg"):
                continue  # a nested one: its outermost SVG reads it
            for node in _pattern_fills(svg):
                filled += 1
                stretched = [
                    a.attrs.get("class", "") or a.attrs.get("viewbox")
                    for a in node.ancestors()
                    if a.tag == "svg" and a.attrs.get("preserveaspectratio") == "none"
                ]
                assert stretched == [], (node.tag, node.attrs, stretched)
    assert filled >= 3, filled


# A link's target, seen: where an anchor lands, the page says so.

CLEARANCE = 24
"""The least room a target keeps above it when the page scrolls to it, CSS
px (`scroll-margin-top`): the header's line (its 20 px mark, a 24 px
crumb), so a target never lands under it."""
OUTLINE = 2
"""The least width of a target's outline, CSS px (the focus ring's)."""
HIGHLIGHT = 2.0
"""The longest a target's highlight may run, seconds: a flash, not a state."""


def _length(value: str) -> float:
    """A length in CSS px at the page's font (px, em, rem; 0)."""
    found = re.fullmatch(r"(-?\d*\.?\d+)(px|em|rem)?", value.strip())
    assert found is not None, f"a length this test does not read: {value}"
    unit = found[2] or "px"
    return float(found[1]) * {"px": 1, "em": FONT, "rem": ROOT_FONT}[unit]


def _css() -> list[tuple[list[str], str]]:
    return css_blocks(re.sub(r"/\*.*?\*/", "", CSS.read_text(), flags=re.DOTALL))


def _keyframes() -> dict[str, str]:
    """Each `@keyframes` name to its frames' declarations, joined."""
    out: dict[str, str] = {}
    for head, body in _css():
        if head and head[0].startswith("@keyframes"):
            name = head[0].split()[1]
            out[name] = out.get(name, "") + body
    return out


def _picks_targeted(selector: str, node: Node) -> bool:
    """Whether `selector` is `<selector>:target` and its `<selector>` picks
    `node` (a bare `:target` picks any element). Read as the other rules are
    (tag, `.class`, `#id`, `[attr]`, `[attr="v"]`, descendant)."""
    selector = selector.strip()
    if not selector.endswith(":target"):
        return False
    base = selector.removesuffix(":target")
    base = f"{base}*" if not base or base[-1].isspace() else base
    return selector_matches(base.strip(), node)


def _target_rules(node: Node) -> list[tuple[list[str], str]]:
    """Every rule with a selector `<selector>:target` that picks `node`: its
    at-rule heads and its declarations."""
    return [
        (head[:-1], body)
        for head, body in _css()
        if not any(h.startswith("@keyframes") for h in head[:-1])
        and any(_picks_targeted(s, node) for s in head[-1].split(","))
    ]


def _reduced(heads: list[str]) -> bool:
    return any("prefers-reduced-motion" in h and "reduce" in h for h in heads)


def _anchor_targets(board: Board) -> list[tuple[str, Node]]:  # noqa: F811
    """Every element an `<a href="…#id">` of a page of the board lands on,
    with the link that names it."""
    from tests.test_status_board import resolve

    out = []
    for here, html in board.by_path.items():
        for a in tree(html).tagged("a"):
            href = a.attrs.get("href", "")
            if "#" not in href:
                continue
            _, target = resolve(board, here, href)
            if target is not None:
                out.append((href, target))
    return out


def test_where_a_link_lands_is_outlined_and_flashed_once_never_under_the_header(
    board: Board,  # noqa: F811
) -> None:
    """A banner's `LSN 510` scrolled the status page to its fact, and the
    fact looked like every row around it: the reader had to guess which one
    the link meant. Every element an in-page link lands on (`#problems`,
    a fact's `#f-<lsn>` and a decision's `#d-<lsn>`) is picked by a
    `:target` rule, outside any media query, that draws an outline of
    OUTLINE px or more and runs one short highlight (an animation of at
    most HIGHLIGHT s, once, whose keyframes change the background). Under
    `prefers-reduced-motion: reduce` a rule picking it stops the animation,
    and the outline stays (it is not in that block). A rule picking it
    keeps CLEARANCE px above it when the page scrolls there
    (`scroll-margin-top`, or the first value of `scroll-margin`)."""
    found = _anchor_targets(board)
    idents = {target.attrs["id"] for _, target in found}
    assert "problems" in idents, idents
    assert any(i.startswith("f-") for i in idents)
    assert any(i.startswith("d-") for i in idents)
    frames = _keyframes()
    for href, target in found:
        what = (href, target.tag, target.attrs.get("class"))
        rules = _target_rules(target)
        always = [body for heads, body in rules if not heads]
        outlines = [v for body in always for v in _values(body, "outline")]
        assert outlines, (what, "no outline")
        for value in outlines:
            width, *rest = tokens(value)
            assert _length(width) >= OUTLINE, (what, value)
            assert {"solid", "dashed", "dotted", "double"} & set(rest), (what, value)
        animations = [v for body in always for v in _values(body, "animation")]
        assert animations, (what, "no highlight")
        for value in animations:
            parts = tokens(value)
            names = [p for p in parts if p in frames]
            assert len(names) == 1, (what, value, sorted(frames))
            assert re.search(r"background(?:-color)?\s*:", frames[names[0]]), frames[names[0]]
            times = [p for p in parts if re.fullmatch(r"\d*\.?\d+m?s", p)]
            assert times, (what, value)
            seconds = float(re.sub(r"m?s$", "", times[0])) / (1000 if "ms" in times[0] else 1)
            assert 0 < seconds <= HIGHLIGHT, (what, value)
            counts = [p for p in parts if p == "infinite" or re.fullmatch(r"\d+", p)]
            assert counts in ([], ["1"]), (what, value)
        stopped = [
            body
            for head, body in _css()
            if _reduced(head[:-1])
            and any(
                selector_matches(s.strip(), target) or _picks_targeted(s, target)
                for s in head[-1].split(",")
            )
        ]
        assert any(re.search(r"animation\s*:\s*none", body) for body in stopped), what
        assert not any(_reduced(heads) for heads, body in rules if _values(body, "outline")), what
        margins = [v for body in always for v in _values(body, "scroll-margin-top")]
        margins += [tokens(v)[0] for body in always for v in _values(body, "scroll-margin")]
        margins += list(declared_values(target, "scroll-margin-top"))
        margins += [tokens(v)[0] for v in declared_values(target, "scroll-margin")]
        assert margins, (what, margins)
        assert min(_length(m) for m in margins) >= CLEARANCE, (what, margins)


# The alert page under its chart: no legend; its timeline beside its definition.


def test_an_alert_pages_strip_has_no_legend(board: Board) -> None:  # noqa: F811
    """The legend under the strip said again what each icon's and each
    segment's own title says (tests/test_status_board.py pins those), and
    pushed the page down by two rows. No alert page has one outside its
    marble diagrams: no `[data-legend]`, no `.legend`, no
    `[data-legend-group]`. A marble diagram's legend is required
    (tests/test_vocabulary.py): it explains the notation's codes, which no
    title on the page does."""

    def outside_marbles(found: list[Node]) -> list[Node]:

        def marble(n: Node) -> bool:
            return n.tag == "figure" and "marble" in n.classes()

        return [n for n in found if not marble(n) and not n.inside(marble)]

    for alert in board.alerts:
        page = tree(alert["html"])
        assert outside_marbles(page.having("data-legend")) == [], alert["check"]
        assert outside_marbles(page.having("data-legend-group")) == [], alert["check"]
        legends = page.all(lambda n: "legend" in n.classes())
        assert outside_marbles(legends) == [], alert["check"]


TIMELINE_HEADING = "timeline"
"""The left column's visible heading. The glossary's term is "Episode
timeline" (the episode's facts in order, as the status page's shard
timeline holds the shard's), and the hook `#episode-timeline` keeps it;
on the episode's own page "episode" says nothing the page does not."""


def _alert_pages(board: Board, tmp_path: Path) -> list[tuple[EvidenceAnswer, str]]:  # noqa: F811
    """Each alert page of the board, and one whose version changed inside
    the episode (hot at 0.9 opens it, hot at 0.8 takes over), with its
    evidence."""
    from gregoreo.query.application.alert_page import episode_page
    from gregoreo.query.application.chart import ChartAnswer
    from tests.test_status_board import two_versions

    two = two_versions(tmp_path)
    chart: ChartAnswer = {
        "series": None,
        "start": 0,
        "end": 400_000,
        "points": [(1_000, 0.95), (2_000, 0.5)],
        "beyond_retention": False,
        "note": None,
    }
    return [(a["evidence"], a["html"]) for a in board.alerts] + [
        (two, episode_page(two, chart, unsent=()))
    ]


def test_an_alert_page_sets_its_episode_timeline_beside_the_checks_definition(
    board: Board,  # noqa: F811
    tmp_path: Path,
) -> None:
    """Under the chart and the strip, after the marble diagrams (full width
    until the replay's stepper takes their place), one group of two
    columns: `section#episode-timeline` (its heading TIMELINE_HEADING, the
    episode's facts in audit order, each row's title opening with its
    `LSN n`), then `section#definitions` (its heading "definition…"): the
    definition of each version the episode ran under, open, never a
    collapsed `<details>`. Each version is an element with
    `data-identity="<name@version>"`, in the evidence's order; its
    definition is a `<pre>` whose text is that definition's JSON (or, when
    none is recorded, its note). When a config changed the version inside
    the episode, each version shows that change's `LSN n`."""
    pages = _alert_pages(board, tmp_path)
    changed = 0
    for e, html in pages:
        what = (e["check"], e["group"], e["opened"]["lsn"])
        main = main_of(tree(html))
        marbles = main.by_id("marbles")
        groups = [
            g
            for g in main.all(lambda n: "columns" in n.classes())
            if g is not marbles and not g.inside(lambda n: n.attrs.get("id") == "marbles")
        ]
        group = one(groups, f".columns outside #marbles on {what}")
        columns = [c for c in group.children if isinstance(c, Node) and "column" in c.classes()]
        assert [_sections(c) for c in columns] == [["episode-timeline"], ["definitions"]], what
        order = list(main.walk())
        assert order.index(marbles) < order.index(group), what
        assert _outside_groups(marbles), what

        timeline = main.by_id("episode-timeline")
        heading = one(timeline.tagged("h2"), "h2").text().lower()
        assert heading.startswith(TIMELINE_HEADING), heading
        assert "episode" not in heading, heading
        rows = [li for ol in timeline.tagged("ol") for li in ol.children if isinstance(li, Node)]
        assert [r.attrs.get("title", "").split(" ·")[0] for r in rows] == [
            f"LSN {f['lsn']}" for f in e["facts"]
        ], what

        definitions = main.by_id("definitions")
        heading = one(definitions.tagged("h2"), "h2").text().lower()
        assert heading.startswith("definition"), heading
        assert definitions.tagged("details") == [], what
        versions = definitions.having("data-identity")
        assert [v.attrs["data-identity"] for v in versions] == list(e["definitions"]), what
        changes = [
            f["lsn"]
            for f in e["facts"]
            # Only an episode's config row has a change: the key tells it apart.
            if "change" in f and f["change"]["from"] != f["change"]["to"]
        ]
        changed += bool(changes)
        for version in versions:
            entry = e["definitions"][version.attrs["data-identity"]]
            if entry["definition"] is None:
                assert entry["note"] is not None
                assert entry["note"] in version.text(), (what, version.text())
            else:
                pre = one(version.tagged("pre"), "pre")
                text = "".join(c for c in pre.children if isinstance(c, str))
                assert json.loads(text) == entry["definition"], (what, text)
            for lsn in changes:
                assert re.search(rf"\bLSN {lsn}\b", version.text()), (what, version.text())
    assert changed, "no version change inside an episode"


def test_the_episode_timeline_is_a_glossary_term() -> None:
    """The page's names are the glossary's (one language): the episode
    timeline is defined there, beside the shard timeline."""
    from tests.test_status_board import ROOT

    glossary = (ROOT / "docs" / "glossary.md").read_text()
    assert re.search(r"^\*\*Episode timeline\b", glossary, flags=re.MULTILINE), "no glossary entry"


def test_a_stretched_plot_is_no_image_of_its_own(board: Board) -> None:  # noqa: F811
    """The stretched inner `<svg>` of a chart and of a strip was exposed as an
    unnamed image wrapping the strip's segments (`group > img: > img "OK
    before LSN …"`): a picture with no name, whose named parts an image's
    presentational children may hide. Every stretched plot of every alert
    page, wide and phone, says it is only a container (`role="none"`), so
    the segments' and marks' own images are the strip's children."""
    plots = 0
    for alert in board.alerts:
        page = tree(alert["html"])
        for kind in ("chart", "strip"):
            for svg in page.by_id(kind).walk():
                if svg.tag == "svg" and _stretched(svg):
                    plots += 1
                    assert svg.attrs.get("role") == "none", (alert["check"], kind, svg.attrs)
    assert plots >= 4 * len(board.alerts), plots
