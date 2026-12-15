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

import re

from tests.board_tools import Node, css_blocks, one, tree
from tests.test_status_board import (
    CSS,
    PHONE,
    PHONE_CONTENT,
    _declared,
    _selector_matches,
    board,  # noqa: F401  (the module's fixture)
    main_of,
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


def _rules() -> list[tuple[int, str, str]]:
    """Every rule of shard.css, one per selector: the least screen width it
    applies from (its `@media (min-width: Npx)`, 0 outside one), its
    selector and its declarations. Keyframes are not rules of the page."""
    out = []
    for head, body in css_blocks(CSS.read_text()):
        if any(h.startswith("@keyframes") for h in head[:-1]):
            continue
        floors = [int(n) for h in head[:-1] for n in re.findall(r"min-width\s*:\s*(\d+)px", h)]
        for selector in head[-1].split(","):
            out.append((max(floors, default=0), selector.strip(), body))
    return out


def _values(body: str, prop: str) -> list[str]:
    return [v.strip() for v in re.findall(rf"(?<![-\w]){prop}\s*:\s*([^;]+)", body)]


def _picking(node: Node) -> list[tuple[int, str, str]]:
    return [rule for rule in _rules() if _selector_matches(rule[1], node)]


def _tokens(value: str) -> list[str]:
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
    return _tokens(call[call.index("(") + 1 : call.rindex(")")])


def _px(length: str, box: float) -> float:
    """A length in CSS px, in a box `box` px wide (`%`, `min()`, `max()`,
    `em` at the page's font, `rem`, `ch`)."""
    if length.startswith(("min(", "max(")):
        resolved = [_px(arg, box) for arg in _inner(length)]
        return min(resolved) if length.startswith("min(") else max(resolved)
    found = re.fullmatch(r"(\d+(?:\.\d+)?)(px|%|em|rem|ch)?", length)
    assert found is not None, f"a length this test does not read: {length}"
    number, unit = float(found[1]), found[2] or "px"
    scale = {"px": 1, "%": box / 100, "em": FONT, "rem": ROOT_FONT, "ch": CH}
    return number * scale[unit]


def _intrinsic_min(value: str) -> str | None:
    """`<min>` of `repeat(auto-fit | auto-fill, minmax(<min>, …))`, the whole
    template; None for any other template."""
    tracks = _tokens(value)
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
    for track in _tokens(value):
        if track.startswith("["):
            continue  # a line name
        if track.startswith("repeat("):
            n, *inner = _inner(track)
            count += int(n) * _fixed_tracks(" ".join(inner))
        else:
            count += 1
    return count


def _three_pages(board) -> dict[str, str]:  # noqa: F811
    return {
        "board": board.shard_html,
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


def test_no_page_is_capped_narrower_than_a_very_wide_screen(board):  # noqa: F811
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
                parts = _tokens(value)
                out.append((floor, selector, parts[1::2] if len(parts) > 1 else parts))
            for side in ("inline", "left", "right"):
                for value in _values(body, f"{prop}-{side}"):
                    out.append((floor, selector, _tokens(value)))
    return out


def test_the_side_gutter_grows_to_48_px_and_a_phone_keeps_16(board):  # noqa: F811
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
        assert phone and max(phone) <= PHONE_GUTTER, (kind, found)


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


def test_the_board_puts_checks_and_open_alerts_beside_the_timeline(board):  # noqa: F811
    """One group of two columns: the checks and the open alerts, then the
    shard timeline. The problem banners stay above it, the whole width:
    impact first."""
    main = main_of(tree(board.shard_html))
    columns = one(_groups(main), ".columns groups")
    assert [_sections(c) for c in columns] == [["checks", "open-alerts"], ["timeline"]]
    for ident in ("problems", "reader-problem"):
        assert _outside_groups(main.by_id(ident)), ident


def test_a_check_page_puts_definitions_and_facts_beside_series_and_episodes(board):  # noqa: F811
    main = main_of(tree(board.checks["hot"][1]))
    columns = one(_groups(main), ".columns groups")
    assert [_sections(c) for c in columns] == [["series", "episodes"], ["definitions", "audit"]]
    assert _outside_groups(one(main.tagged("h1"), "h1"))


def _caption(figure: Node) -> str:
    return one(figure.tagged("figcaption"), "figcaption").tagged("span")[0].text()


def test_an_alert_page_sets_its_marble_diagrams_side_by_side_under_a_full_width_chart(
    board,  # noqa: F811
):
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


def _containers(board) -> list[tuple[str, Node]]:  # noqa: F811
    """Every group and every row of cards on the three pages."""
    return [
        (kind, node)
        for kind, html in _three_pages(board).items()
        for node in tree(html).all(lambda n: {"columns", "cards"} & n.classes())
    ]


def test_groups_and_cards_flow_into_as_many_columns_as_fit(board):  # noqa: F811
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
        what = (kind, node.attrs.get("class"), node.parent.attrs.get("id"))
        assert any("grid" in _values(body, "display") for _, _, body in rules), what
        templates = [v for _, _, body in rules for v in _values(body, "grid-template-columns")]
        intrinsic = [_intrinsic_min(v) for v in templates]
        assert any(m is not None for m in intrinsic), (what, templates)
        for value, least in zip(templates, intrinsic, strict=True):
            if least is None:
                assert _fixed_tracks(value) == 1, (what, value)
                continue
            phone = _px(least, PHONE_CONTENT)
            assert PHONE_CONTENT / 2 < phone <= PHONE_CONTENT, (what, value, phone)
            assert 2 * _px(least, WIDE_CONTENT) < WIDE_CONTENT, (what, value)
        assert not any(_values(body, "grid-auto-flow") for _, _, body in rules), what


# No cramping.


def test_an_lsn_link_and_a_time_never_wrap_inside_themselves(board):  # noqa: F811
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
                assert _declared(a, "white-space") == {"nowrap"}, (a.attrs, a.text())
        for time in page.tagged("time"):
            times += 1
            assert _declared(time, "white-space") == {"nowrap"}, time.attrs
    assert links and times and cards, (links, times, cards)
