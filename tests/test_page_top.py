"""The top of a page has a hierarchy: a header bar, then the way back, then
the page's own heading, then its content. Pinned because at 1440 px the
alert page stacked its header, breadcrumb, h1 and cards in 84 px, with
gaps of 0, 8 and 8 px and type of 13 to 16 px: nothing said where to look
first, and the check's name stood twice, in the breadcrumb and in the h1.

- **The header bar**, on every page: the logo about 28 px high and the
  wordmark at 16 px, "as of LSN n" right after them as muted meta
  (`[logo] gregoreo · as of LSN 767`), a bar with padding above and below
  and a rule under it.
- **The path is the heading**: the breadcrumb and the h1 are one
  line, `status › <check> › <group> › <opened> <state>`, whose last crumb
  is the h1. The alert page's h1 names the episode, not the check: its
  opening time and its state chip. The check is named once above the
  chart, as a crumb. The check page's h1 is the check's name.
- **Size**: the path at heading size, 20 to 24 px from 1440 px and
  smaller on a phone (at least 16 px); nothing else above the
  chart as large as the h1; the logo and the h1 larger than the cards' text.
- **Rhythm**: at least 24 px from the path to the cards.

There is no browser here: the geometry is computed from the markup and
the parsed stylesheet, at each screen width the explorer is checked at
(the rules of every `@media (min-width)` up to it), as the other layout
tests read it (tests/test_page_layout.py). A vertical gap is the block
layout's: the margins that meet collapse (the largest positive plus the
most negative) through a block with no padding or border on that side,
and add in a flex or grid parent, with its row gap.
"""

import functools
import re
from collections.abc import Callable

from tests.board_tools import Node, one, tree
from tests.test_page_layout import rules_for, tokens
from tests.test_status_board import (
    Board,
    board,  # noqa: F401  (the module's fixture)
    main_of,
    selector_matches,
    selector_steps,
)

SCREENS = (375, 1440, 1920, 2560)
"""The widths the explorer is checked at: a phone, a laptop, a wide screen
and a dashboard's."""
ROOT_FONT = 16.0
"""A browser's root font size, CSS px: what a `rem` is."""
LOGO = 24.0
"""The least height of the header's logo, CSS px (about 28 is meant)."""
WORDMARK = 16.0
"""The least size of the wordmark beside it, CSS px."""
BAR_PADDING = 12.0
"""The least padding above and below the header bar's content, CSS px."""
RULE = (1.0, 2.0)
"""The width of the rule under the header bar, CSS px: a hairline."""
H1 = (20.0, 24.0)
"""The h1's font size from 1440 px, CSS px, least and most."""
PHONE_H1 = 16.0
"""The least size of the h1 on a phone, CSS px: the path is smaller there
(a 22 px path took three lines and 99 px of a 375 px screen), and no
smaller than the wordmark."""
TO_CONTENT = 24.0
"""The least gap from the path to the cards, CSS px; the most is twice that:
further, they no longer read as the path's, and leave a phone's first screen."""
MARK_RATIO = 98 / 88
"""The logo's own width over its height (static/mark-dark.svg's viewBox):
drawn larger, it keeps its shape."""
RATIO_SLACK = 0.05

UA_FONT = {"h1": "2em", "h2": "1.5em"}
"""A browser's own font sizes for elements no rule sizes."""
UA_MARGIN = {"h1": "0.67em", "h2": "0.83em", "p": "1em", "ul": "1em", "ol": "1em"}
"""A browser's own top and bottom margins for elements no rule sets."""
BLOCKS = {"html", "body", "header", "main", "nav", "section", "div", "h1", "h2", "p", "ol", "ul"}
"""The elements a browser lays out as blocks when no rule says otherwise."""
OWN_CONTEXT = {"flex", "grid", "inline-flex", "inline-grid", "flow-root", "inline-block"}
"""Displays whose box keeps its children's margins inside it."""
LINE_STYLES = {"solid", "dashed", "dotted", "double", "groove", "ridge", "inset", "outset"}


# The cascade, at one screen width.


@functools.cache
def specificity(selector: str) -> tuple[int, int, int]:
    return (
        len(re.findall(r"#[\w-]+", selector)),
        len(re.findall(r"\.[\w-]+|\[[^\]]*\]", selector)),
        len(re.findall(r"(?:^|\s)[a-zA-Z]", selector)),
    )


def _box(name: str, value: str) -> dict[str, str]:
    """A margin or padding shorthand's or logical property's sides."""
    base, _, rest = name.partition("-")
    parts = tokens(value)
    if rest == "":
        spread: dict[int, Callable[[list[str]], tuple[str, ...]]] = {
            1: lambda p: (p[0], p[0], p[0], p[0]),
            2: lambda p: (p[0], p[1], p[0], p[1]),
            3: lambda p: (p[0], p[1], p[2], p[1]),
            4: tuple,
        }
        top, right, bottom, left = spread[len(parts)](parts)
        return {
            f"{base}-top": top,
            f"{base}-right": right,
            f"{base}-bottom": bottom,
            f"{base}-left": left,
        }
    sides = {
        "block": ("top", "bottom"),
        "inline": ("left", "right"),
        "block-start": ("top",),
        "block-end": ("bottom",),
        "inline-start": ("left",),
        "inline-end": ("right",),
    }.get(rest, (rest,))
    if len(sides) == 2:
        first, second = parts[0], parts[1] if len(parts) > 1 else parts[0]
        return {f"{base}-{sides[0]}": first, f"{base}-{sides[1]}": second}
    return {f"{base}-{sides[0]}": value.strip()}


def _font_size_of(value: str) -> str:
    """The size in a `font` shorthand (`13px/1.5 ui-monospace, …`)."""
    if value.strip() in ("inherit", "initial", "unset"):
        return "inherit"
    for token in value.split(",")[0].split():
        size = token.split("/")[0]
        if re.fullmatch(r"[\d.]+(?:px|em|rem|%|vw)|(?:clamp|min|max)\(.*\)", size):
            return size
    raise AssertionError(f"a font shorthand this test does not read: {value}")


def longhands(name: str, value: str) -> dict[str, str]:
    """What one declaration sets, by the longhands this file reads."""
    if name in ("margin", "padding") or re.fullmatch(r"(?:margin|padding)-[\w-]+", name):
        return _box(name, value)
    if name == "font":
        return {"font-size": _font_size_of(value)}
    border = {
        "border": ("top", "bottom"),
        "border-block": ("top", "bottom"),
        "border-top": ("top",),
        "border-block-start": ("top",),
        "border-bottom": ("bottom",),
        "border-block-end": ("bottom",),
    }
    if name in border:
        return {f"border-{side}": value.strip() for side in border[name]}
    if name == "gap":
        row, *column = tokens(value)
        return {"row-gap": row, "column-gap": (column or [row])[0]}
    return {name: value.strip()}


@functools.cache
def declared(body: str) -> dict[str, list[tuple[int, str]]]:
    """What a rule's declarations set: for each longhand, the place and the
    value of each declaration that sets it. Read once per rule."""
    said: dict[str, list[tuple[int, str]]] = {}
    for place, (name, value) in enumerate(re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body)):
        for prop, found in longhands(name, value.replace("!important", "").strip()).items():
            said.setdefault(prop, []).append((place, found))
    return said


def cascaded(node: Node, prop: str, screen: int) -> str | None:
    """The value the stylesheet's rules give `node`'s `prop` at `screen`
    px (by specificity, then order); None when no rule sets it."""
    best = None
    for order, floor, selector, body in rules_for(node):
        # The selector is read before the rule is passed over for not setting
        # `prop`: one the cascade cannot read is refused whatever it sets.
        if floor > screen or selector_steps(selector) is None:
            continue
        said = declared(body).get(prop)
        if said is None or not selector_matches(selector, node):
            continue
        for place, found in said:
            rank = (specificity(selector), order, place)
            if best is None or rank >= best[0]:
                best = (rank, found)
    return None if best is None else best[1]


CH = 0.6
"""A `ch` of the page's monospace font, em: its "0"'s advance (Menlo's and
SF Mono's)."""


def _commas(value: str) -> list[str]:
    """`value` split at its top-level commas (none inside brackets)."""
    out, depth, current = [], 0, ""
    for char in value:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth == 0 and char == ",":
            out.append(current)
            current = ""
        else:
            current += char
    return [*out, current]


def css_length(value: str, em: float, screen: int, box: float | None = None) -> float:
    """A length in CSS px: px, `em` (of `em` px), `rem`, `ch`, `%` (of `box`
    px, else of `em`, for a font size), `vw`, a sum or difference of those
    (`a + b`, `a - b`), and `calc()`, `clamp()`, `min()`, `max()` of them."""
    value = value.strip()
    call = re.fullmatch(r"(calc|clamp|min|max)\((.*)\)", value)
    if call is not None:
        args = [css_length(a, em, screen, box) for a in _commas(call[2])]
        if call[1] == "calc":
            return args[0]
        if call[1] == "clamp":
            return max(args[0], min(args[1], args[2]))
        return min(args) if call[1] == "min" else max(args)
    terms = tokens(value)
    if len(terms) > 1:
        total = css_length(terms[0], em, screen, box)
        for sign, term in zip(terms[1::2], terms[2::2], strict=True):
            assert sign in ("+", "-"), f"a length this test does not read: {value}"
            total += (1 if sign == "+" else -1) * css_length(term, em, screen, box)
        return total
    if value in ("0", "auto"):
        return 0.0
    found = re.fullmatch(r"(-?\d*\.?\d+)(px|em|rem|ch|%|vw)", value)
    assert found is not None, f"a length this test does not read: {value}"
    percent = (em if box is None else box) / 100
    scale = {"px": 1, "em": em, "rem": ROOT_FONT, "ch": CH * em, "%": percent, "vw": screen / 100}
    return float(found[1]) * scale[found[2]]


def font_px(node: Node, screen: int) -> float:
    """`node`'s font size in CSS px at `screen` px, inherited when no rule sets it."""
    if node.parent is None:
        return ROOT_FONT
    parent = font_px(node.parent, screen)
    value = cascaded(node, "font-size", screen) or UA_FONT.get(node.tag)
    if value is None or value == "inherit":
        return parent
    return css_length(value, parent, screen)


def _display(node: Node, screen: int) -> str:
    return cascaded(node, "display", screen) or ("block" if node.tag in BLOCKS else "inline")


def box_side(node: Node, prop: str, screen: int) -> float:
    """A margin or padding side of `node`, CSS px."""
    value = cascaded(node, prop, screen)
    if value is None:
        value = UA_MARGIN.get(node.tag, "0") if prop.startswith("margin") else "0"
    return css_length(value, font_px(node, screen), screen)


def _rule_width(node: Node, side: str, screen: int) -> float:
    """The width of `node`'s border on `side` (top, bottom), CSS px; 0 for none."""
    value = cascaded(node, f"border-{side}", screen)
    if value is None:
        return 0.0
    parts = tokens(value)
    if not LINE_STYLES & set(parts):
        return 0.0
    keywords = {"thin": 1.0, "medium": 3.0, "thick": 5.0}
    for part in parts:
        if part in keywords:
            return keywords[part]
        if re.fullmatch(r"[\d.]+px", part):
            return css_length(part, font_px(node, screen), screen)
    return keywords["medium"]  # a style with no width is drawn medium


def _elements(node: Node) -> list[Node]:
    return [c for c in node.children if isinstance(c, Node)]


def _edge_margins(node: Node, side: str, screen: int) -> list[float]:
    """The margins that meet at `node`'s `side` (top, bottom): its own, and
    its first (last) child's, through a block with no padding or border there."""
    out = [box_side(node, f"margin-{side}", screen)]
    kids = _elements(node)
    if (
        kids
        and _display(node, screen) == "block"
        and box_side(node, f"padding-{side}", screen) == 0
        and _rule_width(node, side, screen) == 0
    ):
        out += _edge_margins(kids[0] if side == "top" else kids[-1], side, screen)
    return out


def gap(above: Node, below: Node, screen: int) -> float:
    """The vertical gap between two consecutive sibling blocks, CSS px."""
    parent = above.up()
    siblings = _elements(parent)
    assert below.parent is parent, (above.tag, below.tag)
    assert siblings.index(below) == siblings.index(above) + 1, (above.tag, below.tag)
    shown = _display(parent, screen)
    if shown in ("flex", "grid", "inline-flex", "inline-grid"):
        row_gap = cascaded(parent, "row-gap", screen) or "0"
        own = box_side(above, "margin-bottom", screen) + box_side(below, "margin-top", screen)
        return own + css_length(row_gap, font_px(parent, screen), screen)
    margins = _edge_margins(above, "bottom", screen) + _edge_margins(below, "top", screen)
    return max([m for m in margins if m > 0], default=0.0) + min(
        [m for m in margins if m < 0], default=0.0
    )


# The pages.


def _pages(board: Board) -> dict[str, str]:  # noqa: F811
    return {
        "board": board.status_html,
        **{f"check {name}": html for name, (_, html) in board.checks.items()},
        **{f"alert {i}": a["html"] for i, a in enumerate(board.alerts)},
    }


def _header(page: Node) -> Node:
    return one(page.tagged("header"), "header")


def _logo(header: Node) -> Node:
    home = one([a for a in header.tagged("a") if "home" in a.classes()], "a.home")
    return one(home.tagged("img"), "logos")


def _logo_box(logo: Node, screen: int) -> tuple[float, float]:
    """The logo's drawn width and height, CSS px: a rule's px, else its
    attribute; `auto` on one side keeps the other's ratio."""
    sizes = {}
    for side in ("width", "height"):
        value = cascaded(logo, side, screen)
        sizes[side] = None if value in (None, "auto") else css_length(value, 13, screen)
    width, height = sizes["width"], sizes["height"]
    declared_auto = {s for s in ("width", "height") if cascaded(logo, s, screen) == "auto"}
    if width is None and "width" not in declared_auto:
        width = float(logo.attrs["width"])
    if height is None and "height" not in declared_auto:
        height = float(logo.attrs["height"])
    if width is None:
        assert height is not None, "a logo auto in both directions"
        width = height * float(logo.attrs["width"]) / float(logo.attrs["height"])
    if height is None:
        height = width * float(logo.attrs["height"]) / float(logo.attrs["width"])
    return width, height


def test_the_header_bar_carries_a_logo_about_28_px_and_a_16_px_wordmark(board: Board) -> None:  # noqa: F811
    """The logo was 22 × 20 px and the wordmark the body's 13 px, the same
    size as the breadcrumb under them. On every page, at every width: the
    logo at least LOGO px high, its shape kept, and the wordmark (`<b>` in
    the home link) at least WORDMARK px."""
    for kind, html in _pages(board).items():
        header = _header(tree(html))
        logo = _logo(header)
        [wordmark] = [b for b in header.tagged("b") if b.inside(lambda n: "home" in n.classes())]
        assert wordmark.text() == "gregoreo", (kind, wordmark.text())
        for screen in SCREENS:
            width, height = _logo_box(logo, screen)
            assert height >= LOGO, (kind, screen, width, height)
            assert abs(width / height - MARK_RATIO) <= RATIO_SLACK * MARK_RATIO, (
                kind,
                screen,
                width,
                height,
            )
            assert font_px(wordmark, screen) >= WORDMARK, (kind, screen, font_px(wordmark, screen))


def _meta(header: Node) -> Node:
    """The header's child that says which LSN the page is as of."""
    return one(
        [c for c in _elements(header) if re.search(r"\bLSN \d+$", c.text())],
        "LSN meta in the header",
    )


def _pushed_right(node: Node, screen: int) -> bool:
    return "auto" in (
        cascaded(node, "margin-left", screen),
        cascaded(node, "margin-inline-start", screen),
    )


AS_OF = re.compile(r"(?:· )?as of LSN \d+")
"""The meta's words on a check or an alert page: "as of LSN n", after a
separator the markup or the stylesheet draws."""


def test_the_header_says_as_of_which_lsn_right_after_the_wordmark(board: Board) -> None:  # noqa: F811
    """`[logo] gregoreo · as of LSN 767`. On the check and alert pages
    the element right after the home link says "as of LSN n"; on every
    page, at every width, the header is a flex row and nothing from the
    home link to the LSN is pushed right (no left margin of `auto`): the
    LSN sits beside the name, drawn muted as meta."""
    for kind, html in _pages(board).items():
        header = _header(tree(html))
        meta = _meta(header)
        kids = _elements(header)
        between = kids[: kids.index(meta) + 1]
        if not kind.startswith("board"):
            assert kids.index(meta) == 1, (kind, [k.attrs for k in kids])
            assert AS_OF.fullmatch(meta.text()), (kind, meta.text())
        for screen in SCREENS:
            assert _display(header, screen) == "flex", (kind, screen, _display(header, screen))
            assert not any(_pushed_right(n, screen) for n in between), (
                kind,
                screen,
                [n.attrs for n in between],
            )
            colour = next(
                (
                    c
                    for c in (
                        cascaded(n, "color", screen)
                        for n in (meta, *meta.ancestors())
                        if n.tag != "#document"
                    )
                    if c
                ),
                None,
            )
            assert colour == "var(--muted)", (kind, screen, colour)


def test_the_header_bar_is_padded_and_ruled_off_from_the_page(board: Board) -> None:  # noqa: F811
    """The header had no padding and no line under it: the breadcrumb sat
    right under the logo. At every width: at least BAR_PADDING px above
    and below its content (`padding-block`, so its left edge stays the
    page's, tests/test_page_layout.py), and a hairline rule under it."""
    for kind, html in _pages(board).items():
        header = _header(tree(html))
        for screen in SCREENS:
            for side in ("top", "bottom"):
                assert box_side(header, f"padding-{side}", screen) >= BAR_PADDING, (
                    kind,
                    screen,
                    side,
                )
            width = _rule_width(header, "bottom", screen)
            assert RULE[0] <= width <= RULE[1], (kind, screen, width)


# The alert page's heading: the episode.


def _check_mentions(text: str, check: str) -> int:
    return len(re.findall(rf"(?<![\w-]){re.escape(check)}(?![\w-])", text))


def _above_chart(page: Node) -> list[Node]:
    """Every element of the page's body before its chart, in document order."""
    body = one(page.tagged("body"), "body")
    order = list(body.walk())
    return order[: order.index(page.by_id("chart"))]


def _own_text(node: Node) -> str:
    if node.tag in ("title", "script", "style"):
        return ""
    return " ".join(c for c in node.children if isinstance(c, str)).strip()


def test_an_alert_pages_h1_names_the_episode_by_its_opening_and_state(board: Board) -> None:  # noqa: F811
    """The h1 said "cpu_high · (one group)", the check the breadcrumb had
    just named. It names the episode: its opening time (a `<time>` of the
    opening's moment) and its state chip, never the check. Above the chart
    the check is named once, in the breadcrumb."""
    from gregoreo.facts.domain.status_json import iso_time

    for alert in board.alerts:
        page = tree(alert["html"])
        e = alert["evidence"]
        h1 = one(main_of(page).tagged("h1"), "h1")
        [time] = h1.tagged("time")
        assert time.attrs["datetime"] == iso_time(e["opened"]["at"]), (time.attrs, e["opened"])
        assert h1.having("data-badge"), h1.text()
        assert _check_mentions(h1.text(), e["check"]) == 0, h1.text()
        said = sum(_check_mentions(_own_text(n), e["check"]) for n in _above_chart(page))
        crumbs = one(page.having("aria-label", "breadcrumb"), "breadcrumbs")
        assert said == 1 == _check_mentions(crumbs.text(), e["check"]), (e["check"], said)


def test_a_check_pages_h1_still_names_the_check(board: Board) -> None:  # noqa: F811
    for name, (_, html) in board.checks.items():
        h1 = one(main_of(tree(html)).tagged("h1"), "h1")
        assert _check_mentions(h1.text(), name) == 1, (name, h1.text())


def _layers(page: Node) -> tuple[Node, Node, Node, Node]:
    """The alert page's top, in order: the header, the path (the breadcrumb,
    whose last crumb holds the h1) and the cards, `main`'s first two
    children."""
    header, main = _header(page), main_of(page)
    nav = one(page.having("aria-label", "breadcrumb"), "breadcrumbs")
    h1 = one(main.tagged("h1"), "h1")
    assert h1.inside(lambda n: n is nav), "the h1 is not on the path"
    cards = one([n for n in main.walk() if "cards" in n.classes()], ".cards")
    assert _elements(main)[:2] == [nav, cards], [n.tag for n in _elements(main)[:2]]
    body = _elements(header.up())
    assert body.index(main) == body.index(header) + 1, [n.tag for n in body]
    order = list(page.walk())
    assert order.index(cards) < order.index(page.by_id("chart"))
    return header, nav, h1, cards


def test_an_alert_pages_path_is_the_largest_text_above_the_chart(board: Board) -> None:  # noqa: F811
    """At 16 px the h1 was the size of the wordmark and barely above the
    cards' 13. At every width the path is one heading: the h1 and every
    crumb's text H1 px (from PHONE_H1 on a phone), no crumb larger than
    the h1; any other text above
    the chart (the header's, the cards') smaller than the h1; the logo
    and the h1 larger than the cards' text."""
    for i, alert in enumerate(board.alerts):
        page = tree(alert["html"])
        _, nav, h1, cards = _layers(page)
        logo = _logo(_header(page))
        texts = [n for n in _above_chart(page) if _own_text(n)]
        on_path = [n for n in texts if nav in (n, *n.ancestors())]
        others = [n for n in texts if nav not in (n, *n.ancestors())]
        card_texts = [n for n in others if cards in n.ancestors()]
        assert card_texts, i
        assert on_path, i
        for screen in SCREENS:
            size = font_px(h1, screen)
            least = H1[0] if screen >= 1440 else PHONE_H1
            assert least <= size <= H1[1], (i, screen, size)
            for node in on_path:
                if h1 in (node, *node.ancestors()):
                    continue
                crumb = font_px(node, screen)
                assert least <= crumb <= size, (i, screen, _own_text(node), crumb)
            for node in others:
                assert font_px(node, screen) < size, (
                    i,
                    screen,
                    node.tag,
                    node.attrs,
                    _own_text(node),
                )
            largest_card = max(font_px(n, screen) for n in card_texts)
            assert _logo_box(logo, screen)[1] > largest_card, (i, screen, largest_card)


def test_an_alert_pages_top_is_in_order_without_overlap_and_with_its_rhythm(board: Board) -> None:  # noqa: F811
    """At every width the layers come in order (header, path, cards) in the
    flow (none taken out of it, none moved), with no negative gap, and from
    TO_CONTENT px to twice that from the path to the cards."""
    for i, alert in enumerate(board.alerts):
        page = tree(alert["html"])
        header, nav, h1, cards = _layers(page)
        main = main_of(page)
        for screen in SCREENS:
            for node in (header, main, nav, h1, cards):
                assert cascaded(node, "position", screen) not in ("absolute", "fixed"), (
                    i,
                    screen,
                    node.tag,
                )
                assert cascaded(node, "transform", screen) in (None, "none"), (i, screen, node.tag)
            assert gap(header, main, screen) >= 0, (i, screen, gap(header, main, screen))
            to_cards = gap(nav, cards, screen)
            assert TO_CONTENT <= to_cards <= 2 * TO_CONTENT, (i, screen, to_cards)


def test_an_alert_pages_status_card_says_current_status_only_while_open(board: Board) -> None:  # noqa: F811
    """ "status" alone did not say whether it was the state now or the state
    the episode ended in. While the episode is open the card is headed
    "current status"; once it is resolved or removed, "status": its state
    will not change again. The hook (`data-card="status"`) stays."""
    seen = set()
    for i, alert in enumerate(board.alerts):
        e = alert["evidence"]
        card = one(tree(alert["html"]).having("data-card", "status"), "status cards")
        heading = one(card.tagged("h2"), "headings of the status card")
        closed = e["closed"]
        want = "current status" if closed is None else "status"
        assert heading.text() == want, (i, closed, heading.text())
        seen.add("open" if closed is None else closed["cause"])
    assert seen >= {"open", "sample"}, seen


def test_a_definitions_source_is_in_its_tooltip_not_a_line_under_it(board: Board) -> None:  # noqa: F811
    """Under each definition's JSON stood a line "config": the audit records
    no definitions yet, so every one came from the config, and the line said
    nothing. The source moves into the identity line's tooltip ("<identity>
    · definition from the config"); no text of the version says it. The
    evidence answer keeps its `source`, for the day the audit holds them."""
    seen = 0
    for i, alert in enumerate(board.alerts):
        e = alert["evidence"]
        section = main_of(tree(alert["html"])).by_id("definitions")
        for version in section.having("data-identity"):
            identity = version.attrs["data-identity"]
            entry = e["definitions"][identity]
            if entry["definition"] is None:
                continue
            seen += 1
            source = entry["source"]
            assert source == "config", (i, identity, entry)
            [line] = [
                n for n in _elements(version) if n.attrs.get("title", "").startswith(identity)
            ]
            assert f"definition from the {source}" in line.attrs["title"], (i, line.attrs)
            pre = one(version.tagged("pre"), "pre")
            shown = [_own_text(n) for n in version.walk() if pre not in (n, *n.ancestors())]
            assert not any(_check_mentions(text, source) for text in shown), (i, shown)
    assert seen


def _colour(node: Node, screen: int) -> str | None:
    """`node`'s colour as the cascade gives it, inherited from its nearest
    ancestor a rule colours; None when none does."""
    for at in (node, *node.ancestors()):
        value = cascaded(at, "color", screen)
        if value is not None and value != "inherit":
            return value
    return None


def test_an_alert_pages_h1_says_its_time_in_the_texts_colour(board: Board) -> None:  # noqa: F811
    """The h1's time was muted (`time { color: var(--muted) }`): the largest
    text above the chart was the least emphasised, and only its state chip
    read strongly. Its `<time>` is drawn in the text's colour, at every
    width."""
    for i, alert in enumerate(board.alerts):
        h1 = one(main_of(tree(alert["html"])).tagged("h1"), "h1")
        [time] = h1.tagged("time")
        for screen in SCREENS:
            assert _colour(time, screen) == "var(--text)", (i, screen, _colour(time, screen))
