"""What a row or a group holds fits where the grid puts it, at every width.

An open alert's row says how long it has fired ("firing 20h 47m data so
far"): one line that never wraps, in a cell whose track was a fixed 10em
(130 px). At 1440, 1920 and 2560 px an alert that had fired for hours drew
221 px of it, over the next cell's "sent ✓". The checks of the series had
used demo data whose alerts lasted seconds. So the open alerts are rendered
from a real store at a time-lapse of durations (1 s, 1 h, 3 d, 400 d), and
at each screen width every piece of a cell that cannot wrap must fit its
track, and the row its column.

And the grids' counts at the boundaries a reader sees: the alert page's
cards four in a row from 1440 px, and the groups of sections two side by
side; a column never grows past its track for a long line (`.column`
`min-width: 0`, the gotcha in docs/gotchas.md), its `<pre>` scrolling inside
it instead.

Read from the markup and the parsed stylesheet, at each of SCREENS, with
the cascade of tests/test_page_top.py; no browser. The grid is worked out
the way CSS Grid sizes a row of tracks with free space, enough for these
templates: fixed tracks (`Nem`, px) keep their size; a content track
(`auto`, `max-content`, `min-content`, `fit-content()`) its cell's widest
line; `minmax(0, <fixed>)` grows into the free space up to its limit; an
`fr` track takes what is left, never less than 0.
"""

import re

from gregoreo.application.fragments import page_model, status_page
from tests.board_tools import Node, one, tree
from tests.explain_store import WALL, A, Receipts, hot
from tests.stores import open_disk_store
from tests.test_evidence import explored
from tests.test_fragments import READER
from tests.test_page_layout import _intrinsic_min, _px, _tokens
from tests.test_page_top import SCREENS, _cascaded, _length, font_px
from tests.test_status_board import board  # noqa: F401  (the module's fixture)

CONTENT = {375: 343.0, 1440: 1368.0, 1920: 1824.0, 2560: 2400.0}
"""What each screen leaves for `main`: its width less the side gutters (16 px
on a phone, `clamp(24px, 2.5vw, 48px)` from 720 px), capped at 2400 px."""
ADVANCE = 0.6
"""A monospace character's advance, em (Menlo's and SF Mono's)."""
ICON = 1.35
"""An icon's width with its right margin, em (shard.css, `svg.i`)."""
EPS = 0.5
"""Rounding, CSS px."""
SECOND = 1_000
DURATIONS = {"1 s": SECOND, "1 h": 3_600 * SECOND, "3 d": 3 * 86_400 * SECOND}
DURATIONS["400 d"] = 400 * 86_400 * SECOND
"""How long the open alert has fired when the board is rendered."""


# Text widths.


def _hidden(node: Node) -> bool:
    return node.tag in ("title", "script", "style")


def _icons(node: Node) -> list[Node]:
    return [n for n in node.walk() if n.tag == "svg" and "i" in n.classes()]


def _width(node: Node, text: str, screen: int) -> float:
    return len(text) * ADVANCE * font_px(node, screen)


def _icon_width(node: Node, screen: int) -> float:
    return ICON * font_px(node, screen)


def _nowrap(node: Node, screen: int) -> bool:
    for at in (node, *node.ancestors()):
        value = _cascaded(at, "white-space", screen)
        if value is not None:
            return value == "nowrap"
    return False


def _anywhere(node: Node, screen: int) -> bool:
    for at in (node, *node.ancestors()):
        value = _cascaded(at, "overflow-wrap", screen) or _cascaded(at, "word-break", screen)
        if value is not None:
            return value in ("anywhere", "break-word", "break-all")
    return False


def _whole_width(node: Node, screen: int) -> float:
    """`node` laid out on one line: its text and its icons."""
    if _hidden(node):
        return 0.0
    if node.tag == "svg":
        return _icon_width(node, screen) if "i" in node.classes() else 0.0
    total = 0.0
    for child in node.children:
        if isinstance(child, str):
            total += _width(node, child, screen)
        else:
            total += _whole_width(child, screen)
    return total


def unbreakable(cell: Node, screen: int) -> list[tuple[str, float]]:
    """The pieces of a cell a line may not break inside, with their widths: a
    `white-space: nowrap` element whole, else each word (each character
    where `overflow-wrap: anywhere` lets a word break)."""
    pieces: list[tuple[str, float]] = []

    def walk(node: Node) -> None:
        if _hidden(node):
            return
        if node is not cell and _nowrap(node, screen):
            pieces.append((node.text(), _whole_width(node, screen)))
            return
        for child in node.children:
            if isinstance(child, Node):
                walk(child)
                continue
            for word in child.split():
                if _anywhere(node, screen):
                    pieces.append((word[:1], _width(node, word[:1], screen)))
                else:
                    pieces.append((word, _width(node, word, screen)))

    walk(cell)
    return pieces


def _widest_line(cell: Node, screen: int) -> float:
    """A cell's max-content width: its widest line, a block child starting a
    line of its own."""
    lines, current = [], 0.0
    for child in cell.children:
        if isinstance(child, str):
            current += _width(cell, child, screen)
        elif (_cascaded(child, "display", screen) or "inline") == "block":
            lines += [current, _whole_width(child, screen)]
            current = 0.0
        else:
            current += _whole_width(child, screen)
    return max([*lines, current])


# The grid.


def _gap(node: Node, screen: int) -> float:
    value = _cascaded(node, "column-gap", screen)
    if value is None:
        found = _cascaded_raw(node, "gap", screen)
        if found is None:
            return 0.0
        parts = _tokens(found)
        value = parts[1] if len(parts) > 1 else parts[0]
    return _length(value, font_px(node, screen), screen)


def _cascaded_raw(node: Node, prop: str, screen: int) -> str | None:
    """A shorthand's own value (test_page_top's cascade expands `gap` to its row gap)."""
    from tests.test_page_layout import _rules_for
    from tests.test_page_top import _specificity
    from tests.test_status_board import _selector_matches

    best = None
    for order, floor, selector, body in _rules_for(node):
        if floor > screen or not _selector_matches(selector, node):
            continue
        for place, (name, value) in enumerate(
            re.findall(r"(?<![-\w])([\w-]+)\s*:\s*([^;]+)", body)
        ):
            rank = (_specificity(selector), order, place)
            if name == prop and (best is None or rank >= best[0]):
                best = (rank, value.strip())
    return None if best is None else best[1]


CONTENT_TRACKS = ("auto", "max-content", "min-content")


def track_widths(row: Node, cells: list[Node], available: float, screen: int) -> list[float]:
    """The widths of the tracks `row`'s template gives it in `available` px:
    its own, or its list's where it is a subgrid (its content tracks are
    then sized by `cells` alone, as wide as the list's for a list of one)."""
    template = _cascaded(row, "grid-template-columns", screen)
    if template == "subgrid":  # the row takes its list's columns
        template = _cascaded(row.parent, "grid-template-columns", screen)
    assert template is not None, row.attrs
    tracks = []
    for token in _tokens(template):
        if token.startswith("repeat("):
            count, *inner = _tokens(token[token.index("(") + 1 : token.rindex(")")])
            tracks += inner * int(count)
        else:
            tracks.append(token)
    em = font_px(row, screen)
    gap = _gap(row, screen)
    columns = _placed(cells, len(tracks), screen)
    base, limit, flex = [], [], []

    def widest(i: int) -> float:
        return max((_widest_line(c, screen) for c, at in columns if at == i), default=0.0)

    def side(value: str, i: int) -> float:
        """One side of a `minmax()`: a length, or a content keyword sized
        as its own track would be (to its widest line)."""
        return widest(i) if value in CONTENT_TRACKS else _length(value, em, screen)

    for i, track in enumerate(tracks):
        if track in CONTENT_TRACKS or track.startswith("fit-content("):
            width = widest(i)
            base.append(width)
            limit.append(width)
            flex.append(0.0)
        elif track.endswith("fr"):
            base.append(0.0)
            limit.append(0.0)
            flex.append(float(track[:-2]))
        elif track.startswith("minmax("):
            low, high = _tokens(track[track.index("(") + 1 : track.rindex(")")])
            base.append(side(low, i))
            if high.endswith("fr"):
                limit.append(base[-1])
                flex.append(float(high[:-2]))
            else:
                limit.append(max(base[-1], side(high, i)))
                flex.append(0.0)
        else:
            base.append(_length(track, em, screen))
            limit.append(base[-1])
            flex.append(0.0)
    free = available - sum(base) - gap * (len(tracks) - 1)
    widths = list(base)
    growing = [i for i in range(len(tracks)) if limit[i] > base[i]]
    while free > EPS and growing:
        share = free / len(growing)
        for i in list(growing):
            grown = min(share, limit[i] - widths[i])
            widths[i] += grown
            free -= grown
            if widths[i] >= limit[i] - 1e-9:
                growing.remove(i)
    total = sum(flex)
    if free > 0 and total:
        widths = [w + free * f / total for w, f in zip(widths, flex, strict=True)]
    return widths


def _placed(cells: list[Node], tracks: int, screen: int) -> list[tuple[Node, int | None]]:
    """Each cell and the track it lands in, auto-placed in order; None for a
    cell that spans the row (`grid-column: 1 / -1`)."""
    out, at = [], 0
    for cell in cells:
        if (_cascaded(cell, "grid-column", screen) or "auto").replace(" ", "") == "1/-1":
            out.append((cell, None))
            continue
        out.append((cell, at % tracks))
        at += 1
    return out


def _column_width(section: Node, screen: int) -> float:
    """The width of the `.column` that holds `section`, in its `.columns` group."""
    column = next(n for n in section.ancestors() if "column" in n.classes())
    group = column.parent
    template = _cascaded(group, "grid-template-columns", screen)
    least = _px(_intrinsic_min(template), CONTENT[screen])
    gap = _gap(group, screen)
    fit = max(1, int((CONTENT[screen] + gap) // (least + gap)))
    count = min(fit, len([c for c in group.children if isinstance(c, Node)]))
    return (CONTENT[screen] - gap * (count - 1)) / count


def _open_alerts_at(tmp_path) -> dict[str, str]:
    """The status page with hot open on host a, rendered as each duration of
    firing is reached: a sample over the threshold at each, the newest the
    log holds."""
    data = tmp_path / "data"
    pages = {}
    opened = 1_000
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, opened, 0.95)
    for name, lasted in DURATIONS.items():
        with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
            store.append(A, opened + lasted, 0.97)
        with explored(data) as explorer:
            model = page_model(explorer.view, explorer.definition, opened + lasted)
            pages[name] = status_page(model, READER, "1-0")
    return pages


def test_an_open_alerts_row_fits_its_cells_however_long_it_has_fired(tmp_path):
    """Time-lapse: the board as the alert reaches 1 s, 1 h, 3 d and 400 d of
    firing. At each screen, each cell of its row holds every piece that may
    not wrap inside its track, and the row's tracks fit its column."""
    for name, html in _open_alerts_at(tmp_path).items():
        section = tree(html).by_id("open-alerts")
        [row] = [n for n in section.walk() if "row" in n.classes()]
        assert "so far" in row.text(), (name, row.text())
        cells = [c for c in row.children if isinstance(c, Node)]
        for screen in SCREENS:
            available = _column_width(section, screen)
            widths = track_widths(row, cells, available, screen)
            gap = _gap(row, screen)
            assert sum(widths) + gap * (len(widths) - 1) <= available + EPS, (name, screen, widths)
            for cell, at in _placed(cells, len(widths), screen):
                room = available if at is None else widths[at]
                for words, width in unbreakable(cell, screen):
                    assert width <= room + EPS, (name, screen, cell.attrs, words, width, room)


# The grids' counts.

CARDS_IN_A_ROW = {375: 1, 1440: 4, 1920: 4, 2560: 4}
"""How many of the alert page's cards a row holds room for: one on a phone,
four from 1440 px (shard.css: "four at 1440 px"), whatever the page has."""
COLUMNS_IN_A_ROW = {375: 1, 1440: 2, 1920: 2, 2560: 2}
"""How many columns of a group a row holds room for."""


def _tracks_that_fit(group: Node, screen: int) -> int:
    """How many tracks `repeat(auto-fit, minmax(<min>, 1fr))` makes room for in
    the screen's content, before empty ones collapse."""
    template = _cascaded(group, "grid-template-columns", screen)
    least = _intrinsic_min(template)
    assert least is not None, (group.attrs, template)
    gap = _gap(group, screen)
    return max(1, int((CONTENT[screen] + gap) // (_px(least, CONTENT[screen]) + gap)))


def _room(fit: int, want: int, screen: int) -> bool:
    """A phone has room for one exactly; a wider screen for `want` at least."""
    return fit == 1 if screen == SCREENS[0] else fit >= want


def test_the_alert_pages_cards_have_room_for_four_in_a_row_from_1440_px(board):  # noqa: F811
    """With a card's least width 360 px instead of 240, a 1440 px row had room
    for three, and the CSS comment still said four. At 1440, 1920 and 2560
    px a row has room for four cards; a phone stacks them."""
    for i, alert in enumerate(board.alerts):
        cards = one([n for n in tree(alert["html"]).walk() if "cards" in n.classes()], ".cards")
        for screen in SCREENS:
            fit = _tracks_that_fit(cards, screen)
            assert _room(fit, CARDS_IN_A_ROW[screen], screen), (i, screen, fit)


def test_two_columns_sit_side_by_side_from_1440_px(board):  # noqa: F811
    """Every group of sections on the status page, a check's page and an alert
    page: room for two side by side at 1440 px and wider, one on a phone."""
    pages = [board.status_html, board.alerts[0]["html"], *(h for _, h in board.checks.values())]
    groups = 0
    for html in pages:
        for group in tree(html).walk():
            if "columns" not in group.classes():
                continue
            groups += 1
            for screen in SCREENS:
                fit = _tracks_that_fit(group, screen)
                assert _room(fit, COLUMNS_IN_A_ROW[screen], screen), (group.attrs, screen, fit)
    assert groups >= 3, groups


def test_a_long_line_scrolls_inside_its_column_and_never_widens_it(board):  # noqa: F811
    """A grid item is as wide as its content by default (`min-width: auto`): a
    definition's long JSON line in a `<pre>` widened its column past the
    screen. Every `.column` lets its track decide (`min-width: 0`), and every
    `<pre>` scrolls its own overflow (`overflow-x` or `overflow` auto or
    scroll)."""
    seen = pres = 0
    for html in board.pages():
        for node in tree(html).walk():
            if "column" in node.classes():
                seen += 1
                for screen in SCREENS:
                    value = _cascaded(node, "min-width", screen)
                    assert value is not None and _length(value, 13, screen) == 0, (
                        node.attrs,
                        value,
                    )
            if node.tag == "pre" and node.inside(lambda n: "column" in n.classes()):
                pres += 1
                for screen in SCREENS:
                    scrolls = _cascaded(node, "overflow-x", screen) or _cascaded_raw(
                        node, "overflow", screen
                    )
                    assert scrolls in ("auto", "scroll"), (screen, scrolls)
    assert seen and pres, (seen, pres)


def test_a_subgrid_row_takes_its_lists_columns(monkeypatch):
    """A row whose template is `subgrid` is laid out in its list's tracks."""
    from tests.test_page_width import _fed

    _fed(
        monkeypatch,
        (".rows", "display: grid; grid-template-columns: 10px minmax(0, 1fr) 30px"),
        (".rows .row", "grid-template-columns: subgrid; column-gap: 0"),
    )
    page = tree('<ol class="rows"><li class="row"><b>a</b><b>b</b><b>c</b></li></ol>')
    [row] = [n for n in page.walk() if "row" in n.classes()]
    cells = [c for c in row.children if isinstance(c, Node)]
    assert track_widths(row, cells, 100.0, 1440) == [10.0, 60.0, 30.0]
