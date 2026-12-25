"""The icon sprite (static/icons.svg): every symbol the pages name is in it and
draws something, and its URL changes with its bytes.

A symbol can be there and draw nothing: Lucide keeps a renamed icon's old name
as a symbol that only points at the new one (`<use href="#trash" />`), and a
subset that takes the old name without the new one holds an empty icon. The page
shows a gap, no request fails, and a test that looks for the symbol's id passes.
So the symbols are followed to their shapes here.
"""

import ast
import hashlib
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.query import open_live_shard
from gregoreo.query.adapters.http.static_files import DIRECTORY, FILES, url
from gregoreo.query.application.page_parts import CLOCK_ICONS, ICONS, KIND_ICONS, STATE_ICONS
from tests.board_tools import Node, tree
from tests.page_tools import answered

SPRITE = DIRECTORY / "icons.svg"
QUERY = Path(__file__).resolve().parent.parent / "gregoreo" / "query"

SHAPES = {"path", "rect", "circle", "line", "polyline", "polygon", "ellipse"}
"""The SVG elements that put ink on the page."""

TABLES = {"STATE_ICONS": STATE_ICONS, "KIND_ICONS": KIND_ICONS, "CLOCK_ICONS": CLOCK_ICONS}
"""The tables an icon's name may come from, by their names in the code."""

RENAMED = {
    # The release's `file-exclamation-point`.
    "file-warning": [
        (
            "path",
            {
                "d": "M6 22a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h8a2.4 2.4 0 0 1 1.704.706l3.588 3.588A2.4 2.4 0 0 1 20 8v12a2 2 0 0 1-2 2z"
            },
        ),
        ("path", {"d": "M12 9v4"}),
        ("path", {"d": "M12 17h.01"}),
    ],
    # The release's `trash`.
    "trash-2": [
        ("path", {"d": "M10 11v6"}),
        ("path", {"d": "M14 11v6"}),
        ("path", {"d": "M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6"}),
        ("path", {"d": "M3 6h18"}),
        ("path", {"d": "M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2"}),
    ],
    # The release's `triangle-exclamation-point`.
    "triangle-alert": [
        (
            "path",
            {"d": "m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3"},
        ),
        ("path", {"d": "M12 9v4"}),
        ("path", {"d": "M12 17h.01"}),
    ],
}
"""The shapes, in order, of the three symbols the release keeps only as another
symbol's old name: copied by hand from lucide-static 1.91.0, package/sprite.svg."""


def symbols() -> dict[str, Node]:
    """The sprite's symbols by id, each id once."""
    found = tree(SPRITE.read_text()).tagged("symbol")
    by_id = {symbol.attrs["id"]: symbol for symbol in found}
    assert len(by_id) == len(found) > 0
    return by_id


def test_every_symbol_draws_something() -> None:
    held = symbols()

    def draws(ident: str, seen: frozenset[str] = frozenset()) -> bool:
        if ident not in held or ident in seen:
            return False
        return any(
            node.tag in SHAPES
            or (node.tag == "use" and draws(node.attrs["href"].removeprefix("#"), seen | {ident}))
            for node in held[ident].walk()
        )

    empty = [ident for ident in held if not draws(ident)]
    assert empty == [], f"symbols that draw nothing: {', '.join(empty)}"


def test_no_use_inside_the_sprite_points_outside_it() -> None:
    held = symbols()
    pointed = [node.attrs["href"] for node in tree(SPRITE.read_text()).having("href")]
    outside = [href for href in pointed if href.removeprefix("#") not in held]
    assert outside == []


@pytest.mark.parametrize("ident", RENAMED)
def test_the_three_renamed_icons_have_the_release_s_shapes(ident: str) -> None:
    drawn = [
        (child.tag, child.attrs) for child in symbols()[ident].children if isinstance(child, Node)
    ]
    assert drawn == RENAMED[ident]


# The icons the code names.


def named_icons(source: str) -> Iterator[str]:
    """Every symbol `source` can pass to `icon(...)`, each value of a table it
    reads included. An argument that can't be read down to literals and tables
    is an assertion error, as is `icon` under another name or used as a value:
    a way of naming an icon this can't follow must not pass unseen."""

    def read(node: ast.expr, function: ast.AST, seen: frozenset[str]) -> Iterator[str]:
        match node:
            case ast.Constant(value=str(symbol)):
                yield symbol
            case ast.IfExp(body=body, orelse=orelse):
                yield from read(body, function, seen)
                yield from read(orelse, function, seen)
            case ast.BoolOp(values=values):
                for value in values:
                    yield from read(value, function, seen)
            case ast.Subscript(value=ast.Name(id=table)) if table in TABLES:
                yield from TABLES[table].values()
            case ast.Call(
                func=ast.Attribute(value=ast.Name(id=table), attr="get"), args=[_, default]
            ) if table in TABLES:
                yield from TABLES[table].values()
                yield from read(default, function, seen)
            case ast.Name(id=name) if name in seen:
                pass
            case ast.Name(id=name):
                inside = list(ast.walk(function))
                values = [
                    n.value
                    for n in inside
                    if isinstance(n, ast.Assign)
                    and [t.id for t in n.targets if isinstance(t, ast.Name)] == [name]
                ]
                bound = [
                    n
                    for n in inside
                    if (isinstance(n, ast.arg) and n.arg == name)
                    or (isinstance(n, ast.Name) and n.id == name and isinstance(n.ctx, ast.Store))
                ]
                assert values, f"line {node.lineno}: where does {name!r} come from?"
                assert len(bound) == len(values), f"line {node.lineno}: {name!r} is bound elsewhere"
                for value in values:
                    yield from read(value, function, seen | {name})
            case _:
                raise AssertionError(f"line {node.lineno}: icon({ast.unparse(node)}) can't be read")

    def visit(node: ast.AST, function: ast.AST) -> Iterator[str]:
        for child in ast.iter_child_nodes(node):
            match child:
                case ast.Call(func=ast.Name(id="icon"), args=[symbol, *_]):
                    # "" is a table's "no icon": the caller draws none for it.
                    yield from filter(None, read(symbol, function, frozenset()))
                    rest = ast.Call(ast.Constant(None), child.args, child.keywords)
                    yield from visit(rest, function)
                case (
                    ast.Name(id="icon", ctx=ast.Load()) | ast.Call(func=ast.Attribute(attr="icon"))
                ):
                    raise AssertionError(f"line {child.lineno}: `icon` not called by its name")
                case ast.alias(name="icon", asname=str()):
                    raise AssertionError(f"line {child.lineno}: `icon` under another name")
                case ast.FunctionDef() | ast.Lambda():
                    yield from visit(child, child)
                case _:
                    yield from visit(child, function)

    module = ast.parse(source)
    return visit(module, module)


def test_every_icon_the_code_names_is_in_the_sprite() -> None:
    held = symbols()
    named = {(symbol, table) for table, icons in TABLES.items() for symbol in icons.values()}
    for path in sorted(QUERY.rglob("*.py")):
        for symbol in named_icons(path.read_text()):
            named.add((symbol, str(path.relative_to(QUERY))))
    # Names only a call gives, in no table: the scan reads the calls.
    assert {"play", "triangle-alert", "circle-check", "file-warning", "check"} <= {
        symbol for symbol, _ in named
    }
    missing = sorted((symbol, where) for symbol, where in named if symbol not in held)
    assert missing == []


def test_only_two_places_build_an_icon_s_address() -> None:
    """`icon` and the strip's event marks, whose symbols are the tables' (the
    marks themselves: tests/test_status_board.py). A third would name icons the
    scan above does not read."""
    readers = [
        path.name
        for path in sorted(QUERY.rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text()))
        if (isinstance(node, ast.Name) and node.id == "ICONS" and isinstance(node.ctx, ast.Load))
        or (isinstance(node, ast.Attribute) and node.attr == "ICONS")
        or (isinstance(node, ast.Constant) and "icons.svg#" in str(node.value))
    ]
    assert readers == ["page_parts.py", "strips.py"]


@pytest.mark.parametrize(
    ("source", "found"),
    [
        ("icon('a')", {"a"}),
        ("icon('a' if x else 'b', 'tone')", {"a", "b"}),
        ("f'<b>{icon(\"a\")}</b>'", {"a"}),
        ("icon(CLOCK_ICONS['data'])", {"activity", "clock"}),
        ("icon(CLOCK_ICONS.get(x, 'a'))", {"activity", "clock", "a"}),
        (
            "def f():\n s = 'a' if x else ''\n s = s or 'b'\n return icon(s) if s else ''",
            {"a", "b"},
        ),
    ],
)
def test_the_scan_reads_each_way_an_icon_is_named(source: str, found: set[str]) -> None:
    assert set(named_icons(source)) == found


@pytest.mark.parametrize(
    "source",
    [
        "icon(f'a-{x}')",
        "icon(chosen(x))",
        "icon(OTHER['a'])",
        "icon(CLOCK_ICONS.get(x))",
        "icon(symbol='a')",
        "icon(*names)",
        "def f(s):\n return icon(s)",
        "def f(s):\n s = s or 'a'\n return icon(s)",
        "def f():\n s = 'a'\n for s in names: icon(s)",
        "map(icon, names)",
        "page_parts.icon('a')",
        "from page_parts import icon as draw",
    ],
)
def test_the_scan_refuses_a_name_it_cannot_read(source: str) -> None:
    with pytest.raises(AssertionError):
        list(named_icons(source))


# Its URL.


def test_the_sprite_s_url_changes_with_its_bytes(tmp_path: Path) -> None:
    """The sprite is a subset: its bytes can change while the release stays the
    same. Under the release's version alone, a browser that holds the old bytes
    keeps them for the year they were promised for."""
    body = SPRITE.read_bytes()
    version = f"1.91.0-{hashlib.sha256(body).hexdigest()[:8]}"
    assert FILES["icons.svg"].version == version
    assert f"/static/icons.svg?v={version}" == ICONS
    assert url("icons.svg") == ICONS
    data = tmp_path / "data"
    data.mkdir()
    with open_live_shard(data, None) as live:
        for address, cache in (
            (ICONS, "public, max-age=31536000, immutable"),
            ("/static/icons.svg?v=1.91.0", "no-store"),
        ):
            reply = answered(live, "GET", address)
            assert (reply.status, reply.body, reply.cache) == (200, body, cache), address
