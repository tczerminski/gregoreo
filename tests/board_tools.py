"""Reading the status board as a reader would: a small DOM of the page's text
(`tree`), what of it is visible, and the seams the status board's tests read
(`data-*` attributes, `<time>` elements, icons). The seams are listed, with
their meaning, in the tests that read them; here is how a test finds them.

Why a tree and not regular expressions over the text: the rules are about
what an element holds (a banner's count, a row's badge, an icon's parent's
words), and markup may nest and order attributes in any way. Options were
regexes per rule (each one pinning one way to write the markup) or one
parse (this), after which a rule reads like the sentence it pins.
"""

import json
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Any, override

VOID = {"meta", "link", "br", "img", "input", "hr", "wbr", "source"}
"""HTML elements with no end tag. SVG shapes close themselves (`<rect/>`),
which the parser reports as a start and an end."""

HIDDEN_TEXT = {"title", "script", "style", "template"}
"""Elements whose text is never on screen: a `<title>` is a tooltip."""

BLOCKS = {
    *("html", "body", "header", "main", "footer", "nav", "section", "article", "aside"),
    *("div", "p", "ul", "ol", "li", "dl", "dt", "dd", "table", "thead", "tbody", "tr"),
    *("td", "th", "h1", "h2", "h3", "h4", "details", "summary", "pre", "br", "button"),
    *("svg", "g", "text", "figure", "figcaption", "form", "label"),
}
"""Elements that start a new run of text: what a reader reads as one line or
one cell. An inline element (`a`, `b`, `span`, `abbr`, `time`, `i`) does not
split a run, so a sentence cut into links still reads as one."""


@dataclass
class Node:
    """An element: its tag, its attributes, its children (Nodes and strings)."""

    tag: str
    attrs: dict[str, str]
    children: list[Any] = field(default_factory=list)
    parent: Node | None = field(default=None, repr=False)

    def walk(self) -> Iterator[Node]:
        """This element and every element under it, in document order."""
        yield self
        for child in self.children:
            if isinstance(child, Node):
                yield from child.walk()

    def all(self, predicate: Callable[[Node], object]) -> list[Node]:
        return [node for node in self.walk() if predicate(node)]

    def having(self, name: str, value: str | None = None) -> list[Node]:
        """Every element under (and including) this one with attribute `name`
        (equal to `value`, when given)."""
        return self.all(lambda n: name in n.attrs and (value is None or n.attrs[name] == value))

    def tagged(self, tag: str) -> list[Node]:
        return self.all(lambda n: n.tag == tag)

    def up(self) -> Node:
        """The parent of an element that has one: every element but the root."""
        assert self.parent is not None, f"<{self.tag}> is the root"
        return self.parent

    def classes(self) -> set[str]:
        return set(self.attrs.get("class", "").split())

    def ancestors(self) -> Iterator[Node]:
        node = self.parent
        while node is not None:
            yield node
            node = node.parent

    def inside(self, predicate: Callable[[Node], object]) -> bool:
        return any(predicate(node) for node in self.ancestors())

    def text(self) -> str:
        """The text a reader sees in this element, whitespace collapsed:
        nothing of a `<title>`, a script or a style."""
        return " ".join(" ".join(_texts(self)).split())

    def by_id(self, ident: str) -> Node:
        found = self.having("id", ident)
        assert len(found) == 1, (ident, len(found))
        return found[0]


def _texts(node: Node) -> list[str]:
    if node.tag in HIDDEN_TEXT:
        return []
    out: list[str] = []
    for child in node.children:
        out += [child] if isinstance(child, str) else _texts(child)
    return out


class _Builder(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = Node("#document", {})
        self.at = self.root

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        node = Node(tag, {k: v or "" for k, v in attrs}, parent=self.at)
        self.at.children.append(node)
        if tag not in VOID:
            self.at = node

    @override
    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.at.children.append(Node(tag, {k: v or "" for k, v in attrs}, parent=self.at))

    @override
    def handle_endtag(self, tag: str) -> None:
        node: Node | None = self.at
        while node is not None and node.tag != tag:
            node = node.parent
        assert node is not None, f"</{tag}> closes nothing"
        self.at = node.parent or self.root

    @override
    def handle_data(self, data: str) -> None:
        self.at.children.append(data)


def tree(html: str) -> Node:
    builder = _Builder()
    builder.feed(html)
    builder.close()
    return builder.root


def as_json(node: Node) -> dict[str, Any]:
    """An element as the node harness builds its DOM from (tests/js/chart_harness.js)."""
    return {
        "tag": node.tag,
        "attrs": node.attrs,
        "children": [
            {"text": child} if isinstance(child, str) else as_json(child) for child in node.children
        ],
    }


# What is on screen.


def skipped(node: Node) -> bool:
    """A subtree the words audit doesn't read: tooltips, scripts, styles, an
    empty state (`data-empty`, which may say why in a sentence), and what is
    hidden from everyone (`hidden`)."""
    return node.tag in HIDDEN_TEXT or "data-empty" in node.attrs or "hidden" in node.attrs


def runs(root: Node) -> list[str]:
    """The page's visible text as runs: a run is the text of one block (BLOCKS)
    without its inner blocks, whitespace collapsed; empty runs dropped."""
    out: list[str] = []

    def visit(node: Node, current: list[str]) -> None:
        for child in node.children:
            if isinstance(child, str):
                current.append(child)
            elif skipped(child):
                continue
            elif child.tag in BLOCKS:
                inner: list[str] = []
                visit(child, inner)
                out.append(" ".join("".join(inner).split()))
            else:
                visit(child, current)

    top: list[str] = []
    visit(root, top)
    out.append(" ".join("".join(top).split()))
    return [run for run in out if run]


WORD = re.compile(r"[A-Za-z][A-Za-z'’]*")
MAX_WORDS = 5
"""A run of more than this many words is long enough to be a sentence."""
VERB_LIKE = frozenset(
    {
        *("the", "a", "an"),
        *("is", "are", "was", "were", "be", "been", "being", "has", "have", "had"),
        *("will", "would", "can", "could", "should", "must", "may", "might", "does", "did"),
    }
)
"""Words that make a run read as prose: articles and auxiliary verbs. A label,
a chip, a name, a number with its unit, or a fact's terse line has none of
them; a sentence almost always has one."""


def sentences(root: Node) -> list[str]:
    """The visible runs that read as sentences: more than MAX_WORDS words, one
    of them VERB_LIKE (any case), or a run that ends a word with a full stop
    followed by more words ("… clock. The strip …")."""
    found = []
    for run in runs(root):
        words = WORD.findall(run)
        prose = len(words) > MAX_WORDS and any(w.lower() in VERB_LIKE for w in words)
        stops = re.search(r"[a-z]{2}\. [A-Z][a-z]", run) is not None
        if prose or stops:
            found.append(run)
    return found


PLACEHOLDER = "recorded from the next release"

HASH = re.compile(r"\b(?=[0-9a-f]*[a-f])(?=[0-9a-f]*[0-9])[0-9a-f]{12,}\b")
"""A full identity hash (a version, a group key): 12 or more hex digits with
at least one letter and one digit. On screen they are cut (`@7f64…`); the
whole one is in a tooltip."""


# Times.

ISO = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d")
CLOCK_TIME = re.compile(r"\b\d\d:\d\d:\d\d\b")
AGE = re.compile(r"^(?:\d+\s?(?:ms|d|h|m|min|s)\s?)+$")


def time_parts(node: Node) -> tuple[str, str]:
    """A `<time>`'s shown value and its clock word: its visible text is the
    value and then the clock (`05:56:40 data`, `3m 10s wall`)."""
    text = node.text()
    value, _, clock = text.rpartition(" ")
    return value.strip(), clock


# Badges, icons.


def badges(root: Node) -> list[Node]:
    return root.having("data-badge")


def first_badge(root: Node) -> Node:
    found = badges(root)
    assert found, f"no badge in <{root.tag} {root.attrs}>"
    return found[0]


def icons(root: Node) -> list[Node]:
    """Every icon: an `<svg>` that draws a `<use>` of the sprite. A figure
    (any element with `role="img"`: a picture such as a chart, or one mark
    of the episode's strip, whose icon is a `<use>` of the sprite) is not an
    icon, nor is anything inside one, nor a picture whose every `<use>` is
    inside one: each carries its own title and is read as one image."""

    def figure(n: Node) -> bool:
        return n.attrs.get("role") == "img"

    return [
        n
        for n in root.tagged("svg")
        if any(not use.inside(figure) for use in n.tagged("use"))
        and not figure(n)
        and not n.inside(figure)
    ]


def use_targets(root: Node) -> list[str]:
    return [n.attrs.get("href", n.attrs.get("xlink:href", "")) for n in root.tagged("use")]


# Strips: the state segments of an SVG, as tests/page_tools.py's `segments` reads them.


def segment_states(svg: Node) -> list[str]:
    """The states of an SVG's segments (`<g class="seg s-STATE">`), in order."""
    out = []
    for g in svg.tagged("g"):
        if "seg" in g.classes():
            [state] = [c[2:] for c in g.classes() if c.startswith("s-")]
            out.append(state)
    return out


def strips(root: Node) -> list[Node]:
    """The history strips under `root`: SVGs whose class has `strip`."""
    return [n for n in root.tagged("svg") if any(c.startswith("strip") for c in n.classes())]


# The chart.


def charts(root: Node) -> list[Node]:
    return [n for n in root.tagged("svg") if "chart" in n.classes()]


def view_box(svg: Node) -> tuple[float, float, float, float]:
    """A picture's own units: its viewBox, or, for one drawn at the page's
    pixels (no viewBox, its text never scaled), the viewBox of the plot
    stretched across it."""
    # The parser lowers attribute names, as a browser's HTML parser does.
    found = svg.attrs.get("viewbox")
    if found is None:
        inner = [n for n in svg.walk() if n is not svg and n.tag == "svg" and "viewbox" in n.attrs]
        assert inner, f"<svg {svg.attrs}> has no viewBox, nor a plot drawn in one"
        found = inner[0].attrs["viewbox"]
    x, y, w, h = (float(p) for p in found.split())
    return x, y, w, h


def picture(node: Node) -> Node:
    """The chart or strip `node` is drawn in (itself, or its nearest)."""
    for at in (node, *node.ancestors()):
        if at.tag == "svg" and ("chart" in at.classes() or "strip" in at.classes()):
            return at
    raise AssertionError(f"<{node.tag} {node.attrs}> is in no chart or strip")


def placement(node: Node, name: str) -> tuple[float, float]:
    """Where `node`'s `name` (x, x1, cx) puts it on its picture, as two parts:
    a share of the picture's width, in its viewBox's units (it moves with
    the picture's width), and an offset in CSS px (it does not). Read from
    the attribute (and a text's `dx`), from each `translate(dx)` transform
    up to the picture, and from the `x` of each SVG it is nested in (one
    with no viewBox: a place, not a scale). Inside an SVG with a viewBox
    every number is in that viewBox's units: it moves with the width too.
    At most one share."""
    top = picture(node)
    layout = view_box(top)[2]
    path = [node]
    for at in node.ancestors():
        path.append(at)
        if at is top:
            break
    scaled = any(a.tag == "svg" and "viewbox" in a.attrs for a in path)
    anchor = offset = 0.0
    shares = 0

    def add(value: str) -> None:
        nonlocal anchor, offset, shares
        value = value.strip().removesuffix("px")
        if value.endswith("%"):
            anchor += float(value[:-1]) * layout / 100
            shares += 1
        elif scaled:
            anchor += float(value)
        else:
            offset += float(value)

    add(node.attrs.get(name, "0"))
    if name == "x" and "dx" in node.attrs:
        add(node.attrs["dx"])  # a text's shift from its x
    for at in path:
        if at is not node and at is not top and at.tag == "svg":
            add(at.attrs.get("x", "0"))
        transform = at.attrs.get("transform")
        if transform is not None:
            found = re.fullmatch(
                r"\s*translate\(\s*(-?[\d.]+)(?:px)?(?:[\s,]+-?[\d.]+(?:px)?)?\s*\)\s*", transform
            )
            assert found, f"a transform this test does not read: {transform}"
            add(found[1])
    assert shares <= 1, (node.tag, node.attrs)
    return anchor, offset


def coordinate(node: Node, name: str) -> float:
    """An x coordinate of `node` in its picture's own units: a number as it
    is, a percentage of the picture's width (a mark placed on a picture
    drawn at the page's pixels) as that share of its viewBox's width."""
    value = node.attrs[name]
    if value.endswith("%"):
        return float(value[:-1]) * view_box(picture(node))[2] / 100
    return float(value)


def font_sizes(svg: Node) -> list[float]:
    """The font size every visible `<text>` of an SVG is drawn at, in its own
    units: its own `font-size`, else the nearest ancestor's within the SVG."""
    sizes = []
    for text in svg.tagged("text"):
        node: Node | None = text
        size = None
        while node is not None and size is None:
            size = node.attrs.get("font-size")
            if node is svg:
                break
            node = node.parent
        assert size is not None, f"a <text> with no font-size: {text.text()!r}"
        sizes.append(float(size.removesuffix("px")))
    return sizes


def series_lines(svg: Node) -> list[Node]:
    return [n for n in svg.tagged("polyline") if "series" in n.classes()]


def plotted(line: Node) -> list[tuple[float, float, int, str]]:
    """A series line's plotted points: (x, y) from `points`, and the time and
    value text the server wrote for each (`data-t`, `data-v`)."""
    xy = [tuple(float(c) for c in p.split(",")) for p in line.attrs["points"].split()]
    for name in ("data-t", "data-v"):
        assert name in line.attrs, f"a series line without {name}"
    ts = [int(t) for t in line.attrs["data-t"].split()]
    vs = line.attrs["data-v"].split()
    assert len(xy) == len(ts) == len(vs), (len(xy), len(ts), len(vs))
    return [(x, y, t, v) for (x, y), t, v in zip(xy, ts, vs, strict=True)]


# CSS.


def css_blocks(css: str) -> list[tuple[list[str], str]]:
    """The stylesheet's rules, flattened: (the @-rules it sits in, outermost
    first, then its selector; its declarations)."""
    css = re.sub(r"/\*.*?\*/", "", css, flags=re.DOTALL)
    out: list[tuple[list[str], str]] = []

    def parse(text: str, context: list[str]) -> None:
        i = 0
        while i < len(text):
            open_at = text.find("{", i)
            if open_at < 0:
                return
            head = text[i:open_at].strip()
            depth, j = 1, open_at + 1
            while depth:
                depth += {"{": 1, "}": -1}.get(text[j], 0)
                j += 1
            body = text[open_at + 1 : j - 1]
            if head.startswith("@") and "{" in body:
                parse(body, [*context, head])
            else:
                out.append(([*context, head], body))
            i = j

    parse(css, [])
    return out


def one[T](found: list[T], what: str) -> T:
    """The one element of `found`; a failure naming `what` otherwise."""
    assert len(found) == 1, f"{len(found)} of {what}, not one"
    return found[0]


def pretty(value: object) -> str:
    """JSON for a failure message: pretty, as the docs write it."""
    return json.dumps(value, indent=2, ensure_ascii=False)
