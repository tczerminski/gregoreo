"""Reading the page as a browser would, for tests: its structure (tags and
attribute names, apart from the text they hold), its SVG segments, and the
out-of-band swaps htmx applies, done here by id on the page's text.

Plus the views the fragment tests render: one fold holding every kind of
fact row (`every_kind`), and a real store's (`real_store`).
"""

import math
import re
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, override

from gregoreo.facts.domain import (
    DeliveryFailed,
    DeliveryRestored,
    RetentionForced,
    ScrapersConfigApplied,
    SegmentCompacted,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    OperatorDropEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    SegmentCompactedEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import SeriesId
from gregoreo.query.adapters.http.query_http import Reply, respond
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import (
    DOWN,
    V1,
    V2,
    WEB,
    defined,
    delivered,
    delivery,
    firing,
    fold,
    leader,
    quarantined,
    removed,
    resolved,
    running,
    version_of,
)
from tests.check_facts import UP_IDENTITY
from tests.explain_store import WALL, A, B, NanBuggy, Switch, hot
from tests.stores import open_disk_store

VOID = {"meta", "link", "br", "img", "input", "hr", "rect", "circle", "line", "polyline", "path"}
"""Elements written without a closing tag here (HTML void elements, and SVG
shapes written `<rect .../>`)."""


class Structure(HTMLParser):
    """Each start and end tag, with its attribute names (not their values), and
    every text and attribute value, decoded: what a browser builds the DOM of."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.tags: list[tuple[str, tuple[str, ...]]] = []
        self.texts: list[str] = []
        self.values: list[str] = []

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.tags.append((tag, tuple(name for name, _ in attrs)))
        self.values += [value or "" for _, value in attrs]

    @override
    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.handle_starttag(tag, attrs)
        self.tags.append(("/" + tag, ()))

    @override
    def handle_endtag(self, tag: str) -> None:
        self.tags.append(("/" + tag, ()))

    @override
    def handle_data(self, data: str) -> None:
        self.texts.append(data)


def structure(text: str) -> Structure:
    parser = Structure()
    parser.feed(text)
    parser.close()
    return parser


class Segments(HTMLParser):
    """Each `<g class="seg ...">` of an SVG: its classes, its title, its text,
    and its rect's fill and width. A segment drawn in a stretched plot has
    its word outside it, at the page's size: `<text data-seg="K">` for the
    `<g class="seg ..." data-seg="K">`, read as the segment's text."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.found: list[dict[str, Any]] = []
        self.words: dict[str, str] = {}
        self._in: dict[str, Any] | None = None
        self._depth = 0
        self._field: str | None = None
        self._word: str | None = None
        self.layout: float | None = None
        """The first viewBox's width seen: what a width in % is a share of."""

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag == "svg" and self.layout is None and "viewbox" in values:
            self.layout = float((values["viewbox"] or "").split()[2])
        if tag == "text" and self._in is None and "data-seg" in values:
            self._word = values["data-seg"] or ""
            self.words.setdefault(self._word, "")
        elif tag == "g" and "seg" in (values.get("class") or "").split():
            self._in = {"class": values["class"], "title": "", "text": "", "fill": None}
            self._in["width"] = None
            self._in["x"] = None
            self._in["data-seg"] = values.get("data-seg")
            self._depth = 0
        elif self._in is not None:
            if tag == "g":
                self._depth += 1
            if tag in ("title", "text"):
                self._field = tag
            if tag == "rect" and self._in["fill"] is None:
                self._in["fill"] = values.get("fill")
                self._in["width"] = values.get("width")
                self._in["x"] = values.get("x")

    @override
    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self.handle_starttag(tag, attrs)

    @override
    def handle_endtag(self, tag: str) -> None:
        if tag == "text":
            self._word = None
        if self._in is None:
            return
        if tag in ("title", "text"):
            self._field = None
        elif tag == "g":
            if self._depth == 0:
                self.found.append(self._in)
                self._in = None
            else:
                self._depth -= 1

    @override
    def handle_data(self, data: str) -> None:
        if self._word is not None:
            self.words[self._word] += data
        if self._in is not None and self._field is not None:
            self._in[self._field] += data


def segments(svg: str) -> list[dict[str, Any]]:
    parser = Segments()
    parser.feed(svg)
    for seg in parser.found:
        for name in ("x", "width"):
            if (seg[name] or "").endswith("%"):
                # A segment drawn at the page's size (a hatch keeps its angle):
                # a share of the picture's width, in the picture's units.
                assert parser.layout is not None, seg
                seg[name] = f"{float(seg[name][:-1]) * parser.layout / 100:g}"
        key = seg.pop("data-seg")
        seg["text"] += parser.words.get(key, "") if key is not None else ""
    # Along the axis, as a reader sees them: a segment drawn outside the
    # stretched plot may come later in the markup than its neighbours.
    return sorted(parser.found, key=lambda seg: float(seg.pop("x") or 0))


_TAG = re.compile(r"<(/?)([a-zA-Z][a-zA-Z0-9-]*)\b[^>]*?(/?)>")


def element(text: str, start: int) -> int:
    """The end of the element whose start tag begins at `start` in `text`."""
    tag = _TAG.match(text, start)
    assert tag is not None, f"no start tag at {start}"
    name = tag[2]
    depth = 0
    for tag in _TAG.finditer(text, start):
        if tag[2] != name or tag[3]:
            continue
        depth += -1 if tag[1] else 1
        if depth == 0:
            return tag.end()
    raise AssertionError(f"<{name}> at {start} never ends")


def by_id(text: str, ident: str) -> tuple[int, int]:
    """(start, end) of the element with `id="ident"` in `text`."""
    found = re.search(rf'<[a-zA-Z][a-zA-Z0-9-]*\s[^>]*\bid="{re.escape(ident)}"', text)
    assert found is not None, f"no element #{ident}"
    return found.start(), element(text, found.start())


def apply_swaps(page: str, fragments: str) -> str:
    """`page` with `fragments` swapped in as htmx does: each `hx-swap-oob="true"`
    element replaces its namesake by id, a `delete` one removes it; an
    `afterbegin:#id` or `beforeend:#id` one puts its children first or last
    in that element."""
    at = 0
    while (
        found := re.search(r'<([a-zA-Z][a-zA-Z0-9-]*)\s[^>]*hx-swap-oob="([^"]*)"', fragments[at:])
    ) is not None:
        start = at + found.start()
        end = element(fragments, start)
        piece = fragments[start:end]
        how = found[2]
        if how in ("true", "delete"):
            named = re.search(r'\bid="([^"]*)"', piece)
            assert named is not None, piece
            ident = named[1]
            swapped = "" if how == "delete" else piece.replace(' hx-swap-oob="true"', "", 1)
            s, e = by_id(page, ident)
            page = page[:s] + swapped + page[e:]
        else:
            where, _, target = how.partition(":")
            inner = piece[piece.index(">") + 1 : piece.rindex("<")]
            s, e = by_id(page, target.removeprefix("#"))
            open_end = page.index(">", s) + 1
            close_start = page.rindex("<", s, e)
            if where == "afterbegin":
                page = page[:open_end] + inner + page[open_end:]
            else:
                assert where == "beforeend", where
                page = page[:close_start] + inner + page[close_start:]
        at = end
    return page


def shown(page: str) -> str:
    """What a page shows, without where its stream connects (a fresh render's
    position differs from a patched page's by design)."""
    return re.sub(r' sse-connect="[^"]*"', "", page)


# Views to render.


EVERY_KIND: tuple[AuditEntry, ...] = (
    ScrapersConfigEntry(0, ScrapersConfigApplied(ScrapersConfig(), 10)),
    running(1),
    running(2, "mem"),
    firing(3),
    delivered(4, delivery(3, reference="ref-3")),
    leader(5),
    TTLDropEntry(6, 60, 2, SeriesId(4), SeriesId(9)),
    RetentionEntry(7, RetentionForced(0, 100, "ttl", 70)),
    SegmentCompactedEntry(8, SegmentCompacted(0, 100, bytes(range(32)), 4096)),
    resolved(9),
    firing(10),
    DeliveryFailedEntry(11, DeliveryFailed("cpu", V1, WEB, 10, DOWN, 110)),
    DeliveryRestoredEntry(12, DeliveryRestored(120)),
    delivered(13),
    firing(14, check="mem", version=version_of("mem")),
    quarantined(15, identity=f"mem@{version_of('mem')}"),
    running(16, threshold=0.8, replaces=1),
    removed(16, version=V1),
    firing(16, version=V2, cause=Cause.CHECK_DEFINED),
    OperatorDropEntry(17, 170, "gone", (WEB,)),
    ScrapersConfigEntry(18, ScrapersConfigApplied(None, 180)),
    defined(19),
    removed(20, "up", UP_IDENTITY.rpartition("@")[2]),
)
"""An entry of every kind of the AuditEntry union that is a fact row: every
kind but those facts.py names in NOT_FACT_ROWS (a series' lifecycle edges,
PhaseEntry, are none).
With a version change, a frozen alert, a closed and an open episode, a failing and
restored delivery, a check defined and removed. A kind added to the union
fails tests/test_evidence.py until it is here, with a row, or excluded."""


def every_kind() -> ShardView:
    """A fold of EVERY_KIND."""
    return fold(*EVERY_KIND)


def real_store(data: Path) -> None:
    """A real store's audit: hot fires on a and b, a resolves, nanny is
    quarantined on a NaN with a's alert open, and delivery fails."""
    receiver = Switch(up=True)
    with open_disk_store(data, [hot(), NanBuggy()], receiver, lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(B, 1_000, 0.97)
        store.append(A, 2_000, 0.5)
        store.append(A, 3_000, 0.96)
        store.append(A, 4_000, math.nan)
        receiver.up = False
        store.append(B, 5_000, 0.1)


# The timeline's older pages, as the page takes them.

_BUTTON = re.compile(r'hx-get="/fragments/timeline\?before=(\d+)"')
_CARRIED = re.compile(r'\bdata-before="(\d+)"')


def older_button(page: str) -> int | None:
    """The `before` the page's "older facts" button asks for, None without one.
    A page has one button at most."""
    found = _BUTTON.findall(page)
    assert len(found) <= 1, found
    return int(found[0]) if found else None


def carried_before(response: str) -> int | None:
    """The `before` an older page says it answers (`data-before="N"`, once),
    None when it says none."""
    found = _CARRIED.findall(response)
    assert len(found) <= 1, found
    return int(found[0]) if found else None


def _main(response: str) -> str:
    """A response without its out-of-band elements: what htmx swaps into the
    request's target."""
    at, out = 0, []
    while found := re.search(r'<([a-zA-Z][a-zA-Z0-9-]*)\s[^>]*hx-swap-oob="', response[at:]):
        start = at + found.start()
        out.append(response[at:start])
        at = element(response, start)
    out.append(response[at:])
    return "".join(out)


def arrive_older(page: str, response: str) -> str:
    """`page` once an older page (`/fragments/timeline?before=N`) arrives, by
    the page's contract: a page that carries its `before` and finds the
    page's button asking for another one is stale (the list moved under the
    request) and is dropped; otherwise its out-of-band parts are swapped as
    htmx does, and the rest replaces the button (`#timeline-more`, the
    request's target, outerHTML).

    A response that carries no `before` is swapped whatever the page holds:
    what htmx does with one, the button's target re-read by id."""
    carried = carried_before(response)
    current = older_button(page)
    if carried is not None and carried != current:
        return page
    page = apply_swaps(page, response)
    if current is None:
        return page
    s, e = by_id(page, "timeline-more")
    return page[:s] + _main(response) + page[e:]


def timeline_lsns(page: str) -> tuple[list[int], list[int]]:
    """The LSNs of the shard timeline's rows as the page shows them, in
    document order: those of the live list (#timeline-rows), and the rest
    of the timeline section's (the older pages loaded)."""
    s, e = by_id(page, "timeline")
    section = page[s:e]
    rs, re_ = by_id(section, "timeline-rows")
    live = [int(n) for n in re.findall(r'<li id="f-(\d+)-\d+"', section[rs:re_])]
    older = [int(n) for n in re.findall(r'<li id="f-(\d+)-\d+"', section[:rs] + section[re_:])]
    return live, older


def answered(live: LiveShard, method: str, target: str, last_event_id: str | None = None) -> Reply:
    """`respond`'s whole answer: any target but the live stream's."""
    reply = respond(live, method, target, last_event_id)
    assert isinstance(reply, Reply), reply
    return reply
