"""The explorer's pages, laid out by a real browser, keep every text in its
box, keep sibling boxes apart and keep the path on one line where there is
room: the status page, every check page and an alert page of each check,
at 320, 375, 720 (where columns begin), 1440, 1920 and 2560 px, in UTC
and in the widest local zone.

The model of tests/test_page_width.py measured the path's crumbs only, so
the fix it asked for broke what it never looked at: the h1's cap
(`max-width: calc(100% - 2ch)`, meant for an h1 after a separator) left the
status page's lone h1 narrower than its own word and wrapped a check page's
badge under its name at 1440 px; and the time zone's longer label outgrew
the episodes' fixed `when` column, into `lasted`, and the status page's
problem box. A browser lays out every element, so nothing here models CSS:

- **Text stays in its box.** No element whose overflow is visible is
  wider inside than its box (`scrollWidth > clientWidth`), the page's root
  included: that is a sideways scroll.
- **Siblings stay apart.** What two sibling elements paint (their boxes,
  their texts' line fragments, their pictures) never intersects. An
  element's text running out of its box into the next one's is the
  visible bug; a box that clips (`overflow` not visible) paints only itself.
- **The path is one line from 1440 px.** Every text of the path shares one
  horizontal band: none starts below where another ends.
- **Columns line up, sized to their text.** From 1440 px each cell of a
  list's rows starts at one x across the rows (a series' strip is also one
  width: the strips share a time axis), and in the series and the episodes
  a column of varying text is as wide as its widest cell. The board is
  varied for it (`vary`): ages, states and durations differ in width.
- **A wrapped text keeps words on its lines.** A cell whose text takes
  more than one line is at least 8ch wide, and from 720 px an open
  alert's name keeps at least 10em: wrapping neither overflows nor overlaps, so a name
  column squeezed to 9 px by its neighbours' tracks (one character a line)
  passed every check above.
- **A label is cut only when its line cannot hold it.** An ellipsis on a
  crumb's group hides the label's value; it may only stand where the
  whole label is wider than the path's line.
- **In a narrow monospace font.** A third view sets the page in a font as
  narrow as Consolas (the stack's Windows font), so a width that stands
  for a glyph is checked in a font where Menlo's numbers do not hold.
- **In both zones.** UTC, kept in localStorage `gregoreo.zone` as the
  toggle keeps it, and the browser's own zone, `Pacific/Kiritimati`, whose
  label `UTC+14:00` is the widest zone.js writes (every local label is
  nine characters; `UTC-03:30` is as wide).

Each page is loaded once per zone and measured at each width by resizing
the one browser (tests/js/layout_harness.js, over the DevTools protocol);
the pages are served by `respond` from a live shard over the board's store,
as `query` serves them. One CSS px of slack absorbs subpixel rounding.

Opt-in with the other browser-side tests (`-m js`): it needs node and a
Chrome or Chromium (the `CHROME` variable, else one on the PATH, else
macOS' Google Chrome), and is skipped without them:

    uv run pytest -m js --no-cov tests/test_page_boxes.py
"""

import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from gregoreo import open_live_shard
from gregoreo.infrastructure.query_http import Reply, respond
from tests.board_store import D, E, Pager, board_config, board_store, minute, patient, slow
from tests.explain_store import WALL, NanBuggy, hot, warm
from tests.stores import open_disk_store
from tests.test_status_board import Board

MAC_CHROME = Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")


def chrome() -> str | None:
    found = os.environ.get("CHROME") or next(
        filter(None, map(shutil.which, ("google-chrome", "chromium", "chromium-browser"))), None
    )
    return found or (str(MAC_CHROME) if MAC_CHROME.is_file() else None)


pytestmark = [
    pytest.mark.js,
    pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed"),
    pytest.mark.skipif(chrome() is None, reason="no Chrome or Chromium"),
]

HARNESS = Path(__file__).resolve().parent / "js" / "layout_harness.js"
WIDTHS = (320, 375, 720, 1440, 1920, 2560)
ONE_LINE_FROM = 1440
NARROW = 0.5498
"""Consolas' advance, em: the stack's Windows font (`ui-monospace, Menlo,
Consolas, monospace`), narrower than Menlo's 0.602."""
NARROW_CSS = f"""
@font-face {{
  font-family: "narrow mono";
  src: local("Menlo"), local("Menlo-Regular"), local("DejaVu Sans Mono"),
    local("Liberation Mono"), local("Courier New");
  size-adjust: {NARROW / 0.602:.2%};
}}
body {{ font-family: "narrow mono", monospace; }}
"""
"""The page in a monospace font as narrow as Consolas: a local monospace
font scaled (`size-adjust` scales every glyph's advance alike), so every
glyph, `0` and `›` alike, is NARROW em wide. A length that stands for a
glyph must follow the font (`1ch`), not Menlo's numbers (`0.6em`)."""
ZONES = (
    {
        "name": "UTC",
        "timezone": "Pacific/Kiritimati",
        "kept": "utc",
    },
    {
        "name": "UTC+14:00",
        "timezone": "Pacific/Kiritimati",
        "kept": None,
    },
    {
        "name": "UTC, narrow monospace",
        "timezone": "Pacific/Kiritimati",
        "kept": "utc",
        "css": NARROW_CSS,
    },
)


def serve(live) -> HTTPServer:
    """`respond`'s answers over HTTP on a free port; the live stream (which
    the pages open) is answered 204, so the browser lets it go."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            reply = respond(live, "GET", self.path)
            if not isinstance(reply, Reply):
                self.send_response(204)
                self.end_headers()
                return
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.content_type)
            self.send_header("Content-Length", str(len(reply.body)))
            self.end_headers()
            self.wfile.write(reply.body)

        def log_message(self, *args) -> None:
            pass

    return HTTPServer(("127.0.0.1", 0), Handler)


LATER = 400 * 86_400_000
"""How long after the board's story the varied rows' samples come, ms."""


def vary(data: Path, written: dict) -> None:
    """The board, with rows whose texts differ in width: 400 days after its
    story host e reports once more (still OK), so every series that changed
    long ago is `400d 0h data` old and every open episode `firing 400d 0h
    data so far`, while host d fires 45 s before that (`45s data`, `firing
    45s data so far`). On the board alone every series row said the same
    words, so columns sized per row lined up by chance; with these a
    column sized to its own row's text moves, and a fixed em width runs
    over. The store is opened again as `ingest` reopens it, the pager
    still down."""
    last = max(at for samples in written.values() for at, _ in samples)
    pager = Pager()
    pager.up = False
    clock = iter(range(WALL + 20_000_000, WALL + 30_000_000, 1_000))
    checks = [hot(), warm(), NanBuggy(), slow(), patient(), minute()]
    with open_disk_store(data, checks, pager, lambda: next(clock)) as store:
        for labels, at, value in ((D, last + LATER - 45_000, 0.99), (E, last + LATER, 0.2)):
            store.append(labels, at, value)
            written[labels["host"]].append((at, value))


@pytest.fixture(scope="module")
def laid_out(tmp_path_factory) -> list[dict]:
    """Every page's measures at every width in both zones."""
    data = tmp_path_factory.mktemp("boxes") / "data"
    status: list = []
    written = board_store(data, status)
    vary(data, written)
    with open_live_shard(data, board_config()) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        board = Board(data, written, live)
        checks = [p for p in board.by_path if p.startswith("/checks/") and p.count("/") == 2]
        alerts = {}
        for p in board.by_path:
            if p.count("/") > 2:
                alerts.setdefault(p.split("/")[2], p)
        paths = ["/", *checks, *alerts.values()]
        server = serve(live)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            done = subprocess.run(
                ["node", str(HARNESS)],
                input=json.dumps(
                    {
                        "chrome": chrome(),
                        "base": f"http://127.0.0.1:{server.server_address[1]}",
                        "paths": paths,
                        "widths": list(WIDTHS),
                        "zones": list(ZONES),
                    }
                ),
                capture_output=True,
                text=True,
                timeout=120,
                check=False,
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert {m["path"] for m in measured} == set(paths)
    assert len(measured) == len(paths) * len(WIDTHS) * len(ZONES)
    return measured


def test_every_kind_of_page_is_laid_out(laid_out):
    paths = {m["path"] for m in laid_out}
    assert "/" in paths
    assert any(p.count("/") == 2 and p.startswith("/checks/") for p in paths)
    assert any(p.count("/") > 2 for p in paths)


def test_no_text_runs_out_of_its_box(laid_out):
    found = [
        (m["path"], m["zone"], m["width"], o["what"], o["client"], o["scroll"])
        for m in laid_out
        for o in m["overflows"]
    ]
    assert not found, "\n".join(map(str, found))


def test_no_two_sibling_boxes_intersect(laid_out):
    found = [
        (m["path"], m["zone"], m["width"], o["a"], o["b"], o["at"])
        for m in laid_out
        for o in m["overlaps"]
    ]
    assert not found, "\n".join(map(str, found))


def test_the_path_is_one_line_where_there_is_room(laid_out):
    """From 1440 px every crumb fits beside the others (a group label longer
    than a whole line is the exception: no line holds it, and it is cut
    with an ellipsis), and their texts share one band."""
    found, measured = [], 0
    for m in laid_out:
        if m["width"] < ONE_LINE_FROM:
            continue
        assert m["crumbs"], (m["path"], "no path")
        if not m["crumbs"]["room"]:
            continue
        texts = m["crumbs"]["texts"]
        lowest_top = max(top for top, _ in texts)
        highest_bottom = min(bottom for _, bottom in texts)
        if lowest_top >= highest_bottom:
            found.append((m["path"], m["zone"], m["width"], lowest_top, highest_bottom))
        measured += 1
    assert not found, "\n".join(map(str, found))
    wide = [m for m in laid_out if m["width"] >= ONE_LINE_FROM]
    assert measured >= len(wide) // 2, (measured, len(wide))


COLUMNS_FROM = 1440
"""From here a list's rows lay their cells out in columns (a phone stacks
them under the name)."""


def test_each_column_of_a_list_starts_at_one_x(laid_out):
    """The series and the episodes share their list's columns: each cell of
    a row starts where the same cell of every other row starts, and a
    series' strip is as wide as every other's (they share one time axis).
    A column sized per row, to its own text, moves with that text."""
    found, lists = [], 0
    for m in laid_out:
        if m["width"] < COLUMNS_FROM:
            continue
        for column in m["columns"]:
            for key, cells in column["cells"].items():
                if len(cells) < 2:
                    continue
                lefts = sorted({round(left) for left, *_ in cells})
                widths = sorted({round(width) for _, width, *_ in cells})
                if lefts[-1] - lefts[0] > 1:
                    found.append((m["path"], m["zone"], m["width"], key, "starts at", lefts))
                if key == "history" and widths[-1] - widths[0] > 1:
                    found.append((m["path"], m["zone"], m["width"], key, "is wide", widths))
                lists += 1
    assert not found, "\n".join(map(str, found))
    assert lists, "no list of rows measured"


def test_no_label_is_cut_where_its_line_holds_it(laid_out):
    """A label cut with an ellipsis (a crumb's group) is cut only when its
    whole text is wider than its line: shorter, a phone shows `host…` for
    `host=e` and its value is gone (the title holds it, and a phone has no
    hover)."""
    found = [
        (m["path"], m["zone"], m["width"], c["what"], round(c["needs"], 1), round(c["line"], 1))
        for m in laid_out
        for c in m["clipped"]
        if c["needs"] <= c["line"] + 1
    ]
    assert not found, "\n".join(map(str, found))


def test_the_narrow_view_is_as_narrow_as_consolas(laid_out):
    """The narrow view measures what it claims: the path's `0` is Consolas'
    width there (else the font was not found, and that view proves nothing),
    and Menlo's elsewhere."""
    for m in laid_out:
        if m["advance"] is None:
            continue
        expected = NARROW if m["zone"] == ZONES[2]["name"] else 0.602
        assert abs(m["advance"] - expected) < 0.004, (m["path"], m["zone"], m["advance"])


SIZED_TO_CONTENT = {
    "series": ("state", "age", "flap"),
    "episodes": ("state", "when", "lasted"),
}
"""The columns of the series and the episodes that hold texts of varying
width: each is as wide as its widest cell (`max-content`)."""


def test_a_column_of_varying_text_is_as_wide_as_its_widest_cell(laid_out):
    """No guessed width: a fixed em width wide enough for today's texts
    leaves the column wider than any of them (and the next zone label or
    duration may outgrow it), so the column is exactly its widest cell."""
    found, seen = [], 0
    for m in laid_out:
        if m["width"] < COLUMNS_FROM:
            continue
        for column in m["columns"]:
            kind = next((k for k in SIZED_TO_CONTENT if f".{k}" in column["list"].split()[0]), None)
            for key in SIZED_TO_CONTENT.get(kind, ()):
                cells = column["cells"].get(key, [])
                if not cells:
                    continue
                width = max(w for _, w, *_ in cells)
                widest = max(c for _, _, c, *_ in cells)
                if width > widest + 1:
                    found.append((m["path"], m["zone"], m["width"], kind, key, width, widest))
                seen += 1
    assert not found, "\n".join(map(str, found))
    assert seen, "no series or episodes column measured"


# A cell's text wraps only on a line that holds a word.

SHORTEST_LINE = 8
"""The fewest characters (`ch`) a cell that wraps its text gives each line:
a column squeezed narrower than this breaks a name into a few characters a
line, which neither overflows nor overlaps anything, and is unreadable."""


def test_no_cell_wraps_its_text_on_lines_of_a_few_characters(laid_out):
    """In every list, at every width and in every view, a cell whose text
    takes more than one line is at least 8ch wide. A short text in a narrow
    column (a badge, a count) stays on one line and is fine; a column taken
    to a few px by its neighbours' tracks breaks every name a character a
    line: on `/` at 1440 px the open alerts' names were 9 px wide, and the
    row of the board's longest label 4115 px tall."""
    found, seen = [], 0
    for m in laid_out:
        for column in m["columns"]:
            for key, cells in column["cells"].items():
                for _, width, _, ch, lines, _ in cells:
                    if lines < 2:
                        continue
                    seen += 1
                    if width < SHORTEST_LINE * ch - 0.5:
                        where = (m["path"], m["zone"], m["width"], column["list"], key)
                        found.append((*where, round(width, 1), lines, "lines", round(ch, 2)))
    assert not found, "\n".join(map(str, found))
    assert seen, "no cell wraps its text: the board's long label no longer tests this"


NAME_FROM = 720
"""From here (the wide layout's breakpoint) an open alert's name has a
column of its own beside its state, value, since and notice."""
NAME_FLOOR = 10
"""The narrowest an open alert's name column may be there, in the list's em."""


def test_an_open_alerts_name_is_at_least_ten_em_wide_where_columns_are(laid_out):
    """Where the status page lays its open alerts out in columns, the name's
    column keeps at least 10em, whatever the other columns' texts take: the
    room comes from them (the since text may wrap), never from the name,
    which is what the row is about. Every other track of the list is sized
    in em or to its text, so the name's `1fr` was what was left: 9 px at
    1440 px, in a 668 px card. (The episodes' name, beside its own columns,
    keeps the general rule above: at 720 and 1440 px in UTC+14:00 it is
    121 to 125 px, about 15 characters a line.)"""
    found, seen = [], 0
    for m in laid_out:
        if m["width"] < NAME_FROM:
            continue
        for column in m["columns"]:
            if not column["list"].startswith("ul.rows.alerts "):
                continue
            for _, width, _, _, _, em in column["cells"].get("name", []):
                seen += 1
                if width < NAME_FLOOR * em - 0.5:
                    where = (m["path"], m["zone"], m["width"])
                    found.append((*where, round(width, 1), "px, not", NAME_FLOOR * em))
    assert not found, "\n".join(map(str, found))
    assert seen, "no open alert's name measured"
