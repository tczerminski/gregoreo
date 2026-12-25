"""The explorer's pages, laid out by a real browser, keep every text in its
box, keep sibling boxes apart and keep the path on one line where there is
room: the status page, every check page and an alert page of each check,
and the status page of shards that owe or owed notifications, while they
wait, beside a banner too, once they are overdue and once they are delivered,
at 320, 375, 720 (where columns begin), 1440, 1920 and 2560 px, in UTC and in
the widest local zone.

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
import math
import os
import re
import shutil
import signal
import subprocess
import threading
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timezone, tzinfo
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any, override
from zoneinfo import ZoneInfo

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.query import open_live_shard
from gregoreo.query.adapters.http.query_http import Reply, respond
from gregoreo.query.application.board_watch import BoardWatch
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.page_parts import alert_href
from tests.board_store import LONG, D, E, Pager, board_config, board_store, minute, patient, slow
from tests.board_tools import tree
from tests.delivering import report_all
from tests.explain_store import TEMP, WALL, NanBuggy, hot, shard_config, warm
from tests.gateway_peers import Clock
from tests.page_tools import answered
from tests.stores import open_disk_store
from tests.test_board_watch import Wall
from tests.test_live_overdue import ticks_behind
from tests.test_status_board import Board, contrast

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
TOUCH_WIDTH = 375
"""The width a finger is tried at (a phone's), in the first view only: a
tap and a drag cost a few frames each, and the readout's other probes
already cover every width and view."""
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


def serve(live: LiveShard, others: Mapping[str, Reply] | None = None) -> HTTPServer:
    """`respond`'s answers over HTTP on a free port, and those of `others`, by
    their paths; the live stream (which the pages open) is answered 204, so
    the browser lets it go."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            reply = (others or {}).get(self.path) or respond(live, "GET", self.path)
            if not isinstance(reply, Reply):
                self.send_response(204)
                self.end_headers()
                return
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.content_type)
            self.send_header("Content-Length", str(len(reply.body)))
            self.end_headers()
            self.wfile.write(reply.body)

        @override
        def log_message(self, *args: object) -> None:
            pass

    return HTTPServer(("127.0.0.1", 0), Handler)


WAITING, OVERDUE, SETTLED, HELD = "/waiting", "/overdue", "/settled", "/held"
"""Where the status pages of `owed_pages` are served: before and after the
wait turns overdue, once all is delivered, and, of another shard, while one
waits and a quarantine has a banner."""
LONG_CHECK = "free_space_left_on_the_volume_of_the_write_ahead_log_of_the_primary_database"
"""A check's name with nowhere to break, wider than a phone (75 characters)."""


def owed_pages(data: Path, newest: int) -> dict[str, Reply]:
    """The status page of a shard that owes two notifications, the oldest of a
    long check for a long group, by `WAITING`, `OVERDUE` and `SETTLED`, and
    of one with a quarantine beside what it owes, by `HELD`. `newest`: the
    time of their samples, so that their data times are of the board's day."""
    clock, wall = Clock(), Wall(WALL + 20_000_000)
    held = [hot(), NanBuggy()]
    with (
        open_disk_store(data / "held", held, clock=wall) as store,
        open_live_shard(data / "held", shard_config(*held)) as live,
    ):
        store.append(E, newest, 0.95)
        store.append(E, newest + 1, math.nan)
        for _ in ticks_behind(live):
            pass
        pages = {HELD: answered(live, "GET", "/")}
    checks = [Check(LONG_CHECK, TEMP, 0.9, independent_by=["host"])]
    with (
        open_disk_store(data / "owed", checks, clock=wall) as store,
        open_live_shard(
            data / "owed", shard_config(*checks), watch=BoardWatch(clock, wall)
        ) as live,
    ):
        store.append(LONG, newest, 0.95)
        store.append(E, newest, 0.95)
        for _ in ticks_behind(live):
            pass
        pages[WAITING] = answered(live, "GET", "/")
        clock.now = 60.0
        live.tick()
        pages[OVERDUE] = answered(live, "GET", "/")
        report_all(store, at=wall.now)
        live.tick()
        pages[SETTLED] = answered(live, "GET", "/")
        return pages


LATER = 400 * 86_400_000
"""How long after the board's story the varied rows' samples come, ms."""


LONG_VALUE = 0.1 + 0.2
"""The long label's late value: its repr, `0.30000000000000004`, is the
longest a float's says, so its readout's value and moment (with the day:
nanny's chart spans the 400 days) take more than a phone's line."""


LONG_FIRING = 0.9876543210987654
"""Host d's late value, firing hot and warm: its value's text is wider
than 14em."""


def vary(data: Path, written: Mapping[str, Any]) -> None:
    """The board, with rows whose texts differ in width: 400 days after its
    story host e reports once more (still OK), so every series that changed
    long ago is `400d 0h data` old and every open episode `firing 400d 0h
    data so far`, while host d fires 45 s before that (`45s data`, `firing
    45s data so far`), at a value of 17 digits (`0.9876543210987654 > 0.9`,
    24 characters, over 14em in Menlo), and the long label reports
    `0.30000000000000004` 30 s before it. On the board alone every series row said the same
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
        late = (
            (D, last + LATER - 45_000, LONG_FIRING),
            (LONG, last + LATER - 30_000, LONG_VALUE),
            (E, last + LATER, 0.2),
        )
        for labels, at, value in late:
            store.append(labels, at, value)
            written[labels["host"]].append((at, value))


def hovered(
    html: str, evidence: Mapping[str, Any], written: dict[str, list[tuple[int, float]]]
) -> list[int]:
    """The data times the readout is probed at on an alert page: its chart's
    first and last vertex (the left and right edges), its highest sample
    (the top edge) and every decision's sample (a marker's point)."""
    chart = next(n for n in tree(html).walk() if n.tag == "svg" and "chart" in n.classes())
    times = [
        int(t)
        for line in chart.walk()
        if line.tag == "polyline"
        for t in line.attrs["data-t"].split()
    ]
    samples = dict(written[evidence["group"]["host"]])
    finite = [t for t in times if math.isfinite(samples[t])]
    highest = max(finite, key=lambda t: samples[t])
    decided = [t for t in decisions(evidence) if t in times]
    return sorted({times[0], times[-1], highest, *decided})


def decisions(evidence: Mapping[str, Any]) -> dict[int, dict[str, Any]]:
    """Each decision's transition fact, by the data time of its sample."""
    return {
        sample["timestamp"]: fact
        for fact in evidence["facts"]
        if fact["kind"] == "transition"
        for sample in fact["inputs"]
        if isinstance(sample["value"], int | float) and math.isfinite(sample["value"])
    }


HARNESS_TIMEOUT = 600
"""Seconds the harness may take: about 12 alone, and over 120 (the old
limit) beside a parallel test run, when the timeout errored every test of
the module at once. Generous, as it only bounds a hang."""


def laid_out_by_harness(given: str) -> subprocess.CompletedProcess[Any]:
    """The harness run on `given`, in a process group of its own: on a
    timeout the group is stopped whole, so no headless Chrome outlives it
    (killing node alone left its Chrome running)."""
    harness = subprocess.Popen(
        ["node", str(HARNESS)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        out, err = harness.communicate(given, timeout=HARNESS_TIMEOUT)
    except subprocess.TimeoutExpired:
        os.killpg(harness.pid, signal.SIGKILL)
        harness.communicate()
        raise
    return subprocess.CompletedProcess(harness.args, harness.returncode, out, err)


@pytest.fixture(scope="module")
def run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """Every page's measures at every width in every view (`measured`), the
    board's samples as written (`written`, by host) and each alert page's
    evidence (`evidence`, by path), as the query API answers it."""
    data = tmp_path_factory.mktemp("boxes") / "data"
    status: list[Any] = []
    written = board_store(data, status)
    vary(data, written)
    with open_live_shard(data, board_config()) as live:
        for _ in range(10_000):
            live.tick()
            if live.shard()["reader"]["caught_up"]:
                break
        board = Board(written, live)
        checks = [p for p in board.by_path if p.startswith("/checks/") and p.count("/") == 2]
        alerts: dict[str, str] = {}
        for p in board.by_path:
            if p.count("/") > 2:
                alerts.setdefault(p.split("/")[2], p)
        # Two pages more, for the last-sample label at both ends of a plot:
        # slow on the long label, open since the story and sampled 30 s
        # before the log's newest sample (its label at the plot's right
        # edge), and hot on b, quiet since the story's day (its label near
        # the left edge, on another day than the page's).
        extra = [
            alert_href(a["check"], a["evidence"]["group_key"], a["evidence"]["opened"]["lsn"])
            for a in board.alerts
            if a["evidence"]["closed"] is None
            and (a["check"], a["evidence"]["group"]["host"])
            in (("slow", LONG["host"]), ("hot", "b"))
        ]
        assert len(extra) == 2, extra
        owed = owed_pages(tmp_path_factory.mktemp("owed"), board.newest)
        paths = ["/", *owed, *checks, *alerts.values(), *extra]
        evidence = {}
        for alert in board.alerts:
            found = alert["evidence"]
            href = alert_href(alert["check"], found["group_key"], found["opened"]["lsn"])
            if href in alerts.values():
                evidence[href] = found
        assert len(evidence) == len(alerts), (sorted(evidence), alerts)
        readout = {
            path: hovered(board.by_path[path], found, written) for path, found in evidence.items()
        }
        server = serve(live, owed)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            done = laid_out_by_harness(
                json.dumps(
                    {
                        "chrome": chrome(),
                        "base": f"http://127.0.0.1:{server.server_address[1]}",
                        "paths": paths,
                        "widths": list(WIDTHS),
                        "zones": list(ZONES),
                        "readout": readout,
                        "touch": TOUCH_WIDTH,
                    }
                )
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert {m["path"] for m in measured} == set(paths)
    assert len(measured) == len(paths) * len(WIDTHS) * len(ZONES)
    return {"measured": measured, "written": written, "evidence": evidence}


@pytest.fixture(scope="module")
def laid_out(run: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Every page's measures at every width in every view."""
    measured: list[dict[str, Any]] = run["measured"]
    return measured


def test_every_kind_of_page_is_laid_out(laid_out: list[dict[str, Any]]) -> None:
    paths = {m["path"] for m in laid_out}
    assert {"/", WAITING, OVERDUE, SETTLED, HELD} <= paths
    assert any(p.count("/") == 2 and p.startswith("/checks/") for p in paths)
    assert any(p.count("/") > 2 for p in paths)


def test_the_pages_of_what_is_owed_show_the_line_and_the_banner(
    laid_out: list[dict[str, Any]],
) -> None:
    """What the boxes of the two pages are measured for is on them, at every width."""
    count = len(WIDTHS) * len(ZONES)
    shown = {
        path: [m["owed"] for m in laid_out if m["path"] == path] for path in (WAITING, OVERDUE)
    }
    assert [owed["banner"] for owed in shown[WAITING]] == [None] * count
    assert [owed["line"]["text"] for owed in shown[WAITING]] == ["2 notifications owed"] * count
    assert [owed["line"] for owed in shown[OVERDUE]] == [None] * count
    for owed in shown[OVERDUE]:
        assert f"oldest: {LONG_CHECK} · host=l" in owed["banner"]


def test_the_quiet_line_is_muted_its_link_included(laid_out: list[dict[str, Any]]) -> None:
    """A wait that is not overdue asks for nothing: a link in the links' own
    colour would be the brightest thing in the section. The underline says
    that it is one."""
    pages = [m for m in laid_out if m["path"] == WAITING]
    assert pages
    for m in pages:
        line = m["owed"]["line"]
        assert line["color"] == m["tokens"]["muted"]
        assert line["link"] == line["color"], (m["zone"], m["width"])
        assert line["decoration"] == "underline"


def test_a_banners_link_keeps_the_links_colour(laid_out: list[dict[str, Any]]) -> None:
    """Only the quiet line's link is muted: a banner's leads to what is wrong."""
    for path in ("/", OVERDUE):
        pages = [m for m in laid_out if m["path"] == path]
        assert pages
        for m in pages:
            assert set(m["owed"]["links"]) == {m["tokens"]["link"]}, (path, m["zone"], m["width"])


def test_the_quiet_line_has_a_margin_of_10_px_above_and_none_below(
    laid_out: list[dict[str, Any]],
) -> None:
    """The computed margins, not the distance to what is above: the grid's gap
    comes on top of them."""
    waiting = [m["owed"] for m in laid_out if m["path"] == WAITING]
    assert waiting
    assert {owed["line"]["margin"] for owed in waiting} == {"10px 0px 0px"}


def test_no_open_problems_alone_keeps_a_paragraph_s_margins(
    laid_out: list[dict[str, Any]],
) -> None:
    """1em of 13 px above and below: what is said of the quiet line is not said
    of the section when nothing is owed."""
    settled = [m["owed"] for m in laid_out if m["path"] == SETTLED]
    assert settled
    assert [owed["line"] for owed in settled] == [None] * len(settled)
    assert {owed["nothing"] for owed in settled} == {"13px 0px"}


def test_the_quiet_line_is_as_far_from_no_open_problems_as_from_a_banner(
    laid_out: list[dict[str, Any]],
) -> None:
    """16 px, its margin and the grid's gap. Two muted lines about one subject,
    with the first one's own margin between them too, read as two blocks."""
    above = {
        (path, m["owed"]["line"]["above"])
        for path in (HELD, WAITING)
        for m in laid_out
        if m["path"] == path
    }
    assert above == {(HELD, 16), (WAITING, 16)}


def test_no_text_runs_out_of_its_box(laid_out: list[dict[str, Any]]) -> None:
    found = [
        (m["path"], m["zone"], m["width"], o["what"], o["client"], o["scroll"])
        for m in laid_out
        for o in m["overflows"]
    ]
    assert not found, "\n".join(map(str, found))


def test_no_two_sibling_boxes_intersect(laid_out: list[dict[str, Any]]) -> None:
    found = [
        (m["path"], m["zone"], m["width"], o["a"], o["b"], o["at"])
        for m in laid_out
        for o in m["overlaps"]
    ]
    assert not found, "\n".join(map(str, found))


def test_the_path_is_one_line_where_there_is_room(laid_out: list[dict[str, Any]]) -> None:
    """From 1440 px every crumb fits beside the others (a group label longer
    than a whole line is the exception: no line holds it, and it is cut
    with an ellipsis), and their texts share one band."""
    found: list[tuple[object, ...]] = []
    measured = 0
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


def test_each_column_of_a_list_starts_at_one_x(laid_out: list[dict[str, Any]]) -> None:
    """The series and the episodes share their list's columns: each cell of
    a row starts where the same cell of every other row starts, and a
    series' strip is as wide as every other's (they share one time axis).
    A column sized per row, to its own text, moves with that text."""
    found: list[tuple[object, ...]] = []
    lists = 0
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


def test_no_label_is_cut_where_its_line_holds_it(laid_out: list[dict[str, Any]]) -> None:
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


def test_the_narrow_view_is_as_narrow_as_consolas(laid_out: list[dict[str, Any]]) -> None:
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


def test_a_column_of_varying_text_is_as_wide_as_its_widest_cell(
    laid_out: list[dict[str, Any]],
) -> None:
    """No guessed width: a fixed em width wide enough for today's texts
    leaves the column wider than any of them (and the next zone label or
    duration may outgrow it), so the column is exactly its widest cell."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in laid_out:
        if m["width"] < COLUMNS_FROM:
            continue
        for column in m["columns"]:
            kind = next((k for k in SIZED_TO_CONTENT if f".{k}" in column["list"].split()[0]), None)
            for key in SIZED_TO_CONTENT[kind] if kind is not None else ():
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


def test_no_cell_wraps_its_text_on_lines_of_a_few_characters(
    laid_out: list[dict[str, Any]],
) -> None:
    """In every list, at every width and in every view, a cell whose text
    takes more than one line is at least 8ch wide. A short text in a narrow
    column (a badge, a count) stays on one line and is fine; a column taken
    to a few px by its neighbours' tracks breaks every name a character a
    line: on `/` at 1440 px the open alerts' names were 9 px wide, and the
    row of the board's longest label 4115 px tall."""
    found: list[tuple[object, ...]] = []
    seen = 0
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


def test_an_open_alerts_name_is_at_least_ten_em_wide_where_columns_are(
    laid_out: list[dict[str, Any]],
) -> None:
    """Where the status page lays its open alerts out in columns, the name's
    column keeps at least 10em, whatever the other columns' texts take: the
    room comes from them (the since text may wrap), never from the name,
    which is what the row is about. Every other track of the list is sized
    in em or to its text, so the name's `1fr` was what was left: 9 px at
    1440 px, in a 668 px card. (The episodes' name, beside its own columns,
    keeps the general rule above: at 720 and 1440 px in UTC+14:00 it is
    121 to 125 px, about 15 characters a line.)"""
    found: list[tuple[object, ...]] = []
    seen = 0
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


# The chart's point readout (static/chart.js): a dot on the point and a label
# beside it, probed at every alert page probed above, in every view.

KIRITIMATI = ZoneInfo("Pacific/Kiritimati")


def zone_of(view: str, switched_to: str | None = None) -> timezone | ZoneInfo:
    """The zone a view shows its moments in (after a press of the toggle's
    `switched_to` button, when given)."""
    kept = next(z for z in ZONES if z["name"] == view)["kept"]
    chosen = switched_to or ("utc" if kept == "utc" else "local")
    return UTC if chosen == "utc" else KIRITIMATI


def moment(t: int, zone: tzinfo | None, start: int, end: int) -> str:
    """A moment as the page says it in `zone`: `HH:MM:SS <label> data`, its
    day first where the chart's window spans more than one day there."""
    at = datetime.fromtimestamp(t / 1000, zone)
    utc_offset = at.utcoffset()
    assert utc_offset is not None  # an aware datetime: `zone` is a tzinfo
    offset = utc_offset.total_seconds() // 60
    label = (
        "UTC"
        if zone is UTC
        else f"UTC{'+' if offset >= 0 else '-'}{int(abs(offset)) // 60:02}:{int(abs(offset)) % 60:02}"
    )
    days = {datetime.fromtimestamp(ms / 1000, zone).date() for ms in (start, end - 1)}
    day = f"{at:%Y-%m-%d} " if len(days) > 1 else ""
    return f"{day}{at:%H:%M:%S} {label} data"


def readouts(run: Mapping[str, Any]) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Each probed chart: (its page's measure, the chart's probe)."""
    found = [(m, chart) for m in run["measured"] for chart in m.get("readout", [])]
    assert found, "no chart probed"
    return found


def expected_words(
    run: Mapping[str, Any],
    m: Mapping[str, Any],
    chart: Mapping[str, Any],
    t: int,
    zone: timezone | ZoneInfo,
) -> list[str]:
    """What the label of the point at `t` must say: its series, its value
    and its moment, from the board's own samples and the query API's
    evidence; a decision's transition, LSN and cause besides."""
    found = run["evidence"][m["path"]]
    host = found["group"]["host"]
    value = dict(run["written"][host])[t]
    words = [f'temp{{host="{host}"}}', repr(value), moment(t, zone, chart["start"], chart["end"])]
    fact = decisions(found).get(t)
    if fact is not None:
        words += [
            f"{fact['from']} → {fact['to']}",
            f"LSN {fact['lsn']}",
            fact["cause"],
        ]
    return words


def said(label: Mapping[str, Any] | None, word: str) -> bool:
    """`word` stands whole in the label: in its text, its lines (`tspan`s)
    read apart (a line's end is a word's end), read on (a long selector
    wrapped across lines) or read on across a space (a moment wrapped
    between its words)."""
    if label is None:
        return False
    left = r"(?<![\w.])" if re.match(r"[\w.]", word) else ""
    right = r"(?![\w])" if re.search(r"\w$", word) else ""
    pattern = re.compile(left + re.escape(word) + right)
    lines = label["lines"]
    texts = [label["text"], "\n".join(lines), "".join(lines), " ".join(lines)]
    return any(pattern.search(text) for text in texts)


def test_a_point_pointed_at_shows_a_dot_on_it_in_its_series_colour(run: Mapping[str, Any]) -> None:
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            where = (m["path"], m["zone"], m["width"], h["t"])
            if h["dot"] is None:
                found.append((*where, "no dot"))
                continue
            left, top, right, bottom = h["dot"]["rect"]
            centre = ((left + right) / 2, (top + bottom) / 2)
            if math.dist(centre, h["at"]) > 1.5:
                found.append((*where, "dot at", centre, "point at", h["at"]))
            if right - left < 6:
                found.append((*where, "dot narrower than 6 px", right - left))
            if h["dot"]["fill"] != h["stroke"]:
                found.append((*where, "dot", h["dot"]["fill"], "line", h["stroke"]))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_its_label_says_the_series_the_value_and_the_moment_in_the_zone_chosen(
    run: Mapping[str, Any],
) -> None:
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            where = (m["path"], m["zone"], m["width"], h["t"])
            text = h["label"]["text"] if h["label"] else ""
            words = expected_words(run, m, chart, h["t"], zone_of(m["zone"]))
            missing = [w for w in words[:3] if not said(h["label"], w)]
            if missing:
                found.append((*where, text, "lacks", missing))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_a_decisions_point_also_says_its_transition_lsn_and_cause(run: Mapping[str, Any]) -> None:
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            words = expected_words(run, m, chart, h["t"], zone_of(m["zone"]))
            if len(words) == 3:
                continue
            text = h["label"]["text"] if h["label"] else ""
            missing = [w for w in words[3:] if not said(h["label"], w)]
            if missing:
                found.append((m["path"], m["zone"], m["width"], h["t"], text, "lacks", missing))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no decision's point probed"


def test_the_label_stays_inside_the_plot_and_off_its_dot(run: Mapping[str, Any]) -> None:
    """At every width, a point at the right edge (the last), at the top (the
    highest) and everywhere else probed: the label is within the chart's
    box, flipped left or below where it must be, and never on its dot."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        box = chart["box"]
        for h in chart["hovers"]:
            if h["label"] is None:
                found.append((m["path"], m["zone"], m["width"], h["t"], "no label"))
                continue
            left, top, right, bottom = h["label"]["rect"]
            where = (m["path"], m["zone"], m["width"], h["t"])
            if (
                left < box[0] - 0.5
                or top < box[1] - 0.5
                or right > box[2] + 0.5
                or bottom > box[3] + 0.5
            ):
                found.append((*where, "label", h["label"]["rect"], "outside", box))
            if h["dot"] is not None:
                d = h["dot"]["rect"]
                if (
                    min(right, d[2]) - max(left, d[0]) > 0.5
                    and min(bottom, d[3]) - max(top, d[1]) > 0.5
                ):
                    found.append((*where, "label", h["label"]["rect"], "covers its dot", d))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_the_keyboard_moves_the_dot_and_the_label(run: Mapping[str, Any]) -> None:
    """End shows the newest point, ArrowLeft the one before it."""
    found: list[tuple[object, ...]] = []
    for m, chart in readouts(run):
        for key, shown in chart["keyboard"].items():
            text = shown["label"]["text"] if shown["label"] else ""
            want = moment(shown["t"], zone_of(m["zone"]), chart["start"], chart["end"])
            if shown["dot"] is None or not said(shown["label"], want):
                found.append((m["path"], m["zone"], m["width"], key, text, "lacks", want))
    assert not found, "\n".join(map(str, found[:40]))


def test_switching_the_zone_rewrites_the_label_shown(run: Mapping[str, Any]) -> None:
    """With a point shown, pressing the zone toggle's other button rewrites
    its label in the zone now chosen, without a reload."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        if chart["switched"] is None:
            continue
        s = chart["switched"]
        after = s["after"]["label"]["text"] if s["after"]["label"] else ""
        want = moment(s["t"], zone_of(m["zone"], s["to"]), chart["start"], chart["end"])
        if not said(s["after"]["label"], want):
            found.append((m["path"], m["zone"], m["width"], s["to"], after, "lacks", want))
        seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_the_corner_readout_is_gone_and_leaving_hides_the_point(run: Mapping[str, Any]) -> None:
    found: list[tuple[object, ...]] = []
    for m, chart in readouts(run):
        where = (m["path"], m["zone"], m["width"])
        if chart["corner"]:
            found.append((*where, "a corner readout ([data-readout]) is still drawn"))
        if chart["leave"]["dot"] is not None or chart["leave"]["label"] is not None:
            found.append((*where, "still shown after pointerleave", chart["leave"]))
    assert not found, "\n".join(map(str, found[:40]))


def _crosses(a: list[float], b: list[float]) -> bool:
    """Two boxes [left, top, right, bottom] share more than half a px each way."""
    return min(a[2], b[2]) - max(a[0], b[0]) > 0.5 and min(a[3], b[3]) - max(a[1], b[1]) > 0.5


def _within(inner: list[float], outer: list[float]) -> bool:
    return (
        inner[0] >= outer[0] - 0.5
        and inner[1] >= outer[1] - 0.5
        and inner[2] <= outer[2] + 0.5
        and inner[3] <= outer[3] + 0.5
    )


def test_the_label_lies_on_a_backing_inside_the_plot_over_no_other_text(
    run: Mapping[str, Any],
) -> None:
    """On a phone the label was written over the y axis' `0.9`, the
    threshold's `> 0.9` and a decision's `RESOLVED`, each glyph haloed, the
    two texts one smear. The label sits on a backing in the panel's colour
    (`[data-readout-backing]`, holding its text), and the two lie inside
    the plot (its gridlines across, its crosshair down), clear of every
    other text the chart shows (its ticks, the threshold's label, the
    decisions' words) and of its own dot: at every width, in every view,
    at an ordinary point, a decision's, the right edge and the top."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            where = (m["path"], m["zone"], m["width"], h["t"])
            if h["label"] is None or h["backing"] is None:
                found.append((*where, "no label" if h["label"] is None else "no backing"))
                continue
            label, backing = h["label"]["rect"], h["backing"]["rect"]
            if h["backing"]["fill"] != h["panel"]:
                found.append((*where, "backing", h["backing"]["fill"], "panel", h["panel"]))
            if not _within(label, backing):
                found.append((*where, "label", label, "outside its backing", backing))
            if not _within(backing, h["plot"]):
                found.append((*where, "backing", backing, "outside the plot", h["plot"]))
            found.extend(
                (*where, "over", repr(other["text"]), other["rect"], backing)
                for other in h["others"]
                if _crosses(backing, other["rect"])
            )
            if h["dot"] is not None and _crosses(backing, h["dot"]["rect"]):
                found.append((*where, "backing", backing, "covers its dot", h["dot"]["rect"]))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_a_point_with_no_decision_says_no_decision(run: Mapping[str, Any]) -> None:
    """Only a decision's point says a transition: every other point's label
    is its series and its value with its moment, nothing after (a label
    that said the chart's first decision at every point stated a decision
    the point never had). Where each fits its line (from 1440 px, a short
    selector), that is exactly two lines."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            words = expected_words(run, m, chart, h["t"], zone_of(m["zone"]))
            if len(words) > 3:
                continue
            where = (m["path"], m["zone"], m["width"], h["t"])
            if h["label"] is None:
                found.append((*where, "no label"))
                continue
            text, lines = h["label"]["text"], [x for x in h["label"]["lines"] if x.strip()]
            if "→" in text or re.search(r"\bLSN\b", text) or not text.rstrip().endswith("data"):
                found.append((*where, "says a decision", text))
            short = len(words[0]) <= 40
            if m["width"] >= ONE_LINE_FROM and short and len(lines) != 2:
                found.append((*where, len(lines), "lines, not 2", lines))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def _days(chart: Mapping[str, Any], zone: timezone | ZoneInfo) -> int:
    return len(
        {
            datetime.fromtimestamp(ms / 1000, zone).date()
            for ms in (chart["start"], chart["end"] - 1)
        }
    )


DAY = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")


def test_a_window_within_one_day_says_no_day(run: Mapping[str, Any]) -> None:
    """The day is said only where the chart's window spans more than one day
    in the zone chosen; within one day a label says the time alone (a label
    that always said the day passed every other test: `HH:MM:SS` reads on
    after it). Hovered, by keyboard and after a zone switch."""
    found: list[tuple[object, ...]] = []
    within, across = 0, 0
    for m, chart in readouts(run):
        zone = zone_of(m["zone"])
        shown = [(h, zone) for h in chart["hovers"]]
        shown += [(chart["keyboard"]["end"], zone), (chart["keyboard"]["left"], zone)]
        if chart["switched"] is not None:
            shown.append((chart["switched"]["after"], zone_of(m["zone"], chart["switched"]["to"])))
        for h, z in shown:
            if h["label"] is None:
                continue
            one = _days(chart, z) == 1
            # Its lines read apart: a day wrapped before its time runs on
            # into it in `textContent` (`2026-01-1610:52:45`).
            if one == bool(DAY.search(" ".join(h["label"]["lines"]) or h["label"]["text"])):
                said = "says a day" if one else "says no day"
                found.append(
                    (m["path"], m["zone"], m["width"], h["t"], str(z), said, h["label"]["text"])
                )
            within += one
            across += not one
    assert not found, "\n".join(map(str, found[:40]))
    assert within, (within, across)
    assert across, (within, across)


def test_the_label_wraps_between_words_never_inside_one(run: Mapping[str, Any]) -> None:
    """A line of the label ends at a space or at ` · `: on a phone the value
    and the moment with its day (the long label's `0.30000000000000004`
    on nanny's 400 days) took more than a line, and cutting every n
    characters wrote `UTC+14:00 d` over `ata`. Only a word longer than a
    whole line (the 200-character selector) is cut, a line of its pieces
    each."""
    found: list[tuple[object, ...]] = []
    wrapped = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            if h["label"] is None:
                continue
            words = expected_words(run, m, chart, h["t"], zone_of(m["zone"]))
            whole = {piece.strip("()") for word in words for piece in word.split()} | {"·"}
            lines = [line.split() for line in h["label"]["lines"] if line.strip()]
            for line in lines:
                cut = [w for w in line if w.strip("(),") not in whole]
                long = len(line) == 1 and line[0] in words[0] and len(line[0]) < len(words[0])
                if cut and not long:
                    where = (m["path"], m["zone"], m["width"], h["t"])
                    found.append((*where, "cuts", cut, "in", [" ".join(x) for x in lines]))
            value_line = next((i for i, x in enumerate(lines) if words[1] in x), None)
            data_line = next((i for i, x in enumerate(lines) if "data" in x), None)
            wrapped += value_line is not None and data_line is not None and value_line != data_line
    assert not found, "\n".join(map(str, found[:40]))
    assert wrapped, "no value and moment took two lines: this tests no wrap"


def test_pointing_at_a_decision_keeps_its_dot_in_its_states_colour(run: Mapping[str, Any]) -> None:
    """Pointing at FIRED or RESOLVED turned its red or green dot the line's
    blue: the readout's dot was painted over the decision's marker. On a
    decision's point, hovered or picked by keyboard, what is painted on top
    at the point is its marker, in the colour it has at rest; on any other
    point it is the readout's dot, in the series' colour. At every width,
    in every view."""
    found: list[tuple[object, ...]] = []
    decided, plain = 0, 0
    for m, chart in readouts(run):
        decisions_at = set(decisions(run["evidence"][m["path"]]))
        for how, shown in (("hovered", chart["hovers"]), ("picked", chart["picked"])):
            for h in shown:
                where = (m["path"], m["zone"], m["width"], h["t"], how)
                top = h["painted"]
                if h["t"] in decisions_at:
                    decided += 1
                    rest = h["rest"]
                    if rest is None or rest["what"] != "marker":
                        found.append((*where, "at rest, not a marker on top", rest))
                    elif top is None or top["what"] != "marker" or top["fill"] != rest["fill"]:
                        found.append((*where, "on top", top, "not its marker as at rest", rest))
                else:
                    plain += 1
                    if top is None or top["what"] != "dot" or top["fill"] != h["stroke"]:
                        found.append((*where, "on top", top, "not the dot in", h["stroke"]))
    assert not found, "\n".join(map(str, found[:40]))
    picked = sum(len(chart["picked"]) for _, chart in readouts(run))
    assert decided, (decided, plain, picked)
    assert plain, (decided, plain, picked)
    assert picked, (decided, plain, picked)


def _key(text: Mapping[str, Any]) -> tuple[Any, ...]:
    """A text by its words and where it is drawn (the page is not laid out
    again while a point is shown)."""
    return (text["text"], *(round(c) for c in text["rect"]))


def test_a_text_the_label_hid_shows_again_at_the_next_point(run: Mapping[str, Any]) -> None:
    """The label's backing hides what lies under it (`RESOLVED`, `> 0.9`)
    while it shows; at the next point, its label elsewhere, those texts
    show again. Every text shown at rest is shown at each point but those
    under the current backing; and some text hidden at one point is seen
    again at a later one (a show that never restored them hid RESOLVED for
    good after one look at its neighbour)."""
    found: list[tuple[object, ...]] = []
    again = 0
    for m, chart in readouts(run):
        rest = {_key(t): t for t in chart["restTexts"]}
        hidden_before: set[Any] = set()
        for h in chart["hovers"]:
            if h["backing"] is None:
                continue
            now = {_key(t) for t in h["others"]}
            hidden = {k for k in rest if k not in now}
            for k in hidden:
                # Under the backing, or touching it (within 1 px): the label
                # may hide a text its box only grazes.
                r, b = rest[k]["rect"], h["backing"]["rect"]
                if min(r[2], b[2]) - max(r[0], b[0]) < -1 or min(r[3], b[3]) - max(r[1], b[1]) < -1:
                    where = (m["path"], m["zone"], m["width"], h["t"])
                    found.append((*where, "hidden, not under the backing", k))
            again += len(hidden_before - hidden)
            hidden_before |= hidden
    assert not found, "\n".join(map(str, found[:40]))
    assert again, "no text hidden at one point and shown at a later one"


def test_the_backing_hides_what_lies_under_it_yet_shows_it_is_a_layer(
    run: Mapping[str, Any],
) -> None:
    """Opaque enough that a text under it does not read through (at 0 the
    backing hid nothing a reader sees), and not wholly (a hint of the chart
    under the label): 0.8 <= fill-opacity < 1."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            if h["backing"] is None:
                continue
            seen += 1
            if not 0.8 <= h["backing"]["opacity"] < 1:
                found.append((m["path"], m["zone"], m["width"], h["t"], h["backing"]["opacity"]))
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def _places(box: list[float], dot: tuple[float, float], plot: list[float]) -> list[list[float]]:
    """The four places beside the dot for a backing of `box`'s size: `box`
    mirrored across the dot's x, its y, or both, each kept inside the plot."""
    w, h = box[2] - box[0], box[3] - box[1]
    out = []
    for flip_x in (False, True):
        for flip_y in (False, True):
            left = 2 * dot[0] - box[2] if flip_x else box[0]
            top = 2 * dot[1] - box[3] if flip_y else box[1]
            left = min(max(left, plot[0]), plot[2] - w)
            top = min(max(top, plot[1]), plot[3] - h)
            out.append([left, top, left + w, top + h])
    return out


def _cost(
    texts: list[Any], points: list[tuple[float, float]]
) -> Callable[[list[float]], tuple[int, int]]:
    """A place's cost: the texts it covers, then the line's points it does."""

    def cost(box: list[float]) -> tuple[int, int]:
        covered = sum(_crosses(box, t) for t in texts)
        crossed = sum(box[0] < x < box[2] and box[1] < y < box[3] for x, y in points)
        return covered, crossed

    return cost


def test_the_label_takes_a_side_clear_of_texts_and_of_the_line_where_one_is(
    run: Mapping[str, Any],
) -> None:
    """Of the places beside its dot, the label takes one that covers no
    text where there is one (hiding a word is the last resort, not a free
    choice), and of those, one that covers no more points of the line than
    another (the side away from the line). A place is the backing as drawn,
    mirrored across the dot, kept in the plot, off the dot."""
    found: list[tuple[object, ...]] = []
    chosen_free = 0
    for m, chart in readouts(run):
        cost = _cost([t["rect"] for t in chart["restTexts"]], chart["points"])

        for h in chart["hovers"]:
            if h["backing"] is None or h["dot"] is None:
                continue
            box, dot = h["backing"]["rect"], h["dot"]["rect"]
            free = [p for p in _places(box, tuple(h["at"]), h["plot"]) if not _crosses(p, dot)]
            if not free:
                continue
            covered, crossed = cost(box)
            least = min(cost(p) for p in free)
            where = (m["path"], m["zone"], m["width"], h["t"])
            if covered > least[0]:
                found.append((*where, "covers", covered, "texts; a place covers", least[0]))
            elif covered == least[0] and crossed > min(
                c for t, c in map(cost, free) if t == covered
            ):
                found.append((*where, "crosses", crossed, "points; a place crosses fewer", least))
            chosen_free += covered == 0
    assert not found, "\n".join(map(str, found[:40]))
    assert chosen_free


UNITS = (
    re.compile(r"LSN\s\d+"),
    re.compile(r"\d{2}:\d{2}:\d{2}\sUTC(?:[+-]\d{2}:\d{2})?"),
)
"""What reads as one word though it has a space: an LSN with its number, a
time with its zone."""


def test_a_wrapped_label_breaks_at_its_separators_and_keeps_its_units_whole(
    run: Mapping[str, Any],
) -> None:
    """On a phone `… · LSN` / `485` and `03:12:51` / `UTC+01:00 data` read as
    two things: an LSN with its number and a time with its zone are never
    split, and where the value and its moment take two lines, they break
    at the ` · ` between them (the value ends its line)."""
    found: list[tuple[object, ...]] = []
    units, wrapped = 0, 0
    for m, chart in readouts(run):
        for h in chart["hovers"]:
            if h["label"] is None:
                continue
            lines = [" ".join(x.split()) for x in h["label"]["lines"] if x.strip()]
            joined = " ".join(lines)
            where = (m["path"], m["zone"], m["width"], h["t"])
            for unit in UNITS:
                for said in unit.findall(joined):
                    units += 1
                    if not any(said in line for line in lines):
                        found.append((*where, "splits", said, lines))
            value = expected_words(run, m, chart, h["t"], zone_of(m["zone"]))[1]
            at = next((i for i, x in enumerate(lines) if value in x.split()), None)
            ends = next((i for i, x in enumerate(lines) if x.endswith("data")), None)
            if at is not None and ends is not None and at != ends:
                wrapped += 1
                if lines[at].rstrip(" ·").split()[-1] != value:
                    found.append((*where, "breaks the value's line after", lines[at]))
    assert not found, "\n".join(map(str, found[:40]))
    assert units, (units, wrapped)
    assert wrapped, (units, wrapped)


# The readout's other ways in and out: a finger, the keyboard's edges, focus
# again, and every way the label goes away.


def test_a_tap_shows_the_tapped_point_and_a_later_tap_still_shows_one(
    run: Mapping[str, Any],
) -> None:
    """On a phone the finger is the pointer. A tap shows the point under it
    (not the newest), and a later tap on another point shows that one: a
    touch pointer leaves the chart as the finger lifts, and the label it
    hid then was gone for every tap after the first."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        if "touch" not in m:
            continue
        for tap in m["touch"]["taps"]:
            where = (m["path"], m["width"], tap["t"])
            if tap["dot"] is None or tap["label"] is None:
                found.append((*where, "nothing shown after the tap", tap))
            elif math.dist(tap["dot"], tap["at"]) > 1.5:
                found.append((*where, "dot at", tap["dot"], "tapped at", tap["at"]))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no chart tried with a finger"


def test_a_drag_along_the_line_shows_the_point_under_the_finger(run: Mapping[str, Any]) -> None:
    """A finger dragged along the line reads it as a mouse does: while it
    moves and once it lifts, the point under it shows, not a page pan
    that drops the readout."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        if "touch" not in m:
            continue
        drag = m["touch"]["drag"]
        for when in ("during", "after"):
            got = drag[when]
            where = (m["path"], m["width"], drag["t"], when)
            if got["dot"] is None or got["label"] is None:
                found.append((*where, "nothing shown", got))
            elif math.dist(got["dot"], drag["at"]) > 1.5:
                found.append((*where, "dot at", got["dot"], "finger at", drag["at"]))
        seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no chart dragged"


def test_the_keyboard_stops_at_the_last_point_and_takes_its_keys(run: Mapping[str, Any]) -> None:
    """ArrowRight at the last point keeps it, and no key the chart takes
    throws: a throw in a listener leaves the label as it was, so only the
    page's errors show it. Home, End and the arrows are prevented, so they
    move the point and not the page."""
    found: list[tuple[object, ...]] = []
    for m, chart in readouts(run):
        where = (m["path"], m["zone"], m["width"])
        if chart["errors"]:
            found.append((*where, "the page threw", chart["errors"][:3]))
        found.extend(
            (*where, key, "not prevented: it scrolls the page too")
            for key in ("Home", "End", "ArrowLeft", "ArrowRight")
            if chart["prevented"].get(key) is not True
        )
    assert not found, "\n".join(map(str, found[:40]))


def test_focus_again_shows_the_point_last_picked(run: Mapping[str, Any]) -> None:
    """Picked by keyboard (End, ArrowLeft), then blur and focus: the same
    point shows, not the newest (the keyboard test reads `refocused`)."""
    found: list[tuple[object, ...]] = []
    for m, chart in readouts(run):
        shown = chart["keyboard"]["refocused"]
        want = moment(shown["t"], zone_of(m["zone"]), chart["start"], chart["end"])
        if not said(shown["label"], want):
            text = shown["label"]["text"] if shown["label"] else ""
            found.append((m["path"], m["zone"], m["width"], text, "lacks", want))
    assert not found, "\n".join(map(str, found[:40]))


def test_every_way_out_shows_again_what_the_label_hid(run: Mapping[str, Any]) -> None:
    """From a point whose label hides a text: after the pointer leaves,
    after a blur and after Escape, no text is still hidden by the label."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m, chart in readouts(run):
        cleared = chart["cleared"]
        if cleared is None:
            continue
        for way in ("leave", "blur", "escape"):
            if cleared[way]:
                where = (m["path"], m["zone"], m["width"], cleared["t"])
                found.append((*where, way, cleared[way], "texts still hidden"))
        seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no point on the board whose label hides a text"


# Every time of day says its zone; every moment off the page's day says its day.

CLOCK = re.compile(r"\d\d:\d\d:\d\d")


def zone_label(ms: int, zone: timezone | ZoneInfo) -> str:
    """A zone's label at a moment, as the page writes it."""
    if zone is UTC:
        return "UTC"
    utc_offset = datetime.fromtimestamp(ms / 1000, zone).utcoffset()
    assert utc_offset is not None  # an aware datetime: `zone` is a tzinfo
    minutes = int(utc_offset.total_seconds() // 60)
    sign = "+" if minutes >= 0 else "-"
    return f"UTC{sign}{abs(minutes) // 60:02}:{abs(minutes) % 60:02}"


def test_every_time_of_day_shown_carries_the_zone_chosen(run: Mapping[str, Any]) -> None:
    """A time of day with no zone is read in whatever zone the reader
    assumes. Every `HH:MM:SS` a page shows, in the SVG too, is followed by
    the chosen zone's label; only the time axis' ticks are not, as the axis
    says its zone once beneath them. The chart's "last sample" label said
    a UTC time, unlabelled, in a local view."""
    newest = max(at for samples in run["written"].values() for at, _ in samples)
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        zone = zone_of(m["zone"])
        # Every moment the board shows lies where the zone's offset is the
        # one it has at the board's newest sample (Kiritimati's was -10:40
        # until 1979, +14:00 since 1995).
        label = zone_label(newest, zone)
        for clock in m["clocks"]:
            if clock["tick"]:
                continue
            found.extend(
                (m["path"], m["zone"], m["width"], clock["text"], "not", label)
                for hit in CLOCK.finditer(clock["text"])
                if not clock["text"][hit.end() :].startswith(" " + label)
            )
            seen += 1
    assert not found, "\n".join(map(str, sorted(set(found))[:40]))
    assert seen


def test_a_moment_off_the_day_of_the_pages_facts_says_its_day(run: Mapping[str, Any]) -> None:
    """`10:49:00 UTC data` beside a page whose newest fact is 400 days
    later reads as the same day. A moment whose day, in the chosen zone,
    is not the day of the page's "as of" fact says its day
    (`YYYY-MM-DD`). The "as of" fact's data time is the newest sample the
    board wrote; its wall time, no earlier than any wall moment the board
    shows (a data moment is held to the first, a wall one to the second)."""
    newest_data = max(at for samples in run["written"].values() for at, _ in samples)
    newest_wall = max(
        mo["ms"] for m in run["measured"] for mo in m["moments"] if mo["text"].endswith("wall")
    )
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        zone = zone_of(m["zone"])
        for mo in m["moments"]:
            reference = newest_wall if mo["text"].endswith("wall") else newest_data
            day = datetime.fromtimestamp(mo["ms"] / 1000, zone).date()
            if day == datetime.fromtimestamp(reference / 1000, zone).date():
                continue
            if f"{day:%Y-%m-%d}" not in mo["text"]:
                found.append((m["path"], m["zone"], mo["text"], "lacks its day", f"{day}"))
            seen += 1
    assert not found, "\n".join(map(str, sorted(set(found))[:40]))
    assert seen, "no moment off the day of the board's newest fact"


# The check page's pagers.


def test_every_check_pages_lists_have_a_pager_that_fits(laid_out: list[dict[str, Any]]) -> None:
    """The series, the episodes and the facts each have their pager, always
    (`page 1 of 1` with one page), and the definitions none: inside its
    section and the screen, its content
    no wider than it, its parts side by side or wrapped, never over each
    other."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in laid_out:
        if not m["path"].startswith("/checks/"):
            continue
        where = (m["path"], m["zone"], m["width"])
        sections = sorted(p["section"] for p in m["pagers"])
        if sections != ["audit", "episodes", "series"]:
            found.append((*where, "pagers in", sections))
            continue
        for p in m["pagers"]:
            left, _, right, _ = p["rect"]
            if p["within"] is None or left < p["within"][0] - 0.5 or right > p["within"][2] + 0.5:
                found.append((*where, p["section"], "outside its section", p["rect"], p["within"]))
            if left < -0.5 or right > m["width"] + 0.5:
                found.append((*where, p["section"], "outside the screen", p["rect"]))
            if p["scroll"] > p["client"] + 1:
                found.append((*where, p["section"], "content wider", p["scroll"], p["client"]))
            for i, a in enumerate(p["parts"]):
                found.extend(
                    (*where, p["section"], a["text"], "over", b["text"])
                    for b in p["parts"][i + 1 :]
                    if _crosses(a["rect"], b["rect"])
                )
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_a_scroll_that_starts_on_the_chart_leaves_no_label(run: Mapping[str, Any]) -> None:
    """A finger that lands on the chart and moves up the screen scrolls the
    page (the browser cancels the pointer): no label is left on screen,
    where nothing a finger does would take it away."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        if "touch" not in m:
            continue
        scrolled = m["touch"]["scrolled"]
        where = (m["path"], m["width"])
        if scrolled["by"] <= 0:
            found.append((*where, "the page did not scroll", scrolled))
        elif scrolled["dot"] is not None or scrolled["label"] is not None:
            found.append((*where, "still shown after the scroll", scrolled))
        seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen


def test_the_last_sample_label_stays_inside_the_plot_in_any_zone(run: Mapping[str, Any]) -> None:
    """Said again in the reader's zone (`UTC+14:00` is the widest label) and
    with its day where it has one, at the plot's right edge (a series that
    stops just before the chart's end) and its left: inside the plot."""
    found: list[tuple[object, ...]] = []
    seen, paths = 0, set()
    for m in run["measured"]:
        for label in m["lastSamples"]:
            left, right = label["plot"]
            if label["rect"][0] < left - 0.5 or label["rect"][2] > right + 0.5:
                where = (m["path"], m["zone"], m["width"], label["text"])
                found.append((*where, label["rect"][::2], "outside", label["plot"]))
            seen += 1
            paths.add(m["path"])
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, sorted(paths)
    assert any("/slow/" in p for p in paths), sorted(paths)


def test_the_last_sample_label_says_its_day_off_the_pages_day(run: Mapping[str, Any]) -> None:
    """The m1 rule, no exemption: a last sample on another day than the
    page's "as of" fact (the board's newest sample) says its day."""
    newest = max(at for samples in run["written"].values() for at, _ in samples)
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        zone = zone_of(m["zone"])
        page_day = datetime.fromtimestamp(newest / 1000, zone).date()
        for label in m["lastSamples"]:
            day = datetime.fromtimestamp(label["ms"] / 1000, zone).date()
            if day == page_day:
                continue
            if f"{day:%Y-%m-%d}" not in label["text"]:
                found.append((m["path"], m["zone"], label["text"], "lacks its day", f"{day}"))
            seen += 1
    assert not found, "\n".join(map(str, sorted(set(found))[:40]))
    assert seen, "no last sample off the page's day"


SHORT_NAME = 40
"""Characters: an open alert's name that a wide screen holds on one line."""


def test_an_open_alert_with_a_short_name_is_two_lines_at_most_on_a_wide_screen(
    run: Mapping[str, Any],
) -> None:
    """From 1440 px the status page has room: an open alert's row, its since
    included, takes at most two lines (it took five, its dated since
    wrapped to three, beside an empty half of the page)."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        if m["path"] != "/" or m["width"] < 1440:
            continue
        for row in m["alertRows"]:
            if len(row["name"]) > SHORT_NAME:
                continue
            lines = row["height"] / row["line"]
            if lines > 2.25:
                found.append((m["zone"], m["width"], row["name"], f"{lines:.1f} lines"))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no open alert with a short name"


PAINT_SERVERS = {"pattern", "lineargradient", "radialgradient"}


def test_a_shape_painted_with_a_hatch_finds_it_on_its_page(laid_out: list[dict[str, Any]]) -> None:
    """A shape filled `url(#…)` (a hatched state, the band where a series
    has no more samples) finds a pattern of that id on its own page, at
    every width: a missing one draws the shape as nothing, and no error
    says so."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in laid_out:
        for paint in m["referenced"]:
            if paint["target"] not in PAINT_SERVERS:
                found.append((m["path"], m["zone"], m["width"], paint["fill"], paint["target"]))
            seen += 1
    assert not found, "\n".join(map(str, sorted(set(found))[:40]))
    assert seen, "no shape painted with a reference"


def test_a_dated_last_sample_reads_on_two_lines_its_day_above(run: Mapping[str, Any]) -> None:
    """A last sample off the page's day says its day on a line of its own,
    above its time: two lines that do not overlap (one line at one height,
    46 characters, ran past a phone's plot; two at one height overprint)."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        for label in m["lastSamples"]:
            if len(label["lines"]) < 2:
                continue
            (_, day_top, _, day_bottom), (_, top, _, _) = label["lines"][:2]
            if day_bottom > top + 0.5 or day_top >= top:
                found.append((m["path"], m["zone"], m["width"], label["text"], label["lines"]))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no dated last sample"


def test_an_open_alerts_since_keeps_each_part_on_one_line_on_a_wide_screen(
    run: Mapping[str, Any],
) -> None:
    """From 1440 px the open alerts span the page: a short-named alert's
    since cell says its moment and how long it has fired, each on one line
    (two lines), a dated moment included (`2024-12-12 10:47:30 UTC+14:00
    data`, wider than 14em): the column takes its one-line width."""
    found: list[tuple[object, ...]] = []
    seen = 0
    for m in run["measured"]:
        if m["path"] != "/" or m["width"] < 1440:
            continue
        for row in m["alertRows"]:
            if len(row["name"]) > SHORT_NAME or row["since"] is None:
                continue
            lines = row["since"] / row["line"]
            if lines > 2.25:
                found.append((m["zone"], m["width"], row["name"], row["sinceText"], f"{lines:.1f}"))
            seen += 1
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no open alert with a short name"


def test_an_open_alerts_value_is_one_line_on_a_wide_screen(run: Mapping[str, Any]) -> None:
    """From 1440 px the open alerts span the page: a short-named alert's
    value takes its one-line width, a long one included (host d's
    `0.9876543210987654 > 0.9`, wider than 14em, which a cap of 14em broke
    onto two lines beside a since of two)."""
    found: list[tuple[object, ...]] = []
    seen, widest = 0, 0
    for m in run["measured"]:
        if m["path"] != "/" or m["width"] < 1440:
            continue
        for row in m["alertRows"]:
            if len(row["name"]) > SHORT_NAME or row["value"] is None:
                continue
            lines = row["value"] / row["line"]
            if lines > 1.25:
                found.append((m["zone"], m["width"], row["name"], row["valueText"], f"{lines:.1f}"))
            seen += 1
            widest = max(widest, len(row["valueText"]))
    assert not found, "\n".join(map(str, found[:40]))
    assert seen, "no open alert with a short name"
    # 14em is 23 characters of Menlo's 0.602em: a longer value tests it.
    assert widest >= 24, "no value wider than 14em on the board"


SECTION_GAP = 32
"""The one spacing between two sections stacked one above the other, px,
on every page: from the bottom of one section's box to the top of the
next's, which is its rule."""
GAP_SLACK = 2
"""How far a measured gap may stray from SECTION_GAP, px: layout rounds a
box's edge to a device pixel, and a section's last line may carry a
pixel of border."""
HEADING = {"weight": "500", "size": "13px", "transform": "uppercase"}
"""A section's h2, as computed: in the text's colour (`--text`), not the
muted one, a little heavier and larger than the 12 px muted normal-weight
heading it was, which a long page of one column did not tell apart from
the rows under it; still in capitals."""
AA = 4.5
"""WCAG AA's least contrast for a text."""
CHECK_SECTIONS = ("series", "episodes", "definitions", "audit")
"""The check page's sections in the order written: the lists, then what
the check is (its definitions) and what it did (its facts, the section
`audit`)."""
STACKED_AT = (375, 1440, 1920, 2560)
"""The widths a page's stacking is judged at: a phone's and the wide
screens'."""


def hex_colour(computed: str) -> str:
    """A computed `rgb(r, g, b)` as `#rrggbb`."""
    r, g, b = (int(float(n)) for n in re.findall(r"[\d.]+", computed)[:3])
    return f"#{r:02x}{g:02x}{b:02x}"


def stacking_found(
    m: Mapping[str, Any], column: list[str] | None = None, *, headed: bool = False
) -> list[Any]:
    """What breaks a page's stacking in one measure `m` of the harness: an
    empty list when it holds.

    Each section with a section above it (one whose box starts higher and
    shares some of its x range) starts SECTION_GAP below the lowest end of
    those. Given `column`, the sections stand in one column, top to bottom
    in that order, each as wide as the others (one left edge, one right
    edge). Every section after the first written opens with a 1 px rule in
    `--grid` (its top border), its h2 below the rule; every h2 is HEADING,
    in `--text`, at least AA against `--background`. Read from the boxes
    and styles the browser computes, not from the CSS: the check page once
    had a grid of rows (series beside episodes, then definitions beside
    facts), where a row is as tall as the taller of its two sections, so
    under the shorter one a hole as tall as their difference opened, while
    the rows themselves had no gap, so the facts touched the episodes; then
    two columns, which left half a wide screen empty beside the longer one.
    The status page spaced its open alerts and its checks 29 px apart with
    no open alert where the others were 16.

    Given `headed`, only the headed sections (with an h2) are judged for
    their gap and rule, each still against every section above it: the
    stylesheet spaces and rules a headed section only (`main
    section:has(> h2)`), and the alert page's `#strip`, unheaded, sits
    close under the chart whose time axis it shares."""
    boxes = {s["id"]: s["rect"] for s in m["sections"]}
    judged = {s["id"] for s in m["sections"] if not headed or s["heading"] is not None}
    found: list[tuple[object, ...]] = []
    if column is not None:
        drawn = sorted(boxes, key=lambda n: boxes[n][1])
        if drawn != column:
            found.append((m["path"], m["width"], "drawn", drawn, "meant", column))
        first_left, _, first_right, _ = boxes[drawn[0]]
        for name in drawn:
            left, _, right, _ = boxes[name]
            if abs(left - first_left) > GAP_SLACK or abs(right - first_right) > GAP_SLACK:
                found.append((m["path"], m["width"], name, "spans", (left, right)))
    for name, (left, top, right, _) in boxes.items():
        if name not in judged:
            continue
        above = [
            bottom
            for other, (x0, y0, x1, bottom) in boxes.items()
            if other != name and y0 < top and x0 < right and x1 > left
        ]
        if above and abs(top - max(above) - SECTION_GAP) > GAP_SLACK:
            found.append((m["path"], m["width"], name, f"{top - max(above):.0f} px below"))
    tokens = m["tokens"]
    for section in m["sections"][1:]:
        if section["id"] not in judged:
            continue
        rule = section["rule"]
        if (rule["width"], rule["style"], rule["colour"]) != (1, "solid", tokens["grid"]):
            found.append((m["path"], m["width"], section["id"], "rule", rule))
        heading = section["heading"]
        if heading is not None and heading["top"] < section["rect"][1] + rule["width"]:
            found.append((m["path"], m["width"], section["id"], "h2 above its rule"))
    for section in m["sections"]:
        heading = section["heading"]
        if heading is None:
            continue
        said = {k: heading[k] for k in HEADING}
        if said != HEADING or heading["colour"] != tokens["text"]:
            found.append((m["path"], m["width"], section["id"], "h2", heading, tokens["text"]))
        ratio = contrast(hex_colour(heading["colour"]), hex_colour(tokens["background"]))
        if ratio < AA:
            found.append((m["path"], m["width"], section["id"], f"h2 at {ratio:.2f}:1"))
    return found


def test_a_check_pages_sections_stack_in_one_column_one_gap_apart(
    laid_out: list[dict[str, Any]],
) -> None:
    """The board's check pages at STACKED_AT, in every view: series,
    episodes, definitions and facts, one column (`stacking_found`)."""
    pages = [
        m
        for m in laid_out
        if m["path"].startswith("/checks/")
        and m["path"].count("/") == 2
        and m["width"] in STACKED_AT
    ]
    assert pages
    found = [f for m in pages for f in stacking_found(m, list(CHECK_SECTIONS))]
    assert not found, "\n".join(map(str, found[:40]))


def test_the_status_pages_sections_stack_one_gap_apart(laid_out: list[dict[str, Any]]) -> None:
    """The status pages (problems and open alerts) at STACKED_AT, in
    every view: each section one SECTION_GAP under the one above it, ruled
    and headed as on every page (`stacking_found`)."""
    pages = [
        m
        for m in laid_out
        if m["path"] in ("/", WAITING, OVERDUE, SETTLED, HELD) and m["width"] in STACKED_AT
    ]
    assert pages
    assert all("open-alerts" in {s["id"] for s in m["sections"]} for m in pages)
    found = [f for m in pages for f in stacking_found(m)]
    assert not found, "\n".join(map(str, found[:40]))


def test_an_alert_pages_headed_sections_stack_one_gap_apart(laid_out: list[dict[str, Any]]) -> None:
    """The board's alert pages at STACKED_AT, in every view: each headed
    section one SECTION_GAP under the one above it, ruled and headed as on
    every page (`stacking_found`, `headed`). The unheaded chart and strip
    are not spaced: the strip shares the chart's time axis."""
    pages = [m for m in laid_out if m["path"].startswith("/alerts/") and m["width"] in STACKED_AT]
    assert pages
    assert all(sum(s["heading"] is not None for s in m["sections"]) > 1 for m in pages)
    found = [f for m in pages for f in stacking_found(m, headed=True)]
    assert not found, "\n".join(map(str, found[:40]))


MARKER_GAP = 4
"""The least room, px, between a check's name and the `quarantined` marker
beside it: a marker touching the name's last letter reads as part of it."""


def test_a_quarantined_marker_stands_clear_of_its_checks_name(
    laid_out: list[dict[str, Any]],
) -> None:
    """The marker beside a check's name (an open alert's name cell on the
    status page, the check's crumb on an alert page) starts at least
    MARKER_GAP right of the name's last letter, at every width, in every
    view, where both stand on one line (a marker wrapped to the next line
    has a line between them)."""
    found: list[tuple[object, ...]] = []
    beside = {"name": 0, "crumb": 0}
    for m in laid_out:
        for marker in m["markers"]:
            _, top, right, bottom = marker["letter"]
            left, m_top, _, m_bottom = marker["marker"]
            if m_top >= bottom or m_bottom <= top:
                continue  # on another line
            beside[marker["where"]] += 1
            if left - right < MARKER_GAP:
                found.append(
                    (
                        m["path"],
                        m["zone"],
                        m["width"],
                        marker["where"],
                        marker["name"],
                        left - right,
                    )
                )
    assert all(beside.values()), beside
    assert not found, "\n".join(map(str, found[:40]))
