"""The explorer's pages, laid out by a real browser, keep every text in its
box, keep sibling boxes apart and keep the path on one line where there is
room: the status page, every check page and an alert page of each check,
at 320, 375, 1440, 1920 and 2560 px, in UTC and in the widest local zone.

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
from tests.board_store import board_config, board_store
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
WIDTHS = (320, 375, 1440, 1920, 2560)
ONE_LINE_FROM = 1440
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


@pytest.fixture(scope="module")
def laid_out(tmp_path_factory) -> list[dict]:
    """Every page's measures at every width in both zones."""
    data = tmp_path_factory.mktemp("boxes") / "data"
    status: list = []
    written = board_store(data, status)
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
    assert measured >= len(laid_out) // 2, measured
