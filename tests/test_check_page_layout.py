"""The check page on a wide screen, with lists long enough to page: its
series and episodes use the screen's width.

On a 67-series check at 1440 px the series and the episodes sat in a
column half the page wide, thousands of px tall, while the column beside
them ended after the definitions and the facts: half of a wide screen
empty for most of the page. How the lists share the width is the page's
choice (side by side, or each across the page); what is pinned is that
each list takes a real share of it and that little of the page is empty
beside a section. Not "nothing empty beside a section for more than a
screen": side by side, the episodes (two lines a row) run on past the
series (one line), a fair layout that rule would refuse.

Measured in headless Chrome (tests/js/layout_harness.js) on a board built
here: 60 series that fired and resolved, then 7 that fire and stay open.
"""

import json
import threading

from gregoreo import open_live_shard
from tests.test_check_page_pages import many
from tests.test_page_boxes import ZONES, chrome, laid_out_by_harness, pytestmark, serve  # noqa: F401

WIDE = (1440, 1920, 2560)
LONG_LISTS = ("series", "episodes")
"""The check page's lists that grow with its history."""
WIDE_SHARE = 0.45
"""The least share of `main`'s width a long list takes on a wide screen:
side by side, each takes about half, across the page all of it."""
ACROSS = 0.9
"""A section at least this share of `main`'s width spans the page: there
is nothing beside it to leave empty."""
EMPTY_SHARE = 0.25
"""The most of the sections' area (main's width times their height) left
empty beside a section. Half the screen empty beside the lists is about
half; the lists side by side, the episodes longer, under a fifth; each
across the page, none."""


def _measured(tmp_path_factory) -> list[dict]:
    data = tmp_path_factory.mktemp("long-check") / "data"
    many(data, 7, 60)
    with open_live_shard(data, None) as live:
        while live.tick():
            pass
        server = serve(live)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            done = laid_out_by_harness(
                json.dumps(
                    {
                        "chrome": chrome(),
                        "base": f"http://127.0.0.1:{server.server_address[1]}",
                        "paths": ["/checks/hot"],
                        "widths": list(WIDE),
                        "zones": [ZONES[0]],
                    }
                )
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert len(measured) == len(WIDE)
    return measured


def test_a_long_check_pages_lists_use_a_wide_screen(tmp_path_factory):
    found = []
    for m in _measured(tmp_path_factory):
        left, _, right, _ = m["main"]
        width = right - left
        boxes = {s["id"]: s["rect"] for s in m["sections"]}
        # Each long list takes a real share of the width.
        for name in LONG_LISTS:
            assert name in boxes, (m["width"], sorted(boxes))
            share = (boxes[name][2] - boxes[name][0]) / width
            if share < WIDE_SHARE:
                found.append((m["width"], name, f"{share:.0%} of main's width"))
        # And little empty beside a section: for each section narrower
        # than the page, the part of its height no section on its other
        # side covers, times the width it leaves beside it.
        empty = 0.0
        for name, (x0, y0, x1, y1) in boxes.items():
            if (x1 - x0) >= ACROSS * width:
                continue
            beside = sorted(
                (max(y0, top), min(y1, bottom))
                for other, (left_of, top, right_of, bottom) in boxes.items()
                if other != name and (right_of <= x0 or left_of >= x1) and top < y1 and bottom > y0
            )
            covered, reach = 0.0, y0
            for start, end in beside:
                start = max(start, reach)
                if end > start:
                    covered, reach = covered + end - start, end
            empty += ((y1 - y0) - covered) * (width - (x1 - x0))
        tall = max(b[3] for b in boxes.values()) - min(b[1] for b in boxes.values())
        if empty > EMPTY_SHARE * width * tall:
            found.append((m["width"], f"{empty / (width * tall):.0%} of the sections' area empty"))
    assert not found, "\n".join(map(str, found))
