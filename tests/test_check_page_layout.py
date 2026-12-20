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
import subprocess
import threading
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from gregoreo.query import open_live_shard
from gregoreo.query.application.page_parts import timeline_href
from tests.test_check_page_pages import build, many
from tests.test_page_boxes import (  # noqa: F401
    CHECK_SECTIONS,
    STACKED_AT,
    ZONES,
    chrome,
    laid_out_by_harness,
    pytestmark,
    serve,
    stacking_found,
)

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


def _harness(
    tmp_path_factory: pytest.TempPathFactory,
    paths: list[str],
    fill: Callable[[Path], object] = lambda data: many(data, 7, 60),
    widths: Sequence[int] = WIDE,
) -> subprocess.CompletedProcess[Any]:
    """The harness run on `paths` of the board `fill` writes (the 67-series
    one unless told), at `widths`."""
    data = tmp_path_factory.mktemp("long-check") / "data"
    fill(data)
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
                        "paths": paths,
                        "widths": list(widths),
                        "zones": [ZONES[0]],
                    }
                )
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    return done


TIMELINE = timeline_href(1 << 40)
"""The timeline's own page from its newest fact down: `before` past any LSN
a test board reaches."""


def _measured(tmp_path_factory: pytest.TempPathFactory) -> list[dict[str, Any]]:
    done = _harness(tmp_path_factory, ["/checks/hot"])
    assert done.returncode == 0, done.stderr
    measured: list[dict[str, Any]] = json.loads(done.stdout)
    assert len(measured) == len(WIDE)
    return measured


def test_a_long_check_pages_lists_use_a_wide_screen(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    found: list[tuple[object, ...]] = []  # (width, what) or (width, section, what)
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


def test_the_harness_refuses_a_page_without_main(tmp_path_factory: pytest.TempPathFactory) -> None:
    """Every page gregoreo serves has a `main`. A page without one is not the
    page asked for (a browser's error page, an API answer), and the harness says
    so and stops, naming it. Under load a run once measured a page with no
    `main` and handed the test `None`, with no word of what it had
    loaded."""
    done = _harness(tmp_path_factory, ["/api/shard"])
    assert done.returncode != 0, done.stdout[:300]
    assert "no <main> on" in done.stderr and "/api/shard" in done.stderr, done.stderr


def _long_episodes(data: Path) -> None:
    """3 series, each firing and resolving 17 times: 3 series rows, 50
    episode rows of two lines (a page of them, and one more on the next)."""
    script = []
    for host in range(3):
        for k in range(17):
            at = 1_000 * (host * 100 + k * 5 + 1)
            script += [(f"e{host}", at, 0.95), (f"e{host}", at + 2_000, 0.1)]
    build(data, sorted(script, key=lambda step: step[1]))


def _long_series(data: Path) -> None:
    """60 quiet series and one that fires: 60 series rows, one episode."""
    script = [(f"q{i:03}", 1_000 * (i + 1), 0.1) for i in range(60)]
    build(data, [*script, ("q000", 100_000, 0.95)])


@pytest.mark.parametrize(
    "fill",
    [lambda data: many(data, 7, 60), _long_episodes, _long_series],
    ids=["both-long", "episodes-longer", "series-longer"],
)
def test_a_check_pages_sections_stack_one_gap_apart_however_long_its_lists(
    tmp_path_factory: pytest.TempPathFactory, fill: Callable[[Path], object]
) -> None:
    """The check page's sections stand in one column, one SECTION_GAP
    apart, however long each list is (`stacking_found`): with both lists
    long, with the episodes far longer than the series (a row grid left a
    hole under the series as tall as the difference) and with the series
    far longer than the episodes (the hole under the episodes)."""
    done = _harness(tmp_path_factory, ["/checks/hot"], fill, STACKED_AT)
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert {m["width"] for m in measured} == set(STACKED_AT)
    found = [f for m in measured for f in stacking_found(m, list(CHECK_SECTIONS))]
    assert not found, "\n".join(map(str, found))


def _all_resolved(data: Path) -> None:
    """One series that fires and resolves: no open alert, no problem."""
    build(data, [("r", 1_000, 0.95), ("r", 3_000, 0.1)])


def test_the_status_page_with_no_open_alert_stacks_its_sections_one_gap_apart(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """With no open alert (and no open problem) the status page's sections
    still stand one SECTION_GAP apart, ruled and headed as on every page
    (`stacking_found`): two of them once stood 29 px apart where the
    others stood 16."""
    done = _harness(tmp_path_factory, ["/"], _all_resolved, STACKED_AT)
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert {m["width"] for m in measured} == set(STACKED_AT)
    found = [f for m in measured for f in stacking_found(m)]
    assert not found, "\n".join(map(str, found))


def test_the_timeline_pages_section_is_headed_as_on_every_page(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    """The shard timeline's own page at STACKED_AT: its one section's h2 is
    HEADING, in `--text`, at least AA against `--background`
    (`stacking_found`; with one section there is no gap or rule to
    judge)."""
    done = _harness(tmp_path_factory, [TIMELINE], _all_resolved, STACKED_AT)
    assert done.returncode == 0, done.stderr
    measured = json.loads(done.stdout)
    assert {m["width"] for m in measured} == set(STACKED_AT)
    assert all("timeline" in {s["id"] for s in m["sections"]} for m in measured)
    found = [f for m in measured for f in stacking_found(m)]
    assert not found, "\n".join(map(str, found))
