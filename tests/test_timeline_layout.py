"""The timeline's own page in a real browser: its moments say their day as the
status page's do, its "older facts" button appends the older rows, and its
bad-address page keeps a long malformed position on a phone's screen.

- **Dated moments.** The status page carries the log's newest sample
  (`data-newest`), the day zone.js reads every moment against: a moment off
  it says its day. `/timeline`, where the oldest facts are read, said none:
  a drop 400 days before the newest sample read as today.
- **Older facts.** The button asks htmx for the rows below the page's
  oldest; a page without htmx keeps a button that does nothing.
- **A long bad position.** The bad-address page says the value it refuses;
  120 digits ran off the page sideways at 320 and 375 px.
- **No facts.** The status page's timeline says so while it has none, and no
  longer once one came, on a page left open as on one loaded then: a text that
  a style hides is in the markup all the same, so only a browser can tell.

Measured in headless Chrome (tests/js/layout_harness.js) on a board built
here: hot fires on a with the pager down (a failing delivery), at a data
time 400 days after the wall clock; then more than PAGE_ROWS series are
written and dropped, each drop a timeline fact on the wall clock. Expected
values come from that board: the LSNs read from the WAL the store wrote,
the samples' times and `zoneinfo`.
"""

import dataclasses
import json
import threading
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import DeliveryFailed, SeriesDropped
from gregoreo.query.adapters.http.query_http import Reply
from gregoreo.query.application.page_parts import PAGE_ROWS
from tests.check_lives import Shard
from tests.explain_store import WALL, A, Switch, hot
from tests.page_tools import answered, apply_swaps
from tests.readers import caught_up, open_live_shard, query_of, told_since
from tests.stores import log_of, open_disk_store
from tests.test_page_boxes import (  # noqa: F401  (pytestmark: js, skipped without a browser)
    ZONES,
    chrome,
    laid_out_by_harness,
    pytestmark,
    serve,
    zone_of,
)

LATE = WALL + 400 * 86_400_000
"""The data time of the board's samples: 400 days after the wall clock its
facts are written on."""
DROPS = PAGE_ROWS + 15
NARROW = (320, 375)
WIDTHS = (*NARROW, 1440)
BAD = "9" * 120
"""A malformed `before` (more digits than an LSN has), echoed by the page."""


@pytest.fixture(scope="module")
def laid_out(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The harness's measures of the newest timeline page and of the bad
    address (`measured`), with the board: its timeline facts' ids, newest
    first (`ids`), and its newest sample's time (`newest`)."""
    data = tmp_path_factory.mktemp("timeline-layout") / "data"
    written = []
    with open_disk_store(data, [hot()], Switch(up=False), lambda: WALL) as store:
        store.append(A, LATE, 0.95)
        written.append(LATE)
        for i in range(DROPS):
            store.append({"__name__": "temp", "host": f"gone{i:03}"}, LATE + 1 + i, 0.1)
            written.append(LATE + 1 + i)
            store.drop_series({"host": f"gone{i:03}"}, "the host was retired")
        facts = [
            r.lsn
            for r in log_of(store).replay(0)
            if isinstance(r.event, SeriesDropped | DeliveryFailed)
        ]
    assert len(facts) == DROPS + 1
    newest_page = f"/timeline?before={facts[-1] + 1}"
    bad_page = f"/timeline?before={BAD}"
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
                        "paths": [newest_page, bad_page],
                        "widths": list(WIDTHS),
                        "zones": [ZONES[0], ZONES[1]],
                        "older": [newest_page],
                    }
                )
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    assert done.returncode == 0, done.stderr
    return {
        "measured": json.loads(done.stdout),
        "newest_page": newest_page,
        "bad_page": bad_page,
        # Each fact the only one of its write: index 0.
        "ids": [f"f-{lsn}-0" for lsn in reversed(facts)],
        "newest": max(written),
    }


def test_a_moment_off_the_day_of_the_logs_newest_sample_says_its_day(
    laid_out: Mapping[str, Any],
) -> None:
    """Every drop and the failing delivery are on the wall clock, 400 days
    before the newest sample: on the status page each says its day, and on
    the timeline's own page, the same rows, the same way."""
    found, seen = [], 0
    for m in laid_out["measured"]:
        if m["path"] != laid_out["newest_page"]:
            continue
        zone = zone_of(m["zone"])
        page_day = datetime.fromtimestamp(laid_out["newest"] / 1000, zone).date()
        for mo in m["moments"]:
            day = datetime.fromtimestamp(mo["ms"] / 1000, zone).date()
            if day == page_day:
                continue
            seen += 1
            if f"{day:%Y-%m-%d}" not in mo["text"]:
                found.append((m["zone"], m["width"], mo["text"], "lacks its day", f"{day}"))
    assert seen, "no moment off the day of the newest sample"
    assert not found, "\n".join(map(str, sorted(set(found))[:20]))


def test_the_older_facts_button_appends_the_older_rows(laid_out: Mapping[str, Any]) -> None:
    """The newest PAGE_ROWS facts, then, the button pressed, the rest below
    them, newest first: every fact of the timeline, each once."""
    [older] = [m["older"] for m in laid_out["measured"] if "older" in m]
    assert older["before"] == laid_out["ids"][:PAGE_ROWS], older["before"][:5]
    assert older["pressed"], "no older facts button"
    assert older["after"] == laid_out["ids"], (
        f"htmx on the page: {older['htmx']}; {len(older['after'])} rows after the press,"
        f" {len(laid_out['ids'])} facts"
    )


def test_a_long_bad_position_stays_on_a_phones_screen(laid_out: Mapping[str, Any]) -> None:
    """At 320 and 375 px, in UTC and in the local zone, nothing on the
    bad-address page is wider than its box, the page included: the value it
    echoes wraps or is cut, never scrolled to."""
    found, seen = [], 0
    for m in laid_out["measured"]:
        if m["path"] != laid_out["bad_page"] or m["width"] not in NARROW:
            continue
        seen += 1
        found += [(m["zone"], m["width"], o) for o in m["overflows"]]
    assert seen == len(NARROW) * 2, seen
    assert not found, "\n".join(map(str, found[:20]))


NEW, LEFT_OPEN, LOADED = "/new", "/left-open", "/loaded"
"""Where the status pages of `test_no_facts…` are served: of a shard that has
definitions alone, that page once the first fact came by the stream, and one
loaded then."""


def test_no_facts_is_shown_until_the_first_fact_comes(tmp_path: Path) -> None:
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    pages: dict[str, Reply] = {}
    with query_of(shard.data) as live:
        pages[NEW] = answered(caught_up(live), "GET", "/")
        at = live.position
        for _ in range(2):
            shard.samples(0.1)
            shard.roll()
        shard.compact()
        patched = apply_swaps(pages[NEW].body.decode(), told_since(live, at).data)
        pages[LEFT_OPEN] = dataclasses.replace(pages[NEW], body=patched.encode())
        pages[LOADED] = answered(live, "GET", "/")
        server = serve(live, pages)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            done = laid_out_by_harness(
                json.dumps(
                    {
                        "chrome": chrome(),
                        "base": f"http://127.0.0.1:{server.server_address[1]}",
                        "paths": [*pages],
                        "widths": list(WIDTHS),
                        "zones": [ZONES[0]],
                    }
                )
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
    assert done.returncode == 0, done.stderr
    shown = {(m["path"], m["width"]): m["timeline"] for m in json.loads(done.stdout)}
    assert len(shown) == len(pages) * len(WIDTHS)
    for (path, _), words in shown.items():
        lines = [line.strip() for line in words.splitlines()]
        assert ("no facts" in lines) is (path == NEW), (path, words)
        assert (" compacted, " in words) is (path != NEW), (path, words)
