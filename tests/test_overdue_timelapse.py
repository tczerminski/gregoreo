"""A real minute with no `deliver`: `ingest`, the gateway and `query` as processes, each on its
own clock.

Everywhere else the clocks of the two watches are the test's. Here nobody sets them, so this is
the only test that the commands give their watches a clock that runs, at the speed of a clock.
It takes that minute, hence `-m timelapse`.
"""

import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.board_tools import one, tree
from tests.ingest_process import series, status, write
from tests.page_tools import apply_swaps, shown
from tests.port_client import socket_directory
from tests.proc import until
from tests.shard_processes import FIRES, ShardProcesses, delivered_once, fired, told
from tests.test_board_owed import SENT, overdue_banner, says_nothing_of_owed
from tests.test_board_owed import told as told_cells
from tests.test_board_through_time import case
from tests.test_end_to_end import HEALTHY
from tests.test_query_http import SseClient, get

LIMIT = 60.0
LATE = 30.0  # seconds more than the limit: only a machine that stands still takes them


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[ShardProcesses]:
    with socket_directory() as directory:
        made = ShardProcesses(tmp_path, directory, ("ingest", "gateway", "query"))
        try:
            yield made
        finally:
            made.close()


def held(page: str) -> str:
    """What the page's body holds. Its own tag says the newest sample's time as of the load,
    and this page was loaded before the first sample."""
    return shown(page).partition("<header")[2]


@pytest.mark.timelapse
def test_a_minute_with_no_deliver_turns_an_open_page_overdue_and_a_deliver_ends_it(
    shard: ShardProcesses,
) -> None:
    gateway, query = (
        f"http://{shard.processes[name].listening()}" for name in ("gateway", "query")
    )
    until(lambda: status(gateway) == (200, HEALTHY), "ingest to answer the gateway")
    page = get(query, "/")[2].decode()
    client = SseClient(query, path=one(tree(page).having("sse-connect"), "s").attrs["sse-connect"])

    def patched_until(wanted: str, within: float) -> str:
        """The open page once it shows the case `wanted`: a few events, each in `within`."""
        html = page
        for _ in range(10):
            html = apply_swaps(html, client.event(within)["data"])
            if case(html) == wanted:
                return html
        raise AssertionError(f"after ten events the page is not {wanted}")

    try:
        before = time.monotonic()
        batch = [series({"__name__": "temp", "host": "a"}, int(time.time() * 1000), FIRES)]
        assert write(gateway, batch) == 204
        page = patched_until("waiting", LATE)
        seen = time.monotonic()
        assert status(gateway)[0] == 200

        page = patched_until("overdue", LIMIT + LATE)
        overdue = time.monotonic()
        # `query` first saw it between the two moments, so the limit is held from both sides.
        assert overdue - before >= LIMIT
        assert overdue - seen < LIMIT + LATE
        assert overdue_banner(tree(page))[:2] == ("1", "oldest: hot · host=a")
        assert held(page) == held(get(query, "/")[2].decode())
        until(lambda: status(gateway)[0] == 503, "the gateway to say so too")

        shard.start("deliver")
        page = patched_until("nothing", LATE)
        assert says_nothing_of_owed(tree(page))
        assert told_cells(tree(page)) == [SENT]
        assert held(page) == held(get(query, "/")[2].decode())
        until(lambda: status(gateway) == (200, HEALTHY), "the gateway to be healthy again")
    finally:
        client.close()
    assert told(shard.journal) == fired(["a"])
    for name in ("deliver", "query", "gateway", "ingest"):
        shard.stop(name)
    delivered_once(shard.data, ["a"])
