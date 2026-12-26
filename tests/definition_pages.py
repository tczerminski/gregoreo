"""One shard, and every answer `query` and `explain` give of it, as bytes.

tests/fixtures/pages-with-a-config/ holds what commit cee81750 gave for this shard. It read
the definitions from a config, not from the log. tests/test_definitions_from_the_log.py
compares: where the log holds the definitions that the config held, no page may look
different. That is a comparison of two versions. The files say what the pages were, and
nothing here says that they were right: the tests of each page do.

That version has no fact for a definition, so its log held, in the place of each, a sample
of a series that no check watches, padded to the size of the fact's record. So every LSN is
the same. Its audit held nothing there, and the offsets of what follows were moved by the
size of the definition's write. See the fixture's README.
"""

import re
from collections.abc import Callable, Mapping
from pathlib import Path

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.query.adapters.http.query_http import Reply, respond
from gregoreo.query.application.live_shard import START, LiveShard
from gregoreo.query.domain.episodes import group_key
from tests.board_store import minute, slow
from tests.explain_store import WALL, A, B, Receipts, hot
from tests.stores import open_disk_store

FIXTURE = Path(__file__).parent / "fixtures" / "pages-with-a-config"

T0 = 1_764_000_000_000
STEP = 15_000
KEY_A = group_key(Labels.of({"host": "a"}))
KEY_B = group_key(Labels.of({"host": "b"}))


def written(data: Path, define: Callable[[Path, Check], object]) -> None:
    """`hot`, `minute` and `slow` fire on host a. A config moves `hot` to 0.8 while its alert
    is open, then all three resolve, and `hot` fires on host b and stays open. `define` writes
    each definition before the start that first runs it, in the order of the identities."""
    clock = iter(range(WALL, WALL + 1_000_000, 1_000)).__next__
    for check in (hot(), minute(), slow()):
        define(data, check)
    with open_disk_store(data, [hot(), minute(), slow()], Receipts(), clock) as store:
        for i, value in enumerate([0.3, *[0.95] * 6]):
            store.append(A, T0 + i * STEP, value)
    define(data, hot(0.8))
    with open_disk_store(data, [hot(0.8), minute(), slow()], Receipts(), clock) as store:
        for i, value in enumerate([0.85, 0.2, 0.2, 0.2], start=7):
            store.append(A, T0 + i * STEP, value)
        store.append(B, T0 + 11 * STEP, 0.97)


def _unversioned(text: str) -> str:
    """Without the versions of the static files in their addresses: a changed style sheet is
    no changed page."""
    return re.sub(r"\?v=[^\"]+", "?v=", text)


def pages(live: LiveShard) -> dict[str, str]:
    """What `query` answers, by a file's name: `live` has folded the whole audit."""

    def _get(target: str) -> str:
        reply = respond(live, "GET", target)
        assert isinstance(reply, Reply)
        assert reply.status == 200, (target, reply.body)
        return _unversioned(reply.body.decode())

    reset = live.changes_after(START)
    assert reset is not None
    found = {
        "status.html": _get("/"),
        "check-hot.html": _get("/checks/hot"),
        "check-slow.html": _get("/checks/slow"),
        "check-hot.json": _get("/api/checks/hot"),
        "reset.html": _unversioned(reset.data),
        "timeline.html": _get(f"/timeline?before={live.shard()['lsn'] + 1}"),
        "timeline.json": _get("/api/timeline"),
    }
    for name, key, file in (
        ("hot", KEY_A, "alert-hot-a"),
        ("minute", KEY_A, "alert-minute-a"),
        ("slow", KEY_A, "alert-slow-a"),
        ("hot", KEY_B, "alert-hot-b"),
    ):
        lsn = opened(live, name, key)
        found[f"{file}.html"] = _get(f"/alerts/{name}/{key}/{lsn}")
        found[f"{file}.json"] = _get(f"/api/alerts/{name}/{key}/{lsn}")
    return found


def opened(live: LiveShard, name: str, key: str) -> int:
    """The opening LSN of the one episode that the check has of the group."""
    answer = live.check(name)
    assert answer is not None
    [lsn] = [e["opened"]["lsn"] for e in answer["episodes"] if e["group_key"] == key]
    return lsn


EXPLAINED: Mapping[str, tuple[str, ...]] = {
    "explain-hot.txt": ("hot",),
    "explain-hot.json": ("hot", "--json"),
    "explain-hot-a.txt": ("hot", "--group", "host=a"),
    "explain-hot-a.json": ("hot", "--group", "host=a", "--json"),
    "explain-minute-a.txt": ("minute", "--group", "host=a"),
    "explain-slow-a.txt": ("slow", "--group", "host=a"),
}
"""The arguments of each `explain`, by the file its whole output is in."""
