"""One shard, and every answer `query` and `explain` give of it, as bytes.

tests/fixtures/pages-with-a-config/ holds some of what commit cee81750 gave for this shard.
It read the definitions from a config, not from the log. tests/test_definitions_from_the_log.py
compares: no page of an alert that no definition touched may look different. That is a comparison of two versions. The files say what the pages were, and
nothing here says that they were right: the tests of each page do.

That version wrote a config where a log has definitions. So the LSNs and the places in the
audit are those of a log with the one and without the other, moved by the sizes of the
records: by arithmetic, not by an output. See the fixture's README.
"""

import re
from collections.abc import Callable, Mapping
from pathlib import Path

from gregoreo.facts.domain import Labels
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


class Ticking:
    """The wall clock, a second further at each reading. How often a start reads it is not
    what the pages are about, so `written` sets it after each."""

    def __init__(self, now: int) -> None:
        self.now = now

    def __call__(self) -> int:
        now, self.now = self.now, self.now + 1_000
        return now


def written(data: Path, after: Callable[[], object] = lambda: None) -> None:
    """`hot`, `minute` and `slow` fire on host a. `hot` is defined with 0.8 while its alert is
    open, then all three resolve, and `hot` fires on host b and stays open. `after` is called
    after each start and each sample. The definition closes the alert, and the 0.85 after it
    opens another."""
    clock = Ticking(WALL)
    with open_disk_store(data, [hot(), minute(), slow()], Receipts(), clock) as store:
        clock.now = WALL + 1_000
        after()
        for i, value in enumerate([0.3, *[0.95] * 6]):
            store.append(A, T0 + i * STEP, value)
            after()
    with open_disk_store(data, [hot(0.8), minute(), slow()], Receipts(), clock) as store:
        clock.now = WALL + 7_000
        after()
        for i, value in enumerate([0.85, 0.2, 0.2, 0.2], start=7):
            store.append(A, T0 + i * STEP, value)
            after()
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
    [first, second] = openings(live, "hot", KEY_A)
    for name, key, file, lsn in (
        ("hot", KEY_A, "alert-hot-a", first),
        ("hot", KEY_A, "alert-hot-a-after", second),
        ("minute", KEY_A, "alert-minute-a", opened(live, "minute", KEY_A)),
        ("slow", KEY_A, "alert-slow-a", opened(live, "slow", KEY_A)),
        ("hot", KEY_B, "alert-hot-b", opened(live, "hot", KEY_B)),
    ):
        found[f"{file}.html"] = _get(f"/alerts/{name}/{key}/{lsn}")
        found[f"{file}.json"] = _get(f"/api/alerts/{name}/{key}/{lsn}")
    return found


def openings(live: LiveShard, name: str, key: str) -> list[int]:
    """The opening LSN of each episode that the check has of the group, the oldest first."""
    answer = live.check(name)
    assert answer is not None
    return sorted(e["opened"]["lsn"] for e in answer["episodes"] if e["group_key"] == key)


def opened(live: LiveShard, name: str, key: str) -> int:
    """The opening LSN of the one episode that the check has of the group."""
    [lsn] = openings(live, name, key)
    return lsn


EXPLAINED: Mapping[str, tuple[str, ...]] = {
    "explain-hot.txt": ("hot",),
    "explain-hot.json": ("hot", "--json"),
    "explain-hot-b.txt": ("hot", "--group", "host=b"),
    "explain-hot-b.json": ("hot", "--group", "host=b", "--json"),
    "explain-minute-a.txt": ("minute", "--group", "host=a"),
    "explain-slow-a.txt": ("slow", "--group", "host=a"),
}
"""The arguments of each `explain`, by the file its whole output is in."""
