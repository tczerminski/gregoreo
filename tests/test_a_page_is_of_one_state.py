"""A page of `query` is of one state of the view.

The poller folds the audit while a page is made. What a page says of an alert (its evidence,
its check's other decisions, what is owed) and the position its stream starts at have to be of
one moment: a fact folded between two of them would be on half of the page, or, folded before
the position was taken, on neither the page nor its stream.

The seam is the `Explorer` a `LiveShard` is given. It folds what waits in the audit when a
page asks for its view a second time, which is what the poller may do between two holds of the
lock. So a page asks for the view once. No thread, and nothing to wait for.

That the page holds the lock meanwhile has a test of its own, with a second reader.
"""

from collections.abc import Callable
from concurrent.futures import Future, wait
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query import open_series_cache
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import LiveShard, Position
from gregoreo.query.application.page_parts import check_href
from tests.background import in_background
from tests.board_tools import tree
from tests.explain_store import WALL, A, hot, shard_config
from tests.page_tools import answered
from tests.readers import DefinedOnly, open_live_shard
from tests.sent_store import Copying, change_version, delivered, opening_href
from tests.stores import audit_writes, open_disk_store


class Folding(Explorer):
    """An explorer that folds the rest of the audit before it gives its view a second time,
    once `asked` was set to 0."""

    asked: int | None = None

    @override
    def __getattribute__(self, name: str) -> Any:
        if name == "view" and self.asked is not None:
            self.asked += 1
            if self.asked == 2:
                self.asked = None
                self.refresh()
        return super().__getattribute__(name)


@pytest.mark.parametrize(
    ("href", "values"),
    [
        (lambda _: "/", (0.95, 0.1)),
        (lambda _: check_href("hot"), (0.95, 0.1)),
        (opening_href, (0.95, 0.1)),
        # Only its delivery is to be folded: the alert stays open, and its page has a stream.
        (opening_href, (0.95,)),
    ],
    ids=["status", "check", "alert", "alert that stays open"],
)
def test_a_page_is_of_one_state(
    href: Callable[[Path], str], values: tuple[float, ...], tmp_path: Path
) -> None:
    data = tmp_path / "live"
    # The opening's delivery, the resolving and its delivery wait to be folded; the series
    # are all there from the start.
    with open_disk_store(data, [hot()], Copying(data, tmp_path / "data"), lambda: WALL) as store:
        for at, value in enumerate(values, 1):
            store.append(A, at * 1_000, value)
    whole = (data / AUDIT).read_bytes()
    (data / AUDIT).write_bytes((tmp_path / "data" / AUDIT).read_bytes())
    path = href(data)
    with DiskMedium(data, base_of, read_only=True) as medium, open_series_cache(data) as cache:
        explorer = Folding(DefinedOnly(AuditFollower(medium), shard_config(hot())))
        live = LiveShard(explorer, cache)
        live.tick()

        def body() -> str:
            reply = answered(live, "GET", path)
            assert reply.status == 200
            return reply.body.decode()

        before = body()
        (data / AUDIT).write_bytes(whole)
        explorer.asked = 0
        between = body()
        explorer.asked = None
        explorer.refresh()
        after = body()
    assert before != after
    assert between in (before, after), "a page of two states"


@pytest.mark.parametrize(
    "href", [lambda _: check_href("hot"), opening_href], ids=["check", "alert"]
)
def test_nobody_else_is_answered_while_a_page_reads_the_view(
    href: Callable[[Path], str], tmp_path: Path
) -> None:
    """The view is not safe to read while the poller folds: whoever reads it holds the lock.

    A second reader asks while the page has its view in hand, and gets no answer until the
    page lets go. The wait is bounded, and a sound `LiveShard` always takes all of it: only
    one that lets the second reader in may, on a slow machine, pass unseen.
    """
    data = delivered(tmp_path)
    second: list[Future[Position]] = []
    let_in: list[bool] = []

    class Asked(Explorer):
        armed = False

        @override
        def __getattribute__(self, name: str) -> Any:
            if name == "view" and self.armed:
                self.armed = False
                second.append(in_background(lambda: live.position))
                let_in.append(bool(wait(second, timeout=0.2).done))
            return super().__getattribute__(name)

    with DiskMedium(data, base_of, read_only=True) as medium, open_series_cache(data) as cache:
        explorer = Asked(DefinedOnly(AuditFollower(medium), shard_config(hot())))
        live = LiveShard(explorer, cache)
        live.tick()
        explorer.armed = True
        assert answered(live, "GET", href(data)).status == 200
        assert let_in == [False]
        assert second[0].result(30) == live.position


def test_a_page_listens_from_the_last_entry_of_a_write(tmp_path: Path) -> None:
    """A config that changes a version writes three entries at once. A page that has shown
    them all and listens from the first would be sent the other two again."""
    before = delivered(tmp_path)
    change_version(before, Copying(before, tmp_path / "after"))
    data = tmp_path / "after"
    offset, written = max(audit_writes(data).items())
    assert len(written) == 3
    with open_live_shard(data, shard_config(hot(0.8))) as live:
        live.tick()
        page = tree(answered(live, "GET", opening_href(data)).body.decode())
    [listener] = page.having("sse-connect")
    assert listener.attrs["sse-connect"] == f"/events?after={offset}-2"
