"""A page of `query` is of one state of the view.

The poller folds the audit while a page is made. What a page says of an alert (its evidence,
its check's other decisions, what is owed) and the position its stream starts at have to be of
one moment: a fact folded between two of them would be on half of the page, or, folded before
the position was taken, on neither the page nor its stream.

The seam is the `Explorer` a `LiveShard` is given. It folds what waits in the audit when a
page asks for its view a second time, which is what the poller may do between two holds of the
lock. So a page asks for the view once. No thread, and nothing to wait for.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query import open_series_cache
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.page_parts import check_href
from tests.explain_store import WALL, A, hot, shard_config
from tests.page_tools import answered
from tests.sent_store import Copying, opening_href
from tests.stores import open_disk_store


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
        explorer = Folding(AuditFollower(medium), shard_config(hot()))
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
