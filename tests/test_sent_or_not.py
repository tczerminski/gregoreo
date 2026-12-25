"""Sent or not sent: every place of `query` that says it, says it from what is owed.

Five places do: the status page's row of an open alert and its count of a check's alerts
notified, a check's page beside each episode, and on an alert's page the card of who knows
and the notify row of the marble diagram. An episode with a notification owed is not sent
on all of them, whether delivery ever failed or not; one that owes nothing is not marked.

`explain` and the evidence answer have no such statement. They list the deliveries there
were, and say why a notification waits (`blocked_by`) while a delivery problem is open.

The stores are real, and the pages come from `query`'s own routes. A notification owed with
no delivery problem is what the files hold while the notifier has it: they are copied there.
"""

import re
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple, override

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.ingest.application.delivery import Notifier
from gregoreo.query import open_live_shard
from gregoreo.query.application.page_parts import alert_href, check_href
from tests.board_tools import Node, one, tree
from tests.explain_store import WALL, A, B, Nobody, Receipts, Switch, hot, shard_config
from tests.page_tools import answered
from tests.stores import open_disk_store


class Copying(Receipts):
    """Tells alice, once the `at`-th notification has had the files copied to `to`: as they
    are while it is on its way, decided and neither delivered nor failed."""

    def __init__(self, data: Path, to: Path, at: int = 1) -> None:
        self.data, self.to, self.left = data, to, at

    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        self.left -= 1
        if self.left == 0:
            shutil.copytree(self.data, self.to)
        return super().notify(notification)


class Said(NamedTuple):
    row: tuple[str, str] | None  # the open alert's row: its mark and its words
    counts: str  # its check's row on the status page
    episode: str | None  # beside the episode on its check's page
    card: list[str]  # who knows
    marbles: list[str]  # the notify row at the episode's own decisions
    explain: list[str]  # `explain`'s lines of what waits and what was delivered


def _said(data: Path, capsys: pytest.CaptureFixture[str]) -> Said:
    """What each place says of the newest episode of `hot`: the only one, b's, or
    a's of two that opened at one LSN."""
    with open_live_shard(data, shard_config(hot())) as live:
        for _ in range(100):
            live.tick()

        def page(path: str) -> str:
            reply = answered(live, "GET", path)
            assert reply.status == 200, path
            return reply.body.decode()

        found = live.check("hot")
        assert found is not None
        newest = max(
            found["episodes"], key=lambda e: (e["opened"]["lsn"], e["group"]["host"] == "a")
        )
        opened = newest["opened"]["lsn"]
        href = alert_href("hot", newest["group_key"], opened)
        status, check, alert = (tree(page(p)) for p in ("/", check_href("hot"), href))
    [checks] = [n for n in status.having("data-check") if n.attrs["data-check"] == "hot"]

    def links_here(node: Node) -> bool:
        return [a.attrs["href"] for a in node.tagged("a")] == [href]

    row = None
    alerts = one(status.having("id", "open-alerts"), "open alerts").having("data-notified")
    for mine in filter(links_here, alerts):
        told = one([n for n in mine.having("class") if "told" in n.classes()], "told")
        row = mine.attrs["data-notified"], told.text().strip()
    episode = one([*filter(links_here, check.having("data-episode"))], "the episode's row")
    marks = [n.text().strip() for n in episode.having("class") if "told" in n.classes()]
    assert (episode.attrs.get("data-notified") == "no") == bool(marks)
    knows = one(alert.having("data-card", "who-knows"), "who knows")
    card = [" ".join(n.text().split()) for n in knows.having("class") if "v" in n.classes()]
    wide = [svg for svg in alert.having("data-edge") if "data-phone" not in svg.attrs]
    marbles = [n.attrs["data-notify"] for svg in wide for n in svg.having("data-lsn")]
    argv = ["explain", "hot", "--group", f"host={newest['group']['host']}", "--data", str(data)]
    assert main([*argv, "--opened", str(opened)]) == 0
    text = re.sub(r"fact at LSN \d+", "fact at LSN F", capsys.readouterr().out)
    lines = text.replace(f"at LSN {opened} ", "at LSN N ").splitlines()
    explain = [" ".join(line.split()) for line in lines if line.startswith(("blocked", "deliver"))]
    return Said(row, checks.text(), marks[0] if marks else None, card, marbles, explain)


def _fire(data: Path, notifier: Notifier | Receipts, *hosts: dict[str, str]) -> None:
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        for at, host in enumerate(hosts or (A,), 1):
            store.append(host, at * 1_000, 0.95)


def _remove(data: Path, notifier: Notifier | Receipts) -> None:
    """A start whose config has no `hot`: it closes the alert at the receiver."""
    open_disk_store(data, [], notifier, lambda: WALL).close()


# Each writes the case's files under a directory and says where they are.


def _on_its_way(at: Path) -> Path:
    _fire(at / "live", Copying(at / "live", at / "data"))
    return at / "data"


def _failed(at: Path) -> Path:
    _fire(at / "data", Switch())
    return at / "data"


def _delivered(at: Path) -> Path:
    _fire(at / "data", Receipts())
    return at / "data"


def _to_nobody(at: Path) -> Path:
    _fire(at / "data", Nobody())
    return at / "data"


def _closing_on_its_way(at: Path) -> Path:
    before = _on_its_way(at)
    _remove(before, Copying(before, at / "after"))
    return at / "after"


def _closing_delivered(at: Path) -> Path:
    before = _on_its_way(at)
    _remove(before, Receipts())
    return before


def _one_of_two_on_its_way(at: Path) -> Path:
    _fire(at / "live", Copying(at / "live", at / "data", 2), A, B)
    return at / "data"


def _resolving_on_its_way(at: Path) -> Path:
    data = at / "live"
    with open_disk_store(data, [hot()], Copying(data, at / "data", 2), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    return at / "data"


def _one_of_two_of_one_lsn_failed(at: Path) -> Path:
    """A config that brings `hot` announces a's alert and b's, both at its own LSN. The
    pager takes a's and is down for b's."""

    class OneThenDown(Switch):
        @override
        def notify(self, notification: Notification) -> tuple[Receipt, ...]:
            receipts = super().notify(notification)
            self.up = False
            return receipts

    data = at / "data"
    with open_disk_store(data, [], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(B, 1_000, 0.95)
    open_disk_store(data, [hot()], OneThenDown(up=True), lambda: WALL).close()
    return data


def _failed_twice(at: Path) -> Path:
    with open_disk_store(at / "data", [hot()], Switch(), lambda: WALL) as store:
        for time, value in ((1_000, 0.95), (2_000, 0.1), (3_000, 0.95)):
            store.append(A, time, value)
    return at / "data"


NOT_SENT = ("no", "not sent ✗")
SENT = ("yes", "sent ✓")
ALICE = "alice · slack 05:46:40 UTC wall"
CASES: dict[str, tuple[Callable[[Path], Path], Said]] = {
    "owed, delivery never failed": (
        _on_its_way,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    "owed behind an open delivery problem": (
        _failed,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            [
                "blocked decisions at LSN N wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries none",
            ],
        ),
    ),
    "delivered": (
        _delivered,
        Said(SENT, "hot 1 firing 1 of 1 notified", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "delivered to nobody": (
        _to_nobody,
        Said(
            SENT,
            "hot 1 firing 1 of 1 notified",
            None,
            ["nobody 05:46:40 UTC wall"],
            ["●"],
            ["deliveries"],
        ),
    ),
    # The opening is owed no more, so its mark is not the ✗ of one that waits. What waits is
    # the closing, and the card says since when.
    "opening superseded by a closing that is owed": (
        _closing_on_its_way,
        Said(
            None,
            "hot dead",
            "not sent ✗",
            ["not sent ✗ 05:46:40 UTC wall"],
            ["●"],
            ["deliveries none"],
        ),
    ),
    "opening superseded by a closing that was delivered": (
        _closing_delivered,
        Said(None, "hot dead", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "one of a check's two owed": (
        _one_of_two_on_its_way,
        Said(
            NOT_SENT,
            "hot 2 firing 1 of 2 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:02 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    # a's, which was told. An LSN alone does not say whose notification waits.
    "delivered, another of its LSN owed": (
        _one_of_two_of_one_lsn_failed,
        Said(SENT, "hot 2 firing 1 of 2 notified", None, [ALICE], ["●"], ["deliveries"]),
    ),
    # A diagram begins at the last sample below the threshold: here, the resolving of the
    # episode before, which waits too.
    "owed after an episode that is owed": (
        _failed_twice,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:03 UTC data"],
            ["✗", "✗"],
            [
                "blocked decisions at LSN N wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries none",
            ],
        ),
    ),
    # By decision, not by episode: the opening was told, the resolving waits. Each of the
    # two diagrams, of the opening and of the resolving, shows both samples.
    "opening delivered, resolving owed": (
        _resolving_on_its_way,
        Said(
            None,
            "hot ok",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:02 UTC data"],
            ["●", "✗", "●", "✗"],
            ["deliveries"],
        ),
    ),
}


@pytest.mark.parametrize(("written", "said"), CASES.values(), ids=CASES)
def test_every_place_says_of_an_episode_what_is_owed(
    written: Callable[[Path], Path], said: Said, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _said(written(tmp_path), capsys) == said
