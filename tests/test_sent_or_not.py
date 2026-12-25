"""Sent or not sent: every place of `query` that says it, says it by one rule.

An episode is sent when its latest decision was delivered whole, and not sent otherwise. Not
owed is not the same as sent: a quarantine takes an alert off what is owed, and nobody was
told of it.

Five places do: the status page's row of an open alert and its count of a check's alerts
notified, a check's page beside each episode, and on an alert's page the card of who knows
and the notify row of the marble diagram. They agree on an episode whether delivery ever
failed or not. The diagram marks decisions: ✗ is one that is owed, or the latest of its
episode with no delivery. An opening superseded by its closing keeps its ●.

`explain` and the evidence answer have no such statement. They list the deliveries there
were, and say why a notification waits (`blocked_by`) while a delivery problem is open.

The stores are real, and the pages come from `query`'s own routes. A notification owed with
no delivery problem is what the files hold while the notifier has it: they are copied there.
A check quarantined is one that raises when a start replays its samples.
"""

import re
import shutil
from collections.abc import Callable
from dataclasses import replace
from inspect import isfunction
from pathlib import Path
from typing import NamedTuple, override

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import Sample
from gregoreo.facts.domain.audit import CheckRemovedEntry, DeliveredEntry, TransitionEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.base import Alert, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import Delivered, Delivery, Receipt
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.ingest.application.delivery import Notifier
from gregoreo.query import open_live_shard
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.application.page_parts import alert_href, check_href
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import name_of
from tests.board_tools import Node, one, tree
from tests.explain_store import TEMP, WALL, A, B, Nobody, Receipts, Switch, hot, shard_config
from tests.page_tools import answered
from tests.stores import audit_writes, open_disk_store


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
    text = re.sub(rf"\bLSN {opened}\b", "LSN N", text)
    lines = re.sub(r"\bLSN (N, )?\d+ wait", r"LSN \1M wait", text).splitlines()
    explain = [" ".join(line.split()) for line in lines if line.startswith(("blocked", "deliver"))]
    return Said(row, checks.text(), marks[0] if marks else None, card, marbles, explain)


def _fire(data: Path, notifier: Notifier | Receipts, *hosts: dict[str, str]) -> None:
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        for at, host in enumerate(hosts or (A,), 1):
            store.append(host, at * 1_000, 0.95)


def _remove(data: Path, notifier: Notifier | Receipts) -> None:
    """A start whose config has no `hot`: it closes the alert at the receiver."""
    open_disk_store(data, [], notifier, lambda: WALL).close()


TOLD = Receipt("alice", "slack", "#ops", "ref-1")


def decisions(data: Path) -> list[AuditedNotification]:
    """The decisions the audit in `data` holds, in order."""
    kinds = TransitionEntry | CheckRemovedEntry
    return [e for write in audit_writes(data).values() for e in write if isinstance(e, kinds)]


def opening_href(data: Path) -> str:
    """The page of the first alert the audit in `data` holds."""
    opening = decisions(data)[0]
    assert isinstance(opening, TransitionEntry)
    return alert_href("hot", group_key(opening.group), opening.lsn)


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


def _quarantine(data: Path) -> Path:
    """A start at which `hot` raises on its first sample: every alert it owes is superseded."""

    class Broken(Check):
        @override
        def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
            raise MemoryError("out of memory")

    broken = Broken("hot", TEMP, 0.9, independent_by=["host"])
    with open_disk_store(data, [broken], Receipts(), lambda: WALL) as store:
        assert [q.projection for q in store.quarantined] == [broken]
        assert store.status_view().owed.count == 0
    return data


def _superseded_by_a_quarantine(at: Path) -> Path:
    return _quarantine(_on_its_way(at))


def _delivered_then_quarantined(at: Path) -> Path:
    # Copied before the store closes and leaves a snapshot, from which a start would
    # replay nothing.
    with open_disk_store(at / "live", [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        shutil.copytree(at / "live", at / "data")
    return _quarantine(at / "data")


def _resolving_superseded_by_a_quarantine(at: Path) -> Path:
    return _quarantine(_resolving_on_its_way(at))


def _superseded_by_a_quarantine_then_closed(at: Path) -> Path:
    data = _superseded_by_a_quarantine(at)
    _remove(data, Receipts())
    return data


def _continue(data: Path, notifier: Notifier | Receipts) -> Path:
    """A start with another version of `hot`, in which the alert goes on."""
    open_disk_store(data, [hot(0.8)], notifier, lambda: WALL).close()
    return data


def _continued_and_failed(at: Path) -> Path:
    return _continue(_on_its_way(at), Switch())


def _continued_and_delivered(at: Path) -> Path:
    return _continue(_delivered(at), Receipts())


def _two_superseded_by_a_quarantine(at: Path) -> Path:
    return _quarantine(_failed_twice(at))


def _told_in_part(at: Path, *, sent_again: bool = False) -> Path:
    """The files a crash leaves between the two records of one delivery: the leading part
    says that alice was told. `sent_again`: the next start told her again, whole."""
    data = _on_its_way(at)
    [alert] = decisions(data)
    part = Delivery(name_of(alert), Alert.State.FIRING, WALL, (TOLD,), last=False)
    told = [part, replace(part, last=True)] if sent_again else [part]
    with DiskMedium(data) as medium:
        file = medium.open(AUDIT)
        list(file.recover())
        for lsn, one in enumerate(told, alert.lsn + 1):
            for payload in write_records([DeliveredEntry(lsn, Delivered((one,)))]):
                file.append(RecordType.AUDIT, payload)
        file.close()
    return data


def _told_in_part_then_whole(at: Path) -> Path:
    return _told_in_part(at, sent_again=True)


def _opening_and_resolving_failed(at: Path) -> Path:
    with open_disk_store(at / "data", [hot()], Switch(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        store.append(A, 2_000, 0.1)
    return at / "data"


def _failed_twice(at: Path) -> Path:
    """Copied before the store closes, as for a quarantine's start."""
    with open_disk_store(at / "live", [hot()], Switch(), lambda: WALL) as store:
        for time, value in ((1_000, 0.95), (2_000, 0.1), (3_000, 0.95)):
            store.append(A, time, value)
        shutil.copytree(at / "live", at / "data")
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
    # Nobody was told since the first of the two, so the card has its time.
    "opening and resolving owed": (
        _opening_and_resolving_failed,
        Said(
            None,
            "hot ok",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗", "✗", "✗", "✗"],
            [
                "blocked decisions at LSN N, M wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries none",
            ],
        ),
    ),
    # Owed no more, and nobody was told: not sent.
    "superseded by a quarantine": (
        _superseded_by_a_quarantine,
        Said(
            NOT_SENT,
            "hot quarantined 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    "delivered, then quarantined": (
        _delivered_then_quarantined,
        Said(SENT, "hot quarantined 1 of 1 notified", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "opening delivered, resolving superseded by a quarantine": (
        _resolving_superseded_by_a_quarantine,
        Said(
            None,
            "hot quarantined",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:02 UTC data"],
            ["●", "✗", "●", "✗"],
            ["deliveries"],
        ),
    ),
    # The resolving of the episode before is the latest of that one, so it has its own ✗.
    "two episodes superseded by a quarantine": (
        _two_superseded_by_a_quarantine,
        Said(
            NOT_SENT,
            "hot quarantined 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 00:00:03 UTC data"],
            ["✗", "✗"],
            ["deliveries none"],
        ),
    ),
    # What a receiver has to know of an alert that is closed is that it is closed.
    "superseded by a quarantine, its closing delivered": (
        _superseded_by_a_quarantine_then_closed,
        Said(None, "hot dead", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "continued under a new version, nothing delivered": (
        _continued_and_failed,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 notified",
            "not sent ✗",
            ["not sent ✗ 05:46:40 UTC wall"],
            ["●"],
            [
                "blocked decisions at LSN M wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries none",
            ],
        ),
    ),
    # Alice was told of the opening, of the old version's closing and of the new one's alert.
    "continued under a new version, all delivered": (
        _continued_and_delivered,
        Said(
            SENT,
            "hot 1 firing 1 of 1 notified",
            None,
            [ALICE, ALICE, ALICE],
            ["●"],
            ["deliveries"],
        ),
    ),
    "delivered in part": (
        _told_in_part,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 notified",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries"],
        ),
    ),
    # To the receiver it had told already: one row on the page, which is the part's.
    "delivered in part, then whole": (
        _told_in_part_then_whole,
        Said(SENT, "hot 1 firing 1 of 1 notified", None, [ALICE], ["●"], ["deliveries"]),
    ),
}


@pytest.mark.parametrize(("written", "said"), CASES.values(), ids=CASES)
def test_every_place_says_the_same_of_an_episode(
    written: Callable[[Path], Path], said: Said, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _said(written(tmp_path), capsys) == said


@pytest.mark.parametrize(
    "written",
    [_on_its_way, _closing_on_its_way, _superseded_by_a_quarantine],
    ids=["owed", "closing owed", "superseded by a quarantine"],
)
def test_the_card_of_who_knows_rests_on_the_decision_nobody_was_told_of(
    written: Callable[[Path], Path], tmp_path: Path
) -> None:
    """Each card ends with the LSN of the fact it states. With no delivery and no problem,
    what it states is the decision that was not sent."""
    data = written(tmp_path)
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        reply = answered(live, "GET", opening_href(data))
    assert reply.status == 200
    knows = one(tree(reply.body.decode()).having("data-card", "who-knows"), "who knows")
    assert re.findall(r"LSN (\d+)", knows.text()) == [str(decisions(data)[-1].lsn)]


@pytest.mark.parametrize("page", ["status", "check", "alert"])
def test_a_page_is_of_one_state_of_the_view(page: str, tmp_path: Path) -> None:
    """A delivery folded while a page is made is on all of the page or on none of it: right
    after the first thing the page reads, the audit grows by the delivery and is folded."""
    data = _on_its_way(tmp_path)
    href = {"status": "/", "check": check_href("hot"), "alert": opening_href(data)}[page]
    whole = (tmp_path / "live" / AUDIT).read_bytes()
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        position = live.position

        def body() -> str:
            reply = answered(live, "GET", href)
            assert reply.status == 200
            return reply.body.decode()

        def then_deliver[**P, R](read: Callable[P, R]) -> Callable[P, R]:
            def reading(*args: P.args, **kwargs: P.kwargs) -> R:
                answer = read(*args, **kwargs)
                if live.position == position:
                    (data / AUDIT).write_bytes(whole)
                    live.tick()
                return answer

            return reading

        before = body()
        # Whatever a page may ask of the view. The other public methods move the follower, or
        # answer from the config and the series, also while the view is read and locked.
        others = {"tick", "run", "stop", "definition", "newest"}
        for name, public in vars(LiveShard).items():
            if isfunction(public) and not name.startswith("_") and name not in others:
                vars(live)[name] = then_deliver(getattr(live, name))
        between = body()
        assert live.position > position
        after = body()
    assert before != after
    assert between in (before, after)
