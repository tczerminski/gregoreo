"""Who was told, wherever `query` says it: several people, or nobody.

One notification can go to several receivers, and to none: a shift with nobody on it. The
delivery is one fact either way, and every answer says each receiver once, in a row of its
own; a delivery to nobody has one row, with no receiver in it, and the pages and the command
line say "nobody" rather than an empty name via an empty channel.

Real stores on a disk, read by the explorer the answers are made from.
"""

import json
import re
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import Delivered, Receipt
from gregoreo.facts.domain.checks import Alert, Notification
from gregoreo.query.adapters.cli.explain_cli import delivery_line
from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.evidence import EpisodeDelivery, EvidenceAnswer, check
from gregoreo.query.application.fact_text import words
from gregoreo.query.application.live_shard import delta_text
from gregoreo.query.domain.shard_view import ShardView
from tests.audit_entries import WEB, delivered, delivery
from tests.board_tools import one, tree
from tests.explain_store import WALL, A, Nobody, Receipts, hot
from tests.stores import log_of, open_disk_store
from tests.test_evidence import explain, explored, only_episode
from tests.test_fragments import CHART

ALICE = Receipt("alice", "slack", "#ops", "ref-a")
BOB = Receipt("bob", "pager", "+48 600 000 000", "")


class Both(Receipts):
    @override
    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        return (ALICE, BOB)


RECEIVER = ("recipient", "channel", "target", "reference")
TOLD = [
    ("alice", "slack", "#ops", "ref-a"),
    ("bob", "pager", "+48 600 000 000", ""),
]


@pytest.fixture
def data(tmp_path: Path) -> Path:
    return tmp_path / "data"


def _fired(data: Path, notifier: Receipts | Nobody) -> tuple[int, EvidenceAnswer, str]:
    """One alert told by `notifier`: its LSN, its evidence and its page."""
    with open_disk_store(data, [hot()], notifier, lambda: WALL) as store:
        lsn = store.append(A, 1_000, 0.95)
        assert lsn is not None
    with explored(data) as explorer:
        episode = only_episode(explorer)
        found = explain(explorer, episode)
        page = episode_page(found, CHART)
    return lsn, found, page


def _receivers(rows: Sequence[EpisodeDelivery]) -> list[tuple[str, ...]]:
    return [(d["recipient"], d["channel"], d["target"], d["reference"]) for d in rows]


def test_each_receiver_of_one_delivery_is_a_row_of_the_episode(data: Path) -> None:
    lsn, found, _ = _fired(data, Both())
    rows = found["deliveries"]
    assert _receivers(rows) == TOLD
    # One fact: the same delivery of the same decision, at one time and place.
    assert {(d["lsn"], d["at"], d["decision_lsn"], d["state"]) for d in rows} == {
        (rows[0]["lsn"], WALL, lsn, "firing")
    }
    assert [d["also_at"] for d in rows] == [[], []]
    assert [delivery_line(d).split("Z  ")[1] for d in rows] == [
        f"alice via slack to #ops (ref ref-a) for the decision at LSN {lsn} (firing)",
        f"bob via pager to +48 600 000 000 for the decision at LSN {lsn} (firing)",
    ]


def test_a_delivery_to_nobody_is_one_row_that_says_so(data: Path) -> None:
    lsn, found, _ = _fired(data, Nobody())
    [row] = found["deliveries"]
    assert _receivers([row]) == [("",) * 4]
    assert (row["at"], row["decision_lsn"], row["state"]) == (WALL, lsn, "firing")
    for said in (delivery_line(row), words({**row, "kind": "delivery"})):
        assert "nobody" in said, said
        assert str(lsn) in said, said
        assert "via" not in said, said
        assert "ref" not in said, said


def test_a_delta_of_the_stream_lists_each_receiver_of_a_round() -> None:
    # The stream sends a round as the log has it, before any fold by receiver.
    closing = delivery(8, group=None, to=(), state=Alert.State.OK)
    entry = delivered(9, delivery(7, to=("alice", "bob")), closing)
    [line] = delta_text(ShardView(), [((100, 0), entry)]).splitlines()
    rows = json.loads(line)["deliveries"]
    assert [(d["decision_lsn"], d["recipient"], d["channel"]) for d in rows] == [
        (7, "alice", "slack"),
        (7, "bob", "slack"),
        (8, "", ""),
    ]
    # A closing is of the whole check, not of the empty group, which is a real one.
    assert [d["group"] for d in rows] == [dict(WEB.pairs)] * 2 + [None]


@pytest.mark.parametrize("field", ["recipient", "channel", "target", "reference"])
def test_a_receipt_with_one_field_alone_is_not_nobody(data: Path, field: str) -> None:
    # A webhook has a target and names no recipient, and another sender may give nothing but
    # its own reference. Somebody was told all the same.
    class Lone(Receipts):
        @override
        def notify(self, notification: Notification) -> tuple[Receipt, ...]:
            return (replace(Receipt("", "", ""), **{field: "https://hook"}),)

    _, found, html = _fired(data, Lone())
    [row] = found["deliveries"]
    for said in (delivery_line(row), words({**row, "kind": "delivery"})):
        assert "nobody" not in said, said
        assert "https://hook" in said, said
    assert "nobody" not in tree(html).text()


def test_a_receiver_told_twice_is_one_row_that_says_so(data: Path) -> None:
    # As after a crash between the sending and its record: the log names it twice.
    with open_disk_store(data, [hot()], Both(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
        [told] = [r.event for r in log_of(store).replay(0) if isinstance(r.event, Delivered)]
        log_of(store).append(told)
    open_disk_store(data, [hot()], Both(), lambda: WALL).close()  # brings the audit up to it
    with explored(data) as explorer:
        found = explain(explorer, only_episode(explorer))
    assert _receivers(found["deliveries"]) == TOLD
    assert [len(d["also_at"]) for d in found["deliveries"]] == [1, 1]
    titles = re.findall(r"<title>(delivered [^<]*)</title>", episode_page(found, CHART))
    assert titles
    assert all("sent 2 times" in title for title in titles), titles


def test_a_hostile_receiver_is_text_on_the_page(data: Path) -> None:
    class Hostile(Receipts):
        @override
        def notify(self, notification: Notification) -> tuple[Receipt, ...]:
            return (Receipt("<b>r</b>", "<b>c</b>", "<b>t</b>", "<b>f</b>"),)

    _, _, html = _fired(data, Hostile())
    assert not re.search(r"<b>[rctf]</b>", html)
    card = one(tree(html).having("data-card", "who-knows"), "who-knows cards")
    assert "<b>r</b> · <b>c</b>" in card.text()


def test_the_page_names_everybody_who_knows_or_says_nobody(tmp_path: Path) -> None:
    for notifier, named in ((Both(), ["alice", "bob"]), (Nobody(), ["nobody"])):
        _, _, html = _fired(tmp_path / named[0], notifier)
        page = tree(html)
        card = one(page.having("data-card", "who-knows"), "who-knows cards")
        for name in named:
            assert name in card.text(), card.text()
        assert ("nobody" in card.text()) is (named == ["nobody"]), card.text()
        # The marks of the strip and every title of the page: no name left out.
        titles = re.findall(r"<title>(delivered [^<]*)</title>", html)
        assert titles
        for title in titles:
            assert sum(name in title for name in named) == 1, title
        assert all(any(name in title for title in titles) for name in named), titles
        assert not re.search(r"to  *via|via  ", html), html


@pytest.mark.parametrize(
    ("notifier", "told"), [(Both(), TOLD), (Nobody(), [("",) * 4])], ids=["both", "nobody"]
)
def test_the_fact_of_a_round_lists_each_receiver(
    data: Path, notifier: Receipts | Nobody, told: list[tuple[str, ...]]
) -> None:
    # A check added while running has no decision in the audit, so its delivery shows as a
    # fact of the check, whole.
    with open_disk_store(data, [], notifier, lambda: WALL) as store:
        store.subscribe(hot())
        lsn = store.append(A, 1_000, 0.95)
    with explored(data) as explorer:
        found = check(explorer.view, "hot", explorer.definition)
    assert found is not None
    rows = []
    for fact in found["facts"]:
        assert fact["kind"] == "delivered"
        rows += fact["deliveries"]
        said = words(fact)
        assert "up to" not in said, said
        assert ("nobody" in said) is (told == [("",) * 4]), said
        assert not re.search(r"to  *via", said), said
    assert [(d["recipient"], d["channel"], d["target"], d["reference"]) for d in rows] == told
    assert {(d["decision_lsn"], d["state"], d["at"]) for d in rows} == {(lsn, "firing", WALL)}
