"""Sent or not sent: every place of `query` that says it, says it by one rule.

An episode is not sent when a decision of it is owed, or when its latest one has no whole
`Delivered`. It is sent otherwise. Not owed is not the same as sent: a quarantine takes an
alert off what is owed, and nobody was told of it.

Five places do: the status page's row of an open alert and its count of a check's alerts
sent, a check's page beside each episode, and on an alert's page the card of who knows
and the notify row of the marble diagram. They agree on an episode whether delivery ever
failed or not. The diagram marks decisions: ✗ is one that is owed, or the latest of its
episode with no delivery. An opening superseded by its closing keeps its ●.

One place tells two kinds of not sent apart. While something is owed, no delivery problem is
open and the wait is not overdue, the status page's row says "owed" of an alert that has a
decision owed: a notification on its way is no fault, and that page is patched when it goes
out, fails or waits for too long. The other pages are not, so what they said would stay as a
minute passes: they say "not sent ✗" at once. The row's mark and the count are the same in
both.

`explain` and the evidence answer have no such statement. They list the deliveries there
were, and say why a notification waits (`blocked_by`) while a delivery problem is open.

The stores are real (tests/sent_store.py), and the pages come from `query`'s own routes.
"""

import re
from collections.abc import Callable
from inspect import Parameter, signature
from pathlib import Path
from typing import NamedTuple

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain.audit import DeliveredEntry, DeliveryFailedEntry
from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.marbles import diagrams
from gregoreo.query.application.page_parts import alert_href, check_href
from gregoreo.query.application.pages import check_page
from tests.board_tools import Node, one, tree
from tests.explain_store import Receipts, Switch, hot, shard_config
from tests.page_tools import answered
from tests.readers import caught_up, open_live_shard, query_of
from tests.sent_store import (
    closed_by_a_definition_on_its_way,
    closing_delivered,
    closing_on_its_way,
    continued_and_delivered,
    continued_and_failed,
    continued_and_its_closing_owed,
    decisions,
    delivered,
    delivered_then_its_change_failed,
    delivered_then_quarantined,
    failed,
    failed_twice,
    on_its_way,
    one_of_two_of_one_lsn_failed,
    one_of_two_on_its_way,
    opening_and_resolving_failed,
    opening_href,
    resolving_delivered_alone,
    resolving_on_its_way,
    resolving_superseded_by_a_quarantine,
    superseded_by_a_quarantine,
    superseded_by_a_quarantine_then_closed,
    to_nobody,
    told_in_part,
    told_in_part_then_quarantined,
    told_in_part_then_whole,
    two_of_one_closing,
    two_superseded_by_a_quarantine,
)
from tests.stores import audit_writes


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
    with query_of(data) as live:
        caught_up(live)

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
    alerts = one(status.having("id", "open-alerts"), "open alerts").having("data-sent")
    for mine in filter(links_here, alerts):
        told = one([n for n in mine.having("class") if "told" in n.classes()], "told")
        row = mine.attrs["data-sent"], told.text().strip()
    episode = one([*filter(links_here, check.having("data-episode"))], "the episode's row")
    marks = [n.text().strip() for n in episode.having("class") if "told" in n.classes()]
    assert (episode.attrs.get("data-sent") == "no") == bool(marks)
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


NOT_SENT = ("no", "not sent ✗")
OWED = ("no", "owed")
SENT = ("yes", "sent ✓")
ALICE = "alice · slack 05:46:40 UTC wall"
CASES: dict[str, tuple[Callable[[Path], Path], Said]] = {
    "owed, delivery never failed": (
        on_its_way,
        Said(
            OWED,
            "hot 1 firing 0 of 1 sent",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    "owed behind an open delivery problem": (
        failed,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 sent",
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
        delivered,
        Said(SENT, "hot 1 firing 1 of 1 sent", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "delivered to nobody": (
        to_nobody,
        Said(
            SENT,
            "hot 1 firing 1 of 1 sent",
            None,
            ["nobody 05:46:40 UTC wall"],
            ["●"],
            ["deliveries"],
        ),
    ),
    # The opening is owed no more, so its mark is not the ✗ of one that waits. What waits is
    # the closing, and the card says since when.
    "opening superseded by a closing that is owed": (
        closing_on_its_way,
        Said(
            None,
            "hot removed",
            "not sent ✗",
            ["not sent ✗ 05:46:40 UTC wall"],
            ["●"],
            ["deliveries none"],
        ),
    ),
    # The definition decided the closing at its own time, and that is the wall's.
    "opening delivered, its closing by a definition owed": (
        closed_by_a_definition_on_its_way,
        Said(
            None,
            "hot ok",
            "not sent ✗",
            [ALICE, "not sent ✗ 05:46:40 UTC wall"],
            ["●"],
            ["deliveries"],
        ),
    ),
    "opening superseded by a closing that was delivered": (
        closing_delivered,
        Said(None, "hot removed", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "one of a check's two owed": (
        one_of_two_on_its_way,
        Said(
            OWED,
            "hot 2 firing 1 of 2 sent",
            "not sent ✗",
            ["not sent ✗ 00:00:02 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    # a's, which was told. An LSN alone does not say whose notification waits. A definition
    # opened both, and no sample: its page has no diagram to mark.
    "delivered, another of its LSN owed": (
        one_of_two_of_one_lsn_failed,
        Said(SENT, "hot 2 firing 1 of 2 sent", None, [ALICE], [], ["deliveries"]),
    ),
    # A diagram begins at the last sample below the threshold: here, the resolving of the
    # episode before, which waits too.
    "owed after an episode that is owed": (
        failed_twice,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 sent",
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
        resolving_on_its_way,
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
        opening_and_resolving_failed,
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
    # Whoever sends may report them in any order. The opening will still go out.
    "opening owed, resolving delivered": (
        resolving_delivered_alone,
        Said(
            None,
            "hot ok",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["✗", "○", "✗", "○"],
            ["deliveries"],
        ),
    ),
    # Owed no more, and nobody was told: not sent.
    "superseded by a quarantine": (
        superseded_by_a_quarantine,
        Said(
            NOT_SENT,
            "hot quarantined 0 of 1 sent",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries none"],
        ),
    ),
    "delivered, then quarantined": (
        delivered_then_quarantined,
        Said(SENT, "hot quarantined 1 of 1 sent", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "opening delivered, resolving superseded by a quarantine": (
        resolving_superseded_by_a_quarantine,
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
        two_superseded_by_a_quarantine,
        Said(
            NOT_SENT,
            "hot quarantined 0 of 1 sent",
            "not sent ✗",
            ["not sent ✗ 00:00:03 UTC data"],
            ["✗", "✗"],
            ["deliveries none"],
        ),
    ),
    # What a receiver has to know of an alert that is closed is that it is closed.
    "superseded by a quarantine, its closing delivered": (
        superseded_by_a_quarantine_then_closed,
        Said(None, "hot removed", None, [ALICE], ["●"], ["deliveries"]),
    ),
    "continued under a new version, nothing delivered": (
        continued_and_failed,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 sent",
            "not sent ✗",
            ["not sent ✗ 00:00:01 UTC data"],
            ["●"],
            [
                "blocked decisions at LSN M wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries none",
            ],
        ),
    ),
    # Alice keeps what she was told: the opening. She does not know of the change.
    "opening delivered, continued under a new version": (
        delivered_then_its_change_failed,
        Said(
            NOT_SENT,
            "hot 1 firing 0 of 1 sent",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["●"],
            [
                "blocked decisions at LSN M wait behind the failing delivery"
                " (derived from the fact at LSN F)",
                "deliveries",
            ],
        ),
    ),
    "continued under a new version, the old one's closing owed": (
        continued_and_its_closing_owed,
        Said(
            OWED,
            "hot 1 firing 0 of 1 sent",
            "not sent ✗",
            [ALICE, ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["●"],
            ["deliveries"],
        ),
    ),
    # Alice was told of the opening, of the old version's closing and of the new one's alert.
    "continued under a new version, all delivered": (
        continued_and_delivered,
        Said(
            SENT,
            "hot 1 firing 1 of 1 sent",
            None,
            [ALICE, ALICE, ALICE],
            ["●"],
            ["deliveries"],
        ),
    ),
    "delivered in part": (
        told_in_part,
        Said(
            OWED,
            "hot 1 firing 0 of 1 sent",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries"],
        ),
    ),
    # Whom the part told is known, and that it is all is not.
    "delivered in part, then quarantined": (
        told_in_part_then_quarantined,
        Said(
            NOT_SENT,
            "hot quarantined 0 of 1 sent",
            "not sent ✗",
            [ALICE, "not sent ✗ 00:00:01 UTC data"],
            ["✗"],
            ["deliveries"],
        ),
    ),
    # To the receiver it had told already: one row on the page, which is the part's.
    "delivered in part, then whole": (
        told_in_part_then_whole,
        Said(SENT, "hot 1 firing 1 of 1 sent", None, [ALICE], ["●"], ["deliveries"]),
    ),
}


@pytest.mark.parametrize(("written", "said"), CASES.values(), ids=CASES)
def test_every_place_says_the_same_of_an_episode(
    written: Callable[[Path], Path], said: Said, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _said(written(tmp_path), capsys) == said


@pytest.mark.parametrize(
    "written",
    [on_its_way, closing_on_its_way, superseded_by_a_quarantine],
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


def test_the_card_of_who_knows_rests_on_the_failure_what_is_owed_waits_behind(
    tmp_path: Path,
) -> None:
    # And not on the opening's delivery: the card ends with why the rest was not sent.
    data = delivered_then_its_change_failed(tmp_path)
    [failure] = [
        entry.lsn
        for write in audit_writes(data).values()
        for entry in write
        if isinstance(entry, DeliveryFailedEntry)
    ]
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        page = tree(answered(live, "GET", opening_href(data)).body.decode())
    knows = one(page.having("data-card", "who-knows"), "who knows")
    assert re.findall(r"LSN (\d+)", knows.text()) == [str(failure)]


def test_the_card_of_who_knows_rests_on_the_delivery_there_was(tmp_path: Path) -> None:
    # And not on the resolving, which is on its way: the card says who was told.
    data = resolving_on_its_way(tmp_path)
    [told] = [
        entry.lsn
        for write in audit_writes(data).values()
        for entry in write
        if isinstance(entry, DeliveredEntry)
    ]
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        page = tree(answered(live, "GET", opening_href(data)).body.decode())
    knows = one(page.having("data-card", "who-knows"), "who knows")
    assert re.findall(r"LSN (\d+)", knows.text()) == [str(told)]


def test_a_diagram_marks_the_decisions_of_the_episode_after_it(tmp_path: Path) -> None:
    # The diagram of the first episode's resolving goes on to the next opening, which waits.
    data = failed_twice(tmp_path)
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        page = tree(answered(live, "GET", opening_href(data)).body.decode())
    [resolving] = [n for n in page.having("data-edge", "resolve") if "data-phone" not in n.attrs]
    marks = {n.attrs["data-lsn"]: n.attrs["data-notify"] for n in resolving.having("data-lsn")}
    assert marks == {str(decision.lsn): "✗" for decision in decisions(data)}
    assert len(marks) == 3


@pytest.mark.parametrize("render", [check_page, episode_page, diagrams])
def test_a_page_is_not_made_without_what_was_not_sent(render: Callable[..., str | None]) -> None:
    """Left out, it would read as all sent: a page that says "sent" of what was not."""
    assert signature(render).parameters["unsent"].default is Parameter.empty


@pytest.mark.parametrize(("receiver", "marks"), [(Switch(), ["no", "no"]), (Receipts(), [])])
def test_one_closing_is_of_every_episode_it_closed(
    receiver: Receipts, marks: list[str], tmp_path: Path
) -> None:
    data = two_of_one_closing(tmp_path, receiver)
    with open_live_shard(data, shard_config(hot())) as live:
        live.tick()
        page = tree(answered(live, "GET", check_href("hot")).body.decode())
    assert len(page.having("data-episode")) == 2
    assert [n.attrs["data-sent"] for n in page.having("data-sent")] == marks
