"""The marble diagrams of an alert, as its page draws them."""

import re
from pathlib import Path
from typing import Any

from gregoreo.query.domain.episodes import group_key
from tests.board_tools import Node, tree
from tests.explain_store import GROUP_A
from tests.readers import answer_of, caught_up, page_of, query_of

KEY = group_key(GROUP_A)

type Column = tuple[str, str, str, str]
"""A sample's value, count, phase and notification."""


def drawn_in(section: Node, edge: str) -> tuple[str, list[Column]] | None:
    """The rule and the columns of one edge's diagram, the same in both layouts; None when it
    is not drawn."""
    found = [
        (
            svg.attrs["data-check"],
            [
                (
                    column.attrs["data-value"],
                    column.attrs["data-count"],
                    column.attrs["data-phase"],
                    column.attrs["data-notify"],
                )
                for column in svg.having("data-value")
            ],
        )
        for svg in section.having("data-edge", edge)
    ]
    if not found:
        return None
    wide, phone = found
    assert wide == phone
    return wide


def withheld_in(section: Node) -> list[str]:
    return [empty.text() for empty in section.having("data-empty")]


def alerts_of(data: Path) -> list[tuple[Node, dict[str, Any]]]:
    """Each alert of `hot`, oldest first: its diagrams and its answer."""
    with query_of(data) as live:
        found = []
        for episode in reversed(answer_of(caught_up(live), "/api/checks/hot")["episodes"]):
            where = f"alerts/hot/{episode['group_key']}/{episode['opened']['lsn']}"
            section = tree(page_of(live, f"/{where}")).by_id("marbles")
            found.append((section, answer_of(live, f"/api/{where}")))
        return found


def columns_in(section: Node, edge: str) -> str:
    """One diagram's columns in a line: a sample's value, its phase and its notification."""
    drawn = drawn_in(section, edge)
    assert drawn is not None
    return " | ".join(f"{value} {phase} {notify}" for value, _, phase, notify in drawn[1])


def assert_no_sample_opened_it(section: Node) -> None:
    """No diagram of the opening: a definition of the check opened the alert, and the page says
    so."""
    assert drawn_in(section, "open") is None
    [why] = [said for said in withheld_in(section) if "resolving" not in said]
    assert "a definition opened it" in why
    assert "no sample did" in why
    assert not re.search("series|retained|retention|start after|wait", why)
