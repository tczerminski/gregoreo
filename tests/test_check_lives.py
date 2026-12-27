"""A check's page, its alerts' pages, their answers and `explain`, over the check's lives.

A definition is one fact and one row, whatever it was before: nothing, another version or a
check that had been removed. The closing of the version before is no row: it is what the
definition did. A removal is a row of its own, with the wall time at which the check ended. A
check is live from its definition to its removal, and an identity may live more than once.

Each story is told by a log written in each way (tests/check_lives.py), and both must read the
same.
Thresholds, values and minutes are the test's own, and what is compared is worked out from
them by hand.
"""

import json
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any, override
from urllib.parse import quote

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import Labels, Recorded
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.status_json import iso_time
from gregoreo.query import open_series_cache
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.fragments import page_renderers
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.domain.episodes import group_key
from tests.audit_entries import removed
from tests.board_tools import Node, badges, one, segment_states, tree
from tests.check_lives import (
    FORMS,
    MINUTE,
    Form,
    Shard,
    announced,
    check_of,
    forms,
    rows_of,
    unrecorded,
    why_opened,
)
from tests.explain_store import WALL, Receipts, shard_config
from tests.readers import (
    GivenAudit,
    answer_of,
    caught_up,
    explained,
    open_live_shard,
    page_of,
    query_of,
)
from tests.stores import audit_writes, disk_events, holds, open_disk_store

KEY = group_key(Labels.of({"host": "a"}))


def _cut(identity: str | None) -> str:
    """An identity as a page has room for it: four digits of its version."""
    assert identity is not None
    name, _, version = identity.rpartition("@")
    return f"{name}@{version[:4]}…"


class Told:
    """What `query` says of the one check `hot` of a shard."""

    def __init__(self, live: LiveShard) -> None:
        self.live = caught_up(live)
        self.answer = answer_of(live, "/api/checks/hot")
        self.page = tree(page_of(live, "/checks/hot"))

    def facts(self) -> list[str]:
        """The rows of the check's page that are not deliveries, oldest first: `Receipts`
        tells each closing, also one with no alert open."""
        rows = rows_of(self.page.by_id("audit"))
        return [row for row in reversed(rows) if not row.startswith("delivered")]

    def kinds(self) -> list[str]:
        return [row["kind"] for row in self.answer["facts"] if row["kind"] != "delivered"]

    def alert(self, number: int) -> tuple[dict[str, Any], Node]:
        """The answer and the page of an alert, the oldest first."""
        episode = self.answer["episodes"][::-1][number]
        where = f"alerts/hot/{KEY}/{episode['opened']['lsn']}"
        return answer_of(self.live, f"/api/{where}"), tree(page_of(self.live, f"/{where}"))


@pytest.fixture
def shard(tmp_path: Path, form: Form) -> Shard:
    return Shard(tmp_path / "data", form)


def _told(shard: Shard) -> Iterator[Told]:
    with query_of(shard.data) as live:
        yield Told(live)


def _card(page: Node, name: str) -> Node:
    return one(page.having("data-card", name), f"card {name}")


# --- definitions and removals are rows --------------------------------------------------


@forms
def test_a_redefinition_is_one_row_and_closes_the_old_identity_s_alerts(shard: Shard) -> None:
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.92)
    second = shard.define("hot", 0.95)  # above the last sample: the alert is over
    [_, (_, defined_at, wall)] = shard.written()
    for told in _told(shard):
        assert told.facts() == [
            f"check defined {_cut(first)}",
            f"check defined {_cut(second)}; threshold 0.9 → 0.95",
        ]
        assert told.kinds() == ["check_defined"] * 2
        row = told.answer["facts"][-1]
        if row["kind"] == "delivered":  # the closing's, after the definition
            row = told.answer["facts"][-2]
        assert row == {
            "kind": "check_defined",
            "lsn": defined_at,
            "at": wall,
            "clock": "wall",
            "position": row["position"],
            "identity": second,
            "change": {
                "from": first,
                "to": second,
                "difference": [{"key": "threshold", "before": 0.9, "after": 0.95, "absent": None}],
                "note": None,
            },
            "again": False,
        }
        [episode] = told.answer["episodes"]
        closed = episode["closed"]
        assert (closed["cause"], closed["identity"]) == ("defined check", first)
        assert (closed["at"], closed["clock"]) == (wall, "wall")
        assert (closed["inputs"], closed["drop"]) == ([], None)
        # One definition is one fact of the alert it closed: no removal beside it.
        evidence, page = told.alert(0)
        assert [fact["kind"] for fact in evidence["facts"]] == ["transition", "check_defined"]
        assert evidence["facts"][1] == {**row, "role": "cause"}
        assert rows_of(page.by_id("episode-timeline")) == [
            f'{_cut(first)} ok → firing (sample): temp{{host="a"}} = 0.92',
            f"check defined {_cut(second)}; threshold 0.9 → 0.95",
        ]


@forms
@pytest.mark.parametrize("ends", ["defined", "removed"])
def test_a_strip_counts_the_decisions_of_samples_and_not_the_end_of_a_version(
    shard: Shard, ends: str
) -> None:
    """The title of a segment says how often the state moved in it. A version that ends moved
    nothing: the definition or the removal did, and has its own row."""
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95, 0.2, 0.96)
    if ends == "defined":
        shard.define("hot", 0.97)
    else:
        shard.remove("hot")
    for told in _told(shard):
        strips = [svg for svg in told.page.tagged("svg") if "lane" in svg.classes()]
        assert strips
        for strip in strips:
            titles = ["".join(title.children) for title in strip.tagged("title")]
            counts = re.findall(r"(\d+) transition", " ".join(titles))
            assert sum(map(int, counts)) == 3, titles


@forms
def test_a_removal_is_a_row_with_its_wall_time(shard: Shard) -> None:
    identity = shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.remove("hot")
    wall = WALL + 2 * MINUTE
    for told in _told(shard):
        assert told.facts() == [
            f"check defined {_cut(identity)}",
            f"check removed {_cut(identity)}",
        ]
        [row] = [row for row in told.answer["facts"] if row["kind"] == "check_removed"]
        assert row == {
            "kind": "check_removed",
            "lsn": told.answer["periods"][0]["to"],
            "at": wall,
            "clock": "wall",
            "position": row["position"],
            "identity": identity,
        }
        [shown] = [
            n for n in told.page.by_id("audit").tagged("li") if "k-check_removed" in n.classes()
        ]
        [time] = shown.tagged("time")
        assert time.attrs["datetime"] == iso_time(wall)
        assert _cut(identity) not in shown.attrs["title"]  # whole there
        assert f"check removed {identity}" in shown.attrs["title"]
        evidence, page = told.alert(0)
        closed = evidence["closed"]
        assert (closed["cause"], closed["identity"]) == ("removed check", identity)
        assert (closed["lsn"], closed["at"], closed["clock"]) == (row["lsn"], wall, "wall")
        assert evidence["facts"][-1] == {**row, "role": "cause"}
        assert rows_of(page.by_id("episode-timeline"))[1:] == [f"check removed {_cut(identity)}"]
        assert iso_time(wall) in [
            time.attrs["datetime"] for time in _card(page, "status").tagged("time")
        ]


@forms
def test_a_check_is_live_from_its_definition_to_its_removal(shard: Shard) -> None:
    """Two lives of one identity, with an edit in the second."""
    identity = shard.define("hot", 0.9)
    [(_, born, _)] = shard.written()
    for told in _told(shard):
        assert (told.answer["section"], told.answer["live_identity"]) == ("live", identity)
        assert told.answer["periods"] == [{"from": born, "to": None}]
    shard.remove("hot")
    first_life = {}
    for told in _told(shard):
        assert (told.answer["section"], told.answer["live_identity"]) == ("removed", None)
        [first_life] = told.answer["periods"]
        [removal] = [r["lsn"] for r in told.answer["facts"] if r["kind"] == "check_removed"]
        assert first_life == {"from": born, "to": removal}
        shard_answer = answer_of(told.live, "/api/shard")["checks"]
        assert shard_answer == {"live": [], "quarantined": [], "removed": ["hot"]}
    assert shard.define("hot", 0.9) == identity
    edited = shard.define("hot", 0.8)
    [_, (_, again, _), _] = shard.written()
    for told in _told(shard):
        assert (told.answer["section"], told.answer["live_identity"]) == ("live", edited)
        # An edit is no gap in a life.
        assert told.answer["periods"] == [first_life, {"from": again, "to": None}]
        assert told.answer["identities"] == [identity, edited]


@forms
def test_a_check_defined_again_after_its_removal_says_so_and_changes_nothing(
    shard: Shard,
) -> None:
    identity = shard.define("hot", 0.9)
    shard.remove("hot")
    shard.define("hot", 0.9)
    for told in _told(shard):
        assert told.facts() == [
            f"check defined {_cut(identity)}",
            f"check removed {_cut(identity)}",
            f"check defined {_cut(identity)}; defined again",
        ]
        rows = [row for row in told.answer["facts"] if row["kind"] == "check_defined"]
        assert [(row["change"], row["again"]) for row in rows] == [(None, False), (None, True)]


@forms
def test_another_definition_after_a_removal_is_the_first_of_a_life(shard: Shard) -> None:
    """Nothing ran before it, so there is no version it changed; and this one was never here."""
    shard.define("hot", 0.9)
    shard.remove("hot")
    other = shard.define("hot", 0.8)
    for told in _told(shard):
        assert told.facts()[-1] == f"check defined {_cut(other)}"
        row = [row for row in told.answer["facts"] if row["kind"] == "check_defined"][-1]
        assert (row["change"], row["again"]) == (None, False)


@forms
def test_an_edit_undone_is_a_change_and_not_a_check_defined_again(shard: Shard) -> None:
    first = shard.define("hot", 0.9)
    second = shard.define("hot", 0.8)
    assert shard.define("hot", 0.9) == first
    for told in _told(shard):
        assert told.facts() == [
            f"check defined {_cut(first)}",
            f"check defined {_cut(second)}; threshold 0.9 → 0.8",
            f"check defined {_cut(first)}; threshold 0.8 → 0.9",
        ]
        assert [row["again"] for row in told.answer["facts"] if "again" in row] == [False] * 3
        assert told.answer["live_identity"] == first


@forms
def test_a_change_of_one_check_is_no_row_of_another_and_none_of_the_shard_s_timeline(
    shard: Shard,
) -> None:
    shard.define("hot", 0.9)
    shard.define("warm", 0.5)
    shard.samples(0.95)
    shard.define("hot", 0.8)
    shard.remove("hot")
    for told in _told(shard):
        assert told.kinds() == ["check_defined", "check_defined", "check_removed"]
        warm = answer_of(told.live, "/api/checks/warm")
        kinds = {row["kind"] for row in warm["facts"]}
        assert kinds == {"check_defined"}
        assert len(warm["periods"]) == 1
        assert answer_of(told.live, "/api/timeline")["facts"] == []


# --- the alerts that a definition opens, keeps and closes ---------------------------------


@announced
def test_an_alert_opened_and_closed_by_a_definition(shard: Shard) -> None:
    """The last sample, 0.82, is above 0.8 and not above 0.9 or 0.85."""
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.82)
    second = shard.define("hot", 0.8)
    third = shard.define("hot", 0.85)
    for told in _told(shard):
        evidence, page = told.alert(0)
        opened, closed = evidence["opened"], evidence["closed"]
        assert (opened["cause"], opened["identity"]) == ("defined check", second)
        assert (closed["cause"], closed["identity"]) == ("defined check", second)
        assert (opened["at"], opened["clock"]) == (2 * MINUTE, "data")
        assert (closed["at"], closed["clock"]) == (WALL + 3 * MINUTE, "wall")
        # The definition stands before what it decided.
        assert rows_of(page.by_id("episode-timeline")) == [
            f"check defined {_cut(second)}; threshold 0.9 → 0.8",
            f"{_cut(second)} ok → firing (defined check)",
            f"check defined {_cut(third)}; threshold 0.8 → 0.85",
        ]
        why = [node.text() for node in _card(page, "why").having("class", "v")]
        assert why == ["check defined", "threshold 0.9 → 0.8"]
        [badge] = badges(_card(page, "status"))
        assert (badge.attrs["data-badge"], badge.text()) == ("closed", "closed · defined check")
        assert _first(page, "strip", "strip") == ["ok", "firing", "ok"]
        # Each version that a row is of. The one before the first may be there too.
        assert [i for i in evidence["definitions"] if i != first] == [second, third]


def _first(page: Node, section: str, cls: str) -> list[str]:
    """The states of the wide strip."""
    [strip, _] = [n for n in page.by_id(section).tagged("svg") if cls in n.classes()]
    return segment_states(strip)


@announced
def test_an_alert_open_across_two_definitions(shard: Shard) -> None:
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.92, 0.94)
    second = shard.define("hot", 0.8)
    shard.samples(0.93)
    third = shard.define("hot", 0.85)
    shard.samples(0.95, 0.2)
    for told in _told(shard):
        [episode] = told.answer["episodes"]
        assert (episode["opened"]["identity"], episode["identity"]) == (first, third)
        evidence, page = told.alert(0)
        assert evidence["closed"]["cause"] == "sample"
        assert rows_of(page.by_id("episode-timeline")) == [
            f'{_cut(first)} ok → firing (sample): temp{{host="a"}} = 0.92',
            f"check defined {_cut(second)}; threshold 0.9 → 0.8",
            f"{_cut(second)} ok → firing (defined check)",
            f"check defined {_cut(third)}; threshold 0.8 → 0.85",
            f"{_cut(third)} ok → firing (defined check)",
            f'{_cut(third)} firing → ok (sample): temp{{host="a"}} = 0.2',
        ]
        # The threshold compared is that of the version that opened it.
        why = [node.text() for node in _card(page, "why").having("class", "v")]
        assert why == ["0.92 > 0.9"]
        assert _first(page, "strip", "strip") == ["ok", "firing", "ok"]
        assert list(evidence["definitions"]) == [first, second, third]


@announced
def test_an_alert_opened_by_a_check_defined_again(shard: Shard) -> None:
    """The definition is the same bytes as before the removal, and it opens an alert: a mark,
    a row and the reason, and nothing changed that could be said."""
    identity = shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.remove("hot")
    shard.define("hot", 0.9)
    shard.samples(0.2)
    for told in _told(shard):
        assert len(told.answer["episodes"]) == 2
        evidence, page = told.alert(1)
        assert evidence["opened"]["cause"] == "defined check"
        assert rows_of(page.by_id("episode-timeline")) == [
            f"check defined {_cut(identity)}; defined again",
            f"{_cut(identity)} ok → firing (defined check)",
            f'{_cut(identity)} firing → ok (sample): temp{{host="a"}} = 0.2',
        ]
        why = [node.text() for node in _card(page, "why").having("class", "v")]
        assert why == ["check defined", "defined again"]
        marks = [n for n in page.by_id("strip").tagged("title") if "check defined" in _text(n)]
        assert len(marks) >= 2  # in the wide strip and in the phone's
        # The alert before the removal is its own.
        _, before = told.alert(0)
        assert "defined again" not in before.text()


def _text(node: Node) -> str:
    return "".join(child for child in node.children if isinstance(child, str))


@forms
def test_a_closing_by_a_removal_is_followed_by_no_state(shard: Shard) -> None:
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.remove("hot")
    for told in _told(shard):
        _, page = told.alert(0)
        assert _first(page, "strip", "strip") == ["ok", "firing"]
        [badge] = badges(_card(page, "status"))
        assert badge.text() == "closed · removed check"


@announced
def test_the_status_page_says_what_opened_an_alert_that_no_sample_did(shard: Shard) -> None:
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.82)
    shard.define("hot", 0.8)
    for told in _told(shard):
        [row] = tree(page_of(told.live, "/")).by_id("open-alerts").having("data-sent")
        assert [node.text() for node in row.having("class", "value")] == ["check defined"]


# What happens to `hot`, a threshold or None (a removal) or the values of a host, and what the
# row of each host's open alert says of why it opened.
type _Story = list[float | tuple[str, list[float]] | None]
_OPENINGS: dict[str, tuple[_Story, dict[str, str]]] = {
    "on over a higher threshold": ([50, ("a", [10, 55, 90]), 65], {"a": "55.0 > 50"}),
    "on over a lower one": ([50, ("a", [10, 55]), 40], {"a": "55.0 > 50"}),
    "on over two": ([50, ("a", [10, 55, 90]), 65, 70], {"a": "55.0 > 50"}),
    "on over an edit undone": ([50, ("a", [10, 55, 90]), 65, 50], {"a": "55.0 > 50"}),
    "closed by one, and opened again": ([50, ("a", [10, 55]), 65, ("a", [70])], {"a": "70.0 > 65"}),
    "opened by a definition": ([90, ("a", [10, 82]), 80], {"a": "check defined"}),
    "opened by one, on over another": ([90, ("a", [10, 82]), 80, 75], {"a": "check defined"}),
    "in the life after a removal": (
        [50, ("a", [10, 55]), None, 65, ("a", [70, 90]), 80],
        {"a": "70.0 > 65"},
    ),
    "the same, opened by its definition": ([50, ("a", [10, 55]), None, 50], {"a": "check defined"}),
    "each by its own version": (
        [50, ("a", [10, 55, 90]), 65, ("b", [70]), 60],
        {"a": "55.0 > 50", "b": "70.0 > 65"},
    ),
}


@announced
@pytest.mark.parametrize(("story", "why"), _OPENINGS.values(), ids=_OPENINGS)
def test_the_row_of_an_open_alert_and_its_page_say_the_same_of_why_it_opened(
    shard: Shard, story: _Story, why: dict[str, str]
) -> None:
    """By the version that opened it. An alert may go on under another, whose threshold the
    first sample was never held to."""
    for step in story:
        match step:
            case None:
                shard.remove("hot")
            case (host, values):
                shard.samples(*values, host=host)
            case threshold:
                shard.define("hot", threshold)
    with query_of(shard.data) as live:
        assert why_opened(caught_up(live)) == {("hot", host): said for host, said in why.items()}


@announced
def test_every_link_of_an_alert_s_page_lands_on_a_row(shard: Shard) -> None:
    """Also the evidence of a closing that is no row: the definition is what it rests on."""
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.82)
    shard.define("hot", 0.8)
    third = shard.define("hot", 0.85)
    for told in _told(shard):
        _, page = told.alert(0)
        ids = {node.attrs["id"]: node for node in page.having("id")}
        landed = []
        for node in page.having("class", "evidence"):
            [link] = node.tagged("a")
            _, _, where = link.attrs["href"].partition("#")
            assert where in ids, link.attrs["href"]
            landed.append(ids[where])
        why, status, _ = landed
        assert "defined check" in why.text()
        assert f"check defined {_cut(third)}" in status.text()


@forms
@pytest.mark.parametrize("ends", ["defined", "removed"])
def test_a_removed_check_shows_the_rule_it_last_ran(shard: Shard, ends: str) -> None:
    shard.define("hot", 0.9)
    shard.define("hot", 0.8)
    if ends == "removed":
        shard.remove("hot")
    for told in _told(shard):
        assert "> 0.8 on temp, per host" in [n.text() for n in told.page.having("class", "sub")]


# --- the words -------------------------------------------------------------------------


@forms
def test_a_check_that_no_version_of_runs_is_removed_on_every_page(shard: Shard) -> None:
    shard.define("hot", 0.9)
    shard.samples(0.1)
    shard.remove("hot")
    for told in _told(shard):
        status = tree(page_of(told.live, "/"))
        [row] = status.by_id("checks").having("data-check", "hot")
        assert row.attrs["data-state"] == "removed"
        [badge] = badges(row)
        assert (badge.attrs["data-badge"], badge.text()) == ("removed", "removed")
        assert row.having("class", "name")[0].attrs["title"] == "no version runs"
        assert segment_states(row)[-1] == "removed"
        [heading] = told.page.tagged("h1")
        assert [badge.text() for badge in badges(heading)] == ["removed"]
        assert "no version runs" in [n.attrs.get("title") for n in heading.walk()]


@forms
def test_a_check_is_removed_after_its_removal_and_not_before_its_first_definition(
    shard: Shard,
) -> None:
    """The strips of the status page share one axis, so a check's begins before the check did.
    No version ran there, and nobody had removed any."""
    shard.define("first", 0.9)
    shard.samples(*[0.1] * 9)
    shard.define("hot", 0.9)
    shard.samples(*[0.1] * 9)
    shard.remove("hot")
    shard.samples(*[0.1] * 9)
    for told in _told(shard):
        [row] = tree(page_of(told.live, "/")).by_id("checks").having("data-check", "hot")
        titles = [
            "".join(segment.tagged("title")[0].children).partition(" · ")[0]
            for segment in row.tagged("g")
            if "seg" in segment.classes()
        ]
        before, *_, after = titles
        assert "no version runs" in before
        assert "removed" not in before
        assert after == "removed"
        assert "ok" in titles


@forms
def test_a_diagram_of_a_removed_check_holds_no_sample_of_after_its_removal(shard: Shard) -> None:
    """Nothing judged them: a phase drawn over one would be a decision that nobody made."""
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.remove("hot")
    shard.samples(0.96, 0.97)
    for told in _told(shard):
        _, page = told.alert(0)
        diagrams = page.having("data-edge", "open")
        assert len(diagrams) == 2  # the wide one and the phone's
        for diagram in diagrams:
            columns = [node for node in diagram.tagged("g") if "col" in node.classes()]
            assert [float(column.attrs["data-value"]) for column in columns] == [0.1, 0.95]


@announced
def test_explain_says_the_definitions_and_the_removal(
    shard: Shard, capsys: pytest.CaptureFixture[str]
) -> None:
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.92)
    second = shard.define("hot", 0.8)
    shard.remove("hot")
    listing = explained(capsys, shard.data, "hot").splitlines()
    assert listing[0].startswith("check hot (removed), audit read to LSN ")
    [_, episode] = listing
    assert "by sample, closed at LSN" in episode
    assert episode.endswith(" by removed check")
    text = explained(capsys, shard.data, "hot", "--group", "host=a")
    [_, (_, defined_at, _)] = shard.written()
    [changed] = [line for line in text.splitlines() if "check defined" in line]
    assert changed == (
        f"  LSN {defined_at}  check defined {second}, was {first} (cause)"
        "  wall time 2025-12-06T05:48:40.000Z  threshold 0.9 -> 0.8"
    )
    [ended] = [line for line in text.splitlines() if "check removed" in line]
    assert re.fullmatch(
        rf"  LSN \d+  check removed {second} \(cause\)  wall time 2025-12-06T05:49:40\.000Z", ended
    )
    assert "check_removed" not in text
    of_a_config = [line for line in text.splitlines() if "config" in line]
    assert all("definition from the config" in line for line in of_a_config), of_a_config
    answer = json.loads(explained(capsys, shard.data, "hot", "--json"))
    for told in _told(shard):
        assert answer == told.answer


@announced
def test_explain_says_a_check_is_defined_again(
    shard: Shard, capsys: pytest.CaptureFixture[str]
) -> None:
    identity = shard.define("hot", 0.9)
    shard.samples(0.95)
    shard.remove("hot")
    shard.define("hot", 0.9)
    text = explained(capsys, shard.data, "hot", "--group", "host=a")
    [line] = [line for line in text.splitlines() if "check defined" in line]
    assert f"check defined {identity}, defined again (cause)" in line


@forms
def test_the_closing_of_a_version_is_told_and_never_a_row(shard: Shard) -> None:
    """`Receipts` tells the closing: the delivery names a decision, and a definition says why."""
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.92)
    shard.define("hot", 0.95)
    for told in _told(shard):
        evidence, page = told.alert(0)
        assert [d["decision_lsn"] for d in evidence["deliveries"]] == [
            evidence["opened"]["lsn"],
            evidence["closed"]["lsn"],
        ]
        assert "not sent" not in _card(page, "who-knows").text()
        assert "check_removed" not in {row["kind"] for row in told.answer["facts"]}


def test_a_change_that_nobody_was_told_of_is_not_sent_since_the_decision_it_made(
    tmp_path: Path,
) -> None:
    """The definition, the closing and the alert that goes on stand at one LSN. What is not
    sent is the alert's decision, in data time, and not the definition."""
    shard = Shard(tmp_path / "data", "by hand")
    shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    shard.delivers = False
    shard.define("hot", 0.8)
    for told in _told(shard):
        _, page = told.alert(0)
        said = [node.text() for node in _card(page, "who-knows").having("class", "v no")]
        assert said == ["not sent ✗ 00:02:00 UTC data"]


# --- the two ways a shard is written -----------------------------------------------------------


def test_a_store_writes_what_the_model_writes(tmp_path: Path) -> None:
    """Every fact and decision, its LSN and its causes, and the audit of them: an alert that goes
    on, one that a definition closes, a removal, and a check defined again. The model announces
    nothing here: `ingest` never does."""

    def _told_of(form: Form) -> tuple[list[Any], list[Any]]:
        shard = Shard(tmp_path / form, form)
        shard.announces = False
        shard.define("hot", 0.9)
        shard.samples(0.1, 0.92)
        shard.samples(0.97, host="b")
        shard.define("warm", 0.5)
        shard.define("hot", 0.95)
        shard.define("hot", 0.8)
        shard.remove("warm")
        shard.samples(0.2)
        shard.remove("hot")
        shard.define("hot", 0.9)
        audit = [entry for write in audit_writes(shard.data).values() for entry in write]
        return list(disk_events(shard.data)), audit

    by_ingest, by_hand = (_told_of(form) for form in FORMS)
    assert by_ingest == by_hand


@announced
def test_the_time_of_a_version_that_is_not_recorded_is_not_the_one_s_before_it(
    shard: Shard,
) -> None:
    """The alert goes on under a version that nobody can name the threshold of: the one before
    it says its own time only, and the strip says what is missing."""
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.95, 0.96)
    second = shard.define("hot", 0.8)
    shard.samples(*[0.97] * 6, 0.1)
    with open_live_shard(shard.data, shard_config(check_of("hot", 0.9))) as live:
        evidence, page = Told(live).alert(0)
        assert evidence["identity"] == second
        assert evidence["definitions"][second]["definition"] is None
        drawn = [svg for svg in page.by_id("strip").tagged("svg") if "strip" in svg.classes()]
        for strip in drawn:
            bands = [
                "".join(band.tagged("title")[0].children) for band in strip.having("class", "band")
            ]
            assert [title.partition(" · ")[0] for title in bands] == [first, second]
            assert "definition not recorded" in bands[1]
            assert [title.partition("data clock, ")[2] for title in bands] == [
                "1970-01-01T00:02:00Z to 1970-01-01T00:03:00Z",
                "1970-01-01T00:03:00Z to 1970-01-01T00:10:00Z",
            ]
            texts = [text.text() for text in strip.tagged("text")]
            assert any(text == "?" or "definition not recorded" in text for text in texts), texts


# --- a definition that the audit lost -------------------------------------------------------
#
# An audit does not notice that an entry is missing. The log has the definition still, but a
# page is made of the audit: it says less then.


@forms
def test_an_alert_that_a_lost_definition_closed_is_told_as_closed_by_a_removal(
    shard: Shard, capsys: pytest.CaptureFixture[str]
) -> None:
    """What is left at the LSN is that the version before ended, which is what a removal says."""
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    second = shard.define("hot", 0.99)
    unrecorded(shard.data, second)
    with query_of(shard.data) as live:
        told = Told(live)
        assert told.facts() == [f"check defined {_cut(first)}", f"check removed {_cut(first)}"]
        assert list(told.answer["definitions"]) == [first]
        evidence, page = told.alert(0)
    closed = evidence["closed"]
    assert (closed["cause"], closed["identity"]) == ("removed check", first)
    assert (closed["at"], closed["clock"]) == (WALL + 2 * MINUTE, "wall")
    [badge] = badges(_card(page, "status"))
    assert badge.text() == "closed · removed check"
    text = explained(capsys, shard.data, "hot", "--group", "host=a")
    assert f"closed at LSN {closed['lsn']} by removed check" in text
    assert second not in text


@forms
@pytest.mark.parametrize("before", [None, 0.9], ids=["the first one", "a later one"])
def test_an_alert_under_a_lost_definition_says_that_it_is_not_recorded(
    shard: Shard, capsys: pytest.CaptureFixture[str], before: float | None
) -> None:
    """Samples decided under it, so its identity is known, and what it asked for is not."""
    if before is not None:
        shard.define("hot", before)
    lost = shard.define("hot", 0.8)
    shard.samples(0.1, 0.85, 0.2)
    unrecorded(shard.data, lost)
    with query_of(shard.data) as live:
        told = Told(live)
        assert told.answer["definitions"][lost]["definition"] is None
        evidence, page = told.alert(0)
        board = tree(page_of(live, "/"))
    assert board.by_id("checks").having("data-check", "hot")
    assert (evidence["identity"], evidence["closed"]["identity"]) == (lost, lost)
    assert (evidence["opened"]["cause"], evidence["closed"]["cause"]) == ("sample", "sample")
    assert list(evidence["definitions"]) == [lost]
    entry = evidence["definitions"][lost]
    assert (entry["definition"], entry["source"]) == (None, None)
    assert entry["note"].startswith("definition not recorded")
    for shown in (told.page, page):
        assert f"{_cut(lost)} definition not recorded" in shown.text()
    text = explained(capsys, shard.data, "hot", "--group", "host=a")
    assert f"  {lost}  definition not recorded" in text
    assert text.count(f"under {lost}: definition not recorded") == 2  # opened, closed


@announced
def test_an_alert_that_a_lost_definition_left_open_is_damage(
    shard: Shard, capsys: pytest.CaptureFixture[str]
) -> None:
    """A definition announces the alert that it leaves open, and nothing else can have."""
    first = shard.define("hot", 0.9)
    shard.samples(0.1, 0.95)
    lost = shard.define("hot", 0.8)
    [announced] = [entry.lsn for entry in disk_events(shard.data) if holds(entry, CheckDefined)][1:]
    unrecorded(shard.data, lost)
    refused = f"an audit decision at LSN {announced} without the record that caused it"
    assert main(["explain", "hot", "--group", "host=a", "--data", str(shard.data)]) == 65
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"data directory {shard.data}: audit.log can't be followed: {refused}\n"
    with query_of(shard.data) as live:
        told = Told(live)
        assert told.facts() == [f"check defined {_cut(first)}"]
        assert told.answer["episodes"][0]["closed"] is None
        assert refused in json.dumps(answer_of(live, "/api/shard")["reader"])


# --- a check that raises as it begins -------------------------------------------------------


class _Raises(Check):
    """Raises at the first series it is told of: as it begins."""

    @override
    def apply(self, entry: Recorded) -> None:
        raise ValueError("no series is good enough")


@pytest.mark.parametrize("before", [None, 0.9], ids=["the first one", "a later one"])
def test_a_quarantine_of_a_check_as_it_begins_is_told_after_the_definition(
    tmp_path: Path, before: float | None
) -> None:
    data = tmp_path / "data"
    known = [] if before is None else [check_of("hot", before)]
    with open_disk_store(data, known, Receipts(), lambda: WALL) as store:
        store.append({"__name__": "temp", "host": "a"}, MINUTE, 0.1)
    raises = _Raises("hot", {"__name__": "temp"}, 0.8, independent_by=["host"])
    with open_disk_store(data, [raises], Receipts(), lambda: WALL + MINUTE):
        pass
    with query_of(data) as live:
        told = Told(live)
    defined, quarantined = told.facts()[-2:]
    assert defined.startswith(f"check defined {_cut(raises.identity)}")
    assert quarantined.startswith(f"quarantined {_cut(raises.identity)}")
    assert told.kinds()[-2:] == ["check_defined", "check_quarantined"]
    assert told.answer["section"] == "quarantined"
    assert told.answer["live_identity"] == raises.identity


# --- hostile names, labels and audits ----------------------------------------------------

EVIL = '<marquee onstart="alert(1)">'


@announced
@pytest.mark.parametrize(
    "name", [EVIL, "a&b", "'\"", "long-" * 51], ids=["tag", "&", "quotes", "long"]
)
def test_a_name_is_shown_as_its_text_wherever_a_definition_or_a_removal_is(
    shard: Shard, name: str
) -> None:
    host = f"</li>{EVIL}"
    first = shard.define(name, 0.9)
    shard.samples(0.1, 0.95, host=host)
    second = shard.define(name, 0.8)
    shard.remove(name)
    path = quote(name, safe="")
    with query_of(shard.data) as live:
        answer = answer_of(caught_up(live), f"/api/checks/{path}")
        [episode] = answer["episodes"]
        assert episode["group"] == {"host": host}
        alert = f"/alerts/{path}/{episode['group_key']}/{episode['opened']['lsn']}"
        pages = [page_of(live, target) for target in ("/", f"/checks/{path}", alert)]
    for page in pages:
        assert "<marquee" not in page
    audit, timeline = tree(pages[1]).by_id("audit"), tree(pages[2]).by_id("episode-timeline")
    said = [f"check defined {_cut(second)}; threshold 0.9 → 0.8", f"check removed {_cut(second)}"]
    rows = [row for row in reversed(rows_of(audit)) if not row.startswith("delivered")]
    assert rows == [f"check defined {_cut(first)}", *said]
    assert [row for row in rows_of(timeline) if row.startswith("check ")] == said


def test_a_removal_of_a_check_that_nothing_defined_is_a_row_and_no_life(tmp_path: Path) -> None:
    """The definition is missing from the audit (an audit that begins after it). What the
    removal says is shown, and nothing is made up of what came before."""
    explorer = Explorer(GivenAudit(removed(5, "hot", "v1")))
    renderers = page_renderers(explorer.definition, lambda: live.newest(), lambda: live.overdue)
    with open_series_cache(tmp_path) as cache:
        live = caught_up(LiveShard(explorer, cache, **renderers))
        answer = answer_of(live, "/api/checks/hot")
        page = tree(page_of(live, "/checks/hot"))
    [row] = answer["facts"]
    assert (row["kind"], row["lsn"], row["at"], row["identity"]) == (
        "check_removed",
        5,
        1_005,
        "hot@v1",
    )
    assert (answer["section"], answer["live_identity"]) == ("removed", None)
    assert answer["periods"] == []
    assert rows_of(page.by_id("audit")) == ["check removed hot@v1"]
