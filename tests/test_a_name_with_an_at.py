"""A check may be named `hot@b` beside one named `hot`, and neither is taken for the other.

An identity is a name, an "@" and a version. A version holds no "@" and a name may, so the
identity of `hot@b` begins with "hot@", as those of `hot` do.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import Check
from gregoreo.ingest.application.config import load_config
from gregoreo.query.domain.episodes import group_key
from tests.board_tools import tree
from tests.explain_store import WALL, A, Receipts, hot
from tests.readers import answer_of, caught_up, define, explained, page_of, query_of
from tests.stores import open_disk_store

KEY = group_key(Labels.of({"host": "a"}))


def _hot_b(threshold: float = 0.5) -> Check:
    return Check("hot@b", {"__name__": "temp"}, threshold, independent_by=["host"])


OLD, NEW, OTHER = hot(0.8).identity, hot(0.9).identity, _hot_b().identity


def _config(where: Path, checks: list[Check]) -> tuple[Any, ...]:
    """The checks as their files give them, by `ingest`'s own loader."""
    (where / "checks").mkdir(parents=True)
    for at, check in enumerate(checks):
        text = {k: v for k, v in check.definition().items() if k != "semantics" and v is not None}
        (where / "checks" / f"{at}.json").write_text(json.dumps(text))
    return load_config(where).checks


def _alert(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], name: str, *after: Check
) -> tuple[dict[str, Any], str, str]:
    """`hot` at 0.8 and `hot@b` both fire; then a start with `after`. The alert of `name`: its
    answer, its page and what `explain` prints."""
    data = tmp_path / "data"
    define(data, hot(0.8), _hot_b(), *(c for c in after if c.identity not in (OLD, OTHER)))
    first = _config(tmp_path / "first", [hot(0.8), _hot_b()])
    assert {check.identity for check in first} == {OLD, OTHER}
    with open_disk_store(data, first, Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_disk_store(
        data, _config(tmp_path / "then", [*after]), Receipts(), lambda: WALL
    ) as store:
        store.append(A, 2_000, 0.96)
    with query_of(data) as live:
        caught_up(live)
        [*_, episode] = answer_of(live, f"/api/checks/{name}")["episodes"]
        where = f"alerts/{name}/{KEY}/{episode['opened']['lsn']}"
        said = explained(
            capsys, data, name, "--group", KEY, "--opened", str(episode["opened"]["lsn"])
        )
        return answer_of(live, f"/api/{where}"), page_of(live, f"/{where}"), said


def _change(answer: dict[str, Any]) -> dict[str, Any]:
    [change] = [row["change"] for row in answer["facts"] if row["kind"] == "check_defined"]
    assert isinstance(change, dict)
    return change


def _threshold(answer: dict[str, Any]) -> float:
    """Of the alert's one definition."""
    threshold: float = answer["definition"]["definition"]["threshold"]
    return threshold


def _defines(page: str, said: str, identity: str) -> None:
    """The definition that the alert's page and `explain` show."""
    items = tree(page).by_id("definitions").having("data-identity")
    text = said.partition("\ndefinitions\n")[2].partition("\nfacts\n")[0]
    assert [item.attrs["data-identity"] for item in items] == [identity]
    assert [line.split()[0] for line in text.splitlines()] == [identity]


def test_an_edit_leads_to_the_checks_own_next_version(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert sorted([NEW, OTHER]) == [OTHER, NEW]  # the other one is first, by its identity
    answer, page, said = _alert(tmp_path, capsys, "hot", hot(0.9), _hot_b())
    assert _change(answer) == {
        "from": OLD,
        "to": NEW,
        "difference": [{"key": "threshold", "before": 0.8, "after": 0.9, "absent": None}],
        "note": None,
    }
    assert _threshold(answer) == 0.8
    _defines(page, said, OLD)


def test_a_check_removed_while_the_other_stays_leads_to_none(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    answer, page, said = _alert(tmp_path, capsys, "hot", _hot_b())
    assert [(row["kind"], row["identity"]) for row in answer["facts"]] == [
        ("transition", OLD),
        ("check_removed", OLD),
    ]
    assert _threshold(answer) == 0.8
    _defines(page, said, OLD)


def test_the_one_with_the_longer_name_leads_to_its_own_next_version(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    answer, page, said = _alert(tmp_path, capsys, "hot@b", hot(0.8), _hot_b(0.6))
    change = _change(answer)
    assert (change["from"], change["to"]) == (OTHER, _hot_b(0.6).identity)
    assert _threshold(answer) == 0.5
    _defines(page, said, OTHER)
