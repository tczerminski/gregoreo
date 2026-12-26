"""A check's page shows the rule in force, and an alert's page the rule that decided.

The audit holds every definition a check ever had, in the order in which their identities were
first named. The last of them is not the one in force: a definition comes back when an edit is
undone, and it keeps its first place. For a check that no config runs, the page shows the rule
it last ran under. Where that identity has no definition here, or one of other semantics, the page
shows no rule: that of another version is not what the check watches.
"""

import json
import re
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import Labels
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.definition import canonical
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query.application.live_shard import LiveShard
from gregoreo.query.domain.episodes import group_key
from tests.board_tools import tree
from tests.definitions_in_force import append_fact, config_of
from tests.explain_store import WALL, A, Receipts, hot
from tests.log_tools import recovered
from tests.readers import answer_of, caught_up, define, explained, page_of, query_of
from tests.stores import open_disk_store

KEY = group_key(Labels.of({"host": "a"}))


def _rule(live: LiveShard) -> str | None:
    """What the check's page says it watches."""
    page = page_of(caught_up(live), "/checks/hot")
    found = re.findall(r'<p class="sub">&gt; ([^<]*)</p>', page)
    assert len(found) <= 1
    return found[0] if found else None


def _said(threshold: float) -> str:
    return f"{threshold} on temp, per host"


@pytest.mark.parametrize(
    ("threshold", "said"),
    [
        (0.9, "0.9"),
        (90.0, "90"),
        (0.0, "0"),
        (-0.5, "-0.5"),
        (0.123456789, "0.123456789"),
        (90.0000001, "90.0000001"),
        (1234567.0, "1234567"),
        (0.1 + 0.2, "0.30000000000000004"),
    ],
)
def test_a_checks_page_says_its_threshold_as_it_is_stored(
    tmp_path: Path, threshold: float, said: str
) -> None:
    with open_disk_store(tmp_path / "data", [hot(threshold)], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, -1.0)
    with query_of(tmp_path / "data") as live:
        assert _rule(live) == f"{said} on temp, per host"


@pytest.mark.parametrize(
    ("threshold", "value", "said"),
    [
        (0.9, 0.95, "0.95 > 0.9"),
        (90.0, 95.5, "95.5 > 90"),
        # Rounded to six digits the line is above the sample that crossed it.
        (0.1234567, 0.12345678, "0.12345678 > 0.1234567"),
        (1234567.0, 1234567.5, "1234567.5 > 1234567"),
    ],
)
def test_a_sample_is_compared_with_the_threshold_as_it_is_stored(
    tmp_path: Path, threshold: float, value: float, said: str
) -> None:
    """On the alert's page, in the card that says why, and in the alert's row on the status page."""
    with open_disk_store(tmp_path / "data", [hot(threshold)], Receipts(), lambda: WALL) as store:
        lsn = store.append(A, 1_000, value)
    with query_of(tmp_path / "data") as live:
        alert = tree(page_of(caught_up(live), f"/alerts/hot/{KEY}/{lsn}"))
        status = tree(page_of(live, "/"))
    [card] = alert.having("data-card", "why")
    assert [node.text() for node in card.having("class", "v")] == [said]
    [row] = status.by_id("open-alerts").having("data-sent")
    assert [node.text() for node in row.having("class", "value")] == [said]


class Shard:
    """A shard that is started again with another definition of `hot`, or without it."""

    def __init__(self, data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.data = data
        self._release = monkeypatch
        self._now = 0
        self._defined: set[str] = set()

    def runs(self, threshold: float | None, *values: float, semantics: int = 1) -> str | None:
        """The identity that runs now, `values` a sample each. `threshold` None: no check."""
        with self._release.context() as release:
            release.setattr(check_module, "EVALUATION_SEMANTICS", semantics)
            checks = [] if threshold is None else [hot(threshold)]
            identities = [check.identity for check in checks]
            if not self._defined.issuperset(identities):
                self._defined |= set(identities)
                define(self.data, *checks)
            with open_disk_store(self.data, checks, Receipts(), lambda: WALL) as store:
                for value in values:
                    self._now += 1_000
                    store.append(A, self._now, value)
        return identities[0] if identities else None

    def lists_undefined(self, threshold: float) -> None:
        """A config that lists `hot` and no definition of it, as every log written before
        definitions were facts has: by the log's own writer, which `ingest` stands above."""
        with DiskMedium(self.data, base_of) as medium:
            log = recovered(medium)
            append_fact(log, config_of(canonical(hot(threshold)), at=WALL))
            log.close()


@pytest.fixture
def shard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Shard:
    found = Shard(tmp_path / "data", monkeypatch)
    found.runs(0.9, 0.1)
    return found


@pytest.fixture
def live(shard: Shard) -> Iterator[LiveShard]:
    """One reader, open while the shard is started again and again."""
    with query_of(shard.data) as live:
        yield live


type Start = Callable[[Shard], object]

# What each start runs, and the rule the page shows after it.
STORIES: dict[str, list[tuple[Start, float | None]]] = {
    "an edit undone": [
        (lambda shard: shard.runs(0.8), 0.8),
        (lambda shard: shard.runs(0.9), 0.9),
    ],
    "back to the second of three": [
        (lambda shard: shard.runs(0.8), 0.8),
        (lambda shard: shard.runs(0.7), 0.7),
        (lambda shard: shard.runs(0.8), 0.8),
    ],
    "a release of another number, and back": [
        (lambda shard: shard.runs(0.9, semantics=2), None),
        (lambda shard: shard.runs(0.9), 0.9),
    ],
    "the one in force is not recorded": [
        (lambda shard: shard.lists_undefined(0.8), None),
    ],
    "back from one that is not recorded": [
        (lambda shard: shard.lists_undefined(0.8), None),
        (lambda shard: shard.runs(0.9), 0.9),
    ],
    "removed": [
        (lambda shard: shard.runs(0.8), 0.8),
        (lambda shard: shard.runs(None), 0.8),
    ],
    "removed after an edit was undone": [
        (lambda shard: shard.runs(0.8), 0.8),
        (lambda shard: shard.runs(0.9), 0.9),
        (lambda shard: shard.runs(None), 0.9),
    ],
    "removed while the one it ran is not recorded": [
        (lambda shard: shard.lists_undefined(0.8), None),
        (lambda shard: shard.runs(None), None),
    ],
    "removed, and there again as it first was": [
        (lambda shard: shard.runs(0.8), 0.8),
        (lambda shard: shard.runs(None), 0.8),
        (lambda shard: shard.runs(0.9), 0.9),
    ],
}


@pytest.mark.parametrize("story", STORIES)
def test_a_checks_page_shows_the_rule_in_force(shard: Shard, live: LiveShard, story: str) -> None:
    """After each start, by a reader that was there and by one that comes then."""
    assert _rule(live) == _said(0.9)
    for start, threshold in STORIES[story]:
        start(shard)
        expected = None if threshold is None else _said(threshold)
        with query_of(shard.data) as fresh:
            assert (_rule(live), _rule(fresh)) == (expected, expected)


def test_the_answer_and_explain_name_the_identity_in_force(
    shard: Shard, live: LiveShard, capsys: pytest.CaptureFixture[str]
) -> None:
    """The JSON holds every definition by its identity, and says beside them which is live."""
    first, second = hot(0.9).identity, hot(0.8).identity
    for threshold, identity in ((0.8, second), (0.9, first), (None, None)):
        shard.runs(threshold)
        caught_up(live)
        for answer in (
            answer_of(live, "/api/checks/hot"),
            json.loads(explained(capsys, shard.data, "hot", "--json")),
        ):
            assert answer["live_identity"] == identity
            assert {
                name: entry["definition"]["threshold"]
                for name, entry in answer["definitions"].items()
            } == {first: 0.9, second: 0.8}


def test_an_alert_is_told_by_the_rule_that_decided_it(
    shard: Shard, live: LiveShard, capsys: pytest.CaptureFixture[str]
) -> None:
    """One alert under 0.8, then the edit is undone and one opens under 0.9. Whatever is in
    force, the first is explained by 0.8, also once the check is gone."""
    second = shard.runs(0.8, 0.85, 0.2)
    first = shard.runs(0.9, 0.95)
    for _ in range(2):
        caught_up(live)
        newest, oldest = answer_of(live, "/api/checks/hot")["episodes"]
        for episode, identity, compared in (
            (oldest, second, "0.85 &gt; 0.8"),
            (newest, first, "0.95 &gt; 0.9"),
        ):
            assert episode["opened"]["identity"] == identity
            page = page_of(live, f"/alerts/hot/{KEY}/{episode['opened']['lsn']}")
            [why] = re.findall(r'<div class="card" data-card="why">.*?</div>', page)
            assert compared in why
            text = explained(
                capsys, shard.data, "hot", "--group", KEY, "--opened", str(episode["opened"]["lsn"])
            )
            under = [line for line in text.splitlines() if line.strip().startswith("under ")]
            assert under[0].strip().startswith(f"under {identity}: ")
            assert f'"threshold": {compared[-3:]}' in under[0]
        shard.runs(None)


def test_an_alert_open_across_an_edit_is_told_by_the_rule_that_opened_it(
    shard: Shard, live: LiveShard
) -> None:
    """It opens under 0.8 and is still over the line of 0.9, which the edit brings back."""
    opened_by, then = shard.runs(0.8, 0.95), shard.runs(0.9, 0.96)
    caught_up(live)
    episode = answer_of(live, "/api/checks/hot")["episodes"][-1]
    where = f"alerts/hot/{KEY}/{episode['opened']['lsn']}"
    assert episode["opened"]["identity"] == opened_by
    assert {opened_by, then} <= answer_of(live, f"/api/{where}")["definitions"].keys()
    [why] = re.findall(r'<div class="card" data-card="why">.*?</div>', page_of(live, f"/{where}"))
    assert "0.95 &gt; 0.8" in why
