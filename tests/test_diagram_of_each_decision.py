"""Each marble diagram of an alert is drawn by the check that made its decision.

An alert goes on when a config changes its check, so the version that opened it need not be
the one that closed it. The opening's diagram tells the first one's rule and the resolving's
the second one's, as the audit and `explain` do. Drawn by the other rule, a diagram tells a
threshold that nobody used, or closes at another sample, or is withheld for a wait that the
samples do hold.

A diagram shows up to two samples after its decision. It shows them by its own rule, so it ends
where the check changed: past that, it would tell a notification that the audit does not have.
"""

from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.domain.audit import CheckDefinedEntry
from gregoreo.facts.domain.checks import Check, Debounce, Samples
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.marbles import diagrams
from gregoreo.query.domain.episodes import group_key
from tests.board_tools import Node, tree
from tests.definitions_kept import Kept
from tests.explain_store import GROUP_A, TEMP, WALL, A, Receipts, warm
from tests.readers import GivenAudit, answer_of, caught_up, page_of, query_of
from tests.stores import open_disk_store

KEY = group_key(GROUP_A)

type Run = tuple[Callable[[], Check], Sequence[float]]
"""A start of the store: its check, made for that start (a check holds state), and its samples."""
type Runs = list[tuple[list[Callable[[], Check]], list[float]]]
"""Starts of the store, each with all its checks."""
type Column = tuple[str, str, str, str]
"""A sample's value, count, phase and notification."""


def _hot(threshold: float, resolve: Debounce | None = None, max_gap: int | None = None) -> Check:
    return Check("hot", TEMP, threshold, None, resolve, max_gap=max_gap, independent_by=["host"])


def _run(
    data: Path, *runs: tuple[Sequence[Callable[[], Check]], Sequence[float]], step: int = 1_000
) -> None:
    now = 0
    for checks, values in runs:
        with open_disk_store(data, [new() for new in checks], Receipts(), lambda: WALL) as store:
            for value in values:
                now += step
                store.append(A, now, value)


def _written(data: Path, *runs: Run, step: int = 1_000) -> tuple[str, str]:
    """A start of the store per run, its samples `step` ms apart. The identity that opened the
    one alert and the one that closed it, as the audit has them."""
    _run(data, *(([check], values) for check, values in runs), step=step)
    with query_of(data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
    assert episode["closed"]["cause"] == "sample"
    return episode["opened"]["identity"], episode["closed"]["identity"]


def _section(data: Path) -> Node:
    """The diagrams on the alert's page."""
    with query_of(data) as live:
        [episode] = answer_of(caught_up(live), "/api/checks/hot")["episodes"]
        page = page_of(live, f"/alerts/hot/{KEY}/{episode['opened']['lsn']}")
    return tree(page).by_id("marbles")


def _drawn(section: Node, edge: str) -> tuple[str, list[Column]] | None:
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


def _withheld(section: Node) -> list[str]:
    return [empty.text() for empty in section.having("data-empty")]


# The runs, then the rule and the columns of the resolving's diagram. Each opens at its second
# sample, in the first run, and closes at the sample that notifies.
CLOSED: dict[str, tuple[Run, Run, str, list[Column]]] = {
    "raised, closed below both": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.96, 0.1]),
        "threshold 0.9",
        [("0.96", ".", "FIRE", "."), ("0.1", ".", "OK", "○")],
    ),
    "raised, closed between the two": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.96, 0.85]),
        "threshold 0.9",
        [("0.96", ".", "FIRE", "."), ("0.85", ".", "OK", "○")],
    ),
    "raised, closed between the two by the first sample": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.85]),
        "threshold 0.9",
        [("0.95", ".", "FIRE", "●"), ("0.85", ".", "OK", "○")],
    ),
    "lowered, on between the two, closed below both": (
        (partial(_hot, 0.9), [0.1, 0.95]),
        (partial(_hot, 0.8), [0.85, 0.7]),
        "threshold 0.8",
        [("0.85", ".", "FIRE", "."), ("0.7", ".", "OK", "○")],
    ),
    "a wait to resolve added": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.8, Samples(2)), [0.96, 0.1, 0.2]),
        "threshold 0.8, resolve_debounce 2",
        [("0.96", ".", "FIRE", "."), ("0.1", "1", "RESOLV", "."), ("0.2", ".", "OK", "○")],
    ),
    # The version a config brings folds the samples there were by its own rule.
    "a wait to resolve that began before the edit": (
        (partial(_hot, 0.8), [0.1, 0.95, 0.85]),
        (partial(_hot, 0.9, Samples(2)), [0.86]),
        "threshold 0.9, resolve_debounce 2",
        [("0.95", ".", "FIRE", "●"), ("0.85", "1", "RESOLV", "."), ("0.86", ".", "OK", "○")],
    ),
    "a wait to resolve taken away": (
        (partial(_hot, 0.8, Samples(2)), [0.1, 0.95]),
        (partial(_hot, 0.8), [0.96, 0.1]),
        "threshold 0.8",
        [("0.96", ".", "FIRE", "."), ("0.1", ".", "OK", "○")],
    ),
}


@pytest.mark.parametrize("story", CLOSED)
def test_the_resolving_is_drawn_by_the_rule_that_closed_the_alert(
    tmp_path: Path, story: str
) -> None:
    first, second, rule, columns = CLOSED[story]
    assert _written(tmp_path / "data", first, second) == (
        first[0]().identity,
        second[0]().identity,
    )
    section = _section(tmp_path / "data")
    assert _drawn(section, "resolve") == (rule, columns)
    assert _withheld(section) == []
    for svg in section.having("data-edge", "resolve"):
        [title] = [t for t in svg.tagged("title") if t.attrs.get("id", "").endswith("-title")]
        assert title.children == [f"resolving, sample by sample: {rule.replace(', ', ' · ')}"]


@pytest.mark.parametrize(
    ("story", "rule"),
    [
        ("raised, closed below both", "threshold 0.8"),
        ("raised, closed between the two", "threshold 0.8"),
        ("lowered, on between the two, closed below both", "threshold 0.9"),
        ("a wait to resolve added", "threshold 0.8"),
        ("a wait to resolve taken away", "threshold 0.8, resolve_debounce 2"),
    ],
)
def test_the_opening_is_drawn_by_the_rule_that_opened_the_alert(
    tmp_path: Path, story: str, rule: str
) -> None:
    _written(tmp_path / "data", *CLOSED[story][:2])
    drawn = _drawn(_section(tmp_path / "data"), "open")
    assert drawn is not None
    assert drawn[0] == rule
    assert drawn[1][:2] == [("0.1", ".", "OK", "."), ("0.95", ".", "FIRE", "●")]


def test_a_gap_is_shown_where_the_rule_of_the_diagram_has_one(tmp_path: Path) -> None:
    """The line of samples is broken at a gap longer than the check's `max_gap`."""
    _written(
        tmp_path / "data",
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.8, max_gap=4_000), [0.96, 0.1]),
        step=5_000,
    )
    section = _section(tmp_path / "data")
    for edge, rule, lines in (
        ("open", "threshold 0.8", 1),
        ("resolve", "threshold 0.8, max_gap 4000ms", 2),
    ):
        for svg in section.having("data-edge", edge):
            assert svg.attrs["data-check"] == rule
            assert len(svg.having("class", "stream")) == lines


def test_a_closing_rule_of_other_semantics_is_not_drawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = tmp_path / "data"
    with monkeypatch.context() as release:
        with open_disk_store(data, [_hot(0.8)], Receipts(), lambda: WALL) as store:
            store.append(A, 1_000, 0.1)
            store.append(A, 2_000, 0.95)
        release.setattr(check_module, "EVALUATION_SEMANTICS", 2)
        with open_disk_store(data, [_hot(0.9)], Receipts(), lambda: WALL) as store:
            for at, value in enumerate((0.96, 0.1), 3):
                store.append(A, at * 1_000, value)
    section = _section(data)
    assert _drawn(section, "resolve") is None
    [why] = _withheld(section)
    assert "the definition is of semantics 2, shown as stored and not interpreted" in why
    opening = _drawn(section, "open")
    assert opening is not None
    assert opening[0] == "threshold 0.8"


@pytest.mark.parametrize("missing", ["resolve", "open", "both"])
def test_a_rule_that_is_not_recorded_is_not_replaced_by_the_other(
    tmp_path: Path, missing: str
) -> None:
    """The audit a store wrote, less a definition, as in a shard older than definitions. The
    other decision's diagram is drawn all the same, and the reason is given once."""
    data = tmp_path / "data"
    opened, closed = _written(data, *CLOSED["raised, closed below both"][:2])
    lost = {"resolve": {closed}, "open": {opened}, "both": {opened, closed}}[missing]
    with DiskMedium(data, base_of) as medium:
        entries = Kept.of(medium).audit
    kept = [
        entry
        for entry in entries
        if not (isinstance(entry, CheckDefinedEntry) and entry.defined.identity in lost)
    ]
    assert len(kept) == len(entries) - len(lost)
    explorer = Explorer(GivenAudit(*kept))
    explorer.refresh()
    [episode] = explorer.view.episodes("hot")
    found = evidence(explorer.view, "hot", KEY, episode.opening.lsn, explorer.definition)
    assert found is not None
    with query_of(data) as live:
        points = caught_up(live).chart(found)["points"]
    section = tree(diagrams(found, points, {}, ()))
    [why] = _withheld(section)
    assert "no threshold definition recorded" in why
    for edge, identity, rule in (
        ("open", opened, "threshold 0.8"),
        ("resolve", closed, "threshold 0.9"),
    ):
        drawn = _drawn(section, edge)
        assert (None if drawn is None else drawn[0]) == (None if identity in lost else rule)


# --- past a change of the check -------------------------------------------------------


def _alerts(data: Path) -> list[tuple[Node, dict[str, Any]]]:
    """Each alert of `hot`, oldest first: its diagrams and its answer."""
    with query_of(data) as live:
        found = []
        for episode in reversed(answer_of(caught_up(live), "/api/checks/hot")["episodes"]):
            where = f"alerts/hot/{KEY}/{episode['opened']['lsn']}"
            section = tree(page_of(live, f"/{where}")).by_id("marbles")
            found.append((section, answer_of(live, f"/api/{where}")))
        return found


def _columns(section: Node, edge: str) -> str:
    """One diagram's columns in a line: a sample's value, its phase and its notification."""
    drawn = _drawn(section, edge)
    assert drawn is not None
    return " | ".join(f"{value} {phase} {notify}" for value, _, phase, notify in drawn[1])


LOW, HIGH = partial(_hot, 0.8), partial(_hot, 0.9)
WAITS = partial(_hot, 0.8, Samples(2))
HIGH_WAITS = partial(_hot, 0.9, Samples(3))

# What ran, and the opening's diagram of the first alert.
OPENED: dict[str, tuple[Runs, str]] = {
    "lowered, the alert goes on": (
        [([HIGH], [0.1, 0.95]), ([LOW], [0.85, 0.7])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    "a wait to resolve added": (
        [([LOW], [0.1, 0.95]), ([WAITS], [0.1, 0.2])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    "a sample, then the change": (
        [([HIGH], [0.1, 0.95, 0.96]), ([LOW], [0.85, 0.7])],
        "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE .",
    ),
    "two samples, then the change": (
        [([HIGH], [0.1, 0.95, 0.96, 0.97]), ([LOW], [0.85, 0.7])],
        "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE . | 0.97 FIRE .",
    ),
    "changed and changed back": (
        [([HIGH], [0.1, 0.95]), ([LOW], [0.85]), ([HIGH], [0.95, 0.1])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    # The audit has the removal and no notification.
    "raised, the change closes the alert": (
        [([LOW], [0.1, 0.85]), ([HIGH], [0.5, 0.1])],
        "0.1 OK . | 0.85 FIRE ●",
    ),
    # No false notification in these two, and still a state that the alert was not in: over,
    # and shown as firing; firing under 0.8, and shown as about to resolve.
    "raised, the change closes the alert, on above the old threshold": (
        [([LOW], [0.1, 0.85]), ([HIGH], [0.86, 0.87])],
        "0.1 OK . | 0.85 FIRE ●",
    ),
    "a wait to resolve that a lower threshold does not begin, and back": (
        [([HIGH_WAITS], [0.1, 0.95]), ([LOW], [0.85]), ([HIGH_WAITS], [0.86, 0.95])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    "closed, then raised": (
        [([LOW], [0.1, 0.95, 0.1]), ([HIGH], [0.85, 0.86])],
        "0.1 OK . | 0.95 FIRE ● | 0.1 OK ○",
    ),
    # No change of this check: as it is without a config between the samples.
    "no start between": (
        [([LOW], [0.1, 0.95, 0.96, 0.1])],
        "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE . | 0.1 OK ○",
    ),
    "a start with the same check": (
        [([LOW], [0.1, 0.95]), ([LOW], [0.96, 0.1])],
        "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE . | 0.1 OK ○",
    ),
    "a config that adds another check": (
        [([LOW], [0.1, 0.95]), ([LOW, warm], [0.96, 0.1])],
        "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE . | 0.1 OK ○",
    ),
}


@pytest.mark.parametrize("story", OPENED)
def test_the_openings_diagram_ends_where_the_check_changed(tmp_path: Path, story: str) -> None:
    runs, columns = OPENED[story]
    _run(tmp_path / "data", *runs)
    section, _ = _alerts(tmp_path / "data")[0]
    assert _columns(section, "open") == columns


# The same of the resolving's, for a change after the alert closed.
RESOLVED: dict[str, tuple[Runs, str]] = {
    # Nothing fires at 0.85 under 0.9.
    "raised": (
        [([LOW], [0.1, 0.95, 0.1]), ([HIGH], [0.85, 0.86])],
        "0.95 FIRE ● | 0.1 OK ○",
    ),
    # A new alert opens at 0.85.
    "lowered": (
        [([HIGH], [0.1, 0.95, 0.1]), ([LOW], [0.85, 0.86])],
        "0.95 FIRE ● | 0.1 OK ○",
    ),
    # The change opens a new alert by itself, before the next sample.
    "lowered below the last sample": (
        [([HIGH], [0.1, 0.95, 0.85]), ([LOW], [0.84, 0.1])],
        "0.95 FIRE ● | 0.85 OK ○",
    ),
    "a start with the same check": (
        [([LOW], [0.1, 0.95, 0.1]), ([LOW], [0.2, 0.3, 0.4])],
        "0.95 FIRE ● | 0.1 OK ○ | 0.2 OK . | 0.3 OK .",
    ),
    # Before its edge the closing rule is right about samples older than itself: the version a
    # config brings folds them, and no notification is told there but the opening's own.
    "a wait begun before the change": (
        [([LOW], [0.1, 0.95, 0.85]), ([partial(_hot, 0.9, Samples(2))], [0.86])],
        "0.95 FIRE ● | 0.85 RESOLV . | 0.86 OK ○",
    ),
}


@pytest.mark.parametrize("story", RESOLVED)
def test_the_resolvings_diagram_ends_where_the_check_changed(tmp_path: Path, story: str) -> None:
    runs, columns = RESOLVED[story]
    _run(tmp_path / "data", *runs)
    section, _ = _alerts(tmp_path / "data")[0]
    assert _columns(section, "resolve") == columns


# An alert that no sample opened: lowered to 0.8, the check is already above it.
OPENED_BY_THE_CHANGE: Runs = [([HIGH], [0.1, 0.85, 0.86]), ([LOW], [0.87, 0.1])]


@pytest.mark.parametrize(
    "runs",
    [
        *(pytest.param(runs, id=f"open: {story}") for story, (runs, _) in OPENED.items()),
        *(pytest.param(runs, id=f"resolve: {story}") for story, (runs, _) in RESOLVED.items()),
        pytest.param(OPENED_BY_THE_CHANGE, id="opened by the change"),
    ],
)
def test_every_notification_in_a_diagram_is_a_decision_of_the_audit(
    tmp_path: Path, runs: Runs
) -> None:
    _run(tmp_path / "data", *runs)
    alerts = _alerts(tmp_path / "data")
    decided = {
        (str(row["lsn"]), {"firing": "●", "ok": "○"}[row["to"]])
        for _, answer in alerts
        for row in answer["facts"]
        if row["kind"] == "transition"
    }
    for section, _ in alerts:
        told = [
            (column.attrs.get("data-lsn"), column.attrs["data-notify"])
            for column in section.having("data-value")
            if column.attrs["data-notify"] != "."
        ]
        assert told
        assert {*told} <= decided
