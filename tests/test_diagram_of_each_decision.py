"""Each marble diagram of an alert is drawn by the definition that the alert opened under.

A definition closes the alerts it finds, so one judges an alert from its opening to its end, and
the next alert has the next one's rule: its diagrams tell that threshold, as the audit and
`explain` do. Drawn by the other rule, a diagram tells a threshold that nobody used, or closes at
another sample, or is withheld for a wait that the samples do hold.

A diagram shows up to two samples after its decision. It shows them by its own rule, so it ends
where the check changed: past that, it would tell a notification that the audit does not have.
"""

import sys
from collections.abc import Callable, Sequence
from functools import partial
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check, Debounce, Samples
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.marbles import diagrams
from tests.alert_diagrams import (
    KEY,
    Column,
    alerts_of,
    columns_in,
    drawn_in,
    withheld_in,
)
from tests.board_tools import tree
from tests.explain_store import TEMP, WALL, A, B, Receipts, shard_config, warm
from tests.readers import caught_up, open_explorer, query_of
from tests.stores import open_disk_store

type Run = tuple[Callable[[], Check], Sequence[float]]
"""A start of the store: its check, made for that start (a check holds state), and its samples."""
type Runs = list[tuple[list[Callable[[], Check]], list[float]]]
"""Starts of the store, each with all its checks."""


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


# The runs, then of the first alert the rule and the opening's columns, and of the second one the
# rule, and the columns of the opening and of the resolving. The first opens at the second sample and the definition closes it. The
# second opens at the first sample that is above the new threshold, and a sample closes it.
type Alerts = tuple[Run, Run, tuple[str, str], tuple[str, str, str]]
OPENS = "0.1 OK . | 0.95 FIRE ●"
TWO: dict[str, Alerts] = {
    "raised, closed below both": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.96, 0.1]),
        ("threshold 0.8", OPENS),
        ("threshold 0.9", "0.96 FIRE ● | 0.1 OK ○", "0.96 FIRE ● | 0.1 OK ○"),
    ),
    "raised, closed between the two": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.96, 0.85]),
        ("threshold 0.8", OPENS),
        ("threshold 0.9", "0.96 FIRE ● | 0.85 OK ○", "0.96 FIRE ● | 0.85 OK ○"),
    ),
    "raised, and one between the two first": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.9), [0.85, 0.96, 0.85]),
        ("threshold 0.8", OPENS),
        ("threshold 0.9", "0.85 OK . | 0.96 FIRE ● | 0.85 OK ○", "0.96 FIRE ● | 0.85 OK ○"),
    ),
    "lowered, on between the two, closed below both": (
        (partial(_hot, 0.9), [0.1, 0.95]),
        (partial(_hot, 0.8), [0.85, 0.7]),
        ("threshold 0.9", OPENS),
        ("threshold 0.8", "0.85 FIRE ● | 0.7 OK ○", "0.85 FIRE ● | 0.7 OK ○"),
    ),
    "a wait to resolve added": (
        (partial(_hot, 0.8), [0.1, 0.95]),
        (partial(_hot, 0.8, Samples(2)), [0.96, 0.1, 0.2]),
        ("threshold 0.8", OPENS),
        (
            "threshold 0.8, resolve_debounce 2",
            "0.96 FIRE ● | 0.1 RESOLV . | 0.2 OK ○",
            "0.96 FIRE ● | 0.1 RESOLV . | 0.2 OK ○",
        ),
    ),
    "a wait to resolve taken away": (
        (partial(_hot, 0.8, Samples(2)), [0.1, 0.95]),
        (partial(_hot, 0.8), [0.96, 0.1]),
        ("threshold 0.8, resolve_debounce 2", OPENS),
        ("threshold 0.8", "0.96 FIRE ● | 0.1 OK ○", "0.96 FIRE ● | 0.1 OK ○"),
    ),
}


@pytest.mark.parametrize("story", TWO)
def test_the_diagrams_of_an_alert_are_drawn_by_the_rule_that_opened_it(
    tmp_path: Path, story: str
) -> None:
    before, after, (old, opening), (new, opens, resolving) = TWO[story]
    _run(tmp_path / "data", *(([check], values) for check, values in (before, after)))
    (first, one), (second, two) = alerts_of(tmp_path / "data")
    assert (one["identity"], one["closed"]["cause"]) == (before[0]().identity, "defined check")
    assert (two["identity"], two["closed"]["cause"]) == (after[0]().identity, "sample")

    drawn = drawn_in(first, "open")
    assert drawn is not None
    assert (drawn[0], columns_in(first, "open")) == (old, opening)
    # No sample closed it.
    assert drawn_in(first, "resolve") is None

    for edge, title in (("open", "opening"), ("resolve", "resolving")):
        drawn = drawn_in(second, edge)
        assert drawn is not None
        assert drawn[0] == new
        for svg in second.having("data-edge", edge):
            [said] = [t for t in svg.tagged("title") if t.attrs.get("id", "").endswith("-title")]
            assert said.children == [f"{title}, sample by sample: {new.replace(', ', ' · ')}"]
    assert columns_in(second, "open") == opens
    assert columns_in(second, "resolve") == resolving
    assert withheld_in(first) == withheld_in(second) == []


def test_a_gap_is_shown_where_the_rule_of_the_diagram_has_one(tmp_path: Path) -> None:
    """The line of samples is broken at a gap longer than the check's `max_gap`."""
    _run(
        tmp_path / "data",
        ([partial(_hot, 0.8)], [0.1, 0.95]),
        ([partial(_hot, 0.8, max_gap=4_000)], [0.96, 0.1]),
        step=5_000,
    )
    (first, _), (second, _) = alerts_of(tmp_path / "data")
    for section, edge, rule, lines in (
        (first, "open", "threshold 0.8", 1),
        (second, "resolve", "threshold 0.8, max_gap 4000ms", 2),
    ):
        svgs = section.having("data-edge", edge)
        assert len(svgs) == 2
        for svg in svgs:
            assert svg.attrs["data-check"] == rule
            assert len(svg.having("class", "stream")) == lines


def test_a_rule_of_other_semantics_is_not_drawn(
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
    (first, _), (second, _) = alerts_of(data)
    assert drawn_in(second, "open") is drawn_in(second, "resolve") is None
    [why] = withheld_in(second)
    assert "the definition is of semantics 2, shown as stored and not interpreted" in why
    opening = drawn_in(first, "open")
    assert opening is not None
    assert opening[0] == "threshold 0.8"


@pytest.mark.parametrize("missing", ["first", "second", "both"])
def test_a_rule_that_is_not_recorded_is_not_replaced_by_another_one(
    tmp_path: Path, missing: str
) -> None:
    """The definition of an alert is not found, and the one of the next alert or of the one
    before may be. The reason is given once, for both diagrams."""
    data = tmp_path / "data"
    _run(data, ([LOW], [0.1, 0.95]), ([HIGH], [0.96, 0.1]))
    known = {"first": [HIGH()], "second": [LOW()], "both": []}[missing]
    with open_explorer(data, shard_config(*known)) as explorer:
        explorer.refresh()
        answers = [
            evidence(explorer.view, "hot", KEY, episode.opening.lsn, explorer.definition)
            for episode in explorer.view.episodes("hot")
        ]
    for found in answers:
        assert found is not None
        with query_of(data) as live:
            points = caught_up(live).chart(found)["points"]
        section = tree(diagrams(found, points, {}, (), whole=False, lsns=range(sys.maxsize)))
        rules = {check.identity: f"threshold {at}" for at, check in ((0.8, LOW()), (0.9, HIGH()))}
        if found["identity"] in {check.identity for check in known}:
            drawn = drawn_in(section, "open")
            assert drawn is not None
            assert drawn[0] == rules[found["identity"]]
            assert withheld_in(section) == []
        else:
            assert drawn_in(section, "open") is drawn_in(section, "resolve") is None
            [why] = withheld_in(section)
            assert "no threshold definition recorded" in why
            assert "sample" not in why


# --- past a change of the check -------------------------------------------------------


LOW, HIGH = partial(_hot, 0.8), partial(_hot, 0.9)
WAITS = partial(_hot, 0.8, Samples(2))
HIGH_WAITS = partial(_hot, 0.9, Samples(3))

# What ran, and the opening's diagram of the first alert.
OPENED: dict[str, tuple[Runs, str]] = {
    "lowered": (
        [([HIGH], [0.1, 0.95]), ([LOW], [0.85, 0.7])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    "a wait to resolve added": (
        [([LOW], [0.1, 0.95]), ([WAITS], [0.1, 0.2])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    # The change has wall time, and the opening is the last decision in data time before it.
    "a sample, then the change": (
        [([HIGH], [0.1, 0.95, 0.96]), ([LOW], [0.85, 0.7])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    "changed and changed back": (
        [([HIGH], [0.1, 0.95]), ([LOW], [0.85]), ([HIGH], [0.95, 0.1])],
        "0.1 OK . | 0.95 FIRE ●",
    ),
    # The audit has no notification at 0.5.
    "raised, and a sample below both": (
        [([LOW], [0.1, 0.85]), ([HIGH], [0.5, 0.1])],
        "0.1 OK . | 0.85 FIRE ●",
    ),
    # No false notification in these two, and still a state that the alert was not in: over, and
    # shown as firing or as about to resolve.
    "raised, on above the old threshold": (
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
    # A decision by a sample ends nothing.
    "closed by the next sample, then one more": (
        [([LOW], [0.1, 0.95, 0.1, 0.2])],
        "0.1 OK . | 0.95 FIRE ● | 0.1 OK ○ | 0.2 OK .",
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
    section, _ = alerts_of(tmp_path / "data")[0]
    assert columns_in(section, "open") == columns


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
    # The next alert opens at the first sample after the change.
    "lowered below the last sample": (
        [([HIGH], [0.1, 0.95, 0.85]), ([LOW], [0.84, 0.1])],
        "0.95 FIRE ● | 0.85 OK ○",
    ),
    # The definition closes the next alert, and 0.85 is above the old threshold alone.
    "raised under the next alert": (
        [([LOW], [0.1, 0.95, 0.1, 0.96]), ([HIGH], [0.85, 0.86])],
        "0.95 FIRE ● | 0.1 OK ○ | 0.96 FIRE ●",
    ),
    "a start with the same check": (
        [([LOW], [0.1, 0.95, 0.1]), ([LOW], [0.2, 0.3, 0.4])],
        "0.95 FIRE ● | 0.1 OK ○ | 0.2 OK . | 0.3 OK .",
    ),
}


@pytest.mark.parametrize("story", RESOLVED)
def test_the_resolvings_diagram_ends_where_the_check_changed(tmp_path: Path, story: str) -> None:
    runs, columns = RESOLVED[story]
    _run(tmp_path / "data", *runs)
    section, _ = alerts_of(tmp_path / "data")[0]
    assert columns_in(section, "resolve") == columns


def test_a_diagram_ends_at_the_alerts_own_closing_when_no_other_decision_is_given(
    tmp_path: Path,
) -> None:
    data = tmp_path / "data"
    _run(data, ([LOW], [0.1, 0.85]), ([HIGH], [0.86, 0.87]))
    [(_, found)] = alerts_of(data)
    points = [(1_000, 0.1), (2_000, 0.85), (3_000, 0.86), (4_000, 0.87)]
    with query_of(data) as live:
        answer = caught_up(live).alert("hot", KEY, found["opened"]["lsn"])
    assert answer is not None
    section = tree(diagrams(answer, points, {}, (), whole=False, lsns=range(sys.maxsize)))
    assert columns_in(section, "open") == "0.1 OK . | 0.85 FIRE ●"


def test_a_diagram_that_does_not_reach_its_decision_is_not_drawn(tmp_path: Path) -> None:
    """The audit has the opening, so these samples are not those that the check judged."""
    data = tmp_path / "data"
    _run(data, ([LOW], [0.1, 0.85]))
    [(_, found)] = alerts_of(data)
    with query_of(data) as live:
        answer = caught_up(live).alert("hot", KEY, found["opened"]["lsn"])
    assert answer is not None
    points = [(1_000, 0.1), (2_000, 0.7)]
    section = tree(diagrams(answer, points, {}, (), whole=False, lsns=range(sys.maxsize)))
    assert drawn_in(section, "open") is None
    assert len(withheld_in(section)) == 1


@pytest.mark.parametrize(
    ("edge", "debounce", "resolve", "samples", "columns"),
    [
        (
            "open",
            Samples(2),
            None,
            [(1, 0.1), (2, 0.95), (7, 0.96), (8, 0.97)],
            [
                ("0.1", ".", "OK", "."),
                ("0.95", "1", "PEND", "."),
                ("0.96", "1", "PEND", "."),
                ("0.97", ".", "FIRE", "●"),
            ],
        ),
        (
            "resolve",
            None,
            Samples(2),
            [(1, 0.1), (2, 0.95), (3, 0.1), (8, 0.2), (9, 0.3)],
            [
                ("0.95", ".", "FIRE", "●"),
                ("0.1", "1", "RESOLV", "."),
                ("0.2", "1", "RESOLV", "."),
                ("0.3", ".", "OK", "○"),
            ],
        ),
    ],
    ids=["to open", "to resolve"],
)
def test_a_gap_inside_a_wait_starts_the_count_again(
    tmp_path: Path,
    edge: str,
    debounce: Debounce | None,
    resolve: Debounce | None,
    samples: list[tuple[int, float]],
    columns: list[Column],
) -> None:
    check = Check("hot", TEMP, 0.9, debounce, resolve, max_gap=2_000, independent_by=["host"])
    with open_disk_store(tmp_path / "data", [check], Receipts(), lambda: WALL) as store:
        for at, value in samples:
            store.append(A, at * 1_000, value)
    [(section, _)] = alerts_of(tmp_path / "data")
    drawn = drawn_in(section, edge)
    assert drawn is not None
    assert drawn[1] == columns


def test_an_alerts_own_decision_is_drawn_where_another_alert_has_one_at_the_same_time(
    tmp_path: Path,
) -> None:
    """Core 0 opens an alert, a definition closes it, and core 1's sample of the same time opens
    the next one of the host."""
    data = tmp_path / "data"
    for check, samples in ((HIGH(), [(1, 0, 0.1), (2, 0, 0.95)]), (LOW(), [(2, 1, 0.85)])):
        with open_disk_store(data, [check], Receipts(), lambda: WALL) as store:
            for at, core, value in samples:
                store.append({**A, "core": str(core)}, at * 1_000, value)
    alerts = alerts_of(data)
    assert [answer["opened"]["at"] for _, answer in alerts] == [2_000, 2_000]
    for section, answer in alerts:
        svgs = section.having("data-edge", "open")
        assert len(svgs) == 2
        for svg in svgs:
            [column] = svg.having("data-t", "2000")
            assert column.attrs["data-lsn"] == str(answer["opened"]["lsn"])


def test_another_groups_decision_at_the_same_time_is_not_drawn(tmp_path: Path) -> None:
    """Host b fires at a sample's time of host a, and is over at the next one's."""
    with open_disk_store(tmp_path / "data", [LOW()], Receipts(), lambda: WALL) as store:
        for i, (a, b) in enumerate(
            [(0.1, 0.1), (0.95, 0.1), (0.96, 0.97), (0.1, 0.98), (0.2, 0.1)]
        ):
            store.append(A, (i + 1) * 1_000, a)
            store.append(B, (i + 1) * 1_000, b)
    [(section, _)] = [
        (section, answer)
        for section, answer in alerts_of(tmp_path / "data")
        if answer["group"] == {"host": "a"}
    ]
    assert columns_in(section, "open") == "0.1 OK . | 0.95 FIRE ● | 0.96 FIRE . | 0.1 OK ○"
    assert columns_in(section, "resolve") == "0.96 FIRE . | 0.1 OK ○ | 0.2 OK ."


@pytest.mark.parametrize(
    "runs",
    [
        *(pytest.param(runs, id=f"open: {story}") for story, (runs, _) in OPENED.items()),
        *(pytest.param(runs, id=f"resolve: {story}") for story, (runs, _) in RESOLVED.items()),
    ],
)
def test_every_notification_in_a_diagram_is_a_decision_of_the_audit(
    tmp_path: Path, runs: Runs
) -> None:
    _run(tmp_path / "data", *runs)
    alerts = alerts_of(tmp_path / "data")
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
