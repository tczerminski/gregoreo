"""Each marble diagram of an alert is drawn by the check that made its decision.

An alert goes on when its check is defined otherwise, so the version that opened it need not be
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

import pytest

from gregoreo.facts.domain.audit import CheckDefinedEntry
from gregoreo.facts.domain.checks import Check, Debounce, Samples
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.marbles import diagrams
from tests.alert_diagrams import (
    KEY,
    Column,
    alerts_of,
    assert_no_sample_opened_it,
    columns_in,
    drawn_in,
    withheld_in,
)
from tests.board_tools import Node, tree
from tests.definitions_kept import Kept
from tests.explain_store import TEMP, WALL, A, B, Receipts, warm
from tests.readers import GivenAudit, answer_of, caught_up, page_of, query_of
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
    assert drawn_in(section, "resolve") == (rule, columns)
    assert withheld_in(section) == []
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
    drawn = drawn_in(_section(tmp_path / "data"), "open")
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
    assert drawn_in(section, "resolve") is None
    [why] = withheld_in(section)
    assert "the definition is of semantics 2, shown as stored and not interpreted" in why
    opening = drawn_in(section, "open")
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
    [why] = withheld_in(section)
    assert "no threshold definition recorded" in why
    for edge, identity, rule in (
        ("open", opened, "threshold 0.8"),
        ("resolve", closed, "threshold 0.9"),
    ):
        drawn = drawn_in(section, edge)
        assert (None if drawn is None else drawn[0]) == (None if identity in lost else rule)


# --- past a change of the check -------------------------------------------------------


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
    section, _ = alerts_of(tmp_path / "data")[0]
    assert columns_in(section, "resolve") == columns


type Waits = tuple[Debounce | None, Debounce | None]
"""The debounce and the resolve_debounce of a check."""

# The waits, the samples under 0.9, and after the change to 0.8 the ones up to the closing; then
# the resolving's diagram. By 0.8 the samples there were have fired, and some then wait to
# resolve. Under 0.9 none did, so it is the change that opens the alert.
OPENED_BY_A_CHANGE: dict[str, tuple[Waits, list[float], list[float], str]] = {
    "firing": (
        (None, None),
        [0.1, 0.85, 0.86],
        [0.87, 0.1],
        "0.87 FIRE . | 0.1 OK ○",
    ),
    "resolving": (
        (None, Samples(2)),
        [0.1, 0.85, 0.1],
        [0.2],
        "0.85 FIRE . | 0.1 RESOLV ● | 0.2 OK ○",
    ),
    "resolving for two samples of three": (
        (None, Samples(3)),
        [0.1, 0.85, 0.1, 0.1],
        [0.2],
        "0.85 FIRE . | 0.1 RESOLV . | 0.1 RESOLV ● | 0.2 OK ○",
    ),
    "resolving for a second time": (
        (None, Samples(2)),
        [0.1, 0.85, 0.1, 0.85, 0.1],
        [0.2],
        "0.85 FIRE . | 0.1 RESOLV ● | 0.2 OK ○",
    ),
    "resolving for a second time, after a wait to fire": (
        (Samples(2), Samples(2)),
        [0.1, 0.85, 0.86, 0.1, 0.85, 0.1],
        [0.2],
        "0.85 FIRE . | 0.1 RESOLV ● | 0.2 OK ○",
    ),
}


def _opened_by_a_change(data: Path, waits: Waits, before: list[float], after: list[float]) -> Node:
    """The diagrams of the alert that the change from 0.9 to 0.8 opened."""

    def _new(threshold: float) -> Check:
        return Check("hot", TEMP, threshold, *waits, independent_by=["host"])

    _run(data, ([partial(_new, 0.9)], before), ([partial(_new, 0.8)], after))
    [(section, answer)] = alerts_of(data)
    opened = answer["opened"]
    assert (opened["cause"], opened["at"], opened["inputs"]) == (
        "defined check",
        len(before) * 1_000,
        [],
    )
    return section


@pytest.mark.parametrize("story", OPENED_BY_A_CHANGE)
def test_the_opening_of_an_alert_that_a_change_opened_is_not_drawn(
    tmp_path: Path, story: str
) -> None:
    """The diagram tells which samples made the check fire, and none did."""
    waits, before, _, _ = OPENED_BY_A_CHANGE[story]
    section = _opened_by_a_change(tmp_path / "data", waits, before, [])
    assert_no_sample_opened_it(section)
    assert len(withheld_in(section)) == 1
    assert drawn_in(section, "resolve") is None


@pytest.mark.parametrize("story", OPENED_BY_A_CHANGE)
def test_the_closing_of_an_alert_that_a_change_opened_is_drawn(tmp_path: Path, story: str) -> None:
    """A sample closed it. The diagram starts at the last one above the line, where the version
    that closed the alert was firing whatever came before."""
    waits, before, after, resolving = OPENED_BY_A_CHANGE[story]
    section = _opened_by_a_change(tmp_path / "data", waits, before, after)
    assert_no_sample_opened_it(section)
    assert len(withheld_in(section)) == 1
    assert columns_in(section, "resolve") == resolving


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
    """0.85 closed an alert under 0.9, and is the last sample when 0.8 opens the next one."""
    _run(tmp_path / "data", *RESOLVED["lowered below the last sample"][0])
    (first, one), (second, two) = alerts_of(tmp_path / "data")
    assert one["closed"]["at"] == two["opened"]["at"] == 3_000
    assert_no_sample_opened_it(second)
    svgs = first.having("data-edge", "resolve")
    assert len(svgs) == 2
    for svg in svgs:
        [column] = svg.having("data-t", "3000")
        assert column.attrs["data-lsn"] == str(one["closed"]["lsn"])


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
