"""The Problems projection: the open problems, opened and closed by facts only.

docs/adr/0038. A problem opens on a CheckQuarantined or a DeliveryFailed, and
closes on a DeliveryRestored or on a CheckRemoved of the quarantined
identity, or a CheckDefined of another version of its name. Nothing else moves it.
"""

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    ErrorValue,
    Labels,
    QuarantineCause,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.problems import Problem, Problems
from tests.audit_entries import delivery, rule
from tests.check_facts import CPU_80, CPU_80_IDENTITY, CPU_90_IDENTITY, UP
from tests.definitions_in_force import defined

BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
DOWN = ErrorValue("RuntimeError", "receiver is down")
CAUSE = QuarantineCause(Labels.of({"__name__": "cpu"}), 7, 0.42, 10)


def _quarantined(
    identity: str = "hot@abc",
    cause: QuarantineCause | None = CAUSE,
    failed_lsn: int = 10,
    error: ErrorValue = BOOM,
) -> CheckQuarantined:
    return CheckQuarantined(identity, failed_lsn, cause, error, 1_000)


def _failed() -> DeliveryFailed:
    return DeliveryFailed("hot", "abc", Labels.of({}), 9, DOWN, 2_000)


def _feed(problems: Problems, *entries: tuple[int, DomainEvent]) -> Problems:
    for lsn, event in entries:
        problems.apply(Recorded(lsn, event))
    return problems


def test_a_quarantine_opens_a_problem_named_by_its_fact() -> None:
    problems = _feed(Problems(), (11, _quarantined()))
    assert problems.open() == (Problem(11, "check_quarantined", "hot@abc", 11, 1_000, BOOM, CAUSE),)


def test_delivery_failed_opens_a_problem_about_deliver() -> None:
    problems = _feed(Problems(), (12, _failed()))
    assert problems.open() == (Problem(12, "delivery_failed", "deliver", 12, 2_000, DOWN, None),)
    assert problems.delivery_failed()


def test_delivery_restored_closes_the_delivery_problem_only() -> None:
    problems = _feed(Problems(), (11, _quarantined()), (12, _failed()), (13, DeliveryRestored(3)))
    assert [p.kind for p in problems.open()] == ["check_quarantined"]
    assert not problems.delivery_failed()


def test_open_problems_are_sorted_by_since() -> None:
    problems = _feed(
        Problems(),
        (12, _failed()),
        (11, _quarantined("b@1")),  # an LSN below the first: order by LSN, not arrival
        (14, _quarantined("a@1", None)),
    )
    assert [(p.since_lsn, p.subject) for p in problems.open()] == [
        (11, "b@1"),
        (12, "deliver"),
        (14, "a@1"),
    ]


@pytest.mark.parametrize(
    ("ends", "left"),
    [
        (CheckRemoved("cpu_high", CPU_90_IDENTITY.split("@")[1], 5), ["other@1", "deliver"]),
        (CheckDefined.of(CPU_80, 5), ["other@1", "deliver"]),
        # Another version of the name is what is removed, and another name is defined.
        (
            CheckRemoved("cpu_high", CPU_80_IDENTITY.split("@")[1], 5),
            [CPU_90_IDENTITY, "other@1", "deliver"],
        ),
        (CheckDefined.of(UP, 5), [CPU_90_IDENTITY, "other@1", "deliver"]),
    ],
    ids=["its removal", "another version", "the removal of another version", "another name"],
)
def test_the_end_of_the_identity_closes_its_quarantine(
    ends: CheckRemoved | CheckDefined, left: list[str]
) -> None:
    problems = _feed(
        Problems(),
        (11, _quarantined(CPU_90_IDENTITY)),
        (12, _quarantined("other@1")),
        (13, _failed()),
        (14, ends),
    )
    # The delivery problem is not about a check: neither fact closes it.
    assert [p.subject for p in problems.open()] == left


def test_a_name_with_an_at_ends_only_its_own_quarantine() -> None:
    # "a@b" is a name too, so "a@b@1" is no version of "a".
    problems = _feed(Problems(), (11, _quarantined("a@b@1")), (12, _quarantined("a@1")))
    _feed(problems, (13, defined(rule("a"), 5)))
    assert [p.subject for p in problems.open()] == ["a@b@1"]
    _feed(problems, (15, CheckRemoved("a@b", "1", 5)))
    assert problems.open() == ()


def test_a_second_fact_for_an_open_problem_keeps_the_first() -> None:
    # The store never writes one (a quarantined check is out of dispatch, a
    # failing delivery writes no second DeliveryFailed); the first says since when.
    problems = _feed(
        Problems(),
        (11, _quarantined()),
        (12, _failed()),
        (13, _quarantined()),
        (14, _failed()),
    )
    assert [p.id for p in problems.open()] == [11, 12]


def test_restored_with_nothing_open_changes_nothing() -> None:
    problems = _feed(Problems(), (11, DeliveryRestored(3)))
    assert problems.open() == ()


def test_other_events_change_nothing() -> None:
    series = SeriesId(0)
    problems = _feed(
        Problems(),
        (1, SeriesDefined(series, Labels.of({"__name__": "cpu"}))),
        (2, SampleAppended(series, Sample(1, 1.0))),
        (3, Delivered((delivery(2),))),
        (4, RetentionForced(0, 1, "max_disk_bytes", 5)),
    )
    assert problems.open() == ()


def test_state_and_restore_round_trip() -> None:
    problems = _feed(Problems(), (12, _failed()), (11, _quarantined()))
    # Its state is the opening facts, as recorded, in LSN order: what a
    # snapshot holds, and what recovery's pre-pass reads a quarantine's
    # failed LSN from (a Problem does not carry it).
    assert problems.state() == (Recorded(11, _quarantined()), Recorded(12, _failed()))
    restored = Problems()
    restored.restore(problems.state())
    assert restored.open() == problems.open()
    assert restored.delivery_failed()
    assert restored.failed_lsn("hot@abc") == 10
    assert restored.failed_lsn("other@1") is None
    # Replacing, not merging: what a restored projection held before is gone.
    restored.restore(())
    assert restored.open() == ()
    assert restored.failed_lsn("hot@abc") is None


def test_failed_lsn_is_the_open_quarantine_s() -> None:
    problems = _feed(Problems(), (11, _quarantined("a@1")), (12, _failed()))
    assert problems.failed_lsn("a@1") == 10
    assert problems.failed_lsn("deliver") is None  # the delivery problem is not a quarantine
    _feed(problems, (13, CheckRemoved("a", "1", 5)))
    assert problems.failed_lsn("a@1") is None


EARLY = QuarantineCause(Labels.of({"__name__": "cpu"}), 3, 0.1, 6)
OOM = ErrorValue("MemoryError", "out of memory")


def test_a_second_quarantine_failing_earlier_is_what_the_check_stops_at() -> None:
    # Replay quarantined the check at L' = 6, before its fact's L = 10, and
    # recovery wrote a fact for L'. The problem is the one opened (id and
    # since don't move); its failed LSN, error and cause are L''s, what now
    # stops the check.
    problems = _feed(
        Problems(),
        (11, _quarantined()),
        (20, _quarantined(cause=EARLY, failed_lsn=6, error=OOM)),
    )
    assert problems.open() == (Problem(11, "check_quarantined", "hot@abc", 11, 1_000, OOM, EARLY),)
    assert problems.failed_lsn("hot@abc") == 6
    # Both in the state: the first for since, the second for where it stops,
    # or a restart after retention deleted record 20 would obey 10 again.
    assert [entry.lsn for entry in problems.state()] == [11, 20]
    restored = Problems()
    restored.restore(problems.state())
    assert restored.open() == problems.open()
    assert restored.state() == problems.state()
    # Earlier still replaces it; later is not in force and changes nothing.
    _feed(
        problems,
        (30, _quarantined(cause=None, failed_lsn=8)),
        (31, _quarantined(cause=None, failed_lsn=2)),
    )
    assert problems.failed_lsn("hot@abc") == 2
    assert [entry.lsn for entry in problems.state()] == [11, 31]
    # The removal of the check ends both.
    _feed(problems, (40, CheckRemoved("hot", "abc", 5)))
    assert problems.state() == ()
    assert problems.failed_lsn("hot@abc") is None
