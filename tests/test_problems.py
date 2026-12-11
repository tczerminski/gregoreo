"""The Problems projection: the open problems, opened and closed by facts only.

docs/superpowers/specs/2026-12-11-problems-as-facts-design.md, "Where the
open problems live". A problem opens on a CheckQuarantined or a
DeliveryFailing, and closes on a DeliveryRestored or on a ConfigApplied that
no longer lists the quarantined identity. Nothing else moves it.
"""

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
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
from gregoreo.domain.problems import Problem, Problems

BOOM = ErrorValue("ZeroDivisionError", "float division by zero")
DOWN = ErrorValue("RuntimeError", "notifier is down")
CAUSE = QuarantineCause(Labels.of({"__name__": "cpu"}), 7, 0.42, 10)


def _quarantined(identity: str = "hot@abc", cause: QuarantineCause | None = CAUSE):
    return CheckQuarantined(identity, 10, cause, BOOM, 1_000)


def _failing() -> DeliveryFailing:
    return DeliveryFailing("hot", "abc", Labels.of({}), 9, DOWN, 2_000)


def _feed(problems: Problems, *entries: tuple[int, object]) -> Problems:
    for lsn, event in entries:
        problems.apply(Recorded(lsn, event))
    return problems


def test_a_quarantine_opens_a_problem_named_by_its_fact():
    problems = _feed(Problems(), (11, _quarantined()))
    assert problems.open() == (Problem(11, "check_quarantined", "hot@abc", 11, 1_000, BOOM, CAUSE),)


def test_delivery_failing_opens_a_problem_about_the_notifier():
    problems = _feed(Problems(), (12, _failing()))
    assert problems.open() == (Problem(12, "delivery_failing", "notifier", 12, 2_000, DOWN, None),)
    assert problems.delivery_failing()


def test_delivery_restored_closes_the_delivery_problem_only():
    problems = _feed(Problems(), (11, _quarantined()), (12, _failing()), (13, DeliveryRestored(3)))
    assert [p.kind for p in problems.open()] == ["check_quarantined"]
    assert not problems.delivery_failing()


def test_open_problems_are_sorted_by_since():
    problems = _feed(
        Problems(),
        (12, _failing()),
        (11, _quarantined("b@1")),  # an LSN below the first: order by LSN, not arrival
        (14, _quarantined("a@1", None)),
    )
    assert [(p.since_lsn, p.subject) for p in problems.open()] == [
        (11, "b@1"),
        (12, "notifier"),
        (14, "a@1"),
    ]


def test_a_config_without_the_identity_closes_its_quarantine():
    problems = _feed(
        Problems(),
        (11, _quarantined("gone@1")),
        (12, _quarantined("kept@1")),
        (13, _failing()),
        (14, ConfigApplied("", ("kept@1", "new@1"), 5)),
    )
    # The delivery problem is not about a check: a config leaves it open.
    assert [p.subject for p in problems.open()] == ["kept@1", "notifier"]


def test_a_second_fact_for_an_open_problem_keeps_the_first():
    # The store never writes one (a quarantined check is out of dispatch, a
    # failing delivery writes no second Failing); the first says since when.
    problems = _feed(
        Problems(),
        (11, _quarantined()),
        (12, _failing()),
        (13, _quarantined()),
        (14, _failing()),
    )
    assert [p.id for p in problems.open()] == [11, 12]


def test_restored_with_nothing_open_changes_nothing():
    problems = _feed(Problems(), (11, DeliveryRestored(3)))
    assert problems.open() == ()


def test_other_events_change_nothing():
    series = SeriesId(0)
    problems = _feed(
        Problems(),
        (1, SeriesDefined(series, Labels.of({"__name__": "cpu"}))),
        (2, SampleAppended(series, Sample(1, 1.0))),
        (3, Delivered(2, ())),
        (4, RetentionForced(0, 1, "max_disk_bytes", 5)),
    )
    assert problems.open() == ()


def test_state_and_restore_round_trip():
    problems = _feed(Problems(), (12, _failing()), (11, _quarantined()))
    # Its state is the opening facts, as recorded, in LSN order: what a
    # snapshot holds, and what recovery's pre-pass reads a quarantine's
    # failed LSN from (a Problem does not carry it).
    assert problems.state() == (Recorded(11, _quarantined()), Recorded(12, _failing()))
    restored = Problems()
    restored.restore(problems.state())
    assert restored.open() == problems.open()
    assert restored.delivery_failing()
    assert restored.quarantined("hot@abc") and not restored.quarantined("other@1")
    # Replacing, not merging: what a restored projection held before is gone.
    restored.restore(())
    assert restored.open() == ()


def test_quarantined_says_whether_an_identity_has_an_open_quarantine():
    problems = _feed(Problems(), (11, _quarantined("a@1")), (12, _failing()))
    assert problems.quarantined("a@1")
    assert not problems.quarantined("notifier")  # the delivery problem is not a quarantine
    _feed(problems, (13, ConfigApplied("", (), 5)))
    assert not problems.quarantined("a@1")
