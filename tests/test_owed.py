"""What is owed: `Owed`, the notifications decided and neither delivered nor superseded.

One pure machine for every process that has to know it. A notification is known by its
name (`NotificationName`): the check, its version, the group and the LSN of the fact that
decided it. Here the machine is asked by hand, with the expected values written out: what
is owed after each fact, what a closing and a quarantine supersede, what is refused and
that a refusal changes nothing, and what a reader of the audit makes of each kind of entry
(`audited`). Random histories against a model are tests/test_owed_machine.py's; that a real
store owes the same is tests/test_owed_of_a_quarantine.py's.

Every question goes through the public API: the pairs `Owed` yields, its length, its
summary, and what it does next.
"""

import dataclasses
import re
from collections.abc import Callable
from itertools import permutations
from pathlib import Path
from time import process_time
from typing import Any, get_args, override

import pytest

from gregoreo.facts.domain import Labels, SeriesId
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Alert, AlertTransition, Cause, CheckClosing
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.owed import NotOwed, Owed, audited
from tests.audit_entries import (
    defined,
    delivered,
    delivery,
    firing,
    fold,
    phase,
    quarantined,
    removed,
    resolved,
    running,
    version_of,
)
from tests.check_facts import CPU_90
from tests.page_tools import EVERY_KIND
from tests.traced_memory import traced_peak

OWED_DOC = Path(__file__).resolve().parent.parent / "gregoreo/facts/docs/owed.md"
A = Labels.of({"host": "a"})
B = Labels.of({"host": "b"})
EMPTY = Labels(())  # the one group of a check with no `independent_by`: a real group


def cpu(lsn: int, group: Labels | None = A, version: str = "a1") -> NotificationName:
    return NotificationName("cpu", version, group, lsn)


def closing(lsn: int, check: str = "cpu", version: str = "a1") -> NotificationName:
    return NotificationName(check, version, None, lsn)


def owing(*names: NotificationName) -> Owed[str]:
    """An `Owed` that was told of `names`, in this order; each notification is its name's text."""
    owed = Owed[str]()
    for name in names:
        owed.decided(name, str(name))
    return owed


def names(owed: Owed[str]) -> list[NotificationName]:
    return [name for name, _ in owed]


# --- the name of a notification ---------------------------------------------------------


def test_the_name_of_an_alert_s_transition_and_of_a_removed_check_s_closing() -> None:
    fired = AlertTransition(
        "cpu",
        "a1",
        A,
        Alert.State.OK,
        Alert.State.FIRING,
        10,
        1_000,
        SeriesId(3),
        Labels.of({"__name__": "cpu", "host": "a"}),
        0.97,
        Cause.SAMPLE,
    )
    assert NotificationName.of(fired) == NotificationName("cpu", "a1", A, 10)
    everywhere = dataclasses.replace(fired, group=EMPTY)
    assert NotificationName.of(everywhere) == NotificationName("cpu", "a1", EMPTY, 10)
    gone = CheckClosing("cpu", "a1", 40)
    assert NotificationName.of(gone) == NotificationName("cpu", "a1", None, 40)


def test_a_name_is_a_value_and_each_of_its_fields_tells_two_apart() -> None:
    name = NotificationName("cpu", "a1", A, 10)
    assert {name: "told"}[NotificationName("cpu", "a1", Labels.of({"host": "a"}), 10)] == "told"
    others = [
        NotificationName("mem", "a1", A, 10),
        NotificationName("cpu", "a2", A, 10),
        NotificationName("cpu", "a1", B, 10),
        NotificationName("cpu", "a1", EMPTY, 10),
        NotificationName("cpu", "a1", None, 10),
        NotificationName("cpu", "a1", A, 11),
    ]
    assert len({name, *others}) == 7
    assert not hasattr(name, "__dict__")  # one is kept for each notification owed
    for field in dataclasses.fields(name):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(name, field.name, getattr(name, field.name))


def test_the_order_of_names_is_the_lsn_then_closings_then_the_identity_then_the_group() -> None:
    assert closing(40).order == (40, False, "cpu@a1", ())
    assert cpu(40).order == (40, True, "cpu@a1", (("host", "a"),))
    assert cpu(40, EMPTY).order == (40, True, "cpu@a1", ())
    expected = [
        NotificationName("zfs", "z9", B, 39),
        # At one LSN the closing goes first, whatever its check is called: a changed
        # check's old identity is closed before the new one fires.
        closing(40, "zfs", "z9"),
        # By `check@version` as one text, not check by check: "-" sorts before "@".
        NotificationName("cpu-io", "a1", A, 40),
        cpu(40, EMPTY),
        cpu(40, A),
        cpu(40, B),
        cpu(40, A, "a2"),
        closing(41),
    ]
    assert sorted(reversed(expected), key=lambda name: name.order) == expected


# --- what is owed after each fact --------------------------------------------------------


def test_nothing_is_owed_at_first() -> None:
    owed = Owed[str]()
    assert (list(owed), len(owed), owed.summary()) == ([], 0, Owed.Summary(0, 0))


def test_an_alert_that_fired_and_resolved_is_owed_twice_until_each_is_delivered() -> None:
    owed = Owed[str]()
    owed.decided(cpu(10), "fired")
    owed.decided(cpu(20), "resolved")
    assert list(owed) == [(cpu(10), "fired"), (cpu(20), "resolved")]
    assert (len(owed), owed.summary()) == (2, Owed.Summary(2, 10))
    assert owed.delivered(cpu(10)) == "fired"
    assert list(owed) == [(cpu(20), "resolved")]
    assert (len(owed), owed.summary()) == (1, Owed.Summary(1, 20))
    assert owed.delivered(cpu(20)) == "resolved"
    assert (list(owed), len(owed), owed.summary()) == ([], 0, Owed.Summary(0, 0))


def test_the_oldest_stays_while_a_newer_one_is_delivered() -> None:
    owed = owing(cpu(10), cpu(20), cpu(30))
    owed.delivered(cpu(20))
    assert owed.summary() == Owed.Summary(2, 10)
    owed.delivered(cpu(10))
    assert owed.summary() == Owed.Summary(1, 30)


def test_the_first_fact_of_a_log_can_be_owed() -> None:
    # LSN 0 is a fact's, and also what the summary says for none: the count tells them apart.
    assert owing(cpu(0)).summary() == Owed.Summary(1, 0)


@pytest.mark.parametrize("order", [*permutations(["mem", "cpu", "disk"])], ids="-".join)
def test_three_checks_that_decided_at_one_lsn_are_delivered_in_any_order(
    order: tuple[str, ...],
) -> None:
    decided = [NotificationName(check, "v1", A, 30) for check in ("mem", "cpu", "disk")]
    owed = owing(*decided)
    # As they arrived, not sorted: who sends them sorts by `order`.
    assert names(owed) == decided
    assert owed.summary() == Owed.Summary(3, 30)
    for left, check in zip((2, 1, 0), order, strict=True):
        name = NotificationName(check, "v1", A, 30)
        assert owed.delivered(name) == str(name)
        decided.remove(name)
        assert names(owed) == decided
        assert owed.summary() == Owed.Summary(left, 30 if left else 0)


# --- what a closing supersedes ------------------------------------------------------------


def test_a_closing_supersedes_all_that_was_owed_of_its_identity() -> None:
    owed = owing(closing(5), cpu(10), cpu(20, B))
    owed.decided(closing(40), "closed")
    assert list(owed) == [(closing(40), "closed")]
    assert owed.summary() == Owed.Summary(1, 40)
    # Defined again, the identity starts afresh; closed again, one closing is enough.
    owed.decided(cpu(50), "decided again")
    assert owed.summary() == Owed.Summary(2, 40)
    owed.decided(closing(60), "closed again")
    assert list(owed) == [(closing(60), "closed again")]
    assert owed.summary() == Owed.Summary(1, 60)
    assert owed.delivered(closing(60)) == "closed again"
    assert owed.summary() == Owed.Summary(0, 0)


def test_a_closing_leaves_other_checks_and_other_versions_owed() -> None:
    kept = [cpu(10, A, "a2"), NotificationName("mem", "a1", A, 10), closing(15, "cpu", "a3")]
    owed = owing(cpu(9), *kept)
    owed.decided(closing(40), "closed")
    assert names(owed) == [*kept, closing(40)]
    assert owed.summary() == Owed.Summary(4, 10)


def test_a_closing_leaves_what_the_next_version_decides_owed() -> None:
    owed = owing(cpu(10), closing(40), cpu(50, A, "a2"))
    assert names(owed) == [closing(40), cpu(50, A, "a2")]


def test_a_closing_supersedes_what_came_before_it_at_its_own_lsn() -> None:
    # No store decides both at one LSN. Were one to, "before" is as the facts arrive.
    owed = owing(cpu(40), closing(40), cpu(40, B))
    assert names(owed) == [closing(40), cpu(40, B)]


def test_a_closing_with_nothing_to_supersede_is_owed() -> None:
    # A receiver may hold an alert that was delivered long ago.
    owed = owing(cpu(10))
    owed.delivered(cpu(10))
    owed.decided(closing(40), "closed")
    assert list(owed) == [(closing(40), "closed")]


def test_the_empty_group_is_an_alert_and_no_closing() -> None:
    owed = owing(cpu(10), cpu(20, EMPTY))
    assert names(owed) == [cpu(10), cpu(20, EMPTY)]
    with pytest.raises(NotOwed):
        owed.delivered(closing(20))
    owed.decided(closing(40), "closed")
    with pytest.raises(NotOwed):
        owed.delivered(cpu(40, EMPTY))
    assert names(owed) == [closing(40)]


# --- what a quarantine supersedes ---------------------------------------------------------


def test_a_quarantine_supersedes_the_alerts_of_its_identity_from_its_failed_lsn_on() -> None:
    owed = owing(cpu(10), cpu(19), cpu(20), cpu(20, B), cpu(21, EMPTY))
    owed.quarantined("cpu", "a1", 20)  # that LSN included, the one below not
    assert names(owed) == [cpu(10), cpu(19)]
    assert owed.summary() == Owed.Summary(2, 10)
    with pytest.raises(NotOwed):
        owed.delivered(cpu(20))


def test_a_second_quarantine_with_a_lower_failed_lsn_takes_the_rest_from_there() -> None:
    # A replay can fail earlier than the check failed live. One that fails later finds
    # nothing more.
    owed = owing(cpu(10), cpu(20), cpu(30))
    owed.quarantined("cpu", "a1", 30)
    assert names(owed) == [cpu(10), cpu(20)]
    owed.quarantined("cpu", "a1", 40)
    assert names(owed) == [cpu(10), cpu(20)]
    owed.quarantined("cpu", "a1", 11)
    assert names(owed) == [cpu(10)]
    owed.quarantined("cpu", "a1", 0)
    assert owed.summary() == Owed.Summary(0, 0)


def test_a_quarantine_leaves_other_checks_and_other_versions_owed() -> None:
    kept = [cpu(20, A, "a2"), NotificationName("mem", "a1", A, 20)]
    owed = owing(cpu(20), *kept)
    owed.quarantined("cpu", "a1", 0)
    assert names(owed) == kept


def test_a_quarantine_leaves_a_closing_owed() -> None:
    # A check that comes back after its removal warms up over samples from before it, and
    # can fail at one of them. Its removal was no decision of the check: the receiver must
    # still hear that its alerts are closed.
    owed = owing(cpu(20), closing(40), cpu(50))
    owed.quarantined("cpu", "a1", 20)
    assert names(owed) == [closing(40)]
    owed.quarantined("cpu", "a1", 40)
    assert names(owed) == [closing(40)]


def test_a_closing_decided_after_a_quarantine_is_owed_and_supersedes_what_was_left() -> None:
    owed = owing(cpu(10), cpu(20))
    owed.quarantined("cpu", "a1", 20)
    owed.decided(closing(40), "closed")
    assert list(owed) == [(closing(40), "closed")]
    # Decided again, at an LSN past the failed one: the quarantine was of what was owed then.
    owed.decided(cpu(50), "decided again")
    assert owed.summary() == Owed.Summary(2, 40)


@pytest.mark.parametrize("failed_lsn", [0, 15, 20, 21, 1_000])
@pytest.mark.parametrize("identity", [("mem", "b1"), ("net", "d1"), ("cpu", "a2"), ("disk", "c1")])
def test_a_quarantine_of_an_identity_that_owes_no_alert_changes_nothing(
    identity: tuple[str, str], failed_lsn: int
) -> None:
    owed = _some_history()
    owed.quarantined(*identity, failed_lsn)
    assert _all_it_says(owed) == _all_it_says(_some_history())


@pytest.mark.parametrize("failed_lsn", [10, 20, 1_000])
def test_a_quarantine_does_not_move_the_newest_lsn(failed_lsn: int) -> None:
    # Not down, though what was decided last is owed no more, and not up to the failed
    # LSN: the quarantine is learnt of after other decisions, or before them.
    owed = owing(cpu(10), cpu(20))
    owed.quarantined("cpu", "a1", failed_lsn)
    with pytest.raises(ValueError, match="below LSN 20"):
        owed.decided(cpu(19, B), "late")
    owed.decided(NotificationName("mem", "a1", A, 20), "the same fact, another check")
    assert owed.delivered(NotificationName("mem", "a1", A, 20)) == "the same fact, another check"


# --- refusals: each changes nothing --------------------------------------------------------


def _some_history() -> Owed[str]:
    """Owed: cpu at 10, the closing of disk at 20, cpu at 20; the newest decided is at 20.
    Of the others, mem at 10 was delivered and disk at 15 superseded."""
    owed = owing(cpu(10), NotificationName("mem", "b1", A, 10))
    owed.delivered(NotificationName("mem", "b1", A, 10))
    for name in (NotificationName("disk", "c1", A, 15), closing(20, "disk", "c1"), cpu(20)):
        owed.decided(name, str(name))
    return owed


def _all_it_says(owed: Owed[str]) -> list[object]:
    """What `owed` holds, and what it does next: its public behaviour, used up in the asking.

    The later steps are there for what a refusal could change unseen: the newest LSN,
    which says what is refused next, and which names a closing finds.
    """
    said: list[object] = [list(owed), len(owed), owed.summary()]
    for name in (NotificationName("net", "d1", A, 19), NotificationName("net", "d1", A, 20)):
        try:
            owed.decided(name, "later")
        except ValueError:
            said.append(f"{name} refused")
        said.append(list(owed))
    for name in (closing(30, "disk", "c1"), closing(30)):
        owed.decided(name, "closed later")
        said.append(list(owed))
    said += [owed.delivered(name) for name in names(owed)]
    return [*said, len(owed), owed.summary()]


@pytest.mark.parametrize(
    "name",
    [
        cpu(10, B),
        cpu(11),
        cpu(10, None),
        cpu(10, A, "a2"),
        NotificationName("mem", "b1", A, 10),
        NotificationName("disk", "c1", A, 15),
    ],
    ids=[
        "never decided: another group",
        "never decided: another fact",
        "never decided: a closing",
        "never decided: another version",
        "delivered already",
        "superseded",
    ],
)
def test_a_delivery_of_what_is_not_owed_is_refused(name: NotificationName) -> None:
    owed = _some_history()
    with pytest.raises(NotOwed) as refused:
        owed.delivered(name)
    assert isinstance(refused.value, ValueError)  # as every refusal of the machine
    assert f"{name} is not owed" in str(refused.value)
    assert _all_it_says(owed) == _all_it_says(_some_history())


@pytest.mark.parametrize(
    ("name", "why"),
    [
        (cpu(20), "already owed"),
        (closing(20, "disk", "c1"), "already owed"),
        (cpu(10), "already owed"),  # below the newest too: the reason that says more
        (cpu(19), "below"),
        (cpu(19, B), "below"),
        # A closing refused too late would have superseded cpu's two by then.
        (closing(19), "below"),
        (cpu(0), "below"),
    ],
    ids=[
        "owed already",
        "a closing owed already",
        "owed already and below the newest",
        "below the newest",
        "below the newest, another group",
        "a closing below the newest",
        "the first fact",
    ],
)
def test_a_decision_out_of_its_place_is_refused(name: NotificationName, why: str) -> None:
    owed = _some_history()
    with pytest.raises(ValueError, match=why) as refused:
        owed.decided(name, "refused")
    assert str(name) in str(refused.value)
    assert _all_it_says(owed) == _all_it_says(_some_history())


def test_the_newest_decided_is_known_when_nothing_is_owed() -> None:
    owed = owing(cpu(20))
    owed.delivered(cpu(20))
    with pytest.raises(ValueError, match="below"):
        owed.decided(cpu(19), "late")
    owed.decided(cpu(20, B), "the same fact, another group")
    assert owed.summary() == Owed.Summary(1, 20)


def test_a_delivered_name_decided_again_is_owed_again() -> None:
    # What was delivered is forgotten, so this is no refusal. No log does it: a fact is
    # applied once, and no two notifications share a name.
    owed = owing(cpu(20))
    owed.delivered(cpu(20))
    owed.decided(cpu(20), "again")
    assert list(owed) == [(cpu(20), "again")]


# --- the machine's table --------------------------------------------------------------------


def test_a_notification_is_decided_once_then_delivered_or_superseded_once() -> None:
    state, event = Owed.State, Owed.Event
    assert dict(Owed.TRANSITIONS) == {
        (None, event.DECIDED): state.OWED,
        (state.OWED, event.DELIVERED): state.DELIVERED,
        (state.OWED, event.SUPERSEDED): state.SUPERSEDED,
    }
    table: Any = Owed.TRANSITIONS
    with pytest.raises(TypeError):  # one table for every `Owed`: nobody adds a row
        table[state.DELIVERED, event.DELIVERED] = state.DELIVERED
    # Two of the three states are final: no row leaves them.
    assert set(state) - {before for before, _ in Owed.TRANSITIONS} == {
        state.DELIVERED,
        state.SUPERSEDED,
    }


def test_the_diagram_draws_exactly_the_table() -> None:
    [diagram] = re.findall(r"```mermaid\n(.*?)```", OWED_DOC.read_text("utf-8"), flags=re.DOTALL)
    head, *lines = [line.strip() for line in diagram.splitlines()]
    assert head == "stateDiagram-v2"
    drawn = []
    for line in lines:  # only `A --> B : EVENT`, with `[*]` for the start
        edge = re.fullmatch(r"(\[\*\]|\w+) --> (\w+) : (\w+)", line)
        assert edge is not None, line
        drawn.append(edge.groups())
    table = [
        ("[*]" if before is None else before.name, after.name, happened.name)
        for (before, happened), after in Owed.TRANSITIONS.items()
    ]
    assert sorted(drawn) == sorted(table)


def test_a_summary_is_a_value() -> None:
    summary = Owed.Summary(2, 10)
    assert (summary.count, summary.oldest) == (2, 10)
    assert summary == Owed.Summary(2, 10)
    assert summary != Owed.Summary(10, 2)
    for field in dataclasses.fields(summary):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(summary, field.name, getattr(summary, field.name))


# --- a reader of the audit --------------------------------------------------------------------


def test_the_audit_folded_entry_by_entry() -> None:
    disk = NotificationName("disk", version_of("disk"), EMPTY, 11)
    mem = NotificationName("mem", version_of("mem"), EMPTY, 12)
    steps: list[tuple[AuditEntry, list[NotificationName]]] = [
        (running(9, "disk"), []),
        (running(10, "mem"), []),
        (phase(11, "disk", None, EMPTY), []),
        (firing(11, "disk", None, EMPTY), [disk]),
        (phase(12, "mem", None, EMPTY), [disk]),
        (firing(12, "mem", None, EMPTY), [disk, mem]),
        (phase(20, "cpu", "a1", A), [disk, mem]),
        (firing(20, "cpu", "a1", A), [disk, mem, cpu(20)]),
        (
            # Two people were told: one notification, delivered. Only its name says so,
            # and disk, decided before it, stays owed.
            delivered(21, delivery(12, "mem", None, EMPTY, ("alice", "bob"))),
            [disk, cpu(20)],
        ),
        (removed(30, "cpu", "a1"), [disk, closing(30)]),
        (
            # The first of the two was superseded, so it is not owed: passed over, and
            # the second is still taken.
            delivered(
                31,
                delivery(20, "cpu", "a1", A),
                delivery(30, "cpu", "a1", None, state=Alert.State.OK),
            ),
            [disk],
        ),
    ]
    _fold_equals(steps)


def _fold_equals(steps: list[tuple[AuditEntry, list[NotificationName]]]) -> None:
    """`audited` over the entries of `steps`: after each, its names are owed."""
    fold(*(entry for entry, _ in steps))  # refuses an audit no store could have written
    owed = Owed[str]()
    for entry, expected in steps:
        audited(owed, entry, lambda told: f"{told.check} at {told.lsn}")
        assert list(owed) == [(name, f"{name.check} at {name.lsn}") for name in expected]


def test_a_resolved_alert_in_the_audit_is_owed_as_one_that_fired() -> None:
    owed = Owed[str]()
    for entry in (firing(10, "cpu", "a1", A), resolved(20, "cpu", "a1", A)):
        audited(owed, entry, lambda told: f"{told.check} at {told.lsn}")
    assert list(owed) == [(cpu(10), "cpu at 10"), (cpu(20), "cpu at 20")]
    assert owed.summary() == Owed.Summary(2, 10)


def test_a_quarantine_in_the_audit_supersedes_from_its_failed_lsn_not_from_its_own() -> None:
    # A name may hold "@", a version never does.
    eu = [NotificationName("cpu@eu", "a1", A, lsn) for lsn in (10, 20, 30)]
    mem = NotificationName("mem", "a1", A, 30)
    _fold_equals(
        [
            (firing(10, "cpu@eu", "a1", A), eu[:1]),
            (resolved(20, "cpu@eu", "a1", A), eu[:2]),
            (firing(30, "cpu@eu", "a1", A), eu),
            (firing(30, "mem", "a1", A), [*eu, mem]),
            (quarantined(31, "cpu@eu@a1", 20), [eu[0], mem]),
            (quarantined(32, "cpu@eu@a1", 10, sampled=False), [mem]),
        ]
    )


def test_a_quarantine_in_the_audit_of_a_name_with_no_version_changes_nothing() -> None:
    # No store writes one, but the fact takes any text as an identity: it is nobody's here.
    owed = _some_history()
    audited(owed, quarantined(31, "cpu", 0), str)
    assert _all_it_says(owed) == _all_it_says(_some_history())


@pytest.mark.parametrize(
    ("entry", "why"),
    [
        (firing(19, "cpu", "a1", A), "below"),
        (removed(19, "cpu", "a1"), "below"),
        (resolved(20, "cpu", "a1", A), "already owed"),
        (removed(20, "disk", "c1"), "already owed"),
    ],
    ids=["an alert out of order", "a closing out of order", "an alert twice", "a closing twice"],
)
def test_a_decision_of_the_audit_out_of_its_place_is_refused(entry: AuditEntry, why: str) -> None:
    # Unlike a delivery of what is not owed. Passed over, an audit out of order would be
    # folded with a notification missing and nobody told.
    owed = _some_history()
    with pytest.raises(ValueError, match=why) as refused:
        audited(owed, entry, str)
    assert not isinstance(refused.value, NotOwed)
    assert _all_it_says(owed) == _all_it_says(_some_history())


def test_a_delivered_that_names_no_notification_leaves_all_owed() -> None:
    owed = owing(cpu(10))
    audited(owed, delivered(11), str)
    assert names(owed) == [cpu(10)]


def test_a_leading_part_in_the_audit_delivers_nothing_and_the_last_one_does() -> None:
    # A delivery with more receipts than a record holds is cut into parts.
    leading = dataclasses.replace(delivery(10, "cpu", "a1", A, ("alice",)), last=False)
    _fold_equals(
        [
            (firing(10, "cpu", "a1", A), [cpu(10)]),
            (delivered(11, leading), [cpu(10)]),
            (delivered(12, delivery(10, "cpu", "a1", A, ("bob",))), []),
        ]
    )


# Every kind of entry but the four that move what is owed. PhaseEntry is no row of
# EVERY_KIND, which is about the rows of a page.
_PASSED_OVER: dict[type, AuditEntry] = {
    type(entry): entry
    for entry in (*EVERY_KIND, phase(22))
    if not isinstance(
        entry, TransitionEntry | CheckRemovedEntry | DeliveredEntry | CheckQuarantinedEntry
    )
}


def test_every_other_kind_of_entry_is_asked_about() -> None:
    four = {TransitionEntry, CheckRemovedEntry, DeliveredEntry, CheckQuarantinedEntry}
    # A definition has a test of its own, below.
    from gregoreo.facts.domain.audit import CheckDefinedEntry

    asked = {*_PASSED_OVER, CheckDefinedEntry}
    assert asked == set(get_args(AuditEntry.__value__)) - four


@pytest.mark.parametrize("entry", [*_PASSED_OVER.values()], ids=lambda entry: type(entry).__name__)
def test_an_entry_of_any_other_kind_changes_nothing(entry: AuditEntry) -> None:
    _changes_nothing(entry)


def test_a_definition_changes_nothing() -> None:
    _changes_nothing(defined(20, CPU_90))


def _changes_nothing(entry: AuditEntry) -> None:
    def never(told: TransitionEntry | CheckRemovedEntry) -> str:
        raise AssertionError(f"no notification to make of {told}")

    owed = _some_history()
    audited(owed, entry, never)
    assert _all_it_says(owed) == _all_it_says(_some_history())


# --- what it costs ----------------------------------------------------------------------------


def _by_group(name: Callable[[str, Labels | None, int], NotificationName], n: int) -> None:
    """`n` alerts of one check fire, three at each LSN; all are delivered, by turns the
    oldest and the newest, and the summary is asked for after each."""
    owed = Owed[int]()
    decided = [name("cpu", Labels.of({"host": f"{i}"}), i // 3) for i in range(n)]
    for i, one in enumerate(decided):
        owed.decided(one, i)
        owed.summary()
    for i in range(n // 2):
        assert owed.delivered(decided[i]) == i
        owed.summary()
        assert owed.delivered(decided[-1 - i]) == n - 1 - i
        owed.summary()
    assert len(owed) == 0


def _by_closing(name: Callable[[str, Labels | None, int], NotificationName], n: int) -> None:
    """`n` alerts of `n // 2` checks fire; then each check is closed."""
    owed = Owed[int]()
    for i in range(n):
        owed.decided(name(f"check {i // 2}", Labels.of({"host": f"{i}"}), i), i)
    for i in range(n // 2):
        owed.decided(name(f"check {i}", None, n), i)
        owed.summary()
    assert len(owed) == n // 2


def _by_quarantine(name: Callable[[str, Labels | None, int], NotificationName], n: int) -> None:
    """`n` alerts of `n // 2` checks fire; then each check is quarantined at its second."""
    owed = Owed[int]()
    for i in range(n):
        owed.decided(name(f"check {i // 2}", Labels.of({"host": f"{i}"}), i), i)
    for i in range(n // 2):
        owed.quarantined(f"check {i}", "a1", 2 * i + 1)
        owed.summary()
    assert len(owed) == n // 2


@pytest.mark.parametrize("history", [_by_group, _by_closing, _by_quarantine])
def test_ten_thousand_notifications_leave_with_no_scan_of_what_is_owed(
    history: Callable[[Callable[[str, Labels | None, int], NotificationName], int], None],
) -> None:
    # Counted: every read of a name (a hash and a comparison read its fields) and every
    # comparison of LSNs or of checks, which a search for a check's own names makes. Ten times the notifications ask ten times as much; one scan per
    # fact would ask a hundred times. A ratio and not a number, so that how often a fact
    # looks a name up is the implementation's to choose.
    def asked(n: int, most: int) -> int:
        count = 0

        def one_more() -> None:
            nonlocal count
            count += 1
            assert count <= most, f"{n} notifications asked over {most} times"

        class Name(NotificationName):
            @override
            def __getattribute__(self, attribute: str) -> object:
                one_more()
                return super().__getattribute__(attribute)

        class LSN(int):
            @override
            def __lt__(self, other: int) -> bool:
                one_more()
                return super().__lt__(other)

            @override
            def __gt__(self, other: int) -> bool:
                one_more()
                return super().__gt__(other)

        class CheckName(str):
            __slots__ = ()
            __hash__ = str.__hash__  # a class with an `__eq__` of its own has none

            @override
            def __eq__(self, other: object) -> bool:
                one_more()
                return super().__eq__(other)

        history(lambda check, group, lsn: Name(CheckName(check), "a1", group, LSN(lsn)), n)
        return count

    few = asked(1_000, 1_000_000)
    assert few >= 1_000, "the names are not asked through what counts"
    asked(10_000, 11 * few)


def test_the_oldest_is_found_at_once_after_a_backlog_was_delivered() -> None:
    # Timed, as the walk this guards against is inside the interpreter, where nothing can
    # be counted: a `dict` finds its first entry by walking over the gaps the deleted ones
    # left. Against another `Owed` in the same process, so the machine does not matter:
    # a walk over 10,000 gaps makes it some 11 times slower, and the bound is 3.
    owed, small = Owed[int](), owing(cpu(0))
    backlog = [cpu(i) for i in range(10_001)]
    for name in backlog:
        owed.decided(name, name.lsn)
    for name in backlog[:-1]:
        owed.delivered(name)

    def fastest(summary: Callable[[], Owed.Summary]) -> float:
        def once() -> float:
            start = process_time()
            for _ in range(500):
                summary()
            return process_time() - start

        return min(once() for _ in range(7))

    assert owed.summary() == Owed.Summary(1, 10_000)
    assert fastest(owed.summary) < 3 * fastest(small.summary)


def test_what_was_delivered_or_superseded_is_forgotten() -> None:
    # 20,000 notifications of 10,000 checks, half of them superseded and half delivered,
    # never more than two owed. Remembered, their names alone would take over 1 MB.
    owed = Owed[int]()

    def life() -> None:
        for i in range(10_000):
            check = f"check {i}"
            owed.decided(NotificationName(check, "a1", A, 2 * i), i)
            owed.decided(closing(2 * i + 1, check), i)
            assert owed.delivered(closing(2 * i + 1, check)) == i

    _, peak = traced_peak(life)
    assert len(owed) == 0
    assert peak < 100_000


def test_a_quarantine_leaves_nothing_behind() -> None:
    # 10,000 checks, each quarantined while it owes an alert and again while it owes none,
    # as when a replay fails earlier. An entry kept for each check would take over 1 MB.
    owed = Owed[int]()

    def life() -> None:
        for i in range(10_000):
            check = f"check {i}"
            owed.decided(NotificationName(check, "a1", A, i), i)
            owed.quarantined(check, "a1", i)
            owed.quarantined(check, "a1", 0)

    _, peak = traced_peak(life)
    assert len(owed) == 0
    assert peak < 100_000
