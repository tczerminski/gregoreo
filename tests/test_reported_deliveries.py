"""What was delivered, and what could not be: `report_delivered` and `report_delivery_failed`.

The one way in for a delivery. Whoever sends says which notifications went out, each by its
name, and which one failed; the store holds each to what it owes, writes the facts and says
which reports named nothing it owes. Its own round is a loop over the same two commands.

Expected names come from the samples: a check fires for a host at the LSN of the sample that
crossed its threshold, which the append returned.
"""

import itertools
from collections.abc import Iterable
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    ConfigApplied,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Receipt,
    Recorded,
)
from gregoreo.facts.domain.audit import (
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
)
from gregoreo.facts.domain.checks import Alert, Check, Notification
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import Notifier, TimeSeriesStore
from gregoreo.ingest.application.admission import refusal_code
from tests.medium_tools import files
from tests.restart_tools import down
from tests.stores import copied, holds, memory_events, open_test_store

OK, FIRING = Alert.State.OK, Alert.State.FIRING
ALICE = Receipt("alice", "slack", "#oncall", "msg-1")
BOB = Receipt("bob", "pager", "+48 600 000 000")
GONE = ErrorValue("SMTPServerDisconnected", "please run connect() first")
_DOWN = ErrorValue("RuntimeError", "notifier is down")  # what a notifier here raises
CLOCK = 7  # the store's clock; every report has a time of its own


def cpu(threshold: float = 0.9) -> Check:
    return Check("cpu", {"__name__": "cpu"}, threshold, independent_by=["host"])


def mem() -> Check:
    return Check("mem", {"__name__": "mem"}, 0.9)


def host(name: str) -> dict[str, str]:
    return {"__name__": "cpu", "host": name}


def firing(name: str, lsn: int, version: str | None = None) -> NotificationName:
    return NotificationName("cpu", version or cpu().version, Labels.of({"host": name}), lsn)


def opened(
    medium: MemoryMedium, checks: Iterable[Check] | None = None, notifier: Notifier | None = None
) -> TimeSeriesStore:
    """A store whose notifier is down unless another is given: it owes all it decides."""
    checks = [cpu()] if checks is None else checks
    return open_test_store(medium, checks, notifier or down(), lambda: CLOCK)


def owing(store: TimeSeriesStore, *hosts: str, at: int = 1) -> list[NotificationName]:
    """The names of the alerts that fire for `hosts`, one sample each, in one batch."""
    result = store.append_batch([(host(name), at, 1.0) for name in hosts])
    names = []
    for name, lsn in zip(hosts, result.lsns, strict=True):
        assert lsn is not None
        names.append(firing(name, lsn))
    return names


def names(store: TimeSeriesStore) -> list[NotificationName]:
    return [NotificationName.of(notification) for notification in store.owed]


def facts(medium: MemoryMedium) -> list[Any]:
    """The delivery facts of the log, in order."""
    kinds = (Delivered, DeliveryFailed, DeliveryRestored)
    return [r.event for r in memory_events(copied(medium)) if isinstance(r.event, kinds)]


def sent(name: NotificationName, *receipts: Receipt, at: int = 500) -> ReportedDelivery:
    return ReportedDelivery(name, at, receipts)


def refusals(rejected: list[tuple[int, Exception]]) -> list[tuple[int, int]]:
    """(place, code of the port's table) of the reports a command refused."""
    return [(place, refusal_code(error)) for place, error in rejected]


def not_owed(*places: int) -> list[tuple[int, int]]:
    return [(place, 13) for place in places]


# --- an alert so wide that its name leaves a record no room for a large receipt ------------

_WIDE = {f"l{i:03}": "v" * 255 for i in range(240)}
# What a DELIVERED record of 64 KiB has left for the receipts of a wide alert, from the
# layout (gregoreo/facts/docs/formats.md, "The DELIVERED record"): COUNT, the head, the check,
# its version, the group's 240 labels and `host`, RECEIPT_COUNT.
_WIDE_NAME = (2 + 3) + (2 + 16) + (4 + 240 * (2 + 4 + 2 + 255) + 2 + 4 + 2 + 1)
WIDE_ROOM = 65_536 - 4 - 19 - _WIDE_NAME - 2
# And what a DELIVERY_FAILED record has left for the texts of the error: AT, LSN and KIND
# come first, then the name, and each text stands behind its length.
WIDE_ERROR = 65_536 - (8 + 8 + 1) - _WIDE_NAME - 2 * 2


def grouped() -> Check:
    return Check("cpu", {"__name__": "cpu"}, 0.9, independent_by=[*_WIDE, "host"])


def to_announce(
    medium: MemoryMedium, *, wide: Iterable[str], narrow: Iterable[str]
) -> MemoryMedium:
    """A log whose next start with `grouped()` owes an alert for each host, all of one LSN.

    Such an alert is in no sample's record. One that its own sample decides is in a record
    with the series, and labels as wide as these would not fit there twice."""
    with opened(medium, []) as store:
        result = store.append_batch(
            [({**host(name), **_WIDE}, 1, 1.0) for name in wide]
            + [(host(name), 1, 1.0) for name in narrow]
        )
        assert result.rejected == ()
    return medium.crash()


def by_host(store: TimeSeriesStore) -> dict[str, NotificationName]:
    found = {}
    for name in names(store):
        assert name.group is not None
        found[dict(name.group.pairs)["host"]] = name
    return found


def receipt_of(size: int) -> Receipt:
    """One receipt that takes `size` bytes of a record: four strings, each behind its length."""
    left, fields = size - 4 * 2, []
    for _ in range(4):
        fields.append("x" * min(left, 1_024))
        left -= len(fields[-1])
    assert left == 0
    return Receipt(*fields)


def error_of(size: int) -> ErrorValue:
    """An error whose two texts are `size` bytes, within 128 and 512 characters."""
    left = size - 4 * 512
    wide = (left - 128 + 2) // 3  # characters of four bytes; the rest are of one
    return ErrorValue("😀" * wide + "x" * (left - 4 * wide), "😀" * 512)


def failed(name: NotificationName, at: int = 600, error: ErrorValue = GONE) -> ReportedFailure:
    return ReportedFailure(name, at, error)


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


# --- delivered ----------------------------------------------------------------------------


def test_one_of_two_owed_is_delivered_and_the_other_stays_owed(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        assert names(store) == [a, b]
        before = len(facts(medium))
        # The second of the two: nothing says that the first must go before it.
        assert store.report_delivered([sent(b, ALICE, BOB, at=501)]) == []
        assert names(store) == [a]
        assert store.status_view().owed == Owed.Summary(1, a.lsn)
        written = facts(medium)[before:]
        assert written == [
            Delivered((Delivery(b, FIRING, 501, (ALICE, BOB)),)),
            DeliveryRestored(CLOCK),  # the notifier was down: the problem was open
        ]
        assert store.report_delivered([sent(a)]) == []
        assert store.owed == ()
        assert store.status_view().owed == Owed.Summary(0, 0)
        # Nothing was open any more, so nothing is restored.
        assert facts(medium)[before + 2 :] == [Delivered((Delivery(a, FIRING, 500, ()),))]


def test_a_name_that_is_not_owed_is_said_by_its_place_and_the_others_are_written(
    medium: MemoryMedium,
) -> None:
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        reports = [sent(a, at=1), sent(firing("a", b.lsn), at=2), sent(b, at=3)]
        assert refusals(store.report_delivered(reports)) == not_owed(1)
        assert store.owed == ()
        [told] = [fact for fact in facts(medium) if isinstance(fact, Delivered)]
        assert [(one.name, one.at) for one in told.deliveries] == [(a, 1), (b, 3)]


def test_a_name_twice_in_one_report_is_delivered_once(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        refused = store.report_delivered([sent(a, ALICE), sent(b), sent(a, BOB)])
        assert refusals(refused) == not_owed(2)
        [told] = [fact for fact in facts(medium) if isinstance(fact, Delivered)]
        assert [(one.name, one.receipts) for one in told.deliveries] == [(a, (ALICE,)), (b, ())]


def test_a_report_of_nothing_owed_writes_nothing(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        [a, b] = owing(store, "a", "b")
        store.report_delivered([sent(a)])
        strangers = [
            a,  # delivered already
            firing("b", b.lsn + 1),
            firing("c", b.lsn),
            firing("b", b.lsn, version="another"),
            NotificationName("mem", b.version, b.group, b.lsn),
            NotificationName("cpu", b.version, None, b.lsn),
            NotificationName("cpu", b.version, Labels(()), b.lsn),
        ]
        before = files(medium)
        refused = store.report_delivered([sent(name) for name in strangers])
        assert refusals(refused) == not_owed(*range(7))
        assert store.report_delivered([]) == []
        assert files(medium) == before
        assert names(store) == [b]


def test_the_state_written_is_the_one_that_was_owed(medium: MemoryMedium) -> None:
    # A report has no state. An alert that resolved and a removed check's closing are OK.
    with opened(medium) as store:
        [fired] = owing(store, "a")
        lsn = store.append(host("a"), 2, 0.1)
        assert lsn is not None
        resolved = firing("a", lsn)
        assert store.report_delivered([sent(resolved), sent(fired)]) == []
    with opened(medium := medium.crash(), [mem()]) as store:
        [closing] = names(store)
        [*_, removal] = [r.lsn for r in memory_events(copied(medium)) if holds(r, ConfigApplied)]
        assert closing == NotificationName("cpu", cpu().version, None, removal)
        assert store.report_delivered([sent(closing, BOB)]) == []
    told = [one for fact in facts(medium) if isinstance(fact, Delivered) for one in fact.deliveries]
    assert [(one.name, one.state) for one in told] == [
        (resolved, OK),
        (fired, FIRING),
        (closing, OK),
    ]


def test_a_delivery_cut_in_two_records_is_delivered_once(medium: MemoryMedium) -> None:
    receipts = [Receipt(f"{i:02}" + "x" * 1_022, *["y" * 1_024] * 3) for i in range(16)]
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        assert store.report_delivered([sent(a, *receipts)]) == []
        assert names(store) == [b]
    told = [one for fact in facts(medium) if isinstance(fact, Delivered) for one in fact.deliveries]
    assert [(one.name, one.last) for one in told] == [(a, False), (a, True)]
    assert [r for one in told for r in one.receipts] == receipts


def test_a_delivery_no_record_can_hold_is_refused_alone(medium: MemoryMedium) -> None:
    medium = to_announce(medium, wide=["w"], narrow=["a", "b"])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)
        before = len(facts(medium))
        refused = store.report_delivered(
            [sent(name["a"], ALICE), sent(name["w"], receipt_of(WIDE_ROOM + 1)), sent(name["b"])]
        )
        assert refusals(refused) == [(1, 12)]
        assert by_host(store) == {"w": name["w"]}
        [told, restored] = facts(medium)[before:]
        assert restored == DeliveryRestored(CLOCK)  # the start's round found the notifier down
        assert [one.name for one in told.deliveries] == [name["a"], name["b"]]


def test_a_receipt_takes_the_room_a_name_leaves_to_the_last_byte(medium: MemoryMedium) -> None:
    medium = to_announce(medium, wide=["w"], narrow=[])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)["w"]
        before = files(medium)
        # One receipt too large is enough, wherever it stands, and none of the parts that
        # would fit is written: a leading part says that somebody was told.
        for receipts in (
            [receipt_of(WIDE_ROOM + 1)],
            [ALICE, receipt_of(WIDE_ROOM + 1)],
            [receipt_of(WIDE_ROOM), receipt_of(WIDE_ROOM + 1), ALICE],
        ):
            assert refusals(store.report_delivered([sent(name, *receipts)])) == [(0, 12)]
        assert files(medium) == before
        assert names(store) == [name]
        # Each fits a record, so the delivery is cut into three.
        fits = [receipt_of(WIDE_ROOM)] * 3
        assert store.report_delivered([sent(name, *fits)]) == []
        assert names(store) == []
    told = [one for fact in facts(medium) if isinstance(fact, Delivered) for one in fact.deliveries]
    assert [(len(one.receipts), one.last) for one in told] == [(1, False), (1, False), (1, True)]


# --- failed -------------------------------------------------------------------------------


class Taking(Notifier):
    """Takes `first` notifications, then none: every later call raises."""

    def __init__(self, first: int = 0) -> None:
        self.left = first
        self.told: list[NotificationName] = []

    @override
    def notify(self, notification: Notification) -> list[Receipt]:
        if not self.left:
            raise RuntimeError("notifier is down")
        self.left -= 1
        self.told.append(NotificationName.of(notification))
        return [ALICE]


def recovered_from_outage(store: TimeSeriesStore, name: NotificationName) -> None:
    """The problem the notifier opened, closed by delivering `name`."""
    assert store.report_delivered([sent(name)]) == []
    assert store.problems() == ()


def test_the_first_failure_of_an_owed_notification_opens_the_problem_and_no_later_one_does(
    medium: MemoryMedium,
) -> None:
    with opened(medium) as store:
        a, b, c = owing(store, "a", "b", "c")
        recovered_from_outage(store, a)
        before = len(facts(medium))
        assert store.report_delivery_failed([failed(c, at=601)]) == []
        fact = DeliveryFailed("cpu", c.version, c.group, c.lsn, GONE, 601)
        assert facts(medium)[before:] == [fact]
        [problem] = store.problems()
        assert (problem.kind, problem.since_at, problem.error) == ("delivery_failed", 601, GONE)
        written = files(medium)
        other = ErrorValue("OSError", "another")
        assert store.report_delivery_failed([failed(c), failed(b, 602, other)]) == []
        assert files(medium) == written
        assert names(store) == [b, c]  # a failure settles nothing


def test_a_failure_takes_the_room_a_name_leaves_to_the_last_byte(medium: MemoryMedium) -> None:
    medium = to_announce(medium, wide=["w"], narrow=["a"])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)
        recovered_from_outage(store, name["a"])
        before, written = files(medium), len(facts(medium))
        over = failed(name["w"], error=error_of(WIDE_ERROR + 1))
        for _ in range(2):
            assert refusals(store.report_delivery_failed([over])) == [(0, 12)]
        assert (files(medium), store.problems()) == (before, ())
        fits = failed(name["w"], 601, error_of(WIDE_ERROR))
        assert refusals(store.report_delivery_failed([over, fits])) == [(0, 12)]
        w = name["w"]
        assert facts(medium)[written:] == [
            DeliveryFailed("cpu", w.version, w.group, w.lsn, error_of(WIDE_ERROR), 601)
        ]
        # The problem is open, so nothing would be written of it: it is not too large.
        before = files(medium)
        assert store.report_delivery_failed([over]) == []
        assert files(medium) == before
        assert names(store) == [w]


def test_a_failure_of_what_is_not_owed_opens_nothing(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b = owing(store, "a", "b")
        recovered_from_outage(store, a)
        before = files(medium)
        refused = store.report_delivery_failed([failed(a), failed(firing("c", b.lsn))])
        assert refusals(refused) == not_owed(0, 1)
        assert store.report_delivery_failed([]) == []
        assert files(medium) == before
        assert store.problems() == ()


def test_of_several_failures_the_first_owed_one_is_the_fact(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b, c = owing(store, "a", "b", "c")
        recovered_from_outage(store, a)
        before = len(facts(medium))
        refused = store.report_delivery_failed([failed(a), failed(c, 602), failed(b, 603)])
        assert refusals(refused) == not_owed(0)
        assert facts(medium)[before:] == [
            DeliveryFailed("cpu", c.version, c.group, c.lsn, GONE, 602)
        ]


def test_a_closing_that_failed_names_no_group(medium: MemoryMedium) -> None:
    with opened(medium, [cpu(), mem()], Taking(9)) as store:
        owing(store, "a")
    with opened(medium := medium.crash(), [], Taking(1)) as store:
        [closing] = names(store)  # cpu's closing went out; mem's did not, and is the fact
        assert (closing.check, closing.group) == ("mem", None)
    [fact] = [fact for fact in facts(medium) if isinstance(fact, DeliveryFailed)]
    assert (fact.check, fact.version, fact.group, fact.lsn) == (
        "mem",
        mem().version,
        None,
        closing.lsn,
    )


# --- restored -----------------------------------------------------------------------------


def test_the_problem_closes_although_what_failed_is_owed_no_more(medium: MemoryMedium) -> None:
    # The notification that failed is superseded by its check's closing, so nobody will
    # ever deliver it. Another one goes out: delivery works, and the problem closes.
    with opened(medium, [cpu(), mem()]) as store:
        [a] = owing(store, "a")
        store.append({"__name__": "mem"}, 1, 1.0)
        [problem] = store.problems()
    [failure] = facts(medium)
    assert (failure.check, failure.lsn) == ("cpu", a.lsn)
    with opened(medium := medium.crash(), [mem()]) as store:
        assert [p.id for p in store.problems()] == [problem.id]
        alert, closing = names(store)
        assert (alert.check, closing.check, closing.group) == ("mem", "cpu", None)
        # Superseded: closes nothing.
        assert refusals(store.report_delivered([sent(a)])) == not_owed(0)
        assert [p.id for p in store.problems()] == [problem.id]
        assert store.report_delivered([sent(alert)]) == []
        assert store.problems() == ()
        assert names(store) == [closing]
    assert [type(fact) for fact in facts(medium)] == [DeliveryFailed, Delivered, DeliveryRestored]
    with opened(medium.crash(), [mem()], Taking(1)) as store:
        assert store.problems() == ()


def test_a_start_that_owes_nothing_closes_the_problem_and_one_that_owes_does_not(
    medium: MemoryMedium,
) -> None:
    # A check added while running is in no config: its alert is owed until a restart.
    with opened(medium, []) as store:
        store.subscribe(mem())
        store.append({"__name__": "mem"}, 1, 1.0)
        assert [p.kind for p in store.problems()] == ["delivery_failed"]
    with opened(copied(medium), [cpu()]) as store:
        assert (store.owed, store.problems()) == ((), ())
        # In the audit too, at once: until the next write no other would bring it there.
        told = [
            e for e in store.audit() if isinstance(e, DeliveryFailedEntry | DeliveryRestoredEntry)
        ]
        assert [type(entry) for entry in told] == [DeliveryFailedEntry, DeliveryRestoredEntry]
    with opened(medium := medium.crash(), [mem()]) as store:  # announced: owed again
        assert len(store.owed) == 1
        assert [p.kind for p in store.problems()] == ["delivery_failed"]
    assert [type(fact) for fact in facts(medium)] == [DeliveryFailed]


# --- the audit, and the round -----------------------------------------------------------------


def test_what_the_commands_wrote_is_in_the_audit_whose_reader_owes_the_same(
    medium: MemoryMedium,
) -> None:
    with opened(medium) as store:
        a, b, c = owing(store, "a", "b", "c")
        store.report_delivered([sent(b, ALICE)])
        store.report_delivery_failed([failed(a)])
        store.report_delivered([sent(c)])
        entries = list(store.audit())
        kinds = (DeliveredEntry, DeliveryFailedEntry, DeliveryRestoredEntry)
        expected = {Delivered: kinds[0], DeliveryFailed: kinds[1], DeliveryRestored: kinds[2]}
        of_the_log: list[Any] = [
            expected[type(r.event)](r.lsn, r.event)
            for r in memory_events(copied(medium))
            if type(r.event) in expected
        ]
        assert [entry for entry in entries if isinstance(entry, kinds)] == of_the_log
        # Failed (the notifier), Delivered, Restored, Failed (reported), Delivered, Restored.
        assert len(of_the_log) == 6
        reader = Owed[AuditedNotification]()
        for entry in entries:
            audited(reader, entry, lambda told: told)
        assert [name for name, _ in reader] == names(store) == [a]


def test_a_round_sends_in_order_up_to_the_first_failure(medium: MemoryMedium) -> None:
    notifier = Taking(2)
    # Checks given the other way round: the order is by LSN, then by name.
    with opened(medium, [cpu(), Check("a", {"__name__": "cpu"}, 0.9)], notifier) as store:
        lsns = store.append_batch([(host("x"), 1, 1.0), (host("y"), 1, 1.0)]).lsns
        first = [(name.check, name.lsn) for name in notifier.told]
        assert first == [("a", lsns[0]), ("cpu", lsns[0])]
        assert [(n.check, n.lsn) for n in store.owed] == [("cpu", lsns[1])]
    told, failure = facts(medium)
    assert [one.name for one in told.deliveries] == notifier.told
    assert {one.receipts for one in told.deliveries} == {(ALICE,)}
    assert (failure.check, failure.lsn) == ("cpu", lsns[1])


def test_a_round_ends_at_the_first_failure_although_the_next_would_go_out(
    medium: MemoryMedium,
) -> None:
    class RefusingOnce(Taking):
        @override
        def notify(self, notification: Notification) -> list[Receipt]:
            if len(self.told) == 1 and not refused:
                refused.append(NotificationName.of(notification))
                raise RuntimeError("notifier is down")
            return super().notify(notification)

    refused: list[NotificationName] = []
    notifier = RefusingOnce(10)
    with opened(medium, notifier=notifier) as store:
        a, b, c = owing(store, "a", "b", "c")
        assert (notifier.told, refused, names(store)) == ([a], [b], [b, c])
        store.deliver()
        assert notifier.told == [a, b, c]
        assert store.owed == ()


def test_a_round_notes_when_each_went_out_and_says_how_many_did_not(
    medium: MemoryMedium, caplog: pytest.LogCaptureFixture
) -> None:
    clock = itertools.count(1_000)
    with open_test_store(medium, [cpu()], Taking(2), lambda: next(clock)) as store:
        owing(store, "a", "b", "c", "d")
    told, failure = facts(medium)
    a, b = (one.at for one in told.deliveries)
    assert a < b < failure.at
    [said] = [r.getMessage() for r in caplog.records if "stay owed" in r.getMessage()]
    assert said == "notifier failed; 2 notification(s) stay owed"


def test_a_round_that_sends_some_and_then_fails_in_an_outage_closes_it_and_opens_another(
    medium: MemoryMedium,
) -> None:
    notifier = Taking()
    with opened(medium, notifier=notifier) as store:
        a, b = owing(store, "a", "b")
        [first] = store.problems()
        notifier.left = 1
        store.deliver()
        [second] = store.problems()
        assert second.id > first.id
        assert names(store) == [b]
    assert facts(medium) == [
        DeliveryFailed("cpu", a.version, a.group, a.lsn, _DOWN, CLOCK),
        Delivered((Delivery(a, FIRING, CLOCK, (ALICE,)),)),
        DeliveryRestored(CLOCK),
        DeliveryFailed("cpu", b.version, b.group, b.lsn, _DOWN, CLOCK),
    ]


def test_projections_see_what_was_reported_as_they_see_a_round(medium: MemoryMedium) -> None:
    class Watching:
        def __init__(self) -> None:
            self.seen: list[Recorded] = []

        def apply(self, entry: Recorded) -> None:
            if isinstance(entry.event, (Delivered, DeliveryFailed, DeliveryRestored)):
                self.seen.append(entry)

    watching = Watching()
    with open_test_store(medium, [cpu(), watching], down(), lambda: CLOCK) as store:
        a, b = owing(store, "a", "b")
        # Over a record, so in two: each of them is seen, not only the one that delivers.
        store.report_delivered(
            [sent(a, *(Receipt(f"{i:02}", *["y" * 1_024] * 3) for i in range(30)))]
        )
        store.report_delivery_failed([failed(b)])
        assert [r.event for r in watching.seen] == facts(medium)
        assert [type(r.event) for r in watching.seen] == [
            DeliveryFailed,
            Delivered,
            Delivered,
            DeliveryRestored,
            DeliveryFailed,
        ]


def test_the_order_of_a_report_is_the_order_written(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        owed = owing(store, "a", "b", "c", "d")
        order = [owed[2], owed[0], owed[3], owed[1]]
        assert store.report_delivered([sent(name) for name in order]) == []
    told = [one for fact in facts(medium) if isinstance(fact, Delivered) for one in fact.deliveries]
    assert [one.name for one in told] == order
