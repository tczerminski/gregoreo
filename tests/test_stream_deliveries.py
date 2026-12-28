"""`Stream` over DELIVERED and DELIVERY_FAILED (gregoreo/facts/docs/port.md).

Whoever sends notifications reports here which went out and which failed. A stream holds
each report to what the store owes, and answers with what changed in the store's state and
one acknowledgement. The facts written are read back from the log.

Beside every store here stands a receiver that is down (tests/delivering.py), so it owes all
it decides, and the first alert opens delivery's problem: `owing_and_well` closes it again.
"""

from collections.abc import Sequence
from itertools import product

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    ErrorValue,
    Labels,
    Receipt,
    port,
)
from gregoreo.facts.domain.checks import Alert
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    Frame,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    Samples,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream
from tests.medium_tools import PortSpy, files, segments
from tests.port_client import NO_REPORTS
from tests.restart_tools import down
from tests.stores import copied, holds, memory_events, open_test_store, whole_records
from tests.test_reported_deliveries import (
    ALICE,
    BOB,
    CLOCK,
    GONE,
    by_host,
    cpu,
    facts,
    failed,
    firing,
    grouped,
    host,
    mem,
    names,
    opened,
    owed_wide,
    owing,
    sent,
)
from tests.test_stream import POISON, Buggy

FIRING = Alert.State.FIRING
NOTHING_OWED = Owed.Summary(0, 0)


def delivered(*reports: ReportedDelivery) -> port.ReportedDelivered:
    return port.ReportedDelivered(reports)


def failures(*reports: ReportedFailure) -> port.ReportedDeliveryFailed:
    return port.ReportedDeliveryFailed(reports)


def samples(*of: tuple[str, int, float]) -> LabelledSamples:
    return LabelledSamples(
        tuple(
            LabelledSeries(tuple(host(name).items()), ((time, value),)) for name, time, value in of
        )
    )


def refused(ack: Frame) -> list[tuple[int, int]]:
    """(place, code) of each refusal. Its text is for people, but there is one."""
    assert isinstance(ack, Acknowledged)
    assert ack.series == ()
    assert all(refusal.text for refusal in ack.refused)
    return [(refusal.place, refusal.code) for refusal in ack.refused]


def up_to(ack: Frame) -> int:
    assert isinstance(ack, Acknowledged)
    return ack.up_to


def not_owed(*places: int) -> list[tuple[int, int]]:
    return [(place, 13) for place in places]


def outage(medium: MemoryMedium, error: object = None, at: int | None = None) -> ProblemOpen:
    """PROBLEM_OPEN of the log's newest DeliveryFailed, which holds `error` and `at`."""
    *_, entry = [r for r in memory_events(copied(medium)) if holds(r, DeliveryFailed)]
    fact = entry.event
    assert isinstance(fact, DeliveryFailed)
    if error is not None:
        assert (fact.error, fact.at) == (error, at)
    return ProblemOpen(
        Problem(entry.lsn, "delivery_failed", "deliver", entry.lsn, fact.at, fact.error, None), 0
    )


def owing_and_well(store: TimeSeriesStore, *hosts: str) -> list[NotificationName]:
    """The names of the alerts of `hosts`, all owed, with no problem open."""
    [first, *owed] = owing(store, "first", *hosts)
    assert store.report_delivered([sent(first)]) == []
    assert store.problems() == ()
    return owed


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


# --- delivered ----------------------------------------------------------------------------


def test_reports_taken_and_refused_stand_side_by_side(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b, c = owing(store, "a", "b", "c")
        stream = Stream(store)
        problem = outage(medium)
        assert stream.take(NO_REPORTS)[:-1] == [problem, Owed.Summary(3, a.lsn)]
        before = len(facts(medium))
        stranger = firing("a", c.lsn)  # its group and its LSN are those of two others
        answer = stream.take(
            delivered(sent(a, ALICE, BOB, at=501), sent(stranger), sent(c, at=503))
        )
        # Closed, then what is owed, then the acknowledgement.
        assert answer[:-1] == [ProblemClosed(problem.problem.id), Owed.Summary(1, b.lsn)]
        assert (up_to(answer[-1]), refused(answer[-1])) == (3, not_owed(2))
        assert facts(medium)[before:] == [
            Delivered((Delivery(a, FIRING, 501, (ALICE, BOB)), Delivery(c, FIRING, 503, ()))),
            DeliveryRestored(CLOCK),
        ]
        assert names(store) == [b]


@pytest.mark.parametrize("owed", list(product([True, False], repeat=4)))
@pytest.mark.parametrize("kind", ["delivered", "failed"])
def test_every_refusal_has_the_place_of_its_report(
    medium: MemoryMedium, kind: str, owed: Sequence[bool]
) -> None:
    with opened(medium) as store:
        good = owing_and_well(store, "a", "b", "c", "d")
        reported = [
            name if its else firing("nobody", name.lsn)
            for name, its in zip(good, owed, strict=True)
        ]
        taken = [name for name, its in zip(good, owed, strict=True) if its]
        frame: port.ReportedDelivered | port.ReportedDeliveryFailed
        if kind == "delivered":
            frame = delivered(*map(sent, reported))
        else:
            frame = failures(*map(failed, reported))
        ack = Stream(store).take(frame)[-1]
        assert refused(ack) == not_owed(*(p for p, its in enumerate(owed, 1) if not its))
        if kind == "delivered":
            assert names(store) == [name for name in good if name not in taken]
        else:
            assert names(store) == good
            assert bool(store.problems()) == any(owed)


def test_a_frame_reported_again_is_refused_whole_and_writes_nothing(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b, c = owing(store, "a", "b", "c")
        frame = delivered(sent(a, ALICE), sent(b))
        assert refused(Stream(store).take(frame)[-1]) == []
        before = files(medium)
        # A new stream counts from 1 again, and is told the state from its beginning.
        news, ack = Stream(store).take(frame)
        assert news == Owed.Summary(1, c.lsn)
        assert refused(ack) == not_owed(1, 2)
        assert files(medium) == before
    with opened(medium := medium.crash()) as store:
        before = files(medium)
        ack = Stream(store).take(frame)[-1]
        assert refused(ack) == not_owed(1, 2)
        assert (files(medium), names(store)) == (before, [c])


def test_a_notification_named_twice_in_a_frame(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b = owing_and_well(store, "a", "b")
        stream = Stream(store)
        # A failure leaves it owed, so both reports are about something owed.
        ack = stream.take(failures(failed(a), failed(a)))[-1]
        assert refused(ack) == []
        # Delivered once, it is owed no more, and the second is a repetition.
        ack = stream.take(delivered(sent(a, ALICE), sent(b), sent(a, BOB)))[-1]
        assert refused(ack) == not_owed(3)
        *_, told, _ = facts(medium)
        assert [(one.name, one.receipts) for one in told.deliveries] == [(a, (ALICE,)), (b, ())]


def test_the_group_of_no_labels_and_no_group_are_two_names(medium: MemoryMedium) -> None:
    with opened(medium, [mem()]) as store:  # it groups by nothing
        lsn = store.append({"__name__": "mem"}, 1, 1.0)
        [name] = names(store)
        assert (name.group, name.lsn) == (Labels(()), lsn)
        closing = NotificationName(name.check, name.version, None, name.lsn)
        stream = Stream(store)
        assert refused(stream.take(delivered(sent(closing)))[-1]) == not_owed(1)
        assert refused(stream.take(failures(failed(closing)))[-1]) == not_owed(1)
        assert refused(stream.take(delivered(sent(name)))[-1]) == []
        assert store.owed == ()


def test_a_removed_check_s_closing_is_delivered_as_any_other(medium: MemoryMedium) -> None:
    with opened(medium, [cpu(), mem()]) as store:
        owing(store, "a")
    with opened(medium := medium.crash(), [mem()]) as store:
        [closing] = names(store)
        assert closing.group is None
        stream = Stream(store)
        *_, owed, ack = stream.take(delivered(sent(closing, ALICE)))
        assert (owed, refused(ack)) == (NOTHING_OWED, [])
        *_, told, _ = facts(medium)
        assert told == Delivered((Delivery(closing, Alert.State.OK, 500, (ALICE,)),))


# --- failed -------------------------------------------------------------------------------


def test_the_first_failure_opens_the_problem_and_a_delivery_closes_it(
    medium: MemoryMedium,
) -> None:
    with opened(medium) as store:
        a, b = owing_and_well(store, "a", "b")
        stream = Stream(store)
        assert stream.take(NO_REPORTS)[:-1] == [Owed.Summary(2, a.lsn)]
        answer = stream.take(failures(failed(b, at=601)))
        # What is owed did not change, so nothing is said of it.
        assert answer == [outage(medium, GONE, 601), Acknowledged(1, (), ())]
        assert [r.event for r in memory_events(copied(medium))][-1] == DeliveryFailed(
            "cpu", b.version, b.group, b.lsn, GONE, 601
        )
        before = files(medium)
        assert stream.take(failures(failed(a, at=602))) == [Acknowledged(2, (), ())]
        # One that is not owed is refused, beside one that is, and while the problem is open.
        [ack] = stream.take(failures(failed(firing("gone", a.lsn)), failed(b, at=603)))
        assert (up_to(ack), refused(ack)) == (4, not_owed(1))
        assert files(medium) == before
        closed = ProblemClosed(outage(medium).problem.id)
        assert stream.take(delivered(sent(a))) == [
            closed,
            Owed.Summary(1, b.lsn),
            Acknowledged(5, (), ()),
        ]
        # Another outage is another problem.
        [opened_again, _] = stream.take(failures(failed(b, at=604)))
        assert opened_again == outage(medium, GONE, 604)
        assert outage(medium).problem.id > closed.fact


def test_a_failure_of_nothing_owed_opens_no_problem(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        [a] = owing_and_well(store, "a")
        before = files(medium)
        stream = Stream(store)
        owed, ack = stream.take(failures(failed(firing("gone", a.lsn))))
        assert (owed, refused(ack)) == (Owed.Summary(1, a.lsn), not_owed(1))
        assert files(medium) == before


def test_of_the_failures_of_a_frame_the_first_owed_one_is_told(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        a, b = owing_and_well(store, "a", "b")
        stream = Stream(store)
        problem, _, ack = stream.take(
            failures(failed(firing("gone", a.lsn), 601), failed(b, 602), failed(a, 603))
        )
        assert problem == outage(medium, GONE, 602)
        assert refused(ack) == not_owed(1)


# --- numbers, and frames of nothing ---------------------------------------------------------


def test_a_frame_of_no_reports_says_the_state_and_writes_nothing(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        [a] = owing(store, "a")
        before = files(medium)
        for frame in (delivered(), failures()):
            stream = Stream(store)
            assert stream.take(frame) == [
                outage(medium),
                Owed.Summary(1, a.lsn),
                Acknowledged(0, (), ()),
            ]
            assert stream.take(frame) == [Acknowledged(0, (), ())]
        assert files(medium) == before


def test_the_numbers_run_across_the_kinds_of_a_stream(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        stream = Stream(store)

        def settled(
            frame: Samples | LabelledSamples | port.ReportedDelivered | port.ReportedDeliveryFailed,
        ) -> tuple[int, list[int]]:
            ack = stream.take(frame)[-1]
            assert isinstance(ack, Acknowledged)
            return ack.up_to, [refusal.place for refusal in ack.refused]

        assert settled(samples(("a", 1, 1.0), ("b", 1, 1.0))) == (2, [])
        a, b = names(store)
        assert settled(delivered(sent(a), sent(a), sent(firing("c", a.lsn)))) == (5, [2, 3])
        assert settled(delivered()) == (5, [])
        assert settled(failures(failed(a), failed(b))) == (7, [1])
        assert settled(failures()) == (7, [])
        assert settled(samples(("a", 2, 1.0), ("a", 1, 2.0))) == (9, [2])
        assert settled(delivered(sent(b))) == (10, [])
        # Another stream counts its own.
        assert up_to(Stream(store).take(delivered(sent(b)))[-1]) == 1


# --- the state, between streams ---------------------------------------------------------------


def test_a_problem_opens_before_another_closes_and_what_is_owed_comes_last(
    medium: MemoryMedium,
) -> None:
    # A check was quarantined since the sender was last told, and its own frame ends the
    # outage. Taken one by one, its frames never say that nothing is wrong.
    with opened(medium, [cpu(), Buggy()]) as store:
        sender, gateway = Stream(store), Stream(store)
        gateway.take(samples(("a", 1, 1.0), ("b", 1, 1.0)))
        a, b = names(store)
        sender.take(NO_REPORTS)
        gateway.take(samples(("a", 2, POISON)))
        assert names(store) == [a, b]
        *_, entry = [r for r in memory_events(copied(medium)) if holds(r, CheckQuarantined)]
        fact = entry.event
        assert isinstance(fact, CheckQuarantined)
        closed = outage(medium).problem.id
        assert sender.take(delivered(sent(a))) == [
            ProblemOpen(
                Problem(
                    entry.lsn,
                    "check_quarantined",
                    fact.identity,
                    entry.lsn,
                    fact.at,
                    fact.error,
                    fact.cause,
                ),
                0,
            ),
            ProblemClosed(closed),
            Owed.Summary(1, b.lsn),
            Acknowledged(1, (), ()),
        ]


def test_another_stream_hears_of_it_with_its_next_frame(medium: MemoryMedium) -> None:
    with opened(medium) as store:
        sender, gateway = Stream(store), Stream(store)
        gateway.take(samples(("a", 1, 1.0)))
        [a] = names(store)
        problem = outage(medium)
        assert sender.take(delivered(sent(a))) == [NOTHING_OWED, Acknowledged(1, (), ())]
        assert gateway.take(NO_REPORTS) == [
            ProblemClosed(problem.problem.id),
            NOTHING_OWED,
            Acknowledged(1, (), ()),
        ]


# --- what a frame writes ------------------------------------------------------------------------


def test_a_frame_is_one_write_however_many_reports_it_has() -> None:
    spy = PortSpy(MemoryMedium())
    with open_test_store(spy, [cpu()], down(), lambda: CLOCK) as store:
        owed = owing_and_well(store, *(f"h{i:03}" for i in range(300)))
        stream = Stream(store)

        def appends(frame: port.ReportedDelivered | port.ReportedDeliveryFailed) -> int:
            before = len(spy.changes)
            stream.take(frame)
            return sum(call.startswith("append wal/") for call in spy.changes[before:])

        assert appends(delivered(*map(sent, owed[:200]))) == 1
        assert appends(delivered(*map(sent, owed[:200]))) == 0
        assert appends(failures(*map(failed, owed))) == 1
        assert appends(failures(*map(failed, owed[200:]))) == 0
        assert appends(delivered(*map(sent, owed[200:]))) == 2  # and the DeliveryRestored
        assert store.owed == ()


def test_a_delivery_over_a_record_is_taken_as_one_fact(medium: MemoryMedium) -> None:
    # 16 receipts of the longest fields are 64 KiB alone, so each takes two records.
    receipts = [Receipt(f"{i:02}" + "x" * 1_022, *["y" * 1_024] * 3) for i in range(16)]
    with opened(medium) as store:
        owed = owing_and_well(store, "a", "b", "c")
        before = len(facts(medium))
        answer = Stream(store).take(delivered(*(sent(name, *receipts) for name in owed)))
        assert answer == [NOTHING_OWED, Acknowledged(3, (), ())]
        written = facts(medium)[before:]
        parts = [part for fact in written for part in fact.deliveries]
        assert [part.name for part in parts if part.last] == owed
        for name in owed:
            told = [receipt for part in parts if part.name == name for receipt in part.receipts]
            assert told == receipts
        [segment] = segments(medium)
        sizes = [
            len(payload)
            for _, rtype, payload in whole_records(medium, segment)
            if rtype == RecordType.DELIVERED
        ][1:]
        assert len(sizes) == len(written) > 3
        assert max(sizes) <= 65_536


# --- a delivery no record can hold ----------------------------------------------------------------

# Each letter is one report. `W` and `V` are two alerts whose names leave no room for the
# receipt they come with; `w` is the first of them with a small one. `a` and `b` fit, and
# `-` is owed by nobody. The digits are the answers: 0 is taken.
FRAMES = [
    ("W", [12]),
    ("Wab", [12, 0, 0]),
    ("aWb", [0, 12, 0]),
    ("abW", [0, 0, 12]),
    ("WV", [12, 12]),
    ("-W", [13, 12]),
    ("W-", [12, 13]),
    ("aW-b", [0, 12, 13, 0]),
    ("WaVb-", [12, 0, 12, 0, 13]),
    ("WW", [12, 12]),
    ("Ww", [12, 0]),
    ("Www", [12, 0, 13]),
    ("WwW", [12, 0, 13]),  # taken by then, so no longer owed, whatever its size
    ("wW", [0, 13]),
]


@pytest.mark.parametrize("in_outage", [False, True], ids=["well", "in an outage"])
@pytest.mark.parametrize(("frame", "answers"), FRAMES, ids=[frame for frame, _ in FRAMES])
def test_a_delivery_too_large_for_the_log_is_refused_alone(
    medium: MemoryMedium, frame: str, answers: list[int], *, in_outage: bool
) -> None:
    # The page allows it, so it ends neither the stream nor `ingest`. Code 13 would say that
    # it is not owed: the sender would be done, and nothing would say that it went out.
    medium = owed_wide(medium, wide=["W", "V"], narrow=["a", "b", "first"])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)
        # The first turn found the receiver down: this ends that outage.
        assert store.report_delivered([sent(name.pop("first"))]) == []
        large = Receipt(*["x" * 1_024] * 4)
        reports = {
            "W": sent(name["W"], large),
            "V": sent(name["V"], ALICE, large),
            "w": sent(name["W"], BOB),
            "a": sent(name["a"], large),
            "b": sent(name["b"]),
            "-": sent(firing("nobody", 1), large),
        }
        stream = Stream(store)
        stream.take(failures(failed(name["a"])) if in_outage else NO_REPORTS)
        problems, before, written = store.problems(), files(medium), len(facts(medium))
        assert len(problems) == in_outage
        answer = stream.take(delivered(*(reports[letter] for letter in frame)))
        taken = [reports[one] for one, code in zip(frame, answers, strict=True) if not code]
        assert refused(answer[-1]) == [(p, code) for p, code in enumerate(answers, 1) if code]
        assert up_to(answer[-1]) == len(frame) + in_outage
        told = {one.name for one in taken}
        assert set(names(store)) == set(name.values()) - told
        if not taken:
            assert len(answer) == 1
            assert files(medium) == before
            assert store.problems() == problems
            return
        assert answer[:-1] == [
            *(ProblemClosed(problem.id) for problem in problems),
            Owed.Summary(4 - len(told), min(one.lsn for one in {*name.values()} - told)),
        ]
        fact, *restored = facts(medium)[written:]
        assert [(one.name, one.receipts) for one in fact.deliveries] == [
            (one.name, one.receipts) for one in taken
        ]
        assert restored == [DeliveryRestored(CLOCK)] * in_outage


def test_a_delivery_too_large_is_refused_again_and_stays_owed_over_a_restart(
    medium: MemoryMedium,
) -> None:
    medium = owed_wide(medium, wide=["w"], narrow=["a"])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)
        large = Receipt(*["x" * 1_024] * 4)
        frame = delivered(sent(name["a"]), sent(name["w"], large))
        assert refused(Stream(store).take(frame)[-1]) == [(2, 12)]
        before = files(medium)
        for stream in (Stream(store), Stream(store)):
            assert refused(stream.take(frame)[-1]) == [(1, 13), (2, 12)]
        assert files(medium) == before
    with opened(medium := medium.crash(), [grouped()]) as store:
        before = files(medium)
        stream = Stream(store)
        problem = outage(medium)  # the turn after the start found the receiver down
        *news, ack = stream.take(frame)
        assert news == [problem, Owed.Summary(1, name["w"].lsn)]
        assert refused(ack) == [(1, 13), (2, 12)]
        assert (files(medium), names(store)) == (before, [name["w"]])
        # With receipts that fit it is taken, on the same stream.
        assert stream.take(delivered(sent(name["w"], ALICE))) == [
            ProblemClosed(problem.problem.id),
            NOTHING_OWED,
            Acknowledged(3, (), ()),
        ]


# The same letters, for failures: `W` and `V` have the longest error there can be, `w` is the
# first of them with a short one. The first that is taken opens the problem, and once it is
# open nothing more is written, so nothing more is too large.
FAILURES = [
    ("W", [12]),
    ("Wab", [12, 0, 0]),
    ("aW", [0, 0]),
    ("aWb", [0, 0, 0]),
    ("WV", [12, 12]),
    ("WVaW", [12, 12, 0, 0]),
    ("WW", [12, 12]),
    ("Ww", [12, 0]),
    ("wW", [0, 0]),
    ("-W", [13, 12]),
    ("W-", [12, 13]),
    ("W-a-V", [12, 13, 0, 13, 0]),
]


@pytest.mark.parametrize(("frame", "answers"), FAILURES, ids=[frame for frame, _ in FAILURES])
def test_a_failure_too_large_for_the_log_leaves_the_next_to_open_the_problem(
    medium: MemoryMedium, frame: str, answers: list[int]
) -> None:
    medium = owed_wide(medium, wide=["W", "V"], narrow=["a", "b", "first"])
    with opened(medium, [grouped()]) as store:
        name = by_host(store)
        assert store.report_delivered([sent(name.pop("first"))]) == []
        longest = ErrorValue("😀" * 128, "😀" * 512)
        of = {**name, "w": name["W"], "-": firing("nobody", 1)}
        reports = [
            failed(of[letter], 600 + at, longest if letter in "WV-" else GONE)
            for at, letter in enumerate(frame)
        ]
        stream = Stream(store)
        stream.take(NO_REPORTS)
        before, written = files(medium), len(facts(medium))
        *news, ack = stream.take(failures(*reports))
        assert refused(ack) == [(p, code) for p, code in enumerate(answers, 1) if code]
        assert up_to(ack) == len(frame)
        assert set(names(store)) == set(name.values())  # a failure settles nothing
        if 0 not in answers:
            assert (news, store.problems(), files(medium)) == ([], (), before)
            # Again, on a new stream: the same answer, as nothing changed.
            assert refused(Stream(store).take(failures(*reports))[-1]) == refused(ack)
            assert files(medium) == before
            return
        first = reports[answers.index(0)]
        assert news == [outage(medium, first.error, first.at)]
        [fact] = facts(medium)[written:]
        assert (fact.check, fact.version, fact.group, fact.lsn) == (
            first.name.check,
            first.name.version,
            first.name.group,
            first.name.lsn,
        )
        # Again: the problem is open now, and only what is not owed is refused.
        before = files(medium)
        ack = stream.take(failures(*reports))[-1]
        assert refused(ack) == not_owed(*(p for p, code in enumerate(answers, 1) if code == 13))
        assert files(medium) == before
