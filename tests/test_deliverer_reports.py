"""What `Deliverer` reports to `ingest`, when, and what an answer changes.

One turn at a time: `poll` reads the audit. With a portion in flight it reports that again,
once, and hands nothing on; without one it hands the next portion to the sink and reports
it. A portion is in flight until it is acknowledged. The other side is `MemoryReports`, held
to the real one by tests/test_reports_contract.py.
"""

import errno
import itertools
from collections.abc import Sequence

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.application.ports import Blamed
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import ErrorValue, Labels, Receipt
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks.base import Alert
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.port import Refusal, ReportedDelivered, ReportedDeliveryFailed
from gregoreo.facts.infrastructure.port_codec import encode
from tests.deliver_fakes import (
    NO_GROUP,
    RECEIPT,
    VERSION,
    Answer,
    MemoryReports,
    MemorySink,
    Report,
    ScriptedAuditSource,
    WallClock,
    removal,
    transition,
)
from tests.hypothesis_profiles import examples
from tests.port_serving import LIMIT
from tests.test_deliverer import A, B, delivered, quarantined, written

D = Deliverer.State
EIO = ErrorValue("OSError", "[Errno 5] Input/output error")


def hot(lsn: int) -> NotificationName:
    return NotificationName("hot", VERSION, NO_GROUP, lsn)


class World:
    """A `Deliverer` between fakes. `write` puts entries into the audit, for the next poll."""

    def __init__(self, *entries: AuditEntry, answers: Sequence[Answer] = ()) -> None:
        self.clock = WallClock()
        self._entries: list[AuditEntry] = []
        self.source = ScriptedAuditSource([])
        self.write(*entries)
        self.restart(*answers)

    def restart(self, *answers: Answer) -> None:
        """A new process: all it has is the audit."""
        self.source = ScriptedAuditSource([written(*self._entries)])
        self.sink, self.reports = MemorySink(), MemoryReports(*answers)
        self.deliverer = Deliverer(self.source, self.sink, self.reports, self.clock)

    def write(self, *entries: AuditEntry) -> None:
        # A poll that finds nothing uses up no script, so the next one finds this.
        self.source.polls.append(written(*entries, first=100 * len(self._entries)))
        self._entries += entries

    @property
    def told(self) -> list[int]:
        """The LSNs of what the sink was given."""
        return [told.lsn for _, told in self.sink.lines]

    @property
    def reported(self) -> list[list[int]]:
        """The LSNs of each frame, each try of one counted."""
        return [[name.lsn for name in names] for names in self.reports.told]

    def state(self) -> Deliverer.State:
        return self.deliverer.state

    def polls(self, times: int) -> list[int]:
        return [self.deliverer.poll() for _ in range(times)]

    def sends_take(self, ms: int) -> None:
        def sending() -> None:
            self.clock.now += ms

        self.sink.sending = sending


def test_what_went_out_is_reported_in_one_frame_and_is_owed_no_more() -> None:
    world = World(transition(10), transition(20, Alert.State.OK))
    world.sends_take(7)
    assert world.polls(3) == [2, 0, 0]
    assert world.told == [10, 20]
    # AT is when a notification had gone out, so the clock is read after each send.
    assert world.reports.frames == [
        ReportedDelivered(
            (
                ReportedDelivery(hot(10), 5_007, (RECEIPT,)),
                ReportedDelivery(hot(20), 5_014, (RECEIPT,)),
            )
        )
    ]
    assert world.state() is D.FOLLOWING


@pytest.mark.parametrize("receipts", [(), (RECEIPT,) * 16], ids=["nobody told", "sixteen"])
def test_every_receipt_the_sink_gave_is_reported(receipts: tuple[Receipt, ...]) -> None:
    world = World(removal(3))
    world.sink.receipts = list(receipts)
    assert world.polls(2) == [1, 0]
    name = NotificationName("hot", VERSION, None, 3)
    assert world.reports.frames == [ReportedDelivered((ReportedDelivery(name, 5_000, receipts),))]


# --- no acknowledgement ---------------------------------------------------------------------


def test_a_lost_acknowledgement_repeats_the_report_and_not_the_send() -> None:
    world = World(transition(10), transition(20, Alert.State.OK), answers=[None, None])
    assert world.polls(1) == [2]
    assert world.state() is D.REPORTING
    world.clock.now += 1_000  # a report says when it went out, not when it is reported
    assert world.polls(3) == [0, 0, 0]
    assert world.state() is D.FOLLOWING
    assert world.told == [10, 20]
    assert world.reported == [[10, 20]] * 3
    assert world.reports.frames == world.reports.frames[:1] * 3


def test_while_ingest_is_away_one_portion_waits_and_nothing_more_is_sent() -> None:
    world = World(transition(1), transition(2, group=B))
    world.reports.away = True
    assert world.polls(1) == [2]
    for lsn in range(10, 59):  # it still reads the audit, whose alerts wait
        world.write(transition(lsn))
        assert world.polls(1) == [0]
        assert world.state() is D.REPORTING
    assert (world.told, world.reported) == ([1, 2], [[1, 2]] * 50)  # one try a poll
    assert world.source.polled == 50
    world.reports.away = False
    assert world.polls(3) == [0, 49, 0]
    assert world.told == [1, 2, *range(10, 59)]
    assert world.reported[50:] == [[1, 2], [*range(10, 59)]]


# --- refusals: done with, for this run ------------------------------------------------------


@pytest.mark.parametrize("code", [13, 12, 1, 99], ids=["not owed", "too large", "odd", "unknown"])
def test_a_refused_report_is_done_with_until_the_next_start(code: int) -> None:
    world = World(*(transition(lsn) for lsn in (1, 2, 3)), answers=[(Refusal(2, code, "no"),)])
    assert world.polls(4) == [3, 0, 0, 0]
    assert (world.told, world.reported) == ([1, 2, 3], [[1, 2, 3]])
    assert world.state() is D.FOLLOWING
    # The audit shows the two that were accepted, and never the one refused.
    world.write(delivered(4, 1), delivered(5, 3))
    assert world.polls(2) == [0, 0]
    assert world.told == [1, 2, 3]
    world.restart((Refusal(1, code, "no"),))
    assert world.polls(3) == [1, 0, 0]
    assert world.told == [2]


# --- the audit meanwhile --------------------------------------------------------------------


@pytest.mark.parametrize("before", [True, False], ids=["before", "after"])
def test_a_delivered_the_audit_shows_around_the_acknowledgement_changes_nothing(
    *, before: bool
) -> None:
    # Before: `ingest` wrote it, and its acknowledgement was lost.
    world = World(transition(1), answers=[None, (Refusal(1, 13, "not owed"),)] if before else [])
    assert world.polls(1) == [1]
    world.write(delivered(2, 1), transition(3))
    assert world.polls(3) == ([0, 1, 0] if before else [1, 0, 0])
    assert world.told == [1, 3]
    assert world.reported == ([[1], [1], [3]] if before else [[1], [3]])


@pytest.mark.parametrize("closing", [True, False], ids=["a closing", "a quarantine"])
def test_what_is_superseded_in_flight_is_still_reported_as_it_went_out(*, closing: bool) -> None:
    world = World(transition(1, group=A), transition(2, group=B), answers=[None])
    assert world.polls(1) == [2]
    waiting = transition(3, group=A)  # superseded before its turn: never told
    world.write(waiting, removal(4) if closing else quarantined(4, failed_lsn=1))
    assert world.polls(3) == ([0, 1, 0] if closing else [0, 0, 0])
    assert world.told == ([1, 2, 4] if closing else [1, 2])
    assert world.reports.frames[1] == world.reports.frames[0]
    assert world.reported[2:] == ([[4]] if closing else [])


# --- portions -------------------------------------------------------------------------------


def test_250_owed_go_out_in_three_portions_each_after_the_one_before_is_acknowledged() -> None:
    world = World(*(transition(lsn) for lsn in range(250)), answers=[None, (), None, None])
    assert world.polls(8) == [100, 0, 100, 0, 0, 50, 0, 0]
    assert world.told == [*range(250)]
    first, second, third = [*range(100)], [*range(100, 200)], [*range(200, 250)]
    assert world.reported == [first, first, second, second, second, third]


@pytest.mark.parametrize("receipts", [0, 1, 16])
@pytest.mark.parametrize("size", [200, 20_000, 60_000])
def test_no_frame_is_over_the_page_s_limit_whatever_the_receipts(size: int, receipts: int) -> None:
    # `MemoryReports` encodes each frame, so one over the limit is an error here. The
    # receipts are the largest there can be, and known only once a notification went out.
    groups = [Labels.of({"l": "é" * (size // 2 - n % 7)}) for n in range(30)]
    world = World(*(transition(lsn, group=group) for lsn, group in enumerate(groups)))
    world.sink.receipts = [Receipt("é" * 512, "x" * 1_024, "é" * 512, "x" * 1_024)] * receipts
    counts = [told for told in world.polls(31) if told]
    assert world.told == [*range(30)]
    assert [lsn for frame in world.reported for lsn in frame] == [*range(30)]
    assert [len(frame) for frame in world.reported] == counts
    # Two of the widest with the most receipts take 2 * 125,664 bytes, within one frame.
    assert min(counts[:-1], default=30) >= 2


MOST = [Receipt(*["x" * 1_024] * 4)] * 16  # what the largest receipts take: 65,664 bytes


def _of(size: int) -> Labels:
    """A group with which a notification of "hot" takes `size` bytes in a frame: ABOUT and
    FACT, CHECK, VERSION, COUNT, five labels, AT and RECEIPT_COUNT."""
    rest = size - 9 - (2 + 3) - (2 + len(VERSION)) - 4 - 5 * (2 + 2 + 2) - 12
    values = [rest // 5] * 4 + [rest - 4 * (rest // 5)]
    return Labels.of({f"l{n}": "x" * value for n, value in enumerate(values)})


@pytest.mark.parametrize(("over", "frames"), [(0, [[1, 2]]), (1, [[1], [2]])], ids=["fits", "over"])
def test_two_fill_a_frame_to_its_last_byte_with_the_most_receipts(
    over: int, frames: list[list[int]]
) -> None:
    second = LIMIT - 4 - 2 * 65_664 - 30_000 + over
    world = World(transition(1, group=_of(30_000)), transition(2, group=_of(second)))
    world.sink.receipts = MOST
    world.polls(3)
    assert world.reported == frames
    if not over:
        assert len(encode(world.reports.frames[0])) == 8 + LIMIT


def test_one_that_waits_for_the_next_frame_is_not_overtaken_by_a_smaller_one() -> None:
    # The receipts of the first leave no room for the second, but would for the third.
    sizes = {1: 100_000, 2: 50_000, 3: 200}
    world = World(*(transition(lsn, group=_of(size)) for lsn, size in sizes.items()))
    world.sink.receipts = MOST
    assert world.polls(3) == [1, 2, 0]
    assert world.told == [1, 2, 3]
    assert world.reported == [[1], [2, 3]]


@settings(max_examples=examples(60), deadline=None)
@given(
    st.lists(st.sampled_from([200, 40_000, 65_000, 90_000, 130_812, 130_813]), max_size=9),
    st.integers(0, 16),
)
def test_a_portion_is_as_many_as_a_frame_holds_with_the_most_receipts(
    sizes: list[int], receipts: int
) -> None:
    world = World(*(transition(lsn, group=_of(size)) for lsn, size in enumerate(sizes)))
    world.sink.receipts = MOST[:receipts]
    world.polls(len(sizes) + 1)
    assert world.told == [*range(len(sizes))]
    assert [lsn for frame in world.reported for lsn in frame] == world.told
    for frame, after in itertools.pairwise(world.reported):
        taken = 4 + sum(sizes[lsn] + receipts * 4 * 1_026 for lsn in frame)
        assert taken + sizes[after[0]] + 65_664 > LIMIT  # one more might not have fitted


# --- a large name ---------------------------------------------------------------------------

# With the most receipts, a notification of so many bytes fills a frame to its last one: what
# is larger may go out, and then turn out to be too large to report.
WITH_THE_MOST = LIMIT - 4 - 65_664
WITH_ONE = LIMIT - 4 - (4 * 2 + 5 + 5 + 7 + 3)  # the largest that has room for RECEIPT


@pytest.mark.parametrize("large", [1, 2, 3])
@pytest.mark.parametrize(
    ("size", "receipts", "fits"),
    [
        (WITH_THE_MOST, MOST, True),
        (WITH_THE_MOST + 1, MOST, False),
        (WITH_THE_MOST + 1, [RECEIPT], True),
        (230_000, [RECEIPT], True),
        (WITH_ONE, [RECEIPT], True),
        (WITH_ONE + 1, [RECEIPT], False),
        (300_000, [RECEIPT], False),
    ],
)
def test_a_large_name_is_told_once_and_keeps_nothing_back(
    size: int, receipts: list[Receipt], large: int, *, fits: bool
) -> None:
    # `ingest` can owe one (tests/test_deliveries_too_large.py), and no record holds its
    # delivery. One that no frame holds either is as a refused one: done with in this run,
    # told again by the next, and owed in `ingest`, where /status says so.
    entries = [transition(lsn, group=_of(size if lsn == large else 200)) for lsn in (1, 2, 3)]
    world = World(*entries)
    world.sink.receipts = receipts
    assert sum(world.polls(6)) == 3
    assert world.told == [1, 2, 3]
    reported = [lsn for lsn in (1, 2, 3) if fits or lsn != large]
    assert [lsn for frame in world.reported for lsn in frame] == reported
    assert world.state() is D.FOLLOWING
    small = [lsn for lsn in (1, 2, 3) if lsn != large]
    world.write(*(delivered(10 + lsn, lsn, _of(200)) for lsn in small))
    world.restart()
    assert world.polls(3) == [1, 0, 0]
    assert world.told == [large]


@pytest.mark.parametrize(
    ("size", "told_of"), [(230_000, [[1]]), (LIMIT - 4, []), (300_000, [])], ids=str
)
def test_a_failed_send_of_a_large_name_raises_the_sink_s_error(
    size: int, told_of: list[list[int]]
) -> None:
    # The failure has the name too, and may fit no frame. What ends `deliver` is the sink.
    world = World(transition(1, group=_of(size)))
    world.sink.fail_after = 0
    with pytest.raises(OSError, match="Input/output error"):
        world.deliverer.poll()
    assert world.reported == told_of
    assert world.state() is D.FAILED


@pytest.mark.parametrize(("over", "told_of"), [(0, [[1]]), (1, [])], ids=["fits", "over"])
def test_a_failure_is_reported_if_it_fits_a_frame_to_its_last_byte(
    over: int, told_of: list[list[int]]
) -> None:
    class Błąd(Exception):
        pass

    def sending() -> None:
        raise Błąd("łącze")

    # Instead of a delivery's receipts it has the error's type, 6 bytes, and its message, 7.
    world = World(transition(1, group=_of(LIMIT - 4 - 6 - 7 + over)))
    world.sink.sending = sending
    with pytest.raises(Błąd):
        world.deliverer.poll()
    assert world.reported == told_of
    assert world.state() is D.FAILED


# --- a sink that fails ----------------------------------------------------------------------


def _failing(after: int, *answers: Answer) -> World:
    world = World(*(transition(lsn) for lsn in range(1, 6)), answers=answers)
    world.sink.fail_after = after
    return world


OUT = ReportedDelivered(tuple(ReportedDelivery(hot(lsn), 5_000, (RECEIPT,)) for lsn in (1, 2)))
FAILED = ReportedDeliveryFailed((ReportedFailure(hot(3), 5_000, EIO),))


@pytest.mark.parametrize(
    ("answers", "frames"),
    [
        ([], [OUT, FAILED]),
        ([(Refusal(2, 13, "not owed"),), (Refusal(1, 12, "too large"),)], [OUT, FAILED]),
        ([(), None], [OUT, FAILED]),
        # The process is about to end, and each try may take the whole deadline.
        ([None], [OUT]),
    ],
    ids=["accepted", "refused", "the failure unanswered", "nothing answered"],
)
def test_a_sink_that_fails_ends_deliver_with_what_went_out_reported_first(
    answers: list[Answer], frames: list[Report]
) -> None:
    world = _failing(2, *answers)
    with pytest.raises(OSError, match="Input/output error") as raised:
        world.deliverer.poll()
    assert raised.value.errno == errno.EIO
    assert world.told == [1, 2, 3]  # the third is the line whose sync failed
    assert world.reports.frames == frames
    assert world.state() is D.FAILED


def test_a_sink_that_fails_at_once_reports_only_the_failure() -> None:
    world = _failing(0)
    world.sends_take(7)
    with pytest.raises(OSError, match="Input/output error"):
        world.deliverer.poll()
    failure = ReportedFailure(hot(1), 5_007, EIO)  # as of when it had failed
    assert world.reports.frames == [ReportedDeliveryFailed((failure,))]


def test_a_receipt_that_cannot_be_made_is_a_failed_send() -> None:
    # The page has 1,024 bytes for a field, and a sink makes its receipt after it sent. So it
    # did go out: `ingest` hears why it is not delivered, the next start tells it again, and
    # this run does not tell it for ever.
    world = World(transition(1), transition(2))

    def sending() -> None:
        if world.told == [1]:
            Receipt("alice", "webhook", "h" * 1_025)

    world.sink.sending = sending
    with pytest.raises(ValueError, match="1025 bytes"):
        world.deliverer.poll()
    [out, failed] = world.reports.frames
    assert world.reported == [[1], [2]]
    assert isinstance(out, ReportedDelivered)
    assert isinstance(failed, ReportedDeliveryFailed)
    assert failed.failures[0].error.type == "ValueError"
    assert world.state() is D.FAILED


def test_more_receipts_than_a_report_can_have_are_a_failed_send() -> None:
    world = World(transition(1), transition(2), transition(3))

    def sending() -> None:
        world.sink.receipts = [RECEIPT] * (17 if world.told == [1] else 16)

    world.sink.sending = sending
    with pytest.raises(ValueError, match="17 receipts"):
        world.deliverer.poll()
    assert (world.told, world.reported) == ([1, 2], [[1], [2]])
    failed = world.reports.frames[-1]
    assert isinstance(failed, ReportedDeliveryFailed)
    assert failed.failures[0].error.type == "ValueError"
    assert world.state() is D.FAILED


def test_the_end_of_the_process_in_the_middle_of_a_send_is_no_failed_send() -> None:
    # SystemExit and the like say nothing about the sink. So nobody is told of a failure, and
    # nothing holds up the end.
    world = World(transition(1))

    def sending() -> None:
        raise SystemExit(3)

    world.sink.sending = sending
    with pytest.raises(SystemExit):
        world.deliverer.poll()
    assert (world.told, world.reports.frames) == ([], [])
    assert world.state() is D.FOLLOWING


# --- a frame that `ingest` blames -----------------------------------------------------------


@pytest.mark.parametrize("tries", [1, 3], ids=["at once", "on a later stream"])
def test_a_blamed_frame_fails_deliver_and_is_not_done_with(tries: int) -> None:
    answers: list[Answer] = [*[None] * (tries - 1), Blamed("a bug")]
    world = World(transition(1), answers=answers)
    world.polls(tries - 1)
    with pytest.raises(Blamed, match="a bug"):
        world.deliverer.poll()
    assert (world.told, world.reported) == ([1], [[1]] * tries)
    assert world.state() is D.FAILED
    world.restart()
    assert world.polls(2) == [1, 0]


def test_a_blamed_report_of_a_failure_fails_deliver_too() -> None:
    world = _failing(0, Blamed("a bug"))
    with pytest.raises((Blamed, OSError)):
        world.deliverer.poll()
    assert world.state() is D.FAILED


# --- the end --------------------------------------------------------------------------------


@pytest.mark.parametrize("answer", [(), None], ids=["acknowledged", "not"])
def test_a_stop_reports_what_is_in_flight_once_more(answer: Answer) -> None:
    world = World(transition(1), answers=[None, None, answer])
    assert world.polls(2) == [1, 0]
    world.write(transition(2))
    world.deliverer.stop()
    assert world.state() is D.STOPPED
    assert (world.told, world.reported) == ([1], [[1]] * 3)


@pytest.mark.parametrize("polls", [0, 1])
def test_a_stop_with_nothing_in_flight_reports_nothing_more(polls: int) -> None:
    world = World(transition(1))
    world.polls(polls)
    world.deliverer.stop()
    assert world.state() is D.STOPPED
    assert (world.told, world.reported) == ([1] * polls, [[1]] * polls)


def test_a_frame_blamed_at_the_stop_fails_deliver() -> None:
    world = World(transition(1), answers=[None, Blamed("a bug")])
    world.polls(1)
    with pytest.raises(Blamed, match="a bug"):
        world.deliverer.stop()
    assert world.state() is D.FAILED


@pytest.mark.parametrize("final", [D.STOPPED, D.FAILED])
def test_after_its_end_nothing_is_read_told_or_reported(final: Deliverer.State) -> None:
    world = World(transition(1), answers=[None, None if final is D.STOPPED else Blamed("a bug")])
    world.polls(1)
    if final is D.STOPPED:
        world.deliverer.stop()
    else:
        with pytest.raises(Blamed):
            world.deliverer.poll()
    polled = world.source.polled
    for call in (world.deliverer.poll, world.deliverer.stop):
        with pytest.raises(IllegalTransition):
            call()
    assert (world.state(), world.source.polled) == (final, polled)
    assert (world.told, world.reported) == ([1], [[1], [1]])


def test_damage_in_the_audit_is_raised_once_all_before_it_is_told_and_reported() -> None:
    world = World(*(transition(lsn) for lsn in range(150)), answers=[None, None])
    world.source.problem_after = 1
    assert world.polls(3) == [100, 0, 0]  # not while `ingest` is away
    with pytest.raises(AuditDamaged, match="scripted"):
        world.deliverer.poll()
    assert world.told == [*range(150)]
    assert world.reported == [[*range(100)]] * 3 + [[*range(100, 150)]]
    assert world.state() is D.FAILED
