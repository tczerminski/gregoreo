"""How a store comes to owe a notification that no DELIVERED record has room to deliver.

What a stream answers then, whatever stands beside it in the frame, is in
tests/test_stream_deliveries.py. Here are the ways that lead to such a notification: from
samples alone, with a name that fills a record by itself, and with one that no frame of the
port holds either, which `deliver` must not wait behind.
"""

import pytest

from bench.memlog import MemoryEventLog
from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.application.deliverer import Deliverer
from gregoreo.facts.domain import Receipt
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.debounce import Samples
from gregoreo.facts.domain.port import Acknowledged
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import encode
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream
from tests.deliver_fakes import MemorySink, Report, WallClock
from tests.delivering import delivering
from tests.medium_tools import files
from tests.port_serving import LIMIT
from tests.restart_tools import down
from tests.stores import open_test_store
from tests.test_reported_deliveries import ALICE, cpu, names, opened, owing, refusals, sent
from tests.test_stream_deliveries import delivered, refused, up_to
from tests.wide_check import WideCheck

LARGE = Receipt(*["x" * 1_024] * 4)  # the largest there is
CPU = {"__name__": "cpu"}


def wide(count: int) -> dict[str, str]:
    """`count` labels of 263 bytes each in a record: two strings, each behind its length."""
    return {f"l{i:03}": "v" * 255 for i in range(count)}


@pytest.fixture
def medium() -> MemoryMedium:
    return MemoryMedium()


def test_samples_alone_lead_to_a_delivery_too_large_for_the_log(medium: MemoryMedium) -> None:
    group = wide(240)
    series = CPU | group

    def second() -> Check:  # a new one for each start: a check holds its state
        return WideCheck("cpu", CPU, 0.9, debounce=Samples(2), independent_by=list(group))

    # A record holds the group once with room to spare, and not twice. So the sample that
    # both defines the series and fires is refused, and its alert is never owed.
    at_once = WideCheck("cpu", CPU, 0.9, independent_by=list(group))
    with opened(MemoryMedium(), [at_once]) as store:
        assert refusals(list(store.append_batch([(series, 1, 1.0)]).rejected)) == [(0, 12)]
        assert names(store) == []
    # With a debounce the series is defined by the first sample and the second one fires.
    with opened(medium, [second()]) as store:
        for time in (1, 2):
            assert names(store) == []
            assert store.append_batch([(series, time, 1.0)]).rejected == ()
        [name] = names(store)
        before = files(medium)
        [*_, ack] = Stream(store).take(delivered(sent(name, LARGE)))
        assert (refused(ack), up_to(ack)) == ([(1, 12)], 1)
        assert (files(medium), names(store)) == (before, [name])
    with opened(medium.crash(), [second()]) as store:
        assert names(store) == [name]
        stream = Stream(store)
        assert refused(stream.take(delivered(sent(name, LARGE)))[-1]) == [(1, 12)]
        assert refused(stream.take(delivered(sent(name, ALICE)))[-1]) == []
        assert names(store) == []


def test_a_name_that_fills_a_record_is_refused_with_no_receipts_too(medium: MemoryMedium) -> None:
    group = wide(248) | {"m": "v" * 5}
    with opened(medium, []) as store:
        assert store.append_batch([(CPU | group, 1, 1.0)]).rejected == ()
    # From the layout (gregoreo/facts/docs/formats.md, "The DELIVERED record"): COUNT, the
    # head, the check, its version of 16, the group, RECEIPT_COUNT.
    rest = 4 + 19 + 2 + (2 + 16) + (4 + 248 * 263 + 2 + 1 + 2 + 5) + 2
    fits = 65_536 - rest
    checks = [
        WideCheck("c" * size, CPU, 0.9, independent_by=list(group)) for size in (fits, fits + 1)
    ]
    with open_test_store(medium.crash(), checks) as store:  # nobody reports a failure of `over`
        full, over = sorted(names(store), key=lambda name: len(name.check))
        # The smallest receipt is four empty strings, and `full` has no room for it.
        empty = Receipt("", "", "")
        reports = [sent(over), sent(over, empty), sent(full, empty)]
        assert refusals(store.report_delivered(reports)) == [(0, 12), (1, 12), (2, 12)]
        assert store.report_delivered([sent(full)]) == []
        assert names(store) == [over]


@pytest.mark.parametrize(
    ("count", "length", "over_a_frame"),
    [(780, 254, False), (30_000, 6, True)],
    ids=["no room for the most receipts", "over a frame"],
)
def test_a_name_no_record_bounds_can_be_owed_and_keeps_no_other_back(
    medium: MemoryMedium, count: int, length: int, *, over_a_frame: bool
) -> None:
    # A group has each label of `independent_by`, "" for one the series lacks, and what a new
    # config finds firing is announced in the audit alone. So no record bounds the name.
    with opened(medium, []) as store:
        assert store.append_batch([(CPU, 1, 1.0)]).rejected == ()
    labels = [f"l{n:05}".ljust(length, "x") for n in range(count)]
    checks = [WideCheck("a", CPU, 0.9, independent_by=labels), Check("b", CPU, 0.9)]
    with open_test_store(medium, checks) as store:
        huge, small = names(store)
        assert (huge.check, small.check) == ("a", "b")
        # COUNT, then a report: ABOUT and FACT, CHECK, VERSION, COUNT and the labels, AT and
        # RECEIPT_COUNT (gregoreo/facts/docs/port.md, "DELIVERED").
        size = 4 + 9 + (2 + 1) + (2 + 16) + 4 + count * (2 + length + 2) + 12
        assert size > LIMIT - 16 * 4 * (2 + 1_024)  # the most receipts have no room
        assert (size > LIMIT) is over_a_frame
        sink, stream = MemorySink(), Stream(store)

        class Port:
            def settle(self, frame: Report) -> bool:
                encode(frame)  # a ValueError for one over the limit
                [*_, ack] = stream.take(frame)
                assert isinstance(ack, Acknowledged)
                return True

        source = FollowedAudit(AuditFollower(medium))
        deliverer = Deliverer(source, sink, Port(), WallClock())
        for _ in range(4):
            deliverer.poll()
        assert [told.check for _, told in sink.lines] == ["a", "b"]
        assert names(store) == [huge]


def test_a_log_without_records_has_room_for_any() -> None:
    # The benchmarks' log. Did it refuse, a benchmark with deliveries would owe them all
    # and measure a queue that grows.
    with delivering(TimeSeriesStore(MemoryEventLog(), [cpu()]), down()) as store:
        [name] = owing(store, "a")
        assert [problem.kind for problem in store.problems()] == ["delivery_failed"]
        assert store.report_delivered([sent(name, *[LARGE] * 16)]) == []
        assert names(store) == []
        assert store.problems() == ()
