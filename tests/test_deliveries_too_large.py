"""How a store comes to owe a notification that no DELIVERED record has room to deliver.

What a stream answers then, whatever stands beside it in the frame, is in
tests/test_stream_deliveries.py. Here are the ways that lead to such a notification: from
samples alone, with a name that fills a record by itself, and with one that no frame of the
port holds either, which `deliver` must not wait behind.
"""

import pytest

from bench.memlog import MemoryEventLog
from gregoreo.facts.domain import Receipt
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.debounce import Samples
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.stream import Stream
from tests.delivering import delivering
from tests.medium_tools import files
from tests.restart_tools import down
from tests.stores import open_test_store, store_over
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
    series = CPU | wide(230)
    # Ten more that the series lacks, with an empty value each in the group: together they are
    # more than the labels of a series may be.
    group = [*wide(230), *(f"m{i:03}".ljust(255, "n") for i in range(10))]

    def second() -> Check:  # a new one for each start: a check holds its state
        return WideCheck("cpu", CPU, 0.9, debounce=Samples(2), independent_by=group)

    # A record holds the group once with room to spare, and not twice. So the sample that
    # both defines the series and fires is refused, and its alert is never owed.
    at_once = WideCheck("cpu", CPU, 0.9, independent_by=group)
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


@pytest.mark.parametrize(
    ("count", "length"),
    [(780, 254), (30_000, 6)],
    ids=["over a record", "over a frame of the port"],
)
def test_a_name_that_no_record_holds_is_never_owed(
    medium: MemoryMedium, count: int, length: int
) -> None:
    """An alert opens in the record of its sample alone, and a closing has no group. So what is
    owed has a name that fits a record, and nothing that no frame holds stands before others.
    A group has each label of `independent_by`, "" for one the series lacks."""
    labels = [f"l{n:05}".ljust(length, "x") for n in range(count)]
    wide_name = WideCheck("a", CPU, 0.9, independent_by=labels)
    with open_test_store(medium, [wide_name, Check("b", CPU, 0.9)]) as store:
        assert store.append_batch([(CPU, 1, 0.1)]).rejected == ()
        assert refusals(list(store.append_batch([(CPU, 2, 1.0)]).rejected)) == [(0, 12)]
        assert names(store) == []


def test_a_log_without_records_has_room_for_any() -> None:
    # The benchmarks' log. Did it refuse, a benchmark with deliveries would owe them all
    # and measure a queue that grows.
    with delivering(store_over(MemoryEventLog(), [cpu()]), down()) as store:
        [name] = owing(store, "a")
        assert [problem.kind for problem in store.problems()] == ["delivery_failed"]
        assert store.report_delivered([sent(name, *[LARGE] * 16)]) == []
        assert names(store) == []
        assert store.problems() == ()
