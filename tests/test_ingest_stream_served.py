"""The gateway's stream against a real `ingest`: a store behind a `PortServer`, in turn on
the test's own thread (tests/gateway_peers.py, `Served`).

What is written is read back from the log, and compared with what the test sent or with a
second store that took the same samples by `append_batch`.
"""

from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest

from gregoreo.facts.domain import DomainEvent, ScrapingLeaderChanged, SeriesDefined
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import LabelledSamples, Samples
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.gateway.application.ingest_stream import (
    Accepted,
    Known,
    Outcome,
    SomeRefused,
    Unknown,
    Unsettled,
)
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.gateway_peers import Served
from tests.port_client import socket_directory
from tests.port_serving import AT, port_store, written
from tests.stores import events_from, log_of

type Pairs = tuple[tuple[str, str], ...]
type Sent = tuple[Pairs, int, float]

SCRAPERS = ScrapersConfig(failover_timeout_ms=6)
NAME = ("__name__", "cpu")
A: Pairs = (NAME, ("host", "a"))
B: Pairs = (NAME, ("host", "b"))


def _scraped(replica: str, host: str = "a", cluster: str = "eu") -> Pairs:
    return (NAME, ("host", host), ("gregoreo_cluster", cluster), ("__replica__", replica))


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def served(path: Path) -> Iterator[Served]:
    with Served(path) as ingest:
        yield ingest


def _events(store: TimeSeriesStore) -> list[DomainEvent]:
    return [recorded.event for recorded in events_from(log_of(store))]


def _batched(
    requests: Sequence[Sequence[Sent]], scrapers: ScrapersConfig | None = None
) -> list[DomainEvent]:
    """The log of a store that took each request as one batch, in the sender's order."""
    with port_store(scrapers=scrapers) as store:
        for request in requests:
            store.append_batch([(dict(labels), time, value) for labels, time, value in request])
        return _events(store)


def _kinds(served: Served) -> list[type]:
    return [type(frame) for frame in served.frames]


def test_labels_then_ids_write_what_the_same_batches_do(served: Served) -> None:
    requests = [[(A, t, 1.0), (B, t, 2.0), (A, t + 5, 3.0)] for t in (10, 20, 30)]
    for request in requests:
        assert served.gateway.settle(request) == Accepted()
    assert _kinds(served) == [LabelledSamples, Samples, Samples]
    assert served.connects == 1
    assert _events(served.store) == _batched(requests)


def test_one_series_spelled_two_ways_keeps_the_sender_s_order(served: Served) -> None:
    one: Pairs = (("__name__", "m"), ("b", "2"), ("a", "1"))
    other: Pairs = (("__name__", "m"), ("a", "1"), ("b", "2"))
    assert served.gateway.settle([(other, 1_000, 1.0)]) == Accepted()
    # Only the second spelling has an id. Sent apart, by id and first, its sample would
    # make the good one before it late.
    assert served.gateway.settle([(one, 2_000, 2.0), (other, 3_000, 3.0)]) == Accepted()
    assert [(time, value) for _, time, value in written(served.store)] == [
        (1_000, 1.0),
        (2_000, 2.0),
        (3_000, 3.0),
    ]


@pytest.mark.parametrize("fresh", [True, False], ids=["a new series", "all known"])
def test_interleaved_replicas_elect_the_leader_a_batch_does(path: Path, *, fresh: bool) -> None:
    x, y = _scraped("x"), _scraped("y")
    requests: list[list[Sent]] = [
        [(x, 10, 1.0), (y, 10, 1.5)],
        # x is silent for longer than the timeout, y takes over; then x is back, too soon.
        [(x, 11, 2.0), (y, 12, 2.5), (y, 20, 3.5), (x, 21, 3.0), (y, 22, 4.5), (x, 40, 4.0)],
    ]
    if fresh:
        requests[1].insert(3, (_scraped("x", host="new"), 20, 0.0))
    with Served(path, scrapers=SCRAPERS) as ingest:
        for request in requests:
            assert ingest.gateway.settle(request) == Accepted()
        assert _kinds(ingest) == [LabelledSamples, LabelledSamples if fresh else Samples]
        events = _events(ingest.store)
    assert events == _batched(requests, scrapers=SCRAPERS)
    leaders = [e.leader for e in events if isinstance(e, ScrapingLeaderChanged)]
    assert leaders == ["x", "y", "x"]


def test_a_dropped_series_is_unsettled_once_and_then_written_anew(served: Served) -> None:
    served.gateway.settle([(A, 10, 1.0), (B, 10, 1.0)])
    served.store.drop_series({"host": "a"}, "a test")
    request = [(A, 20, 2.0), (B, 20, 2.0)]
    assert isinstance(served.gateway.settle(request), Unsettled)
    assert served.gateway.settle(request) == Accepted()
    assert _kinds(served) == [LabelledSamples, Samples, LabelledSamples]
    # B's sample was written the first time, and only then.
    assert written(served.store)[2:] == [("b", 20, 2.0), ("a", 20, 2.0)]


# A sample `ingest` refuses for each code of the page that samples can get, but 11 and 14.
# With scrapers configured, and a retention of 100 s that ends 1 s ahead of the clock.
_REFUSED: dict[int, Sent] = {
    1: ((("host", "a"),), AT, 1.0),
    2: ((*A, ("host", "b")), AT, 1.0),
    3: ((*A, ("long", "x" * 256)), AT, 1.0),
    4: ((*A, *((f"n{i}", "v") for i in range(254))), AT, 1.0),
    5: ((*A, ("__replica__", "x")), AT, 1.0),
    6: ((*A, ("gregoreo_cluster", "eu")), AT, 1.0),
    7: (B, AT - 5, 1.0),
    8: (B, AT, 9.0),
    9: (A, AT - 100_001, 1.0),
    10: (A, AT + 1_001, 1.0),
    # 130 labels of 510 bytes: over a record's 65,536, each of them allowed.
    12: ((*A, *((f"{i:03}".ljust(255, "n"), "v" * 255) for i in range(130))), AT, 1.0),
}


def _refused(outcome: Outcome) -> list[int]:
    """The indices refused, each told with `ingest`'s own words."""
    assert isinstance(outcome, SomeRefused)
    assert all(text for _, text in outcome.reasons)
    return [index for index, _ in outcome.reasons]


@pytest.mark.parametrize("code", _REFUSED)
def test_each_refusal_has_the_index_of_its_sample(path: Path, code: int) -> None:
    good: list[Sent] = [(B, AT, 1.0), (_scraped("x", host="c"), AT, 1.0)]
    retention = Retention(ttl_ms=100_000, future_margin_ms=1_000)
    with Served(path, scrapers=SCRAPERS, retention=retention) as ingest:
        outcome = ingest.gateway.settle([*good, _REFUSED[code], (A, AT + 1, 2.0), _REFUSED[code]])
        assert _refused(outcome) == [2, 4]
        assert written(ingest.store) == [("b", AT, 1.0), ("c", AT, 1.0), ("a", AT + 1, 2.0)]


def test_a_refused_time_has_the_index_of_its_sample(served: Served) -> None:
    # Code 11 needs an `ingest` without a retention: with one, a time below 0 is too old.
    assert _refused(served.gateway.settle([(A, 1, 1.0), (B, -1, 1.0), (A, 2, 1.0)])) == [1]


def test_a_request_of_several_frames_is_one_request(served: Served) -> None:
    # 24 bytes of labels, so 16,382 samples fill the first frame: 32 + 16 * 16,382. The
    # one refused, another value at a time already written, is in the second.
    request = [(A, time, 1.0) for time in range(16_384)]
    assert _refused(served.gateway.settle([*request, (A, 5, 9.0)])) == [16_384]
    assert [
        sum(len(s.samples) for s in f.series)
        for f in served.frames
        if isinstance(f, LabelledSamples)
    ] == [16_382, 3]
    assert [time for _, time, _ in written(served.store)] == list(range(16_384))


# --- `ingest` stops, dies, hangs ---------------------------------------------------------


def test_a_restart_between_two_requests_costs_nobody_anything(served: Served) -> None:
    served.gateway.settle([(A, 10, 1.0)])
    served.stop()
    served.start()
    assert served.gateway.settle([(A, 20, 2.0)]) == Accepted()
    assert _kinds(served) == [LabelledSamples, LabelledSamples]
    assert written(served.store) == [("a", 10, 1.0), ("a", 20, 2.0)]
    assert served.connects == 2


def test_another_scrapers_config_after_a_restart_meets_no_older_id(path: Path) -> None:
    # Without scrapers the replica label is one like any other, so the same labels name
    # one series before the restart and another one after it.
    x = _scraped("x")
    with Served(path) as ingest:
        ingest.gateway.settle([(x, 10, 1.0)])
        ingest.stop()
        ingest.start(scrapers=SCRAPERS)
        assert ingest.gateway.settle([(x, 20, 2.0)]) == Accepted()
        assert ingest.gateway.settle([(x, 30, 3.0)]) == Accepted()
        names = [
            dict(e.labels.pairs) for e in _events(ingest.store) if isinstance(e, SeriesDefined)
        ]
    assert names == [dict(x), dict(x[:3])]


def test_a_resend_after_a_lost_acknowledgement_writes_nothing_twice(served: Served) -> None:
    served.gateway.settle([(A, 10, 1.0)])
    served.dies_before_it_acknowledges()
    request = [(A, 20, 2.0), (A, 30, 3.0)]
    assert isinstance(served.gateway.settle(request), Unsettled)
    assert isinstance(served.gateway.settle(request), Unsettled)  # nobody listens
    assert isinstance(served.gateway.state(), Unknown)
    served.start()
    assert written(served.store) == [("a", 10, 1.0), ("a", 20, 2.0), ("a", 30, 3.0)]
    assert served.gateway.settle(request) == Accepted()
    assert written(served.store) == [("a", 10, 1.0), ("a", 20, 2.0), ("a", 30, 3.0)]


def test_an_ingest_that_hangs_is_left_and_found_again(served: Served) -> None:
    served.gateway.settle([(A, 10, 1.0)])
    served.meanwhile = lambda: None
    assert isinstance(served.gateway.settle([(A, 20, 2.0)]), Unsettled)
    assert isinstance(served.gateway.state(), Unknown)
    served.meanwhile = served.loop.settle
    # It takes up the frame of the stream that was left, and the sender's repeat of it.
    assert served.gateway.state() == Known((), Owed.Summary(0, 0), waited=None, overdue=False)
    assert served.gateway.settle([(A, 20, 2.0)]) == Accepted()
    assert written(served.store) == [("a", 10, 1.0), ("a", 20, 2.0)]
    served.loop.settle()
    assert served.loop.connections == 1
