"""Requests through the gateway's stream, and the same ones by `append_batch`, leave the
same samples.

The subject is an `IngestStream` before a real `ingest` (tests/gateway_peers.py), which is
restarted, loses series and is cut off, between two requests or in the middle of one. Its
sender does what a sender of remote write does: an unsettled request is sent again, whole,
until it is settled. The twin is a store that takes each request once, as one batch, in the
sender's order. So whatever the gateway does with ids, labels and dead streams, each
sample is in the log as often as in the twin's: once, under its own series, in order.
"""

import shutil
import tempfile
from pathlib import Path
from typing import override

from hypothesis import event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine

from gregoreo.facts.domain import Labels, SampleAppended, SeriesDefined
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import LabelledSamples
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.gateway.application.ingest_stream import (
    Accepted,
    Known,
    Outcome,
    SomeRefused,
    Unsettled,
)
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.drawn_types import initialize, rule
from tests.gateway_peers import Served
from tests.hypothesis_profiles import examples
from tests.port_serving import port_store
from tests.stores import events_from, log_of

type Pairs = tuple[tuple[str, str], ...]
type Drawn = tuple[str, str, bool, int, float]  # host, sender, other spelling, time, value

# No failover in a run's few hundred ms. A request that brings one is not the same sent
# twice: a sample its replica sent before it led is left out the first time, and is the
# leader's own the second. That is `ingest`'s rule, for batches as for frames, and no
# doing of the gateway's; tests/test_ingest_stream_served.py has a failover sent once.
SCRAPERS = ScrapersConfig(failover_timeout_ms=1_000_000)
_NEVER = 2**63  # a time no frame can carry
_REQUEST = st.lists(
    st.tuples(
        st.sampled_from(["h0", "h1", "h2"]),
        st.sampled_from(["", "", "a", "a", "b"]),
        st.booleans(),
        st.sampled_from([0, 0, 0, 0, 0, 1, 1, 2, -1, -5, _NEVER]),
        st.sampled_from([1.0, 1.0, 1.0, 2.0]),
    ),
    min_size=1,
    max_size=8,
)


def _labels(host: str, sender: str, *, other: bool) -> Pairs:
    """A host's series as a sender spells it: in either order, with an empty value or not."""
    pairs: Pairs = (("__name__", "cpu"), ("host", host))
    if sender:
        pairs = (*pairs, ("gregoreo_cluster", "eu"), ("__replica__", sender))
    return (("zone", ""), *reversed(pairs)) if other else pairs


def _series(store: TimeSeriesStore) -> list[tuple[Labels, list[tuple[int, float]]]]:
    """Every series the log ever defined, in that order, with its samples as written. Not
    by id: a series that was dropped and came back is there twice."""
    found: dict[int, tuple[Labels, list[tuple[int, float]]]] = {}
    for recorded in events_from(log_of(store)):
        match recorded.event:
            case SeriesDefined(series_id, labels):
                found[series_id] = labels, []
            case SampleAppended(series_id, sample):
                found[series_id][1].append((sample.timestamp, sample.value))
            case _:
                pass
    return list(found.values())


class GatewayIsABatch(RuleBasedStateMachine):
    def __init__(self) -> None:
        super().__init__()
        self.directory = Path(tempfile.mkdtemp(prefix="port", dir="/tmp"))
        self.now = 1_000

    @initialize(scrapers=st.sampled_from([SCRAPERS, None]), spellings=st.booleans())
    def start(self, scrapers: ScrapersConfig | None, *, spellings: bool) -> None:
        """A run has series spelled two ways, or series that are dropped, not both.

        With both, a batch is not matched: one spelling can hold the id of the dropped
        series and the other the id of the new one. A request of both by id then writes
        the second one's sample before the first one's goes again with its labels, and
        that is late. The gateway cannot see it: only `ingest` knows they are one series."""
        self.scrapers = scrapers
        self.spellings = spellings
        self.served = Served(self.directory / "port", scrapers=scrapers)
        self.twin = port_store(scrapers=scrapers)

    def _settled(self, request: list[tuple[Pairs, int, float]]) -> Outcome:
        """The last answer to a sender that repeats what is unsettled."""
        dropped = 0
        while isinstance(outcome := self.served.gateway.settle(request), Unsettled):
            event("a request sent again")
            if self.served.stopped:
                self.served.start(scrapers=self.scrapers)
            else:
                # `ingest` lives, so a dropped series is why, and once is enough.
                dropped += 1
                assert dropped == 1
                event("a dropped series sent by its id")
        return outcome

    def _send(self, drawn: list[Drawn], later: int) -> None:
        self.now += later
        request = [
            (
                _labels(host, sender, other=other and self.spellings),
                time if time == _NEVER else self.now + time,
                value,
            )
            for host, sender, other, time, value in drawn
        ]
        outcome = self._settled(request)
        places = [i for i, (_, time, _) in enumerate(request) if time != _NEVER]
        result = self.twin.append_batch(
            [({n: v for n, v in request[i][0] if v}, *request[i][1:]) for i in places]
        )
        refused = {i for i in range(len(request)) if i not in places}
        refused |= {places[index] for index, _ in result.rejected}
        if refused:
            assert isinstance(outcome, SomeRefused)
            assert sorted(index for index, _ in outcome.reasons) == sorted(refused)
        else:
            assert outcome == Accepted()
        assert _series(self.served.store) == _series(self.twin)
        if places:
            labelled = isinstance(self.served.frames[-1], LabelledSamples)
            event("a request with labels" if labelled else "a request by id")

    @rule(drawn=_REQUEST, later=st.sampled_from([0, 1, 1, 2, 7]))
    def send(self, drawn: list[Drawn], later: int) -> None:
        self._send(drawn, later)

    @rule()
    def scrape(self) -> None:
        """Every series of every sender in both spellings: without it few requests are of
        known series alone. One spelling's samples are the other's again."""
        every = [
            (f"h{n}", who, other, 0, 1.0)
            for n in range(3)
            for who in ("", "a", "b")
            for other in (False, True)
        ]
        self._send(every, 1)

    @rule(drawn=_REQUEST)
    def send_to_one_that_dies(self, drawn: list[Drawn]) -> None:
        """`ingest` writes the request and stops with the acknowledgement unsent."""
        assert isinstance(self.served.gateway.state(), Known)  # connected
        self.served.dies_before_it_acknowledges()
        connects = self.served.connects
        self._send(drawn, 1)
        if self.served.connects > connects:
            event("died before it acknowledged")
        else:
            # No frame could carry any of the request, so `ingest` never had it.
            self.served.lives_on()

    @rule(drawn=_REQUEST)
    def send_to_one_that_is_gone(self, drawn: list[Drawn]) -> None:
        """`ingest` stops before it reads the request."""
        assert isinstance(self.served.gateway.state(), Known)
        connects, self.served.meanwhile = self.served.connects, self.served.stop
        self._send(drawn, 1)
        if self.served.connects == connects:
            self.served.lives_on()

    @rule()
    def restart(self) -> None:
        self.served.stop()
        self.served.start(scrapers=self.scrapers)

    @rule(host=st.sampled_from(["h0", "h1", "h2"]))
    def drop(self, host: str) -> None:
        if self.spellings:
            return
        for store in (self.served.store, self.twin):
            store.drop_series({"host": host}, "a test")

    @rule()
    def ask(self) -> None:
        assert self.served.gateway.state() == Known(
            (), Owed.Summary(0, 0), waited=None, overdue=False
        )

    @override
    def teardown(self) -> None:
        if hasattr(self, "served"):
            self.served.__exit__()
            self.twin.close()
        shutil.rmtree(self.directory)


test_the_gateway_is_a_batch = GatewayIsABatch.TestCase
test_the_gateway_is_a_batch.settings = settings(
    max_examples=examples(60), stateful_step_count=30, deadline=None
)
