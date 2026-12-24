"""Where a batch is cut changes nothing a sender is told and nothing a check decides,
as long as the log does not roll.

`ingest` writes one batch per request, so a sender decides the cuts, and an
implementation that writes several requests as one batch (group commit)
makes others. Neither may show: the same samples, cut into batches in any
way, give the same data, decisions, rejections and duplicates. The logs here
stay in one segment. What a roll between two batches may change is in
tests/test_shared_sync.py.
"""

import dataclasses
import itertools
from collections.abc import Sequence
from typing import Any, override

from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant

from gregoreo.facts.domain import (
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SeriesDefined,
)
from gregoreo.facts.domain.checks import Check, Notification, Samples
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.store import TimeSeriesStore
from tests.drawn_types import rule
from tests.stores import open_test_store, writer_of

CPU = {"__name__": "cpu"}


def _checks() -> list[Check]:
    return [
        Check("hot", CPU, 70.0, independent_by=["host"]),
        Check("late", CPU, 50.0, debounce=Samples(2)),
    ]


class _Recorder:
    """A notifier that records what it was given; refuses everything while `down`."""

    def __init__(self) -> None:
        self.sent: list[Notification] = []
        self.down = False

    def notify(self, notification: Notification) -> Sequence[Receipt]:
        if self.down:
            raise RuntimeError("notifier is down")
        self.sent.append(notification)
        return ()


type Batch = list[tuple[dict[str, str], int, float]]


def _outcomes(store: TimeSeriesStore, batch: Batch) -> list[tuple[Any, ...]]:
    """What a sender hears of each sample, without its LSN: that depends on the
    cuts by design. Whether it was written, a duplicate or a non-leader's
    (docs/adr/0034), and why it was rejected: all the HTTP answer is made of.
    """
    result = store.append_batch(batch)
    rejected = {i: (type(error).__name__, str(error)) for i, error in result.rejected}
    return [
        (lsn is not None, i in result.duplicates, i in result.not_leader, rejected.get(i))
        for i, lsn in enumerate(result.lsns)
    ]


_DATA = SeriesDefined | SampleAppended | ScrapingLeaderChanged | ScrapersConfigApplied


def _data(store: TimeSeriesStore) -> list[Any]:
    """The data events in order, the scraping leader changes and scrapers' configs
    included (a config without its wall-clock time: when each store opened)."""
    return [
        dataclasses.replace(r.event, at=0)
        if isinstance(r.event, ScrapersConfigApplied)
        else r.event
        for r in writer_of(store).replay(0)
        if isinstance(r.event, _DATA)
    ]


def _decided(store: TimeSeriesStore, recorder: _Recorder) -> list[Any]:
    """Every transition decided so far (sent, then owed), each with the sample that caused it."""
    caused_by = {r.lsn: r.event for r in writer_of(store).replay(0)}
    return [
        (dataclasses.replace(n, lsn=0), caused_by[n.lsn]) for n in (*recorder.sent, *store.pending)
    ]


# Hosts h0-h2, a time a little before or after the machine's clock, a value
# on either side of both checks' thresholds: samples that define series,
# repeat samples (duplicates), go back in time and conflict (rejections).
# And who sent it (docs/adr/0034): no scraping cluster, replica a or b of cluster
# prod, or a sender with the cluster label alone (rejected); a replica
# silent for two sends is taken over from, so leaders change often.
_SENDERS = ["", "a", "b", "lone"]
_SAMPLE = st.tuples(
    st.integers(0, 2),
    st.integers(-2, 1),
    st.sampled_from([10.0, 60.0, 99.0]),
    st.sampled_from(_SENDERS),
)
_SCRAPERS = ScrapersConfig(failover_timeout_ms=3)


def _labels(host: int, sender: str) -> dict[str, str]:
    labels = {**CPU, "host": f"h{host}"}
    if sender:
        labels["gregoreo_cluster"] = "prod"
    if sender in ("a", "b"):
        labels["__replica__"] = sender
    return labels


class CutsChangeNothing(RuleBasedStateMachine):
    """Store A gets a group of samples as one batch; store B gets the same samples
    cut wherever Hypothesis cuts them. Same checks, same input.

    Equal: the data events in order (scraping leader changes and
    scrapers' configs included), every decided transition with the sample that caused it, each
    sample's outcome, and what was delivered by the end.

    Not compared, because the cuts legitimately change them: `Delivered`
    records (one per delivery round, and B has more rounds), record
    boundaries (each batch begins a record, and one is cut into 64 KiB
    records), LSNs (they follow from the boundaries), rolls and where
    snapshots fall (they happen between batches). None of these is something
    a check decides from or a sender is told.
    """

    def __init__(self) -> None:
        super().__init__()
        self.recorders = [_Recorder(), _Recorder()]
        self.a, self.b = (
            open_test_store(MemoryMedium(), _checks(), r, scrapers=_SCRAPERS)
            for r in self.recorders
        )
        self.t = 0

    @rule(samples=st.lists(_SAMPLE, max_size=12), cuts=st.sets(st.integers(1, 11)))
    def send(self, samples: list[tuple[int, int, float, str]], cuts: set[int]) -> None:
        self.t += 2
        batch = [(_labels(h, sender), self.t + dt, value) for h, dt, value, sender in samples]
        whole = _outcomes(self.a, batch)
        edges = [0, *sorted(cut for cut in cuts if cut < len(batch)), len(batch)]
        parts = [_outcomes(self.b, batch[i:j]) for i, j in itertools.pairwise(edges)]
        assert [outcome for part in parts for outcome in part] == whole

    @rule()
    def notifier_goes_down_or_up(self) -> None:
        for recorder in self.recorders:
            recorder.down = not recorder.down

    @invariant()
    def the_same_data_and_decisions(self) -> None:
        assert _data(self.b) == _data(self.a)
        assert _decided(self.b, self.recorders[1]) == _decided(self.a, self.recorders[0])

    @override
    def teardown(self) -> None:
        for recorder, store in zip(self.recorders, (self.a, self.b), strict=True):
            recorder.down = False
            store.deliver()
        a, b = ([dataclasses.replace(n, lsn=0) for n in r.sent] for r in self.recorders)
        assert set(b) == set(a)
        self.a.close()
        self.b.close()


test_the_cuts_of_a_batch_change_nothing = CutsChangeNothing.TestCase
test_the_cuts_of_a_batch_change_nothing.settings = settings(
    max_examples=60, stateful_step_count=15, deadline=None
)
