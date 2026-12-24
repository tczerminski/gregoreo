"""Two frames under one sync, or a sync each: what may differ and what may not.

The page (gregoreo/facts/docs/port.md, "Frames") lets `ingest` write several waiting
frames with one sync. The Python `ingest` writes frame by frame; another implementation
may write them as one batch, so what the page says of the two is held here on the store:
`append_batch(a + b)` against `append_batch(a)`, then `append_batch(b)`.

tests/test_batch_cuts.py cuts batches on a log that never rolls, where nothing at all
differs. Here the log rolls between the two, which is what the page's exceptions are
about: a roll moves what the store still holds of a series, and retention runs at one.
"""

import dataclasses
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, override

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    Labels,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.checks import Check, SeriesPhaseChanged
from gregoreo.facts.domain.checks import Samples as Count
from gregoreo.facts.domain.checks.decisions import AlertChanged
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from tests.hypothesis_profiles import examples
from tests.stores import events_from, log_of, open_test_store

CPU = {"__name__": "cpu"}
POISON = 666.0
START = 1_000
RETENTION = Retention(ttl_ms=20, future_margin_ms=5)

type Batch = list[tuple[dict[str, str], int, float]]  # labels, time from now, value


class Buggy(Check):
    """One alert per host, over 50; raises on POISON."""

    def __init__(self) -> None:
        super().__init__("buggy", CPU, 50.0, independent_by=["host"])

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("float division by zero")
        return super().evaluate(current, sample)


@dataclass(frozen=True)
class Outcome:
    """What the last two frames did, read from the log, and what was said of each sample."""

    said: list[str]
    facts: list[Any]  # definitions, samples and leader changes, in order
    samples: list[tuple[Labels, Sample]]
    decisions: list[tuple[Any, Labels, Sample]]  # each with the sample that caused it
    dropped: set[Labels]


def _run(
    before: Sequence[tuple[int, Batch]],
    last: Sequence[Batch],
    segment: int,
    limits: Retention | None,
) -> Outcome:
    """A store that takes `before`, each batch some time after the one before it, and
    then the batches of `last` at one moment."""
    now = START
    store = open_test_store(
        MemoryMedium(),
        [Buggy(), Check("late", CPU, 50.0, debounce=Count(2))],
        clock=lambda: now,
        segment_size=segment,
        retention=limits,
        scrapers=ScrapersConfig(failover_timeout_ms=6),
    )

    def send(batch: Batch) -> list[str]:
        result = store.append_batch([(labels, now + dt, value) for labels, dt, value in batch])
        said = ["accepted"] * len(batch)
        for index in result.duplicates:
            said[index] = "already written"
        for index, error in result.rejected:
            said[index] = type(error).__name__
        return said

    with store:
        for later, batch in before:
            now += later
            send(batch)
        now += 3
        mark = max((r.lsn for r in events_from(log_of(store))), default=-1)
        labels = _labels(store)
        said = [word for batch in last for word in send(batch)]
        labels |= _labels(store)
        new = list(events_from(log_of(store), mark + 1))
    samples = {r.lsn: r.event for r in new if isinstance(r.event, SampleAppended)}
    return Outcome(
        said,
        [
            r.event
            for r in new
            if isinstance(r.event, SeriesDefined | SampleAppended | ScrapingLeaderChanged)
        ],
        [(labels[s.series_id], s.sample) for s in samples.values()],
        [
            (r.event, labels[r.event.series_id], samples[r.cause].sample)
            for r in new
            if isinstance(r.event, SeriesPhaseChanged | AlertChanged) and r.cause is not None
        ],
        {labels[i] for r in new if isinstance(r.event, SeriesDropped) for i in r.event.series_ids},
    )


def _labels(store: TimeSeriesStore) -> dict[int, Labels]:
    return {
        r.event.series_id: r.event.labels
        for r in events_from(log_of(store))
        if isinstance(r.event, SeriesDefined)
    }


def _host(name: str, replica: str = "") -> dict[str, str]:
    scraped = {"gregoreo_cluster": "eu", "__replica__": replica} if replica else {}
    return {**CPU, "host": name, **scraped}


_BATCH = st.lists(
    st.tuples(
        st.sampled_from([_host(name, replica) for name in "ab" for replica in ("", "a", "b")]),
        st.sampled_from([0, 0, 0, 1, 2, -3, -3, -3, -5, 9]),
        st.sampled_from([10.0, 10.0, 99.0, 99.0, POISON]),
    ),
    min_size=1,
    max_size=4,
)


@st.composite
def _frames(draw: st.DrawFn) -> tuple[list[tuple[int, Batch]], Batch, Batch]:
    """What came before, and two frames, the second with samples sent before at the
    same time, as a sender repeats them, with the same value or another."""
    before = draw(st.lists(st.tuples(st.sampled_from([0, 3, 18, 18]), _BATCH), max_size=4))
    sent, now = [], 0
    for later, batch in before:
        now += later
        sent += [(labels, now + dt, value) for labels, dt, value in batch]
    repeated: Batch = [
        (labels, time - (now + 3), draw(st.sampled_from([value, 10.0])))
        for labels, time, value in (draw(st.lists(st.sampled_from(sent))) if sent else [])
    ]
    return before, draw(_BATCH), [*draw(_BATCH), *repeated]


@settings(max_examples=examples(300), deadline=None)
@given(
    frames=_frames(),
    segment=st.sampled_from([1, 64, 300]),
    limits=st.sampled_from([None, RETENTION]),
)
def test_two_frames_are_written_and_decided_the_same_under_one_sync_or_two(
    frames: tuple[list[tuple[int, Batch]], Batch, Batch], segment: int, limits: Retention | None
) -> None:
    before, a, b = frames
    one, two = _run(before, [a + b], segment, limits), _run(before, [a, b], segment, limits)
    assert one.samples == two.samples
    for alone, shared in zip(two.said, one.said, strict=True):
        if alone != shared:
            # Of a sample at a time that is already written: once the store no longer
            # holds that time, all it can say is that the sample is late.
            assert shared in ("already written", "SampleConflict")
            assert alone == "OutOfOrderSample"
            event(f"{shared} under one sync, late under two")
    dropped = one.dropped | two.dropped
    if not dropped:
        assert one.facts == two.facts
        assert one.decisions == two.decisions
        return
    # Retention dropped a series, between the two frames or after both. It and its alert
    # may differ (below); the phases of every other series do not.
    event("retention dropped a series")

    def others(outcome: Outcome) -> list[tuple[Any, Labels, Sample]]:
        # By the series' labels: a new series' id depends on how many came before it.
        return [
            (dataclasses.replace(decision, series_id=SeriesId(0)), labels, sample)
            for decision, labels, sample in outcome.decisions
            if isinstance(decision, SeriesPhaseChanged) and labels not in dropped
        ]

    assert others(one) == others(two)


@pytest.mark.parametrize(("value", "shared"), [(1.0, "already written"), (2.0, "SampleConflict")])
def test_a_sample_at_a_time_already_written_may_be_late_under_two_syncs(
    value: float, shared: str
) -> None:
    # Each batch fills a segment, and the store holds of a series what the last two
    # segments hold, or its newest sample. So the first frame's roll takes the older of
    # the two samples from memory, and the second frame has it again.
    a, b = _host("a"), _host("b")
    before: list[tuple[int, Batch]] = [(0, [(a, -5, 1.0), (a, 0, 1.0)])]
    first: Batch = [(b, 0, 1.0)]
    again: Batch = [(a, -8, value)]  # sent three milliseconds later, so the one at -5
    assert _run(before, [first + again], 1, None).said == ["accepted", shared]
    assert _run(before, [first, again], 1, None).said == ["accepted", "OutOfOrderSample"]


def test_a_series_retention_drops_between_two_frames_is_another_one_in_the_second() -> None:
    # Retention runs at a roll. Under a sync each it runs between the frames, and drops
    # the series nobody wrote to: its alert closes with it, and the second frame defines
    # the series anew. Under one sync the sample comes first, and the series lives on.
    a, b = _host("a"), _host("b")
    before: list[tuple[int, Batch]] = [(0, [(a, 0, 99.0)]), (18, [(b, 0, 1.0)])]
    frames: list[Batch] = [[(b, 0, 1.0)], [(a, 0, 99.0)]]  # 21 ms after a's sample
    one = _run(before, [frames[0] + frames[1]], 1, RETENTION)
    two = _run(before, frames, 1, RETENTION)
    now = START + 21
    of_b = SampleAppended(SeriesId(2), Sample(now, 1.0))
    assert one.said == two.said == ["accepted", "accepted"]
    assert one.samples == two.samples
    assert one.dropped == set()
    assert one.facts == [of_b, SampleAppended(SeriesId(1), Sample(now, 99.0))]
    assert two.dropped == {Labels.of(a)}
    assert two.facts == [
        of_b,
        SeriesDefined(SeriesId(3), Labels.of(a)),
        SampleAppended(SeriesId(3), Sample(now, 99.0)),
    ]
    # Its alert closed with it and opens again, where under one sync it stayed open.
    opened = [
        [
            decision.series_id
            for decision, _, _ in outcome.decisions
            if isinstance(decision, AlertChanged) and decision.check == "buggy"
        ]
        for outcome in (one, two)
    ]
    assert opened == [[], [3]]
