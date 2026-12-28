"""How many bytes the labels of one series may take: 61,440, as a fact that names them has them.

A check that raises is put out by one fact, `CheckQuarantined`, with the labels of the series it
raised on. There is no smaller fact to write in its place: a series whose labels leave it no room
in a record of 65,536 bytes would end the process at the first check that raises, and each start
after it. So `ingest` refuses the sample that would define such a series (12), and no other.

The bytes are counted as the fact counts them: four for the count of labels, then each name and
each value behind a length of two bytes. A series' definition takes less, as its lengths are of
one byte. All numbers here are worked out by hand from that layout.
"""

from collections.abc import Callable, Iterable
from typing import override

import pytest

from gregoreo.facts.domain import CheckQuarantined, Labels, Sample, SampleAppended, SeriesDefined
from gregoreo.facts.domain.checks import AlertChanged, Check, SeriesState
from gregoreo.facts.domain.events import DomainEvent, ErrorValue, QuarantineCause
from gregoreo.facts.domain.port import (
    Acknowledged,
    Block,
    LabelledSamples,
    LabelledSeries,
    RefusalCode,
    Samples,
)
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.event_log import (
    decode_check_quarantined,
    encode_check_quarantined,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.application.stream import Stream
from tests.medium_tools import files
from tests.stores import copied, events_from, log_of, memory_events, open_test_store

BOUND = 61_440
RECORD = 65_536
BESIDE = 2_879
"""The most bytes a quarantine has beside the labels."""

type Pairs = dict[str, str]
type Shape = Callable[[int], Pairs]

CPU = {"__name__": "cpu"}
TOO_LARGE = RefusalCode.TOO_LARGE
POISON = 666.0


def size(labels: Pairs) -> int:
    return 4 + sum(2 + len(n.encode()) + 2 + len(v.encode()) for n, v in labels.items())


def wide(total: int) -> Pairs:
    """As few labels as can take so many bytes: a pair has 514 at most."""
    return _filled(total, 255, "v" * 255)


def many(total: int) -> Pairs:
    """As many labels as a series may have, 255 with its name and the last."""
    labels = _filled(total, 4, "v" * ((total - size(CPU)) // 253 - 8))
    assert len(labels) == 255
    return labels


def two_bytes_each(total: int) -> Pairs:
    """Values of 127 characters in 254 bytes."""
    return _filled(total, 255, "\u017c" * 127)


def _filled(total: int, name_bytes: int, value: str) -> Pairs:
    """As many labels of this size as fit in `total` bytes, then one or two up to it."""
    labels = dict(CPU)
    pair = 4 + name_bytes + len(value.encode())
    while (room := total - size(labels)) > pair + 5:
        labels[f"{len(labels):03}".ljust(name_bytes, "n")] = value
    if room > 5 + 255:
        labels["y"] = "v" * 249
        room -= 5 + 249
    labels["z"] = "v" * (room - 5)
    assert size(labels) == total
    return labels


shapes = pytest.mark.parametrize("shape", [wide, many, two_bytes_each])


class Raises(Check):
    """Raises on POISON the longest error that a fact keeps."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise type("😀" * 128, (ValueError,), {})("😀" * 512)
        return super().evaluate(current, sample)


LONGEST_NAME = "c" * 255


def _store(
    medium: MemoryMedium, checks: Iterable[Check] = (), scrapers: ScrapersConfig | None = None
) -> TimeSeriesStore:
    return open_test_store(medium, checks, None, lambda: 7_000, scrapers=scrapers)


def _labelled(*series: tuple[Pairs, int, float]) -> LabelledSamples:
    return LabelledSamples(
        tuple(
            LabelledSeries(tuple(labels.items()), ((time, value),))
            for labels, time, value in series
        )
    )


def _answer(stream: Stream, frame: Samples | LabelledSamples) -> tuple[list[int], list[object]]:
    """The ids of the series it names, and of each refusal its place and code."""
    ack = stream.take(frame)[-1]
    assert isinstance(ack, Acknowledged)
    assert all(refusal.text for refusal in ack.refused)
    return [i for i, _ in ack.series], [(one.place, one.code) for one in ack.refused]


def _facts[E: DomainEvent](store: TimeSeriesStore, kind: type[E]) -> list[E]:
    return [r.event for r in events_from(log_of(store)) if isinstance(r.event, kind)]


# --- the numbers ----------------------------------------------------------------------------------


def _greatest(labels: Pairs) -> CheckQuarantined:
    return CheckQuarantined(
        LONGEST_NAME + "@" + "0" * 16,
        2**63 - 2,
        QuarantineCause(Labels.of(labels), 2**63 - 1, POISON, 2**63 - 2),
        ErrorValue("😀" * 128, "😀" * 512),
        2**63 - 1,
    )


@shapes
def test_the_greatest_quarantine_fits_a_record(shape: Shape) -> None:
    # Its time, the LSN it failed at and whether there is a cause; the check's name of 255 bytes,
    # "@" and 16 digits; the cause's time, value and LSN; an error's type of 128 characters and
    # its message of 512, four bytes each. A string is behind a length of two bytes.
    beside = (8 + 8 + 1) + (2 + 255 + 1 + 16) + (8 + 8 + 8) + (2 + 4 * 128) + (2 + 4 * 512)
    assert beside == BESIDE
    fact = _greatest(shape(BOUND))
    data = encode_check_quarantined(fact)
    assert len(data) == BOUND + BESIDE == 64_319
    assert len(data) <= RECORD
    assert decode_check_quarantined(data) == fact


def test_the_error_of_a_quarantine_is_no_longer_than_that() -> None:
    try:
        raise type("😀" * 129, (ValueError,), {})("😀" * 513)
    except ValueError as raised:
        error = ErrorValue.of(raised)
    assert (len(error.type), len(error.message)) == (128, 512)


# --- the port -------------------------------------------------------------------------------------


@shapes
def test_labels_at_the_bound_are_taken_and_with_a_byte_more_that_sample_is_refused(
    shape: Shape,
) -> None:
    at, over = shape(BOUND), shape(BOUND + 1)
    with _store(medium := MemoryMedium()) as store:
        stream = Stream(store)
        # The others of the frame are taken, those after it too.
        frame = _labelled((CPU, 1, 1.0), (over, 1, 1.0), (at, 1, 1.0), (CPU, 2, 1.0))
        assert _answer(stream, frame) == ([1, 0, 2, 1], [(2, TOO_LARGE)])
        assert [d.labels for d in _facts(store, SeriesDefined)] == [Labels.of(CPU), Labels.of(at)]
        # Alone it changes nothing, however often it is sent.
        before = files(medium)
        for _ in range(2):
            assert _answer(stream, _labelled((over, 1, 1.0))) == ([0], [(1, TOO_LARGE)])
        assert files(medium) == before
        # By its id the series at the bound is one like any.
        assert _answer(stream, Samples((Block(2, 0, (2.0, 3.0), (2, 1)),))) == (
            [],
            [(2, RefusalCode.SAMPLE_CONFLICT)],
        )
        assert _facts(store, SampleAppended)[-1].series_id == 2


def test_every_sample_of_a_series_over_the_bound_is_refused() -> None:
    over = LabelledSeries(tuple(wide(BOUND + 1).items()), ((1, 1.0), (2, 1.0), (3, 1.0)))
    with _store(medium := MemoryMedium()) as store:
        before = files(medium)
        answer = _answer(Stream(store), LabelledSamples((over,)))
        assert answer == ([0], [(place, TOO_LARGE) for place in (1, 2, 3)])
        assert files(medium) == before


def test_the_labels_are_counted_as_they_are_stored() -> None:
    """Without the replica's label, which the series does not keep, and with the cluster's. A
    sample that is refused elects no leader either."""
    scraped = {"gregoreo_cluster": "eu"}

    def stored(total: int) -> Pairs:
        labels = wide(total - size(scraped) + 4) | scraped
        assert size(labels) == total
        return labels

    at, over = stored(BOUND), stored(BOUND + 1)
    with _store(medium := MemoryMedium(), scrapers=ScrapersConfig()) as store:
        stream, before = Stream(store), files(medium)
        frame = _labelled((over | {"__replica__": "a"}, 1, 1.0))
        assert _answer(stream, frame) == ([0], [(1, TOO_LARGE)])
        assert files(medium) == before
        # Nor for the rest of its frame: the other replica's sample is taken.
        frame = _labelled(
            (over | {"__replica__": "a"}, 1, 1.0), (at | {"__replica__": "b" * 200}, 1, 1.0)
        )
        assert _answer(stream, frame) == ([0, 1], [(1, TOO_LARGE)])
        assert [d.labels for d in _facts(store, SeriesDefined)] == [Labels.of(at)]


@pytest.mark.parametrize("value", [1.0, POISON])
def test_a_check_has_not_seen_a_sample_that_is_refused(value: float) -> None:
    """Neither what the check decided of it nor that it raised on it touches the next of the
    frame: that one opens the alert, and the check is not put out."""
    with _store(medium := MemoryMedium(), [Raises("high", {}, 0.5)]) as store:
        frame = _labelled((wide(BOUND + 1), 1, value), (CPU, 1, 1.0))
        assert _answer(Stream(store), frame) == ([0, 1], [(1, TOO_LARGE)])
        assert len(_facts(store, AlertChanged)) == 1
        assert store.problems() == ()
    with _store(medium, [Raises("high", {}, 0.5)]) as store:  # a start decides the same
        assert len(_facts(store, AlertChanged)) == 1
        assert store.problems() == ()


@pytest.mark.parametrize(
    ("labels", "time", "code"),
    [
        (CPU | {f"n{i:03}": "v" * 235 for i in range(255)}, 1, RefusalCode.TOO_MANY_LABELS),
        (wide(BOUND + 1) | {"z": "v" * 256}, 1, RefusalCode.LABEL_TOO_LONG),
        (wide(BOUND + 1), -1, RefusalCode.TIME_OUT_OF_RANGE),
    ],
)
def test_what_else_is_wrong_with_the_sample_is_said_first(
    labels: Pairs, time: int, code: RefusalCode
) -> None:
    """All of them would fit a record, so nothing but the bound refuses them for their size."""
    assert BOUND < size(labels) < RECORD - 100
    with _store(MemoryMedium()) as store:
        assert _answer(Stream(store), _labelled((labels, time, 1.0))) == ([0], [(1, code)])


# --- a check that raises --------------------------------------------------------------------------


@shapes
def test_a_check_that_raises_on_a_series_at_the_bound_is_put_out(shape: Shape) -> None:
    """Live, and at a start after it, which finds the fact."""
    at, check = shape(BOUND), Raises(LONGEST_NAME, {}, 0.5)
    with _store(medium := MemoryMedium(), [check]) as store:
        stream = Stream(store)
        assert _answer(stream, _labelled((at, 1, 0.0), (at, 2, POISON))) == ([1, 1], [])
        [fact] = _facts(store, CheckQuarantined)
        assert fact.cause is not None
        assert (fact.identity, fact.cause.labels) == (check.identity, Labels.of(at))
        assert fact.error == ErrorValue("😀" * 128, "😀" * 512)
        # The next sample is taken: the process goes on.
        assert _answer(stream, _labelled((at, 3, 1.0))) == ([1], [])
    with _store(medium, [Raises(LONGEST_NAME, {}, 0.5)]) as store:
        assert _facts(store, CheckQuarantined) == [fact]
        [problem] = store.problems()
        assert problem.subject == check.identity


@shapes
def test_a_check_that_raises_as_a_start_replays_a_series_at_the_bound_is_put_out(
    shape: Shape,
) -> None:
    """It took the sample when it came. The code that starts now raises on it, and the start
    writes the fact."""
    at = shape(BOUND)
    with _store(medium := MemoryMedium(), [Check(LONGEST_NAME, {}, 700.0)]) as store:
        assert _answer(Stream(store), _labelled((at, 1, POISON))) == ([1], [])
    for _ in range(2):  # and the start after it finds the fact
        with _store(medium, [Raises(LONGEST_NAME, {}, 700.0)]) as store:
            [fact] = _facts(store, CheckQuarantined)
            assert fact.cause is not None
            assert fact.cause.labels == Labels.of(at)
            assert [p.subject for p in store.problems()] == [fact.identity]


def test_no_series_that_the_port_takes_ends_the_process_of_a_check_that_raises() -> None:
    """What the bound is for. Of each size around it and up to a whole record, a series is either
    refused or a check may raise on it."""
    taken = []
    for total in (BOUND - 1, BOUND, BOUND + 1, RECORD - BESIDE, RECORD - BESIDE + 1, 65_000):
        with _store(medium := MemoryMedium(), [Raises(LONGEST_NAME, {}, 0.5)]) as store:
            _, refused = _answer(Stream(store), _labelled((many(total), 1, POISON)))
            if refused:
                assert refused == [(1, TOO_LARGE)]
            else:
                taken.append(total)
        kinds = [type(entry.event) for entry in memory_events(copied(medium))]
        assert (CheckQuarantined in kinds) == (total in taken)
    assert taken == [BOUND - 1, BOUND]
