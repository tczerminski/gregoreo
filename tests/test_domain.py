import pytest

from gregoreo.facts.domain import (
    DropReason,
    Labels,
    OutOfOrderSample,
    Sample,
    SampleAppended,
    SampleConflict,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.ingest.domain.registry import DuplicateSeries, SeriesRegistry, UnknownSeries


def _samples(registry: SeriesRegistry, labels: Labels) -> list[Sample]:
    series = registry.get(labels)
    assert series is not None
    return series.samples


def test_labels_ignore_insertion_order() -> None:
    assert Labels.of({"b": "2", "a": "1"}) == Labels.of({"a": "1", "b": "2"})


def test_labels_reject_unsorted_pairs() -> None:
    with pytest.raises(ValueError, match="labels must be sorted by name with unique names"):
        Labels((("b", "2"), ("a", "1")))


def test_record_does_not_change_state() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    registry.record(labels, Sample(1, 1.0))
    assert registry.get(labels) is None


def test_new_series_is_defined_before_its_first_sample() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    events = registry.record(labels, Sample(1, 1.0))
    assert events == [
        SeriesDefined(SeriesId(1), labels),
        SampleAppended(SeriesId(1), Sample(1, 1.0)),
    ]
    for e in events:
        registry.apply(e, 0)
    assert registry.record(labels, Sample(2, 2.0)) == [SampleAppended(SeriesId(1), Sample(2, 2.0))]


def test_sample_for_undefined_series_is_rejected() -> None:
    with pytest.raises(UnknownSeries):
        SeriesRegistry().apply(SampleAppended(SeriesId(7), Sample(1, 1.0)), 0)


# At the newest time with another value it is a conflict, not out of order:
# that time is taken (the same value would be a duplicate, test_batch.py).
@pytest.mark.parametrize(("timestamp", "error"), [(5, SampleConflict), (4, OutOfOrderSample)])
def test_sample_not_after_the_last_one_is_rejected(timestamp: int, error: type[Exception]) -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    for e in registry.record(labels, Sample(5, 1.0)):
        registry.apply(e, 0)

    with pytest.raises(error):
        registry.record(labels, Sample(timestamp, 2.0))
    assert _samples(registry, labels) == [Sample(5, 1.0)]


def test_order_is_per_series() -> None:
    registry = SeriesRegistry()
    for labels, ts in [({"__name__": "cpu"}, 5), ({"__name__": "mem"}, 1)]:
        for e in registry.record(Labels.of(labels), Sample(ts, 1.0)):
            registry.apply(e, 0)
    assert _samples(registry, Labels.of({"__name__": "mem"})) == [Sample(1, 1.0)]


# Replaying a log is applying its events; a log that contradicts itself
# (defines a series twice, or goes back in time) is refused, not repaired.


def test_a_series_defined_twice_is_refused() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    registry.apply(SeriesDefined(SeriesId(1), labels), 0)
    with pytest.raises(DuplicateSeries):
        registry.apply(SeriesDefined(SeriesId(1), Labels.of({"__name__": "mem"})), 0)
    with pytest.raises(DuplicateSeries):
        registry.apply(SeriesDefined(SeriesId(2), labels), 0)


def test_a_replayed_sample_going_back_in_time_is_refused() -> None:
    registry = SeriesRegistry()
    registry.apply(SeriesDefined(SeriesId(1), Labels.of({"__name__": "cpu"})), 0)
    registry.apply(SampleAppended(SeriesId(1), Sample(5, 1.0)), 0)
    with pytest.raises(OutOfOrderSample):
        registry.apply(SampleAppended(SeriesId(1), Sample(5, 2.0)), 0)


def test_a_series_without_samples_has_no_latest() -> None:
    registry = SeriesRegistry()
    registry.apply(SeriesDefined(SeriesId(1), Labels.of({"__name__": "cpu"})), 0)
    assert registry.latest({"__name__": "cpu"}) == []
    assert registry.latest({}) == []


def test_undo_takes_back_only_the_last_record() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    scratchpad = registry.scratchpad()
    with pytest.raises(RuntimeError):
        scratchpad.undo()  # nothing recorded yet
    scratchpad.record(labels, Sample(1, 1.0))
    scratchpad.record(labels, Sample(5, 1.0))
    scratchpad.undo()
    with pytest.raises(RuntimeError):
        scratchpad.undo()  # one step only
    # The series' clock is back at 1: 2 is after it, 1 still is not.
    assert scratchpad.record(labels, Sample(2, 1.0)) == [
        SampleAppended(SeriesId(1), Sample(2, 1.0))
    ]
    with pytest.raises(OutOfOrderSample):
        scratchpad.record(labels, Sample(0, 1.0))
    # And the undone sample's value is gone: once the clock passes 5, a
    # sample at 5 is late, not a duplicate of one never written.
    scratchpad.record(labels, Sample(6, 1.0))
    with pytest.raises(OutOfOrderSample):
        scratchpad.record(labels, Sample(5, 1.0))


def test_undo_of_a_new_series_forgets_its_sample() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    scratchpad = registry.scratchpad()
    scratchpad.record(labels, Sample(5, 1.0))
    scratchpad.undo()
    # Defined again (the same ID: the undone one was never handed out).
    assert scratchpad.record(labels, Sample(6, 1.0))[0] == SeriesDefined(SeriesId(1), labels)
    with pytest.raises(OutOfOrderSample):
        scratchpad.record(labels, Sample(5, 1.0))


def test_a_scratchpad_reads_the_registry_as_it_is_now() -> None:
    # Not as it was when the scratchpad was made: a copy would cost every series,
    # and what is applied while the scratchpad is open would be decided twice.
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    scratchpad = registry.scratchpad()
    registry.apply(SeriesDefined(SeriesId(1), labels), 0)
    registry.apply(SampleAppended(SeriesId(1), Sample(5, 1.0)), 1)
    with pytest.raises(OutOfOrderSample):
        scratchpad.record(labels, Sample(4, 1.0))
    registry.apply(SampleAppended(SeriesId(1), Sample(7, 1.0)), 2)
    with pytest.raises(OutOfOrderSample):
        scratchpad.record(labels, Sample(6, 1.0))
    assert scratchpad.record(labels, Sample(8, 1.0)) == [
        SampleAppended(SeriesId(1), Sample(8, 1.0))
    ]


def test_a_duplicate_leaves_nothing_to_undo() -> None:
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    scratchpad = registry.scratchpad()
    scratchpad.record(labels, Sample(5, 1.0))
    assert scratchpad.record(labels, Sample(5, 1.0)) == []
    with pytest.raises(RuntimeError):
        scratchpad.undo()


def test_series_dropped_requires_sorted_unique_ids_and_no_note_for_ttl() -> None:
    with pytest.raises(ValueError, match="a drop names at least one series"):
        SeriesDropped((), DropReason.OPERATOR, "x", 0)
    with pytest.raises(ValueError, match="series_ids must be sorted and unique"):
        SeriesDropped((SeriesId(2), SeriesId(1)), DropReason.OPERATOR, "", 0)
    with pytest.raises(ValueError, match="series_ids must be sorted and unique"):
        SeriesDropped((SeriesId(1), SeriesId(1)), DropReason.OPERATOR, "", 0)
    with pytest.raises(ValueError, match="a TTL drop has no note"):
        SeriesDropped((SeriesId(1),), DropReason.TTL, "why", 0)
    SeriesDropped((SeriesId(1), SeriesId(2)), DropReason.OPERATOR, "why", 0)
    SeriesDropped((SeriesId(1),), DropReason.TTL, "", 0)


def _two_series() -> tuple[SeriesRegistry, Labels, Labels]:
    registry = SeriesRegistry()
    one, two = Labels.of({"__name__": "cpu", "h": "1"}), Labels.of({"__name__": "cpu", "h": "2"})
    for sid, labels in ((1, one), (2, two)):
        registry.apply(SeriesDefined(SeriesId(sid), labels), 0)
        registry.apply(SampleAppended(SeriesId(sid), Sample(5, 1.0)), 0)
    return registry, one, two


def test_registry_forgets_a_dropped_series_and_never_reuses_its_id() -> None:
    registry, one, two = _two_series()
    registry.apply(SeriesDropped((SeriesId(2),), DropReason.OPERATOR, "", 9), 0)
    assert registry.labels() == {SeriesId(1): one}
    assert [sid for sid, _, _ in registry.latest({})] == [SeriesId(1)]
    assert registry.latest({"h": "2"}) == []
    assert registry.get(two) is None
    assert registry.last_timestamps() == {SeriesId(1): 5}
    assert registry.next_id == 3
    # A pair no series has any more is gone from the index, a shared one stays.
    assert registry.latest({"__name__": "cpu"})[0][0] == SeriesId(1)
    [defined, _] = registry.scratchpad().record(two, Sample(6, 1.0))
    assert defined == SeriesDefined(SeriesId(3), two)


def test_the_id_counter_survives_dropping_the_highest_series_and_only_moves_forward() -> None:
    registry, _, _ = _two_series()
    registry.apply(SeriesDropped((SeriesId(1), SeriesId(2)), DropReason.TTL, "", 9), 0)
    assert registry.next_id == 3
    registry.restore_next_id(2)  # a smaller number changes nothing
    assert registry.next_id == 3
    registry.restore_next_id(10)
    assert registry.next_id == 10
    defined = registry.scratchpad().record(Labels.of({"a": "b"}), Sample(1, 1.0))[0]
    assert isinstance(defined, SeriesDefined)
    assert defined.series_id == 10


def test_a_series_never_sampled_can_be_dropped() -> None:
    registry = SeriesRegistry()
    registry.apply(SeriesDefined(SeriesId(1), Labels.of({"a": "b"})), 0)
    registry.apply(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0), 0)
    assert registry.labels() == {}


def test_labels_of_a_dropped_series_may_be_defined_again_but_not_of_a_live_one() -> None:
    registry, one, two = _two_series()
    registry.apply(SeriesDropped((SeriesId(2),), DropReason.OPERATOR, "", 9), 0)
    registry.apply(SeriesDefined(SeriesId(3), two), 0)
    assert registry.labels() == {SeriesId(1): one, SeriesId(3): two}
    with pytest.raises(DuplicateSeries):
        registry.apply(SeriesDefined(SeriesId(4), one), 0)


def test_dropping_an_unknown_series_raises_and_drops_none() -> None:
    registry, one, _ = _two_series()
    with pytest.raises(UnknownSeries):
        registry.apply(SeriesDropped((SeriesId(1), SeriesId(9)), DropReason.OPERATOR, "", 0), 0)
    assert registry.get(one) is not None  # all or nothing
    registry.apply(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0), 0)
    with pytest.raises(UnknownSeries):  # dropped twice
        registry.apply(SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "", 0), 0)
