import pytest

from gregoreo.domain import (
    OutOfOrderSample,
    Labels,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
    SeriesRegistry,
    UnknownSeries,
)


def test_labels_ignore_insertion_order():
    assert Labels.of({"b": "2", "a": "1"}) == Labels.of({"a": "1", "b": "2"})


def test_labels_reject_unsorted_pairs():
    with pytest.raises(ValueError):
        Labels((("b", "2"), ("a", "1")))


def test_record_does_not_change_state():
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    registry.record(labels, Sample(1, 1.0))
    assert registry.get(labels) is None


def test_new_series_is_defined_before_its_first_sample():
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    events = registry.record(labels, Sample(1, 1.0))
    assert events == [
        SeriesDefined(SeriesId(1), labels),
        SampleAppended(SeriesId(1), Sample(1, 1.0)),
    ]
    for e in events:
        registry.apply(e)
    assert registry.record(labels, Sample(2, 2.0)) == [SampleAppended(SeriesId(1), Sample(2, 2.0))]


def test_sample_for_undefined_series_is_rejected():
    with pytest.raises(UnknownSeries):
        SeriesRegistry().apply(SampleAppended(SeriesId(7), Sample(1, 1.0)))


@pytest.mark.parametrize("timestamp", [5, 4])
def test_sample_not_after_the_last_one_is_rejected(timestamp):
    registry = SeriesRegistry()
    labels = Labels.of({"__name__": "cpu"})
    for e in registry.record(labels, Sample(5, 1.0)):
        registry.apply(e)

    with pytest.raises(OutOfOrderSample):
        registry.record(labels, Sample(timestamp, 2.0))
    assert registry.get(labels).samples == [Sample(5, 1.0)]


def test_order_is_per_series():
    registry = SeriesRegistry()
    for labels, ts in [({"__name__": "cpu"}, 5), ({"__name__": "mem"}, 1)]:
        for e in registry.record(Labels.of(labels), Sample(ts, 1.0)):
            registry.apply(e)
    assert registry.get(Labels.of({"__name__": "mem"})).samples == [Sample(1, 1.0)]
