"""`BatchResult.series_ids`: the series each sample of a batch names.

One per sample, whatever became of it: the id of the series its labels name once the
batch is written, or None when there is no such series. The port acknowledges a series
with it, and the client then sends the id in place of the labels
(gregoreo/facts/docs/port.md, ACKNOWLEDGED).

The ids expected here are read back from the log: the series it defines and has not
dropped (`_in_the_log`), or counted by hand, from 1 in the order of definition.
"""

from collections.abc import Mapping

import pytest
from hypothesis import event, given
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    Labels,
    OutOfOrderSample,
    SampleConflict,
    SeriesDefined,
    SeriesDropped,
    TooFarInFuture,
    TooOld,
)
from gregoreo.facts.domain.scraping import (
    MissingClusterLabel,
    MissingReplicaLabel,
    ScrapersConfig,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.config import Retention
from tests.stores import events_from, log_of, open_test_store

CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
DISK = {"__name__": "disk"}
TOO_LONG = {"__name__": "x" * 256}
SCRAPERS = ScrapersConfig()  # gregoreo_cluster, __replica__, 30 s


def _sent(replica: str, labels: Mapping[str, str] = CPU, cluster: str = "eu") -> dict[str, str]:
    """A sample's labels as a replica of a scraping cluster sends them."""
    return {**labels, "gregoreo_cluster": cluster, "__replica__": replica}


def _in_the_log(store: TimeSeriesStore) -> dict[Labels, int]:
    """The series the log defines and has not dropped."""
    ids: dict[Labels, int] = {}
    for recorded in events_from(log_of(store)):
        match recorded.event:
            case SeriesDefined(series_id, labels):
                ids[labels] = series_id
            case SeriesDropped(series_ids):
                ids = {labels: i for labels, i in ids.items() if i not in series_ids}
            case _:
                pass
    return ids


def _refusals(result: BatchResult) -> list[tuple[int, type[Exception]]]:
    return [(index, type(error)) for index, error in result.rejected]


def test_an_empty_batch_names_nothing() -> None:
    store = open_test_store(MemoryMedium())
    assert store.append_batch([]).series_ids == ()
    store.close()


def test_a_written_sample_names_its_series_new_or_known() -> None:
    store = open_test_store(MemoryMedium())
    result = store.append_batch([(CPU, 1, 1.0), (MEM, 1, 1.0), (CPU, 2, 1.0)])
    assert result.series_ids == (1, 2, 1)
    assert _in_the_log(store) == {Labels.of(CPU): 1, Labels.of(MEM): 2}
    # Known from the batch before, beside one this batch defines.
    assert store.append_batch([(DISK, 1, 1.0), (MEM, 2, 1.0)]).series_ids == (3, 2)
    assert _in_the_log(store)[Labels.of(DISK)] == 3
    store.close()


def test_the_order_of_the_labels_does_not_matter() -> None:
    store = open_test_store(MemoryMedium())
    pairs = [("__name__", "cpu"), ("a", "1"), ("b", "2")]
    result = store.append_batch([(dict(pairs), 1, 1.0), (dict(reversed(pairs)), 2, 1.0)])
    assert result.series_ids == (1, 1)
    store.close()


def test_a_duplicate_names_the_series_that_holds_it() -> None:
    store = open_test_store(MemoryMedium())
    store.append_batch([(MEM, 1, 1.0), (CPU, 1, 1.0)])
    result = store.append_batch([(CPU, 1, 1.0), (DISK, 1, 1.0), (DISK, 1, 1.0)])
    assert result.duplicates == (0, 2)  # held already, and written by this batch
    assert result.series_ids == (2, 3, 3)
    store.close()


def test_a_batch_of_nothing_but_duplicates_names_its_series() -> None:
    store = open_test_store(MemoryMedium())
    batch = [(CPU, 1, 1.0), (MEM, 1, 1.0)]
    first = store.append_batch(batch)
    resent = store.append_batch(batch)
    assert resent.lsns == (None, None)
    assert resent.series_ids == first.series_ids == (1, 2)
    store.close()


def test_a_refused_sample_names_a_known_series() -> None:
    now = [1_000]
    store = open_test_store(
        MemoryMedium(),
        clock=lambda: now[0],
        retention=Retention(ttl_ms=10_000, future_margin_ms=100),
    )
    store.append_batch([(MEM, 1, 1.0), (CPU, 500, 1.0)])
    now[0] = 10_400  # from 400 to 10,500
    result = store.append_batch(
        [(CPU, 499, 1.0), (CPU, 500, 2.0), (CPU, 399, 1.0), (CPU, 10_501, 1.0), (CPU, 2**64, 1.0)]
    )
    assert _refusals(result) == [
        (0, OutOfOrderSample),
        (1, SampleConflict),
        (2, TooOld),
        (3, TooFarInFuture),
        (4, TooFarInFuture),
    ]
    assert result.series_ids == (2, 2, 2, 2, 2)
    store.close()


def test_a_known_series_whose_sample_the_log_cannot_hold_keeps_its_id() -> None:
    store = open_test_store(MemoryMedium())
    store.append_batch([(MEM, 1, 1.0), (CPU, 1, 1.0)])
    result = store.append_batch([(CPU, 2**64, 1.0)])
    assert [index for index, _ in result.rejected] == [0]
    assert result.series_ids == (2,)
    store.close()


def test_a_refused_first_sample_defines_no_series_to_name() -> None:
    store = open_test_store(MemoryMedium())
    result = store.append_batch([(TOO_LONG, 1, 1.0), (CPU, -1, 1.0), (MEM, 1, 1.0)])
    assert [index for index, _ in result.rejected] == [0, 1]
    # Each refused series had id 1 for a moment, and `mem` has it now: neither may
    # keep it, or the client would send its samples to `mem`.
    assert result.series_ids == (None, None, 1)
    assert _in_the_log(store) == {Labels.of(MEM): 1}
    store.close()


@pytest.mark.parametrize("time", [89, 211], ids=["too-old", "too-far-ahead"])
def test_a_first_sample_outside_the_bounds_names_nothing(time: int) -> None:
    store = open_test_store(
        MemoryMedium(), clock=lambda: 190, retention=Retention(ttl_ms=100, future_margin_ms=20)
    )
    result = store.append_batch([(CPU, time, 1.0)])
    assert len(result.rejected) == 1
    assert result.series_ids == (None,)
    store.close()


def test_a_series_defined_later_in_the_batch_is_named_by_its_refused_first_sample() -> None:
    # Once the batch is written, the labels name a series, whichever sample defined it.
    store = open_test_store(MemoryMedium())
    result = store.append_batch([(CPU, -1, 1.0), (MEM, 1, 1.0), (CPU, 1, 1.0)])
    assert [index for index, _ in result.rejected] == [0]
    assert result.series_ids == (2, 1, 2)
    assert _in_the_log(store) == {Labels.of(MEM): 1, Labels.of(CPU): 2}
    store.close()


def test_an_empty_value_shifts_nobody_elses_id() -> None:
    # The store's guard against a path that skipped the label rules.
    store = open_test_store(MemoryMedium())
    result = store.append_batch([(CPU, 1, 1.0), ({**DISK, "a": ""}, 1, 1.0), (MEM, 1, 1.0)])
    assert result.series_ids == (1, None, 2)
    store.close()


# --- scraping clusters --------------------------------------------------------------------


def test_both_replicas_name_the_one_series() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    result = store.append_batch([(MEM, 1, 1.0), (_sent("a"), 1, 1.0), (_sent("b"), 1, 1.0)])
    assert result.not_leader == (2,)
    assert result.series_ids == (1, 2, 2)
    assert _in_the_log(store)[Labels.of({**CPU, "gregoreo_cluster": "eu"})] == 2
    # The next batches too: the leader's, the other's alone, and a failover's.
    assert store.append_batch([(_sent("a"), 2, 1.0)]).series_ids == (2,)
    other = store.append_batch([(_sent("b"), 3, 1.0)])
    assert (other.not_leader, other.series_ids) == ((0,), (2,))
    takeover = store.append_batch([(_sent("b"), 30_003, 1.0), (_sent("a"), 30_004, 1.0)])
    assert (takeover.not_leader, takeover.series_ids) == ((1,), (2, 2))
    store.close()


def test_a_non_leaders_sample_before_the_leaders_names_its_series() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    store.append_batch([(_sent("a"), 1, 1.0)])
    result = store.append_batch([(_sent("b", MEM), 2, 1.0), (_sent("a", MEM), 2, 1.0)])
    assert result.not_leader == (0,)
    assert result.series_ids == (2, 2)
    store.close()


def test_a_non_leaders_series_the_leader_never_sent_is_not_there() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    store.append_batch([(_sent("a"), 1, 1.0)])
    result = store.append_batch([(_sent("b", MEM), 2, 1.0)])
    assert (result.not_leader, result.series_ids) == ((0,), (None,))
    assert Labels.of({**MEM, "gregoreo_cluster": "eu"}) not in _in_the_log(store)
    store.close()


def test_a_replicas_refused_and_repeated_samples_name_its_series() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    store.append_batch([(MEM, 1, 1.0), (_sent("a"), 5, 1.0)])
    result = store.append_batch([(_sent("a"), 4, 1.0), (_sent("a"), 5, 1.0)])
    assert _refusals(result) == [(0, OutOfOrderSample)]
    assert result.duplicates == (1,)
    assert result.series_ids == (2, 2)
    store.close()


def test_two_clusters_have_two_series() -> None:
    store = open_test_store(MemoryMedium(), scrapers=SCRAPERS)
    result = store.append_batch([(_sent("a"), 1, 1.0), (_sent("a", cluster="us"), 1, 1.0)])
    assert result.series_ids == (1, 2)
    store.close()


def test_without_a_scrapers_config_each_replica_has_its_own_series() -> None:
    store = open_test_store(MemoryMedium())
    result = store.append_batch([(_sent("a"), 1, 1.0), (_sent("b"), 1, 1.0)])
    assert result.series_ids == (1, 2)
    assert _in_the_log(store) == {Labels.of(_sent("a")): 1, Labels.of(_sent("b")): 2}
    store.close()


def test_a_series_that_holds_the_replica_label_is_no_longer_named() -> None:
    # Written before the scrapers' config. Under it, the same labels name the series
    # without the replica label.
    medium = MemoryMedium()
    before = open_test_store(medium)
    before.append_batch([(_sent("a"), 1, 1.0)])
    before.close()
    store = open_test_store(medium, scrapers=SCRAPERS)
    assert store.append_batch([(_sent("a"), 2, 1.0)]).series_ids == (2,)
    store.close()


def test_a_sample_with_one_scraper_label_alone_names_nothing() -> None:
    # Series with just those labels are there, from before the scrapers' config. A
    # client given their ids would send them in SAMPLES, where such a series ends the
    # stream: it holds the replica label, or it has a cluster and the REPLICA has
    # none. The page promises that a client using what it was told meets neither.
    medium = MemoryMedium()
    replica_alone = {**CPU, "__replica__": "a"}
    cluster_alone = {**CPU, "gregoreo_cluster": "eu"}
    before = open_test_store(medium)
    before.append_batch([(replica_alone, 1, 1.0), (cluster_alone, 1, 1.0)])
    before.close()
    store = open_test_store(medium, scrapers=SCRAPERS)
    result = store.append_batch([(replica_alone, 2, 1.0), (cluster_alone, 2, 1.0)])
    assert _refusals(result) == [(0, MissingClusterLabel), (1, MissingReplicaLabel)]
    assert result.series_ids == (None, None)
    store.close()


# --- over time ----------------------------------------------------------------------------


def test_a_dropped_series_is_not_named_and_its_id_not_given_again() -> None:
    store = open_test_store(MemoryMedium())
    store.append_batch([(MEM, 1, 1.0), (CPU, 5, 1.0)])
    store.drop_series(CPU, "a test")
    assert store.append_batch([(CPU, -1, 1.0)]).series_ids == (None,)
    # The sample it held is no duplicate: it defines the series again, with a new id.
    again = store.append_batch([(CPU, 5, 1.0)])
    assert again.duplicates == ()
    assert again.series_ids == (3,)
    assert _in_the_log(store) == {Labels.of(MEM): 1, Labels.of(CPU): 3}
    store.close()


@pytest.mark.parametrize(
    ("replica", "time", "refused"),
    [("b", 12_000, []), ("a", 1_999, [(2, TooOld)]), ("a", 12_101, [(2, TooFarInFuture)])],
    ids=["not-the-leaders", "too-old", "too-far-ahead"],
)
def test_a_series_dropped_by_the_batchs_own_roll_is_still_named(
    replica: str, time: int, refused: list[tuple[int, type[Exception]]]
) -> None:
    # The write that settles a batch may roll the log, and retention then drops a series
    # none of its samples refreshed. The sample is told the id its labels named before the
    # roll. The page allows it: a series can be dropped a moment after any answer, and its
    # samples sent by id then get code 14.
    def _stale(replica: str, time: int) -> tuple[dict[str, str], int, float]:
        return _sent(replica), time, 1.0

    now = [1_000]
    store = open_test_store(
        MemoryMedium(),
        clock=lambda: now[0],
        segment_size=32,  # every batch rolls the log
        retention=Retention(ttl_ms=10_000, future_margin_ms=100),
        scrapers=SCRAPERS,
    )
    try:
        fresh = [_sent("a", MEM), _sent("a", DISK)]
        first = [(fresh[0], 1_000, 1.0), _stale("a", 1_000), (fresh[1], 1_000, 1.0)]
        assert store.append_batch(first).series_ids == (1, 2, 3)
        now[0] = 12_000
        result = store.append_batch(
            [(fresh[0], 12_000, 1.0), (fresh[1], 12_000, 1.0), _stale(replica, time)]
        )
        assert _refusals(result) == refused
        assert result.not_leader == (() if refused else (2,))
        # Its own id, 2: not one of the two series beside it.
        assert result.series_ids == (1, 3, 2)
        # And gone when the call returns: from the store, and by a record of the log.
        assert store.held(CPU) == []
        assert [series_id for series_id, _, _ in store.held(MEM) + store.held(DISK)] == [1, 3]
        dropped = [
            r.event for r in events_from(log_of(store)) if isinstance(r.event, SeriesDropped)
        ]
        assert [event.series_ids for event in dropped] == [(2,)]
        # The next batch: no series while nothing defines it, then a new id, never 2.
        assert store.append_batch([_stale("b", 12_001)]).series_ids == (None,)
        assert store.append_batch([_stale("a", 12_001)]).series_ids == (4,)
    finally:
        store.close()


def test_a_series_keeps_its_id_after_a_restart() -> None:
    medium = MemoryMedium()
    before = open_test_store(medium, scrapers=SCRAPERS)
    before.append_batch([(MEM, 1, 1.0), (_sent("a"), 5, 1.0), (DISK, 1, 1.0)])
    before.drop_series(MEM, "a test")
    before.close()
    store = open_test_store(medium.crash(), scrapers=SCRAPERS)
    result = store.append_batch(
        [
            (_sent("a"), 5, 1.0),  # a duplicate
            (_sent("a"), 4, 1.0),  # out of order
            (_sent("b"), 6, 1.0),  # not the leader's
            (_sent("a"), 6, 1.0),
            (MEM, -1, 1.0),  # dropped, and this defines nothing
            (CPU, 1, 1.0),  # new
        ]
    )
    assert (result.duplicates, result.not_leader) == ((0,), (2,))
    assert [index for index, _ in result.rejected] == [1, 4]
    assert result.series_ids == (2, 2, 2, 2, None, 4)
    store.close()


def test_a_series_whose_samples_left_memory_is_still_named() -> None:
    medium = MemoryMedium()
    store = open_test_store(medium, segment_size=32)  # every batch rolls the log
    store.append_batch([(MEM, 1, 1.0), (CPU, 4, 1.0), (CPU, 5, 1.0)])
    for time in range(2, 6):
        store.append_batch([(MEM, time, 1.0)])
    # Memory holds its newest sample only, so the one at 4 is late, not a duplicate.
    assert [sample.timestamp for _, _, sample in store.held(CPU)] == [5]
    late = [(CPU, 4, 1.0)]
    assert store.append_batch(late).series_ids == (2,)
    store.close()
    restarted = open_test_store(medium.crash(), segment_size=32)
    result = restarted.append_batch(late)
    assert _refusals(result) == [(0, OutOfOrderSample)]
    assert result.series_ids == (2,)
    restarted.close()


# --- any batch ------------------------------------------------------------------------------

_LABELS = st.sampled_from(
    [
        CPU,
        MEM,
        TOO_LONG,
        _sent("a"),
        _sent("b"),
        _sent("a", MEM),
        _sent("b", MEM),
        _sent("a", TOO_LONG),
        {**CPU, "__replica__": "a"},
        {**CPU, "gregoreo_cluster": "eu"},
    ]
)
_BATCH = st.lists(
    st.tuples(_LABELS, st.sampled_from([-1, 1, 2, 3, 40_000]), st.sampled_from([0.0, 1.0])),
    max_size=6,
)
_STEPS = st.lists(
    st.one_of(_BATCH, st.sampled_from(["restart", "drop cpu", "drop mem"])), max_size=6
)


@given(_STEPS)
def test_any_batch_names_what_the_log_defines(
    steps: list[list[tuple[dict[str, str], int, float]] | str],
) -> None:
    def _named(labels: dict[str, str]) -> Labels | None:
        """The series the page says these labels name: none for one scraper label
        alone, and the replica label is never part of it."""
        if ("gregoreo_cluster" in labels) != ("__replica__" in labels):
            return None
        return Labels.of({n: v for n, v in labels.items() if n != "__replica__"})

    medium = MemoryMedium()
    store = open_test_store(medium, segment_size=256, scrapers=SCRAPERS)
    try:
        for step in steps:
            if step == "restart":
                store.close()
                medium = medium.crash()
                store = open_test_store(medium, segment_size=256, scrapers=SCRAPERS)
            elif isinstance(step, str):
                store.drop_series({"__name__": step.removeprefix("drop ")}, "a test")
            else:
                result = store.append_batch(step)
                defined = _in_the_log(store)
                names = [_named(labels) for labels, _, _ in step]
                assert result.series_ids == tuple(
                    None if name is None else defined.get(name) for name in names
                )
                refused = {index for index, _ in result.rejected}
                for index, series_id in enumerate(result.series_ids):
                    outcome = (
                        "refused"
                        if index in refused
                        else "duplicate"
                        if index in result.duplicates
                        else "not the leader's"
                        if index in result.not_leader
                        else "written"
                    )
                    event(f"{outcome}, {'no series' if series_id is None else 'a series'}")
    finally:
        store.close()
