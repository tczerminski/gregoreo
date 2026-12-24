"""A batch's admission: what becomes of each sample before anything is written.

`admit` is the loop `TimeSeriesStore.append_batch` runs first: per sample,
the empty-label guard (docs/adr/0037), the scraping leaders' decision (docs/adr/0034),
the registry's record (order, duplicates) and the log's encoder, with the
undo each refusal needs. It writes nothing and applies nothing: what it
returns, `Admitted`, is what the store then makes durable.

Each case is the store's existing one (tests/test_store.py, test_batch.py,
test_scraping_store.py), stated against `admit` with a real `SeriesRegistry`, a
real `ScrapingLeaders` and the log's own encoder (`LogWriter.encode`), so the
expected values are the store's documented contract, never `admit`'s
output. The undos are seen through what a later sample of the same batch
gets: a series ID handed out again, a leader elected again.

Imports of `gregoreo.ingest.application.admission` sit inside the helpers, so this
file collects before the module exists.
"""

from typing import Any

from gregoreo.facts.domain import (
    Labels,
    LabelTooLong,
    OutOfOrderSample,
    Sample,
    SampleAppended,
    SampleConflict,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesId,
    TimeOutOfRange,
    TooOld,
)
from gregoreo.facts.domain.audit import DecidingSample
from gregoreo.facts.domain.scraping import (
    MissingClusterLabel,
    MissingReplicaLabel,
    ScrapersConfig,
    ScrapingLeaders,
)
from gregoreo.ingest.application.admission import Admitted
from gregoreo.ingest.domain.registry import SeriesRegistry
from gregoreo.ingest.infrastructure.log_writer import LogWriter

CPU = {"__name__": "cpu"}
CPU_A = {"__name__": "cpu", "host": "a"}
CPU_B = {"__name__": "cpu", "host": "b"}
SCRAPERS = ScrapersConfig()  # the defaults: gregoreo_cluster, __replica__, 30 s
TOO_LONG = {"__name__": "x" * 256}  # the log can't encode its labels (tests/test_batch.py)


def _sent(cluster: str, replica: str, **extra: str) -> dict[str, str]:
    """A sample's labels as a replica of a scraping cluster sends them."""
    return {**CPU, **extra, "gregoreo_cluster": cluster, "__replica__": replica}


def _stored(cluster: str, **extra: str) -> Labels:
    """The series the cluster's samples become: the replica label gone, the cluster kept."""
    return Labels.of({**CPU, **extra, "gregoreo_cluster": cluster})


def _registry(*series: tuple[dict[str, str], int, float]) -> SeriesRegistry:
    """A registry holding one sample of each series, IDs from 1, as the log applied them."""
    registry, lsn = SeriesRegistry(), 0
    for i, (labels, t, v) in enumerate(series, start=1):
        registry.apply(SeriesDefined(SeriesId(i), Labels.of(labels)), lsn := lsn + 1)
        registry.apply(SampleAppended(SeriesId(i), Sample(t, v)), lsn := lsn + 1)
    return registry


def _leaders(
    config: ScrapersConfig | None = SCRAPERS, *changes: ScrapingLeaderChanged
) -> ScrapingLeaders:
    leaders = ScrapingLeaders(config)
    for change in changes:
        leaders.apply(change)
    return leaders


def _admit(
    samples: list[tuple[dict[str, str], int, float]],
    registry: SeriesRegistry | None = None,
    leaders: ScrapingLeaders | None = None,
    oldest: int | None = None,
    newest: int | None = None,
) -> Admitted:
    from gregoreo.ingest.application.admission import admit

    registry = SeriesRegistry() if registry is None else registry
    leaders = _leaders() if leaders is None else leaders
    return admit(
        samples, registry.scratchpad(oldest, newest), leaders.scratchpad(), LogWriter.encode
    )


def _accepted(admitted: Admitted) -> list[tuple[int, list[Any]]]:
    return [(index, events) for index, events, _ in admitted.accepted]


def _refused(admitted: Admitted) -> list[tuple[int, type, str]]:
    return [(i, type(e), str(e)) for i, e in admitted.rejected]


def _outcomes(admitted: Admitted) -> tuple[list[Any], list[Any], list[Any], int]:
    """Everything `Admitted` says besides the accepted samples and their encodings."""
    return (
        [(i, type(e)) for i, e in admitted.rejected],
        list(admitted.duplicates),
        list(admitted.not_leader),
        admitted.count,
    )


def _encoded_as_the_log_encodes(admitted: Admitted) -> None:
    """One encoding per accepted sample, in order, each the log's own of its events."""
    assert list(admitted.encoded) == [LogWriter.encode(e) for _, e, _ in admitted.accepted]


def test_admitted_is_a_frozen_value_with_the_outcome_fields() -> None:
    import dataclasses

    from gregoreo.ingest.application.admission import Admitted

    assert dataclasses.is_dataclass(Admitted)
    # The class's own parameters: typeshed declares no __dataclass_params__.
    assert vars(Admitted)["__dataclass_params__"].frozen
    assert {f.name for f in dataclasses.fields(Admitted)} == {
        "accepted",
        "encoded",
        "rejected",
        "duplicates",
        "not_leader",
        "count",
        "series_ids",
    }


def test_an_empty_batch_admits_nothing() -> None:
    admitted = _admit([])
    assert admitted.accepted == []
    assert admitted.encoded == []
    assert _outcomes(admitted) == ([], [], [], 0)


def test_every_sample_is_counted_and_the_good_ones_carry_their_cause() -> None:
    admitted = _admit([(CPU_A, 1, 0.1), (CPU_B, 1, 0.2), (CPU_A, 2, 0.3)])
    assert _accepted(admitted) == [
        (
            0,
            [
                SeriesDefined(SeriesId(1), Labels.of(CPU_A)),
                SampleAppended(SeriesId(1), Sample(1, 0.1)),
            ],
        ),
        (
            1,
            [
                SeriesDefined(SeriesId(2), Labels.of(CPU_B)),
                SampleAppended(SeriesId(2), Sample(1, 0.2)),
            ],
        ),
        (2, [SampleAppended(SeriesId(1), Sample(2, 0.3))]),  # defined once per batch
    ]
    # The sample as stored, what a change's audit entry carries as its cause.
    assert [s for _, _, s in admitted.accepted] == [
        DecidingSample(Labels.of(CPU_A), 0.1),
        DecidingSample(Labels.of(CPU_B), 0.2),
        DecidingSample(Labels.of(CPU_A), 0.3),
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted) == ([], [], [], 3)


# --- an empty label value (docs/adr/0037; tests/test_store.py) ----------------


def test_an_empty_label_value_is_refused_and_defines_nothing() -> None:
    admitted = _admit(
        [
            ({"__name__": "m", "a": "1"}, 1, 1.0),
            ({"__name__": "m", "a": "1", "b": ""}, 2, 2.0),
            ({"__name__": "up"}, 1, 1.0),
        ]
    )
    assert _refused(admitted) == [(1, ValueError, "label 'b' has an empty value")]
    # The refused sample took no ID: `up` gets the one after `m`.
    assert _accepted(admitted) == [
        (
            0,
            [
                SeriesDefined(SeriesId(1), Labels.of({"__name__": "m", "a": "1"})),
                SampleAppended(SeriesId(1), Sample(1, 1.0)),
            ],
        ),
        (
            2,
            [
                SeriesDefined(SeriesId(2), Labels.of({"__name__": "up"})),
                SampleAppended(SeriesId(2), Sample(1, 1.0)),
            ],
        ),
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted)[1:] == ([], [], 3)


def test_an_empty_label_value_is_refused_before_the_leaders_decide() -> None:
    # An empty scraper label is an empty label first (tests/test_scraping_store.py):
    # the refusal elects nothing, so the replica's next sample still elects.
    admitted = _admit(
        [
            ({**CPU, "gregoreo_cluster": "eu", "__replica__": ""}, 1, 1.0),
            ({**CPU, "gregoreo_cluster": "", "__replica__": "a"}, 1, 1.0),
            (_sent("eu", "b"), 2, 1.0),
        ]
    )
    assert _refused(admitted) == [
        (0, ValueError, "label '__replica__' has an empty value"),
        (1, ValueError, "label 'gregoreo_cluster' has an empty value"),
    ]
    [(index, events)] = _accepted(admitted)
    assert index == 2
    assert events[0] == ScrapingLeaderChanged("eu", None, "b", 2)


# --- one of the two scraper labels alone (docs/adr/0034; tests/test_scraping_store.py) ------


def test_a_sample_with_one_of_the_two_scraper_labels_is_refused() -> None:
    admitted = _admit(
        [
            ({**CPU, "__replica__": "a"}, 1, 1.0),
            ({**CPU, "gregoreo_cluster": "eu"}, 1, 1.0),
            (CPU, 1, 1.0),  # neither: no scraping cluster's, passes as it is
        ]
    )
    assert _refused(admitted) == [
        (0, MissingClusterLabel, "replica label without a cluster label"),
        (1, MissingReplicaLabel, "cluster label without a replica label"),
    ]
    assert _accepted(admitted) == [
        (
            2,
            [
                SeriesDefined(SeriesId(1), Labels.of(CPU)),
                SampleAppended(SeriesId(1), Sample(1, 1.0)),
            ],
        )
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted)[1:] == ([], [], 3)


# --- not the leader (docs/adr/0034; tests/test_scraping_store.py) -------------------------


def test_a_non_leader_s_sample_is_dropped_and_answered_as_accepted() -> None:
    leaders = _leaders(SCRAPERS, ScrapingLeaderChanged("eu", None, "a", 1))
    admitted = _admit([(_sent("eu", "b"), 2, 1.0)], leaders=leaders)
    assert admitted.accepted == []
    assert admitted.encoded == []
    assert _outcomes(admitted) == ([], [], [0], 1)


def test_a_leader_change_goes_before_its_sample_and_the_other_replica_is_dropped() -> None:
    admitted = _admit([(_sent("eu", "a"), 1, 1.0), (_sent("eu", "b"), 2, 1.0)])
    assert _accepted(admitted) == [
        (
            0,
            [
                ScrapingLeaderChanged("eu", None, "a", 1),
                SeriesDefined(SeriesId(1), _stored("eu")),
                SampleAppended(SeriesId(1), Sample(1, 1.0)),
            ],
        )
    ]
    # The cause is the series as stored: the replica label gone.
    assert [s for _, _, s in admitted.accepted] == [DecidingSample(_stored("eu"), 1.0)]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted) == ([], [], [1], 2)


# --- out of order, and the registry's other refusals (tests/test_batch.py) ---------


def test_out_of_order_samples_are_refused_one_by_one() -> None:
    registry = _registry((CPU_A, 5, 0.1))
    admitted = _admit(
        [
            (CPU_A, 4, 0.2),  # before the stored one
            (CPU_B, 3, 0.3),
            (CPU_B, 2, 0.4),  # before the one just before it in this batch
            ({"__name__": "mem"}, 1, 0.7),
        ],
        registry=registry,
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [
        (0, OutOfOrderSample),
        (2, OutOfOrderSample),
    ]
    assert _accepted(admitted) == [
        (
            1,
            [
                SeriesDefined(SeriesId(2), Labels.of(CPU_B)),
                SampleAppended(SeriesId(2), Sample(3, 0.3)),
            ],
        ),
        (
            3,
            [
                SeriesDefined(SeriesId(3), Labels.of({"__name__": "mem"})),
                SampleAppended(SeriesId(3), Sample(1, 0.7)),
            ],
        ),
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted)[1:] == ([], [], 4)


def test_a_conflict_and_a_sample_past_the_bounds_are_refused() -> None:
    registry = _registry((CPU_A, 5, 0.1))
    admitted = _admit(
        [(CPU_A, 5, 0.2), (CPU_B, 1, 0.3), (CPU_B, 6, 0.4)], registry=registry, oldest=2
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [(0, SampleConflict), (1, TooOld)]
    assert _accepted(admitted) == [
        (
            2,
            [
                SeriesDefined(SeriesId(2), Labels.of(CPU_B)),
                SampleAppended(SeriesId(2), Sample(6, 0.4)),
            ],
        )
    ]
    assert _outcomes(admitted)[1:] == ([], [], 3)


def test_a_takeover_whose_sample_is_refused_is_undone() -> None:
    # The leader a at 10, timeout 1; series y got a sample at 30 with no
    # scrapers' config. b's sample at 20 would take over, but is out of order on y: the
    # takeover is undone, so b's next sample at 21 takes over from a, a
    # change from a again (not "b is already the leader").
    fast = ScrapersConfig(failover_timeout_ms=1)
    leaders = _leaders(fast, ScrapingLeaderChanged("eu", None, "a", 10))
    registry = _registry(({**CPU, "host": "y", "gregoreo_cluster": "eu"}, 30, 1.0))
    admitted = _admit(
        [(_sent("eu", "b", host="y"), 20, 1.0), (_sent("eu", "b", host="x"), 21, 1.0)],
        registry=registry,
        leaders=leaders,
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [(0, OutOfOrderSample)]
    [(index, events)] = _accepted(admitted)
    assert index == 1
    assert events[0] == ScrapingLeaderChanged("eu", "a", "b", 21)


# --- a duplicate (docs/adr/0033, "Idempotent retries"; tests/test_batch.py) ---------


def test_a_duplicate_is_accepted_and_admits_nothing() -> None:
    registry = _registry((CPU_A, 5, 0.1))
    admitted = _admit([(CPU_A, 5, 0.1), (CPU_B, 1, 0.2), (CPU_B, 1, 0.2)], registry=registry)
    assert _accepted(admitted) == [
        (
            1,
            [
                SeriesDefined(SeriesId(2), Labels.of(CPU_B)),
                SampleAppended(SeriesId(2), Sample(1, 0.2)),
            ],
        )
    ]
    _encoded_as_the_log_encodes(admitted)
    # Of a retained sample, and of an earlier one of this batch.
    assert _outcomes(admitted) == ([], [0, 2], [], 3)


def test_a_duplicate_elects_no_leader() -> None:
    # eu's series was written with no scrapers' config: no leader. Replica a sends
    # that same sample: a duplicate, so its election is undone, and b's next
    # sample elects b (tests/test_scraping_store.py; replay never sees a duplicate).
    registry = _registry(({**CPU, "gregoreo_cluster": "eu"}, 5, 1.0))
    admitted = _admit([(_sent("eu", "a"), 5, 1.0), (_sent("eu", "b"), 6, 1.0)], registry=registry)
    assert _outcomes(admitted) == ([], [0], [], 2)
    assert _accepted(admitted) == [
        (
            1,
            [
                ScrapingLeaderChanged("eu", None, "b", 6),
                SampleAppended(SeriesId(1), Sample(6, 1.0)),
            ],
        )
    ]


# --- a sample the log can't encode, and its undo (tests/test_batch.py) --------------


def test_an_unencodable_sample_is_refused_and_its_definition_undone() -> None:
    admitted = _admit(
        [
            (TOO_LONG, 1, 0.5),
            (TOO_LONG, 2, 0.6),  # and so not this one either: no definition left behind
            ({"__name__": "mem"}, 1, 0.7),
        ]
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [
        (0, LabelTooLong),
        (1, LabelTooLong),
    ]
    # The refused definition took no ID: mem gets the first.
    assert _accepted(admitted) == [
        (
            2,
            [
                SeriesDefined(SeriesId(1), Labels.of({"__name__": "mem"})),
                SampleAppended(SeriesId(1), Sample(1, 0.7)),
            ],
        )
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted)[1:] == ([], [], 3)


def test_an_unencodable_sample_leaves_its_series_clock_alone() -> None:
    # A timestamp past u64 passes the order check but not the encoder; the
    # series' newest time goes back, or later samples would be refused
    # against one never written.
    registry = _registry((CPU_A, 5, 0.1))
    admitted = _admit(
        [(CPU_A, 2**64, 0.2), (CPU_A, 6, 0.3), (CPU_A, 2**64, 0.4), (CPU_A, 7, 0.5)],
        registry=registry,
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [
        (0, TimeOutOfRange),
        (2, TimeOutOfRange),
    ]
    assert _accepted(admitted) == [
        (1, [SampleAppended(SeriesId(1), Sample(6, 0.3))]),
        (3, [SampleAppended(SeriesId(1), Sample(7, 0.5))]),
    ]
    _encoded_as_the_log_encodes(admitted)


def test_an_unencodable_sample_elects_no_leader() -> None:
    # The election rides in the refused sample's events: undone with it, so
    # the other replica's next sample elects (no leader before), and the
    # refused definition's ID is handed out again.
    admitted = _admit(
        [
            ({**TOO_LONG, "gregoreo_cluster": "eu", "__replica__": "a"}, 1, 1.0),
            (_sent("eu", "b"), 2, 1.0),
        ]
    )
    assert [(i, t) for i, t, _ in _refused(admitted)] == [(0, LabelTooLong)]
    assert _accepted(admitted) == [
        (
            1,
            [
                ScrapingLeaderChanged("eu", None, "b", 2),
                SeriesDefined(SeriesId(1), _stored("eu")),
                SampleAppended(SeriesId(1), Sample(2, 1.0)),
            ],
        )
    ]
    _encoded_as_the_log_encodes(admitted)
    assert _outcomes(admitted)[1:] == ([], [], 2)


def test_admission_changes_neither_the_registry_nor_the_leaders() -> None:
    # Decided, not applied: the store applies after the batch is durable.
    registry = _registry((CPU_A, 5, 0.1))
    leaders = _leaders(SCRAPERS, ScrapingLeaderChanged("eu", None, "a", 1))
    _admit(
        [(CPU_A, 6, 0.2), (CPU_B, 1, 0.3), (_sent("eu", "a"), 2, 1.0), (_sent("us", "x"), 3, 1.0)],
        registry=registry,
        leaders=leaders,
    )
    held = registry.get(Labels.of(CPU_A))
    assert held is not None
    assert held.samples == [Sample(5, 0.1)]
    assert registry.get(Labels.of(CPU_B)) is None
    assert leaders.table() == {"eu": ("a", 1)}
