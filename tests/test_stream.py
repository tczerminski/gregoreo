"""`Stream`: the frames of one connection as batches of the store, and what the
client is told (gregoreo/facts/docs/port.md, the authority on every rule here).

A stream does no I/O: it takes a frame and gives the frames to send back, the news of
the store's state first, then its one acknowledgement. So each test hands it frames as a
client would and compares the answer with the page; what was written, and the ids, are
read back from the log.
"""

import math
import struct
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import replace
from functools import partial
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
)
from gregoreo.facts.domain.bundle import Accepted, Bundle, BundleRefusal, Refused
from gregoreo.facts.domain.checks import Check, Notification
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    Block,
    EndCode,
    Frame,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    RefusalCode,
    Samples,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import encode
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.application.stream import Stream
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivering import Receiver
from tests.faults import for_each_failure
from tests.medium_tools import PortSpy, files
from tests.reported_kinds import remove
from tests.stores import events_from, log_of, open_store_over, open_test_store, whole_records
from tests.traced_memory import traced_peak

CPU = {"__name__": "cpu"}
MEM = {"__name__": "mem"}
DISK = {"__name__": "disk"}
SCRAPERS = ScrapersConfig()  # gregoreo_cluster, __replica__, 30 s
AT = 1_796_997_731_000  # the wall clock of every store here, ms
POISON = 666.0
NOTHING_OWED = Owed.Summary(0, 0)
NO_REPORTS = Samples(())

type Pairs = Sequence[tuple[str, str]]


class Buggy(Check):
    """Fires over 50, one alert per host, and raises on POISON."""

    def __init__(self, name: str = "buggy") -> None:
        super().__init__(name, {}, 50.0, independent_by=["host"])

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError("float division by zero")
        return super().evaluate(current, sample)


class NanBuggy(Check):
    """Raises on a value that is not a number, which `evaluate` never sees."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended) and math.isnan(entry.event.sample.value):
            raise ZeroDivisionError("float division by zero")
        super().apply(entry)


class Outbox(Receiver):
    """Takes every notification, or none while `down`."""

    def __init__(self, *, down: bool = False) -> None:
        self.down = down

    @override
    def notify(self, notification: Notification) -> list[Receipt]:
        if self.down:
            raise RuntimeError("receiver is down")
        return [Receipt("ops", "", "")]


def _open(
    medium: MemoryMedium | PortSpy | None = None,
    projections: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    clock: Callable[[], int] = lambda: AT,
    **settings: Any,
) -> TimeSeriesStore:
    medium = MemoryMedium() if medium is None else medium
    return open_test_store(medium, projections, receiver, clock, **settings)


def _sent(replica: str, labels: Mapping[str, str] = CPU, cluster: str = "eu") -> dict[str, str]:
    """A series' labels as a replica of a scraping cluster sends them."""
    return {**labels, "gregoreo_cluster": cluster, "__replica__": replica}


def _host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def _labelled(*series: tuple[Mapping[str, str] | Pairs, *tuple[tuple[int, float], ...]]) -> Any:
    """LABELLED_SAMPLES: each series its labels, then its samples."""
    return LabelledSamples(
        tuple(
            LabelledSeries(
                tuple(labels.items() if isinstance(labels, Mapping) else labels), samples
            )
            for labels, *rest in series
            for samples in [tuple(rest)]
        )
    )


def _block(time: int, *samples: tuple[int, float], replica: int = 0) -> Block:
    """A block of samples at `time`, (series id, value) each."""
    return Block(time, replica, tuple(v for _, v in samples), tuple(i for i, _ in samples))


def _take(stream: Stream, frame: Samples | LabelledSamples) -> tuple[list[Frame], Acknowledged]:
    """What the client is told of the state, then the acknowledgement, the last frame
    and the only one of its kind. Each has bytes: the codec refuses what the page does."""
    *news, last = stream.take(frame)
    assert isinstance(last, Acknowledged)
    assert all(isinstance(f, ProblemOpen | ProblemClosed | Owed.Summary) for f in news)
    for told in (*news, last):
        encode(told)
    return news, last


def _ack(stream: Stream, frame: Samples | LabelledSamples) -> Acknowledged:
    return _take(stream, frame)[1]


def _news(stream: Stream, frame: Samples | LabelledSamples = NO_REPORTS) -> list[Frame]:
    return _take(stream, frame)[0]


def _refused(ack: Acknowledged) -> list[tuple[int, int]]:
    """(place, code) of each refusal. Its text is for people, but there is one."""
    assert all(refusal.text for refusal in ack.refused)
    return [(refusal.place, refusal.code) for refusal in ack.refused]


def _events[E](store: TimeSeriesStore, kind: type[E]) -> list[tuple[int, E]]:
    """The log's facts of one kind, each with its LSN."""
    return [(r.lsn, r.event) for r in events_from(log_of(store)) if isinstance(r.event, kind)]


def _ids(store: TimeSeriesStore) -> dict[Labels, int]:
    """The series the log defines and has not dropped."""
    dropped = {i for _, drop in _events(store, SeriesDropped) for i in drop.series_ids}
    return {
        d.labels: d.series_id
        for _, d in _events(store, SeriesDefined)
        if d.series_id not in dropped
    }


def _written(store: TimeSeriesStore) -> list[tuple[int, int, float]]:
    """The samples in the log, (series id, time, value), in order."""
    return [
        (s.series_id, s.sample.timestamp, s.sample.value) for _, s in _events(store, SampleAppended)
    ]


def _files(medium: MemoryMedium) -> dict[str, Any]:
    return files(medium)


# --- the page's own example ------------------------------------------------------------


def test_the_example_of_the_page() -> None:
    up = {"__name__": "up", "job": "api"}
    with _open() as store:
        stream = Stream(store)
        news, ack = _take(stream, _labelled((up, (1000, 1.0), (500, 0.0))))
        assert news == [NOTHING_OWED]
        series_id = _ids(store)[Labels.of(up)]
        assert ack.up_to == 2
        assert ack.series == ((series_id, 0),)
        assert _refused(ack) == [(2, RefusalCode.OUT_OF_ORDER)]
        news, ack = _take(stream, Samples((_block(2000, (series_id, 1.0)),)))
        assert (news, ack) == ([], Acknowledged(3, (), ()))
        assert _written(store) == [(series_id, 1000, 1.0), (series_id, 2000, 1.0)]


# --- the series of an acknowledgement ----------------------------------------------------


def test_each_series_gets_the_id_the_log_gave_it_in_the_order_of_the_frame() -> None:
    with _open() as store:
        Stream(store).take(_labelled((DISK, (1, 1.0))))
        ack = _ack(
            Stream(store), _labelled((MEM, (1, 1.0)), (DISK, (2, 1.0)), (CPU, (1, 1.0), (2, 1.0)))
        )
        ids = _ids(store)
        named = [ids[Labels.of(labels)] for labels in (MEM, DISK, CPU)]
        assert len(set(named)) == 3
        assert ack == Acknowledged(4, tuple((i, 0) for i in named), ())


def test_the_same_labels_twice_in_a_frame_are_named_twice() -> None:
    with _open() as store:
        ack = _ack(
            Stream(store), _labelled((CPU, (1, 1.0)), (MEM, (1, 1.0)), (CPU, (1, 2.0), (2, 2.0)))
        )
        cpu, mem = _ids(store)[Labels.of(CPU)], _ids(store)[Labels.of(MEM)]
        assert ack.series == ((cpu, 0), (mem, 0), (cpu, 0))
        assert _refused(ack) == [(3, RefusalCode.SAMPLE_CONFLICT)]
        assert _written(store) == [(cpu, 1, 1.0), (mem, 1, 1.0), (cpu, 2, 2.0)]


def test_labels_name_a_series_in_any_order_and_without_their_empty_values() -> None:
    with _open() as store:
        ack = _ack(
            Stream(store),
            _labelled(
                ([("job", "api"), ("zone", ""), ("__name__", "cpu")], (1, 1.0)),
                ([("__name__", "cpu"), ("job", "api")], (2, 1.0)),
            ),
        )
        [(labels, series_id)] = _ids(store).items()
        assert labels == Labels.of({**CPU, "job": "api"})
        assert ack == Acknowledged(2, ((series_id, 0), (series_id, 0)), ())


def test_a_series_whose_first_sample_is_refused_is_not_there() -> None:
    with _open() as store:
        ack = _ack(Stream(store), _labelled((CPU, (-1, 1.0)), (MEM, (1, 1.0))))
        assert ack.series == ((0, 0), (_ids(store)[Labels.of(MEM)], 0))
        assert _refused(ack) == [(1, RefusalCode.TIME_OUT_OF_RANGE)]
        assert Labels.of(CPU) not in _ids(store)


def test_a_series_defined_later_in_the_frame_is_named_where_its_refused_sample_stood() -> None:
    with _open() as store:
        ack = _ack(Stream(store), _labelled((CPU, (-1, 1.0)), (CPU, (1, 1.0))))
        assert ack.series == ((_ids(store)[Labels.of(CPU)], 0),) * 2


def test_a_known_series_gets_its_id_also_when_every_sample_of_the_frame_is_refused() -> None:
    with _open() as store:
        Stream(store).take(_labelled((MEM, (1, 1.0)), (CPU, (5, 1.0))))
        ack = _ack(Stream(store), _labelled((CPU, (4, 1.0), (5, 2.0))))
        assert ack.series == ((_ids(store)[Labels.of(CPU)], 0),)
        assert _refused(ack) == [
            (1, RefusalCode.OUT_OF_ORDER),
            (2, RefusalCode.SAMPLE_CONFLICT),
        ]


class _KeepsDrops(LogWriter):
    """Leaves an aged-out drop in the catalog, as a crash right after the delete does."""

    @override
    def compact_catalog(self, next_series_id: int) -> bool:
        return False


def _handed_out_up_to(next_id: int) -> MemoryMedium:
    """A log whose next series gets `next_id`: the catalog's header says how many ids
    were given, and the real writer writes it when a dropped series leaves the catalog."""
    medium, now = MemoryMedium(), [1]
    with open_store_over(
        _KeepsDrops(medium, 32),
        (),
        lambda: now[0],
        retention=Retention(ttl_ms=2),
        scrapers=None,
    ) as store:
        store.append(DISK, 1, 1.0)
        store.drop_series(DISK, "a test")
        for time in range(2, 10):
            now[0] = time
            store.append(MEM, time, 1.0)
    log = LogWriter(medium, 32)
    list(log.recover()[1])
    log.finish_recovery()
    assert log.compact_catalog(next_id)
    log.close()
    return medium


def test_an_id_over_32_bits_is_not_told() -> None:
    with _open(_handed_out_up_to(2**32 - 1)) as store:
        stream = Stream(store)
        fits, over = _labelled((CPU, (1, 1.0))), _labelled((DISK, (1, 1.0)))
        assert _ack(stream, fits).series == ((2**32 - 1, 0),)
        assert _ack(stream, over) == Acknowledged(2, ((0, 0),), ())
        assert _ids(store)[Labels.of(DISK)] == 2**32
        # The one goes on by its id, the other with its labels, known by now.
        block = Samples((_block(2, (2**32 - 1, 2.0)),))
        assert _ack(stream, block) == Acknowledged(3, (), ())
        assert _ack(stream, _labelled((DISK, (2, 2.0)))) == Acknowledged(4, ((0, 0),), ())
        assert _written(store)[-2:] == [(2**32 - 1, 2, 2.0), (2**32, 2, 2.0)]


def test_a_replica_of_an_id_over_32_bits_is_not_told_either() -> None:
    with _open(_handed_out_up_to(2**32), scrapers=SCRAPERS) as store:
        assert _ack(Stream(store), _labelled((_sent("a"), (1, 1.0)))).series == ((0, 0),)
        assert _written(store)[-1] == (2**32, 1, 1.0)


# --- refusals ----------------------------------------------------------------------------


def test_a_rule_about_the_labels_refuses_every_sample_of_the_series() -> None:
    too_many = {**CPU, **{f"l{i}": "x" for i in range(255)}}
    with _open(scrapers=SCRAPERS) as store:
        ack = _ack(
            Stream(store),
            _labelled(
                ({"job": "api"}, (1, 1.0), (2, 1.0)),
                (CPU, (1, 1.0)),
                ([("__name__", "cpu"), ("a", "1"), ("a", "")], (1, 1.0), (2, 1.0)),
                ({**CPU, "a": "é" * 128}, (1, 1.0), (2, 1.0)),
                (too_many, (1, 1.0), (2, 1.0)),
                ({**CPU, "__replica__": "a"}, (1, 1.0), (2, 1.0)),
                ({**CPU, "gregoreo_cluster": "eu"}, (1, 1.0), (2, 1.0)),
                (CPU, (2, 1.0)),
                ([("__name__", "")], (1, 1.0)),
            ),
        )
        cpu = _ids(store)[Labels.of(CPU)]
        assert _refused(ack) == [
            (1, RefusalCode.NO_METRIC_NAME),
            (2, RefusalCode.NO_METRIC_NAME),
            (4, RefusalCode.DUPLICATE_LABEL_NAME),
            (5, RefusalCode.DUPLICATE_LABEL_NAME),
            (6, RefusalCode.LABEL_TOO_LONG),
            (7, RefusalCode.LABEL_TOO_LONG),
            (8, RefusalCode.TOO_MANY_LABELS),
            (9, RefusalCode.TOO_MANY_LABELS),
            (10, RefusalCode.MISSING_CLUSTER_LABEL),
            (11, RefusalCode.MISSING_CLUSTER_LABEL),
            (12, RefusalCode.MISSING_REPLICA_LABEL),
            (13, RefusalCode.MISSING_REPLICA_LABEL),
            (15, RefusalCode.NO_METRIC_NAME),
        ]
        assert ack.up_to == 15
        none = (0, 0)
        assert ack.series == (none, (cpu, 0), none, none, none, none, none, (cpu, 0), none)
        assert _written(store) == [(cpu, 1, 1.0), (cpu, 2, 1.0)]


def test_an_error_the_page_has_no_code_for_is_not_acknowledged() -> None:
    # No sender's bytes decode to such a label: it stands for a bug. A code for it would
    # make the client drop a sample nobody judged, so there is no answer at all, and
    # what the frame wrote is written once when it is sent again.
    with _open() as store:
        bug = _labelled((CPU, (1, 1.0)), ({**MEM, "host": "\ud800"}, (1, 1.0)))
        with pytest.raises(TypeError, match="no refusal code"):
            Stream(store).take(bug)
        ack = _ack(Stream(store), _labelled((CPU, (1, 1.0)), (MEM, (1, 1.0))))
        assert (ack.up_to, ack.refused) == (2, ())
        assert _written(store) == [(1, 1, 1.0), (_ids(store)[Labels.of(MEM)], 1, 1.0)]


def test_a_frame_of_nothing_but_bad_labels_is_acknowledged() -> None:
    with _open() as store:
        ack = _ack(Stream(store), _labelled(({"job": "api"}, (1, 1.0))))
        assert ack.series == ((0, 0),)
        assert (ack.up_to, _refused(ack)) == (1, [(1, RefusalCode.NO_METRIC_NAME)])


def test_a_series_too_large_for_the_log_is_refused_with_its_place() -> None:
    wide = {**CPU, **{f"l{i:03}" + "n" * 200: "v" * 200 for i in range(200)}}
    with _open() as store:
        ack = _ack(Stream(store), _labelled((CPU, (1, 1.0)), (wide, (1, 1.0))))
        assert _refused(ack) == [(2, RefusalCode.TOO_LARGE)]
        assert ack.series == ((_ids(store)[Labels.of(CPU)], 0), (0, 0))


def _by_labels(_cpu: int, _mem: int) -> LabelledSamples:
    frame: LabelledSamples = _labelled(
        (CPU, (4, 1.0), (5, 2.0), (6, 1.0)),
        (MEM, (AT - 101, 1.0), (AT - 100, 1.0)),
        (CPU, (AT + 21, 1.0), (AT + 20, 1.0), (AT + 20, 1.0)),
    )
    return frame


def _by_ids(cpu: int, mem: int) -> Samples:
    return Samples(
        (
            _block(4, (cpu, 1.0)),
            _block(5, (cpu, 2.0)),
            _block(6, (cpu, 1.0)),
            _block(AT - 101, (mem, 1.0)),
            _block(AT - 100, (mem, 1.0)),
            _block(AT + 21, (cpu, 1.0)),
            _block(AT + 20, (cpu, 1.0), (cpu, 1.0)),
        )
    )


@pytest.mark.parametrize("frame", [_by_labels, _by_ids])
def test_each_refusal_has_the_place_of_its_sample(
    frame: Callable[[int, int], Samples | LabelledSamples],
) -> None:
    now = [100]
    limits = Retention(ttl_ms=100, future_margin_ms=20)
    with _open(clock=lambda: now[0], retention=limits) as store:
        Stream(store).take(_labelled((CPU, (5, 1.0)), (MEM, (5, 1.0))))
        cpu, mem = _ids(store)[Labels.of(CPU)], _ids(store)[Labels.of(MEM)]
        now[0] = AT
        ack = _ack(Stream(store), frame(cpu, mem))
        assert ack.up_to == 8
        # What is too old is that before it is late, or another value (rules 5 and 6).
        assert _refused(ack) == [
            (1, RefusalCode.TOO_OLD),
            (2, RefusalCode.TOO_OLD),
            (3, RefusalCode.TOO_OLD),
            (4, RefusalCode.TOO_OLD),
            (6, RefusalCode.TOO_FAR_IN_FUTURE),
        ]
        assert _written(store)[2:] == [(mem, AT - 100, 1.0), (cpu, AT + 20, 1.0)]


def test_a_sample_by_id_is_late_or_another_value_as_one_with_labels_is() -> None:
    with _open() as store:
        stream = Stream(store)
        [(cpu, _), (mem, _)] = _ack(stream, _labelled((CPU, (5, 1.0)), (MEM, (5, 1.0)))).series
        ack = _ack(
            stream,
            Samples(
                (
                    _block(4, (cpu, 1.0), (mem, 1.0)),
                    _block(5, (cpu, 1.0), (mem, 2.0)),
                    _block(6, (cpu, 1.0), (mem, 1.0), (cpu, 1.0), (mem, 2.0)),
                )
            ),
        )
        assert ack.up_to == 10
        assert ack.series == ()
        # Places 3 and 7 are samples already written: accepted, and not listed.
        assert _refused(ack) == [
            (1, RefusalCode.OUT_OF_ORDER),
            (2, RefusalCode.OUT_OF_ORDER),
            (4, RefusalCode.SAMPLE_CONFLICT),
            (8, RefusalCode.SAMPLE_CONFLICT),
        ]
        assert _written(store)[2:] == [(cpu, 6, 1.0), (mem, 6, 1.0)]


def test_the_bits_of_a_value_are_kept() -> None:
    signalling = struct.unpack("<d", struct.pack("<Q", 0x7FF8_0000_DEAD_BEEF))[0]
    values = (signalling, -0.0, math.inf)
    with _open() as store:
        stream = Stream(store)
        [(cpu, _)] = _ack(stream, _labelled((CPU, *enumerate(values)))).series
        _ack(stream, Samples(tuple(_block(9 + i, (cpu, v)) for i, v in enumerate(values))))
        written = [struct.pack("<d", value) for _, _, value in _written(store)]
        assert written == [struct.pack("<d", value) for value in values * 2]


# --- a bundle ----------------------------------------------------------------------------


def test_a_bundle_is_answered_with_what_the_store_said_of_it() -> None:
    """The store's own words, whichever they are, after the news and with the numbers of the
    stream. No answer at all is of a bundle of no reports, which is accepted."""
    with _open() as store:
        stream = Stream(store)
        refusals = BundleRefusal(2, 15, 900, "another"), BundleRefusal(3, 99, 0, "to come")
        said: list[Any] = [(), (700, 0, 731), refusals, (5,)]
        asked: list[Bundle] = []

        def report_bundle(bundle: Bundle) -> Any:
            asked.append(bundle)
            return said[len(asked) - 1]

        vars(store)["report_bundle"] = report_bundle
        # Whatever they ask for: it is the store that knows what a report is about.
        bundles = [
            Bundle(bytes([n]) * 16, n, tuple(remove("up", place) for place in range(1, count + 1)))
            for n, count in enumerate((0, 3, 3, 1))
        ]
        assert [stream.take(bundle) for bundle in bundles] == [
            [NOTHING_OWED, Accepted(0, ())],
            [Accepted(3, (700, 0, 731))],
            [Refused(6, refusals)],
            [Accepted(7, (5,))],
        ]
        assert all(one is bundle for one, bundle in zip(asked, bundles, strict=True))


def test_what_the_store_raises_of_a_bundle_is_not_an_answer() -> None:
    """It is the process's end, and not that of the stream: no BadFrame."""
    with _open() as store:
        for error in (ValueError("a bug"), KeyError("another"), OSError("the log")):

            def raises(_: Bundle, error: Exception = error) -> Any:
                raise error

            vars(store)["report_bundle"] = raises
            with pytest.raises(type(error)) as raised:
                Stream(store).take(Bundle(bytes(16), 0, ()))
            assert raised.value is error


# --- numbers -----------------------------------------------------------------------------


def test_the_numbers_run_across_the_frames_of_a_stream() -> None:
    with _open() as store:
        stream, other = Stream(store), Stream(store)
        assert _ack(stream, Samples(())) == Acknowledged(0, (), ())
        ack = _ack(stream, _labelled((CPU, (1, 1.0), (2, 1.0)), ({}, (1, 1.0))))
        assert ack.up_to == 3  # a refused sample has a number too
        cpu = ack.series[0][0]
        assert _ack(stream, LabelledSamples(())) == Acknowledged(3, (), ())
        ack = _ack(stream, Samples((_block(2, (cpu, 1.0)), _block(3, (cpu, 1.0), (cpu, 2.0)))))
        assert ack.up_to == 6
        assert _refused(ack) == [(3, RefusalCode.SAMPLE_CONFLICT)]  # a place, not a number
        assert _ack(stream, Samples(())) == Acknowledged(6, (), ())
        # Another stream counts its own reports.
        assert _ack(other, _labelled((MEM, (1, 1.0)))).up_to == 1
        assert _ack(stream, _labelled((MEM, (2, 1.0)))).up_to == 7


def test_a_frame_of_no_reports_writes_nothing() -> None:
    medium = MemoryMedium()
    with _open(medium) as store:
        before = _files(medium)
        stream = Stream(store)
        for frame in (Samples(()), LabelledSamples(())):
            assert _ack(stream, frame) == Acknowledged(0, (), ())
        assert _files(medium) == before


# --- frames that end the stream ------------------------------------------------------------

# Five series, defined before each misfit is tried. `lone` and `solo` were written with no
# scrapers' config, so each holds one of the scraper labels under one.
_LONE = {**CPU, "__replica__": "a"}
_SOLO = {**MEM, "gregoreo_cluster": "eu"}
type Misfit = Callable[[dict[str, int], dict[str, int]], tuple[int, int]]
MISFITS: dict[str, Misfit] = {
    "id 0": lambda _ids, _r: (0, 0),
    "the next id": lambda ids, _r: (max(ids.values()) + 1, 0),
    "the largest id": lambda _ids, _r: (2**32 - 1, 0),
    "a replica not given": lambda ids, r: (ids["eu"], max(r.values()) + 1),
    "the largest replica": lambda ids, _r: (ids["eu"], 2**32 - 1),
    "a replica not given, a plain series": lambda ids, r: (ids["plain"], max(r.values()) + 1),
    "a replica not given, a dropped series": lambda ids, r: (ids["gone"], max(r.values()) + 1),
    "a replica of another cluster": lambda ids, r: (ids["eu"], r["us"]),
    "a replica, a series of no cluster": lambda ids, r: (ids["plain"], r["eu"]),
    "no replica, a series of a cluster": lambda ids, _r: (ids["eu"], 0),
    "no replica, a cluster label from before": lambda ids, _r: (ids["solo"], 0),
    "a series that holds the replica label": lambda ids, _r: (ids["lone"], 0),
    "a series that holds the replica label, a replica": lambda ids, r: (ids["lone"], r["eu"]),
}
_ALONE = "the misfit alone"
_LAST_BLOCK = "after good blocks"
_LAST_SAMPLE = "the last of its block"


@pytest.mark.parametrize("where", [_ALONE, _LAST_BLOCK, _LAST_SAMPLE])
@pytest.mark.parametrize("name", MISFITS)
def test_a_misfit_ends_the_stream_and_nothing_of_its_frame_is_written(
    name: str, where: str
) -> None:
    medium = MemoryMedium()
    with _open(medium) as before:
        before.append_batch([(_LONE, 1, 1.0), (_SOLO, 1, 1.0)])
    with _open(medium, scrapers=SCRAPERS) as store:
        stream = Stream(store)
        plain, eu, us, gone = (
            _ack(stream, _labelled((labels, (1, 1.0)))).series[0]
            for labels in (DISK, _sent("a"), _sent("a", cluster="us"), _host("gone"))
        )
        store.drop_series(_host("gone"), "a test")
        logged = _ids(store)
        ids = {
            "plain": plain[0],
            "eu": eu[0],
            "gone": gone[0],
            "lone": logged[Labels.of(_LONE)],
            "solo": logged[Labels.of(_SOLO)],
        }
        assert max(ids.values()) == max(d.series_id for _, d in _events(store, SeriesDefined))
        series_id, replica = MISFITS[name](ids, {"eu": eu[1], "us": us[1]})
        bad = _block(2, (series_id, 1.0), replica=replica)
        good = {0: plain[0], eu[1]: eu[0], us[1]: us[0]}
        if where == _LAST_BLOCK:
            blocks = (*(_block(2, (i, 1.0), replica=r) for r, i in good.items()), bad)
        elif where == _LAST_SAMPLE and replica in good:
            blocks = (_block(2, (good[replica], 1.0), (series_id, 1.0), replica=replica),)
        else:  # alone, or no good sample can stand beside it: its REPLICA is not one
            blocks = (bad,)
        found = _files(medium)
        with pytest.raises(BadFrame) as ended:
            stream.take(Samples(blocks))
        assert ended.value.code == EndCode.BAD_BODY
        assert str(ended.value)
        assert _files(medium) == found
        # Nor is it held in memory: what the frame held is written by the next stream.
        ack = _ack(Stream(store), _labelled((DISK, (2, 3.0)), (_sent("a"), (2, 3.0))))
        assert ack.refused == ()
        assert _written(store)[-2:] == [(plain[0], 2, 3.0), (eu[0], 2, 3.0)]


def test_without_scrapers_a_series_may_hold_their_labels() -> None:
    with _open() as store:
        stream = Stream(store)
        series = [_LONE, _SOLO, _sent("a"), _sent("b")]
        ack = _ack(stream, _labelled(*((labels, (1, 1.0)) for labels in series)))
        ids = [_ids(store)[Labels.of(labels)] for labels in series]
        assert len(set(ids)) == 4
        # They name no scraper replica: nothing says that the labels are a scraper's.
        assert ack.series == tuple((i, 0) for i in ids)
        assert _ack(stream, Samples((_block(2, *((i, 2.0) for i in ids)),))).refused == ()
        assert _written(store)[4:] == [(i, 2, 2.0) for i in ids]
        with pytest.raises(BadFrame) as ended:
            stream.take(Samples((_block(3, (ids[2], 1.0), replica=1),)))
        assert ended.value.code == EndCode.BAD_BODY


# --- scraper replicas ------------------------------------------------------------------------


def test_the_replicas_of_a_cluster_share_a_series_and_not_a_number() -> None:
    with _open(scrapers=SCRAPERS) as store:
        stream = Stream(store)
        ack = _ack(
            stream,
            _labelled(
                (_sent("a"), (1, 1.0)),
                (_sent("b"), (1, 1.0)),
                (MEM, (1, 1.0)),
                (_sent("a", cluster="us"), (1, 1.0)),
                (_sent("a", MEM), (1, 1.0)),
            ),
        )
        stored = {**CPU, "gregoreo_cluster": "eu"}
        ids = _ids(store)
        eu, us = ids[Labels.of(stored)], ids[Labels.of({**CPU, "gregoreo_cluster": "us"})]
        eu_mem = ids[Labels.of({**MEM, "gregoreo_cluster": "eu"})]
        assert [i for i, _ in ack.series] == [eu, eu, ids[Labels.of(MEM)], us, eu_mem]
        a, b, none, other, again = (replica for _, replica in ack.series)
        assert (none, again) == (0, a)
        assert len({0, a, b, other}) == 4
        assert ack.refused == ()  # the non-leader's sample is accepted, and not written
        assert _written(store) == [
            (eu, 1, 1.0),
            (ids[Labels.of(MEM)], 1, 1.0),
            (us, 1, 1.0),
            (eu_mem, 1, 1.0),
        ]
        # A replica keeps its number for as long as the stream lives.
        later = _ack(stream, _labelled((_sent("b"), (2, 1.0)), (_sent("a"), (2, 1.0))))
        assert later.series == ((eu, b), (eu, a))


def test_by_id_only_the_leader_s_samples_are_written_and_a_failover_still_happens() -> None:
    with _open(scrapers=SCRAPERS) as store:
        stream = Stream(store)
        series = _ack(stream, _labelled((_sent("a"), (1, 1.0)), (_sent("b"), (1, 1.0)))).series
        [(eu, a), (_, b)] = series

        def scraped(time: int, first: int, second: int) -> Acknowledged:
            blocks = (
                _block(time, (eu, 1.0), replica=first),
                _block(time, (eu, 2.0), replica=second),
            )
            return _ack(stream, Samples(blocks))

        # The other's sample comes first, so whoever writes it writes the wrong value.
        assert scraped(2, b, a).refused == ()
        # At the timeout the leader is late, one millisecond later it is gone.
        assert _ack(stream, Samples((_block(30_002, (eu, 9.0), replica=b),))).refused == ()
        assert scraped(30_003, b, a).refused == ()
        assert _written(store) == [(eu, 1, 1.0), (eu, 2, 2.0), (eu, 30_003, 1.0)]
        assert [change for _, change in _events(store, ScrapingLeaderChanged)] == [
            ScrapingLeaderChanged("eu", None, "a", 1),
            ScrapingLeaderChanged("eu", "a", "b", 30_003),
        ]


def test_a_series_no_leader_has_sent_is_not_there() -> None:
    with _open(scrapers=SCRAPERS) as store:
        stream = Stream(store)
        stream.take(_labelled((_sent("a"), (1, 1.0))))
        ack = _ack(stream, _labelled((_sent("b", MEM), (2, 1.0))))
        assert ack == Acknowledged(2, ((0, 0),), ())  # accepted, and no word of a replica
        ack = _ack(stream, _labelled((_sent("a", MEM), (2, 1.0)), (_sent("b", MEM), (2, 1.0))))
        mem = _ids(store)[Labels.of({**MEM, "gregoreo_cluster": "eu"})]
        [(first, a), (second, b)] = ack.series
        assert first == second == mem
        assert len({0, a, b}) == 3


def test_a_replica_s_number_means_nothing_in_another_stream() -> None:
    with _open(scrapers=SCRAPERS) as store:
        one, two = Stream(store), Stream(store)
        [(eu, a)] = _ack(one, _labelled((_sent("a"), (1, 1.0)))).series
        # The id is the same series there, but nobody told this stream of a replica.
        with pytest.raises(BadFrame) as ended:
            two.take(Samples((_block(2, (eu, 1.0), replica=a),)))
        assert ended.value.code == EndCode.BAD_BODY
        # What a stream was told first is its own: here it is b, who does not lead.
        three = Stream(store)
        [(same, b)] = _ack(three, _labelled((_sent("b"), (2, 5.0)))).series
        assert same == eu
        assert _ack(three, Samples((_block(3, (eu, 5.0), replica=b),))).refused == ()
        assert _ack(one, Samples((_block(3, (eu, 1.0), replica=a),))).refused == ()
        assert _written(store) == [(eu, 1, 1.0), (eu, 3, 1.0)]


def test_an_id_learnt_in_another_stream_is_the_same_series() -> None:
    medium = MemoryMedium()
    with _open(medium) as store:
        [(cpu, _)] = _ack(Stream(store), _labelled((CPU, (1, 1.0)))).series
        assert _ack(Stream(store), Samples((_block(2, (cpu, 1.0)),))) == Acknowledged(1, (), ())
    with _open(medium.crash()) as store:
        assert _ack(Stream(store), Samples((_block(3, (cpu, 1.0)),))) == Acknowledged(1, (), ())
        assert _written(store) == [(cpu, 1, 1.0), (cpu, 2, 1.0), (cpu, 3, 1.0)]


def test_the_scraper_labels_are_those_of_the_config() -> None:
    config = ScrapersConfig(cluster_label="dc", replica_label="who")
    sent = {**CPU, "dc": "eu", "who": "a"}
    with _open(scrapers=config) as store:
        stream = Stream(store)
        [(eu, a), (plain, none)] = _ack(
            stream, _labelled((sent, (1, 1.0)), ({**CPU, "job": "x"}, (1, 1.0)))
        ).series
        assert eu == _ids(store)[Labels.of({**CPU, "dc": "eu"})]
        assert (a > 0, none) == (True, 0)
        frame = Samples((_block(2, (eu, 1.0), replica=a), _block(2, (plain, 1.0))))
        assert _ack(stream, frame).refused == ()
        assert _written(store)[2:] == [(eu, 2, 1.0), (plain, 2, 1.0)]


# --- dropped series --------------------------------------------------------------------------


def test_the_id_of_a_dropped_series_is_refused_until_the_series_has_a_new_one() -> None:
    gone = RefusalCode.SERIES_DROPPED
    with _open() as store:
        stream = Stream(store)
        [(cpu, _), (mem, _)] = _ack(stream, _labelled((CPU, (5, 1.0)), (MEM, (5, 1.0)))).series
        store.drop_series(CPU, "a test")
        # The same id later in the block, and in a later block; the others are written.
        ack = _ack(
            stream,
            Samples(
                (_block(6, (cpu, 1.0), (mem, 1.0), (cpu, 1.0)), _block(7, (mem, 1.0), (cpu, 1.0)))
            ),
        )
        assert (ack.up_to, _refused(ack)) == (7, [(1, gone), (3, gone), (5, gone)])
        assert _written(store)[2:] == [(mem, 6, 1.0), (mem, 7, 1.0)]
        # In the next frame, where it is alone.
        assert _refused(_ack(stream, Samples((_block(8, (cpu, 1.0)),)))) == [(1, gone)]
        # With its labels it is another series, which takes what the old one had passed.
        [(again, _)] = _ack(stream, _labelled((CPU, (6, 1.0)))).series
        assert again == _ids(store)[Labels.of(CPU)]
        assert again not in (cpu, mem)
        # The old id stays out of use beside the new one.
        ack = _ack(stream, Samples((_block(9, (cpu, 1.0), (again, 1.0)),)))
        assert _refused(ack) == [(1, gone)]
        assert _written(store)[4:] == [(again, 6, 1.0), (again, 9, 1.0)]


def test_a_dropped_series_is_that_before_any_other_rule() -> None:
    limits = Retention(ttl_ms=100, future_margin_ms=20)
    with _open(retention=limits, scrapers=SCRAPERS) as store:
        stream = Stream(store)
        frame = _labelled((MEM, (AT, 1.0)), (_sent("a"), (AT, 1.0)), (_sent("b"), (AT, 1.0)))
        [(mem, _), (eu, a), (_, b)] = _ack(stream, frame).series
        store.drop_series({**CPU, "gregoreo_cluster": "eu"}, "a test")
        store.drop_series(MEM, "a test")
        blocks = (
            _block(AT - 101, (mem, 1.0)),  # too old
            _block(AT + 21, (mem, 1.0)),  # too far ahead
            _block(AT - 1, (mem, 1.0)),  # late
            _block(AT, (mem, 1.0)),  # written before
            _block(AT, (mem, 2.0)),  # another value
            _block(-1, (mem, 1.0)),
            _block(AT + 1, (eu, 1.0), replica=a),
            _block(AT + 1, (eu, 1.0), replica=b),  # not the leader's
            _block(AT + 1, (eu, 1.0)),  # whose cluster it was is not known any more
        )
        assert _refused(_ack(stream, Samples(blocks))) == [
            (place, RefusalCode.SERIES_DROPPED) for place in range(1, 10)
        ]
        assert _ids(store) == {}


def test_an_id_may_be_of_a_series_the_frame_s_own_write_dropped() -> None:
    # The segment is full after the frame's write, so retention runs before the
    # acknowledgement and drops the series nobody has written to. A sample refused as too
    # old and one not from the leader write nothing, and still name their series. The
    # client learns of the drop as it would a moment later: by code 14.
    now = [1]
    limits = Retention(ttl_ms=10)
    with _open(clock=lambda: now[0], retention=limits, segment_size=32, scrapers=SCRAPERS) as store:
        stream = Stream(store)
        frame = _labelled((CPU, (1, 1.0)), (_sent("a"), (1, 1.0)))
        [(cpu, _), (eu, a)] = _ack(stream, frame).series
        now[0] = 100
        frame = _labelled((CPU, (2, 1.0)), (_sent("b"), (100, 1.0)), (MEM, (100, 1.0)))
        ack = _ack(stream, frame)
        assert [drop.series_ids for _, drop in _events(store, SeriesDropped)] == [(cpu, eu)]
        assert _refused(ack) == [(1, RefusalCode.TOO_OLD)]
        b = ack.series[1][1]
        assert ack.series == ((cpu, 0), (eu, b), (_ids(store)[Labels.of(MEM)], 0))
        assert b not in (0, a)
        frame = Samples((_block(100, (cpu, 1.0)), _block(100, (eu, 1.0), replica=b)))
        gone = RefusalCode.SERIES_DROPPED
        assert _refused(_ack(stream, frame)) == [(1, gone), (2, gone)]
        # With its labels again each is a new series.
        [(again, _)] = _ack(stream, _labelled((CPU, (100, 1.0)))).series
        assert again == _ids(store)[Labels.of(CPU)] != cpu


# --- what is durable -------------------------------------------------------------------------


def test_a_frame_is_one_write() -> None:
    spy = PortSpy(MemoryMedium())
    with _open(spy, scrapers=SCRAPERS) as store:
        stream = Stream(store)

        def appends(frame: Samples | LabelledSamples) -> int:
            before = len(spy.calls)
            stream.take(frame)
            return sum(call.startswith("append wal/") for call in spy.calls[before:])

        assert appends(_labelled((CPU, (1, 1.0)), (MEM, (1, 1.0)), (CPU, (2, 1.0)))) == 1
        cpu, mem = _ids(store)[Labels.of(CPU)], _ids(store)[Labels.of(MEM)]
        blocks = (_block(3, (cpu, 1.0), (mem, 1.0)), _block(4, (cpu, 1.0)), _block(5, (mem, 1.0)))
        assert appends(Samples(blocks)) == 1


def test_a_large_frame_is_one_sync_per_full_record() -> None:
    medium = MemoryMedium()
    with _open(medium) as store:
        stream = Stream(store)
        [(cpu, _)] = _ack(stream, _labelled((CPU, (0, 1.0)))).series
        # The most a frame can hold in blocks of one sample: 32 bytes each.
        count = 262_144 // 32
        blocks = tuple(_block(time, (cpu, 1.0)) for time in range(1, count + 1))
        assert _ack(stream, Samples(blocks)) == Acknowledged(count + 1, (), ())
        [segment] = [name for name in medium.names() if name.startswith("wal/")]
        sizes = [
            len(payload)
            for _, rtype, payload in whole_records(medium, segment)
            if rtype == RecordType.EVENTS
        ][1:]
    assert len(sizes) > 1
    # Each but the last is full: no room for one more sample, some 30 bytes.
    assert all(65_536 - 64 < size <= 65_536 for size in sizes[:-1])


def test_reports_sent_again_after_a_lost_acknowledgement_are_written_once() -> None:
    medium = MemoryMedium()
    with _open(medium, scrapers=SCRAPERS) as store:
        stream = Stream(store)
        stream.take(_labelled((CPU, (1, 1.0), (2, 1.0)), (_sent("a"), (1, 1.0))))
        written = _written(store)
    with _open(medium.crash(), scrapers=SCRAPERS) as store:
        ack = _ack(Stream(store), _labelled((CPU, (1, 1.0), (2, 1.0)), (_sent("a"), (1, 1.0))))
        assert (ack.up_to, ack.refused) == (3, ())
        assert _written(store) == written


def test_what_was_acknowledged_survives_a_crash_at_any_write() -> None:
    hot, cold = _host("hot"), _host("cold")
    acknowledged: list[int] = []

    def send(stream: Stream, *, by_labels: bool) -> None:
        """The client's reports, in three frames; `acknowledged` is what it counts on."""
        acknowledged[:] = [0]
        frame = _labelled((hot, (1, 99.0)), (cold, (1, 1.0)))
        ack = _ack(stream, frame)
        acknowledged[0] = ack.up_to
        ids = dict(zip(("hot", "cold"), (i for i, _ in ack.series), strict=True))
        for time, value in ((2, 1.0), (3, 99.0)):
            if by_labels:
                frame = _labelled((hot, (time, value)), (cold, (time, value)))
            else:
                frame = Samples((_block(time, (ids["hot"], value), (ids["cold"], value)),))
            acknowledged[0] = _ack(stream, frame).up_to

    facts = [(1, 99.0), (1, 1.0), (2, 1.0), (2, 1.0), (3, 99.0), (3, 99.0)]

    def scenario(medium: MemoryMedium) -> None:
        acknowledged[:] = [0]
        with _open(medium, [Buggy()], Outbox(), segment_size=128) as store:
            send(Stream(store), by_labels=False)

    def check(medium: MemoryMedium) -> None:
        settled = acknowledged[0]
        with _open(medium, [Buggy()], Outbox(), segment_size=128) as store:
            found = [(time, value) for _, time, value in _written(store)]
            assert found[:settled] == facts[:settled]
            assert found == facts[: len(found)]
            send(Stream(store), by_labels=True)
            assert [(time, value) for _, time, value in _written(store)] == facts

    assert for_each_failure(scenario, check, deletes=True) > 6


# --- the state of `ingest` -------------------------------------------------------------------


def _quarantine(store: TimeSeriesStore, open_alerts: int, name: str = "buggy") -> ProblemOpen:
    """PROBLEM_OPEN of the log's quarantine of check `name`, field by field from its fact."""
    [(lsn, fact)] = [
        (lsn, fact)
        for lsn, fact in _events(store, CheckQuarantined)
        if fact.identity.startswith(f"{name}@")
    ]
    return ProblemOpen(
        Problem(lsn, "check_quarantined", fact.identity, lsn, fact.at, fact.error, fact.cause),
        open_alerts,
    )


def _outage(store: TimeSeriesStore) -> ProblemOpen:
    """PROBLEM_OPEN of the log's newest DeliveryFailed."""
    lsn, fact = _events(store, DeliveryFailed)[-1]
    return ProblemOpen(
        Problem(lsn, "delivery_failed", "deliver", lsn, fact.at, fact.error, None), 0
    )


def _lsn(store: TimeSeriesStore, labels: Mapping[str, str], time: int) -> int:
    """The LSN of a sample in the log."""
    series_id = _ids(store)[Labels.of(labels)]
    [lsn] = [
        lsn
        for lsn, s in _events(store, SampleAppended)
        if (s.series_id, s.sample.timestamp) == (series_id, time)
    ]
    return lsn


def _same(news: list[Frame], *expected: Frame) -> None:
    """Each frame once: the open problems, then the closed ones, then what is owed. The
    order of several open ones, or of several closed ones, is left open."""
    kinds = [ProblemOpen, ProblemClosed, Owed.Summary]
    assert [type(frame) for frame in news] == sorted(map(type, expected), key=kinds.index)
    assert sorted(map(repr, news)) == sorted(map(repr, expected))


def test_the_first_acknowledgement_carries_the_state_and_the_next_only_changes() -> None:
    with _open() as store:
        stream = Stream(store)
        assert _news(stream) == [NOTHING_OWED]
        assert _news(stream) == []
        assert _news(stream, _labelled((CPU, (1, 1.0)))) == []
        assert _news(Stream(store), _labelled((CPU, (2, 1.0)))) == [NOTHING_OWED]


def test_a_quarantine_that_opens_in_a_frame_is_told_before_its_acknowledgement() -> None:
    check = Buggy()
    with _open(projections=[check]) as store:
        stream = Stream(store)
        frame = _labelled((_host("a"), (1, 99.0)), (_host("b"), (1, 99.0)), (_host("c"), (1, 1.0)))
        ids = [i for i, _ in _ack(stream, frame).series]
        news, ack = _take(stream, Samples((_block(2, (ids[2], POISON), (ids[0], 1.0)),)))
        assert ack == Acknowledged(5, (), ())
        [(lsn, fact)] = _events(store, CheckQuarantined)
        cause = QuarantineCause(Labels.of(_host("c")), 2, POISON, _lsn(store, _host("c"), 2))
        error = ErrorValue("ZeroDivisionError", "float division by zero")
        problem = Problem(lsn, "check_quarantined", check.identity, lsn, AT, error, cause)
        # Two alerts are held open: what came after the failure resolved nothing.
        assert news == [ProblemOpen(problem, 2)]
        assert fact.failed_lsn == cause.lsn
        assert _news(stream) == []


def test_a_quarantine_in_the_first_frame_is_told_before_its_acknowledgement() -> None:
    with _open(projections=[Buggy()]) as store:
        news = _news(Stream(store), _labelled((_host("a"), (1, 99.0), (2, POISON))))
        # What it decided before it failed stays owed.
        _same(news, _quarantine(store, 1), Owed.Summary(1, _lsn(store, _host("a"), 1)))


def test_a_new_stream_is_told_every_open_problem_also_after_a_restart() -> None:
    medium, outbox = MemoryMedium(), Outbox()
    with _open(medium, [Buggy(), Buggy("other")], outbox) as store:
        stream = Stream(store)
        stream.take(_labelled((_host("a"), (1, 99.0))))
        outbox.down = True
        stream.take(_labelled((_host("b"), (2, 99.0)), (_host("a"), (2, 1.0), (3, POISON))))
        # Decided and not delivered: b's two alerts open, a's two resolved.
        owed = Owed.Summary(4, _lsn(store, _host("b"), 2))
        state: list[Frame] = [
            _outage(store),
            _quarantine(store, 1),
            _quarantine(store, 1, "other"),
            owed,
        ]
        _same(_news(Stream(store)), *state)
    with _open(medium.crash(), [Buggy(), Buggy("other")], Outbox(down=True)) as store:
        stream = Stream(store)
        _same(_news(stream), *state)
        assert _news(stream) == []


def test_a_delivery_problem_opens_grows_and_closes() -> None:
    outbox = Outbox()
    with _open(projections=[Buggy()], receiver=outbox) as store:
        stream = Stream(store)
        a, b = _host("a"), _host("b")
        assert _news(stream, _labelled((a, (1, 99.0)), (b, (1, 1.0)))) == [NOTHING_OWED]
        outbox.down = True
        news = _news(stream, _labelled((a, (2, 1.0))))
        oldest = _lsn(store, a, 2)
        _same(news, _outage(store), Owed.Summary(1, oldest))
        # One more owed: the problem is the same, and is not told again.
        assert _news(stream, _labelled((b, (2, 99.0)))) == [Owed.Summary(2, oldest)]
        assert _news(stream, _labelled((b, (3, 99.0)))) == []
        [(opened, _)] = _events(store, DeliveryFailed)
        outbox.down = False
        news = _news(stream, _labelled((b, (4, 99.0))))
        assert len(_events(store, DeliveryRestored)) == 1
        _same(news, ProblemClosed(opened), NOTHING_OWED)
        assert _news(stream) == []


def test_a_problem_that_opens_is_told_before_the_one_that_closes_in_the_same_frame() -> None:
    # The receiver is back and a check raises, both in one frame. A client that acts on
    # each frame as it comes never sees a moment without a problem.
    outbox = Outbox(down=True)
    with _open(projections=[Buggy()], receiver=outbox) as store:
        stream = Stream(store)
        stream.take(_labelled((_host("a"), (1, 99.0))))
        outage = _outage(store).problem.id
        outbox.down = False
        news = _news(stream, _labelled((_host("a"), (2, POISON))))
        assert news == [_quarantine(store, 1), ProblemClosed(outage), NOTHING_OWED]


def test_what_changed_between_two_frames_is_told_with_the_next_one_also_an_empty_one() -> None:
    outbox = Outbox(down=True)
    with _open(projections=[Buggy()], receiver=outbox) as store:
        idle, busy = Stream(store), Stream(store)
        assert _news(idle) == [NOTHING_OWED]
        first = _news(busy, _labelled((_host("a"), (1, 99.0))))
        owed = Owed.Summary(1, _lsn(store, _host("a"), 1))
        _same(first, _outage(store), owed)
        # Each is told on its own: what one was told says nothing of the other.
        _same(_news(idle, LabelledSamples(())), _outage(store), owed)
        assert _news(busy) == []
        assert _news(idle) == []


def test_a_problem_that_opened_and_closed_in_between_is_not_mentioned() -> None:
    outbox = Outbox()
    with _open(projections=[Buggy()], receiver=outbox) as store:
        idle, busy = Stream(store), Stream(store)
        _news(idle)
        outbox.down = True
        busy.take(_labelled((_host("a"), (1, 99.0))))
        outbox.down = False
        store.roll_and_retain()
        assert len(_events(store, DeliveryRestored)) == 1
        assert _news(idle) == []
        [(opened, _)] = _events(store, DeliveryFailed)
        _same(_news(busy), ProblemClosed(opened), NOTHING_OWED)


def test_a_problem_that_closed_and_opened_again_is_another_problem() -> None:
    outbox = Outbox(down=True)
    with _open(projections=[Buggy()], receiver=outbox) as store:
        idle, busy = Stream(store), Stream(store)
        busy.take(_labelled((_host("a"), (1, 99.0))))
        first, owed = _outage(store), Owed.Summary(1, _lsn(store, _host("a"), 1))
        _same(_news(idle), first, owed)
        outbox.down = False
        store.roll_and_retain()
        outbox.down = True
        busy.take(_labelled((_host("a"), (2, 1.0))))
        # As many owed as before, and another one the oldest.
        now_owed = Owed.Summary(1, _lsn(store, _host("a"), 2))
        assert _outage(store) != first
        _same(_news(idle), ProblemClosed(first.problem.id), _outage(store), now_owed)


def test_the_alerts_a_quarantine_holds_open_are_counted_told_or_not() -> None:
    # An alert is open from when it was decided. The receiver is down as the check fires and
    # as it is quarantined, and that it is told later changes no count.
    outbox = Outbox(down=True)
    with _open(projections=[Buggy()], receiver=outbox) as store:
        stream = Stream(store)
        news = _news(stream, _labelled((_host("a"), (1, 99.0), (2, POISON))))
        owed = Owed.Summary(1, _lsn(store, _host("a"), 1))
        _same(news, _quarantine(store, 1), _outage(store), owed)
        outage = _outage(store).problem.id
        outbox.down = False
        store.roll_and_retain()
        _same(_news(stream), ProblemClosed(outage), NOTHING_OWED)
        assert _news(stream) == []


def test_a_problem_that_gains_a_cause_is_told_again() -> None:
    # A quarantine whose cause changes while a stream lives: today only a start finds
    # an earlier failure, and no stream outlives one. The page has the rule, so the
    # store's answer is replaced here, on this one instance.
    with _open(projections=[Buggy()]) as store:
        stream = Stream(store)
        stream.take(_labelled((_host("a"), (1, 1.0), (2, POISON))))
        told = _quarantine(store, 0)
        cause = QuarantineCause(Labels.of(_host("a")), 1, 1.0, _lsn(store, _host("a"), 1))
        view = store.status_view()
        for its in (cause, None, cause):
            problem = replace(told.problem, cause=its)
            vars(store)["status_view"] = partial(replace, view, problems=(problem,))
            assert _news(stream) == [replace(told, problem=problem)]
            assert _news(stream) == []
        vars(store)["status_view"] = partial(replace, view, problems=())
        assert _news(stream) == [ProblemClosed(told.problem.id)]


def test_a_cause_that_is_not_a_number_is_told_once() -> None:
    # NaN is not equal to itself, so a state compared by value alone looks new each time.
    with _open(projections=[NanBuggy("nanny", CPU, 50.0)]) as store:
        stream = Stream(store)
        _news(stream)
        [news] = _news(stream, _labelled((_host("a"), (1, math.nan))))
        assert isinstance(news, ProblemOpen)
        assert news.problem.cause is not None
        assert math.isnan(news.problem.cause.value)
        assert _news(stream) == []


def test_an_idle_frame_costs_the_same_however_much_is_owed() -> None:
    # `ingest` looks at what is owed for every frame, and nobody delivers yet, so what is
    # owed only grows. It needs the count and the oldest, never the notifications.
    def held(owed: int) -> int:
        with _open(projections=[Buggy()], receiver=Outbox(down=True)) as store:
            stream = Stream(store)
            fired = _labelled(*((_host(f"h{i}"), (1, 99.0)) for i in range(owed)))
            news = _news(stream, fired)
            _same(news, _outage(store), Owed.Summary(owed, _lsn(store, _host("h0"), 1)))
            answer, peak = traced_peak(lambda: stream.take(NO_REPORTS))
            assert answer == [Acknowledged(owed, (), ())]
            return peak

    held(10)  # the first run of the code holds more, most of all under coverage
    # A copy of the longer list is 16,000 bytes. The slack is for the numbers themselves.
    assert held(2_000) < held(10) + 1_000


def test_an_idle_frame_costs_the_same_however_many_alerts_a_quarantined_check_closed() -> None:
    # The alerts still open are counted. Going through the others is accepted, as a
    # quarantine is rare; a sorted copy of them is not.
    def held(closed: int) -> int:
        with _open(projections=[Buggy()], receiver=Outbox()) as store:
            stream = Stream(store)
            hosts = [_host(f"h{i}") for i in range(closed)]
            stream.take(_labelled(*((host, (1, 99.0), (2, 1.0)) for host in hosts)))
            stream.take(_labelled((_host("open"), (1, 99.0))))
            news = _news(stream, _labelled((_host("open"), (2, POISON))))
            assert news == [_quarantine(store, 1)]
            answer, peak = traced_peak(lambda: stream.take(NO_REPORTS))
            assert answer == [Acknowledged(2 * closed + 2, (), ())]
            return peak

    held(10)  # the first run of the code holds more, most of all under coverage
    assert held(1_000) < held(10) + 1_000


# --- what the store says for it ------------------------------------------------------------------


def test_the_status_of_a_healthy_store() -> None:
    with _open(projections=[Buggy()], receiver=Outbox()) as store:
        store.append(_host("a"), 1, 99.0)
        assert _status(store) == ([], {}, Owed.Summary(0, 0))
    with _open(projections=[Buggy()]) as store:  # nobody delivers: owed, and no problem
        lsn = store.append(_host("a"), 1, 99.0)
        assert lsn is not None
        assert _status(store) == ([], {}, Owed.Summary(1, lsn))


def _status(store: TimeSeriesStore) -> tuple[list[Problem], dict[str, int], Owed.Summary]:
    """All of `status_view` that a stream reads."""
    view = store.status_view()
    alerts = dict(view.quarantined_alerts)
    return list(view.problems), alerts, view.owed


def test_the_status_holds_each_open_problem_oldest_first_and_what_is_owed() -> None:
    medium = MemoryMedium()

    def checks() -> list[Projection]:
        """Fresh ones for each store: they hold their series' states."""
        return [Buggy(), Buggy("other")]

    with _open(medium, checks(), Outbox(down=True)) as store:
        store.append_batch([(_host(h), 1, 99.0) for h in ("a", "b", "c")])
        store.append_batch([(_host("c"), 2, 1.0), (_host("a"), 2, POISON)])
        quarantines = _quarantine(store, 2), _quarantine(store, 2, "other")
        problems = [_outage(store).problem, *(q.problem for q in quarantines)]
        assert problems == sorted(problems, key=lambda p: p.id)
        alerts = {q.problem.subject: 2 for q in quarantines}
        # Three alerts opened and one closed, by each of two checks.
        expected = problems, alerts, Owed.Summary(8, _lsn(store, _host("a"), 1))
        assert _status(store) == expected
    with _open(medium.crash(), checks(), Outbox(down=True)) as store:
        assert _status(store) == expected
        store.close()
    with _open(medium.crash(), checks(), Outbox()) as store:
        assert _status(store) == (problems[1:], alerts, Owed.Summary(0, 0))


def _knows(store: TimeSeriesStore, labels: Mapping[int, Labels | None]) -> None:
    """`series_labels` of every id given so far is `labels`, and of no other id anything."""
    assert {i: store.series_labels(i) for i in labels} == labels
    for never in (-1, 0, max(labels, default=0) + 1, 2**32, 2**64):
        with pytest.raises(KeyError):
            store.series_labels(never)


def test_the_labels_of_a_series_by_its_id() -> None:
    medium = MemoryMedium()
    cpu, mem, disk = Labels.of(CPU), Labels.of(MEM), Labels.of(DISK)
    with _open(medium) as store:
        _knows(store, {})
        store.append_batch([(CPU, 1, 1.0), (MEM, 1, 1.0)])
        _knows(store, {1: cpu, 2: mem})
        store.append_batch([(DISK, -1, 1.0)])  # refused: the id it tried is not given
        _knows(store, {1: cpu, 2: mem})
        store.append_batch([(DISK, 1, 1.0)])
        store.drop_series(CPU, "a test")
        store.drop_series(DISK, "a test")
        _knows(store, {1: None, 2: mem, 3: None})
        store.append_batch([(CPU, 1, 1.0)])
        store.drop_series(CPU, "a test")
        known = {1: None, 2: mem, 3: None, 4: None}
        _knows(store, known)
    with _open(medium.crash()) as store:
        _knows(store, known)
        store.append_batch([(DISK, 1, 1.0)])
        _knows(store, {**known, 5: disk})


def test_a_dropped_series_is_known_as_dropped_once_nothing_of_it_is_left() -> None:
    # Retention deletes the segments with its definition and its drop, and both leave
    # the catalog: what still says that its id was given is the catalog's counter.
    medium, now = MemoryMedium(), [1]
    limits = Retention(ttl_ms=2)
    with _open(medium, clock=lambda: now[0], retention=limits, segment_size=32) as store:
        store.append_batch([(MEM, 1, 1.0), (CPU, 1, 1.0)])
        store.drop_series(CPU, "a test")
        for now[0] in range(2, 12):
            store.append(MEM, now[0], 1.0)
        assert [d.series_id for _, d in _events(store, SeriesDefined)] == [1]
        _knows(store, {1: Labels.of(MEM), 2: None})
    with _open(medium.crash(), clock=lambda: 11, retention=limits, segment_size=32) as store:
        _knows(store, {1: Labels.of(MEM), 2: None})
        frame = Samples((_block(12, (2, 1.0), (1, 1.0)),))
        assert _refused(_ack(Stream(store), frame)) == [(1, RefusalCode.SERIES_DROPPED)]


def test_the_scrapers_config_in_force() -> None:
    medium = MemoryMedium()
    config = ScrapersConfig(cluster_label="dc", replica_label="who", failover_timeout_ms=5)
    for scrapers in (None, config, SCRAPERS, None):
        with _open(medium, scrapers=scrapers) as store:
            assert store.scrapers == scrapers
