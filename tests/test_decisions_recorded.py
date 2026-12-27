"""A check's decisions recorded in their sample's record (docs/adr/0049).

The write path decides tentatively, before the batch is durable, and writes
each sample's decisions (`SeriesPhaseChanged`, `AlertChanged`) right after
it, in the same EVENTS record, in the canonical order: by check identity
`(check, version)`, and for one identity the phase change, then the alert
change. After the record is durable each sample is applied, and `apply`
decides the same again; replay decides once more and compares.

Every assertion here is on the log or the audit read back (or on a twin
store that never saw what was refused), never on the running store's
memory; expected decisions are built by hand from the transition table.
"""

import os
import random
import shutil
import struct
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any, TypeIs, override

import pytest
from hypothesis import event, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    Delivered,
    DropReason,
    ErrorValue,
    Labels,
    LabelTooLong,
    Projection,
    QuarantineCause,
    Recorded,
    Sample,
    SampleAppended,
    ScrapingLeaderChanged,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    Audited,
    DecidingSample,
    DropCause,
    OperatorDropEntry,
    PhaseEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Cause,
    Check,
    Duration,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
    SeriesState,
)
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
from gregoreo.facts.domain.events import DomainEvent
from gregoreo.facts.domain.projection import Observer
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import segment_name
from gregoreo.facts.infrastructure.wal import HEADER_SIZE
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.delivering import Receiver
from tests.hypothesis_profiles import examples
from tests.stores import (
    compact_inline,
    disk_events,
    holds,
    memory_events,
    open_disk_store,
    quarantined_check,
    store_over,
)
from tests.test_drop_series import store_on
from tests.test_quarantine import copy_of, files_of
from tests.test_retention import Clock
from tests.wide_check import WideCheck

CPU = {"__name__": "cpu"}
OK, PENDING, FIRING, RESOLVING = (
    SeriesPhase.OK,
    SeriesPhase.PENDING,
    SeriesPhase.FIRING,
    SeriesPhase.RESOLVING,
)
ALERT_OK, ALERT_FIRING = Alert.State.OK, Alert.State.FIRING
NO_GROUP = Labels(())
SEGMENT = segment_name(0)


def host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def _open(
    m: MemoryMedium,
    checks: Iterable[Projection] = (),
    receiver: Receiver | None = None,
    **kwargs: Any,
) -> TimeSeriesStore:
    # A fixed clock and log id: two runs of the same inputs write the same bytes.
    return store_on(m, Clock(1_000), list(checks), receiver, **kwargs)


def _log(m: MemoryMedium) -> list[Recorded]:
    """Every event the log holds, read back as a restart would, `m` left alive."""
    return memory_events(copy_of(m))


def _is_decision(entry: Recorded) -> TypeIs[Recorded[Decision]]:
    return isinstance(entry.event, SeriesPhaseChanged | AlertChanged)


def _units(
    events: list[Recorded],
) -> list[tuple[Recorded[SampleAppended], list[Recorded[Decision]]]]:
    """Each sample with the decision entries that follow it."""
    units: list[tuple[Recorded[SampleAppended], list[Recorded[Decision]]]] = []
    for entry in events:
        if holds(entry, SampleAppended):
            units.append((entry, []))
        elif _is_decision(entry):
            units[-1][1].append(entry)
    return units


def _records(m: MemoryMedium, name: str = SEGMENT) -> list[tuple[int, int, bytes]]:
    return [e for e in m.content(name) if isinstance(e, tuple)]


def _record_of(m: MemoryMedium, lsn: int) -> int:
    """The LSN of the record an entry at `lsn` sits in."""
    return max(start for start, _, _ in _records(m) if start <= lsn)


def _phase(
    check: Check, series: int, frm: SeriesPhase, to: SeriesPhase, since: int, count: int
) -> SeriesPhaseChanged:
    return SeriesPhaseChanged(
        check.name, check.version, SeriesId(series), frm, to, Window(since, count)
    )


def _alert(
    check: Check, group: Labels, series: int, frm: Alert.State, to: Alert.State
) -> AlertChanged:
    return AlertChanged(check.name, check.version, group, SeriesId(series), frm, to)


def _per_host(name: str = "beta", **kwargs: Any) -> Check:
    return Check(name, CPU, 50.0, independent_by=["host"], **kwargs)


# --- what a record holds -------------------------------------------------------------


def test_a_sample_is_followed_by_its_decisions() -> None:
    # Two checks over three series in ONE batch, through PENDING, FIRING and
    # RESOLVING. alpha waits two samples each way and has one alert for all
    # series; beta does not wait and has one alert per host.
    alpha = Check("alpha", CPU, 50.0, debounce=Samples(2), resolve_debounce=Samples(2))
    beta = _per_host()
    a, b, c = 1, 2, 3  # series IDs, in order of definition
    group = {s: Labels((("host", h),)) for s, h in [(a, "a"), (b, "b"), (c, "c")]}
    batch = [
        (host("a"), 1, 99.0),
        (host("b"), 1, 99.0),
        (host("c"), 1, 10.0),
        (host("a"), 2, 99.0),
        (host("b"), 2, 10.0),
        (host("c"), 2, 10.0),
        (host("a"), 3, 10.0),
        (host("b"), 3, 10.0),
        (host("c"), 3, 99.0),
        (host("a"), 4, 10.0),
    ]
    expected = [
        [
            _phase(alpha, a, OK, PENDING, 1, 1),
            _phase(beta, a, OK, FIRING, 1, 1),
            _alert(beta, group[a], a, ALERT_OK, ALERT_FIRING),
        ],
        [
            _phase(alpha, b, OK, PENDING, 1, 1),
            _phase(beta, b, OK, FIRING, 1, 1),
            _alert(beta, group[b], b, ALERT_OK, ALERT_FIRING),
        ],
        [],
        [
            _phase(alpha, a, PENDING, FIRING, 1, 2),
            _alert(alpha, NO_GROUP, a, ALERT_OK, ALERT_FIRING),
        ],
        [
            _phase(alpha, b, PENDING, OK, 1, 1),  # the window as it stood
            _phase(beta, b, FIRING, OK, 2, 1),
            _alert(beta, group[b], b, ALERT_FIRING, ALERT_OK),
        ],
        [],
        [
            _phase(alpha, a, FIRING, RESOLVING, 3, 1),
            _phase(beta, a, FIRING, OK, 3, 1),
            _alert(beta, group[a], a, ALERT_FIRING, ALERT_OK),
        ],
        [],
        [
            _phase(alpha, c, OK, PENDING, 3, 1),
            _phase(beta, c, OK, FIRING, 3, 1),
            _alert(beta, group[c], c, ALERT_OK, ALERT_FIRING),
        ],
        [
            _phase(alpha, a, RESOLVING, OK, 3, 2),
            _alert(alpha, NO_GROUP, a, ALERT_FIRING, ALERT_OK),
        ],
    ]
    m = MemoryMedium()
    # Configured beta first: the order of the config is not the order of the log.
    with _open(m, [beta, alpha]) as s:
        result = s.append_batch(batch)
    units = _units(_log(m))
    assert [[d.event for d in decisions] for _, decisions in units] == expected
    # The batch answers with each sample's own LSN, not its last decision's.
    assert result.lsns == tuple(sample.lsn for sample, _ in units)
    for sample, decisions in units:
        for decision in decisions:
            assert decision.cause == sample.lsn
            assert _record_of(m, decision.lsn) == _record_of(m, sample.lsn)


def test_two_identities_one_sample_take_one_order_in_the_log_and_the_audit() -> None:
    # "a" < "a-b" as (check, version) tuples, but "a-b@..." < "a@..." as
    # identity strings ('-' sorts before '@'). The log and the audit both
    # order by the identity string: one rule for every reader.
    short = Check("a", CPU, 50.0)
    longer = Check("a-b", CPU, 50.0)
    m = MemoryMedium()
    with _open(m, [longer, short]) as s:
        s.append(host("x"), 1, 99.0)
        audit = [e for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry)]
    [(_, decisions)] = _units(_log(m))
    assert [(d.event.check, type(d.event)) for d in decisions] == [
        ("a-b", SeriesPhaseChanged),
        ("a-b", AlertChanged),
        ("a", SeriesPhaseChanged),
        ("a", AlertChanged),
    ]
    assert [(e.check, type(e)) for e in audit] == [
        ("a-b", PhaseEntry),
        ("a-b", TransitionEntry),
        ("a", PhaseEntry),
        ("a", TransitionEntry),
    ]
    again = [Check("a-b", CPU, 50.0), Check("a", CPU, 50.0)]
    with _open(m.crash(), again) as s:  # the audit reads back whole
        assert len([e for e in s.audit() if isinstance(e, PhaseEntry)]) == 2


def test_a_cut_batch_keeps_each_sample_with_its_decisions() -> None:
    # Every sample fires its own alert: a unit of ~200 bytes, 1500 of them,
    # several records of at most 64 KiB, each cut between units.
    m = MemoryMedium()
    many = [(host(f"h{i:04}"), 1, 99.0) for i in range(1500)]
    with _open(m, [_per_host()]) as s:
        before = len(_records(m))
        result = s.append_batch(many)
    assert result.rejected == ()
    records = [r for r in _records(m)[before:] if r[1] == RecordType.EVENTS]
    assert len(records) > 3
    events = _log(m)
    starts = {start + HEADER_SIZE for start, _, _ in records}
    firsts = [e for e in events if e.lsn in starts]
    assert len(firsts) == len(records)
    assert not any(_is_decision(e) for e in firsts)
    units = _units(events)
    assert len(units) == 1500
    for sample, decisions in units:
        assert [type(d.event) for d in decisions] == [SeriesPhaseChanged, AlertChanged]
        assert {_record_of(m, d.lsn) for d in decisions} == {_record_of(m, sample.lsn)}


class CountingEvaluate(Check):
    """Counts its `evaluate` calls: one per sample it is asked to decide."""

    def __init__(self) -> None:
        super().__init__("counted", CPU, 50.0, debounce=Samples(2))
        self.calls = 0

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        self.calls += 1
        return super().evaluate(current, sample)


def test_evaluate_runs_twice_per_sample_live_once_on_replay() -> None:
    # Live: once tentatively, before the write, once applied, after it.
    # Replay: once. A NaN reaches no evaluate; a series not tracked neither.
    m = MemoryMedium()
    live = CountingEvaluate()
    with _open(m, [live]) as s:
        s.append_batch(
            [
                (host("a"), 1, 99.0),
                (host("a"), 2, 99.0),
                (host("a"), 3, float("nan")),
                (host("a"), 4, 10.0),
                ({"__name__": "mem"}, 1, 99.0),
            ]
        )
        s.append_batch([(host("a"), 5, 10.0)])
    assert live.calls == 2 * 4
    replayed = CountingEvaluate()
    with _open(m.crash(), [replayed]):
        assert replayed.calls == 4


# --- what is not recorded ------------------------------------------------------------


def _decisions(m: MemoryMedium) -> list[Any]:
    return [e.event for e in _log(m) if _is_decision(e)]


def test_nothing_recorded_for_a_nan() -> None:
    m = MemoryMedium()
    with _open(m, [Check("hot", CPU, 50.0, debounce=Samples(3))]) as s:
        s.append_batch([(host("a"), 1, 99.0), (host("a"), 2, float("nan"))])
    [(_, first), (_, nan)] = _units(_log(m))
    assert len(first) == 1
    assert nan == []


def test_nothing_recorded_for_a_duplicate() -> None:
    m = MemoryMedium()
    with _open(m, [_per_host()]) as s:
        s.append(host("a"), 1, 99.0)
        written = files_of(m)
        result = s.append_batch([(host("a"), 1, 99.0)])
        assert result.duplicates == (0,)
        assert files_of(m) == written


def test_nothing_recorded_for_a_non_leader_s_sample() -> None:
    cluster = {**CPU, "gregoreo_cluster": "c1"}
    m = MemoryMedium()
    with _open(m, [Check("hot", CPU, 50.0)], scrapers=ScrapersConfig(failover_timeout_ms=250)) as s:
        s.append({**cluster, "__replica__": "a"}, 1, 10.0)  # a leads, nothing decided
        result = s.append_batch([({**cluster, "__replica__": "b"}, 2, 99.0)])
        assert result.not_leader == (0,)
    assert _decisions(m) == []
    assert [type(e.event) for e in _log(m) if isinstance(e.event, ScrapingLeaderChanged)] == [
        ScrapingLeaderChanged
    ]


def test_nothing_recorded_for_an_identity_warming_up() -> None:
    # A log written while only "old" was configured, then a start that adds
    # "new": "new" warms up over samples it would have decided on, with
    # nothing recorded for it there, and the start does not hold that
    # against it. From its CheckDefined on, it records.
    old = Check("old", CPU, 50.0)
    m = MemoryMedium()
    with _open(m, [old]) as s:
        s.append_batch([(host("a"), 1, 99.0), (host("a"), 2, 10.0)])
    old, new = Check("old", CPU, 50.0), Check("new", CPU, 50.0)
    m = m.crash()
    with _open(m, [old, new]) as s:
        assert s.quarantined == ()
        s.append(host("a"), 3, 99.0)
    events = _log(m)
    [applied] = [
        e.lsn
        for e in events
        if isinstance(e.event, CheckDefined) and e.event.identity == new.identity
    ]
    assert {e.event.check for e in events if _is_decision(e) and e.lsn < applied} == {"old"}
    assert {e.event.check for e in events if _is_decision(e) and e.lsn > applied} == {
        "old",
        "new",
    }


# --- refusals change nothing ---------------------------------------------------------

_UNENCODABLE = {**CPU, "x" * 256: "v"}  # a label name the log cannot hold


def test_a_refused_sample_leaves_no_trace() -> None:
    # The bad sample would fire a second series of the one alert; were its
    # tentative decision kept, the group's firing count would still count
    # it, and a's resolve would decide no alert change.
    batch = [(host("a"), 1, 99.0), (_UNENCODABLE, 1, 99.0), (host("a"), 2, 10.0)]
    m, twin = MemoryMedium(), MemoryMedium()
    with _open(m, [Check("hot", CPU, 50.0)]) as s:
        result = s.append_batch(batch)
    with _open(twin, [Check("hot", CPU, 50.0)]) as t:
        t.append_batch([batch[0], batch[2]])
    assert [(i, type(e)) for i, e in result.rejected] == [(1, LabelTooLong)]
    assert files_of(m) == files_of(twin)
    hot, twin_hot = Check("hot", CPU, 50.0), Check("hot", CPU, 50.0)
    with _open(m.crash(), [hot]), _open(twin.crash(), [twin_hot]):
        assert hot.snapshot() == twin_hot.snapshot()


def test_a_unit_too_big_for_a_record_refuses_the_sample() -> None:
    # One alert per value of 130 labels of 250 bytes each: a definition of
    # ~33 KB, and an alert change naming its group, ~33 KB more. A new series
    # firing at once is then its definition, its sample, its phase change and
    # its alert change: more than a record. The same series below the
    # threshold decides nothing and fits.
    names = [f"l{i:03}" for i in range(130)]
    big = {**CPU, **{name: "v" * 250 for name in names}}

    def check() -> Check:
        return WideCheck("big", CPU, 50.0, independent_by=names)

    batch = [(big, 1, 99.0), (big, 2, 10.0), (host("a"), 1, 99.0)]
    m, twin = MemoryMedium(), MemoryMedium()
    with _open(m, [check()]) as s:
        result = s.append_batch(batch)
    with _open(twin, [check()]) as t:
        t.append_batch(batch[1:])
    [(index, error)] = result.rejected
    assert index == 0
    assert isinstance(error, ValueError)
    assert result.lsns[1] is not None
    assert result.lsns[2] is not None
    assert files_of(m) == files_of(twin)


# --- a check that raises while deciding ----------------------------------------------


class WrappedScratchpad(CheckScratchpad):
    """The scratchpad a check made, its three calls passed on: a double overrides
    `decide` and needs nothing of how a CheckScratchpad is built."""

    def __init__(self, made: CheckScratchpad) -> None:
        self._made = made

    @override
    def define(self, series_id: SeriesId, labels: Labels) -> None:
        self._made.define(series_id, labels)

    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        return self._made.decide(series_id, sample)

    @override
    def undo(self) -> None:
        self._made.undo()


class _RaisingScratchpad(WrappedScratchpad):
    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        if sample.value == 66.0:
            raise ZeroDivisionError("only when deciding")
        return super().decide(series_id, sample)


class RaisesWhenDeciding(Check):
    """Decides through a scratchpad that raises on 66.0; `apply` never raises."""

    @override
    def scratchpad(self) -> CheckScratchpad:
        return _RaisingScratchpad(super().scratchpad())


def test_a_check_raising_only_when_deciding_is_quarantined_after_the_write() -> None:
    fragile, sound = RaisesWhenDeciding("fragile", CPU, 50.0), _per_host("sound")
    batch = [(host("a"), 1, 99.0), (host("b"), 1, 66.0), (host("a"), 2, 10.0), (host("b"), 2, 99.0)]
    m = MemoryMedium()
    with _open(m, [fragile, sound]) as s:
        result = s.append_batch(batch)
        assert all(lsn is not None for lsn in result.lsns)  # every sample durable
    events = _log(m)
    units = _units(events)
    a1, b1 = units[0][0].lsn, units[1][0].lsn
    assert [[(d.event.check, type(d.event)) for d in ds] for _, ds in units] == [
        [
            ("fragile", SeriesPhaseChanged),
            ("fragile", AlertChanged),
            ("sound", SeriesPhaseChanged),
            ("sound", AlertChanged),
        ],
        [("sound", SeriesPhaseChanged), ("sound", AlertChanged)],
        [("sound", SeriesPhaseChanged), ("sound", AlertChanged)],
        [],
    ]
    [fact] = [e.event for e in events if isinstance(e.event, CheckQuarantined)]
    assert fact.identity == fragile.identity
    assert fact.failed_lsn == b1 != a1
    assert fact.error.type == "ZeroDivisionError"
    assert fact.cause is not None
    assert (fact.cause.labels, fact.cause.timestamp, fact.cause.value, fact.cause.lsn) == (
        Labels.of(host("b")),
        1,
        66.0,
        b1,
    )
    # The next start obeys the fact, compares what fragile did record, and
    # writes nothing more.
    restarted = [RaisesWhenDeciding("fragile", CPU, 50.0), _per_host("sound")]
    after = copy_of(m)
    with _open(after, restarted) as s:
        assert [(quarantined_check(q).name, q.lsn) for q in s.quarantined] == [("fragile", b1)]
    assert [e.event for e in _log(after) if isinstance(e.event, CheckQuarantined)] == [fact]


def test_a_check_raising_when_deciding_a_refused_sample_is_never_undone() -> None:
    # The raise comes on the batch's first sample, which the log then
    # refuses: the raising check's scratchpad decided nothing, so there is
    # nothing of it to take back, and the batch goes on. Nothing of the
    # refused sample was durable, so nothing is quarantined: the check
    # decides the next batch as ever.
    m = MemoryMedium()
    with _open(m, [RaisesWhenDeciding("fragile", CPU, 50.0)]) as s:
        result = s.append_batch([(_UNENCODABLE, 1, 66.0)])
        assert [type(e) for _, e in result.rejected] == [LabelTooLong]
        s.append(host("a"), 1, 99.0)
        assert s.quarantined == ()
    assert [type(d) for d in _decisions(m)] == [SeriesPhaseChanged, AlertChanged]
    assert not [e for e in _log(m) if holds(e, CheckQuarantined)]


class BuggyOn66(Check):
    """A deterministic bug: deciding 66.0 raises, in decide and in apply alike."""

    @override
    def _decide(
        self,
        series_id: SeriesId,
        group: Labels,
        before: SeriesState.Variant,
        firing: int,
        sample: Sample,
    ) -> tuple[SeriesState.Variant, int, list[Decision]]:
        if sample.value == 66.0:
            raise ZeroDivisionError("bug")
        return super()._decide(series_id, group, before, firing, sample)


_WIDE_NAMES = [f"l{i:03}" for i in range(130)]
_WIDE = {**CPU, **{n: "v" * 250 for n in _WIDE_NAMES}}  # a group too big to share a record


def _fold_agrees(m: MemoryMedium, checks: Iterable[Check]) -> None:
    """Each fresh check, fed the log, decides at each sample exactly what the
    log recorded of its identity there, and the log records nothing else."""
    events = _log(m)
    recorded: dict[tuple[str, int | None], list[Any]] = {}
    for entry in events:
        if _is_decision(entry):
            d = entry.event
            recorded.setdefault((f"{d.check}@{d.version}", entry.cause), []).append(d)
    for check in checks:
        applied = False
        for entry in events:
            match entry.event:
                case CheckDefined() as defined if defined.check == check.name:
                    applied = defined.identity == check.identity
                case CheckRemoved(name) if name == check.name:
                    applied = False
                case SeriesPhaseChanged() | AlertChanged():
                    continue
                case _:
                    pass  # every other fact is applied as it is
            check.apply(entry)
            decided = check.decided()
            check.drain()
            if isinstance(entry.event, SampleAppended) and applied:
                assert recorded.pop((check.identity, entry.lsn), []) == decided, entry
    assert recorded == {}


def _decisions_by_sample(m: MemoryMedium) -> list[tuple[Labels, float, list[Any]]]:
    """Each sample by its labels and value, with its decisions: what a run
    recorded, whatever records and LSNs it took."""
    labels = {
        e.event.series_id: e.event.labels for e in _log(m) if isinstance(e.event, SeriesDefined)
    }
    return [
        (labels[sample.event.series_id], sample.event.sample.value, [d.event for d in ds])
        for sample, ds in _units(_log(m))
    ]


@pytest.mark.parametrize(
    ("refused", "checks"),
    [
        # A sender's label the log can't hold, and a value that hits a check's
        # bug, in one batch: the bug raises in decide and in apply alike.
        (_UNENCODABLE, lambda: [BuggyOn66("buggy", CPU, 50.0)]),
        # A check that raises only while deciding, and another whose decisions
        # make the unit too big for a record.
        (
            _WIDE,
            lambda: [
                RaisesWhenDeciding("fragile", CPU, 50.0),
                WideCheck("wide", CPU, 50.0, independent_by=_WIDE_NAMES),
            ],
        ),
    ],
    ids=["unencodable", "too-big"],
)
def test_a_raise_on_a_refused_sample_leaves_the_rest_of_its_batch_decided(
    refused: dict[str, str], checks: Callable[[], list[Check]]
) -> None:
    # The raise came deciding a sample that never happened: the log refused
    # its unit. So the check is not silent for the rest of the batch: the
    # next sample is decided and recorded, the write succeeds, a restart
    # succeeds, nothing is quarantined, and the log is what a fresh fold
    # decides, the same as the two samples sent in two batches.
    batch = [(refused, 1, 66.0), (host("a"), 1, 99.0)]
    m = MemoryMedium()
    with _open(m, checks()) as s:
        result = s.append_batch(batch)
        assert [i for i, _ in result.rejected] == [0]
        assert s.quarantined == ()
    control = MemoryMedium()
    with _open(control, checks()) as s:
        for sample in batch:
            s.append_batch([sample])
    assert _decisions_by_sample(m) == _decisions_by_sample(control)
    [(_, _, decided)] = _decisions_by_sample(m)
    assert {d.check for d in decided} == {c.name for c in checks()}  # the raising one too
    _fold_agrees(m, checks())
    after = copy_of(m)
    with _open(after, checks()) as s:
        assert s.quarantined == ()
    assert not [e for e in _log(after) if holds(e, CheckQuarantined)]


def test_a_refused_unit_keeps_an_earlier_raise_s_silence() -> None:
    # fragile raised deciding b1, which is durable: fragile is quarantined
    # at b1 and silent from there. The refused unit after it lifts only the
    # silence of a raise on itself, so fragile records nothing of a1.
    fragile, sound = RaisesWhenDeciding("fragile", CPU, 50.0), _per_host("sound")
    m = MemoryMedium()
    with _open(m, [fragile, sound]) as s:
        s.append_batch([(host("b"), 1, 66.0), (_UNENCODABLE, 1, 10.0), (host("a"), 1, 99.0)])
        assert [q.projection for q in s.quarantined] == [fragile]
    assert {d.check for d in _decisions(m)} == {"sound"}


def test_every_check_raising_on_a_refused_sample_decides_on() -> None:
    m = MemoryMedium()
    checks = [BuggyOn66("one", CPU, 50.0), BuggyOn66("two", CPU, 50.0)]
    with _open(m, checks) as s:
        s.append_batch([(_UNENCODABLE, 1, 66.0), (host("a"), 1, 99.0)])
        assert s.quarantined == ()
    assert {d.check for d in _decisions(m)} == {"one", "two"}


def test_a_refused_series_id_reused_by_an_unobserved_series_records_nothing() -> None:
    # The refused cpu sample's definition may leave buggy's scratchpad tracking its
    # series ID; the next series defined, mem, which buggy does not observe,
    # gets that ID. A series defined in the batch goes only to the checks
    # that observe it, so nothing of buggy is recorded for mem.
    m = MemoryMedium()
    with _open(m, [BuggyOn66("buggy", CPU, 50.0)]) as s:
        s.append_batch([(_UNENCODABLE, 1, 66.0), ({"__name__": "mem"}, 1, 99.0)])
    [mem] = [e.event for e in _log(m) if isinstance(e.event, SeriesDefined)]
    assert mem.labels == Labels.of({"__name__": "mem"})
    assert _decisions(m) == []


def test_decisions_after_an_apply_quarantine_in_their_batch_are_inert() -> None:
    # nanny's apply raises on a NaN; its tentative decide does not. So in one
    # batch it decides b's resolve tentatively, the record is written, and
    # then a's NaN quarantines it before b is applied. b's decisions are in
    # the WAL (durable before the raise) but inert: not audited, not given
    # to projections, not compared. nanny's alert of b stays frozen FIRING:
    # nothing says it resolved, live or after a restart.
    from tests.explain_store import A, B, NanBuggy

    def run(m: MemoryMedium, seen: Projection) -> TimeSeriesStore:
        return _open(m, [NanBuggy(), seen], restart_tools.down())

    live = Seen()
    m = MemoryMedium()
    with run(m, live) as s:
        s.append_batch([(A, 1, 0.1), (B, 1, 0.95)])  # b fires
        a2, b2 = s.append_batch([(A, 2, float("nan")), (B, 2, 0.1)]).lsns
        assert a2 is not None
        assert [(quarantined_check(q).identity, q.lsn) for q in s.quarantined] == [
            (NanBuggy().identity, a2)
        ]
        audit = list(s.audit())
        owed = s.owed
    inert = [e for e in _log(m) if _is_decision(e) and e.cause == b2]
    assert [(type(e.event), e.event.check) for e in inert] == [
        (SeriesPhaseChanged, "nanny"),
        (AlertChanged, "nanny"),
    ]  # kept: durable before the quarantine
    assert not [e for e in audit if isinstance(e, PhaseEntry | TransitionEntry) and e.lsn > a2]
    assert not [e for e in live.decisions if e.cause is not None and e.cause > a2]
    assert not [
        n
        for n in owed
        if isinstance(n, AlertTransition) and n.check == "nanny" and n.to_state is ALERT_OK
    ]
    stream = _audit_stream(m)
    again = Seen()
    after = copy_of(m)
    with run(after, again) as s:
        assert [(quarantined_check(q).identity, q.lsn) for q in s.quarantined] == [
            (NanBuggy().identity, a2)
        ]
        assert s.owed == owed
    assert _audit_stream(after) == stream
    assert again.decisions == live.decisions


class ApplyRaisesOn77(Check):
    """apply raises on 77.0; its tentative decide does not (it fires)."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended) and entry.event.sample.value == 77.0:
            raise ZeroDivisionError("bug in apply")
        super().apply(entry)


def test_a_check_quarantined_at_a_sample_leaves_that_sample_s_decisions_inert() -> None:
    # The sample's own decisions (its series fires, so does the alert) are
    # recorded before apply raises at it. Quarantined at that very LSN, the
    # check's decisions there are inert too: kept in the WAL, never audited.
    m = MemoryMedium()
    with _open(m, [ApplyRaisesOn77("hot", CPU, 50.0)]) as s:
        [a] = s.append_batch([(host("a"), 1, 77.0)]).lsns
        assert [q.lsn for q in s.quarantined] == [a]
        audit = [e for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry)]
    assert [e.cause for e in _log(m) if _is_decision(e)] == [a, a]
    assert audit == []


class _Forgets(WrappedScratchpad):
    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        super().decide(series_id, sample)
        return []  # the tentative side forgets what it decided


class Forgetful(Check):
    """Decides nothing tentatively, and FIRING when it applies: a check whose
    record and replay disagree at every deciding sample."""

    @override
    def scratchpad(self) -> CheckScratchpad:
        return _Forgets(super().scratchpad())


def _forgotten(at: int) -> ErrorValue:
    """Forgetful's mismatch at its sample of time `at`: series 1 fired there."""
    check = Forgetful("forgetful", CPU, 50.0)
    fired = SeriesPhaseChanged(check.name, check.version, SeriesId(1), OK, FIRING, Window(at, 1))
    return ErrorValue("DecisionMismatch", f"recorded nothing / recomputed {fired}")


def test_a_live_mismatch_at_a_batch_s_last_sample_quarantines_at_that_write() -> None:
    # The ledger ends a sample's comparison at the first entry that is not one
    # of its decisions, or when the write ends: a mismatch at the batch's last sample quarantines
    # the check in this write, at that sample, not at the next write or the
    # next start. The write itself stands: its sample is durable. And the
    # quarantine comes before anything is owed: what the check
    # decided at that sample is not sent, and no Delivered precedes the fact.
    m, receiver = MemoryMedium(), restart_tools.Receiver()
    with _open(m, [Forgetful("forgetful", CPU, 50.0)], receiver) as s:
        [a] = s.append_batch([(host("a"), 1, 99.0)]).lsns
        assert a is not None
        assert [(q.lsn, q.error) for q in s.quarantined] == [(a, _forgotten(1))]
        [fact] = [e for e in _log(m) if holds(e, CheckQuarantined)]
        assert receiver.sent == []
        assert s.owed == ()
    assert not [e for e in _log(m) if holds(e, Delivered) and e.lsn < fact.lsn]
    assert fact.event.failed_lsn == a
    assert fact.event.error == _forgotten(1)
    assert fact.event.cause == QuarantineCause(Labels.of(host("a")), 1, 99.0, a)
    found = files_of(m)
    after = copy_of(m)
    with _open(after, [Forgetful("forgetful", CPU, 50.0)]) as s:
        assert [(q.lsn, q.error) for q in s.quarantined] == [(a, _forgotten(1))]
    assert files_of(after) == found  # obeyed: nothing more written


def test_a_live_mismatch_mid_batch_quarantines_once_at_its_sample() -> None:
    # Found when the next sample opens, after the check applied that one too:
    # quarantined at the first, once, though it decided at the second as well.
    m = MemoryMedium()
    with _open(m, [Forgetful("forgetful", CPU, 50.0)]) as s:
        a, b = s.append_batch([(host("a"), 1, 99.0), (host("b"), 1, 99.0)]).lsns
        assert [(q.lsn, q.error) for q in s.quarantined] == [(a, _forgotten(1))]
    assert [e.event.failed_lsn for e in _log(m) if isinstance(e.event, CheckQuarantined)] == [a]
    assert b is not None


class _TwoState(Check):
    """A check that decides no phase change, so its alert changes come with
    no phase change before them."""

    @override
    def phase_change(
        self,
        series_id: SeriesId,
        before: SeriesState.Variant,
        after: SeriesState.Variant,
        sample: Sample,
    ) -> SeriesPhaseChanged | None:
        return None


def test_an_alert_change_without_its_phase_change_is_refused_with_its_sample() -> None:
    # The record's rule: an alert change follows its series' phase change
    # crossing FIRING. A check that decides no phase change breaks it, so the
    # encoder refuses the unit: the sample is rejected, nothing of it is
    # written, the check is not quarantined and its state is as before.
    m = MemoryMedium()
    two = _TwoState("two", CPU, 50.0)
    with _open(m, [two]) as s:
        before = two.snapshot()
        result = s.append_batch([(host("a"), 1, 99.0)])
        assert result.lsns == (None,)
        [(index, error)] = result.rejected
        assert index == 0
        assert isinstance(error, ValueError)
        assert "an alert change not after its phase change" in str(error)
        assert s.quarantined == ()
        assert two.snapshot() == before
        assert s.owed == ()
    assert [type(e.event) for e in _log(m)] == [CheckDefined]


class _Plain:
    """A plain projection: it sees what the store hands it."""

    def __init__(self) -> None:
        self.seen: list[int] = []

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, SeriesPhaseChanged | AlertChanged):
            self.seen.append(entry.lsn)


class _Watching(_Plain, Observer):
    """An Observer: it says which series it tracks."""

    @override
    def observes(self, labels: Labels) -> bool:
        return True


class _SpyCheck(Check):
    def __init__(self) -> None:
        super().__init__("spy", CPU, 50.0)
        self.seen: list[int] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SeriesPhaseChanged | AlertChanged):
            self.seen.append(entry.lsn)
        super().apply(entry)


class _RaisesOn77(Check):
    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SampleAppended) and entry.event.sample.value == 77.0:
            raise ZeroDivisionError("77")
        super().apply(entry)


class _OfHostA(Observer):
    """An Observer of the series of host a that is no check: the samples it is handed."""

    def __init__(self) -> None:
        self.samples: list[int] = []

    @override
    def observes(self, labels: Labels) -> bool:
        return dict(labels.pairs)["host"] == "a"

    @override
    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, SampleAppended):
            self.samples.append(entry.lsn)


def test_subscribe_hands_an_observer_the_samples_of_its_series_alone() -> None:
    # A check is one Observer, and comes by its definition. Another may still be subscribed, and
    # its warm-up is what it would have been handed live.
    m = MemoryMedium()
    live = _OfHostA()
    with _open(m, [live]) as s:
        first = s.append_batch([(host("a"), 1, 1.0), (host("b"), 1, 1.0)]).lsns
        later = _OfHostA()
        s.subscribe(later)
        second = s.append_batch([(host("a"), 2, 1.0), (host("b"), 2, 1.0)]).lsns
    assert live.samples == later.samples == [first[0], second[0]]


def test_subscribe_warms_up_with_what_dispatch_would_hand_over() -> None:
    # Live, a recorded decision goes to a projection that is neither a check
    # nor an Observer, and never an inert one. A projection subscribed later
    # warms up from the log by the same rule.
    m = MemoryMedium()
    live_plain, live_watching = _Plain(), _Watching()
    checks = [Check("hot", CPU, 50.0), _RaisesOn77("bad", CPU, 50.0)]
    with _open(m, [*checks, live_plain, live_watching]) as s:
        s.append_batch([(host("a"), 1, 99.0)])
        # bad is quarantined at the 77: its decisions there and after are inert.
        s.append_batch([(host("a"), 2, 77.0), (host("a"), 3, 10.0)])
        [stop] = s.quarantined
        plain, watching = _Plain(), _Watching()
        for projection in (plain, watching):
            s.subscribe(projection)
    expected = [
        e.lsn
        for e in _log(m)
        if isinstance(e.event, SeriesPhaseChanged | AlertChanged)
        and not (e.event.check == "bad" and e.cause is not None and e.cause >= stop.lsn)
    ]
    assert expected
    assert len(expected) < len(
        [e for e in _log(m) if isinstance(e.event, SeriesPhaseChanged | AlertChanged)]
    )
    assert live_plain.seen == expected
    assert live_watching.seen == []
    assert plain.seen == expected
    assert watching.seen == []


# --- the audit -----------------------------------------------------------------------


def _audit_calls(monkeypatch: pytest.MonkeyPatch) -> list[list[Any]]:
    """What each write of the store hands the audit (LogWriter.audit)."""
    calls: list[list[Any]] = []
    original = LogWriter.audit

    def audit(self: LogWriter, entries: Sequence[Audited]) -> None:
        calls.append(list(entries))
        return original(self, entries)

    monkeypatch.setattr(LogWriter, "audit", audit)
    return calls


def _flapping_hot_tail(m: MemoryMedium) -> list[Any]:
    """A hot tail of recorded decisions, every write audited; the entries of
    each live write, as handed to the audit."""
    hot = Check("hot", CPU, 50.0, debounce=Samples(2), independent_by=["host"])
    with _open(m, [hot]) as s:
        for t in range(1, 9):
            s.append_batch([(host("a"), t, 99.0 if t % 2 else 10.0)])
    return [Check("hot", CPU, 50.0, debounce=Samples(2), independent_by=["host"])]


def test_a_start_on_a_whole_audit_holds_none_of_its_decisions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Replay derives an audit entry for every recorded decision, but keeps
    # only those past what the audit holds: a start of a flapping log does
    # not carry an entry per decision of the hot tail into its catch-up
    # (AuditLog.append would skip them, after holding them all).
    m = MemoryMedium()
    checks = _flapping_hot_tail(m)
    assert sum(isinstance(e.event, SeriesPhaseChanged) for e in _log(m)) == 8
    calls = _audit_calls(monkeypatch)
    with _open(m.crash(), checks):
        pass
    assert calls == [[]]


def test_a_start_after_the_audit_s_last_write_was_cut_catches_up_that_write_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _audit_calls(monkeypatch)
    m = MemoryMedium()
    checks = _flapping_hot_tail(m)
    last = calls[-1]
    assert last
    assert all(isinstance(e.event, SeriesPhaseChanged) for e in last)
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:-1])  # the last write: one record
    del calls[:]
    with _open(m, checks):
        pass
    assert calls == [last]


def _str(text: str) -> bytes:
    data = text.encode()
    return struct.pack("<H", len(data)) + data


def _labels(pairs: dict[str, str]) -> bytes:
    items = sorted(pairs.items())
    return struct.pack("<I", len(items)) + b"".join(_str(k) + _str(v) for k, v in items)


def _audit_stream(m: MemoryMedium) -> bytes:
    """audit.log's entry stream: every AUDIT record's bytes after its FLAG."""
    return b"".join(payload[1:] for _, _, payload in _records(m, AUDIT)[1:])


def _entries(stream: bytes) -> list[tuple[int, int, bytes]]:
    """(SOURCE_LSN, KIND, body) of each entry of a stream, cut by hand."""
    out, pos = [], 0
    while pos < len(stream):
        lsn, kind, length = struct.unpack_from("<QBI", stream, pos)
        pos += 13
        out.append((lsn, kind, stream[pos : pos + length]))
        pos += length
    return out


def test_audit_holds_phase_entries_and_unchanged_transitions() -> None:
    hot = Check("hot", CPU, 50.0, debounce=Samples(2))
    m = MemoryMedium()
    with _open(m, [hot]) as s:
        result = s.append_batch([(host("a"), 1, 99.0), (host("a"), 2, 99.0), (host("a"), 3, 10.0)])
        audit = [e for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry)]
    one, two, three = result.lsns
    assert one is not None
    assert two is not None
    assert three is not None
    a = Labels.of(host("a"))

    def phase(
        lsn: int, frm: SeriesPhase, to: SeriesPhase, t: int, window: Window, value: float
    ) -> PhaseEntry:
        return PhaseEntry(
            lsn, "hot", hot.version, a, frm, to, t, window, Cause.SAMPLE,
            DecidingSample(a, value), None,
        )  # fmt: skip

    def transition(
        lsn: int, frm: Alert.State, to: Alert.State, t: int, value: float
    ) -> TransitionEntry:
        return TransitionEntry(
            lsn, "hot", hot.version, NO_GROUP, frm, to, t, Cause.SAMPLE,
            DecidingSample(a, value), None,
        )  # fmt: skip

    assert audit == [
        phase(one, OK, PENDING, 1, Window(1, 1), 99.0),
        phase(two, PENDING, FIRING, 2, Window(1, 2), 99.0),
        transition(two, ALERT_OK, ALERT_FIRING, 2, 99.0),
        phase(three, FIRING, OK, 3, Window(3, 1), 10.0),
        transition(three, ALERT_FIRING, ALERT_OK, 3, 10.0),
    ]
    # The transition's bytes, laid out by hand as the audit has always
    # written them (kind 0): CHECK, VERSION, GROUP, FROM|TO|CAUSE|TIMESTAMP,
    # the series' LABELS, VALUE. OK is code 0, FIRING 2, cause SAMPLE 0.
    fired = _str("hot") + _str(hot.version) + _labels({})
    fired += struct.pack("<BBBQ", 0, 2, 0, 2) + _labels(host("a")) + struct.pack("<d", 99.0)
    assert (two, 0, fired) in _entries(_audit_stream(m))


def test_a_transition_s_phase_entry_comes_right_before_it() -> None:
    m = MemoryMedium()
    with _open(m, [_per_host()]) as s:
        s.append_batch([(host("a"), 1, 99.0), (host("b"), 1, 99.0)])
    kinds = [(lsn, kind) for lsn, kind, _ in _entries(_audit_stream(m)) if kind in (0, 13)]
    first, second = sorted({lsn for lsn, _ in kinds})
    assert kinds == [(first, 13), (first, 0), (second, 13), (second, 0)]


def test_a_dropped_pending_series_ends_its_lifecycle_in_the_audit() -> None:
    hot = Check("hot", CPU, 50.0, debounce=Samples(3))
    m = MemoryMedium()
    with _open(m, [hot]) as s:
        s.append_batch([(host("a"), 1, 99.0), (host("a"), 2, 99.0), (host("b"), 2, 10.0)])
        s.drop_series({"host": "a"}, "decommissioned")
        audit = list(s.audit())
    [drop] = [e for e in _log(m) if holds(e, SeriesDropped)]
    [closing] = [e for e in audit if isinstance(e, PhaseEntry) and e.cause is Cause.SERIES_DROPPED]
    a = Labels.of(host("a"))
    assert closing == PhaseEntry(
        drop.lsn,
        "hot",
        hot.version,
        a,
        PENDING,
        OK,
        drop.event.at,
        Window(1, 2),
        Cause.SERIES_DROPPED,
        None,
        DropCause(DropReason.OPERATOR, "decommissioned", a),
    )
    # Derived at the drop, never written to the WAL.
    assert [e.event.to_phase for e in _log(m) if holds(e, SeriesPhaseChanged)] == [PENDING]


def test_a_dropped_resolving_series_ends_its_lifecycle_as_a_fresh_fold_decides() -> None:
    # RESOLVING is the one phase a drop leaves with the alert still firing:
    # the series' closing (RESOLVING -> OK, its resolve window) and the
    # alert's (FIRING -> OK) both. Derived at the drop's LSN, as every drop's
    # closings are, never written to the WAL; audited in the drop's write,
    # and derived again by a start that lost that write.
    def check() -> Check:
        return Check("cooling", CPU, 50.0, resolve_debounce=Samples(3), independent_by=["host"])

    live = check()
    m = MemoryMedium()
    with _open(m, [live], restart_tools.down()) as s:
        s.append(host("b"), 1, 10.0)  # DeliveryFailed from here on: the receiver is down
        s.append_batch([(host("a"), 2, 99.0), (host("a"), 3, 10.0), (host("a"), 4, 10.0)])
        audited = len(_records(m, AUDIT))
        s.drop_series({"host": "a"}, "decommissioned")
        audit = list(s.audit())
    events = _log(m)
    [drop] = [e for e in events if holds(e, SeriesDropped)]
    a, group = Labels.of(host("a")), Labels((("host", "a"),))
    assert [e.event for e in events if _is_decision(e)] == [
        _phase(live, 2, OK, FIRING, 2, 1),
        _alert(live, group, 2, ALERT_OK, ALERT_FIRING),
        _phase(live, 2, FIRING, RESOLVING, 3, 1),
    ]  # the drop's closings are not among them
    cause = DropCause(DropReason.OPERATOR, "decommissioned", a)
    closings = [e for e in audit if e.lsn == drop.lsn and not isinstance(e, OperatorDropEntry)]
    assert closings == [
        PhaseEntry(
            drop.lsn, "cooling", live.version, a, RESOLVING, OK, drop.event.at,
            Window(3, 2), Cause.SERIES_DROPPED, None, cause,
        ),
        TransitionEntry(
            drop.lsn, "cooling", live.version, group, ALERT_FIRING, ALERT_OK,
            drop.event.at, Cause.SERIES_DROPPED, None, cause,
        ),
    ]  # fmt: skip
    # The differential: a fresh check fed the log decides the same closing.
    fold = check()
    decided: list[Decision] = []
    for entry in events:
        if not _is_decision(entry):
            fold.apply(entry)
            decided = fold.decided()
            fold.drain()
    # The last entry is the drop: its decisions are phase changes only.
    closed = [d for d in decided if isinstance(d, SeriesPhaseChanged)]
    assert closed == decided
    assert [(d.from_phase, d.to_phase, d.window) for d in closed] == [(RESOLVING, OK, Window(3, 2))]
    whole = _audit_stream(m)
    # A restart leaves the audit as it is; one that lost the drop's audit
    # write derives the same closings again.
    after = copy_of(m)
    with _open(after, [check()], restart_tools.down()):
        pass
    assert _audit_stream(after) == whole
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:audited])
    with _open(m, [check()], restart_tools.down()) as s:
        assert [e for e in s.audit() if e.lsn <= drop.lsn] == [
            e for e in audit if e.lsn <= drop.lsn
        ]


# --- the audit's catch-up, and live equals restart -------------------------------------


def test_recovery_catches_up_by_the_cause_lsn() -> None:
    # The batch's audit write is the audit's last (the receiver was down
    # already, so the turn after it writes nothing), and it ends at its last
    # sample's SOURCE_LSN; that sample's decisions are entries past it. A
    # start that compared the entries' own LSNs with it would audit them
    # twice.
    m = MemoryMedium()
    with _open(m, [_per_host()], restart_tools.down()) as s:
        s.append(host("a"), 1, 99.0)  # DeliveryFailed, from here on down
        s.append_batch([(host("b"), 2, 10.0), (host("b"), 3, 99.0)])
    stream = _audit_stream(m)
    assert _entries(stream)[-1][1] == 0  # the batch's last decision ends the audit
    m = m.crash()
    with _open(m, [_per_host()], restart_tools.down()):
        pass
    assert _audit_stream(m) == stream


def test_a_crash_before_the_audit_write_is_caught_up_whatever_the_config() -> None:
    # The WAL record of the batch is durable, its audit write is not. The
    # start audits what the log RECORDED, also with the check gone from the
    # config: the recorded decisions are facts, not today's checks' opinion.
    m = MemoryMedium()
    with _open(m, [_per_host()], restart_tools.down()) as s:
        s.append(host("a"), 1, 10.0)
        s.append(host("b"), 1, 99.0)  # DeliveryFailed, from here on down
        audited = len(_records(m, AUDIT))
        lsns = s.append_batch([(host("a"), 2, 99.0), (host("a"), 3, 10.0)]).lsns
    whole = _audit_stream(m)
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:audited])  # the crash came before the batch's audit write
    with _open(m, [], restart_tools.down()):
        pass
    newest = lsns[-1]
    assert newest is not None
    caught = [e for e in _entries(_audit_stream(m)) if e[0] <= newest]
    assert caught == _entries(whole)
    assert [(lsn, kind) for lsn, kind, _ in caught[-4:]] == [
        (lsns[0], 13),
        (lsns[0], 0),
        (lsns[1], 13),
        (lsns[1], 0),
    ]


def seeded_batches(seed: int, count: int) -> list[list[tuple[dict[str, Any], int, float]]]:
    rng = random.Random(seed)
    out, t = [], 0
    for _ in range(count):
        batch = []
        for _ in range(rng.randint(1, 6)):
            t += rng.choice([1, 1, 2, 50])
            for name in rng.sample(["a", "b", "c"], rng.randint(1, 3)):
                value = rng.choice([10.0, 50.0, 60.0, 99.0, float("nan")])
                batch.append((host(name), t, value))
        out.append(batch)
    return out


def fresh_checks() -> list[Check]:
    return [
        Check(
            "held",
            CPU,
            50.0,
            debounce=Duration(3),
            resolve_debounce=Duration(2),
            max_gap=20,
            independent_by=["host"],
        ),
        Check("counted", CPU, 50.0, debounce=Samples(2), resolve_debounce=Samples(3)),
        Check("eager", CPU, 50.0),
    ]


@pytest.mark.parametrize("seed", range(4))
def test_live_equals_restart(seed: int) -> None:
    m = MemoryMedium()
    live = fresh_checks()
    with _open(m, live, restart_tools.down()) as s:
        for batch in seeded_batches(seed, 12):
            s.append_batch(batch)
        owed = s.owed
    assert any(_is_decision(e) for e in _log(m))
    stream = _audit_stream(m)
    restarted = fresh_checks()
    m = m.crash()
    with _open(m, restarted, restart_tools.down()) as s:
        assert s.owed == owed
        assert [c.snapshot() for c in restarted] == [c.snapshot() for c in live]
    assert _audit_stream(m) == stream


@pytest.mark.parametrize("seed", range(4))
def test_a_crash_before_the_audit_write_is_caught_up_to_the_same_bytes(seed: int) -> None:
    m = MemoryMedium()
    with _open(m, fresh_checks(), restart_tools.down()) as s:
        for batch in seeded_batches(seed, 6):
            s.append_batch(batch)
        audited = len(_records(m, AUDIT))
        s.append_batch(seeded_batches(seed + 100, 1)[0] + [(host("z"), 10_000, 99.0)])
    stream = _audit_stream(m)
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:audited])
    with _open(m, fresh_checks(), restart_tools.down()):
        pass
    assert _audit_stream(m) == stream


# --- the checks' outbox of decisions ---------------------------------------------------


def test_the_decisions_outbox_stays_empty_between_writes() -> None:
    # Every decision a check makes is taken by the store at the write that
    # made it: on the live path, at a drop and on replay. One left behind would pile up for as long as the store runs.
    flapping = [(host("a"), t, 99.0 if t % 2 else 10.0) for t in range(1, 401)]
    check = Check("hot", CPU, 50.0, debounce=Samples(2))
    m = MemoryMedium()
    with _open(m, [check]) as s:
        for t in range(0, 400, 4):
            s.append_batch(flapping[t : t + 4])
            assert check.decided() == []
        s.append_batch([(host("b"), 1_000, 99.0)])  # b PENDING
        assert check.decided() == []
        s.drop_series({"host": "b"}, "gone")  # ends b's lifecycle
        assert check.decided() == []
        s.append(host("a"), 2_000, 99.0)
        assert check.decided() == []
    replayed = Check("hot", CPU, 50.0, debounce=Samples(2))
    with _open(m.crash(), [replayed]):
        assert replayed.decided() == []


def test_decided_is_part_of_the_check_protocol() -> None:
    from gregoreo.facts.domain.checks import DecidingProjection

    class Without:
        name, version, identity = "plain", "v", "plain@v"

        def apply(self, entry: Recorded) -> None:
            pass

        def drain(self) -> list[AlertTransition]:
            return []

        def alerts(self) -> list[Alert]:
            return []

        def scratchpad(self) -> CheckScratchpad:
            raise NotImplementedError

    class With(Without):
        def decided(self) -> list[Decision]:
            return []

    # A member that is not there: None, as for __hash__. Made with type():
    # a class statement would override With's method with a non-method.
    NoScratchpad = type("NoScratchpad", (With,), {"scratchpad": None})

    assert not isinstance(Without(), DecidingProjection)
    assert isinstance(With(), DecidingProjection)
    assert not isinstance(NoScratchpad(), DecidingProjection)


# --- who sees a recorded decision --------------------------------------------------------


class Seen:
    """A plain projection: every decision entry it is fed."""

    def __init__(self) -> None:
        self.decisions: list[Recorded] = []

    def apply(self, entry: Recorded) -> None:
        if _is_decision(entry):
            self.decisions.append(entry)


class SeenByObserver(Seen, Observer):
    @override
    def observes(self, labels: Labels) -> bool:
        return True


class SeenByCheck(Check):
    def __init__(self) -> None:
        super().__init__("seen", CPU, 50.0)
        self.decisions: list[Recorded] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if _is_decision(entry):
            self.decisions.append(entry)
        super().apply(entry)


def test_decisions_go_to_plain_projections_only_live_and_on_replay() -> None:
    m = MemoryMedium()
    plain, observer, check = Seen(), SeenByObserver(), SeenByCheck()
    with _open(m, [plain, observer, check, _per_host()]) as s:
        s.append_batch([(host("a"), 1, 99.0), (host("a"), 2, 10.0)])
    recorded = [e for e in _log(m) if _is_decision(e)]
    assert len(recorded) == 8
    assert plain.decisions == recorded  # cause included: Recorded compares it
    assert observer.decisions == check.decisions == []
    again = Seen()
    with _open(m.crash(), [again, SeenByObserver(), SeenByCheck(), _per_host()]):
        assert again.decisions == recorded


# --- the ledger: recorded against recomputed ------------------------------------------


def _sample(lsn: int) -> Recorded[SampleAppended]:
    return Recorded(lsn, SampleAppended(SeriesId(1), Sample(lsn, 99.0)))


_HOT = Check("hot", CPU, 50.0)
_FIRED = _phase(_HOT, 1, OK, FIRING, 7, 1)
_OPENED = _alert(_HOT, NO_GROUP, 1, ALERT_OK, ALERT_FIRING)


def _entry(decision: Decision, lsn: int, cause: int) -> Recorded[Decision]:
    return Recorded(lsn, decision, cause)


def test_the_ledger_matches_what_was_recomputed_in_order() -> None:
    from gregoreo.ingest.application.deciding import DecisionLedger

    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {_HOT.identity: [_FIRED, _OPENED]})
    assert ledger.recorded(_FIRED) is None
    assert ledger.ended(_entry(_FIRED, 30, 7)) == []
    assert ledger.recorded(_OPENED) is None
    assert ledger.ended(_sample(120)) == []
    ledger.applied(120, _sample(120).event, {_HOT.identity: []})
    assert ledger.close() == []


def test_opening_a_sample_reports_nothing_its_end_does() -> None:
    # applied only opens: what the previous sample left unmatched is said by
    # ended (at the first entry that is not one of its decisions) or close,
    # never by the next applied, which the store calls after ended.
    from gregoreo.ingest.application.deciding import DecisionLedger, Mismatch

    identity = _HOT.identity
    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {identity: [_FIRED]})
    assert ledger.ended(_entry(_OPENED, 30, 7)) == []  # one of its decisions: still open
    assert ledger.ended(_sample(120)) == [Mismatch(identity, _sample(7), None, _FIRED)]
    ledger.applied(120, _sample(120).event, {identity: []})
    assert ledger.close() == []


def test_the_ledger_reports_each_way_to_differ() -> None:
    from gregoreo.ingest.application.deciding import DecisionLedger, Mismatch

    identity = _HOT.identity
    # Recomputed but not recorded: said once the sample's decisions end, at
    # the next entry that is not one of them, or at close.
    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {identity: [_FIRED]})
    assert ledger.ended(_sample(120)) == [Mismatch(identity, _sample(7), None, _FIRED)]
    ledger.applied(120, _sample(120).event, {identity: []})
    assert ledger.ended(_sample(200)) == []
    ledger.applied(200, _sample(200).event, {identity: [_FIRED]})
    assert ledger.close() == [Mismatch(identity, _sample(200), None, _FIRED)]
    # Recorded but not recomputed.
    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {identity: []})
    assert ledger.recorded(_FIRED) == Mismatch(identity, _sample(7), _FIRED, None)
    # Both, unequal: a forged window, SINCE not the sample's time.
    forged = _phase(_HOT, 1, OK, FIRING, 6, 1)
    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {identity: [_FIRED]})
    assert ledger.recorded(forged) == Mismatch(identity, _sample(7), forged, _FIRED)
    # In order, not as a set.
    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {identity: [_FIRED, _OPENED]})
    assert ledger.recorded(_OPENED) == Mismatch(identity, _sample(7), _OPENED, _FIRED)


def test_the_ledger_ignores_an_identity_that_did_not_apply_the_sample() -> None:
    from gregoreo.ingest.application.deciding import DecisionLedger

    ledger = DecisionLedger()
    ledger.applied(7, _sample(7).event, {})
    assert ledger.recorded(_FIRED) is None
    assert ledger.close() == []


def _forge_since(m: MemoryMedium, since: int) -> None:
    """Rewrite the SINCE of the log's only phase change in place: the bytes of
    a writer that lied, which no checksum can tell from honest ones."""
    entries = m.content(SEGMENT)
    for lsn, rtype, payload in _records(m):
        at = payload.find(bytes([3]) + struct.pack("<H", 25))  # TYPE 3, BACK over a sample
        if at >= 0:
            data = bytearray(payload)
            struct.pack_into("<Q", data, at + 13, since)  # past TYPE BACK SERIES_ID FROM TO
            entries[entries.index((lsn, rtype, payload))] = (lsn, rtype, bytes(data))
            m.replace(SEGMENT, entries)
            return
    raise AssertionError("no phase change to forge")


def test_a_forged_window_quarantines_the_check_at_replay() -> None:
    # A record whose window is not the one the check decides: SINCE 6 for a
    # sample at 7. The codec accepts it (an opened window has count 1, any
    # SINCE), replay decides (7, 1) again, and the comparison quarantines
    # the check at the sample, as a fact the start writes: the same for the
    # full read. A second start obeys the fact and writes nothing.
    def checks() -> list[Check]:
        return [Check("hot", CPU, 50.0, debounce=Samples(2))]

    m = MemoryMedium()
    with _open(m, checks()) as s:
        [seven] = s.append_batch([(host("a"), 7, 99.0)]).lsns
    m = m.crash()
    _forge_since(m, 6)
    [forged] = [e.event for e in _log(m) if isinstance(e.event, SeriesPhaseChanged)]
    assert forged.window == Window(6, 1)
    honest = replace(forged, window=Window(7, 1))
    error = ErrorValue("DecisionMismatch", f"recorded {forged} / recomputed {honest}")
    full = LogReader(copy_of(m), full_read=True)
    with store_over(full, checks(), Clock(1_000)) as s:
        assert [(q.lsn, q.error) for q in s.quarantined] == [(seven, error)]
    end = _log(m)[-1].lsn
    with _open(m, checks()) as s:
        assert [(q.lsn, q.error) for q in s.quarantined] == [(seven, error)]
    [fact] = [e for e in _log(m) if holds(e, CheckQuarantined)]
    assert fact.lsn > end
    assert (fact.event.failed_lsn, fact.event.error) == (seven, error)
    found = files_of(m)
    after = copy_of(m)
    with _open(after, checks()) as s:
        assert [(q.lsn, q.error) for q in s.quarantined] == [(seven, error)]
    assert files_of(after) == found


# --- order independence (T4-4) and the differential --------------------------------------

_VALUES = st.sampled_from([10.0, 50.0, 50.000001, 99.0, float("nan")])


@st.composite
def _series_runs(draw: st.DrawFn) -> dict[str, list[tuple[int, float]]]:
    """Per host, a run of (time step, value); hosts a, b, c."""
    runs: dict[str, list[tuple[int, float]]] = {}
    for name in draw(st.lists(st.sampled_from("abc"), min_size=1, max_size=3, unique=True)):
        steps = draw(st.lists(st.sampled_from([1, 2, 5, 19, 21]), min_size=1, max_size=8))
        t, run = 0, []
        for step in steps:
            t += step
            run.append((t, draw(_VALUES)))
        runs[name] = run
    return runs


def _interleave(
    runs: Mapping[str, Any], order: list[str]
) -> list[tuple[dict[str, str], int, float]]:
    """The runs as one batch, taking the next sample of the host `order` names."""
    cursors = dict.fromkeys(runs, 0)
    batch = []
    for name in order:
        if name in runs and cursors[name] < len(runs[name]):
            t, value = runs[name][cursors[name]]
            batch.append((host(name), t, value))
            cursors[name] += 1
    for name, run in runs.items():
        batch += [(host(name), t, v) for t, v in run[cursors[name] :]]
    return batch


def _by_sample(m: MemoryMedium) -> dict[tuple[Labels, int], list[tuple[Labels, str, Any]]]:
    """(labels, time) of each sample -> its decisions, series named by labels."""
    events = _log(m)
    labels = {
        e.event.series_id: e.event.labels for e in events if isinstance(e.event, SeriesDefined)
    }
    out = {}
    for sample, decisions in _units(events):
        key = (labels[sample.event.series_id], sample.event.sample.timestamp)
        out[key] = [
            (labels[d.event.series_id], type(d.event).__name__, _without_series(d.event))
            for d in decisions
        ]
    return out


def _without_series(decision: Decision) -> tuple[Any, ...]:
    if isinstance(decision, SeriesPhaseChanged):
        return (decision.check, decision.from_phase, decision.to_phase, decision.window)
    return (decision.check, decision.group, decision.from_state, decision.to_state)


@settings(max_examples=examples(40), deadline=None)
@given(
    runs=_series_runs(),
    permutation=st.permutations(range(3)),
    order=st.lists(st.sampled_from("abc"), max_size=24),
)
def test_shuffled_partitions_decide_the_same_records(
    runs: dict[str, list[tuple[int, float]]], permutation: list[int], order: list[str]
) -> None:
    # Each (check, series) partition decides on its own (one alert per host
    # here, so no two series share a firing count): the order the checks are
    # configured in leaves the record's bytes as they are, and the order the
    # series' samples interleave in leaves every sample's decisions as they are.
    batch = _interleave(runs, [])
    shuffled = _interleave(runs, order)
    first, second, third = MemoryMedium(), MemoryMedium(), MemoryMedium()
    with _open(first, _checks_per_host()) as s:
        s.append_batch(batch)
    with _open(second, [_checks_per_host()[i] for i in permutation]) as s:
        s.append_batch(batch)
    with _open(third, _checks_per_host()) as s:
        s.append_batch(shuffled)
    assert _records(first) == _records(second)
    assert _by_sample(first) == _by_sample(third)
    event("decided" if any(_by_sample(first).values()) else "nothing decided")


def _checks_per_host() -> list[Check]:
    return [
        Check("p", CPU, 50.0, debounce=Samples(2), independent_by=["host"]),
        Check("q", CPU, 50.0, debounce=Duration(4), max_gap=20, independent_by=["host"]),
        Check("r", CPU, 50.0, independent_by=["host"]),
    ]


_DEFINITIONS: list[dict[str, Any]] = [
    {},
    {"debounce": Samples(2)},
    {"debounce": Samples(3), "resolve_debounce": Samples(2)},
    {"debounce": Duration(4), "max_gap": 20},
    {"debounce": Duration(4), "resolve_debounce": Duration(6), "max_gap": 20},
]


@st.composite
def _ops(draw: st.DrawFn) -> tuple[int, bool, list[tuple[str, Any]]]:
    """A run: batches of samples, drops and restarts that change a check's version."""
    ops: list[tuple[str, Any]] = []
    t = 0
    for _ in range(draw(st.integers(2, 10))):
        kind = draw(st.sampled_from(["batch"] * 6 + ["drop", "restart", "cool", "cool"]))
        if kind == "cool":
            # Biased toward the rarest paths: a host fires, and is dropped
            # FIRING, or after one low sample started its resolve window
            # (RESOLVING where the definition waits to resolve), or after a
            # high one cancelled that window.
            name = draw(st.sampled_from("abc"))
            tail = draw(st.sampled_from([[], [10.0], [10.0], [10.0, 99.0]]))
            batch = []
            for value in [99.0] * 5 + tail:
                t += 1
                batch.append((host(name), t, value))
            ops += [("batch", batch), ("drop", name)]
        elif kind == "batch":
            batch = []
            for _ in range(draw(st.integers(1, 6))):
                # Biased: steps around max_gap (20), values at the threshold.
                t += draw(st.sampled_from([1, 1, 2, 19, 20, 21]))
                name = draw(st.sampled_from("abc"))
                batch.append((host(name), t, draw(_VALUES)))
            ops.append(("batch", batch))
        elif kind == "drop":
            ops.append(("drop", draw(st.sampled_from("abc"))))
        else:
            ops.append(("restart", draw(st.integers(0, len(_DEFINITIONS) - 1))))
    # The definitions that wait to resolve (2, 4) twice as likely: only they
    # have a RESOLVING phase to drop a series out of.
    return draw(st.sampled_from([0, 1, 2, 2, 3, 4, 4])), draw(st.booleans()), ops


def _fleet(definition: int, *, grouped: bool) -> list[Check]:
    group: dict[str, Any] = {"independent_by": ["host"]} if grouped else {}
    return [
        Check("moving", CPU, 50.0, **_DEFINITIONS[definition], **group),
        Check("steady", CPU, 50.0, debounce=Samples(2), **group),
    ]


@settings(max_examples=examples(60), deadline=None)
@given(run=_ops())
def test_recorded_decisions_equal_a_fresh_fold(
    run: tuple[int, bool, list[tuple[str, Any]]],
) -> None:
    # The differential: a real store writes the run, over restarts that give
    # "moving" another definition (a new identity) while its windows are
    # open. Each identity's recorded decisions must be exactly what a fresh
    # check of that definition decides, begun with the series there are at the
    # definition and fed what comes until the version ends; and each drop's
    # closings in the audit exactly what it decides at the drop.
    definition, grouped, ops = run
    m = MemoryMedium()
    s = _open(m, _fleet(definition, grouped=grouped))
    try:
        for kind, arg in ops:
            if kind == "batch":
                s.append_batch(arg)
            elif kind == "drop":
                s.drop_series({"host": arg}, "")
            else:
                s.close()
                m = m.crash()
                folds = _fold_states(m, definition, grouped=grouped)
                if arg != definition and any(p in (PENDING, RESOLVING) for p in folds):
                    event("version change with a window open")
                definition = arg
                s = _open(m, _fleet(definition, grouped=grouped))
        audit = list(s.audit())
    finally:
        s.close()
    events = _log(m)
    seen = set()
    for check in {
        c.identity: c for d in range(len(_DEFINITIONS)) for c in _fleet(d, grouped=grouped)
    }.values():
        fold: Check | None = None  # in force: the check of its life
        series: dict[SeriesId, Recorded[Any]] = {}
        recorded: dict[int | None, list[Decision]] = {}
        for entry in events:
            if _is_decision(entry) and (entry.event.check, entry.event.version) == (
                check.name,
                check.version,
            ):
                recorded.setdefault(entry.cause, []).append(entry.event)
        for entry in events:
            match entry.event:
                case CheckDefined() as defined if defined.check == check.name:
                    fold = _begun(check, series) if defined.identity == check.identity else None
                case SeriesDefined(series_id):
                    series[series_id] = entry
                case SeriesDropped(series_ids):
                    for series_id in series_ids:
                        del series[series_id]
                case SeriesPhaseChanged() | AlertChanged():
                    continue
                case _:
                    pass  # every other fact is applied as it is
            decided = []
            if fold is not None:
                fold.apply(entry)
                decided = fold.decided()
                fold.drain()
            if isinstance(entry.event, SampleAppended):
                expected = decided
                assert recorded.pop(entry.lsn, []) == expected, entry
                for d in expected:
                    if isinstance(d, SeriesPhaseChanged):
                        seen.add(d.edge)
            elif isinstance(entry.event, SeriesDropped) and fold is not None:
                closings = [
                    e
                    for e in audit
                    if isinstance(e, PhaseEntry)
                    and e.lsn == entry.lsn
                    and (e.check, e.version) == (check.name, check.version)
                ]
                # A drop's decisions are phase changes only.
                dropped = [d for d in decided if isinstance(d, SeriesPhaseChanged)]
                assert dropped == decided
                assert [(e.from_phase, e.window) for e in closings] == [
                    (d.from_phase, d.window) for d in dropped
                ]
                for d in dropped:
                    event(f"dropped out of {d.from_phase.name}")
        assert recorded == {}
    for edge in sorted(seen, key=lambda e: e.name):
        event(f"edge {edge.name}")


def _begun(like: Check, series: Mapping[SeriesId, Recorded[Any]]) -> Check:
    """A new check of the same definition, told of the series there are."""
    check = Check(
        like.name, CPU, 50.0,
        **{k: getattr(like, k) for k in ("debounce", "resolve_debounce", "max_gap")},
        independent_by=like.independent_by,
    )  # fmt: skip
    assert check.identity == like.identity
    for _, defined in sorted(series.items()):
        check.apply(defined)
    return check


def _fold_states(m: MemoryMedium, definition: int, *, grouped: bool) -> list[SeriesPhase]:
    """The phase of every series of "moving" at the log's end, by a fold of its last life."""
    [moving, _] = _fleet(definition, grouped=grouped)
    series: dict[SeriesId, Recorded[Any]] = {}
    for entry in _log(m):
        match entry.event:
            case CheckDefined("moving"):
                moving = _begun(moving, series)
            case SeriesDefined(series_id):
                series[series_id] = entry
            case SeriesDropped(series_ids):
                for series_id in series_ids:
                    del series[series_id]
            case _:
                pass  # no series, and no beginning
        moving.apply(entry)
    return [state.phase for state in moving.states().values()]


# --- time-lapse: windows across batches, a version change, compaction ---------------------


def _timed(threshold: float) -> Check:
    return Check(
        "timed",
        CPU,
        threshold,
        debounce=Duration(30),
        resolve_debounce=Duration(20),
        independent_by=["host"],
    )


def test_time_lapse_windows_across_batches_a_version_change_and_compaction() -> None:
    # One sample per batch, so every window spans batches. Version 1 waits
    # 30 ms to fire and 20 to resolve; mid-window (a PENDING since 80) the
    # threshold changes: a new identity, whose own window begins at its first
    # sample, 100, and fires at 130. Then segments roll, the old ones are
    # compacted (decisions and all), and a restart reads them back.
    v1, v2 = _timed(50.0), _timed(60.0)
    a = 1
    group = Labels((("host", "a"),))
    m = MemoryMedium()
    with _open(m, [v1], restart_tools.down()) as s:
        for t, value in [(10, 99.0), (20, 99.0), (30, 99.0), (40, 99.0), (50, 10.0)]:
            s.append_batch([(host("a"), t, value)])
        for t, value in [(60, 10.0), (70, 10.0), (80, 99.0), (90, 99.0)]:
            s.append_batch([(host("a"), t, value)])
    m = m.crash()
    live = [_timed(60.0)]
    with _open(m, live, restart_tools.down(), segment_size=600) as s:
        for t, value in [
            *[(100, 99.0), (110, 99.0), (120, 99.0), (130, 99.0)],
            *[(140, 10.0), (150, 10.0), (160, 10.0)],
        ]:
            s.append_batch([(host("a"), t, value)])
        for t in range(170, 620, 10):  # b, below: rolls, and decides nothing
            s.append_batch([(host("b"), t, 10.0)])
        before = [(e.cause, e.event) for e in _log(m) if _is_decision(e)]
        compacted = []
        while (start := compact_inline(s)) is not None:
            compacted.append(start)
        owed = s.owed
    assert len(compacted) >= 2
    times: dict[int | None, int] = {
        e.lsn: e.event.sample.timestamp for e in _log(m) if isinstance(e.event, SampleAppended)
    }
    expected = [
        (10, _phase(v1, a, OK, PENDING, 10, 1)),
        (40, _phase(v1, a, PENDING, FIRING, 10, 4)),
        (40, _alert(v1, group, a, ALERT_OK, ALERT_FIRING)),
        (50, _phase(v1, a, FIRING, RESOLVING, 50, 1)),
        (70, _phase(v1, a, RESOLVING, OK, 50, 3)),
        (70, _alert(v1, group, a, ALERT_FIRING, ALERT_OK)),
        (80, _phase(v1, a, OK, PENDING, 80, 1)),
        (100, _phase(v2, a, OK, PENDING, 100, 1)),
        (130, _phase(v2, a, PENDING, FIRING, 100, 4)),
        (130, _alert(v2, group, a, ALERT_OK, ALERT_FIRING)),
        (140, _phase(v2, a, FIRING, RESOLVING, 140, 1)),
        (160, _phase(v2, a, RESOLVING, OK, 140, 3)),
        (160, _alert(v2, group, a, ALERT_FIRING, ALERT_OK)),
    ]
    after = [(e.cause, e.event) for e in _log(m) if _is_decision(e)]
    assert [(times[cause], d) for cause, d in after] == expected
    assert after == before  # compaction kept every decision at its place
    stream = _audit_stream(m)
    m = m.crash()
    restarted = [_timed(60.0)]
    with _open(m, restarted, restart_tools.down(), segment_size=600) as s:
        assert s.owed == owed
        assert s.quarantined == ()
    assert [c.snapshot() for c in restarted] == [c.snapshot() for c in live]
    assert _audit_stream(m) == stream


# --- a crash at every byte of a record that holds decisions ---------------------------------


def _disk_checks() -> list[Check]:
    return [Check("hot", CPU, 50.0, debounce=Samples(2)), _per_host()]


def _disk_open(path: Path) -> TimeSeriesStore:
    return open_disk_store(path, _disk_checks(), restart_tools.down(), Clock(1_000))


def _state(path: Path) -> tuple[Any, ...]:
    """What a start of `path` makes of it: the events, the checks' states and the
    audit's entries; and `path`'s files as the start left them."""
    checks = _disk_checks()
    with open_disk_store(path, checks, restart_tools.down(), Clock(1_000)) as s:
        audit = list(s.audit())
        owed = s.owed
    return disk_events(_copied(path)), [c.snapshot() for c in checks], audit, owed


def _copied(path: Path) -> Path:
    to = path.parent / f"{path.name}-read"
    shutil.rmtree(to, ignore_errors=True)
    shutil.copytree(path, to)
    return to


def test_a_record_with_decisions_cut_at_any_byte_is_kept_whole_or_not_at_all(
    tmp_path: Path,
) -> None:
    base, full = tmp_path / "base", tmp_path / "full"
    with _disk_open(base) as s:
        s.append_batch([(host(n), 1, 99.0) for n in "abc"])  # the receiver is down from here
    shutil.copytree(base, full)
    segment = segment_name(0)
    start = os.path.getsize(base / segment)
    with _disk_open(full) as s:
        s.append_batch([(host("a"), 2, 10.0), (host("c"), 2, 99.0)])
    data = (full / segment).read_bytes()
    assert len(data) > start  # one EVENTS record, nothing after it
    kinds = {type(e.event) for e in disk_events(_copied(full)) if e.lsn >= start}
    assert {SeriesPhaseChanged, AlertChanged} <= kinds
    without, whole = _state(_copied(base)), _state(_copied(full))
    for cut in range(start, len(data) + 1):
        crashed = tmp_path / f"cut-{cut}"
        shutil.copytree(base, crashed)  # the audit as before the batch's write
        (crashed / segment).write_bytes(data[:cut])
        state = _state(crashed)
        if cut == len(data):
            # The whole record: its decisions caught up into the audit.
            assert state[:2] == whole[:2], cut
            assert [e for e in state[2] if e.lsn < start + len(data)] == whole[2], cut
        else:
            assert state == without, cut
        if cut in (start, start + HEADER_SIZE, len(data) - 1, len(data)):
            assert _state(crashed) == state, cut  # a second start changes nothing
        shutil.rmtree(crashed)
