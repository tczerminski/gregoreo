"""Replay recomputes every recorded decision and quarantines a check that does
not reproduce its own (docs/adr/0049).

A log is written by a real store with a real check; it is then replayed with
a test double of the same identity (the same `definition()`, so the same
version) whose `evaluate` decides otherwise. Three ways to differ: recorded
but not recomputed, recomputed but not recorded, both but unequal. Each
quarantines the check at its sample's LSN, through the existing machinery:
one `CheckQuarantined` with `ErrorValue("DecisionMismatch", "recorded <...> /
recomputed <...>")` and the sample as its cause, written once and obeyed at
every later start.

Entries of an identity whose check did not apply the sample are never
compared: before the hot tail, held until its snapshot, a new version
beside the old one's entries, a quarantined check's later (inert) entries, a removed identity.

Expected decisions are built by hand from the transition table; every
assertion is on the log or the audit read back, or on a restarted store.
"""

import shutil
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    DropReason,
    ErrorValue,
    Labels,
    Projection,
    QuarantineCause,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    Audited,
    CheckQuarantinedEntry,
    DecidingSample,
    PhaseEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    Cause,
    Check,
    Samples,
    SeriesPhase,
    SeriesPhaseChanged,
)
from gregoreo.facts.domain.checks.decisions import Decision
from gregoreo.facts.domain.checks.phases import Window
from gregoreo.facts.domain.checks.scratchpad import CheckScratchpad
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.deciding import (
    Deciding,
    DecisionLedger,
    DecisionMismatch,
    Mismatch,
    closings,
    inert,
    mismatched,
)
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests import restart_tools
from tests.delivering import Receiver, delivering
from tests.stores import (
    compact_inline,
    copied,
    locked_reader,
    log_of,
    memory_events,
    quarantined_check,
    store_over,
    with_log,
)
from tests.test_decisions_recorded import WrappedScratchpad
from tests.test_drop_series import store_on
from tests.test_quarantine import files_of
from tests.test_retention import Clock
from tests.test_routing import IdentityCounting

CPU = {"__name__": "cpu"}
OK, PENDING, FIRING = SeriesPhase.OK, SeriesPhase.PENDING, SeriesPhase.FIRING
ALERT_OK, ALERT_FIRING = Alert.State.OK, Alert.State.FIRING
AT = 1_000  # the stores' wall clock: a CheckQuarantined's `at`


def host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def open_checked(
    m: MemoryMedium, checks: Iterable[Projection], receiver: Receiver | None = None, **kwargs: Any
) -> TimeSeriesStore:
    return store_on(m, Clock(AT), list(checks), receiver, **kwargs)


def logged_events(m: MemoryMedium) -> list[Any]:
    return memory_events(copied(m))


def _facts(m: MemoryMedium) -> list[Any]:
    return [e for e in logged_events(m) if isinstance(e.event, CheckQuarantined)]


def _samples(m: MemoryMedium) -> dict[tuple[str, int], int]:
    """Each sample's LSN by (host, timestamp)."""
    labels = {}
    out = {}
    for e in logged_events(m):
        if hasattr(e.event, "labels") and hasattr(e.event, "series_id"):
            labels[e.event.series_id] = e.event.labels
        if isinstance(e.event, SampleAppended):
            name = dict(labels[e.event.series_id].pairs)["host"]
            out[(name, e.event.sample.timestamp)] = e.lsn
    return out


def _message(recorded: Decision | None, recomputed: Decision | None) -> str:
    def said(decision: Decision | None) -> str:
        return "nothing" if decision is None else str(decision)

    return f"recorded {said(recorded)} / recomputed {said(recomputed)}"


# --- the doubles: hot's identity, another evaluate ---------------------------------


def hot(**kwargs: Any) -> Check:
    return Check("hot", CPU, 50.0, independent_by=["host"], **kwargs)


class Numb77(Check):
    """hot's definition; 77.0 never moves it."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 77.0:
            return current
        return super().evaluate(current, sample)


class Eager33(Check):
    """hot's definition; 33.0 counts as above."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 33.0:
            sample = Sample(sample.timestamp, 99.0)
        return super().evaluate(current, sample)


class Early(Check):
    """hot's definition; every sample seen 1 ms early, so a window opens at t - 1."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        return super().evaluate(current, Sample(sample.timestamp - 1, sample.value))


def double(kind: type[Check], **kwargs: Any) -> Check:
    made = kind("hot", CPU, 50.0, independent_by=["host"], **kwargs)
    assert made.identity == hot(**kwargs).identity  # the same identity: same definition()
    return made


def _phase(
    series: int, frm: SeriesPhase, to: SeriesPhase, since: int, count: int, **kwargs: Any
) -> SeriesPhaseChanged:
    check = hot(**kwargs)
    return SeriesPhaseChanged(
        check.name, check.version, SeriesId(series), frm, to, Window(since, count)
    )


def _alert(
    series: int, group: str, frm: Alert.State, to: Alert.State, **kwargs: Any
) -> AlertChanged:
    check = hot(**kwargs)
    return AlertChanged(
        check.name, check.version, Labels((("host", group),)), SeriesId(series), frm, to
    )


# --- the three ways to differ --------------------------------------------------------


def _mismatch(
    samples: list[tuple[dict[str, str], int, float]],
    kwargs: dict[str, Any],
    kind: type[Check],
    at: tuple[str, int],
    recorded: Decision | None,
    recomputed: Decision | None,
) -> None:
    """Write `samples` (one batch each) with a real hot, restart with the double
    `kind`: the check is quarantined at sample `at` (host, t), once, as a fact,
    obeyed at the next start, which writes nothing more."""
    m = MemoryMedium()
    with open_checked(m, [hot(**kwargs)]) as s:
        for sample in samples:
            s.append_batch([sample])
        live_audit = list(s.audit())
    end = logged_events(m)[-1].lsn
    k = _samples(m)[at]
    recorded_at_k = [e.event for e in logged_events(m) if e.cause == k]
    assert recorded_at_k[:1] == ([recorded] if recorded is not None else [])
    error = ErrorValue("DecisionMismatch", _message(recorded, recomputed))
    labels = Labels.of(host(at[0]))
    value = next(v for lbl, t, v in samples if (lbl["host"], t) == at)
    cause = QuarantineCause(labels, at[1], value, k)

    m = m.crash()
    replayed = double(kind, **kwargs)
    with open_checked(m, [replayed]) as s:
        assert [(q.projection, q.lsn, q.error) for q in s.quarantined] == [(replayed, k, error)]
        [problem] = s.problems()
        audit = list(s.audit())
    [fact] = _facts(m)
    assert fact.lsn > end
    assert fact.event == CheckQuarantined(hot(**kwargs).identity, k, cause, error, AT)
    assert (problem.id, problem.kind, problem.subject) == (
        fact.lsn,
        "check_quarantined",
        hot(**kwargs).identity,
    )
    assert (problem.error, problem.cause) == (error, cause)
    # The audit: what the live run audited (the recorded decisions at k
    # among it), then the quarantine; the recomputed decisions are nowhere.
    assert audit == [*live_audit, CheckQuarantinedEntry(fact.lsn, fact.event)]
    at_k = [e for e in audit if isinstance(e, PhaseEntry | TransitionEntry) and e.lsn == k]
    if recorded is not None:
        assert isinstance(recorded, SeriesPhaseChanged), recorded
        assert at_k, at_k
        assert isinstance(at_k[0], PhaseEntry), at_k
        assert (at_k[0].from_phase, at_k[0].to_phase, at_k[0].window) == (
            recorded.from_phase,
            recorded.to_phase,
            recorded.window,
        )
    else:
        assert at_k == []

    # A second restart obeys the fact: out at k, nothing written.
    found = files_of(m)
    m = m.crash()
    again = double(kind, **kwargs)
    with open_checked(m, [again]) as s:
        assert [(q.projection, q.lsn, q.error) for q in s.quarantined] == [(again, k, error)]
        assert list(s.audit()) == audit
    assert files_of(m) == found


def test_recorded_but_not_recomputed() -> None:
    # hot fires at 77 and resolves at 10; Numb77 never moves at 77.
    samples = [
        (host("a"), 1, 10.0),
        (host("a"), 2, 77.0),
        (host("a"), 3, 99.0),
        (host("a"), 4, 10.0),
    ]
    _mismatch(samples, {}, Numb77, ("a", 2), _phase(1, OK, FIRING, 2, 1), None)


def test_recomputed_but_not_recorded() -> None:
    # hot stays OK at 33; Eager33 fires there, resolves at 10, and the record's
    # firing at 99 is a later, inert entry.
    samples = [
        (host("a"), 1, 10.0),
        (host("a"), 2, 33.0),
        (host("a"), 3, 10.0),
        (host("a"), 4, 99.0),
    ]
    _mismatch(samples, {}, Eager33, ("a", 2), None, _phase(1, OK, FIRING, 2, 1))


def test_both_but_unequal() -> None:
    # Another window: hot opens PENDING at 7, Early at 6.
    debounce = {"debounce": Samples(2)}
    samples = [(host("a"), 5, 10.0), (host("a"), 7, 99.0), (host("a"), 8, 99.0)]
    _mismatch(
        samples,
        debounce,
        Early,
        ("a", 7),
        _phase(1, OK, PENDING, 7, 1, **debounce),
        _phase(1, OK, PENDING, 6, 1, **debounce),
    )


def test_a_mismatch_in_a_batch_quarantines_once_at_its_sample() -> None:
    # Several samples of one batch mismatch: a2 (recorded, not recomputed) and
    # a3 (the double resolves where hot stays firing). The first is the
    # quarantine; the check's entries after it are inert, its decisions
    # after it are not held to anything: one fact.
    m = MemoryMedium()
    with open_checked(m, [hot()]) as s:
        s.append_batch([(host("a"), 1, 10.0), (host("a"), 2, 77.0), (host("a"), 3, 99.0)])
        s.append_batch([(host("a"), 4, 77.0), (host("a"), 5, 10.0)])
    a2 = _samples(m)[("a", 2)]
    m = m.crash()
    with open_checked(m, [double(Numb77)]) as s:
        assert [q.lsn for q in s.quarantined] == [a2]
    [fact] = _facts(m)
    assert fact.event.failed_lsn == a2
    assert fact.event.error == ErrorValue(
        "DecisionMismatch", _message(_phase(1, OK, FIRING, 2, 1), None)
    )


class _Lies(WrappedScratchpad):
    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        def lie(d: Decision) -> Decision:
            if not isinstance(d, SeriesPhaseChanged):
                return d
            assert d.window is not None, d
            return replace(d, window=Window(d.window.since - 1, d.window.count))

        return [lie(d) for d in super().decide(series_id, sample)]


class Liar(Check):
    """Records every window one ms early and applies the honest one: a check
    whose live record and live apply differ, its record holding entries."""

    @override
    def scratchpad(self) -> CheckScratchpad:
        return _Lies(super().scratchpad())


def test_a_live_mismatch_s_recorded_decisions_survive_a_crash_before_the_audit() -> None:
    # Live, liar's recorded entries at a1 are compared, found false, and the
    # check quarantined there; the write's audit holds them (what was
    # written and maybe sent) and the quarantine. A crash after the fact,
    # before that audit write: the next start obeys the fact, so liar never
    # applies a1, and must still audit a1's recorded entries: they are its
    # mismatch's, not inert.
    m = MemoryMedium()
    with open_checked(m, [Liar("liar", CPU, 50.0)]) as s:
        audited = len(_audit_records(m))
        [a1] = s.append_batch([(host("a"), 1, 99.0)]).lsns
        assert [q.lsn for q in s.quarantined] == [a1]
        live = list(s.audit())
    entries = [e for e in live if isinstance(e, PhaseEntry | TransitionEntry) and e.lsn == a1]
    assert [type(e) for e in entries] == [PhaseEntry, TransitionEntry]
    assert isinstance(entries[0], PhaseEntry)
    assert entries[0].window == Window(0, 1)  # the recorded, early window
    m = m.crash()
    m.replace(AUDIT, m.content(AUDIT)[:audited])
    with open_checked(m, [Liar("liar", CPU, 50.0)]) as s:
        assert [q.lsn for q in s.quarantined] == [a1]
        assert list(s.audit()) == live


class _Plain:
    """A plain projection, neither a check nor an Observer: it is handed every
    recorded decision that is not inert."""

    def __init__(self) -> None:
        self.seen: list[int] = []

    def apply(self, entry: Recorded) -> None:
        if isinstance(entry.event, SeriesPhaseChanged | AlertChanged):
            self.seen.append(entry.lsn)


def test_a_projection_subscribed_after_a_live_mismatch_gets_the_mismatchs_decisions() -> None:
    # A check quarantined for its own DecisionMismatch at a sample ran that
    # sample live: its recorded decisions there are not inert, so a plain
    # projection gets them. One subscribed later warms up from the log by
    # the same rule, which places the decisions by their cause (the sample),
    # never by their own LSN: an LSN is always past its sample, so by the
    # LSN both would read as decided after the quarantine, and be dropped.
    m = MemoryMedium()
    live = _Plain()
    with open_checked(m, [Liar("liar", CPU, 50.0), live]) as s:
        [a1] = s.append_batch([(host("a"), 1, 99.0)]).lsns
        [stop] = s.quarantined
        assert (stop.lsn, stop.error.type) == (a1, "DecisionMismatch")
        late = _Plain()
        s.subscribe(late)
    decisions = [
        e for e in logged_events(m) if isinstance(e.event, SeriesPhaseChanged | AlertChanged)
    ]
    # Two decisions, both of a1: the phase change and the alert it fired.
    assert [(type(e.event), e.cause) for e in decisions] == [
        (SeriesPhaseChanged, a1),
        (AlertChanged, a1),
    ]
    phase, alert = (e.lsn for e in decisions)
    assert a1 < phase < alert
    assert live.seen == [phase, alert]
    assert late.seen == [phase, alert]


def _audit_records(m: MemoryMedium) -> list[Any]:
    return [e for e in m.content(AUDIT) if isinstance(e, tuple)]


# --- what is never compared ----------------------------------------------------------


def _full(
    m: MemoryMedium,
    checks: Iterable[Projection],
    receiver: Receiver | None = None,
    segment_size: int = 1 << 20,
) -> TimeSeriesStore:
    """The full read's start: every retained segment replayed, older ones included."""
    log = LogWriter(m, segment_size, new_reader=locked_reader(full_read=True))
    try:
        return with_log(
            delivering(store_over(log, list(checks), Clock(AT)), receiver, Clock(AT)), log, m
        )
    except BaseException:
        log.close()
        raise


def _restarts_change_nothing(
    m: MemoryMedium,
    checks: Callable[[], Sequence[Projection]],
    quarantined: Sequence[tuple[str, int | None]] = (),
    **kwargs: Any,
) -> None:
    """A full read, a local start and a second one of the same log: none of them
    quarantines anything new (`quarantined`: the (identity, LSN) already in
    force), and the second local start writes nothing."""
    before = len(_facts(m))
    with _full(copied(m), checks(), **kwargs) as s:
        assert [(quarantined_check(q).identity, q.lsn) for q in s.quarantined] == list(quarantined)
    m = m.crash()
    with open_checked(m, checks(), **kwargs) as s:
        assert [(quarantined_check(q).identity, q.lsn) for q in s.quarantined] == list(quarantined)
    assert len(_facts(m)) == before
    found = files_of(m)
    m = m.crash()
    with open_checked(m, checks(), **kwargs) as s:
        assert [(quarantined_check(q).identity, q.lsn) for q in s.quarantined] == list(quarantined)
    assert files_of(m) == found


def _flapping(s: TimeSeriesStore, name: str, t0: int, n: int) -> int:
    for t in range(t0, t0 + n):
        s.append_batch([(host(name), t, 99.0 if t % 2 else 10.0)])
    return t0 + n


# A case of entries never compared: the log, the checks a start gets, the
# (identity, LSN) of the quarantines in force, and the store's options.
type _Case = tuple[
    MemoryMedium,
    Callable[[], Sequence[Projection]],
    Sequence[tuple[str, int | None]],
    dict[str, Any],
]


def _before_the_hot_tail() -> _Case:
    # hot records in the oldest segments, is removed by a config, rolls past
    # them, and comes back: a new life, given no old sample. Its old entries,
    # compacted, are before it.
    size = 600
    m = MemoryMedium()
    with open_checked(m, [hot()], segment_size=size) as s:
        t = _flapping(s, "a", 1, 12)
    m = m.crash()
    with open_checked(m, [], segment_size=size) as s:
        t = _flapping(s, "b", t, 40)
        assert compact_inline(s) is not None
        while compact_inline(s) is not None:
            pass
    m = m.crash()
    with open_checked(m, [hot()]) as s:  # segments of 1 MiB from here: no roll
        # One batch, no roll: the newest snapshot, taken while hot was out,
        # holds no section of it, and a full read meets the entries of its
        # first life apart from those of the second.
        segments = len(log_of(s).segments())
        _flapping(s, "a", t, 1)
        assert len(log_of(s).segments()) == segments
    return m, lambda: [hot()], (), {}


def _held_until_its_snapshot() -> _Case:
    # Rolls every few batches: hot has a section in the newest snapshot and
    # sits out until it, over entries of its own in the newest closed segment.
    m = MemoryMedium()
    with open_checked(m, [hot()], segment_size=500) as s:
        _flapping(s, "a", 1, 30)
        assert len(log_of(s).segments()) >= 3
    return m, lambda: [hot()], (), {"segment_size": 500}


def _a_new_version_warming_up() -> _Case:
    # v1 records; v2 (another threshold, another identity) comes after
    # those samples, where the record holds only v1's entries.
    def v2() -> Check:
        return Check("hot", CPU, 20.0, independent_by=["host"])

    m = MemoryMedium()
    with open_checked(m, [hot()]) as s:
        s.append_batch([(host("a"), 1, 30.0), (host("a"), 2, 99.0), (host("a"), 3, 10.0)])
    m = m.crash()
    with open_checked(m, [v2()]) as s:
        s.append_batch([(host("a"), 4, 30.0)])
    return m, lambda: [v2()], (), {}


def _a_quarantined_check_s_later_entries() -> _Case:
    # nanny's apply raises on a NaN; its tentative decide does not, so its
    # decisions for b after the NaN in the batch are recorded, and inert.
    from tests.explain_store import A, B, NanBuggy

    m = MemoryMedium()
    with open_checked(m, [NanBuggy()], restart_tools.down()) as s:
        s.append_batch([(A, 1, 0.1), (B, 1, 0.95)])
        a2, _ = s.append_batch([(A, 2, float("nan")), (B, 2, 0.1)]).lsns
    assert any(e.cause is not None and e.cause > a2 for e in logged_events(m))
    return m, lambda: [NanBuggy()], [(NanBuggy().identity, a2)], {"receiver": restart_tools.down()}


def _a_removed_identity() -> _Case:
    m = MemoryMedium()
    with open_checked(m, [hot()]) as s:
        _flapping(s, "a", 1, 6)
    m = m.crash()
    with open_checked(m, [Check("cold", CPU, 50.0)]) as s:
        s.append_batch([(host("a"), 10, 99.0)])
    return m, lambda: [Check("cold", CPU, 50.0)], (), {}


@pytest.mark.parametrize(
    "case",
    [
        _before_the_hot_tail,
        _held_until_its_snapshot,
        _a_new_version_warming_up,
        _a_quarantined_check_s_later_entries,
        _a_removed_identity,
    ],
    ids=["before-hot-tail", "held", "warming-up", "quarantined", "removed"],
)
def test_entries_of_a_check_that_did_not_apply_are_not_compared(
    case: Callable[[], _Case],
) -> None:
    m, checks, quarantined, kwargs = case()
    assert any(isinstance(e.event, SeriesPhaseChanged) for e in logged_events(m))
    _restarts_change_nothing(m, checks, quarantined, **kwargs)


# --- the other checks ------------------------------------------------------------------


def sound() -> Check:
    return Check("sound", CPU, 50.0, independent_by=["host"])


def test_a_check_out_and_back_twice_across_a_roll_is_not_held_to_its_first_absence() -> None:
    # hot records PENDING, leaves, returns and records PENDING again, a roll's
    # snapshot takes its section, it records FIRED, leaves again and returns
    # again. Each life is compared with its own records alone: a check of the
    # last life held to the FIRED of the one before, whose samples it was never
    # given, would be quarantined though it is healthy.
    big, tiny = 1 << 20, 64

    def hot3() -> Check:
        return Check("hot", CPU, 50.0, debounce=Samples(3), independent_by=["host"])

    m = MemoryMedium()
    runs = [
        ([hot3()], big, [[(host("a"), 1, 99.0)], [(host("a"), 2, 99.0)]]),
        ([hot3()], tiny, [[(host("z"), 3, 10.0)]]),  # a roll
        ([], big, []),  # hot leaves
        ([hot3()], big, [[(host("a"), 3, 99.0)], [(host("a"), 4, 99.0)]]),  # and returns
        ([hot3()], tiny, [[(host("z"), 4, 10.0)]]),  # a roll: hot's section PENDING 2
        ([hot3()], big, [[(host("a"), 5, 99.0)]]),  # FIRED, recorded
        ([], big, []),  # hot leaves again
        ([hot3()], big, []),  # and returns again
        ([hot3()], big, []),  # one more start
    ]
    for checks, size, batches in runs:
        with open_checked(m, checks, segment_size=size) as s:
            for batch in batches:
                s.append_batch(batch)
            assert s.quarantined == ()
        m = m.crash()
    logged = logged_events(m)
    lives = [e for e in logged if isinstance(e.event, CheckDefined | CheckRemoved)]
    assert [type(e.event) for e in lives] == [
        CheckDefined,
        CheckRemoved,
        CheckDefined,
        CheckRemoved,
        CheckDefined,
    ]
    fired = [
        e
        for e in logged
        if isinstance(e.event, SeriesPhaseChanged) and e.event.to_phase is SeriesPhase.FIRING
    ]
    assert len(fired) == 1
    assert lives[2].lsn < fired[0].lsn < lives[3].lsn
    assert len([n for n in m.names() if n.endswith(".seg")]) >= 3
    assert _facts(m) == []


def test_the_other_checks_keep_deciding() -> None:
    m = MemoryMedium()
    with open_checked(m, [hot(), sound()]) as s:
        for t, v in [(1, 10.0), (2, 77.0), (3, 10.0)]:
            s.append_batch([(host("a"), t, v)])
    a2 = _samples(m)[("a", 2)]
    m = m.crash()
    with open_checked(m, [double(Numb77), sound()]) as s:
        assert [(quarantined_check(q).name, q.lsn) for q in s.quarantined] == [("hot", a2)]
        s.append_batch([(host("a"), 4, 99.0)])
        s.append_batch([(host("a"), 5, 10.0)])
    a4, a5 = _samples(m)[("a", 4)], _samples(m)[("a", 5)]
    later = [(e.cause, e.event) for e in logged_events(m) if e.cause is not None and e.cause >= a4]
    group = Labels((("host", "a"),))
    assert later == [
        (a4, SeriesPhaseChanged("sound", sound().version, SeriesId(1), OK, FIRING, Window(4, 1))),
        (a4, AlertChanged("sound", sound().version, group, SeriesId(1), ALERT_OK, ALERT_FIRING)),
        (a5, SeriesPhaseChanged("sound", sound().version, SeriesId(1), FIRING, OK, Window(5, 1))),
        (a5, AlertChanged("sound", sound().version, group, SeriesId(1), ALERT_FIRING, ALERT_OK)),
    ]
    _restarts_change_nothing(
        m, lambda: [double(Numb77), sound()], quarantined=[(hot().identity, a2)]
    )


# --- a mismatch found late: after a drop, after the next sample ---------------------
#
# "Recomputed but not recorded" at a sample shows only once the sample's
# decisions have ended. They end at the first entry that is not one of them,
# before anything else is applied: a drop of that very series (its labels
# then still known, for the quarantine's cause) or another sample (the check
# then out before it applies it).


@pytest.mark.parametrize("then", ["sample", "end"])
def test_a_mismatch_at_a_dropped_series_last_sample_quarantines_at_it(then: str) -> None:
    # Written with hot: a at 33 decides nothing; an operator drops a; then
    # b's sample, or nothing. Replayed with Eager33, a at 33 fires: recomputed,
    # not recorded. Not with a TTL drop: that comes at a roll, whose snapshot
    # holds the check's section, so the check sits out a's sample on replay.
    m = MemoryMedium()
    with open_checked(m, [hot()]) as s:
        [a] = s.append_batch([(host("a"), 1_000, 33.0)]).lsns
        assert a is not None
        s.drop_series({"host": "a"}, "gone")
        if then == "sample":
            s.append_batch([(host("b"), 1_200, 10.0)])
    [dropped] = [e for e in logged_events(m) if isinstance(e.event, SeriesDropped)]
    assert dropped.lsn > a
    assert dropped.event.series_ids == (SeriesId(1),)
    assert not [e for e in logged_events(m) if a < e.lsn < dropped.lsn and e.cause is None]
    end = logged_events(m)[-1].lsn
    error = ErrorValue("DecisionMismatch", _message(None, _phase(1, OK, FIRING, 1_000, 1)))
    cause = QuarantineCause(Labels.of(host("a")), 1_000, 33.0, a)
    m = m.crash()
    replayed = double(Eager33)
    with open_checked(m, [replayed]) as s:
        assert [(q.lsn, q.error, q.cause) for q in s.quarantined] == [(a, error, cause)]
    [fact] = _facts(m)
    assert fact.lsn > end
    assert (fact.event.failed_lsn, fact.event.error, fact.event.cause) == (a, error, cause)


def test_a_check_quarantined_at_a_sample_has_not_applied_the_next() -> None:
    # Written with hot: a at 33 decides nothing, b at 99 fires. Replayed with
    # Eager33, a's mismatch shows as b opens; quarantined at a, the check's
    # state is the one after a, without b: as a fresh double fed the log up
    # to a and no further holds it.
    m = MemoryMedium()
    with open_checked(m, [hot()], restart_tools.down()) as s:
        a, b = s.append_batch([(host("a"), 1, 33.0), (host("b"), 1, 99.0)]).lsns
        assert a is not None
        assert b is not None
    fresh = double(Eager33)
    for entry in logged_events(m):
        if entry.lsn <= a and entry.cause is None:
            fresh.apply(entry)
    replayed = double(Eager33)
    with open_checked(m.crash(), [replayed], restart_tools.down()) as s:
        assert [q.lsn for q in s.quarantined] == [a]
    assert replayed.snapshot() == fresh.snapshot()
    assert b > a


class _ForgetsOn77(WrappedScratchpad):
    @override
    def decide(self, series_id: SeriesId, sample: Sample) -> list[Decision]:
        made = super().decide(series_id, sample)
        return [] if sample.value == 77.0 else made


class Forgets77(Check):
    """Its tentative side forgets what it decides at 77.0, keeping its overlay."""

    @override
    def scratchpad(self) -> CheckScratchpad:
        return _ForgetsOn77(super().scratchpad())


def test_a_mismatch_s_later_samples_stay_out_of_the_audit() -> None:
    # a1 at 77: nothing recorded, apply fires: a mismatch at a1. a2 at 10: its
    # RESOLVED recorded from the overlay. Quarantined at a1, the check's a2
    # decisions are inert: the audit never says the frozen alert resolved,
    # live or after a restart.
    m = MemoryMedium()
    with open_checked(m, [Forgets77("hot", CPU, 50.0)]) as s:
        a1, a2 = s.append_batch([(host("a"), 1, 77.0), (host("a"), 2, 10.0)]).lsns
        assert [(q.lsn, q.error.type) for q in s.quarantined] == [(a1, "DecisionMismatch")]
        audit = [e for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry)]
    assert audit == []
    assert [type(e.event) for e in logged_events(m) if e.cause == a2] == [
        SeriesPhaseChanged,
        AlertChanged,
    ]  # recorded, and inert
    with open_checked(m.crash(), [Forgets77("hot", CPU, 50.0)]) as s:
        assert [e for e in s.audit() if isinstance(e, PhaseEntry | TransitionEntry)] == []


# --- every fixture log of the suite, replayed --------------------------------------------


@pytest.mark.parametrize("seed", range(4))
def test_a_clean_log_quarantines_nothing_random_batches(seed: int) -> None:
    from tests.test_decisions_recorded import fresh_checks, seeded_batches

    m = MemoryMedium()
    with open_checked(m, fresh_checks(), restart_tools.down(), segment_size=2_000) as s:
        for batch in seeded_batches(seed, 12):
            s.append_batch(batch)
        while compact_inline(s) is not None:
            pass
    _restarts_change_nothing(m, fresh_checks, receiver=restart_tools.down(), segment_size=2_000)


def test_a_clean_log_quarantines_nothing(tmp_path: Path) -> None:
    # The suite's fixture logs on disk: the status board's (every state the
    # explorer answers for, nanny's quarantine among them) and the two
    # evidence examples'; and verify's history in memory (rolls, a TTL
    # deletion, two compactions), at each of its marks.
    from tests import evidence_examples
    from tests.board_store import board_config, board_store
    from tests.explain_store import WALL, Receipts
    from tests.explain_store import hot as temp_hot
    from tests.stores import disk_events, open_disk_store
    from tests.test_local_recovery import Clock as VerifyClock
    from tests.test_verify import built_log, memory_store

    def facts(directory: Path) -> list[Any]:
        read = tmp_path / f"{directory.name}-read"
        shutil.rmtree(read, ignore_errors=True)
        shutil.copytree(directory, read)
        # By LSN: a cause's NaN value is not equal to itself.
        return [e.lsn for e in disk_events(read) if isinstance(e.event, CheckQuarantined)]

    def no_new_quarantine(
        directory: Path,
        checks: Callable[[], Sequence[Projection]],
        receiver: Receiver | None = None,
        quarantined: Sequence[tuple[str, str]] = (),
    ) -> None:
        before = facts(directory)
        for _ in range(2):
            with open_disk_store(directory, checks(), receiver, lambda: WALL) as s:
                held = []
                for q in s.quarantined:
                    assert isinstance(q.projection, Check), q.projection
                    held.append((q.projection.identity, q.error.type))
                assert held == list(quarantined)
        assert facts(directory) == before

    board = tmp_path / "board"
    board_store(board)
    nanny = [(c.identity, "ZeroDivisionError") for c in board_config().checks if c.name == "nanny"]
    no_new_quarantine(board, lambda: list(board_config().checks), quarantined=nanny)
    for name, threshold in [("resolved", 0.9), ("version_changed", 0.8)]:
        data = tmp_path / name
        evidence_examples.example(data, threshold)
        no_new_quarantine(data, lambda: [temp_hot(threshold)], Receipts())  # noqa: B023 (called at once)
    history = built_log()
    for mark in ("before_ttl", "before_compaction", "quiet", "busy"):
        store = memory_store(copied(getattr(history, mark)), VerifyClock())
        try:
            assert store.quarantined == ()
        finally:
            store.close()


# `mismatched` runs at every dispatched entry and every batch's end, and
# almost always finds nothing: then it must ask no check for its identity,
# which costs a hash of its definition (tests/test_routing.py says why per
# sample work must not grow with the checks configured).


@pytest.mark.parametrize("found", [[], [None]], ids=["none", "equal"])
def test_nothing_found_asks_no_check_for_its_identity(found: list[None]) -> None:
    checks = [IdentityCounting(f"check{i}", CPU) for i in range(3)]
    before = [c.counts() for c in checks]
    quarantined = []
    mismatched(found, checks, lambda *args: quarantined.append(args))
    assert [c.counts() for c in checks] == before
    assert quarantined == []


def test_a_mismatch_quarantines_the_check_it_names_once() -> None:
    checks = [Check(name, CPU, 50.0) for name in ("a", "b", "c")]
    b = checks[1]
    sample = Recorded(7, SampleAppended(SeriesId(1), Sample(0, 90.0)))
    fired = SeriesPhaseChanged("b", b.version, SeriesId(1), OK, FIRING, Window(0, 1))
    alert = AlertChanged("b", b.version, Labels(()), SeriesId(1), ALERT_OK, ALERT_FIRING)
    found = [
        None,
        Mismatch(b.identity, sample, None, fired),
        Mismatch(b.identity, sample, None, alert),
    ]
    quarantined = []
    mismatched(found, checks, lambda *args: quarantined.append(args))
    [(check, at, error)] = quarantined  # its first difference only
    assert check is b
    assert at == sample
    assert isinstance(error, DecisionMismatch)
    assert str(error) == f"recorded nothing / recomputed {fired}"


# --- refusals of the deciding helpers ----------------------------------------------


def test_an_undo_without_a_decide_is_refused_and_changes_nothing() -> None:
    # `undo` takes back the last unit `decide` made; with none, there is
    # nothing it could take back, and it says so instead of undoing nothing.
    deciding = Deciding({}, {})
    with pytest.raises(RuntimeError, match="undo follows a decide"):
        deciding.undo()
    with pytest.raises(RuntimeError, match="undo follows a decide"):
        deciding.undo()  # still none: the refusal opened nothing


def test_the_fact_of_a_decision_of_no_open_sample_is_refused() -> None:
    ledger = DecisionLedger()
    decision = _phase(1, OK, PENDING, 10, 1)
    with pytest.raises(ValueError, match="another sample than the open one"):
        ledger.fact(decision, Labels.of(CPU), cause=10)
    assert ledger.close() == []


def test_the_fact_of_another_samples_decision_is_refused_and_changes_nothing() -> None:
    # The audit names a decision's cause by the open sample: a decision of
    # another sample would be audited at the wrong sample.
    ledger = DecisionLedger()
    sample = Recorded(10, SampleAppended(SeriesId(1), Sample(10, 1.0)))
    expected = _phase(1, OK, PENDING, 10, 1)
    identity = f"{expected.check}@{expected.version}"
    ledger.applied(sample.lsn, sample.event, {identity: [expected]})
    with pytest.raises(ValueError, match="another sample than the open one"):
        ledger.fact(expected, Labels.of(CPU), cause=20)
    # The open sample still expects its decision, unmatched.
    assert ledger.close() == [Mismatch(identity, sample, None, expected)]


def test_a_closed_sample_expects_nothing_more() -> None:
    # `close` gives what the open sample left unmatched once: a second close
    # (the store closes at a batch's end what an entry may have ended
    # already) gives nothing, and a decision of the sample recorded after it
    # is compared with nothing, as one of an identity that did not apply it.
    ledger = DecisionLedger()
    sample = Recorded(10, SampleAppended(SeriesId(1), Sample(10, 1.0)))
    expected = _phase(1, OK, PENDING, 10, 1)
    identity = f"{expected.check}@{expected.version}"
    ledger.applied(sample.lsn, sample.event, {identity: [expected]})
    assert ledger.close() == [Mismatch(identity, sample, None, expected)]
    assert ledger.close() == []
    other = _phase(1, OK, FIRING, 10, 1)
    assert ledger.recorded(other) is None


def test_the_ledger_keeps_its_own_lists_of_what_was_decided() -> None:
    # `applied` copies each identity's list: matching a recorded decision
    # takes it out of the ledger's copy, never out of the caller's list,
    # which the caller may still hold (to audit it, say).
    ledger = DecisionLedger()
    sample = SampleAppended(SeriesId(1), Sample(10, 1.0))
    expected = _phase(1, OK, PENDING, 10, 1)
    mine: list[Decision] = [expected]
    ledger.applied(10, sample, {f"{expected.check}@{expected.version}": mine})
    assert ledger.recorded(expected) is None
    assert mine == [expected]
    assert ledger.close() == []  # the ledger's copy was matched all the same


def test_a_recorded_decision_without_its_sample_is_refused_as_inert_or_not() -> None:
    # Whether a decision is inert depends on its sample's place against a
    # quarantine: without a cause there is no place to compare.
    with pytest.raises(ValueError, match="a recorded decision without its sample"):
        inert(_phase(1, OK, PENDING, 10, 1), [], cause=None)


def test_the_fact_of_the_open_samples_decision_is_at_its_lsn_with_it() -> None:
    ledger = DecisionLedger()
    sample = SampleAppended(SeriesId(1), Sample(12, 99.0))
    expected = _phase(1, OK, PENDING, 12, 1)
    labels = Labels.of(host("a"))
    ledger.applied(10, sample, {f"{expected.check}@{expected.version}": [expected]})
    assert ledger.recorded(expected) is None
    assert ledger.fact(expected, labels, cause=10) == Audited(
        10, expected, sample=DecidingSample(labels, 99.0), timestamp=12
    )


def test_fact_and_inert_take_the_cause_by_keyword_only() -> None:
    # A call site holds two integers, an entry's LSN and its cause, which the
    # type checker cannot tell apart: the keyword makes the one passed visible.
    ledger = DecisionLedger()
    sample = SampleAppended(SeriesId(1), Sample(10, 1.0))
    expected = _phase(1, OK, PENDING, 10, 1)
    ledger.applied(10, sample, {f"{expected.check}@{expected.version}": [expected]})
    fact: Callable[..., object] = ledger.fact
    with pytest.raises(TypeError):
        fact(expected, Labels.of(CPU), 10)
    inert_by_position: Callable[..., object] = inert
    with pytest.raises(TypeError):
        inert_by_position(expected, [], 10)


@dataclass(frozen=True)
class _Stopped:
    """A projection out of dispatch from `lsn` on, as the store's quarantine."""

    projection: Projection
    lsn: int
    error: ErrorValue


def test_a_decision_is_inert_by_its_samples_place_against_its_checks_quarantine() -> None:
    decision = _phase(1, OK, PENDING, 10, 1)
    raised = ErrorValue("ZeroDivisionError", "only when applying")
    own = ErrorValue(DecisionMismatch.__name__, "recorded nothing / recomputed something")
    out_at_10 = [_Stopped(hot(), 10, raised)]
    assert not inert(decision, out_at_10, cause=9)  # quarantined after its sample
    assert inert(decision, out_at_10, cause=10)  # its check broke at that very sample
    assert inert(decision, out_at_10, cause=11)  # quarantined before its sample
    # At the sample of the check's own mismatch: what ran live, not inert.
    assert not inert(decision, [_Stopped(hot(), 10, own)], cause=10)
    assert inert(decision, [_Stopped(hot(), 10, own)], cause=11)
    # Another check's quarantine is not this one's.
    assert not inert(decision, [_Stopped(Check("other", CPU, 50.0), 5, raised)], cause=11)


def test_a_drops_closings_are_audited_at_its_lsn_with_the_drop() -> None:
    check, other = hot(), Check("other", CPU, 50.0)
    labels = Labels.of(host("a"))
    drop = SeriesDropped((SeriesId(1),), DropReason.OPERATOR, "gone", 5_000)
    for c in (check, other):
        c.apply(Recorded(1, SeriesDefined(SeriesId(1), labels)))
        c.apply(Recorded(2, SampleAppended(SeriesId(1), Sample(2, 99.0))))  # FIRING
        c.decided()  # the sample's own decisions, not the drop's
        c.apply(Recorded(9, drop))
    assert closings(9, drop, [check, other], {SeriesId(1): labels}) == [
        Audited(
            9,
            SeriesPhaseChanged(
                c.name, c.version, SeriesId(1), FIRING, OK, None, Cause.SERIES_DROPPED
            ),
            (labels,),
            drop=drop,
        )
        for c in (check, other)
    ]
    assert [c.decided() for c in (check, other)] == [[], []]  # drained
