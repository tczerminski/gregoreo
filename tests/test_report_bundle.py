"""A bundle taken by a store that runs: `TimeSeriesStore.report_bundle` (docs/adr/0087,
docs/adr/0088, docs/adr/0089).

A bundle passes as a whole or changes nothing. One that passes is one record, synced before
anything comes of it: then the checks it ends stop, those it defines begin, at the LSN of their
own facts, and what was decided is owed and audited. It decides nothing but the closing of each
version that ends. A check it defines judges the samples written after it, and no other.

Every value was worked out by hand. The first fact of a record lies 29 bytes into it; a first
definition of d bytes takes d + 4 of them, one that replaces another d + 12, the removal of a
check whose name has n bytes n + 30. So after `HOT_65` (149 bytes) in the place of another the
next fact lies 161 further, after the removal of `up` 32.
"""

import itertools
import re
import shutil
from collections.abc import Callable, Iterator, Mapping
from functools import partial
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    DeliveryRestored,
    DomainEvent,
    Recorded,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    CheckDefinedEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.bundle import Bundle, BundleRefusal
from gregoreo.facts.domain.checks import Alert, Cause
from gregoreo.facts.domain.checks.base import AlertTransition
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.domain import defined_checks
from gregoreo.verify import verify_log
from tests.bundling import (
    accepted,
    at_most_pairs,
    bundle_of,
    change,
    changes,
    end_of,
    in_force,
    on_disk,
    records_of,
)
from tests.check_facts import (
    HOT_60,
    HOT_60_3S,
    HOT_60_3S_IDENTITY,
    HOT_60_10M,
    HOT_60_10M_IDENTITY,
    HOT_60_IDENTITY,
    HOT_60_SEMANTICS_2,
    HOT_65,
    HOT_65_IDENTITY,
    NEW,
    NEW_IDENTITY,
    UP,
    UP_07,
    UP_07_IDENTITY,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept
from tests.drawn_definitions import up_of_size
from tests.reported_kinds import OF_ONE_IDENTITY, define, refused, remove
from tests.shard_starts import TEMP_A, TEMP_B, Fed, Lives, Shard
from tests.stores import audit_writes, compact_inline, copied, events_from, log_of, open_test_store
from tests.test_a_start_in_bundles import Trace
from tests.test_checks_from_the_log import CountsReads, NoNinety, RaisesAtASeries

FIRST = 29
HOT = ("hot", HOT_60_IDENTITY.removeprefix("hot@"))
UP_A = {"__name__": "up", "host": "a"}
OTHER = {"__name__": "other"}
OK, PENDING, FIRING = SeriesPhase.OK, SeriesPhase.PENDING, SeriesPhase.FIRING


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    data = tmp_path / "shard"
    data.mkdir()
    with Shard(data) as shard:
        shard.start()
        yield shard


def _above(name: str, threshold: str = "0.5", matcher: str = '"__name__":"up"') -> bytes:
    """A check with no debounce, its definition written out."""
    return (
        f'{{"debounce":null,"matcher":{{{matcher}}},"max_gap":null,"name":"{name}",'
        f'"resolve_debounce":null,"semantics":1,"threshold":{threshold},"type":"threshold"}}'
    ).encode()


def _phase(
    identity: str, before: SeriesPhase, after: SeriesPhase, window: tuple[int, int]
) -> SeriesPhaseChanged:
    name, _, version = identity.partition("@")
    return SeriesPhaseChanged(name, version, SeriesId(1), before, after, Window(*window))


def _opened(identity: str) -> AlertChanged:
    name, _, version = identity.partition("@")
    ok, firing = Alert.State.OK, Alert.State.FIRING
    return AlertChanged(name, version, Labels(()), SeriesId(1), ok, firing)


def _state(shard: Shard) -> dict[str, Any]:
    """All that the store answers of itself."""
    store = shard.store
    return {
        "owed": store.owed,
        "problems": store.problems(),
        # Without the check itself: another store has another object.
        "quarantined": [(q.identity, q.lsn, q.error, q.cause) for q in store.quarantined],
        "status": store.status_view(),
        "defined": store.defined(),
        "snapshot": shard.snapshot(),
        "audit": list(store.audit()),
    }


def _restarted_is_the_same(shard: Shard, **kinds: Any) -> None:
    """A start told of no check, of what the files hold now: it writes nothing, answers as the
    store that goes on, and owes what its audit says."""
    data = shard.data.parent / "restarted"
    shutil.copytree(shard.data, data)
    try:
        before = on_disk(data)
        with Shard(data) as again:
            again.now = shard.now
            again.start(None, Lives(**kinds))
            assert _state(again) == _state(shard)
        assert on_disk(data) == before
        of_the_audit = Owed[AuditedNotification]()
        for entry in shard.store.audit():
            audited(of_the_audit, entry, lambda told: told)
        assert [name for name, _ in of_the_audit] == [
            NotificationName.of(one) for one in shard.store.owed
        ]
    finally:
        shutil.rmtree(data)


def _deliver(shard: Shard) -> None:
    names = [NotificationName.of(one) for one in shard.store.owed]
    assert shard.store.report_delivered([ReportedDelivery(n, shard.now, ()) for n in names]) == []
    assert shard.store.owed == ()


def _refusals(answer: tuple[int, ...] | tuple[BundleRefusal, ...]) -> list[tuple[int, int, int]]:
    """Place, code and LSN of each."""
    refusals = tuple(one for one in answer if isinstance(one, BundleRefusal))
    assert len(refusals) == len(answer), f"accepted: {answer}"
    return refused(refusals)


# --- a definition and the samples around it ---------------------------------------------------


def test_a_definition_opens_no_alert_until_a_sample_follows(shard: Shard) -> None:
    shard.sample(1_000, 0.9, UP_A)
    record, written = end_of(shard.store), len(list(events_from(log_of(shard.store))))
    answer = shard.store.report_bundle(bundle_of(shard.store, define(UP)))
    defined = record + FIRST
    assert answer == (defined,)
    fact = Recorded(defined, CheckDefined.of(UP, 7))
    assert list(events_from(log_of(shard.store)))[written:] == [fact]
    # One record, and the log ends with it: 29 bytes and the definition's 145 and 4.
    assert [(lsn, at) for lsn, at, _ in records_of(shard.data)] == [(record, 7)]
    assert end_of(shard.store) == defined + 149
    assert shard.store.defined() == (fact,)
    assert shard.owed() == []
    assert list(shard.store.audit()) == [CheckDefinedEntry(defined, fact.event)]
    _restarted_is_the_same(shard)

    sample = shard.sample(2_000, 0.9, UP_A)
    assert shard.owed() == [(UP_IDENTITY, "firing", sample, 2_000, 0.9, "a")]
    [told] = shard.store.owed
    assert isinstance(told, AlertTransition)
    assert told.cause is Cause.SAMPLE
    assert shard.decided(sample) == [
        _phase(UP_IDENTITY, OK, FIRING, (2_000, 1)),
        _opened(UP_IDENTITY),
    ]
    _restarted_is_the_same(shard)


def test_a_count_of_samples_starts_at_the_bundle(shard: Shard) -> None:
    for at in range(1_000, 11_000, 1_000):
        shard.sample(at, 62.0)
    change(shard.store, {"hot": HOT_60_3S})
    first, second, third = (shard.sample(at, 61.0) for at in (11_000, 12_000, 13_000))
    assert shard.decided(first) == [_phase(HOT_60_3S_IDENTITY, OK, PENDING, (11_000, 1))]
    assert shard.decided(second) == []
    assert shard.decided(third) == [
        _phase(HOT_60_3S_IDENTITY, PENDING, FIRING, (11_000, 3)),
        _opened(HOT_60_3S_IDENTITY),
    ]
    assert shard.owed() == [(HOT_60_3S_IDENTITY, "firing", third, 13_000, 61.0, "a")]
    _restarted_is_the_same(shard)


def test_a_duration_starts_at_the_first_sample_after_the_bundle(shard: Shard) -> None:
    shard.sample(0, 62.0)
    shard.sample(3_600_000, 62.0)  # an hour over the threshold
    change(shard.store, {"hot": HOT_60_10M})
    first = shard.sample(3_600_001, 62.0)
    second = shard.sample(4_200_000, 62.0)  # 599,999 ms after it
    third = shard.sample(4_200_001, 62.0)
    assert shard.decided(first) == [_phase(HOT_60_10M_IDENTITY, OK, PENDING, (3_600_001, 1))]
    assert shard.decided(second) == []
    assert shard.decided(third) == [
        _phase(HOT_60_10M_IDENTITY, PENDING, FIRING, (3_600_001, 3)),
        _opened(HOT_60_10M_IDENTITY),
    ]
    assert shard.owed() == [(HOT_60_10M_IDENTITY, "firing", third, 4_200_001, 62.0, "a")]
    _restarted_is_the_same(shard)


def test_a_bundle_leaves_a_check_it_does_not_name_in_the_middle_of_its_count(shard: Shard) -> None:
    change(shard.store, {"hot": HOT_60_3S})
    shard.sample(1_000, 61.0)
    shard.sample(2_000, 61.0)
    change(shard.store, {"new": NEW})
    third = shard.sample(3_000, 61.0)
    assert shard.owed() == [
        (HOT_60_3S_IDENTITY, "firing", third, 3_000, 61.0, "a"),
        (NEW_IDENTITY, "firing", third, 3_000, 61.0, "a"),
    ]
    assert shard.decided(third)[0] == _phase(HOT_60_3S_IDENTITY, PENDING, FIRING, (1_000, 3))
    _restarted_is_the_same(shard)


def test_a_check_is_fed_what_is_written_during_its_life_alone(shard: Shard) -> None:
    """Through definition, redefinition, removal and the first bytes again, live and at a
    replay. A series that comes during a life is followed from there on."""
    live = Lives()
    shard.start(None, live)
    shard.sample(1_000, 62.0)
    change(shard.store, {"hot": HOT_60})
    first = [shard.sample(2_000, 62.0), shard.sample(2_000, 50.0, TEMP_B)]
    shard.sample(2_000, 99.0, OTHER)
    change(shard.store, {"hot": HOT_65})
    second = [shard.sample(3_000, 62.0)]
    change(shard.store, {"hot": None})
    shard.sample(4_000, 62.0)
    change(shard.store, {"hot": HOT_60})
    third = [shard.sample(5_000, 62.0)]
    expected = [(HOT_60_IDENTITY, first), (HOT_65_IDENTITY, second), (HOT_60_IDENTITY, third)]
    assert live.samples() == expected
    assert [life.told for life in live.made] == [[1, 2]] * 3
    again = Lives()
    shard.start(None, again)
    assert again.samples() == expected


def test_the_same_bytes_after_a_removal_begin_anew(shard: Shard) -> None:
    change(shard.store, {"hot": HOT_60_3S})
    shard.sample(1_000, 61.0)
    shard.sample(2_000, 61.0)
    [removed] = change(shard.store, {"hot": None})
    [defined] = change(shard.store, {"hot": HOT_60_3S})
    [entry] = shard.store.defined()
    assert (entry.lsn, entry.context) == (defined, ())
    closing = (HOT_60_3S_IDENTITY, "closing", removed)
    for at in (3_000, 4_000):  # with the two of the first life they would be four
        shard.sample(at, 61.0)
        assert shard.owed() == [closing]
    third = shard.sample(5_000, 61.0)
    assert shard.decided(third)[0] == _phase(HOT_60_3S_IDENTITY, PENDING, FIRING, (3_000, 3))
    assert shard.owed() == [closing, (HOT_60_3S_IDENTITY, "firing", third, 5_000, 61.0, "a")]
    _restarted_is_the_same(shard)


def test_a_series_dropped_before_the_bundle_is_not_followed(shard: Shard) -> None:
    lives = Lives()
    shard.start(None, lives)
    shard.sample(1_000, 62.0)
    shard.sample(1_000, 62.0, TEMP_B)
    assert len(shard.store.drop_series(TEMP_A, "gone")) == 1
    change(shard.store, {"hot": HOT_60})
    assert lives.made[0].told == [2]
    at = shard.sample(2_000, 62.0)  # back, under another id
    assert lives.made[0].told == [2, 3]
    assert shard.owed() == [(HOT_60_IDENTITY, "firing", at, 2_000, 62.0, "a")]
    # And one dropped after it takes its alert along.
    shard.store.drop_series(TEMP_A, "gone again")
    assert [one[1] for one in shard.owed()] == ["firing", "ok"]
    _restarted_is_the_same(shard)


# --- what a version leaves as it ends ---------------------------------------------------------


@pytest.mark.parametrize("next_value", [66.0, 64.0], ids=["over the new one", "under the new one"])
def test_a_redefinition_closes_the_old_alert_and_opens_nothing(
    shard: Shard, next_value: float
) -> None:
    [first] = change(shard.store, {"hot": HOT_60})
    fired = shard.sample(1_000, 66.0)
    assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, 1_000, 66.0, "a")]
    [redefined] = change(shard.store, {"hot": HOT_65})
    # The closing takes the place of what the old version owed.
    closing = (HOT_60_IDENTITY, "closing", redefined)
    assert shard.owed() == [closing]
    assert shard.audited(redefined) == [
        CheckDefinedEntry(redefined, CheckDefined.of(HOT_65, 7), (first,)),
        CheckRemovedEntry(redefined, *HOT, 7),
    ]
    # No alert of it is open, and nothing of it is kept.
    assert shard.snapshot().open_alerts == OpenAlertsState(())
    _restarted_is_the_same(shard)
    at = shard.sample(2_000, next_value)
    opened = (HOT_65_IDENTITY, "firing", at, 2_000, 66.0, "a")
    assert shard.owed() == ([closing, opened] if next_value > 65 else [closing])
    _restarted_is_the_same(shard)


def test_a_removal_closes_and_the_check_decides_no_more(shard: Shard) -> None:
    lives = Lives()
    shard.start(None, lives)
    [defined] = change(shard.store, {"hot": HOT_60})
    fired = shard.sample(1_000, 66.0)
    [removed] = change(shard.store, {"hot": None})
    assert shard.facts(CheckRemoved) == [
        Recorded(removed, CheckRemoved(*HOT, 7), context=(defined,))
    ]
    assert shard.audited(removed) == [CheckRemovedEntry(removed, *HOT, 7)]
    assert shard.store.defined() == ()
    assert shard.snapshot().open_alerts == OpenAlertsState(())
    after = shard.sample(2_000, 66.0)
    assert shard.decided(after) == []
    assert shard.owed() == [(HOT_60_IDENTITY, "closing", removed)]
    assert lives.samples() == [(HOT_60_IDENTITY, [fired])]
    _restarted_is_the_same(shard)


@pytest.mark.parametrize("wanted", [HOT_65, None], ids=["redefined", "removed"])
@pytest.mark.parametrize("told", [False, True], ids=["owed", "delivered"])
def test_a_quarantined_check_with_its_alert_open_is_closed_and_a_problem_no_more(
    shard: Shard, wanted: bytes | None, *, told: bool
) -> None:
    shard.start(None, Lives(hot=[NoNinety]))
    change(shard.store, {"hot": HOT_60})
    shard.sample(1_000, 62.0)
    if told:
        _deliver(shard)
    raised = shard.sample(2_000, 90.0)
    assert [out.lsn for out in shard.store.quarantined] == [raised]
    assert [problem.subject for problem in shard.store.problems()] == [HOT_60_IDENTITY]

    [end] = change(shard.store, {"hot": wanted})
    closing = (HOT_60_IDENTITY, "closing", end)
    assert (shard.store.quarantined, shard.store.problems()) == ((), ())
    assert shard.owed() == [closing]
    _restarted_is_the_same(shard, hot=[NoNinety, Fed])
    at = shard.sample(3_000, 90.0)
    opened = (HOT_65_IDENTITY, "firing", at, 3_000, 90.0, "a")
    assert shard.owed() == ([closing, opened] if wanted else [closing])
    _restarted_is_the_same(shard, hot=[NoNinety, Fed])
    _deliver(shard)
    _restarted_is_the_same(shard, hot=[NoNinety, Fed])


def test_each_version_is_closed_at_its_own_fact_in_the_order_of_the_bundle(shard: Shard) -> None:
    """The order is the client's, neither that of the names nor removals first. All of it is one
    write of the audit."""
    held = {"hot": HOT_60, "up": UP, "low": _above("low"), "kept": _above("kept")}
    change(shard.store, held)
    shard.sample(1_000, 66.0)
    were = in_force(shard.store)
    record = end_of(shard.store)
    wanted = {"up": None, "new": NEW, "hot": HOT_65, "low": None, "a": _above("a")}
    lsns = change(shard.store, wanted)
    up, new, hot, low, a = lsns
    # `up` takes 32 bytes, `NEW` 148 + 4, `HOT_65` 149 + 12 and `low` 33.
    assert lsns == tuple(record + FIRST + n for n in (0, 32, 184, 345, 378))
    [_, (at, _, told)] = records_of(shard.data)
    assert at == record
    assert [(fact.lsn, fact.cited) for fact in told] == [
        (up, (were["up"],)),
        (new, ()),
        (hot, (were["hot"],)),
        (low, (were["low"],)),
        (a, ()),
    ]
    low_identity = CheckDefined.of(_above("low"), 7).identity
    assert shard.owed() == [
        (UP_IDENTITY, "closing", up),
        (HOT_60_IDENTITY, "closing", hot),
        (low_identity, "closing", low),
    ]
    [*_, audit] = audit_writes(shard.data).values()
    assert [(type(entry), entry.lsn) for entry in audit] == [
        (CheckRemovedEntry, up),
        (CheckDefinedEntry, new),
        (CheckDefinedEntry, hot),
        (CheckRemovedEntry, hot),
        (CheckRemovedEntry, low),
        (CheckDefinedEntry, a),
    ]
    # `defined` answers by name, with what each replaced.
    assert [(e.event.check, e.lsn, e.context) for e in shard.store.defined()] == [
        ("a", a, ()),
        ("hot", hot, (were["hot"],)),
        ("kept", were["kept"], ()),
        ("new", new, ()),
    ]
    _restarted_is_the_same(shard)


def test_delivery_s_problem_goes_on_until_a_closing_is_delivered(shard: Shard) -> None:
    change(shard.store, {"hot": HOT_60})
    shard.sample(1_000, 66.0)
    [firing] = shard.store.owed
    failure = ReportedFailure(NotificationName.of(firing), 7, ErrorValue("OSError", "down"))
    assert shard.store.report_delivery_failed([failure]) == []
    [problem] = shard.store.problems()
    change(shard.store, {"hot": None})
    assert shard.store.problems() == (problem,)  # though what failed is owed no more
    _restarted_is_the_same(shard)
    _deliver(shard)
    assert shard.store.problems() == ()
    assert len(shard.facts(DeliveryRestored)) == 1
    _restarted_is_the_same(shard)


# --- what a bundle answers --------------------------------------------------------------------


def test_an_answer_names_the_fact_of_each_report_in_the_order_sent(shard: Shard) -> None:
    """What was so before, what is written, and a removal of nothing, one among another."""
    [up] = change(shard.store, {"up": UP})
    record = end_of(shard.store)
    lsns = accepted(shard.store, define(NEW), define(UP, up), remove("gone", up), define(HOT_60))
    assert lsns == (record + FIRST, up, 0, record + FIRST + 152)
    assert [len(told) for _, _, told in records_of(shard.data)] == [1, 2]
    assert end_of(shard.store) == record + FIRST + 152 + 153


def test_a_bundle_of_nothing_new_writes_nothing(shard: Shard) -> None:
    [up] = change(shard.store, {"up": UP})
    shard.sample(1_000, 0.9, UP_A)
    before, state = on_disk(shard.data), _state(shard)
    assert shard.store.report_bundle(bundle_of(shard.store)) == ()
    # Of no reports nothing can have been misread, so not even the log is asked after.
    assert shard.store.report_bundle(Bundle(bytes(16), 1 << 40, ())) == ()
    assert accepted(shard.store, remove("gone", up)) == (0,)
    assert accepted(shard.store, define(UP), remove("gone", up)) == (up, 0)
    assert (on_disk(shard.data), _state(shard)) == (before, state)


def test_a_bundle_may_say_it_read_up_to_the_very_end_of_the_log(shard: Shard) -> None:
    """Its facts lie past that. One byte further is another log than the one it read."""
    shard.sample(1_000, 62.0)
    end = end_of(shard.store)
    beyond = shard.store.report_bundle(bundle_of(shard.store, define(UP), read_up_to=end + 1))
    assert _refusals(beyond) == [(1, 20, 0)]
    assert shard.store.report_bundle(bundle_of(shard.store, define(UP), read_up_to=end)) == (
        end + FIRST,
    )


def test_a_fact_has_one_time_whoever_is_asked_and_however_often() -> None:
    """The clock goes on at each look. A store that looked twice would run on another time than
    its log has."""
    ticks = itertools.count(1_000)
    medium = MemoryMedium()
    with open_test_store(medium, [], None, lambda: next(ticks)) as store:
        change(store, {"up": UP, "new": NEW})
        change(store, {"up": None, "new": None, "hot": HOT_60})
        live, audit = store.defined(), list(store.audit())
        kept = Kept.of(medium)
    assert {fact.lsn: fact for fact in live} == {fact.lsn: fact for fact in kept.in_force.values()}
    assert kept.audited == kept.said
    assert audit == kept.audit
    [first] = {fact.event.at for fact in kept.facts[:2]}
    [second] = {fact.event.at for fact in kept.facts[2:]}
    assert first < second


# --- what it costs ----------------------------------------------------------------------------


class Calls(Trace, CountsReads):
    """The writes and the syncs in their order, and the bytes read of the log."""

    def __init__(self) -> None:
        Trace.__init__(self)
        CountsReads.__init__(self)

    def since(self, act: Callable[[], object]) -> tuple[list[tuple[str, str]], int]:
        """What `act` calls, and how much of the log it reads."""
        self.calls.clear()
        self.read.clear()
        act()
        return list(self.calls), self.read.total()


WRITTEN = [("write", "log"), ("sync", "log"), ("write", "audit"), ("sync", "audit")]


@pytest.fixture
def two_segments(tmp_path: Path) -> Iterator[tuple[Shard, Calls]]:
    """A hot tail of two segments, the active one nearly as large as the closed."""
    data, calls = tmp_path / "full", Calls()
    data.mkdir()
    with Shard(data, segment_size=1 << 15) as shard:
        shard.start(None, ops=calls)
        rows = [
            ({"__name__": "up" if n % 10 else "temp", "host": str(n)}, 99.0) for n in range(100)
        ]

        def _sizes() -> list[int]:
            return [one.end - one.start for one in log_of(shard.store).segments()]

        at = 0
        while len(_sizes()) < 3 or _sizes()[-1] < 28_000:
            at += 1
            shard.store.append_batch([(labels, at, value) for labels, value in rows])
        assert len(_sizes()) == 3
        yield shard, calls


def test_a_bundle_is_one_write_one_sync_and_no_read_of_the_log(
    two_segments: tuple[Shard, Calls],
) -> None:
    shard, calls = two_segments
    ten = {f"c{n}": _above(f"c{n}") for n in range(10)}
    reports = changes(shard.store, ten)
    lsns: list[tuple[int, ...]] = []
    # Ten checks of 90 series; then two that end, one replaced, and one more.
    assert calls.since(lambda: lsns.append(accepted(shard.store, *reports))) == (WRITTEN, 0)
    wanted = {"c1": None, "c2": _above("c2", "0.7"), "new": NEW, "c9": None}
    later = changes(shard.store, wanted)
    # And the same bundle again: nothing at all.
    assert calls.since(lambda: lsns.append(accepted(shard.store, *reports))) == ([], 0)
    assert lsns[0] == lsns[1]
    assert calls.since(lambda: accepted(shard.store, *later)) == (WRITTEN, 0)


def test_a_repeat_costs_no_write_and_no_read_and_builds_no_check(shard: Shard) -> None:
    calls, lives = Calls(), Lives()
    shard.start(None, lives, ops=calls)
    shard.sample(1_000, 0.9, UP_A)
    bundle = bundle_of(shard.store, *(define(_above(f"c{n}")) for n in range(10)))
    first = shard.store.report_bundle(bundle)
    assert len(first) == len(lives.made) == 10
    shard.sample(2_000, 0.9, UP_A)  # each fires, and the repeat undoes none
    before, state, asked = on_disk(shard.data), _state(shard), [c.asked for c in lives.made]
    answers: list[object] = []
    assert calls.since(lambda: answers.append(shard.store.report_bundle(bundle))) == ([], 0)
    assert answers == [first]
    assert (on_disk(shard.data), _state(shard)) == (before, state)
    assert len(lives.made) == 10
    assert [check.asked for check in lives.made] == asked


class Counted(Fed):
    """Notes every fact it is given."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.given: list[Recorded[DomainEvent]] = []

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.given.append(entry)
        super().apply(entry)


def test_a_bundle_costs_the_series_its_checks_take(shard: Shard) -> None:
    """Not the series there are. A walk over them would ask 2,570,000 times."""
    hosts = range(1, 10_001)
    shard.store.append_batch([({"__name__": "cpu", "host": f"h{n}"}, 1_000, 1.0) for n in hosts])
    names = [f"c{n:03}" for n in range(257)]
    lives = Lives(**{name: [Counted] for name in [*names, "all"]})
    shard.start(None, lives)
    of_one = {
        name: _above(name, matcher=f'"__name__":"cpu","host":"h{39 * n + 1}"')
        for n, name in enumerate(names)
    }
    change(shard.store, of_one)
    made = [check for check in lives.made if isinstance(check, Counted)]
    assert [check.name for check in made] == names
    assert [check.told for check in made] == [[39 * n + 1] for n in range(257)]
    assert sum(check.asked + len(check.given) for check in made) <= 514

    [defined] = change(shard.store, {"all": _above("all", matcher='"__name__":"cpu"')})
    last = lives.made[-1]
    assert isinstance(last, Counted)
    assert len(last.given) == 10_000
    assert all(isinstance(entry.event, SeriesDefined) for entry in last.given)
    assert {entry.lsn for entry in last.given} == {defined}
    assert last.told == list(hosts)


# --- a refusal changes nothing ----------------------------------------------------------------

WEAK = _above("weak", "60.0", '"__name__":"temp"')
WEAK_65 = _above("weak", "65.0", '"__name__":"temp"')


class _Refusing:
    """A shard with something in each corner: `hot` fires and nobody was told, `weak` is out,
    `up` is in force and `ended` was. What is refused must leave all of it."""

    def __init__(self, shard: Shard) -> None:
        self.shard, self.lives, self.calls = shard, Lives(weak=[NoNinety]), Calls()
        shard.start(None, self.lives, ops=self.calls)
        change(shard.store, {"hot": HOT_60, "weak": WEAK, "up": UP, "ended": _above("ended")})
        self.read_before_the_end = end_of(shard.store)
        [self.end] = change(shard.store, {"ended": None})
        shard.sample(1_000, 90.0)
        assert [one[1] for one in shard.owed()] == ["closing", "firing"]
        assert len(shard.store.problems()) == 1
        self.held = in_force(shard.store)
        # Two that pass, whatever was read: each names what is in force.
        self.good = [define(HOT_65, self.held["hot"]), remove("up", self.held["up"])]

    def at(self, place: int, bad: Bundle.Report) -> list[Bundle.Report]:
        return [*self.good[: place - 1], bad, *self.good[place - 1 :]]

    def _refused(self, bundle: Bundle, expected: tuple[tuple[int, int, int], ...]) -> None:
        assert _refusals(self.shard.store.report_bundle(bundle)) == list(expected)

    def refuses(self, bundle: Bundle, *expected: tuple[int, int, int]) -> None:
        before, state, built = on_disk(self.shard.data), _state(self.shard), len(self.lives.made)
        fed = [(check.asked, len(check.samples)) for check in self.lives.made]
        for _ in range(2):
            assert self.calls.since(partial(self._refused, bundle, expected)) == ([], 0)
        assert _state(self.shard) == state
        assert on_disk(self.shard.data) == before
        assert len(self.lives.made) == built
        assert [(check.asked, len(check.samples)) for check in self.lives.made] == fed
        # And it stands in the way of nothing: the store goes on, with the two that pass.
        end = end_of(self.shard.store)
        assert accepted(self.shard.store, *self.good) == (end + FIRST, end + FIRST + 161)
        at = self.shard.sample(2_000, 66.0)
        assert self.shard.owed()[-1] == (HOT_65_IDENTITY, "firing", at, 2_000, 66.0, "a")
        _restarted_is_the_same(self.shard, weak=[NoNinety])


@pytest.fixture
def refusing(shard: Shard) -> _Refusing:
    return _Refusing(shard)


PLACES = pytest.mark.parametrize("place", [1, 2, 3])


@PLACES
def test_a_report_that_names_another_than_the_one_in_force_leaves_everything(
    refusing: _Refusing, place: int
) -> None:
    bundle = bundle_of(refusing.shard.store, *refusing.at(place, define(WEAK_65)))
    refusing.refuses(bundle, (place, 15, refusing.held["weak"]))


@PLACES
@pytest.mark.parametrize(
    "bad",
    [
        define(b"{"),
        remove("weak", 0),
        define(HOT_60_SEMANTICS_2.replace(b'"hot"', b'"warm"')),
    ],
    ids=["no definition", "a removal of no fact", "semantics that nobody runs"],
)
def test_a_report_with_no_valid_content_leaves_everything(
    refusing: _Refusing, place: int, bad: Bundle.Report
) -> None:
    refusing.refuses(bundle_of(refusing.shard.store, *refusing.at(place, bad)), (place, 16, 0))


def test_other_bytes_of_the_identity_in_force_leave_everything(refusing: _Refusing) -> None:
    """They could not be told from the ones in force by anybody who reads the audit."""
    held, twin = OF_ONE_IDENTITY
    [up] = change(refusing.shard.store, {"up": held})
    refusing.good[1] = remove("up", up)
    hot = refusing.good[0]
    refusing.refuses(bundle_of(refusing.shard.store, hot, define(twin, up)), (2, 16, 0))


@pytest.mark.parametrize("place", [2, 3])
@pytest.mark.parametrize("again", ["defined", "removed"])
def test_a_second_report_about_one_check_leaves_everything(
    refusing: _Refusing, place: int, again: str
) -> None:
    hot = refusing.held["hot"]
    bad = define(HOT_60_3S, hot) if again == "defined" else remove("hot", hot)
    refusing.refuses(bundle_of(refusing.shard.store, *refusing.at(place, bad)), (place, 17, 0))


@PLACES
def test_more_than_a_shard_may_hold_leaves_everything(
    refusing: _Refusing, monkeypatch: pytest.MonkeyPatch, place: int
) -> None:
    """The room is asked of what the bundle would leave: here there is some for `place` - 1 of
    three more definitions of 150 bytes."""
    three = [_above(name, matcher='"__name__":"other"') for name in ("x1", "x2", "x3")]
    [size] = {len(definition) for definition in three}
    held = sum(len(entry.event.definition) for entry in refusing.shard.store.defined())
    with monkeypatch.context() as patched:
        patched.setattr(defined_checks, "MAX_DEFINITIONS_BYTES", held + (place - 1) * size)
        bundle = bundle_of(refusing.shard.store, *map(define, three))
        refusing.refuses(bundle, (place, 18, 0))


@PLACES
def test_more_pairs_than_a_bundle_may_bring_leaves_everything(
    refusing: _Refusing, monkeypatch: pytest.MonkeyPatch, place: int
) -> None:
    """`HOT_65` and `NEW` take the one series there is, and one pair may come. So the second of
    the two is named, wherever they stand. The two reports that then pass bring just one."""
    at_most_pairs(monkeypatch, 1)
    bundle = bundle_of(refusing.shard.store, *refusing.at(place, define(NEW)))
    refusing.refuses(bundle, (max(place, 2), 18, 0))


@PLACES
def test_a_first_definition_read_before_an_end_leaves_everything(
    refusing: _Refusing, place: int
) -> None:
    bundle = bundle_of(
        refusing.shard.store,
        *refusing.at(place, define(NEW)),
        read_up_to=refusing.read_before_the_end,
    )
    refusing.refuses(bundle, (place, 19, refusing.end))


def test_a_bundle_of_another_log_or_of_a_longer_one_leaves_everything(shard: Shard) -> None:
    refusing = _Refusing(shard)
    refusing.refuses(bundle_of(shard.store, *refusing.good, log_id=bytes(16)), (1, 20, 0))
    refusing = _Refusing(_fresh(shard))
    beyond = end_of(refusing.shard.store) + 1
    refusing.refuses(bundle_of(refusing.shard.store, *refusing.good, read_up_to=beyond), (1, 20, 0))


def _fresh(shard: Shard) -> Shard:
    """The same shard, its directory emptied."""
    shard.stop()
    shutil.rmtree(shard.data)
    shard.data.mkdir()
    shard.start()
    return shard


def test_every_fault_is_named_at_once_and_none_of_the_bundle_written(refusing: _Refusing) -> None:
    held = refusing.held
    reports = [
        define(HOT_65, held["hot"]),
        define(b"{"),
        define(WEAK_65),
        remove("hot", held["hot"]),
        define(NEW),
        remove("up", held["up"]),
    ]
    bundle = bundle_of(refusing.shard.store, *reports, read_up_to=refusing.read_before_the_end)
    refusing.refuses(bundle, (2, 16, 0), (3, 15, held["weak"]), (4, 17, 0), (5, 19, refusing.end))


@pytest.mark.parametrize(
    ("sizes", "place"),
    [
        # A fact has 4 bytes beside its definition, and a record 65,524 for facts: three of the
        # greatest take 49,164, and a fourth of them would take 16,388 of the 16,360 left.
        ([16_384] * 4, 4),
        ([16_384] * 3 + [16_357], 4),
        ([16_384] * 3 + [250, 16_384], 5),
        # 257 of 250 bytes take 65,278.
        ([250] * 258, 258),
        ([250] * 300, 258),
    ],
)
@pytest.mark.parametrize("known", [False, True], ids=["all of it new", "after one that is known"])
def test_a_bundle_that_no_record_holds_leaves_everything(
    refusing: _Refusing, sizes: list[int], place: int, *, known: bool
) -> None:
    """The place is that of the report, also where one before it needs no write."""
    # Names of five bytes, so that all of a size have one size.
    reports = [define(_sized(f"c{n:04}", size)) for n, size in enumerate(sizes)]
    if known:
        reports.insert(0, define(UP, refusing.held["up"]))
    bundle = bundle_of(refusing.shard.store, *reports)
    [refusal] = refusing.shard.store.report_bundle(bundle)
    assert isinstance(refusal, BundleRefusal)
    # How many of those to be written do fit, for whoever divides the bundle.
    assert re.findall(r"\d+", refusal.text) == [str(place - 1)]
    refusing.refuses(bundle, (place + known, 12, 0))


def test_what_a_definition_replaces_takes_room_in_the_record_too(shard: Shard) -> None:
    """The LSN of the one replaced is 8 bytes. So four that filled a record as they were new,
    4 * (16,377 + 4) of its 65,524 bytes, are too many as others of that size replace them."""
    names = [f"c{n:04}" for n in range(4)]
    first = {name: _sized(name, 16_377) for name in names}
    change(shard.store, first)
    other = {
        name: definition.replace(b'"threshold":0.5', b'"threshold":0.7')
        for name, definition in first.items()
    }
    assert [len(definition) for definition in other.values()] == [16_377] * 4
    before, state = on_disk(shard.data), _state(shard)
    # Three take 49,167 bytes, and of the 16,357 left the fourth would take 16,389.
    refusals = shard.store.report_bundle(bundle_of(shard.store, *changes(shard.store, other)))
    assert _refusals(refusals) == [(4, 12, 0)]
    assert (on_disk(shard.data), _state(shard)) == (before, state)
    change(shard.store, {name: other[name] for name in names[:3]})


def _sized(name: str, size: int) -> bytes:
    """A definition of exactly so many bytes: `up_of_size` names all of them `up`."""
    return up_of_size(size - len(name) + len("up")).replace(
        b'"name":"up"', b'"name":"%s"' % name.encode()
    )


@pytest.mark.parametrize("sizes", [[16_384] * 3 + [16_356], [250] * 257])
def test_a_bundle_that_just_fits_a_record_is_taken(shard: Shard, sizes: list[int]) -> None:
    reports = [define(_sized(f"c{n:04}", size)) for n, size in enumerate(sizes)]
    lsns = accepted(shard.store, *reports)
    assert [later - lsn for lsn, later in itertools.pairwise(lsns)] == [s + 4 for s in sizes[:-1]]
    assert [len(told) for _, _, told in records_of(shard.data)] == [len(sizes)]
    _restarted_is_the_same(shard)


def test_what_needs_no_write_takes_no_room_in_the_record(shard: Shard) -> None:
    many = [define(_sized(f"c{n:04}", 250)) for n in range(300)]
    first = accepted(shard.store, *many[:200])
    second = accepted(shard.store, *many)
    assert second[:200] == first
    assert [len(told) for _, _, told in records_of(shard.data)] == [200, 100]


# --- a check that raises as it begins ----------------------------------------------------------


def test_a_check_that_raises_as_it_begins_leaves_the_bundle_accepted(shard: Shard) -> None:
    calls = Calls()
    shard.start(None, Lives(hot=[RaisesAtASeries]), ops=calls)
    shard.sample(1_000, 62.0)
    lsns: list[int] = []
    called = calls.since(lambda: lsns.extend(change(shard.store, {"hot": HOT_60, "new": NEW})))
    hot, new = lsns
    # The record, the fact of the quarantine, and one write of the audit with all of it.
    assert called == ([*WRITTEN[:2], *WRITTEN], 0)
    [out] = shard.facts(CheckQuarantined)
    assert out.lsn > new
    assert (out.event.identity, out.event.failed_lsn, out.event.cause) == (
        HOT_60_IDENTITY,
        hot,
        None,
    )
    assert out.event.error.type == "KeyError"
    [audit] = audit_writes(shard.data).values()
    assert [(type(entry), entry.lsn) for entry in audit] == [
        (CheckDefinedEntry, hot),
        (CheckDefinedEntry, new),
        (CheckQuarantinedEntry, out.lsn),
    ]
    assert [problem.subject for problem in shard.store.problems()] == [HOT_60_IDENTITY]
    assert in_force(shard.store) == {"hot": hot, "new": new}
    fired = shard.sample(2_000, 62.0)
    assert shard.owed() == [(NEW_IDENTITY, "firing", fired, 2_000, 62.0, "a")]
    _restarted_is_the_same(shard, hot=[RaisesAtASeries])

    # The same bundle again changes nothing of it; another version does.
    assert accepted(shard.store, define(HOT_60)) == (hot,)
    assert len(shard.store.problems()) == 1
    [redefined] = change(shard.store, {"hot": HOT_65})
    assert shard.store.problems() == ()
    assert shard.owed()[-1] == (HOT_60_IDENTITY, "closing", redefined)


def test_the_quarantines_of_a_bundle_stand_after_it_in_the_order_of_its_facts(shard: Shard) -> None:
    raising = [RaisesAtASeries]
    names = ["d", "b", "c", "a"]
    kinds = {"d": raising, "b": raising, "a": raising}
    shard.start(None, Lives(**kinds))
    shard.sample(1_000, 0.9, UP_A)
    lsns = dict(zip(names, change(shard.store, {n: _above(n) for n in names}), strict=True))
    out = shard.facts(CheckQuarantined)
    assert [fact.event.failed_lsn for fact in out] == [lsns[name] for name in "dba"]
    assert min(fact.lsn for fact in out) > max(lsns.values())
    fired = shard.sample(2_000, 0.9, UP_A)
    assert [(one.check, one.lsn) for one in shard.store.owed] == [("c", fired)]
    _restarted_is_the_same(shard, **kinds)


# --- the bundle beside a roll, compaction and retention ----------------------------------------


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
def test_live_equals_restart_after_a_bundle(tmp_path: Path, *, rolled: bool) -> None:
    """The store is killed after each step, and what goes on after the kill decides as what was
    never killed: to the last LSN the same log."""
    live_at, killed_at = tmp_path / "live", tmp_path / "killed"
    live_at.mkdir()
    size = 1 if rolled else 1 << 20
    steps: list[Callable[[Shard], Any]] = [
        lambda s: s.sample(1_000, 62.0),
        lambda s: change(s.store, {"hot": HOT_60_3S, "up": UP}),
        lambda s: s.sample(2_000, 62.0),
        lambda s: s.sample(3_000, 62.0),
        lambda s: change(s.store, {"new": NEW}),
        lambda s: s.sample(4_000, 62.0),
        lambda s: change(s.store, {"new": None, "hot": HOT_65}),
        lambda s: s.sample(5_000, 62.0),
        lambda s: s.sample(6_000, 66.0),
    ]
    with Shard(live_at, segment_size=size) as live, Shard(killed_at, segment_size=size) as killed:
        live.start()
        shutil.copytree(live_at, killed_at)
        seen = []
        for step in steps:
            killed.start()
            done = step(live)
            assert step(killed) == done
            seen.append(done)
            assert _state(killed) == _state(live)
            assert on_disk(killed_at) == on_disk(live_at)
        assert (len(log_of(live.store).segments()) > 1) == rolled
        # By hand: `hot` counts 2,000, 3,000 and 4,000; both close; only `HOT_65` opens after.
        [_, _, _, _, _, fourth, (gone, redefined), _, last] = seen
        transitions = [
            (f"{e.check}@{e.version}", e.lsn, e.to_state)
            for e in live.store.audit()
            if isinstance(e, TransitionEntry)
        ]
        firing = Alert.State.FIRING
        assert transitions == [
            (HOT_60_3S_IDENTITY, fourth, firing),
            (NEW_IDENTITY, fourth, firing),
            (HOT_65_IDENTITY, last, firing),
        ]
        assert live.decided(fourth)[0] == _phase(HOT_60_3S_IDENTITY, PENDING, FIRING, (2_000, 3))
        assert live.owed() == [
            (NEW_IDENTITY, "closing", gone),
            (HOT_60_3S_IDENTITY, "closing", redefined),
            (HOT_65_IDENTITY, "firing", last, 6_000, 66.0, "a"),
        ]


def test_a_bundle_into_a_full_segment_does_not_roll_and_the_next_batch_does(
    tmp_path: Path,
) -> None:
    """Right before a roll, and right after one. The snapshot a segment begins with has the
    checks as the bundle left them."""
    with Shard(tmp_path, segment_size=1) as shard:
        shard.start()
        shard.sample(1_000, 62.0)  # and the log rolls
        segments = log_of(shard.store).segments()
        right_after = segments[-1].end
        assert change(shard.store, {"hot": HOT_60_3S}) == (right_after + FIRST,)
        change(shard.store, {"new": NEW})
        assert accepted(shard.store, define(NEW)) == (in_force(shard.store)["new"],)
        assert accepted(shard.store) == ()
        assert [s.start for s in log_of(shard.store).segments()] == [s.start for s in segments]
        first = shard.sample(2_000, 62.0)
        assert len(log_of(shard.store).segments()) == len(segments) + 1
        assert change(shard.store, {"up": UP}) == (end_of(shard.store) - 149,)
        # Two rolls on, no definition is in what a start replays.
        shard.sample(3_000, 62.0)
        third = shard.sample(4_000, 62.0)
        assert max(in_force(shard.store).values()) < log_of(shard.store).hot_tail_start()
        assert shard.owed() == [
            (NEW_IDENTITY, "firing", first, 2_000, 62.0, "a"),
            (HOT_60_3S_IDENTITY, "firing", third, 4_000, 62.0, "a"),
        ]
        owed, end = shard.owed(), shard.snapshot()
        shard.start()
        assert (shard.owed(), shard.snapshot()) == (owed, end)


@pytest.mark.parametrize("wanted", [None, HOT_65], ids=["removed", "redefined"])
def test_what_a_check_decided_before_its_end_is_not_owed_again_after_a_roll(
    tmp_path: Path, wanted: bytes | None
) -> None:
    """A start replays the segment before the last snapshot too, and the check that ended in it
    decides there once more. Its closing went out before the roll."""
    with Shard(tmp_path, segment_size=700) as shard:
        shard.start()
        change(shard.store, {"hot": HOT_60})
        fired = shard.sample(1_000, 62.0)
        change(shard.store, {"hot": wanted})
        _deliver(shard)
        filled = itertools.count(2_000)
        while len(log_of(shard.store).segments()) == 1:
            shard.sample(next(filled), 1.0)
        [_, newest] = log_of(shard.store).segments()
        assert log_of(shard.store).hot_tail_start() < fired < newest.start
        state = _state(shard)
        shard.start()
        assert shard.store.owed == ()
        assert _state(shard) == state


def test_a_definition_that_retention_took_is_in_force_and_can_be_replaced(tmp_path: Path) -> None:
    """The log holds the fact no more, its snapshots do: a repeat has its LSN, and a later fact
    cites it."""
    ttl = 1_000
    with Shard(tmp_path, segment_size=1, retention=Retention(ttl)) as shard:
        shard.now = 10_000
        shard.start()
        shard.sample(10_000, 62.0)
        hot, new, up = change(shard.store, {"hot": HOT_60, "new": NEW, "up": UP})
        shard.sample(10_001, 62.0)
        assert compact_inline(shard.store) is not None
        for at in (12_000, 14_000, 16_000, 18_000):
            shard.now = at
            shard.sample(at, 62.0)
        assert log_of(shard.store).segments()[0].start > up
        assert in_force(shard.store) == {"hot": hot, "new": new, "up": up}
        for _ in range(2):
            assert accepted(shard.store, define(HOT_60), define(NEW, new)) == (hot, new)
            shard.start()
        redefined, removed = change(shard.store, {"hot": HOT_65, "new": None})
        assert [fact.context for fact in shard.facts(CheckDefined)] == [(hot,)]
        assert [fact.context for fact in shard.facts(CheckRemoved)] == [(new,)]
        assert [one for one in shard.owed() if one[1] == "closing"] == [
            (HOT_60_IDENTITY, "closing", redefined),
            (NEW_IDENTITY, "closing", removed),
        ]
        owed, end = shard.owed(), shard.snapshot()
        shard.start()
        assert (shard.owed(), shard.snapshot()) == (owed, end)


# --- the others a store tells -------------------------------------------------------------------


class _Told:
    """A plain projection, that keeps the LSNs it is told of, and what the log held by then."""

    def __init__(self) -> None:
        self.lsns: list[int] = []

    def apply(self, entry: Recorded[DomainEvent]) -> None:
        self.lsns.append(entry.lsn)


def test_a_projection_is_told_of_every_fact_once_in_the_order_of_the_log(shard: Shard) -> None:
    """The quarantine that a definition brings lies after the facts behind it, and is told of
    after them."""
    shard.start(None, Lives(hot=[RaisesAtASeries]))
    shard.sample(1_000, 62.0)
    told = _Told()
    shard.store.subscribe(told)
    told.lsns.clear()
    lsns = change(shard.store, {"hot": HOT_60, "new": NEW, "up": UP})
    [out] = shard.facts(CheckQuarantined)
    assert told.lsns == [*lsns, out.lsn]


def test_verify_reads_the_log_of_a_store_that_took_bundles() -> None:
    medium = MemoryMedium()
    with open_test_store(medium, [], None, lambda: 7, segment_size=300) as store:
        steps: list[Mapping[str, bytes | None]] = [
            {"hot": HOT_60, "up": UP},
            {"up": UP_07},
            {"hot": None, "new": NEW},
            {"hot": HOT_60},
        ]
        for at, wanted in enumerate(steps):
            change(store, wanted)
            store.append(TEMP_A, at, 62.0)
            store.append(UP_A, at, 0.6)
        assert set(in_force(store)) == {"hot", "up", "new"}
        kept = Kept.of(medium)
        assert kept.in_force == kept.in_force_by_audit
        assert {e.event.check: e for e in store.defined()} == kept.in_force
        verify_log(copied(medium))
    assert kept.in_force["up"].event.identity == UP_07_IDENTITY
    assert any(isinstance(entry.event, SampleAppended) for entry in kept.events)
