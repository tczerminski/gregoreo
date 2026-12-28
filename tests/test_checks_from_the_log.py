"""A start runs the checks that the log defines (docs/adr/0089).

No check is handed to a store. Each `CheckDefined` begins a life, and the fact that ends it, a
`CheckDefined` of its name or a `CheckRemoved`, ends that life. For each life one check is
built, from the bytes of the definition, and it is fed what was written between the two: live
as it is written, and at a replay the same.

A test sees what a life is fed through `check_of`, the seam that builds the checks
(tests/shard_starts.py). Values are by hand, stores on a disk, and a restart is a new store
over the files that the one before left.
"""

import os
import shutil
from collections import Counter
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import override

import pytest

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    CheckRemoved,
    DomainEvent,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import (
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    OperatorDropEntry,
    PhaseEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import Alert, Check, canonical
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.medium import MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests.check_facts import (
    AT,
    HOT_60,
    HOT_60_3S,
    HOT_60_3S_IDENTITY,
    HOT_60_IDENTITY,
    HOT_60_SEMANTICS_2,
    HOT_60_SEMANTICS_2_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    NEW,
    NEW_IDENTITY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
)
from tests.shard_starts import TEMP, TEMP_A, TEMP_B, Fed, Lives, Shard
from tests.stores import (
    append_reported,
    compact_inline,
    copied,
    leave_in_force,
    log_of,
    open_disk_store,
)
from tests.test_a_start_in_bundles import Trace

OTHER = {"__name__": "other"}


@pytest.fixture
def shard(tmp_path: Path) -> Iterator[Shard]:
    with Shard(tmp_path) as shard:
        yield shard


def _files(shard: Shard) -> dict[Path, bytes]:
    return {p: p.read_bytes() for p in sorted(shard.data.rglob("*")) if p.is_file()}


class Raises(Fed):
    """Raises at every sample."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        raise ValueError(f"no sample is good enough, {sample.value} is none")


class Numb(Fed):
    """Decides nothing at any sample."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        return current


# --- one check for one life ------------------------------------------------------------------


def test_a_restart_runs_what_the_log_defines(shard: Shard) -> None:
    shard.start({"hot": HOT_60})
    fired = shard.sample(1_000, 62.0)
    lives = Lives()
    shard.start({"hot": HOT_60}, lives)
    assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, 1_000, 62.0, "a")]
    assert lives.samples() == [(HOT_60_IDENTITY, [fired])]


def test_a_start_alone_runs_what_the_log_defines_and_writes_nothing(shard: Shard) -> None:
    """With no definitions given nobody wants a change, which is not the same as a client that
    wants no check: that one removes them."""
    shard.start({"hot": HOT_60})
    shard.sample(1_000, 59.0)
    before = _files(shard)
    lives = Lives()
    shard.start(None, lives)
    assert _files(shard) == before
    [life] = lives.made
    fired = shard.sample(2_000, 62.0)
    assert life.samples[-1] == fired
    assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, 2_000, 62.0, "a")]
    shard.start({})
    assert [e.event.identity for e in shard.facts(CheckRemoved)] == [HOT_60_IDENTITY]


def test_each_life_is_one_check_fed_what_was_written_during_it(shard: Shard) -> None:
    live, ids = Lives(), {}
    shard.start({}, live)
    ids["before"] = shard.sample(1_000, 62.0)
    shard.start({"hot": HOT_60}, live)
    ids["first"] = shard.sample(2_000, 62.0)
    ids["first, another series"] = shard.sample(2_000, 50.0, TEMP_B)
    shard.sample(2_000, 99.0, OTHER)
    shard.start({"hot": HOT_65}, live)
    ids["second"] = shard.sample(3_000, 62.0)
    shard.start({}, live)
    ids["between"] = shard.sample(4_000, 62.0)
    shard.start({"hot": HOT_60}, live)
    ids["third"] = shard.sample(5_000, 62.0)
    expected = [
        (HOT_60_IDENTITY, [ids["first"], ids["first, another series"]]),
        (HOT_65_IDENTITY, [ids["second"]]),
        (HOT_60_IDENTITY, [ids["third"]]),
    ]

    lives = Lives()
    owed, end = shard.owed(), shard.snapshot()
    shard.start({"hot": HOT_60}, lives)
    assert lives.samples() == expected
    # What each was told of as it began or later: `a` was there, and `b` came in the first.
    assert sorted(life.told for life in lives.made) == [[1, 2], [1, 2], [1, 2]]
    assert (shard.owed(), shard.snapshot()) == (owed, end)
    assert shard.store.quarantined == ()
    # And as it was live: the last life of each start, less what a start replayed into it.
    assert [life.samples for life in (live.made[0], live.made[2], live.made[-1])] == [
        samples for _, samples in expected
    ]


def test_checks_keep_the_order_of_their_definitions_over_a_restart(tmp_path: Path) -> None:
    """Two that raise on one sample go out in that order, and so do their facts in the log.
    `new` was defined first, so it goes first, though `hot` is before it by name."""
    with Shard(tmp_path / "live", segment_size=1) as live:
        live.data.mkdir()
        live.start({"new": NEW}, Lives(new=[Raises]))
        live.start({"new": NEW, "hot": HOT_60}, Lives(new=[Raises], hot=[Raises]))
        for at in (1_000, 1_001):  # each rolls: a start replays neither definition
            live.sample(at, 1.0, OTHER)
        assert live.defined() < log_of(live.store).hot_tail_start()
        shutil.copytree(live.data, tmp_path / "restarted")
        live.sample(2_000, 62.0)
        order = [NEW_IDENTITY, HOT_60_IDENTITY]
        assert [fact.event.identity for fact in live.facts(CheckQuarantined)] == order
        with Shard(tmp_path / "restarted", segment_size=1) as restarted:
            restarted.start(check_of=Lives(new=[Raises], hot=[Raises]))
            restarted.sample(2_000, 62.0)
            assert [out.identity for out in restarted.store.quarantined] == order
            assert restarted.facts(CheckQuarantined) == live.facts(CheckQuarantined)


def test_the_same_bytes_defined_again_begin_anew(shard: Shard) -> None:
    def _settled(wanted: dict[str, bytes]) -> None:
        owed, end = shard.owed(), shard.snapshot()
        shard.start(wanted)
        assert (shard.owed(), shard.snapshot()) == (owed, end)
        assert shard.facts(CheckQuarantined) == []

    name, _, version = HOT_60_3S_IDENTITY.partition("@")
    wanted = {"hot": HOT_60_3S}
    shard.start(wanted)
    shard.sample(1_000, 62.0)
    shard.sample(2_000, 62.0)
    _settled(wanted)
    shard.start({})
    [removal] = shard.facts(CheckRemoved)
    closing = (HOT_60_3S_IDENTITY, "closing", removal.lsn)
    _settled({})
    shard.start(wanted)
    _settled(wanted)

    third = shard.sample(3_000, 62.0)
    assert shard.owed() == [closing]
    [entered] = shard.decided(third)
    ok, pending, firing = SeriesPhase.OK, SeriesPhase.PENDING, SeriesPhase.FIRING
    assert entered == SeriesPhaseChanged(name, version, SeriesId(1), ok, pending, Window(3_000, 1))
    _settled(wanted)
    shard.sample(4_000, 62.0)
    assert shard.owed() == [closing]
    _settled(wanted)
    fifth = shard.sample(5_000, 62.0)
    assert shard.owed() == [closing, (HOT_60_3S_IDENTITY, "firing", fifth, 5_000, 62.0, "a")]
    [fired, opened] = shard.decided(fifth)
    assert fired == SeriesPhaseChanged(
        name, version, SeriesId(1), pending, firing, Window(3_000, 3)
    )
    assert isinstance(opened, AlertChanged)
    assert opened.to_state is Alert.State.FIRING
    _settled(wanted)


# --- a life that ended in what is replayed ---------------------------------------------------


def test_a_version_that_ended_in_the_hot_tail_decides_until_its_end(shard: Shard) -> None:
    shard.start({"hot": HOT_60})
    fired = shard.sample(1_000, 62.0)
    shard.start({"hot": HOT_65})
    after = shard.sample(2_000, 62.0)
    owed = shard.owed()
    lives = Lives()
    shard.start({"hot": HOT_65}, lives)
    assert lives.samples() == [(HOT_60_IDENTITY, [fired]), (HOT_65_IDENTITY, [after])]
    [ended] = [life for life in lives.made if life.identity == HOT_60_IDENTITY]
    assert [state.firing for state in ended.states().values()] == [True]
    assert shard.owed() == owed == [(HOT_60_IDENTITY, "closing", shard.defined())]
    assert shard.store.quarantined == ()
    assert shard.facts(CheckQuarantined) == []


def _followed(shard: Shard) -> int:
    """How many series the one check follows: the count its section of a snapshot begins with."""
    [section] = shard.snapshot().checks.values()
    return int.from_bytes(section[:4], "little")


def _until_it_rolls(shard: Shard, at: int) -> int:
    """Samples of another metric until the log rolls; the time after the last."""
    segments = len(log_of(shard.store).segments())
    while len(log_of(shard.store).segments()) == segments:
        shard.sample(at, 0.0, OTHER)
        at += 1
    return at


def test_a_version_older_than_the_hot_tail_that_ended_in_it_is_taken_from_the_first_snapshot(
    tmp_path: Path,
) -> None:
    with Shard(tmp_path, segment_size=4_096) as shard:
        shard.start({"hot": HOT_60_3S})
        defined = shard.defined()
        before = [shard.sample(at, 62.0) for at in (1_000, 2_000)]
        at = _until_it_rolls(shard, 10_000)
        fired = shard.sample(3_000, 62.0)
        name, _, version = HOT_60_3S_IDENTITY.partition("@")
        [decided, _] = shard.decided(fired)
        assert decided == SeriesPhaseChanged(
            name, version, SeriesId(1), SeriesPhase.PENDING, SeriesPhase.FIRING, Window(1_000, 3)
        )
        shard.start({"hot": HOT_65})
        ended = shard.defined()
        after = shard.sample(4_000, 62.0)
        _until_it_rolls(shard, at)
        last = shard.sample(5_000, 62.0)
        owed, end = shard.owed(), shard.snapshot()

        # The layout this test is about: [defined, two samples | the third, the end | the last.
        oldest, closed, active = [one.start for one in log_of(shard.store).segments()]
        assert oldest < defined < before[1] < closed < fired < ended < after < active < last
        assert log_of(shard.store).hot_tail_start() == closed

        lives = Lives()
        shard.start({"hot": HOT_65}, lives)
        # The new one is in the newest snapshot, and sat out until there.
        assert lives.samples() == [(HOT_60_3S_IDENTITY, [fired]), (HOT_65_IDENTITY, [last])]
        # It was restored, not told of the series again, and went on from two samples.
        [first] = [life for life in lives.made if life.identity == HOT_60_3S_IDENTITY]
        assert first.told == []
        assert [state.firing for state in first.states().values()] == [True]
        assert (shard.owed(), shard.snapshot()) == (owed, end)
        assert shard.store.quarantined == ()
        assert shard.facts(CheckQuarantined) == []


def test_a_version_out_before_the_hot_tail_that_ended_in_it_does_not_run(tmp_path: Path) -> None:
    """The first snapshot has no section of it, as it was quarantined by then."""
    with Shard(tmp_path, segment_size=4_096) as shard:
        shard.start({"hot": HOT_60}, Lives(hot=[Raises]))
        out = shard.sample(1_000, 62.0)
        at = _until_it_rolls(shard, 10_000)
        shard.sample(2_000, 62.0)
        shard.start({"hot": HOT_65}, Lives(hot=[Raises]))
        _until_it_rolls(shard, at)
        assert out < log_of(shard.store).hot_tail_start() < shard.defined()
        owed, end, before = shard.owed(), shard.snapshot(), _files(shard)
        lives = Lives()  # well, all of them
        shard.start({"hot": HOT_65}, lives)
        assert [life.samples for life in lives.made if life.identity == HOT_60_IDENTITY] in (
            [],
            [[]],
        )
        assert (shard.owed(), shard.snapshot()) == (owed, end)
        assert (shard.store.quarantined, shard.store.problems()) == ((), ())
        assert _files(shard) == before


def test_what_an_ended_version_decides_otherwise_now_is_no_problem_of_today(shard: Shard) -> None:
    """A quarantine is of a check in force, and ends with it. Written now, it would open a
    problem that no later fact closes, as the fact that ended this version is behind it."""
    shard.start({"hot": HOT_60})
    fired = shard.sample(1_000, 62.0)
    shard.start({"hot": HOT_65})
    owed, before = shard.owed(), _files(shard)
    lives = Lives(hot=[Numb, Fed])
    shard.start({"hot": HOT_65}, lives)
    assert [type(life) for life in lives.made] == [Numb, Fed]
    assert lives.made[0].samples == [fired]  # it was asked again, and said nothing
    assert (shard.store.quarantined, shard.store.problems()) == ((), ())
    assert shard.owed() == owed
    assert _files(shard) == before


@pytest.mark.parametrize(
    ("then", "closes"),
    [
        ([{"hot": HOT_65}], [HOT_65_IDENTITY]),
        ([{}], []),
        ([{}, {"hot": HOT_60}], [HOT_60_IDENTITY]),
    ],
    ids=["redefined", "removed", "the same bytes again"],
)
def test_a_version_that_ended_decides_nothing_at_a_drop(
    then: list[dict[str, bytes]], closes: list[str]
) -> None:
    """Its series was firing when it ended, and its closing said so. A drop after that closes
    what the version in force has open: as it is written, and as a start makes the audit of it
    again, over a log that has both lives."""

    def _at_the_drop(store: TimeSeriesStore) -> list[tuple[type, str]]:
        entries = list(store.audit())
        [lsn] = [entry.lsn for entry in entries if isinstance(entry, OperatorDropEntry)]
        return [
            (type(entry), f"{entry.check}@{entry.version}")
            for entry in entries
            if entry.lsn == lsn and isinstance(entry, PhaseEntry | TransitionEntry)
        ]

    medium = MemoryMedium()
    with leave_in_force(open_memory_store(medium), {"hot": HOT_60}) as store:
        store.append(TEMP_A, 1_000, 66.0)
    for definitions in then:
        leave_in_force(open_memory_store(medium), definitions).close()
    store = open_memory_store(medium)
    store.append(TEMP_A, 2_000, 66.0)
    cut = copied(medium)
    wanted = [(kind, identity) for identity in closes for kind in (PhaseEntry, TransitionEntry)]
    with store:
        store.drop_series({"host": "a"}, "gone")
        assert _at_the_drop(store) == wanted
    with open_memory_store(medium.crash()) as store:
        assert _at_the_drop(store) == wanted

    with open_memory_store(cut) as store:
        cut.fail_after(2)  # the drop is written, and its audit is not
        with pytest.raises(SimulatedCrash):
            store.drop_series({"host": "a"}, "gone")
    with open_memory_store(cut.crash()) as store:
        assert _at_the_drop(store) == wanted


# --- which series a life begins with ---------------------------------------------------------


def _roll(shard: Shard, *hosts: str) -> None:
    """Samples of these hosts, all under every threshold, until the log rolls."""
    segments = log_of(shard.store).segments()[-1].start
    while log_of(shard.store).segments()[-1].start == segments:
        shard.now += 1
        shard.store.append_batch([({**TEMP, "host": host}, shard.now, 1.0) for host in hosts])


def test_a_life_begins_with_the_same_series_live_and_at_every_replay(tmp_path: Path) -> None:
    """The series there are at a definition are what the facts before it say, whichever way a
    start takes to it: with an operator's drop, a drop by the TTL, a start that lets go of
    values past the TTL, compaction and retention on either side of it."""
    ttl = 1_000
    with Shard(tmp_path, segment_size=600, retention=Retention(ttl)) as shard:
        shard.now = 1_000_000
        live = Lives()
        shard.start({})
        _roll(shard, "a", "b", "c", "d")  # the series 1 to 4
        shard.store.drop_series({"host": "b"}, "gone")
        _roll(shard, "a", "c", "d")
        _roll(shard, "a", "c", "d")
        assert compact_inline(shard.store) is not None
        shard.now += ttl + 1
        _roll(shard, "a", "d")  # c is past the TTL, and dropped at this roll
        dropped = [(e.event.series_ids, e.event.reason.value) for e in shard.facts(SeriesDropped)]
        assert ((3,), "ttl") in dropped
        _roll(shard, "a", "d")
        shard.store.append({**TEMP, "host": "b"}, shard.now, 1.0)  # again, as the series 5
        shard.now += ttl + 1
        shard.start({"hot": HOT_60}, live)  # no value of any is left: all past the TTL
        assert shard.snapshot().newest_samples == {}
        defined = shard.defined()
        [life] = live.made
        assert life.told == [1, 4, 5]

        # It ends in the same segment, so each start below builds it anew.
        shard.start({"hot": HOT_65})
        ended = shard.defined()
        told = {}
        told["at once"] = _told(shard, HOT_60_IDENTITY)
        told["at once, in full"] = _told(shard, HOT_60_IDENTITY, full_read=True)
        for host in "ad":  # and b, which nobody sends any more, goes at the next roll
            shard.sample(shard.now, 1.0, {**TEMP, "host": host})
        shard.start()
        _roll(shard, "a", "d")
        assert len(shard.snapshot().last_timestamps) == 2
        assert log_of(shard.store).hot_tail_start() < defined
        told["after a roll"] = _told(shard, HOT_60_IDENTITY)
        _roll(shard, "a", "d")
        while compact_inline(shard.store) is not None:
            pass
        assert log_of(shard.store).segments()[0].start < defined < ended
        assert defined < log_of(shard.store).hot_tail_start()
        told["compacted, in full"] = _told(shard, HOT_60_IDENTITY, full_read=True)
        assert told == {when: [1, 4, 5] for when in told}
        assert shard.facts(CheckQuarantined) == []


def _told(shard: Shard, identity: str, *, full_read: bool = False) -> list[int]:
    """The series that a start tells the one life of this identity of."""
    lives = Lives()
    shard.start(None, lives, full_read=full_read)
    [life] = [life for life in lives.made if life.identity == identity]
    return life.told


def test_a_start_past_the_ttl_lets_go_of_a_value_that_a_replay_has(tmp_path: Path) -> None:
    """Why a check that begins is given no newest value: a start past the TTL has none, and a
    store that went on, or a replay on its way to the same place, has it."""
    with Shard(tmp_path, retention=Retention(1_000)) as shard:
        shard.now = 1_000_000
        shard.start({})
        written = shard.sample(shard.now, 62.0)
        shard.now += 1_001
        [(series_id, (sample, lsn))] = shard.snapshot().newest_samples.items()
        assert (series_id, sample.value, lsn) == (1, 62.0, written)
        shard.start({"hot": HOT_60})
        assert shard.snapshot().newest_samples == {}
        assert shard.snapshot().last_timestamps == {1: 1_000_000}  # the series lives
        assert (_followed(shard), shard.owed()) == (1, [])
        fired = shard.sample(shard.now, 62.0)
        assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, shard.now, 62.0, "a")]


# --- no orphaned alert -----------------------------------------------------------------------


@pytest.mark.parametrize("wanted", [{"hot": HOT_65}, {}], ids=["redefined", "removed"])
@pytest.mark.parametrize("told", [False, True], ids=["owed", "delivered"])
@pytest.mark.parametrize("out", [False, True], ids=["well", "quarantined"])
def test_the_end_of_a_version_closes_its_alert_and_is_owed_until_delivered(
    shard: Shard, wanted: dict[str, bytes], *, told: bool, out: bool
) -> None:
    """Whether it was well or out, and whether its alert was told of or not. Nothing else would
    ever close it: the next version may never fire, and a check that is out decides nothing."""
    kind = Lives(hot=[NoNinety] * 9)
    shard.start({"hot": HOT_60}, kind)
    shard.sample(1_000, 62.0)
    if told:
        _deliver(shard)
    if out:
        raised = shard.sample(2_000, 90.0)
        assert [q.lsn for q in shard.store.quarantined] == [raised]
        assert [p.subject for p in shard.store.problems()] == [HOT_60_IDENTITY]
        # It stays open while the version is in force, though the value falls.
        shard.sample(3_000, 1.0)
    assert [alert[0] for alert in _open(shard)] == [HOT_60_IDENTITY]
    assert len(shard.owed()) == (0 if told else 1)

    shard.start(wanted, Lives(hot=[NoNinety] * 9))
    [end] = [e.lsn for e in shard.store.audit() if isinstance(e, CheckRemovedEntry)]
    assert end == (shard.defined() if wanted else shard.facts(CheckRemoved)[0].lsn)
    closing = [(HOT_60_IDENTITY, "closing", end)]
    assert shard.owed() == closing
    assert _open(shard) == []
    assert (shard.store.quarantined, shard.store.problems()) == ((), ())
    # Under the new threshold all the while, and over many starts.
    for at in (4_000, 5_000):
        shard.sample(at, 1.0)
        shard.start(wanted)
        assert shard.owed() == closing
    _deliver(shard)
    for _ in range(2):
        shard.start(wanted)
        assert shard.owed() == []
        assert _open(shard) == []


class NoNinety(Fed):
    """Raises at 90."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == 90.0:
            raise ZeroDivisionError
        return super().evaluate(current, sample)


def _open(shard: Shard) -> list[tuple[str, Labels]]:
    """The alerts that the store holds open."""
    return [
        (identity, group)
        for identity, group, _, state in shard.snapshot().open_alerts.decided
        if state is Alert.State.FIRING
    ]


def _deliver(shard: Shard) -> None:
    names = [NotificationName.of(one) for one in shard.store.owed]
    reports = [ReportedDelivery(name, shard.now, ()) for name in names]
    assert shard.store.report_delivered(reports) == []


# --- quarantines -----------------------------------------------------------------------------


def test_a_check_that_raises_is_built_through_the_seam_and_quarantined(shard: Shard) -> None:
    shard.start({})
    shard.sample(1_000, 62.0)
    lives = Lives(hot=[Raises])
    shard.start({"hot": HOT_60, "new": NEW}, lives)
    assert shard.store.problems() == ()  # it knows of no sample yet
    raised = shard.sample(2_000, 62.0)
    [quarantined] = shard.facts(CheckQuarantined)
    assert isinstance(fact := quarantined.event, CheckQuarantined)
    assert (fact.identity, fact.failed_lsn, fact.error.type) == (
        HOT_60_IDENTITY,
        raised,
        "ValueError",
    )
    assert fact.cause is not None
    assert (fact.cause.lsn, fact.cause.timestamp, fact.cause.value) == (raised, 2_000, 62.0)
    assert shard.owed() == [(NEW_IDENTITY, "firing", raised, 2_000, 62.0, "a")]
    shard.sample(3_000, 62.0)
    assert len(shard.facts(CheckQuarantined)) == 1


def test_a_version_that_was_out_comes_back_and_decides(shard: Shard) -> None:
    """The quarantine is of the first life. The second is held to the log and audited as any,
    though the two have one identity; and the first stops where its fact says at a replay too,
    though it raises there no more."""
    shard.start({"hot": HOT_60}, Lives(hot=[Raises]))
    raised = shard.sample(1_000, 62.0)
    past = shard.sample(2_000, 62.0)
    shard.start({}, Lives(hot=[Raises]))
    shard.start({"hot": HOT_60})
    defined = shard.defined()
    fired = shard.sample(3_000, 62.0)
    owed, audit, end = shard.owed(), list(shard.store.audit()), shard.snapshot()
    assert owed[1:] == [(HOT_60_IDENTITY, "firing", fired, 3_000, 62.0, "a")]
    assert len([entry for entry in audit if entry.lsn == fired]) == 2  # the phase and the alert

    lives = Lives()
    shard.start({"hot": HOT_60}, lives)
    fed = [samples for _, samples in lives.samples()]
    assert past not in fed[0] + fed[-1]
    assert raised not in fed[0] + fed[-1]
    assert fed[-1] == [fired]
    assert (shard.owed(), list(shard.store.audit()), shard.snapshot()) == (owed, audit, end)
    assert (shard.store.quarantined, shard.store.problems()) == ((), ())

    # And the record is still held to: one that decides otherwise now is out.
    shard.start({"hot": HOT_60}, Lives(hot=[Fed, Numb]))
    [problem] = shard.store.problems()
    assert (problem.subject, problem.error.type) == (HOT_60_IDENTITY, "DecisionMismatch")
    assert defined < fired


class RaisesAtASeries(Fed):
    """Raises as it is told of a series."""

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        if isinstance(entry.event, SeriesDefined):
            raise KeyError("no series is good enough")
        super().apply(entry)


def test_a_check_that_raises_as_it_begins_is_out_at_its_definition(shard: Shard) -> None:
    shard.start({})
    shard.sample(1_000, 62.0)
    wanted = {"hot": HOT_60, "new": NEW}
    shard.start(wanted, Lives(hot=[RaisesAtASeries]))
    defined = shard.defined()
    [quarantined] = shard.facts(CheckQuarantined)
    assert isinstance(fact := quarantined.event, CheckQuarantined)
    assert (fact.identity, fact.failed_lsn, fact.cause) == (HOT_60_IDENTITY, defined, None)
    # In the audit at once: no batch may come that would bring it there.
    assert [e.lsn for e in shard.store.audit() if isinstance(e, CheckQuarantinedEntry)] == [
        quarantined.lsn
    ]
    fired = shard.sample(2_000, 62.0)
    assert shard.owed() == [(NEW_IDENTITY, "firing", fired, 2_000, 62.0, "a")]
    owed, end, before = shard.owed(), shard.snapshot(), _files(shard)
    for kind in (RaisesAtASeries, Fed):  # still ill, and well again: its fact holds
        lives = Lives(hot=[kind])
        shard.start(wanted, lives)
        # Out at its definition is out before it: it is not told of the series there again.
        assert all(
            life.told == life.samples == []
            for life in lives.made
            if life.identity == HOT_60_IDENTITY
        )
        assert (shard.owed(), shard.snapshot()) == (owed, end)
        assert _files(shard) == before
        [out] = shard.store.quarantined
        assert out.lsn == defined


def _defined_by_hand(shard: Shard, *definitions: bytes) -> list[int]:
    """Definitions put in force by records alone, as another release might have written them;
    the LSN of each."""
    with DiskMedium(shard.data, base_of) as medium:
        log = LogWriter(medium)
        try:
            for _ in log.recover()[1]:
                pass
            log.finish_recovery()
            return [append_reported(log, CheckDefined.of(d, AT)).lsn for d in definitions]
        finally:
            log.close()


@pytest.mark.parametrize("rolled", [False, True], ids=["one segment", "from a snapshot"])
def test_bytes_in_force_that_cannot_run_are_quarantined_once(
    tmp_path: Path, *, rolled: bool
) -> None:
    with Shard(tmp_path, segment_size=1 if rolled else 1 << 20) as shard:
        shard.start({})
        shard.stop()
        [foreign, _] = _defined_by_hand(shard, OTHER_SEMANTICS, HOT_60)
        shard.start()
        [quarantined] = shard.facts(CheckQuarantined)
        assert isinstance(fact := quarantined.event, CheckQuarantined)
        assert (fact.identity, fact.failed_lsn, fact.cause) == (
            OTHER_SEMANTICS_IDENTITY,
            foreign,
            None,
        )
        assert fact.error.type == "InvalidDefinition"
        [audited] = [e for e in shard.store.audit() if isinstance(e, CheckQuarantinedEntry)]
        assert (audited.lsn, audited.fact) == (quarantined.lsn, fact)
        [problem] = shard.store.status_view().problems
        assert (problem.kind, problem.subject) == ("check_quarantined", OTHER_SEMANTICS_IDENTITY)

        fired = shard.sample(1_000, 62.0)  # and rolls, if a byte fills a segment
        assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, 1_000, 62.0, "a")]
        before = _files(shard)
        for _ in range(2):
            shard.start()
            assert _files(shard) == before
            assert [p.subject for p in shard.store.problems()] == [OTHER_SEMANTICS_IDENTITY]
            assert shard.owed() == [(HOT_60_IDENTITY, "firing", fired, 1_000, 62.0, "a")]


def _owes(shard: Shard) -> list[tuple[object, ...]]:
    """What the store owes, which is what its audit says is owed."""
    of_the_audit = Owed[AuditedNotification]()
    for entry in shard.store.audit():
        audited(of_the_audit, entry, lambda told: told)
    names = [NotificationName.of(one) for one in shard.store.owed]
    assert [name for name, _ in of_the_audit] == names
    return shard.owed()


@pytest.mark.parametrize("then", [{"hot": HOT_65}, {}], ids=["redefined", "removed"])
@pytest.mark.parametrize("dropped", [True, False], ids=["a drop", "a sample"])
def test_what_a_check_decided_last_is_audited_by_the_start_that_replays_its_end(
    tmp_path: Path, then: Mapping[str, bytes], *, dropped: bool
) -> None:
    """The alert closed, and then the check ended, and none of it reached the audit. Nobody is
    owed the close any more, but the audit is the history: it says how the alert went. That a
    drop closed it no record of the log says, only the check, replayed until its end."""
    audit = tmp_path / "audit.log"
    with Shard(tmp_path) as shard:
        shard.start({"hot": HOT_60})
        before_it_fired = audit.stat().st_size
        shard.sample(1_000, 62.0)
        if dropped:
            shard.store.drop_series(TEMP, "gone")
        else:
            shard.sample(2_000, 50.0)
        shard.start(then)
        said, owed = [*shard.store.audit()], shard.store.owed
        moves = [one.to_state for one in said if isinstance(one, TransitionEntry)]
        assert moves == [Alert.State.FIRING, Alert.State.OK]
        shard.stop()
        os.truncate(audit, before_it_fired)
        shard.start()
        assert [*shard.store.audit()] == said
        assert shard.store.owed == owed


@pytest.mark.parametrize("segment_size", [1 << 20, 1], ids=["one segment", "from a snapshot"])
def test_checks_that_went_out_at_one_sample_are_all_out_after_a_start(
    tmp_path: Path, segment_size: int
) -> None:
    """Each has a fact of its own, and both name one LSN. They are well now, and still neither
    gets that sample again."""
    with Shard(tmp_path, segment_size=segment_size) as shard:
        shard.start({"hot": HOT_60, "new": NEW}, Lives(hot=[Raises], new=[Raises]))
        failed = shard.sample(1_000, 62.0)
        for at in (2_000, 3_000):  # may roll: then a start does not read the sample
            shard.sample(at, 1.0, OTHER)
        rolled = segment_size == 1
        assert (failed < log_of(shard.store).hot_tail_start()) == rolled
        well = Lives()
        shard.start(check_of=well)
        out = [(one.identity, one.lsn) for one in shard.store.quarantined]
        assert out == [(HOT_60_IDENTITY, failed), (NEW_IDENTITY, failed)]
        assert [life.samples for life in well.made] == [[], []]


class RaisesAbove90(Fed):
    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value > 90:
            raise ValueError(f"{sample.value} is too much")
        return super().evaluate(current, sample)


@pytest.mark.parametrize("segment_size", [1 << 20, 1], ids=["one segment", "from a snapshot"])
def test_what_a_check_decided_before_it_went_out_is_still_owed_after_a_start(
    tmp_path: Path, segment_size: int
) -> None:
    """Its alert is as true as it was: only from the sample at which it raised is it out."""
    with Shard(tmp_path, segment_size=segment_size) as shard:
        shard.start({"hot": HOT_60}, Lives(hot=[RaisesAbove90]))
        fired = shard.sample(1_000, 62.0)
        failed = shard.sample(2_000, 99.0)
        for at in (3_000, 4_000):  # may roll: then a start reads neither sample
            shard.sample(at, 1.0, OTHER)
        rolled = segment_size == 1
        assert (failed < log_of(shard.store).hot_tail_start()) == rolled
        owed = [(HOT_60_IDENTITY, "firing", fired, 1_000, 62.0, "a")]
        assert _owes(shard) == owed
        shard.start()
        [out] = shard.store.quarantined
        assert (out.identity, out.lsn) == (HOT_60_IDENTITY, failed)
        assert _owes(shard) == owed


@pytest.mark.parametrize(
    ("segment_size", "behind"),
    [(1 << 20, False), (1 << 20, True), (1, False)],
    ids=["one segment", "the audit behind", "from a snapshot"],
)
def test_what_a_check_of_another_release_decided_is_owed_no_more(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, segment_size: int, *, behind: bool
) -> None:
    """A release that decides otherwise ran the check, and it fired. Then this one starts again.

    It cannot run the bytes, so the check is out since its definition, and nothing it decided
    from there on is owed: `ingest` drops it, and so does who folds the audit. What was decided
    is history: the audit has it once, also when this release is the one that writes it there.
    The closing of the version before stays owed, as it was not the check that decided it."""

    audit = tmp_path / "audit.log"
    with Shard(tmp_path, segment_size=segment_size) as shard:
        shard.start({"hot": HOT_60})
        with monkeypatch.context() as release:
            release.setattr(check_module, "EVALUATION_SEMANTICS", 2)
            shard.start({"hot": HOT_60_SEMANTICS_2})
            closing = (HOT_60_IDENTITY, "closing", shard.defined())
            before_it_fired = audit.stat().st_size
            fired = shard.sample(1_000, 62.0)
            alert = (HOT_60_SEMANTICS_2_IDENTITY, "firing", fired, 1_000, 62.0, "a")
            assert _owes(shard) == [closing, alert]
        shard.stop()
        if behind:  # a power cut after the log was synced, and before the audit was written
            os.truncate(audit, before_it_fired)

        shard.start()
        assert _owes(shard) == [closing]
        assert [type(entry) for entry in shard.audited(fired)] == [PhaseEntry, TransitionEntry]
        [out] = shard.store.quarantined
        assert (out.identity, out.lsn) == (HOT_60_SEMANTICS_2_IDENTITY, shard.defined())
        assert out.error.type == "InvalidDefinition"
        files = _files(shard)
        shard.start()
        assert _owes(shard) == [closing]
        assert _files(shard) == files
        shard.stop()
        with DiskMedium(tmp_path, base_of, read_only=True) as medium:
            [said] = verify_log(medium).quarantined
        assert said.startswith(
            f"{HOT_60_SEMANTICS_2_IDENTITY} quarantined at LSN {out.lsn}: InvalidDefinition: "
        )
        assert _files(shard) == files


def test_bytes_that_cannot_run_are_no_problem_once_a_client_replaces_them(shard: Shard) -> None:
    """The release that raises `EVALUATION_SEMANTICS` meets every definition so. It says so of
    each, until a client brings the new ones: none is in force after it."""
    shard.start({})
    shard.stop()
    [foreign] = _defined_by_hand(shard, OTHER_SEMANTICS)
    shard.start({"up": UP})
    [out] = shard.facts(CheckQuarantined)
    assert (out.event.identity, out.event.failed_lsn) == (OTHER_SEMANTICS_IDENTITY, foreign)
    assert foreign < out.lsn < shard.defined("up")
    assert shard.store.problems() == ()
    assert shard.owed() == [(OTHER_SEMANTICS_IDENTITY, "closing", shard.defined("up"))]
    before = _files(shard)
    shard.start({"up": UP})  # it ended in what this start replays
    assert _files(shard) == before
    assert shard.store.problems() == ()


# --- what is refused, and what a start costs -------------------------------------------------


def test_a_deciding_projection_given_as_a_projection_is_refused(tmp_path: Path) -> None:
    check = Check("hot", {"__name__": "temp"}, 60.0)
    with Shard(tmp_path) as shard:
        shard.start({"hot": HOT_60})
        shard.sample(1_000, 62.0)
        before = _files(shard)
        with pytest.raises(ValueError, match="check"):
            shard.store.subscribe(check)
        assert _files(shard) == before
        assert len(shard.owed()) == 1
        shard.stop()
        with DiskMedium(tmp_path, base_of) as medium:
            log = LogWriter(medium)
            try:
                with pytest.raises(ValueError, match="check"):
                    TimeSeriesStore(log, [check])
            finally:
                log.close()
        assert _files(shard) == before


def test_a_plain_projection_still_warms_up_from_the_hot_tail(tmp_path: Path) -> None:
    class Seen:
        def __init__(self) -> None:
            self.samples: list[int] = []

        def apply(self, entry: Recorded[DomainEvent]) -> None:
            if isinstance(entry.event, SampleAppended):
                self.samples.append(entry.lsn)

    with open_disk_store(tmp_path, segment_size=1) as store:
        lsns = [store.append(OTHER, at, 0.0) for at in (1, 2, 3)]  # each in a segment
        hot = log_of(store).hot_tail_start()
        late = Seen()
        store.subscribe(late)
        assert late.samples == [lsn for lsn in lsns if lsn is not None and lsn >= hot] == lsns[2:]
        lsns.append(store.append(OTHER, 4, 0.0))
        assert late.samples == lsns[2:]


class CountsReads(FileOps):
    """The medium's system calls, counting the bytes read of each segment, by its name."""

    def __init__(self) -> None:
        self.read: Counter[str] = Counter()
        self._names: dict[int, str] = {}

    @override
    def open(self, path: str | os.PathLike[str], flags: int, mode: int = 0o644) -> int:
        fd = super().open(path, flags, mode)
        if Path(path).parent.name == "wal":
            self._names[fd] = Path(path).name
        return fd

    @override
    def pread(self, fd: int, n: int, offset: int) -> bytes:
        data = super().pread(fd, n, offset)
        if fd in self._names:
            self.read[self._names[fd]] += len(data)
        return data

    @override
    def close(self, fd: int) -> None:
        self._names.pop(fd, None)  # the kernel gives the number to the next file
        super().close(fd)


SERIES = 200


@pytest.fixture(scope="module")
def full(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A shard whose hot tail is two segments, the active one nearly as large as the closed."""
    data = tmp_path_factory.mktemp("full")
    with Shard(data, segment_size=1 << 17) as shard:
        shard.start({})
        at = 0
        while len(log_of(shard.store).segments()) < 3:
            at += 1
            _scrape(shard, at)
        for _ in range(20):
            at += 1
            _scrape(shard, at)
        assert len(log_of(shard.store).segments()) == 3
    return data


def _scrape(shard: Shard, at: int) -> None:
    """Every tenth series is `temp`, and over every threshold here."""
    shard.store.append_batch(
        [
            ({"__name__": "other" if n % 10 else "temp", "host": str(n)}, at, 99.0)
            for n in range(SERIES)
        ]
    )


def test_no_start_reads_the_log_for_a_check_it_defines(full: Path, tmp_path: Path) -> None:
    read = {}
    for name, wanted in {
        "none": {},
        "one": {"hot": HOT_60},
        "two": {"hot": HOT_60, "new": NEW},
    }.items():
        shutil.copytree(full, tmp_path / name)
        ops = CountsReads()
        with Shard(tmp_path / name, segment_size=1 << 17) as shard:
            shard.start(wanted, ops=ops)
            read[name] = ops.read.total()
    hot_tail = sorted(p.stat().st_size for p in (full / "wal").iterdir())[-2:]
    assert read["none"] >= sum(hot_tail)  # a start reads it once, whatever its config
    assert read["one"] == read["two"] == read["none"]

    shutil.copytree(full, tmp_path / "written")
    trace = Trace()
    with Shard(tmp_path / "written", segment_size=1 << 17) as shard:
        shard.start({"hot": HOT_60, "new": NEW}, ops=trace)
    # What a start syncs before its first write is what it read.
    writes = trace.calls[trace.calls.index(("write", "log")) :]
    assert writes == [("write", "log"), ("sync", "log"), ("write", "audit"), ("sync", "audit")]


def test_a_check_is_told_of_the_series_it_takes_alone(full: Path, tmp_path: Path) -> None:
    """20 series of 200: what it does as it begins grows with those it takes, not with the
    shard. It is asked about none but them."""
    shutil.copytree(full, tmp_path / "data")
    lives = Lives()
    with Shard(tmp_path / "data", segment_size=1 << 17) as shard:
        shard.start({"hot": HOT_60}, lives)
        [life] = lives.made
        assert life.told == list(range(1, SERIES + 1, 10))
        assert life.samples == []
        assert life.asked <= 2 * len(life.told)


def test_a_check_says_what_it_matches() -> None:
    given = {"job": "api", "__name__": "up"}
    check = Check("up", given, 0.5)
    assert check.matcher == {"__name__": "up", "job": "api"}
    given["job"] = "web"
    assert check.matcher["job"] == "api"
    # What it returned is no way in: another matcher is another check.
    identity, definition = check.identity, canonical(check)
    said = check.matcher
    assert isinstance(said, dict)
    said["job"] = "web"
    assert check.matcher == {"__name__": "up", "job": "api"}
    assert (check.identity, canonical(check)) == (identity, definition)
    assert check.observes(Labels.of({"__name__": "up", "job": "api"}))
    assert not check.observes(Labels.of({"__name__": "up", "job": "web"}))
