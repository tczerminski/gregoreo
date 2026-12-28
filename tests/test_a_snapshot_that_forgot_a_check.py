"""A definition in force that a snapshot has no more of is damage (docs/adr/0089).

Of each check in force a snapshot has the section, or the fact that says why there is none: its
`CheckQuarantined`. One with neither is of a check that no start could run and nobody would hear
of. So such a log is refused, by a start and by `verify`, and left as it was found.

The writer has no way to leave one. The log rolls at the end of a batch or a drop alone, never
in a start, and a check that is out has its fact in the log by then. The second half of this
module goes the ways that come near: cut at each write, over retention, and with versions that
ended before the snapshot.
"""

import dataclasses
import itertools
from collections.abc import Callable, Mapping
from functools import partial
from pathlib import Path

import pytest

from gregoreo.facts.domain import CheckDefined, CheckQuarantined, Recorded
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest import open_store_over
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests.check_facts import (
    AT,
    HOT_60,
    HOT_60_IDENTITY,
    HOT_65,
    HOT_65_IDENTITY,
    NEW,
    NEW_IDENTITY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
)
from tests.medium_tools import files
from tests.shard_starts import TEMP_A, Lives
from tests.stores import append_reported, copied, holds, leave_in_force, log_of, with_log
from tests.test_checks_from_the_log import Raises

type Damage = Callable[[Snapshot], Snapshot]

BOTH = {"hot": HOT_60, "new": NEW}


def _opened(
    medium: Medium,
    definitions: Mapping[str, bytes] | None = None,
    check_of: Callable[[bytes], Check] = check_of,
    *,
    segment_size: int = 1,
    retention: Retention | None = None,
    now: int = AT,
) -> TimeSeriesStore:
    """A store as the roots build it. By default the log rolls after each batch."""
    log = LogWriter(medium, segment_size)
    store = open_store_over(
        log,
        (),
        lambda: now,
        retention=retention,
        scrapers=None,
        check_of=check_of,
    )
    if definitions is not None:
        leave_in_force(store, definitions)
    return with_log(store, log, medium)


# --- the damage ------------------------------------------------------------------------------


def _without_section(identity: str, snapshot: Snapshot) -> Snapshot:
    assert identity in snapshot.checks
    kept = {one: section for one, section in snapshot.checks.items() if one != identity}
    return dataclasses.replace(snapshot, checks=kept)


def _without_quarantine(snapshot: Snapshot) -> Snapshot:
    assert HOT_60_IDENTITY not in snapshot.checks
    assert len(snapshot.problems) == 1
    return dataclasses.replace(snapshot, problems=())


def _quarantine_of(identity: str, snapshot: Snapshot) -> Snapshot:
    """The quarantine there is, said of another check."""
    [entry] = snapshot.problems
    assert holds(entry, CheckQuarantined)
    of_another = Recorded(entry.lsn, dataclasses.replace(entry.event, identity=identity))
    return dataclasses.replace(snapshot, problems=(of_another,))


def _refuses(data: Path, lied: int, forgotten: str, read: Callable[[DiskMedium], object]) -> None:
    """`read` refuses the log in `data` for the snapshot at `lied`, which has nothing of
    `forgotten`, and changes no file."""
    before = {path: path.read_bytes() for path in data.rglob("*") if path.is_file()}
    with (
        DiskMedium(data, base_of, read_only=read is verify_log) as medium,
        pytest.raises(WALCorrupted) as refusal,
    ):
        read(medium)
    said = str(refusal.value)
    identities = (HOT_60_IDENTITY, HOT_65_IDENTITY, NEW_IDENTITY)
    assert [one for one in identities if one in said] == [forgotten]
    assert str(lied) in said
    after = {path: path.read_bytes() for path in data.rglob("*") if path.is_file()}
    assert after == before


@pytest.mark.parametrize("wanted", [None, BOTH, {}], ids=["no config", "the same", "none"])
@pytest.mark.parametrize("rolled", [False, True], ids=["fact replayed", "fact before the hot tail"])
@pytest.mark.parametrize(
    ("damage", "forgotten"),
    [
        # `hot` is out and says so: what is known of one check explains no other.
        (partial(_without_section, NEW_IDENTITY), NEW_IDENTITY),
        (_without_quarantine, HOT_60_IDENTITY),
        (partial(_quarantine_of, HOT_65_IDENTITY), HOT_60_IDENTITY),
    ],
    ids=["no section", "no quarantine", "the quarantine of another version"],
)
def test_a_snapshot_that_forgot_a_check_in_force_is_refused(
    tmp_path: Path,
    damage: Damage,
    forgotten: str,
    wanted: Mapping[str, bytes] | None,
    *,
    rolled: bool,
) -> None:
    """Whatever the config wants: one that removes the check would hide that it did not run.
    And wherever the quarantine's own fact lies: the snapshot is judged by what it has, or a
    start, which reads the hot tail, and `verify`, which reads it all, would not agree."""
    with DiskMedium(tmp_path, base_of) as medium:
        with _opened(medium, BOTH, Lives(hot=[Raises]), segment_size=1 << 20) as store:
            store.append(TEMP_A, AT, 62.0)
        if rolled:
            with _opened(medium) as store:
                store.append(TEMP_A, AT + 1, 62.0)
            with _opened(medium, segment_size=1 << 20) as store:
                store.append(TEMP_A, AT + 2, 62.0)
        with _opened(medium) as store:
            assert log_of(store).roll(lambda lsn: damage(store.snapshot(lsn)))
            lied = log_of(store).segments()[-1].start
    _refuses(tmp_path, lied, forgotten, lambda medium: _opened(medium, wanted).close())
    _refuses(tmp_path, lied, forgotten, verify_log)


def test_a_quarantine_of_the_life_before_explains_no_missing_section(tmp_path: Path) -> None:
    """The same bytes again are a second life, and they are well: what is known of the first says
    nothing of it."""
    with DiskMedium(tmp_path, base_of) as medium:
        with _opened(medium, BOTH, Lives(hot=[Raises]), segment_size=1 << 20) as store:
            store.append(TEMP_A, AT, 62.0)
            [of_the_first] = store.snapshot(log_of(store).segments()[-1].end).problems
        _opened(medium, {"new": NEW}, segment_size=1 << 20).close()
        with _opened(medium, BOTH) as store:
            assert log_of(store).roll(
                lambda lsn: dataclasses.replace(
                    _without_section(HOT_60_IDENTITY, store.snapshot(lsn)), problems=(of_the_first,)
                )
            )
            lied = log_of(store).segments()[-1].start
    _refuses(tmp_path, lied, HOT_60_IDENTITY, lambda medium: _opened(medium).close())
    _refuses(tmp_path, lied, HOT_60_IDENTITY, verify_log)


def test_the_first_snapshot_of_what_a_start_replays_is_judged_too(tmp_path: Path) -> None:
    """A check of it may have ended since, and then the newest snapshot says nothing of it. It
    decided in what is replayed, so it must run there, and cannot. `verify`, which reads from the
    oldest snapshot of the log on, reads as a start does too, or it would call this log sound."""
    with DiskMedium(tmp_path, base_of) as medium:
        with _opened(medium, BOTH, segment_size=1 << 20) as store:
            store.append(TEMP_A, AT, 62.0)
        with _opened(medium, segment_size=300) as store:
            forgets = partial(_without_section, HOT_60_IDENTITY)
            assert log_of(store).roll(lambda lsn: forgets(store.snapshot(lsn)))
            lied = log_of(store).segments()[-1].start
            store.append_batch([(TEMP_A, AT + n, 62.0) for n in range(1, 20)])  # and rolls
            assert [one.start for one in log_of(store).segments()][-2] == lied
    _refuses(tmp_path, lied, HOT_60_IDENTITY, lambda medium: _opened(medium).close())
    _refuses(tmp_path, lied, HOT_60_IDENTITY, verify_log)


def _garbled_section(identity: str, snapshot: Snapshot) -> Snapshot:
    assert identity in snapshot.checks
    return dataclasses.replace(snapshot, checks={**snapshot.checks, identity: b"\xff"})


@pytest.mark.parametrize("lies", [1, 2, 3, 4])
@pytest.mark.parametrize(
    ("damage", "refused"), [(_without_section, {3, 4}), (_garbled_section, {4})]
)
def test_verify_refuses_the_snapshots_that_a_start_refuses(
    tmp_path: Path, damage: Callable[[str, Snapshot], Snapshot], refused: set[int], lies: int
) -> None:
    """Of five segments a start reads the last two, and takes the check's state from the newest
    snapshot. It asks of both that they miss no check. What lies before, nobody uses."""

    def lying(store: TimeSeriesStore) -> None:
        log, rolls = log_of(store), itertools.count(1)
        roll = log.roll

        def lies_once(snapshot: Callable[[int], Snapshot]) -> bool:
            if next(rolls) != lies:
                return roll(snapshot)
            return roll(lambda lsn: damage(HOT_60_IDENTITY, snapshot(lsn)))

        vars(log)["roll"] = lies_once

    with DiskMedium(tmp_path, base_of) as medium, _opened(medium, {"hot": HOT_60}) as store:
        lying(store)
        for n in range(4):
            store.append(TEMP_A, AT + n, 62.0)  # and rolls
        starts = [one.start for one in log_of(store).segments()]
    assert len(starts) == 5
    if lies in refused:
        _refuses(tmp_path, starts[lies], HOT_60_IDENTITY, lambda m: _opened(m).close())
        _refuses(tmp_path, starts[lies], HOT_60_IDENTITY, verify_log)
    with DiskMedium(tmp_path, base_of, read_only=True) as medium:
        if lies not in refused:
            assert verify_log(medium).quarantined == ()
        else:
            with pytest.raises(WALCorrupted) as refusal:
                verify_log(medium)
            # Which of its two reads found it. The full one, which comes first, says nothing more.
            found_as_a_start = str(refusal.value).startswith("as a start reads it: ")
            assert found_as_a_start == (lies == 3)
    if lies not in refused:
        with DiskMedium(tmp_path, base_of) as medium, _opened(medium) as store:
            assert store.problems() == ()


# --- what comes near it, and is no damage ----------------------------------------------------


def _newest_snapshot(medium: MemoryMedium) -> Snapshot:
    log = LogWriter(copied(medium))
    try:
        snapshot, _ = log.recover()
    finally:
        log.close()
    assert snapshot is not None
    return snapshot


def _out(medium: MemoryMedium) -> list[str]:
    """The checks in force that the newest snapshot has no section of. The snapshot says why."""
    snapshot = _newest_snapshot(medium)
    without = [
        entry.event.identity
        for entry in snapshot.definitions.values()
        if entry.event.identity not in snapshot.checks
    ]
    said = [e.event.identity for e in snapshot.problems if holds(e, CheckQuarantined)]
    assert without == said
    return without


def _is_accepted(medium: MemoryMedium, out: list[str]) -> None:
    """A start runs all but `out`, the next one writes nothing, and `verify` finds no fault."""
    again = medium.crash()
    with _opened(again) as store:
        assert [problem.subject for problem in store.problems()] == out
    before = files(again)
    with _opened(again) as store:
        assert [problem.subject for problem in store.problems()] == out
    assert files(again) == before
    verify_log(again)


def _defined_by_hand(medium: MemoryMedium, definition: bytes) -> None:
    """Put in force by a record alone: what a start leaves that was killed right after it."""
    log = LogWriter(medium)
    try:
        for _ in log.recover()[1]:
            pass
        log.finish_recovery()
        append_reported(log, CheckDefined.of(definition, AT))
    finally:
        log.close()


@pytest.mark.parametrize("torn", [False, True], ids=["clean", "torn"])
@pytest.mark.parametrize("ill", ["cannot run", "raises"])
def test_no_cut_between_a_check_that_goes_out_and_its_quarantine_forgets_it(
    ill: str, *, torn: bool
) -> None:
    """A start and three batches, each of which rolls, killed at each of their writes: with
    bytes that cannot run, which the start finds, and with a check that raises at a sample."""
    rolled_since = 0
    for write in range(1, 100):
        medium = MemoryMedium()
        if ill == "cannot run":
            _opened(medium, {"hot": HOT_60}).close()
            _defined_by_hand(medium, OTHER_SEMANTICS)
            identity, kinds = OTHER_SEMANTICS_IDENTITY, Lives()
        else:
            _opened(medium, {"hot": HOT_60}).close()
            identity, kinds = HOT_60_IDENTITY, Lives(hot=[Raises])
        medium = medium.crash()
        medium.fail_after(write, torn=torn)
        try:
            with _opened(medium, check_of=kinds) as store:
                for n in range(3):
                    store.append(TEMP_A, AT + n, 62.0)
        except SimulatedCrash:
            done = False
        else:
            done = True
        medium = medium.crash()
        # The fact is in a snapshot or after the newest; or there is none yet, and then the
        # definition is after the newest snapshot or its section is in it.
        out = _out(medium)
        assert out in ([], [identity])
        rolled_since += out == [identity]
        with _opened(medium) as store:
            found = [problem.subject for problem in store.problems()]
        assert found in ([], [identity])
        assert found == [identity] or ill == "raises"  # it is well now, and no fact says no
        assert not out or found == out
        _is_accepted(medium, found)
        if done:
            break
    else:
        pytest.fail("never ran to its end")
    assert out == [identity]
    assert rolled_since > 1


def test_a_quarantine_whose_fact_retention_took_is_in_the_snapshot() -> None:
    medium, retention = MemoryMedium(), Retention(1_000)
    with _opened(medium, BOTH, Lives(hot=[Raises]), retention=retention) as store:
        store.append(TEMP_A, AT, 62.0)
        [problem] = store.problems()
    for now in (AT + 2_000, AT + 4_000, AT + 6_000):
        with _opened(medium, retention=retention, now=now) as store:
            store.append(TEMP_A, now, 62.0)
    assert _out(medium) == [HOT_60_IDENTITY]
    with _opened(medium, retention=retention, now=AT + 6_000) as store:
        assert problem.id < log_of(store).segments()[0].start
        assert store.problems() == (problem,)
    verify_log(medium)


@pytest.mark.parametrize("kinds", [[], [Raises]], ids=["well", "quarantined"])
@pytest.mark.parametrize("then", [{"hot": HOT_65}, {}], ids=["redefined", "removed"])
def test_a_version_that_ended_before_the_snapshot_is_not_missed_in_it(
    then: Mapping[str, bytes], kinds: list[type[Raises]]
) -> None:
    medium = MemoryMedium()
    with _opened(medium, {"hot": HOT_60}, Lives(hot=kinds)) as store:
        store.append(TEMP_A, AT, 62.0)
    with _opened(medium, then) as store:
        store.append(TEMP_A, AT + 1, 62.0)  # and rolls
    snapshot = _newest_snapshot(medium)
    assert HOT_60_IDENTITY not in snapshot.checks
    assert list(snapshot.checks) == ([HOT_65_IDENTITY] if then else [])
    assert _out(medium) == []
    _is_accepted(medium, [])
