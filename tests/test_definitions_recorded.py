"""A start writes the definition of each check it runs, before the config that lists it
(docs/adr/0085), and holds it for as long as the check is in force.

The definitions and their identities are written by hand (tests/check_facts.py). What the
log and the audit hold is read back from their bytes by tests/definitions_kept.py.
"""

import json
from collections.abc import Callable, Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import Any, override

import pytest

from gregoreo.facts.domain import ConfigApplied, Labels, Recorded
from gregoreo.facts.domain.audit import Audited, CheckDefinedEntry, ConfigEntry
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks import check as check_module
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.series import Sample
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.medium import Medium, MemoryMedium, SimulatedCrash
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests.check_facts import (
    AT,
    CPU_80,
    CPU_80_IDENTITY,
    CPU_90,
    CPU_90_IDENTITY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept, cpu, up
from tests.medium_tools import files, segments, snapshot_of
from tests.stores import copied, holds, open_disk_store, open_test_store, quarantined_check
from tests.test_retention import Clock

# A record's header is 17 bytes, and before the definition there are 11: `UP` has 145 bytes,
# each of the other two 156.
UP_RECORD = 17 + 11 + 145
CPU_RECORD = 17 + 11 + 156

SERIES = {"__name__": "up", "job": "node"}


def _start(
    medium: Medium, *checks: Any, at: int | Callable[[], int] = AT, **options: Any
) -> TimeSeriesStore:
    return open_test_store(medium, checks, None, at if callable(at) else lambda: at, **options)


def _started(medium: Medium, *checks: Any, at: int = AT, **options: Any) -> None:
    _start(medium, *checks, at=at, **options).close()


def _config(*identities: str, at: int = AT) -> ConfigApplied:
    return ConfigApplied("", identities, at)


def _events(facts: Sequence[Recorded[Any]]) -> list[Any]:
    return [entry.event for entry in facts]


def _tree(directory: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for p in sorted(directory.rglob("*")) if p.is_file()}


# --- what a start writes --------------------------------------------------------------------


def test_a_first_start_writes_the_definition_and_then_its_config(tmp_path: Path) -> None:
    open_disk_store(tmp_path, [up()], clock=lambda: AT).close()
    with DiskMedium(tmp_path, base_of) as medium:
        kept = Kept.of(medium)
    defined, applied = CheckDefined.of(UP, AT), _config("up@e1b2d5cd41b197ca")
    assert _events(kept.facts) == [defined, applied]
    lsn = kept.facts[0].lsn
    assert kept.facts[1].lsn == lsn + UP_RECORD
    assert kept.audit == [CheckDefinedEntry(lsn, defined), ConfigEntry(lsn + UP_RECORD, applied)]


def test_a_second_start_with_the_same_checks_writes_nothing(tmp_path: Path) -> None:
    open_disk_store(tmp_path, [up(), cpu(90.0)], clock=lambda: AT).close()
    before = _tree(tmp_path)
    open_disk_store(tmp_path, [cpu(90.0), up()], clock=lambda: AT + 1).close()
    assert _tree(tmp_path) == before


def test_a_changed_check_is_defined_again_and_the_old_definition_stays_in_the_audit(
    tmp_path: Path,
) -> None:
    open_disk_store(tmp_path, [cpu(90.0)], clock=lambda: AT).close()
    with open_disk_store(tmp_path, [cpu(80.0)], clock=lambda: AT + 1) as store:
        in_force = store.snapshot(1 << 40).definitions
    with DiskMedium(tmp_path, base_of) as medium:
        kept = Kept.of(medium)
    assert _events(kept.facts) == [
        CheckDefined.of(CPU_90, AT),
        _config(CPU_90_IDENTITY),
        CheckDefined.of(CPU_80, AT + 1),
        _config(CPU_80_IDENTITY, at=AT + 1),
    ]
    assert kept.audited == kept.facts
    assert in_force == {CPU_80_IDENTITY: kept.facts[2]}


@pytest.mark.parametrize("turned", [False, True])
def test_two_checks_are_defined_in_the_order_of_their_identities(*, turned: bool) -> None:
    medium = MemoryMedium()
    _started(medium, *([up(), cpu(90.0)] if turned else [cpu(90.0), up()]))
    kept = Kept.of(medium)
    assert _events(kept.facts) == [
        CheckDefined.of(CPU_90, AT),
        CheckDefined.of(UP, AT),
        _config(CPU_90_IDENTITY, UP_IDENTITY),
    ]
    first = kept.facts[0].lsn
    assert [entry.lsn - first for entry in kept.facts] == [0, CPU_RECORD, CPU_RECORD + UP_RECORD]


def test_the_order_is_by_identity_and_not_by_name() -> None:
    # `a` is a name before `a-b`, and `-` comes before `@`: by identity they turn round, as
    # they stand in the config's list.
    medium = MemoryMedium()
    _started(medium, Check("a", {}, 1.0), Check("a-b", {}, 1.0))
    *defined, applied = _events(Kept.of(medium).facts)
    assert [event.check for event in defined] == ["a-b", "a"]
    assert [event.identity for event in defined] == list(applied.identities)


def test_a_check_added_beside_another_is_the_only_one_defined() -> None:
    medium = MemoryMedium()
    _started(medium, up())
    _started(medium, up(), cpu(90.0), at=AT + 1)
    assert _events(Kept.of(medium).facts)[2:] == [
        CheckDefined.of(CPU_90, AT + 1),
        _config(CPU_90_IDENTITY, UP_IDENTITY, at=AT + 1),
    ]


def test_a_check_that_went_and_came_back_is_defined_again() -> None:
    medium = MemoryMedium()
    _started(medium, up())
    _started(medium, at=AT + 1)
    with _start(medium, up(), at=AT + 2) as store:
        in_force = store.snapshot(1 << 40).definitions
    kept = Kept.of(medium)
    assert _events(kept.facts) == [
        CheckDefined.of(UP, AT),
        _config(UP_IDENTITY),
        _config(at=AT + 1),
        CheckDefined.of(UP, AT + 2),
        _config(UP_IDENTITY, at=AT + 2),
    ]
    assert kept.audited == kept.facts
    assert in_force == {UP_IDENTITY: kept.facts[3]}


def test_a_check_changed_there_and_back_is_defined_three_times() -> None:
    medium = MemoryMedium()
    for step, threshold in enumerate([90.0, 80.0, 90.0]):
        _started(medium, up(), cpu(threshold), at=AT + step)
    kept = Kept.of(medium)
    defined = [event for event in _events(kept.facts) if isinstance(event, CheckDefined)]
    assert defined == [
        CheckDefined.of(CPU_90, AT),
        CheckDefined.of(UP, AT),
        CheckDefined.of(CPU_80, AT + 1),
        CheckDefined.of(CPU_90, AT + 2),
    ]
    assert kept.audited == kept.facts
    before = files(medium)
    with _start(medium, up(), cpu(90.0), at=AT + 3) as store:
        in_force = store.snapshot(1 << 40).definitions
    assert files(medium) == before
    # `up` never left: its first record is still the one that defines it.
    assert {name: entry.event.at for name, entry in in_force.items()} == {
        UP_IDENTITY: AT,
        CPU_90_IDENTITY: AT + 2,
    }


def test_a_start_without_checks_writes_no_definition() -> None:
    medium = MemoryMedium()
    _started(medium)
    kept = Kept.of(medium)
    assert (kept.facts, kept.audit) == ([], [])


class _Raises(Check):
    """Raises at every sample."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        raise ValueError("no sample is good enough")


def test_a_check_quarantined_while_it_warms_up_is_defined_too() -> None:
    # The config lists it, so what the config lists must be there to read.
    medium = MemoryMedium()
    with _start(medium) as store:
        store.append(SERIES, AT, 1.0)
    with _start(medium, _Raises("up", {"__name__": "up"}, 0.5), at=AT + 1) as store:
        assert [quarantined_check(q).identity for q in store.quarantined] == [UP_IDENTITY]
        assert list(store.snapshot(1 << 40).definitions) == [UP_IDENTITY]
    kept = Kept.of(medium)
    assert _events(kept.facts) == [
        CheckDefined.of(UP, AT + 1),
        _config(UP_IDENTITY, at=AT + 1),
    ]


class _Told:
    """A deciding projection that is no `Check`: it has an identity and decides nothing."""

    name, version, identity = "told", "1", "told@1"

    def __init__(self) -> None:
        self.events: list[Any] = []

    def wants(self, labels: Labels) -> bool:
        return labels.pairs == ()  # no series is without labels

    def apply(self, entry: Recorded[Any]) -> None:
        self.events.append(entry.event)

    def drain(self) -> list[Any]:
        return []

    def decided(self) -> list[Any]:
        return []

    def scratchpad(self) -> Any:
        raise AssertionError("it wants no series, so it decides nothing")

    def alerts(self) -> list[Any]:
        return []


def test_a_deciding_projection_that_is_no_check_gets_no_definition() -> None:
    medium = MemoryMedium()
    with _start(medium, _Told(), up()) as store:
        in_force = store.snapshot(1 << 40).definitions
    kept = Kept.of(medium)
    assert _events(kept.facts) == [CheckDefined.of(UP, AT), _config("told@1", UP_IDENTITY)]
    assert list(in_force) == [UP_IDENTITY]


class _Plain:
    """A plain projection, told every fact."""

    def __init__(self) -> None:
        self.told: list[Recorded[Any]] = []

    def apply(self, entry: Recorded[Any]) -> None:
        self.told.append(entry)


def test_a_projection_is_told_of_a_definition_live_as_on_replay() -> None:
    medium = MemoryMedium()
    live, replayed = _Plain(), _Plain()
    _started(medium, up(), live)
    _started(medium, up(), replayed)
    assert live.told == Kept.of(medium).facts
    assert replayed.told == live.told


# --- a check that is refused ------------------------------------------------------------------


class _NineNames(Check):
    """A check no definition can say: `check_of` takes eight names of `independent_by`."""

    @override
    def definition(self) -> Any:
        return {**super().definition(), "independent_by": [f"n{n}" for n in range(9)]}


@pytest.mark.parametrize("with_another", [False, True])
def test_a_check_ingest_would_not_accept_refuses_the_start_and_writes_nothing(
    *, with_another: bool
) -> None:
    # A log a crash left: a torn tail, which any start that goes on cuts. And another check
    # to define, whose identity comes first: a refusal met only at its turn is too late.
    medium = MemoryMedium()
    with _start(medium, up()) as store:
        store.append(SERIES, AT, 1.0)
    medium = medium.crash()
    medium.tear(segments(medium)[-1])
    before = files(medium)
    others = [cpu(90.0)] if with_another else []
    with pytest.raises(ValueError, match="independent_by"):
        _start(medium, *others, _NineNames("up", {"__name__": "up"}, 0.5), at=AT + 1)
    assert files(medium) == before
    # The refusal was the check's alone: the log is as good as it was.
    with _start(medium, up(), at=AT + 2) as store:
        assert list(store.snapshot(1 << 40).definitions) == [UP_IDENTITY]


def test_a_check_ingest_would_not_accept_makes_no_log() -> None:
    medium = MemoryMedium()
    with pytest.raises(ValueError, match="independent_by"):
        _start(medium, _NineNames("up", {"__name__": "up"}, 0.5))
    assert files(medium) == {}


# --- a log that has no definition, or one of another release ----------------------------------


def _write(medium: Medium, *events: Any) -> None:
    """These facts at the end of the log and in its audit, as the writer of another release."""
    log = LogWriter(medium)
    try:
        list(log.recover()[1])
        log.finish_recovery()
        for event in events:
            [entry] = log.append(event)
            log.audit([Audited(entry.lsn, entry.event)])
    finally:
        log.close()


def test_a_log_whose_config_has_no_definitions_gets_them_and_no_second_config() -> None:
    medium = MemoryMedium()
    _write(medium, _config(CPU_90_IDENTITY, UP_IDENTITY))
    with _start(medium, up(), cpu(90.0), at=AT + 1) as store:
        in_force = store.snapshot(1 << 40).definitions
    kept = Kept.of(medium)
    assert _events(kept.facts) == [
        _config(CPU_90_IDENTITY, UP_IDENTITY),
        CheckDefined.of(CPU_90, AT + 1),
        CheckDefined.of(UP, AT + 1),
    ]
    assert kept.audited == kept.facts
    assert in_force == {CPU_90_IDENTITY: kept.facts[1], UP_IDENTITY: kept.facts[2]}
    before = files(medium)
    _started(medium, up(), cpu(90.0), at=AT + 2)
    assert files(medium) == before


def test_a_check_that_leaves_a_log_without_definitions_needs_none() -> None:
    medium = MemoryMedium()
    _write(medium, _config(CPU_90_IDENTITY, UP_IDENTITY))
    _started(medium, up(), at=AT + 1)
    assert _events(Kept.of(medium).facts)[1:] == [
        CheckDefined.of(UP, AT + 1),
        _config(UP_IDENTITY, at=AT + 1),
    ]


def _has_segments(medium: MemoryMedium, count: int) -> bool:
    return len(segments(medium)) >= count


def _rolled(
    store: TimeSeriesStore, clock: Clock, until: Callable[[], bool], step: int = 1_000
) -> None:
    for _ in range(400):
        if until():
            return
        clock.now += step
        store.append(SERIES, clock.now, 0.25)
        store.roll_and_retain()
    raise AssertionError("400 samples were not enough")


def test_a_definition_of_another_semantics_does_not_stand_for_the_check_of_the_config() -> None:
    # An older release defined its `up` by rules nobody here knows. The config's `up` is
    # another check, though they share the name.
    medium = MemoryMedium()
    _write(medium, CheckDefined.of(OTHER_SEMANTICS, AT), _config(OTHER_SEMANTICS_IDENTITY))
    with _start(medium, up(), at=AT + 1) as store:
        in_force = store.snapshot(1 << 40).definitions
    kept = Kept.of(medium)
    assert _events(kept.facts)[2:] == [
        CheckDefined.of(UP, AT + 1),
        _config(UP_IDENTITY, at=AT + 1),
    ]
    assert in_force == {UP_IDENTITY: kept.facts[2]}
    assert _events(kept.audited)[0] == CheckDefined.of(OTHER_SEMANTICS, AT)


def test_a_snapshot_with_a_definition_of_another_semantics_gives_way_to_the_check_of_the_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The same check, by a release whose rules have number 2, and its log has rolled: the
    # definition comes from the snapshot. sha256 of `UP` with 2 for 1, by hand.
    other, other_identity = UP.replace(b'"semantics":1', b'"semantics":2'), "up@2be3050b576fb57c"
    medium, clock = MemoryMedium(), Clock(AT)
    with monkeypatch.context() as release:
        release.setattr(check_module, "EVALUATION_SEMANTICS", 2)
        with _start(medium, up(), at=clock, segment_size=1_024) as store:
            _rolled(store, clock, lambda: len(segments(medium)) > 3)
    held = snapshot_of(medium, segments(medium)[-1]).definitions
    assert {name: entry.event for name, entry in held.items()} == {
        other_identity: CheckDefined.of(other, AT)
    }
    clock.now += 1
    with _start(medium, up(), at=clock, segment_size=1_024) as store:
        in_force = store.snapshot(1 << 40).definitions
        _rolled(store, clock, lambda: len(segments(medium)) > 5)
    kept = Kept.of(medium)
    *_, defined, applied = kept.facts
    assert isinstance(defined.event, CheckDefined)
    assert defined.event.definition == UP
    assert isinstance(applied.event, ConfigApplied)
    assert applied.event.identities == (UP_IDENTITY,)
    assert in_force == {UP_IDENTITY: defined}
    assert snapshot_of(medium, segments(medium)[-1]).definitions == in_force


# --- the snapshots, and retention -------------------------------------------------------------


def test_a_snapshot_holds_the_definitions_in_force_with_their_first_lsn() -> None:
    medium, clock = MemoryMedium(), Clock(AT)
    for _ in range(3):  # restarted on the way: the LSN is the record's, not the start's
        with _start(medium, up(), cpu(90.0), at=clock, segment_size=1_024) as store:
            more = len(segments(medium)) + 2
            _rolled(store, clock, partial(_has_segments, medium, more))
    [cpu_defined, up_defined, _] = Kept.of(medium).facts
    assert up_defined.lsn == cpu_defined.lsn + CPU_RECORD  # each its own, of one start
    first, *later = segments(medium)
    assert len(later) >= 6
    assert snapshot_of(medium, first).definitions == {}
    for name in later:
        assert snapshot_of(medium, name).definitions == {
            CPU_90_IDENTITY: cpu_defined,
            UP_IDENTITY: up_defined,
        }, name


def test_a_snapshot_leaves_out_a_definition_no_config_lists_yet() -> None:
    # Its config was never written: a crash, and the next start had no such check.
    medium, clock = MemoryMedium(), Clock(AT)
    _write(medium, CheckDefined.of(CPU_90, AT))
    with _start(medium, up(), at=clock, segment_size=1_024) as store:
        assert list(store.snapshot(1 << 40).definitions) == [UP_IDENTITY]
        _rolled(store, clock, lambda: len(segments(medium)) > 1)
    assert list(snapshot_of(medium, segments(medium)[-1]).definitions) == [UP_IDENTITY]


def test_a_definition_lost_at_a_roll_is_written_again_and_outlives_retention() -> None:
    # `up` runs. A start that adds `cpu_high` dies after its definition, the operator takes
    # the check back, the log rolls, and the check comes after all. The lone record is still
    # in the hot tail, but no snapshot holds it, so it would go with its segment and leave a
    # config that lists what nothing defines.
    medium, clock = MemoryMedium(), Clock(AT)
    options: dict[str, Any] = {"segment_size": 512, "retention": Retention(5_000)}
    _started(medium, up(), **options)
    medium.fail_after(3)  # the definition in the log and in the audit, then the config
    with pytest.raises(SimulatedCrash):
        _start(medium, up(), cpu(90.0), at=AT + 1, **options)
    medium = medium.crash()
    lone = Kept.of(medium).facts[-1]
    assert lone.event == CheckDefined.of(CPU_90, AT + 1)
    before = files(medium)
    with _start(medium, up(), at=clock, **options) as store:
        assert files(medium) == before  # its config is the one in force
        _rolled(store, clock, partial(_has_segments, medium, 2))
    assert lone in Kept.of(medium).facts
    clock.now += 1
    with _start(medium, up(), cpu(90.0), at=clock, **options) as store:
        [*_, again, applied] = Kept.of(medium).facts
        assert again.event == CheckDefined.of(CPU_90, clock.now)
        assert applied.event == _config(CPU_90_IDENTITY, UP_IDENTITY, at=clock.now)
        live = store.snapshot(1 << 40).definitions
        assert live[CPU_90_IDENTITY] == again
        with _start(copied(medium), up(), cpu(90.0), at=clock, **options) as restarted:
            assert restarted.snapshot(1 << 40).definitions == live
        active = segments(medium)[-1]
        _rolled(store, clock, lambda: not Kept.of(medium).facts)
    later = [name for name in segments(medium) if name > active]
    assert later
    for name in later:
        assert snapshot_of(medium, name).definitions == live, name
    verify_log(medium, None)


@pytest.mark.parametrize("changed", [False, True], ids=["as defined", "changed before the roll"])
def test_a_restart_takes_each_definition_from_one_place(*, changed: bool) -> None:
    # The hot tail begins with a closed segment, whose records a restart reads, and the
    # snapshot after it says what they came to. Counting both would bring back what the
    # config dropped, or hold a record twice.
    medium, clock = MemoryMedium(), Clock(AT)
    _started(medium, up(), cpu(90.0))
    checks = [up(), cpu(80.0 if changed else 90.0)]
    with _start(medium, *checks, at=clock, segment_size=128) as store:
        _rolled(store, clock, partial(_has_segments, medium, 2))
        live = store.snapshot(1 << 40)
    facts = Kept.of(medium).facts
    # By hand: `cpu_high`, `up`, the config, and after the change `cpu_high` and its config.
    expected = {(CPU_80_IDENTITY if changed else CPU_90_IDENTITY): facts[3 if changed else 0]}
    expected[UP_IDENTITY] = facts[1]
    assert live.definitions == expected
    before = files(medium)
    with _start(medium, *checks, at=clock, segment_size=128) as store:
        assert store.snapshot(1 << 40) == live
    assert files(medium) == before
    clock.now += 1
    # Asked for again, a definition that was dropped is written again though its record is read.
    with _start(medium, up(), cpu(90.0), at=clock) as store:
        held = store.snapshot(1 << 40).definitions[CPU_90_IDENTITY]
    assert held.event.at == (clock.now if changed else AT)


def test_a_start_never_rolls_between_a_definition_and_its_config() -> None:
    # Each write here is over the size of a segment, and so is what the log held before.
    medium = MemoryMedium()
    for step, checks in enumerate([[up()], [up(), cpu(90.0)], [up(), cpu(80.0)]]):
        _started(medium, *checks, at=AT + step, segment_size=1)
        assert len(segments(medium)) == 1
    clock = Clock(AT + 10)
    with _start(medium, cpu(80.0), at=clock, segment_size=1) as store:
        _rolled(store, clock, partial(_has_segments, medium, 4))
    before = segments(medium)
    clock.now += 1
    _started(medium, up(), cpu(90.0), at=clock.now, segment_size=1)
    assert segments(medium) == before
    kept = Kept.of(medium)
    assert [entry.lsn >= kept.heads[-1] for entry in kept.facts[-3:]] == [True] * 3
    assert kept.undefined == []


def _past_retention() -> tuple[MemoryMedium, Clock, Recorded[Any], dict[str, Any]]:
    """`up` defined, and its record deleted with its segment: the medium, the clock, the
    record as it was, and the options of the store."""
    medium, clock = MemoryMedium(), Clock(AT)
    options: dict[str, Any] = {"segment_size": 1_024, "retention": Retention(5_000)}
    with _start(medium, up(), at=clock, **options) as store:
        [defined, _] = Kept.of(medium).facts
        _rolled(store, clock, lambda: not Kept.of(medium).facts)
        assert store.snapshot(1 << 40).definitions == {UP_IDENTITY: defined}
    return medium, clock, defined, options


def test_a_definition_older_than_retention_is_still_in_force() -> None:
    medium, clock, defined, options = _past_retention()
    kept = Kept.of(medium)
    assert kept.first.definitions == {UP_IDENTITY: defined}
    assert kept.audited[0] == defined
    before = files(medium)
    with _start(medium, up(), at=clock, **options) as store:
        assert store.snapshot(1 << 40).definitions == {UP_IDENTITY: defined}
    assert files(medium) == before


def test_a_check_removed_and_defined_again_after_its_definition_went_with_retention() -> None:
    medium, clock, defined, options = _past_retention()
    _started(medium, at=clock.now + 1, **options)
    clock.now += 2
    with _start(medium, up(), at=clock, **options) as store:
        [_, again, _] = Kept.of(medium).facts
        assert store.snapshot(1 << 40).definitions == {UP_IDENTITY: again}
        active = segments(medium)[-1]
        _rolled(store, clock, lambda: segments(medium)[-1] != active)
    kept = Kept.of(medium)
    assert _events(kept.facts) == [
        _config(at=again.event.at - 1),
        CheckDefined.of(UP, again.event.at),
        _config(UP_IDENTITY, at=again.event.at),
    ]
    assert snapshot_of(medium, segments(medium)[-1]).definitions == {UP_IDENTITY: again}
    assert [entry for entry in kept.audited if isinstance(entry.event, CheckDefined)] == [
        defined,
        again,
    ]


# --- what it costs ----------------------------------------------------------------------------


@pytest.fixture
def parsed(monkeypatch: pytest.MonkeyPatch) -> list[bytes]:
    """Every definition given to the JSON parser from here on. Counted where the standard
    library takes it: a parse is what a definition costs a start, whoever asks for it."""
    given: list[bytes] = []
    real = json.loads

    def loads(data: Any, *args: Any, **kwargs: Any) -> Any:
        raw = data.encode() if isinstance(data, str) else bytes(data)
        if b'"semantics"' in raw:
            given.append(raw)
        return real(data, *args, **kwargs)

    monkeypatch.setattr(json, "loads", loads)
    return given


# Of one definition. A first start: once to see that it may be written, twice to make the
# fact, which reads its name and then checks itself. The next start: that once, and twice
# for each reading of the fact, of which the log has two (the pass that looks for
# quarantines, then the replay) and the audit one; a log that has rolled gives it by its
# snapshots, read three times in all. Fewer is better, so these are ceilings.
@pytest.mark.parametrize(
    ("rolled", "first", "following"), [(False, 3, 7), (True, 3, 9)], ids=["one-segment", "rolled"]
)
def test_a_start_parses_each_definition_a_fixed_number_of_times(
    parsed: list[bytes], first: int, following: int, *, rolled: bool
) -> None:
    def parses(count: int) -> Mapping[str, int]:
        """How often each start parses one definition, the same for all `count` of them."""
        checks = [Check(f"c{n:03}", {"job": f"j{n}"}, 1.0) for n in range(count)]
        medium, clock = MemoryMedium(), Clock(AT)
        found = {}
        for start in ("first", "next"):
            parsed.clear()
            store = _start(medium, *checks, at=clock, segment_size=1_024)
            times = {parsed.count(one) for one in set(parsed)}
            assert len(set(parsed)) == count
            assert len(times) == 1, (start, times)
            found[start] = times.pop()
            with store:
                if rolled and start == "first":
                    _rolled(store, clock, lambda: len(segments(medium)) > 3)
        return found

    few = parses(3)
    assert parses(60) == few
    assert few["first"] <= first
    assert few["next"] <= following


def test_each_of_300_checks_is_defined_over_two_rolls_and_a_restart() -> None:
    checks = [Check(f"c{n:03}", {"job": "api"}, float(n)) for n in range(300)]
    medium, clock = MemoryMedium(), Clock(AT)
    with _start(medium, *checks, at=clock, segment_size=1) as store:
        written = {
            entry.event.check: entry
            for entry in Kept.of(medium).facts
            if holds(entry, CheckDefined)
        }
        _rolled(store, clock, partial(_has_segments, medium, 3))
        live = store.snapshot(1 << 40).definitions
    assert sorted(written) == [f"c{n:03}" for n in range(300)]
    assert len({entry.lsn for entry in written.values()}) == 300
    for name in segments(medium)[1:]:
        found = snapshot_of(medium, name).definitions
        assert {entry.event.check: entry for entry in found.values()} == written, name
        assert found == live
    before = files(medium)
    with _start(medium, *checks, at=clock, segment_size=1) as store:
        assert files(medium) == before
        assert store.snapshot(1 << 40).definitions == live
        _rolled(store, clock, partial(_has_segments, medium, 4))
    assert snapshot_of(medium, segments(medium)[-1]).definitions == live
    kept = Kept.of(medium)
    assert kept.in_force == kept.in_force_by_audit == live
    assert kept.undefined == []
    verify_log(medium, None)


@pytest.mark.parametrize(
    ("count", "length", "payloads"),
    # 100 of 126 bytes each are far under a payload of 65,536. Of ten with a value of 15,800
    # bytes the definitions alone are 159,250 bytes: three payloads.
    [(2, 1, 1), (100, 1, 1), (10, 15_800, 3)],
)
def test_a_roll_writes_no_more_payloads_than_its_definitions_fill(
    count: int, length: int, payloads: int
) -> None:
    checks = [Check(f"c{n:03}", {"job": "j" * length}, 1.0) for n in range(count)]
    medium, clock = MemoryMedium(), Clock(AT)
    with _start(medium, *checks, at=clock, segment_size=1) as store:
        _rolled(store, clock, partial(_has_segments, medium, 3))
    for name in segments(medium)[1:]:
        assert len(snapshot_of(medium, name).definitions) == count
        kinds = [entry[1] for entry in medium.content(name) if isinstance(entry, tuple)]
        assert kinds.count(RecordType.SNAPSHOT) == payloads
