"""The newest end: the LSN of the last fact that ended an entity, 0 before the first
(docs/adr/0087).

Whoever reports a bundle read the log up to some LSN, and what ended after it they have not
seen. The answer has to be there after a restart and once retention deleted the removal's
record, so it is in the snapshot, and moved by one place in the domain, live and at a replay.
"""

from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import pytest

from gregoreo.facts.domain import CheckDefined, CheckRemoved, Recorded
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.domain.defined_checks import DefinedChecks, IllegalFact
from gregoreo.verify import verify_log
from tests.check_facts import (
    AT,
    HOT_60,
    NEW,
    NEW_IDENTITY,
    OTHER_SEMANTICS,
    OTHER_SEMANTICS_IDENTITY,
    UP,
    UP_07,
    UP_IDENTITY,
)
from tests.definitions_kept import Kept, cpu, up
from tests.medium_tools import files, segments, snapshot_of
from tests.stores import copied, open_test_store
from tests.test_retention import Clock

if TYPE_CHECKING:
    from gregoreo.ingest.domain.reported import Reported


def _reported() -> tuple[Reported, DefinedChecks]:
    from gregoreo.ingest.domain.reported import Reported

    checks = DefinedChecks()
    return Reported({"check": checks}), checks


def _defined(definition: bytes, lsn: int, *cited: int) -> Recorded[CheckDefined]:
    return Recorded(lsn, CheckDefined.of(definition, AT), context=cited)


def _removed(identity: str, lsn: int, cited: int) -> Recorded[CheckRemoved]:
    check, version = identity.split("@")
    return Recorded(lsn, CheckRemoved(check, version, AT), context=(cited,))


# --- the domain ------------------------------------------------------------------------------


def test_a_removal_is_the_newest_end_and_no_definition_is() -> None:
    reported, checks = _reported()
    assert reported.newest_end == 0
    reported.apply(_defined(UP, 300))
    reported.apply(_defined(NEW, 700))
    reported.apply(_defined(UP_07, 1178, 300))  # a redefinition ends no name
    assert reported.newest_end == 0
    reported.apply(_removed(NEW_IDENTITY, 1339, 700))
    assert reported.newest_end == 1339
    reported.apply(_defined(NEW, 1500))  # nor does the name's next life undo the end
    reported.apply(_defined(UP, 1700, 1178))
    assert reported.newest_end == 1339
    reported.apply(_removed(UP_IDENTITY, 1900, 1700))
    assert reported.newest_end == 1900
    # Each went on to the lifecycle of its entity, whole.
    assert checks.snapshot() == {"new": _defined(NEW, 1500)}


def test_a_definition_of_any_semantics_ends_like_any() -> None:
    reported, _ = _reported()
    reported.apply(_defined(OTHER_SEMANTICS, 300))
    reported.apply(_removed(OTHER_SEMANTICS_IDENTITY, 500, 300))
    assert reported.newest_end == 500


def test_what_was_restored_goes_on() -> None:
    reported, checks = _reported()
    checks.restore({"up": _defined(UP, 300), "new": _defined(NEW, 700)})
    reported.restore(1200)
    assert reported.newest_end == 1200
    reported.apply(_defined(HOT_60, 1300))
    assert reported.newest_end == 1200
    reported.apply(_removed(NEW_IDENTITY, 1339, 700))
    assert reported.newest_end == 1339
    reported.restore(0)
    assert reported.newest_end == 0


@pytest.mark.parametrize("lsn", [900, 1199, 1200])
def test_a_removal_that_is_not_after_the_newest_end_is_illegal(lsn: int) -> None:
    """The log hands its facts over in order, so one of them is damage, or the end is."""
    reported, checks = _reported()
    checks.restore({"up": _defined(UP, 300)})
    reported.restore(1200)
    said = rf"{UP_IDENTITY}\b.*\b{lsn}\b.*\b1200\b"
    with pytest.raises(IllegalFact, match=said):
        reported.apply(_removed(UP_IDENTITY, lsn, 300))
    assert (reported.newest_end, checks.snapshot()) == (1200, {"up": _defined(UP, 300)})
    reported.apply(_removed(UP_IDENTITY, 1201, 300))
    assert (reported.newest_end, checks.snapshot()) == (1201, {})


REFUSED: dict[str, Callable[[], Recorded[Any]]] = {
    "a removal of what is not defined": lambda: _removed(NEW_IDENTITY, 1339, 700),
    "a removal that cites another fact": lambda: _removed(UP_IDENTITY, 1339, 301),
    "a definition in force": lambda: _defined(UP, 1339, 300),
}


@pytest.mark.parametrize("case", REFUSED)
def test_a_fact_its_lifecycle_refuses_moves_nothing(case: str) -> None:
    reported, checks = _reported()
    reported.apply(_defined(UP, 300))
    with pytest.raises(IllegalFact):
        reported.apply(REFUSED[case]())
    assert (reported.newest_end, checks.snapshot()) == (0, {"up": _defined(UP, 300)})


# --- the store -------------------------------------------------------------------------------


def _snapshots(medium: MemoryMedium) -> list[Snapshot]:
    """Those at the heads of the segments, the oldest retained first."""
    return [snapshot_of(medium, name) for name in segments(medium)]


def _start(medium: MemoryMedium, clock: Clock, *checks: Check, ttl_ms: int = 5_000) -> Any:
    return open_test_store(
        medium, list(checks), None, clock, segment_size=512, retention=Retention(ttl_ms)
    )


def _go_on(store: Any, clock: Clock, until: Callable[[], bool]) -> None:
    for _ in range(400):
        if until():
            return
        clock.now += 100
        store.append({"__name__": "other"}, clock.now, 0.1)
        store.roll_and_retain()
    raise AssertionError("400 samples were not enough")


def _last_removal(medium: MemoryMedium) -> int:
    """By the bytes of the log, where it is retained."""
    return Kept.of(medium).facts[-1].lsn


def test_a_removal_is_the_newest_end_of_every_later_snapshot_and_past_retention() -> None:
    medium, clock = MemoryMedium(), Clock(AT)
    with _start(medium, clock, up(), cpu(90.0)) as store:
        _go_on(store, clock, lambda: len(segments(medium)) > 2)
        assert store.snapshot(1 << 40).newest_end == 0
    before = len(segments(medium))
    with _start(medium, clock, up()) as store:
        removal = Kept.of(medium).facts[-1]
        assert isinstance(removal.event, CheckRemoved)
        assert store.snapshot(1 << 40).newest_end == removal.lsn
        _go_on(store, clock, lambda: len(segments(medium)) > before + 2)
        assert [one.newest_end for one in _snapshots(medium)] == [0] * before + [removal.lsn] * 3
    # Three starts on, a definition replaced on the way, and the record long deleted.
    for threshold in (80.0, 70.0, 60.0):
        with _start(medium, clock, up(), Check("hot", {"__name__": "temp"}, threshold)) as store:
            assert store.snapshot(1 << 40).newest_end == removal.lsn
            _go_on(store, clock, lambda: _snapshots(medium)[0].newest_end == removal.lsn)
            assert store.snapshot(1 << 40).newest_end == removal.lsn
    assert Kept.of(medium).first.lsn > removal.lsn
    assert {one.newest_end for one in _snapshots(medium)} == {removal.lsn}
    verify_log(medium, None)
    # The next removal takes its place.
    with _start(medium, clock, up()) as store:
        later = _last_removal(medium)
        assert store.snapshot(1 << 40).newest_end == later > removal.lsn


def test_of_the_removals_of_one_start_the_last_is_the_newest_end() -> None:
    medium, clock = MemoryMedium(), Clock(AT)
    with _start(medium, clock, up(), cpu(90.0)):
        pass
    # Then a definition behind both: the end is no more the last fact of the log.
    with _start(medium, clock, Check("a", {}, 1.0)) as store:
        found = store.snapshot(1 << 40).newest_end
    *_, first, second, defined = Kept.of(medium).facts
    assert [type(one.event) for one in (first, second, defined)] == [
        CheckRemoved,
        CheckRemoved,
        CheckDefined,
    ]
    assert first.lsn < found == second.lsn < defined.lsn


def test_a_store_that_never_removed_anything_has_none() -> None:
    medium, clock = MemoryMedium(), Clock(AT)
    for threshold in (90.0, 80.0):  # redefined on the way
        with _start(medium, clock, up(), cpu(threshold)) as store:

            def rolled(more_than: int = len(segments(medium)) + 1) -> bool:
                return len(segments(medium)) > more_than

            _go_on(store, clock, rolled)
            assert store.snapshot(1 << 40).newest_end == 0
    assert {one.newest_end for one in _snapshots(medium)} == {0}


def test_a_restart_that_replays_the_removal_ends_where_the_snapshot_after_it_says() -> None:
    # The hot tail's first segment holds the removal, and the snapshot after it says it too.
    medium, clock = MemoryMedium(), Clock(AT)
    with _start(medium, clock, up(), cpu(90.0)):
        pass
    with _start(medium, clock, up()) as store:
        _go_on(store, clock, lambda: len(segments(medium)) == 2)
        live = store.snapshot(1 << 40)
    assert [one.newest_end for one in _snapshots(medium)] == [0, _last_removal(medium)]
    before = files(medium)
    with _start(copied(medium), clock, up()) as store:
        assert store.snapshot(1 << 40) == live
    assert files(medium) == before
