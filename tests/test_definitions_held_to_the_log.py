"""A snapshot's definitions are what the log before it says (docs/adr/0085, docs/adr/0086).

The bytes of a snapshot can be sound and wrong: written by a store with a fault, their CRC and
the chain are right. Once retention has deleted the segments before it, such a snapshot is what
every start and every reader begins with, and nothing is left to contradict it. So each reading
of the log folds its facts from the first snapshot it reads, and holds every later one to that.

What stays unseen has its tests too: the first snapshot of a reading is taken at its word. That
is the oldest one retained for `verify`, and the one of the newest closed segment for a start.
"""

import dataclasses
import re
from collections.abc import Callable, Collection
from functools import partial
from typing import NamedTuple

import pytest

from gregoreo.facts.domain import DeliveryRestored
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_80, CPU_90, UP
from tests.definition_lies import ESCAPED_NAME, LIES
from tests.definitions_in_force import (
    Definitions,
    Fact,
    Gone,
    InForce,
    append_fact,
    snapshot_at,
    state_of,
)
from tests.definitions_section import identity_of
from tests.log_tools import compact, delete_first, recovered, refused_as_found, verify_refuses
from tests.medium_tools import files
from tests.stores import copied

type Lie = Callable[[Definitions], Definitions | None]


class Written(NamedTuple):
    medium: MemoryMedium
    starts: list[int]  # five: four closed segments, the last two read by a start, and the active
    truth: Definitions


# Two definitions in force, one of them in the place of another, then a segment each of facts that are no check's. Nothing in the active one.
FACTS: list[list[Fact]] = [
    [(CPU_80, AT), (UP, AT), (CPU_90, AT + 1)],
    [DeliveryRestored(AT + 2)],
    [DeliveryRestored(AT + 3)],
    [DeliveryRestored(AT + 4)],
]


def _write(lie: Lie, lied: Collection[int]) -> Written:
    """The log of `FACTS`, a roll after each, where the snapshot of each segment whose number
    is in `lied` is a lie; the writer's own state stays right."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    for number, facts in enumerate(FACTS, 1):
        for fact in facts:
            append_fact(log, live, fact)
        said: Definitions | None = lie(live.said()) if number in lied else live.said()
        assert said is not None
        assert log.roll(partial(snapshot_at, said=said))
    starts = [s.start for s in log.segments()]
    log.close()
    return Written(m, starts, live.said())


def _names(start: int) -> str:
    """The refusal: the segment whose snapshot it is, and which part of it."""
    return rf"definitions in segment {start}'s snapshot disagrees? with the log"


def test_the_log_without_a_lie_is_read() -> None:
    m, starts, truth = _write(lambda said: said, ())
    assert len(starts) == 5
    assert state_of(m) == state_of(m, full_read=True) == truth
    before = files(m)
    verify_log(m, None)
    recovered(copied(m), full_read=True).close()
    recovered(copied(m)).close()
    assert files(m) == before


def _up_moved(said: Definitions) -> Definitions | None:
    entry = said["up"]
    return said | {"up": dataclasses.replace(entry, lsn=entry.lsn - 1)}


# The first name, in their order, of which the snapshot and the log say something else.
NOT_THE_FIRST = {
    "a definition the log never had": ESCAPED_NAME,
    "a first definition that replaced one": "up",
}
DIFFERS: dict[str, tuple[Lie, str]] = {
    name: (lie, NOT_THE_FIRST.get(name, "cpu_high")) for name, lie in LIES.items()
} | {"the second one, an LSN one byte lower": (_up_moved, "up")}


@pytest.mark.parametrize(("lie", "name"), DIFFERS.values(), ids=DIFFERS.keys())
def test_the_refusal_names_the_check_that_differs(lie: Lie, name: str) -> None:
    """And no other."""
    m, starts, truth = _write(lie, (4,))
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    said = str(refusal.value)
    assert [one for one in (*truth, ESCAPED_NAME) if repr(one) in said] == [name]


@pytest.mark.parametrize(
    ("lie", "name", "by"),
    [
        (LIES["an LSN one byte lower"], "cpu_high", -1),
        (LIES["an LSN one byte higher"], "cpu_high", 1),
        (_up_moved, "up", -1),
        (LIES["one definition missing"], "cpu_high", None),
    ],
    ids=["lower", "higher", "the second one", "missing"],
)
def test_the_refusal_tells_which_lsn_is_in_the_snapshot_and_which_in_the_log(
    lie: Lie, name: str, by: int | None
) -> None:
    # Told the other way round, it sends an operator to the side that is right.
    m, starts, truth = _write(lie, (4,))
    lsn = truth[name].lsn
    lied = "none" if by is None else lsn + by
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{lied}\b.* in the snapshot\b.*\b{lsn}\b.* in the log\b"
    assert re.search(sides, str(refusal.value)), refusal.value


def test_the_refusal_tells_what_was_replaced_by_each_side() -> None:
    # All else is the same on both sides, so a refusal without it would say that a thing
    # differs from itself.
    m, starts, truth = _write(LIES["what a definition replaced a byte lower"], (4,))
    [cited] = truth["cpu_high"].context
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{cited - 1}\b.* in the snapshot\b.*\b{cited}\b.* in the log\b"
    assert re.search(sides, str(refusal.value)), refusal.value


def test_the_refusal_tells_when_each_side_was_written() -> None:
    m, starts, truth = _write(LIES["another time"], (4,))
    at = next(iter(truth.values())).event.at
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{at ^ 1}\b.* in the snapshot\b.*\b{at}\b.* in the log\b"
    assert re.search(sides, str(refusal.value)), refusal.value


def test_the_refusal_tells_the_version_of_each_side() -> None:
    # The bytes alone part the two: the name, the LSN, the time and what was replaced are one.
    m, starts, truth = _write(LIES["another version of a check"], (4,))
    lied = LIES["another version of a check"](truth)
    assert lied is not None
    [in_snapshot, in_log] = [
        identity_of(said["cpu_high"].event.definition).partition("@")[2] for said in (lied, truth)
    ]
    assert in_snapshot != in_log
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{in_snapshot}\b.* in the snapshot\b.*\b{in_log}\b.* in the log\b"
    assert re.search(sides, str(refusal.value)), refusal.value


@pytest.mark.parametrize("number", [1, 2, 3, 4])
@pytest.mark.parametrize("lie", LIES)
def test_a_lie_in_any_snapshot_is_found_by_verify_and_a_full_read(lie: str, number: int) -> None:
    m, starts, _ = _write(LIES[lie], (number,))
    verify_refuses(m, _names(starts[number]))
    refused_as_found(m, _names(starts[number]), full_read=True)


@pytest.mark.parametrize("lie", LIES)
def test_a_start_finds_a_lie_in_the_newest_snapshot(lie: str) -> None:
    m, starts, _ = _write(LIES[lie], (4,))
    refused_as_found(m, _names(starts[4]))


@pytest.mark.parametrize("lie", LIES)
def test_a_start_begins_with_the_snapshot_of_its_first_segment(lie: str) -> None:
    """It is folded from, so a lie in it is found where the next snapshot contradicts it, and
    named there."""
    m, starts, _ = _write(LIES[lie], (3,))
    refused_as_found(m, _names(starts[4]))


@pytest.mark.parametrize("number", [1, 2])
@pytest.mark.parametrize("lie", LIES)
def test_a_start_does_not_see_a_lie_in_a_segment_it_does_not_read(lie: str, number: int) -> None:
    m, _, truth = _write(LIES[lie], (number,))
    recovered(copied(m)).close()
    assert state_of(m) == truth


@pytest.mark.parametrize("lie", LIES)
def test_a_lie_is_found_in_a_compacted_segment(lie: str) -> None:
    m, starts, _ = _write(LIES[lie], (1,))
    log = recovered(m, 1)
    while (start := log.compactable()) is not None:
        compact(log, m, start)
    assert [s.compacted for s in log.segments()] == [True, True, True, False, False]
    log.close()
    verify_refuses(m, _names(starts[1]))
    refused_as_found(m, _names(starts[1]), full_read=True)


# --- what nothing contradicts -------------------------------------------------------------


# Told again in each later snapshot, by a store that goes on with it.
@pytest.mark.parametrize("lie", LIES)
def test_the_oldest_retained_snapshot_is_taken_at_its_word(lie: str) -> None:
    """`verify` finds the lie while the segment before it is there. Once retention has deleted
    that one, the lie is the first thing the log says."""
    m, starts, truth = _write(LIES[lie], (1, 2, 3, 4))
    verify_refuses(m, _names(starts[1]))
    log = recovered(m, 1)
    delete_first(log, starts[0])
    log.close()
    before = files(m)
    verify_log(m, None)
    assert files(m) == before
    assert state_of(m, full_read=True) == state_of(m) == LIES[lie](truth) != truth


@pytest.mark.parametrize("lie", LIES)
def test_a_start_takes_its_own_first_snapshot_at_its_word(lie: str) -> None:
    m, starts, truth = _write(LIES[lie], (3, 4))
    recovered(copied(m)).close()
    assert state_of(m) == LIES[lie](truth) != truth
    verify_refuses(m, _names(starts[3]))
    refused_as_found(m, _names(starts[3]), full_read=True)


# --- a snapshot that is a fact behind, or ahead ---------------------------------------------


@pytest.mark.parametrize(
    "last",
    [(CPU_90, AT + 1), (CPU_80, AT + 1), Gone("up", AT + 1)],
    ids=["defined", "redefined", "removed"],
)
def test_a_snapshot_that_missed_the_last_fact_before_it_is_refused(last: Fact) -> None:
    """The nearest wrong snapshot: true one record ago, or of a roll that forgot a fact."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    append_fact(log, live, (UP, AT))
    if last == (CPU_80, AT + 1):
        append_fact(log, live, (CPU_90, AT))
    behind = live.said()
    append_fact(log, live, last)
    sound = copied(m)
    # The newest end is right, so that the definitions alone are behind.
    assert log.roll(partial(snapshot_at, said=behind, newest_end=live.newest_end))
    active = log.segments()[-1].start
    log.close()
    verify_refuses(m, _names(active))
    refused_as_found(m, _names(active))
    # And one that has it is taken, wherever the log rolls.
    log = recovered(sound, 1)
    assert log.roll(live.snapshot)
    log.close()
    verify_log(sound, None)
    assert state_of(sound) == state_of(sound, full_read=True) == live.said()


def test_a_snapshot_that_keeps_a_removed_check_is_refused_wherever_the_log_rolled() -> None:
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    append_fact(log, live, (UP, AT))
    assert log.roll(live.snapshot)
    before = live.said()
    append_fact(log, live, Gone("up", AT + 1))
    assert log.roll(partial(snapshot_at, said=before, newest_end=live.newest_end))
    active = log.segments()[-1].start
    log.close()
    verify_refuses(m, _names(active))
    refused_as_found(m, _names(active))


# --- the newest end ------------------------------------------------------------------------

# One removal, in the second segment of five, then a segment each of facts that end nothing.
ENDING: list[list[Fact]] = [
    [(UP, AT), (CPU_90, AT)],
    [Gone("up", AT + 1), (UP, AT + 1)],
    [(CPU_80, AT + 2)],
    [DeliveryRestored(AT + 3)],
]
ENDS: dict[str, Callable[[int], int]] = {
    "none": lambda _: 0,
    "a byte lower": lambda end: end - 1,
    "a byte higher": lambda end: end + 1,
}


def _write_ends(
    lie: Callable[[int], int], lied: Collection[int]
) -> tuple[MemoryMedium, list[int], int]:
    """The log of `ENDING`, a roll after each; the snapshots whose number is in `lied` have a
    newest end that is a lie, and definitions that are none. With the segments' starts, and
    the true newest end."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    for number, facts in enumerate(ENDING, 1):
        for fact in facts:
            append_fact(log, live, fact)
        end = lie(live.newest_end) if number in lied else live.newest_end
        assert log.roll(partial(snapshot_at, said=live.said(), newest_end=end))
    starts = [s.start for s in log.segments()]
    log.close()
    assert starts[1] < live.newest_end < starts[2]
    return m, starts, live.newest_end


def _names_end(start: int) -> str:
    return rf"newest end in segment {start}'s snapshot disagrees? with the log"


@pytest.mark.parametrize("number", [2, 3, 4])
@pytest.mark.parametrize("lie", ENDS)
def test_a_newest_end_the_log_does_not_say_is_found(lie: str, number: int) -> None:
    m, starts, _ = _write_ends(ENDS[lie], (number,))
    verify_refuses(m, _names_end(starts[number]))
    refused_as_found(m, _names_end(starts[number]), full_read=True)
    if number == 2:
        # In a segment no start reads.
        recovered(copied(m)).close()
    else:
        # In the first one a start reads it is taken at its word, and the next contradicts it.
        refused_as_found(m, _names_end(starts[4]))


def test_a_newest_end_before_anything_ended_is_found() -> None:
    m, starts, _ = _write_ends(lambda _: 1, (1,))
    verify_refuses(m, _names_end(starts[1]))


def test_the_refusal_tells_which_newest_end_is_in_the_snapshot_and_which_in_the_log() -> None:
    m, starts, end = _write_ends(ENDS["a byte lower"], (4,))
    with pytest.raises(WALCorrupted, match=_names_end(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{end - 1}\b.* in the snapshot\b.*\b{end}\b.* in the log\b"
    assert re.search(sides, str(refusal.value)), refusal.value


def test_the_newest_end_of_the_oldest_retained_snapshot_is_taken_at_its_word() -> None:
    # As a definition there: the removal's record is gone, and nothing contradicts it.
    m, starts, end = _write_ends(ENDS["a byte lower"], (2, 3, 4))
    log = recovered(m, 1)
    for start in starts[:2]:
        delete_first(log, start)
        log.audit([])  # as `ingest` leaves it, or the next segment is not deleted
    log.close()
    verify_log(m, None)
    log = recovered(m, full_read=True)
    assert log.first_snapshot().newest_end == end - 1
    log.close()
