"""A snapshot's config and definitions are what the log before it says (docs/adr/0085).

The bytes of a snapshot can be sound and wrong: written by a store with a fault, their CRC and
the chain are right. Once retention has deleted the segments before it, such a snapshot is what
every start and every reader begins with, and nothing is left to contradict it. So each reading
of the log folds its facts from the first snapshot it reads, and holds every later one to that.

What stays unseen has its tests too: the first snapshot of a reading is taken at its word. That
is the oldest one retained for `verify`, and the one of the newest closed segment for a start.
"""

import re
from collections.abc import Callable, Collection
from functools import partial
from typing import NamedTuple

import pytest

from gregoreo.facts.domain import Recorded
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.verify import verify_log
from tests.check_facts import AT, CPU_90, CPU_90_IDENTITY, UP, UP_IDENTITY
from tests.definition_lies import LIES
from tests.definitions_in_force import (
    Fact,
    InForce,
    Said,
    append_fact,
    config_of,
    snapshot_at,
    state_of,
)
from tests.log_tools import compact, delete_first, recovered, refused_as_found, verify_refuses
from tests.medium_tools import files
from tests.stores import copied

type Lie = Callable[[Said], Said | None]


class Written(NamedTuple):
    medium: MemoryMedium
    starts: list[int]  # five: four closed segments, the last two read by a start, and the active
    truth: Said


# Two definitions, and a config in every closed segment. Nothing in the active one.
FACTS: list[list[Fact]] = [
    [(UP, AT), (CPU_90, AT + 1), config_of(CPU_90, UP)],
    [config_of(CPU_90, UP, at=AT + 2)],
    [config_of(CPU_90, UP, at=AT + 3)],
    [config_of(CPU_90, UP, at=AT + 4)],
]


def _write(lie: Lie, lied: Collection[int]) -> Written:
    """The log of `FACTS`, a roll after each, where the snapshot of each segment whose number
    is in `lied` is a lie; the writer's own state stays right."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    for number, facts in enumerate(FACTS, 1):
        for fact in facts:
            for entry in append_fact(log, fact):
                live.met(entry)
        live.rolled()
        said: Said | None = lie(live.said()) if number in lied else live.said()
        assert said is not None
        assert log.roll(partial(snapshot_at, said=said))
    starts = [s.start for s in log.segments()]
    log.close()
    return Written(m, starts, live.said())


def _names(start: int) -> str:
    """The refusal: the segment whose snapshot it is, and which part of it."""
    return rf"(config|definitions).* in segment {start}'s snapshot disagrees? with the log"


def test_the_log_without_a_lie_is_read() -> None:
    m, starts, truth = _write(lambda said: said, ())
    assert len(starts) == 5
    assert state_of(m) == state_of(m, full_read=True) == truth
    before = files(m)
    verify_log(m, None)
    recovered(copied(m), full_read=True).close()
    recovered(copied(m)).close()
    assert files(m) == before


def _up_moved(said: Said) -> Said | None:
    config, definitions = said
    entry = definitions[UP_IDENTITY]
    return config, definitions | {UP_IDENTITY: Recorded(entry.lsn - 1, entry.event)}


# The first identity, in their order, of which the snapshot and the log say something else.
DIFFERS: dict[str, tuple[Lie, str]] = {
    name: (LIES[name], CPU_90_IDENTITY)
    for name in (
        "one definition missing",
        "none at all",
        "an LSN one byte lower",
        "an LSN one byte higher",
        "the LSNs of two exchanged",
        "another time",
    )
} | {"the second one, an LSN one byte lower": (_up_moved, UP_IDENTITY)}


@pytest.mark.parametrize(("lie", "identity"), DIFFERS.values(), ids=DIFFERS.keys())
def test_the_refusal_names_the_identity_that_differs(lie: Lie, identity: str) -> None:
    """And no other. A lie that changes the config too is refused before, for its config."""
    m, starts, truth = _write(lie, (4,))
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    said = str(refusal.value)
    assert [one for one in truth[1] if one in said] == [identity]


@pytest.mark.parametrize(
    ("lie", "identity", "by"),
    [
        (LIES["an LSN one byte lower"], CPU_90_IDENTITY, -1),
        (LIES["an LSN one byte higher"], CPU_90_IDENTITY, 1),
        (_up_moved, UP_IDENTITY, -1),
        (LIES["one definition missing"], CPU_90_IDENTITY, None),
    ],
    ids=["lower", "higher", "the second one", "missing"],
)
def test_the_refusal_tells_which_lsn_is_in_the_snapshot_and_which_in_the_log(
    lie: Lie, identity: str, by: int | None
) -> None:
    # Told the other way round, it sends an operator to the side that is right.
    m, starts, truth = _write(lie, (4,))
    lsn = truth[1][identity].lsn
    lied = "none" if by is None else lsn + by
    with pytest.raises(WALCorrupted, match=_names(starts[4])) as refusal:
        verify_log(m, None)
    sides = rf"\b{lied}\b.* in the snapshot\b.*\b{lsn}\b.* in the log\b"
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


# The next config drops the definition, and takes the place of the config.
UNSEEN_BY_THE_NEXT = {
    "a definition the log never had, listed",
    "a config of another time",
}


@pytest.mark.parametrize("lie", LIES)
def test_a_start_begins_with_the_snapshot_of_its_first_segment(lie: str) -> None:
    """It is folded from, so a lie in it is found where the next snapshot contradicts it, and
    named there. What the facts between put right is unseen, and what the start finds in force
    is the truth."""
    m, starts, truth = _write(LIES[lie], (3,))
    if lie in UNSEEN_BY_THE_NEXT:
        recovered(copied(m)).close()
        assert state_of(m) == truth
    else:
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

# Told again in each later snapshot, and by no config between: a store that goes on with it.
KEPT = ["one definition missing", "an LSN one byte lower", "another time"]


@pytest.mark.parametrize("lie", KEPT)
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


@pytest.mark.parametrize("lie", KEPT)
def test_a_start_takes_its_own_first_snapshot_at_its_word(lie: str) -> None:
    m, starts, truth = _write(LIES[lie], (3, 4))
    recovered(copied(m)).close()
    assert state_of(m) == LIES[lie](truth) != truth
    verify_refuses(m, _names(starts[3]))
    refused_as_found(m, _names(starts[3]), full_read=True)


# --- a definition that waits for its config over a roll ------------------------------------


type Records = dict[str, list[Recorded[CheckDefined]]]


def _facts(*facts: Fact | None) -> tuple[MemoryMedium, LogWriter, InForce, Records]:
    """A log of these facts, None for a roll; what is in force, and the records that define
    each identity."""
    m = MemoryMedium()
    log = recovered(m, 1)
    live = InForce()
    records: Records = {}
    for fact in facts:
        if fact is None:
            assert log.roll(live.snapshot)
            continue
        for entry in append_fact(log, fact):
            live.met(entry)
            if isinstance(fact, tuple):
                records.setdefault(entry.event.identity, []).append(entry)
    return m, log, live, records


WAITS: list[Fact | None] = [(UP, AT), config_of(UP), (CPU_90, AT + 1), None]
"""`CPU_90` is defined, and a roll comes before the config that lists it."""
LISTED = config_of(CPU_90, UP, at=AT + 2)


def test_a_definition_no_config_lists_at_a_roll_is_forgotten() -> None:
    m, log, live, _ = _facts(*WAITS, LISTED)
    _, definitions = live.said()
    assert list(definitions) == [UP_IDENTITY]
    assert log.roll(live.snapshot)
    log.close()
    assert state_of(m) == state_of(m, full_read=True) == live.said()
    verify_log(m, None)

    # Kept over the roll, it is a definition that the snapshot between lacks.
    m, log, live, records = _facts(*WAITS, LISTED)
    config, definitions = live.said()
    [waited] = records[CPU_90_IDENTITY]
    kept = {CPU_90_IDENTITY: waited, **definitions}
    assert log.roll(partial(snapshot_at, said=(config, kept)))
    active = log.segments()[-1].start
    log.close()
    verify_refuses(m, _names(active))
    refused_as_found(m, _names(active), full_read=True)
    refused_as_found(m, _names(active))


@pytest.mark.parametrize("lie", [None, "one definition missing", "a config of another time"])
def test_the_config_of_the_first_snapshot_counts_where_none_comes_after(lie: str | None) -> None:
    """The newest closed segment holds a definition that waits, and no config: what a start
    reads says what is listed in that segment's snapshot alone."""
    m, log, live, _ = _facts((UP, AT), config_of(UP), None, (CPU_90, AT + 1))
    live.rolled()
    said = live.said() if lie is None else LIES[lie](live.said())
    assert said is not None
    assert log.roll(partial(snapshot_at, said=said))
    active = log.segments()[-1].start
    log.close()
    if lie is None:
        recovered(copied(m)).close()
        verify_log(m, None)
        assert state_of(m) == state_of(m, full_read=True) == said
        assert list(said[1]) == [UP_IDENTITY]
    else:
        refused_as_found(m, _names(active))
        verify_refuses(m, _names(active))


def test_a_definition_written_again_after_the_roll_is_the_one_in_force() -> None:
    again: Fact = (CPU_90, AT + 3)
    for which in (0, 1):
        m, log, live, records = _facts(*WAITS, again, LISTED)
        config, definitions = live.said()
        assert definitions[CPU_90_IDENTITY] == records[CPU_90_IDENTITY][1]
        said = config, definitions | {CPU_90_IDENTITY: records[CPU_90_IDENTITY][which]}
        assert log.roll(partial(snapshot_at, said=said))
        active = log.segments()[-1].start
        log.close()
        if which == 1:
            verify_log(m, None)
            assert state_of(m) == state_of(m, full_read=True) == said
        else:
            verify_refuses(m, _names(active))
            refused_as_found(m, _names(active))


def test_a_definition_waits_for_its_config_while_there_is_no_roll() -> None:
    """Whatever comes between, a config too, as long as it lists the check."""
    between: list[Fact | None] = [(UP, AT), config_of(UP), None, (CPU_90, AT + 1), LISTED]
    m, log, live, records = _facts(*between, None)
    log.close()
    _, definitions = live.said()
    assert set(definitions) == {UP_IDENTITY, CPU_90_IDENTITY}
    assert definitions == {i: record for i, [record] in records.items()}
    verify_log(m, None)
    assert state_of(m) == state_of(m, full_read=True) == live.said()


def test_a_config_that_leaves_a_waiting_definition_out_forgets_it() -> None:
    m, log, live, _ = _facts(
        (UP, AT), (CPU_90, AT + 1), config_of(UP), config_of(CPU_90, UP, at=AT + 2)
    )
    config, definitions = live.said()
    assert list(definitions) == [UP_IDENTITY]
    assert log.roll(live.snapshot)
    log.close()
    verify_log(m, None)
    assert state_of(m) == state_of(m, full_read=True) == (config, definitions)
