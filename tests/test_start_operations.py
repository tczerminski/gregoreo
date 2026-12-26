"""What a start costs in operations, by the number of its checks: a straight line.

A shard may have 100,000 checks (docs/adr/0086). A walk over all of them at each definition is
10,000,000,000 steps at a start, and nothing else shows it: the bytes, the writes and the
syncs stay in proportion (tests/test_many_checks.py).

Two counts, neither of them a time, so they are the same on any machine:

- the steps the interpreter takes: each turn of a loop or of a comprehension, and each call
  of a Python function, by `sys.monitoring`. No seam in the store: options were a counting
  projection, which counts only the walks that ask it something, and a counting medium, which
  counts none;
- the comparisons of the checks' names, by a name that counts them. A search of a list
  (`names.count`, `in`) is one call for the interpreter, whose loop is in C.

Not seen: a copy or a sort made in C at each fact.
"""

import itertools
import sys
from collections.abc import Callable, Iterator
from functools import partial
from typing import ClassVar, override

import pytest

from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests.definitions_kept import Kept
from tests.stores import holds, open_test_store

SIZES = (100, 200, 300)
OTHER = {"__name__": "watched_by_none"}


class Name(str):
    """A check's name that counts how often it is compared with another."""

    __slots__ = ()
    compared: ClassVar[int] = 0

    @override
    def __eq__(self, other: object) -> bool:
        Name.compared += 1
        return str.__eq__(self, other)

    __hash__ = str.__hash__


def _checks(count: int, threshold: float = 0.5) -> list[Check]:
    return [Check(Name(f"c{n:04}"), {"job": "api"}, threshold) for n in range(count)]


def _start(medium: MemoryMedium, checks: list[Check]) -> None:
    open_test_store(medium, checks, None, lambda: 1_000).close()


def _with_all(count: int) -> MemoryMedium:
    medium = MemoryMedium()
    _start(medium, _checks(count))
    return medium


def _rolled(count: int) -> MemoryMedium:
    """The definitions are older than what a start replays: only the snapshot has them."""
    medium = _with_all(count)
    with open_test_store(medium, _checks(count), None, lambda: 1_000, segment_size=1) as store:
        for t in range(1, 4):
            store.append(OTHER, t, 1.0)
            store.roll_and_retain()
    return medium


# What the log has before the start that is counted, and the checks of that start.
STARTS: dict[str, tuple[Callable[[int], MemoryMedium], Callable[[int], list[Check]]]] = {
    "the first, all defined": (lambda _: MemoryMedium(), _checks),
    "the definitions replayed": (_with_all, _checks),
    "the definitions in a snapshot": (_rolled, _checks),
    "all redefined": (_with_all, lambda count: _checks(count, 0.6)),
    "all removed": (_with_all, lambda _: []),
}


@pytest.fixture
def counted() -> Iterator[Callable[[Callable[[], None]], int]]:
    """Counts the steps the interpreter takes in what it is given to call."""
    monitoring = sys.monitoring
    # Not the coverage tool's id, nor a debugger's.
    tool = next(i for i in (3, 4) if monitoring.get_tool(i) is None)
    monitoring.use_tool_id(tool, "steps")
    events = monitoring.events.JUMP | monitoring.events.PY_START
    steps = 0

    def _step(*_: object) -> None:
        nonlocal steps
        steps += 1

    def _count(act: Callable[[], None]) -> int:
        nonlocal steps
        steps = 0
        monitoring.set_events(tool, events)
        try:
            act()
        finally:
            monitoring.set_events(tool, 0)
        return steps

    for one in (monitoring.events.JUMP, monitoring.events.PY_START):
        monitoring.register_callback(tool, one, _step)
    try:
        yield _count
    finally:
        monitoring.free_tool_id(tool)


@pytest.mark.parametrize(("before", "checks"), STARTS.values(), ids=STARTS.keys())
def test_a_start_costs_each_check_the_same_however_many_there_are(
    before: Callable[[int], MemoryMedium],
    checks: Callable[[int], list[Check]],
    counted: Callable[[Callable[[], None]], int],
) -> None:
    steps, compared = [], []
    for count in SIZES:
        medium, asked = before(count), checks(count)
        Name.compared = 0
        steps.append(counted(partial(_start, medium, asked)))
        compared.append(Name.compared)
    # As many checks more cost as much more. A walk over all of them at each fact adds twice
    # 100 * 100 to the second hundred's, half a walk 100 * 100. What a straight line leaves
    # over is about one step for each check (120 at most, measured).
    for counts in (steps, compared):
        first, second = (b - a for a, b in itertools.pairwise(counts))
        assert abs(second - first) <= SIZES[0] ** 2 // 10, counts


def test_the_starts_are_what_they_are_called() -> None:
    [small, *_] = SIZES
    heads = {name: before(small) for name, (before, _) in STARTS.items()}
    assert len(Kept.of(heads["the definitions replayed"]).facts) == small
    in_snapshot = Kept.of(heads["the definitions in a snapshot"])
    [*_, newest_closed, _] = in_snapshot.heads
    assert all(fact.lsn < newest_closed for fact in in_snapshot.facts)
    for name, kind in (("all redefined", CheckDefined), ("all removed", CheckRemoved)):
        medium = heads[name]
        _start(medium, STARTS[name][1](small))
        facts = Kept.of(medium).facts
        assert len(facts) == 2 * small
        assert all(holds(fact, kind) for fact in facts[small:])
