"""What a start costs in operations, by the number of its checks: a straight line.

A shard may have 100,000 checks (docs/adr/0086). A walk over all of them at each definition is
10,000,000,000 steps at a start, and nothing else shows it: the bytes, the writes and the
syncs stay in proportion (tests/test_many_checks.py). The same holds for a quarantine: one bad
metric can break every check at once, live, and each start after it finds them all out.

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
from collections.abc import Callable
from functools import partial
from typing import ClassVar, override

import pytest

from gregoreo.facts.domain import CheckQuarantined, Sample
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.checks.series_state import SeriesState
from gregoreo.facts.domain.events import Recorded
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests.definitions_kept import Kept, records
from tests.sized_checks import matcher_for
from tests.stores import holds, open_test_store
from tests.uncollected import steps_of

SIZES = (100, 200, 300)
WATCHED, OTHER = {"job": "api"}, {"__name__": "watched_by_none"}
POISON = 666.0


class Name(str):
    """A check's name that counts how often it is compared with another."""

    __slots__ = ()
    compared: ClassVar[int] = 0

    @override
    def __eq__(self, other: object) -> bool:
        Name.compared += 1
        return str.__eq__(self, other)

    __hash__ = str.__hash__


class Breaks(Check):
    """Raises on POISON."""

    @override
    def evaluate(self, current: SeriesState.Variant, sample: Sample) -> SeriesState.Variant:
        if sample.value == POISON:
            raise ZeroDivisionError
        return super().evaluate(current, sample)


class BreaksAtOnce(Check):
    """Raises at the first series it is told of: as it begins."""

    @override
    def apply(self, entry: Recorded) -> None:
        raise ZeroDivisionError


def _checks(count: int, threshold: float = 0.5, kind: type[Check] = Check) -> list[Check]:
    return [kind(Name(f"c{n:04}"), WATCHED, threshold) for n in range(count)]


def _greatest(count: int) -> list[Check]:
    """Of 16,384 bytes each, so that a record holds three."""
    matcher = matcher_for(16_384, lambda matcher: Check("c0000", matcher, 0.5))
    return [Check(Name(f"c{n:04}"), matcher, 0.5) for n in range(count)]


def _breaking(count: int) -> list[Check]:
    return _checks(count, kind=Breaks)


def _breaking_at_once(count: int) -> list[Check]:
    return _checks(count, kind=BreaksAtOnce)


def _half_breaking(count: int) -> list[Check]:
    """What puts the first half out makes the others fire."""
    half = count // 2
    return [*_breaking(count)[:half], *_checks(count)[half:]]


def _start(medium: MemoryMedium, checks: list[Check]) -> None:
    open_test_store(medium, checks, None, lambda: 1_000).close()


def _with_all(count: int) -> MemoryMedium:
    medium = MemoryMedium()
    _start(medium, _checks(count))
    return medium


def _broken(count: int, checks: Callable[[int], list[Check]] = _breaking) -> MemoryMedium:
    """One sample has put every check out that breaks."""
    medium = MemoryMedium()
    with open_test_store(medium, checks(count), None, lambda: 1_000) as store:
        store.append(WATCHED, 1, POISON)
    return medium


def _sampled(_: int) -> MemoryMedium:
    """The sample is there before any check."""
    medium = MemoryMedium()
    with open_test_store(medium, [], None, lambda: 1_000) as store:
        store.append(WATCHED, 1, 1.0)
    return medium


def _rolled(medium: MemoryMedium, checks: list[Check]) -> MemoryMedium:
    """What the log had is older than what a start replays: only the snapshot has it."""
    with open_test_store(medium, checks, None, lambda: 1_000, segment_size=1) as store:
        for t in range(1, 4):
            store.append(OTHER, t, 1.0)
            store.roll_and_retain()
    return medium


def _broken_and_rolled(count: int) -> MemoryMedium:
    return _rolled(_broken(count), _breaking(count))


# What the log has before the start that is counted, and the checks of that start.
STARTS: dict[str, tuple[Callable[[int], MemoryMedium], Callable[[int], list[Check]]]] = {
    "the first, all defined": (lambda _: MemoryMedium(), _checks),
    "the first, in many records": (lambda _: MemoryMedium(), _greatest),
    "the definitions replayed": (_with_all, _checks),
    "the definitions in a snapshot": (
        lambda count: _rolled(_with_all(count), _checks(count)),
        _checks,
    ),
    "all redefined": (_with_all, lambda count: _checks(count, 0.6)),
    "all removed": (_with_all, lambda _: []),
    "all break as they begin": (_sampled, _breaking_at_once),
    "the quarantines replayed": (_broken, _breaking),
    "half quarantined, the others fired": (
        lambda count: _broken(count, _half_breaking),
        _half_breaking,
    ),
    "the quarantines in a snapshot": (_broken_and_rolled, _breaking),
    "all quarantined, then redefined": (_broken_and_rolled, lambda count: _checks(count, 0.6)),
    "all quarantined, then removed": (_broken_and_rolled, lambda _: []),
}


def _steps(act: Callable[[], object]) -> int:
    return steps_of(act, sys.monitoring.events.JUMP, sys.monitoring.events.PY_START)


@pytest.mark.parametrize(("before", "checks"), STARTS.values(), ids=STARTS.keys())
def test_a_start_costs_each_check_the_same_however_many_there_are(
    before: Callable[[int], MemoryMedium],
    checks: Callable[[int], list[Check]],
) -> None:
    steps, compared = [], []
    for count in SIZES:
        medium, asked = before(count), checks(count)
        Name.compared = 0
        steps.append(_steps(partial(_start, medium, asked)))
        compared.append(Name.compared)
    _on_a_straight_line(steps)
    _on_a_straight_line(compared)


@pytest.mark.parametrize(
    ("checks", "share"), [(_breaking, 1), (_half_breaking, 2)], ids=["every check", "half of them"]
)
def test_a_sample_that_breaks_many_checks_costs_each_the_same(
    checks: Callable[[int], list[Check]],
    share: int,
) -> None:
    steps = []
    for count in SIZES:
        with open_test_store(MemoryMedium(), checks(count), None, lambda: 1_000) as store:
            steps.append(_steps(partial(store.append, WATCHED, 1, POISON)))
            assert len(store.quarantined) == count // share
            assert len(store.owed) == count - count // share
    _on_a_straight_line(steps)


def _on_a_straight_line(counts: list[int]) -> None:
    """As many checks more cost as much more. A walk over all of them at each fact adds twice
    100 * 100 to the second hundred's, half a walk 100 * 100. What a straight line leaves over
    is about one step for each check (120 at most, measured)."""
    first, second = (b - a for a, b in itertools.pairwise(counts))
    assert abs(second - first) <= SIZES[0] ** 2 // 10, counts


def test_the_starts_are_what_they_are_called() -> None:
    [small, *_] = SIZES
    heads = {name: before(small) for name, (before, _) in STARTS.items()}
    assert len(Kept.of(heads["the definitions replayed"]).facts) == small
    for name, each in (
        ("the first, all defined", [100]),
        ("the first, in many records", 33 * [3] + [1]),
    ):
        medium = heads[name]
        _start(medium, STARTS[name][1](small))
        assert [len(facts) for _, _, facts in records(medium)] == each
    in_snapshot = Kept.of(heads["the definitions in a snapshot"])
    [*_, newest_closed, _] = in_snapshot.heads
    assert all(fact.lsn < newest_closed for fact in in_snapshot.facts)
    for name, kind in (("all redefined", CheckDefined), ("all removed", CheckRemoved)):
        medium = heads[name]
        _start(medium, STARTS[name][1](small))
        facts = Kept.of(medium).facts
        assert len(facts) == 2 * small
        assert all(holds(fact, kind) for fact in facts[small:])
    for name in ("the quarantines replayed", "the quarantines in a snapshot"):
        with open_test_store(heads[name], _breaking(small), None, lambda: 1_000) as store:
            assert len(store.quarantined) == small
        kept = Kept.of(heads[name])
        out = [entry.lsn for entry in kept.events if holds(entry, CheckQuarantined)]
        assert len(out) == small
        assert (max(out) < kept.heads[-2:][0]) is (name == "the quarantines in a snapshot")
    medium = heads["all break as they begin"]
    with open_test_store(medium, _breaking_at_once(small), None, lambda: 1_000) as store:
        assert len(store.quarantined) == small
