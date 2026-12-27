"""What thousands of checks cost a start: a record and an audit write for each fact, and bytes
in proportion (docs/adr/0086). Counted, not timed: bytes and calls are the same on any machine.

A record that named every check, written at each change, would cost the square of them.
"""

import itertools
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from tests.definitions_kept import Kept
from tests.disk_faults import CachingOps
from tests.medium_tools import segments
from tests.stores import open_test_store

AT = 1_765_000_000_000
SMALL, LARGE = 500, 2_000
# A record of one fact: 17 bytes of header, 8 of time and 4 of count, then the fact: 1 of
# kind and 1 of signature. Of a definition 2 of length and the definition; of one that
# replaces another the distance to that one too. Of a removal the distance to the
# definition, and the name and the version with their lengths.
DEFINED = 17 + 12 + 2 + 2
REDEFINED = DEFINED + 8
REMOVED = 17 + 12 + 2 + 8 + (2 + 5) + (2 + 16)


def _checks(count: int, threshold: float) -> list[Check]:
    """Names of one length, so each fact of a kind has one size."""
    return [Check(f"c{n:04}", {"job": "api"}, threshold) for n in range(count)]


def _sizes(medium: MemoryMedium) -> tuple[int, int]:
    [log] = segments(medium)
    return medium.size(log), medium.size(AUDIT)


def _lapse(count: int) -> list[tuple[int, int]]:
    """How many bytes the log and the audit grow by at each start: all defined, none changed,
    all redefined, one of them redefined, one removed, the rest removed."""
    medium, clock = MemoryMedium(), itertools.count(AT)
    open_test_store(medium, [], None, lambda: next(clock)).close()

    def first() -> list[Check]:
        """Made again for each start: a check keeps the state of its series."""
        return _checks(count, 0.5)

    def second() -> list[Check]:
        return _checks(count, 0.6)

    sizes = [_sizes(medium)]
    for checks in (first(), first(), second(), [*first()[:1], *second()[1:]], second()[1:], []):
        open_test_store(medium, checks, None, lambda: next(clock)).close()
        sizes.append(_sizes(medium))
    kept = Kept.of(medium)
    assert (len(kept.facts), kept.in_force) == (3 * count + 1, {})
    return [(b - a, d - c) for (a, c), (b, d) in itertools.pairwise(sizes)]


def test_a_start_writes_bytes_in_proportion_to_the_facts() -> None:
    definition = len(canonical(_checks(1, 0.5)[0]))
    small, large = _lapse(SMALL), _lapse(LARGE)
    for count, grown in ((SMALL, small), (LARGE, large)):
        facts = [count, 0, count, 1, 1, count - 1]
        sizes = [DEFINED + definition] * 2 + [REDEFINED + definition] * 2 + [REMOVED] * 2
        assert [log for log, _ in grown] == [n * size for n, size in zip(facts, sizes, strict=True)]
    # One check among the many costs what it costs among the few, in the audit too.
    assert small[3:5] == large[3:5]
    for (_, few), (_, many) in zip(small[:3], large[:3], strict=True):
        assert many * SMALL == few * LARGE


@pytest.mark.parametrize("count", [50, 200])
def test_a_start_writes_and_syncs_once_in_each_file_for_a_fact(tmp_path: Path, count: int) -> None:
    seed = tmp_path / "seed"
    seed.mkdir()
    with DiskMedium(seed, base_of) as medium:
        open_test_store(medium, [], None, lambda: AT).close()

    def calls(name: str, before: Path, checks: list[Check]) -> tuple[Path, int, int]:
        ops = CachingOps(tmp_path / name, seed=before)
        with DiskMedium(ops.root, base_of, ops=ops) as medium:
            open_test_store(medium, checks, None, lambda: AT).close()
        return ops.crash(), ops.calls.count("write"), ops.calls.count("fsync")

    _, *none = calls("none", seed, [])
    root, *defined = calls("defined", seed, _checks(count, 0.5))
    _, *same = calls("same", root, _checks(count, 0.5))
    _, *one = calls("one", root, _checks(count, 0.5)[1:])
    _, *removed = calls("removed", root, [])
    assert same == none
    assert [made - idle for made, idle in zip(one, none, strict=True)] == [2, 2]
    for many in (defined, removed):
        assert [made - idle for made, idle in zip(many, none, strict=True)] == [2 * count] * 2
