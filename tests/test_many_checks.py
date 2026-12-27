"""What thousands of checks cost a start: a record and an audit write for as many facts as one
record holds, and bytes in proportion (docs/adr/0086). Counted, not timed: bytes and calls are the same on any machine.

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
# A record: 17 bytes of header, 8 of time and 4 of count, then its facts, each 1 of kind and 1
# of signature. Of a definition 2 of length and the definition; of one that replaces another
# the distance to that one too. Of a removal the distance to the definition, and the name and
# the version with their lengths.
RECORD = 17 + 12
DEFINED = 2 + 2
REDEFINED = DEFINED + 8
REMOVED = 2 + 8 + (2 + 5) + (2 + 16)
# A record of the audit: the same header and a flag, then its entries, each 8 of LSN, 1 of kind
# and 4 of length, then 1 of signature, 8 of time and 2 of length before a definition, and the
# LSN it cites. A check that is gone, by a removal or by another definition: the name and the
# version with their lengths, and the time.
AUDITED = 17 + 1
DEFINED_ENTRY = 13 + 11
GONE_ENTRY = 13 + (2 + 5) + (2 + 16) + 8
REDEFINED_ENTRY = DEFINED_ENTRY + 8 + GONE_ENTRY


def _checks(count: int, threshold: float) -> list[Check]:
    """Names of one length, so each fact of a kind has one size."""
    return [Check(f"c{n:04}", {"job": "api"}, threshold) for n in range(count)]


def _in_each(count: int, fact: int) -> list[int]:
    """How many of `count` facts of so many bytes each record holds."""
    most = (65_536 - 12) // fact
    return [min(most, count - at) for at in range(0, count, most)]


def _grown(count: int, fact: int, entry: int) -> tuple[int, int]:
    """The bytes that `count` such facts take in the log, and their entries in the audit, whose
    records hold 65,535 bytes of a write each."""
    each = _in_each(count, fact)
    parts = sum(-(-n * entry // 65_535) for n in each)
    return len(each) * RECORD + count * fact, parts * AUDITED + count * entry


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
    size = len(canonical(_checks(1, 0.5)[0]))
    assert size == 144
    defined = DEFINED + size, DEFINED_ENTRY + size
    redefined = REDEFINED + size, REDEFINED_ENTRY + size
    removed = REMOVED, GONE_ENTRY
    # 65,524 bytes hold 442 of 148 bytes, 420 of 156 and 1,872 of 35.
    assert [len(_in_each(LARGE, fact)) for fact, _ in (defined, redefined, removed)] == [5, 5, 2]
    for count in (SMALL, LARGE):
        assert _lapse(count) == [
            _grown(count, *defined),
            (0, 0),
            _grown(count, *redefined),
            # One check among the many costs what it costs among the few.
            _grown(1, *redefined),
            _grown(1, *removed),
            _grown(count - 1, *removed),
        ]


@pytest.mark.parametrize(
    ("count", "log", "audit"),
    # 1,000 definitions of 148 bytes: 442, 442 and 116 in a record. The audit has 168 bytes of
    # each: 74,256 of the first two, a record more than one, and 19,488 of the last.
    [(50, 1, 1), (200, 1, 1), (1_000, 3, 5)],
)
def test_a_start_writes_and_syncs_once_in_each_file_for_a_record(
    tmp_path: Path, count: int, log: int, audit: int
) -> None:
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
    assert [made - idle for made, idle in zip(defined, none, strict=True)] == [log + audit] * 2
    # 1,000 removals of 35 bytes are one record, and their entries 46,000 bytes.
    assert [made - idle for made, idle in zip(removed, none, strict=True)] == [2, 2]
