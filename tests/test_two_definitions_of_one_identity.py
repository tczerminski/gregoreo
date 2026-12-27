"""A start whose config has another definition of the identity in force, on a real directory.

An identity is a check's name and 64 bits of the hash of its definition, so two definitions
may share one. A log that defines the identity in force again is refused as damaged, so a
start that wrote the second would be the last. It is refused, and the directory is as it was.
What a client's bundle is answered is in tests/test_judging_a_bundle.py.
"""

from pathlib import Path

import pytest

from gregoreo.facts.domain.checks.definition import InvalidDefinition, check_of
from tests.check_facts import AT, CPU_90
from tests.reported_kinds import OF_ONE_IDENTITY
from tests.stores import disk_events, open_disk_store


def _start(directory: Path, *definitions: bytes) -> None:
    open_disk_store(directory, map(check_of, definitions), clock=lambda: AT).close()


def _tree(directory: Path) -> dict[str, bytes]:
    return {str(p): p.read_bytes() for p in directory.rglob("*") if p.is_file()}


@pytest.mark.parametrize(("held", "other"), [OF_ONE_IDENTITY, OF_ONE_IDENTITY[::-1]])
def test_a_start_with_another_definition_of_the_identity_in_force_is_refused(
    tmp_path: Path, held: bytes, other: bytes
) -> None:
    _start(tmp_path, held)
    before = _tree(tmp_path)
    # Alone, and beside a check that a start would define.
    for wanted in ((other,), (CPU_90, other)):
        with pytest.raises(InvalidDefinition):
            _start(tmp_path, *wanted)
        assert _tree(tmp_path) == before
    _start(tmp_path, held)
    assert _tree(tmp_path) == before

    # Once the first is gone the second is a definition like any, and the log opens with it.
    _start(tmp_path)
    _start(tmp_path, other)
    kept = _tree(tmp_path)
    _start(tmp_path, other)
    assert _tree(tmp_path) == kept
    assert [type(entry.event).__name__ for entry in disk_events(tmp_path)] == [
        "CheckDefined",
        "CheckRemoved",
        "CheckDefined",
    ]
