"""The model medium and the disk agree on damage.

Every crash sweep and most damage tests run on the model (`MemoryMedium`),
which keeps records, not bytes: a test damages it through its seams
(`content`, `replace`, `TORN`). What those tests prove holds for the disk only
if the same damage, done to the bytes of a real directory, gives the same
recovery. So one history is written by a real store on both, then each kind
of damage is done to both, the model's way and the disk's, and a new store
opens each: both refuse with the same error, leaving every file as it was,
or both open and read back the same facts, every file then holding the same
records.

The damage, the model's way / the disk's way:

- the active segment cut after a record / the file truncated there;
- a torn write at its end / the bytes of less than one header appended;
- its last record damaged / one byte of that record's payload flipped;
- a record before its last damaged / one byte of it flipped (the model's
  damaged record as long as the record it stands for);
- the same in a closed segment;
- a closed segment holding another's records / the other's file copied over it.
"""

import os
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.infrastructure.medium import TORN, MemoryMedium, Torn
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted, parse_records
from tests.medium_tools import files, segments
from tests.stores import disk_events, memory_events, open_disk_store, open_test_store

CPU = {"__name__": "cpu"}
Records = list[tuple[int, int, bytes] | Torn]
SEGMENT_SIZE = 4096
_CLOCK = 1_000_000


def _write(store: Any) -> None:
    """The one history both media get: enough samples of three series to roll
    a few segments."""
    with store:
        for t in range(1, 121):
            for host in "abc":
                store.append({**CPU, "host": host}, timestamp=t, value=t / 7)


def _disk_files(directory: Path) -> dict[str, list[tuple[int, int, bytes]] | str]:
    """Every file of the log in `directory`, as the model lists a file's records:
    a strict reading of its bytes, from the base its name gives; "damaged" for
    one that does not read whole (a damaged closed segment that recovery
    leaves as it is)."""
    found: dict[str, list[tuple[int, int, bytes]] | str] = {}
    for parent, _, names in os.walk(directory):
        for name in names:
            path = Path(parent, name)
            relative = path.relative_to(directory).as_posix()
            try:
                found[relative] = parse_records(path.read_bytes(), base_of(relative))
            except WALCorrupted:
                found[relative] = "damaged"
    return found


def _model_files(medium: MemoryMedium) -> dict[str, Records | str]:
    """`files`, with a file holding a damaged record as "damaged", as `_disk_files`."""
    return {
        name: "damaged" if any(isinstance(r, Torn) for r in records) else records
        for name, records in files(medium).items()
    }


def _tree(directory: Path) -> dict[str, bytes]:
    return {
        path.relative_to(directory).as_posix(): path.read_bytes()
        for path in directory.rglob("*")
        if path.is_file()
    }


def _flip(path: Path, lsn: int, base: int) -> None:
    data = bytearray(path.read_bytes())
    data[lsn - base + HEADER_SIZE] ^= 0xFF
    path.write_bytes(bytes(data))


def _cut(path: Path, lsn: int, base: int) -> None:
    with path.open("r+b") as raw:
        raw.truncate(lsn - base)


def _torn(path: Path) -> None:
    with path.open("ab") as raw:
        raw.write(bytes(HEADER_SIZE - 1))


# Each damage: the segment it falls on (the active one, -1, or the first
# closed one, 0), what it does to the model (a file's records -> its new
# records), and what it does to the disk (the file's path, its records as
# written, its base).
DAMAGE: dict[
    str, tuple[int, Callable[[Records], Records], Callable[[Path, Records, int], None]]
] = {
    "cut after a record": (
        -1,
        lambda records: records[:-1],
        lambda path, records, base: _cut(path, _lsn(records[-1]), base),
    ),
    "torn write at the end": (
        -1,
        lambda records: [*records, TORN],
        lambda path, _records, _base: _torn(path),
    ),
    "last record damaged": (
        -1,
        lambda records: [*records[:-1], _damaged(records[-1])],
        lambda path, records, base: _flip(path, _lsn(records[-1]), base),
    ),
    "a record before the last damaged": (
        -1,
        lambda records: [*records[:-2], _damaged(records[-2]), records[-1]],
        lambda path, records, base: _flip(path, _lsn(records[-2]), base),
    ),
    "closed: last record damaged": (
        0,
        lambda records: [*records[:-1], _damaged(records[-1])],
        lambda path, records, base: _flip(path, _lsn(records[-1]), base),
    ),
    "closed: a record before the last damaged": (
        0,
        lambda records: [*records[:-2], _damaged(records[-2]), records[-1]],
        lambda path, records, base: _flip(path, _lsn(records[-2]), base),
    ),
}


def _lsn(record: tuple[int, int, bytes] | Torn) -> int:
    assert not isinstance(record, Torn)
    return record[0]


def _damaged(record: tuple[int, int, bytes] | Torn) -> Torn:
    """The model's damaged record in place of `record`: as many bytes as the
    record, as a flipped byte leaves them on disk. A torn write's `TORN` is
    shorter than a header; a record damaged where it stands is not, and a
    closed segment's size is what a start checks against its manifest."""
    assert not isinstance(record, Torn)
    return Torn(HEADER_SIZE + len(record[2]))


def _opened_memory(medium: MemoryMedium) -> tuple[str, Any]:
    """What a start of the model does: refused with an error, or opened, and
    then what a full read gives (its facts and every file, or an error)."""
    before = files(medium)
    try:
        store = open_test_store(medium, segment_size=SEGMENT_SIZE, clock=lambda: _CLOCK)
    except Exception as error:  # noqa: BLE001 (the outcome compared)
        assert files(medium) == before, "a refused recovery changed the model"
        return "refused", type(error).__name__
    store.close()
    survivor = medium.crash()
    after = _model_files(survivor)
    try:
        read = [(r.lsn, r.event) for r in memory_events(survivor)]
    except Exception as error:  # noqa: BLE001 (the outcome compared)
        return "opened", ("read refused", type(error).__name__, after)
    return "opened", (read, after)


def _opened_disk(directory: Path) -> tuple[str, Any]:
    """`_opened_memory` on the disk; the full read on a copy, which it may change."""
    before = _tree(directory)
    try:
        store = open_disk_store(directory, segment_size=SEGMENT_SIZE, clock=lambda: _CLOCK)
    except Exception as error:  # noqa: BLE001 (the outcome compared)
        assert _tree(directory) == before, "a refused recovery changed the directory"
        return "refused", type(error).__name__
    store.close()
    after = _disk_files(directory)
    copy = directory.parent / "read"
    shutil.copytree(directory, copy)
    try:
        read = [(r.lsn, r.event) for r in disk_events(copy)]
    except Exception as error:  # noqa: BLE001 (the outcome compared)
        return "opened", ("read refused", type(error).__name__, after)
    return "opened", (read, after)


@pytest.fixture
def written(tmp_path: Path) -> tuple[MemoryMedium, Path]:
    """The history written by a real store on disk, and the same records given
    to the model: one log, its id in every header included, on both."""
    directory = tmp_path / "data"
    _write(open_disk_store(directory, segment_size=SEGMENT_SIZE, clock=lambda: _CLOCK))
    medium = MemoryMedium()
    for name, records in _disk_files(directory).items():
        assert not isinstance(records, str), f"{name} is damaged before the test damaged it"
        medium.replace(name, records, base_of(name))
    assert len(segments(medium)) >= 3, "too few segments for a closed one to damage"
    return medium, directory


@pytest.mark.parametrize("damage", sorted(DAMAGE))
def test_the_model_and_the_disk_recover_from_the_same_damage_alike(
    written: tuple[MemoryMedium, Path], damage: str
) -> None:
    medium, directory = written
    which, on_model, on_disk = DAMAGE[damage]
    name = segments(medium)[which]
    records = medium.content(name)
    medium.replace(name, on_model(records), base_of(name))
    on_disk(directory / name, records, base_of(name))
    assert _opened_memory(medium) == _opened_disk(directory)


def test_a_closed_segment_holding_another_s_records_is_recovered_alike(
    written: tuple[MemoryMedium, Path],
) -> None:
    medium, directory = written
    first, second = segments(medium)[:2]
    medium.replace(second, medium.content(first), base_of(second))
    shutil.copyfile(directory / first, directory / second)
    assert _opened_memory(medium) == _opened_disk(directory)
