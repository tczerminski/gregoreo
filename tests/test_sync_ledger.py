"""The sync ledger: which fdatasync and fsync calls each operation on disk makes.

An operation count, not a timing (ADR 0046): the number that transfers to
another machine and to the Rust version is syncs per append, per create,
per unlink, per truncate. The expected ledgers come from the ADRs, not from
what gregoreo does today:

- ADR 0003 and ADR 0039: every append is synced before it returns, one sync
  per record; a file is synced with `fdatasync`, a directory with `fsync`
  on a directory fd (ADR 0052: Linux only, no other call).
- ADR 0039: every create is followed by a sync of its directory (the WAL
  syncs the parent after it creates a file), and every unlink too
  (`delete()` unlinks, then syncs the parent). The root is synced when a
  writable medium opens, and `wal/` and the root once more on the first
  `wal/` open of the medium.
- ADR 0039, "`recover()` trusted the page cache": `recover()` syncs each
  non-strict file it read, once per file per start; a strict (closed)
  segment is not synced; a torn tail is cut by a truncate that syncs.
- ADR 0042: a read-only medium (`verify`) syncs nothing, no directory and
  no file.

The calls are recorded at `os.fdatasync` and `os.fsync` themselves, below
the `FileOps` seam, each by the path its fd names in /proc/self/fd (Linux
only, as the store is). Only paths under the test's directory are kept, so
pytest's own files can't reach the ledger.
"""

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.facts.infrastructure.wal import WriteAheadLog, encode_record

FIRST = "wal/00000000000000000000.seg"


def _segment(start: int) -> str:
    return f"wal/{start:020d}.seg"


@pytest.fixture
def ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str]]:
    """Every fdatasync and fsync from now on, as (call, path relative to tmp_path)."""
    calls: list[tuple[str, str]] = []
    real = {"fdatasync": os.fdatasync, "fsync": os.fsync}
    root = os.path.realpath(tmp_path)

    def recording(name: str) -> Callable[[int], None]:
        def call(fd: int) -> None:
            path = os.readlink(f"/proc/self/fd/{fd}")
            if path == root or path.startswith(root + os.sep):
                calls.append((name, os.path.relpath(path, root)))
            real[name](fd)

        return call

    monkeypatch.setattr(os, "fdatasync", recording("fdatasync"))
    monkeypatch.setattr(os, "fsync", recording("fsync"))
    return calls


@pytest.fixture
def data(tmp_path: Path) -> Path:
    directory = tmp_path / "data"
    directory.mkdir()
    return directory


def _taken(ledger: list[Any]) -> list[Any]:
    """The ledger so far, emptied: the next operation's calls start from nothing."""
    taken = list(ledger)
    ledger.clear()
    return taken


def _recovered(wal: WriteAheadLog, **options: bool) -> WriteAheadLog:
    for _ in wal.recover(**options):
        pass
    return wal


def test_a_writable_medium_opening_syncs_its_root_once(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    with DiskMedium(data, base_of):
        assert _taken(ledger) == [("fsync", "data")]


def test_the_first_segment_syncs_wal_and_the_root_then_its_directory_then_itself(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    with DiskMedium(data, base_of) as medium:
        _taken(ledger)
        wal = _recovered(medium.open(FIRST, 0))
        # The first wal/ open: wal/ and its entry in the root. The create:
        # wal/, which now holds the new name. The recover: the file, once.
        assert _taken(ledger) == [
            ("fsync", "data/wal"),
            ("fsync", "data"),
            ("fsync", "data/wal"),
            ("fdatasync", f"data/{FIRST}"),
        ]
        wal.close()


def test_creating_a_segment_syncs_its_directory_and_the_file(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    with DiskMedium(data, base_of) as medium:
        first = _recovered(medium.open(FIRST, 0))
        first.append(1, b"x")
        start = first.end
        _taken(ledger)
        second = _recovered(medium.open(_segment(start), start))
        assert _taken(ledger) == [
            ("fsync", "data/wal"),
            ("fdatasync", f"data/{_segment(start)}"),
        ]
        first.close()
        second.close()


@pytest.mark.parametrize("appends", [1, 2, 7])
def test_each_append_is_one_fdatasync_of_its_file_and_nothing_else(
    ledger: list[tuple[str, str]], data: Path, appends: int
) -> None:
    with DiskMedium(data, base_of) as medium:
        wal = _recovered(medium.open(FIRST, 0))
        _taken(ledger)
        for n in range(appends):
            wal.append(1, b"payload %d" % n)
        assert _taken(ledger) == [("fdatasync", f"data/{FIRST}")] * appends
        wal.close()


def test_an_unlink_is_one_fsync_of_its_directory(ledger: list[tuple[str, str]], data: Path) -> None:
    with DiskMedium(data, base_of) as medium:
        first = _recovered(medium.open(FIRST, 0))
        first.append(1, b"x")
        start = first.end
        first.close()
        _recovered(medium.open(_segment(start), start)).close()
        _taken(ledger)
        medium.delete(FIRST)
        assert _taken(ledger) == [("fsync", "data/wal")]


def _torn(data: Path) -> int:
    """A segment with one whole record and a torn one after it; the whole one's end."""
    with DiskMedium(data, base_of) as medium:
        wal = _recovered(medium.open(FIRST, 0))
        wal.append(1, b"acknowledged")
        end: int = wal.end
        wal.close()
    with open(data / FIRST, "ab") as file:
        file.write(encode_record(end, 1, b"never acknowledged")[:-3])
    return end


def test_cutting_a_torn_tail_is_one_fdatasync_of_the_file(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    end = _torn(data)
    with DiskMedium(data, base_of) as medium:
        wal = medium.open(FIRST, 0)
        _recovered(wal, cut=False)
        _taken(ledger)
        wal.cut_tail()
        assert _taken(ledger) == [("fdatasync", f"data/{FIRST}")]
        assert (data / FIRST).stat().st_size == end
        wal.close()


def test_a_recover_that_cuts_a_torn_tail_syncs_the_file_once(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    # The truncate's sync is the one sync of that start: not a second one
    # for the read (ADR 0039, "The torn-tail path already synced through
    # its truncate").
    _torn(data)
    with DiskMedium(data, base_of) as medium:
        wal = medium.open(FIRST, 0)
        _taken(ledger)
        _recovered(wal)
        assert _taken(ledger) == [("fdatasync", f"data/{FIRST}")]
        wal.close()


def test_a_recover_that_leaves_the_torn_tail_syncs_nothing(
    ledger: list[tuple[str, str]], data: Path
) -> None:
    _torn(data)
    with DiskMedium(data, base_of) as medium:
        wal = medium.open(FIRST, 0)
        _taken(ledger)
        _recovered(wal, cut=False)
        assert _taken(ledger) == []
        wal.close()


@pytest.mark.parametrize(("strict", "expected"), [(False, 1), (True, 0)])
def test_reopening_a_segment_syncs_it_once_unless_it_is_closed(
    ledger: list[tuple[str, str]], data: Path, *, strict: bool, expected: int
) -> None:
    with DiskMedium(data, base_of) as medium:
        wal = _recovered(medium.open(FIRST, 0))
        wal.append(1, b"x")
        wal.close()
        _taken(ledger)
        # An existing file: no create, so no directory sync.
        wal = _recovered(medium.open(FIRST, 0), strict=strict)
        assert _taken(ledger) == [("fdatasync", f"data/{FIRST}")] * expected
        wal.close()


def test_a_read_only_medium_syncs_nothing(ledger: list[tuple[str, str]], data: Path) -> None:
    with DiskMedium(data, base_of) as medium:
        wal = _recovered(medium.open(FIRST, 0))
        wal.append(1, b"x")
        wal.close()
    _taken(ledger)
    with DiskMedium(data, base_of, read_only=True) as medium:
        _recovered(medium.open(FIRST, 0)).close()
        assert medium.names() == [FIRST]
    assert _taken(ledger) == []
