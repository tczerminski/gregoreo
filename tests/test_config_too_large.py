"""A config that no record holds refuses the start while nothing is written (docs/adr/0085).

A `ConfigApplied` lists the identity of every check, and is one record: 65,536 bytes at most.
Its payload is, by hand: the commit, a u16 length and its bytes; the time, 8 bytes; the number
of checks, 4; then of each check a u16 length and its identity, which is the name, an `@` and
16 digits. So with no commit it is 14 bytes, and 19 and the name for each check.

Each definition is a record of its own before it, so a refusal met at the config's turn would
come after all of them, and each further try would write more.
"""

import json
import re
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import ConfigApplied, DomainEvent, Recorded, SampleAppended
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.check_facts import AT, UP_IDENTITY
from tests.definitions_kept import Kept, up
from tests.medium_tools import files, segments
from tests.stores import holds, open_test_store
from tests.test_main import ingest_argv, refused

LIMIT = 65_536
EMPTY = 2 + 8 + 4
LONGEST = 255  # bytes of a check's name


def _check(name: str) -> Check:
    return Check(name, {"job": "api"}, 1.0)


def _long(count: int) -> list[Check]:
    return [_check(f"{n:03}".ljust(LONGEST, "n")) for n in range(count)]


# 14 + 239 * (19 + 255) is 65,500, and a name of 17 bytes takes the 36 that are left.
FULL = [*_long(239), _check("last".ljust(17, "x"))]


def _start(medium: MemoryMedium, checks: list[Check], at: int = AT, sha: str = "") -> None:
    """A start and a stop, on the checks of commit `sha`."""
    log = LogWriter(medium)
    try:
        TimeSeriesStore(log, checks, lambda: at, config_sha=sha)
    finally:
        log.close()


def _says(message: str, size: int) -> None:
    """What is too large, its size, and what there is room for."""
    assert "config" in message
    numbers = {int(found.replace(",", "")) for found in re.findall(r"\d[\d,]*", message)}
    assert {size, LIMIT} <= numbers, message


# What each has too much of, and by hand the payload it would need.
TOO_LARGE = {
    # 14 + 21 for `up` + 300 * 274
    "300 checks beside the one that runs": ([up(), *_long(300)], "", 82_235),
    "one byte over": ([*_long(239), _check("last".ljust(18, "x"))], "", LIMIT + 1),
    # As many characters as the config that fits, one of them of two bytes.
    "one byte over, in UTF-8": ([*_long(239), _check("last".ljust(16, "x") + "é")], "", LIMIT + 1),
    "one byte of a commit over": (FULL, "c", LIMIT + 1),
    "many short names": ([_check(f"c{n:05}") for n in range(2_700)], "", 14 + 2_700 * 25),
}
too_large = pytest.mark.parametrize(
    ("checks", "sha", "size"), TOO_LARGE.values(), ids=TOO_LARGE.keys()
)


@too_large
def test_a_config_no_record_holds_makes_no_log(checks: list[Check], sha: str, size: int) -> None:
    medium = MemoryMedium()
    with pytest.raises(ValueError, match="config") as refusal:
        _start(medium, checks, sha=sha)
    assert files(medium) == {}
    _says(str(refusal.value), size)


@too_large
def test_a_config_no_record_holds_changes_nothing_of_a_log(
    checks: list[Check], sha: str, size: int
) -> None:
    # A log a crash left, with a torn tail, which any start that goes on cuts.
    medium = MemoryMedium()
    with open_test_store(medium, [up()], None, lambda: AT) as store:
        store.append({"__name__": "up"}, AT, 1.0)
    medium = medium.crash()
    medium.tear(segments(medium)[-1])
    before = files(medium)
    for at in (AT + 1, AT + 2):  # tried again, as by a supervisor, it does not grow either
        with pytest.raises(ValueError, match="config") as refusal:
            _start(medium, checks, at, sha)
        assert files(medium) == before
        _says(str(refusal.value), size)
    # The log is as good as it was.
    with open_test_store(medium, [up()], None, lambda: AT + 3) as store:
        assert list(store.snapshot(1 << 40).definitions) == [UP_IDENTITY]
    assert len(Kept.of(medium).facts) == 2


@pytest.mark.parametrize(("name", "sha"), [(17, ""), (16, "c")], ids=["no commit", "a commit"])
def test_the_largest_config_a_record_holds_starts(name: int, sha: str) -> None:
    checks = [*_long(239), _check("last".ljust(name, "x"))]
    assert EMPTY + len(sha) + sum(19 + len(check.name) for check in checks) == LIMIT
    medium = MemoryMedium()
    _start(medium, checks, sha=sha)
    kept = Kept.of(medium)
    applied = kept.facts[-1]
    assert holds(applied, ConfigApplied)
    assert len(applied.event.identities) == 240
    assert len(kept.in_force) == 240
    before = files(medium)
    _start(medium, checks, AT + 1, sha)
    assert files(medium) == before


def _write(config: Path, name: str, matcher: dict[str, str]) -> None:
    wire: dict[str, Any] = {
        "type": "threshold",
        "name": name,
        "matcher": matcher,
        "threshold": 1.0,
    }
    (config / "checks" / f"{name[:3]}.json").write_text(json.dumps(wire))


@pytest.mark.parametrize("fresh", [True, False], ids=["a fresh directory", "a log"])
def test_the_command_refuses_it_as_any_other_config(
    capsys: pytest.CaptureFixture[str], tmp_path: Path, *, fresh: bool
) -> None:
    config, data = tmp_path / "config", tmp_path / "data"
    (config / "checks").mkdir(parents=True)
    data.mkdir()

    def contents() -> dict[Path, bytes | None]:
        return {path: path.read_bytes() if path.is_file() else None for path in data.rglob("*")}

    if not fresh:
        _write(config, "up", {"job": "api"})
        with DiskMedium(data, base_of) as medium, open_store(medium, load_config(config)):
            pass
        assert contents()
    before = contents()
    for check in _long(300):
        _write(config, check.name, {"job": "api"})
    said = refused(capsys, ingest_argv(config, data, tmp_path / "port"))
    assert contents() == before
    assert str(config) in said
    # 14 + 300 * 274, and 21 for `up`
    _says(said, 82_214 if fresh else 82_235)


def test_a_quarantine_no_record_holds_is_not_said_of_the_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Another fact that a start writes can be too large, with nothing wrong in the config. An
    operator told that it is would look for a fault in files that have none."""
    config, data = tmp_path / "config", tmp_path / "data"
    (config / "checks").mkdir(parents=True)
    data.mkdir()
    # `main` has the wall clock, so nothing is too old: a hundred years.
    (config / "shard.json").write_text(json.dumps({"retention": "36500d"}))
    _write(config, "up", {"job": "api"})
    # 127 labels of 2 + 255 + 2 + 255 bytes are 65,278: a sample's series fits a record. Its
    # labels, the check's identity and an error of 512 characters do not.
    labels = {f"l{n:03}".ljust(LONGEST, "n"): "v" * LONGEST for n in range(127)}
    with DiskMedium(data, base_of) as medium, open_store(medium, load_config(config)) as store:
        assert store.append(labels, AT, 1.0) is not None
    _write(config, "new", dict([labels.popitem()]))
    applied, raised = Check.apply, []

    def apply(self: Check, entry: Recorded[DomainEvent]) -> None:
        if self.name == "new" and holds(entry, SampleAppended):
            raised.append(entry.lsn)
            raise RuntimeError("x" * 512)
        applied(self, entry)

    monkeypatch.setattr(Check, "apply", apply)
    with pytest.raises(ValueError, match="quarantine exceeds a record"):
        main(
            ingest_argv(config, data, tmp_path / "port"),
            on_signal=lambda number, handler: handler(number, None),
        )
    assert raised
    out, err = capsys.readouterr()
    assert out == ""
    assert str(config) not in err
