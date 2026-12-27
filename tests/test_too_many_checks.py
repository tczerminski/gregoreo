"""A config of more checks than a shard may have refuses the start while nothing is written
(docs/adr/0086).

The definitions take as many records as they fill, so a refusal met at the turn of the first
check too many would come after all the records before its own: a supervisor's next try finds a log that is full, and an
operator who takes checks out again finds removals in it. The limit is of the way in alone: a
log already over it, as after the limit was lowered, is read, and starts with the checks it has.

The limit here is 3, or 3,000 in one test: what is held is the rule. The real number is held
where it is asked for, in tests/test_defined_checks.py.
"""

import json
from pathlib import Path
from typing import Any

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import CheckQuarantined, DomainEvent, Recorded, SampleAppended
from gregoreo.facts.domain.checks import Check
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.domain import defined_checks
from gregoreo.ingest.domain.defined_checks import TooManyChecks
from gregoreo.verify import verify_log
from tests.check_facts import AT
from tests.definitions_kept import Kept
from tests.medium_tools import files, segments
from tests.stores import holds, open_test_store
from tests.test_main import ingest_argv, refused

LONGEST = 255  # bytes of a label's name or value


@pytest.fixture
def three(monkeypatch: pytest.MonkeyPatch) -> None:
    """A shard may have three checks."""
    monkeypatch.setattr(defined_checks, "MAX_CHECKS", 3)


def _checks(names: str, threshold: float = 1.0) -> list[Check]:
    """A check for each letter."""
    return [Check(name, {"job": "api"}, threshold) for name in names]


def _start(medium: MemoryMedium, checks: list[Check], at: int = AT) -> None:
    open_test_store(medium, checks, None, lambda: at).close()


def _facts(medium: MemoryMedium) -> list[tuple[str, str]]:
    """Each fact by its kind and its check."""
    kinds = {CheckDefined: "defined", CheckRemoved: "removed"}
    return [(kinds[type(e.event)], e.event.check) for e in Kept.of(medium).facts]


# --- refused --------------------------------------------------------------------------------


@pytest.mark.usefixtures("three")
def test_one_check_too_many_writes_no_fact_of_a_log_begun_with_it() -> None:
    # Whether the first start leaves an empty log or none: tried again, it does not grow.
    medium = MemoryMedium()
    for _ in range(2):
        with pytest.raises(TooManyChecks, match=r"\b3\b"):
            _start(medium, _checks("abcd"))
        kept = Kept.of(medium)
        assert (kept.events, kept.audit) == ([], [])


# What the log has, and what the config asks for.
TOO_MANY = {
    "one more": ("abc", "abcd"),
    "none that was there": ("abc", "wxyz"),
    "some removed and more defined": ("abc", "cdef"),
    "of a log that has none": ("", "abcd"),
}


@pytest.mark.usefixtures("three")
@pytest.mark.parametrize(("runs", "asked"), TOO_MANY.values(), ids=TOO_MANY.keys())
def test_too_many_checks_change_nothing_of_a_log(runs: str, asked: str) -> None:
    # A log a crash left, with a torn tail, which any start that goes on cuts.
    medium = MemoryMedium()
    with open_test_store(medium, _checks(runs), None, lambda: AT) as store:
        store.append({"job": "api"}, AT, 0.5)
    medium = medium.crash()
    medium.tear(segments(medium)[-1])
    before = files(medium)
    for at in (AT + 1, AT + 2):  # tried again, as by a supervisor, it does not grow either
        with pytest.raises(TooManyChecks):
            _start(medium, _checks(asked), at)
        assert files(medium) == before
    # The log is as good as it was.
    _start(medium, _checks(runs), AT + 3)
    assert _facts(medium) == [("defined", name) for name in runs]


# --- taken ----------------------------------------------------------------------------------


@pytest.mark.usefixtures("three")
def test_as_many_as_the_limit_start_and_all_may_change_at_once() -> None:
    # The removals come first, so that the names that go make room for those that come.
    medium = MemoryMedium()
    _start(medium, _checks("abc"))
    _start(medium, _checks("xyz"), AT + 1)
    assert _facts(medium)[3:] == [
        *(("removed", name) for name in "abc"),
        *(("defined", name) for name in "xyz"),
    ]
    _start(medium, _checks("xyz", 2.0), AT + 2)
    assert _facts(medium)[9:] == [("defined", name) for name in "xyz"]


def test_thousands_of_checks_start_up_to_the_limit_and_not_one_over(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(defined_checks, "MAX_CHECKS", 3_000)
    checks = [Check(f"c{n:04}", {"job": "api"}, 1.0) for n in range(3_001)]
    medium = MemoryMedium()
    with pytest.raises(TooManyChecks, match=r"\b3000\b"):
        _start(medium, checks)
    assert Kept.of(medium).events == []
    _start(medium, checks[:-1])
    assert _facts(medium) == [("defined", check.name) for check in checks[:-1]]


def _five(monkeypatch: pytest.MonkeyPatch) -> MemoryMedium:
    """A log of five checks, and then a limit of three."""
    medium = MemoryMedium()
    _start(medium, _checks("abcde"))
    monkeypatch.setattr(defined_checks, "MAX_CHECKS", 3)
    return medium


def test_a_log_over_the_limit_starts_with_the_checks_it_has(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    medium = _five(monkeypatch)
    before = files(medium)
    _start(medium, _checks("abcde"), AT + 1)
    assert files(medium) == before
    verify_log(medium, None)


def test_a_log_over_the_limit_takes_another_version_and_a_removal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Neither adds a name.
    medium = _five(monkeypatch)
    _start(medium, [*_checks("abc"), *_checks("d", 2.0)], AT + 1)
    assert _facts(medium)[5:] == [("removed", "e"), ("defined", "d")]
    before = files(medium)
    # And one more name is one too many, while there are three or more.
    with pytest.raises(TooManyChecks):
        _start(medium, _checks("abcx"), AT + 2)
    assert files(medium) == before


def test_a_log_over_the_limit_rolls_and_starts_from_its_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    medium = _five(monkeypatch)
    with open_test_store(medium, _checks("abcde"), None, lambda: AT + 1, segment_size=1) as store:
        for t in range(1, 4):
            store.append({"job": "api"}, AT + t, 0.5)
            store.roll_and_retain()
    assert len(segments(medium)) > 2
    with open_test_store(medium, _checks("abcde"), None, lambda: AT + 2) as store:
        assert list(store.snapshot(1 << 40).definitions) == list("abcde")
    verify_log(medium, None)


# --- the command ----------------------------------------------------------------------------


def _write(config: Path, name: str, matcher: dict[str, str]) -> None:
    wire: dict[str, Any] = {
        "type": "threshold",
        "name": name,
        "matcher": matcher,
        "threshold": 1.0,
    }
    (config / "checks" / f"{name[:3]}.json").write_text(json.dumps(wire))


@pytest.mark.usefixtures("three")
def test_the_command_refuses_it_as_any_other_config(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    config, data = tmp_path / "config", tmp_path / "data"
    (config / "checks").mkdir(parents=True)
    data.mkdir()

    def contents() -> dict[Path, bytes | None]:
        return {path: path.read_bytes() if path.is_file() else None for path in data.rglob("*")}

    _write(config, "up", {"job": "api"})
    with DiskMedium(data, base_of) as medium, open_store(medium, load_config(config)):
        pass
    before = contents()
    for name in "abcd":
        _write(config, name, {"job": "api"})
    said = refused(capsys, ingest_argv(config, data, tmp_path / "port"))
    assert contents() == before
    # An operator is told where to look, and how many there may be.
    assert str(config) in said
    assert "3" in said.replace(str(config), "")


# --- and another fact too large, which is no fault of the config ----------------------------


def test_a_quarantine_no_record_holds_stops_the_shard_until_its_check_leaves_the_config(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Another fact that a start writes can be too large, with nothing wrong in the config. An
    operator told that it is would look for a fault in files that have none.

    The definition is written by then, and stays: options were to take it back, by a removal
    of a check that nobody removed. So each later start meets the same quarantine and is
    refused, with nothing more written, until the check leaves the config."""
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

    def contents() -> dict[Path, bytes]:
        return {path: path.read_bytes() for path in data.rglob("*") if path.is_file()}

    left: list[dict[Path, bytes]] = []
    for _ in range(3):
        raised.clear()
        with pytest.raises(ValueError, match="quarantine exceeds a record"):
            main(
                ingest_argv(config, data, tmp_path / "port"),
                on_signal=lambda number, handler: handler(number, None),
            )
        assert raised
        out, err = capsys.readouterr()
        assert out == ""
        assert str(config) not in err
        left.append(contents())
    assert left[0] == left[1] == left[2]

    (config / "checks" / "new.json").unlink()
    with DiskMedium(data, base_of) as medium:
        with open_store(medium, load_config(config)) as store:
            assert store.problems() == ()
            assert store.append(labels, AT + 1, 1.0) is not None
        kept = Kept.of(medium)
    assert [(type(fact.event), fact.event.check) for fact in kept.facts] == [
        (CheckDefined, "up"),
        (CheckDefined, "new"),
        (CheckRemoved, "new"),
    ]
    assert not any(holds(entry, CheckQuarantined) for entry in kept.events)
