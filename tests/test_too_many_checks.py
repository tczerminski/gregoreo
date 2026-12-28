"""A shard may have so many checks and no more, and the limit is of the way in alone: a log
already over it, as after the limit was lowered, is read, and starts with the checks it has
(docs/adr/0086). Which report is refused for want of room is in tests/test_judging_a_bundle.py,
tests/test_report_bundle.py and, with the real number, tests/test_defined_checks.py.

The limit here is 3: what is held is the rule.
"""

import json
from pathlib import Path

import pytest

from gregoreo.__main__ import main
from gregoreo.facts.domain import DomainEvent, Recorded, SampleAppended
from gregoreo.facts.domain.bundle import BundleRefusal
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.port import RefusalCode
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.domain import defined_checks
from gregoreo.verify import verify_log
from tests.bundling import bundle_of
from tests.check_facts import AT
from tests.definitions_kept import Kept
from tests.medium_tools import files, segments
from tests.reported_kinds import define
from tests.stores import holds, open_test_store
from tests.test_main import ingest_argv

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
    verify_log(medium)


def test_a_log_over_the_limit_takes_another_version_and_a_removal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Neither adds a name.
    medium = _five(monkeypatch)
    then = [*_checks("abc"), *_checks("d", 2.0)]
    _start(medium, then, AT + 1)
    assert _facts(medium)[5:] == [("removed", "e"), ("defined", "d")]
    before = files(medium)
    # And one more name is one too many.
    with open_test_store(medium, then, None, lambda: AT + 2) as store:
        [refusal] = store.report_bundle(bundle_of(store, define(canonical(*_checks("x")))))
        assert isinstance(refusal, BundleRefusal)
        assert (refusal.place, refusal.code) == (1, RefusalCode.NO_ROOM)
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
    verify_log(medium)


# --- and another fact too large, with nothing wrong in the config ----------------------


def test_a_quarantine_no_record_holds_stops_the_shard_and_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    """Another fact that a start writes can be too large, with nothing wrong in the config. An
    operator told that it is would look for a fault in files that have none.

    The check ran over a sample that a replay raises at. Each start meets the same quarantine
    and is refused, with nothing written."""
    config, data = tmp_path / "config", tmp_path / "data"
    config.mkdir()
    data.mkdir()
    # `main` has the wall clock, so nothing is too old: a hundred years.
    (config / "shard.json").write_text(json.dumps({"retention": "36500d"}))
    # 127 labels of 2 + 255 + 2 + 255 bytes are 65,278: a sample's series fits a record. Its
    # labels, the check's identity and an error of 512 characters do not.
    labels = {f"l{n:03}".ljust(LONGEST, "n"): "v" * LONGEST for n in range(127)}
    new = Check("new", dict([next(reversed(labels.items()))]), 1.0)
    with DiskMedium(data, base_of) as medium, open_test_store(medium, [new]) as store:
        assert store.append(labels, AT, 1.0) is not None
    applied, raised = Check.apply, []

    def apply(self: Check, entry: Recorded[DomainEvent]) -> None:
        if self.name == "new" and holds(entry, SampleAppended):
            raised.append(entry.lsn)
            raise RuntimeError("x" * 512)
        applied(self, entry)

    monkeypatch.setattr(Check, "apply", apply)

    def contents() -> dict[Path, bytes]:
        return {path: path.read_bytes() for path in data.rglob("*") if path.is_file()}

    left = [contents()]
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
    assert left[1:] == left[:1] * 3
