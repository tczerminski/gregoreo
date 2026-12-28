"""The evaluation-semantics number in a threshold check's definition.

A release that changes what `evaluate` decides, for the same parameters,
bumps `gregoreo.facts.domain.checks.check.EVALUATION_SEMANTICS`. The number is
in `definition()`, as `"semantics": <int>` right after `"type"`, so it is
hashed into the version: every check gets a new identity and
begins as a new check, instead of meeting its own recorded decisions and
being quarantined for a DecisionMismatch.

The tests change the number by monkeypatching that module constant, as a
release would by editing it. The number is the release's, constant within a
process, so a check's version is fixed when the check is built (or first
asked for): the tests compare checks built under one number with checks
built under another, and a check built before the patch keeps its identity.
"""

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from typing import Any

import pytest

from gregoreo.facts.domain import CheckDefined, CheckQuarantined
from gregoreo.facts.domain.checks import Check, Duration
from gregoreo.facts.infrastructure.medium import MemoryMedium
from tests.test_decision_mismatch import CPU, Eager33, double, host, logged_events, open_checked

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _version(definition: Mapping[str, Any]) -> str:
    """A version by hand: the sha256 of the canonical JSON, 16 hex digits."""
    canonical = json.dumps(definition, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def _cpu_high() -> Check:
    return Check("cpu_high", {"job": "api"}, 90, debounce=Duration(10_000))


# cpu_high's definition, written out by hand with the first semantics number.
CPU_HIGH = {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "matcher": {"job": "api"},
    "threshold": 90.0,
    "debounce": {"ms": 10_000},
    "resolve_debounce": None,
    "max_gap": None,
}


def _semantics(monkeypatch: pytest.MonkeyPatch, number: int) -> None:
    from gregoreo.facts.domain.checks import check

    assert isinstance(check.EVALUATION_SEMANTICS, int)
    monkeypatch.setattr(check, "EVALUATION_SEMANTICS", number)


def test_the_semantics_number_is_in_the_definition_right_after_its_type() -> None:
    from gregoreo.facts.domain.checks.check import EVALUATION_SEMANTICS

    assert EVALUATION_SEMANTICS == 1
    definition = _cpu_high().definition()
    assert definition == CPU_HIGH
    assert list(definition)[:2] == ["type", "semantics"]
    assert _cpu_high().version == _version(CPU_HIGH) == "f28eb6c4bca665e9"


def test_another_semantics_number_is_another_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    first = _cpu_high().identity
    _semantics(monkeypatch, 2)
    after = _cpu_high()  # built under the new number
    assert after.definition() == CPU_HIGH | {"semantics": 2}
    assert after.identity != first
    assert after.version == _version(CPU_HIGH | {"semantics": 2})


def test_a_check_built_before_another_number_keeps_its_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The number belongs to the release, so it never changes within a
    # process: a check's identity, asked for once, is its identity for life.
    # Only a test patches it mid-process, and then rebuilds its checks.
    built = _cpu_high()
    first = built.identity
    _semantics(monkeypatch, 2)
    assert built.identity == first == f"cpu_high@{_version(CPU_HIGH)}"


def test_the_identity_holds_no_clock_and_no_environment() -> None:
    # The same code in two processes, with another hash seed, time zone and
    # working directory, gives the identity derived by hand here.
    code = (
        "from gregoreo.facts.domain.checks import Duration, Check;"
        "print(Check('cpu_high', {'job': 'api'}, 90,"
        " debounce=Duration(10_000)).identity)"
    )
    found = set()
    for seed, tz in (("1", "UTC"), ("2", "Asia/Tokyo")):
        env = {**os.environ, "PYTHONHASHSEED": seed, "TZ": tz, "PYTHONPATH": ROOT}
        out = subprocess.run(
            [sys.executable, "-c", code],
            env=env,
            cwd="/",
            capture_output=True,
            text=True,
            check=False,
        )
        assert out.returncode == 0, out.stderr
        found.add(out.stdout.strip())
    assert found == {f"cpu_high@{_version(CPU_HIGH)}"}


def test_a_log_of_another_semantics_meets_new_checks_not_their_mismatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Written under number 1: hot records nothing at 33. A release whose
    # evaluate fires at 33 bumps the number. Its start cannot run the old hot, and says so; the
    # hot that a client then reports is a new check (its CheckDefined is of the new identity),
    # and nothing is compared against what the old identity recorded.
    m = MemoryMedium()
    with open_checked(m, [double(Check)]) as s:
        s.append_batch([(host("a"), 1, 33.0), (host("b"), 2, 10.0)])
    old = double(Check).identity
    # The contrast: the same release without the bump is a mismatch.
    contrast = m.crash()
    with open_checked(contrast, [double(Eager33)]) as s:
        assert [q.error.type for q in s.quarantined] == ["DecisionMismatch"]
    _semantics(monkeypatch, 2)
    released = double(Eager33)
    assert released.identity != old
    m = m.crash()
    with open_checked(m, [released]) as s:
        assert s.quarantined == ()
        assert s.problems() == ()
    logged = logged_events(m)
    defined = [e.event.identity for e in logged if isinstance(e.event, CheckDefined)]
    assert defined == [old, released.identity]
    [out] = [e.event for e in logged if isinstance(e.event, CheckQuarantined)]
    assert (out.identity, out.error.type) == (old, "InvalidDefinition")
    # And it stays a new check, not a quarantined one, at the next start.
    with open_checked(m.crash(), [double(Eager33)]) as s:
        assert s.quarantined == ()


@pytest.mark.parametrize("number", [0, 2, 7])
def test_every_check_of_a_config_moves_with_the_number(
    monkeypatch: pytest.MonkeyPatch, number: int
) -> None:
    def checks() -> list[Check]:
        return [_cpu_high(), Check("hot", CPU, 50.0, independent_by=["host"])]

    before = [c.identity for c in checks()]
    _semantics(monkeypatch, number)
    rebuilt = checks()  # the config built again under the new number
    after = [c.identity for c in rebuilt]
    assert all(a != b for a, b in zip(before, after, strict=True))
    assert [c.definition()["semantics"] for c in rebuilt] == [number, number]
