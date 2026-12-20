"""Every refusal of a check file, with its whole message, and which one a file
with several faults gets: the first in the loader's key order.

A frozen table of (file, message) pairs: the loader's messages are what an
operator reads, and a rewrite of the loader (a table of types folded into one
kind, keys read in phases) must keep them and their order. Matching the file
name alone, as tests/test_config.py does for the rules themselves, lets a
reworded message or a reordered check through."""

import json
from pathlib import Path

import pytest

from gregoreo.ingest.application.config import load_config

GOOD: dict[str, object] = {
    "type": "threshold",
    "name": "cpu",
    "matcher": {"__name__": "cpu"},
    "threshold": 0.9,
}
DURATION = 'a duration string like "500ms", "60s", "5m" or "1h" (one number, one unit)'
COUNT = 'a whole number of samples (>= 1) or a duration string like "30s"'


def _refusal(directory: Path, content: str) -> str:
    """The whole message `load_config` refuses a check file `c.json` of `content`
    with, its path cut to the file name."""
    path = directory / "checks" / "c.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
    with pytest.raises(ValueError) as refused:
        load_config(directory)
    message = str(refused.value)
    assert message.startswith(f"{path}: "), message
    return "c.json: " + message.removeprefix(f"{path}: ")


def _with(**changes: object) -> str:
    """GOOD changed by `changes`, a value of None removing the key."""
    values = {**GOOD, **changes}
    return json.dumps({k: v for k, v in values.items() if v is not None})


def _without(*keys: str) -> str:
    return json.dumps({k: v for k, v in GOOD.items() if k not in keys})


ONE_FAULT = [
    ("[]", "expected a JSON object"),
    (
        "{",
        "not valid JSON (Expecting property name enclosed in double quotes: line 1 column 2 (char 1))",
    ),
    (
        _with(type="n_of_m"),
        'check type "n_of_m" was removed, use "threshold" with "debounce": <count> '
        "(consecutive samples above the threshold)",
    ),
    (_with(type="x"), "unknown check type 'x' (one of threshold)"),
    (_with(type=1), "unknown check type 1 (one of threshold)"),
    (_without("type"), "unknown check type None (one of threshold)"),
    (
        _with(for_duration=30),
        "'for_duration' was renamed, use 'debounce' (a count or e.g. \"30s\"); "
        "an integer is now a count of samples, not milliseconds",
    ),
    (
        _with(resolve_for=30),
        "'resolve_for' was renamed, use 'resolve_debounce' (a count or e.g. \"30s\"); "
        "an integer is now a count of samples, not milliseconds",
    ),
    (_with(b=1, a=2), "unknown key 'a', 'b'"),
    (_without("name"), "missing 'name'"),
    (_without("matcher"), "missing 'matcher'"),
    (_without("threshold"), "missing 'threshold'"),
    (_with(name=1), "'name' must be a string"),
    (_with(matcher=[]), "'matcher' must be an object of strings"),
    (_with(matcher={"host": 1}), "'matcher' must be an object of strings"),
    (_with(threshold="0.9"), "'threshold' has the wrong type"),
    (_with(threshold=True), "'threshold' has the wrong type"),
    (_with(threshold=[]), "'threshold' has the wrong type"),
    (_with(debounce=0), "'debounce' is zero or null, omit it for no debounce"),
    (_with(resolve_debounce="0s"), "'resolve_debounce' is zero or null, omit it for no debounce"),
    (_with(debounce="30"), f"'debounce' must be {DURATION}, not '30'"),
    (_with(debounce=1.5), f"'debounce' must be {COUNT}, not 1.5"),
    (_with(resolve_debounce=-1), f"'resolve_debounce' must be {COUNT}, not -1"),
    (_with(debounce=2**32), "'debounce' count is too large, the most is 4294967295"),
    (_with(max_gap=60), f"'max_gap' must be {DURATION}, not 60"),
    (
        _with(max_gap=f"{10**19}ms"),
        "'max_gap' is too large, the most is 9223372036854775807 ms",
    ),
    (_with(independent_by="host"), "'independent_by' has the wrong type"),
    (_with(independent_by=["host", 1]), "'independent_by' has the wrong type"),
    # The check's own rules, behind the file's name.
    (_with(independent_by=["host", "host"]), "independent_by lists a label twice: host"),
    (_with(independent_by=[""]), "independent_by must list non-empty label names"),
]


@pytest.mark.parametrize(("content", "message"), ONE_FAULT)
def test_each_refusal_has_its_own_whole_message(tmp_path: Path, content: str, message: str) -> None:
    assert _refusal(tmp_path, content) == f"c.json: {message}"


@pytest.mark.parametrize("written", ["NaN", "Infinity", "-Infinity"])
def test_a_threshold_that_is_no_finite_number_is_the_config_s_wrong_type(
    tmp_path: Path, written: str
) -> None:
    # json.loads reads these. Refused by the loader itself, as a wrong type,
    # not later by the check (whose message names no key).
    content = _with().replace('"threshold": 0.9', f'"threshold": {written}')
    assert _refusal(tmp_path, content) == "c.json: 'threshold' has the wrong type"


def test_a_threshold_too_large_for_a_float_is_refused_naming_the_file(tmp_path: Path) -> None:
    # An integer of 400 digits is a JSON number and an int; as a float it
    # overflows. Refused with the file's name like every other fault, not as
    # an OverflowError naming nothing.
    assert _refusal(tmp_path, _with(threshold=10**400)) == (
        "c.json: 'threshold' is too large, the most is 1.7976931348623157e+308"
    )


# Two faults each: the first in the loader's order is the one named. Each pair
# is of neighbours in that order, so moving any check before its neighbour
# names the other fault.
TWO_FAULTS = [
    (_with(type="x", b=1), "unknown check type 'x' (one of threshold)"),
    (
        _with(for_duration=30, b=1),
        "'for_duration' was renamed, use 'debounce' (a count or e.g. \"30s\"); "
        "an integer is now a count of samples, not milliseconds",
    ),
    (json.dumps({"type": "threshold", "b": 1}), "unknown key 'b'"),
    (json.dumps({"type": "threshold", "threshold": 1}), "missing 'name'"),
    (json.dumps({"type": "threshold", "name": "cpu"}), "missing 'matcher'"),
    (_without("threshold").replace('"cpu",', "1,", 1), "missing 'threshold'"),
    (_with(name=1, matcher=[]), "'name' must be a string"),
    (_with(name=1, threshold="x"), "'name' must be a string"),
    (_with(matcher=[], threshold="x"), "'matcher' must be an object of strings"),
    (_with(threshold="x", debounce=0), "'threshold' has the wrong type"),
    (_with(threshold="x", max_gap=60), "'threshold' has the wrong type"),
    (_with(threshold="x", independent_by="host"), "'threshold' has the wrong type"),
    (_with(debounce=0, resolve_debounce=0), "'debounce' is zero or null, omit it for no debounce"),
    (_with(debounce=0, max_gap=60), "'debounce' is zero or null, omit it for no debounce"),
    (
        _with(resolve_debounce=0, max_gap=60),
        "'resolve_debounce' is zero or null, omit it for no debounce",
    ),
    (_with(max_gap=60, independent_by="host"), f"'max_gap' must be {DURATION}, not 60"),
    (_with(max_gap=60, independent_by=["a", "a"]), f"'max_gap' must be {DURATION}, not 60"),
    (
        _with(independent_by=1, debounce=2**32),
        "'debounce' count is too large, the most is 4294967295",
    ),
]


@pytest.mark.parametrize(("content", "message"), TWO_FAULTS)
def test_of_two_faults_the_first_in_key_order_is_named(
    tmp_path: Path, content: str, message: str
) -> None:
    assert _refusal(tmp_path, content) == f"c.json: {message}"
