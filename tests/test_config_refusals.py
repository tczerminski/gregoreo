"""Every refusal of a check file, with its whole message, and which one a file
with several faults gets: the first in the loader's key order.

A frozen table of (file, message) pairs: the loader's messages are what an
operator reads, and a rewrite of the loader (a table of types folded into one
kind, keys read in phases) must keep them and their order. Matching the file
name alone, as tests/test_config.py does for the rules themselves, lets a
reworded message or a reordered check through."""

import json
import re
from pathlib import Path

import pytest

from gregoreo.facts.domain.checks.check import Check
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
    with pytest.raises(ValueError, match=f"^{re.escape(str(path))}: ") as refused:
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


# What the port has for a check's name (gregoreo/facts/docs/port.md, CHECK). A longer one
# could never be reported as delivered.
LONG_NAME = "a check's name has at most 255 bytes of UTF-8, this one has 256"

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
    (
        _with(threshold=2**53 + 3),
        "'threshold' 9007199254740995 is not exact as a float, the nearest is 9007199254740996.0",
    ),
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
    (_with(name="n" * 256), LONG_NAME),
    (_with(name="n" + "é" * 127 + "n"), LONG_NAME),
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


# What a definition in the log may not hold (check_of, tests/test_definition.py). A file
# that breaks one of these loads into a check whose definition would be refused, so the
# file is. The words are the validator's; that it names the file and the fault is pinned.
NO_DEFINITION = [
    pytest.param(_with(name=""), "name", id="an empty name"),
    pytest.param(
        _with(independent_by=[f"n{n}" for n in range(9)]), "independent_by", id="nine names"
    ),
    pytest.param(
        _with(independent_by=["n" * 256]), "independent_by", id="a label's name of 256 bytes"
    ),
    pytest.param(_with(threshold=-0.0), "threshold", id="-0.0"),
    pytest.param(
        _with().replace('"threshold": 0.9', '"threshold": -1e-999'), "threshold", id="-1e-999"
    ),
    pytest.param(_with(matcher={"job": "\ud800"}), "surrogate", id="half a pair in the matcher"),
    pytest.param(_with(independent_by=["\ud800"]), "surrogate", id="half a pair in independent_by"),
    pytest.param(_with(matcher={"job": "x" * 16_384}), r"16[,_]?384", id="over 16,384 bytes"),
]


@pytest.mark.parametrize(("content", "named"), NO_DEFINITION)
def test_a_file_whose_check_is_no_definition_is_refused(
    tmp_path: Path, content: str, named: str
) -> None:
    assert re.search(named, _refusal(tmp_path, content).removeprefix("c.json: "))


TOO_LARGE = "'threshold' is too large, the most is 1.7976931348623157e+308"
# The largest float, 2**1024 - 2**971, written out: an expected value never
# comes from the code under test, sys.float_info included.
FLOAT_MAX = 2**1024 - 2**971
# Halfway between the largest float and 2**1024, the next power float()
# would round to: float() rounds a number at or past it to infinity (a tie
# goes to the even neighbour, and the largest float's mantissa is odd), and
# any number below it to the largest float. That is the limit, for an
# integer and for a number with a fraction or an exponent alike.
HALFWAY = 2**1024 - 2**970


@pytest.mark.parametrize(
    "written",
    [
        str(10**400),
        str(-(10**400)),
        str(HALFWAY),
        str(-HALFWAY),
        str(2**1024),
        # A JSON number with a fraction or an exponent past the largest float:
        # json.loads reads it as infinity, but what the file says is a number
        # too large, the same fault as the integer above, so the same
        # message. The tokens NaN and Infinity are no JSON numbers at all:
        # those stay "the wrong type" (the test above).
        "1e400",
        "-1e400",
        "1E400",
        "1.7976931348623159e308",
        f"{HALFWAY}.0",
        f"-{HALFWAY}e0",
        "1.797693134862315807937289714054e308",
        "17976931348623159e292",
    ],
    ids=[
        "10**400",
        "-10**400",
        "halfway past float max",
        "-(halfway past float max)",
        "2**1024",
        "1e400",
        "-1e400",
        "1E400",
        "a float literal past float max",
        "halfway with a fraction",
        "-halfway with an exponent",
        "just past halfway, exponent",
        "17976931348623159e292",
    ],
)
def test_a_threshold_too_large_for_a_float_is_refused_naming_the_file(
    tmp_path: Path, written: str
) -> None:
    # A number of 400 digits is a JSON number; as a float it overflows.
    # Refused with the file's name like every other fault, not as an
    # OverflowError naming nothing, and alike for both signs: the bound is
    # on the size, the most a float holds.
    content = _with().replace('"threshold": 0.9', f'"threshold": {written}')
    assert _refusal(tmp_path, content) == f"c.json: {TOO_LARGE}"


@pytest.mark.parametrize(
    ("written", "threshold"),
    [
        (str(FLOAT_MAX), FLOAT_MAX),
        (str(-FLOAT_MAX), -FLOAT_MAX),
        ("1.7976931348623157e308", FLOAT_MAX),
        # Between a tenth of the largest float and the largest: loads.
        ("1e308", 1e308),
        ("-1e308", -1e308),
    ],
    ids=["float max", "-float max", "float max as a float literal", "1e308", "-1e308"],
)
def test_a_threshold_up_to_the_largest_float_loads(
    tmp_path: Path, written: str, threshold: float
) -> None:
    path = tmp_path / "checks" / "c.json"
    path.parent.mkdir(parents=True)
    path.write_text(_with().replace('"threshold": 0.9', f'"threshold": {written}'))
    [check] = load_config(tmp_path).checks
    assert isinstance(check, Check)
    assert check.threshold == threshold


@pytest.mark.parametrize(
    "written",
    [
        f"{HALFWAY - 1}.0",
        f"{HALFWAY - 1}e0",
        "17976931348623158e292",
        "1.7976931348623158e308",
        "1.797693134862315807937289714053e308",
        "-1.797693134862315807937289714053e308",
    ],
    ids=[
        "halfway - 1 with a fraction",
        "halfway - 1 with an exponent",
        "17976931348623158e292",
        "1.7976931348623158e308",
        "just below halfway, exponent",
        "-(just below halfway), exponent",
    ],
)
def test_a_threshold_below_halfway_past_the_largest_float_loads_as_it(
    tmp_path: Path, written: str
) -> None:
    # One limit for every spelling of a JSON number: too large exactly when
    # float() of it overflows. Below halfway to 2**1024 a number with a
    # fraction or an exponent rounds to the largest float and loads as it;
    # an integer there is not exact as a float and is refused (the test
    # below), as a fraction says it is a float and an integer does not.
    path = tmp_path / "checks" / "c.json"
    path.parent.mkdir(parents=True)
    path.write_text(_with().replace('"threshold": 0.9', f'"threshold": {written}'))
    [check] = load_config(tmp_path).checks
    assert isinstance(check, Check)
    assert abs(float(check.threshold)) == FLOAT_MAX
    assert (float(check.threshold) < 0) == written.startswith("-")


# An integer threshold the check would hold as another number: a float
# holds every integer up to 2**53 exactly, and above it only some, so 2**53
# + 1 would be decided and hashed as 2**53. Refused naming the nearest
# float, the number to write instead; the expected values are written out by
# hand, never computed with float().
NOT_EXACT = [
    pytest.param(2**53 + 1, "9007199254740992.0", id="2**53 + 1"),
    pytest.param(-(2**53 + 1), "-9007199254740992.0", id="-(2**53 + 1)"),
    pytest.param(2**53 + 3, "9007199254740996.0", id="2**53 + 3"),
    pytest.param(-(2**53 + 3), "-9007199254740996.0", id="-(2**53 + 3)"),
    pytest.param(10**308, "1e+308", id="10**308"),
    pytest.param(-(10**308), "-1e+308", id="-10**308"),
    # Between the largest float and halfway to 2**1024: not too large (it
    # rounds to the largest float), but not exact either.
    pytest.param(FLOAT_MAX + 1, "1.7976931348623157e+308", id="float max + 1"),
    pytest.param(-FLOAT_MAX - 1, "-1.7976931348623157e+308", id="-(float max + 1)"),
    pytest.param(HALFWAY - 1, "1.7976931348623157e+308", id="halfway - 1"),
    pytest.param(-HALFWAY + 1, "-1.7976931348623157e+308", id="-(halfway - 1)"),
    pytest.param(
        17976931348623158 * 10**292, "1.7976931348623157e+308", id="17976931348623158 and 292 zeros"
    ),
]


@pytest.mark.parametrize(("written", "nearest"), NOT_EXACT)
def test_an_integer_threshold_a_float_cannot_hold_is_refused_naming_the_nearest(
    tmp_path: Path, written: int, nearest: str
) -> None:
    content = _with().replace('"threshold": 0.9', f'"threshold": {written}')
    assert _refusal(tmp_path, content) == (
        f"c.json: 'threshold' {written} is not exact as a float, the nearest is {nearest}"
    )


@pytest.mark.parametrize(
    ("written", "threshold"),
    [
        (2**53, 9007199254740992.0),
        (-(2**53), -9007199254740992.0),
        (2**53 + 2, 9007199254740994.0),
        (-(2**53 + 2), -9007199254740994.0),
        (2**53 + 4, 9007199254740996.0),
        (FLOAT_MAX, 1.7976931348623157e308),
        (-FLOAT_MAX, -1.7976931348623157e308),
        (0, 0.0),
        (90, 90.0),
    ],
    ids=[
        "2**53",
        "-2**53",
        "2**53 + 2",
        "-(2**53 + 2)",
        "2**53 + 4",
        "float max",
        "-float max",
        "0",
        "90",
    ],
)
def test_an_integer_threshold_a_float_holds_exactly_loads_as_that_float(
    tmp_path: Path, written: int, threshold: float
) -> None:
    # Both sides of the bound: 2**53 + 2 has a float of its own, 2**53 + 1
    # (above) has none. The check holds it as the float.
    path = tmp_path / "checks" / "c.json"
    path.parent.mkdir(parents=True)
    path.write_text(_with(threshold=written))
    [check] = load_config(tmp_path).checks
    assert isinstance(check, Check)
    assert type(check.threshold) is float
    assert check.threshold == threshold


@pytest.mark.parametrize("name", ["n" * 255, "é" * 127 + "n", "😀" * 63 + "abc"])
def test_a_name_of_255_bytes_loads(tmp_path: Path, name: str) -> None:
    path = tmp_path / "checks" / "c.json"
    path.parent.mkdir(parents=True)
    path.write_text(_with(name=name))
    [check] = load_config(tmp_path).checks
    assert check.name == name


def test_a_check_name_used_twice_names_both_files(tmp_path: Path) -> None:
    # Two files, one name: the second in file-name order is refused, naming
    # the first, with the whole message.
    checks = tmp_path / "checks"
    checks.mkdir()
    (checks / "a.json").write_text(_with())
    (checks / "b.json").write_text(_with(threshold=0.5))
    with pytest.raises(
        ValueError, match=f"^{re.escape(str(checks / 'b.json'))}: check name"
    ) as refused:
        load_config(tmp_path)
    assert str(refused.value) == (
        f"{checks / 'b.json'}: check name 'cpu' is already used by {checks / 'a.json'}"
    )


NOT_EXACT_2_53_1 = (
    "'threshold' 9007199254740993 is not exact as a float, the nearest is 9007199254740992.0"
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
    # A name's length is the check's own rule: after every type, before the rules of the
    # keys behind it.
    (_with(name="n" * 256, matcher=[]), "'matcher' must be an object of strings"),
    (_with(name="n" * 256, independent_by=["a", "a"]), LONG_NAME),
    (_with(max_gap=60, independent_by="host"), f"'max_gap' must be {DURATION}, not 60"),
    (_with(max_gap=60, independent_by=["a", "a"]), f"'max_gap' must be {DURATION}, not 60"),
    # The size of the threshold is refused with its type, before the keys
    # after it and after the keys before it.
    (_with(threshold=10**400, debounce=0), TOO_LARGE),
    (_with(threshold=10**400, resolve_debounce=0), TOO_LARGE),
    (_with(threshold=10**400, max_gap=60), TOO_LARGE),
    (_with(threshold=10**400, independent_by="host"), TOO_LARGE),
    (_with(name=1, threshold=10**400), "'name' must be a string"),
    (_with(matcher=[], threshold=10**400), "'matcher' must be an object of strings"),
    (_with(debounce=0).replace('"threshold": 0.9', '"threshold": 1e400'), TOO_LARGE),
    (_with(name=1).replace('"threshold": 0.9', '"threshold": 1e400'), "'name' must be a string"),
    # Not exact as a float is the threshold's own refusal too: after the
    # keys before it, before the keys after it. Too large comes first: a
    # number at halfway past the largest float is not exact either, and is
    # named too large (the refusal above, TOO_LARGE).
    (_with(threshold=2**53 + 1, debounce=0), NOT_EXACT_2_53_1),
    (_with(threshold=2**53 + 1, resolve_debounce=0), NOT_EXACT_2_53_1),
    (_with(threshold=2**53 + 1, max_gap=60), NOT_EXACT_2_53_1),
    (_with(threshold=2**53 + 1, independent_by="host"), NOT_EXACT_2_53_1),
    (_with(name=1, threshold=2**53 + 1), "'name' must be a string"),
    (_with(matcher=[], threshold=2**53 + 1), "'matcher' must be an object of strings"),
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


# A number past the largest float, written in a key that is not the
# threshold: refused by that key's own rule, with the message it had while
# json.loads read the number as infinity (`inf`, `-inf`). The loader marks
# such a number for the threshold's sake; the mark is the loader's own and
# never appears in a message an operator reads.
PAST_MAX_IN_A_CHECK = [
    ('"type": 1e400', "unknown check type inf (one of threshold)"),
    ('"type": -1e400', "unknown check type -inf (one of threshold)"),
    ('"name": 1e400', "'name' must be a string"),
    ('"matcher": 1e400', "'matcher' must be an object of strings"),
    ('"matcher": {"host": 1e400}', "'matcher' must be an object of strings"),
    ('"debounce": 1e400', f"'debounce' must be {COUNT}, not inf"),
    ('"debounce": -1e400', f"'debounce' must be {COUNT}, not -inf"),
    ('"resolve_debounce": 1E400', f"'resolve_debounce' must be {COUNT}, not inf"),
    ('"max_gap": 1e400', f"'max_gap' must be {DURATION}, not inf"),
    ('"max_gap": -1e400', f"'max_gap' must be {DURATION}, not -inf"),
    ('"independent_by": 1e400', "'independent_by' has the wrong type"),
    ('"independent_by": [1e400]', "'independent_by' has the wrong type"),
]


@pytest.mark.parametrize(("pair", "message"), PAST_MAX_IN_A_CHECK)
def test_a_number_past_the_largest_float_in_another_check_key_reads_as_before(
    tmp_path: Path, pair: str, message: str
) -> None:
    key = pair.split(":")[0].strip('"')
    values = dict(GOOD)
    values[key] = "PLACEHOLDER"
    content = json.dumps(values).replace(f'"{key}": "PLACEHOLDER"', pair)
    assert _refusal(tmp_path, content) == f"c.json: {message}"


SHARD_DURATION = "is not a duration like '15d' (units ms, s, m, h, d)"
PAST_MAX_IN_THE_SHARD_FILE = [
    ('{"retention": 1e400}', f"inf {SHARD_DURATION}"),
    ('{"retention": -1e400}', f"-inf {SHARD_DURATION}"),
    ('{"future_margin": 1e400}', f"inf {SHARD_DURATION}"),
    ('{"max_disk_bytes": 1e400}', "'max_disk_bytes' must be a positive integer"),
    ('{"segment_size": 1e400}', "'segment_size' must be a positive integer"),
    ('{"scrapers": 1e400}', "'scrapers' must be an object"),
    ('{"scrapers": {"cluster_label": 1e400}}', "'scrapers.cluster_label' must be a string"),
    ('{"scrapers": {"replica_label": 1e400}}', "'scrapers.replica_label' must be a string"),
    ('{"scrapers": {"failover_timeout": 1e400}}', f"inf {SHARD_DURATION}"),
    ("1e400", "expected a JSON object"),
]


@pytest.mark.parametrize(("content", "message"), PAST_MAX_IN_THE_SHARD_FILE)
def test_a_number_past_the_largest_float_in_the_shard_file_reads_as_before(
    tmp_path: Path, content: str, message: str
) -> None:
    path = tmp_path / "shard.json"
    path.write_text(content)
    with pytest.raises(ValueError, match=f"^{re.escape(str(path))}: ") as refused:
        load_config(tmp_path)
    assert str(refused.value) == f"{path}: {message}"
