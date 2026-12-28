"""A check's file, and the canonical definition it becomes.

    {
      "type": "threshold",
      "name": "cpu_high",
      "matcher": {
        "job": "api"
      },
      "threshold": 90,
      "debounce": "10s"
    }

Why a form of its own beside the canonical definition: a definition has one spelling, every
key and milliseconds, for a hash to be the same everywhere. A person writes `"10s"`, leaves
out what the check does not need, and lays the file out as they like.

Why JSON: `json` is in the standard library. YAML and TOML were the other options; both have
comments, and neither is worth a dependency or a second reader here.

Why strict (an unknown key, a wrong type, a key given twice all refuse): a typo like
"treshold" silently ignored would be a check that does not check what its author thinks, and
that is only found when an incident is not alerted.
"""

import json
import math
import re
import sys
from pathlib import Path

from gregoreo.facts.domain.checks import (
    MAX_SAMPLES,
    Check,
    Debounce,
    Duration,
    Samples,
    canonical,
    check_of,
)

_UNITS_MS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}

# Why one strict grammar for durations, `<int><ms|s|m|h>`. Options considered:
# - ISO 8601 ("PT30S"): a standard, but unreadable to most people on call and with calendar
#   units (months, years) that data time has no use for.
# - Combined units ("1m30s", as Go and Prometheus write them): flexible, but one value then
#   has several spellings ("90s" and "1m30s").
# - A plain int of milliseconds: `30` says nothing about its unit, and cannot be told apart
#   from a count of samples, which is an int too.
# - One number and one unit (chosen): "90s" is the only spelling of 90 seconds, and a string
#   is never a count. Cost: a duration that is no whole number of one unit is written in the
#   smaller one, and days are not offered (use "24h").
_DURATION = re.compile(r"([1-9][0-9]*)(ms|s|m|h)")
_DURATION_MS_MAX = 2**63 - 1  # a duration is an i64 of ms wherever it is stored
# The most digits a duration's number can have and still fit, in any unit. Counted before
# int(), which refuses a string of over 4300 digits with an error that names no key.
_DIGITS_MAX = len(str(_DURATION_MS_MAX))

# The smallest integer float() refuses with an OverflowError: the largest float plus half its
# ulp. From there it would round up (a tie goes to the even neighbour, and the largest
# float's mantissa is odd).
_FLOAT_OVERFLOWS = int(sys.float_info.max) + int(math.ulp(sys.float_info.max)) // 2

_RENAMED_KEYS = {"for_duration": "debounce", "resolve_for": "resolve_debounce"}
_KEYS = {
    "type",
    "name",
    "matcher",
    "threshold",
    "debounce",
    "resolve_debounce",
    "max_gap",
    "independent_by",
}


def compile_check(path: Path) -> bytes:
    """The canonical definition of the check in the file at `path`; a ValueError, which begins
    with the path, for a file that cannot be read or is no check.

    Of several faults the first in the order below is the one named, always the same.
    """

    # The phases: the file as a JSON object, its keys one by one, then the definition.
    def _refused(why: str) -> ValueError:
        return ValueError(f"{path}: {why}")

    class PastMax(float):
        """A JSON number past the largest float: infinity, told apart from the token
        `Infinity`, which is no JSON number at all."""

    def _members() -> dict[str, object]:
        twice: list[str] = []

        def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
            # json.loads keeps the last of two and says nothing, so an alert would go by a
            # threshold that nobody meant.
            members: dict[str, object] = {}
            for key, value in pairs:
                if key in members:
                    twice.append(key)
                members[key] = value
            return members

        def _number(text: str) -> float:
            # float() reads `1e400` as infinity, and json.loads the token `Infinity` too.
            # Told apart here, where the text is still seen. Every key but the threshold
            # reads and prints a PastMax as the `inf` it is.
            value = float(text)
            return PastMax(value) if math.isinf(value) else value

        try:
            text = path.read_text(encoding="utf-8")
        except IsADirectoryError as error:
            # A directory is refused, not searched: which of its files were meant is for the
            # shell's pattern to say, and it is seen in the command that was typed.
            raise _refused(f"{error.strerror}; give its files, {path}/*.json") from None
        except OSError as error:
            raise _refused(error.strerror or str(error)) from None
        except UnicodeDecodeError as error:
            raise _refused(f"not valid JSON ({error})") from None
        try:
            value = json.loads(text, parse_float=_number, object_pairs_hook=_object)
        # ValueError and not only JSONDecodeError, one of its subclasses: an integer of over
        # 4300 digits is refused by int(), with a plain one. RecursionError: a file of
        # brackets, nested deeper than the parser goes.
        except (ValueError, RecursionError) as error:
            raise _refused(f"not valid JSON ({error})") from None
        if twice:
            raise _refused(f"{twice[0]!r} is given twice")
        if not isinstance(value, dict):
            raise _refused("expected a JSON object")
        return value

    members = _members()
    kind = members.get("type")
    if kind == "n_of_m":
        # By name: the list of types alone does not say where "3 of 5" went.
        raise _refused(
            'check type "n_of_m" was removed, use "threshold" with "debounce": <count> '
            "(consecutive samples above the threshold)"
        )
    if kind != "threshold":  # the one kind of check (docs/adr/0043, docs/adr/0066)
        raise _refused(f"unknown check type {kind!r} (one of threshold)")
    for old, new in _RENAMED_KEYS.items():
        if old in members:
            # The old keys held milliseconds as a bare integer, and the new ones read one as
            # a count: a file mended by the key's name alone would be another check.
            raise _refused(
                f'{old!r} was renamed, use {new!r} (a count or e.g. "30s"); '
                "an integer is now a count of samples, not milliseconds"
            )
    if unknown := sorted(members.keys() - _KEYS):
        raise _refused(f"unknown key {', '.join(map(repr, unknown))}")
    for key in ("name", "matcher", "threshold"):
        if key not in members:
            raise _refused(f"missing {key!r}")
    name, matcher, threshold = members["name"], members["matcher"], members["threshold"]
    if not isinstance(name, str):
        raise _refused("'name' must be a string")
    if not isinstance(matcher, dict) or not all(isinstance(v, str) for v in matcher.values()):
        raise _refused("'matcher' must be an object of strings")
    # `type(...) is int`, here and below: `true` is a bool, which isinstance takes for an int.
    # Too large exactly when float() of it overflows, however it is spelled.
    if isinstance(threshold, PastMax) or (
        type(threshold) is int and abs(threshold) >= _FLOAT_OVERFLOWS
    ):
        raise _refused(f"'threshold' is too large, the most is {sys.float_info.max}")
    # json.loads takes NaN and Infinity, and a NaN threshold never fires.
    if not (type(threshold) is int or (isinstance(threshold, float) and math.isfinite(threshold))):
        raise _refused("'threshold' has the wrong type")
    # A check holds its threshold as a float, so 2**53 + 1 would be decided and hashed as
    # another number than the file says. Refused, with the number to write instead (chosen,
    # docs/adr/0026), and not rounded in silence. A fraction or an exponent says that the
    # number is a float, so it rounds as floats do.
    if float(threshold) != threshold:
        raise _refused(
            f"'threshold' {threshold} is not exact as a float, the nearest is {float(threshold)}"
        )

    def _duration(key: str, value: object) -> int:
        """`"<int><ms|s|m|h>"` as milliseconds."""
        found = _DURATION.fullmatch(value) if isinstance(value, str) else None
        if found is None:
            raise _refused(
                f'{key!r} must be a duration string like "500ms", "60s", "5m" or "1h" '
                f"(one number, one unit), not {value!r}"
            )
        digits, unit = found[1], found[2]
        ms = int(digits) * _UNITS_MS[unit] if len(digits) <= _DIGITS_MAX else None
        if ms is None or ms > _DURATION_MS_MAX:
            raise _refused(f"{key!r} is too large, the most is {_DURATION_MS_MAX} ms")
        return ms

    def _debounce(key: str) -> Debounce | None:
        """An integer is a count of samples, a string a duration in data time."""
        if key not in members:
            return None
        value = members[key]
        # Every way to write "no debounce": the general message would not say that the fix
        # is to leave the key out. Not `false` or `0.0`, which are wrong types and no zero.
        if (
            value is None
            or (type(value) is int and value == 0)
            or value in ("0ms", "0s", "0m", "0h")
        ):
            raise _refused(f"{key!r} is zero or null, omit it for no debounce")
        if isinstance(value, str):
            return Duration(_duration(key, value))
        if type(value) is not int or value < 1:
            raise _refused(
                f"{key!r} must be a whole number of samples (>= 1) or a duration "
                f'string like "30s", not {value!r}'
            )
        if value > MAX_SAMPLES:
            raise _refused(f"{key!r} count is too large, the most is {MAX_SAMPLES}")
        return Samples(value)

    debounce, resolve_debounce = _debounce("debounce"), _debounce("resolve_debounce")
    max_gap = _duration("max_gap", members["max_gap"]) if "max_gap" in members else None
    independent_by = members.get("independent_by", [])
    if not isinstance(independent_by, list) or not all(isinstance(n, str) for n in independent_by):
        raise _refused("'independent_by' has the wrong type")
    try:
        definition = canonical(
            Check(
                name,
                matcher,
                threshold,
                debounce=debounce,
                resolve_debounce=resolve_debounce,
                max_gap=max_gap,
                independent_by=independent_by,
            )
        )
        # Read back as `ingest` will read it: it is stricter than `Check` (no empty name, at
        # most 16,384 bytes). Options were to leave that to the port, whose refusal comes
        # after a round and knows no file, or the one validator, asked twice (chosen,
        # docs/adr/0085).
        check_of(definition)
    except ValueError as error:
        raise _refused(str(error)) from None
    return definition
