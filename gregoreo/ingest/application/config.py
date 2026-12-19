"""A tenant's configuration, read from a directory of JSON files.

    <dir>/tenant.json     the tenant's settings, every key optional:

        {
          "retention": "15d",
          "max_disk_bytes": null,
          "segment_size": 67108864,
          "future_margin": "10m",
          "ha": {
            "cluster_label": "gregoreo_cluster",
            "replica_label": "__replica__",
            "failover_timeout": "30s"
          }
        }

    <dir>/checks/*.json   one check per file

Why JSON files and not code or one big file: a repo of small files shows in
review exactly which check changed, and `json` is in the standard library
(runtime stays standard-library only). YAML and TOML were the other options;
TOML parses in the standard library too but has no `null`, and nothing here
needs comments badly enough to take a dependency.

Why strict (unknown key, wrong type, unknown type all refuse): a typo like
"treshold" silently ignored would be a check that doesn't check what its
author thinks, and the error is only found when an incident isn't alerted.
Every error names the file, so a repo with 500 checks points at the culprit.

A check's identity does not come from the file text but from the built
check (Check.version), so reformatting a file is not a new version.
"""

import json
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TypeIs

from gregoreo.facts.domain.checks import (
    MAX_SAMPLES,
    Check,
    Debounce,
    DecidingProjection,
    Duration,
    Samples,
)
from gregoreo.facts.domain.ha import HAConfig

DEFAULT_TTL_MS = 15 * 24 * 3600 * 1000
DEFAULT_SEGMENT_SIZE = 64 << 20
DEFAULT_FUTURE_MARGIN_MS = 600_000
_UNITS_MS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}


@dataclass(frozen=True)
class Retention:
    ttl_ms: int
    max_disk_bytes: int | None = None
    future_margin_ms: int = DEFAULT_FUTURE_MARGIN_MS


@dataclass(frozen=True)
class Config:
    retention: Retention
    segment_size: int
    checks: tuple[DecidingProjection, ...]
    # None: HA off, every sample passes as it is (docs/adr/0034).
    ha: HAConfig | None = None


def load_config(directory: str | Path) -> Config:

    def _duration(value: object) -> int:
        """`<int><ms|s|m|h|d>` as milliseconds."""
        if isinstance(value, str):
            for unit in sorted(_UNITS_MS, key=len, reverse=True):  # "ms" before "s"
                number = value.removesuffix(unit)
                if (
                    number != value
                    and number.isascii()
                    and number.isdigit()
                    and len(number) <= _DIGITS_MAX  # before int(): see _DIGITS_MAX
                    and int(number) > 0
                ):
                    return int(number) * _UNITS_MS[unit]
        raise ValueError(f"{tenant}: {value!r} is not a duration like '15d' (units ms, s, m, h, d)")

    def _ha(value: object) -> HAConfig:
        """The `ha` object: each key optional, with HAConfig's default (docs/adr/0035).

        An object only, `null` refused: with no `ha` key HA is off. Options were
        `null` as a second way to say "off" (two spellings of one setting, where
        `{}` and `null` differ by HA being on or off, an easy slip in review) or
        one spelling (this).
        """
        if not isinstance(value, dict):
            raise ValueError(f"{tenant}: 'ha' must be an object")
        unknown = sorted(set(value) - {"cluster_label", "replica_label", "failover_timeout"})
        if unknown:
            raise ValueError(f"{tenant}: unknown key {', '.join(map(repr, unknown))} in 'ha'")
        default = HAConfig()
        labels = {"cluster_label": default.cluster_label, "replica_label": default.replica_label}
        for key in labels:
            if key in value:
                if not isinstance(value[key], str):
                    raise ValueError(f"{tenant}: 'ha.{key}' must be a string")
                labels[key] = value[key]
        failover_timeout_ms = default.failover_timeout_ms
        if "failover_timeout" in value:
            failover_timeout_ms = _duration(value["failover_timeout"])
        try:
            return HAConfig(
                cluster_label=labels["cluster_label"],
                replica_label=labels["replica_label"],
                failover_timeout_ms=failover_timeout_ms,
            )
        except ValueError as e:  # HAConfig's own rules: names that differ, not __name__
            raise ValueError(f"{tenant}: 'ha': {e}") from None

    def _only(values: Mapping[str, object], allowed: set[str], path: Path) -> None:
        unknown = sorted(set(values) - allowed)
        if unknown:
            raise ValueError(f"{path}: unknown key {', '.join(map(repr, unknown))}")

    directory = Path(directory)

    # Read in two phases, the tenant's file, then each check's file; each
    # closure sits right before the phase that calls it.
    def _read_object(path: Path) -> dict[str, object]:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        # ValueError, not only JSONDecodeError (one of its subclasses): json
        # turns a number of over 4300 digits into an int, and int() refuses it
        # with a plain ValueError (Python's guard against quadratic-time
        # conversion), which would otherwise escape naming no file.
        except (ValueError, UnicodeDecodeError) as e:
            raise ValueError(f"{path}: not valid JSON ({e})") from None
        if not isinstance(value, dict):
            raise ValueError(f"{path}: expected a JSON object")
        return value

    tenant = directory / "tenant.json"
    values = _read_object(tenant) if tenant.exists() else {}
    _only(values, {"retention", "max_disk_bytes", "segment_size", "future_margin", "ha"}, tenant)
    ttl = _duration(values["retention"]) if "retention" in values else DEFAULT_TTL_MS
    # A duration like the TTL, and positive like it: a margin of 0 would
    # refuse a sample stamped a millisecond ahead of this host's clock, i.e.
    # any clock skew between the sender and us (docs/adr/0029). Options were
    # allowing 0 ("trust only our clock", which no sender can meet) or a
    # bare number of ms (unlike every other duration here); neither.
    future_margin = (
        _duration(values["future_margin"])
        if "future_margin" in values
        else DEFAULT_FUTURE_MARGIN_MS
    )

    def _optional_positive_int(key: str) -> int | None:
        value = values.get(key)
        if value is None:
            return None
        if not _is_int(value) or value <= 0:
            raise ValueError(f"{tenant}: {key!r} must be a positive integer")
        return value

    max_disk = _optional_positive_int("max_disk_bytes")
    segment_size = _optional_positive_int("segment_size") or DEFAULT_SEGMENT_SIZE

    def _build_check(path: Path) -> DecidingProjection:
        check_values = _read_object(path)
        kind = check_values.get("type")
        spec = _CHECK_TYPES.get(kind) if isinstance(kind, str) else None
        if kind == "n_of_m":
            # Options: refuse as any unknown type (the list of types alone does not
            # say where "3 of 5" went), or name the way out (chosen): an old file
            # is a silent upgrade trap otherwise.
            raise ValueError(
                f'{path}: check type "n_of_m" was removed, use "threshold" '
                'with "debounce": <count> (consecutive samples above the threshold)'
            )
        if spec is None:
            raise ValueError(
                f"{path}: unknown check type {kind!r} (one of {', '.join(_CHECK_TYPES)})"
            )
        build, required, optional = spec
        for old, new in _RENAMED_KEYS.items():
            if old in check_values:
                # The old keys held milliseconds as a bare integer; the new ones
                # read a bare integer as a count. Said here because a rename by
                # hand loads without an error (gregoreo/facts/docs/gotchas.md).
                raise ValueError(
                    f'{path}: {old!r} was renamed, use {new!r} (a count or e.g. "30s"); '
                    "an integer is now a count of samples, not milliseconds"
                )
        _only(check_values, {"type", "name", "matcher", *required, *optional}, path)
        for key in ("name", "matcher", *required):
            if key not in check_values:
                raise ValueError(f"{path}: missing {key!r}")
        name, matcher = check_values["name"], check_values["matcher"]
        if not isinstance(name, str):
            raise ValueError(f"{path}: 'name' must be a string")
        if not isinstance(matcher, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in matcher.items()
        ):
            raise ValueError(f"{path}: 'matcher' must be an object of strings")
        params: dict[str, object] = {}
        for key, ok in {**required, **optional}.items():
            if key in check_values:
                if not ok(check_values[key]):
                    raise ValueError(f"{path}: {key!r} has the wrong type")
                params[key] = (
                    _PARSERS[key](check_values[key], key, path)
                    if key in _PARSERS
                    else check_values[key]
                )
        try:
            return build(name, matcher, **params)
        # The check's own rules, e.g. a label listed twice in independent_by.
        except ValueError as e:
            raise ValueError(f"{path}: {e}") from None

    checks: list[DecidingProjection] = []
    names: dict[str, Path] = {}
    for path in sorted((directory / "checks").glob("*.json")):
        check = _build_check(path)
        if check.name in names:
            raise ValueError(
                f"{path}: check name {check.name!r} is already used by {names[check.name]}"
            )
        names[check.name] = path
        checks.append(check)
    ha = _ha(values["ha"]) if "ha" in values else None
    return Config(Retention(ttl, max_disk, future_margin), segment_size, tuple(checks), ha)


def _is_int(value: object) -> TypeIs[int]:
    # bool is an int in Python; "threshold": true is a mistake, not a 1.
    # TypeIs, not bool: a caller that has asked knows `value` is an int, so
    # it compares and returns it without a cast. Options were `TypeGuard`
    # (narrows only where the answer is True, not after `if not _is_int`)
    # or `# type: ignore` at every use (hides real type errors too).
    return isinstance(value, int) and not isinstance(value, bool)


# Why one strict grammar for a check's durations, `<int><ms|s|m|h>`.
# Options considered:
# - ISO 8601 ("PT30S"): a standard, but unreadable to most people on call
#   and with calendar units (months, years) that data time has no use for.
# - Combined units ("1m30s", as Go and Prometheus write them): flexible, but
#   one value then has several spellings ("90s" and "1m30s"), and the parser
#   is a loop instead of one pattern.
# - A plain int of milliseconds (what the files held before): shortest to
#   parse, but `30` says nothing about its unit, and it can't be told apart
#   from a sample count, which is now also written as an int.
# - One number and one unit (chosen): "90s" is the only spelling of 90
#   seconds, and a string can never be mistaken for a count. The price: a
#   duration that isn't a whole number of one unit is written in the smaller
#   unit ("90s", not "1m30s"), and days are not offered (use "24h").
_DURATION = re.compile(r"([1-9][0-9]*)(ms|s|m|h)")
_DURATION_MS_MAX = 2**63 - 1  # timestamps are u64/i64 ms
# The most digits a duration's number can have and still fit, in any unit.
# Counted before int(): int() refuses a string of over 4300 digits with an
# error of its own, naming no file and no key. Options were catching that
# error (it depends on a runtime setting, sys.set_int_max_str_digits) or
# counting digits first (chosen): a number with more digits than the
# largest duration is too large whatever it is, and the count is cheap.
_DIGITS_MAX = len(str(_DURATION_MS_MAX))


def _parse_duration(value: object, key: str, path: Path) -> int:
    """`"<int><ms|s|m|h>"` as milliseconds, for `max_gap` and the debounces."""
    found = _DURATION.fullmatch(value) if isinstance(value, str) else None
    if found is None:
        raise ValueError(
            f'{path}: {key!r} must be a duration string like "500ms", "60s", "5m" or '
            f'"1h" (one number, one unit), not {value!r}'
        )
    digits, unit = found[1], found[2]
    ms = int(digits) * _UNITS_MS[unit] if len(digits) <= _DIGITS_MAX else None
    if ms is None or ms > _DURATION_MS_MAX:
        raise ValueError(f"{path}: {key!r} is too large, the most is {_DURATION_MS_MAX} ms")
    return ms


def _parse_debounce(value: object, key: str, path: Path) -> Debounce:
    """A JSON integer >= 1 is a sample count, a duration string a data-time wait."""

    def _is_zero() -> bool:
        """Every way to write "no debounce" that should say "omit the key" instead.

        True for null, the integer 0 (not False, not 0.0: those are wrong types,
        not zero) and a zero duration in any unit ("0ms", "0s", "0m", "0h"). The
        grammar refuses a leading 0, so these would otherwise get the generic
        message, which does not tell the author the fix is to leave the key out.
        """
        if value is None:
            return True
        if isinstance(value, str):
            return re.fullmatch(r"0(ms|s|m|h)", value) is not None
        return _is_int(value) and value == 0

    if _is_zero():
        raise ValueError(f"{path}: {key!r} is zero or null, omit it for no debounce")
    if isinstance(value, str):
        return Duration(_parse_duration(value, key, path))
    if not _is_int(value) or value < 1:
        raise ValueError(
            f"{path}: {key!r} must be a whole number of samples (>= 1) or a duration "
            f'string like "30s", not {value!r}'
        )
    # Checked here as well as by Samples, to name the file and the key.
    if value > MAX_SAMPLES:
        raise ValueError(f"{path}: {key!r} count is too large, the most is {MAX_SAMPLES}")
    return Samples(value)


def _is_number(value: object) -> bool:
    # json.loads accepts NaN and Infinity; a NaN threshold never fires, the
    # silent failure strict loading exists to prevent.
    return _is_int(value) or (isinstance(value, float) and math.isfinite(value))


def _anything(value: object) -> bool:
    # Stands in for a type test where the parser (_PARSERS) gives a better message.
    return True


def _is_label_names(value: object) -> bool:
    # A list of strings; a label listed twice is refused by the check itself
    # (Check), with a message saying so rather than "wrong type".
    return isinstance(value, list) and all(isinstance(name, str) for name in value)


def _parse_check(
    name: str,
    matcher: dict[str, str],
    threshold: float,
    debounce: Debounce | None = None,
    resolve_debounce: Debounce | None = None,
    max_gap: int | None = None,
    independent_by: Sequence[str] = (),
) -> Check:
    # Parameters are declared, not passed as **rest, so the types stay checked.
    return Check(
        name,
        matcher,
        threshold,
        debounce=debounce,
        resolve_debounce=resolve_debounce,
        max_gap=max_gap,
        independent_by=independent_by,
    )


# Keys read by a parser that names the key and file, in place of a type test.
_PARSERS: dict[str, Callable[[object, str, Path], object]] = {
    "debounce": _parse_debounce,
    "resolve_debounce": _parse_debounce,
    "max_gap": _parse_duration,
}
_RENAMED_KEYS = {"for_duration": "debounce", "resolve_for": "resolve_debounce"}

# type -> (constructor, required parameters, optional ones), each with its type test.
_CHECK_TYPES: dict[
    str,
    tuple[
        Callable[..., DecidingProjection],
        dict[str, Callable[[object], bool]],
        dict[str, Callable[[object], bool]],
    ],
] = {
    "threshold": (
        _parse_check,
        {"threshold": _is_number},
        {
            "debounce": _anything,
            "resolve_debounce": _anything,
            "max_gap": _anything,
            "independent_by": _is_label_names,
        },
    ),
}
