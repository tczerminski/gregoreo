"""A shard's configuration, read from a directory of JSON files.

    <dir>/shard.json      the shard's settings, every key optional:

        {
          "retention": "15d",
          "max_disk_bytes": null,
          "segment_size": 67108864,
          "future_margin": "10m",
          "scrapers": {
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
import sys
from collections.abc import Mapping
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
    canonical,
    check_of,
)
from gregoreo.facts.domain.scraping import ScrapersConfig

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
    # None: no `scrapers` key, every sample passes as it is (docs/adr/0034).
    scrapers: ScrapersConfig | None = None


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
        raise ValueError(
            f"{settings}: {value!r} is not a duration like '15d' (units ms, s, m, h, d)"
        )

    def _scrapers(value: object) -> ScrapersConfig:
        """The `scrapers` object: each key optional, with ScrapersConfig's default (docs/adr/0035).

        An object only, `null` refused: with no `scrapers` key every sample passes
        as it is. Options were `null` as a second way to say that (two spellings
        of one setting, where `{}` elects leaders and `null` does not, an easy
        slip in review) or one spelling (this).
        """
        if not isinstance(value, dict):
            raise ValueError(f"{settings}: 'scrapers' must be an object")
        unknown = sorted(set(value) - {"cluster_label", "replica_label", "failover_timeout"})
        if unknown:
            raise ValueError(
                f"{settings}: unknown key {', '.join(map(repr, unknown))} in 'scrapers'"
            )
        default = ScrapersConfig()
        labels = {"cluster_label": default.cluster_label, "replica_label": default.replica_label}
        for key in labels:
            if key in value:
                if not isinstance(value[key], str):
                    raise ValueError(f"{settings}: 'scrapers.{key}' must be a string")
                labels[key] = value[key]
        failover_timeout_ms = default.failover_timeout_ms
        if "failover_timeout" in value:
            failover_timeout_ms = _duration(value["failover_timeout"])
        try:
            return ScrapersConfig(
                cluster_label=labels["cluster_label"],
                replica_label=labels["replica_label"],
                failover_timeout_ms=failover_timeout_ms,
            )
        except ValueError as e:  # ScrapersConfig's own rules: names that differ, not __name__
            raise ValueError(f"{settings}: 'scrapers': {e}") from None

    def _only(values: Mapping[str, object], allowed: set[str], path: Path) -> None:
        unknown = sorted(set(values) - allowed)
        if unknown:
            raise ValueError(f"{path}: unknown key {', '.join(map(repr, unknown))}")

    directory = Path(directory)

    def _is_there(path: Path) -> bool:
        """Whether the directory holds this name; an OSError when nobody can tell.

        Only FileNotFoundError says "not there". Path.exists() answers False for
        any OSError: a directory without search permission, or a symlink whose
        target is gone (a mounted config's files are symlinks), would load as
        "no settings", the defaults, whose TTL deletes at the next roll what a
        longer one kept. os.path.lexists() sees the symlink and still hides the
        permission. Reading the file and catching FileNotFoundError takes the
        dangling symlink for no file.
        """
        try:
            path.lstat()
        except FileNotFoundError:
            return False
        return True

    # The settings file's former name (docs/adr/0074), refused whatever it holds
    # and before any other file is read. Every key is optional, so a start that
    # ignored it would run on the defaults, and the default TTL of 15 days would
    # delete, at the next roll, what a longer one kept. Options were ignoring it
    # (that loss), reading it as an alias (nothing is deployed, and two names
    # need a rule for when both are there) or refusing it (this).
    former = directory / "tenant.json"
    if _is_there(former):
        raise ValueError(f"{former}: was renamed, use 'shard.json'")

    # Read in two phases, the shard's file, then each check's file; each
    # closure sits right before the phase that calls it.
    class PastMax(float):
        """A JSON number past the largest float: infinity, told apart from the token `Infinity`."""

    def _read_object(path: Path) -> dict[str, object]:

        def _number(text: str) -> float:
            """A JSON number with a fraction or an exponent, marked when past the largest float.

            float() reads `1e400` as infinity, and so does json.loads the token
            `Infinity`: after loading, a number too large and a token that is no
            JSON number at all (RFC 8259) would be one value. Told apart here,
            where the text is still seen. float() of a number's text is never
            NaN (the tokens NaN and Infinity reach parse_constant, not this
            hook), so infinity is the one case to mark. Options were a marker
            for the tokens through `parse_constant` (then every other key's
            message would print the marker), a Decimal for the ones float()
            cannot hold (it printed as `Decimal('1E+400')` in every other key's
            message), or the infinity itself as a `PastMax`, a float (chosen):
            every key but the threshold reads and prints it as `inf`, as before.
            """
            value = float(text)
            return PastMax(value) if math.isinf(value) else value

        try:
            value = json.loads(path.read_text(encoding="utf-8"), parse_float=_number)
        # ValueError, not only JSONDecodeError (one of its subclasses): json
        # turns a number of over 4300 digits into an int, and int() refuses it
        # with a plain ValueError (Python's guard against quadratic-time
        # conversion), which would otherwise escape naming no file.
        except (ValueError, UnicodeDecodeError) as e:
            raise ValueError(f"{path}: not valid JSON ({e})") from None
        if not isinstance(value, dict):
            raise ValueError(f"{path}: expected a JSON object")
        return value

    settings = directory / "shard.json"
    values = _read_object(settings) if _is_there(settings) else {}
    _only(
        values,
        {"retention", "max_disk_bytes", "segment_size", "future_margin", "scrapers"},
        settings,
    )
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
            raise ValueError(f"{settings}: {key!r} must be a positive integer")
        return value

    max_disk = _optional_positive_int("max_disk_bytes")
    segment_size = _optional_positive_int("segment_size") or DEFAULT_SEGMENT_SIZE

    def _build_check(path: Path) -> DecidingProjection:
        check_values = _read_object(path)
        kind = check_values.get("type")
        if kind == "n_of_m":
            # Options: refuse as any unknown type (the list of types alone does not
            # say where "3 of 5" went), or name the way out (chosen): an old file
            # is a silent upgrade trap otherwise.
            raise ValueError(
                f'{path}: check type "n_of_m" was removed, use "threshold" '
                'with "debounce": <count> (consecutive samples above the threshold)'
            )
        # One kind of check (docs/adr/0043, docs/adr/0066): "threshold" is the
        # only type, so its keys are read one by one below, each typed exactly.
        # A table of types (per type a constructor and its keys' tests) stood
        # here while there were several; with one, its constructor, typed to
        # take any arguments, only hid the parameters' types from the type gate.
        if kind != "threshold":
            raise ValueError(f"{path}: unknown check type {kind!r} (one of threshold)")
        for old, new in _RENAMED_KEYS.items():
            if old in check_values:
                # The old keys held milliseconds as a bare integer; the new ones
                # read a bare integer as a count. Said here because a rename by
                # hand loads without an error (gregoreo/facts/docs/gotchas.md).
                raise ValueError(
                    f'{path}: {old!r} was renamed, use {new!r} (a count or e.g. "30s"); '
                    "an integer is now a count of samples, not milliseconds"
                )
        _only(
            check_values,
            {"type", "name", "matcher", "threshold", *_DEBOUNCES, "max_gap", "independent_by"},
            path,
        )
        for key in ("name", "matcher", "threshold"):
            if key not in check_values:
                raise ValueError(f"{path}: missing {key!r}")
        name, matcher = check_values["name"], check_values["matcher"]
        if not isinstance(name, str):
            raise ValueError(f"{path}: 'name' must be a string")
        if not isinstance(matcher, dict) or not all(
            isinstance(k, str) and isinstance(v, str) for k, v in matcher.items()
        ):
            raise ValueError(f"{path}: 'matcher' must be an object of strings")
        # The keys in this order, each refused with its own message: the
        # first wrong one is the one named.
        threshold = check_values["threshold"]
        # A JSON number of any size loads: an integer as an int, one with a
        # fraction or an exponent past the largest float as a PastMax
        # (_number). The check holds its threshold as a float (Check), so the
        # limit is where float() overflows, the same for every spelling. A
        # number with a fraction or an exponent that rounds to the largest
        # float loads as it, and one that rounds past it is too large; an
        # integer that rounds to it is not exact, refused below. For a
        # fraction or an exponent, float() itself tells (PastMax). For an
        # integer the limit is halfway from the largest float to the next
        # power of two, 2**1024 - 2**970: from there float() rounds up (a tie
        # goes to the even neighbour, and the largest float's mantissa is
        # odd) and raises. Options were float() inside an OverflowError catch
        # (a statement where the other refusals are one condition) or that
        # bound, derived from the largest float and its ulp (chosen). Refused
        # here, not left to Check: an integer past it would raise an
        # OverflowError there (math.isfinite) and a PastMax, infinity, a
        # ValueError of Check's own, neither naming the file. One fault, one
        # message naming the file, whatever the spelling or the sign.
        if isinstance(threshold, PastMax) or (
            _is_int(threshold) and abs(threshold) >= _FLOAT_OVERFLOWS
        ):
            raise ValueError(f"{path}: 'threshold' is too large, the most is {sys.float_info.max}")
        # json.loads accepts NaN and Infinity; a NaN threshold never fires, the
        # silent failure strict loading exists to prevent.
        if not (_is_int(threshold) or (isinstance(threshold, float) and math.isfinite(threshold))):
            raise ValueError(f"{path}: 'threshold' has the wrong type")
        # An integer a float cannot hold exactly (2**53 + 1, 10**308) would be
        # decided and hashed as its nearest float, a number the file does not
        # say. Options were rounding it silently (the check then decides on
        # a number nobody wrote), keeping and comparing it as an integer (a
        # second kind of threshold, and a new version for every integer one),
        # or refusing it naming the nearest float, the number to write
        # instead (chosen, docs/adr/0026). The cost: a huge integer threshold
        # is written as its float. A fraction or an exponent says the number
        # is a float, so it rounds as floats do and is not refused. The
        # refusal above leaves only an int or a finite float here, and a
        # finite float equals its own float(), so the test needs no int guard.
        if float(threshold) != threshold:
            raise ValueError(
                f"{path}: 'threshold' {threshold} is not exact as a float, "
                f"the nearest is {float(threshold)}"
            )
        debounce, resolve_debounce = (
            parse_debounce(check_values[key], key, path) if key in check_values else None
            for key in _DEBOUNCES
        )
        max_gap = (
            parse_duration(check_values["max_gap"], "max_gap", path)
            if "max_gap" in check_values
            else None
        )
        # A list of strings; a label listed twice is refused by the check itself
        # (Check), with a message saying so rather than "wrong type".
        independent_by = check_values.get("independent_by", [])
        if not isinstance(independent_by, list) or not all(
            isinstance(label, str) for label in independent_by
        ):
            raise ValueError(f"{path}: 'independent_by' has the wrong type")
        try:
            built = Check(
                name,
                matcher,
                threshold,
                debounce=debounce,
                resolve_debounce=resolve_debounce,
                max_gap=max_gap,
                independent_by=independent_by,
            )
            # The check of its canonical definition, so a file that loads is a
            # definition the log may hold: `check_of` is stricter than `Check`
            # (no empty name, no -0.0, at most 8 names in independent_by, at most
            # 16,384 bytes). Options were the same rules a second time in this
            # function, naming the file's key better, or the one validator every
            # reader of a definition trusts (chosen, docs/adr/0085).
            return check_of(canonical(built))
        # The check's own rules, e.g. a label listed twice in independent_by,
        # and the definition's.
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
    scrapers = _scrapers(values["scrapers"]) if "scrapers" in values else None
    return Config(Retention(ttl, max_disk, future_margin), segment_size, tuple(checks), scrapers)


def _is_int(value: object) -> TypeIs[int]:
    # bool is an int in Python; "threshold": true is a mistake, not a 1.
    # TypeIs, not bool: a caller that has asked knows `value` is an int, so
    # it compares and returns it without a cast. Options were `TypeGuard`
    # (narrows only where the answer is True, not after `if not _is_int`)
    # or `# type: ignore` at every use (hides real type errors too).
    return isinstance(value, int) and not isinstance(value, bool)


# The smallest integer float() rounds to infinity (OverflowError): the
# largest float plus half its ulp (see the threshold's refusal).
_FLOAT_OVERFLOWS = int(sys.float_info.max) + int(math.ulp(sys.float_info.max)) // 2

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


def parse_duration(value: object, key: str, path: Path) -> int:
    """`"<int><ms|s|m|h>"` as milliseconds, for `max_gap` and the debounces.

    Public: the check files' grammar, which the marble diagrams of
    gregoreo/facts/docs/checks.md are written in too (tests/marble.py)."""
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


def parse_debounce(value: object, key: str, path: Path) -> Debounce:
    """A JSON integer >= 1 is a sample count, a duration string a data-time wait.

    Public, as `parse_duration` is, for the marble diagrams."""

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
        return Duration(parse_duration(value, key, path))
    if not _is_int(value) or value < 1:
        raise ValueError(
            f"{path}: {key!r} must be a whole number of samples (>= 1) or a duration "
            f'string like "30s", not {value!r}'
        )
    # Checked here as well as by Samples, to name the file and the key.
    if value > MAX_SAMPLES:
        raise ValueError(f"{path}: {key!r} count is too large, the most is {MAX_SAMPLES}")
    return Samples(value)


_RENAMED_KEYS = {"for_duration": "debounce", "resolve_for": "resolve_debounce"}
_DEBOUNCES = ("debounce", "resolve_debounce")
