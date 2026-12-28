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

Checks are not here: a client defines them through the port, and the log keeps
them (docs/adr/0089).

Why JSON: `json` is in the standard library (runtime stays standard-library
only). YAML and TOML were the other options; TOML parses in the standard
library too but has no `null`, and nothing here needs comments badly enough to
take a dependency.

Why strict (an unknown key and a wrong type refuse): a typo like "retension"
silently ignored would run on the default, and the error is only found when
data is gone. Every error names the file.
"""

import json
from dataclasses import dataclass
from pathlib import Path

from gregoreo.facts.domain.scraping import ScrapersConfig

DEFAULT_TTL_MS = 15 * 24 * 3600 * 1000
DEFAULT_SEGMENT_SIZE = 64 << 20
DEFAULT_FUTURE_MARGIN_MS = 600_000
_UNITS_MS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000}
# The most digits a duration's number can have and still fit (timestamps are i64
# ms), in any unit. Counted before int(): int() refuses a string of over 4300
# digits with an error of its own, naming no file and no key. Options were
# catching that error (it depends on a runtime setting,
# sys.set_int_max_str_digits) or counting digits first (chosen).
_DIGITS_MAX = len(str(2**63 - 1))


@dataclass(frozen=True)
class Retention:
    ttl_ms: int
    max_disk_bytes: int | None = None
    future_margin_ms: int = DEFAULT_FUTURE_MARGIN_MS


@dataclass(frozen=True)
class Config:
    retention: Retention
    segment_size: int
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

    # docs/adr/0089. Refused whatever it is, before any file is read: a file here defines no
    # check, and whoever wrote one would take it to run. Options were a warning (one line at a
    # start, read by nobody until an alert is missing) or this. Cost: an empty directory left
    # behind refuses the start too.
    checks = directory / "checks"
    if _is_there(checks):
        raise ValueError(
            f"{checks}: checks are not read from a config; "
            "define them with `gregoreo checks define`"
        )

    settings = directory / "shard.json"

    def _read_settings() -> dict[str, object]:
        if not _is_there(settings):
            return {}
        try:
            value = json.loads(settings.read_text(encoding="utf-8"))
        # ValueError, not only JSONDecodeError (one of its subclasses): json
        # turns a number of over 4300 digits into an int, and int() refuses it
        # with a plain ValueError (Python's guard against quadratic-time
        # conversion), which would otherwise escape naming no file.
        except (ValueError, UnicodeDecodeError) as e:
            raise ValueError(f"{settings}: not valid JSON ({e})") from None
        if not isinstance(value, dict):
            raise ValueError(f"{settings}: expected a JSON object")
        known = {"retention", "max_disk_bytes", "segment_size", "future_margin", "scrapers"}
        if unknown := sorted(set(value) - known):
            raise ValueError(f"{settings}: unknown key {', '.join(map(repr, unknown))}")
        return value

    values = _read_settings()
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
        # bool is an int in Python; `true` is a mistake, not a 1.
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError(f"{settings}: {key!r} must be a positive integer")
        return value

    max_disk = _optional_positive_int("max_disk_bytes")
    segment_size = _optional_positive_int("segment_size") or DEFAULT_SEGMENT_SIZE

    scrapers = _scrapers(values["scrapers"]) if "scrapers" in values else None
    return Config(Retention(ttl, max_disk, future_margin), segment_size, scrapers)
