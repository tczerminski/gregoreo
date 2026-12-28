"""A shard's settings load from its config directory, and checks do not. A check has an
identity of name and content."""

import json
import re
from collections.abc import Callable
from pathlib import Path

import pytest

from gregoreo.facts.domain import Delivered
from gregoreo.facts.domain.checks import Check, Duration, Notification, Samples
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application.config import Config, Retention, load_config
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.delivering import delivering
from tests.stores import open_memory_store

CPU = {"__name__": "cpu"}
DAY_MS = 24 * 3600 * 1000


def write(directory: Path, relative: str, content: object) -> None:
    path = directory / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content if isinstance(content, str) else json.dumps(content))


def test_version_ignores_how_the_check_was_written() -> None:
    a = Check("cpu", {"host": "a", "__name__": "cpu"}, 0.9, debounce=Duration(30))
    b = Check("cpu", {"__name__": "cpu", "host": "a"}, 0.90, debounce=Duration(30))
    assert a.version == b.version
    assert a.identity == f"cpu@{a.version}"
    assert len(a.version) == 16
    assert Check("c", CPU, 1).version == Check("c", CPU, 1.0).version


def test_any_parameter_change_is_a_new_version() -> None:
    assert Check("cpu", CPU, 0.9).version != Check("cpu", CPU, 0.95).version
    base = Check("cpu", CPU, 0.9)
    for changed in (
        Check("cpu2", CPU, 0.9),
        Check("cpu", {"host": "a"}, 0.9),
        Check("cpu", CPU, 0.9, debounce=Duration(1)),
        Check("cpu", CPU, 0.9, resolve_debounce=Duration(1)),
        Check("cpu", CPU, 0.9, max_gap=1),
        Check("cpu", CPU, 0.9, debounce=Samples(3)),
    ):
        assert changed.version != base.version


def test_shard_defaults(tmp_path: Path) -> None:
    config = load_config(tmp_path)
    assert config == Config(Retention(15 * DAY_MS), 64 << 20)
    assert config.retention.max_disk_bytes is None
    assert config.retention.future_margin_ms == 600_000
    assert load_config(tmp_path).retention.ttl_ms == 15 * 24 * 3600 * 1000


def test_shard_file_sets_retention_and_segment_size(tmp_path: Path) -> None:
    write(
        tmp_path, "shard.json", {"retention": "36h", "max_disk_bytes": 1000, "segment_size": 4096}
    )
    config = load_config(tmp_path)
    assert config.retention == Retention(36 * 3600 * 1000, 1000)
    assert config.segment_size == 4096


def test_shard_file_sets_the_future_margin(tmp_path: Path) -> None:
    write(tmp_path, "shard.json", {"future_margin": "30s"})
    assert load_config(tmp_path).retention == Retention(15 * DAY_MS, None, 30_000)


@pytest.mark.parametrize(
    ("text", "ms"),
    [("5ms", 5), ("2s", 2000), ("3m", 180_000), ("1h", 3_600_000), ("15d", 15 * DAY_MS)],
)
def test_durations_have_a_unit(tmp_path: Path, text: str, ms: int) -> None:
    write(tmp_path, "shard.json", {"retention": text})
    assert load_config(tmp_path).retention.ttl_ms == ms


@pytest.mark.parametrize(
    "shard",
    [
        {"retention": "15"},
        {"retention": "d"},
        {"retention": "1w"},
        {"retention": "0d"},
        {"retention": 15},
        {"max_disk_bytes": "1000"},
        {"max_disk_bytes": True},
        {"segment_size": 1.5},
        {"segment_size": 0},
        {"ttl": "1d"},
        {"future_margin": 600_000},
        {"future_margin": "0m"},
        {"future_margin": "10"},
        {"future_margin": None},
        # More digits than int() converts (4300): refused naming the file,
        # not with Python's own error.
        {"retention": "1" * 4301 + "d"},
        '{"segment_size": ' + "1" * 4301 + "}",  # json.dumps can't write it either
    ],
)
def test_bad_shard_file_is_rejected_with_the_file_name(
    tmp_path: Path, shard: dict[str, object]
) -> None:
    write(tmp_path, "shard.json", shard)
    with pytest.raises(ValueError, match=r"/shard\.json: "):
        load_config(tmp_path)


# --- the scrapers' config (docs/adr/0034) ---------------------------------------


def test_no_scrapers_key_accepts_every_sample(tmp_path: Path) -> None:
    write(tmp_path, "shard.json", {"retention": "1d"})
    assert load_config(tmp_path).scrapers is None
    assert load_config(tmp_path / "nothing-here").scrapers is None


def test_an_empty_scrapers_object_takes_every_default(tmp_path: Path) -> None:
    # The defaults of ADR 0035: the cluster label is kept, so it is ours
    # (gregoreo_), the replica label is never stored, so it is __x__.
    write(tmp_path, "shard.json", {"scrapers": {}})
    assert load_config(tmp_path).scrapers == ScrapersConfig(
        "gregoreo_cluster", "__replica__", 30_000
    )


def test_each_scrapers_key_has_its_own_default(tmp_path: Path) -> None:
    write(tmp_path, "shard.json", {"scrapers": {"cluster_label": "pair"}})
    assert load_config(tmp_path).scrapers == ScrapersConfig("pair", "__replica__", 30_000)
    write(
        tmp_path,
        "shard.json",
        {"scrapers": {"replica_label": "replica", "failover_timeout": "1m"}},
    )
    assert load_config(tmp_path).scrapers == ScrapersConfig("gregoreo_cluster", "replica", 60_000)


@pytest.mark.parametrize(
    ("scrapers", "match"),
    [
        ({"failover": "30s"}, r"shard.json: unknown key 'failover' in 'scrapers'"),
        ({"cluster_label": "x", "replica_label": "x"}, r"shard.json: 'scrapers': .*must differ"),
        ({"replica_label": "gregoreo_cluster"}, r"shard.json: 'scrapers': .*must differ"),
        (
            {"cluster_label": "__name__"},
            r"shard.json: 'scrapers': neither the cluster label nor the replica label can be '__name__'",
        ),
        (
            {"cluster_label": ""},
            r"shard.json: 'scrapers': the cluster label and the replica label must not be empty",
        ),
        ({"failover_timeout": "30"}, r"shard.json: '30' is not a duration"),
        ({"failover_timeout": "0s"}, r"shard.json: '0s' is not a duration"),
        ({"failover_timeout": 30_000}, r"shard.json: 30000 is not a duration"),
        ({"cluster_label": 1}, r"shard.json: 'scrapers.cluster_label' must be a string"),
        ({"replica_label": None}, r"shard.json: 'scrapers.replica_label' must be a string"),
        (None, r"shard.json: 'scrapers' must be an object"),
        ([], r"shard.json: 'scrapers' must be an object"),
    ],
)
def test_a_bad_scrapers_section_is_rejected(
    tmp_path: Path, scrapers: dict[str, object], match: str
) -> None:
    write(tmp_path, "shard.json", {"scrapers": scrapers})
    with pytest.raises(ValueError, match=match):
        load_config(tmp_path)


def test_the_former_scrapers_key_is_refused_as_any_unknown_key(tmp_path: Path) -> None:
    # `scrapers` was `ha`. No alias, and no message of its own: nothing is
    # deployed. Refused, never ignored: ignored, there would be no scrapers'
    # config and every replica's samples stored.
    write(tmp_path, "shard.json", {"ha": {"failover_timeout": "30s"}})
    with pytest.raises(ValueError, match=r"/shard\.json: unknown key 'ha'$"):
        load_config(tmp_path)


@pytest.mark.parametrize("text", ["{not json", "[]", '"x"'])
def test_a_file_that_is_not_a_json_object_is_rejected(tmp_path: Path, text: str) -> None:
    write(tmp_path, "shard.json", text)
    with pytest.raises(ValueError, match=r"/shard\.json: "):
        load_config(tmp_path)


# --- the settings file's former name (docs/adr/0074) ----------------------------


def _former_name_refused(directory: Path) -> None:
    """`load_config` refuses `directory` for its `tenant.json`, with this message alone."""
    with pytest.raises(ValueError, match="was renamed") as refused:
        load_config(directory)
    assert str(refused.value) == f"{directory}/tenant.json: was renamed, use 'shard.json'"


@pytest.mark.parametrize(
    "content",
    [
        b'{"retention": "90d"}',
        b"{}",
        b"",
        b"{not json",
        b"[]",
        b"\xff\xfe",  # not UTF-8
    ],
)
def test_a_settings_file_of_the_former_name_is_refused_whatever_it_holds(
    tmp_path: Path, content: bytes
) -> None:
    # Refused, never ignored: every key is optional, so a start that ignored
    # it would run on the defaults, and at the next roll a TTL of 15 days
    # would delete what the file's longer one kept.
    (tmp_path / "tenant.json").write_bytes(content)
    _former_name_refused(tmp_path)


def test_a_directory_of_the_settings_file_s_former_name_is_refused(tmp_path: Path) -> None:
    (tmp_path / "tenant.json").mkdir()
    _former_name_refused(tmp_path)


@pytest.mark.parametrize("shard", ['{"retention": "90d"}', "{not json", '{"ttl": "1d"}'])
def test_the_former_name_is_refused_beside_a_shard_file(tmp_path: Path, shard: str) -> None:
    # Two files, and which one was meant is not guessed. The former name is
    # what is said even when `shard.json` is bad too: no file is read before it.
    write(tmp_path, "shard.json", shard)
    write(tmp_path, "tenant.json", {"retention": "90d"})
    _former_name_refused(tmp_path)


def test_the_former_name_is_refused_before_a_checks_entry(tmp_path: Path) -> None:
    write(tmp_path, "tenant.json", {"retention": "90d"})
    write(tmp_path, "checks/cpu.json", "{}")
    _former_name_refused(tmp_path)


def test_a_dangling_symlink_of_the_former_name_is_refused(tmp_path: Path) -> None:
    # It is there, whatever it points at: `exists()` says no.
    (tmp_path / "tenant.json").symlink_to(tmp_path / "gone")
    _former_name_refused(tmp_path)


# --- a config that is there but can't be read (docs/adr/0074) -------------------
#
# Only what is not there counts as absent. Read as absent, a settings file
# would mean the default TTL, which at the next roll deletes what a longer one
# kept. A symlink whose target is gone is what a mounted config (a Kubernetes
# ConfigMap's files are symlinks) can look like. An OSError, which every
# command reports in one line.


def test_a_shard_file_that_is_a_dangling_symlink_is_refused(tmp_path: Path) -> None:
    (tmp_path / "shard.json").symlink_to(tmp_path / "gone")
    with pytest.raises(OSError, match=r"/shard\.json"):
        load_config(tmp_path)


@pytest.mark.parametrize("held", ["shard.json", "tenant.json"])
def test_a_config_directory_that_can_t_be_searched_is_refused(tmp_path: Path, held: str) -> None:
    # Mode 0600: it lists its names and opens none of them. Which path the
    # error names is left open.
    config = tmp_path / "config"
    write(config, held, "{}")
    config.chmod(0o600)
    try:
        with pytest.raises(PermissionError):
            load_config(config)
    finally:
        config.chmod(0o700)


def test_a_config_directory_that_is_a_file_is_refused(tmp_path: Path) -> None:
    # Not a directory is not "not there": only a missing one means the defaults.
    write(tmp_path, "config", "{}")
    with pytest.raises(NotADirectoryError):
        load_config(tmp_path / "config")


def test_a_shard_file_that_is_a_symlink_loads(tmp_path: Path) -> None:
    # A mounted config's usual form: only a symlink that leads nowhere is refused.
    write(tmp_path, "mounted.json", {"retention": "90d"})
    (tmp_path / "shard.json").symlink_to(tmp_path / "mounted.json")
    assert load_config(tmp_path).retention.ttl_ms == 90 * DAY_MS


# --- numbers past the largest float ------------------------------------------------
#
# json.loads reads one as infinity. Each key refuses it by its own rule.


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


# --- checks are not read from a config (docs/adr/0089) ------------------------------
#
# Refused, never ignored: whoever writes a check there would take it to run.


def _file(checks: Path) -> None:
    checks.write_text("{}")


def _hot(checks: Path) -> None:
    checks.mkdir()
    (checks / "hot.json").write_text(
        '{"type": "threshold", "name": "hot", "matcher": {"__name__": "temp"}, "threshold": 0.9}'
    )


def _link(checks: Path) -> None:
    (checks.parent.parent / "elsewhere").mkdir()
    checks.symlink_to(checks.parent.parent / "elsewhere")


def _dangling(checks: Path) -> None:
    checks.symlink_to(checks.parent / "gone")


def _closed(checks: Path) -> None:
    checks.mkdir(mode=0)


# What may stand in a config directory by the name `checks`.
CHECKS_ENTRIES = {
    "a check": _hot,
    "an empty directory": Path.mkdir,
    "a directory nobody may read": _closed,
    "a file": _file,
    "a link": _link,
    "a link that leads nowhere": _dangling,
}


def checks_refused(directory: Path) -> str:
    """What is said of a config directory with a `checks` entry."""
    return (
        f"{directory}/checks: checks are not read from a config; "
        "define them with `gregoreo checks define`"
    )


@pytest.mark.parametrize("make", CHECKS_ENTRIES.values(), ids=CHECKS_ENTRIES.keys())
@pytest.mark.parametrize("shard", [None, '{"retention": "90d"}', "{not json"])
def test_a_checks_entry_is_refused_whatever_it_is(
    tmp_path: Path, make: Callable[[Path], None], shard: str | None
) -> None:
    """Beside a settings file too, and before that is read."""
    config = tmp_path / "config"
    config.mkdir()
    if shard is not None:
        write(config, "shard.json", shard)
    make(config / "checks")
    with pytest.raises(ValueError, match="checks are not read") as refused:
        load_config(config)
    assert str(refused.value) == checks_refused(config)


@pytest.mark.parametrize("name", ["checks.json", "check", "Checks", "hot.json"])
def test_an_entry_of_another_name_is_no_checks_entry(tmp_path: Path, name: str) -> None:
    write(tmp_path, name, "{}")
    assert load_config(tmp_path) == Config(Retention(15 * DAY_MS), 64 << 20)


# --- a check's version ----------------------------------------------------------------


def test_transitions_and_deliveries_carry_the_version() -> None:
    seen = []

    class Receiver:
        def notify(self, notification: Notification) -> list[Receipt]:
            seen.append(notification)
            return [Receipt("alice", "slack", "#oncall")]

    check = Check("hot", CPU, 0.9)
    medium = MemoryMedium()
    with delivering(open_memory_store(medium, [check]), Receiver()) as store:
        store.append(CPU, timestamp=1, value=1.0)
    assert [t.version for t in seen] == [check.version]
    log = LogWriter(medium)
    delivered = [r.event for r in log.recover()[1] if isinstance(r.event, Delivered)]
    assert [d.name.version for e in delivered for d in e.deliveries] == [check.version]
