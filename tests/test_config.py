"""Checks have an identity of name and content, and load from JSON files."""

import json

import pytest

from gregoreo.facts.domain import Delivered
from gregoreo.facts.domain.checks import Duration, Samples, ThresholdCheck
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.ha import HaConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.tenant_log import TenantLog
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.application.config import Config, Retention, load_config

CPU = {"__name__": "cpu"}
DAY_MS = 24 * 3600 * 1000


def write(directory, relative, content):
    path = directory / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content if isinstance(content, str) else json.dumps(content))


def test_version_ignores_how_the_check_was_written():
    a = ThresholdCheck("cpu", {"host": "a", "__name__": "cpu"}, 0.9, debounce=Duration(30))
    b = ThresholdCheck("cpu", {"__name__": "cpu", "host": "a"}, 0.90, debounce=Duration(30))
    assert a.version == b.version and a.identity == f"cpu@{a.version}"
    assert len(a.version) == 16
    assert ThresholdCheck("c", CPU, 1).version == ThresholdCheck("c", CPU, 1.0).version


def test_any_parameter_change_is_a_new_version():
    assert ThresholdCheck("cpu", CPU, 0.9).version != ThresholdCheck("cpu", CPU, 0.95).version
    base = ThresholdCheck("cpu", CPU, 0.9)
    for changed in (
        ThresholdCheck("cpu2", CPU, 0.9),
        ThresholdCheck("cpu", {"host": "a"}, 0.9),
        ThresholdCheck("cpu", CPU, 0.9, debounce=Duration(1)),
        ThresholdCheck("cpu", CPU, 0.9, resolve_debounce=Duration(1)),
        ThresholdCheck("cpu", CPU, 0.9, max_gap=1),
        ThresholdCheck("cpu", CPU, 0.9, debounce=Samples(3)),
    ):
        assert changed.version != base.version


def test_loaded_check_has_the_version_of_the_same_check_built_in_code(tmp_path):
    write(
        tmp_path,
        "checks/cpu.json",
        {
            "type": "threshold",
            "name": "cpu",
            "matcher": {"host": "a", "__name__": "cpu"},
            "threshold": 0.90,
            "debounce": "30ms",
            "max_gap": "60ms",
        },
    )
    write(
        tmp_path,
        "checks/flap.json",
        '{"type": "threshold", "name": "flap", "matcher": {}, "threshold": 1, "debounce": 3}',
    )
    config = load_config(tmp_path)
    cpu, flap = config.checks
    built = ThresholdCheck(
        "cpu", {"__name__": "cpu", "host": "a"}, 0.9, debounce=Duration(30), max_gap=60
    )
    assert cpu.version == built.version
    assert flap.version == ThresholdCheck("flap", {}, 1.0, debounce=Samples(3)).version


def test_tenant_defaults(tmp_path):
    config = load_config(tmp_path)
    assert config == Config(Retention(15 * DAY_MS), 64 << 20, ())
    assert config.retention.max_disk_bytes is None
    assert config.retention.future_margin_ms == 600_000
    assert load_config(tmp_path).retention.ttl_ms == 15 * 24 * 3600 * 1000


def test_tenant_file_sets_retention_and_segment_size(tmp_path):
    write(
        tmp_path, "tenant.json", {"retention": "36h", "max_disk_bytes": 1000, "segment_size": 4096}
    )
    config = load_config(tmp_path)
    assert config.retention == Retention(36 * 3600 * 1000, 1000)
    assert config.segment_size == 4096


def test_tenant_file_sets_the_future_margin(tmp_path):
    write(tmp_path, "tenant.json", {"future_margin": "30s"})
    assert load_config(tmp_path).retention == Retention(15 * DAY_MS, None, 30_000)


@pytest.mark.parametrize(
    ("text", "ms"),
    [("5ms", 5), ("2s", 2000), ("3m", 180_000), ("1h", 3_600_000), ("15d", 15 * DAY_MS)],
)
def test_durations_have_a_unit(tmp_path, text, ms):
    write(tmp_path, "tenant.json", {"retention": text})
    assert load_config(tmp_path).retention.ttl_ms == ms


@pytest.mark.parametrize(
    "tenant",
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
def test_bad_tenant_file_is_rejected_with_the_file_name(tmp_path, tenant):
    write(tmp_path, "tenant.json", tenant)
    with pytest.raises(ValueError, match="tenant.json"):
        load_config(tmp_path)


# --- HA (docs/adr/0034) ---------------------------------------------------------------


def test_no_ha_key_means_ha_is_off(tmp_path):
    write(tmp_path, "tenant.json", {"retention": "1d"})
    assert load_config(tmp_path).ha is None
    assert load_config(tmp_path / "nothing-here").ha is None


def test_an_empty_ha_object_takes_every_default(tmp_path):
    # The defaults of ADR 0035: the cluster label is kept, so it is ours
    # (gregoreo_), the replica label is never stored, so it is __x__.
    write(tmp_path, "tenant.json", {"ha": {}})
    assert load_config(tmp_path).ha == HaConfig("gregoreo_cluster", "__replica__", 30_000)


def test_each_ha_key_has_its_own_default(tmp_path):
    write(tmp_path, "tenant.json", {"ha": {"cluster_label": "pair"}})
    assert load_config(tmp_path).ha == HaConfig("pair", "__replica__", 30_000)
    write(tmp_path, "tenant.json", {"ha": {"replica_label": "replica", "failover_timeout": "1m"}})
    assert load_config(tmp_path).ha == HaConfig("gregoreo_cluster", "replica", 60_000)


@pytest.mark.parametrize(
    ("ha", "match"),
    [
        ({"failover": "30s"}, r"tenant.json: unknown key 'failover' in 'ha'"),
        ({"cluster_label": "x", "replica_label": "x"}, r"tenant.json: 'ha': .*must differ"),
        ({"replica_label": "gregoreo_cluster"}, r"tenant.json: 'ha': .*must differ"),
        ({"cluster_label": "__name__"}, r"tenant.json: 'ha': .*'__name__'"),
        ({"cluster_label": ""}, r"tenant.json: 'ha': .*must not be empty"),
        ({"failover_timeout": "30"}, r"tenant.json: '30' is not a duration"),
        ({"failover_timeout": "0s"}, r"tenant.json: '0s' is not a duration"),
        ({"failover_timeout": 30_000}, r"tenant.json: 30000 is not a duration"),
        ({"cluster_label": 1}, r"tenant.json: 'ha.cluster_label' must be a string"),
        ({"replica_label": None}, r"tenant.json: 'ha.replica_label' must be a string"),
        (None, r"tenant.json: 'ha' must be an object"),
        ([], r"tenant.json: 'ha' must be an object"),
    ],
)
def test_a_bad_ha_section_is_rejected(tmp_path, ha, match):
    write(tmp_path, "tenant.json", {"ha": ha})
    with pytest.raises(ValueError, match=match):
        load_config(tmp_path)


@pytest.mark.parametrize("text", ["{not json", "[]", '"x"'])
def test_a_file_that_is_not_a_json_object_is_rejected(tmp_path, text):
    write(tmp_path, "tenant.json", text)
    with pytest.raises(ValueError, match="tenant.json"):
        load_config(tmp_path)


GOOD = {"type": "threshold", "name": "cpu", "matcher": {}, "threshold": 0.9}


def rejected(tmp_path, check, match="cpu.json"):
    write(tmp_path, "checks/cpu.json", check)
    with pytest.raises(ValueError, match=match):
        load_config(tmp_path)


def test_unknown_key_is_rejected_with_the_file_name(tmp_path):
    rejected(tmp_path, GOOD | {"treshold": 1})


def test_unknown_type_is_rejected_with_the_file_name(tmp_path):
    rejected(tmp_path, GOOD | {"type": "anomaly"})
    rejected(tmp_path, {k: v for k, v in GOOD.items() if k != "type"})


def test_wrongly_typed_parameter_is_rejected(tmp_path):
    rejected(tmp_path, GOOD | {"threshold": "0.9"})
    rejected(tmp_path, GOOD | {"threshold": True})
    rejected(tmp_path, GOOD | {"debounce": 1.5})
    rejected(tmp_path, GOOD | {"max_gap": "1"})
    rejected(tmp_path, GOOD | {"name": 3})
    rejected(tmp_path, GOOD | {"matcher": {"host": 1}})
    rejected(tmp_path, GOOD | {"matcher": []})


@pytest.mark.parametrize("bad", ["NaN", "Infinity", "-Infinity"])
def test_non_finite_threshold_is_rejected(tmp_path, bad):
    text = f'{{"type": "threshold", "name": "cpu", "matcher": {{}}, "threshold": {bad}}}'
    rejected(tmp_path, text)


def test_missing_parameter_is_rejected(tmp_path):
    rejected(tmp_path, {k: v for k, v in GOOD.items() if k != "threshold"})
    rejected(tmp_path, {k: v for k, v in GOOD.items() if k != "name"})


def test_a_check_that_refuses_its_parameters_is_rejected_with_the_file_name(tmp_path):
    rejected(tmp_path, GOOD | {"debounce": -1})


def test_n_of_m_type_is_refused_with_a_hint(tmp_path):
    old = {**GOOD, "type": "n_of_m", "n": 3, "m": 5}
    rejected(tmp_path, old, match=r'cpu\.json.*n_of_m.*removed.*"threshold".*"debounce": <count>')


def test_two_files_with_one_check_name_are_rejected(tmp_path):
    write(tmp_path, "checks/a.json", GOOD)
    write(tmp_path, "checks/b.json", GOOD)
    with pytest.raises(ValueError, match="b.json"):
        load_config(tmp_path)


def test_checks_load_in_file_name_order_and_other_files_are_ignored(tmp_path):
    write(tmp_path, "checks/b.json", GOOD | {"name": "b"})
    write(tmp_path, "checks/a.json", GOOD | {"name": "a"})
    write(tmp_path, "checks/notes.txt", "not a check")
    assert [c.name for c in load_config(tmp_path).checks] == ["a", "b"]


def test_transitions_and_deliveries_carry_the_version():
    seen = []

    class Notifier:
        def notify(self, transition):
            seen.append(transition)
            return [Receipt("alice", "slack", "#oncall")]

    check = ThresholdCheck("hot", CPU, 0.9)
    medium = MemoryMedium()
    with open_memory_store(medium, [check], Notifier()) as store:
        store.append(CPU, timestamp=1, value=1.0)
    assert [t.version for t in seen] == [check.version]
    log = TenantLog(medium)
    delivered = [r.event for r in log.recover()[1] if isinstance(r.event, Delivered)]
    assert [d.version for e in delivered for d in e.deliveries] == [check.version]


def loaded(tmp_path, **extra):
    write(tmp_path, "checks/cpu.json", GOOD | extra)
    (check,) = load_config(tmp_path).checks
    return check


def test_debounce_integer_is_a_count(tmp_path):
    check = loaded(tmp_path, debounce=3, resolve_debounce=2)
    assert check.debounce == Samples(3) and check.resolve_debounce == Samples(2)
    assert loaded(tmp_path).debounce is None and loaded(tmp_path).resolve_debounce is None


@pytest.mark.parametrize(
    ("text", "ms"), [("30s", 30_000), ("500ms", 500), ("5m", 300_000), ("1h", 3_600_000)]
)
def test_debounce_string_is_a_duration(tmp_path, text, ms):
    check = loaded(tmp_path, debounce=text, resolve_debounce=text)
    assert check.debounce == Duration(ms) and check.resolve_debounce == Duration(ms)


def test_max_gap_is_a_duration_string(tmp_path):
    assert loaded(tmp_path, max_gap="60s").max_gap == 60_000
    assert loaded(tmp_path).max_gap is None
    rejected(tmp_path, GOOD | {"max_gap": 60}, match=r"cpu\.json.*max_gap.*\"60s\"")


@pytest.mark.parametrize("key", ["debounce", "resolve_debounce"])
@pytest.mark.parametrize(
    "bad", [True, 3.0, "3", "30 s", "-5s", "5x", 0, "0s", "1m30s", None, 2**32, f"{2**63}ms"]
)
def test_near_miss_debounce_values_are_refused(tmp_path, key, bad):
    rejected(tmp_path, GOOD | {key: bad}, match=rf"cpu\.json.*{key}")


@pytest.mark.parametrize("bad", [0, None, "0s", "0ms", "0m", "0h"])
def test_zero_debounce_says_to_omit_it(tmp_path, bad):
    rejected(tmp_path, GOOD | {"debounce": bad}, match="omit it for no debounce")


def test_count_too_large_to_ever_fire_says_so(tmp_path):
    assert loaded(tmp_path, debounce=2**32 - 1).debounce == Samples(2**32 - 1)
    rejected(tmp_path, GOOD | {"debounce": 2**32}, match="too large")


def test_duration_over_the_timestamp_range_says_so(tmp_path):
    assert loaded(tmp_path, debounce=f"{2**63 - 1}ms").debounce == Duration(2**63 - 1)
    rejected(tmp_path, GOOD | {"max_gap": f"{2**63}ms"}, match="too large")
    # One digit more than the most, in the largest unit too.
    rejected(tmp_path, GOOD | {"max_gap": f"{10**19}ms"}, match=r"cpu\.json.*max_gap.*too large")
    rejected(tmp_path, GOOD | {"max_gap": f"{10**19}h"}, match=r"cpu\.json.*max_gap.*too large")


def test_a_duration_with_more_digits_than_int_converts_names_file_and_key(tmp_path):
    # int() refuses a string of over 4300 digits with an error of its own,
    # which names neither the file nor the key.
    huge = "1" * 4301 + "ms"
    rejected(tmp_path, GOOD | {"debounce": huge}, match=r"cpu\.json.*'debounce'.*too large")


def test_a_count_with_more_digits_than_int_converts_names_the_file(tmp_path):
    rejected(tmp_path, '{"type": "threshold", "debounce": ' + "1" * 4301 + "}")


@pytest.mark.parametrize("bad", [False, 0.0])
def test_false_and_zero_point_zero_are_wrong_types_not_zero(tmp_path, bad):
    # Not "omit it": the fix for `false` or `0.0` is not to leave the key out.
    rejected(tmp_path, GOOD | {"debounce": bad}, match="whole number of samples")


@pytest.mark.parametrize(
    ("old", "new"), [("for_duration", "debounce"), ("resolve_for", "resolve_debounce")]
)
def test_old_keys_are_refused_with_their_replacement(tmp_path, old, new):
    rejected(tmp_path, GOOD | {old: 30}, match=rf"cpu\.json.*{old}.*{new}")
    # The old keys held milliseconds: renamed by hand, 30000 would be samples.
    rejected(
        tmp_path, GOOD | {old: 30}, match="an integer is now a count of samples, not milliseconds"
    )
