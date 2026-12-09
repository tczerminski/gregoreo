from bench.rules import Rule, make_rules
from bench.stack import (
    STACK_PRESETS,
    StackConfig,
    match_detections,
    parse_time,
    promql_rule,
    rules_yaml,
)
from bench.workload import Anomaly, Workload
from gregoreo.domain.checks import NOfMCheck, ThresholdCheck


def test_threshold_rule_carries_for_and_keep_firing_for_in_seconds():
    check = ThresholdCheck("c1", {"job": "j01"}, threshold=0.9, for_duration=3, resolve_for=5)
    rule = promql_rule(Rule(check, {"job": "j01", "metric": "m2"}), scrape_s=10)
    assert rule == {
        "alert": "c1",
        "expr": 'bench_value{job="j01",metric="m2"} > 0.9',
        "for": "30s",
        "keep_firing_for": "50s",
    }


def test_n_of_m_rule_counts_over_m_scrapes():
    check = NOfMCheck("c2", {}, threshold=0.9, n=3, m=5)
    rule = promql_rule(Rule(check, {}), scrape_s=10)
    assert rule == {"alert": "c2", "expr": "count_gt_over_time(bench_value{}[50s], 0.9) >= 3"}


def test_rules_yaml_has_one_rule_per_check():
    workload = Workload.generate("mixed", 1000, 30, 7)
    text = rules_yaml(make_rules(workload, 100), interval=15)
    assert text.count("- alert:") == 100
    assert "interval: 15s" in text


def test_parse_time_accepts_go_nanoseconds():
    assert parse_time("1970-01-01T00:00:01.123456789Z") == 1.123456
    assert parse_time("1970-01-01T00:00:02Z") == 2.0


def _workload(*anomalies: Anomaly) -> Workload:
    return Workload("mixed", 10, 100, 0, tuple(anomalies))


def test_detection_needs_a_new_alert_after_the_anomaly_started():
    w = _workload(Anomaly(1, 5, 2), Anomaly(1, 20, 2))
    t0, scrape = 1000.0, 10.0
    # First anomaly due at 1050: an alert starting at 1060, received at 1095.
    # Second (due 1200) only sees the first alert again: merged, so missed.
    alerts = {1: [(1060.0, 1095.0)]}
    assert match_detections(w, t0, scrape, alerts) == [45.0, None]


def test_detection_takes_the_first_receipt_of_a_matching_alert():
    w = _workload(Anomaly(2, 5, 2))
    alerts = {2: [(1040.0, 1041.0), (1050.0, 1070.0), (1060.0, 1065.0)]}
    # The alert from before the anomaly (1040) does not count.
    assert match_detections(w, 1000.0, 10.0, alerts) == [15.0]


def test_plans_measure_a_baseline_for_every_n():
    for preset in STACK_PRESETS.values():
        plan = preset.plan()
        for n in preset.ns:
            assert StackConfig("vm", n, 0) in plan
            assert StackConfig("gregoreo", n, 0) in plan


def test_gregoreo_node_scales_durations_to_milliseconds():
    from bench.stack_node import scaled

    check = ThresholdCheck("c1", {"job": "j01"}, threshold=0.9, for_duration=3, resolve_for=5)
    out = scaled(Rule(check, {"job": "j01"}), 10_000)
    assert (out.name, out.threshold, out.for_duration, out.resolve_for) == (
        "c1",
        0.9,
        30_000,
        50_000,
    )
    n_of_m = NOfMCheck("c2", {}, threshold=0.9, n=3, m=5)
    assert scaled(Rule(n_of_m, {}), 10_000) is n_of_m


def test_gregoreo_node_scales_every_rule_of_the_mixed_set():
    from bench.stack_node import scaled

    workload = Workload.generate("mixed", 1000, 30, 7)
    assert len([scaled(r, 10_000) for r in make_rules(workload, 100)]) == 100
