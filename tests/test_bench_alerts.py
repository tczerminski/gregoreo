"""What the benchmarks take as an alert's decision is what `ingest` decided, field by field.

`ingest` sends nothing, so a benchmark sees a decision through a projection
(bench/alerts.py), which puts it together from the facts. A wrong time or series in it would
only make a published latency wrong. The expected decisions are written out here, and what
the store owes, which it makes on another way, has to say the same.
"""

import json
import sys
import time
from pathlib import Path
from typing import Any, override

import pytest

from bench import runner, stack_node, validate
from bench.alerts import Alerts
from bench.rules import REFERENCE_CHECK, make_rules
from bench.workload import THRESHOLD, Workload
from gregoreo.facts.domain import DomainEvent, Labels, Recorded, SampleAppended, SeriesId
from gregoreo.facts.domain.checks import Alert, AlertTransition, Cause, Check
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.application import TimeSeriesStore
from tests.port_client import socket_directory
from tests.stores import open_test_store

OK, FIRING = Alert.State.OK, Alert.State.FIRING
CPU = {"__name__": "cpu"}


def host(name: str) -> dict[str, str]:
    return {**CPU, "host": name}


def cpu() -> Check:
    return Check("cpu", CPU, 0.9, independent_by=["host"])


def decision(
    name: str,
    change: tuple[Alert.State, Alert.State],
    lsn: int | None,
    series: SeriesId | None,
    at: int,
    value: float,
) -> AlertTransition:
    assert lsn is not None
    assert series is not None
    group, labels = Labels.of({"host": name}), Labels.of(host(name))
    was, now = change
    return AlertTransition(
        "cpu", cpu().version, group, was, now, lsn, at, series, labels, value, Cause.SAMPLE
    )


def test_each_decision_is_told_with_its_own_sample_and_series() -> None:
    told: list[AlertTransition] = []
    with open_test_store(MemoryMedium(), [cpu(), Alerts(told.append)]) as store:
        batch = [(host("a"), 5, 0.95), (host("b"), 6, 0.1), (host("c"), 7, 0.97)]
        result = store.append_batch(batch)
        a, _, c = result.lsns
        a_id, _, c_id = result.series_ids
        a2 = store.append(host("a"), 8, 0.2)
        assert told == [
            decision("a", (OK, FIRING), a, a_id, 5, 0.95),
            decision("c", (OK, FIRING), c, c_id, 7, 0.97),
            decision("a", (FIRING, OK), a2, a_id, 8, 0.2),
        ]
        assert told == list(store.owed)


@pytest.mark.parametrize("mode", ["memory", "wal", "wal-batch"])
def test_a_run_without_checks_pays_for_the_projection_too(
    mode: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # It costs a call per sample, which would otherwise count as the price of the checks.
    seen = {"push": 0, "poll": 0}
    running = ""

    class Counted(Alerts):
        @override
        def apply(self, entry: Recorded[DomainEvent]) -> None:
            seen[running] += isinstance(entry.event, SampleAppended)
            super().apply(entry)

    monkeypatch.setattr(runner, "Alerts", Counted)
    workload = Workload.generate("steady", 5, 20, 7)
    running = "push"
    runner.run_push(workload, mode, 1)
    running = "poll"
    runner.run_poll(workload, mode, (1,), (5,))
    assert seen == {"push": 5 * 20, "poll": 5 * 20}


def test_the_stack_s_ingest_notes_when_the_reference_check_fires_and_nothing_else(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    owed: list[tuple[str, Alert.State]] = []
    now = int(time.time() * 1000)
    # A second check that fires at once, and the labels of a series that both watch.
    rules = make_rules(Workload.generate("mixed", 10, 3, 1), 20)
    other = next(rule for rule in rules[1:] if rule.check.debounce is None)
    labels = {**other.matcher, "series": "7"}

    def serve(store: TimeSeriesStore, **options: Any) -> None:
        for at, value in ((now, THRESHOLD + 1), (now + 1, 0.0), (now + 2, THRESHOLD + 1)):
            store.append(labels, at, value)
        owed.extend((n.check, n.to_state) for n in store.owed if isinstance(n, AlertTransition))
        options["port_server"].close()
        store.close()
        options["compactor"].close()

    monkeypatch.setattr(stack_node, "serve", serve)
    (tmp_path / "data").mkdir()
    with socket_directory() as directory:
        argv = [
            "stack_node",
            *("--n", "10", "--k", "20", "--duration", "3", "--scrape", "10", "--seed", "1"),
            *("--socket", str(directory / "port")),
            *("--wal", str(tmp_path / "data"), "--out", str(tmp_path / "fired.json")),
        ]
        monkeypatch.setattr(sys, "argv", argv)
        stack_node.main()
    # Another check fired too, and the reference check resolved in between.
    assert {(REFERENCE_CHECK, FIRING), (other.check.name, FIRING)} <= set(owed)
    assert (REFERENCE_CHECK, OK) in owed
    fired = json.loads((tmp_path / "fired.json").read_text())
    assert [(series, at) for series, at, _ in fired] == [(7, now), (7, now + 2)]
    assert all(now / 1000 <= wall <= time.time() for _, _, wall in fired)


def test_validate_times_each_decision_at_the_append_that_made_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # A clock that takes 10 us for each look at it, and sleeps at once.
    class Ticking:
        now = 0

        def perf_counter_ns(self) -> int:
            self.now += 10_000
            return self.now

        def process_time_ns(self) -> int:
            return self.now

        def sleep(self, seconds: float) -> None:
            self.now += round(seconds * 1e9)

    clock = Ticking()
    monkeypatch.setattr(runner, "time", clock)
    monkeypatch.setattr(validate, "time", clock)
    assert validate.validate(tmp_path)
    push = json.loads((tmp_path / "validate.json").read_text())["push"]
    workload = Workload.generate("steady", validate.N, validate.DURATION, validate.SEED)
    assert push["same_detected"]
    assert push["detected_real"] == push["anomalies"] == len(workload.anomalies) > 0
    # On the virtual clock a decision takes the one append, a look. In real time the wait for
    # the appends before it counts too: a look each, after two for the wake-up and the start.
    last = max(anomaly.series for anomaly in workload.anomalies)
    assert push["worst_diff_ms"] == pytest.approx((last + 2) * 0.01)
