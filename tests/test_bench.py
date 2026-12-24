"""The benchmark measures what it claims to: same logic, same data, honest latency."""

import ast
from pathlib import Path

import pytest

from bench.runner import RunResult, run_poll, run_push
from bench.workload import SPIKE_FACTOR, THRESHOLD, Anomaly, Workload
from gregoreo.facts.domain.checks import Samples
from tests.stores import fd_path


def decisions(result: RunResult) -> list[tuple[int, int, str, str]]:
    """(series, data time, from, to) of every transition of every check."""
    return sorted(result.transitions)


@pytest.mark.parametrize("scenario", ["steady", "spike", "storm", "mixed"])
def test_poll_every_scrape_makes_exactly_the_decisions_push_makes(scenario: str) -> None:
    workload = Workload.generate(scenario, n=30, duration=120, seed=7)
    assert workload.anomalies, "the workload must have something to detect"

    push = run_push(workload, "memory", k=2)
    [poll] = run_poll(workload, "memory", ks=(2,), intervals=(1,))

    assert push.transitions, "push must have fired"
    assert decisions(poll) == decisions(push)


def test_the_same_seed_gives_the_same_workload_and_the_same_decisions() -> None:
    a = Workload.generate("storm", n=40, duration=90, seed=3)
    b = Workload.generate("storm", n=40, duration=90, seed=3)

    assert a.anomalies == b.anomalies
    assert all(a.scrape(t) == b.scrape(t) for t in range(a.duration))
    assert run_push(a, "memory", 1).transitions == run_push(b, "memory", 1).transitions
    assert Workload.generate("storm", n=40, duration=90, seed=4).anomalies != a.anomalies


def test_anomalies_are_the_only_samples_above_the_threshold() -> None:
    workload = Workload.generate("spike", n=20, duration=100, seed=1)
    for t in range(workload.duration):
        above = {i for i, v in enumerate(workload.scrape(t)) if v > THRESHOLD}
        expected = {a.series for a in workload.anomalies if a.start <= t < a.end}
        assert above == expected


def test_storm_crosses_half_of_the_series_in_one_scrape() -> None:
    workload = Workload.generate("storm", n=100, duration=120, seed=5)
    storm = [a for a in workload.anomalies if a.kind == "storm"]
    assert len(storm) == 50
    assert {a.start for a in storm} == {workload.storm_start}
    assert workload.storm_start is not None
    assert workload.storm_start % 15 != 0, "the storm must not start on a poll tick"


def test_spike_multiplies_the_series_for_its_window() -> None:
    workload = Workload.generate("spike", n=10, duration=100, seed=1)
    window = workload.spike_window
    assert len(window) == 30
    assert workload.series_at(window.start) == 10 * SPIKE_FACTOR
    assert workload.series_at(window.stop) == 10


def tiny(*anomalies: Anomaly) -> Workload:
    return Workload("steady", n=1, duration=50, seed=0, anomalies=anomalies)


def test_poll_latency_is_tick_time_minus_anomaly_start_plus_that_ticks_cost() -> None:
    workload = tiny(Anomaly(series=0, start=7, duration=20))
    [poll] = run_poll(workload, "memory", ks=(1,), intervals=(15,))

    [detection] = poll.detections()
    fired = detection.fired
    assert fired is not None
    assert fired.timestamp == 15
    assert detection.data_delay_s == 8
    tick_cost = dict((t, ev) for t, _, ev in poll.timeline)[15]
    assert fired.processing_ns == tick_cost > 0
    assert detection.latency_ns == 8 * 1_000_000_000 + tick_cost


def test_push_latency_is_the_cost_of_the_append_that_fired() -> None:
    workload = tiny(Anomaly(series=0, start=7, duration=20))
    push = run_push(workload, "memory", k=1)

    [detection] = push.detections()
    fired = detection.fired
    assert fired is not None
    assert fired.timestamp == 7
    assert detection.data_delay_s == 0
    assert detection.latency_ns == fired.processing_ns > 0


def test_an_anomaly_between_two_ticks_is_missed_by_poll_but_not_by_push() -> None:
    workload = tiny(Anomaly(series=0, start=31, duration=5))  # ticks at 30 and 45

    [poll] = run_poll(workload, "memory", ks=(1,), intervals=(15,))
    push = run_push(workload, "memory", k=1)

    assert [d.fired for d in poll.detections()] == [None]
    assert [d.fired is not None for d in push.detections()] == [True]


def test_group_commit_changes_no_decision_and_syncs_once_per_scrape(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import gregoreo.facts.infrastructure.wal as wal_module

    workload = Workload.generate("steady", n=50, duration=60, seed=3)
    syncs: list[str] = []
    original = wal_module.sync

    def syncing(fd: int) -> None:
        syncs.append(fd_path(fd))
        original(fd)

    monkeypatch.setattr(wal_module, "sync", syncing)
    batched = run_push(workload, "wal-batch", k=2)
    [poll] = run_poll(workload, "wal-batch", (2,), (1,))
    memory = run_push(workload, "memory", k=2)
    assert batched.transitions == memory.transitions
    # Poll lists a tick's transitions check by check, push sample by sample.
    assert sorted(poll.transitions) == sorted(memory.transitions)
    # The segment's syncs (the catalog and the audit are files of their own,
    # synced when a series is new or a decision is made): one per scrape in
    # each of the two write passes, plus one per Delivered record after a
    # scrape that produced a transition, plus the ConfigApplied push's store
    # writes when it starts with its checks, plus each pass's 5 to start a
    # log: the new segment's recovery, its header, snapshot and snapshot
    # end (LogWriter._start_segment), and the log's recovery of it.
    delivering = len({t for _, t, *_ in batched.transitions})
    segment = [p for p in syncs if p.endswith(".seg")]
    assert len(segment) == 2 * workload.duration + delivering + 1 + 2 * 5
    latencies = [d.latency_ns for d in batched.detections() if d.fired]
    assert latencies
    assert all(lat is not None and lat >= 0 for lat in latencies)


def test_wal_mode_measures_its_syncs() -> None:
    workload = Workload("steady", n=1, duration=6, seed=0, anomalies=(Anomaly(0, 3, 2),))
    push = run_push(workload, "wal", k=1)
    assert 0 < push.sync_ns <= push.write_ns
    assert [d.fired is not None for d in push.detections()] == [True]


def test_an_anomaly_seen_while_the_alert_still_fires_is_merged() -> None:
    # Ticks at 0, 15, 30, 45: the tick at 15 fires for the first anomaly, the
    # tick at 30 falls in the second one, and no tick sees the gap between.
    workload = tiny(Anomaly(0, start=14, duration=5), Anomaly(0, start=22, duration=10))
    [poll] = run_poll(workload, "memory", ks=(1,), intervals=(15,))

    assert [d.status for d in poll.detections()] == ["detected", "merged"]
    assert [d.status for d in run_push(workload, "memory", k=1).detections()] == [
        "detected",
        "detected",
    ]


def test_an_anomaly_no_tick_falls_into_is_unseen() -> None:
    workload = tiny(Anomaly(0, start=14, duration=5), Anomaly(0, start=31, duration=5))
    [poll] = run_poll(workload, "memory", ks=(1,), intervals=(15,))

    assert [d.status for d in poll.detections()] == ["detected", "unseen"]


def test_every_merged_anomaly_started_while_its_alert_was_firing() -> None:
    """Merged is derived from the tick schedule; the transitions must agree."""
    workload = Workload.generate("steady", n=100, duration=300, seed=9)
    polls = run_poll(workload, "memory", ks=(1,), intervals=(15, 60))
    merged = [(p, d) for p in polls for d in p.detections() if d.status == "merged"]
    assert merged, "the workload must produce merges for this test to mean anything"
    assert all(p.firing_at(d.anomaly.series, d.anomaly.start) for p, d in merged)


def test_mixed_checks_select_parts_of_the_series() -> None:
    from bench.rules import REFERENCE_CHECK, checks_per_series, make_rules

    workload = Workload.generate("mixed", n=400, duration=10, seed=2)
    rules = make_rules(workload, 100)

    assert rules[0].check.name == REFERENCE_CHECK
    assert rules[0].matcher == {}
    assert len({r.check.name for r in rules}) == 100
    assert {type(r.check).__name__ for r in rules} == {"Check"}
    assert Samples(3) in {r.check.debounce for r in rules}
    assert 1 < checks_per_series(workload, rules) < 20  # far fewer than K
    assert [r.matcher for r in make_rules(workload, 100)] == [r.matcher for r in rules]


def test_no_benchmark_takes_samples_through_the_http_of_ingest() -> None:
    # HTTP is the gateway's: figures of another decoder would be of code no request meets.
    def imported(source: str) -> set[str]:
        names = set()
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Import):
                names |= {alias.name for alias in node.names}
            elif isinstance(node, ast.ImportFrom):
                names |= {f"{node.module}.{alias.name}" for alias in node.names}
        return names

    bench = Path(__file__).parent.parent / "bench"
    found = {path.name: imported(path.read_text()) for path in bench.rglob("*.py")}
    assert "gregoreo.gateway.adapters.http.remote_write.TimeSeries" in found["stack.py"]
    old = "gregoreo.ingest.adapters.remote_write"
    assert [
        (path, name)
        for path, names in found.items()
        for name in names
        if name == old or name.startswith(old + ".")
    ] == []
