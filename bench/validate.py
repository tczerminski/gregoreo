"""`python -m bench validate`: does the virtual clock predict real-time latency?

Runs one small configuration twice: on the virtual clock (as `run` does) and
in real time, sleeping until each scrape and tick is due. In real time,
latency is the wall time from the moment an anomaly's first sample was due
to the moment its FIRING decision existed.

Verdict: every anomaly is detected (or missed) in both runs alike, and each
real latency is within TOLERANCE_MS of the virtual one. 20 ms is 1/50 of the
smallest data-time step (1 s): the benchmark compares models whose latencies
differ by seconds, and this checks that the virtual clock does not distort
that.

Also reported, because the virtual clock leaves them out on purpose:
- late wake-up: how long after the due time the loop actually woke up;
- for poll, the writes of the scrape that precedes the tick;
- processing slowdown: the same code is slower when the process sleeps
  between scrapes (CPU frequency, core placement, cold caches) than in the
  virtual run's busy loop, so virtual processing times are a lower bound.
"""

import json
import statistics
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from bench.poll import PollingEvaluator
from bench.rules import REFERENCE_CHECK, make_rules
from bench.runner import Detection, Recorder, bench_store, decided_series, run_poll, run_push
from bench.workload import Workload
from gregoreo.facts.domain.checks import Alert, AlertTransition

N, K, DURATION, SEED, INTERVAL = 300, 1, 30, 11, 5
TOLERANCE_MS = 20.0


class _RealRun:
    """What the real-time loop saw: FIRING times and processing per scrape/tick."""

    def __init__(self) -> None:
        self.fired: dict[tuple[int, int], tuple[int, int]] = {}  # (series, t) -> (ns, late ns)
        self.processing_ms: list[float] = []

    def record(
        self, transitions: Iterable[AlertTransition], t: int, now: int, due: int, late: int
    ) -> None:
        for tr in transitions:
            if tr.check == REFERENCE_CHECK and tr.to_state is Alert.State.FIRING:
                self.fired[(decided_series(tr), t)] = (now - due, late)


def _sleep_until(deadline_ns: int) -> int:
    """Sleep until the deadline; return how late we woke up (ns)."""
    remaining = deadline_ns - time.perf_counter_ns()
    if remaining > 0:
        time.sleep(remaining / 1e9)
    return time.perf_counter_ns() - deadline_ns


def _real_push(workload: Workload, start_ns: int) -> _RealRun:
    run, recorder = _RealRun(), Recorder()
    with bench_store("memory", [r.check for r in make_rules(workload, K)], recorder) as store:
        for t in range(workload.duration):
            values = workload.scrape(t)
            due = start_ns + t * 1_000_000_000
            late = _sleep_until(due)
            w0 = time.perf_counter_ns()
            for i, value in enumerate(values):
                seen = len(recorder.decisions)
                store.append(workload.labels[i], t, value)
                now = time.perf_counter_ns()
                run.record(recorder.decisions[seen:], t, now, due, late)
            run.processing_ms.append((time.perf_counter_ns() - w0) / 1e6)
    return run


def _real_poll(workload: Workload, start_ns: int) -> _RealRun:
    run = _RealRun()
    with bench_store("memory", (), None) as store:
        evaluator = PollingEvaluator(store, make_rules(workload, K), INTERVAL)
        for t in range(workload.duration):
            values = workload.scrape(t)
            due = start_ns + t * 1_000_000_000
            late = _sleep_until(due)
            for i, value in enumerate(values):
                store.append(workload.labels[i], t, value)
            if evaluator.due(t):
                e0 = time.perf_counter_ns()
                transitions = evaluator.tick(t)
                now = time.perf_counter_ns()
                run.processing_ms.append((now - e0) / 1e6)
                run.record(transitions, t, now, due, late)
    return run


def _compare(
    name: str, detections: list[Detection], real: _RealRun, virtual_ms: list[float]
) -> dict[str, Any]:
    rows = []
    for d in detections:
        hits = sorted(
            (ts, wall, late)
            for (series, ts), (wall, late) in real.fired.items()
            if series == d.anomaly.series and d.anomaly.start <= ts < d.anomaly.end
        )
        real_ns = late = None
        if hits:
            ts, wall, late = hits[0]
            real_ns = (ts - d.anomaly.start) * 1_000_000_000 + wall
        rows.append((d.anomaly, d.latency_ns, real_ns, late))

    same = all((v is None) == (r is None) for _, v, r, _ in rows)
    # A real detection has its late wake (both come from its hit).
    both = [
        (v, r, late)
        for _, v, r, late in rows
        if v is not None and r is not None and late is not None
    ]
    worst = max((abs(r - v) / 1e6 for v, r, _ in both), default=0.0)
    ok = same and worst <= TOLERANCE_MS

    print(f"\n{name}: {len(rows)} anomalies")
    header = ("series", "start", "dur", "virtual ms", "real ms", "diff ms", "late wake")
    print("  {:>6} {:>5} {:>4} {:>12} {:>12} {:>9} {:>9}".format(*header))
    for a, v, r, late in rows:
        if v is None and r is None:
            print(f"  {a.series:>6} {a.start:>5} {a.duration:>4} {'missed':>12} {'missed':>12}")
            continue
        cells = [("missed" if x is None else f"{x / 1e6:.3f}") for x in (v, r)]
        diff = "" if v is None or r is None else f"{(r - v) / 1e6:+.3f}"
        wake = "" if late is None else f"{late / 1e6:.3f}"
        print(
            f"  {a.series:>6} {a.start:>5} {a.duration:>4} {cells[0]:>12} {cells[1]:>12} "
            f"{diff:>9} {wake:>9}"
        )
    virtual_p50 = statistics.median(virtual_ms)
    real_p50 = statistics.median(real.processing_ms)
    print(
        f"  processing per {'scrape' if name == 'push' else 'tick'}: virtual median "
        f"{virtual_p50:.3f} ms, real median {real_p50:.3f} ms "
        f"({real_p50 / virtual_p50:.1f}x slower in real time)"
    )
    print(
        f"  same anomalies detected: {same}; worst |real - virtual| {worst:.3f} ms "
        f"(tolerance {TOLERANCE_MS} ms) -> {'PASS' if ok else 'FAIL'}"
    )
    return {
        "anomalies": len(rows),
        "detected_virtual": sum(v is not None for _, v, _, _ in rows),
        "detected_real": sum(r is not None for _, _, r, _ in rows),
        "same_detected": same,
        "worst_diff_ms": round(worst, 3),
        "median_diff_ms": round(statistics.median([(r - v) / 1e6 for v, r, _ in both]), 3)
        if both
        else None,
        "median_late_wake_ms": round(statistics.median([late / 1e6 for *_, late in both]), 3)
        if both
        else None,
        "virtual_processing_median_ms": round(virtual_p50, 3),
        "real_processing_median_ms": round(real_p50, 3),
        "pass": ok,
    }


def validate(out: Path | None = None) -> bool:
    workload = Workload.generate("steady", N, DURATION, SEED)
    print(
        f"validate: N={N}, K={K}, {DURATION} s of data, poll every {INTERVAL} s, memory mode; "
        f"the real-time runs take about {2 * DURATION} s"
    )
    push = run_push(workload, "memory", K)
    [poll] = run_poll(workload, "memory", (K,), (INTERVAL,))
    real_push = _real_push(workload, time.perf_counter_ns() + 200_000_000)
    real_poll = _real_poll(workload, time.perf_counter_ns() + 200_000_000)
    report: dict[str, Any] = {
        "config": {"n": N, "k": K, "duration_s": DURATION, "seed": SEED, "interval": INTERVAL},
        "tolerance_ms": TOLERANCE_MS,
        "push": _compare(
            "push", push.detections(), real_push, [wr / 1e6 for _, wr, _ in push.timeline]
        ),
        "poll": _compare(
            f"poll every {INTERVAL} s",
            poll.detections(),
            real_poll,
            [ev / 1e6 for _, _, ev in poll.timeline if ev],
        ),
    }
    report["pass"] = report["push"]["pass"] and report["poll"]["pass"]
    print(f"\nverdict: {'PASS' if report['pass'] else 'FAIL'}")
    if out is not None:
        (out / "validate.json").write_text(json.dumps(report, indent=2) + "\n")
        print(f"written to {out / 'validate.json'}")
    passed: bool = report["pass"]
    return passed
