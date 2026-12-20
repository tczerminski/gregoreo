"""`python -m bench run`: execute a preset and write results/<UTC timestamp>/."""

import csv
import json
import os
import platform
import subprocess
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from bench.presets import Job, Preset, plan
from bench.rules import checks_per_series, make_rules
from bench.runner import Detection, RunResult, run_poll, run_push
from bench.workload import Workload
from gregoreo.facts.infrastructure.wal import SYNC_METHOD

RESULTS = Path(__file__).parent / "results"
MAX_POLL_STATES = 1_000_000  # split the poll pass by K above this many per-series check states

COLUMNS = [
    "scenario", "mode", "n", "k", "model", "interval", "repeat", "ticks",
    "duration_s", "samples", "series_peak", "anomalies", "detected", "missed", "unseen", "merged",
    "latency_p50_ms", "latency_p99_ms", "latency_max_ms",
    "data_delay_p50_s", "data_delay_p99_s", "processing_p50_ms", "processing_p99_ms",
    "queue_p50_ms", "queue_p99_ms",
    "write_ms", "sync_ms", "write_cpu_ms",
    "utilization", "peak_utilization_1s", "write_us_per_sample", "eval_us_per_sample",
    "transitions", "checks_per_series", "by_duration",
]  # fmt: skip
TIMELINE_COLUMNS = [
    "scenario", "mode", "n", "k", "model", "interval", "t", "write_ms", "utilization",
]  # fmt: skip


def percentile(values: Sequence[float], q: float) -> float | None:
    """Linear interpolation between closest ranks; None for no values."""
    if not values:
        return None
    xs = sorted(values)
    pos = (len(xs) - 1) * q
    lo = int(pos)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (pos - lo)


def _ms(ns: float | None) -> float | None:
    return None if ns is None else ns / 1e6


def row(result: RunResult, repeat: int) -> dict[str, Any]:
    w = result.workload
    detections = result.detections()
    fired = [(d, d.fired) for d in detections if d.fired is not None]
    hits = [d for d, _ in fired]
    # A hit has its latency and data delay: both are None only when not fired.
    latencies = [ns for d in hits if (ns := d.latency_ns) is not None]
    delays = [s for d in hits if (s := d.data_delay_s) is not None]
    processing = [f.processing_ns for _, f in fired]
    queues = [f.queue_ns for _, f in fired if f.queue_ns is not None]
    # The in-process poll is a model of when a poller looks, not of what it
    # costs (a function call into the same process; the real poller's cost is
    # `python -m bench stack`). So a poll row reports outcomes and data-time
    # delay, and no evaluation time, utilization, processing time or latency
    # (its latency is its delay plus its tick time: the cost by another name);
    # its write time stays, as the no-check baseline push's evaluation cost is
    # measured against.
    # Push has no evaluation time of its own: its checks run inside its
    # writes, so its utilization is its write time.
    push = result.model == "push"
    peak = max((wr / 1e9 for _, wr, _ in result.timeline), default=0.0)
    return {
        "scenario": w.scenario, "mode": result.mode, "n": w.n, "k": result.k,
        "model": result.model, "interval": result.interval, "repeat": repeat,
        "ticks": -(-w.duration // result.interval) if result.interval else w.duration,
        "duration_s": w.duration, "samples": w.samples, "series_peak": w.max_series,
        "anomalies": len(detections), "detected": len(hits),
        "missed": sum(d.missed for d in detections),
        "unseen": sum(d.status == "unseen" for d in detections),
        "merged": sum(d.status == "merged" for d in detections),
        "latency_p50_ms": _ms(percentile(latencies, 0.5)) if push else None,
        "latency_p99_ms": _ms(percentile(latencies, 0.99)) if push else None,
        "latency_max_ms": _ms(max(latencies, default=None)) if push else None,
        "data_delay_p50_s": percentile(delays, 0.5),
        "data_delay_p99_s": percentile(delays, 0.99),
        "processing_p50_ms": _ms(percentile(processing, 0.5)) if push else None,
        "processing_p99_ms": _ms(percentile(processing, 0.99)) if push else None,
        "queue_p50_ms": _ms(percentile(queues, 0.5)),
        "queue_p99_ms": _ms(percentile(queues, 0.99)),
        "write_ms": _ms(result.write_ns), "sync_ms": _ms(result.sync_ns),
        "write_cpu_ms": _ms(result.write_cpu_ns),
        "utilization": result.utilization if push else None,
        "peak_utilization_1s": peak if push else None,
        "write_us_per_sample": result.write_ns / w.samples / 1e3,
        "eval_us_per_sample": None,  # filled in by attach_eval_cost
        "transitions": len(result.transitions),
        "checks_per_series": round(checks_per_series(w, make_rules(w, result.k)), 3),
        "by_duration": json.dumps(_by_duration(detections), separators=(",", ":")),
    }  # fmt: skip


def _by_duration(detections: list[Detection]) -> dict[str, list[int]]:
    """Steady anomalies by length: {"seconds": [unseen, merged, total]}."""
    out: dict[str, list[int]] = {}
    for d in detections:
        if d.anomaly.kind == "steady":
            counts = out.setdefault(str(d.anomaly.duration), [0, 0, 0])
            counts[0] += d.status == "unseen"
            counts[1] += d.status == "merged"
            counts[2] += 1
    return dict(sorted(out.items(), key=lambda kv: int(kv[0])))


def attach_eval_cost(rows: list[dict[str, Any]]) -> None:
    """Push's evaluation cost per ingested sample; poll's is not reported.

    Evaluation happens inside append, so it is the push write time minus
    the no-check write time of the poll pass over the same data (a difference
    of two measurements: compare it with the noise figures in SUMMARY.md).
    In wal mode that difference is far below the run-to-run noise of the
    syncs, so it is left empty rather than reported.
    """
    baseline: dict[tuple[Any, ...], list[float]] = {}
    for r in rows:
        if r["model"] == "poll":
            key = (r["scenario"], r["mode"], r["n"], r["repeat"])
            baseline.setdefault(key, []).append(r["write_us_per_sample"])
    for r in rows:
        key = (r["scenario"], r["mode"], r["n"], r["repeat"])
        if r["model"] == "push" and r["mode"] == "memory" and key in baseline:
            base = sorted(baseline[key])[len(baseline[key]) // 2]
            r["eval_us_per_sample"] = r["write_us_per_sample"] - base


def _poll_groups(job: Job, intervals: tuple[int, ...]) -> list[tuple[int, ...]]:
    if job.n * sum(job.ks) * len(intervals) * 2 <= MAX_POLL_STATES or len(job.ks) == 1:
        return [job.ks]
    return [(k,) for k in job.ks]


def execute(job: Job, preset: Preset) -> list[RunResult]:
    workload = Workload.generate(job.scenario, job.n, job.duration, preset.seed)
    results = [run_push(workload, job.mode, k) for k in job.ks]
    for ks in _poll_groups(job, preset.intervals):
        results += run_poll(workload, job.mode, ks, preset.intervals)
    return results


def _git(*args: str) -> str:
    try:
        return subprocess.run(
            ["git", *args], capture_output=True, text=True, check=True, cwd=RESULTS.parent
        ).stdout.strip()
    except OSError, subprocess.CalledProcessError:
        return "unknown"


def cpu_model() -> str:
    try:  # Linux only (ADR 0052): /proc names the model
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def machine_meta() -> dict[str, Any]:
    commit = _git("rev-parse", "--short", "HEAD")
    dirty = bool(_git("status", "--porcelain", "--untracked-files=no"))
    return {
        "commit": commit + ("-dirty" if dirty else ""),
        "sync_method": SYNC_METHOD,
        "python": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "os": f"{platform.system()} {platform.release()}",
        "platform": platform.platform(),
        "cpu": cpu_model(),
        "cpu_count": os.cpu_count(),
    }


def run(preset: Preset, out_root: Path = RESULTS) -> Path:
    started = datetime.now(UTC)
    out = out_root / started.strftime("%Y%m%dT%H%M%SZ")
    out.mkdir(parents=True)
    jobs, skipped = plan(preset)
    meta = {
        **machine_meta(),
        "preset": preset.to_json(),
        "seed": preset.seed,
        "skipped": skipped,
        "started_utc": started.isoformat(),
    }
    print(f"preset {preset.name}: {len(jobs)} jobs -> {out}")
    print(f"commit {meta['commit']}, SYNC_METHOD {SYNC_METHOD}, Python {meta['python']}")
    print(f"cpu {meta['cpu']}")
    for cap in preset.caps:
        print(f"  cap: {cap}")

    rows: list[dict[str, Any]] = []
    t_start = time.perf_counter()
    with open(out / "timeline.csv", "w", newline="") as tf:
        timeline = csv.writer(tf)
        timeline.writerow(TIMELINE_COLUMNS)
        for i, job in enumerate(jobs, 1):
            t0 = time.perf_counter()
            results = execute(job, preset)
            for r in results:
                rows.append(row(r, job.repeat))
                if job.scenario in ("spike", "storm") and job.repeat == 0:
                    # Poll's rows carry the shared no-check write time only
                    # (the spike chart's series creation), not its cost.
                    for t, wr, _ in r.timeline:
                        timeline.writerow([
                            job.scenario, job.mode, job.n, r.k, r.model, r.interval, t,
                            f"{wr / 1e6:.4f}", f"{wr / 1e9:.5f}" if r.model == "push" else "",
                        ])  # fmt: skip
            elapsed = time.perf_counter() - t_start
            print(
                f"[{i:3d}/{len(jobs)}] {job.scenario:6s} {job.mode:6s} N={job.n:<5d} "
                f"K={','.join(map(str, job.ks)):9s} {job.duration:4d}s data"
                f"{' repeat ' + str(job.repeat) if job.repeat else '':10s} "
                f"{time.perf_counter() - t0:6.1f}s  (total {elapsed:6.0f}s)",
                flush=True,
            )
    attach_eval_cost(rows)
    with open(out / "results.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    meta["finished_utc"] = datetime.now(UTC).isoformat()
    meta["runtime_s"] = round(time.perf_counter() - t_start, 1)
    (out / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")
    print(f"done in {meta['runtime_s']} s")
    return out
