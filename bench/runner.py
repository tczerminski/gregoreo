"""Runs one configuration on the virtual clock and measures what it costs.

push: the store runs the K checks in its write path.
poll: the store runs no checks; PollingEvaluators (one per poll interval)
      tick on the same virtual clock right after each scrape. They share one
      write pass, which is the same no-check write path for every interval.

Why a virtual clock: a real-time run of 10,000 series for 10 minutes takes
10 minutes per configuration, and its timings mix our cost with sleeping and
the scheduler. Here data time is simulated and only processing is measured,
so the grid fits in half an hour and every run is reproducible. The price is
that the busy loop runs on a warm CPU: `bench validate` replays a small case
in real time to check the virtual numbers and reports how far off they are
(processing is several times slower after sleeps, so microsecond figures are
lower bounds).
"""

import bisect
import contextlib
import gc
import tempfile
import time
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field

import gregoreo.facts.infrastructure.wal as wal_module
from bench.memlog import MemoryEventLog
from bench.poll import PollingEvaluator
from bench.rules import REFERENCE_CHECK, make_rules
from bench.workload import Anomaly, Workload
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check
from gregoreo.facts.domain.checks.base import Notification
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.tenant_log import base_of
from gregoreo.ingest import open_tenant_store
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import (
    DEFAULT_SEGMENT_SIZE,
    DEFAULT_TTL_MS,
    Config,
    Retention,
)
from gregoreo.ingest.application.delivery import Notifier, Silent

MODES = ("memory", "wal")


@dataclass(frozen=True, slots=True)
class Fired:
    """A FIRING decision of the reference check, with what it cost to produce."""

    series: int
    timestamp: int  # data time of the sample (push) or of the tick (poll)
    processing_ns: int  # push: the append that produced it; poll: the whole tick
    queue_ns: int | None = None  # push only: from the start of the scrape to the end of that append


@dataclass(frozen=True, slots=True)
class Detection:
    """What became of one anomaly.

    detected: the reference check went to FIRING inside the anomaly's window.
    Otherwise it is missed (it never produced a FIRING), in one of two ways:
    unseen:   no evaluation fell inside the window (poll: no tick did);
    merged:   an evaluation saw it, but the alert was still firing from an
              earlier anomaly of the same series, because the evaluator never
              saw the series back below the threshold in between.
    """

    anomaly: Anomaly
    fired: Fired | None
    seen: bool = True

    @property
    def status(self) -> str:
        if self.fired is not None:
            return "detected"
        return "merged" if self.seen else "unseen"

    @property
    def missed(self) -> bool:
        return self.fired is None

    @property
    def data_delay_s(self) -> int | None:
        return None if self.fired is None else self.fired.timestamp - self.anomaly.start

    @property
    def latency_ns(self) -> int | None:
        """Data-time delay plus measured processing time."""
        if self.fired is None:
            return None
        delay_s = self.fired.timestamp - self.anomaly.start  # data_delay_s, fired
        return delay_s * 1_000_000_000 + self.fired.processing_ns


@dataclass
class RunResult:
    workload: Workload
    mode: str
    k: int
    model: str  # "push" or "poll"
    interval: int  # poll interval in seconds; 0 for push
    write_ns: int = 0  # wall time of all appends
    write_cpu_ns: int = 0
    sync_ns: int = 0  # part of write_ns spent in sync calls (wal mode)
    eval_ns: int = 0  # poll: wall time of all ticks
    eval_cpu_ns: int = 0
    query_ns: int = 0  # poll: part of eval_ns spent in store.latest
    fired: list[Fired] = field(default_factory=list)
    resolved: list[tuple[int, int]] = field(default_factory=list)  # (series, t) back to OK
    transitions: list[tuple[int, int, str, str]] = field(default_factory=list)
    timeline: list[tuple[int, int, int]] = field(default_factory=list)  # (t, write_ns, eval_ns)

    @property
    def processing_ns(self) -> int:
        return self.write_ns + self.eval_ns

    @property
    def utilization(self) -> float:
        """Processing wall time per second of data time; above 1.0 it cannot keep up."""
        return self.processing_ns / (self.workload.duration * 1e9)

    def detections(self) -> list[Detection]:
        """Each anomaly paired with the first FIRING of its series inside its window."""
        by_series: dict[int, list[Fired]] = {}
        for f in sorted(self.fired, key=lambda f: f.timestamp):
            by_series.setdefault(f.series, []).append(f)
        out = []
        for a in self.workload.anomalies:
            fired = by_series.get(a.series, [])
            i = bisect.bisect_left([f.timestamp for f in fired], a.start)
            hit = fired[i] if i < len(fired) and fired[i].timestamp < a.end else None
            out.append(Detection(a, hit, self.evaluated_during(a.start, a.end)))
        return out

    def evaluated_during(self, start: int, end: int) -> bool:
        """Whether any evaluation ran in [start, end): every scrape for push, the
        ticks for poll (the evaluator ticks exactly when t % interval == 0)."""
        if self.model == "push":
            return start < self.workload.duration
        first_tick = -(-start // self.interval) * self.interval
        return first_tick < min(end, self.workload.duration)

    def firing_at(self, series: int, t: int) -> bool:
        """Whether the reference check's alert for `series` was on just before t."""
        changes = [(f.timestamp, True) for f in self.fired if f.series == series]
        changes += [(r, False) for s, r in self.resolved if s == series]
        state = False
        for when, on in sorted(changes):
            if when >= t:
                break
            state = on
        return state


class _Recorder:
    def __init__(self) -> None:
        self.decisions: list[AlertTransition] = []

    def notify(self, notification: Notification) -> tuple[()]:
        # A run never changes its config, so no check is ever removed: every
        # notification is an alert's decision.
        assert isinstance(notification, AlertTransition), notification
        self.decisions.append(notification)
        return ()


@contextlib.contextmanager
def _timed_sync(result_box: list[int]) -> Iterator[None]:
    """Count wall time spent in the WAL's sync calls (Delivered records included)."""
    original = wal_module.sync

    def timed(fd: int) -> None:
        t0 = time.perf_counter_ns()
        try:
            original(fd)
        finally:
            result_box[0] += time.perf_counter_ns() - t0

    wal_module.sync = timed
    try:
        yield
    finally:
        wal_module.sync = original


@contextlib.contextmanager
def _store(
    mode: str, checks: Sequence[Check], notifier: Notifier | None
) -> Iterator[TimeSeriesStore]:
    if mode == "memory":
        yield TimeSeriesStore(MemoryEventLog(), checks, notifier)
    elif mode in ("wal", "wal-batch"):
        # The one write path, as `ingest` runs it: segments of the default
        # size and the default TTL, on a DiskMedium in a temporary directory.
        # The clock is pinned at 0, the workload's first data time: the
        # workload's timestamps are data seconds from 0, not wall time, so a
        # wall clock would refuse every sample as older than the TTL. At 0
        # nothing is too old and nothing is deleted, as before with no
        # retention; options were retention off (not what ingest runs) or
        # this. It also leans on the future margin: at 0, a timestamp must
        # stay below 600_000 (the default 10 min), so a workload's duration
        # must too. A notifier is required by the root; poll runs have none
        # and no checks, so Silent delivers nothing there.
        #
        # Comparing with 2026-12-11 (single file): _timed_sync now also
        # counts the catalog's and the audit's syncs, which that log did not
        # have, so sync_ns and write_ns include them.
        config = Config(Retention(DEFAULT_TTL_MS), DEFAULT_SEGMENT_SIZE, tuple(checks))
        with (
            tempfile.TemporaryDirectory(prefix="gregoreo-bench-") as d,
            DiskMedium(d, base_of) as medium,
            open_tenant_store(
                medium, config, notifier if notifier is not None else Silent(), lambda: 0
            ) as store,
        ):
            yield store
    else:
        raise ValueError(f"unknown mode {mode!r}")


def _series(decision: AlertTransition) -> int:
    return int(dict(decision.labels.pairs)["series"])


def _key(t: AlertTransition) -> tuple[int, int, str, str]:
    return (_series(t), t.timestamp, t.from_state.name, t.to_state.name)


def _note(
    result: RunResult, tr: AlertTransition, t: int, processing: int, queue: int | None
) -> None:
    if tr.to_state is Alert.State.FIRING:
        result.fired.append(Fired(_series(tr), t, processing, queue))
    elif tr.to_state is Alert.State.OK:
        result.resolved.append((_series(tr), t))


def run_push(workload: Workload, mode: str, k: int) -> RunResult:
    result = RunResult(workload, mode, k, "push", 0)
    recorder = _Recorder()
    synced = [0]
    labels = workload.labels
    perf, cpu = time.perf_counter_ns, time.process_time_ns
    gc.collect()
    with (
        _timed_sync(synced),
        _store(mode, [r.check for r in make_rules(workload, k)], recorder) as store,
    ):
        for t in range(workload.duration):
            values = workload.scrape(t)  # generating data is not measured
            seen, s0 = len(recorder.decisions), synced[0]
            if mode == "wal-batch":
                batch = [(labels[i], t, value) for i, value in enumerate(values)]
                c0 = cpu()
                w0 = perf()
                store.append_batch(batch)
                w1 = perf()
                result.write_cpu_ns += cpu() - c0
                # With group commit a sample's decision waits for its whole
                # batch: the latency of an anomaly is the batch's wall time,
                # all of it processing, none of it queued behind other appends.
                for tr in recorder.decisions[seen:]:
                    result.transitions.append(_key(tr))
                    if tr.check == REFERENCE_CHECK:
                        _note(result, tr, t, w1 - w0, w1 - w0)
                result.write_ns += w1 - w0
                result.sync_ns += synced[0] - s0
                result.timeline.append((t, w1 - w0, 0))
                continue
            c0 = cpu()
            w0 = perf()
            for i, value in enumerate(values):
                # Push latency is the wall time of the one append that fired,
                # as specified; the appends of the same scrape before it are
                # reported apart (queue_ns), not hidden in either number. The
                # poll write pass is timed the same way, so their write costs
                # differ only by the checks.
                a0 = perf()
                store.append(labels[i], t, value)
                a1 = perf()
                if len(recorder.decisions) != seen:
                    for tr in recorder.decisions[seen:]:
                        result.transitions.append(_key(tr))
                        if tr.check == REFERENCE_CHECK:
                            _note(result, tr, t, a1 - a0, a1 - w0)
                    seen = len(recorder.decisions)
            w1 = perf()
            result.write_cpu_ns += cpu() - c0
            result.write_ns += w1 - w0
            result.sync_ns += synced[0] - s0
            result.timeline.append((t, w1 - w0, 0))
    return result


def run_poll(
    workload: Workload, mode: str, ks: Sequence[int], intervals: Sequence[int]
) -> list[RunResult]:
    """One write pass with no checks; one evaluator, with its own K checks, per (K, interval).

    Evaluators are timed one by one: each stands for a separate rule
    evaluator reading the same database, and its utilization is the shared
    write cost plus its own evaluation cost.
    """
    pairs = [(k, interval) for k in ks for interval in intervals]
    results = [RunResult(workload, mode, k, "poll", interval) for k, interval in pairs]
    synced = [0]
    labels = workload.labels
    perf, cpu = time.perf_counter_ns, time.process_time_ns
    gc.collect()
    with _timed_sync(synced), _store(mode, (), None) as store:
        evaluators = [
            PollingEvaluator(store, make_rules(workload, k), interval) for k, interval in pairs
        ]
        for t in range(workload.duration):
            values = workload.scrape(t)
            s0 = synced[0]
            if mode == "wal-batch":
                batch = [(labels[i], t, value) for i, value in enumerate(values)]
                c0 = cpu()
                w0 = perf()
                store.append_batch(batch)
                w1 = perf()
            else:
                c0 = cpu()
                w0 = perf()
                for i, value in enumerate(values):
                    # The same per-append instrumentation as push, so the
                    # no-check write time is a fair baseline for push's
                    # evaluation cost.
                    a0 = perf()
                    store.append(labels[i], t, value)
                    a1 = perf()
                    if a1 < a0:
                        raise AssertionError("perf_counter went backwards")
                w1 = perf()
            write_cpu = cpu() - c0
            for result in results:
                result.write_ns += w1 - w0
                result.write_cpu_ns += write_cpu
                result.sync_ns += synced[0] - s0
            for result, evaluator in zip(results, evaluators, strict=True):
                spent = 0
                if evaluator.due(t):
                    c0 = cpu()
                    e0 = perf()
                    transitions = evaluator.tick(t)
                    spent = perf() - e0
                    result.eval_cpu_ns += cpu() - c0
                    result.eval_ns += spent
                    for tr in transitions:
                        result.transitions.append(_key(tr))
                        if tr.check == REFERENCE_CHECK:
                            _note(result, tr, t, spent, None)
                result.timeline.append((t, w1 - w0, spent))
        for result, evaluator in zip(results, evaluators, strict=True):
            result.query_ns = evaluator.query_ns
    return results
