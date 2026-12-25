"""`python -m bench stack`: gregoreo vs VictoriaMetrics + vmalert, as real processes.

Why this exists. The virtual-clock benchmark compares push with a poll that
runs in the same process and queries the store with a function call: the most
flattering poll there could be. A real polling setup is a TSDB plus another
process (vmalert, Prometheus' rule manager) with its own CPU and memory, that
sends every rule's query over HTTP to the TSDB, which parses, evaluates and
serializes it. gregoreo replaces both the TSDB and the rule engine, so the
comparison is stack against stack.

gregoreo is two processes: `ingest`, which writes the log and runs the checks, and
`gateway`, which takes the HTTP and reports the samples to `ingest`. Every figure of
gregoreo covers both, as every figure of the other stack covers both of its own.

What is compared:
- The whole stacks, first: `ingest` + `gateway` against VictoriaMetrics +
  vmalert together (CPU, RSS, disk). Both get the same samples the same way:
  the harness is the sender, and POSTs every scrape as Prometheus' remote
  write does (protobuf, snappy, at most SAMPLES_PER_REQUEST samples per
  request) to /api/v1/write of either: the path a real deployment feeds both
  stacks through (ADR 0014, ADR 0033). `--protocol text` sends the Prometheus
  text format to /api/v1/import/prometheus instead, the path of the runs
  before remote write existed, to compare with them.
- `--scraping-cluster`: the senders are a scraping cluster of two replicas
  (see `_drive`, ADR 0034). Each scrape is sent twice, by r0 and r1 with
  the same `gregoreo_cluster`; gregoreo keeps the leader's samples,
  VictoriaMetrics drops the replica label and deduplicates (see `run_vm`).
- Storage alone (K=0: VictoriaMetrics without vmalert, gregoreo without
  checks), so the totals can be split into storing and alerting. This part is
  mostly Go against Python, and is reported as such.
- Alerting alone, as a breakdown: VictoriaMetrics with vmalert - without,
  plus vmalert; gregoreo with checks - without.

Workload: the mixed scenario (job, metric and instance labels; checks that
select a part of the series, see bench.rules), one scrape every SCRAPE_S
seconds of real time, WORKLOAD_TICKS scrapes with anomalies, then a quiet
tail long enough for the slowest setup to report the last ones. Everything
is real time: CPU (user + system, from the OS) is read over the window from
WARMUP_S to the end, RSS sampled every second over the same window.

Detection latency: from the moment an anomaly's first sample was due to the
moment the alert reached the receiver (vmalert -> HTTP -> a minimal
Alertmanager stand-in here) or the decision was in `ingest`'s log (gregoreo, which
sends nothing from `ingest`: the way through `deliver` is not in it). Measured
on the reference rule c000 (global, threshold 0.9, no `for`).

vmalert runs with VictoriaMetrics' defaults unless `tuned`: then
-search.latencyOffset and -rule.evalDelay are 1 s instead of 30 s. The
defaults exist to avoid incomplete data and are what most installations run.

PromQL for the rules: a check is `bench_value{matcher} > t` with
`for` and `keep_firing_for` set to its debounce / resolve_debounce. A
duration (held in scrapes in the rules, see bench.rules) becomes as many
scrapes; a count of n samples becomes n - 1 scrapes, because the sample that
starts the wait counts as the first (`_wait_seconds`). The
cost of evaluating them is what matters; their timing semantics match
gregoreo's only roughly, and latency is read from c000 only.
"""

import contextlib
import csv
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, override

import psutil

from bench.remote_write_client import HEADERS, encode_write_request
from bench.rules import REFERENCE_CHECK, Rule, make_rules
from bench.run import cpu_model
from bench.tools import VERSION, binary
from bench.workload import Workload
from gregoreo.facts.domain.checks import Check, Debounce, Duration, Samples
from gregoreo.gateway.adapters.http.remote_write import TimeSeries

# Where every run's directory is made; a test steers it by patching this name.
RESULTS = Path(__file__).parent / "results"
METRIC = "bench_value"
SCRAPE_S = 10
WORKLOAD_TICKS = 30
WARMUP_S = 30
SEED = 7
DEFAULT_DELAY_S = 30  # VictoriaMetrics' -search.latencyOffset and vmalert's -rule.evalDelay
TUNED_DELAY_S = 1
LEAD_S = 2  # from start to tick 0: time to encode the first scrape before it is due

PROTOCOLS = ("remote_write", "text")
# Prometheus' default `max_samples_per_send`. A scrape of N series is
# ceil(N / 2000) requests. Options were one request per scrape (what the
# text path did: the fewest requests, so the least per-request cost in
# either stack, which flatters whichever pays more per request, and at
# N=100,000 a ~10 MiB body Prometheus would never send), vmagent's
# -remoteWrite.maxRowsPerBlock (10,000), or Prometheus' (this): the smaller
# of the two real senders' requests, so per-request costs are not hidden.
SAMPLES_PER_REQUEST = 2000
# The scraping cluster's labels, gregoreo's defaults (ScrapersConfig, ADR 0035).
SCRAPING_CLUSTER = "bench"
CLUSTER_LABEL = "gregoreo_cluster"
REPLICA_LABEL = "__replica__"
REPLICAS = ("r0", "r1")


@dataclass(frozen=True)
class StackConfig:
    system: str  # "vm" or "gregoreo"
    n: int
    k: int  # 0: storage only, no alerting (the baseline)
    interval: int = 0  # vmalert's evaluation interval, s
    tuned: bool = False
    protocol: str = "remote_write"  # how the harness sends: one of PROTOCOLS
    scraping_cluster: bool = False  # two replicas of one scraping cluster send every scrape
    # gregoreo only, None for its defaults (64 MiB, 15 days). Small segments
    # and a short TTL make the run roll, snapshot and delete (ADR 0014, "Disk
    # medium (2026-12-12)"); the defaults never roll in a quick run.
    segment_size: int | None = None
    ttl_ms: int | None = None

    def __post_init__(self) -> None:
        if self.protocol not in PROTOCOLS:
            raise ValueError(f"unknown protocol {self.protocol!r}, one of {PROTOCOLS}")

    @property
    def name(self) -> str:
        tail = f"-i{self.interval}" if self.system == "vm" and self.k else ""
        tail += "-tuned" if self.tuned else ""
        tail += "-text" if self.protocol == "text" else ""
        tail += f"-seg{self.segment_size}" if self.segment_size is not None else ""
        tail += f"-ttl{self.ttl_ms}ms" if self.ttl_ms is not None else ""
        tail += "-scraping-cluster" if self.scraping_cluster else ""
        return f"{self.system}-n{self.n}-k{self.k}{tail}"

    @property
    def tail_s(self) -> int:
        """Quiet scrapes after the workload, so the slowest setup can report the last anomalies.

        The same for every run: the RSS of a TSDB grows with its caches over
        time, so a baseline must last as long as the run it is subtracted from.
        """
        return DEFAULT_DELAY_S + 60 + 20


@dataclass(frozen=True)
class StackPreset:
    name: str
    ns: tuple[int, ...]
    ks: dict[int, tuple[int, ...]]  # n -> ks
    intervals: tuple[int, ...]
    tuned: tuple[tuple[int, int, int], ...]  # (n, k, interval) also run tuned
    ticks: int = WORKLOAD_TICKS

    def plan(self) -> list[StackConfig]:
        out: list[StackConfig] = []
        for n in self.ns:
            out += [StackConfig("vm", n, 0), StackConfig("gregoreo", n, 0)]
            for k in self.ks[n]:
                out += [StackConfig("vm", n, k, i) for i in self.intervals]
                out.append(StackConfig("gregoreo", n, k))
        out += [StackConfig("vm", n, k, i, tuned=True) for n, k, i in self.tuned]
        return out


STACK_PRESETS = {
    "quick": StackPreset("quick", (1000,), {1000: (10,)}, (15,), (), ticks=12),
    "full": StackPreset(
        "full",
        (10_000, 100_000),
        {10_000: (10, 100), 100_000: (100,)},
        (15, 60),
        ((10_000, 100, 15),),
    ),
}


# --- rules as vmalert sees them ---------------------------------------------


def _selector(matcher: Mapping[str, str]) -> str:
    pairs = ",".join(f'{k}="{v}"' for k, v in sorted(matcher.items()))
    return f"{METRIC}{{{pairs}}}"


def _wait_seconds(debounce: Debounce | None, scrape_s: int) -> int | None:
    """The seconds vmalert waits for a debounce, or None for no `for` at all."""
    match debounce:
        case None:
            return None
        case Duration(ms):
            # In the rules, a Duration holds scrapes, not ms (see bench/rules.py).
            return ms * scrape_s
        case Samples(n):
            # n - 1, not n: the sample that starts the wait counts as the first,
            # while vmalert's `for` measures the time after the first true
            # evaluation, so the n-th sample is n - 1 scrapes later. With n == 1
            # there is nothing to wait for and `for` is left out.
            return (n - 1) * scrape_s or None


def promql_rule(rule: Rule, scrape_s: int = SCRAPE_S) -> dict[str, str]:
    """One gregoreo check as a vmalert alerting rule."""
    check, sel = rule.check, _selector(rule.matcher)
    out = {"alert": check.name}
    if isinstance(check, Check):
        out["expr"] = f"{sel} > {check.threshold}"
        if (wait := _wait_seconds(check.debounce, scrape_s)) is not None:
            out["for"] = f"{wait}s"
        if (wait := _wait_seconds(check.resolve_debounce, scrape_s)) is not None:
            out["keep_firing_for"] = f"{wait}s"
    else:
        raise TypeError(f"no PromQL for {type(check).__name__}")
    return out


def rules_yaml(rules: list[Rule], interval: int, scrape_s: int = SCRAPE_S) -> str:
    """vmalert's rule file: one group, as a rule file usually has (written by hand: no YAML dep)."""
    lines = ["groups:", "  - name: bench", f"    interval: {interval}s", "    rules:"]
    for rule in rules:
        r = promql_rule(rule, scrape_s)
        lines.append(f"      - alert: {r['alert']}")
        lines.append(f"        expr: '{r['expr']}'")
        lines += [f"        {key}: {r[key]}" for key in ("for", "keep_firing_for") if key in r]
    return "\n".join(lines) + "\n"


# --- detection ----------------------------------------------------------------


def parse_time(value: str) -> float:
    """RFC 3339 with up to nanoseconds (Go's format) -> epoch seconds."""
    # fromisoformat takes more than six fraction digits on Python 3.14 (it
    # drops what a microsecond cannot hold), so Go's nanoseconds need no trim.
    return datetime.fromisoformat(value).timestamp()


def match_detections(
    workload: Workload, t0: float, scrape_s: float, alerts: dict[int, list[tuple[float, float]]]
) -> list[float | None]:
    """Latency (s) per anomaly, None if missed.

    `alerts[series]` lists (alert start, first time received) per alert
    instance. An anomaly is detected by an instance that started at or after
    the anomaly's first sample was due and before the series' next anomaly;
    an alert still on from an earlier anomaly does not count (as `merged` in
    the virtual-clock benchmark).
    """
    by_series: dict[int, list[Any]] = {}
    for a in workload.anomalies:
        by_series.setdefault(a.series, []).append(a)
    out: list[float | None] = []
    for series, anomalies in by_series.items():
        for i, a in enumerate(anomalies):
            due = t0 + a.start * scrape_s
            until = t0 + anomalies[i + 1].start * scrape_s if i + 1 < len(anomalies) else 1e18
            hits = [got for start, got in alerts.get(series, ()) if due - 1e-3 <= start < until]
            out.append(min(hits) - due if hits else None)
    return out


class _Receiver(ThreadingHTTPServer):
    """A minimal Alertmanager: records when each alert instance first arrived."""

    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _ReceiverHandler)
        self.lock = threading.Lock()
        self.first: dict[tuple[int, float], float] = {}  # (series, alert start) -> received

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"

    def alerts(self) -> dict[int, list[tuple[float, float]]]:
        out: dict[int, list[tuple[float, float]]] = {}
        with self.lock:
            for (series, start), got in self.first.items():
                out.setdefault(series, []).append((start, got))
        return out


class _ReceiverHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # http.server's name
        got = time.time()
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.end_headers()
        server = self.server
        assert isinstance(server, _Receiver)
        for alert in json.loads(body or b"[]"):
            labels = alert.get("labels", {})
            if labels.get("alertname") != REFERENCE_CHECK or "series" not in labels:
                continue
            key = (int(labels["series"]), parse_time(alert["startsAt"]))
            with server.lock:
                server.first.setdefault(key, got)

    @override
    def log_message(self, format: str, *args: object) -> None:
        pass


# --- processes and measurement -----------------------------------------------


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def wait_healthy(url: str, timeout: float = 30) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{url}/health", timeout=1) as r:
                if r.status == 200:
                    return
        except OSError as error:
            if isinstance(error, urllib.error.HTTPError):
                # A 503 while it starts: the error owns the open answer.
                error.close()
        time.sleep(0.2)
    raise RuntimeError(f"{url} did not become healthy")


def tree_cpu(process: psutil.Process) -> float:
    """CPU seconds, user and system, of a process and its descendants.

    The whole tree, not the process alone: gregoreo's compaction builds in
    a child process (ADR 0040), and the benchmark compares the whole
    footprint with VictoriaMetrics + vmalert ("performance = total footprint"). Live
    descendants by their own times; those already reaped by the parent's
    children_* times. Options were the process alone (what this was: a
    builder's CPU then went unmeasured) or this. psutil reports children_*
    as 0 on macOS, so there a child that exits inside the window loses its
    CPU: an undercount, never an overcount. One that goes between listing
    and reading is skipped the same way.
    """
    times = process.cpu_times()
    total: float = times.user + times.system + times.children_user + times.children_system
    for child in process.children(recursive=True):
        with contextlib.suppress(psutil.NoSuchProcess):
            child_times = child.cpu_times()
            total += child_times.user + child_times.system
    return total


def tree_rss(process: psutil.Process) -> int:
    """RSS of a process and its live descendants, summed (see tree_cpu for why
    the tree). Pages they share (a build child shares few: it is a
    fresh interpreter) count once per process: an overcount, kept for being
    what `ps` shows."""
    total: int = process.memory_info().rss
    for child in process.children(recursive=True):
        with contextlib.suppress(psutil.NoSuchProcess):
            total += child.memory_info().rss
    return total


class Meter:
    """CPU over [start(), stop()] and RSS sampled every second, per process tree."""

    def __init__(self, procs: dict[str, int]) -> None:
        self.procs = {name: psutil.Process(pid) for name, pid in procs.items()}
        self.rss: dict[str, list[int]] = {name: [] for name in procs}
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._sample, daemon=True)

    def _cpu(self) -> dict[str, float]:
        return {n: tree_cpu(p) for n, p in self.procs.items()}

    def _sample(self) -> None:
        while not self._stop.wait(1.0):
            for n, p in self.procs.items():
                self.rss[n].append(tree_rss(p))

    def start(self) -> None:
        self.t0, self.cpu0 = time.time(), self._cpu()
        self._thread.start()

    def stop(self) -> dict[str, Any]:
        cpu1, t1 = self._cpu(), time.time()
        self._stop.set()
        self._thread.join()
        window = t1 - self.t0
        out = {"window_s": round(window, 1)}
        for n in self.procs:
            out[f"{n}_cpu"] = round((cpu1[n] - self.cpu0[n]) / window, 5)  # cores
            out[f"{n}_rss_mib"] = round(statistics.median(self.rss[n]) / 2**20, 1)
            out[f"{n}_rss_max_mib"] = round(max(self.rss[n]) / 2**20, 1)
        return out


def _sleep_until(deadline: float) -> None:
    remaining = deadline - time.time()
    if remaining > 0:
        time.sleep(remaining)


def _summarize(latencies: list[float | None]) -> dict[str, Any]:
    got = sorted(x for x in latencies if x is not None)
    q = statistics.quantiles(got, n=100) if len(got) >= 2 else got * 99
    return {
        "anomalies": len(latencies),
        "detected": len(got),
        "latency_p50_s": round(statistics.median(got), 3) if got else "",
        "latency_p99_s": round(q[98], 3) if got else "",
    }


def _disk_mib(path: Path) -> float:
    return round(sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 2**20, 1)


class _Sender:
    """One sender's requests for a scrape: a Prometheus, or one replica of a scraping cluster.

    The label sets are built once, here: they are the same every scrape,
    and building them is the harness's cost, not either stack's.
    """

    def __init__(
        self, base_url: str, workload: Workload, protocol: str, replica: str | None
    ) -> None:
        self.protocol = protocol
        member = {CLUSTER_LABEL: SCRAPING_CLUSTER, REPLICA_LABEL: replica} if replica else {}
        if protocol == "text":
            self.url = f"{base_url}/api/v1/import/prometheus"
            self.prefixes = [_selector(labels | member) for labels in workload.labels]
        else:
            self.url = f"{base_url}/api/v1/write"
            # Sorted by name, as Prometheus sends them.
            self.labels = [
                tuple(sorted({"__name__": METRIC, **labels, **member}.items()))
                for labels in workload.labels
            ]

    def requests(self, values: list[float], ms: int) -> list[urllib.request.Request]:
        if self.protocol == "text":
            body = "\n".join(f"{self.prefixes[i]} {v!r} {ms}" for i, v in enumerate(values))
            return [urllib.request.Request(self.url, data=body.encode(), method="POST")]
        series = [TimeSeries(self.labels[i], ((ms, v),), 0) for i, v in enumerate(values)]
        return [
            urllib.request.Request(
                self.url,
                data=encode_write_request(series[i : i + SAMPLES_PER_REQUEST]),
                headers=HEADERS,
                method="POST",
            )
            for i in range(0, len(series), SAMPLES_PER_REQUEST)
        ]


def _send(requests: list[urllib.request.Request]) -> None:
    """One sender's requests for one scrape, in order, each after the last was answered.

    In order, one at a time: as vmagent with `-remoteWrite.queues=1` or
    Prometheus with one shard sends. The container tests found that
    vmagent's default of several queues can reorder a series' samples after
    503s and lose them (ADR 0033, "What the real senders do"); a benchmark
    must not depend on that, so it never sends two requests of one sender
    at once. Any status but 2xx raises
    (urllib's HTTPError): a run that lost samples is a failed run, not a
    slower one, so there is no retry.
    """
    for request in requests:
        with urllib.request.urlopen(request, timeout=60) as r:
            r.read()


def _drive(
    base_url: str,
    workload: Workload,
    ticks: int,
    meter: Meter,
    protocol: str,
    *,
    scraping_cluster: bool,
) -> tuple[float, dict[str, Any]]:
    """Send every scrape to `base_url` in real time; measure from WARMUP_S to the end.

    Both stacks are driven by this one function: the same bodies, the same
    timestamps, the same endpoint path. Returns tick 0's wall time and the
    meter's numbers.

    Each scrape's requests are built before it is due, so encoding (up to
    ~0.5 s at N=100,000) lands neither in the measured detection latency
    nor in either stack's CPU.

    With `scraping_cluster`, two replicas send every scrape at the same time, each on its
    own thread, as two Prometheus would. Both send the same values with the
    same timestamps. Options were identical timestamps (this) or replicas
    scraping at an offset, as real ones do: an offset would make which
    copy VictoriaMetrics keeps, and so its alerts' start times, depend on
    the offset, while gregoreo keeps the leader's samples either way. The
    measured cost, a second copy of everything received and thrown away,
    is the same.
    """
    replicas = REPLICAS if scraping_cluster else (None,)
    senders = [_Sender(base_url, workload, protocol, r) for r in replicas]
    t0 = time.time() + LEAD_S
    late = []
    with ThreadPoolExecutor(max_workers=len(senders)) as pool:
        for t in range(ticks):
            due = t0 + t * SCRAPE_S
            ms = int(due * 1000)
            values = workload.scrape(t)
            batches = [s.requests(values, ms) for s in senders]
            _sleep_until(due)
            late.append(time.time() - due)
            if t == WARMUP_S // SCRAPE_S:
                meter.start()
            for done in [pool.submit(_send, b) for b in batches]:
                done.result()
    _sleep_until(t0 + ticks * SCRAPE_S)
    row = meter.stop()
    late.sort()
    row["generator_late_p99_s"] = round(late[int(0.99 * (len(late) - 1))], 4)
    return t0, row


def _stop_all(procs: dict[str, subprocess.Popen[Any]]) -> None:
    for p in procs.values():
        if p.poll() is None:
            p.terminate()
    for p in procs.values():
        try:
            p.wait(30)
        except subprocess.TimeoutExpired:
            p.kill()


def run_vm(
    cfg: StackConfig, workload: Workload, rules: list[Rule], d: Path, ticks: int
) -> dict[str, Any]:
    vm_port = free_port()
    vm_url = f"http://127.0.0.1:{vm_port}"
    delay = TUNED_DELAY_S if cfg.tuned else DEFAULT_DELAY_S
    vm_args = [
        str(binary("victoria-metrics-prod")),
        f"-storageDataPath={d / 'vm-data'}",
        f"-httpListenAddr=127.0.0.1:{vm_port}",
        "-retentionPeriod=1d",
        "-loggerLevel=ERROR",
    ]
    if cfg.tuned:
        vm_args.append(f"-search.latencyOffset={delay}s")
    if cfg.scraping_cluster:
        # VictoriaMetrics fed by a scraping cluster. It has no leader election: both replicas'
        # samples are stored, and its documented setup is to make the two
        # copies one series, by dropping the replica label on ingestion
        # (-relabelConfig), then keep one sample per series per interval
        # (-dedup.minScrapeInterval, set to the scrape interval). gregoreo
        # instead drops a non-leader's samples before they are written
        # (ADR 0034). Options were sending VictoriaMetrics one copy only
        # (not a scraping cluster, it would skip the cost of the second copy) or this.
        (d / "relabel.yml").write_text(f"- action: labeldrop\n  regex: {REPLICA_LABEL}\n")
        vm_args += [
            f"-relabelConfig={d / 'relabel.yml'}",
            f"-dedup.minScrapeInterval={SCRAPE_S}s",
        ]
    procs: dict[str, subprocess.Popen[Any]] = {}
    receiver = None
    logs = []
    try:
        log = open(d / "vm.log", "w")  # noqa: SIM115 (closed in finally)
        logs.append(log)
        procs["vm"] = subprocess.Popen(vm_args, stdout=log, stderr=subprocess.STDOUT)
        wait_healthy(vm_url)
        if cfg.k:
            (d / "rules.yml").write_text(rules_yaml(rules, cfg.interval))
            receiver = _Receiver()
            threading.Thread(target=receiver.serve_forever, daemon=True).start()
            alert_port = free_port()
            args = [
                str(binary("vmalert-prod")),
                f"-rule={d / 'rules.yml'}",
                f"-datasource.url={vm_url}",
                f"-notifier.url={receiver.url}",
                f"-evaluationInterval={cfg.interval}s",
                f"-httpListenAddr=127.0.0.1:{alert_port}",
                "-loggerLevel=ERROR",
            ]
            if cfg.tuned:
                args.append(f"-rule.evalDelay={delay}s")
            log = open(d / "vmalert.log", "w")  # noqa: SIM115
            logs.append(log)
            procs["vmalert"] = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
            wait_healthy(f"http://127.0.0.1:{alert_port}")

        meter = Meter({name: p.pid for name, p in procs.items()})
        t0, row = _drive(
            vm_url, workload, ticks, meter, cfg.protocol, scraping_cluster=cfg.scraping_cluster
        )
        if receiver is not None:
            row |= _summarize(match_detections(workload, t0, SCRAPE_S, receiver.alerts()))
        for name, p in procs.items():
            if p.poll() is not None:
                raise RuntimeError(f"{name} exited early, see {d}")
    finally:
        _stop_all(procs)
        if receiver is not None:
            receiver.shutdown()
            receiver.server_close()
        for log in logs:
            log.close()
    # After a clean shutdown: VictoriaMetrics flushes its in-memory parts then.
    row["disk_mib"] = _disk_mib(d / "vm-data")
    return row


def run_gregoreo(cfg: StackConfig, workload: Workload, d: Path, ticks: int) -> dict[str, Any]:
    port = free_port()
    out = d / "fired.json"
    (d / "wal").mkdir()
    args = [
        sys.executable,
        "-m",
        "bench.stack_node",
        f"--n={cfg.n}",
        f"--k={cfg.k}",
        f"--duration={workload.duration}",
        f"--scrape={SCRAPE_S}",
        f"--seed={SEED}",
        f"--socket={d / 'port'}",
        f"--wal={d / 'wal'}",
        f"--out={out}",
    ]
    if cfg.scraping_cluster:
        args.append("--scraping-cluster")
    if cfg.segment_size is not None:
        args.append(f"--segment-size={cfg.segment_size}")
    if cfg.ttl_ms is not None:
        args.append(f"--ttl-ms={cfg.ttl_ms}")
    gateway = [
        *(sys.executable, "-m", "gregoreo", "gateway"),
        *("--socket", str(d / "port"), "--port", str(port)),
    ]
    procs: dict[str, subprocess.Popen[Any]] = {}
    with open(d / "ingest.log", "w") as ingest_log, open(d / "gateway.log", "w") as gateway_log:
        try:
            procs["ingest"] = subprocess.Popen(args, stdout=ingest_log, stderr=subprocess.STDOUT)
            procs["gateway"] = subprocess.Popen(
                gateway, stdout=gateway_log, stderr=subprocess.STDOUT
            )
            # The gateway's, which is healthy only once `ingest` answers it: so both are.
            wait_healthy(f"http://127.0.0.1:{port}")
            meter = Meter({name: p.pid for name, p in procs.items()})
            t0, row = _drive(
                f"http://127.0.0.1:{port}",
                workload,
                ticks,
                meter,
                cfg.protocol,
                scraping_cluster=cfg.scraping_cluster,
            )
            for name, p in procs.items():
                if p.poll() is not None:
                    raise RuntimeError(f"{name} exited early, see {d}")
        finally:
            _stop_all(procs)
    row["disk_mib"] = _disk_mib(d / "wal")
    if cfg.k:
        alerts: dict[int, list[tuple[float, float]]] = {}
        for series, ts_ms, wall in json.loads(out.read_text()):
            # A FIRING transition is its own alert instance; its "start" is
            # the timestamp of the sample that fired it (= its due time).
            alerts.setdefault(series, []).append((ts_ms / 1000, wall))
        row |= _summarize(match_detections(workload, t0, SCRAPE_S, alerts))
    return row


def run_plan(
    preset: StackPreset,
    protocol: str = "remote_write",
    *,
    scraping_cluster: bool = False,
    segment_size: int | None = None,
    ttl_ms: int | None = None,
) -> list[StackConfig]:
    """The preset's configs, fed by `protocol`; the log's sizes go to gregoreo's only.

    VictoriaMetrics has no segments or TTL of ours, so its rows stay as they
    are, and a run with small segments still compares with its usual baseline.
    """
    plan = [replace(c, protocol=protocol, scraping_cluster=scraping_cluster) for c in preset.plan()]
    return [
        replace(c, segment_size=segment_size, ttl_ms=ttl_ms) if c.system == "gregoreo" else c
        for c in plan
    ]


def run_stack(
    preset: StackPreset,
    protocol: str = "remote_write",
    *,
    scraping_cluster: bool = False,
    segment_size: int | None = None,
    ttl_ms: int | None = None,
) -> Path:
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    out = RESULTS / f"stack-{stamp}"
    out.mkdir(parents=True)
    plan = run_plan(
        preset,
        protocol,
        scraping_cluster=scraping_cluster,
        segment_size=segment_size,
        ttl_ms=ttl_ms,
    )
    # Not checked: outside a checkout git fails and prints nothing, and the run
    # goes on with an empty commit.
    commit = subprocess.run(
        ["git", "describe", "--always", "--dirty"], capture_output=True, text=True, check=False
    ).stdout.strip()
    meta = {
        "preset": preset.name,
        "commit": commit,
        "victoriametrics": VERSION,
        "python": platform.python_version(),
        "machine": platform.machine(),
        # The same CPU name as the push-vs-poll runs; sysctl alone exists only on macOS.
        "cpu": cpu_model(),
        "cpu_count": os.cpu_count(),
        "os": f"{platform.system()} {platform.release()}",
        "scrape_s": SCRAPE_S,
        "workload_ticks": preset.ticks,
        "warmup_s": WARMUP_S,
        "seed": SEED,
        "protocol": protocol,
        "scraping_cluster": scraping_cluster,
        "gregoreo_segment_size": segment_size,
        "gregoreo_ttl_ms": ttl_ms,
        "samples_per_request": SAMPLES_PER_REQUEST,
        "plan": [asdict(c) for c in plan],
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=2))
    rows = []
    for i, cfg in enumerate(plan, 1):
        workload = Workload.generate("mixed", cfg.n, preset.ticks, SEED)
        rules = make_rules(workload, cfg.k) if cfg.k else []
        ticks = preset.ticks + -(-cfg.tail_s // SCRAPE_S)
        d = out / cfg.name
        d.mkdir()
        print(f"[{i}/{len(plan)}] {cfg.name}: {ticks * SCRAPE_S} s", flush=True)
        with tempfile.TemporaryDirectory(prefix="gregoreo-stack-") as tmp:
            work = Path(tmp)
            try:
                if cfg.system == "vm":
                    row = run_vm(cfg, workload, rules, work, ticks)
                else:
                    row = run_gregoreo(cfg, workload, work, ticks)
            finally:
                # Logs, rules and relabeling are kept with the results, failed runs included.
                for kept in [*work.glob("*.log"), *work.glob("*.yml")]:
                    kept.rename(d / kept.name)
        row = asdict(cfg) | row
        print("   ", {k: v for k, v in row.items() if k not in asdict(cfg)}, flush=True)
        rows.append(row)
        _write_csv(out / "stack.csv", rows)
    return out


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    keys: list[str] = []
    for row in rows:
        keys += [k for k in row if k not in keys]
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)
