import json
import subprocess
from collections.abc import Iterable, Iterator, Mapping, Sequence
from email.message import Message
from pathlib import Path
from typing import Any, ClassVar, NoReturn, override

import psutil
import pytest

from bench.__main__ import main
from bench.rules import Rule, make_rules
from bench.stack import (
    STACK_PRESETS,
    StackConfig,
    StackPreset,
    match_detections,
    parse_time,
    promql_rule,
    rules_yaml,
    run_plan,
    run_stack,
    wait_healthy,
)
from bench.workload import Anomaly, Workload
from gregoreo.facts.domain.checks import Check, Duration, Samples
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.domain.label_rules import normalize_labels
from tests.port_client import socket_directory
from tests.unclosed_answers import left_open, server_answering


def test_threshold_rule_carries_for_and_keep_firing_for_in_seconds() -> None:
    check = Check(
        "c1", {"job": "j01"}, threshold=0.9, debounce=Duration(3), resolve_debounce=Duration(5)
    )
    rule = promql_rule(Rule(check, {"job": "j01", "metric": "m2"}), scrape_s=10)
    assert rule == {
        "alert": "c1",
        "expr": 'bench_value{job="j01",metric="m2"} > 0.9',
        "for": "30s",
        "keep_firing_for": "50s",
    }


def test_promql_rule_translates_a_count_debounce() -> None:
    # The third sample fires, so vmalert waits for two more scrapes after the first true one.
    check = Check("c2", {}, threshold=0.9, debounce=Samples(3))
    rule = promql_rule(Rule(check, {}), scrape_s=10)
    assert rule == {"alert": "c2", "expr": "bench_value{} > 0.9", "for": "20s"}


def test_promql_rule_omits_for_when_one_sample_is_enough() -> None:
    check = Check("c2", {}, threshold=0.9, debounce=Samples(1))
    assert "for" not in promql_rule(Rule(check, {}), scrape_s=10)


def test_promql_rule_omits_keep_firing_for_when_one_sample_is_enough() -> None:
    check = Check("c2", {}, threshold=0.9, resolve_debounce=Samples(1))
    assert "keep_firing_for" not in promql_rule(Rule(check, {}), scrape_s=10)


def test_promql_rule_counts_a_resolve_count_debounce_in_scrapes() -> None:
    check = Check("c2", {}, threshold=0.9, resolve_debounce=Samples(3))
    assert promql_rule(Rule(check, {}), scrape_s=10)["keep_firing_for"] == "20s"


def test_rules_yaml_has_one_rule_per_check() -> None:
    workload = Workload.generate("mixed", 1000, 30, 7)
    text = rules_yaml(make_rules(workload, 100), interval=15)
    assert text.count("- alert:") == 100
    assert "interval: 15s" in text


def test_rules_yaml_writes_both_waits_of_a_rule() -> None:
    check = Check(
        "c1", {"job": "j01"}, threshold=0.9, debounce=Duration(3), resolve_debounce=Duration(5)
    )
    text = rules_yaml([Rule(check, {"job": "j01"})], interval=15, scrape_s=10)
    assert text.splitlines()[4:] == [
        "      - alert: c1",
        "        expr: 'bench_value{job=\"j01\"} > 0.9'",
        "        for: 30s",
        "        keep_firing_for: 50s",
    ]


def test_parse_time_accepts_go_nanoseconds() -> None:
    assert parse_time("1970-01-01T00:00:01.123456789Z") == 1.123456
    assert parse_time("1970-01-01T00:00:02Z") == 2.0


def _workload(*anomalies: Anomaly) -> Workload:
    return Workload("mixed", 10, 100, 0, tuple(anomalies))


def test_detection_needs_a_new_alert_after_the_anomaly_started() -> None:
    w = _workload(Anomaly(1, 5, 2), Anomaly(1, 20, 2))
    t0, scrape = 1000.0, 10.0
    # First anomaly due at 1050: an alert starting at 1060, received at 1095.
    # Second (due 1200) only sees the first alert again: merged, so missed.
    alerts = {1: [(1060.0, 1095.0)]}
    assert match_detections(w, t0, scrape, alerts) == [45.0, None]


def test_detection_takes_the_first_receipt_of_a_matching_alert() -> None:
    w = _workload(Anomaly(2, 5, 2))
    alerts = {2: [(1040.0, 1041.0), (1050.0, 1070.0), (1060.0, 1065.0)]}
    # The alert from before the anomaly (1040) does not count.
    assert match_detections(w, 1000.0, 10.0, alerts) == [15.0]


def test_plans_measure_a_baseline_for_every_n() -> None:
    for preset in STACK_PRESETS.values():
        plan = preset.plan()
        for n in preset.ns:
            assert StackConfig("vm", n, 0) in plan
            assert StackConfig("gregoreo", n, 0) in plan


def test_gregoreo_node_scales_durations_to_milliseconds() -> None:
    from bench.stack_node import scaled

    check = Check(
        "c1", {"job": "j01"}, threshold=0.9, debounce=Duration(3), resolve_debounce=Duration(5)
    )
    out = scaled(Rule(check, {"job": "j01"}), 10_000)
    assert (out.name, out.threshold, out.debounce, out.resolve_debounce) == (
        "c1",
        0.9,
        Duration(30_000),
        Duration(50_000),
    )
    counted = Check("c2", {}, threshold=0.9, debounce=Samples(3))
    assert scaled(Rule(counted, {}), 10_000).debounce == Samples(3)  # samples, not time


def test_gregoreo_node_scales_every_rule_of_the_mixed_set() -> None:
    from bench.stack_node import scaled

    workload = Workload.generate("mixed", 1000, 30, 7)
    assert len([scaled(r, 10_000) for r in make_rules(workload, 100)]) == 100


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def test_gregoreo_node_serves_with_the_compactor_as_production_does(
    tmp_path: Path, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # "Performance = total footprint": the stack benchmark compares all of
    # gregoreo with VictoriaMetrics + vmalert, so its node must run
    # what `python -m gregoreo ingest` runs, compaction included (ADR 0014,
    # "Compacted segments"). Without it the node never compacts, and the
    # disk column measures a store nobody ships.
    import sys

    from bench import stack_node
    from gregoreo.ingest.infrastructure.compactor import Compactor

    served = {}

    def serve(store: TimeSeriesStore, **options: Any) -> None:
        served.update(options)
        options["port_server"].close()
        store.close()

    monkeypatch.setattr(stack_node, "serve", serve)
    (tmp_path / "data").mkdir()
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "stack_node",
            *("--n", "10", "--k", "0", "--duration", "3", "--scrape", "10"),
            *("--seed", "1", "--socket", str(path)),
            *("--wal", str(tmp_path / "data"), "--out", str(tmp_path / "fired.json")),
        ],
    )
    stack_node.main()
    made = served["compactor"]
    try:
        assert isinstance(made, Compactor)
    finally:
        made.close()


def test_the_stack_node_keeps_one_replica_of_a_scraping_cluster_when_asked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, path: Path
) -> None:
    from bench import stack_node

    dropped = []

    def serve(store: TimeSeriesStore, **options: Any) -> None:
        sent = {"__name__": "m", "gregoreo_cluster": "bench"}
        result = store.append_batch(
            [({**sent, "__replica__": replica}, 1_000, 1.0) for replica in ("r0", "r1")]
        )
        assert result.rejected == ()
        dropped.append(result.not_leader)
        options["port_server"].close()
        store.close()
        options["compactor"].close()

    monkeypatch.setattr(stack_node, "serve", serve)
    (tmp_path / "data").mkdir()
    argv = [
        "stack_node",
        *("--n", "10", "--k", "0", "--duration", "3", "--scrape", "10"),
        *("--seed", "1", "--socket", str(path), "--scraping-cluster"),
        *("--ttl-ms", str(10**15)),  # so a sample of 1970 is not past it
        *("--wal", str(tmp_path / "data"), "--out", str(tmp_path / "fired.json")),
    ]
    monkeypatch.setattr("sys.argv", argv)
    stack_node.main()
    assert dropped == [(1,)]  # r0 leads, r1's sample is dropped


class _TreeTimes:
    def __init__(
        self, user: float, system: float, children_user: float = 0.0, children_system: float = 0.0
    ) -> None:
        self.user, self.system = user, system
        self.children_user, self.children_system = children_user, children_system


class _TreeProc:
    """A psutil.Process stand-in: its CPU times, RSS and live descendants."""

    def __init__(self, times: _TreeTimes, rss: int, children: Sequence[_TreeProc] = ()) -> None:
        self.times, self.rss, self._children = times, rss, list(children)

    def cpu_times(self) -> _TreeTimes:
        return self.times

    def memory_info(self) -> object:
        return type("Mem", (), {"rss": self.rss})()

    def children(self, *, recursive: bool = False) -> list[_TreeProc]:
        assert recursive
        return self._children


def test_the_meter_counts_a_process_and_its_children() -> None:
    # gregoreo's compaction builds in a child process: the footprint compared with
    # VictoriaMetrics + vmalert is the whole process tree's. Live children
    # by their own times and RSS; reaped ones by the parent's children_*
    # times.
    from bench import stack

    gone = _TreeProc(_TreeTimes(0, 0), 0)

    class Gone(_TreeProc):
        @override
        def cpu_times(self) -> NoReturn:
            raise psutil.NoSuchProcess(1)

        @override
        def memory_info(self) -> NoReturn:
            raise psutil.NoSuchProcess(1)

    tree = _TreeProc(
        _TreeTimes(1.0, 0.5, children_user=0.25, children_system=0.25),
        100,
        [_TreeProc(_TreeTimes(2.0, 1.0), 40), Gone(gone.times, 0)],
    )
    # The stand-in in a process' place: psutil's own times and memory
    # records are its platform's named tuples, which a test can't build
    # portably, and the sums read only these three methods of it.
    process: psutil.Process = tree  # type: ignore[assignment]
    assert stack.tree_cpu(process) == 1.0 + 0.5 + 0.25 + 0.25 + 2.0 + 1.0
    assert stack.tree_rss(process) == 140


# --- the input path: remote write into both stacks (ADR 0014, ADR 0033) ------
#
# The fakes below stand in for the processes and the clock, not for HTTP:
# the harness really POSTs to a local server, so the URL, the headers and
# the bodies checked are the ones VictoriaMetrics and gregoreo would get.


def test_bench_encoder_matches_the_reference_byte_for_byte() -> None:
    from bench import remote_write_client
    from gregoreo.gateway.adapters.http.remote_write import TimeSeries
    from tests import rw_reference

    series = [
        TimeSeries((("__name__", "a"), ("job", "j")), ((1, 0.5), (2, -1e300)), 0),
        TimeSeries((("__name__", "b"), ("x", "ż\n")), (), 2),
        TimeSeries((), ((-5, float("inf")),), 0),
    ]
    for snappy in (True, False):
        assert remote_write_client.encode_write_request(
            series, snappy=snappy
        ) == rw_reference.encode_write_request(series, snappy=snappy)
    assert remote_write_client.encode_write_request([]) == rw_reference.encode_write_request([])


class _Recorder:
    """A local HTTP server that answers 204 and keeps (path, headers, body) of every POST."""

    def __init__(self) -> None:
        import threading
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        self.requests: list[tuple[str, Message, bytes]] = []
        lock = threading.Lock()
        recorder = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                with lock:
                    recorder.requests.append((self.path, self.headers, body))
                self.send_response(204)
                self.end_headers()

            @override
            def log_message(self, *args: object) -> None:
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        # Asks for a shutdown every 10 ms, not every 500: each test waits for one.
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class _Proc:
    """subprocess.Popen without a process: keeps its args, is always running until stopped.
    Its pid is its place among those started, so that they can be told apart."""

    started: ClassVar[list[list[str]]] = []

    def __init__(self, args: Iterable[object], **_: object) -> None:
        self.args = [str(a) for a in args]
        self._stopped = False
        _Proc.started.append(self.args)
        self.pid = len(_Proc.started)

    def poll(self) -> int | None:
        return 0 if self._stopped else None

    def terminate(self) -> None:
        self._stopped = True

    def wait(self, *_: object) -> int:
        return 0

    def kill(self) -> None:  # pragma: no cover (wait never times out here)
        self._stopped = True


class _Meter:
    measured: ClassVar[list[dict[str, int]]] = []

    def __init__(self, procs: Mapping[str, int]) -> None:
        _Meter.measured.append(dict(procs))

    def start(self) -> None:
        pass

    def stop(self) -> dict[str, float]:
        return {"window_s": 0.0}


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[_Recorder]:
    """Both runners wired to a _Recorder: no binaries, no processes, 10 ms scrapes."""
    import bench.stack as stack

    rec = _Recorder()
    _Proc.started = []
    _Meter.measured = []
    monkeypatch.setattr(stack, "free_port", lambda: rec.port)
    monkeypatch.setattr(stack, "wait_healthy", lambda _url: None)
    monkeypatch.setattr(stack, "binary", lambda name: tmp_path / name)
    monkeypatch.setattr(subprocess, "Popen", _Proc)
    monkeypatch.setattr(stack, "Meter", _Meter)
    monkeypatch.setattr(stack, "SCRAPE_S", 0.01)
    monkeypatch.setattr(stack, "WARMUP_S", 0)
    monkeypatch.setattr(stack, "LEAD_S", 0)
    yield rec
    rec.close()


def _run_both(tmp_path: Path, workload: Workload, ticks: int, **cfg: Any) -> None:
    import bench.stack as stack

    for system in ("vm", "gregoreo"):
        d = tmp_path / system
        d.mkdir()
        config = StackConfig(system, workload.n, 0, **cfg)
        if system == "vm":
            stack.run_vm(config, workload, [], d, ticks)
        else:
            stack.run_gregoreo(config, workload, d, ticks)


def _decoded(request: tuple[str, Message, bytes]) -> list[tuple[dict[str, str], int, float]]:
    from gregoreo.gateway.adapters.http.http_gateway import decode_write_request

    _, headers, body = request
    samples, errors = decode_write_request(headers, body)
    assert errors == []
    # The rules `ingest` has for labels: a name sent twice is refused, not lost in a dict.
    return [(normalize_labels(labels), at, value) for labels, at, value in samples]


def test_stack_drives_both_through_api_v1_write(recorder: _Recorder, tmp_path: Path) -> None:
    import bench.stack as stack

    workload = Workload.generate("mixed", 2500, 30, 7)  # more than one request's worth
    _run_both(tmp_path, workload, ticks=2)

    requests = recorder.requests
    # 2 stacks x 2 scrapes x ceil(2500 / 2000) requests per scrape.
    assert len(requests) == 2 * 2 * 2
    for path, headers, _ in requests:
        assert path == "/api/v1/write"
        assert headers["Content-Encoding"] == "snappy"
        assert headers["Content-Type"] == "application/x-protobuf"
        assert headers["X-Prometheus-Remote-Write-Version"] == "0.1.0"
    assert max(len(_decoded(r)) for r in requests) == stack.SAMPLES_PER_REQUEST

    # Each stack got every series of every scrape, with the workload's values
    # and labels plus the metric name, at one timestamp per scrape.
    per_stack = len(requests) // 2
    for part in (requests[:per_stack], requests[per_stack:]):
        samples = [s for r in part for s in _decoded(r)]
        assert len(samples) == 2 * 2500
        by_ts: dict[int, list[Any]] = {}
        for labels, ts, value in samples:
            by_ts.setdefault(ts, []).append((labels, value))
        assert len(by_ts) == 2
        for t, ts in enumerate(sorted(by_ts)):
            got = by_ts[ts]
            assert [v for _, v in got] == workload.scrape(t)
            assert [lb for lb, _ in got] == [
                {"__name__": "bench_value", **workload.labels[i]} for i in range(2500)
            ]

    vm_args, node_args, gateway_args = _Proc.started
    # The gateway takes the requests, for the `ingest` that listens on its socket, and
    # what is measured of gregoreo is both, each under its own name.
    [socket] = [a.removeprefix("--socket=") for a in node_args if a.startswith("--socket=")]
    assert gateway_args[1:] == [
        *("-m", "gregoreo", "gateway"),
        *("--socket", socket, "--port", str(recorder.port)),
    ]
    assert _Meter.measured == [{"vm": 1}, {"ingest": 2, "gateway": 3}]
    assert not any(a.startswith(("-dedup", "-relabelConfig")) for a in vm_args)
    assert "--scraping-cluster" not in node_args


@pytest.mark.usefixtures("recorder")
@pytest.mark.parametrize(
    ("name", "module"), [("ingest", "bench.stack_node"), ("gateway", "gregoreo")]
)
def test_a_process_gone_after_the_last_scrape_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, module: str
) -> None:
    # Every request was answered, so nothing else says that the figures miss a process.
    monkeypatch.setattr(_Proc, "poll", lambda proc: 1 if module in proc.args else None)
    with pytest.raises(RuntimeError, match=f"{name} exited early"):
        _run_both(tmp_path, Workload.generate("mixed", 5, 30, 7), ticks=1)


def test_scraping_cluster_run_sends_two_replicas(recorder: _Recorder, tmp_path: Path) -> None:
    import bench.stack as stack

    workload = Workload.generate("mixed", 100, 30, 7)
    _run_both(tmp_path, workload, ticks=3, scraping_cluster=True)

    replicas: dict[str, list[Any]] = {}
    for request in recorder.requests:
        for labels, ts, value in _decoded(request):
            assert labels["gregoreo_cluster"] == stack.SCRAPING_CLUSTER
            replicas.setdefault(labels.pop("__replica__"), []).append((labels, ts, value))
    # Two replicas, each with every sample of both stacks' runs, the same
    # samples: a scraping cluster's replicas scrape the same targets.
    assert sorted(replicas) == ["r0", "r1"]
    assert len(replicas["r0"]) == 2 * 3 * 100
    assert sorted(replicas["r0"], key=repr) == sorted(replicas["r1"], key=repr)

    vm_args, node_args, _ = _Proc.started
    # VictoriaMetrics has no leader: a scraping cluster there is the replica
    # label dropped on ingestion and the two copies deduplicated per scrape interval.
    assert f"-dedup.minScrapeInterval={stack.SCRAPE_S}s" in vm_args
    [relabel] = [a.split("=", 1)[1] for a in vm_args if a.startswith("-relabelConfig=")]
    text = (tmp_path / "vm" / "relabel.yml").read_text()
    assert relabel == str(tmp_path / "vm" / "relabel.yml")
    assert "action: labeldrop" in text
    assert "regex: __replica__" in text
    assert "--scraping-cluster" in node_args


def test_text_protocol_still_available(recorder: _Recorder, tmp_path: Path) -> None:
    workload = Workload.generate("mixed", 50, 30, 7)
    _run_both(tmp_path, workload, ticks=2, protocol="text")

    assert len(recorder.requests) == 2 * 2
    for path, _, body in recorder.requests:
        assert path == "/api/v1/import/prometheus"
        lines = body.decode().splitlines()
        assert len(lines) == 50
        assert lines[0].startswith('bench_value{instance="i0",job="j00",metric="m0",series="0"} ')


def test_text_protocol_carries_the_replica_label_too(recorder: _Recorder, tmp_path: Path) -> None:
    workload = Workload.generate("mixed", 5, 30, 7)
    _run_both(tmp_path, workload, ticks=1, protocol="text", scraping_cluster=True)

    bodies = sorted(body.decode() for _, _, body in recorder.requests)
    assert len(bodies) == 2 * 2
    assert sum('__replica__="r0"' in b for b in bodies) == 2
    assert all(b.count('gregoreo_cluster="bench"') == 5 for b in bodies)


@pytest.mark.usefixtures("recorder")
def test_small_segments_and_ttl_reach_gregoreo_only(tmp_path: Path) -> None:
    workload = Workload.generate("mixed", 5, 30, 7)
    _run_both(tmp_path, workload, ticks=1, segment_size=65536, ttl_ms=60_000)

    vm_args, node_args, _ = _Proc.started
    assert "--segment-size=65536" in node_args
    assert "--ttl-ms=60000" in node_args
    assert not any(a.startswith(("--segment-size", "--ttl-ms")) for a in vm_args)


def test_the_plan_gives_the_log_sizes_to_gregoreo_only() -> None:
    plan = run_plan(STACK_PRESETS["quick"], segment_size=65536, ttl_ms=60_000)
    assert {c.system for c in plan} == {"vm", "gregoreo"}
    for c in plan:
        expected = (65536, 60_000) if c.system == "gregoreo" else (None, None)
        assert (c.segment_size, c.ttl_ms) == expected
    assert all((c.segment_size, c.ttl_ms) == (None, None) for c in run_plan(STACK_PRESETS["quick"]))


def test_a_stack_run_gives_every_config_what_it_was_asked(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # One fake per runner, so which runner got which config is seen too.
    as_vm: list[StackConfig] = []
    as_gregoreo: list[StackConfig] = []

    def run_vm(cfg: StackConfig, *_: object) -> dict[str, Any]:
        as_vm.append(cfg)
        return {}

    def run_gregoreo(cfg: StackConfig, *_: object) -> dict[str, Any]:
        as_gregoreo.append(cfg)
        return {}

    def git(args: list[str], **_: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(args, 0, stdout="0000000\n")

    monkeypatch.setattr("bench.stack.RESULTS", tmp_path / "results")  # not the checkout's
    monkeypatch.setattr(subprocess, "run", git)  # the image has none
    monkeypatch.setattr("bench.stack.run_vm", run_vm)
    monkeypatch.setattr("bench.stack.run_gregoreo", run_gregoreo)
    tiny = StackPreset("tiny", (5,), {5: ()}, (), (), ticks=30)
    # Not the default protocol, so a run that drops it is seen.
    out = run_stack(tiny, "text", scraping_cluster=True, segment_size=65536, ttl_ms=60_000)
    assert out.parent == tmp_path / "results"
    assert out.name.startswith("stack-")
    meta = json.loads((out / "meta.json").read_text())
    assert meta["scraping_cluster"] is True
    assert "ha" not in meta
    assert [
        (c.system, c.protocol, c.scraping_cluster, c.segment_size, c.ttl_ms) for c in as_vm
    ] == [("vm", "text", True, None, None)]
    assert [
        (c.system, c.protocol, c.scraping_cluster, c.segment_size, c.ttl_ms) for c in as_gregoreo
    ] == [("gregoreo", "text", True, 65536, 60_000)]


def test_the_stack_command_passes_its_options_on(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    asked: list[tuple[object, ...]] = []
    rendered: list[Path] = []

    def run(preset: StackPreset, protocol: str, **options: object) -> Path:
        asked.append((preset.name, protocol, options))
        return tmp_path

    monkeypatch.setattr("bench.stack.run_stack", run)
    monkeypatch.setattr("bench.stack_report.render", rendered.append)
    argv = [
        *("bench", "stack", "--preset", "quick", "--protocol", "text", "--scraping-cluster"),
        *("--segment-size=65536", "--ttl-ms=60000"),
    ]
    monkeypatch.setattr("sys.argv", argv)
    main()
    options = {"scraping_cluster": True, "segment_size": 65536, "ttl_ms": 60_000}
    assert asked == [("quick", "text", options)]
    assert rendered == [tmp_path]


def test_the_stack_command_refuses_the_former_flag(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # `--scraping-cluster` was `--ha`: no alias. Both runners are faked, so a
    # flag that is taken fails here and starts no run.
    monkeypatch.setattr("bench.stack.run_stack", lambda *_, **_options: tmp_path)
    monkeypatch.setattr("bench.stack_report.render", lambda _: None)
    monkeypatch.setattr("sys.argv", ["bench", "stack", "--preset", "quick", "--ha"])
    with pytest.raises(SystemExit) as refused:
        main()
    assert refused.value.code == 2
    assert capsys.readouterr().err.endswith("error: unrecognized arguments: --ha\n")


def test_config_names_say_how_the_stack_was_fed() -> None:
    assert StackConfig("vm", 10, 0).name == "vm-n10-k0"
    assert (
        StackConfig("gregoreo", 10, 0, segment_size=65536, ttl_ms=60_000).name
        == "gregoreo-n10-k0-seg65536-ttl60000ms"
    )
    assert (
        StackConfig("vm", 10, 0, protocol="text", scraping_cluster=True).name
        == "vm-n10-k0-text-scraping-cluster"
    )
    with pytest.raises(ValueError, match="protocol"):
        StackConfig("vm", 10, 0, protocol="json")


def test_waiting_for_a_node_outlasts_a_dropped_connection_and_closes_every_error_answer() -> None:
    with server_answering(None, 500, 503, 200) as server:
        url = f"http://127.0.0.1:{server.server_port}"
        assert left_open(lambda: wait_healthy(url)) == []


def test_a_node_not_healthy_by_the_deadline_is_an_error() -> None:
    with server_answering(503) as server:
        url = f"http://127.0.0.1:{server.server_port}"
        with pytest.raises(RuntimeError, match="did not become healthy"):
            wait_healthy(url, timeout=0.3)
