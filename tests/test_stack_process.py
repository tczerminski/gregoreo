"""gregoreo's side of the stack benchmark as real processes: `ingest` as the benchmark runs
it, the gateway beside it, and what is left when one of them dies at the start.

The stand-ins of tests/test_stack.py show what is started and sent. Here the samples are
read back from the log, and the processes are asked whether they are gone.
"""

import json
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from bench import stack
from bench.stack import StackConfig, run_gregoreo, wait_healthy
from bench.workload import THRESHOLD, Workload
from gregoreo.facts.domain import SampleAppended
from gregoreo.facts.domain.port import LabelledSamples, LabelledSeries
from tests.port_client import PortClient, by_id, labelled, socket_directory
from tests.proc import WAIT, until
from tests.stores import disk_events

pytestmark = pytest.mark.process


@pytest.fixture
def directory() -> Iterator[Path]:
    """A run's directory, which holds its socket too, so its path is short."""
    with socket_directory() as path:
        yield path


@pytest.fixture
def started(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[subprocess.Popen[Any]]]:
    """Every process the test starts, in order; one that is left is killed after it."""
    processes: list[subprocess.Popen[Any]] = []
    popen = subprocess.Popen

    def noted(*args: Any, **options: Any) -> subprocess.Popen[Any]:
        processes.append(popen(*args, **options))
        return processes[-1]

    monkeypatch.setattr(subprocess, "Popen", noted)
    yield processes
    for process in processes:
        if process.poll() is None:
            process.kill()
            process.wait(WAIT)


def _samples(data: Path) -> list[tuple[int, float]]:
    events = [recorded.event for recorded in disk_events(data)]
    return [(e.sample.timestamp, e.sample.value) for e in events if isinstance(e, SampleAppended)]


def _anomaly(at: int) -> LabelledSamples:
    """A sample over the threshold, of the workload's series 7."""
    labels = (("__name__", "bench_value"), ("series", "7"))
    return LabelledSamples((LabelledSeries(labels, ((at, THRESHOLD + 1),)),))


@pytest.mark.usefixtures("started")
def test_the_benchmark_s_ingest_settles_compacts_and_stops_when_told(directory: Path) -> None:
    path, data, out = directory / "port", directory / "data", directory / "fired.json"
    data.mkdir()
    command = [
        *(sys.executable, "-m", "bench.stack_node", "--socket", str(path)),
        *("--n", "10", "--k", "1", "--duration", "3", "--scrape", "10", "--seed", "1"),
        # Two frames below fill a segment, so there are some to compact.
        *("--segment-size", "1024", "--wal", str(data), "--out", str(out)),
    ]
    process = subprocess.Popen(command)

    def listening() -> bool:
        assert process.poll() is None, "it ended at the start"
        with socket.socket(socket.AF_UNIX) as probe:
            return probe.connect_ex(str(path)) == 0

    until(listening, "the socket")
    now = int(time.time() * 1000)
    sent = [(now + n, float(n) / 100) for n in range(40)]
    assert max(value for _, value in sent) < THRESHOLD
    with PortClient.connected(path) as client:
        told = client.report(labelled(now - 1, *map(str, range(20)), value=0.0))
        ids = [series_id for series_id, _ in told.series]
        for at, value in sent:
            assert client.report(by_id(at, *ids, value=value)).refused == ()
        # Compacted while a client is connected and says nothing.
        until(lambda: list((data / "wal").glob("*.col")), "a compacted segment")
        assert client.report(_anomaly(now + 100)).refused == ()
        process.send_signal(signal.SIGTERM)
        assert process.wait(WAIT) == 0
    [(series, at, _)] = json.loads(out.read_text())
    assert (series, at) == (7, now + 100)  # the reference check fired
    held = _samples(data)
    reported = [(now - 1, 0.0), *sent]
    assert held == [s for s in reported for _ in range(20)] + [(now + 100, THRESHOLD + 1)]


def test_a_run_goes_through_both_processes_and_ends_them(
    directory: Path, started: list[subprocess.Popen[Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(stack, "SCRAPE_S", 1)
    monkeypatch.setattr(stack, "WARMUP_S", 0)
    monkeypatch.setattr(stack, "LEAD_S", 0)
    workload = Workload.generate("mixed", 50, 30, 7)
    row = run_gregoreo(StackConfig("gregoreo", 50, 0), workload, directory, 3)
    # An interpreter takes some megabytes, and neither process' figure is the other's.
    assert row["ingest_rss_mib"] > 5
    assert row["gateway_rss_mib"] > 5
    assert {"ingest_cpu", "gateway_cpu"} <= set(row)
    assert [process.poll() for process in started] == [0, 0]
    held = [value for _, value in _samples(directory / "wal")]
    assert held == [value for scrape in range(3) for value in workload.scrape(scrape)]


@pytest.mark.parametrize("dies", ["ingest", "gateway"])
def test_a_process_that_dies_at_the_start_fails_the_run_and_leaves_none(
    directory: Path,
    started: list[subprocess.Popen[Any]],
    monkeypatch: pytest.MonkeyPatch,
    dies: str,
) -> None:
    def healthy(url: str) -> None:
        """The run's own wait, begun once the one that dies has, and not 30 s long."""
        assert started[("ingest", "gateway").index(dies)].wait(WAIT) != 0
        wait_healthy(url, timeout=0.5)

    monkeypatch.setattr(stack, "wait_healthy", healthy)
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))  # and does not listen: nobody answers there
        if dies == "ingest":
            (directory / "port").write_text("no socket")
        else:
            monkeypatch.setattr(stack, "free_port", lambda: taken.getsockname()[1])
        workload = Workload.generate("mixed", 5, 30, 7)
        with pytest.raises(RuntimeError, match="did not become healthy"):
            run_gregoreo(StackConfig("gregoreo", 5, 0), workload, directory, 1)
    assert len(started) == 2
    assert all(process.returncode is not None for process in started)
